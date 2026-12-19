//! Destination-side preflight (plan Phase 2.5).
//!
//! Validates that the destination can perform the restore BEFORE any bytes flow:
//! server major ≥ source major, admin can create roles + databases, and target
//! databases are absent (or `--overwrite`). The decision logic is a pure function
//! ([`assess`]) of a [`DestProbe`] gathered over an ADMIN connection, so it is
//! unit-tested without a live DB; only [`probe_dest`] touches the server.
//!
//! Free-disk space is intentionally NOT a hard check: a SQL connection cannot see
//! the destination host's filesystem, so the size is reported informationally.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::pin::Pin;

use bytes::Bytes;
use futures_util::SinkExt;
use tokio_postgres::{Client, CopyInSink};

use rb_core::channel::{ChunkEvent, ChunkSource};
use rb_core::error::{BackupError, Phase, Result};
use rb_core::module::OverwriteTarget;
use rb_core::plan::{human_bytes, BackupPlan, Preflight};
use rb_core::progress::Stage;

use crate::ddl::{build_cluster_ddl_tolerating, create_database, quote_ident, quote_qualified};
use crate::model::PgPlanPayload;
use crate::rowset::{RowSet, RowSetHasher};
use crate::source::{ItemMeta, DATA_ITEM_KINDS};
use crate::{ExtensionVersionPolicy, MatviewCountMismatch, PgConnection, PostgresParams};
use rb_core::best_effort::{tolerate, Failures};

/// Facts gathered from the destination needed to assess the plan.
#[derive(Debug, Clone, Default)]
pub struct DestProbe {
    /// Destination server major version.
    pub dest_major: u32,
    /// Connected role is a superuser (implies all creation privileges).
    pub is_super: bool,
    pub createdb: bool,
    pub createrole: bool,
    /// Target database names that already exist on the destination.
    pub existing_databases: HashSet<String>,
    /// `(extension, version)` pairs the destination can install, from
    /// `pg_available_extension_versions`.
    pub available_extensions: Vec<(String, String)>,
    /// The plan's roles the destination already has.
    pub roles: crate::roles::DestinationRoles,
}

/// What `--overwrite` puts at stake on this server, for the operator to confirm
/// before anything is applied; `None` without `--overwrite`. Named by the
/// server as configured, `host:port`, which is what tells a restore into the
/// right cluster from one into production — or into the source.
pub(crate) fn overwrite_target(params: &PostgresParams) -> Option<OverwriteTarget> {
    if !params.overwrite {
        return None;
    }
    let server = format!("{}:{}", params.host, params.port);
    Some(OverwriteTarget {
        confirm: server.clone(),
        identity: vec![
            ("server".into(), server),
            ("user".into(), params.user.clone()),
            ("sslmode".into(), params.sslmode.clone()),
        ],
        effect: "each database of the plan that already exists on this server is DROPPED \
                 (its open sessions terminated first) and recreated from the source; \
                 databases the plan does not name are left alone, and the roles it names are \
                 created or, when they exist, given the source's attributes, settings and \
                 memberships"
            .into(),
    })
}

/// Preflight the plan against the destination (ADMIN connection).
pub async fn validate(params: &PostgresParams, plan: &BackupPlan) -> Result<Preflight> {
    let payload: PgPlanPayload = serde_json::from_value(plan.payload.clone())
        .map_err(|e| BackupError::phase(Phase::Validate, format!("bad plan payload: {e}")))?;
    check_item_kinds(plan)?;
    let partial = crate::omit::partial_tables(plan)?;
    let probe = probe_dest(params, &payload).await?;
    let pf = assess(
        &payload,
        &probe,
        params.overwrite,
        plan.estimated_bytes,
        params.extension_version,
    );
    Ok(crate::omit::preflight(
        pf,
        &partial,
        params.accept_omitted_columns,
    ))
}

/// Pure assessment: fold the probe + plan into a [`Preflight`].
pub fn assess(
    payload: &PgPlanPayload,
    probe: &DestProbe,
    overwrite: bool,
    estimated_bytes: u64,
    extension_version: ExtensionVersionPolicy,
) -> Preflight {
    let mut pf = Preflight::pass();

    // Both peers render the catalog the same way, or the read-back can never
    // match the plan — a failure that would otherwise surface only after the
    // copy, with `--overwrite` after the drop.
    let rendering_ok = payload.catalog_rendering == crate::model::CATALOG_RENDERING;
    pf = pf.check(
        "catalog_rendering",
        rendering_ok,
        if rendering_ok {
            "the plan's definitions are rendered as this destination reads them back".to_string()
        } else {
            format!(
                "the plan's definitions are rendered the way of another rust-backup release \
                 (rendering {}, this destination verifies {}): run the same release on both peers",
                payload.catalog_rendering,
                crate::model::CATALOG_RENDERING
            )
        },
    );

    let version_ok = probe.dest_major >= payload.server_major;
    pf = pf.check(
        "server_version",
        version_ok,
        format!(
            "destination major {} vs source major {} (need destination ≥ source)",
            probe.dest_major, payload.server_major
        ),
    );

    let privileges_ok = probe.is_super || (probe.createdb && probe.createrole);
    pf = pf.check(
        "privileges",
        privileges_ok,
        if privileges_ok {
            "admin can create roles and databases".to_string()
        } else {
            "admin needs SUPERUSER, or both CREATEDB and CREATEROLE".to_string()
        },
    );

    pf = assess_roles(pf, payload, &probe.roles);

    for db in &payload.databases {
        let exists = probe.existing_databases.contains(&db.name);
        let ok = !exists || overwrite;
        let detail = if !exists {
            format!("'{}' absent — will be created", db.name)
        } else if overwrite {
            format!("'{}' exists — will be overwritten (--overwrite)", db.name)
        } else {
            format!("'{}' already exists (use --overwrite to replace)", db.name)
        };
        // A guard: a database the destination holds is replaced only with
        // `--overwrite`, best effort or not.
        pf = pf.guard(format!("database:{}", db.name), ok, detail);

        match create_database(db, probe.dest_major) {
            Ok(_) => {
                pf = pf.check(
                    format!("database_locale:{}", db.name),
                    true,
                    format!(
                        "encoding and locale can be recreated on PostgreSQL {}",
                        probe.dest_major
                    ),
                );
            }
            Err(error) => {
                pf = pf.check(
                    format!("database_locale:{}", db.name),
                    false,
                    error.to_string(),
                );
            }
        }
    }

    // An extension the destination cannot install fails the restore halfway
    // through `pre_data`, after roles and databases have been created. The same
    // is true of a version it does not carry: `CREATE EXTENSION … VERSION '1.0'`
    // is an error, not a downgrade. Both are decided here, before anything is
    // written.
    for db in &payload.databases {
        for extension in &db.extensions {
            let exact = probe
                .available_extensions
                .iter()
                .any(|(name, version)| name == &extension.name && version == &extension.version);
            let any_version: Vec<&str> = probe
                .available_extensions
                .iter()
                .filter(|(name, _)| name == &extension.name)
                .map(|(_, version)| version.as_str())
                .collect();
            let relaxed = extension_version == ExtensionVersionPolicy::Default;
            let ok = exact || (relaxed && !any_version.is_empty());
            let detail = if exact {
                format!(
                    "extension {} version {} is available",
                    extension.name, extension.version
                )
            } else if ok {
                format!(
                    "extension {} version {} is not available; will install the destination's \
                     default version (--extension-version default)",
                    extension.name, extension.version
                )
            } else {
                let available = if any_version.is_empty() {
                    "none".to_string()
                } else {
                    any_version.join(", ")
                };
                format!(
                    "extension {} version {} is not available on the destination (available: \
                     {available}); install it or pass --extension-version default",
                    extension.name, extension.version
                )
            };
            pf = pf.check(format!("extension:{}", extension.name), ok, detail);
        }
    }

    // Informational only: free disk is not visible over a SQL connection.
    pf = pf.check(
        "estimated_size",
        true,
        format!(
            "≈ {} to restore; destination free space is not verifiable over SQL",
            human_bytes(estimated_bytes)
        ),
    );

    pf
}

async fn probe_dest(params: &PostgresParams, payload: &PgPlanPayload) -> Result<DestProbe> {
    let conn = PgConnection::connect(params, &params.bootstrap_database()).await?;

    let row = conn
        .client
        .query_one(
            "SELECT rolsuper, rolcreatedb, rolcreaterole \
             FROM pg_catalog.pg_roles WHERE rolname = current_user",
            &[],
        )
        .await
        .map_err(|e| BackupError::phase_src(Phase::Validate, "probe current_user privileges", e))?;

    let names: Vec<String> = payload.databases.iter().map(|d| d.name.clone()).collect();
    let existing = conn
        .client
        .query(
            "SELECT datname::text FROM pg_catalog.pg_database WHERE datname = ANY($1)",
            &[&names],
        )
        .await
        .map_err(|e| BackupError::phase_src(Phase::Validate, "probe existing databases", e))?
        .iter()
        .map(|r| r.get::<_, String>(0))
        .collect();

    let available_extensions = conn
        .client
        .query(
            "SELECT name::text, version::text FROM pg_catalog.pg_available_extension_versions \
             ORDER BY 1, 2",
            &[],
        )
        .await
        .map_err(|e| BackupError::phase_src(Phase::Validate, "probe available extensions", e))?
        .iter()
        .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
        .collect();

    let roles =
        crate::roles::probe(&conn.client, payload, conn.server_major, Phase::Validate).await?;

    Ok(DestProbe {
        dest_major: conn.server_major,
        is_super: row.get(0),
        createdb: row.get(1),
        createrole: row.get(2),
        existing_databases: existing,
        available_extensions,
        roles,
    })
}

/// What the restore does to the plan's roles on this destination: which it
/// creates, what it changes on those that exist, and what it leaves as the
/// destination has them — each named, so the operator sees it before
/// confirming. Leaving something is never a failure: it is reported as a
/// deviation on the `RESTORE VERIFIED` line.
fn assess_roles(
    mut pf: Preflight,
    payload: &PgPlanPayload,
    dest: &crate::roles::DestinationRoles,
) -> Preflight {
    let plan = match crate::roles::reconcile(payload, dest) {
        Ok(plan) => plan,
        Err(error) => return pf.check("roles", false, error.to_string()),
    };
    if plan.created > 0 {
        pf = pf.check(
            "roles",
            true,
            format!("{} role(s) absent — will be created", plan.created),
        );
    }
    for role in &payload.roles {
        let Some(existing) = dest.existing.get(&role.name) else {
            continue;
        };
        let mut who = Vec::new();
        if existing.bootstrap {
            who.push("the cluster's bootstrap superuser");
        }
        if role.name == dest.current_user {
            who.push("the account running the restore");
        }
        let who = if who.is_empty() {
            String::new()
        } else {
            format!(" ({})", who.join(", "))
        };
        let detail = match plan.changes.get(&role.name) {
            Some(changes) => format!(
                "'{}' exists{who} — will be given the source's {}",
                role.name,
                changes.join(", ")
            ),
            None => format!("'{}' exists{who} — kept, no change needed", role.name),
        };
        pf = pf.check(format!("role:{}", role.name), true, detail);
    }
    for kept in &plan.kept {
        pf = pf.check(
            "role_kept",
            true,
            format!(
                "{} — left as the destination has it and reported as a deviation",
                kept.message
            ),
        );
    }
    pf
}

// --- restore (apply) ---------------------------------------------------------

/// Apply the streamed payload to reach 1:1 with the source (plan Phase 2.6):
/// roles → databases (cluster scope) → per-db structure (`pre_data`) → bulk data
/// via `COPY … FROM STDIN (FORMAT binary)` → per-db `post_data` (constraints,
/// indexes, sequence values, grants, owners). No temp files.
///
/// `CREATE DATABASE` cannot run inside a transaction, so cluster-scope DDL is
/// autocommit. Per-database apply is autocommit too in this phase; wrapping each
/// database in a transaction is a documented refinement. Verified end-to-end by
/// the postgres e2e (live restore is not runnable in a DB-less CI).
///
/// A best-effort restore (`failures`, `--dangerous-skip-verify`) records every
/// statement, role change and table load the server refuses and goes on with
/// the next; it never drops what it created. Only a connection that is gone,
/// or a broken stream, still ends it.
pub async fn stream_in(
    params: &PostgresParams,
    plan: &BackupPlan,
    src: &mut dyn ChunkSource,
    failures: Option<&Failures>,
) -> Result<RestoredRows> {
    let payload: PgPlanPayload = serde_json::from_value(plan.payload.clone())
        .map_err(|e| BackupError::phase(Phase::Apply, format!("bad plan payload: {e}")))?;
    // The preflight already refused a copy without some columns that was not
    // accepted; checked again before anything is written.
    crate::omit::require_consent(
        &crate::omit::partial_tables(plan)?,
        params.accept_omitted_columns,
    )?;

    // 1. Cluster scope: roles, then databases.
    // When overwriting `postgres` (or another configured bootstrap database),
    // run cluster DDL from a database that is not itself being replaced.
    let bootstrap = restore_bootstrap_database(params, &payload);
    let boot = PgConnection::connect(params, &bootstrap).await?;
    let ddl = build_cluster_ddl_tolerating(
        &payload,
        boot.server_major,
        params.extension_version,
        failures,
    )?;
    // Roles are cluster-wide: those the destination already has — its own
    // bootstrap superuser first of all — are given the source's state, except
    // what would leave the cluster unusable (`roles.rs`).
    let existing_roles =
        crate::roles::probe(&boot.client, &payload, boot.server_major, Phase::Apply).await?;
    let kept_roles = match tolerate(
        failures,
        || "roles".to_string(),
        crate::roles::reconcile(&payload, &existing_roles),
    )? {
        Some(role_plan) => {
            crate::roles::apply(&boot.client, &payload, &existing_roles, role_plan, failures)
                .await?
        }
        None => Vec::new(),
    };
    run_statements_tolerating(&boot.client, &ddl.tablespaces, failures).await?;
    if params.overwrite {
        for database in &payload.databases {
            let dropped = drop_database_for_overwrite(&boot.client, &database.name).await;
            tolerate(
                failures,
                || format!("replace database {}", quote_ident(&database.name)),
                dropped,
            )?;
        }
    }

    // Snapshot which target databases exist *before* this run creates any, so a
    // later failure removes exactly what this run brought into existence and
    // never a database it found already there. The bootstrap connection is held
    // open across the load for this reason alone: the rollback needs a working
    // admin session on a database that is not itself being restored, and
    // reconnecting is precisely what a dying destination cannot do.
    let preexisting = existing_target_databases(&boot.client, &payload).await?;
    let outcome = async {
        run_statements_tolerating(&boot.client, &ddl.databases, failures).await?;
        let rows = restore_databases(params, &ddl, &payload, plan, src, failures).await?;
        make_durable(&boot.client).await;
        Ok(rows)
    }
    .await;
    match outcome {
        // A best-effort restore keeps whatever it got to.
        Err(error) if failures.is_some() => Err(error),
        Ok(mut rows) if failures.is_some() => {
            rows.kept_roles = kept_roles;
            Ok(rows)
        }
        Err(error) => {
            remove_partially_restored(
                &boot.client,
                &payload,
                &preexisting,
                params.keep_uncertified,
            )
            .await;
            Err(error)
        }
        Ok(mut rows) => {
            rows.kept_roles = kept_roles;
            // What this run brought into existence, so a failure *after* the
            // load — a read-back that says no, or a source that mutated under
            // us — can still remove exactly that and nothing else.
            rows.created_databases = databases_to_remove(
                payload.databases.iter().map(|db| db.name.as_str()),
                &preexisting,
            )
            .into_iter()
            .map(str::to_string)
            .collect();
            Ok(rows)
        }
    }
}

/// What [`make_durable`] commits: a transactional message in the WAL, under
/// a prefix of our own. Logical decoding consumers skip prefixes they do not
/// know; nothing else reads it.
const DURABLE_SQL: &str = "BEGIN; SET LOCAL synchronous_commit = on; \
     SELECT pg_catalog.pg_logical_emit_message(true, 'rust-backup', 'restore loaded'); \
     COMMIT";

/// Flush the restore's WAL before the read-back certifies it.
///
/// Every restore session commits asynchronously (`synchronous_commit=off`,
/// see `connect::destination_options`). One synchronous commit of a
/// transaction that wrote WAL flushes the WAL through its own commit record —
/// and so through every commit before it, in every database: the WAL is the
/// cluster's. `pg_logical_emit_message` is that write: it changes no table and
/// no catalog. Should the role not be allowed to call it, the run goes on with
/// a warning: the WAL writer flushes asynchronous commits within three
/// `wal_writer_delay`s (600 ms by default), long before a read-back of the
/// restore ends.
async fn make_durable(client: &Client) {
    if let Err(error) = client.batch_execute(DURABLE_SQL).await {
        // The transaction failed and is over: nothing to roll back.
        tracing::warn!(
            error = %crate::connect::describe_pg_error(&error),
            "could not force the restore's WAL to disk with one synchronous commit; the \
             server's WAL writer flushes it within moments on its own"
        );
    } else {
        tracing::debug!("restore WAL flushed by one synchronous commit");
    }
}

/// Drop the databases a failed run created, after the load already succeeded.
/// Best effort, and loud about what it could not remove — the caller's error is
/// the real outcome of the run.
///
/// With `keep_uncertified` nothing is dropped: each database is named in an
/// `ERROR` line instead, and the run still fails.
pub async fn abandon_created(params: &PostgresParams, created: &[String]) {
    if created.is_empty() {
        return;
    }
    if params.keep_uncertified {
        for name in created {
            tracing::error!(
                database = %name,
                "the restore was not certified; the database this run created is KEPT \
                 (--keep-uncertified) and holds a complete but UNVERIFIED copy — do not \
                 use it as a backup; drop it with DROP DATABASE when done inspecting it"
            );
        }
        return;
    }
    // Never from inside a database that is about to be dropped.
    let elsewhere = admin_database_outside(&params.bootstrap_database(), |name| {
        created.iter().any(|database| database == name)
    });
    let boot = match PgConnection::connect(params, &elsewhere).await {
        Ok(conn) => conn,
        Err(error) => {
            tracing::error!(
                %error,
                databases = created.join(", ").as_str(),
                "the restore was not certified and its databases could not be removed; \
                 they hold an unverified copy — drop them with DROP DATABASE"
            );
            return;
        }
    };
    for name in created {
        match drop_database_for_overwrite(&boot.client, name).await {
            Ok(()) => tracing::warn!(
                database = %name,
                "the restore was not certified; removed the database this run created"
            ),
            Err(error) => tracing::error!(
                database = %name,
                %error,
                "the restore was not certified and the database could not be removed; \
                 it holds an unverified copy — drop it with DROP DATABASE"
            ),
        }
    }
}

/// What the restore actually wrote, per origin, plus what it created.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RestoredRows {
    /// Rows written by `COPY … FROM STDIN`.
    pub table_rows: u64,
    /// Rows in refreshed materialized views whose counts matched.
    pub derived_rows: u64,
    /// Differences explicitly accepted by the destination operator.
    pub matview_deviations: Vec<String>,
    /// Databases this run created, in the order of the plan. Empty when every
    /// target database was already there.
    pub created_databases: Vec<String>,
    /// Fields of roles that existed before the restore, left as the
    /// destination has them; the read-back accepts exactly these.
    pub kept_roles: Vec<crate::roles::Kept>,
    /// Per item, the order-independent commitment over the rows that arrived
    /// — byte-for-byte what the source sent. The read-back must reproduce it.
    pub(crate) row_sets: BTreeMap<u32, RowSet>,
}

/// Steps 2–4 of the restore. Split out of [`stream_in`] so every `?` funnels
/// through one error path — and so `conns` is dropped before the caller tries to
/// `DROP DATABASE` anything, which PostgreSQL refuses while a session is open.
async fn restore_databases(
    params: &PostgresParams,
    ddl: &crate::ddl::ClusterDdl,
    payload: &PgPlanPayload,
    plan: &BackupPlan,
    src: &mut dyn ChunkSource,
    failures: Option<&Failures>,
) -> Result<RestoredRows> {
    // 2. Per-database structure; keep each connection for the data load.
    let mut conns: HashMap<String, PgConnection> = HashMap::new();
    for dbddl in &ddl.per_database {
        // A database a best-effort restore could not create cannot be
        // connected to: recorded, and its tables' loads with it.
        let connected = PgConnection::connect(params, &dbddl.name).await;
        let Some(conn) = tolerate(
            failures,
            || {
                format!(
                    "connect to database {} (none of its objects or tables is restored)",
                    quote_ident(&dbddl.name)
                )
            },
            connected,
        )?
        else {
            continue;
        };
        let split = dbddl.after_extensions.min(dbddl.pre_data.len());
        run_statements_tolerating(&conn.client, &dbddl.pre_data[..split], failures).await?;
        if let Some(database) = payload.databases.iter().find(|db| db.name == dbddl.name) {
            let same_major = conn.server_major == payload.server_major;
            let reapplied =
                reapply_extension_functions(&conn.client, conn.server_major, database, same_major)
                    .await;
            if tolerate(
                failures,
                || {
                    format!(
                        "extension functions of database {}",
                        quote_ident(&dbddl.name)
                    )
                },
                reapplied,
            )?
            .is_none()
            {
                // Whatever the failure left open: the next statement must
                // not run in an aborted transaction.
                let _ = conn.client.batch_execute("ROLLBACK").await;
            }
        }
        run_statements_tolerating(&conn.client, &dbddl.pre_data[split..], failures).await?;
        conns.insert(dbddl.name.clone(), conn);
    }

    // 3. Bulk data: one linear pass over the chunk stream, each item routed to a
    //    COPY … FROM STDIN on its database connection.
    let metas = item_metas(plan)?;
    let (table_rows, row_sets) = match failures {
        None => apply_data(&conns, &metas, src).await?,
        Some(failures) => (
            apply_data_best_effort(params, &mut conns, &metas, src, failures).await?,
            BTreeMap::new(),
        ),
    };

    // 4. Per-database post_data. Index builds and constraint validation run
    //    here, after the last byte arrived, and can take longer than the load
    //    itself: they are the finalize stage of the run's progress.
    let post_data_steps: usize = ddl.per_database.iter().map(|db| db.post_data.len()).sum();
    let progress = rb_core::progress::current();
    if let Some(progress) = &progress {
        progress.begin_work(
            Stage::Finalizing,
            "building indexes and constraints, refreshing materialized views",
            post_data_steps as u64,
            0,
        );
    }
    for dbddl in &ddl.per_database {
        if let Some(conn) = conns.get(&dbddl.name) {
            for stmt in &dbddl.post_data {
                run_statements_tolerating(&conn.client, std::slice::from_ref(stmt), failures)
                    .await?;
                if let Some(progress) = &progress {
                    progress.work_step();
                }
            }
        }
    }
    // A best-effort restore checks nothing, materialized views included.
    if failures.is_some() {
        return Ok(RestoredRows {
            table_rows,
            ..RestoredRows::default()
        });
    }
    if let Some(progress) = &progress {
        progress.set_detail("counting the rows of refreshed materialized views");
    }

    // 5. A populated materialized view's rows are produced here, by the
    //    `REFRESH` in post_data, not streamed — so the source's count is the
    //    only evidence that the refresh reproduced them.
    let (derived_rows, matview_deviations) =
        check_matview_rows(&conns, payload, params.matview_count_mismatch).await?;
    Ok(RestoredRows {
        table_rows,
        derived_rows,
        matview_deviations,
        created_databases: Vec::new(),
        kept_roles: Vec::new(),
        row_sets,
    })
}

/// Give the extension functions `CREATE EXTENSION` just created the attributes
/// they have on the source.
///
/// `CREATE EXTENSION` installs the packaged definition, so anything the source
/// changed afterwards is gone: `ALTER FUNCTION unaccent(text) IMMUTABLE` is the
/// common one, and the index over `unaccent(col)` that it made possible then
/// fails in post_data, after every row was loaded. Attribute differences are
/// re-applied here, before any table exists. A different *body* cannot be
/// re-applied from the plan, so it is refused here — still before the load —
/// when both sides run the same extension version on the same major, the only
/// case in which the packaged bodies are known to be identical.
async fn reapply_extension_functions(
    client: &Client,
    major: u32,
    database: &crate::model::PgDatabase,
    same_major: bool,
) -> Result<()> {
    if database.extensions.iter().all(|e| e.functions.is_none()) {
        return Ok(());
    }
    let failed = |what: &str, error: tokio_postgres::Error| {
        BackupError::phase_src(Phase::Apply, what.to_string(), error)
    };
    // The source renders identity arguments under `search_path = pg_catalog`
    // (`public.gbtreekey_var`, not `gbtreekey_var`); the same pin here, scoped
    // to one transaction, is what makes the two lists comparable by name.
    client
        .batch_execute("BEGIN; SET LOCAL search_path = pg_catalog, pg_temp")
        .await
        .map_err(|e| failed("pin search_path to read the installed extensions", e))?;
    let rows = client
        .query(&crate::introspect::extension_functions_sql(major), &[])
        .await;
    let ended = client.batch_execute("ROLLBACK").await;
    let rows = rows.map_err(|e| failed("read the functions of the installed extensions", e))?;
    ended.map_err(|e| failed("release the search_path pin", e))?;
    let installed = crate::introspect::extension_functions_from_rows(&rows);
    let versions: HashMap<String, String> = client
        .query(
            "SELECT extname::text, extversion::text FROM pg_catalog.pg_extension",
            &[],
        )
        .await
        .map_err(|e| failed("read the installed extension versions", e))?
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();

    for extension in &database.extensions {
        let Some(functions) = &extension.functions else {
            continue;
        };
        let same_version = versions.get(&extension.name) == Some(&extension.version);
        for function in functions {
            let found = installed
                .iter()
                .find(|(name, f)| name == &extension.name && f.same_identity(function))
                .map(|(_, f)| f);
            let Some(found) = found else {
                if same_version {
                    return Err(BackupError::phase(
                        Phase::Apply,
                        format!(
                            "database {}: function {} belongs to extension {} {} on the source \
                             but CREATE EXTENSION did not create it on the destination; it was \
                             added to the extension by hand and cannot be reproduced",
                            database.name,
                            function.qualified(),
                            extension.name,
                            extension.version
                        ),
                    ));
                }
                continue;
            };
            if same_version && same_major && found.body != function.body {
                return Err(BackupError::phase(
                    Phase::Apply,
                    format!(
                        "database {}: the body of function {} differs from the one extension {} \
                         {} installs; it was redefined on the source and cannot be reproduced",
                        database.name,
                        function.qualified(),
                        extension.name,
                        extension.version
                    ),
                ));
            }
            if let Some(statement) = crate::ddl::alter_extension_function(function, found)? {
                tracing::info!(
                    database = %database.name,
                    extension = %extension.name,
                    %statement,
                    "re-applying a source change to an extension function"
                );
                run_statements(client, std::slice::from_ref(&statement)).await?;
            }
        }
    }
    Ok(())
}

/// Bring the extension function lists of the two catalogs onto what a faithful
/// restore is able to make equal.
///
/// * a plan without the list compares nothing;
/// * a body is only comparable on the same extension version and major;
/// * under a different installed version (`--extension-version default`) the
///   two versions may package different functions, so only the ones both have
///   are compared — attributes included, which the restore re-applied.
fn reconcile_extension_functions(
    expected: &mut PgPlanPayload,
    actual: &mut PgPlanPayload,
    same_major: bool,
) {
    for (expected_db, actual_db) in expected
        .databases
        .iter_mut()
        .zip(actual.databases.iter_mut())
    {
        for expected_extension in &mut expected_db.extensions {
            let Some(actual_extension) = actual_db
                .extensions
                .iter_mut()
                .find(|e| e.name == expected_extension.name)
            else {
                continue;
            };
            let (Some(wanted), Some(have)) = (
                expected_extension.functions.as_mut(),
                actual_extension.functions.as_mut(),
            ) else {
                expected_extension.functions = None;
                actual_extension.functions = None;
                continue;
            };
            let same_version = expected_extension.version == actual_extension.version;
            if !same_version {
                wanted.retain(|w| have.iter().any(|h| h.same_identity(w)));
                have.retain(|h| wanted.iter().any(|w| w.same_identity(h)));
            }
            if !same_version || !same_major {
                for h in have.iter_mut() {
                    if let Some(w) = wanted.iter().find(|w| w.same_identity(h)) {
                        h.body = w.body.clone();
                    }
                }
            }
        }
    }
}

/// The refresh that produced these rows runs during apply, so a count that
/// cannot be taken is an apply failure, not a verification one.
fn matview_count_error<E>(schema: &str, name: &str, error: E) -> BackupError
where
    E: std::error::Error + Send + Sync + 'static,
{
    BackupError::phase_src(
        Phase::Apply,
        format!("count rows of materialized view {schema}.{name}"),
        error,
    )
}

/// Framing error while loading: the stream ended an item that is not the one
/// being written, or with a different byte count. It happens inside apply.
fn item_end_mismatch(item_id: u32, open_id: u32, received: u64) -> BackupError {
    BackupError::phase(
        Phase::Apply,
        format!("ItemEnd item={item_id} does not match open item={open_id} bytes={received}"),
    )
}

fn matview_count_deviation(
    policy: MatviewCountMismatch,
    name: &str,
    expected: u64,
    actual: u64,
) -> Result<Option<String>> {
    if expected == actual {
        return Ok(None);
    }
    let message = format!(
        "materialized view {name}: source stored {expected} rows, destination REFRESH produced {actual} ({:+})",
        i128::from(actual) - i128::from(expected)
    );
    match policy {
        MatviewCountMismatch::Error => Err(BackupError::Integrity(message)),
        MatviewCountMismatch::Warn => Ok(Some(format!("{message}; kept refreshed view"))),
    }
}

/// Count every populated materialized view on the destination and compare it
/// with the count the source took.
async fn check_matview_rows(
    conns: &HashMap<String, PgConnection>,
    payload: &PgPlanPayload,
    policy: MatviewCountMismatch,
) -> Result<(u64, Vec<String>)> {
    let mut total: u64 = 0;
    let mut deviations = Vec::new();
    for db in &payload.databases {
        let Some(conn) = conns.get(&db.name) else {
            continue;
        };
        for schema in &db.schemas {
            for view in &schema.views {
                let Some(expected) = view.expected_rows else {
                    continue;
                };
                let sql = crate::introspect::count_sql(&view.schema, &view.name, false, None);
                let row = conn
                    .client
                    .query_one(&sql, &[])
                    .await
                    .map_err(|e| matview_count_error(&view.schema, &view.name, e))?;
                let actual = row.get::<_, i64>(0).max(0) as u64;
                let name = format!(
                    "{}.{}",
                    quote_ident(&db.name),
                    quote_qualified(&view.schema, &view.name)
                );
                if let Some(deviation) =
                    matview_count_deviation(policy, &name, expected.max(0) as u64, actual)?
                {
                    tracing::warn!(%deviation);
                    deviations.push(deviation);
                } else {
                    total = total.saturating_add(actual);
                }
            }
        }
    }
    Ok((total, deviations))
}

/// Target database names that already exist on the destination.
async fn existing_target_databases(
    client: &Client,
    payload: &PgPlanPayload,
) -> Result<HashSet<String>> {
    let mut existing = HashSet::new();
    for database in &payload.databases {
        let present: bool = client
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_database WHERE datname = $1)",
                &[&database.name],
            )
            .await
            .map_err(|error| {
                BackupError::phase_src(
                    Phase::Apply,
                    format!("check existing database {:?}", database.name),
                    error,
                )
            })?
            .get(0);
        if present {
            existing.insert(database.name.clone());
        }
    }
    Ok(existing)
}

/// Databases a failed restore must remove: the plan's targets that this run
/// created. A target the run found already present is never touched — without
/// `--overwrite` the run never wrote to it, and with `--overwrite` it was dropped
/// before this snapshot was taken, so it cannot appear here.
fn databases_to_remove<'a>(
    targets: impl IntoIterator<Item = &'a str>,
    preexisting: &HashSet<String>,
) -> Vec<&'a str> {
    targets
        .into_iter()
        .filter(|name| !preexisting.contains(*name))
        .collect()
}

/// Remove the half-restored databases this run created. A restore that fails
/// mid-load would otherwise leave a database holding part of the source's rows:
/// nothing certifies it (there is no `RESTORE VERIFIED`), but it is
/// indistinguishable from a small database on inspection, and the filesystem
/// module already deletes its partial file rather than leave one looking
/// complete. Best-effort by construction — the caller's error is the real
/// outcome and must not be replaced by a cleanup failure — so every problem here
/// is logged loudly and names the manual `DROP DATABASE` that finishes the job.
/// With `keep` (`keep_uncertified`) nothing is dropped and each database is
/// named in an `ERROR` line instead.
async fn remove_partially_restored(
    client: &Client,
    payload: &PgPlanPayload,
    preexisting: &HashSet<String>,
    keep: bool,
) {
    let targets = payload.databases.iter().map(|db| db.name.as_str());
    for name in databases_to_remove(targets, preexisting) {
        if keep {
            tracing::error!(
                database = %name,
                "restore failed; the partially restored database this run created is KEPT \
                 (--keep-uncertified) and holds an INCOMPLETE copy with no verification \
                 evidence — drop it with DROP DATABASE before retrying"
            );
            continue;
        }
        match drop_database_for_overwrite(client, name).await {
            Ok(()) => tracing::warn!(
                database = %name,
                "restore failed; removed the partially restored database this run created"
            ),
            Err(error) => tracing::error!(
                database = %name,
                %error,
                "restore failed and the partially restored database could not be removed; \
                 it holds an incomplete copy and no verification evidence — drop it with \
                 DROP DATABASE before retrying"
            ),
        }
    }
}

/// Re-introspect every restored database plus the selected cluster-global
/// objects and compare them with the source plan. Planner estimates and server
/// version strings are normalized because they are not restored state.
///
/// `kept_roles` are the fields of roles that existed before the restore and
/// were left as the destination has them: exactly those are accepted, each
/// reported as a deviation.
pub async fn verify_catalog(
    params: &PostgresParams,
    plan: &BackupPlan,
    kept_roles: &[crate::roles::Kept],
) -> Result<CatalogProof> {
    let mut expected: PgPlanPayload = serde_json::from_value(plan.payload.clone())
        .map_err(|e| BackupError::phase(Phase::Verify, format!("bad plan payload: {e}")))?;
    let role_names: HashSet<_> = expected
        .roles
        .iter()
        .map(|role| role.name.clone())
        .collect();
    let tablespace_names: HashSet<_> = expected
        .tablespaces
        .iter()
        .map(|tablespace| tablespace.name.clone())
        .collect();

    let mut actual = PgPlanPayload::default();
    let mut destination_major = expected.server_major;
    for (index, expected_db) in expected.databases.iter().enumerate() {
        let mut scoped = params.clone();
        scoped.database = Some(expected_db.name.clone());
        let observed_pool = crate::connect::SourcePool::read_back(scoped);
        let mut observed = crate::introspect::introspect_cluster(&observed_pool)
            .await
            .map_err(|error| {
                BackupError::phase_src(
                    Phase::Verify,
                    format!("re-introspect PostgreSQL database {}", expected_db.name),
                    error,
                )
            })?;
        if index == 0 {
            destination_major = observed.server_major;
            actual.server_version = expected.server_version.clone();
            actual.server_major = expected.server_major;
            actual.catalog_rendering = observed.catalog_rendering;
            actual.roles = observed
                .roles
                .into_iter()
                .filter(|role| role_names.contains(&role.name))
                .collect();
            actual.memberships = observed
                .memberships
                .into_iter()
                .filter(|membership| {
                    role_names.contains(&membership.role) && role_names.contains(&membership.member)
                })
                .collect();
            actual.tablespaces = observed
                .tablespaces
                .into_iter()
                .filter(|tablespace| tablespace_names.contains(&tablespace.name))
                .collect();
        }
        let database = observed.databases.pop().ok_or_else(|| {
            BackupError::phase(
                Phase::Verify,
                format!(
                    "restored PostgreSQL database {:?} is missing",
                    expected_db.name
                ),
            )
        })?;
        actual.databases.push(database);
    }

    let source_major = expected.server_major;
    let probe_failures = restate_view_definitions(params, &mut expected, destination_major).await?;
    if destination_major != source_major {
        strip_privileges_newer_than(&mut expected, source_major);
        strip_privileges_newer_than(&mut actual, source_major);
    }
    if destination_major >= 16 {
        expect_default_grant_options(&mut expected);
    }
    normalize_catalog(&mut expected);
    normalize_catalog(&mut actual);
    let mut deviations = crate::roles::accept_kept(&expected, &mut actual, kept_roles);
    // Under `--extension-version default` the restored version is allowed to
    // differ from the source's — and only that. Every other extension field
    // still has to match, so the comparison keeps the name and schema and
    // reports each substitution as a named deviation rather than hiding it.
    reconcile_extension_functions(
        &mut expected,
        &mut actual,
        destination_major == source_major,
    );
    deviations.extend(reconcile_extension_versions(
        &expected,
        &mut actual,
        params.extension_version,
    ));
    let definition_probe_failures = if actual != expected {
        restate_differing_definitions(params, &mut expected, &actual).await?
    } else {
        Vec::new()
    };
    if actual != expected {
        let mut differences = catalog_differences(&expected, &actual);
        let counted = if differences.len() >= MAX_REPORTED_DIFFERENCES {
            format!("first {MAX_REPORTED_DIFFERENCES} differences")
        } else if differences.len() == 1 {
            "1 difference".to_string()
        } else {
            format!("{} differences", differences.len())
        };
        if differences
            .iter()
            .any(|d| d.contains(".views[") && d.contains("].definition "))
        {
            differences.push(format!(
                "note: {}",
                view_comparison_note(source_major, destination_major, &probe_failures)
            ));
        }
        if differences.iter().any(|d| {
            (d.contains(".constraints[") || d.contains(".indexes[")) && d.contains("].definition ")
        }) {
            differences.push(format!(
                "note: {}",
                definition_comparison_note(&definition_probe_failures)
            ));
        }
        return Err(BackupError::phase(
            Phase::Verify,
            format!(
                "PostgreSQL catalog read-back differs from the source plan ({counted}):\n  - {}",
                differences.join("\n  - ")
            ),
        ));
    }
    Ok(CatalogProof {
        constraints: count_constraints(&expected),
        constraints_not_valid: count_constraints_not_valid(&expected),
        deviations,
    })
}

/// What the catalog read-back established, beyond "the two payloads are equal".
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CatalogProof {
    /// Integrity constraints compared on both sides.
    pub constraints: u64,
    /// How many of them are `NOT VALID` on both sides.
    pub constraints_not_valid: u64,
    /// One line per accepted, reported difference (extension versions).
    /// Notes, without the `deviation: ` prefix — the prefix belongs to the
    /// place that prints them, so a note is never labelled twice.
    pub deviations: Vec<String>,
}

fn count_constraints(payload: &PgPlanPayload) -> u64 {
    constraints(payload).count() as u64
}

fn count_constraints_not_valid(payload: &PgPlanPayload) -> u64 {
    constraints(payload).filter(|c| !c.validated).count() as u64
}

fn constraints(payload: &PgPlanPayload) -> impl Iterator<Item = &crate::model::PgConstraint> {
    payload
        .databases
        .iter()
        .flat_map(|db| db.schemas.iter())
        .flat_map(|schema| schema.tables.iter())
        .flat_map(|table| table.constraints.iter())
}

/// Accept a different installed extension version under
/// [`ExtensionVersionPolicy::Default`], and name every substitution.
///
/// The version is copied from the expectation into the observation so the
/// payload comparison that follows still checks everything else about the
/// extension; each copy produces one `deviation:` line for the operator's
/// `RESTORE VERIFIED` output.
fn reconcile_extension_versions(
    expected: &PgPlanPayload,
    actual: &mut PgPlanPayload,
    policy: ExtensionVersionPolicy,
) -> Vec<String> {
    let mut deviations = Vec::new();
    if policy != ExtensionVersionPolicy::Default {
        return deviations;
    }
    for (expected_db, actual_db) in expected.databases.iter().zip(actual.databases.iter_mut()) {
        for expected_extension in &expected_db.extensions {
            for actual_extension in actual_db.extensions.iter_mut() {
                if actual_extension.name != expected_extension.name
                    || actual_extension.version == expected_extension.version
                {
                    continue;
                }
                deviations.push(format!(
                    "extension {} restored at version {} (source {})",
                    actual_extension.name, actual_extension.version, expected_extension.version
                ));
                actual_extension.version = expected_extension.version.clone();
            }
        }
    }
    deviations
}

/// Privilege letters that exist only from the named PostgreSQL major onwards.
/// `m` is `MAINTAIN`, added in PostgreSQL 17.
const PRIVILEGE_SINCE: &[(char, u32)] = &[('m', 17)];

/// Drop privilege letters the source major cannot express from every `aclitem`.
///
/// Granting on a newer destination materialises that server's *own* owner
/// defaults, which legitimately include privileges the source cluster never had:
/// a PostgreSQL 10 table owner holds `arwdDxt`, the same owner on 18 holds
/// `arwdDxtm`. Restoring the source's grants is correct, and revoking the
/// destination's native default from its owner would not be — so the comparison
/// ignores letters that did not exist on the source.
/// A grant from a source older than PostgreSQL 16 carries no `INHERIT`/`SET`
/// options, and is restored as a plain `GRANT`. A 16+ destination then records
/// the defaults that reproduce the old semantics — `INHERIT` from the member
/// role's own attribute, `SET TRUE` — so that is what the read-back must show.
fn expect_default_grant_options(payload: &mut PgPlanPayload) {
    let inherits: HashMap<&str, bool> = payload
        .roles
        .iter()
        .map(|role| (role.name.as_str(), role.inherit))
        .collect();
    let defaults: Vec<Option<bool>> = payload
        .memberships
        .iter()
        .map(|membership| inherits.get(membership.member.as_str()).copied())
        .collect();
    for (membership, inherit) in payload.memberships.iter_mut().zip(defaults) {
        if membership.inherit_option.is_none() {
            membership.inherit_option = inherit;
        }
        if membership.set_option.is_none() {
            membership.set_option = Some(true);
        }
    }
}

fn strip_privileges_newer_than(payload: &mut PgPlanPayload, source_major: u32) {
    let dropped: Vec<char> = PRIVILEGE_SINCE
        .iter()
        .filter(|(_, since)| *since > source_major)
        .map(|(letter, _)| *letter)
        .collect();
    if dropped.is_empty() {
        return;
    }
    let strip = |acl: &mut Vec<String>| {
        for item in acl.iter_mut() {
            *item = strip_privilege_letters(item, &dropped);
        }
    };
    for database in &mut payload.databases {
        strip(&mut database.acl);
        for schema in &mut database.schemas {
            strip(&mut schema.acl);
            for table in &mut schema.tables {
                strip(&mut table.acl);
            }
            for sequence in &mut schema.sequences {
                strip(&mut sequence.acl);
            }
            for view in &mut schema.views {
                strip(&mut view.acl);
            }
            for function in &mut schema.functions {
                strip(&mut function.acl);
            }
        }
    }
}

/// Remove `dropped` privilege letters (and any `*` grant-option marker that
/// follows them) from one `grantee=privs/grantor` aclitem.
fn strip_privilege_letters(item: &str, dropped: &[char]) -> String {
    let Some((grantee, rest)) = item.split_once('=') else {
        return item.to_string();
    };
    let (privs, grantor) = match rest.split_once('/') {
        Some((privs, grantor)) => (privs, Some(grantor)),
        None => (rest, None),
    };
    let letters: Vec<char> = privs.chars().collect();
    let mut kept = String::with_capacity(privs.len());
    let mut index = 0;
    while index < letters.len() {
        let letter = letters[index];
        let grantable = letters.get(index + 1) == Some(&'*');
        if !dropped.contains(&letter) {
            kept.push(letter);
            if grantable {
                kept.push('*');
            }
        }
        index += if grantable { 2 } else { 1 };
    }
    match grantor {
        Some(grantor) => format!("{grantee}={kept}/{grantor}"),
        None => format!("{grantee}={kept}"),
    }
}

/// Re-render every expected view definition through the *destination's* own
/// deparser, so the comparison is between two databases rather than between
/// two renderings of `pg_get_viewdef`.
///
/// `pg_get_viewdef` output is version-dependent — PostgreSQL 10 renders
/// `SELECT * FROM app.zombies` as `SELECT zombies.id, zombies.email`, 12+ as
/// `SELECT id, email` — so comparing the source's text with the destination's
/// re-read text failed for *any* view on *any* cross-major restore, however
/// faithful the restore was. It is not even stable on one major: a view whose
/// text went through the parser once renders differently the second time —
/// `s IN ('a','b')` on a `varchar` column is stored as
/// `s::text = ANY (ARRAY['a'::character varying, 'b'::character varying]::text[])`,
/// and that text re-parses to `ARRAY['a'::character varying::text, …]`
/// (Odoo's report views fail exactly so), which is then a fixed point. The
/// probe therefore runs on every restore, same major included. It creates a temporary view (session-local,
/// invisible to other sessions, gone at disconnect) from the source text and
/// asks the destination to render that; the result is what the destination would
/// report for a correctly restored view, and comparing it stays exact.
///
/// A definition the probe cannot handle keeps its original text, so the
/// comparison still fails closed.
async fn restate_view_definitions(
    params: &PostgresParams,
    expected: &mut PgPlanPayload,
    destination_major: u32,
) -> Result<Vec<String>> {
    let mut failed = Vec::new();
    for database in &mut expected.databases {
        let has_views = database.schemas.iter().any(|s| !s.views.is_empty());
        if !has_views {
            continue;
        }
        let conn = PgConnection::connect(params, &database.name).await?;
        for schema in &mut database.schemas {
            for view in &mut schema.views {
                match render_view_definition(&conn.client, &view.definition).await {
                    Ok(rendered) => view.definition = rendered,
                    Err(error) => {
                        let qualified = format!("{}.{}.{}", database.name, view.schema, view.name);
                        tracing::warn!(
                            view = %qualified,
                            %error,
                            destination_major,
                            "could not re-render the view definition on the destination; \
                             comparing the source text verbatim"
                        );
                        failed.push(format!("{qualified}: {}", error_chain(&error)));
                    }
                }
            }
        }
    }
    Ok(failed)
}

/// An error and every cause under it: a probe failure is only useful with the
/// server's own message, which `BackupError`'s display leaves in the source.
fn error_chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut cause = error.source();
    while let Some(next) = cause {
        text.push_str(": ");
        text.push_str(&next.to_string());
        cause = next.source();
    }
    text
}

/// How the view definitions in a failed read-back were compared, appended to
/// the report whenever a view definition is among its differences. Without it
/// the operator cannot tell a rendering difference between two server majors,
/// a probe that could not run, and a restore that really changed a view.
fn view_comparison_note(
    source_major: u32,
    destination_major: u32,
    probe_failures: &[String],
) -> String {
    let versions = if source_major == destination_major {
        format!("PostgreSQL {source_major} on both sides")
    } else {
        format!("PostgreSQL {source_major} -> {destination_major}")
    };
    let mut note = format!(
        "view definitions were re-rendered on the destination ({versions}) through a \
         temporary view before comparing"
    );
    if probe_failures.is_empty() {
        note.push_str("; every re-render succeeded");
    } else {
        note.push_str(&format!(
            "; {} could not be re-rendered and were compared verbatim: {}",
            probe_failures.len(),
            probe_failures.join("; ")
        ));
    }
    note
}

/// The destination's own rendering of `definition`, via a temporary view.
///
/// Parsed and rendered under the search path every read-only session pins
/// (`pg_catalog, pg_temp`) — the path the source rendered `definition` under
/// and the read-back renders the restored view under. Under this admin
/// session's own path, `pg_get_viewdef` left `public.t` unqualified while the
/// read-back qualified it, and every view in `public` differed; and a name the
/// restored database shadows (`public.md5` in front of `pg_catalog` in its
/// search path) would bind here exactly as it bound in the restored view, so a
/// view that now calls somebody else's function compared equal.
async fn render_view_definition(client: &Client, definition: &str) -> Result<String> {
    client
        .batch_execute("SET search_path = pg_catalog, pg_temp")
        .await
        .map_err(|e| BackupError::phase_src(Phase::Verify, "pin the probe's search path", e))?;
    let rendered = render_view_definition_pinned(client, definition).await;
    // Back to the session's own path whatever the probe did.
    let reset = client
        .batch_execute("RESET search_path")
        .await
        .map_err(|e| BackupError::phase_src(Phase::Verify, "reset the probe's search path", e));
    let rendered = rendered?;
    reset?;
    Ok(rendered)
}

async fn render_view_definition_pinned(client: &Client, definition: &str) -> Result<String> {
    const PROBE: &str = "__rb_viewdef_probe";
    let body = definition.trim_end();
    let body = body.strip_suffix(';').unwrap_or(body);
    client
        .batch_execute(&format!("DROP VIEW IF EXISTS pg_temp.{PROBE}"))
        .await
        .map_err(|e| BackupError::phase_src(Phase::Verify, "drop view definition probe", e))?;
    client
        .batch_execute(&format!("CREATE TEMP VIEW {PROBE} AS {body}"))
        .await
        .map_err(|e| BackupError::phase_src(Phase::Verify, "create view definition probe", e))?;
    let row = client
        .query_one(
            &format!("SELECT pg_catalog.pg_get_viewdef('pg_temp.{PROBE}'::regclass, true)::text"),
            &[],
        )
        .await
        .map_err(|e| BackupError::phase_src(Phase::Verify, "render view definition probe", e))?;
    let rendered: String = row.get(0);
    client
        .batch_execute(&format!("DROP VIEW pg_temp.{PROBE}"))
        .await
        .map_err(|e| BackupError::phase_src(Phase::Verify, "drop view definition probe", e))?;
    Ok(rendered)
}

/// Accept a `CHECK`/`EXCLUDE` constraint or an index whose restored definition
/// differs from the source's text only because PostgreSQL's deparser does not
/// survive its own round-trip.
///
/// It is the instability [`restate_view_definitions`] absorbs for views, in the
/// two other places an expression is stored: `state IN ('a','b')` on a
/// `varchar` column is rendered by the source as
/// `state::text = ANY (ARRAY['a'::character varying, 'b'::character varying]::text[])`
/// and, once re-created from that text, as
/// `ARRAY['a'::character varying::text, 'b'::character varying::text]` — on the
/// same major, for every Odoo database (`queue_job`, `stock_move_line`,
/// `calendar_recurrence`). The restore was faithful and the read-back refused
/// it, after every row had been loaded.
///
/// Only a definition that differs is probed, so a database without the shape
/// costs nothing. The probe is a temporary table with the restored table's
/// columns (`LIKE`, session-local, gone at disconnect): the source's text is
/// applied to it and the destination renders the result. When that rendering is
/// what the restored object renders as, the object *is* what the source's text
/// builds on this server and the expected definition takes the destination's
/// form. Anything else — a probe that fails, a rendering that still differs —
/// leaves the source text in place, so the comparison fails closed.
///
/// Returns the probes that could not run, for the report.
async fn restate_differing_definitions(
    params: &PostgresParams,
    expected: &mut PgPlanPayload,
    actual: &PgPlanPayload,
) -> Result<Vec<String>> {
    let mut failed = Vec::new();
    for database in &mut expected.databases {
        let Some(actual_db) = actual.databases.iter().find(|d| d.name == database.name) else {
            continue;
        };
        let mut conn: Option<PgConnection> = None;
        for schema in &mut database.schemas {
            let Some(actual_schema) = actual_db.schemas.iter().find(|s| s.name == schema.name)
            else {
                continue;
            };
            for table in &mut schema.tables {
                let Some(actual_table) = actual_schema
                    .tables
                    .iter()
                    .find(|t| t.schema == table.schema && t.name == table.name)
                else {
                    continue;
                };
                let qual = quote_qualified(&table.schema, &table.name);
                let label = format!("{}.{}.{}", database.name, table.schema, table.name);
                for constraint in &mut table.constraints {
                    if constraint.kind != "c" && constraint.kind != "x" {
                        continue;
                    }
                    let Some(restored) = actual_table
                        .constraints
                        .iter()
                        .find(|c| c.name == constraint.name)
                        .filter(|c| c.definition != constraint.definition)
                    else {
                        continue;
                    };
                    let client = probe_connection(&mut conn, params, &database.name).await?;
                    match render_constraint_definition(client, &qual, &constraint.definition).await
                    {
                        Ok(rendered) if rendered == restored.definition => {
                            tracing::debug!(
                                constraint = %format!("{label}.{}", constraint.name),
                                "constraint definition matches once re-rendered on the destination"
                            );
                            constraint.definition = rendered;
                        }
                        Ok(_) => {}
                        Err(error) => {
                            let named = format!("constraint {label}.{}", constraint.name);
                            tracing::warn!(
                                object = %named,
                                %error,
                                "could not re-render the definition on the destination; \
                                 comparing the source text verbatim"
                            );
                            failed.push(format!("{named}: {}", error_chain(&error)));
                        }
                    }
                }
                for index in &mut table.indexes {
                    let Some(restored) = actual_table
                        .indexes
                        .iter()
                        .find(|i| i.name == index.name)
                        .filter(|i| i.definition != index.definition)
                    else {
                        continue;
                    };
                    // The statement names the index and its table; only what
                    // follows them can be rebuilt on the probe table, and the
                    // head has to match as it stands.
                    let (Some((head, tail)), Some((restored_head, restored_tail))) = (
                        split_index_definition(&index.definition),
                        split_index_definition(&restored.definition),
                    ) else {
                        continue;
                    };
                    if head != restored_head {
                        continue;
                    }
                    let client = probe_connection(&mut conn, params, &database.name).await?;
                    match render_index_definition(client, &qual, head, tail).await {
                        Ok(rendered) if rendered == restored_tail => {
                            tracing::debug!(
                                index = %format!("{label}.{}", index.name),
                                "index definition matches once re-rendered on the destination"
                            );
                            index.definition = restored.definition.clone();
                        }
                        Ok(_) => {}
                        Err(error) => {
                            let named = format!("index {label}.{}", index.name);
                            tracing::warn!(
                                object = %named,
                                %error,
                                "could not re-render the definition on the destination; \
                                 comparing the source text verbatim"
                            );
                            failed.push(format!("{named}: {}", error_chain(&error)));
                        }
                    }
                }
            }
        }
    }
    Ok(failed)
}

/// The probe session of one database, opened at the first definition that
/// needs it.
async fn probe_connection<'a>(
    conn: &'a mut Option<PgConnection>,
    params: &PostgresParams,
    database: &str,
) -> Result<&'a Client> {
    let conn = match conn {
        Some(conn) => conn,
        None => conn.insert(PgConnection::connect(params, database).await?),
    };
    Ok(&conn.client)
}

/// How constraint and index definitions in a failed read-back were compared,
/// appended to the report whenever one is among its differences.
fn definition_comparison_note(probe_failures: &[String]) -> String {
    let mut note = "a CHECK or EXCLUDE constraint or an index whose definition differed was \
                    re-rendered on the destination through a temporary table before comparing"
        .to_string();
    if probe_failures.is_empty() {
        note.push_str("; every re-render ran, and what is listed still differs");
    } else {
        note.push_str(&format!(
            "; {} could not be re-rendered and were compared verbatim: {}",
            probe_failures.len(),
            probe_failures.join("; ")
        ));
    }
    note
}

/// Split `pg_get_indexdef` output at its access method: `CREATE [UNIQUE] INDEX
/// name ON [ONLY] schema.table` and ` USING method (…) [INCLUDE …] [WHERE …]`.
///
/// The head holds nothing but keywords and identifiers, so the first ` USING `
/// outside double quotes ends it — an index or a table may be *named*
/// `a USING b`.
fn split_index_definition(definition: &str) -> Option<(&str, &str)> {
    const KEYWORD: &str = " USING ";
    let mut quoted = false;
    for (at, byte) in definition.bytes().enumerate() {
        match byte {
            b'"' => quoted = !quoted,
            b' ' if !quoted && definition[at..].starts_with(KEYWORD) => {
                return Some(definition.split_at(at));
            }
            _ => {}
        }
    }
    None
}

const DEFINITION_PROBE_TABLE: &str = "__rb_definition_probe";
const DEFINITION_PROBE_OBJECT: &str = "__rb_definition_probe_object";

/// Run `probe` against a fresh temporary copy of `qual`'s columns, under the
/// search path every read-only session pins (`pg_catalog, pg_temp`) — the one
/// the source rendered the definition under and the read-back renders the
/// restored object under (see [`render_view_definition`]).
async fn with_definition_probe(
    client: &Client,
    qual: &str,
    statement: &str,
    query: &str,
) -> Result<String> {
    fn verify(what: &'static str) -> impl FnOnce(tokio_postgres::Error) -> BackupError {
        move |e| BackupError::phase_src(Phase::Verify, what, e)
    }
    client
        .batch_execute("SET search_path = pg_catalog, pg_temp")
        .await
        .map_err(verify("pin the probe's search path"))?;
    let rendered = async {
        client
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS pg_temp.{DEFINITION_PROBE_TABLE}; \
                 CREATE TEMP TABLE {DEFINITION_PROBE_TABLE} (LIKE {qual})"
            ))
            .await
            .map_err(verify("create definition probe table"))?;
        client
            .batch_execute(statement)
            .await
            .map_err(verify("apply the definition to the probe table"))?;
        let row = client
            .query_one(query, &[])
            .await
            .map_err(verify("render definition probe"))?;
        Ok::<String, BackupError>(row.get(0))
    }
    .await;
    // Drop the probe and go back to the session's own path whatever it did.
    let reset = client
        .batch_execute(&format!(
            "DROP TABLE IF EXISTS pg_temp.{DEFINITION_PROBE_TABLE}; RESET search_path"
        ))
        .await
        .map_err(verify("drop definition probe table"));
    let rendered = rendered?;
    reset?;
    Ok(rendered)
}

/// The destination's own rendering of a constraint `definition`, added to a
/// temporary copy of the table's columns.
async fn render_constraint_definition(
    client: &Client,
    qual: &str,
    definition: &str,
) -> Result<String> {
    let add = format!(
        "ALTER TABLE pg_temp.{DEFINITION_PROBE_TABLE} \
         ADD CONSTRAINT {DEFINITION_PROBE_OBJECT} {definition}"
    );
    with_definition_probe(
        client,
        qual,
        &add,
        &format!(
            "SELECT pg_catalog.pg_get_constraintdef(c.oid, true)::text \
           FROM pg_catalog.pg_constraint c \
          WHERE c.conrelid = 'pg_temp.{DEFINITION_PROBE_TABLE}'::regclass \
            AND c.conname = '{DEFINITION_PROBE_OBJECT}'"
        ),
    )
    .await
}

/// The destination's own rendering of an index definition's `tail` (from
/// ` USING ` on), built on a temporary copy of the table's columns.
async fn render_index_definition(
    client: &Client,
    qual: &str,
    head: &str,
    tail: &str,
) -> Result<String> {
    let unique = if head.starts_with("CREATE UNIQUE INDEX ") {
        "UNIQUE "
    } else {
        ""
    };
    let create = format!(
        "CREATE {unique}INDEX {DEFINITION_PROBE_OBJECT} \
         ON pg_temp.{DEFINITION_PROBE_TABLE}{tail}"
    );
    let rendered = with_definition_probe(
        client,
        qual,
        &create,
        &format!(
            "SELECT pg_catalog.pg_get_indexdef(\
                    'pg_temp.{DEFINITION_PROBE_OBJECT}'::regclass, 0, true)::text"
        ),
    )
    .await?;
    match split_index_definition(&rendered) {
        Some((_, tail)) => Ok(tail.to_string()),
        None => Err(BackupError::phase(
            Phase::Verify,
            format!("definition probe rendered an index without an access method: {rendered}"),
        )),
    }
}

/// How many catalog differences a failed read-back names before it stops
/// walking. One structural mistake (a schema that never got created, an owner
/// applied cluster-wide) differs in thousands of places; the first handful
/// identify it and the rest only bury it.
const MAX_REPORTED_DIFFERENCES: usize = 20;

/// Every way the restored catalog differs from the plan, each difference named
/// by the objects it belongs to — `tables["account_move"].columns["state"]`,
/// not `tables[92].columns[57]` — so the message says what to go and look at.
fn catalog_differences(expected: &PgPlanPayload, actual: &PgPlanPayload) -> Vec<String> {
    let expected = serde_json::to_value(expected).unwrap_or(serde_json::Value::Null);
    let actual = serde_json::to_value(actual).unwrap_or(serde_json::Value::Null);
    let mut found = Vec::new();
    collect_json_differences("catalog", &expected, &actual, &mut found);
    if found.is_empty() {
        found.push("different serialized catalog values".to_string());
    }
    found
}

/// The name a catalog object carries, used as its path segment.
fn element_name(value: &serde_json::Value) -> Option<&str> {
    value.get("name").and_then(serde_json::Value::as_str)
}

fn collect_json_differences(
    path: &str,
    expected: &serde_json::Value,
    actual: &serde_json::Value,
    found: &mut Vec<String>,
) {
    use serde_json::Value;
    if expected == actual || found.len() >= MAX_REPORTED_DIFFERENCES {
        return;
    }
    match (expected, actual) {
        (Value::Object(expected), Value::Object(actual)) => {
            let keys = expected
                .keys()
                .chain(actual.keys().filter(|key| !expected.contains_key(*key)));
            for key in keys {
                let child = format!("{path}.{key}");
                match (expected.get(key), actual.get(key)) {
                    (Some(expected), Some(actual)) => {
                        collect_json_differences(&child, expected, actual, found);
                    }
                    (Some(_), None) => found.push(format!("{child} missing at destination")),
                    (None, Some(_)) => {
                        found.push(format!("{child} unexpectedly present at destination"));
                    }
                    (None, None) => {}
                }
                if found.len() >= MAX_REPORTED_DIFFERENCES {
                    return;
                }
            }
        }
        (Value::Array(expected), Value::Array(actual)) => {
            let named = expected
                .iter()
                .chain(actual)
                .all(|element| element_name(element).is_some());
            if named {
                collect_named_differences(path, expected, actual, found);
            } else {
                if expected.len() != actual.len() {
                    found.push(format!(
                        "{path} length source={} destination={}",
                        expected.len(),
                        actual.len()
                    ));
                }
                for (index, (expected, actual)) in expected.iter().zip(actual).enumerate() {
                    collect_json_differences(&format!("{path}[{index}]"), expected, actual, found);
                    if found.len() >= MAX_REPORTED_DIFFERENCES {
                        return;
                    }
                }
            }
        }
        (Value::String(expected), Value::String(actual))
            if expected.chars().count() > DIVERGENCE_THRESHOLD
                || actual.chars().count() > DIVERGENCE_THRESHOLD =>
        {
            found.push(format!("{path} {}", string_divergence(expected, actual)))
        }
        _ => found.push(format!(
            "{path} source={} destination={}",
            compact_json(expected),
            compact_json(actual)
        )),
    }
}

/// Strings longer than this are reported around their first difference: a view
/// definition differs at character 900, and its first 240 characters — the old
/// report — are identical on both sides and say nothing.
const DIVERGENCE_THRESHOLD: usize = 120;
/// Characters shown on each side of the first differing one.
const DIVERGENCE_CONTEXT: usize = 80;

/// `differs at character N (of A/B): source="…x…" destination="…y…"`, each
/// excerpt a window around the first differing character.
fn string_divergence(expected: &str, actual: &str) -> String {
    let expected: Vec<char> = expected.chars().collect();
    let actual: Vec<char> = actual.chars().collect();
    let at = expected
        .iter()
        .zip(&actual)
        .position(|(a, b)| a != b)
        .unwrap_or_else(|| expected.len().min(actual.len()));
    let window = |text: &[char]| {
        let start = at.saturating_sub(DIVERGENCE_CONTEXT);
        let end = (at + DIVERGENCE_CONTEXT).min(text.len());
        let excerpt: String = text[start.min(end)..end].iter().collect();
        let lead = if start > 0 { "…" } else { "" };
        let tail = if end < text.len() { "…" } else { "" };
        serde_json::Value::String(format!("{lead}{excerpt}{tail}")).to_string()
    };
    format!(
        "differs at character {at} (lengths source={} destination={}): source={} destination={}",
        expected.len(),
        actual.len(),
        window(&expected),
        window(&actual)
    )
}

/// Compare two lists of named objects by name rather than by position: one
/// missing table then reports itself instead of shifting every later index and
/// drowning the real difference in noise.
fn collect_named_differences(
    path: &str,
    expected: &[serde_json::Value],
    actual: &[serde_json::Value],
    found: &mut Vec<String>,
) {
    let names = |elements: &[serde_json::Value]| -> Vec<String> {
        elements
            .iter()
            .filter_map(element_name)
            .map(str::to_string)
            .collect()
    };
    let expected_names = names(expected);
    let actual_names = names(actual);
    for (element, name) in expected.iter().zip(&expected_names) {
        let child = format!("{path}[{name:?}]");
        match actual
            .iter()
            .find(|candidate| element_name(candidate) == Some(name.as_str()))
        {
            Some(counterpart) => collect_json_differences(&child, element, counterpart, found),
            None => found.push(format!("{child} missing at destination")),
        }
        if found.len() >= MAX_REPORTED_DIFFERENCES {
            return;
        }
    }
    for name in &actual_names {
        if !expected_names.contains(name) {
            found.push(format!(
                "{path}[{name:?}] unexpectedly present at destination"
            ));
            if found.len() >= MAX_REPORTED_DIFFERENCES {
                return;
            }
        }
    }
    // Same objects, different declaration order — invisible above, and a real
    // difference: column order is part of a table's shape.
    if expected_names.len() == actual_names.len() && expected_names != actual_names {
        found.push(format!(
            "{path} order source={expected_names:?} destination={actual_names:?}"
        ));
    }
}

fn compact_json(value: &serde_json::Value) -> String {
    const MAX: usize = 240;
    let rendered = value.to_string();
    if rendered.chars().count() <= MAX {
        rendered
    } else {
        format!("{}…", rendered.chars().take(MAX).collect::<String>())
    }
}

fn normalize_catalog(payload: &mut PgPlanPayload) {
    // The catalog lists roles by login and by name in the collation of the
    // database it is read in, which need not be the same on both clusters.
    crate::roles::sort_cluster_lists(payload);
    // `VALID UNTIL 'infinity'` and no `VALID UNTIL` both mean "never expires".
    // A role that existed with an expiry the source does not have is given
    // `'infinity'`: `ALTER ROLE` cannot set it back to NULL.
    for role in &mut payload.roles {
        if role.valid_until.as_deref() == Some("infinity") {
            role.valid_until = None;
        }
    }
    for database in &mut payload.databases {
        // A planner estimate, not user state: `relpages` differs between two
        // faithful copies of the same rows.
        for config in &mut database.extension_configs {
            config.estimated_bytes = 0;
            // Counted on the source during `analyze` and checked while applying
            // and refreshing; the destination's re-introspection never counts,
            // so comparing the field here would report every restore as a
            // difference.
            config.expected_rows = None;
        }
        for schema in &mut database.schemas {
            for view in &mut schema.views {
                view.expected_rows = None;
            }
            for table in &mut schema.tables {
                table.estimated_rows = 0;
                table.estimated_bytes = 0;
                table.expected_rows = None;
                // `ordinal` is `pg_attribute.attnum`, which keeps counting the
                // columns a table has dropped: a source table that lost four
                // columns numbers its 58th live column 62, while a logical
                // restore — which recreates only the live columns — numbers the
                // same column 58. That gap records the source table's *history*,
                // not its shape, and no logical restore can reproduce it (only
                // pg_upgrade can, because it keeps the physical files). Nor
                // could comparing attnum ever be a complete check: a column
                // dropped from the end leaves no gap at all. So both sides are
                // renumbered and what the comparison enforces is the column
                // *order*, which is checked in full.
                for (position, column) in table.columns.iter_mut().enumerate() {
                    column.ordinal = i32::try_from(position)
                        .unwrap_or(i32::MAX)
                        .saturating_add(1);
                }
            }
        }
    }
}

/// Select a cluster database that is not one of the overwrite targets.
fn restore_bootstrap_database(params: &PostgresParams, payload: &PgPlanPayload) -> String {
    admin_database_outside(&params.bootstrap_database(), |name| {
        payload.databases.iter().any(|db| db.name == name)
    })
}

/// The database to run cluster-scope DDL from: `preferred`, unless it is one of
/// the databases being replaced or removed — a session cannot drop the database
/// it is connected to.
fn admin_database_outside(preferred: &str, is_target: impl Fn(&str) -> bool) -> String {
    if !is_target(preferred) {
        return preferred.to_string();
    }
    if !is_target("postgres") {
        return "postgres".to_string();
    }
    // Source discovery excludes template databases, making template1 the safe
    // administrative fallback when the standard postgres database is a target.
    "template1".to_string()
}

fn alter_database_connections(name: &str, allowed: bool) -> String {
    format!(
        "ALTER DATABASE {} WITH ALLOW_CONNECTIONS = {};",
        quote_ident(name),
        allowed
    )
}

fn drop_database_sql(name: &str) -> String {
    format!("DROP DATABASE {};", quote_ident(name))
}

/// Replace one existing database on every supported PostgreSQL major. Disabling
/// new connections closes the race that a plain terminate-then-drop sequence
/// would leave on PostgreSQL 10–12 (which lack `DROP DATABASE ... FORCE`).
async fn drop_database_for_overwrite(client: &Client, name: &str) -> Result<()> {
    let exists: bool = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_database WHERE datname = $1)",
            &[&name],
        )
        .await
        .map_err(|error| {
            BackupError::phase_src(
                Phase::Apply,
                format!("check existing database {name:?}"),
                error,
            )
        })?
        .get(0);
    if !exists {
        return Ok(());
    }

    let disable = alter_database_connections(name, false);
    client.batch_execute(&disable).await.map_err(|error| {
        BackupError::phase_src(
            Phase::Apply,
            format!("disable connections before overwriting database {name:?}"),
            error,
        )
    })?;

    let terminated = client
        .query(
            "SELECT pg_catalog.pg_terminate_backend(pid) \
             FROM pg_catalog.pg_stat_activity \
             WHERE datname = $1 AND pid <> pg_catalog.pg_backend_pid()",
            &[&name],
        )
        .await;
    let rows = match terminated {
        Ok(rows) => rows,
        Err(error) => {
            reallow_connections(client, name).await;
            return Err(BackupError::phase_src(
                Phase::Apply,
                format!("terminate sessions before overwriting database {name:?}"),
                error,
            ));
        }
    };
    if rows.iter().any(|row| !row.get::<_, bool>(0)) {
        reallow_connections(client, name).await;
        return Err(BackupError::phase(
            Phase::Apply,
            format!("not permitted to terminate every session on database {name:?}"),
        ));
    }

    let drop_sql = drop_database_sql(name);
    if let Err(error) = client.batch_execute(&drop_sql).await {
        reallow_connections(client, name).await;
        return Err(BackupError::phase_src(
            Phase::Apply,
            format!("drop database {name:?} for overwrite"),
            error,
        ));
    }
    Ok(())
}

/// Undo the connection block taken before an overwrite attempt that then
/// failed. A failure *here* leaves a pre-existing production database that
/// nobody can connect to, so it must be reported rather than dropped: the
/// caller's error is about the overwrite, and said nothing about connections
/// still being disabled.
async fn reallow_connections(client: &Client, name: &str) {
    if let Err(error) = client
        .batch_execute(&alter_database_connections(name, true))
        .await
    {
        tracing::error!(
            database = %name,
            %error,
            "could not re-enable connections after a failed overwrite; the database is \
             unreachable until an administrator runs \
             ALTER DATABASE ... WITH ALLOW_CONNECTIONS = true"
        );
    }
}

/// Reject a plan carrying an item kind this build cannot restore. A newer
/// source may emit kinds an older destination has never heard of; silently
/// skipping them would restore a database missing exactly the data the new kind
/// was added to carry, and certify it as verified (I-FAILCLOSED).
fn check_item_kinds(plan: &BackupPlan) -> Result<()> {
    for item in &plan.items {
        if !DATA_ITEM_KINDS.contains(&item.kind.as_str()) {
            return Err(BackupError::PlanRejected(format!(
                "unknown postgres item kind {}",
                item.kind
            )));
        }
    }
    Ok(())
}

/// Map `item.id` → its COPY descriptor (data-bearing items only).
fn item_metas(plan: &BackupPlan) -> Result<HashMap<u32, ItemMeta>> {
    check_item_kinds(plan)?;
    Ok(plan
        .items
        .iter()
        .filter_map(|i| {
            serde_json::from_value::<ItemMeta>(i.meta.clone())
                .ok()
                .map(|m| (i.id, m))
        })
        .collect())
}

/// Statement to run on the destination right before an item's `COPY … FROM
/// STDIN`. `CREATE EXTENSION` has already inserted the extension's own rows
/// into a configuration table, so the source's rows are loaded over a cleared
/// scope — the same scope the source streamed — instead of on top of them.
fn pre_copy_sql(meta: &ItemMeta) -> Option<String> {
    if meta.kind != "extension_config" {
        return None;
    }
    let qual = quote_qualified(&meta.schema, &meta.table);
    Some(match meta.condition.as_deref() {
        Some(condition) => format!("DELETE FROM {qual} {condition}"),
        None => format!("TRUNCATE {qual}"),
    })
}

/// Run DDL in order; the first refusal fails the restore. Roles do not come
/// through here: the destination may already have them, and `roles::apply`
/// reconciles those instead of failing on them.
async fn run_statements(client: &Client, stmts: &[String]) -> Result<()> {
    run_statements_tolerating(client, stmts, None).await
}

/// [`run_statements`]; a best-effort restore (`failures`) records each
/// statement the server refuses and runs the next. A connection that is gone
/// still fails it: nothing after it could run.
async fn run_statements_tolerating(
    client: &Client,
    stmts: &[String],
    failures: Option<&Failures>,
) -> Result<()> {
    for stmt in stmts {
        let Err(error) = client.batch_execute(stmt).await else {
            continue;
        };
        match failures {
            Some(failures) if refused(&error) => failures.record(
                format!("apply DDL: {stmt}"),
                crate::connect::describe_pg_error(&error),
            ),
            _ => {
                return Err(BackupError::phase_src(
                    Phase::Apply,
                    format!("apply DDL: {stmt}"),
                    error,
                ))
            }
        }
    }
    Ok(())
}

/// Whether the server refused one statement and the session is still usable
/// — not a connection that is gone, nor a broken protocol.
fn refused(error: &tokio_postgres::Error) -> bool {
    error.as_db_error().is_some() && !error.is_closed()
}

/// [`apply_data`] for a best-effort restore: a table the destination cannot
/// load — no such table, no connection to its database, a row the server
/// refuses, a row count that differs — is recorded and the stream goes on
/// with the next table. Whatever a refused `COPY` had loaded is rolled back
/// by the server; nothing else is removed. Rows are not hashed: nothing is
/// read back. A database connection that is lost, or left out of step by a
/// `COPY` refused before it started, is opened again. Returns the rows
/// written.
async fn apply_data_best_effort(
    params: &PostgresParams,
    conns: &mut HashMap<String, PgConnection>,
    metas: &HashMap<u32, ItemMeta>,
    src: &mut dyn ChunkSource,
    failures: &Failures,
) -> Result<u64> {
    let mut rows_total: u64 = 0;
    loop {
        let (item_id, first) = match src.next().await? {
            ChunkEvent::End => break,
            // Recorded by the session: the source gave it up.
            ChunkEvent::ItemSkipped { .. } | ChunkEvent::ItemEnd { .. } => continue,
            chunk @ ChunkEvent::Chunk { item_id, .. } => (item_id, chunk),
        };
        let mut events = rb_core::channel::ItemEvents::new(src, item_id);
        let mut refused_at_start = false;
        let loaded = load_item(
            conns,
            metas,
            item_id,
            first,
            &mut events,
            &mut refused_at_start,
        )
        .await;
        let error = match loaded {
            Ok(rows) => {
                rows_total = rows_total.saturating_add(rows);
                continue;
            }
            Err(error) => error,
        };
        // Nothing further can arrive once the stream itself failed.
        if events.channel_failed() {
            return Err(error);
        }
        let name = metas.get(&item_id).map_or_else(
            || format!("item {item_id}"),
            |meta| format!("table {}", quote_qualified(&meta.schema, &meta.table)),
        );
        failures.record_error(name, &error);
        if !events.discard_rest().await {
            return Err(error);
        }
        let Some(database) = metas.get(&item_id).map(|meta| meta.database.as_str()) else {
            continue;
        };
        let lost = conns
            .get(database)
            .is_some_and(|conn| conn.client.is_closed());
        if refused_at_start || lost {
            reconnect(params, conns, database, failures).await;
        }
    }
    Ok(rows_total)
}

/// Open `database`'s connection again for a best-effort restore. A `COPY`
/// the server refuses before it starts leaves the client out of step with
/// the server (the extended-protocol `Sync` it sent with the statement is
/// answered twice), and the next statement on it fails as "connection
/// closed": the connection is replaced, not reused. One that cannot be
/// opened is recorded, and the database's remaining tables are recorded as
/// they arrive.
async fn reconnect(
    params: &PostgresParams,
    conns: &mut HashMap<String, PgConnection>,
    database: &str,
    failures: &Failures,
) {
    drop(conns.remove(database));
    match PgConnection::connect(params, database).await {
        Ok(conn) => {
            // What the database's own pre_data set on the connection it
            // replaces.
            if let Err(error) = conn
                .client
                .batch_execute("SET check_function_bodies = false")
                .await
            {
                failures.record_error(
                    format!(
                        "reopen the connection to database {}",
                        quote_ident(database)
                    ),
                    &error,
                );
            }
            conns.insert(database.to_string(), conn);
        }
        Err(error) => failures.record_error(
            format!(
                "reopen the connection to database {} (its remaining tables, indexes, \
                 constraints and grants are not restored)",
                quote_ident(database)
            ),
            &error,
        ),
    }
}

/// Load one table, starting at its `first` chunk, through `COPY … FROM STDIN`.
/// Returns the rows written. An error leaves the rest of the item unread;
/// `refused_at_start` says the server refused the `COPY` itself, which leaves
/// the connection out of step (see [`reconnect`]).
async fn load_item(
    conns: &HashMap<String, PgConnection>,
    metas: &HashMap<u32, ItemMeta>,
    item_id: u32,
    first: ChunkEvent,
    events: &mut rb_core::channel::ItemEvents<'_>,
    refused_at_start: &mut bool,
) -> Result<u64> {
    let meta = metas.get(&item_id).ok_or_else(|| {
        BackupError::phase(Phase::Apply, format!("data for unknown item {item_id}"))
    })?;
    let conn = conns.get(&meta.database).ok_or_else(|| {
        BackupError::phase(
            Phase::Apply,
            format!("no connection to database '{}'", meta.database),
        )
    })?;
    if let Some(sql) = pre_copy_sql(meta) {
        conn.client
            .batch_execute(&sql)
            .await
            .map_err(|e| BackupError::phase_src(Phase::Apply, format!("pre-copy: {sql}"), e))?;
    }
    // A table whose CREATE TABLE the destination refused, or a column it
    // lacks, is found by a plain query first: refused there, it says why in
    // the server's own words, and the connection stays in step.
    conn.client
        .batch_execute(&probe_sql(meta))
        .await
        .map_err(|e| {
            BackupError::phase_src(
                Phase::Apply,
                "the table is not on the destination as the plan has it",
                e,
            )
        })?;
    let sql = copy_in_sql(meta);
    let sink = match conn.client.copy_in::<_, Bytes>(&sql).await {
        Ok(sink) => sink,
        Err(e) => {
            *refused_at_start = true;
            return Err(BackupError::phase_src(
                Phase::Apply,
                format!("copy_in {}.{}", meta.schema, meta.table),
                e,
            ));
        }
    };
    let mut sink = Box::pin(sink);
    let mut event = first;
    loop {
        match event {
            ChunkEvent::Chunk { data, .. } => {
                sink.send(Bytes::from(data))
                    .await
                    .map_err(|e| BackupError::phase_src(Phase::Apply, "copy_in send", e))?;
            }
            ChunkEvent::ItemEnd { .. } => break,
            ChunkEvent::ItemSkipped { reason, .. } => {
                // Dropping the sink unfinished aborts the COPY.
                return Err(BackupError::phase(
                    Phase::Apply,
                    format!("given up by the source mid-table: {reason}"),
                ));
            }
            ChunkEvent::End => {
                return Err(BackupError::phase(
                    Phase::Apply,
                    "the stream ended before the table did",
                ))
            }
        }
        if events.ended() {
            break;
        }
        event = events.next().await?;
    }
    let rows = sink
        .as_mut()
        .finish()
        .await
        .map_err(|e| BackupError::phase_src(Phase::Apply, "copy_in finish", e))?;
    check_expected_rows(
        &format!("{}.{}", meta.schema, meta.table),
        meta.expected_rows,
        rows,
    )?;
    Ok(rows)
}

/// `COPY … FROM STDIN (FORMAT binary)` mirroring the source's `COPY … TO STDOUT`,
/// so the binary stream loads back verbatim.
/// A query that reads nothing from `meta`'s table and fails as its `COPY`
/// would if the table, or one of its columns, is not there.
fn probe_sql(meta: &ItemMeta) -> String {
    let qual = quote_qualified(&meta.schema, &meta.table);
    let cols = meta
        .columns
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    format!("SELECT {cols} FROM ONLY {qual} LIMIT 0")
}

fn copy_in_sql(meta: &ItemMeta) -> String {
    let qual = quote_qualified(&meta.schema, &meta.table);
    if meta.columns.is_empty() {
        format!("COPY {qual} FROM STDIN (FORMAT binary)")
    } else {
        let cols = meta
            .columns
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        format!("COPY {qual} ({cols}) FROM STDIN (FORMAT binary)")
    }
}

/// Compare the rows the source counted with the rows this side actually wrote.
///
/// The BLAKE3 commitments prove that every byte that arrived is the byte that
/// was sent; they say nothing about rows that never left, or that a `COPY`
/// silently dropped. `expected` is absent in a plan written before this check
/// existed, and an absent count is not a failure — it is an unverified restore,
/// and the caller says so once per run.
fn check_expected_rows(name: &str, expected: Option<u64>, actual: u64) -> Result<()> {
    match expected {
        Some(expected) if expected != actual => Err(BackupError::Integrity(format!(
            "{name}: source counted {expected} rows, destination COPY wrote {actual}"
        ))),
        _ => Ok(()),
    }
}

async fn apply_data(
    conns: &HashMap<String, PgConnection>,
    metas: &HashMap<u32, ItemMeta>,
    src: &mut dyn ChunkSource,
) -> Result<(u64, BTreeMap<u32, RowSet>)> {
    // The open COPY sink for the item currently being loaded.
    let mut current: Option<ActiveCopy> = None;
    // Row commitments of the items being received, sealed at their `ItemEnd`.
    let mut hashing: HashMap<u32, RowSetHasher> = HashMap::new();
    let mut row_sets: BTreeMap<u32, RowSet> = BTreeMap::new();
    let mut rows_total: u64 = 0;
    // An older plan carries no counts. That is not a failure, but the operator
    // must know the restore was not row-verified.
    let mut unverified = false;

    // Close the open COPY and hold its row count against the source's.
    macro_rules! close_and_check {
        () => {
            if let Some((closed_id, rows)) = finish_current(&mut current).await? {
                rows_total = rows_total.saturating_add(rows);
                if let Some(meta) = metas.get(&closed_id) {
                    if meta.expected_rows.is_none() {
                        unverified = true;
                    }
                    check_expected_rows(
                        &format!("{}.{}", meta.schema, meta.table),
                        meta.expected_rows,
                        rows,
                    )?;
                }
            }
        };
    }

    loop {
        match src.next().await? {
            ChunkEvent::Chunk { item_id, data, .. } => {
                let reopen = current
                    .as_ref()
                    .map(|(id, _, _)| *id != item_id)
                    .unwrap_or(true);
                if reopen {
                    close_and_check!();
                    let meta = metas.get(&item_id).ok_or_else(|| {
                        BackupError::phase(Phase::Apply, format!("data for unknown item {item_id}"))
                    })?;
                    let conn = conns.get(&meta.database).ok_or_else(|| {
                        BackupError::phase(
                            Phase::Apply,
                            format!("no connection for database '{}'", meta.database),
                        )
                    })?;
                    if let Some(sql) = pre_copy_sql(meta) {
                        conn.client.batch_execute(&sql).await.map_err(|e| {
                            BackupError::phase_src(Phase::Apply, format!("pre-copy: {sql}"), e)
                        })?;
                    }
                    let sql = copy_in_sql(meta);
                    let sink = conn.client.copy_in::<_, Bytes>(&sql).await.map_err(|e| {
                        BackupError::phase_src(
                            Phase::Apply,
                            format!("copy_in {}.{}", meta.schema, meta.table),
                            e,
                        )
                    })?;
                    current = Some((item_id, 0, Box::pin(sink)));
                }
                hashing.entry(item_id).or_default().update(&data)?;
                if let Some((_, received, sink)) = &mut current {
                    *received += data.len() as u64;
                    sink.send(Bytes::from(data))
                        .await
                        .map_err(|e| BackupError::phase_src(Phase::Apply, "copy_in send", e))?;
                }
            }
            ChunkEvent::ItemEnd { item_id, total, .. } => {
                let (open_id, received, _) = current.as_ref().ok_or_else(|| {
                    BackupError::phase(
                        Phase::Apply,
                        format!("ItemEnd item={item_id} without open COPY"),
                    )
                })?;
                if *open_id != item_id || *received != total {
                    return Err(item_end_mismatch(item_id, *open_id, *received));
                }
                let set = hashing.remove(&item_id).unwrap_or_default().finish()?;
                row_sets.insert(item_id, set);
                close_and_check!();
            }
            // A PostgreSQL source reads one snapshot and never gives up a
            // table; a peer that says otherwise is not followed.
            ChunkEvent::ItemSkipped { item_id, reason } => {
                return Err(BackupError::phase(
                    Phase::Apply,
                    format!("PostgreSQL restore cannot skip item={item_id}: {reason}"),
                ));
            }
            ChunkEvent::End => {
                close_and_check!();
                break;
            }
        }
    }
    if unverified {
        tracing::warn!("plan carries no expected_rows; row-count verification skipped");
    }
    Ok((rows_total, row_sets))
}

type ActiveCopy = (u32, u64, Pin<Box<CopyInSink<Bytes>>>);

/// Close the open `COPY` and return `(item_id, rows written)`, so the caller can
/// hold the count against the source's own.
async fn finish_current(current: &mut Option<ActiveCopy>) -> Result<Option<(u32, u64)>> {
    if let Some((item_id, _, mut sink)) = current.take() {
        let rows = sink
            .as_mut()
            .finish()
            .await
            .map_err(|e| BackupError::phase_src(Phase::Apply, "copy_in finish", e))?;
        return Ok(Some((item_id, rows)));
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cluster_ddl_never_runs_from_a_database_being_dropped() {
        let targets = |names: &'static [&'static str]| move |name: &str| names.contains(&name);
        assert_eq!(admin_database_outside("app", targets(&["other"])), "app");
        assert_eq!(admin_database_outside("app", targets(&["app"])), "postgres");
        assert_eq!(
            admin_database_outside("postgres", targets(&["postgres", "app"])),
            "template1"
        );
        assert_eq!(
            admin_database_outside("app", targets(&["app", "postgres"])),
            "template1"
        );
    }

    fn probe(major: u32, is_super: bool, createdb: bool, createrole: bool) -> DestProbe {
        DestProbe {
            dest_major: major,
            is_super,
            createdb,
            createrole,
            existing_databases: HashSet::new(),
            // The shared fixture installs pgcrypto 1.3; a probe that did not
            // offer it would fail the extension check of every assess test.
            available_extensions: vec![("pgcrypto".to_string(), "1.3".to_string())],
            roles: crate::roles::DestinationRoles {
                current_user: "postgres".to_string(),
                current_is_super: is_super,
                grantor: "postgres".to_string(),
                major,
                ..Default::default()
            },
        }
    }

    fn params(database: Option<&str>) -> PostgresParams {
        PostgresParams {
            allow_unsupported_objects: false,
            hot_backup: false,
            audit_jobs: None,
            verify_jobs: None,
            maintenance_work_mem: None,
            work_mem: None,
            omit_columns: Vec::new(),
            accept_omitted_columns: false,
            keep_uncertified: false,
            dangerous_skip_verify: false,
            host: "localhost".into(),
            port: 5432,
            user: "postgres".into(),
            password: None,
            database: database.map(str::to_string),
            sslmode: "disable".into(),
            sslrootcert: None,
            admin: true,
            overwrite: true,
            extension_version: ExtensionVersionPolicy::Source,
            matview_count_mismatch: Default::default(),
        }
    }

    /// `--overwrite` names the server it puts at stake, by `host:port`, and
    /// never prints the password; without `--overwrite` nothing is at stake.
    #[test]
    fn overwrite_target_names_the_server_and_hides_the_password() {
        let mut params = params(Some("app"));
        params.host = "db.example".into();
        params.port = 6432;
        params.password = Some("hunter2".into());
        let target = overwrite_target(&params).expect("overwrite is set");
        assert_eq!(target.confirm, "db.example:6432");
        assert!(target.is_confirmed_by("  db.example:6432\n"));
        assert!(!target.is_confirmed_by("db.example"));
        assert!(!format!("{target:?}").contains("hunter2"));
        assert!(target.effect.contains("DROPPED"), "{}", target.effect);

        params.overwrite = false;
        assert_eq!(overwrite_target(&params), None);
    }

    /// A pre-16 grant restored on 16+ reads back with the options that keep
    /// its old meaning; a 16+ grant keeps exactly what the source had.
    #[test]
    fn pre_16_grants_are_expected_with_the_options_that_keep_their_meaning() {
        use crate::model::{PgMembership, PgRole};
        let grant = |member: &str, inherit_option, set_option| PgMembership {
            role: "admin".into(),
            member: member.into(),
            admin_option: false,
            inherit_option,
            set_option,
        };
        let mut payload = PgPlanPayload {
            roles: vec![
                PgRole {
                    name: "inherits".into(),
                    inherit: true,
                    ..Default::default()
                },
                PgRole {
                    name: "noinherit".into(),
                    inherit: false,
                    ..Default::default()
                },
            ],
            memberships: vec![
                grant("inherits", None, None),
                grant("noinherit", None, None),
                grant("inherits", Some(false), Some(false)),
            ],
            ..Default::default()
        };
        expect_default_grant_options(&mut payload);
        assert_eq!(
            payload.memberships,
            vec![
                grant("inherits", Some(true), Some(true)),
                grant("noinherit", Some(false), Some(true)),
                grant("inherits", Some(false), Some(false)),
            ]
        );
    }

    /// Plans from older builds lack the new fields, and a pre-16 source
    /// still emits none of them: the plan format is unchanged for both.
    #[test]
    fn plans_without_grant_options_or_role_settings_still_decode() {
        let membership: crate::model::PgMembership = serde_json::from_value(serde_json::json!({
            "role": "r", "member": "m", "admin_option": true
        }))
        .unwrap();
        assert_eq!(membership.inherit_option, None);
        assert_eq!(membership.set_option, None);
        let encoded = serde_json::to_value(&membership).unwrap();
        assert!(encoded.get("inherit_option").is_none(), "{encoded}");
        assert!(encoded.get("set_option").is_none(), "{encoded}");
        let database = crate::model::PgDatabase::default();
        let encoded = serde_json::to_value(&database).unwrap();
        assert!(encoded.get("role_config").is_none(), "{encoded}");
    }

    #[test]
    fn overwrite_uses_a_non_target_bootstrap_database() {
        let mut payload = crate::model::test_fixture();
        assert_eq!(
            restore_bootstrap_database(&params(None), &payload),
            "postgres"
        );
        assert_eq!(
            restore_bootstrap_database(&params(Some("appdb")), &payload),
            "postgres"
        );

        payload.databases[0].name = "postgres".into();
        assert_eq!(
            restore_bootstrap_database(&params(None), &payload),
            "template1"
        );
    }

    #[test]
    fn overwrite_database_ddl_quotes_names_and_controls_connections() {
        assert_eq!(
            alter_database_connections("odd\"db", false),
            "ALTER DATABASE \"odd\"\"db\" WITH ALLOW_CONNECTIONS = false;"
        );
        assert_eq!(
            alter_database_connections("odd\"db", true),
            "ALTER DATABASE \"odd\"\"db\" WITH ALLOW_CONNECTIONS = true;"
        );
        assert_eq!(drop_database_sql("odd\"db"), "DROP DATABASE \"odd\"\"db\";");
    }

    #[test]
    fn passes_on_clean_destination() {
        let payload = crate::model::test_fixture(); // source major 16, db "appdb"
        let pf = assess(
            &payload,
            &probe(16, false, true, true),
            false,
            1024,
            ExtensionVersionPolicy::Source,
        );
        assert!(
            pf.ok,
            "clean newer destination should pass: {:?}",
            pf.checks
        );
        assert!(pf
            .checks
            .iter()
            .any(|c| c.name == "database:appdb" && c.passed));
    }

    /// The roles the destination already has are named before the operator
    /// confirms: what is changed on them, and what is kept and will be
    /// reported — neither fails the preflight.
    #[test]
    fn the_preflight_names_what_happens_to_existing_roles() {
        let mut payload = crate::model::test_fixture();
        let odoo = crate::model::PgRole {
            name: "odoo".into(),
            superuser: false,
            createdb: true,
            inherit: true,
            login: true,
            connlimit: -1,
            ..Default::default()
        };
        payload.roles.push(odoo.clone());
        let mut probe = probe(16, true, true, true);
        probe.roles.current_user = "odoo".into();
        probe.roles.existing.insert(
            "odoo".into(),
            crate::roles::ExistingRole {
                role: crate::model::PgRole {
                    superuser: true,
                    createrole: true,
                    replication: true,
                    bypassrls: true,
                    ..odoo
                },
                bootstrap: true,
            },
        );
        let pf = assess(&payload, &probe, false, 0, ExtensionVersionPolicy::Source);
        assert!(pf.ok, "{:?}", pf.checks);
        let detail = |name: &str| {
            pf.checks
                .iter()
                .filter(|c| c.name == name)
                .map(|c| c.detail.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            detail("roles"),
            vec!["2 role(s) absent — will be created".to_string()]
        );
        assert_eq!(
            detail("role:odoo"),
            vec![
                "'odoo' exists (the cluster's bootstrap superuser, the account running the \
                 restore) — will be given the source's NOCREATEROLE, NOREPLICATION, NOBYPASSRLS"
                    .to_string()
            ]
        );
        let kept = detail("role_kept");
        assert_eq!(kept.len(), 1, "{kept:?}");
        assert!(
            kept[0].starts_with(
                "role \"odoo\" keeps SUPERUSER (source: NOSUPERUSER): it is the \
                                 account running the restore and the cluster's bootstrap \
                                 superuser"
            ),
            "{}",
            kept[0]
        );
        assert!(kept[0].ends_with("reported as a deviation"), "{}", kept[0]);
    }

    #[test]
    fn fails_when_destination_older() {
        let payload = crate::model::test_fixture();
        let pf = assess(
            &payload,
            &probe(15, true, true, true),
            false,
            0,
            ExtensionVersionPolicy::Source,
        );
        assert!(!pf.ok);
        assert!(pf
            .checks
            .iter()
            .any(|c| c.name == "server_version" && !c.passed));
    }

    #[test]
    fn preflight_rejects_incomplete_locale_metadata() {
        let mut payload = crate::model::test_fixture();
        payload.databases[0].locale_provider = Some(crate::model::PgLocaleProvider::Icu);
        payload.databases[0].provider_locale = None;

        let pf = assess(
            &payload,
            &probe(16, true, true, true),
            false,
            0,
            ExtensionVersionPolicy::Source,
        );
        assert!(!pf.ok);
        assert!(pf
            .checks
            .iter()
            .any(|c| c.name == "database_locale:appdb" && !c.passed));
    }

    #[test]
    fn fails_without_creation_privileges() {
        let payload = crate::model::test_fixture();
        // not super, missing CREATEROLE
        let pf = assess(
            &payload,
            &probe(16, false, true, false),
            false,
            0,
            ExtensionVersionPolicy::Source,
        );
        assert!(!pf.ok);
        assert!(pf
            .checks
            .iter()
            .any(|c| c.name == "privileges" && !c.passed));
        // superuser alone suffices.
        let pf2 = assess(
            &payload,
            &probe(16, true, false, false),
            false,
            0,
            ExtensionVersionPolicy::Source,
        );
        assert!(pf2
            .checks
            .iter()
            .any(|c| c.name == "privileges" && c.passed));
    }

    /// PostgreSQL 17 added MAINTAIN, so a PostgreSQL 10 source's owner ACL
    /// (`arwdDxt`) legitimately reads `arwdDxtm` once restored onto 18.
    #[test]
    fn privileges_newer_than_the_source_are_ignored_when_comparing() {
        assert_eq!(
            strip_privilege_letters("postgres=arwdDxtm/postgres", &['m']),
            "postgres=arwdDxt/postgres"
        );
        // The grant-option marker travels with its letter.
        assert_eq!(strip_privilege_letters("u=rm*w/o", &['m']), "u=rw/o");
        assert_eq!(strip_privilege_letters("u=rm*w/o", &[]), "u=rm*w/o");
        // PUBLIC has an empty grantee, and a missing grantor stays missing.
        assert_eq!(strip_privilege_letters("=rm/o", &['m']), "=r/o");
        assert_eq!(strip_privilege_letters("u=rm", &['m']), "u=r");
        // Not an aclitem at all: left alone rather than mangled.
        assert_eq!(strip_privilege_letters("nonsense", &['m']), "nonsense");

        let mut payload = PgPlanPayload {
            server_major: 10,
            databases: vec![crate::model::PgDatabase {
                acl: vec!["postgres=CTcm/postgres".to_string()],
                schemas: vec![crate::model::PgSchema {
                    tables: vec![crate::model::PgTable {
                        acl: vec!["postgres=arwdDxtm/postgres".to_string()],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        strip_privileges_newer_than(&mut payload, 10);
        assert_eq!(payload.databases[0].acl, vec!["postgres=CTc/postgres"]);
        assert_eq!(
            payload.databases[0].schemas[0].tables[0].acl,
            vec!["postgres=arwdDxt/postgres"]
        );
        // A source that already knows MAINTAIN keeps it.
        let mut modern = payload.clone();
        strip_privileges_newer_than(&mut modern, 17);
        assert_eq!(modern.databases[0].acl, vec!["postgres=CTc/postgres"]);
    }

    /// Build a one-table catalog whose columns carry the given `(name, attnum)`.
    fn catalog_with_columns(columns: &[(&str, i32)]) -> PgPlanPayload {
        PgPlanPayload {
            databases: vec![crate::model::PgDatabase {
                name: "appdb".into(),
                schemas: vec![crate::model::PgSchema {
                    name: "app".into(),
                    tables: vec![crate::model::PgTable {
                        name: "accounts".into(),
                        columns: columns
                            .iter()
                            .map(|(name, ordinal)| crate::model::PgColumn {
                                name: (*name).to_string(),
                                ordinal: *ordinal,
                                type_name: "integer".into(),
                                ..Default::default()
                            })
                            .collect(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    #[test]
    fn columns_dropped_on_the_source_do_not_fail_the_read_back() {
        // The source dropped four columns before `state`, so it numbers it 62.
        // A logical restore recreates only the live columns and numbers it 58 —
        // the same table, in the same order.
        let mut source = catalog_with_columns(&[("id", 1), ("email", 2), ("state", 62)]);
        let mut destination = catalog_with_columns(&[("id", 1), ("email", 2), ("state", 3)]);
        normalize_catalog(&mut source);
        normalize_catalog(&mut destination);
        assert_eq!(source, destination);
    }

    /// A long definition that differs late is reported where it differs: the
    /// first 240 characters of two Odoo report views were identical, so the
    /// old report showed nothing.
    #[test]
    fn a_long_string_is_reported_around_its_first_difference() {
        let head = "x".repeat(500);
        let source = format!("{head}SELECT a::text FROM t");
        let destination = format!("{head}SELECT (a)::text FROM t");
        let report = string_divergence(&source, &destination);
        assert!(report.starts_with("differs at character 507 "), "{report}");
        assert!(report.contains("SELECT a::text"), "{report}");
        assert!(report.contains("SELECT (a)::text"), "{report}");
        assert!(
            !report.contains(&"x".repeat(100)),
            "the window must be bounded: {report}"
        );

        let expected = serde_json::json!({ "definition": source });
        let actual = serde_json::json!({ "definition": destination });
        let mut found = Vec::new();
        collect_json_differences("v", &expected, &actual, &mut found);
        assert_eq!(found.len(), 1);
        assert!(
            found[0].starts_with("v.definition differs at character 507"),
            "{found:?}"
        );

        // A string that is a prefix of the other differs where it ends.
        let report = string_divergence(&head, &format!("{head} extra"));
        assert!(report.starts_with("differs at character 500 "), "{report}");
    }

    /// The note names how view definitions were compared, and every view the
    /// destination could not re-render, with the server's reason.
    #[test]
    fn the_view_note_names_the_comparison_mode_and_probe_failures() {
        let same = view_comparison_note(16, 16, &[]);
        assert!(same.contains("re-rendered"), "{same}");
        assert!(same.contains("PostgreSQL 16 on both sides"), "{same}");

        let cross_ok = view_comparison_note(12, 16, &[]);
        assert!(cross_ok.contains("re-rendered"), "{cross_ok}");
        assert!(cross_ok.contains("every re-render succeeded"), "{cross_ok}");

        let failed = vec!["db.public.v: permission denied to create temporary tables".to_string()];
        let cross_failed = view_comparison_note(12, 16, &failed);
        assert!(
            cross_failed.contains("1 could not be re-rendered"),
            "{cross_failed}"
        );
        assert!(cross_failed.contains("permission denied"), "{cross_failed}");
    }

    /// The index statement is cut at its access method, and a name that
    /// contains the keyword does not move the cut.
    #[test]
    fn an_index_definition_splits_at_its_access_method() {
        assert_eq!(
            split_index_definition(
                "CREATE UNIQUE INDEX i ON ONLY public.t USING btree (a) WHERE a > 0"
            ),
            Some((
                "CREATE UNIQUE INDEX i ON ONLY public.t",
                " USING btree (a) WHERE a > 0"
            ))
        );
        assert_eq!(
            split_index_definition(
                "CREATE INDEX \"a USING b\" ON public.\"t \"\" USING x\" USING gin (doc)"
            ),
            Some((
                "CREATE INDEX \"a USING b\" ON public.\"t \"\" USING x\"",
                " USING gin (doc)"
            ))
        );
        assert_eq!(split_index_definition("CREATE INDEX i ON public.t"), None);
    }

    /// The note says the definitions were re-rendered and names every probe
    /// that could not run, with the server's reason.
    #[test]
    fn the_definition_note_names_the_probe_failures() {
        let clean = definition_comparison_note(&[]);
        assert!(clean.contains("re-rendered on the destination"), "{clean}");
        assert!(clean.contains("still differs"), "{clean}");

        let failed = vec!["index db.public.t.i: permission denied".to_string()];
        let note = definition_comparison_note(&failed);
        assert!(note.contains("1 could not be re-rendered"), "{note}");
        assert!(note.contains("permission denied"), "{note}");
    }

    #[test]
    fn materialized_view_count_drift_requires_explicit_consent() {
        let name = "rizzola.public.report_contr_gest";
        let strict = MatviewCountMismatch::default();
        assert_eq!(strict, MatviewCountMismatch::Error);
        assert!(matches!(
            matview_count_deviation(strict, name, 465096, 465101),
            Err(BackupError::Integrity(_))
        ));
        let warning = matview_count_deviation(MatviewCountMismatch::Warn, name, 465096, 465101)
            .unwrap()
            .unwrap();
        assert!(warning.contains("REFRESH produced 465101 (+5)"));
        assert_eq!(
            matview_count_deviation(MatviewCountMismatch::Warn, name, 465101, 465101).unwrap(),
            None
        );
    }

    fn live_params() -> Option<PostgresParams> {
        let host = std::env::var("RUST_BACKUP_PG_HOST").ok()?;
        Some(PostgresParams {
            host,
            port: std::env::var("RUST_BACKUP_PG_PORT")
                .ok()
                .and_then(|p| p.parse().ok())
                .unwrap_or(5432),
            user: std::env::var("RUST_BACKUP_PG_USER").unwrap_or_else(|_| "postgres".into()),
            password: std::env::var("RUST_BACKUP_PG_PASSWORD").ok(),
            sslmode: "prefer".into(),
            ..params(std::env::var("RUST_BACKUP_PG_DATABASE").ok().as_deref())
        })
    }

    /// An `IN` list on a `varchar` column, in a CHECK constraint and in a
    /// partial index (the shape of Odoo's `queue_job` and `stock_move_line`):
    /// the definition re-created from the source's text renders differently,
    /// and the read-back accepts it because the destination renders the
    /// source's text the same way. A constraint that really differs stays
    /// refused.
    #[tokio::test]
    async fn a_definition_that_does_not_survive_its_round_trip_is_accepted_live() {
        let Some(params) = live_params() else {
            eprintln!(
                "SKIP a_definition_that_does_not_survive_its_round_trip_is_accepted_live: \
                 set RUST_BACKUP_PG_HOST to run"
            );
            return;
        };
        let database = params.database.clone().unwrap_or_else(|| "postgres".into());
        let conn = PgConnection::connect(&params, &database)
            .await
            .expect("connect");
        let client = &conn.client;
        client
            .batch_execute(
                "DROP SCHEMA IF EXISTS rb_defprobe CASCADE; \
                 CREATE SCHEMA rb_defprobe; \
                 SET search_path = pg_catalog, pg_temp; \
                 CREATE TABLE rb_defprobe.src (id integer, state varchar, qty numeric, \
                   CONSTRAINT c CHECK (state IN ('a', 'b') OR qty > 0)); \
                 CREATE INDEX i ON rb_defprobe.src (id) \
                   WHERE state NOT IN ('cancel', 'done') AND qty > 0; \
                 CREATE TABLE rb_defprobe.dst (LIKE rb_defprobe.src)",
            )
            .await
            .expect("fixture");
        let text = |sql: &'static str| async move {
            client
                .query_one(sql, &[])
                .await
                .expect(sql)
                .get::<_, String>(0)
        };
        let source_check = text(
            "SELECT pg_catalog.pg_get_constraintdef(oid, true)::text \
               FROM pg_catalog.pg_constraint \
              WHERE conname = 'c' AND conrelid = 'rb_defprobe.src'::regclass",
        )
        .await;
        let source_index =
            text("SELECT pg_catalog.pg_get_indexdef('rb_defprobe.i'::regclass, 0, true)::text")
                .await;

        // "Restore": re-create both from the source's text, as the DDL does.
        let (head, tail) = split_index_definition(&source_index).expect("index head");
        assert_eq!(head, "CREATE INDEX i ON rb_defprobe.src");
        client
            .batch_execute(&format!(
                "ALTER TABLE rb_defprobe.dst ADD CONSTRAINT c {source_check}; \
                 CREATE INDEX i2 ON rb_defprobe.dst{tail}"
            ))
            .await
            .expect("restore");
        let restored_check = text(
            "SELECT pg_catalog.pg_get_constraintdef(oid, true)::text \
               FROM pg_catalog.pg_constraint \
              WHERE conname = 'c' AND conrelid = 'rb_defprobe.dst'::regclass",
        )
        .await;
        let restored_index =
            text("SELECT pg_catalog.pg_get_indexdef('rb_defprobe.i2'::regclass, 0, true)::text")
                .await;
        let (_, restored_tail) = split_index_definition(&restored_index).expect("index head");
        // The premise: the text does not survive its own round-trip.
        assert_ne!(source_check, restored_check);
        assert_ne!(tail, restored_tail);
        client
            .batch_execute("RESET search_path")
            .await
            .expect("reset");

        let qual = quote_qualified("rb_defprobe", "dst");
        let probed_check = render_constraint_definition(client, &qual, &source_check)
            .await
            .expect("constraint probe");
        assert_eq!(probed_check, restored_check);
        let probed_tail = render_index_definition(client, &qual, head, tail)
            .await
            .expect("index probe");
        assert_eq!(probed_tail, restored_tail);

        // A different predicate does not render as the restored one.
        let other = render_constraint_definition(
            client,
            &qual,
            "CHECK (state::text = ANY (ARRAY['a'::character varying]::text[]) OR qty > 0)",
        )
        .await
        .expect("constraint probe");
        assert_ne!(other, restored_check);
        // A definition the server rejects is an error, not a match.
        assert!(
            render_constraint_definition(client, &qual, "CHECK (no_such_column > 0)")
                .await
                .is_err()
        );
        // The probe leaves the session as it found it.
        let path = text("SHOW search_path").await;
        assert!(!path.starts_with("pg_catalog, pg_temp"), "{path}");

        client
            .batch_execute("DROP SCHEMA rb_defprobe CASCADE")
            .await
            .expect("cleanup");
    }

    #[test]
    fn an_infinite_expiry_reads_back_as_no_expiry_and_a_real_one_still_differs() {
        let role = |valid_until: Option<&str>| PgPlanPayload {
            roles: vec![crate::model::PgRole {
                name: "app".into(),
                valid_until: valid_until.map(str::to_string),
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut source = role(None);
        let mut destination = role(Some("infinity"));
        normalize_catalog(&mut source);
        normalize_catalog(&mut destination);
        assert_eq!(source, destination);

        let mut source = role(Some("2030-01-01 00:00:00+00"));
        let mut destination = role(Some("infinity"));
        normalize_catalog(&mut source);
        normalize_catalog(&mut destination);
        let differences = catalog_differences(&source, &destination);
        assert!(
            differences.iter().any(|d| d.contains("valid_until")),
            "{differences:?}"
        );
    }

    #[test]
    fn a_reordered_column_still_fails_the_read_back() {
        let mut source = catalog_with_columns(&[("id", 1), ("email", 2)]);
        let mut destination = catalog_with_columns(&[("email", 1), ("id", 2)]);
        normalize_catalog(&mut source);
        normalize_catalog(&mut destination);
        assert_ne!(source, destination);
        let differences = catalog_differences(&source, &destination);
        assert!(
            differences.iter().any(|d| d.contains("order source=")),
            "{differences:?}"
        );
    }

    #[test]
    fn a_difference_is_named_by_the_objects_it_belongs_to() {
        let source = catalog_with_columns(&[("id", 1), ("email", 2)]);
        let mut destination = source.clone();
        destination.databases[0].schemas[0].tables[0].columns[1].type_name = "text".into();
        let differences = catalog_differences(&source, &destination);
        assert_eq!(
            differences,
            vec![concat!(
                r#"catalog.databases["appdb"].schemas["app"].tables["accounts"]"#,
                r#".columns["email"].type_name source="integer" destination="text""#
            )]
        );
    }

    #[test]
    fn a_missing_object_is_reported_by_name_and_every_difference_is_listed() {
        let source = catalog_with_columns(&[("id", 1), ("email", 2)]);
        let mut destination = source.clone();
        destination.databases[0].schemas[0].tables[0].columns.pop();
        destination.databases[0].schemas[0].tables[0].columns[0].not_null = true;
        let differences = catalog_differences(&source, &destination);
        assert!(
            differences
                .iter()
                .any(|d| d
                    .ends_with("tables[\"accounts\"].columns[\"email\"] missing at destination")),
            "{differences:?}"
        );
        assert!(
            differences
                .iter()
                .any(|d| d.contains("columns[\"id\"].not_null source=false destination=true")),
            "{differences:?}"
        );
    }

    #[test]
    fn the_difference_list_is_capped() {
        let columns: Vec<(String, i32)> = (0..MAX_REPORTED_DIFFERENCES * 2)
            .map(|index| (format!("c{index}"), index as i32 + 1))
            .collect();
        let borrowed: Vec<(&str, i32)> = columns
            .iter()
            .map(|(name, ordinal)| (name.as_str(), *ordinal))
            .collect();
        let source = catalog_with_columns(&borrowed);
        let mut destination = source.clone();
        for column in &mut destination.databases[0].schemas[0].tables[0].columns {
            column.type_name = "text".into();
        }
        assert_eq!(
            catalog_differences(&source, &destination).len(),
            MAX_REPORTED_DIFFERENCES
        );
    }

    /// The read-back must name the constraint and the field that differs: a
    /// restore that dropped `NOT VALID` differs in one boolean, and "the
    /// catalogs differ" would not be actionable.
    #[test]
    fn review_g_matview_count_error_is_tagged_apply() {
        let error = matview_count_error("mx", "mv_01", std::io::Error::other("connection closed"));
        match error {
            BackupError::Phase { phase, message, .. } => {
                assert_eq!(phase, Phase::Apply);
                assert!(message.contains("mx.mv_01"), "{message}");
            }
            other => panic!("expected a phase-tagged error, got {other:?}"),
        }
    }

    #[test]
    fn review_g_item_end_mismatch_is_tagged_apply() {
        match item_end_mismatch(7, 6, 128) {
            BackupError::Phase { phase, message, .. } => {
                assert_eq!(phase, Phase::Apply);
                assert!(
                    message.contains("item=7") && message.contains("bytes=128"),
                    "{message}"
                );
            }
            other => panic!("expected a phase-tagged error, got {other:?}"),
        }
    }

    #[test]
    fn constraint_state_mismatch_is_reported_by_name() {
        let expected = crate::model::test_fixture();
        let mut actual = expected.clone();
        let constraint = actual.databases[0].schemas[0].tables[0]
            .constraints
            .first_mut()
            .expect("the fixture table has a constraint");
        let name = constraint.name.clone();
        constraint.validated = false;

        let differences = catalog_differences(&expected, &actual);
        assert!(
            differences.iter().any(|d| d.contains(&name)
                && d.contains("validated")
                && d.contains("source=true")
                && d.contains("destination=false")),
            "{differences:?}"
        );

        // The same for deferrability.
        let mut actual = expected.clone();
        actual.databases[0].schemas[0].tables[0].constraints[0].initially_deferred = true;
        let differences = catalog_differences(&expected, &actual);
        assert!(
            differences
                .iter()
                .any(|d| d.contains(&name) && d.contains("initially_deferred")),
            "{differences:?}"
        );
    }

    /// A byte-for-byte commitment is computed over the rows that arrived: rows
    /// that never left the source, or that the destination `COPY` dropped, are
    /// invisible to it. The count is the other half of the proof.
    #[test]
    fn expected_rows_mismatch_is_an_integrity_error() {
        let err = check_expected_rows("app.accounts", Some(1_000), 999)
            .expect_err("a short restore is an integrity failure");
        assert!(
            matches!(&err, BackupError::Integrity(m)
                if m == "app.accounts: source counted 1000 rows, destination COPY wrote 999"),
            "unexpected error: {err}"
        );
        // Too many rows is just as wrong: it means the item was applied twice.
        assert!(check_expected_rows("app.accounts", Some(1_000), 1_001).is_err());
        check_expected_rows("app.accounts", Some(1_000), 1_000).expect("an exact match passes");
        check_expected_rows("app.empty", Some(0), 0).expect("an empty table passes");
    }

    /// A plan written before the count existed carries none. That is an
    /// unverified restore, not a failed one — the caller warns once per run.
    #[test]
    fn missing_expected_rows_skips_the_check() {
        check_expected_rows("app.accounts", None, 0).expect("no count, no check");
        check_expected_rows("app.accounts", None, 12_345).expect("no count, no check");
    }

    /// `CREATE EXTENSION … VERSION '1.0'` on a destination that only ships 1.1
    /// is an error, and it happens after roles and databases already exist. The
    /// preflight decides it instead, and names what the destination does have.
    #[test]
    fn assess_refuses_a_plan_rendered_by_another_release() {
        let mut payload = crate::model::test_fixture();
        let dest = probe(16, true, true, true);
        let rendering = |payload: &PgPlanPayload| {
            assess(payload, &dest, false, 0, ExtensionVersionPolicy::Source)
                .checks
                .into_iter()
                .find(|check| check.name == "catalog_rendering")
                .expect("the rendering is checked")
        };
        assert!(rendering(&payload).passed);
        payload.catalog_rendering = 0;
        let refused = rendering(&payload);
        assert!(!refused.passed);
        assert!(
            refused.detail.contains("same release on both peers"),
            "{}",
            refused.detail
        );
    }

    #[test]
    fn assess_refuses_missing_extension_version() {
        let payload = crate::model::test_fixture();
        let mut dest = probe(16, true, true, true);
        dest.available_extensions = vec![("pgcrypto".to_string(), "1.4".to_string())];

        let pf = assess(&payload, &dest, false, 0, ExtensionVersionPolicy::Source);
        let check = pf
            .checks
            .iter()
            .find(|c| c.name == "extension:pgcrypto")
            .expect("the extension is checked");
        assert!(!check.passed, "1.3 is not available");
        assert!(
            check.detail.contains("available: 1.4")
                && check.detail.contains("--extension-version default"),
            "{}",
            check.detail
        );
        assert!(!pf.ok, "the plan is refused");

        // An extension the destination does not carry at all reports `none`.
        dest.available_extensions.clear();
        let pf = assess(&payload, &dest, false, 0, ExtensionVersionPolicy::Source);
        let check = pf
            .checks
            .iter()
            .find(|c| c.name == "extension:pgcrypto")
            .expect("the extension is checked");
        assert!(check.detail.contains("available: none"), "{}", check.detail);
    }

    /// Under `--extension-version default` a different available version passes,
    /// and the check says which version will be installed instead.
    #[test]
    fn assess_accepts_default_policy_with_note() {
        let payload = crate::model::test_fixture();
        let mut dest = probe(16, true, true, true);
        dest.available_extensions = vec![("pgcrypto".to_string(), "1.4".to_string())];

        let pf = assess(&payload, &dest, false, 0, ExtensionVersionPolicy::Default);
        let check = pf
            .checks
            .iter()
            .find(|c| c.name == "extension:pgcrypto")
            .expect("the extension is checked");
        assert!(check.passed, "{}", check.detail);
        assert!(
            check
                .detail
                .contains("will install the destination's default version"),
            "{}",
            check.detail
        );
        assert!(pf.ok, "the plan passes preflight");

        // The policy relaxes the version, never the extension itself.
        dest.available_extensions.clear();
        let pf = assess(&payload, &dest, false, 0, ExtensionVersionPolicy::Default);
        assert!(!pf.ok, "a missing extension is still refused");
    }

    /// The version substitution is reported, not hidden: the read-back accepts
    /// the installed version and the operator sees one `deviation:` line.
    #[test]
    fn a_substituted_extension_version_is_reported_as_a_deviation() {
        let expected = crate::model::test_fixture();
        let mut actual = expected.clone();
        actual.databases[0].extensions[0].version = "1.4".to_string();

        // Under the default policy the versions must match exactly: nothing is
        // reconciled, so the payload comparison still sees the difference.
        let mut untouched = actual.clone();
        assert!(reconcile_extension_versions(
            &expected,
            &mut untouched,
            ExtensionVersionPolicy::Source
        )
        .is_empty());
        assert_ne!(untouched, expected);

        let deviations =
            reconcile_extension_versions(&expected, &mut actual, ExtensionVersionPolicy::Default);
        assert_eq!(
            deviations,
            vec!["extension pgcrypto restored at version 1.4 (source 1.3)".to_string()]
        );
        assert_eq!(actual, expected, "only the version is reconciled");
    }

    #[test]
    fn copy_in_sql_mirrors_copy_out() {
        let m = ItemMeta {
            kind: "table".into(),
            database: "appdb".into(),
            schema: "app".into(),
            table: "accounts".into(),
            columns: vec!["id".into(), "email".into()],
            only: false,
            condition: None,
            expected_rows: None,
            omitted: Vec::new(),
        };
        assert_eq!(
            copy_in_sql(&m),
            "COPY \"app\".\"accounts\" (\"id\", \"email\") FROM STDIN (FORMAT binary)"
        );
        let m2 = ItemMeta {
            columns: vec![],
            ..m
        };
        assert_eq!(
            copy_in_sql(&m2),
            "COPY \"app\".\"accounts\" FROM STDIN (FORMAT binary)"
        );
    }

    /// The destination clears the scope the source streamed before loading it:
    /// `CREATE EXTENSION` has already inserted the extension's own rows into the
    /// configuration table, and they are not the source's rows.
    #[test]
    fn extension_config_destination_deletes_matching_rows_before_copy() {
        let m = ItemMeta {
            kind: "extension_config".into(),
            database: "appdb".into(),
            schema: "public".into(),
            table: "rbtest_cfg".into(),
            columns: vec![],
            only: false,
            condition: Some("WHERE k >= 1000".into()),
            expected_rows: None,
            omitted: Vec::new(),
        };
        assert_eq!(
            pre_copy_sql(&m).as_deref(),
            Some("DELETE FROM \"public\".\"rbtest_cfg\" WHERE k >= 1000")
        );
        assert_eq!(
            copy_in_sql(&m),
            "COPY \"public\".\"rbtest_cfg\" FROM STDIN (FORMAT binary)"
        );
        // An ordinary table is loaded into a database that was just created, so
        // there is nothing to clear.
        let table = ItemMeta {
            kind: "table".into(),
            ..m
        };
        assert_eq!(pre_copy_sql(&table), None);
    }

    /// With no registered condition the whole relation is configuration data,
    /// so the whole relation is cleared.
    #[test]
    fn extension_config_without_condition_truncates() {
        let m = ItemMeta {
            kind: "extension_config".into(),
            database: "appdb".into(),
            schema: "public".into(),
            table: "spatial_ref_sys".into(),
            columns: vec![],
            only: false,
            condition: None,
            expected_rows: None,
            omitted: Vec::new(),
        };
        assert_eq!(
            pre_copy_sql(&m).as_deref(),
            Some("TRUNCATE \"public\".\"spatial_ref_sys\"")
        );
    }

    /// A newer source may plan an item kind this build cannot restore. Skipping
    /// it would produce a database missing exactly that data and still report a
    /// verified restore, so both preflight and the data pass refuse the plan.
    #[test]
    fn unknown_item_kind_is_rejected_at_validate_and_apply() {
        let payload = crate::model::test_fixture();
        let mut plan = crate::introspect::build_plan(&payload, "t".to_string());
        plan.items[0].kind = "large_object".to_string();

        // The check `validate` runs before probing the destination.
        let err = check_item_kinds(&plan).expect_err("unknown kind");
        assert!(
            matches!(&err, BackupError::PlanRejected(m) if m == "unknown postgres item kind large_object"),
            "unexpected error: {err}"
        );
        // The same check on the apply path, so an older binary handed the plan
        // by a peer that skipped preflight still refuses it.
        let err = item_metas(&plan).expect_err("unknown kind");
        assert!(matches!(err, BackupError::PlanRejected(_)), "{err}");

        // Both kinds this build does restore are accepted.
        plan.items[0].kind = "extension_config".to_string();
        check_item_kinds(&plan).expect("extension_config is restorable");
    }

    #[test]
    fn item_metas_indexes_table_items_by_id() {
        let payload = crate::model::test_fixture();
        let bp = crate::introspect::build_plan(&payload, "t".to_string());
        let metas = item_metas(&bp).expect("known item kinds");
        assert_eq!(metas.len(), 1);
        let m = metas.get(&0).expect("item 0");
        assert_eq!(m.database, "appdb");
        assert_eq!(m.schema, "app");
        assert_eq!(m.table, "accounts");
        assert_eq!(m.columns, vec!["id".to_string(), "email".to_string()]);
    }

    #[test]
    fn existing_database_blocks_unless_overwrite() {
        let payload = crate::model::test_fixture();
        let mut p = probe(16, true, true, true);
        p.existing_databases.insert("appdb".to_string());

        let blocked = assess(&payload, &p, false, 0, ExtensionVersionPolicy::Source);
        assert!(!blocked.ok, "existing db must block without --overwrite");
        assert!(blocked
            .checks
            .iter()
            .any(|c| c.name == "database:appdb" && !c.passed));

        let allowed = assess(&payload, &p, true, 0, ExtensionVersionPolicy::Source);
        assert!(
            allowed.ok,
            "--overwrite must allow restoring over existing db"
        );
    }

    /// A best-effort restore goes past a failed check, never past a guard:
    /// an existing database is replaced only with `--overwrite`.
    #[test]
    fn an_existing_database_is_a_guard_and_other_checks_are_not() {
        let payload = crate::model::test_fixture();
        let mut p = probe(16, true, true, true);
        p.existing_databases.insert("appdb".to_string());
        let blocked = assess(&payload, &p, false, 0, ExtensionVersionPolicy::Source);
        assert!(
            blocked.overridable_failures().is_none(),
            "an existing database is never gone past: {blocked:?}"
        );

        // An older destination fails a check a best-effort restore goes past.
        let older = probe(payload.server_major - 1, true, true, true);
        let preflight = assess(&payload, &older, false, 0, ExtensionVersionPolicy::Source);
        assert!(!preflight.ok);
        let overridable = preflight.overridable_failures().expect("no guard failed");
        assert!(
            overridable
                .iter()
                .any(|check| check.name == "server_version"),
            "{overridable:?}"
        );
    }

    /// The best-effort DDL records what it cannot render instead of refusing
    /// the restore; without a ledger the same payload is refused.
    #[test]
    fn best_effort_ddl_records_an_older_destination_and_goes_on() {
        let payload = crate::model::test_fixture();
        let older = payload.server_major - 1;
        crate::ddl::build_cluster_ddl(&payload, older, ExtensionVersionPolicy::Source)
            .expect_err("refused without a ledger");
        let failures = Failures::new();
        let ddl = build_cluster_ddl_tolerating(
            &payload,
            older,
            ExtensionVersionPolicy::Source,
            Some(&failures),
        )
        .expect("best effort goes on");
        assert_eq!(failures.total(), 1);
        assert!(failures.since(0).1[0].contains("server version"));
        assert_eq!(ddl.per_database.len(), payload.databases.len());
    }

    #[test]
    fn a_failed_restore_removes_only_the_databases_it_created() {
        let mut preexisting = HashSet::new();
        preexisting.insert("kept".to_string());

        let removed = databases_to_remove(["kept", "created", "also_created"], &preexisting);

        assert_eq!(
            removed,
            vec!["created", "also_created"],
            "a database the run found already present must survive its failure"
        );
    }

    #[test]
    fn a_restore_that_created_nothing_removes_nothing() {
        let preexisting: HashSet<String> = ["appdb".to_string()].into_iter().collect();

        assert!(
            databases_to_remove(["appdb"], &preexisting).is_empty(),
            "nothing was created, so nothing may be dropped"
        );
    }
}
