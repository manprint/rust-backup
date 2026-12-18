//! Read-only catalog introspection (plan Phase 2.2).
//!
//! Builds a [`PgPlanPayload`] from `pg_catalog`, then a self-contained
//! [`BackupPlan`] from it. Strictly read-only: only `SELECT`/catalog-function
//! calls — never anything that mutates the source (I-IMMUT).
//!
//! Robustness choices:
//! - Cast everything to `text`/`int8`/`int4`/`bool`/`text[]` in SQL, so Rust-side
//!   type mapping is trivial and version-independent.
//! - Lean on the server's own DDL emitters (`pg_get_constraintdef`,
//!   `pg_get_indexdef`, `pg_get_viewdef`, `pg_get_functiondef`, `format_type`,
//!   `pg_get_expr`, `pg_get_partkeydef`) instead of hand-reconstructing DDL.
//! - `left(nspname,3) <> 'pg_'` to skip system schemas (no `LIKE`-escape pitfalls).
//! - Version-branch the few catalog columns that differ across 10 and newer
//!   (`attgenerated` is 12+, `prokind` is 11+, database locale metadata is
//!   provider-aware in 15+ and renamed in 17).
//! - Exclude extension-owned objects from DDL (recreated by `CREATE EXTENSION`).
//!
//! NOTE: the live introspection is validated against a real server via the e2e
//! script `e2e/postgres_introspect.sh` (Docker) — it cannot run in a DB-less CI.
//! The pure pieces (`build_plan`, `now_rfc3339`) have unit tests that always run.

use std::collections::{BTreeMap, HashMap, HashSet};

use rb_core::error::{BackupError, Phase, Result};
use rb_core::plan::{BackupMode, BackupPlan, IntegritySpec, PlanItem, PLAN_FORMAT_VERSION};

use crate::connect::{ReadOnlyClient, SourcePool};
use crate::ddl::quote_qualified;
use crate::immutability::RowsKey;
use crate::model::*;
use crate::PostgresParams;

/// Tag a read failure with the introspection step it came from. The cause is
/// whatever the read-only client returned (a driver error, or the I-IMMUT
/// guard refusing a statement).
fn analyze_err(ctx: &str, e: BackupError) -> BackupError {
    BackupError::phase_src(Phase::Analyze, format!("introspect: {ctx}"), e)
}

/// Connect read-only and build the full cluster payload: cluster-global roles /
/// memberships / tablespaces, then each target database's object tree.
pub async fn introspect_cluster(pool: &SourcePool) -> Result<PgPlanPayload> {
    let params = pool.params();
    let (server_version, server_major, roles, memberships, tablespaces, names) = {
        let boot = pool.get(None).await?;
        let roles = gather_roles(&boot.client).await?;
        let memberships = gather_memberships(&boot.client, boot.server_major).await?;
        let tablespaces = gather_tablespaces(&boot.client).await?;
        let names = target_database_names(params, &boot.client).await?;
        (
            boot.server_version.clone(),
            boot.server_major,
            roles,
            memberships,
            tablespaces,
            names,
        )
    };
    let mut databases = {
        // The guard is taken again rather than held across the block above:
        // one pool call at a time is what keeps `SourcePool` deadlock-free.
        let boot = pool.get(None).await?;
        gather_databases_meta(&boot.client, &names, server_major).await?
    };

    // Per-database trees require a connection to each database.
    for db in &mut databases {
        let conn = pool.get(Some(&db.name)).await?;
        db.extensions = gather_extensions(&conn.client, server_major).await?;
        db.extension_configs = gather_extension_configs(&conn.client).await?;
        db.schemas = gather_schemas(&conn.client, server_major).await?;
        // The refusal belongs to the source's analysis; see
        // `SourcePool::read_back`.
        if !pool.is_read_back() {
            let unsupported =
                find_unsupported_objects(&conn.client, &db.name, server_major).await?;
            report_unsupported(unsupported, params.allow_unsupported_objects)?;
        }
    }

    Ok(PgPlanPayload {
        server_version,
        server_major,
        roles,
        memberships,
        tablespaces,
        databases,
        catalog_rendering: crate::model::CATALOG_RENDERING,
    })
}

// --- cluster-global ----------------------------------------------------------

async fn gather_roles(client: &ReadOnlyClient) -> Result<Vec<PgRole>> {
    let rows = client
        .query(
            "SELECT r.rolname::text, r.rolsuper, r.rolcreatedb, r.rolcreaterole, \
                    r.rolinherit, r.rolcanlogin, r.rolreplication, r.rolbypassrls, \
                    r.rolconnlimit, r.rolvaliduntil::text, r.rolconfig, \
                    pg_catalog.shobj_description(r.oid, 'pg_authid')::text \
             FROM pg_catalog.pg_roles r \
             WHERE left(r.rolname, 3) <> 'pg_' \
             ORDER BY r.rolcanlogin, r.rolname",
            &[],
        )
        .await
        .map_err(|e| analyze_err("roles", e))?;
    Ok(rows
        .iter()
        .map(|r| PgRole {
            name: r.get(0),
            superuser: r.get(1),
            createdb: r.get(2),
            createrole: r.get(3),
            inherit: r.get(4),
            login: r.get(5),
            replication: r.get(6),
            bypassrls: r.get(7),
            connlimit: r.get(8),
            valid_until: r.get(9),
            config: r.get::<_, Option<Vec<String>>>(10).unwrap_or_default(),
            comment: r.get(11),
        })
        .collect())
}

/// PostgreSQL 16 gave each grant its own `INHERIT` and `SET` options. Reading
/// only `admin_option` restored `GRANT admin TO app WITH INHERIT FALSE` as a
/// plain grant — which inherits — so the copy held wider privileges than the
/// source.
pub(crate) fn membership_options_projection(server_major: u32) -> &'static str {
    if server_major >= 16 {
        "am.inherit_option, am.set_option"
    } else {
        "NULL::boolean, NULL::boolean"
    }
}

async fn gather_memberships(
    client: &ReadOnlyClient,
    server_major: u32,
) -> Result<Vec<PgMembership>> {
    let sql = format!(
        "SELECT g.rolname::text, m.rolname::text, am.admin_option, {} \
         FROM pg_catalog.pg_auth_members am \
         JOIN pg_catalog.pg_roles g ON g.oid = am.roleid \
         JOIN pg_catalog.pg_roles m ON m.oid = am.member \
         WHERE left(g.rolname, 3) <> 'pg_' AND left(m.rolname, 3) <> 'pg_' \
         ORDER BY 1, 2",
        membership_options_projection(server_major)
    );
    let rows = client
        .query(&sql, &[])
        .await
        .map_err(|e| analyze_err("memberships", e))?;
    Ok(rows
        .iter()
        .map(|r| PgMembership {
            role: r.get(0),
            member: r.get(1),
            admin_option: r.get(2),
            inherit_option: r.get(3),
            set_option: r.get(4),
        })
        .collect())
}

async fn gather_tablespaces(client: &ReadOnlyClient) -> Result<Vec<PgTablespace>> {
    let rows = client
        .query(
            "SELECT t.spcname::text, pg_catalog.pg_get_userbyid(t.spcowner)::text, \
                    pg_catalog.pg_tablespace_location(t.oid)::text \
             FROM pg_catalog.pg_tablespace t \
             WHERE t.spcname NOT IN ('pg_default', 'pg_global') \
             ORDER BY t.spcname",
            &[],
        )
        .await
        .map_err(|e| analyze_err("tablespaces", e))?;
    Ok(rows
        .iter()
        .map(|r| PgTablespace {
            name: r.get(0),
            owner: r.get(1),
            location: r.get::<_, Option<String>>(2).unwrap_or_default(),
        })
        .collect())
}

async fn target_database_names(
    params: &PostgresParams,
    client: &ReadOnlyClient,
) -> Result<Vec<String>> {
    if let Some(db) = &params.database {
        return Ok(vec![db.clone()]);
    }
    let rows = client
        .query(
            "SELECT datname::text FROM pg_catalog.pg_database \
             WHERE datallowconn AND NOT datistemplate ORDER BY datname",
            &[],
        )
        .await
        .map_err(|e| analyze_err("list databases", e))?;
    Ok(rows.iter().map(|r| r.get::<_, String>(0)).collect())
}

/// Catalog projection normalized to provider / provider-locale / ICU-rules.
/// Keep this aligned with PostgreSQL's own `pg_dump` version branches.
fn database_locale_projection(server_major: u32) -> &'static str {
    if server_major >= 17 {
        "d.datlocprovider::text, d.datlocale::text, d.daticurules::text"
    } else if server_major >= 16 {
        "d.datlocprovider::text, d.daticulocale::text, d.daticurules::text"
    } else if server_major >= 15 {
        "d.datlocprovider::text, d.daticulocale::text, NULL::text"
    } else {
        "'c'::text, NULL::text, NULL::text"
    }
}

/// `ALTER ROLE r IN DATABASE d SET …` rows (`setrole <> 0`), per database and
/// role. Only the database-wide row (`setrole = 0`) used to be read, so a
/// per-role setting inside a database — a role's `search_path` in one database
/// — was dropped without a word.
async fn gather_database_role_settings(
    client: &ReadOnlyClient,
    names: &[String],
) -> Result<HashMap<String, BTreeMap<String, Vec<String>>>> {
    let rows = client
        .query(
            "SELECT d.datname::text, r.rolname::text, s.setconfig \
             FROM pg_catalog.pg_db_role_setting s \
             JOIN pg_catalog.pg_database d ON d.oid = s.setdatabase \
             JOIN pg_catalog.pg_roles r ON r.oid = s.setrole \
             WHERE d.datname = ANY($1) AND left(r.rolname, 3) <> 'pg_' \
             ORDER BY 1, 2",
            &[&names],
        )
        .await
        .map_err(|e| analyze_err("database role settings", e))?;
    let mut settings: HashMap<String, BTreeMap<String, Vec<String>>> = HashMap::new();
    for r in &rows {
        let config = r.get::<_, Option<Vec<String>>>(2).unwrap_or_default();
        if !config.is_empty() {
            settings
                .entry(r.get(0))
                .or_default()
                .insert(r.get(1), config);
        }
    }
    Ok(settings)
}

fn parse_locale_provider(value: &str) -> Result<PgLocaleProvider> {
    match value {
        "c" => Ok(PgLocaleProvider::Libc),
        "i" => Ok(PgLocaleProvider::Icu),
        "b" => Ok(PgLocaleProvider::Builtin),
        other => Err(BackupError::phase(
            Phase::Analyze,
            format!("introspect: unsupported database locale provider {other:?}"),
        )),
    }
}

async fn gather_databases_meta(
    client: &ReadOnlyClient,
    names: &[String],
    server_major: u32,
) -> Result<Vec<PgDatabase>> {
    let locale_projection = database_locale_projection(server_major);
    let sql = format!(
        "SELECT d.datname::text, pg_catalog.pg_get_userbyid(d.datdba)::text, \
                pg_catalog.pg_encoding_to_char(d.encoding)::text, \
                d.datcollate::text, d.datctype::text, {locale_projection}, \
                ts.spcname::text, d.datconnlimit, d.datallowconn, d.datistemplate, \
                pg_catalog.shobj_description(d.oid, 'pg_database')::text, \
                (SELECT s.setconfig FROM pg_catalog.pg_db_role_setting s \
                    WHERE s.setdatabase = d.oid AND s.setrole = 0), \
                d.datacl::text[] \
         FROM pg_catalog.pg_database d \
         LEFT JOIN pg_catalog.pg_tablespace ts \
            ON ts.oid = d.dattablespace AND ts.spcname <> 'pg_default' \
         WHERE d.datname = ANY($1) \
         ORDER BY d.datname"
    );
    let rows = client
        .query(&sql, &[&names])
        .await
        .map_err(|e| analyze_err("databases", e))?;
    let mut role_config = gather_database_role_settings(client, names).await?;
    rows.iter()
        .map(|r| {
            let locale_provider = parse_locale_provider(&r.get::<_, String>(5))?;
            Ok(PgDatabase {
                name: r.get(0),
                owner: r.get(1),
                encoding: r.get(2),
                collate: r.get(3),
                ctype: r.get(4),
                locale_provider: Some(locale_provider),
                provider_locale: r.get(6),
                icu_rules: r.get(7),
                tablespace: r.get(8),
                connlimit: r.get(9),
                allow_connections: r.get(10),
                is_template: r.get(11),
                comment: r.get(12),
                config: r.get::<_, Option<Vec<String>>>(13).unwrap_or_default(),
                role_config: role_config
                    .remove(&r.get::<_, String>(0))
                    .unwrap_or_default(),
                acl: r.get::<_, Option<Vec<String>>>(14).unwrap_or_default(),
                extensions: Vec::new(),
                extension_configs: Vec::new(),
                schemas: Vec::new(),
            })
        })
        .collect()
}

// --- per-database ------------------------------------------------------------

/// Every plain function an extension owns, with the attributes that can drift
/// from the packaged definition. Columns: extension, then the fields of
/// [`PgExtensionFunction`] in order, `prosrc` last. Shared with the
/// destination, which reads its own freshly created extensions through it.
pub(crate) fn extension_functions_sql(major: u32) -> String {
    // Aggregates and window functions are not `ALTER FUNCTION` targets;
    // `prokind` exists on pg 11+.
    let kind_filter = if major >= 11 {
        "p.prokind = 'f'"
    } else {
        "NOT p.proisagg AND NOT p.proiswindow"
    };
    format!(
        "SELECT e.extname::text, n.nspname::text, p.proname::text, \
                pg_catalog.pg_get_function_identity_arguments(p.oid)::text, \
                p.provolatile::text, p.proisstrict, p.prosecdef, p.proleakproof, \
                p.proparallel::text, p.procost::text, p.prorows::text, \
                p.proconfig::text[], p.prosrc::text \
         FROM pg_catalog.pg_proc p \
         JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
         JOIN pg_catalog.pg_depend d ON d.classid = 'pg_catalog.pg_proc'::regclass \
              AND d.objid = p.oid AND d.deptype = 'e' \
              AND d.refclassid = 'pg_catalog.pg_extension'::regclass \
         JOIN pg_catalog.pg_extension e ON e.oid = d.refobjid \
         WHERE {kind_filter} \
         ORDER BY 1, 2, 3, 4"
    )
}

/// Decode the rows of [`extension_functions_sql`] into `(extension, function)`.
pub(crate) fn extension_functions_from_rows(
    rows: &[tokio_postgres::Row],
) -> Vec<(String, PgExtensionFunction)> {
    rows.iter()
        .map(|r| {
            let body: Option<String> = r.get(12);
            let hash = blake3::hash(body.unwrap_or_default().as_bytes()).to_hex();
            (
                r.get(0),
                PgExtensionFunction {
                    schema: r.get(1),
                    name: r.get(2),
                    signature: r.get(3),
                    volatility: r.get(4),
                    strict: r.get(5),
                    security_definer: r.get(6),
                    leakproof: r.get(7),
                    parallel: r.get(8),
                    cost: r.get(9),
                    rows: r.get(10),
                    config: r.get::<_, Option<Vec<String>>>(11).unwrap_or_default(),
                    body: hash.as_str()[..16].to_string(),
                },
            )
        })
        .collect()
}

async fn gather_extensions(client: &ReadOnlyClient, major: u32) -> Result<Vec<PgExtension>> {
    let function_rows = client
        .query(&extension_functions_sql(major), &[])
        .await
        .map_err(|e| analyze_err("extension functions", e))?;
    let mut functions: HashMap<String, Vec<PgExtensionFunction>> = HashMap::new();
    for (extension, function) in extension_functions_from_rows(&function_rows) {
        functions.entry(extension).or_default().push(function);
    }
    let rows = client
        .query(
            "SELECT e.extname::text, e.extversion::text, n.nspname::text \
             FROM pg_catalog.pg_extension e \
             JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace \
             ORDER BY e.extname",
            &[],
        )
        .await
        .map_err(|e| analyze_err("extensions", e))?;
    Ok(rows
        .iter()
        .map(|r| {
            let name: String = r.get(0);
            PgExtension {
                functions: Some(functions.remove(&name).unwrap_or_default()),
                name,
                version: r.get(1),
                schema: r.get(2),
            }
        })
        .collect())
}

/// Relations registered with `pg_extension_config_dump`. `pg_dump` copies the
/// rows of these relations that match the registered condition; everything else
/// the extension owns is recreated by `CREATE EXTENSION`. Skipping them loses
/// real user data — a custom PostGIS `spatial_ref_sys` row, a tuned
/// configuration table — with nothing in the catalog read-back to notice.
async fn gather_extension_configs(client: &ReadOnlyClient) -> Result<Vec<PgExtensionConfig>> {
    let rows = client
        .query(
            "SELECT e.extname::text, n.nspname::text, c.relname::text, \
                    nullif(u.cond, '')::text, (c.relpages::int8 * 8192) \
             FROM pg_catalog.pg_extension e \
             CROSS JOIN LATERAL unnest(e.extconfig, e.extcondition) AS u(reloid, cond) \
             JOIN pg_catalog.pg_class c ON c.oid = u.reloid \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             ORDER BY 1, 2, 3",
            &[],
        )
        .await
        .map_err(|e| analyze_err("extension configuration tables", e))?;
    Ok(rows
        .iter()
        .map(|r| PgExtensionConfig {
            expected_rows: None,
            extension: r.get(0),
            schema: r.get(1),
            table: r.get(2),
            condition: r.get(3),
            estimated_bytes: r.get(4),
        })
        .collect())
}

/// Build the full schema tree for the connected database.
async fn gather_schemas(client: &ReadOnlyClient, major: u32) -> Result<Vec<PgSchema>> {
    // Schemas (ordered) + name→index map.
    let schema_rows = client
        .query(
            "SELECT n.nspname::text, pg_catalog.pg_get_userbyid(n.nspowner)::text, \
                    pg_catalog.obj_description(n.oid, 'pg_namespace')::text, n.nspacl::text[] \
             FROM pg_catalog.pg_namespace n \
             WHERE n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
             ORDER BY n.nspname",
            &[],
        )
        .await
        .map_err(|e| analyze_err("schemas", e))?;
    let mut schemas: Vec<PgSchema> = Vec::with_capacity(schema_rows.len());
    let mut index: HashMap<String, usize> = HashMap::new();
    for r in &schema_rows {
        let name: String = r.get(0);
        index.insert(name.clone(), schemas.len());
        schemas.push(PgSchema {
            name,
            owner: r.get(1),
            comment: r.get(2),
            acl: r.get::<_, Option<Vec<String>>>(3).unwrap_or_default(),
            tables: Vec::new(),
            sequences: Vec::new(),
            views: Vec::new(),
            functions: Vec::new(),
        });
    }

    // Batched per-relation detail, bucketed by table oid.
    let mut columns = gather_columns(client, major).await?;
    let mut constraints = gather_constraints(client).await?;
    let mut indexes = gather_indexes(client).await?;

    for (oid, schema_name, mut table) in gather_tables(client).await? {
        table.columns = columns.remove(&oid).unwrap_or_default();
        table.constraints = constraints.remove(&oid).unwrap_or_default();
        table.indexes = indexes.remove(&oid).unwrap_or_default();
        if let Some(&i) = index.get(&schema_name) {
            schemas[i].tables.push(table);
        }
    }
    for (schema_name, seq) in gather_sequences(client).await? {
        if let Some(&i) = index.get(&schema_name) {
            schemas[i].sequences.push(seq);
        }
    }
    for (oid, schema_name, mut view) in gather_views(client).await? {
        view.indexes = indexes.remove(&oid).unwrap_or_default();
        if let Some(&i) = index.get(&schema_name) {
            schemas[i].views.push(view);
        }
    }
    for (schema_name, func) in gather_functions(client, major).await? {
        if let Some(&i) = index.get(&schema_name) {
            schemas[i].functions.push(func);
        }
    }

    Ok(schemas)
}

/// Returns `(table_oid, schema_name, table)` — oid/schema used only for assembly.
async fn gather_tables(client: &ReadOnlyClient) -> Result<Vec<(i64, String, PgTable)>> {
    let rows = client
        .query(
            "SELECT c.oid::int8, n.nspname::text, c.relname::text, \
                    pg_catalog.pg_get_userbyid(c.relowner)::text, \
                    c.relpersistence::text, c.relkind::text, c.relacl::text[], \
                    pg_catalog.obj_description(c.oid, 'pg_class')::text, c.reloptions, \
                    (SELECT spc.spcname::text FROM pg_catalog.pg_tablespace spc \
                        WHERE spc.oid = c.reltablespace AND spc.spcname <> 'pg_default'), \
                    CASE WHEN c.relkind = 'p' THEN pg_catalog.pg_get_partkeydef(c.oid) END, \
                    c.relispartition, \
                    CASE WHEN c.relispartition \
                         THEN pg_catalog.pg_get_expr(c.relpartbound, c.oid, true) END, \
                    CASE WHEN c.relispartition THEN ( \
                         SELECT (pn.nspname || '.' || pc.relname)::text \
                         FROM pg_catalog.pg_inherits i \
                         JOIN pg_catalog.pg_class pc ON pc.oid = i.inhparent \
                         JOIN pg_catalog.pg_namespace pn ON pn.oid = pc.relnamespace \
                         WHERE i.inhrelid = c.oid) END, \
                    CASE WHEN NOT c.relispartition THEN ( \
                         SELECT array_agg((pn.nspname || '.' || pc.relname)::text \
                                          ORDER BY pn.nspname, pc.relname) \
                         FROM pg_catalog.pg_inherits i \
                         JOIN pg_catalog.pg_class pc ON pc.oid = i.inhparent \
                         JOIN pg_catalog.pg_namespace pn ON pn.oid = pc.relnamespace \
                         WHERE i.inhrelid = c.oid) END, \
                    c.reltuples::int8, pg_catalog.pg_total_relation_size(c.oid)::int8 \
             FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relkind IN ('r', 'p') \
               AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
                                  WHERE d.objid = c.oid AND d.deptype = 'e') \
             ORDER BY n.nspname, c.relname",
            &[],
        )
        .await
        .map_err(|e| analyze_err("tables", e))?;
    Ok(rows
        .iter()
        .map(|r| {
            let oid: i64 = r.get(0);
            let schema: String = r.get(1);
            let partition_parent: Option<String> = r.get(13);
            let partition_bound: Option<String> = r.get(12);
            let partition_of = partition_parent.map(|parent| PgPartitionOf {
                parent,
                bound: partition_bound.unwrap_or_default(),
            });
            let table = PgTable {
                expected_rows: None,
                schema: schema.clone(),
                name: r.get(2),
                owner: r.get(3),
                persistence: r.get(4),
                kind: r.get(5),
                columns: Vec::new(),
                constraints: Vec::new(),
                indexes: Vec::new(),
                acl: r.get::<_, Option<Vec<String>>>(6).unwrap_or_default(),
                comment: r.get(7),
                reloptions: r.get::<_, Option<Vec<String>>>(8).unwrap_or_default(),
                tablespace: r.get(9),
                partition_key: r.get(10),
                partition_of,
                inherits: r.get::<_, Option<Vec<String>>>(14).unwrap_or_default(),
                estimated_rows: r.get(15),
                estimated_bytes: r.get(16),
            };
            (oid, schema, table)
        })
        .collect())
}

async fn gather_columns(
    client: &ReadOnlyClient,
    major: u32,
) -> Result<HashMap<i64, Vec<PgColumn>>> {
    // `attgenerated` exists only on pg 12+. On 10/11 there are no generated
    // columns, so `default` is always the attrdef expr and `generated` is NULL.
    let (default_expr, generated_expr) = if major >= 12 {
        (
            "CASE WHEN a.attgenerated = '' THEN pg_catalog.pg_get_expr(ad.adbin, ad.adrelid) END",
            "CASE WHEN a.attgenerated = 's' THEN pg_catalog.pg_get_expr(ad.adbin, ad.adrelid) END",
        )
    } else {
        ("pg_catalog.pg_get_expr(ad.adbin, ad.adrelid)", "NULL::text")
    };
    let sql = format!(
        "SELECT a.attrelid::int8, a.attname::text, a.attnum::int4, \
                pg_catalog.format_type(a.atttypid, a.atttypmod)::text, a.attnotnull, \
                {default_expr}, \
                CASE WHEN a.attidentity = '' THEN NULL ELSE a.attidentity::text END, \
                {generated_expr}, \
                CASE WHEN a.attcollation <> 0 AND a.attcollation <> t.typcollation \
                     THEN (SELECT co.collname::text FROM pg_catalog.pg_collation co \
                              WHERE co.oid = a.attcollation) END, \
                a.attislocal, \
                pg_catalog.col_description(a.attrelid, a.attnum)::text \
         FROM pg_catalog.pg_attribute a \
         JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         JOIN pg_catalog.pg_type t ON t.oid = a.atttypid \
         LEFT JOIN pg_catalog.pg_attrdef ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum \
         WHERE c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped \
           AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
         ORDER BY a.attrelid, a.attnum"
    );
    let rows = client
        .query(&sql, &[])
        .await
        .map_err(|e| analyze_err("columns", e))?;
    let mut map: HashMap<i64, Vec<PgColumn>> = HashMap::new();
    for r in &rows {
        let oid: i64 = r.get(0);
        map.entry(oid).or_default().push(PgColumn {
            name: r.get(1),
            ordinal: r.get(2),
            type_name: r.get(3),
            not_null: r.get(4),
            default: r.get(5),
            identity: r.get(6),
            generated: r.get(7),
            collation: r.get(8),
            local: r.get(9),
            comment: r.get(10),
        });
    }
    Ok(map)
}

const CONSTRAINTS_QUERY: &str = "SELECT con.conrelid::int8, con.conname::text, con.contype::text, \
            pg_catalog.pg_get_constraintdef(con.oid, true)::text, \
            CASE WHEN con.contype = 'f' THEN \
                 (SELECT (fn.nspname || '.' || fc.relname)::text \
                  FROM pg_catalog.pg_class fc \
                  JOIN pg_catalog.pg_namespace fn ON fn.oid = fc.relnamespace \
                  WHERE fc.oid = con.confrelid) END, \
            pg_catalog.obj_description(con.oid, 'pg_constraint')::text, \
            con.convalidated, con.condeferrable, con.condeferred \
     FROM pg_catalog.pg_constraint con \
     JOIN pg_catalog.pg_class c ON c.oid = con.conrelid \
     JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
     WHERE c.relkind IN ('r', 'p') \
       AND con.contype IN ('p', 'u', 'f', 'c', 'x') \
       AND con.conislocal \
       AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
     ORDER BY con.conrelid, con.conname";

async fn gather_constraints(client: &ReadOnlyClient) -> Result<HashMap<i64, Vec<PgConstraint>>> {
    let rows = client
        .query(CONSTRAINTS_QUERY, &[])
        .await
        .map_err(|e| analyze_err("constraints", e))?;
    let mut map: HashMap<i64, Vec<PgConstraint>> = HashMap::new();
    for r in &rows {
        let oid: i64 = r.get(0);
        map.entry(oid).or_default().push(PgConstraint {
            name: r.get(1),
            kind: r.get(2),
            definition: r.get(3),
            references: r.get(4),
            comment: r.get(5),
            validated: r.get(6),
            deferrable: r.get(7),
            initially_deferred: r.get(8),
        });
    }
    Ok(map)
}

async fn gather_indexes(client: &ReadOnlyClient) -> Result<HashMap<i64, Vec<PgIndex>>> {
    let rows = client
        .query(
            "SELECT i.indrelid::int8, ic.relname::text, \
                    pg_catalog.pg_get_indexdef(i.indexrelid, 0, true)::text, \
                    i.indisprimary, i.indisunique, (con.oid IS NOT NULL), \
                    pg_catalog.obj_description(i.indexrelid, 'pg_class')::text, \
                    (SELECT (pin.nspname || '.' || pic.relname)::text \
                     FROM pg_catalog.pg_inherits ii \
                     JOIN pg_catalog.pg_class pic ON pic.oid = ii.inhparent \
                     JOIN pg_catalog.pg_namespace pin ON pin.oid = pic.relnamespace \
                     WHERE ii.inhrelid = i.indexrelid) \
             FROM pg_catalog.pg_index i \
             JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid \
             JOIN pg_catalog.pg_class c ON c.oid = i.indrelid \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             LEFT JOIN pg_catalog.pg_constraint con ON con.conindid = i.indexrelid \
             WHERE c.relkind IN ('r', 'p', 'm') \
               AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
             ORDER BY i.indrelid, ic.relname",
            &[],
        )
        .await
        .map_err(|e| analyze_err("indexes", e))?;
    let mut map: HashMap<i64, Vec<PgIndex>> = HashMap::new();
    for r in &rows {
        let oid: i64 = r.get(0);
        map.entry(oid).or_default().push(PgIndex {
            name: r.get(1),
            definition: r.get(2),
            is_primary: r.get(3),
            is_unique: r.get(4),
            is_constraint: r.get(5),
            comment: r.get(6),
            attach_to: r.get(7),
        });
    }
    Ok(map)
}

async fn gather_sequences(client: &ReadOnlyClient) -> Result<Vec<(String, PgSequence)>> {
    let rows = client
        .query(
            "SELECT n.nspname::text, c.relname::text, \
                    pg_catalog.pg_get_userbyid(c.relowner)::text, \
                    pg_catalog.format_type(s.seqtypid, NULL)::text, \
                    s.seqstart::int8, s.seqincrement::int8, s.seqmin::int8, s.seqmax::int8, \
                    s.seqcache::int8, s.seqcycle, pgs.last_value::int8, c.relacl::text[], \
                    pg_catalog.obj_description(c.oid, 'pg_class')::text, \
                    (SELECT (dn.nspname || '.' || dc.relname || '.' || da.attname)::text \
                        FROM pg_catalog.pg_depend d \
                        JOIN pg_catalog.pg_class dc ON dc.oid = d.refobjid \
                        JOIN pg_catalog.pg_namespace dn ON dn.oid = dc.relnamespace \
                        JOIN pg_catalog.pg_attribute da \
                          ON da.attrelid = d.refobjid AND da.attnum = d.refobjsubid \
                        WHERE d.objid = c.oid AND d.classid = 'pg_class'::regclass \
                          AND d.refclassid = 'pg_class'::regclass \
                          AND d.deptype IN ('a', 'i') AND d.refobjsubid > 0 LIMIT 1), \
                    (pg_catalog.pg_has_role(c.relowner, 'USAGE') \
                     OR pg_catalog.has_sequence_privilege(c.oid, 'SELECT,USAGE')), \
                    pg_catalog.has_sequence_privilege(c.oid, 'SELECT') \
             FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             JOIN pg_catalog.pg_sequence s ON s.seqrelid = c.oid \
             LEFT JOIN pg_catalog.pg_sequences pgs \
                ON pgs.schemaname = n.nspname AND pgs.sequencename = c.relname \
             WHERE c.relkind = 'S' \
               AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend de \
                                  WHERE de.objid = c.oid AND de.deptype = 'e') \
             ORDER BY n.nspname, c.relname",
            &[],
        )
        .await
        .map_err(|e| analyze_err("sequences", e))?;
    let mut out = Vec::with_capacity(rows.len());
    for r in &rows {
        let schema: String = r.get(0);
        let name: String = r.get(1);
        let mut seq = PgSequence {
            schema: schema.clone(),
            name: name.clone(),
            owner: r.get(2),
            data_type: r.get(3),
            start: r.get(4),
            increment: r.get(5),
            min_value: r.get(6),
            max_value: r.get(7),
            cache: r.get(8),
            cycle: r.get(9),
            last_value: None,
            is_called: false,
            acl: r.get::<_, Option<Vec<String>>>(11).unwrap_or_default(),
            comment: r.get(12),
            owned_by: r.get(13),
        };
        let readable: bool = r.get(14);
        let selectable: bool = r.get(15);
        // `pg_sequences.last_value` is NULL both for a sequence that was never
        // called AND for one this role may not read, and the recommended
        // read-only source role holds no sequence privilege at all. Silently
        // taking the second case for the first restored every sequence to its
        // START value — and the destination read-back, equally unable to tell,
        // agreed. Refuse instead of guessing.
        if !readable {
            return Err(BackupError::phase(
                Phase::Analyze,
                format!(
                    "cannot read the current value of sequence {schema}.{name}: the source role                      holds neither SELECT nor USAGE on it. Without it every restored sequence                      would silently reset to its start value. Grant it, e.g.                      `GRANT SELECT ON ALL SEQUENCES IN SCHEMA {schema} TO <source role>;`"
                ),
            ));
        }
        if selectable {
            // The sequence relation itself carries `is_called` separately from
            // `last_value`, which `pg_sequences` folds into one nullable column:
            // `setval(seq, 50, false)` is otherwise indistinguishable from a
            // fresh sequence.
            let qual = crate::ddl::quote_qualified(&schema, &name);
            let row = client
                .query_one(&format!("SELECT last_value, is_called FROM {qual}"), &[])
                .await
                .map_err(|e| analyze_err(&format!("sequence state {schema}.{name}"), e))?;
            seq.last_value = Some(row.get(0));
            seq.is_called = row.get(1);
        } else {
            let last_value: Option<i64> = r.get(10);
            seq.is_called = last_value.is_some();
            seq.last_value = last_value;
        }
        out.push((schema, seq));
    }
    Ok(out)
}

/// Returns `(view_oid, schema_name, view)`; the oid attaches matview indexes.
async fn gather_views(client: &ReadOnlyClient) -> Result<Vec<(i64, String, PgView)>> {
    let rows = client
        .query(
            "SELECT n.nspname::text, c.relname::text, \
                    pg_catalog.pg_get_userbyid(c.relowner)::text, \
                    pg_catalog.pg_get_viewdef(c.oid, true)::text, \
                    (c.relkind = 'm'), c.relacl::text[], \
                    pg_catalog.obj_description(c.oid, 'pg_class')::text, \
                    (SELECT array_agg(DISTINCT (sn.nspname || '.' || sc.relname)::text \
                                      ORDER BY (sn.nspname || '.' || sc.relname)::text) \
                     FROM pg_catalog.pg_depend dep \
                     JOIN pg_catalog.pg_rewrite rw ON rw.oid = dep.objid \
                     JOIN pg_catalog.pg_class sc ON sc.oid = dep.refobjid \
                     JOIN pg_catalog.pg_namespace sn ON sn.oid = sc.relnamespace \
                     WHERE dep.classid = 'pg_rewrite'::regclass \
                       AND dep.refclassid = 'pg_class'::regclass \
                       AND rw.ev_class = c.oid AND sc.oid <> c.oid \
                       AND sc.relkind IN ('v', 'm')), \
                    c.oid::int8, c.reloptions::text[], c.relispopulated \
             FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relkind IN ('v', 'm') \
               AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
                                  WHERE d.objid = c.oid AND d.deptype = 'e') \
             ORDER BY n.nspname, c.relname",
            &[],
        )
        .await
        .map_err(|e| analyze_err("views", e))?;
    Ok(rows
        .iter()
        .map(|r| {
            let schema: String = r.get(0);
            let view = PgView {
                expected_rows: None,
                schema: schema.clone(),
                name: r.get(1),
                owner: r.get(2),
                definition: r.get(3),
                materialized: r.get(4),
                options: r.get::<_, Option<Vec<String>>>(9).unwrap_or_default(),
                populated: r.get(10),
                indexes: Vec::new(),
                depends_on: r.get::<_, Option<Vec<String>>>(7).unwrap_or_default(),
                acl: r.get::<_, Option<Vec<String>>>(5).unwrap_or_default(),
                comment: r.get(6),
            };
            (r.get(8), schema, view)
        })
        .collect())
}

async fn gather_functions(
    client: &ReadOnlyClient,
    major: u32,
) -> Result<Vec<(String, PgFunction)>> {
    // `prokind` exists on pg 11+; on 10 use proisagg/proiswindow. Exclude
    // aggregates/window funcs (pg_get_functiondef errors on them).
    let kind_filter = if major >= 11 {
        "AND p.prokind IN ('f', 'p')"
    } else {
        "AND NOT p.proisagg AND NOT p.proiswindow"
    };
    let sql = format!(
        "SELECT n.nspname::text, p.proname::text, \
                pg_catalog.pg_get_function_identity_arguments(p.oid)::text, \
                pg_catalog.pg_get_functiondef(p.oid)::text, \
                pg_catalog.pg_get_userbyid(p.proowner)::text, p.proacl::text[], \
                pg_catalog.obj_description(p.oid, 'pg_proc')::text \
         FROM pg_catalog.pg_proc p \
         JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
         WHERE n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
           {kind_filter} \
           AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
                              WHERE d.objid = p.oid AND d.deptype = 'e') \
         ORDER BY n.nspname, p.proname"
    );
    let rows = client
        .query(&sql, &[])
        .await
        .map_err(|e| analyze_err("functions", e))?;
    Ok(rows
        .iter()
        .map(|r| {
            let schema: String = r.get(0);
            let func = PgFunction {
                schema: schema.clone(),
                name: r.get(1),
                signature: r.get(2),
                definition: r.get(3),
                owner: r.get(4),
                acl: r.get::<_, Option<Vec<String>>>(5).unwrap_or_default(),
                comment: r.get(6),
            };
            (schema, func)
        })
        .collect())
}

/// One object class this build cannot reproduce, plus the offenders found.
struct UnsupportedClass {
    /// What the class is, phrased for an operator.
    what: &'static str,
    /// Up to [`MAX_REPORTED`] example names.
    names: Vec<String>,
    /// How many were found in total.
    total: usize,
}

const MAX_REPORTED: usize = 5;

/// Probe for object classes that are absent from [`PgPlanPayload`].
///
/// Anything not in the model is invisible to `verify_catalog`, which compares
/// the source model against a re-introspection *through the same model* — so an
/// unmodelled class is lost silently and then certified as a faithful copy.
/// Each probe below is one `SELECT` over `pg_catalog`.
async fn find_unsupported_objects(
    client: &ReadOnlyClient,
    database: &str,
    major: u32,
) -> Result<Vec<UnsupportedClass>> {
    let mut found = Vec::new();
    for (what, sql) in unsupported_probes(major) {
        let rows = client
            .query(&format!("{sql} ORDER BY 1"), &[])
            .await
            .map_err(|e| analyze_err(&format!("probe {what} in {database}"), e))?;
        if rows.is_empty() {
            continue;
        }
        found.push(UnsupportedClass {
            what,
            names: rows
                .iter()
                .take(MAX_REPORTED)
                .map(|r| r.get::<_, String>(0))
                .collect(),
            total: rows.len(),
        });
    }
    Ok(found)
}

/// Object classes and per-object properties the model does not carry, found by
/// diffing `pg_dump` of a source against its certified restore. Each entry is
/// `(first major the probe applies to, what, SELECT)`; like the probes above,
/// every one ignores what an extension owns, which `CREATE EXTENSION` rebuilds.
const UNMODELLED_PROBES: &[(u32, &str, &str)] = &[
    (
        0,
        "extended statistics (CREATE STATISTICS)",
        "SELECT (n.nspname || '.' || s.stxname)::text FROM pg_catalog.pg_statistic_ext s JOIN \
         pg_catalog.pg_namespace n ON n.oid = s.stxnamespace WHERE n.nspname <> \
         'information_schema' AND left(n.nspname, 3) <> 'pg_' AND NOT EXISTS (SELECT 1 FROM \
         pg_catalog.pg_depend d WHERE d.classid = 'pg_statistic_ext'::regclass AND d.objid = \
         s.oid AND d.deptype = 'e')",
    ),
    (
        0,
        "columns with a non-default STORAGE",
        "SELECT (n.nspname || '.' || c.relname || '.' || a.attname)::text FROM \
         pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid JOIN \
         pg_catalog.pg_namespace n ON n.oid = c.relnamespace JOIN pg_catalog.pg_type t ON \
         t.oid = a.atttypid WHERE c.relkind IN ('r', 'p', 'm') AND a.attnum > 0 AND NOT \
         a.attisdropped AND a.attstorage <> t.typstorage AND n.nspname <> \
         'information_schema' AND left(n.nspname, 3) <> 'pg_' AND NOT EXISTS (SELECT 1 FROM \
         pg_catalog.pg_depend d WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid \
         AND d.deptype = 'e')",
    ),
    (
        0,
        "columns with a statistics target (SET STATISTICS)",
        "SELECT (n.nspname || '.' || c.relname || '.' || a.attname)::text FROM \
         pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid JOIN \
         pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r', 'p', \
         'm', 'i') AND a.attnum > 0 AND NOT a.attisdropped AND a.attstattarget >= 0 AND \
         n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' AND NOT EXISTS \
         (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = 'pg_class'::regclass AND \
         d.objid = c.oid AND d.deptype = 'e')",
    ),
    (
        0,
        "columns with per-column options (n_distinct)",
        "SELECT (n.nspname || '.' || c.relname || '.' || a.attname)::text FROM \
         pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid JOIN \
         pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE a.attnum > 0 AND NOT \
         a.attisdropped AND EXISTS (SELECT 1 FROM pg_catalog.unnest(a.attoptions) AS o(kv) \
         WHERE o.kv LIKE 'n_distinct%') AND n.nspname <> 'information_schema' AND \
         left(n.nspname, 3) <> 'pg_' AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
         WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e')",
    ),
    (
        14,
        "columns with an explicit COMPRESSION method",
        "SELECT (n.nspname || '.' || c.relname || '.' || a.attname)::text FROM \
         pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid JOIN \
         pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r', 'p', \
         'm') AND a.attnum > 0 AND NOT a.attisdropped AND a.attcompression IN ('p', 'l') AND \
         n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' AND NOT EXISTS \
         (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = 'pg_class'::regclass AND \
         d.objid = c.oid AND d.deptype = 'e')",
    ),
    (
        0,
        "tables with a non-default REPLICA IDENTITY",
        "SELECT (n.nspname || '.' || c.relname)::text FROM pg_catalog.pg_class c JOIN \
         pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r', 'p') \
         AND c.relreplident <> 'd' AND n.nspname <> 'information_schema' AND left(n.nspname, \
         3) <> 'pg_' AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = \
         'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e')",
    ),
    (
        0,
        "tables clustered on an index (CLUSTER ON)",
        "SELECT (n.nspname || '.' || c.relname)::text FROM pg_catalog.pg_index i JOIN \
         pg_catalog.pg_class c ON c.oid = i.indrelid JOIN pg_catalog.pg_namespace n ON n.oid \
         = c.relnamespace WHERE i.indisclustered AND n.nspname <> 'information_schema' AND \
         left(n.nspname, 3) <> 'pg_' AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
         WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e')",
    ),
    (
        0,
        "tables with TOAST storage parameters (toast.*)",
        "SELECT (n.nspname || '.' || c.relname)::text FROM pg_catalog.pg_class c JOIN \
         pg_catalog.pg_namespace n ON n.oid = c.relnamespace JOIN pg_catalog.pg_class t ON \
         t.oid = c.reltoastrelid WHERE t.reloptions IS NOT NULL AND n.nspname <> \
         'information_schema' AND left(n.nspname, 3) <> 'pg_' AND NOT EXISTS (SELECT 1 FROM \
         pg_catalog.pg_depend d WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid \
         AND d.deptype = 'e')",
    ),
    (
        0,
        "tables using a table access method other than heap",
        "SELECT (n.nspname || '.' || c.relname || ' USING ' || am.amname)::text FROM \
         pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace JOIN \
         pg_catalog.pg_am am ON am.oid = c.relam WHERE c.relkind IN ('r', 'p', 'm') AND \
         am.amname <> 'heap' AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> \
         'pg_' AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = \
         'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e')",
    ),
    (
        0,
        "view column defaults",
        "SELECT (n.nspname || '.' || c.relname || '.' || a.attname)::text FROM \
         pg_catalog.pg_attrdef ad JOIN pg_catalog.pg_attribute a ON a.attrelid = ad.adrelid \
         AND a.attnum = ad.adnum JOIN pg_catalog.pg_class c ON c.oid = ad.adrelid JOIN \
         pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind = 'v' AND \
         n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' AND NOT EXISTS \
         (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = 'pg_class'::regclass AND \
         d.objid = c.oid AND d.deptype = 'e')",
    ),
    (
        0,
        "comments on view or materialized-view columns",
        "SELECT (n.nspname || '.' || c.relname || '.' || a.attname)::text FROM \
         pg_catalog.pg_description de JOIN pg_catalog.pg_class c ON c.oid = de.objoid JOIN \
         pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = de.objsubid JOIN \
         pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE de.classoid = \
         'pg_class'::regclass AND de.objsubid > 0 AND c.relkind IN ('v', 'm') AND n.nspname \
         <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' AND NOT EXISTS (SELECT 1 \
         FROM pg_catalog.pg_depend d WHERE d.classid = 'pg_class'::regclass AND d.objid = \
         c.oid AND d.deptype = 'e')",
    ),
    (
        0,
        "disabled or replica-mode constraint triggers (DISABLE TRIGGER ALL)",
        "SELECT (n.nspname || '.' || c.relname || '.' || t.tgname)::text FROM \
         pg_catalog.pg_trigger t JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid JOIN \
         pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE t.tgisinternal AND \
         t.tgenabled <> 'O' AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> \
         'pg_' AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = \
         'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e')",
    ),
    (
        0,
        "user-defined casts",
        "SELECT (pg_catalog.format_type(ca.castsource, NULL) || ' AS ' || \
         pg_catalog.format_type(ca.casttarget, NULL))::text FROM pg_catalog.pg_cast ca WHERE \
         ca.oid >= 16384 AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid \
         = 'pg_cast'::regclass AND d.objid = ca.oid AND d.deptype = 'e')",
    ),
    (
        0,
        "user-defined operators",
        "SELECT (n.nspname || '.' || o.oprname)::text FROM pg_catalog.pg_operator o JOIN \
         pg_catalog.pg_namespace n ON n.oid = o.oprnamespace WHERE n.nspname <> \
         'information_schema' AND left(n.nspname, 3) <> 'pg_' AND NOT EXISTS (SELECT 1 FROM \
         pg_catalog.pg_depend d WHERE d.classid = 'pg_operator'::regclass AND d.objid = o.oid \
         AND d.deptype = 'e')",
    ),
    (
        0,
        "user-defined operator classes or families",
        "SELECT name FROM (SELECT ('family ' || n.nspname || '.' || f.opfname)::text AS name \
         FROM pg_catalog.pg_opfamily f JOIN pg_catalog.pg_namespace n ON n.oid = \
         f.opfnamespace WHERE n.nspname <> 'information_schema' AND left(n.nspname, 3) <> \
         'pg_' AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = \
         'pg_opfamily'::regclass AND d.objid = f.oid AND d.deptype = 'e') UNION ALL SELECT \
         ('class ' || n.nspname || '.' || oc.opcname)::text FROM pg_catalog.pg_opclass oc \
         JOIN pg_catalog.pg_namespace n ON n.oid = oc.opcnamespace WHERE n.nspname <> \
         'information_schema' AND left(n.nspname, 3) <> 'pg_' AND NOT EXISTS (SELECT 1 FROM \
         pg_catalog.pg_depend d WHERE d.classid = 'pg_opclass'::regclass AND d.objid = oc.oid \
         AND d.deptype = 'e')) AS opclasses",
    ),
    (
        0,
        "text search configurations, dictionaries, parsers or templates",
        "SELECT name FROM (SELECT ('configuration ' || n.nspname || '.' || x.cfgname)::text \
         AS name FROM pg_catalog.pg_ts_config x JOIN pg_catalog.pg_namespace n ON n.oid = \
         x.cfgnamespace WHERE n.nspname <> 'information_schema' AND left(n.nspname, 3) <> \
         'pg_' AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = \
         'pg_ts_config'::regclass AND d.objid = x.oid AND d.deptype = 'e') UNION ALL SELECT \
         ('dictionary ' || n.nspname || '.' || x.dictname)::text AS name FROM \
         pg_catalog.pg_ts_dict x JOIN pg_catalog.pg_namespace n ON n.oid = x.dictnamespace \
         WHERE n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' AND NOT \
         EXISTS (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = \
         'pg_ts_dict'::regclass AND d.objid = x.oid AND d.deptype = 'e') UNION ALL SELECT \
         ('parser ' || n.nspname || '.' || x.prsname)::text AS name FROM \
         pg_catalog.pg_ts_parser x JOIN pg_catalog.pg_namespace n ON n.oid = x.prsnamespace \
         WHERE n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' AND NOT \
         EXISTS (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = \
         'pg_ts_parser'::regclass AND d.objid = x.oid AND d.deptype = 'e') UNION ALL SELECT \
         ('template ' || n.nspname || '.' || x.tmplname)::text AS name FROM \
         pg_catalog.pg_ts_template x JOIN pg_catalog.pg_namespace n ON n.oid = \
         x.tmplnamespace WHERE n.nspname <> 'information_schema' AND left(n.nspname, 3) <> \
         'pg_' AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = \
         'pg_ts_template'::regclass AND d.objid = x.oid AND d.deptype = 'e')) AS text_search",
    ),
    (
        0,
        "user-defined conversions",
        "SELECT (n.nspname || '.' || cv.conname)::text FROM pg_catalog.pg_conversion cv JOIN \
         pg_catalog.pg_namespace n ON n.oid = cv.connamespace WHERE n.nspname <> \
         'information_schema' AND left(n.nspname, 3) <> 'pg_' AND NOT EXISTS (SELECT 1 FROM \
         pg_catalog.pg_depend d WHERE d.classid = 'pg_conversion'::regclass AND d.objid = \
         cv.oid AND d.deptype = 'e')",
    ),
    (
        0,
        "foreign-data wrappers, foreign servers or user mappings",
        "SELECT name FROM (SELECT ('wrapper ' || w.fdwname)::text AS name FROM \
         pg_catalog.pg_foreign_data_wrapper w WHERE NOT EXISTS (SELECT 1 FROM \
         pg_catalog.pg_depend d WHERE d.classid = 'pg_foreign_data_wrapper'::regclass AND \
         d.objid = w.oid AND d.deptype = 'e') UNION ALL SELECT ('server ' || s.srvname)::text \
         FROM pg_catalog.pg_foreign_server s WHERE NOT EXISTS (SELECT 1 FROM \
         pg_catalog.pg_depend d WHERE d.classid = 'pg_foreign_server'::regclass AND d.objid = \
         s.oid AND d.deptype = 'e') UNION ALL SELECT ('user mapping on ' || um.srvname)::text \
         FROM pg_catalog.pg_user_mappings um WHERE NOT EXISTS (SELECT 1 FROM \
         pg_catalog.pg_depend d WHERE d.classid = 'pg_foreign_server'::regclass AND d.objid = \
         um.srvid AND d.deptype = 'e')) AS foreign_data",
    ),
    (
        0,
        "procedural languages installed outside an extension",
        "SELECT l.lanname::text FROM pg_catalog.pg_language l WHERE l.oid >= 16384 AND NOT \
         EXISTS (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = \
         'pg_language'::regclass AND d.objid = l.oid AND d.deptype = 'e')",
    ),
    (
        0,
        "user-defined access methods",
        "SELECT am.amname::text FROM pg_catalog.pg_am am WHERE am.oid >= 16384 AND NOT EXISTS \
         (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = 'pg_am'::regclass AND \
         d.objid = am.oid AND d.deptype = 'e')",
    ),
    (
        0,
        "transforms",
        "SELECT (pg_catalog.format_type(tr.trftype, NULL) || ' LANGUAGE ' || l.lanname)::text \
         FROM pg_catalog.pg_transform tr JOIN pg_catalog.pg_language l ON l.oid = tr.trflang \
         WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = \
         'pg_transform'::regclass AND d.objid = tr.oid AND d.deptype = 'e')",
    ),
    (
        0,
        "security labels",
        "SELECT name FROM (SELECT (sl.provider || ' on ' || \
         sl.classoid::pg_catalog.regclass::text || ' ' || sl.objoid::text)::text AS name FROM \
         pg_catalog.pg_seclabel sl UNION ALL SELECT (sh.provider || ' on ' || \
         sh.classoid::pg_catalog.regclass::text || ' ' || sh.objoid::text)::text FROM \
         pg_catalog.pg_shseclabel sh) AS labels",
    ),
];

/// The probe table, pure so its shape is unit-testable without a server.
fn unsupported_probes(major: u32) -> Vec<(&'static str, &'static str)> {
    // `(what, name expression, from/where clause)`. The name expression is
    // `text`; the query is wrapped so every probe shares one code path.
    //
    // Every probe ignores objects an extension owns (`pg_depend.deptype = 'e'`).
    // The refusal exists for objects this build would have to carry itself and
    // cannot: an extension-owned one is recreated verbatim on the destination by
    // the same `CREATE EXTENSION`, so nothing is lost. PostGIS alone brings
    // three rules on `public.geometry_columns`, which would otherwise make every
    // PostGIS cluster unbackupable. A rule, a trigger and a policy carry no
    // extension edge of their own — `pg_depend` records only their auto
    // dependency on the relation — so those probes test the *relation* too.
    let mut probes: Vec<(&'static str, &'static str)> = vec![
        (
            "triggers",
            "SELECT (n.nspname || '.' || c.relname || '.' || t.tgname)::text \
             FROM pg_catalog.pg_trigger t \
             JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE NOT t.tgisinternal \
               AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
                                  WHERE d.classid = 'pg_trigger'::regclass \
                                    AND d.objid = t.oid AND d.deptype = 'e') \
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
                                  WHERE d.classid = 'pg_class'::regclass \
                                    AND d.objid = c.oid AND d.deptype = 'e')",
        ),
        (
            "row-level security policies",
            "SELECT (n.nspname || '.' || c.relname || '.' || p.polname)::text \
             FROM pg_catalog.pg_policy p \
             JOIN pg_catalog.pg_class c ON c.oid = p.polrelid \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
                                  WHERE d.classid = 'pg_policy'::regclass \
                                    AND d.objid = p.oid AND d.deptype = 'e') \
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
                                  WHERE d.classid = 'pg_class'::regclass \
                                    AND d.objid = c.oid AND d.deptype = 'e')",
        ),
        (
            "tables with row-level security enabled",
            "SELECT (n.nspname || '.' || c.relname)::text \
             FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE (c.relrowsecurity OR c.relforcerowsecurity) \
               AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
                                  WHERE d.classid = 'pg_class'::regclass \
                                    AND d.objid = c.oid AND d.deptype = 'e')",
        ),
        (
            "user-defined types (enum, domain, composite or range)",
            "SELECT (n.nspname || '.' || t.typname)::text \
             FROM pg_catalog.pg_type t \
             JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace \
             WHERE n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
               AND (t.typtype IN ('e', 'd', 'r') \
                    OR (t.typtype = 'c' AND EXISTS (SELECT 1 FROM pg_catalog.pg_class rc \
                                                    WHERE rc.oid = t.typrelid \
                                                      AND rc.relkind = 'c'))) \
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
                                  WHERE d.objid = t.oid AND d.deptype = 'e')",
        ),
        (
            "aggregate or window functions",
            "SELECT (n.nspname || '.' || p.proname)::text \
             FROM pg_catalog.pg_proc p \
             JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
             WHERE n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
               AND p.prokind IN ('a', 'w') \
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
                                  WHERE d.objid = p.oid AND d.deptype = 'e')",
        ),
        (
            "foreign tables",
            "SELECT (n.nspname || '.' || c.relname)::text \
             FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relkind = 'f' \
               AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
                                  WHERE d.classid = 'pg_class'::regclass \
                                    AND d.objid = c.oid AND d.deptype = 'e')",
        ),
        (
            "column-level privileges",
            "SELECT (n.nspname || '.' || c.relname || '.' || a.attname)::text \
             FROM pg_catalog.pg_attribute a \
             JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE a.attacl IS NOT NULL AND NOT a.attisdropped \
               AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_'",
        ),
        (
            "default privileges (ALTER DEFAULT PRIVILEGES)",
            "SELECT (COALESCE(n.nspname::text || '.', '') \
                     || pg_catalog.pg_get_userbyid(da.defaclrole)::text \
                     || ':' || da.defaclobjtype::text)::text \
             FROM pg_catalog.pg_default_acl da \
             LEFT JOIN pg_catalog.pg_namespace n ON n.oid = da.defaclnamespace",
        ),
        (
            "inheritance children whose inherited column is locally NOT NULL",
            "SELECT (n.nspname || '.' || c.relname || '.' || a.attname)::text \
             FROM pg_catalog.pg_attribute a \
             JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE a.attnotnull AND NOT a.attislocal AND a.attnum > 0 \
               AND NOT a.attisdropped AND NOT c.relispartition \
               AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid = c.oid) \
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i \
                               JOIN pg_catalog.pg_attribute pa \
                                 ON pa.attrelid = i.inhparent AND pa.attname = a.attname \
                               WHERE i.inhrelid = c.oid AND pa.attnotnull)",
        ),
        (
            "large objects",
            "SELECT lo.oid::text FROM pg_catalog.pg_largeobject_metadata lo",
        ),
        (
            "user-defined collations",
            "SELECT (n.nspname || '.' || co.collname)::text \
             FROM pg_catalog.pg_collation co \
             JOIN pg_catalog.pg_namespace n ON n.oid = co.collnamespace \
             WHERE n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
                                  WHERE d.objid = co.oid AND d.deptype = 'e')",
        ),
        (
            "rules other than a view's own _RETURN rule",
            "SELECT (n.nspname || '.' || c.relname || '.' || r.rulename)::text \
             FROM pg_catalog.pg_rewrite r \
             JOIN pg_catalog.pg_class c ON c.oid = r.ev_class \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE r.rulename <> '_RETURN' \
               AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
                                  WHERE d.classid = 'pg_rewrite'::regclass \
                                    AND d.objid = r.oid AND d.deptype = 'e') \
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
                                  WHERE d.classid = 'pg_class'::regclass \
                                    AND d.objid = c.oid AND d.deptype = 'e')",
        ),
        (
            "reg* columns, whose binary COPY representation is a raw OID that \
             names a different object on the destination",
            "SELECT (n.nspname || '.' || c.relname || '.' || a.attname || ' ' || \
                     pg_catalog.format_type(a.atttypid, a.atttypmod))::text \
             FROM pg_catalog.pg_attribute a \
             JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped \
               AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
               AND pg_catalog.format_type(a.atttypid, NULL) ~ \
                   '^reg(class|proc|procedure|type|namespace|role|oper|operator|config|dictionary|collation|database)(\\[\\])?$'",
        ),
        (
            "logical-replication publications",
            "SELECT p.pubname::text FROM pg_catalog.pg_publication p \
             WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
                                  WHERE d.classid = 'pg_publication'::regclass \
                                    AND d.objid = p.oid AND d.deptype = 'e')",
        ),
        (
            "logical-replication subscriptions",
            "SELECT s.subname::text FROM pg_catalog.pg_subscription s \
             WHERE s.subdbid = (SELECT d.oid FROM pg_catalog.pg_database d \
                                WHERE d.datname = pg_catalog.current_database())",
        ),
        (
            "event triggers",
            "SELECT e.evtname::text FROM pg_catalog.pg_event_trigger e \
             WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
                                  WHERE d.classid = 'pg_event_trigger'::regclass \
                                    AND d.objid = e.oid AND d.deptype = 'e')",
        ),
        (
            "identifiers containing a dot, which this build's qualified \
             references cannot name unambiguously",
            "SELECT name FROM ( \
               SELECT ('schema ' || n.nspname)::text AS name \
                 FROM pg_catalog.pg_namespace n \
                WHERE n.nspname LIKE '%.%' \
                  AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
               UNION ALL \
               SELECT ('relation ' || n.nspname || '.' || c.relname)::text \
                 FROM pg_catalog.pg_class c \
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                WHERE c.relname LIKE '%.%' \
                  AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
               UNION ALL \
               SELECT ('column ' || n.nspname || '.' || c.relname || '.' || a.attname)::text \
                 FROM pg_catalog.pg_attribute a \
                 JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                WHERE a.attname LIKE '%.%' AND a.attnum > 0 AND NOT a.attisdropped \
                  AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
             ) AS dotted",
        ),
    ];
    // PostgreSQL 18 catalogues every NOT NULL constraint in `pg_constraint`
    // (contype 'n'), which makes two new things expressible that this build
    // reads as a plain `attnotnull` and would therefore rebuild as a *default
    // named, validated* constraint without the read-back noticing: an
    // operator-chosen constraint name, and a NOT VALID not-null constraint
    // (which does not actually forbid existing NULLs).
    //
    // The name test is an exact comparison with the name the server would
    // choose itself, not a suffix test: `ALTER TABLE t ADD CONSTRAINT
    // other_not_null NOT NULL id` ends in `_not_null` too and would otherwise be
    // rebuilt under a different name.
    if major >= 18 {
        probes.push((
            "NOT NULL constraints that are named or NOT VALID (PostgreSQL 18+)",
            PG18_NAMED_NOT_NULL_PROBE,
        ));
    }
    probes.extend(
        UNMODELLED_PROBES
            .iter()
            .filter(|(first_major, _, _)| major >= *first_major)
            .map(|(_, what, sql)| (*what, *sql)),
    );
    // `prokind` is PostgreSQL 11+; on 10 the same split lives in two booleans.
    if major < 11 {
        for probe in &mut probes {
            if probe.0 == "aggregate or window functions" {
                probe.1 = "SELECT (n.nspname || '.' || p.proname)::text \
                           FROM pg_catalog.pg_proc p \
                           JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
                           WHERE n.nspname <> 'information_schema' \
                             AND left(n.nspname, 3) <> 'pg_' \
                             AND (p.proisagg OR p.proiswindow) \
                             AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
                                                WHERE d.objid = p.oid AND d.deptype = 'e')";
            }
        }
    }

    probes
}

/// Turn the probe result into a refusal, or a loud warning when the operator has
/// explicitly accepted a partial copy.
fn report_unsupported(found: Vec<UnsupportedClass>, allowed: bool) -> Result<()> {
    if found.is_empty() {
        return Ok(());
    }
    let detail = found
        .iter()
        .map(|class| {
            let mut names = class.names.join(", ");
            if class.total > class.names.len() {
                names.push_str(&format!(" and {} more", class.total - class.names.len()));
            }
            format!("{} ({}): {names}", class.what, class.total)
        })
        .collect::<Vec<_>>()
        .join("; ");
    if allowed {
        tracing::warn!(
            unsupported = %detail,
            "allow_unsupported_objects is set: this backup is NOT a 1:1 copy"
        );
        return Ok(());
    }
    Err(BackupError::phase(
        Phase::Analyze,
        format!(
            "this build cannot reproduce the following objects, and the catalog read-back \
             cannot detect their absence either, so the run would report a verified copy of a \
             cluster that had lost them: {detail}. Set allow_unsupported_objects=true to accept \
             a knowingly partial copy."
        ),
    ))
}

// --- row counts --------------------------------------------------------------

/// Test-only hook: shifts every counted value so the e2e can prove the
/// destination really fails on a mismatch. Read once, on the source only.
fn expected_rows_delta() -> i64 {
    std::env::var("RUST_BACKUP_PG_TEST_EXPECTED_ROWS_DELTA")
        .ok()
        .and_then(|raw| raw.parse::<i64>().ok())
        .unwrap_or(0)
}

/// The `count(*)` statement for one item's scope. `only` is the inheritance
/// parent rule the item's `COPY` uses; `condition` is an extension
/// configuration table's registered `WHERE …`.
///
/// `pg_catalog.count`, qualified: the destination counts its materialized views
/// with this statement on an admin session in the *restored* database, whose
/// search path is the source's (`ALTER DATABASE … SET search_path`), and an
/// aggregate `public.count(*)` brought along by the source would otherwise run
/// there with the destination admin's privileges. The source's own session
/// resolves either spelling in `pg_catalog` (its search path is pinned).
pub(crate) fn count_sql(schema: &str, table: &str, only: bool, condition: Option<&str>) -> String {
    let qual = quote_qualified(schema, table);
    let scope = if only { format!("ONLY {qual}") } else { qual };
    match condition {
        Some(condition) => format!("SELECT pg_catalog.count(*)::int8 FROM {scope} {condition}"),
        None => format!("SELECT pg_catalog.count(*)::int8 FROM {scope}"),
    }
}

/// Exact row counts for everything the destination must reproduce: one per
/// streamed item and one per populated materialized view.
///
/// A byte-for-byte commitment proves that what arrived is what was sent; it
/// cannot prove that nothing was left behind. The count is the other half, and
/// it is taken on the source's read-only connection during `analyze`, in
/// exactly the scope the item streams.
///
/// `known` carries the counts the pre-run immutability audit already took, in
/// the same scopes (see [`crate::immutability::Baseline`]): a relation found
/// there is not scanned again. Only populated materialized views, which the
/// audit does not read, are then counted here.
pub(crate) async fn gather_row_counts(
    pool: &SourcePool,
    payload: &mut PgPlanPayload,
    known: &HashMap<RowsKey, u64>,
) -> Result<()> {
    let delta = expected_rows_delta();
    let shift = |value: i64| Some(value.saturating_add(delta).max(0));

    for db in &mut payload.databases {
        let parents: HashSet<String> = db
            .schemas
            .iter()
            .flat_map(|s| s.tables.iter())
            .flat_map(|t| t.inherits.iter().cloned())
            .collect();
        let conn = pool.get(Some(&db.name)).await?;

        for schema in &mut db.schemas {
            for table in &mut schema.tables {
                // A partition's rows ride its parent's item, so it has no item
                // and nothing to compare a count with.
                if table.partition_of.is_some() {
                    continue;
                }
                let key = RowsKey::Table {
                    database: db.name.clone(),
                    schema: table.schema.clone(),
                    table: table.name.clone(),
                };
                if let Some(&rows) = known.get(&key) {
                    table.expected_rows = shift(i64::try_from(rows).unwrap_or(i64::MAX));
                    continue;
                }
                let qual = format!("{}.{}", table.schema, table.name);
                let only = table.kind != "p" && parents.contains(&qual);
                let sql = count_sql(&table.schema, &table.name, only, None);
                let row =
                    conn.client.query_one(&sql, &[]).await.map_err(|e| {
                        analyze_err(&format!("count rows of {qual} in {}", db.name), e)
                    })?;
                table.expected_rows = shift(row.get::<_, i64>(0));
            }
            for view in &mut schema.views {
                // Only a populated materialized view holds rows, and they are
                // produced by `REFRESH` on the destination rather than streamed.
                if !view.materialized || !view.populated {
                    continue;
                }
                let sql = count_sql(&view.schema, &view.name, false, None);
                let row = conn.client.query_one(&sql, &[]).await.map_err(|e| {
                    analyze_err(
                        &format!("count rows of {}.{} in {}", view.schema, view.name, db.name),
                        e,
                    )
                })?;
                view.expected_rows = shift(row.get::<_, i64>(0));
            }
        }

        for config in &mut db.extension_configs {
            let key = RowsKey::Config {
                database: db.name.clone(),
                schema: config.schema.clone(),
                table: config.table.clone(),
            };
            if let Some(&rows) = known.get(&key) {
                config.expected_rows = shift(i64::try_from(rows).unwrap_or(i64::MAX));
                continue;
            }
            let sql = count_sql(
                &config.schema,
                &config.table,
                false,
                config.condition.as_deref(),
            );
            let row = conn.client.query_one(&sql, &[]).await.map_err(|e| {
                analyze_err(
                    &format!(
                        "count configuration rows of {}.{} in {}",
                        config.schema, config.table, db.name
                    ),
                    e,
                )
            })?;
            config.expected_rows = shift(row.get::<_, i64>(0));
        }
    }
    Ok(())
}

// --- plan assembly (pure) ----------------------------------------------------

/// Build a self-contained [`BackupPlan`] from the payload. One data-stream item
/// per table that holds its own rows: ordinary tables and partitioned *parents*
/// (a parent `COPY` reads every partition), but NOT child partitions (their data
/// rides the parent's `COPY`, so streaming them too would duplicate rows).
pub fn build_plan(payload: &PgPlanPayload, created_at: String) -> BackupPlan {
    let mut items = Vec::new();
    let mut total: u64 = 0;
    let mut table_count = 0usize;
    for db in &payload.databases {
        let all: Vec<&PgTable> = db.schemas.iter().flat_map(|s| s.tables.iter()).collect();
        // Every table that at least one other table classically inherits from.
        let inheritance_parents: HashSet<&str> = all
            .iter()
            .flat_map(|t| t.inherits.iter().map(|p| p.as_str()))
            .collect();
        // Partition children by parent, to attribute their size to the parent.
        let mut partitions: HashMap<&str, Vec<&PgTable>> = HashMap::new();
        for t in &all {
            if let Some(p) = &t.partition_of {
                partitions.entry(p.parent.as_str()).or_default().push(t);
            }
        }
        for schema in &db.schemas {
            for table in &schema.tables {
                table_count += 1;
                if table.partition_of.is_some() {
                    continue;
                }
                // Generated columns cannot be COPY'd back in, so the COPY column
                // list (both directions) omits them.
                let cols: Vec<String> = table
                    .columns
                    .iter()
                    .filter(|c| c.generated.is_none())
                    .map(|c| c.name.clone())
                    .collect();
                let qual = format!("{}.{}", table.schema, table.name);
                // `pg_total_relation_size` of a partitioned parent excludes its
                // partitions, and the partitions are not items of their own, so
                // a multi-terabyte partitioned table reported ~0 planned bytes
                // and every progress percentage derived from it was fiction.
                let bytes = table.estimated_bytes.max(0) as u64;
                let bytes = bytes.saturating_add(partition_subtree_bytes(&qual, &partitions));
                total = total.saturating_add(bytes);
                let id = items.len() as u32;
                items.push(PlanItem {
                    id,
                    ordinal: id,
                    kind: "table".to_string(),
                    name: format!("{}.{}.{}", db.name, table.schema, table.name),
                    estimated_bytes: bytes,
                    meta: serde_json::json!({
                        "kind": "table",
                        "database": db.name,
                        "schema": table.schema,
                        "table": table.name,
                        "columns": cols,
                        "only": table.kind != "p" && inheritance_parents.contains(qual.as_str()),
                        "expected_rows": table.expected_rows,
                    }),
                });
            }
        }
        // Extension configuration tables are items of their own: their rows are
        // user data, the relation itself is created by `CREATE EXTENSION`.
        for config in &db.extension_configs {
            let bytes = config.estimated_bytes.max(0) as u64;
            total = total.saturating_add(bytes);
            let id = items.len() as u32;
            items.push(PlanItem {
                id,
                ordinal: id,
                kind: "extension_config".to_string(),
                name: format!("{}.{}.{}", db.name, config.schema, config.table),
                estimated_bytes: bytes,
                meta: serde_json::json!({
                    "kind": "extension_config",
                    "database": db.name,
                    "schema": config.schema,
                    "table": config.table,
                    "extension": config.extension,
                    "condition": config.condition,
                    "columns": Vec::<String>::new(),
                    "only": false,
                    "expected_rows": config.expected_rows,
                }),
            });
        }
    }
    let source_summary = format!(
        "PostgreSQL {} cluster: {} role(s), {} database(s), {} table(s), {} data item(s)",
        payload.server_version,
        payload.roles.len(),
        payload.databases.len(),
        table_count,
        items.len(),
    );
    BackupPlan {
        format_version: PLAN_FORMAT_VERSION,
        module: "postgres".to_string(),
        mode: BackupMode::Copy1to1,
        created_at,
        source_summary,
        items,
        estimated_bytes: total,
        integrity: IntegritySpec::default(),
        payload: serde_json::to_value(payload).unwrap_or(serde_json::Value::Null),
        segment: None,
    }
}

/// Total on-disk size of a partitioned table's whole partition tree.
///
/// Iterative (a worklist, not recursion) and visit-once, so a deep hierarchy
/// cannot exhaust the stack and a malformed cycle cannot loop forever.
fn partition_subtree_bytes(root: &str, partitions: &HashMap<&str, Vec<&PgTable>>) -> u64 {
    let mut total = 0u64;
    let mut seen: HashSet<String> = HashSet::new();
    let mut queue = vec![root.to_string()];
    while let Some(parent) = queue.pop() {
        if !seen.insert(parent.clone()) {
            continue;
        }
        for child in partitions.get(parent.as_str()).into_iter().flatten() {
            total = total.saturating_add(child.estimated_bytes.max(0) as u64);
            queue.push(format!("{}.{}", child.schema, child.name));
        }
    }
    total
}

/// Current UTC time as an RFC3339 string (`YYYY-MM-DDThh:mm:ssZ`). Implemented
/// without a date crate (Howard Hinnant's civil-from-days), so the module — not
/// the clock-free core — stamps the plan's `created_at`.
pub fn now_rfc3339() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    format_unix_rfc3339(secs)
}

fn format_unix_rfc3339(secs: u64) -> String {
    let days = (secs / 86_400) as i64;
    let rem = (secs % 86_400) as i64;
    let (h, mi, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}T{h:02}:{mi:02}:{s:02}Z")
}

/// Convert days-since-Unix-epoch to (year, month, day). Howard Hinnant's
/// `civil_from_days`, valid for the full proleptic Gregorian range.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = (if z >= 0 { z } else { z - 146_096 }) / 146_097;
    let doe = z - era * 146_097; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32; // [1, 12]
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// PostgreSQL 18 names a NOT NULL constraint with `ChooseConstraintName(table,
/// column, "not_null")`, i.e. `makeObjectName`: the label `_not_null` is always
/// kept whole and the table and column names are cut down to the remaining 53
/// bytes, the longer one first, each then clipped back to a character boundary.
/// Comparing with `left(table_column_not_null, 63)` cut the label instead, so
/// every default-named constraint on a long table+column name was refused as
/// "named". The closed form below is that loop's result: both names fit; or
/// the shorter one (≤ 26 bytes as name2, ≤ 27 as name1) stays and the other
/// gets the rest; or 27 + 26 bytes. The clip takes the most characters whose
/// bytes fit, which is what `pg_mbcliplen` does. A name with a collision
/// suffix (`_not_null1`) or one left behind by a rename is still refused: a
/// restore cannot be relied on to reproduce it.
const PG18_NAMED_NOT_NULL_PROBE: &str = "\
SELECT (n.nspname || '.' || c.relname || '.' || co.conname \
        || CASE WHEN co.convalidated THEN '' ELSE ' NOT VALID' END)::text \
FROM pg_catalog.pg_constraint co \
JOIN pg_catalog.pg_class c ON c.oid = co.conrelid \
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
WHERE co.contype = 'n' AND co.conislocal \
  AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' \
  AND (NOT co.convalidated OR co.conname::text IS DISTINCT FROM ( \
    SELECT left(c.relname::text, k1.k) || '_' || left(a.attname::text, k2.k) || '_not_null' \
    FROM pg_catalog.pg_attribute a \
    CROSS JOIN LATERAL (SELECT octet_length(c.relname::text) AS l1, \
                               octet_length(a.attname::text) AS l2) l \
    CROSS JOIN LATERAL (SELECT \
        CASE WHEN l.l1 + l.l2 <= 53 THEN l.l1 WHEN l.l2 <= 26 THEN 53 - l.l2 \
             WHEN l.l1 <= 27 THEN l.l1 ELSE 27 END AS n1, \
        CASE WHEN l.l1 + l.l2 <= 53 THEN l.l2 WHEN l.l2 <= 26 THEN l.l2 \
             WHEN l.l1 <= 27 THEN 53 - l.l1 ELSE 26 END AS n2) b \
    CROSS JOIN LATERAL (SELECT max(g) AS k FROM generate_series(0, b.n1) g \
                        WHERE octet_length(left(c.relname::text, g)) <= b.n1) k1 \
    CROSS JOIN LATERAL (SELECT max(g) AS k FROM generate_series(0, b.n2) g \
                        WHERE octet_length(left(a.attname::text, g)) <= b.n2) k2 \
    WHERE a.attrelid = co.conrelid AND a.attnum = co.conkey[1]))";

/// The `makeObjectName` loop itself, as PostgreSQL writes it: the reference the
/// probe's closed form is tested against.
#[cfg(test)]
fn make_object_name_lengths(mut name1: usize, mut name2: usize) -> (usize, usize) {
    const AVAILABLE: usize = 63 - 1 - ("not_null".len() + 1);
    while name1 + name2 > AVAILABLE {
        if name1 > name2 {
            name1 -= 1;
        } else {
            name2 -= 1;
        }
    }
    (name1, name2)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn database_locale_catalog_projection_covers_supported_majors() {
        for major in 10..=14 {
            assert_eq!(
                database_locale_projection(major),
                "'c'::text, NULL::text, NULL::text"
            );
        }
        assert_eq!(
            database_locale_projection(15),
            "d.datlocprovider::text, d.daticulocale::text, NULL::text"
        );
        assert_eq!(
            database_locale_projection(16),
            "d.datlocprovider::text, d.daticulocale::text, d.daticurules::text"
        );
        for major in 17..=19 {
            assert_eq!(
                database_locale_projection(major),
                "d.datlocprovider::text, d.datlocale::text, d.daticurules::text"
            );
        }
    }

    #[test]
    fn database_locale_provider_catalog_codes_are_strict() {
        assert_eq!(
            parse_locale_provider("c").expect("libc"),
            PgLocaleProvider::Libc
        );
        assert_eq!(
            parse_locale_provider("i").expect("icu"),
            PgLocaleProvider::Icu
        );
        assert_eq!(
            parse_locale_provider("b").expect("builtin"),
            PgLocaleProvider::Builtin
        );
        assert!(parse_locale_provider("future-provider").is_err());
    }

    /// The probe's closed form agrees with PostgreSQL's truncation loop for
    /// every pair of name lengths an identifier can have.
    #[test]
    fn pg18_not_null_name_lengths_match_make_object_name() {
        let closed_form = |l1: usize, l2: usize| {
            if l1 + l2 <= 53 {
                (l1, l2)
            } else if l2 <= 26 {
                (53 - l2, l2)
            } else if l1 <= 27 {
                (l1, 53 - l1)
            } else {
                (27, 26)
            }
        };
        for l1 in 0..=63 {
            for l2 in 0..=63 {
                assert_eq!(
                    closed_form(l1, l2),
                    make_object_name_lengths(l1, l2),
                    "table name {l1} bytes, column name {l2} bytes"
                );
            }
        }
        for clause in [
            "WHEN l.l1 + l.l2 <= 53 THEN l.l1 WHEN l.l2 <= 26 THEN 53 - l.l2",
            "WHEN l.l1 <= 27 THEN l.l1 ELSE 27 END AS n1",
            "WHEN l.l1 + l.l2 <= 53 THEN l.l2 WHEN l.l2 <= 26 THEN l.l2",
            "WHEN l.l1 <= 27 THEN 53 - l.l1 ELSE 26 END AS n2",
            "|| '_not_null'",
        ] {
            assert!(
                PG18_NAMED_NOT_NULL_PROBE.contains(clause),
                "the probe must carry the tested closed form: {clause}"
            );
        }
    }

    #[test]
    fn constraints_query_excludes_pg18_not_null_catalog_constraints() {
        assert!(CONSTRAINTS_QUERY.contains("con.contype IN ('p', 'u', 'f', 'c', 'x')"));
        assert!(!CONSTRAINTS_QUERY.contains("'n'"));
    }

    #[test]
    fn rfc3339_known_vectors() {
        assert_eq!(format_unix_rfc3339(0), "1970-01-01T00:00:00Z");
        // 1_700_000_000 = 2023-11-14T22:13:20Z
        assert_eq!(format_unix_rfc3339(1_700_000_000), "2023-11-14T22:13:20Z");
        // 1_000_000_000 = 2001-09-09T01:46:40Z
        assert_eq!(format_unix_rfc3339(1_000_000_000), "2001-09-09T01:46:40Z");
    }

    #[test]
    fn build_plan_streams_only_data_bearing_tables() {
        let payload = crate::model::test_fixture();
        let plan = build_plan(&payload, "2026-01-01T00:00:00Z".to_string());

        assert_eq!(plan.module, "postgres");
        assert_eq!(plan.format_version, PLAN_FORMAT_VERSION);
        assert_eq!(plan.mode, BackupMode::Copy1to1);
        assert_eq!(plan.created_at, "2026-01-01T00:00:00Z");

        // The fixture has one ordinary table (no partitions) → one stream item.
        assert_eq!(plan.items.len(), 1);
        let item = &plan.items[0];
        assert_eq!(item.kind, "table");
        assert_eq!(item.name, "appdb.app.accounts");
        assert_eq!(item.estimated_bytes, 81_920);
        assert_eq!(plan.estimated_bytes, 81_920);
        assert_eq!(item.meta["database"], "appdb");
        assert_eq!(item.meta["schema"], "app");
        assert_eq!(item.meta["table"], "accounts");
        assert_eq!(
            item.meta["columns"],
            serde_json::json!(["id", "email"]),
            "COPY column list omits generated columns"
        );

        // The payload roundtrips back out of the plan unchanged.
        let back: PgPlanPayload = serde_json::from_value(plan.payload).expect("payload");
        assert_eq!(back, payload);
    }

    /// The count must be taken in exactly the scope the item streams, or the
    /// comparison it feeds is meaningless: `ONLY` for an inheritance parent
    /// (whose children are their own items) and the registered condition for an
    /// extension configuration table.
    #[test]
    fn count_sql_uses_only_and_condition() {
        assert_eq!(
            count_sql("app", "accounts", false, None),
            "SELECT pg_catalog.count(*)::int8 FROM \"app\".\"accounts\""
        );
        assert_eq!(
            count_sql("app", "log", true, None),
            "SELECT pg_catalog.count(*)::int8 FROM ONLY \"app\".\"log\""
        );
        assert_eq!(
            count_sql("public", "rbtest_cfg", false, Some("WHERE k >= 1000")),
            "SELECT pg_catalog.count(*)::int8 FROM \"public\".\"rbtest_cfg\" WHERE k >= 1000"
        );
        assert_eq!(
            count_sql("public", "spatial_ref_sys", false, None),
            "SELECT pg_catalog.count(*)::int8 FROM \"public\".\"spatial_ref_sys\""
        );
    }

    /// The statements assembled at run time pass the read-only guard in the
    /// exact shape they are sent: every probe of every supported major, with
    /// the `ORDER BY` the caller appends, and every `count(*)` scope.
    #[test]
    fn assembled_statements_pass_the_read_only_guard() {
        for major in crate::connect::MIN_PG_MAJOR..=19 {
            for (what, sql) in unsupported_probes(major) {
                let sent = format!("{sql} ORDER BY 1");
                assert!(
                    crate::connect::guard_read_only(&sent).is_ok(),
                    "probe {what:?} (major {major}) refused: {sent}"
                );
            }
            let memberships = membership_options_projection(major);
            let sql =
                format!("SELECT g.rolname::text, {memberships} FROM pg_catalog.pg_auth_members am");
            assert!(crate::connect::guard_read_only(&sql).is_ok(), "{sql}");
        }
        for (only, condition) in [
            (false, None),
            (true, None),
            (false, Some("WHERE k >= 1000")),
        ] {
            let sql = count_sql("public", "t", only, condition);
            assert!(crate::connect::guard_read_only(&sql).is_ok(), "{sql}");
        }
    }

    /// An extension configuration table is a data item of its own: the relation
    /// is recreated by `CREATE EXTENSION`, its matching rows are user data.
    /// An object an extension owns is recreated verbatim by `CREATE EXTENSION`
    /// on the destination, so refusing the cluster over it would make every
    /// PostGIS database unbackupable (PostGIS defines three rules on
    /// `public.geometry_columns`) while losing nothing.
    #[test]
    fn every_unsupported_probe_ignores_extension_owned_objects() {
        // Probes over catalogs an extension cannot own: a large object, a
        // default-ACL entry, a subscription, a dotted identifier and a locally
        // NOT NULL inherited column have no `pg_depend` extension edge.
        const NOT_EXTENSION_OWNED: &[&str] = &[
            "large objects",
            "default privileges (ALTER DEFAULT PRIVILEGES)",
            "logical-replication subscriptions",
            "inheritance children whose inherited column is locally NOT NULL",
            "column-level privileges",
            "security labels",
        ];
        for major in [10, 11, 18, 19] {
            for (what, sql) in unsupported_probes(major) {
                if NOT_EXTENSION_OWNED.contains(&what) || what.starts_with("identifiers containing")
                {
                    continue;
                }
                if what.starts_with("reg* columns") || what.starts_with("NOT NULL constraints") {
                    // Both are about a *column* of an ordinary user table.
                    continue;
                }
                assert!(
                    sql.contains("deptype = 'e'"),
                    "probe {what:?} (major {major}) must ignore extension-owned objects"
                );
            }
        }
    }

    #[test]
    fn unmodelled_properties_are_probed_on_the_majors_that_have_them() {
        let names = |major| -> Vec<&'static str> {
            unsupported_probes(major).iter().map(|p| p.0).collect()
        };
        for major in [10, 13, 14, 18, 19] {
            let probes = names(major);
            for what in [
                "extended statistics (CREATE STATISTICS)",
                "columns with a non-default STORAGE",
                "tables with a non-default REPLICA IDENTITY",
                "user-defined casts",
                "security labels",
            ] {
                assert!(probes.contains(&what), "{what} missing on {major}");
            }
            let unique: std::collections::BTreeSet<_> = probes.iter().collect();
            assert_eq!(unique.len(), probes.len(), "duplicate probe on {major}");
            assert_eq!(
                probes.contains(&"columns with an explicit COMPRESSION method"),
                major >= 14,
                "attcompression exists from PostgreSQL 14"
            );
        }
    }

    /// `regdatabase` is new in PostgreSQL 19 and is, like every other `reg*`
    /// type, a raw OID in binary COPY: the destination's database of the same
    /// name has another OID. The probe is one statement for every major, so a
    /// type an older server lacks must simply never match there.
    #[test]
    fn the_reg_column_probe_names_every_oid_alias_type_up_to_postgresql_19() {
        for major in [crate::connect::MIN_PG_MAJOR, 13, 18, 19] {
            let probes = unsupported_probes(major);
            let (_, sql) = probes
                .iter()
                .find(|(what, _)| what.starts_with("reg* columns"))
                .unwrap_or_else(|| panic!("no reg* probe on {major}"));
            for alias in [
                "class",
                "proc",
                "procedure",
                "type",
                "namespace",
                "role",
                "oper",
                "operator",
                "config",
                "dictionary",
                "collation",
                "database",
            ] {
                let listed = sql
                    .split_once("'^reg(")
                    .and_then(|(_, rest)| rest.split_once(')'))
                    .map(|(names, _)| names.split('|').any(|name| name == alias));
                assert_eq!(listed, Some(true), "reg{alias} missing on {major}");
            }
            // Matched through `format_type`, never a `'regdatabase'::regtype`
            // literal, which a server older than 19 would fail to resolve.
            assert!(!sql.contains("::regtype"), "{sql}");
        }
    }

    #[test]
    fn build_plan_emits_an_extension_config_item() {
        let mut payload = crate::model::test_fixture();
        payload.databases[0].extension_configs = vec![PgExtensionConfig {
            expected_rows: None,
            extension: "rbtest".to_string(),
            schema: "public".to_string(),
            table: "rbtest_cfg".to_string(),
            condition: Some("WHERE k >= 1000".to_string()),
            estimated_bytes: 8192,
        }];
        let plan = build_plan(&payload, "x".to_string());

        assert_eq!(
            plan.items.len(),
            2,
            "the ordinary table plus the config table"
        );
        let item = &plan.items[1];
        assert_eq!(item.kind, "extension_config");
        assert_eq!(item.name, "appdb.public.rbtest_cfg");
        assert_eq!(item.estimated_bytes, 8192);
        assert_eq!(plan.estimated_bytes, 81_920 + 8192);
        assert_eq!(item.meta["kind"], "extension_config");
        assert_eq!(item.meta["database"], "appdb");
        assert_eq!(item.meta["schema"], "public");
        assert_eq!(item.meta["table"], "rbtest_cfg");
        assert_eq!(item.meta["extension"], "rbtest");
        assert_eq!(item.meta["condition"], "WHERE k >= 1000");
        // No column list: the extension owns the shape, identical on both sides.
        assert_eq!(item.meta["columns"], serde_json::json!([]));
    }

    #[test]
    fn build_plan_skips_child_partitions() {
        let mut payload = crate::model::test_fixture();
        // Add a partitioned parent + one child to the existing schema.
        let schema = &mut payload.databases[0].schemas[0];
        schema.tables.push(PgTable {
            schema: "app".to_string(),
            name: "events".to_string(),
            kind: "p".to_string(),
            partition_key: Some("RANGE (created_at)".to_string()),
            estimated_bytes: 0,
            ..Default::default()
        });
        schema.tables.push(PgTable {
            schema: "app".to_string(),
            name: "events_2026".to_string(),
            kind: "r".to_string(),
            partition_of: Some(PgPartitionOf {
                parent: "app.events".to_string(),
                bound: "FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')".to_string(),
            }),
            estimated_bytes: 4096,
            ..Default::default()
        });
        let plan = build_plan(&payload, "x".to_string());
        // accounts + events parent = 2 items; the child partition is skipped.
        let names: Vec<&str> = plan.items.iter().map(|i| i.name.as_str()).collect();
        assert_eq!(names, vec!["appdb.app.accounts", "appdb.app.events"]);
        // The parent's own `pg_total_relation_size` is ~0 — its bytes live in
        // its partitions, which are not items of their own.
        let events = &plan.items[1];
        assert_eq!(events.estimated_bytes, 4096);
        assert_eq!(plan.estimated_bytes, 81_920 + 4096);
        assert_eq!(
            events.meta["only"], false,
            "a partitioned parent must NOT be read with ONLY: all of its rows live in partitions"
        );
    }

    /// A classic inheritance child is its own data item, so the parent must be
    /// streamed with `ONLY` — otherwise the parent's item carries the child's
    /// rows too and the destination ends up with them twice.
    #[test]
    fn an_inheritance_parent_is_planned_with_only() {
        let mut payload = crate::model::test_fixture();
        let schema = &mut payload.databases[0].schemas[0];
        schema.tables.push(PgTable {
            schema: "app".to_string(),
            name: "log".to_string(),
            kind: "r".to_string(),
            estimated_bytes: 1024,
            ..Default::default()
        });
        schema.tables.push(PgTable {
            schema: "app".to_string(),
            name: "log_2025".to_string(),
            kind: "r".to_string(),
            inherits: vec!["app.log".to_string()],
            estimated_bytes: 2048,
            ..Default::default()
        });
        let plan = build_plan(&payload, "x".to_string());
        let names: Vec<&str> = plan.items.iter().map(|i| i.name.as_str()).collect();
        assert_eq!(
            names,
            vec!["appdb.app.accounts", "appdb.app.log", "appdb.app.log_2025"],
            "an inheritance child holds its own rows and is its own item"
        );
        assert_eq!(plan.items[1].meta["only"], true, "the parent reads ONLY");
        assert_eq!(
            plan.items[2].meta["only"], false,
            "the child has no children of its own"
        );
        assert_eq!(plan.items[0].meta["only"], false);
    }

    /// Deep partition trees must all be attributed to the root item.
    #[test]
    fn nested_partition_sizes_roll_up_to_the_root_item() {
        let table = |name: &str, parent: Option<&str>, kind: &str, bytes: i64| PgTable {
            schema: "app".to_string(),
            name: name.to_string(),
            kind: kind.to_string(),
            partition_of: parent.map(|p| PgPartitionOf {
                parent: p.to_string(),
                bound: "DEFAULT".to_string(),
            }),
            estimated_bytes: bytes,
            ..Default::default()
        };
        let payload = PgPlanPayload {
            databases: vec![PgDatabase {
                name: "appdb".to_string(),
                schemas: vec![PgSchema {
                    name: "app".to_string(),
                    tables: vec![
                        table("sales", None, "p", 0),
                        table("north", Some("app.sales"), "p", 0),
                        table("apple", Some("app.north"), "r", 700),
                        table("south", Some("app.sales"), "r", 300),
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let plan = build_plan(&payload, "x".to_string());
        assert_eq!(plan.items.len(), 1, "only the root is a data item");
        assert_eq!(plan.items[0].estimated_bytes, 1000);
        assert_eq!(plan.estimated_bytes, 1000);
    }
}
