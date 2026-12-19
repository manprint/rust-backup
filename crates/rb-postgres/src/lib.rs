#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)
)]

//! rust-backup PostgreSQL module.
//!
//! Logical, pure-Rust backup/restore for PostgreSQL 10+ via catalog
//! introspection + binary `COPY` streaming (no `pg_dump`). Built phase by phase
//! per `docs/plans/RUST_BACKUP_PLAN.md` §"Phase 2".

mod connect;
pub mod ddl;
mod dest;
mod immutability;
mod introspect;
mod model;
mod omit;
mod readback;
mod roles;
mod rowset;
mod source;

use connect::SourcePool;
pub use connect::{
    parse_major, PgConnection, DEFAULT_MAINTENANCE_WORK_MEM, DEFAULT_RESTORE_WORK_MEM, MIN_PG_MAJOR,
};
pub use model::PgPlanPayload;
pub use readback::{DEFAULT_VERIFY_JOBS, MAX_VERIFY_JOBS};

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use rb_core::channel::{ChunkSink, ChunkSource};
use rb_core::error::{BackupError, Phase, Result};
use rb_core::module::{BackupModule, Destination, OverwriteTarget, Source, TargetParams};
use rb_core::plan::{BackupMode, BackupPlan, Preflight};
use rb_core::verification::{RestoreEvidence, VerificationReport};

/// What to install when the destination cannot provide the exact version of an
/// extension the source has.
///
/// An extension's version is part of what it *does* — a newer one can add a
/// function the restored data depends on, an older one can lack it — so
/// installing a different version silently is a change of behaviour the catalog
/// read-back would also have to accept. The choice is therefore explicit: refuse
/// (the default), or accept the destination's default version and say so.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ExtensionVersionPolicy {
    /// Install the source's exact version; refuse the plan when the destination
    /// does not have it.
    #[default]
    Source,
    /// Install whatever version the destination defaults to, and record the
    /// difference as a deviation in the verification report.
    Default,
}

/// PostgreSQL connection parameters.
///
/// `Debug` is written by hand so the password never reaches a log line or an
/// error report.
#[derive(Clone, Serialize, Deserialize)]
pub struct PostgresParams {
    /// Host to connect to (required).
    pub host: String,

    /// Port (default 5432).
    #[serde(default = "default_pg_port")]
    pub port: u16,

    /// User for authentication (required for source; read-only recommended).
    pub user: String,

    /// Password (optional; set via PGPASSWORD if omitted).
    #[serde(default)]
    pub password: Option<String>,

    /// Database to back up (optional; if omitted, use postgres database).
    #[serde(default)]
    pub database: Option<String>,

    /// SSL mode: disable, allow, prefer, require (default: prefer).
    #[serde(default = "default_sslmode")]
    pub sslmode: String,
    /// PEM root CA used by verify-ca and verify-full.
    #[serde(default)]
    pub sslrootcert: Option<String>,

    /// Destination-only: whether to connect as an admin user (for restore).
    /// Read-only source connections do not set this.
    #[serde(default)]
    pub admin: bool,

    /// Destination-only: allow restoring over databases that already exist.
    /// Without it, preflight fails when a target database is present.
    #[serde(default)]
    pub overwrite: bool,

    /// Destination-only: which version of each source extension to install.
    /// Defaults to the source's exact version, which is refused at preflight
    /// when the destination does not carry it.
    #[serde(default)]
    pub extension_version: ExtensionVersionPolicy,

    /// Destination-only policy for a successfully refreshed materialized view
    /// whose row count differs from the source's stored count.
    #[serde(default)]
    pub matview_count_mismatch: MatviewCountMismatch,

    /// Source-only: proceed even though the cluster holds object classes this
    /// build cannot reproduce (triggers, row-level security policies,
    /// user-defined types, aggregates, foreign tables, large objects, column
    /// or default ACLs, view options, `reg*` column values).
    ///
    /// Analysis refuses such a cluster by default: the objects are absent from
    /// the plan model, so the destination cannot restore them AND the catalog
    /// read-back — which compares the same model on both sides — cannot see
    /// their absence. The run would report a verified 1:1 copy of a cluster
    /// that had silently lost, for instance, every RLS policy. Setting this
    /// accepts a knowingly partial copy; the run then logs exactly what it
    /// leaves behind.
    #[serde(default)]
    pub allow_unsupported_objects: bool,

    /// Both sides: hot backup of a source that stays online.
    ///
    /// Source: each database is read through one `REPEATABLE READ, READ ONLY`
    /// transaction, so the catalog, the sequence values, the row counts and
    /// every `COPY` see a single consistent state even while the application
    /// writes; the session skips the immutability audit, which a live source
    /// fails by construction. The plan is marked
    /// [`BackupMode::HotSnapshot`].
    ///
    /// Destination: accepts such a plan. The restored copy is verified as
    /// strictly as a cold one — against the snapshot, not against the source's
    /// later state.
    #[serde(default)]
    pub hot_backup: bool,

    /// Source: connections the immutability audit reads with at once
    /// (`--audit-jobs`, 1..=64, default 4). Tables are spread over them, and
    /// on PostgreSQL 14+ a large table is split into block ranges.
    #[serde(default)]
    pub audit_jobs: Option<u32>,

    /// Destination: connections per database the read-back of the restored
    /// tables reads with (`--verify-jobs`, 1..=64, default 4). Tables are
    /// spread over them, and on PostgreSQL 14+ a large table is split into
    /// block ranges.
    #[serde(default)]
    pub verify_jobs: Option<u32>,

    /// Destination: `maintenance_work_mem` of the restore's sessions, the
    /// memory each index build sorts in (`--maintenance-work-mem`, default
    /// [`DEFAULT_MAINTENANCE_WORK_MEM`]; `server` keeps the server's own).
    #[serde(default)]
    pub maintenance_work_mem: Option<String>,

    /// Destination: `work_mem` of the restore's sessions, used by foreign-key
    /// validation and materialized-view refreshes (`--work-mem`, default
    /// [`DEFAULT_RESTORE_WORK_MEM`]; `server` keeps the server's own). The
    /// source's sessions always use their own fixed value.
    #[serde(default)]
    pub work_mem: Option<String>,

    /// Source: columns read as `NULL` instead of their values, each
    /// `[database.]schema.table.column` (`--omit-column`). Their values never
    /// leave the source; the destination restores the column empty, and only
    /// when it accepts such a copy (`accept_omitted_columns`). An entry that
    /// names no column of the plan omits nothing. A column that is NOT NULL,
    /// generated, of a partitioned table, or that an index, constraint,
    /// materialized view or other column depends on is refused at analysis.
    #[serde(default)]
    pub omit_columns: Vec<String>,

    /// Destination: accept a plan that omits columns, restoring them as
    /// `NULL` and reporting each as a deviation (`--accept-omitted-columns`).
    /// Without it the preflight refuses such a plan, `--yes` or not.
    #[serde(default)]
    pub accept_omitted_columns: bool,

    /// Destination: keep the databases of a restore that was not certified
    /// (`--keep-uncertified`). By default a run that fails after creating a
    /// database — mid-load, or after the load when the read-back says no —
    /// drops the databases it created, so an uncertified copy is never left
    /// looking like a good one. With this set they stay, each named in an
    /// `ERROR` line as an uncertified copy for the operator to inspect, finish
    /// by hand or drop. Nothing else changes: the run still fails.
    #[serde(default)]
    pub keep_uncertified: bool,

    /// Destination: restore best effort (`--dangerous-skip-verify`). Nothing
    /// is read back. A statement, role change or table load the destination
    /// refuses is recorded and the restore goes on with the next; nothing it
    /// created is dropped, whatever happens. The run is reported NOT VERIFIED,
    /// with every failure listed at its end. What `--overwrite` replaces is
    /// still replaced only with `--overwrite`.
    #[serde(default)]
    pub dangerous_skip_verify: bool,
}

/// How to handle row-count drift in regenerated materialized views.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MatviewCountMismatch {
    /// Require matching counts.
    #[default]
    Error,
    /// Keep the refreshed view and report the difference.
    Warn,
}

impl std::fmt::Debug for PostgresParams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresParams")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "[REDACTED]"))
            .field("database", &self.database)
            .field("sslmode", &self.sslmode)
            .field("sslrootcert", &self.sslrootcert)
            .field("admin", &self.admin)
            .field("overwrite", &self.overwrite)
            .field("extension_version", &self.extension_version)
            .field("allow_unsupported_objects", &self.allow_unsupported_objects)
            .field("hot_backup", &self.hot_backup)
            .field("audit_jobs", &self.audit_jobs)
            .field("verify_jobs", &self.verify_jobs)
            .field("maintenance_work_mem", &self.maintenance_work_mem)
            .field("work_mem", &self.work_mem)
            .field("omit_columns", &self.omit_columns)
            .field("accept_omitted_columns", &self.accept_omitted_columns)
            .field("keep_uncertified", &self.keep_uncertified)
            .field("dangerous_skip_verify", &self.dangerous_skip_verify)
            .finish()
    }
}

fn default_pg_port() -> u16 {
    5432
}

fn default_sslmode() -> String {
    "prefer".to_string()
}

impl PostgresParams {
    /// The database to connect to first for cluster-global introspection
    /// (roles, tablespaces, the database list). Falls back to `postgres`.
    pub fn bootstrap_database(&self) -> String {
        self.database
            .clone()
            .unwrap_or_else(|| "postgres".to_string())
    }
}

/// The PostgreSQL backup module.
pub struct Module;

#[async_trait]
impl BackupModule for Module {
    fn name(&self) -> &'static str {
        "postgres"
    }

    fn max_carriers(&self) -> u32 {
        // One COPY sink is tied to one connection for v0.1.
        1
    }

    fn version_support(&self) -> &'static str {
        "PostgreSQL 10+ (logical, pure Rust)"
    }

    fn param_names(&self) -> &'static [&'static str] {
        rb_core::config::struct_fields::<PostgresParams>()
    }

    fn supports_hot_backup(&self) -> bool {
        true
    }

    async fn open_source(&self, params: &TargetParams) -> Result<Box<dyn Source>> {
        let pg_params: PostgresParams = params.deserialize()?;
        let hot = pg_params.hot_backup;
        let audit_jobs = rb_core::module::audit_jobs(pg_params.audit_jobs)?;
        let omit = omit::parse_specs(&pg_params.omit_columns)?;
        let pool = if hot {
            SourcePool::snapshot(pg_params)
        } else {
            SourcePool::new(pg_params)
        };
        Ok(Box::new(PostgresSource {
            pool,
            hot,
            audit_jobs,
            omit,
            baseline: std::sync::Mutex::new(None),
        }))
    }

    async fn open_destination(&self, params: &TargetParams) -> Result<Box<dyn Destination>> {
        let pg_params: PostgresParams = params.deserialize()?;
        let verify_jobs = readback::verify_jobs(pg_params.verify_jobs)?;
        // Refused here, before anything connects, rather than by the first
        // connection's startup packet.
        connect::destination_options(&pg_params)?;
        // Easy to put under the wrong target of a session: the copy would then
        // be whole while its operator expects it not to be.
        if !pg_params.omit_columns.is_empty() {
            tracing::warn!(
                "omit_columns is a source parameter and the destination ignores it: the source \
                 decides which columns it leaves out ({})",
                pg_params.omit_columns.join(", ")
            );
        }
        Ok(Box::new(PostgresDestination {
            failures: pg_params
                .dangerous_skip_verify
                .then(rb_core::best_effort::Failures::new),
            params: pg_params,
            verify_jobs,
            created_databases: std::sync::Mutex::new(Vec::new()),
            table_rows: AtomicU64::new(0),
            derived_rows: AtomicU64::new(0),
            matview_deviations: std::sync::Mutex::new(Vec::new()),
            kept_roles: std::sync::Mutex::new(Vec::new()),
            row_sets: std::sync::Mutex::new(std::collections::BTreeMap::new()),
        }))
    }
}

/// PostgreSQL source (read-only). Owns the connection pool every phase of the
/// run borrows from, so a whole backup costs one boot connection plus one per
/// database instead of one per phase.
struct PostgresSource {
    pool: SourcePool,
    /// Opened with `hot_backup`: the pool reads through one snapshot per
    /// database and the plan is a [`BackupMode::HotSnapshot`].
    hot: bool,
    /// Connections per database the immutability audit reads with.
    audit_jobs: usize,
    /// The columns to read as `NULL` (`omit_columns`).
    omit: Vec<omit::ColumnSpec>,
    /// What the last fingerprint read, handed to the analysis that follows
    /// it: the session fingerprints the source and analyzes it straight
    /// after. The plan is then built from exactly the catalog and row counts
    /// the immutability baseline committed to, and the analysis neither
    /// introspects again nor counts every table with a second full scan.
    /// Every fingerprint still reads the source afresh — the post-run audit
    /// must never see a cached answer.
    baseline: std::sync::Mutex<Option<immutability::Baseline>>,
}

#[async_trait]
impl Source for PostgresSource {
    async fn probe(&self) -> Result<()> {
        // A connection of its own, closed at once: a hot backup's pool opens
        // its snapshot with its first connection, and the probe must not be
        // what decides when that is.
        let params = self.pool.params();
        connect::ReadOnlyConnection::connect(params, &params.bootstrap_database())
            .await
            .map(drop)
    }

    async fn analyze(&self) -> Result<BackupPlan> {
        let baseline = self
            .baseline
            .lock()
            .ok()
            .and_then(|mut cached| cached.take());
        let (mut payload, known) = match baseline {
            Some(baseline) => (baseline.payload, baseline.rows),
            None => (
                introspect::introspect_cluster(&self.pool).await?,
                std::collections::HashMap::new(),
            ),
        };
        // Counted here and not inside `introspect_cluster`: the same
        // introspection runs on both fingerprint audits and on the
        // destination's read-back, and none of those needs a second full scan
        // of every table. After a fingerprint, the counts it took are used.
        introspect::gather_row_counts(&self.pool, &mut payload, &known).await?;
        let mut plan = introspect::build_plan(&payload, introspect::now_rfc3339());
        // After the plan is built from the whole catalog, and never inside
        // the fingerprint: the immutability audit keeps reading every column.
        omit::apply(&self.pool, &payload, &mut plan, &self.omit).await?;
        if self.hot {
            plan.mode = BackupMode::HotSnapshot;
        }
        Ok(plan)
    }

    async fn stream_out(&self, plan: &BackupPlan, sink: &mut dyn ChunkSink) -> Result<()> {
        source::stream_out(&self.pool, plan, sink).await
    }

    async fn fingerprint(&self) -> Result<String> {
        let (digest, baseline) = immutability::fingerprint(&self.pool, self.audit_jobs).await?;
        if let Ok(mut cached) = self.baseline.lock() {
            *cached = Some(baseline);
        }
        Ok(digest)
    }

    fn hot_backup(&self) -> bool {
        self.hot
    }
}

/// PostgreSQL destination (restore).
struct PostgresDestination {
    params: PostgresParams,
    /// Connections per database the read-back reads with (`verify_jobs`).
    verify_jobs: usize,
    /// Databases this run created, recorded while applying so that a failure
    /// after the load can still remove exactly them (`abandon`).
    created_databases: std::sync::Mutex<Vec<String>>,
    /// Rows written by the restore, handed from `stream_in` to `verify` — the
    /// trait hands the report back in a later call, and these are counted while
    /// applying. Atomics rather than a mutex: two counters, no poisoning.
    table_rows: AtomicU64,
    derived_rows: AtomicU64,
    matview_deviations: std::sync::Mutex<Vec<String>>,
    /// Fields of roles that existed before the restore, left as the
    /// destination has them (`roles.rs`); the read-back accepts exactly these.
    kept_roles: std::sync::Mutex<Vec<roles::Kept>>,
    /// Per item, the row commitment of what arrived, taken while applying and
    /// held against the read-back in `verify`.
    row_sets: std::sync::Mutex<std::collections::BTreeMap<u32, rowset::RowSet>>,
    /// The ledger of a best-effort restore (`--dangerous-skip-verify`).
    failures: Option<rb_core::best_effort::Failures>,
}

#[async_trait]
impl Destination for PostgresDestination {
    async fn probe(&self) -> Result<()> {
        connect::PgConnection::connect(&self.params, &self.params.bootstrap_database())
            .await
            .map(drop)
    }

    async fn validate(&self, plan: &BackupPlan) -> Result<Preflight> {
        dest::validate(&self.params, plan).await
    }

    fn accepts_hot_backup(&self) -> bool {
        self.params.hot_backup
    }

    fn best_effort(&self) -> Option<rb_core::best_effort::Failures> {
        self.failures.clone()
    }

    fn overwrite_target(&self) -> Option<OverwriteTarget> {
        dest::overwrite_target(&self.params)
    }

    async fn stream_in(&self, plan: &BackupPlan, src: &mut dyn ChunkSource) -> Result<()> {
        let rows = dest::stream_in(&self.params, plan, src, self.failures.as_ref()).await?;
        self.table_rows.store(rows.table_rows, Ordering::Relaxed);
        // Poisoning would mean a panic elsewhere; the verifier then finds no
        // commitment and fails closed, so the value is taken either way.
        *self
            .row_sets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = rows.row_sets.clone();
        self.derived_rows
            .store(rows.derived_rows, Ordering::Relaxed);
        *self
            .matview_deviations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = rows.matview_deviations;
        *self
            .kept_roles
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = rows.kept_roles;
        // A poisoned lock here would mean another task panicked while holding
        // it; the restore itself is single-threaded, and losing the list would
        // only cost the cleanup, so the run is not failed for it.
        if let Ok(mut created) = self.created_databases.lock() {
            *created = rows.created_databases;
        }
        Ok(())
    }

    /// The load succeeded and the run failed anyway (the read-back said no, or
    /// the source changed under us): what is on disk looks complete and is not
    /// certified, so it goes.
    async fn abandon(&self) {
        // A best-effort restore removes nothing it wrote (the session never
        // asks it to; refused here too).
        if self.failures.is_some() {
            return;
        }
        let created = match self.created_databases.lock() {
            Ok(created) => created.clone(),
            Err(_) => return,
        };
        dest::abandon_created(&self.params, &created).await;
    }

    async fn verify(
        &self,
        plan: &BackupPlan,
        evidence: &RestoreEvidence,
    ) -> Result<VerificationReport> {
        let progress = rb_core::progress::current();
        if let Some(progress) = &progress {
            progress.set_detail("comparing the restored catalog with the plan");
        }
        let kept_roles = self
            .kept_roles
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let mut catalog = dest::verify_catalog(&self.params, plan, &kept_roles).await?;
        catalog.deviations.extend(
            self.matview_deviations
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .cloned(),
        );
        if let Some(progress) = &progress {
            progress.set_detail(&format!(
                "reading the restored tables back ({} connection(s) per database)",
                self.verify_jobs
            ));
        }
        // Rows leave the source in heap order and the restored table is read
        // in its own, so the read-back is held against the row commitment of
        // what arrived, not against the bytes (`rowset.rs`).
        let expected = self
            .row_sets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let mut verifier = rowset::RowSetVerifier::new(evidence, expected);
        // The read-back runs the source's reads against the destination, on
        // its own read-only pool — it can never reach the source host.
        let read_back = SourcePool::read_back(self.params.clone());
        readback::read_back(&read_back, plan, self.verify_jobs, &mut verifier)
            .await
            .map_err(|error| {
                BackupError::phase_src(
                    Phase::Verify,
                    "read back restored PostgreSQL table data",
                    error,
                )
            })?;
        verifier.finish().await?;
        // What the plan says the source left out is checked, not taken on
        // trust: every omitted column holds only `NULL`s.
        let partial = omit::partial_tables(plan)?;
        if !partial.is_empty() {
            if let Some(progress) = &progress {
                progress.set_detail("checking that the omitted columns were restored empty");
            }
            omit::verify_left_null(&read_back, &partial).await?;
            catalog.deviations.extend(omit::deviations(&partial));
        }
        let mut detail =
            "PostgreSQL catalog and deterministic binary COPY read-back match".to_string();
        // A deviation is not a failure, but it must reach the operator's
        // `RESTORE VERIFIED` line: the destination is 1:1 with the source
        // *except* for what is named here.
        // Also on the headline record, because the source peer reads the report
        // and never sees the destination's own lines.
        for deviation in &catalog.deviations {
            detail.push_str("; deviation: ");
            detail.push_str(deviation);
        }
        let table_rows = self.table_rows.load(Ordering::Relaxed);
        let derived_rows = self.derived_rows.load(Ordering::Relaxed);
        // The same facts as structured fields: the `RESTORE VERIFIED` lines are
        // for the operator reading a terminal, this is for whatever collects
        // the module's own events (I-OBSERV).
        tracing::info!(
            table_rows,
            derived_rows,
            constraints = catalog.constraints,
            constraints_not_valid = catalog.constraints_not_valid,
            deviations = catalog.deviations.len(),
            "PostgreSQL destination read-back verified"
        );
        verifier.report(detail).map(|report| {
            report
                .with_rows(table_rows, derived_rows)
                .with_constraints(catalog.constraints, catalog.constraints_not_valid)
                .with_deviations(catalog.deviations)
        })
    }
}

/// Register the PostgreSQL module.
pub fn module() -> Arc<dyn rb_core::module::BackupModule> {
    Arc::new(Module)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_module_name() {
        let m = Module;
        assert_eq!(m.name(), "postgres");
    }

    #[tokio::test]
    async fn test_open_source_valid_params() {
        let m = Module;
        let params = TargetParams::from_value(serde_json::json!({
            "host": "localhost",
            "user": "postgres",
        }));

        let source = m.open_source(&params).await;
        assert!(source.is_ok());
    }

    /// `hot_backup` is off unless asked for, and when asked for it reaches both
    /// sides: the source reports it to the session (which then skips the
    /// immutability audit) and the destination accepts a hot plan.
    #[tokio::test]
    async fn hot_backup_is_opt_in_on_both_sides() {
        let m = Module;
        assert!(m.supports_hot_backup());
        let cold = TargetParams::from_value(serde_json::json!({
            "host": "localhost",
            "user": "postgres",
        }));
        let hot = TargetParams::from_value(serde_json::json!({
            "host": "localhost",
            "user": "postgres",
            "hot_backup": true,
        }));
        assert!(!m.open_source(&cold).await.unwrap().hot_backup());
        assert!(m.open_source(&hot).await.unwrap().hot_backup());
        assert!(!m
            .open_destination(&cold)
            .await
            .unwrap()
            .accepts_hot_backup());
        assert!(m.open_destination(&hot).await.unwrap().accepts_hot_backup());
    }

    /// Live: a snapshot pool keeps reading the state it started from while
    /// another session commits, inside a read-only `REPEATABLE READ`
    /// transaction; an ordinary pool sees the commit. Runs only against a real
    /// server, as a role that may create a scratch table.
    #[tokio::test]
    async fn snapshot_pool_reads_one_state_while_another_session_writes() {
        let Some(params) = live_pg_params() else {
            eprintln!(
                "SKIP snapshot_pool_reads_one_state_while_another_session_writes: \
                 set RUST_BACKUP_PG_HOST to run"
            );
            return;
        };
        let database = params.bootstrap_database();
        let writer = PgConnection::connect(&params, &database)
            .await
            .expect("writer connection");
        let table = format!("rb_hot_snapshot_{}", std::process::id());
        writer
            .client
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS {table}; CREATE TABLE {table} (id int); \
                 INSERT INTO {table} VALUES (1);"
            ))
            .await
            .expect("create the scratch table");
        let count = format!("SELECT count(*)::int8 FROM {table}");

        let snapshot = connect::SourcePool::snapshot(params.clone());
        let before: i64 = {
            let conn = snapshot.get(Some(&database)).await.expect("snapshot conn");
            let settings = conn
                .client
                .query_one(
                    "SELECT current_setting('transaction_isolation'), \
                     current_setting('transaction_read_only')",
                    &[],
                )
                .await
                .expect("transaction settings");
            assert_eq!(settings.get::<_, String>(0), "repeatable read");
            assert_eq!(settings.get::<_, String>(1), "on");
            conn.client
                .query_one(&count, &[])
                .await
                .expect("count")
                .get(0)
        };
        writer
            .client
            .batch_execute(&format!("INSERT INTO {table} VALUES (2)"))
            .await
            .expect("concurrent write");
        let after: i64 = {
            let conn = snapshot.get(Some(&database)).await.expect("snapshot conn");
            conn.client
                .query_one(&count, &[])
                .await
                .expect("count")
                .get(0)
        };
        let fresh: i64 = {
            let pool = connect::SourcePool::new(params.clone());
            let conn = pool.get(Some(&database)).await.expect("plain conn");
            conn.client
                .query_one(&count, &[])
                .await
                .expect("count")
                .get(0)
        };
        drop(snapshot);
        writer
            .client
            .batch_execute(&format!("DROP TABLE {table}"))
            .await
            .expect("drop the scratch table");

        assert_eq!(before, 1);
        assert_eq!(after, 1, "the snapshot must not see a later commit");
        assert_eq!(fresh, 2, "an ordinary pool sees the commit");
    }

    #[test]
    fn debug_output_redacts_the_password() {
        let params = PostgresParams {
            host: "db".into(),
            port: 5432,
            user: "backup".into(),
            password: Some("hunter2".into()),
            database: None,
            sslmode: "prefer".into(),
            sslrootcert: None,
            admin: false,
            overwrite: false,
            extension_version: ExtensionVersionPolicy::Source,
            matview_count_mismatch: Default::default(),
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
        };
        let rendered = format!("{params:?}");
        assert!(!rendered.contains("hunter2"), "{rendered}");
        assert!(rendered.contains("[REDACTED]"), "{rendered}");
        assert!(
            rendered.contains("\"backup\""),
            "the user is not a secret: {rendered}"
        );
    }

    fn live_pg_params() -> Option<PostgresParams> {
        let host = std::env::var("RUST_BACKUP_PG_HOST").ok()?;
        Some(PostgresParams {
            host,
            port: std::env::var("RUST_BACKUP_PG_PORT")
                .ok()
                .and_then(|p| p.parse().ok())
                .unwrap_or(5432),
            user: std::env::var("RUST_BACKUP_PG_USER").unwrap_or_else(|_| "postgres".into()),
            password: std::env::var("RUST_BACKUP_PG_PASSWORD").ok(),
            database: std::env::var("RUST_BACKUP_PG_DATABASE").ok(),
            sslmode: "prefer".into(),
            sslrootcert: None,
            admin: false,
            overwrite: false,
            extension_version: ExtensionVersionPolicy::Source,
            matview_count_mismatch: Default::default(),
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
        })
    }

    /// analyze now performs a real read-only connection; with no server reachable
    /// it must fail in the Connect phase (not silently succeed). Points at a
    /// closed port for a deterministic, fast refusal.
    #[tokio::test]
    async fn analyze_fails_without_server() {
        let m = Module;
        let params = TargetParams::from_value(serde_json::json!({
            "host": "127.0.0.1",
            "port": 1,
            "user": "postgres",
            "sslmode": "disable",
        }));

        let source = m.open_source(&params).await.unwrap();
        let err = source
            .analyze()
            .await
            .expect_err("must fail with no server");
        assert!(
            err.to_string().contains("[Connect]"),
            "expected a Connect-phase error, got: {err}"
        );
    }

    /// The reachability probe of both sides fails in the Connect phase when
    /// nothing listens at the configured endpoint — before any transport.
    #[tokio::test]
    async fn probe_fails_without_server() {
        let m = Module;
        let params = TargetParams::from_value(serde_json::json!({
            "host": "127.0.0.1",
            "port": 1,
            "user": "postgres",
            "sslmode": "disable",
        }));
        let source = m.open_source(&params).await.unwrap();
        let err = source.probe().await.expect_err("source probe must fail");
        assert!(err.to_string().contains("[Connect]"), "got: {err}");
        let dest = m.open_destination(&params).await.unwrap();
        let err = dest.probe().await.expect_err("destination probe must fail");
        assert!(err.to_string().contains("[Connect]"), "got: {err}");
    }
}
