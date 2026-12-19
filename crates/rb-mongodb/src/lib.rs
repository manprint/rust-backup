#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)
)]

//! rust-backup MongoDB module.
//!
//! Logical, pure-Rust backup/restore for MongoDB 4..=9 via catalog introspection
//! and BSON document streaming (no `mongodump`). Built phase by phase per the
//! plan's Phase 3 (`docs/plans/RUST_BACKUP_PLAN.md`).

mod connect;
mod dest;
mod immutability;
mod introspect;
mod model;
mod source;

pub use connect::{parse_major, MongoConnection, MIN_MONGO_MAJOR};
pub use model::{MongoCollection, MongoDatabase, MongoPlanPayload, MongoUser};

use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use rb_core::channel::{ChunkSink, ChunkSource};
use rb_core::error::{BackupError, Phase, Result};
use rb_core::module::{BackupModule, Destination, OverwriteTarget, Source, TargetParams};
use rb_core::plan::{BackupPlan, Preflight};
use rb_core::verification::{RestoreEvidence, VerificationReport, VerificationSink};

/// MongoDB connection parameters.
#[derive(Clone, Serialize, Deserialize)]
pub struct MongoDbParams {
    /// Full connection URI (e.g. `mongodb://host:27017/db`). When set, the
    /// discrete host/port/credential fields are ignored.
    #[serde(default)]
    pub uri: Option<String>,

    /// Host to connect to (used if `uri` is unset).
    #[serde(default = "default_mongo_host")]
    pub host: String,

    /// Port (default 27017, used if `uri` is unset).
    #[serde(default = "default_mongo_port")]
    pub port: u16,

    /// Username for authentication.
    #[serde(default)]
    pub user: Option<String>,

    /// Password for authentication.
    #[serde(default)]
    pub password: Option<String>,

    /// Database to back up (optional; if omitted, back up all non-system dbs).
    #[serde(default)]
    pub database: Option<String>,

    /// Accept a partial copy that omits namespaces this build cannot restore
    /// (views, time-series collections). Off by default: analysis fails instead
    /// of reporting a verified 1:1 copy of a cluster it did not fully read.
    #[serde(default)]
    pub allow_skipped_namespaces: bool,

    /// Authentication database (usually `admin`).
    #[serde(default)]
    pub auth_db: Option<String>,

    /// Destination-only: allow restoring over collections that already exist
    /// (drops them first). Without it, preflight fails when a target exists.
    #[serde(default)]
    pub overwrite: bool,

    /// Source: reads the immutability audit runs at once (`--audit-jobs`,
    /// 1..=64, default 4). Collections are spread over them, and a large one
    /// is read in `_id` ranges.
    #[serde(default)]
    pub audit_jobs: Option<u32>,

    /// Both sides: a hot backup of a deployment that stays in use
    /// (`--hot-backup`). The source is not audited for immutability; each
    /// collection is copied as its cursor reads it, so documents written
    /// during the run may or may not be in the copy, and collections are not
    /// consistent with each other (as `mongodump` without `--oplog`). The
    /// destination accepts such a plan only with it.
    #[serde(default)]
    pub hot_backup: bool,

    /// Destination: restore best effort (`--dangerous-skip-verify`). Nothing
    /// is read back. A collection, document, batch or index the destination
    /// refuses is recorded and the restore goes on; nothing it created is
    /// dropped, whatever happens. TTL indexes are built right after the load.
    /// The run is reported NOT VERIFIED, with every failure listed at its end.
    #[serde(default)]
    pub dangerous_skip_verify: bool,
}

fn default_mongo_host() -> String {
    "localhost".to_string()
}

fn default_mongo_port() -> u16 {
    27017
}

/// Hand-written so a debug print never carries a credential: the password, and
/// the whole URI, which may hold one in its userinfo or in an option such as
/// `tlsCertificateKeyFilePassword`.
impl std::fmt::Debug for MongoDbParams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MongoDbParams")
            .field("uri", &self.uri.as_ref().map(|_| "[REDACTED]"))
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "[REDACTED]"))
            .field("database", &self.database)
            .field("allow_skipped_namespaces", &self.allow_skipped_namespaces)
            .field("auth_db", &self.auth_db)
            .field("overwrite", &self.overwrite)
            .field("audit_jobs", &self.audit_jobs)
            .field("hot_backup", &self.hot_backup)
            .field("dangerous_skip_verify", &self.dangerous_skip_verify)
            .finish()
    }
}

impl MongoDbParams {
    /// The database to run cluster-level/unprivileged commands against
    /// (`buildInfo`, `usersInfo`). Prefers the auth database, then the target
    /// database, then `admin`.
    pub fn command_db(&self) -> String {
        self.auth_db
            .clone()
            .or_else(|| self.database.clone())
            .unwrap_or_else(|| "admin".to_string())
    }
}

/// The MongoDB backup module.
pub struct Module;

#[async_trait]
impl BackupModule for Module {
    fn name(&self) -> &'static str {
        "mongodb"
    }

    fn max_carriers(&self) -> u32 {
        // One ordered batch accumulator is active during restore.
        1
    }

    fn version_support(&self) -> &'static str {
        "MongoDB 4..=9 (logical, pure Rust)"
    }

    fn param_names(&self) -> &'static [&'static str] {
        rb_core::config::struct_fields::<MongoDbParams>()
    }

    fn supports_hot_backup(&self) -> bool {
        // Not a snapshot: each collection as its `_id`-ordered cursor reads
        // it, every document once.
        true
    }

    async fn open_source(&self, params: &TargetParams) -> Result<Box<dyn Source>> {
        let mongo_params: MongoDbParams = params.deserialize()?;
        let audit_jobs = rb_core::module::audit_jobs(mongo_params.audit_jobs)?;
        Ok(Box::new(MongoDbSource {
            params: mongo_params,
            audit_jobs,
            baseline: std::sync::Mutex::new(None),
        }))
    }

    async fn open_destination(&self, params: &TargetParams) -> Result<Box<dyn Destination>> {
        let mongo_params: MongoDbParams = params.deserialize()?;
        Ok(Box::new(MongoDbDestination {
            failures: mongo_params
                .dangerous_skip_verify
                .then(rb_core::best_effort::Failures::new),
            params: mongo_params,
            created: std::sync::Mutex::new(Vec::new()),
        }))
    }
}

/// MongoDB source (read-only).
struct MongoDbSource {
    params: MongoDbParams,
    /// Reads the immutability audit runs at once.
    audit_jobs: usize,
    /// The catalog the last fingerprint introspected, handed to the analysis
    /// that follows it (the session fingerprints the source and analyzes it
    /// straight after): the plan is built from exactly the catalog the
    /// immutability baseline committed to, and the catalog is read once.
    /// Every fingerprint still reads the source afresh.
    baseline: std::sync::Mutex<Option<model::MongoPlanPayload>>,
}

#[async_trait]
impl Source for MongoDbSource {
    async fn probe(&self) -> Result<()> {
        connect::ReadOnlyConnection::connect(&self.params)
            .await
            .map(drop)
    }

    fn hot_backup(&self) -> bool {
        self.params.hot_backup
    }

    async fn analyze(&self) -> Result<BackupPlan> {
        let baseline = self
            .baseline
            .lock()
            .ok()
            .and_then(|mut cached| cached.take());
        let payload = match baseline {
            Some(payload) => payload,
            None => introspect::introspect_cluster(&self.params).await?,
        };
        let mut plan = introspect::build_plan(&payload, introspect::now_rfc3339());
        if self.params.hot_backup {
            plan.mode = rb_core::plan::BackupMode::HotSnapshot;
        }
        Ok(plan)
    }

    async fn stream_out(&self, plan: &BackupPlan, sink: &mut dyn ChunkSink) -> Result<()> {
        source::stream_out(&self.params, plan, sink).await
    }

    async fn fingerprint(&self) -> Result<String> {
        let (digest, payload) = immutability::fingerprint(&self.params, self.audit_jobs).await?;
        if let Ok(mut cached) = self.baseline.lock() {
            *cached = Some(payload);
        }
        Ok(digest)
    }
}

/// MongoDB destination (restore).
struct MongoDbDestination {
    params: MongoDbParams,
    /// Collections the load created, so a run that fails after the load can
    /// still remove exactly them (`abandon`).
    created: std::sync::Mutex<Vec<(String, String)>>,
    /// The ledger of a best-effort restore (`--dangerous-skip-verify`).
    failures: Option<rb_core::best_effort::Failures>,
}

#[async_trait]
impl Destination for MongoDbDestination {
    async fn probe(&self) -> Result<()> {
        connect::MongoConnection::connect(&self.params)
            .await
            .map(drop)
    }

    fn accepts_hot_backup(&self) -> bool {
        self.params.hot_backup
    }

    fn best_effort(&self) -> Option<rb_core::best_effort::Failures> {
        self.failures.clone()
    }

    /// Nothing is read back, so documents may start to expire at once.
    async fn finish_unverified(&self, plan: &BackupPlan) -> Result<()> {
        match &self.failures {
            Some(failures) => {
                dest::build_ttl_indexes_tolerating(&self.params, plan, failures).await
            }
            None => Ok(()),
        }
    }

    async fn validate(&self, plan: &BackupPlan) -> Result<Preflight> {
        dest::validate(&self.params, plan).await
    }

    fn overwrite_target(&self) -> Option<OverwriteTarget> {
        dest::overwrite_target(&self.params)
    }

    async fn stream_in(&self, plan: &BackupPlan, src: &mut dyn ChunkSource) -> Result<()> {
        let created = dest::stream_in(&self.params, plan, src, self.failures.as_ref()).await?;
        if let Ok(mut slot) = self.created.lock() {
            *slot = created;
        }
        Ok(())
    }

    async fn abandon(&self) {
        // A best-effort restore removes nothing it wrote (the session never
        // asks it to; refused here too).
        if self.failures.is_some() {
            return;
        }
        let created = match self.created.lock() {
            Ok(mut slot) => std::mem::take(&mut *slot),
            Err(_) => return,
        };
        dest::abandon_created(&self.params, &created).await;
    }

    async fn verify(
        &self,
        plan: &BackupPlan,
        evidence: &RestoreEvidence,
    ) -> Result<VerificationReport> {
        dest::verify_catalog(&self.params, plan, dest::TtlIndexes::Pending).await?;
        let mut verifier = VerificationSink::new(evidence);
        source::stream_out(&self.params, plan, &mut verifier)
            .await
            .map_err(|error| {
                BackupError::phase_src(Phase::Verify, "read back restored MongoDB documents", error)
            })?;
        verifier.finish().await?;
        // Only now may documents start to expire: the read-back has compared
        // every one the source sent.
        dest::build_ttl_indexes(&self.params, plan).await?;
        dest::verify_catalog(&self.params, plan, dest::TtlIndexes::Built).await?;
        verifier.report("MongoDB catalog and _id-ordered BSON read-back match")
    }
}

/// Register the MongoDB module.
pub fn module() -> Arc<dyn rb_core::module::BackupModule> {
    Arc::new(Module)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_module_name() {
        let m = Module;
        assert_eq!(m.name(), "mongodb");
    }

    #[test]
    fn command_db_precedence() {
        let mut p = MongoDbParams {
            uri: None,
            host: "h".into(),
            port: 27017,
            user: None,
            password: None,
            database: Some("appdb".into()),
            auth_db: Some("admin".into()),
            overwrite: false,
            audit_jobs: None,
            hot_backup: false,
            dangerous_skip_verify: false,
            allow_skipped_namespaces: false,
        };
        assert_eq!(p.command_db(), "admin");
        p.auth_db = None;
        assert_eq!(p.command_db(), "appdb");
        p.database = None;
        assert_eq!(p.command_db(), "admin");
    }

    #[test]
    fn debug_output_redacts_credentials() {
        let params = MongoDbParams {
            uri: Some("mongodb://admin:hunter2@h:27017/?tlsCertificateKeyFilePassword=pw".into()),
            host: "h".into(),
            port: 27017,
            user: Some("admin".into()),
            password: Some("hunter2".into()),
            database: None,
            auth_db: None,
            overwrite: false,
            audit_jobs: None,
            hot_backup: false,
            dangerous_skip_verify: false,
            allow_skipped_namespaces: false,
        };
        let rendered = format!("{params:?}");
        assert!(!rendered.contains("hunter2"), "{rendered}");
        assert!(
            !rendered.contains("tlsCertificateKeyFilePassword"),
            "{rendered}"
        );
        assert!(rendered.contains("[REDACTED]"), "{rendered}");
        assert!(
            rendered.contains("\"admin\""),
            "the user name is not a secret: {rendered}"
        );
    }

    #[tokio::test]
    async fn test_open_source_valid_params() {
        let m = Module;
        let params = TargetParams::from_value(serde_json::json!({
            "uri": "mongodb://localhost:27017/mydb"
        }));
        let source = m.open_source(&params).await;
        assert!(source.is_ok());
    }

    /// analyze performs a real connection; with no server reachable it must fail
    /// in the Connect phase (not silently succeed). Points at a closed port for a
    /// deterministic, fast refusal.
    #[tokio::test]
    async fn analyze_fails_without_server() {
        let m = Module;
        let params = TargetParams::from_value(serde_json::json!({
            "host": "127.0.0.1",
            "port": 1,
            // short server-selection timeout so the test fails fast.
            "uri": "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=800"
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
            "uri": "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=800"
        }));
        let source = m.open_source(&params).await.unwrap();
        let err = source.probe().await.expect_err("source probe must fail");
        assert!(err.to_string().contains("[Connect]"), "got: {err}");
        let dest = m.open_destination(&params).await.unwrap();
        let err = dest.probe().await.expect_err("destination probe must fail");
        assert!(err.to_string().contains("[Connect]"), "got: {err}");
    }
}
