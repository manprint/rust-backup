//! The immutability audit's digest must not depend on how it was read.
//!
//! Live like `connect_live.rs`: runs only when `RUST_BACKUP_PG_HOST` is set,
//! and skips cleanly otherwise. Set `RUST_BACKUP_PG_TEST_AUDIT_CHUNK_BYTES` to
//! a few KiB as well so that the fixture's tables are split into block ranges.

use rb_core::module::{BackupModule, TargetParams};

fn params(jobs: u32) -> Option<TargetParams> {
    let host = std::env::var("RUST_BACKUP_PG_HOST").ok()?;
    let mut value = serde_json::json!({
        "host": host,
        "port": std::env::var("RUST_BACKUP_PG_PORT")
            .ok()
            .and_then(|p| p.parse::<u16>().ok())
            .unwrap_or(5432),
        "user": std::env::var("RUST_BACKUP_PG_USER").unwrap_or_else(|_| "postgres".into()),
        "sslmode": "prefer",
        "audit_jobs": jobs,
    });
    if let Ok(password) = std::env::var("RUST_BACKUP_PG_PASSWORD") {
        value["password"] = serde_json::Value::String(password);
    }
    if let Ok(database) = std::env::var("RUST_BACKUP_PG_DATABASE") {
        value["database"] = serde_json::Value::String(database);
    }
    Some(TargetParams::from_value(value))
}

/// One reader, two, and more readers than there are scans: the same digest.
#[tokio::test]
async fn the_audit_digest_does_not_depend_on_the_number_of_readers() {
    let Some(sequential) = params(1) else {
        eprintln!("SKIP the_audit_digest_does_not_depend_on_the_number_of_readers: set RUST_BACKUP_PG_HOST to run");
        return;
    };
    let module = rb_postgres::Module;
    let expected = module
        .open_source(&sequential)
        .await
        .expect("open source")
        .fingerprint()
        .await
        .expect("sequential fingerprint");
    for jobs in [2, 5, 64] {
        let source = module
            .open_source(&params(jobs).expect("params"))
            .await
            .expect("open source");
        let digest = source.fingerprint().await.expect("parallel fingerprint");
        assert_eq!(digest, expected, "audit_jobs={jobs} changed the digest");
    }
}
