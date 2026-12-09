//! The immutability audit's digest must not depend on how it was read.
//!
//! Live: runs only when `RUST_BACKUP_MONGO_TEST_URI` is set, and skips cleanly
//! otherwise. Set `RUST_BACKUP_MONGO_TEST_AUDIT_SPLIT_BYTES` low as well so that
//! the fixture's collections are read in `_id` ranges.

use rb_core::module::{BackupModule, TargetParams};

fn params(jobs: u32) -> Option<TargetParams> {
    let uri = std::env::var("RUST_BACKUP_MONGO_TEST_URI").ok()?;
    Some(TargetParams::from_value(serde_json::json!({
        "uri": uri,
        "audit_jobs": jobs,
    })))
}

/// One reader, several, and more readers than there are reads: one digest.
#[tokio::test]
async fn the_audit_digest_does_not_depend_on_the_number_of_readers() {
    let Some(sequential) = params(1) else {
        eprintln!(
            "SKIP the_audit_digest_does_not_depend_on_the_number_of_readers: \
             set RUST_BACKUP_MONGO_TEST_URI to run"
        );
        return;
    };
    let module = rb_mongodb::Module;
    let expected = module
        .open_source(&sequential)
        .await
        .expect("open source")
        .fingerprint()
        .await
        .expect("sequential fingerprint");
    for jobs in [2, 7, 64] {
        let source = module
            .open_source(&params(jobs).expect("params"))
            .await
            .expect("open source");
        let digest = source.fingerprint().await.expect("parallel fingerprint");
        assert_eq!(digest, expected, "audit_jobs={jobs} changed the digest");
    }
}
