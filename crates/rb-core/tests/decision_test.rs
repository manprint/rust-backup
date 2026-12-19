//! The destination's operator decides on the plan at a prompt (T-DECIDE): the
//! source waits for that decision as long as the destination stays alive, and
//! a destination whose source stopped waiting ends its prompt with the reason.
//!
//! One test per binary reads `RUST_BACKUP_PLAN_TIMEOUT`; this file holds them
//! in one `#[tokio::test]` so no other test of this binary races the variable.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use rb_core::channel::{ChunkEvent, ChunkSink, ChunkSource, DataChannel, DuplexStream};
use rb_core::error::Result;
use rb_core::module::{Destination, Source};
use rb_core::plan::{BackupMode, BackupPlan, IntegritySpec, PlanItem, Preflight};
use rb_core::progress::{Progress, Stage};
use rb_core::session;
use rb_core::verification::{RestoreEvidence, VerificationReport};
use rb_core::wire::{self, ControlFrame};

/// One control stream plus one data stream, each a pair of in-memory halves.
struct TestChannel {
    consumer: Mutex<Vec<Box<dyn DuplexStream>>>,
    provider: Mutex<Vec<Box<dyn DuplexStream>>>,
}

impl TestChannel {
    fn pair() -> Arc<Self> {
        let mut consumer = Vec::new();
        let mut provider = Vec::new();
        for _ in 0..2 {
            let (a, b) = tokio::io::duplex(1 << 20);
            consumer.push(Box::new(a) as Box<dyn DuplexStream>);
            provider.push(Box::new(b) as Box<dyn DuplexStream>);
        }
        Arc::new(TestChannel {
            consumer: Mutex::new(consumer),
            provider: Mutex::new(provider),
        })
    }
}

#[async_trait]
impl DataChannel for TestChannel {
    async fn open_stream(&self) -> Result<Box<dyn DuplexStream>> {
        Ok(self.consumer.lock().unwrap().remove(0))
    }
    async fn accept_stream(&self) -> Result<Box<dyn DuplexStream>> {
        Ok(self.provider.lock().unwrap().remove(0))
    }
    fn carriers(&self) -> usize {
        1
    }
}

fn plan() -> BackupPlan {
    BackupPlan {
        format_version: rb_core::plan::PLAN_FORMAT_VERSION,
        module: "mock".into(),
        mode: BackupMode::Copy1to1,
        created_at: "2026-12-10T00:00:00Z".into(),
        source_summary: "1 item".into(),
        items: vec![PlanItem {
            id: 1,
            ordinal: 0,
            kind: "blob".into(),
            name: "alpha".into(),
            estimated_bytes: 5,
            meta: serde_json::Value::Null,
        }],
        estimated_bytes: 5,
        integrity: IntegritySpec::default(),
        payload: serde_json::json!({}),
        segment: None,
    }
}

struct OneItemSource;

#[async_trait]
impl Source for OneItemSource {
    async fn analyze(&self) -> Result<BackupPlan> {
        Ok(plan())
    }
    async fn stream_out(&self, _plan: &BackupPlan, sink: &mut dyn ChunkSink) -> Result<()> {
        sink.send_chunk(1, 0, b"hello").await?;
        sink.finish_item(1, 5, &wire::blake3_hex(b"hello")).await
    }
    async fn fingerprint(&self) -> Result<String> {
        Ok("fp".into())
    }
}

struct MemoryDest;

#[async_trait]
impl Destination for MemoryDest {
    async fn validate(&self, _plan: &BackupPlan) -> Result<Preflight> {
        Ok(Preflight::pass())
    }
    async fn stream_in(&self, _plan: &BackupPlan, src: &mut dyn ChunkSource) -> Result<()> {
        while !matches!(src.next().await?, ChunkEvent::End) {}
        Ok(())
    }
    async fn verify(
        &self,
        _plan: &BackupPlan,
        evidence: &RestoreEvidence,
    ) -> Result<VerificationReport> {
        Ok(evidence.report("in-memory read-back"))
    }
}

/// Poll `progress` until it is in `stage`, for at most five seconds.
async fn wait_for_stage(progress: &Progress, stage: Stage) {
    for _ in 0..500 {
        if progress.stage() == stage {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never reached {stage:?}; at {:?}", progress.stage());
}

#[tokio::test]
async fn an_operator_decides_for_as_long_as_it_takes_and_a_gone_source_ends_the_prompt() {
    // SAFETY of the env write: the only test of this binary.
    std::env::set_var("RUST_BACKUP_PLAN_TIMEOUT", "4");

    // 1. The operator answers after two and a half plan-exchange budgets: the source
    // keeps waiting, kept alive by the destination's progress lines, which it
    // shows; the destination reports the prompt as its own stage.
    let channel = TestChannel::pair();
    let source_channel = Arc::clone(&channel);
    let source_progress = Progress::default();
    let watched_source = source_progress.clone();
    let source = tokio::spawn(async move {
        session::run_source(&OneItemSource, &*source_channel, &source_progress).await
    });
    let dest_progress = Progress::default();
    let watched_dest = dest_progress.clone();
    let destination = tokio::spawn(async move {
        session::run_destination_with_accept(
            &MemoryDest,
            &*channel,
            &dest_progress,
            &mut |_| async {
                tokio::time::sleep(Duration::from_secs(10)).await;
                true
            },
        )
        .await
    });
    wait_for_stage(&watched_dest, Stage::Confirming).await;
    let line = watched_dest.snapshot().render(0, 1.0);
    assert!(
        line.starts_with("confirm: waiting for the operator's yes/no at the prompt"),
        "{line}"
    );
    tokio::time::sleep(Duration::from_secs(6)).await;
    let line = watched_source.snapshot().render(0, 1.0);
    assert!(
        line.contains("waiting for the destination's decision; destination: confirm:"),
        "the source shows what the destination waits for: {line}"
    );
    let (source, destination) = tokio::join!(source, destination);
    source
        .unwrap()
        .expect("the source waited for the operator, past its plan-exchange budget");
    destination.unwrap().expect("the restore ran once decided");

    // 2. A source before 1.3.2 takes no progress before its PlanAck: it gets
    // none, and when it gives up and closes the stream, the destination ends
    // its prompt — still open — with the reason, having applied nothing.
    let channel = TestChannel::pair();
    let source_channel = Arc::clone(&channel);
    let legacy_source = tokio::spawn(async move {
        let mut control = source_channel.accept_stream().await.unwrap();
        let frame = ControlFrame::Plan {
            plan: Box::new(plan()),
            carriers: 1,
            separate_data_streams: true,
            peer_progress: true,
            decision_progress: false,
            best_effort_restore: false,
        };
        wire::send_frame(&mut control, &frame).await.unwrap();
        // Waits as a 1.3.1 source does (shortened), reading what arrives.
        let arrived = tokio::time::timeout(
            Duration::from_secs(5),
            wire::recv_frame::<_, ControlFrame>(&mut control),
        )
        .await;
        assert!(
            arrived.is_err(),
            "a legacy source must get nothing before its PlanAck: {arrived:?}"
        );
        drop(control);
    });
    let dest_progress = Progress::default();
    let destination = tokio::spawn(async move {
        session::run_destination_with_accept(&MemoryDest, &*channel, &dest_progress, &mut |_| {
            std::future::pending::<bool>()
        })
        .await
    });
    let ended = tokio::time::timeout(Duration::from_secs(15), destination)
        .await
        .expect("the prompt must end once the source is gone")
        .unwrap();
    legacy_source.await.unwrap();
    let error = ended
        .expect_err("nothing is applied without a source")
        .to_string();
    assert!(
        error.contains("the source stopped waiting while the plan awaited the operator's decision"),
        "{error}"
    );
    std::env::remove_var("RUST_BACKUP_PLAN_TIMEOUT");
}
