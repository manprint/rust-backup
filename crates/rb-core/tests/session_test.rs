//! End-to-end session orchestration tests over an in-memory channel (T-SESS*).

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use rb_core::channel::{ChunkEvent, ChunkSink, ChunkSource, DataChannel, DuplexStream};
use rb_core::error::Result;
use rb_core::module::{Destination, OverwriteTarget, Source};
use rb_core::plan::{BackupMode, BackupPlan, IntegritySpec, PlanItem, Preflight};
use rb_core::progress::Progress;
use rb_core::session;
use rb_core::verification::{RestoreEvidence, VerificationReport};

/// In-memory single-substream channel: consumer half via `open_stream`,
/// provider half via `accept_stream`.
struct TestChannel {
    consumer: Mutex<Vec<Box<dyn DuplexStream>>>,
    provider: Mutex<Vec<Box<dyn DuplexStream>>>,
    carriers: usize,
}

impl TestChannel {
    fn pair() -> Arc<Self> {
        Self::pair_carriers(1)
    }

    fn pair_carriers(carriers: usize) -> Arc<Self> {
        // Current peers always negotiate one control stream plus N data streams,
        // including the single-carrier case. Legacy peers may still multiplex
        // control and payload on one stream, but this harness models both current
        // endpoints and must therefore provision the negotiated layout.
        let streams = carriers + 1;
        let mut consumer = Vec::with_capacity(streams);
        let mut provider = Vec::with_capacity(streams);
        for _ in 0..streams {
            let (a, b) = tokio::io::duplex(1 << 20);
            consumer.push(Box::new(a) as Box<dyn DuplexStream>);
            provider.push(Box::new(b) as Box<dyn DuplexStream>);
        }
        Arc::new(TestChannel {
            consumer: Mutex::new(consumer),
            provider: Mutex::new(provider),
            carriers,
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
        self.carriers
    }
}

fn demo_plan() -> BackupPlan {
    BackupPlan {
        format_version: rb_core::plan::PLAN_FORMAT_VERSION,
        module: "mock".into(),
        mode: BackupMode::Copy1to1,
        created_at: "2026-06-20T00:00:00Z".into(),
        source_summary: "1 item".into(),
        items: vec![PlanItem {
            id: 1,
            ordinal: 0,
            kind: "blob".into(),
            name: "alpha".into(),
            estimated_bytes: 2048,
            meta: serde_json::Value::Null,
        }],
        estimated_bytes: 2048,
        integrity: IntegritySpec::default(),
        payload: serde_json::json!({}),
        segment: None,
    }
}

fn metadata_only_plan() -> BackupPlan {
    let mut plan = demo_plan();
    plan.items[0].meta = serde_json::json!({"expects_data": false});
    plan.items[0].estimated_bytes = 0;
    plan.estimated_bytes = 0;
    plan
}

fn two_item_plan() -> BackupPlan {
    let mut plan = demo_plan();
    plan.items.push(PlanItem {
        id: 2,
        ordinal: 1,
        kind: "blob".into(),
        name: "beta".into(),
        estimated_bytes: 0,
        meta: serde_json::Value::Null,
    });
    plan
}

fn many_item_plan(count: u32) -> BackupPlan {
    let mut plan = demo_plan();
    plan.items = (1..=count)
        .map(|id| PlanItem {
            id,
            ordinal: id - 1,
            kind: "blob".into(),
            name: format!("item-{id}"),
            estimated_bytes: if matches!(id, 3 | 7) { 0 } else { 1 },
            meta: if matches!(id, 3 | 7) {
                serde_json::json!({"expects_data": false})
            } else {
                serde_json::Value::Null
            },
        })
        .collect();
    plan.estimated_bytes = count.saturating_sub(2) as u64;
    plan
}

struct MockSource {
    fp: String,
    payload: Vec<u8>,
}

struct ManyItemSource {
    count: u32,
}

#[async_trait]
impl Source for ManyItemSource {
    async fn analyze(&self) -> Result<BackupPlan> {
        Ok(many_item_plan(self.count))
    }

    async fn stream_out(&self, _plan: &BackupPlan, sink: &mut dyn ChunkSink) -> Result<()> {
        for item_id in 1..=self.count {
            if matches!(item_id, 3 | 7) {
                continue;
            }
            let data = [item_id as u8];
            sink.send_chunk(item_id, 0, &data).await?;
            sink.finish_item(item_id, 1, &rb_core::wire::blake3_hex(&data))
                .await?;
        }
        Ok(())
    }

    async fn fingerprint(&self) -> Result<String> {
        Ok("stable-many".into())
    }
}

struct MetadataOnlySource;
#[async_trait]
impl Source for MetadataOnlySource {
    async fn analyze(&self) -> Result<BackupPlan> {
        Ok(metadata_only_plan())
    }
    async fn stream_out(&self, _plan: &BackupPlan, _sink: &mut dyn ChunkSink) -> Result<()> {
        Ok(())
    }
    async fn fingerprint(&self) -> Result<String> {
        Ok("stable".into())
    }
}

struct SkippingSource;
#[async_trait]
impl Source for SkippingSource {
    async fn analyze(&self) -> Result<BackupPlan> {
        Ok(two_item_plan())
    }
    async fn stream_out(&self, _plan: &BackupPlan, sink: &mut dyn ChunkSink) -> Result<()> {
        sink.send_chunk(1, 0, b"present").await?;
        sink.finish_item(1, 7, &rb_core::wire::blake3_hex(b"present"))
            .await
    }
    async fn fingerprint(&self) -> Result<String> {
        Ok("stable".into())
    }
}

#[async_trait]
impl Source for MockSource {
    async fn analyze(&self) -> Result<BackupPlan> {
        Ok(demo_plan())
    }
    async fn stream_out(&self, _plan: &BackupPlan, sink: &mut dyn ChunkSink) -> Result<()> {
        sink.send_chunk(1, 0, &self.payload).await?;
        sink.finish_item(
            1,
            self.payload.len() as u64,
            &rb_core::wire::blake3_hex(&self.payload),
        )
        .await
    }
    async fn fingerprint(&self) -> Result<String> {
        Ok(self.fp.clone())
    }
}

/// A source whose fingerprint changes after analyze — must trip the guard.
struct MutatingSource {
    calls: AtomicU64,
}
#[async_trait]
impl Source for MutatingSource {
    async fn analyze(&self) -> Result<BackupPlan> {
        Ok(demo_plan())
    }
    async fn stream_out(&self, _p: &BackupPlan, sink: &mut dyn ChunkSink) -> Result<()> {
        sink.send_chunk(1, 0, b"x").await?;
        sink.finish_item(1, 1, &rb_core::wire::blake3_hex(b"x"))
            .await
    }
    async fn fingerprint(&self) -> Result<String> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(format!("fp-{n}")) // differs each call
    }
}

/// A source that panics while streaming (T-IMMUT-PANIC). `fingerprints` counts
/// the audit calls, so a test can prove the after-audit still ran; `drifting`
/// makes the second fingerprint differ, which is the source-mutated variant.
struct PanickingSource {
    fingerprints: Arc<AtomicUsize>,
    drifting: bool,
}
#[async_trait]
impl Source for PanickingSource {
    async fn analyze(&self) -> Result<BackupPlan> {
        Ok(demo_plan())
    }
    async fn stream_out(&self, _p: &BackupPlan, _sink: &mut dyn ChunkSink) -> Result<()> {
        // An out-of-bounds index on a `Vec`, not `panic!`: the production lints
        // forbid the macro, and this is the shape a real bug takes anyway. The
        // length is not a constant, so it panics at run time rather than being
        // rejected at compile time.
        let empty: Vec<u8> = Vec::new();
        let _ = empty[empty.capacity()];
        Ok(())
    }
    async fn fingerprint(&self) -> Result<String> {
        let n = self.fingerprints.fetch_add(1, Ordering::SeqCst);
        if self.drifting {
            Ok(format!("fp-{n}"))
        } else {
            Ok("fp-stable".to_string())
        }
    }
}

struct MockDest {
    received: Arc<Mutex<Vec<u8>>>,
}

struct OrderedDest {
    ends: Arc<Mutex<Vec<u32>>>,
}

struct FailingVerifyDest;

#[async_trait]
impl Destination for OrderedDest {
    fn max_carriers(&self) -> usize {
        32
    }

    async fn validate(&self, _plan: &BackupPlan) -> Result<Preflight> {
        Ok(Preflight::pass())
    }

    async fn stream_in(&self, _plan: &BackupPlan, src: &mut dyn ChunkSource) -> Result<()> {
        loop {
            match src.next().await? {
                ChunkEvent::ItemEnd { item_id, .. } => self.ends.lock().unwrap().push(item_id),
                ChunkEvent::ItemSkipped { .. } => {}
                ChunkEvent::End => return Ok(()),
                ChunkEvent::Chunk { .. } => {}
            }
        }
    }

    async fn verify(
        &self,
        _plan: &BackupPlan,
        evidence: &RestoreEvidence,
    ) -> Result<VerificationReport> {
        Ok(evidence.report("ordered in-memory destination read-back"))
    }
}
#[async_trait]
impl Destination for MockDest {
    fn max_carriers(&self) -> usize {
        32
    }

    async fn validate(&self, _plan: &BackupPlan) -> Result<Preflight> {
        Ok(Preflight::pass().check("space", true, "ok"))
    }
    async fn stream_in(&self, _plan: &BackupPlan, src: &mut dyn ChunkSource) -> Result<()> {
        loop {
            match src.next().await? {
                ChunkEvent::Chunk { data, .. } => {
                    self.received.lock().unwrap().extend_from_slice(&data)
                }
                ChunkEvent::ItemEnd { .. } => {}
                ChunkEvent::ItemSkipped { .. } => {}
                ChunkEvent::End => break,
            }
        }
        Ok(())
    }

    async fn verify(
        &self,
        _plan: &BackupPlan,
        evidence: &RestoreEvidence,
    ) -> Result<VerificationReport> {
        Ok(evidence.report("in-memory destination read-back"))
    }
}

/// Applies the payload, then fails verification — and records whether the
/// session gave it the chance to undo what it had already written.
#[derive(Default)]
struct AbandonRecordingDest {
    abandoned: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait]
impl Destination for AbandonRecordingDest {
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
        _evidence: &RestoreEvidence,
    ) -> Result<VerificationReport> {
        Err(rb_core::error::BackupError::phase(
            rb_core::error::Phase::Verify,
            "injected persisted read-back mismatch",
        ))
    }

    async fn abandon(&self) {
        self.abandoned
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

#[async_trait]
impl Destination for FailingVerifyDest {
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
        _evidence: &RestoreEvidence,
    ) -> Result<VerificationReport> {
        Err(rb_core::error::BackupError::phase(
            rb_core::error::Phase::Verify,
            "injected persisted read-back mismatch",
        ))
    }
}

/// A source that fails partway through streaming (backend read error).
struct FailingSource {
    fp: String,
}
#[async_trait]
impl Source for FailingSource {
    async fn analyze(&self) -> Result<BackupPlan> {
        Ok(demo_plan())
    }
    async fn stream_out(&self, _p: &BackupPlan, sink: &mut dyn ChunkSink) -> Result<()> {
        sink.send_chunk(1, 0, b"partial").await?;
        Err(rb_core::error::BackupError::phase(
            rb_core::error::Phase::Transfer,
            "simulated backend read failure",
        ))
    }
    async fn fingerprint(&self) -> Result<String> {
        Ok(self.fp.clone())
    }
}

/// A source announcing a plan version this build does not understand.
struct FuturePlanSource;
#[async_trait]
impl Source for FuturePlanSource {
    async fn analyze(&self) -> Result<BackupPlan> {
        let mut plan = demo_plan();
        plan.format_version = rb_core::plan::PLAN_FORMAT_VERSION + 7;
        Ok(plan)
    }
    async fn stream_out(&self, _p: &BackupPlan, _sink: &mut dyn ChunkSink) -> Result<()> {
        panic!("must never stream: the plan version was refused")
    }
    async fn fingerprint(&self) -> Result<String> {
        Ok("stable".into())
    }
}

/// A destination whose preflight fails.
struct FailingPreflightDest;
#[async_trait]
impl Destination for FailingPreflightDest {
    async fn validate(&self, _plan: &BackupPlan) -> Result<Preflight> {
        Ok(Preflight::pass().check("space", false, "not enough room"))
    }
    async fn stream_in(&self, _plan: &BackupPlan, _src: &mut dyn ChunkSource) -> Result<()> {
        panic!("must never apply: preflight failed")
    }
    async fn verify(
        &self,
        _plan: &BackupPlan,
        _evidence: &RestoreEvidence,
    ) -> Result<VerificationReport> {
        panic!("must never verify: preflight failed")
    }
}

/// Fails only after consuming the final ItemEnd.  Without CompleteAck the
/// source could race ahead, send Done, and incorrectly report success.
struct FailingLastItemDest;

#[async_trait]
impl Destination for FailingLastItemDest {
    fn max_carriers(&self) -> usize {
        32
    }

    async fn validate(&self, _plan: &BackupPlan) -> Result<Preflight> {
        Ok(Preflight::pass())
    }

    async fn stream_in(&self, _plan: &BackupPlan, src: &mut dyn ChunkSource) -> Result<()> {
        loop {
            match src.next().await? {
                ChunkEvent::ItemEnd { .. } => {
                    return Err(rb_core::error::BackupError::phase(
                        rb_core::error::Phase::Apply,
                        "injected failure on final item",
                    ));
                }
                ChunkEvent::ItemSkipped { .. } => {}
                ChunkEvent::End => return Ok(()),
                ChunkEvent::Chunk { .. } => {}
            }
        }
    }

    async fn verify(
        &self,
        _plan: &BackupPlan,
        _evidence: &RestoreEvidence,
    ) -> Result<VerificationReport> {
        panic!("must never verify: apply failed")
    }
}

struct FloodSource;

#[async_trait]
impl Source for FloodSource {
    async fn analyze(&self) -> Result<BackupPlan> {
        let mut plan = demo_plan();
        plan.items[0].estimated_bytes = 8 * 1024 * 1024;
        plan.estimated_bytes = plan.items[0].estimated_bytes;
        Ok(plan)
    }

    async fn stream_out(&self, _plan: &BackupPlan, sink: &mut dyn ChunkSink) -> Result<()> {
        let chunk = [9u8; 64 * 1024];
        for index in 0..128 {
            sink.send_chunk(1, index * chunk.len() as u64, &chunk)
                .await?;
        }
        sink.finish_item(
            1,
            128 * chunk.len() as u64,
            &rb_core::wire::blake3_hex(&vec![9u8; 128 * chunk.len()]),
        )
        .await
    }

    async fn fingerprint(&self) -> Result<String> {
        Ok("stable-flood".into())
    }
}

struct FailFirstChunkDest;

#[async_trait]
impl Destination for FailFirstChunkDest {
    async fn validate(&self, _plan: &BackupPlan) -> Result<Preflight> {
        Ok(Preflight::pass())
    }

    async fn stream_in(&self, _plan: &BackupPlan, src: &mut dyn ChunkSource) -> Result<()> {
        match src.next().await? {
            ChunkEvent::Chunk { .. } => Err(rb_core::error::BackupError::phase(
                rb_core::error::Phase::Apply,
                "injected ENOSPC on first chunk",
            )),
            other => panic!("expected first chunk, got {other:?}"),
        }
    }

    async fn verify(
        &self,
        _plan: &BackupPlan,
        _evidence: &RestoreEvidence,
    ) -> Result<VerificationReport> {
        panic!("must never verify: apply failed")
    }
}

struct FiftyItemSource {
    started_items: Arc<AtomicUsize>,
}

#[async_trait]
impl Source for FiftyItemSource {
    async fn analyze(&self) -> Result<BackupPlan> {
        const ITEM_BYTES: u64 = 512 * 1024;
        let mut plan = demo_plan();
        plan.items = (1..=50)
            .map(|id| PlanItem {
                id,
                ordinal: id - 1,
                kind: "blob".into(),
                name: format!("item-{id}"),
                estimated_bytes: ITEM_BYTES,
                meta: serde_json::Value::Null,
            })
            .collect();
        plan.estimated_bytes = 50 * ITEM_BYTES;
        Ok(plan)
    }

    async fn stream_out(&self, plan: &BackupPlan, sink: &mut dyn ChunkSink) -> Result<()> {
        for item in &plan.items {
            self.started_items.fetch_add(1, Ordering::SeqCst);
            let data = vec![item.id as u8; item.estimated_bytes as usize];
            sink.send_chunk(item.id, 0, &data).await?;
            sink.finish_item(
                item.id,
                item.estimated_bytes,
                &rb_core::wire::blake3_hex(&data),
            )
            .await?;
        }
        Ok(())
    }

    async fn fingerprint(&self) -> Result<String> {
        Ok("stable-fifty".into())
    }
}

struct FailAfterFirstItemDest;

#[async_trait]
impl Destination for FailAfterFirstItemDest {
    async fn validate(&self, _plan: &BackupPlan) -> Result<Preflight> {
        Ok(Preflight::pass())
    }

    async fn stream_in(&self, _plan: &BackupPlan, src: &mut dyn ChunkSource) -> Result<()> {
        loop {
            match src.next().await? {
                ChunkEvent::ItemEnd { item_id: 1, .. } => {
                    return Err(rb_core::error::BackupError::phase(
                        rb_core::error::Phase::Apply,
                        "injected abort after item 1",
                    ));
                }
                ChunkEvent::ItemSkipped { .. } => {}
                ChunkEvent::End => panic!("expected item 1 before stream end"),
                _ => {}
            }
        }
    }

    async fn verify(
        &self,
        _plan: &BackupPlan,
        _evidence: &RestoreEvidence,
    ) -> Result<VerificationReport> {
        panic!("must never verify: apply failed")
    }
}

/// T-SESS4: a source that fails mid-stream propagates its own error, tells the
/// destination why, and is still audited for immutability.
#[tokio::test]
async fn source_failure_aborts_destination_with_reason() {
    let ch = TestChannel::pair();
    let src = FailingSource {
        fp: "stable".into(),
    };
    let dst = MockDest {
        received: Arc::new(Mutex::new(Vec::new())),
    };
    let (p1, p2) = (Progress::default(), Progress::default());
    let ch2 = ch.clone();
    let s = tokio::spawn(async move { session::run_source(&src, &*ch, &p1).await });
    let d = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&dst, &*ch2, &p2, &mut yes).await
    });
    let serr = s.await.unwrap().expect_err("source must fail");
    assert!(
        format!("{serr}").contains("simulated backend read failure"),
        "source error should be its own cause, not the immutability audit: {serr}"
    );
    let derr = d.await.unwrap().expect_err("destination must fail");
    assert!(
        format!("{derr}").contains("source aborted mid-stream"),
        "destination should learn the reason: {derr}"
    );
}

/// A source that fails before it has a plan: in its listing
/// (`begin_progressive`, as an S3 listing that timed out) or in its analysis.
struct EarlyFailingSource {
    in_listing: bool,
    audits: AtomicU64,
}
#[async_trait]
impl Source for EarlyFailingSource {
    async fn begin_progressive(&self) -> Result<Option<rb_core::module::ProgressiveStart>> {
        if self.in_listing {
            return Err(rb_core::error::BackupError::phase(
                rb_core::error::Phase::Analyze,
                "list S3 bucket \"b\": dispatch failure: timeout",
            ));
        }
        Ok(None)
    }
    async fn analyze(&self) -> Result<BackupPlan> {
        Err(rb_core::error::BackupError::phase(
            rb_core::error::Phase::Analyze,
            "injected analysis failure",
        ))
    }
    async fn stream_out(&self, _p: &BackupPlan, _sink: &mut dyn ChunkSink) -> Result<()> {
        panic!("must never stream: there is no plan")
    }
    async fn fingerprint(&self) -> Result<String> {
        self.audits.fetch_add(1, Ordering::SeqCst);
        Ok("stable".into())
    }
}

/// A source that fails before its plan tells the destination why: the
/// destination fails with the source's reason, as an analysis failure — not
/// with `[Connect] expected Plan frame, got None`, a transport fault (exit 7)
/// that outranked the source's own error in a session running both sides.
#[tokio::test]
async fn a_source_that_fails_before_its_plan_tells_the_destination_why() {
    for (in_listing, reason) in [
        (true, "list S3 bucket \"b\": dispatch failure: timeout"),
        (false, "injected analysis failure"),
    ] {
        let ch = TestChannel::pair();
        let src = Arc::new(EarlyFailingSource {
            in_listing,
            audits: AtomicU64::new(0),
        });
        let dst = MockDest {
            received: Arc::new(Mutex::new(Vec::new())),
        };
        let (p1, p2) = (Progress::default(), Progress::default());
        let ch2 = ch.clone();
        let source = Arc::clone(&src);
        let s = tokio::spawn(async move { session::run_source(&*source, &*ch, &p1).await });
        let d = tokio::spawn(async move {
            let mut yes = |_: &BackupPlan| true;
            session::run_destination(&dst, &*ch2, &p2, &mut yes).await
        });
        let serr = s.await.unwrap().expect_err("the source fails");
        assert!(serr.to_string().contains(reason), "{serr}");
        let derr = d.await.unwrap().expect_err("the destination fails");
        assert!(
            matches!(
                &derr,
                rb_core::error::BackupError::Phase {
                    phase: rb_core::error::Phase::Analyze,
                    ..
                }
            ),
            "{derr:?}"
        );
        let message = derr.to_string();
        assert!(
            message.contains("the source stopped before sending its plan")
                && message.contains(reason)
                && !message.contains("expected Plan frame"),
            "{message}"
        );
        // A listing that failed never got to the audit; an analysis that
        // failed is audited before and after, as every failed run is.
        let audits = src.audits.load(Ordering::SeqCst);
        assert_eq!(
            audits,
            if in_listing { 0 } else { 2 },
            "listing={in_listing}"
        );
    }
}

#[tokio::test]
async fn source_waits_for_destination_completion_on_one_and_four_carriers() {
    for carriers in [1, 4] {
        let ch = TestChannel::pair_carriers(carriers);
        let src = MockSource {
            fp: "stable".into(),
            payload: vec![7; 4096],
        };
        let peer = ch.clone();
        let source =
            tokio::spawn(
                async move { session::run_source(&src, &*ch, &Progress::default()).await },
            );
        let destination = tokio::spawn(async move {
            let mut yes = |_: &BackupPlan| true;
            session::run_destination(&FailingLastItemDest, &*peer, &Progress::default(), &mut yes)
                .await
        });
        let source_error = source
            .await
            .expect("source task")
            .expect_err("source must not report success before destination ack");
        assert!(
            source_error
                .to_string()
                .contains("injected failure on final item"),
            "carriers={carriers}: source lost destination reason: {source_error}"
        );
        destination
            .await
            .expect("destination task")
            .expect_err("injected destination failure");
    }
}

#[tokio::test]
async fn single_carrier_destination_abort_interrupts_a_blocked_source_write() {
    let channel = TestChannel::pair();
    let peer = channel.clone();
    let source = tokio::spawn(async move {
        session::run_source(&FloodSource, &*channel, &Progress::default()).await
    });
    let destination = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&FailFirstChunkDest, &*peer, &Progress::default(), &mut yes).await
    });

    let source_error = tokio::time::timeout(std::time::Duration::from_secs(2), source)
        .await
        .expect("destination abort must bound the source")
        .expect("source task")
        .expect_err("source must fail");
    assert!(
        source_error.to_string().contains("injected ENOSPC"),
        "source lost destination reason: {source_error}"
    );
    destination
        .await
        .expect("destination task")
        .expect_err("injected destination failure");
}

/// F1.4: an abort after item 1 bounds further backend reads even when 50 items
/// were planned; the same workload has no spurious abort on the happy path.
#[tokio::test]
async fn destination_abort_bounds_fifty_item_source_work() {
    let started = Arc::new(AtomicUsize::new(0));
    let channel = TestChannel::pair();
    let peer = channel.clone();
    let source_started = started.clone();
    let source = tokio::spawn(async move {
        session::run_source(
            &FiftyItemSource {
                started_items: source_started,
            },
            &*channel,
            &Progress::default(),
        )
        .await
    });
    let destination = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(
            &FailAfterFirstItemDest,
            &*peer,
            &Progress::default(),
            &mut yes,
        )
        .await
    });

    let source_error = tokio::time::timeout(std::time::Duration::from_secs(2), source)
        .await
        .expect("destination abort must bound fifty-item source work")
        .expect("source task")
        .expect_err("source must observe destination abort");
    assert!(
        source_error
            .to_string()
            .contains("injected abort after item 1"),
        "source lost destination reason: {source_error}"
    );
    assert!(
        started.load(Ordering::SeqCst) <= 3,
        "source started too many backend items after abort: {}",
        started.load(Ordering::SeqCst)
    );
    destination
        .await
        .expect("destination task")
        .expect_err("injected destination failure");

    let started = Arc::new(AtomicUsize::new(0));
    let channel = TestChannel::pair();
    let peer = channel.clone();
    let source_started = started.clone();
    let source = tokio::spawn(async move {
        session::run_source(
            &FiftyItemSource {
                started_items: source_started,
            },
            &*channel,
            &Progress::default(),
        )
        .await
    });
    let ends = Arc::new(Mutex::new(Vec::new()));
    let destination_ends = ends.clone();
    let destination = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(
            &OrderedDest {
                ends: destination_ends,
            },
            &*peer,
            &Progress::default(),
            &mut yes,
        )
        .await
    });
    source.await.expect("source task").expect("source success");
    destination
        .await
        .expect("destination task")
        .expect("destination success");
    assert_eq!(started.load(Ordering::SeqCst), 50);
    assert_eq!(ends.lock().unwrap().len(), 50);
}

/// T-SESS5: the immutability audit also runs when the run FAILED — a source that
/// drifted during an aborted transfer is still caught (this is the case where a
/// half-applied write would otherwise hide).
#[tokio::test]
async fn aborted_run_still_audits_immutability() {
    struct MutatingFailingSource {
        calls: AtomicU64,
    }
    #[async_trait]
    impl Source for MutatingFailingSource {
        async fn analyze(&self) -> Result<BackupPlan> {
            Ok(demo_plan())
        }
        async fn stream_out(&self, _p: &BackupPlan, sink: &mut dyn ChunkSink) -> Result<()> {
            sink.send_chunk(1, 0, b"partial").await?;
            Err(rb_core::error::BackupError::phase(
                rb_core::error::Phase::Transfer,
                "simulated failure",
            ))
        }
        async fn fingerprint(&self) -> Result<String> {
            Ok(format!("fp-{}", self.calls.fetch_add(1, Ordering::SeqCst)))
        }
    }

    let ch = TestChannel::pair();
    let src = MutatingFailingSource {
        calls: AtomicU64::new(0),
    };
    let dst = MockDest {
        received: Arc::new(Mutex::new(Vec::new())),
    };
    let (p1, p2) = (Progress::default(), Progress::default());
    let ch2 = ch.clone();
    let s = tokio::spawn(async move { session::run_source(&src, &*ch, &p1).await });
    let d = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&dst, &*ch2, &p2, &mut yes).await
    });
    let serr = s.await.unwrap().expect_err("must fail");
    let _ = d.await.unwrap();
    assert!(
        matches!(serr, rb_core::error::BackupError::SourceMutated(_)),
        "drift during an aborted run must surface as SourceMutated, got: {serr}"
    );
}

/// T-SESS6: a plan whose format_version this build cannot interpret is refused
/// by the destination before any restore, and the source is told.
#[tokio::test]
async fn unsupported_plan_version_refused() {
    let ch = TestChannel::pair();
    let dst = MockDest {
        received: Arc::new(Mutex::new(Vec::new())),
    };
    let (p1, p2) = (Progress::default(), Progress::default());
    let ch2 = ch.clone();
    let s = tokio::spawn(async move { session::run_source(&FuturePlanSource, &*ch, &p1).await });
    let d = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&dst, &*ch2, &p2, &mut yes).await
    });
    let derr = d.await.unwrap().expect_err("destination must refuse");
    assert!(
        matches!(derr, rb_core::error::BackupError::PlanRejected(_)),
        "got: {derr}"
    );
    let serr = s.await.unwrap().expect_err("source must see the refusal");
    assert!(
        matches!(serr, rb_core::error::BackupError::PlanRejected(_)),
        "got: {serr}"
    );
}

/// T-SESS7: a failed preflight aborts before any apply and is reported as
/// Preflight (not as an operator rejection).
#[tokio::test]
async fn failed_preflight_aborts_before_apply() {
    let ch = TestChannel::pair();
    let src = MockSource {
        fp: "stable".into(),
        payload: vec![1u8; 32],
    };
    let (p1, p2) = (Progress::default(), Progress::default());
    let ch2 = ch.clone();
    let s = tokio::spawn(async move { session::run_source(&src, &*ch, &p1).await });
    let d = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&FailingPreflightDest, &*ch2, &p2, &mut yes).await
    });
    let derr = d.await.unwrap().expect_err("preflight must fail");
    assert!(
        matches!(derr, rb_core::error::BackupError::Preflight(_)),
        "got: {derr}"
    );
    assert!(s.await.unwrap().is_err(), "source must see the refusal");
}

struct UnrunnablePreflightDest;
#[async_trait]
impl Destination for UnrunnablePreflightDest {
    async fn validate(&self, _plan: &BackupPlan) -> Result<Preflight> {
        Err(rb_core::error::BackupError::phase(
            rb_core::error::Phase::Validate,
            "backend unreachable",
        ))
    }
    async fn stream_in(&self, _plan: &BackupPlan, _src: &mut dyn ChunkSource) -> Result<()> {
        panic!("must never apply: preflight could not run")
    }
    async fn verify(
        &self,
        _plan: &BackupPlan,
        _evidence: &RestoreEvidence,
    ) -> Result<VerificationReport> {
        panic!("must never verify: preflight could not run")
    }
}

/// A preflight that returns an error, rather than a failed check, must still
/// tell the source why it stops: the source reports a plan rejection carrying
/// the reason, not a closed stream.
#[tokio::test]
async fn a_preflight_that_cannot_run_reaches_the_source_as_a_rejection() {
    let ch = TestChannel::pair();
    let src = MockSource {
        fp: "stable".into(),
        payload: vec![1u8; 32],
    };
    let (p1, p2) = (Progress::default(), Progress::default());
    let ch2 = ch.clone();
    let s = tokio::spawn(async move { session::run_source(&src, &*ch, &p1).await });
    let d = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&UnrunnablePreflightDest, &*ch2, &p2, &mut yes).await
    });
    let derr = d.await.unwrap().expect_err("preflight must fail");
    assert!(derr.to_string().contains("backend unreachable"), "{derr}");
    let serr = s.await.unwrap().expect_err("source must see the refusal");
    assert!(
        matches!(serr, rb_core::error::BackupError::PlanRejected(_)),
        "got: {serr}"
    );
    assert!(serr.to_string().contains("backend unreachable"), "{serr}");
}

/// T-SESS8: `--max-rate` paces the payload without buffering ahead — a 4 KiB
/// payload at 4 KiB/s takes at least ~1 s of wall clock.
#[tokio::test]
async fn max_rate_paces_the_transfer() {
    let ch = TestChannel::pair();
    let payload = vec![3u8; 4096];
    let src = MockSource {
        fp: "stable".into(),
        payload,
    };
    let received = Arc::new(Mutex::new(Vec::new()));
    let dst = MockDest {
        received: received.clone(),
    };
    let (p1, p2) = (Progress::default(), Progress::default());
    let ch2 = ch.clone();
    let started = std::time::Instant::now();
    let s =
        tokio::spawn(async move { session::run_source_limited(&src, &*ch, &p1, Some(4096)).await });
    let d = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&dst, &*ch2, &p2, &mut yes).await
    });
    s.await.unwrap().expect("source ok");
    d.await.unwrap().expect("dest ok");
    assert!(
        started.elapsed() >= std::time::Duration::from_millis(900),
        "4 KiB at 4 KiB/s should take ~1s, took {:?}",
        started.elapsed()
    );
    assert_eq!(received.lock().unwrap().len(), 4096);
}

/// T-SESS9: both sides publish plan totals into `Progress`, so a reporter can
/// render items/bytes/percent/rate for the whole run (I-OBSERV).
#[tokio::test]
async fn both_sides_publish_progress_totals() {
    let ch = TestChannel::pair();
    let payload = vec![5u8; 2048];
    let src = MockSource {
        fp: "stable".into(),
        payload,
    };
    let dst = MockDest {
        received: Arc::new(Mutex::new(Vec::new())),
    };
    let (p1, p2) = (Progress::default(), Progress::default());
    let (r1, r2) = (p1.clone(), p2.clone());
    let ch2 = ch.clone();
    let s = tokio::spawn(async move { session::run_source(&src, &*ch, &p1).await });
    let d = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&dst, &*ch2, &p2, &mut yes).await
    });
    s.await.unwrap().expect("source ok");
    d.await.unwrap().expect("dest ok");
    // The read-back is progress too: the destination ends in the verify stage
    // with its item and byte totals announced; the cold source ends auditing.
    let verify = r2.snapshot();
    assert_eq!(verify.stage, rb_core::progress::Stage::Verifying);
    assert_eq!((verify.work_total, verify.work_bytes_total), (1, 2048));
    assert_eq!(r1.stage(), rb_core::progress::Stage::Auditing);
    for (side, p) in [("source", r1), ("destination", r2)] {
        let line = p.line(1.0);
        assert!(line.contains("items 1/1"), "{side}: {line}");
        assert!(line.contains("2.00 KiB/2.00 KiB"), "{side}: {line}");
        assert!(line.contains("(100.0%)"), "{side}: {line}");
    }
}

/// A destination that finalizes for longer than one peer-progress interval
/// after the last byte, the way PostgreSQL builds its indexes.
struct SlowFinalizeDest;

#[async_trait]
impl Destination for SlowFinalizeDest {
    async fn validate(&self, _plan: &BackupPlan) -> Result<Preflight> {
        Ok(Preflight::pass())
    }

    async fn stream_in(&self, _plan: &BackupPlan, src: &mut dyn ChunkSource) -> Result<()> {
        while !matches!(src.next().await?, ChunkEvent::End) {}
        if let Some(progress) = rb_core::progress::current() {
            progress.begin_work(
                rb_core::progress::Stage::Finalizing,
                "building indexes",
                3,
                0,
            );
            progress.work_step();
        }
        tokio::time::sleep(std::time::Duration::from_millis(2600)).await;
        Ok(())
    }

    async fn verify(
        &self,
        _plan: &BackupPlan,
        evidence: &RestoreEvidence,
    ) -> Result<VerificationReport> {
        Ok(evidence.report("slow in-memory destination read-back"))
    }
}

/// The source waiting for the verdict shows what the destination is doing:
/// the destination's own progress line reaches it over the control stream.
#[tokio::test]
async fn a_waiting_source_receives_the_destination_progress_line() {
    let ch = TestChannel::pair();
    let src = MockSource {
        fp: "stable".into(),
        payload: vec![1u8; 512],
    };
    let (p1, p2) = (Progress::default(), Progress::default());
    let seen = p1.clone();
    let ch2 = ch.clone();
    let s = tokio::spawn(async move { session::run_source(&src, &*ch, &p1).await });
    let d = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&SlowFinalizeDest, &*ch2, &p2, &mut yes).await
    });
    s.await.unwrap().expect("source ok");
    d.await.unwrap().expect("dest ok");
    let peer = seen
        .snapshot()
        .peer
        .expect("the destination sent its progress line");
    assert!(
        peer.starts_with("finalize: building indexes, step 1/3"),
        "{peer}"
    );
}

/// T-SESS1: full source→dest run; payload arrives intact, immutability holds.
#[tokio::test]
async fn full_run_ok() {
    let ch = TestChannel::pair();
    let payload = vec![42u8; 5000];
    let src = MockSource {
        fp: "stable".into(),
        payload: payload.clone(),
    };
    let received = Arc::new(Mutex::new(Vec::new()));
    let dst = MockDest {
        received: received.clone(),
    };
    let p1 = Progress::default();
    let p2 = Progress::default();
    let ch2 = ch.clone();

    let s = tokio::spawn(async move { session::run_source(&src, &*ch, &p1).await });
    let d = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&dst, &*ch2, &p2, &mut yes).await
    });
    s.await.unwrap().expect("source ok");
    d.await.unwrap().expect("dest ok");
    assert_eq!(*received.lock().unwrap(), payload);
}

/// A destination apply is not success until persisted state is read back. The
/// verification failure must reach the source before either side returns Ok.
#[tokio::test]
async fn destination_readback_failure_reaches_source() {
    let channel = TestChannel::pair();
    let peer = channel.clone();
    let source = MockSource {
        fp: "stable".into(),
        payload: vec![42; 128],
    };
    let source_task =
        tokio::spawn(
            async move { session::run_source(&source, &*channel, &Progress::default()).await },
        );
    let destination_task = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&FailingVerifyDest, &*peer, &Progress::default(), &mut yes).await
    });

    let destination_error = destination_task
        .await
        .unwrap()
        .expect_err("destination verification must fail");
    assert!(destination_error
        .to_string()
        .contains("persisted read-back mismatch"));
    let source_error = source_task
        .await
        .unwrap()
        .expect_err("source must receive verification failure");
    assert!(
        source_error
            .to_string()
            .contains("persisted read-back mismatch"),
        "{source_error}"
    );
}

/// T-SESS12: four data carriers preserve the same result as one carrier. The
/// first in-memory substream is control; all payload rides item-pinned streams.
#[tokio::test]
async fn multi_carrier_run_ok() {
    let ch = TestChannel::pair_carriers(4);
    let payload = vec![99u8; 5000];
    let src = MockSource {
        fp: "stable".into(),
        payload: payload.clone(),
    };
    let received = Arc::new(Mutex::new(Vec::new()));
    let dst = MockDest {
        received: received.clone(),
    };
    let (p1, p2) = (Progress::default(), Progress::default());
    let ch2 = ch.clone();
    let source = tokio::spawn(async move { session::run_source(&src, &*ch, &p1).await });
    let destination = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&dst, &*ch2, &p2, &mut yes).await
    });
    source.await.unwrap().unwrap();
    destination.await.unwrap().unwrap();
    assert_eq!(*received.lock().unwrap(), payload);
}

/// F1.1: the module-facing sequence is identical for one and four carriers.
/// The plan interleaves two metadata-only items, which must be skipped by the
/// carrier cursor rather than awaited on a data stream.
#[tokio::test]
async fn ordered_demux_matches_single_carrier_for_nine_items() {
    async fn run(carriers: usize) -> (Vec<u32>, String) {
        let ch = TestChannel::pair_carriers(carriers);
        let ends = Arc::new(Mutex::new(Vec::new()));
        let dest = OrderedDest { ends: ends.clone() };
        let (p1, p2) = (Progress::default(), Progress::default());
        let peer = ch.clone();
        let source = tokio::spawn(async move {
            session::run_source(&ManyItemSource { count: 9 }, &*ch, &p1).await
        });
        let destination = tokio::spawn(async move {
            let mut yes = |_: &BackupPlan| true;
            session::run_destination(&dest, &*peer, &p2, &mut yes).await
        });
        let source = source.await.unwrap().unwrap();
        destination.await.unwrap().unwrap();
        let order = ends.lock().unwrap().clone();
        (order, source.plan.render())
    }

    let (single_order, single_plan) = run(1).await;
    let (multi_order, multi_plan) = run(4).await;
    let expected = vec![1, 2, 4, 5, 6, 8, 9];
    assert_eq!(single_order, expected);
    assert_eq!(multi_order, expected);
    assert_eq!(single_plan, multi_plan);
}

/// V3.1: a source cannot report success after silently skipping a data-bearing
/// plan item; metadata-only entries remain valid with no `ItemEnd`.
#[tokio::test]
async fn completion_requires_every_data_bearing_plan_item() {
    let ch = TestChannel::pair();
    let dst = MockDest {
        received: Arc::new(Mutex::new(Vec::new())),
    };
    let (p1, p2) = (Progress::default(), Progress::default());
    let ch2 = ch.clone();
    let source = tokio::spawn(async move { session::run_source(&SkippingSource, &*ch, &p1).await });
    let destination = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&dst, &*ch2, &p2, &mut yes).await
    });
    let err = destination
        .await
        .expect("destination task")
        .expect_err("missing item must fail verification");
    let message = format!("{err}");
    assert!(
        message.contains("missing=[2]")
            || (message.contains("planned item=2") && message.contains("completed")),
        "got: {err}"
    );
    let _ = source.await.expect("source task");

    let ch = TestChannel::pair();
    let dst = MockDest {
        received: Arc::new(Mutex::new(Vec::new())),
    };
    let (p1, p2) = (Progress::default(), Progress::default());
    let ch2 = ch.clone();
    let source =
        tokio::spawn(async move { session::run_source(&MetadataOnlySource, &*ch, &p1).await });
    let destination = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&dst, &*ch2, &p2, &mut yes).await
    });
    source
        .await
        .expect("source task")
        .expect("metadata source ok");
    destination
        .await
        .expect("destination task")
        .expect("metadata-only item needs no ItemEnd");
}

/// T-SESS2: a destination that rejects the plan aborts cleanly; source sees it.
#[tokio::test]
async fn rejected_plan_aborts() {
    let ch = TestChannel::pair();
    let src = MockSource {
        fp: "stable".into(),
        payload: vec![1u8; 16],
    };
    let dst = MockDest {
        received: Arc::new(Mutex::new(Vec::new())),
    };
    let (p1, p2) = (Progress::default(), Progress::default());
    let ch2 = ch.clone();
    let s = tokio::spawn(async move { session::run_source(&src, &*ch, &p1).await });
    let d = tokio::spawn(async move {
        let mut no = |_: &BackupPlan| false;
        session::run_destination(&dst, &*ch2, &p2, &mut no).await
    });
    assert!(s.await.unwrap().is_err(), "source should see rejection");
    assert!(d.await.unwrap().is_err(), "dest should report rejection");
}

/// A destination opened with overwrite permission: what it would replace is
/// named by `overwrite_target`, and its preflight says what is already there.
struct OverwritingDest {
    received: Arc<Mutex<Vec<u8>>>,
}

#[async_trait]
impl Destination for OverwritingDest {
    async fn validate(&self, _plan: &BackupPlan) -> Result<Preflight> {
        Ok(Preflight::pass().check(
            "exists",
            true,
            "'appdb' exists — will be overwritten (--overwrite)",
        ))
    }

    fn overwrite_target(&self) -> Option<OverwriteTarget> {
        Some(OverwriteTarget {
            confirm: "db.example:5432".into(),
            identity: vec![("server".into(), "db.example:5432".into())],
            effect: "existing databases are dropped".into(),
        })
    }

    async fn stream_in(&self, _plan: &BackupPlan, src: &mut dyn ChunkSource) -> Result<()> {
        loop {
            match src.next().await? {
                ChunkEvent::Chunk { data, .. } => {
                    self.received.lock().unwrap().extend_from_slice(&data)
                }
                ChunkEvent::ItemEnd { .. } => {}
                ChunkEvent::ItemSkipped { .. } => {}
                ChunkEvent::End => return Ok(()),
            }
        }
    }

    async fn verify(
        &self,
        _plan: &BackupPlan,
        evidence: &RestoreEvidence,
    ) -> Result<VerificationReport> {
        Ok(evidence.report("in-memory overwrite read-back"))
    }
}

/// An accept policy sees the plan only, so it can never approve an overwrite:
/// even one that says yes to everything is overruled, before anything is
/// applied, and the source learns why.
#[tokio::test]
async fn an_overwrite_is_refused_by_a_policy_that_cannot_show_it() {
    let ch = TestChannel::pair();
    let src = MockSource {
        fp: "stable".into(),
        payload: vec![1u8; 16],
    };
    let received = Arc::new(Mutex::new(Vec::new()));
    let dst = OverwritingDest {
        received: received.clone(),
    };
    let (p1, p2) = (Progress::default(), Progress::default());
    let ch2 = ch.clone();
    let s = tokio::spawn(async move { session::run_source(&src, &*ch, &p1).await });
    let d = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&dst, &*ch2, &p2, &mut yes).await
    });
    let derr = d
        .await
        .unwrap()
        .expect_err("an unconfirmed overwrite is refused");
    assert!(
        matches!(&derr, rb_core::error::BackupError::PlanRejected(reason)
            if reason.contains("the overwrite was not confirmed")),
        "got: {derr}"
    );
    let serr = s.await.unwrap().expect_err("the source sees the refusal");
    assert!(
        format!("{serr}").contains("the overwrite was not confirmed"),
        "the source learns why: {serr}"
    );
    assert!(received.lock().unwrap().is_empty(), "nothing was applied");
}

/// A review sees the whole decision — the plan, the passing preflight with
/// what the destination holds, and the overwrite target — and only its
/// approval applies the plan; its refusal is reported as an unconfirmed
/// overwrite on both peers.
#[tokio::test]
async fn a_reviewed_overwrite_is_shown_the_target_and_the_preflight() {
    for confirmed in [true, false] {
        let ch = TestChannel::pair();
        let payload = vec![7u8; 64];
        let src = MockSource {
            fp: "stable".into(),
            payload: payload.clone(),
        };
        let received = Arc::new(Mutex::new(Vec::new()));
        let dst = OverwritingDest {
            received: received.clone(),
        };
        let seen = Arc::new(Mutex::new(Vec::new()));
        let (p1, p2) = (Progress::default(), Progress::default());
        let ch2 = ch.clone();
        let s = tokio::spawn(async move { session::run_source(&src, &*ch, &p1).await });
        let log = seen.clone();
        let d = tokio::spawn(async move {
            let mut review = move |review: &session::PlanReview<'_>| {
                log.lock().unwrap().push((
                    review.overwrite.map(|target| target.confirm.clone()),
                    review.preflight.checks.len(),
                    review.plan.items.len(),
                ));
                std::future::ready(confirmed)
            };
            session::run_destination_reviewed(&dst, &*ch2, &p2, &mut review).await
        });
        let (source, destination) = (s.await.unwrap(), d.await.unwrap());
        assert_eq!(
            *seen.lock().unwrap(),
            [(Some("db.example:5432".to_string()), 1, 1)],
            "the review is consulted once, with the target and the preflight"
        );
        if confirmed {
            source.expect("source ok");
            destination.expect("dest ok");
            assert_eq!(*received.lock().unwrap(), payload);
        } else {
            let derr = destination.expect_err("a refused overwrite stops");
            assert!(
                format!("{derr}").contains("the overwrite was not confirmed"),
                "{derr}"
            );
            assert!(source.is_err(), "the source sees the refusal");
            assert!(received.lock().unwrap().is_empty(), "nothing was applied");
        }
    }
}

/// A destination that overwrites nothing is reviewed without a target, so a
/// plain plan approval stays a plain plan approval.
#[tokio::test]
async fn a_plain_plan_is_reviewed_without_an_overwrite_target() {
    let ch = TestChannel::pair();
    let src = MockSource {
        fp: "stable".into(),
        payload: vec![3u8; 16],
    };
    let dst = MockDest {
        received: Arc::new(Mutex::new(Vec::new())),
    };
    let (p1, p2) = (Progress::default(), Progress::default());
    let ch2 = ch.clone();
    let s = tokio::spawn(async move { session::run_source(&src, &*ch, &p1).await });
    let d = tokio::spawn(async move {
        let mut review =
            |review: &session::PlanReview<'_>| std::future::ready(review.overwrite.is_none());
        session::run_destination_reviewed(&dst, &*ch2, &p2, &mut review).await
    });
    s.await.unwrap().expect("source ok");
    d.await.unwrap().expect("dest ok");
}

/// T-SESS3: a source that mutates during the run is caught by the audit.
#[tokio::test]
async fn mutating_source_caught() {
    let ch = TestChannel::pair();
    let src = MutatingSource {
        calls: AtomicU64::new(0),
    };
    let dst = MockDest {
        received: Arc::new(Mutex::new(Vec::new())),
    };
    let (p1, p2) = (Progress::default(), Progress::default());
    let ch2 = ch.clone();
    let s = tokio::spawn(async move { session::run_source(&src, &*ch, &p1).await });
    let d = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&dst, &*ch2, &p2, &mut yes).await
    });
    let serr = s.await.unwrap();
    let derr = d.await.unwrap();
    let err = serr.expect_err("must trip immutability guard");
    assert!(
        matches!(err, rb_core::error::BackupError::SourceMutated(_)),
        "got: {err}"
    );
    assert!(
        derr.is_err(),
        "destination must not report success before source immutability proof"
    );
}

/// T-IMMUT-PANIC: a panic inside the source pipeline must not skip the
/// immutability audit. The run is reported as a failure that names the panic,
/// and the source has been fingerprinted twice — before and after.
#[tokio::test]
async fn panic_in_stream_out_still_runs_the_after_audit() {
    let channel = TestChannel::pair();
    let fingerprints = Arc::new(AtomicUsize::new(0));
    let source = PanickingSource {
        fingerprints: fingerprints.clone(),
        drifting: false,
    };
    let destination = MockDest {
        received: Arc::new(Mutex::new(Vec::new())),
    };
    let (p1, p2) = (Progress::default(), Progress::default());
    let channel2 = channel.clone();
    let s = tokio::spawn(async move { session::run_source(&source, &*channel, &p1).await });
    let d = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&destination, &*channel2, &p2, &mut yes).await
    });
    let error = s
        .await
        .unwrap()
        .expect_err("a panicking source must not report success");
    assert!(
        matches!(error, rb_core::error::BackupError::Other(_)),
        "the panic must surface as an error, got: {error}"
    );
    assert!(
        error.to_string().contains("panicked"),
        "the error must name the panic: {error}"
    );
    assert_eq!(
        fingerprints.load(Ordering::SeqCst),
        2,
        "the audit must have run after the panic, not only before it"
    );
    assert!(
        d.await.unwrap().is_err(),
        "the destination must not report success for a run that panicked"
    );
}

/// T-IMMUT-PANIC: and when the source really did change, the panic is not the
/// headline — `SourceMutated` is, because that is the invariant the caller has
/// to act on.
#[tokio::test]
async fn panic_with_mutated_fingerprint_reports_source_mutated() {
    let channel = TestChannel::pair();
    let fingerprints = Arc::new(AtomicUsize::new(0));
    let source = PanickingSource {
        fingerprints: fingerprints.clone(),
        drifting: true,
    };
    let destination = MockDest {
        received: Arc::new(Mutex::new(Vec::new())),
    };
    let (p1, p2) = (Progress::default(), Progress::default());
    let channel2 = channel.clone();
    let s = tokio::spawn(async move { session::run_source(&source, &*channel, &p1).await });
    let d = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&destination, &*channel2, &p2, &mut yes).await
    });
    let error = s
        .await
        .unwrap()
        .expect_err("a drifted source must not report success");
    assert!(
        matches!(error, rb_core::error::BackupError::SourceMutated(_)),
        "drift found on the panic path must be reported as SourceMutated, got: {error}"
    );
    assert_eq!(fingerprints.load(Ordering::SeqCst), 2);
    assert!(d.await.unwrap().is_err());
}

/// A destination that applied the payload and then failed must be told, so the
/// module can remove the uncertified copy it is holding. A failure *before* the
/// payload landed has nothing to undo and must not trigger it.
#[tokio::test]
async fn a_failure_after_apply_lets_the_destination_undo_what_it_wrote() {
    let channel = TestChannel::pair();
    let peer = channel.clone();
    let source = MockSource {
        fp: "stable".into(),
        payload: vec![7; 64],
    };
    let abandoned = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let destination = AbandonRecordingDest {
        abandoned: abandoned.clone(),
    };
    let source_task =
        tokio::spawn(
            async move { session::run_source(&source, &*channel, &Progress::default()).await },
        );
    let destination_task = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        let result =
            session::run_destination(&destination, &*peer, &Progress::default(), &mut yes).await;
        (result, destination)
    });

    let (result, destination) = destination_task.await.unwrap();
    result.expect_err("destination verification must fail");
    let _ = source_task.await.unwrap();
    assert_eq!(
        destination
            .abandoned
            .load(std::sync::atomic::Ordering::Relaxed),
        1,
        "the destination was never told the run failed after apply"
    );
}

/// The mirror: a preflight refusal happens before anything is written, so the
/// destination must not be asked to undo a restore it never started.
#[tokio::test]
async fn a_refused_plan_does_not_ask_the_destination_to_undo_anything() {
    let channel = TestChannel::pair();
    let peer = channel.clone();
    let source = MockSource {
        fp: "stable".into(),
        payload: vec![7; 64],
    };
    let source_task =
        tokio::spawn(
            async move { session::run_source(&source, &*channel, &Progress::default()).await },
        );
    let destination_task = tokio::spawn(async move {
        let mut no = |_: &BackupPlan| false;
        let destination = AbandonRecordingDest::default();
        let result =
            session::run_destination(&destination, &*peer, &Progress::default(), &mut no).await;
        (result, destination)
    });

    let (result, destination) = destination_task.await.unwrap();
    result.expect_err("a refused plan must fail the destination");
    let _ = source_task.await.unwrap();
    assert_eq!(
        destination
            .abandoned
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "nothing was applied, so there was nothing to undo"
    );
}

/// A plan above `MAX_PLAN_ITEMS` is refused by the SOURCE, before the payload
/// stream is ever opened (T-SESS-PLAN-CAP).
///
/// The destination has always rejected such a plan on receipt, but only after
/// the source had fingerprinted, walked and analysed the whole backend and
/// pushed the plan across — hours of source I/O reported back as a peer-side
/// Connect failure. The cap is a property of the plan, so the side that builds
/// the plan is the side that must name it.
struct OversizedPlanSource {
    streamed: Arc<AtomicUsize>,
}

#[async_trait]
impl Source for OversizedPlanSource {
    async fn analyze(&self) -> Result<BackupPlan> {
        Ok(many_item_plan(
            u32::try_from(rb_core::channel::MAX_PLAN_ITEMS + 1).expect("cap fits in u32"),
        ))
    }

    async fn stream_out(&self, _plan: &BackupPlan, _sink: &mut dyn ChunkSink) -> Result<()> {
        self.streamed.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn fingerprint(&self) -> Result<String> {
        Ok("stable-oversized".into())
    }
}

#[tokio::test]
async fn an_oversized_plan_is_refused_by_the_source_before_any_payload_moves() {
    let channel = TestChannel::pair();
    let streamed = Arc::new(AtomicUsize::new(0));
    let source = OversizedPlanSource {
        streamed: streamed.clone(),
    };

    let error = session::run_source(&source, &*channel, &Progress::default())
        .await
        .expect_err("a plan above the item cap must not be sent");

    assert!(
        error.to_string().contains("limit is"),
        "the refusal must name the ceiling: {error}"
    );
    assert_eq!(
        streamed.load(Ordering::Relaxed),
        0,
        "no payload may be streamed for a plan the source already refused"
    );
    assert_eq!(
        channel.consumer.lock().unwrap().len(),
        2,
        "the refusal must land before a substream is taken from the channel"
    );
}

/// A source opened for a hot backup: it stays online, so its fingerprint
/// differs on every call (a cold one stays put), and `plan_mode` lets a test
/// make it build the wrong kind of plan. `fingerprints` counts the audit calls.
struct HotSource {
    fingerprints: Arc<AtomicUsize>,
    hot: bool,
    plan_mode: BackupMode,
}

#[async_trait]
impl Source for HotSource {
    async fn analyze(&self) -> Result<BackupPlan> {
        let mut plan = demo_plan();
        plan.mode = self.plan_mode.clone();
        Ok(plan)
    }
    async fn stream_out(&self, _p: &BackupPlan, sink: &mut dyn ChunkSink) -> Result<()> {
        sink.send_chunk(1, 0, b"x").await?;
        sink.finish_item(1, 1, &rb_core::wire::blake3_hex(b"x"))
            .await
    }
    async fn fingerprint(&self) -> Result<String> {
        let n = self.fingerprints.fetch_add(1, Ordering::SeqCst);
        if self.hot {
            Ok(format!("fp-{n}"))
        } else {
            Ok("fp-stable".to_string())
        }
    }
    fn hot_backup(&self) -> bool {
        self.hot
    }
}

/// A destination whose operator did (or did not) pass `--hot-backup`.
struct ConsentingDest {
    consents: bool,
    applied: Arc<AtomicUsize>,
}

#[async_trait]
impl Destination for ConsentingDest {
    async fn validate(&self, _plan: &BackupPlan) -> Result<Preflight> {
        Ok(Preflight::pass())
    }
    fn accepts_hot_backup(&self) -> bool {
        self.consents
    }
    async fn stream_in(&self, _plan: &BackupPlan, src: &mut dyn ChunkSource) -> Result<()> {
        self.applied.fetch_add(1, Ordering::SeqCst);
        loop {
            if let ChunkEvent::End = src.next().await? {
                return Ok(());
            }
        }
    }
    async fn verify(
        &self,
        _plan: &BackupPlan,
        evidence: &RestoreEvidence,
    ) -> Result<VerificationReport> {
        Ok(evidence.report("in-memory destination read-back"))
    }
}

fn hot_source(fingerprints: &Arc<AtomicUsize>) -> HotSource {
    HotSource {
        fingerprints: fingerprints.clone(),
        hot: true,
        plan_mode: BackupMode::HotSnapshot,
    }
}

/// `--hot-backup` on both sides: a source that changes under the run completes
/// and is verified, and it is never fingerprinted — the audit a live source
/// fails by construction is skipped, not run and ignored.
#[tokio::test]
async fn a_hot_backup_skips_the_immutability_audit() {
    let ch = TestChannel::pair();
    let fingerprints = Arc::new(AtomicUsize::new(0));
    let src = hot_source(&fingerprints);
    let applied = Arc::new(AtomicUsize::new(0));
    let dst = ConsentingDest {
        consents: true,
        applied: applied.clone(),
    };
    let (p1, p2) = (Progress::default(), Progress::default());
    let ch2 = ch.clone();
    let s = tokio::spawn(async move { session::run_source(&src, &*ch, &p1).await });
    let d = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&dst, &*ch2, &p2, &mut yes).await
    });
    let outcome = s
        .await
        .unwrap()
        .expect("a hot backup of a drifting source succeeds");
    assert_eq!(outcome.plan.mode, BackupMode::HotSnapshot);
    let plan = d
        .await
        .unwrap()
        .expect("the consenting destination restores it");
    assert_eq!(plan.mode, BackupMode::HotSnapshot);
    assert_eq!(applied.load(Ordering::SeqCst), 1);
    assert_eq!(
        fingerprints.load(Ordering::SeqCst),
        0,
        "a hot source must not be fingerprinted"
    );
}

/// The destination's operator has to accept a hot backup too: without its own
/// `--hot-backup` the plan fails preflight before anything is applied.
#[tokio::test]
async fn a_hot_plan_fails_preflight_without_destination_consent() {
    let ch = TestChannel::pair();
    let fingerprints = Arc::new(AtomicUsize::new(0));
    let src = hot_source(&fingerprints);
    let applied = Arc::new(AtomicUsize::new(0));
    let dst = ConsentingDest {
        consents: false,
        applied: applied.clone(),
    };
    let (p1, p2) = (Progress::default(), Progress::default());
    let ch2 = ch.clone();
    let s = tokio::spawn(async move { session::run_source(&src, &*ch, &p1).await });
    let d = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&dst, &*ch2, &p2, &mut yes).await
    });
    let derr = d.await.unwrap().expect_err("no consent, no restore");
    assert!(
        matches!(derr, rb_core::error::BackupError::Preflight(_)),
        "got: {derr}"
    );
    // Both peers name the failed check, not only "preflight failed".
    let derr = derr.to_string();
    assert!(
        derr.starts_with("preflight failed: hot backup: ") && !derr.contains("failed: preflight"),
        "{derr}"
    );
    let serr = s
        .await
        .unwrap()
        .expect_err("source must see the refusal")
        .to_string();
    assert!(
        serr.starts_with("plan rejected: destination preflight failed: hot backup: "),
        "{serr}"
    );
    assert_eq!(applied.load(Ordering::SeqCst), 0, "nothing may be applied");
}

/// The plan's mode is what asks the destination for consent, so a source must
/// not skip the audit behind a plan that claims a cold copy — nor claim a
/// snapshot it did not take. Both are refused before a substream is taken.
#[tokio::test]
async fn a_source_whose_plan_mode_contradicts_its_hot_flag_is_refused() {
    for (hot, plan_mode) in [
        (true, BackupMode::Copy1to1),
        (false, BackupMode::HotSnapshot),
    ] {
        let ch = TestChannel::pair();
        let src = HotSource {
            fingerprints: Arc::new(AtomicUsize::new(0)),
            hot,
            plan_mode,
        };
        let error = session::run_source(&src, &*ch, &Progress::default())
            .await
            .expect_err("a contradictory plan must not be sent");
        assert!(
            error.to_string().contains("[Analyze]"),
            "hot={hot}: expected an Analyze-phase refusal, got: {error}"
        );
        assert_eq!(
            ch.provider.lock().unwrap().len(),
            2,
            "hot={hot}: the refusal must land before a substream is taken"
        );
    }
}
