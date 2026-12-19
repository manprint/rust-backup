//! Best-effort restore (`--dangerous-skip-verify`) over an in-memory channel
//! (T-BEST*): the destination reads nothing back, goes on past what it can
//! survive, removes nothing, and both peers say NOT VERIFIED — while the
//! source stays read-only and audited exactly as in any other run.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use rb_core::best_effort::Failures;
use rb_core::channel::{ChunkEvent, ChunkSink, ChunkSource, DataChannel, DuplexStream};
use rb_core::error::{BackupError, Phase, Result};
use rb_core::module::{Destination, Source};
use rb_core::plan::{BackupMode, BackupPlan, IntegritySpec, PlanItem, Preflight};
use rb_core::progress::Progress;
use rb_core::session;
use rb_core::verification::{RestoreEvidence, VerificationReport};
use rb_core::wire::{self, ControlFrame};

struct TestChannel {
    consumer: Mutex<Vec<Box<dyn DuplexStream>>>,
    provider: Mutex<Vec<Box<dyn DuplexStream>>>,
    carriers: usize,
}

impl TestChannel {
    fn pair_carriers(carriers: usize) -> Arc<Self> {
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

fn plan_of(names: &[&str]) -> BackupPlan {
    BackupPlan {
        format_version: rb_core::plan::PLAN_FORMAT_VERSION,
        module: "mock".into(),
        mode: BackupMode::Copy1to1,
        created_at: "2026-06-20T00:00:00Z".into(),
        source_summary: format!("{} items", names.len()),
        items: names
            .iter()
            .enumerate()
            .map(|(index, name)| PlanItem {
                id: index as u32 + 1,
                ordinal: index as u32,
                kind: "blob".into(),
                name: (*name).to_string(),
                estimated_bytes: 4,
                meta: serde_json::Value::Null,
            })
            .collect(),
        estimated_bytes: 4 * names.len() as u64,
        integrity: IntegritySpec::default(),
        payload: serde_json::json!({}),
        segment: None,
    }
}

/// How the mock source behaves.
#[derive(Clone, Copy, Default)]
struct SourceBehaviour {
    /// Give up item 2 with `skip_item` (an item it cannot read).
    skip_second: bool,
    /// Declare a wrong digest for item 3.
    corrupt_third: bool,
    /// Change the fingerprint between the audits.
    mutate: bool,
}

struct MockSource {
    behaviour: SourceBehaviour,
    fingerprints: AtomicUsize,
}

impl MockSource {
    fn new(behaviour: SourceBehaviour) -> Self {
        Self {
            behaviour,
            fingerprints: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl Source for MockSource {
    async fn analyze(&self) -> Result<BackupPlan> {
        Ok(plan_of(&["a", "b", "c"]))
    }
    async fn stream_out(&self, plan: &BackupPlan, sink: &mut dyn ChunkSink) -> Result<()> {
        for item in &plan.items {
            if item.id == 2 && self.behaviour.skip_second {
                sink.skip_item(2, "item 2: permission denied while reading it")
                    .await?;
                continue;
            }
            let data = format!("{:>4}", item.name).into_bytes();
            sink.send_chunk(item.id, 0, &data).await?;
            let digest = if item.id == 3 && self.behaviour.corrupt_third {
                wire::blake3_hex(b"something else")
            } else {
                wire::blake3_hex(&data)
            };
            sink.finish_item(item.id, data.len() as u64, &digest)
                .await?;
        }
        Ok(())
    }
    async fn fingerprint(&self) -> Result<String> {
        let calls = self.fingerprints.fetch_add(1, Ordering::SeqCst);
        Ok(if self.behaviour.mutate {
            format!("fp-{calls}")
        } else {
            "fp-stable".to_string()
        })
    }
}

/// How the mock destination behaves.
#[derive(Clone, Copy, Default)]
struct DestBehaviour {
    /// Restore best effort (`--dangerous-skip-verify`).
    best_effort: bool,
    /// Fail to write item 1 — a failure the restore survives.
    refuse_first: bool,
    /// Fail the whole restore after item 1 — one it does not survive.
    fatal_after_first: bool,
    /// A failed preflight check, and whether it is a guard.
    failed_check: Option<bool>,
}

#[derive(Default)]
struct Observed {
    written: Mutex<Vec<u32>>,
    verified: AtomicBool,
    finished_unverified: AtomicBool,
    abandoned: AtomicBool,
    streamed_in: AtomicBool,
}

struct MockDest {
    behaviour: DestBehaviour,
    failures: Option<Failures>,
    observed: Arc<Observed>,
}

impl MockDest {
    fn new(behaviour: DestBehaviour) -> (Self, Arc<Observed>) {
        let observed = Arc::new(Observed::default());
        (
            Self {
                behaviour,
                failures: behaviour.best_effort.then(Failures::new),
                observed: Arc::clone(&observed),
            },
            observed,
        )
    }
}

#[async_trait]
impl Destination for MockDest {
    fn max_carriers(&self) -> usize {
        8
    }
    async fn validate(&self, _plan: &BackupPlan) -> Result<Preflight> {
        let preflight = Preflight::pass().check("space", true, "enough");
        Ok(match self.behaviour.failed_check {
            None => preflight,
            Some(false) => preflight.check("version", false, "destination older than source"),
            Some(true) => preflight.guard("target", false, "the target already holds data"),
        })
    }
    fn best_effort(&self) -> Option<Failures> {
        self.failures.clone()
    }
    async fn stream_in(&self, _plan: &BackupPlan, src: &mut dyn ChunkSource) -> Result<()> {
        self.observed.streamed_in.store(true, Ordering::SeqCst);
        loop {
            match src.next().await? {
                ChunkEvent::ItemEnd { item_id, .. } => {
                    if item_id == 1 && self.behaviour.refuse_first {
                        let failures = self.failures.as_ref().ok_or_else(|| {
                            BackupError::phase(Phase::Apply, "item 1: refused by the backend")
                        })?;
                        failures.record("item 1", "refused by the backend");
                        continue;
                    }
                    self.observed.written.lock().unwrap().push(item_id);
                    if item_id == 1 && self.behaviour.fatal_after_first {
                        return Err(BackupError::phase(
                            Phase::Apply,
                            "the backend connection was lost",
                        ));
                    }
                }
                ChunkEvent::End => return Ok(()),
                ChunkEvent::Chunk { .. } | ChunkEvent::ItemSkipped { .. } => {}
            }
        }
    }
    async fn verify(
        &self,
        _plan: &BackupPlan,
        evidence: &RestoreEvidence,
    ) -> Result<VerificationReport> {
        self.observed.verified.store(true, Ordering::SeqCst);
        Ok(evidence.report("mock read-back"))
    }
    async fn finish_unverified(&self, _plan: &BackupPlan) -> Result<()> {
        self.observed
            .finished_unverified
            .store(true, Ordering::SeqCst);
        Ok(())
    }
    async fn abandon(&self) {
        self.observed.abandoned.store(true, Ordering::SeqCst);
    }
}

async fn run_pair(
    carriers: usize,
    source: MockSource,
    dest: MockDest,
) -> (
    Result<session::SourceOutcome>,
    Result<BackupPlan>,
    Arc<MockSource>,
) {
    let channel = TestChannel::pair_carriers(carriers);
    let peer = Arc::clone(&channel);
    let source = Arc::new(source);
    let running = Arc::clone(&source);
    let source_side = tokio::spawn(async move {
        session::run_source(&*running, &*channel, &Progress::default()).await
    });
    let dest_side = tokio::spawn(async move {
        let mut yes = |_: &BackupPlan| true;
        session::run_destination(&dest, &*peer, &Progress::default(), &mut yes).await
    });
    let (source_result, dest_result) = tokio::time::timeout(Duration::from_secs(20), async {
        (source_side.await.unwrap(), dest_side.await.unwrap())
    })
    .await
    .expect("the run must end");
    (source_result, dest_result, source)
}

/// T-BEST1: a failure the restore survives is recorded, the run completes on
/// both peers, nothing is read back or removed, and both say NOT VERIFIED.
#[tokio::test]
async fn a_best_effort_restore_goes_on_and_both_peers_say_not_verified() {
    for carriers in [1, 4] {
        let (dest, observed) = MockDest::new(DestBehaviour {
            best_effort: true,
            refuse_first: true,
            ..Default::default()
        });
        let failures = dest.failures.clone().unwrap();
        let (source, restored, mock) =
            run_pair(carriers, MockSource::new(SourceBehaviour::default()), dest).await;
        let outcome = source.expect("the source completes");
        restored.expect("the destination completes");
        let report = outcome.verification;
        assert!(report.unverified, "{report:?}");
        assert_eq!(report.failures, 1, "{report:?}");
        assert_eq!(report.failure_lines, vec!["item 1: refused by the backend"]);
        assert!(report.detail.contains("NOT VERIFIED"), "{}", report.detail);
        assert!(
            !observed.verified.load(Ordering::SeqCst),
            "nothing is read back"
        );
        assert!(observed.finished_unverified.load(Ordering::SeqCst));
        assert!(!observed.abandoned.load(Ordering::SeqCst));
        assert_eq!(*observed.written.lock().unwrap(), vec![2, 3]);
        assert_eq!(failures.total(), 1);
        // The source is audited before and after, as in any cold run.
        assert_eq!(mock.fingerprints.load(Ordering::SeqCst), 2);
    }
}

/// T-BEST2: a failure the restore cannot survive stops it, and nothing it
/// wrote is removed — unlike any other run, where `abandon` undoes it.
#[tokio::test]
async fn a_stopped_best_effort_restore_removes_nothing() {
    let (dest, observed) = MockDest::new(DestBehaviour {
        best_effort: true,
        fatal_after_first: true,
        ..Default::default()
    });
    let (source, restored, mock) =
        run_pair(1, MockSource::new(SourceBehaviour::default()), dest).await;
    let error = restored.expect_err("the restore stops");
    assert!(error.to_string().contains("connection was lost"), "{error}");
    source.expect_err("the source learns the restore stopped");
    assert_eq!(*observed.written.lock().unwrap(), vec![1]);
    assert!(
        !observed.abandoned.load(Ordering::SeqCst),
        "nothing is removed"
    );
    // The failure-path audit of the source still ran.
    assert_eq!(mock.fingerprints.load(Ordering::SeqCst), 2);
}

/// T-BEST3: the source stays audited. A source that changed during the run
/// fails as `SourceMutated` even when the destination restores best effort;
/// the destination, told so after it applied everything, keeps what it wrote
/// — where any other run undoes it.
#[tokio::test]
async fn a_best_effort_restore_never_hides_a_changed_source() {
    let mutating = SourceBehaviour {
        mutate: true,
        ..Default::default()
    };
    let (dest, observed) = MockDest::new(DestBehaviour {
        best_effort: true,
        ..Default::default()
    });
    let (source, restored, mock) = run_pair(1, MockSource::new(mutating), dest).await;
    let error = source.expect_err("a changed source fails the run");
    assert!(
        matches!(error, BackupError::SourceMutated(_)),
        "a best-effort destination must not relax the source audit: {error}"
    );
    // Before, after the transfer, and once more on the failure path.
    assert!(mock.fingerprints.load(Ordering::SeqCst) >= 2);
    let error = restored.expect_err("the destination learns the source changed");
    assert!(
        error.to_string().contains("source rejected completion"),
        "{error}"
    );
    assert!(
        !observed.abandoned.load(Ordering::SeqCst),
        "nothing is removed"
    );
    assert_eq!(*observed.written.lock().unwrap(), vec![1, 2, 3]);

    // The control case: the same run without the flag is undone.
    let (dest, observed) = MockDest::new(DestBehaviour::default());
    let (source, restored, _) = run_pair(1, MockSource::new(mutating), dest).await;
    assert!(matches!(source, Err(BackupError::SourceMutated(_))));
    restored.expect_err("the destination learns the source changed");
    assert!(observed.abandoned.load(Ordering::SeqCst));
}

/// T-BEST4: a source item that cannot be read is given up only when the
/// destination restores best effort; any other run fails on it, as before.
#[tokio::test]
async fn the_source_gives_up_an_item_only_for_a_best_effort_destination() {
    for carriers in [1, 4] {
        let (dest, observed) = MockDest::new(DestBehaviour {
            best_effort: true,
            ..Default::default()
        });
        let skipping = SourceBehaviour {
            skip_second: true,
            ..Default::default()
        };
        let (source, restored, _) = run_pair(carriers, MockSource::new(skipping), dest).await;
        let report = source.expect("the source completes").verification;
        restored.expect("the destination completes");
        assert!(report.unverified);
        assert_eq!(report.items_skipped, 1, "{report:?}");
        assert_eq!(*observed.written.lock().unwrap(), vec![1, 3]);

        let (dest, _) = MockDest::new(DestBehaviour::default());
        let (source, _, _) = run_pair(carriers, MockSource::new(skipping), dest).await;
        let error = source.expect_err("a verified run cannot give up an item");
        assert!(error.to_string().contains("permission denied"), "{error}");
    }
}

/// T-BEST5: an item whose bytes do not match the source's digest is recorded
/// and restored as it arrived; any other run fails on it.
#[tokio::test]
async fn a_digest_mismatch_is_recorded_not_fatal_in_a_best_effort_restore() {
    for carriers in [1, 4] {
        let corrupt = SourceBehaviour {
            corrupt_third: true,
            ..Default::default()
        };
        let (dest, observed) = MockDest::new(DestBehaviour {
            best_effort: true,
            ..Default::default()
        });
        let (source, restored, _) = run_pair(carriers, MockSource::new(corrupt), dest).await;
        let report = source.expect("the source completes").verification;
        restored.expect("the destination completes");
        assert_eq!(report.failures, 1, "{report:?}");
        assert!(
            report.failure_lines[0].contains("item=3")
                && report.failure_lines[0].contains("blake3"),
            "{report:?}"
        );
        assert_eq!(*observed.written.lock().unwrap(), vec![1, 2, 3]);

        let (dest, _) = MockDest::new(DestBehaviour::default());
        let (_, restored, _) = run_pair(carriers, MockSource::new(corrupt), dest).await;
        let error = restored.expect_err("a verified run fails on it");
        assert!(error.to_string().contains("blake3"), "{error}");
    }
}

/// T-BEST6: a failed preflight check is gone past and recorded, unless it
/// guards what the destination already holds.
#[tokio::test]
async fn a_best_effort_restore_goes_past_failed_checks_but_not_guards() {
    let (dest, observed) = MockDest::new(DestBehaviour {
        best_effort: true,
        failed_check: Some(false),
        ..Default::default()
    });
    let (source, restored, _) =
        run_pair(1, MockSource::new(SourceBehaviour::default()), dest).await;
    let report = source.expect("the source completes").verification;
    restored.expect("the destination completes");
    assert_eq!(report.failures, 1, "{report:?}");
    assert!(
        report.failure_lines[0].starts_with("preflight check version:"),
        "{report:?}"
    );
    assert_eq!(*observed.written.lock().unwrap(), vec![1, 2, 3]);

    let (dest, observed) = MockDest::new(DestBehaviour {
        best_effort: true,
        failed_check: Some(true),
        ..Default::default()
    });
    let (source, restored, _) =
        run_pair(1, MockSource::new(SourceBehaviour::default()), dest).await;
    let error = restored.expect_err("a failed guard refuses the plan");
    assert!(matches!(error, BackupError::Preflight(_)), "{error}");
    source.expect_err("the source learns the refusal");
    assert!(
        !observed.streamed_in.load(Ordering::SeqCst),
        "nothing applied"
    );
}

/// T-BEST7: a source older than 1.9.0 would call a best-effort copy verified,
/// so a best-effort destination refuses its plan, naming why.
#[tokio::test]
async fn a_best_effort_destination_refuses_a_source_that_would_call_it_verified() {
    let channel = TestChannel::pair_carriers(1);
    let peer = Arc::clone(&channel);
    let legacy_source = tokio::spawn(async move {
        let mut control = channel.accept_stream().await.unwrap();
        let frame = ControlFrame::Plan {
            plan: Box::new(plan_of(&["a"])),
            carriers: 1,
            separate_data_streams: true,
            peer_progress: true,
            decision_progress: true,
            best_effort_restore: false,
        };
        wire::send_frame(&mut control, &frame).await.unwrap();
        let ack = wire::recv_frame::<_, ControlFrame>(&mut control).await;
        let _ = wire::send_frame(&mut control, &ControlFrame::AbortAck).await;
        ack
    });
    let (dest, observed) = MockDest::new(DestBehaviour {
        best_effort: true,
        ..Default::default()
    });
    let mut yes = |_: &BackupPlan| true;
    let error = session::run_destination(&dest, &*peer, &Progress::default(), &mut yes)
        .await
        .expect_err("refused");
    assert!(error.to_string().contains("older than 1.9.0"), "{error}");
    match legacy_source.await.unwrap() {
        Ok(Some(ControlFrame::PlanAck {
            accepted, reason, ..
        })) => {
            assert!(!accepted);
            assert!(reason.contains("--dangerous-skip-verify"), "{reason}");
        }
        other => panic!("expected a refusing PlanAck, got {other:?}"),
    }
    assert!(!observed.streamed_in.load(Ordering::SeqCst));
}

/// T-BEST8: without the flag nothing changes: the read-back runs, the copy
/// is verified, and the report says so.
#[tokio::test]
async fn without_the_flag_the_restore_is_verified_as_before() {
    let (dest, observed) = MockDest::new(DestBehaviour::default());
    let (source, restored, _) =
        run_pair(4, MockSource::new(SourceBehaviour::default()), dest).await;
    let report = source.expect("verified").verification;
    restored.expect("verified");
    assert!(!report.unverified && report.failures == 0, "{report:?}");
    assert!(observed.verified.load(Ordering::SeqCst));
    assert!(!observed.finished_unverified.load(Ordering::SeqCst));
}
