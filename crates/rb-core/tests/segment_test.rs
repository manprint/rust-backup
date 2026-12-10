//! Segmented runs over an in-memory channel (T-SEG*): a source larger than one
//! plan is cut into segments that are planned, streamed, verified and audited
//! one after the other, and the run is audited as a whole at the end.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use rb_core::channel::{ChunkEvent, ChunkSink, ChunkSource, DataChannel, DuplexStream};
use rb_core::error::{BackupError, Phase, Result};
use rb_core::module::{Destination, SegmentLayout, Source};
use rb_core::plan::{BackupMode, BackupPlan, IntegritySpec, PlanItem, Preflight};
use rb_core::progress::Progress;
use rb_core::session;
use rb_core::verification::{RestoreEvidence, VerificationReport};
use tokio::sync::mpsc;

/// A channel that pairs any number of substreams, in order: every
/// `open_stream` is matched by the next `accept_stream`, whenever each side
/// gets to it — as the relay does.
struct PairingChannel {
    opened: mpsc::UnboundedSender<Box<dyn DuplexStream>>,
    accepted: tokio::sync::Mutex<mpsc::UnboundedReceiver<Box<dyn DuplexStream>>>,
    carriers: usize,
}

impl PairingChannel {
    fn new(carriers: usize) -> Arc<Self> {
        let (opened, accepted) = mpsc::unbounded_channel();
        Arc::new(Self {
            opened,
            accepted: tokio::sync::Mutex::new(accepted),
            carriers,
        })
    }
}

#[async_trait]
impl DataChannel for PairingChannel {
    async fn open_stream(&self) -> Result<Box<dyn DuplexStream>> {
        let (mine, theirs) = tokio::io::duplex(1 << 20);
        self.opened
            .send(Box::new(theirs))
            .map_err(|_| BackupError::phase(Phase::Connect, "source gone"))?;
        Ok(Box::new(mine))
    }
    async fn accept_stream(&self) -> Result<Box<dyn DuplexStream>> {
        self.accepted
            .lock()
            .await
            .recv()
            .await
            .ok_or_else(|| BackupError::phase(Phase::Connect, "destination gone"))
    }
    fn carriers(&self) -> usize {
        self.carriers
    }
}

fn item_bytes(id: u32) -> Vec<u8> {
    format!("item-{id}-payload").into_bytes()
}

/// A source of `items` items, cut into segments of `per_segment`.
struct SegSource {
    items: u32,
    per_segment: u32,
    /// Every segment fingerprint read, by segment.
    reads: Mutex<BTreeMap<u32, usize>>,
    /// Segment whose second fingerprint differs (it "changed" while streamed).
    drifting_segment: Option<u32>,
    /// The run fingerprint differs after the first read.
    drifting_run: bool,
    run_reads: AtomicUsize,
    /// Analysis of this segment fails.
    failing_segment: Option<u32>,
    /// Segment fingerprints take this long (keepalive test).
    slow: Duration,
    /// A hot backup: plans are `HotSnapshot`, nothing may be fingerprinted.
    hot: bool,
    /// Items the source gives up (changed while read); an odd id after one
    /// chunk of it has been sent.
    skip: BTreeSet<u32>,
}

impl SegSource {
    fn new(items: u32, per_segment: u32) -> Self {
        Self {
            items,
            per_segment,
            reads: Mutex::new(BTreeMap::new()),
            drifting_segment: None,
            drifting_run: false,
            run_reads: AtomicUsize::new(0),
            failing_segment: None,
            slow: Duration::ZERO,
            hot: false,
            skip: BTreeSet::new(),
        }
    }

    fn segments(&self) -> u32 {
        self.items.div_ceil(self.per_segment)
    }

    fn plan(&self, ids: impl Iterator<Item = u32>) -> BackupPlan {
        let items: Vec<PlanItem> = ids
            .enumerate()
            .map(|(ordinal, id)| PlanItem {
                id,
                ordinal: ordinal as u32,
                kind: "blob".into(),
                name: format!("item-{id}"),
                estimated_bytes: item_bytes(id).len() as u64,
                meta: serde_json::Value::Null,
            })
            .collect();
        BackupPlan {
            format_version: rb_core::plan::PLAN_FORMAT_VERSION,
            module: "mock".into(),
            mode: if self.hot {
                BackupMode::HotSnapshot
            } else {
                BackupMode::Copy1to1
            },
            created_at: "2026-12-10T00:00:00Z".into(),
            source_summary: format!("{} items", self.items),
            estimated_bytes: items.iter().map(|item| item.estimated_bytes).sum(),
            items,
            integrity: IntegritySpec::default(),
            payload: serde_json::json!({}),
            segment: None,
        }
    }
}

#[async_trait]
impl Source for SegSource {
    fn hot_backup(&self) -> bool {
        self.hot
    }

    async fn analyze(&self) -> Result<BackupPlan> {
        Ok(self.plan(1..=self.items))
    }

    async fn stream_out(&self, plan: &BackupPlan, sink: &mut dyn ChunkSink) -> Result<()> {
        for item in &plan.items {
            let data = item_bytes(item.id);
            if self.skip.contains(&item.id) {
                if item.id % 2 == 1 {
                    sink.send_chunk(item.id, 0, &data[..4]).await?;
                }
                sink.skip_item(item.id, &format!("item-{} changed while read", item.id))
                    .await?;
                continue;
            }
            sink.send_chunk(item.id, 0, &data).await?;
            sink.finish_item(
                item.id,
                data.len() as u64,
                &rb_core::wire::blake3_hex(&data),
            )
            .await?;
        }
        Ok(())
    }

    async fn fingerprint(&self) -> Result<String> {
        assert!(!self.hot, "a hot backup is never fingerprinted");
        Ok("whole".into())
    }

    async fn segment_layout(&self) -> Result<Option<SegmentLayout>> {
        Ok(Some(SegmentLayout {
            fingerprint: "run".into(),
            segments: self.segments(),
            items: u64::from(self.items),
            bytes: (1..=self.items).map(|id| item_bytes(id).len() as u64).sum(),
        }))
    }

    async fn run_fingerprint(&self) -> Result<String> {
        let n = self.run_reads.fetch_add(1, Ordering::SeqCst);
        Ok(if self.drifting_run {
            format!("run-{n}")
        } else {
            "run".into()
        })
    }

    async fn segment_fingerprint(&self, index: u32) -> Result<String> {
        tokio::time::sleep(self.slow).await;
        let mut reads = self.reads.lock().unwrap();
        let count = reads.entry(index).or_default();
        *count += 1;
        Ok(if self.drifting_segment == Some(index) && *count > 1 {
            format!("seg-{index}-changed")
        } else {
            format!("seg-{index}")
        })
    }

    async fn analyze_segment(&self, index: u32) -> Result<BackupPlan> {
        if self.failing_segment == Some(index) {
            return Err(BackupError::phase(
                Phase::Analyze,
                format!("segment {index} holds something this build refuses"),
            ));
        }
        let first = index * self.per_segment + 1;
        let last = ((index + 1) * self.per_segment).min(self.items);
        Ok(self.plan(first..=last))
    }
}

#[derive(Default)]
struct SegDest {
    plans: Mutex<Vec<BackupPlan>>,
    received: Mutex<BTreeMap<u32, Vec<u8>>>,
    refuses_segments: bool,
    accepts_hot: bool,
}

#[async_trait]
impl Destination for SegDest {
    fn max_carriers(&self) -> usize {
        8
    }
    fn accepts_segments(&self) -> bool {
        !self.refuses_segments
    }
    fn accepts_hot_backup(&self) -> bool {
        self.accepts_hot
    }
    async fn validate(&self, plan: &BackupPlan) -> Result<Preflight> {
        self.plans.lock().unwrap().push(plan.clone());
        Ok(Preflight::pass())
    }
    async fn stream_in(&self, _plan: &BackupPlan, src: &mut dyn ChunkSource) -> Result<()> {
        loop {
            match src.next().await? {
                ChunkEvent::Chunk { item_id, data, .. } => self
                    .received
                    .lock()
                    .unwrap()
                    .entry(item_id)
                    .or_default()
                    .extend_from_slice(&data),
                ChunkEvent::ItemEnd { .. } => {}
                ChunkEvent::ItemSkipped { item_id, .. } => {
                    self.received.lock().unwrap().remove(&item_id);
                }
                ChunkEvent::End => return Ok(()),
            }
        }
    }
    async fn verify(
        &self,
        plan: &BackupPlan,
        evidence: &RestoreEvidence,
    ) -> Result<VerificationReport> {
        let received = self.received.lock().unwrap();
        for item in &plan.items {
            if evidence.skipped.contains_key(&item.id) {
                if received.contains_key(&item.id) {
                    return Err(BackupError::phase(
                        Phase::Verify,
                        format!("skipped item {} was restored", item.id),
                    ));
                }
                continue;
            }
            if received.get(&item.id) != Some(&item_bytes(item.id)) {
                return Err(BackupError::phase(
                    Phase::Verify,
                    format!("item {} differs", item.id),
                ));
            }
        }
        Ok(evidence.report("segment read back"))
    }
}

async fn run(
    source: SegSource,
    dest: Arc<SegDest>,
    carriers: usize,
) -> (Result<session::SourceOutcome>, Result<BackupPlan>) {
    let channel = PairingChannel::new(carriers);
    let source_channel = Arc::clone(&channel);
    let source_task = tokio::spawn(async move {
        session::run_source(&source, &*source_channel, &Progress::default()).await
    });
    let dest_task = {
        let dest = Arc::clone(&dest);
        tokio::spawn(async move {
            session::run_destination(&*dest, &*channel, &Progress::default(), &mut |_| true).await
        })
    };
    let (source, dest) = tokio::join!(source_task, dest_task);
    (source.unwrap(), dest.unwrap())
}

/// A source of seven items in segments of three: three plans, in order, each
/// stamped with its place in the run, every item restored once, and one report
/// for the whole run on both peers.
#[tokio::test]
async fn a_segmented_run_restores_every_segment_in_order() {
    for carriers in [1, 4] {
        let dest = Arc::new(SegDest::default());
        let (source, restored) = run(SegSource::new(7, 3), Arc::clone(&dest), carriers).await;
        let outcome = source.expect("the segmented run succeeds");
        let last = restored.expect("the destination restores every segment");

        let plans = dest.plans.lock().unwrap().clone();
        assert_eq!(plans.len(), 3, "carriers={carriers}");
        let run_id = plans[0].segment.as_ref().unwrap().run_id.clone();
        for (index, plan) in plans.iter().enumerate() {
            let segment = plan.segment.as_ref().expect("every plan is a segment");
            assert_eq!(segment.index as usize, index);
            assert_eq!(segment.count, 3);
            assert_eq!(segment.run_id, run_id);
            assert_eq!(segment.run_items, 7);
            assert_eq!(
                plan.format_version,
                rb_core::plan::SEGMENTED_PLAN_FORMAT_VERSION
            );
        }
        assert_eq!(plans[2].items.len(), 1);
        assert_eq!(last.segment.as_ref().unwrap().index, 2);
        assert_eq!(dest.received.lock().unwrap().len(), 7);
        assert_eq!(outcome.verification.items_verified, 7);
        let bytes: u64 = (1..=7).map(|id| item_bytes(id).len() as u64).sum();
        assert_eq!(outcome.verification.bytes_verified, bytes);
        assert_eq!(outcome.bytes_sent, bytes);
        assert!(outcome.verification.detail.starts_with("3 segments"));
    }
}

/// A layout of one segment is an ordinary single plan: no segment stamp, the
/// single-plan format, so a destination that predates segmented runs takes it.
#[tokio::test]
async fn a_run_that_fits_one_segment_is_a_single_plan() {
    let dest = Arc::new(SegDest::default());
    let (source, restored) = run(SegSource::new(3, 5), Arc::clone(&dest), 1).await;
    source.expect("the run succeeds");
    let plan = restored.expect("the destination restores it");
    assert!(plan.segment.is_none());
    assert_eq!(plan.format_version, rb_core::plan::PLAN_FORMAT_VERSION);
    assert_eq!(dest.plans.lock().unwrap().len(), 1);
}

/// A destination that does not restore segmented runs refuses the first
/// segment before anything is applied, and the source learns why.
#[tokio::test]
async fn a_destination_that_takes_no_segments_refuses_the_run() {
    let dest = Arc::new(SegDest {
        refuses_segments: true,
        ..SegDest::default()
    });
    let (source, restored) = run(SegSource::new(7, 3), Arc::clone(&dest), 1).await;
    let source_error = source.expect_err("the source is refused");
    assert!(
        source_error.to_string().contains("does not restore"),
        "{source_error}"
    );
    assert!(matches!(
        restored.expect_err("the destination refuses"),
        BackupError::PlanRejected(_)
    ));
    assert!(dest.received.lock().unwrap().is_empty());
}

/// A segment that changed while it was streamed fails the run as a source
/// mutation, on the source; the destination is told and certifies nothing
/// past the segments before it.
#[tokio::test]
async fn a_segment_that_changes_while_streamed_is_a_source_mutation() {
    let mut source = SegSource::new(7, 3);
    source.drifting_segment = Some(1);
    let dest = Arc::new(SegDest::default());
    let (source, restored) = run(source, Arc::clone(&dest), 1).await;
    assert!(
        matches!(source, Err(BackupError::SourceMutated(_))),
        "{source:?}"
    );
    restored.expect_err("the destination does not certify the run");
    assert_eq!(
        dest.plans.lock().unwrap().len(),
        2,
        "segment 3 never planned"
    );
}

/// The whole run is measured again after the last segment: a write anywhere
/// in the source — even in a segment already verified — fails the run.
#[tokio::test]
async fn a_run_that_changed_after_its_segments_is_a_source_mutation() {
    let mut source = SegSource::new(7, 3);
    source.drifting_run = true;
    let dest = Arc::new(SegDest::default());
    let (source, restored) = run(source, Arc::clone(&dest), 4).await;
    assert!(
        matches!(source, Err(BackupError::SourceMutated(_))),
        "{source:?}"
    );
    restored.expect_err("the destination does not certify the run");
}

/// A segment the source cannot plan ends the run with the source's reason on
/// both peers, not with a closed stream.
#[tokio::test]
async fn a_segment_the_source_refuses_reaches_the_destination_as_a_reason() {
    let mut source = SegSource::new(7, 3);
    source.failing_segment = Some(1);
    let dest = Arc::new(SegDest::default());
    let (source, restored) = run(source, Arc::clone(&dest), 1).await;
    let source_error = source.expect_err("the source fails");
    assert!(
        source_error.to_string().contains("refuses"),
        "{source_error}"
    );
    let dest_error = restored.expect_err("the destination fails");
    assert!(
        dest_error
            .to_string()
            .contains("segment 1 holds something this build refuses"),
        "{dest_error}"
    );
}

/// A segment that takes longer to audit than a plan exchange may stall does
/// not time the destination out: the source keeps the waiting stream alive.
#[tokio::test]
async fn a_slow_segment_audit_keeps_the_destination_waiting() {
    // SAFETY of the env write: this is the only test of this binary that
    // reads the plan-exchange budget before its first segment ends.
    std::env::set_var("RUST_BACKUP_PLAN_TIMEOUT", "3");
    let mut source = SegSource::new(4, 2);
    source.slow = Duration::from_secs(5);
    let dest = Arc::new(SegDest::default());
    let (source, restored) = run(source, Arc::clone(&dest), 1).await;
    std::env::remove_var("RUST_BACKUP_PLAN_TIMEOUT");
    source.expect("the source finishes despite the slow audit");
    restored.expect("the destination waited");
}

/// Once a segmented run is laid out, the source waits for the destination
/// as a handshake with its plan ready — the progress line says so, and a
/// session's board tells the operator to start the destination — not in the
/// stage that laid the run out. Cold and hot alike.
#[tokio::test]
async fn a_laid_out_run_waits_for_the_destination_as_a_handshake() {
    for hot in [false, true] {
        let mut source = SegSource::new(7, 3);
        source.hot = hot;
        let channel = PairingChannel::new(1);
        let progress = Progress::default();
        let watched = progress.clone();
        let task =
            tokio::spawn(async move { session::run_source(&source, &*channel, &progress).await });
        let mut waited = Duration::ZERO;
        while watched.stage() != rb_core::progress::Stage::Handshake {
            assert!(
                waited < Duration::from_secs(5),
                "never reached the handshake"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
            waited += Duration::from_millis(10);
        }
        assert!(watched.plan_ready(), "hot={hot}");
        let line = watched.snapshot().render(0, 1.0);
        assert!(
            line.contains("handshake: run laid out (3 segments); waiting for the destination"),
            "hot={hot}: {line}"
        );
        assert!(line.starts_with("[segment 1/3]"), "{line}");
        task.abort();
    }
}

fn hot_source(items: u32, per_segment: u32, skip: &[u32]) -> SegSource {
    let mut source = SegSource::new(items, per_segment);
    source.hot = true;
    source.skip = skip.iter().copied().collect();
    // Anything a fingerprint would read differs every time: a hot backup
    // must never measure it.
    source.drifting_run = true;
    source.drifting_segment = Some(1);
    source
}

fn hot_dest() -> Arc<SegDest> {
    Arc::new(SegDest {
        accepts_hot: true,
        ..SegDest::default()
    })
}

/// A hot backup is cut into segments like any large source, but never
/// fingerprinted — not per segment, not as a run, not on a failure path — and
/// an item the online source changed while it was read is skipped: before or
/// after part of it was sent, it is not in the copy, the run succeeds, and
/// both peers count it.
#[tokio::test]
async fn a_hot_segmented_run_skips_what_changed_and_is_never_audited() {
    for carriers in [1, 4] {
        let source = hot_source(7, 3, &[2, 5]);
        let reads = Arc::new(source);
        let dest = hot_dest();
        let channel = PairingChannel::new(carriers);
        let (source_channel, source_view) = (Arc::clone(&channel), Arc::clone(&reads));
        let source_task = tokio::spawn(async move {
            session::run_source(&*source_view, &*source_channel, &Progress::default()).await
        });
        let dest_view = Arc::clone(&dest);
        let restored =
            session::run_destination(&*dest_view, &*channel, &Progress::default(), &mut |_| true)
                .await;
        let outcome = source_task
            .await
            .unwrap()
            .expect("a hot run with skipped items succeeds");
        let plan = restored.expect("the destination restores it");
        assert_eq!(plan.mode, BackupMode::HotSnapshot);

        assert!(
            reads.reads.lock().unwrap().is_empty(),
            "no segment fingerprint"
        );
        assert_eq!(
            reads.run_reads.load(Ordering::SeqCst),
            0,
            "no run fingerprint"
        );
        assert_eq!(dest.plans.lock().unwrap().len(), 3);
        let received = dest.received.lock().unwrap();
        assert_eq!(
            received.keys().copied().collect::<Vec<_>>(),
            vec![1, 3, 4, 6, 7],
            "carriers={carriers}"
        );
        assert_eq!(outcome.verification.items_skipped, 2);
        assert_eq!(outcome.verification.items_verified, 5);
        let bytes: u64 = [1, 3, 4, 6, 7]
            .iter()
            .map(|id| item_bytes(*id).len() as u64)
            .sum();
        assert_eq!(outcome.verification.bytes_verified, bytes);
        assert!(outcome
            .verification
            .extra_lines()
            .iter()
            .any(|line| line.starts_with("items skipped: 2")));
    }
}

/// A hot backup small enough for one plan skips the same way.
#[tokio::test]
async fn a_hot_single_plan_skips_what_changed() {
    let dest = hot_dest();
    let (source, restored) = run(hot_source(3, 5, &[3]), Arc::clone(&dest), 1).await;
    let outcome = source.expect("the run succeeds");
    let plan = restored.expect("the destination restores it");
    assert!(plan.segment.is_none());
    assert_eq!(outcome.verification.items_skipped, 1);
    assert_eq!(outcome.verification.items_verified, 2);
    assert!(!dest.received.lock().unwrap().contains_key(&3));
}

/// Only a hot backup may give an item up: anywhere else the module's reason
/// fails the run, and the destination certifies nothing.
#[tokio::test]
async fn a_cold_run_cannot_skip_an_item() {
    let mut source = SegSource::new(3, 5);
    source.skip = BTreeSet::from([2]);
    let dest = Arc::new(SegDest::default());
    let (source, restored) = run(source, Arc::clone(&dest), 1).await;
    let error = source.expect_err("the cold run fails");
    assert!(
        error.to_string().contains("item-2 changed while read"),
        "{error}"
    );
    restored.expect_err("the destination certifies nothing");
}

/// A hot plan still needs the destination operator's own consent.
#[tokio::test]
async fn a_hot_segmented_run_needs_the_destinations_consent() {
    let dest = Arc::new(SegDest::default());
    let (source, restored) = run(hot_source(7, 3, &[]), Arc::clone(&dest), 1).await;
    let error = source.expect_err("the source is refused");
    assert!(error.to_string().contains("--hot-backup"), "{error}");
    assert!(
        matches!(restored, Err(BackupError::Preflight(_))),
        "{restored:?}"
    );
    assert!(dest.received.lock().unwrap().is_empty());
}
