//! Session orchestration — the run loops that tie a [`Source`]/[`Destination`]
//! to a [`DataChannel`], enforcing the project invariants end to end.
//!
//! With one carrier the control and data frames remain byte-identical to the
//! original `Plan → PlanAck → [chunks…] → StreamEnd → Done` stream. With more
//! carriers, that stream is control-only after PlanAck and item-pinned data
//! frames use independent substreams.

use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures_util::future::{BoxFuture, Either};
use futures_util::FutureExt;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::watch;
use tracing::{error, info, warn};

use crate::best_effort::Failures;
use crate::channel::{
    self, ChunkEvent, ChunkSink, ChunkSource, DataChannel, MultiStreamChunkSink,
    MultiStreamChunkSource, StreamChunkSink, StreamChunkSource,
};
use crate::error::{BackupError, Phase, Result};
use crate::interrupt;
use crate::module::{Destination, OverwriteTarget, ProgressiveStart, SegmentCut, Source};
use crate::plan::{BackupMode, BackupPlan, PlanSegment, Preflight};
use crate::progress::{self, Progress, Stage};
use crate::verification::{RestoreEvidence, VerificationReport};
use crate::wire::{self, ControlFrame};

/// Budget for the plan/ack exchange. Data traffic has its independent idle
/// timeout in `wire::IO_IDLE_TIMEOUT`; an operator may inspect a plan, but a
/// half-open peer must not wedge a session forever.
const DEFAULT_PLAN_EXCHANGE_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// A data stream can observe the peer closing just before the independent
/// control stream delivers its structured Abort. Give that control frame a
/// small window to win so callers retain the remote failure reason rather than
/// a transport-level EOF.
const DESTINATION_ABORT_GRACE: Duration = Duration::from_secs(1);
const ABORT_ACK_TIMEOUT: Duration = Duration::from_secs(2);
/// Budget for the best-effort `Abort` on the data carriers after a source
/// failure. A carrier whose window a wedged destination stopped draining would
/// otherwise hold the failure path for the whole payload idle timeout per
/// carrier, before the control-plane `Abort` — the one that carries the reason
/// reliably — was even sent.
const DATA_ABORT_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_DESTINATION_VERIFY_TIMEOUT: Duration = Duration::from_secs(24 * 60 * 60);
/// How long a source that failed before taking the destination's plan stream
/// waits for that stream, to say why no plan will come
/// ([`tell_destination_no_plan`]). A destination already connected has opened
/// it; one that is not gets nothing, as before.
const NO_PLAN_NOTICE_WAIT: Duration = Duration::from_secs(15);

fn plan_exchange_timeout() -> Duration {
    std::env::var("RUST_BACKUP_PLAN_TIMEOUT")
        .ok()
        .and_then(|seconds| seconds.parse::<u64>().ok())
        .filter(|seconds| *seconds > 0)
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_PLAN_EXCHANGE_TIMEOUT)
}

fn destination_verify_timeout() -> Duration {
    std::env::var("RUST_BACKUP_VERIFY_TIMEOUT")
        .ok()
        .and_then(|seconds| seconds.parse::<u64>().ok())
        .filter(|seconds| *seconds > 0)
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_DESTINATION_VERIFY_TIMEOUT)
}

async fn exchange_timeout<T>(
    side: &str,
    future: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    exchange_timeout_with(plan_exchange_timeout(), side, future).await
}

async fn exchange_timeout_with<T>(
    timeout: Duration,
    side: &str,
    future: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    tokio::time::timeout(timeout, future).await.map_err(|_| {
        BackupError::phase(
            Phase::Connect,
            format!("plan exchange timed out waiting for {side}"),
        )
    })?
}

/// Carrier indices travel the wire as `u16` (`DataFrame::CarrierHello`). A plain
/// `as u16` cast wraps silently, so index 65536 would introduce itself as
/// carrier 0 and collide with the real one; the destination would then reject
/// the run with a duplicate-carrier error that names the wrong index. The CLI
/// refuses anything above 32 before it gets here, but rb-core is a library and
/// must not depend on a caller having validated its input.
fn carrier_index(index: usize) -> Result<u16> {
    u16::try_from(index).map_err(|_| {
        BackupError::phase(
            Phase::Connect,
            format!(
                "carrier index {index} exceeds {} — the highest index the wire can name",
                u16::MAX
            ),
        )
    })
}

fn validate_completion_ack(frame: Option<ControlFrame>) -> Result<VerificationReport> {
    match frame {
        Some(ControlFrame::VerificationAck { report }) => Ok(report),
        Some(ControlFrame::CompleteAck) => Err(BackupError::phase(
            Phase::Verify,
            "legacy destination did not provide persisted read-back evidence",
        )),
        Some(ControlFrame::Abort { reason }) => Err(BackupError::phase(
            Phase::Apply,
            format!("destination aborted: {reason}"),
        )),
        other => Err(BackupError::phase(
            Phase::Verify,
            format!("expected VerificationAck, got {other:?}"),
        )),
    }
}

/// The destination's report must be of the kind the plan exchange agreed on: a
/// destination that restores best effort (`--dangerous-skip-verify`) reads
/// nothing back and says so; any other proves its read-back. A report of the
/// other kind is a peer that does not keep its word, and the source never
/// calls such a copy verified.
fn check_report_kind(report: VerificationReport, best_effort: bool) -> Result<VerificationReport> {
    match (report.unverified, best_effort) {
        (false, false) | (true, true) => Ok(report),
        (true, false) => Err(BackupError::phase(
            Phase::Verify,
            "the destination reported a restore it did not read back, though it agreed to verify \
             it",
        )),
        (false, true) => Err(BackupError::phase(
            Phase::Verify,
            "the destination agreed to restore best effort (--dangerous-skip-verify) but \
             reported a verified copy",
        )),
    }
}

async fn send_completion_ack<S>(stream: &mut S, report: VerificationReport) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    wire::send_frame(stream, &ControlFrame::VerificationAck { report }).await?;
    let ack = tokio::time::timeout(
        destination_verify_timeout(),
        wire::recv_frame::<_, ControlFrame>(stream),
    )
    .await
    .map_err(|_| {
        BackupError::phase(
            Phase::Verify,
            "timed out waiting for source completion acknowledgement",
        )
    })??;
    match ack {
        Some(ControlFrame::CompleteAckAck) => {}
        Some(ControlFrame::Abort { reason }) => {
            return Err(BackupError::phase(
                Phase::Verify,
                format!("source rejected completion: {reason}"),
            ));
        }
        other => {
            return Err(BackupError::phase(
                Phase::Verify,
                format!("expected CompleteAckAck, got {other:?}"),
            ));
        }
    }
    wire::send_frame(stream, &ControlFrame::VerificationComplete).await?;
    // Certified from here: the destination holds its own read-back proof and
    // the source's acknowledgement of its audit. What is left only lets the
    // source learn the verdict and leave, so it must not undo the restore: a
    // source that exits without its close reaching the wire (a QUIC FIN and
    // CONNECTION_CLOSE lost as the process ends) surfaced here as `frame len
    // read: connection lost: timed out` and rolled back a verified copy.
    if let Err(error) = await_peer_close(stream, "source").await {
        warn!(
            %error,
            "the source's close after the verified handshake was not seen; the restore stays \
             certified — both proofs (the destination read-back and the source's \
             acknowledgement of its audit) were exchanged before it"
        );
    }
    // Answer the source's close: it waits for this before it exits, which
    // gives its own close the time to be delivered.
    let _ = stream.shutdown().await;
    Ok(())
}

/// How long a source that finished its handshake waits for the destination
/// to close in turn before it exits anyway.
const CLOSE_LINGER: Duration = Duration::from_secs(10);

/// Wait, bounded by [`CLOSE_LINGER`], for the destination to close the
/// completion stream after the source closed its side.
///
/// The source's close is the last thing its destination waits for. Exiting
/// the moment it is queued lets the process end before the transport sends it
/// — or before a lost packet is sent again — and the destination then sees a
/// dead connection instead of a close. The destination closes its side once
/// it has read the source's, so its EOF here proves the source's close
/// arrived. Whatever ends the wait, the source's run is already verified.
async fn linger_for_destination_close<R>(reader: &mut R)
where
    R: AsyncRead + Unpin,
{
    match tokio::time::timeout(CLOSE_LINGER, wire::recv_frame::<_, ControlFrame>(reader)).await {
        Ok(Ok(None)) => {}
        Ok(Ok(Some(frame))) => {
            tracing::debug!(?frame, "unexpected frame after the verified handshake");
        }
        Ok(Err(error)) => {
            tracing::debug!(%error, "the destination's close was not clean");
        }
        Err(_) => tracing::debug!(
            linger = ?CLOSE_LINGER,
            "the destination did not close within the linger"
        ),
    }
}

async fn send_completion_ack_ack<S>(stream: &mut S) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    wire::send_frame(stream, &ControlFrame::CompleteAckAck).await?;
    await_verification_complete(stream).await?;
    stream.shutdown().await.map_err(|error| {
        BackupError::phase_src(
            Phase::Transfer,
            "gracefully close source completion stream",
            error,
        )
    })?;
    linger_for_destination_close(stream).await;
    Ok(())
}

async fn send_completion_ack_ack_split<R, W>(reader: &mut R, writer: &mut W) -> Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    wire::send_frame(writer, &ControlFrame::CompleteAckAck).await?;
    await_verification_complete(reader).await?;
    writer.shutdown().await.map_err(|error| {
        BackupError::phase_src(
            Phase::Transfer,
            "gracefully close source completion stream",
            error,
        )
    })?;
    linger_for_destination_close(reader).await;
    Ok(())
}

async fn await_verification_complete<R>(reader: &mut R) -> Result<()>
where
    R: AsyncRead + Unpin,
{
    let frame = tokio::time::timeout(
        wire::IO_IDLE_TIMEOUT,
        wire::recv_frame::<_, ControlFrame>(reader),
    )
    .await
    .map_err(|_| {
        BackupError::phase(
            Phase::Verify,
            "timed out waiting for destination final verification confirmation",
        )
    })??;
    match frame {
        Some(ControlFrame::VerificationComplete) => Ok(()),
        other => Err(BackupError::phase(
            Phase::Verify,
            format!("expected VerificationComplete, got {other:?}"),
        )),
    }
}

async fn await_peer_close<R>(reader: &mut R, peer: &str) -> Result<()>
where
    R: AsyncRead + Unpin,
{
    let frame = tokio::time::timeout(
        wire::IO_IDLE_TIMEOUT,
        wire::recv_frame::<_, ControlFrame>(reader),
    )
    .await
    .map_err(|_| {
        BackupError::phase(
            Phase::Verify,
            format!("timed out waiting for {peer} verified close"),
        )
    })??;
    match frame {
        None => Ok(()),
        other => Err(BackupError::phase(
            Phase::Verify,
            format!("expected {peer} verified close, got {other:?}"),
        )),
    }
}

/// What the source audits before it acknowledges the destination's verdict.
#[derive(Clone, Copy)]
enum Audit<'a> {
    /// A hot backup, which is not audited: its source was read through one
    /// snapshot while it kept changing.
    None,
    /// A single plan: the whole source against its baseline.
    Whole(&'a str),
    /// A segment of a segmented run: the segment against its own baseline
    /// and, after the last segment, the whole run against the run's.
    Segment {
        index: u32,
        baseline: &'a str,
        run: Option<RunCheck<'a>>,
    },
}

/// The run-level half of a segment's audit, after the last segment.
#[derive(Clone, Copy)]
struct RunCheck<'a> {
    baseline: &'a str,
    /// `None`: a laid-out run, measured by [`Source::run_fingerprint`].
    /// `Some(last)`: a progressive run, measured through its last segment by
    /// [`Source::run_fingerprint_through`].
    through: Option<u32>,
}

impl Audit<'_> {
    fn audits(&self) -> bool {
        !matches!(self, Audit::None)
    }
}

/// Measure the source again and compare it with `audit`'s baseline(s).
async fn audit_now(source: &dyn Source, audit: Audit<'_>) -> Result<()> {
    match audit {
        Audit::None => Ok(()),
        Audit::Whole(baseline) => same_fingerprint(baseline, source.fingerprint().await, None),
        Audit::Segment {
            index,
            baseline,
            run,
        } => {
            same_fingerprint(
                baseline,
                source.segment_fingerprint(index).await,
                Some(index),
            )?;
            match run {
                Some(RunCheck {
                    baseline,
                    through: None,
                }) => same_fingerprint(baseline, source.run_fingerprint().await, None),
                Some(RunCheck {
                    baseline,
                    through: Some(last),
                }) => same_fingerprint(baseline, source.run_fingerprint_through(last).await, None),
                None => Ok(()),
            }
        }
    }
}

fn same_fingerprint(baseline: &str, current: Result<String>, segment: Option<u32>) -> Result<()> {
    let current = current.map_err(|error| {
        BackupError::phase_src(
            Phase::Verify,
            "post-run source fingerprint audit failed",
            error,
        )
    })?;
    if current == baseline {
        return Ok(());
    }
    Err(BackupError::SourceMutated(match segment {
        Some(index) => format!(
            "source fingerprint of segment {} changed during backup ({baseline} -> {current})",
            u64::from(index) + 1
        ),
        None => format!("source fingerprint changed during backup ({baseline} -> {current})"),
    }))
}

async fn audit_source_before_ack<S>(
    source: &dyn Source,
    audit: Audit<'_>,
    stream: &mut S,
) -> Result<()>
where
    S: AsyncWrite + Unpin,
{
    if let Err(error) = audit_now(source, audit).await {
        let _ = wire::send_frame(
            stream,
            &ControlFrame::Abort {
                reason: error.to_string(),
            },
        )
        .await;
        let _ = stream.shutdown().await;
        return Err(error);
    }
    Ok(())
}

async fn verify_destination(
    dest: &dyn Destination,
    plan: &BackupPlan,
    evidence: &RestoreEvidence,
) -> Result<VerificationReport> {
    info!(
        items = evidence.item_blake3.len(),
        bytes = evidence.total_bytes,
        "destination read-back verification started"
    );
    if let Some(progress) = progress::current() {
        progress.begin_work(
            Stage::Verifying,
            "reading the restored data back",
            evidence.item_blake3.len() as u64,
            evidence.total_bytes,
        );
    }
    let mut report =
        tokio::time::timeout(destination_verify_timeout(), dest.verify(plan, evidence))
            .await
            .map_err(|_| {
                BackupError::phase(
                    Phase::Verify,
                    "destination read-back verification timed out",
                )
            })??;
    report.items_skipped = evidence.skipped.len() as u64;
    Ok(report)
}

/// Outcome of a completed source run (returned for logging/tests).
#[derive(Debug)]
pub struct SourceOutcome {
    pub plan: BackupPlan,
    pub bytes_sent: u64,
    pub verification: VerificationReport,
}

/// Run the SOURCE side: analyze (read-only) → send plan → await accept → stream
/// payload → audit immutability.
///
/// SOURCE-IMMUTABILITY: the source fingerprint is captured before analyze and
/// re-checked after streaming; any change is a hard [`BackupError::SourceMutated`].
/// A hot backup ([`Source::hot_backup`]) is the one explicit exception: its
/// source is online, so the audit is skipped and the run says so.
pub async fn run_source(
    source: &dyn Source,
    channel: &dyn DataChannel,
    progress: &Progress,
) -> Result<SourceOutcome> {
    run_source_limited(source, channel, progress, None).await
}

/// As [`run_source`], with an optional aggregate payload rate cap. It is
/// applied on the sink, preserving normal transport backpressure and avoiding
/// any read-ahead buffer.
pub async fn run_source_limited(
    source: &dyn Source,
    channel: &dyn DataChannel,
    progress: &Progress,
    max_rate: Option<u64>,
) -> Result<SourceOutcome> {
    progress::scope(
        progress.clone(),
        run_source_scoped(source, channel, progress, max_rate),
    )
    .await
}

async fn run_source_scoped(
    source: &dyn Source,
    channel: &dyn DataChannel,
    progress: &Progress,
    max_rate: Option<u64>,
) -> Result<SourceOutcome> {
    // 1. Immutability baseline (read-only). A hot backup has none: its source
    // is online and changes while it is read, so an audit would fail every
    // run. Consistency comes from the module's single snapshot instead.
    let hot = source.hot_backup();
    // A source that may be larger than one plan says how it cuts the run,
    // before anything else reads it. One segment is an ordinary single plan,
    // which every destination understands. A hot backup is cut the same way:
    // its layout is read once, only to cut it, and never compared again.
    progress.set_stage(if hot {
        Stage::Analyzing
    } else {
        Stage::Auditing
    });
    // A progressive source cuts its segments while it lists itself, so the
    // first can be transferred before the listing ends; any other source that
    // may be segmented lays the whole run out first.
    // Until the destination's plan stream is taken, a failure here must
    // still reach the destination as a reason ([`tell_destination_no_plan`]).
    let started = match source.begin_progressive().await {
        Ok(started) => started,
        Err(error) => return Err(tell_destination_no_plan(channel, error).await),
    };
    match started {
        Some(ProgressiveStart::Segmented) => {
            return run_progressive_source(source, channel, progress, max_rate).await;
        }
        Some(ProgressiveStart::Single) => {}
        None => match source.segment_layout().await {
            Ok(Some(layout)) if layout.segments > 1 => {
                return run_segmented_source(source, channel, progress, max_rate, layout).await;
            }
            Ok(_) => {}
            Err(error) => return Err(tell_destination_no_plan(channel, error).await),
        },
    }
    let fp_before = if hot {
        warn!(
            "hot backup: the source stays online and is not audited for immutability; \
             the destination is verified against what the source read"
        );
        None
    } else {
        progress.set_stage(Stage::Auditing);
        match source.fingerprint().await {
            Ok(baseline) => Some(baseline),
            Err(error) => return Err(tell_destination_no_plan(channel, error).await),
        }
    };

    // A panic must not become a way to skip the audit. I-IMMUT (`CLAUDE.md`)
    // holds on *every* exit path, and the run that panicked halfway through
    // reading the source is exactly the one whose source state is least
    // certain. `catch_unwind` turns the unwind into an ordinary error, which
    // then goes through the same failure-path fingerprint check as any other.
    let audit = match fp_before.as_deref() {
        Some(baseline) => Audit::Whole(baseline),
        None => Audit::None,
    };
    let outcome = AssertUnwindSafe(source_run(
        source,
        channel,
        progress,
        max_rate,
        RunPart {
            audit,
            segment: None,
            control: None,
            analyzed: None,
        },
    ))
    .catch_unwind()
    .await
    .unwrap_or_else(|payload| Err(panicked(payload)));

    // 6. Immutability audit — the central invariant. It runs on EVERY exit path,
    // including a run that failed or was aborted mid-stream: an aborted transfer
    // is exactly the case where a half-applied source write would hide.
    let Some(fp_before) = fp_before else {
        return match outcome {
            Ok(outcome) => {
                progress.complete();
                log_hot_backup_verified(&outcome.verification, None);
                Ok(outcome)
            }
            Err(run_error) => Err(run_error),
        };
    };
    match outcome {
        Ok(outcome) => {
            progress.complete();
            log_cold_backup_completed(&outcome.verification, None);
            Ok(outcome)
        }
        Err(run_error) => {
            // The run is reported as failing in the stage that failed, not in
            // the audit that follows it.
            let failed_stage = progress.stage();
            progress.set_stage(Stage::Auditing);
            let audited = source.fingerprint().await;
            progress.set_stage(failed_stage);
            match audited {
                Ok(fp_after) if fp_after != fp_before => Err(BackupError::SourceMutated(format!(
                    "source fingerprint changed during backup ({fp_before} -> {fp_after})"
                ))),
                Ok(_) => {
                    info!("source run failed; source verified unchanged");
                    Err(run_error)
                }
                // The run already failed, so preserve its more useful primary
                // error even if the best-effort failure-path audit also fails —
                // but say so: the run then ends without immutability evidence.
                Err(audit_error) => {
                    warn!(
                        error = %audit_error,
                        "source run failed and the failure-path immutability audit could not \
                         run; the source is NOT verified unchanged"
                    );
                    Err(run_error)
                }
            }
        }
    }
}

/// The source side of a segmented run: each segment is audited, planned,
/// streamed, verified by the destination and audited again, one after the
/// other over the same channel; the whole run is measured again after the last
/// segment, and on every failure path, against the layout's run fingerprint.
async fn run_segmented_source(
    source: &dyn Source,
    channel: &dyn DataChannel,
    progress: &Progress,
    max_rate: Option<u64>,
    layout: crate::module::SegmentLayout,
) -> Result<SourceOutcome> {
    info!(
        segments = layout.segments,
        items = layout.items,
        bytes = layout.bytes,
        "the source is larger than one plan: the run is cut into {} segments of at most {} items, \
         each planned, transferred and verified in turn",
        layout.segments,
        crate::module::segment_items()
    );
    let outcome = AssertUnwindSafe(segmented_source_run(
        source, channel, progress, max_rate, &layout,
    ))
    .catch_unwind()
    .await
    .unwrap_or_else(|payload| Err(panicked(payload)));
    progress.set_segment(None);
    if source.hot_backup() {
        // Not audited, on success or failure alike: the source is online.
        return outcome.inspect(|outcome| {
            progress.complete();
            log_hot_backup_verified(&outcome.verification, Some(layout.segments));
        });
    }
    match outcome {
        Ok(outcome) => {
            progress.complete();
            log_cold_backup_completed(&outcome.verification, Some(layout.segments));
            Ok(outcome)
        }
        Err(run_error) => {
            let failed_stage = progress.stage();
            progress.set_stage(Stage::Auditing);
            let audited = source.run_fingerprint().await;
            progress.set_stage(failed_stage);
            match audited {
                Ok(fp_after) if fp_after != layout.fingerprint => {
                    Err(BackupError::SourceMutated(format!(
                        "source fingerprint changed during backup ({} -> {fp_after})",
                        layout.fingerprint
                    )))
                }
                Ok(_) => {
                    info!("source run failed; source verified unchanged");
                    Err(run_error)
                }
                Err(audit_error) => {
                    warn!(
                        error = %audit_error,
                        "source run failed and the failure-path immutability audit could not \
                         run; the source is NOT verified unchanged"
                    );
                    Err(run_error)
                }
            }
        }
    }
}

/// An id that ties the segments of one run together: unique enough that a
/// destination never mistakes a segment of another run for the next of its
/// own. Derived from the run's fingerprint, the process and the time, through
/// BLAKE3, so the core needs no random source of its own.
fn run_id(fingerprint: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or_default();
    let mut hasher = blake3::Hasher::new();
    hasher.update(fingerprint.as_bytes());
    hasher.update(&std::process::id().to_le_bytes());
    hasher.update(&nanos.to_le_bytes());
    hasher.finalize().to_hex()[..32].to_string()
}

async fn segmented_source_run(
    source: &dyn Source,
    channel: &dyn DataChannel,
    progress: &Progress,
    max_rate: Option<u64>,
    layout: &crate::module::SegmentLayout,
) -> Result<SourceOutcome> {
    let run_id = run_id(&layout.fingerprint);
    let hot = source.hot_backup();
    if hot {
        warn!(
            "hot backup: the source stays online and is not audited for immutability; every \
             item is copied as it is when it is read, and one found changed or removed by then \
             is skipped"
        );
    }
    let mut reports = Vec::with_capacity(layout.segments as usize);
    let mut bytes_sent = 0_u64;
    let mut last_plan = None;
    for index in 0..layout.segments {
        let segment = PlanSegment {
            run_id: run_id.clone(),
            index,
            count: layout.segments,
            run_items: layout.items,
            run_bytes: layout.bytes,
            last: false,
        };
        progress.set_segment(Some((index, layout.segments)));
        // The destination is already waiting for the plan: its stream is
        // taken at once and kept alive with progress lines while the segment
        // is audited and analyzed, which can take far longer than a plan
        // exchange may stall. Only a destination that restores segmented runs
        // reads such lines; an older one refuses the run on the first.
        //
        // The run is laid out: the destination can start now. The wait is a
        // handshake — not the stage that laid the run out — so the progress
        // line and a session's "plans ready" board say what is awaited.
        progress.begin_work(
            Stage::Handshake,
            &format!(
                "run laid out ({} segments); waiting for the destination to connect to the \
                 channel and open the plan stream of segment {}",
                layout.segments,
                segment.position()
            ),
            0,
            0,
        );
        if index == 0 {
            info!(
                timeout_secs = plan_exchange_timeout().as_secs(),
                "waiting for the destination to open the plan stream (start it now; \
                 RUST_BACKUP_PLAN_TIMEOUT bounds the wait)"
            );
        }
        let control = exchange_timeout(
            &format!(
                "the destination to open the plan stream of segment {} (is the destination \
                 running, on the same channel and coordinator?)",
                segment.position()
            ),
            channel.accept_stream(),
        )
        .await?;
        let mut keepalive = Some({
            let (read, write) = tokio::io::split(control);
            (
                read,
                PeerProgressForwarder::start(write, progress.clone(), true),
            )
        });
        // A hot backup has no baseline: the segment is read once, by its
        // analysis, with the plan stream still kept alive.
        let prepared = if hot {
            progress.set_stage(Stage::Analyzing);
            source
                .analyze_segment(index)
                .await
                .map(|plan| Prepared::Plan(Box::new(plan)))
        } else {
            progress.set_stage(Stage::Auditing);
            source
                .segment_fingerprint(index)
                .await
                .map(Prepared::Baseline)
        };
        let control = match keepalive.take() {
            Some((read, forwarder)) => Some(read.unsplit(forwarder.stop().await?)),
            None => None,
        };
        let prepared = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                if let Some(mut control) = control {
                    let _ = channel::abort_plan(&mut control, &error.to_string()).await;
                }
                return Err(error);
            }
        };
        let (baseline, analyzed) = match prepared {
            Prepared::Baseline(baseline) => (Some(baseline), None),
            Prepared::Plan(plan) => (None, Some(*plan)),
        };
        let audit = match baseline.as_deref() {
            Some(baseline) => Audit::Segment {
                index,
                baseline,
                run: segment.is_last().then_some(RunCheck {
                    baseline: layout.fingerprint.as_str(),
                    through: None,
                }),
            },
            None => Audit::None,
        };
        let outcome = source_run(
            source,
            channel,
            progress,
            max_rate,
            RunPart {
                audit,
                segment: Some(&segment),
                control,
                analyzed,
            },
        )
        .await?;
        if outcome.verification.unverified {
            warn!(
                items = outcome.verification.items_verified,
                bytes = outcome.verification.bytes_verified,
                skipped = outcome.verification.items_skipped,
                failures = outcome.verification.failures,
                "segment {} restored best effort by the destination (--dangerous-skip-verify): NOT \
                 verified",
                segment.position()
            );
        } else if hot {
            info!(
                items = outcome.verification.items_verified,
                bytes = outcome.verification.bytes_verified,
                skipped = outcome.verification.items_skipped,
                "segment {} verified by the destination (hot backup)",
                segment.position()
            );
        } else {
            info!(
                items = outcome.verification.items_verified,
                bytes = outcome.verification.bytes_verified,
                "segment {} verified by the destination; segment source unchanged",
                segment.position()
            );
        }
        bytes_sent = bytes_sent.saturating_add(outcome.bytes_sent);
        reports.push(outcome.verification);
        last_plan = Some(outcome.plan);
    }
    let plan = last_plan
        .ok_or_else(|| BackupError::phase(Phase::Analyze, "segmented run with no segment"))?;
    Ok(SourceOutcome {
        plan,
        bytes_sent,
        verification: crate::verification::run_report(&reports),
    })
}

/// The source side of a progressive run: segments come from the source's
/// listing as it goes ([`Source::next_segment`]), each audited, planned,
/// streamed, verified by the destination and audited again, while the next is
/// prepared; the whole run is measured again after the last segment.
///
/// On a failure path the run-level audit covers every segment the run took
/// from the source, through the one it failed in: the part of the source the
/// listing had not handed over yet was never read by the transfer, and there
/// is no baseline for it.
async fn run_progressive_source(
    source: &dyn Source,
    channel: &dyn DataChannel,
    progress: &Progress,
    max_rate: Option<u64>,
) -> Result<SourceOutcome> {
    info!(
        per_segment = crate::module::segment_items(),
        "the source is larger than one plan: the run is cut into segments of at most {} items \
         while the source is still being listed, each planned, transferred and verified in turn",
        crate::module::segment_items()
    );
    let mut taken: Option<(u32, String)> = None;
    let outcome = AssertUnwindSafe(progressive_source_run(
        source, channel, progress, max_rate, &mut taken,
    ))
    .catch_unwind()
    .await
    .unwrap_or_else(|payload| Err(panicked(payload)));
    progress.set_segment(None);
    let segments =
        |outcome: &SourceOutcome| outcome.plan.segment.as_ref().map(|segment| segment.count);
    if source.hot_backup() {
        // Not audited, on success or failure alike: the source is online.
        return outcome.inspect(|outcome| {
            progress.complete();
            log_hot_backup_verified(&outcome.verification, segments(outcome));
        });
    }
    match outcome {
        Ok(outcome) => {
            progress.complete();
            log_cold_backup_completed(&outcome.verification, segments(&outcome));
            Ok(outcome)
        }
        Err(run_error) => {
            let Some((through, baseline)) = taken else {
                warn!(
                    error = %run_error,
                    "source run failed before its first segment was cut; nothing was \
                     transferred and there is no baseline to audit against"
                );
                return Err(run_error);
            };
            let failed_stage = progress.stage();
            progress.set_stage(Stage::Auditing);
            let audited = source.run_fingerprint_through(through).await;
            progress.set_stage(failed_stage);
            match audited {
                Ok(fp_after) if fp_after != baseline => Err(BackupError::SourceMutated(format!(
                    "source fingerprint of segments 1..={} changed during backup ({baseline} \
                     -> {fp_after})",
                    u64::from(through) + 1
                ))),
                Ok(_) => {
                    info!(
                        segments = u64::from(through) + 1,
                        "source run failed; source verified unchanged through segment {} (the \
                         part of the source not yet listed was not read by this run)",
                        u64::from(through) + 1
                    );
                    Err(run_error)
                }
                Err(audit_error) => {
                    warn!(
                        error = %audit_error,
                        "source run failed and the failure-path immutability audit could not \
                         run; the source is NOT verified unchanged"
                    );
                    Err(run_error)
                }
            }
        }
    }
}

/// A segment of a progressive run, cut and prepared: its audit baseline, or
/// — a hot backup — its plan.
struct Ready {
    cut: SegmentCut,
    prepared: Prepared,
}

/// The next segment of a progressive run: already prepared, or still being
/// prepared while the current one is transferred.
enum Upcoming<'a> {
    Ready(Result<Ready>),
    Pending(BoxFuture<'a, Result<Ready>>),
}

/// Take the next segment from the source and prepare it as
/// [`segmented_source_run`] prepares a segment: its baseline, or — a hot
/// backup, which has none — its plan.
async fn next_ready(source: &dyn Source, hot: bool) -> Result<Ready> {
    let cut = source.next_segment().await?.ok_or_else(|| {
        BackupError::phase(
            Phase::Analyze,
            "the source's listing ended before the segment it marked last",
        )
    })?;
    let prepared = if hot {
        Prepared::Plan(Box::new(source.analyze_segment(cut.index).await?))
    } else {
        Prepared::Baseline(source.segment_fingerprint(cut.index).await?)
    };
    Ok(Ready { cut, prepared })
}

async fn progressive_source_run(
    source: &dyn Source,
    channel: &dyn DataChannel,
    progress: &Progress,
    max_rate: Option<u64>,
    taken: &mut Option<(u32, String)>,
) -> Result<SourceOutcome> {
    let run_id = run_id("progressive");
    let hot = source.hot_backup();
    if hot {
        warn!(
            "hot backup: the source stays online and is not audited for immutability; every \
             item is copied as it is when it is read, and one found changed or removed by then \
             is skipped"
        );
    }
    let mut reports = Vec::new();
    let mut bytes_sent = 0_u64;
    let mut upcoming = Upcoming::Pending(next_ready(source, hot).boxed());
    let mut index = 0_u32;
    loop {
        progress.set_segment(Some((index, 0)));
        // As in a laid-out run, the destination waits on its plan stream while
        // the segment is prepared; here it may also wait for the listing to
        // reach the segment.
        progress.begin_work(
            Stage::Handshake,
            &format!(
                "segment {} is cut from the source as it is listed; waiting for the destination \
                 to connect to the channel and open its plan stream",
                crate::plan::position(index, 0)
            ),
            0,
            0,
        );
        if index == 0 {
            info!(
                timeout_secs = plan_exchange_timeout().as_secs(),
                "waiting for the destination to open the plan stream (start it now; \
                 RUST_BACKUP_PLAN_TIMEOUT bounds the wait)"
            );
        }
        let awaited = format!(
            "the destination to open the plan stream of segment {} (is the destination running, \
             on the same channel and coordinator?)",
            crate::plan::position(index, 0)
        );
        let accept = Box::pin(exchange_timeout(&awaited, channel.accept_stream()));
        // The segment keeps being prepared while the destination is awaited.
        let (control, now) = match upcoming {
            Upcoming::Ready(ready) => (accept.await?, Upcoming::Ready(ready)),
            Upcoming::Pending(pending) => {
                match futures_util::future::select(accept, pending).await {
                    Either::Left((control, pending)) => (control?, Upcoming::Pending(pending)),
                    Either::Right((ready, accept)) => (accept.await?, Upcoming::Ready(ready)),
                }
            }
        };
        let mut keepalive = Some({
            let (read, write) = tokio::io::split(control);
            (
                read,
                PeerProgressForwarder::start(write, progress.clone(), true),
            )
        });
        let ready = match now {
            Upcoming::Ready(ready) => ready,
            Upcoming::Pending(pending) => {
                progress.set_stage(if hot {
                    Stage::Analyzing
                } else {
                    Stage::Auditing
                });
                progress.set_detail(&format!(
                    "waiting for the source listing to cut segment {}",
                    crate::plan::position(index, 0)
                ));
                pending.await
            }
        };
        let control = match keepalive.take() {
            Some((read, forwarder)) => Some(read.unsplit(forwarder.stop().await?)),
            None => None,
        };
        let ready = ready.and_then(|ready| {
            if ready.cut.index == index {
                Ok(ready)
            } else {
                Err(BackupError::phase(
                    Phase::Analyze,
                    format!(
                        "the source cut segment {} where segment {} was due",
                        u64::from(ready.cut.index) + 1,
                        u64::from(index) + 1
                    ),
                ))
            }
        });
        let Ready { cut, prepared } = match ready {
            Ok(ready) => ready,
            Err(error) => {
                if let Some(mut control) = control {
                    let _ = channel::abort_plan(&mut control, &error.to_string()).await;
                }
                return Err(error);
            }
        };
        *taken = Some((cut.index, cut.fingerprint_through.clone()));
        let count = if cut.last { index.saturating_add(1) } else { 0 };
        let segment = PlanSegment {
            run_id: run_id.clone(),
            index,
            count,
            run_items: if cut.last { cut.items_through } else { 0 },
            run_bytes: if cut.last { cut.bytes_through } else { 0 },
            last: cut.last,
        };
        progress.set_segment(Some((index, count)));
        let (baseline, analyzed) = match prepared {
            Prepared::Baseline(baseline) => (Some(baseline), None),
            Prepared::Plan(plan) => (None, Some(*plan)),
        };
        let audit = match baseline.as_deref() {
            Some(baseline) => Audit::Segment {
                index,
                baseline,
                run: cut.last.then_some(RunCheck {
                    baseline: cut.fingerprint_through.as_str(),
                    through: Some(index),
                }),
            },
            None => Audit::None,
        };
        let run = source_run(
            source,
            channel,
            progress,
            max_rate,
            RunPart {
                audit,
                segment: Some(&segment),
                control,
                analyzed,
            },
        );
        // The next segment is prepared while this one streams, so the
        // destination finds its plan ready — or nearly — as soon as it asks.
        // A failure of this segment drops the preparation; a failed
        // preparation lets this segment finish and is reported in its turn.
        let (outcome, next) = if cut.last {
            (run.await, None)
        } else {
            match futures_util::future::select(Box::pin(run), next_ready(source, hot).boxed()).await
            {
                Either::Left((outcome, pending)) => (outcome, Some(Upcoming::Pending(pending))),
                Either::Right((ready, run)) => (run.await, Some(Upcoming::Ready(ready))),
            }
        };
        let outcome = outcome?;
        if outcome.verification.unverified {
            warn!(
                items = outcome.verification.items_verified,
                bytes = outcome.verification.bytes_verified,
                skipped = outcome.verification.items_skipped,
                failures = outcome.verification.failures,
                listed = cut.items_through,
                "segment {} restored best effort by the destination (--dangerous-skip-verify): NOT \
                 verified",
                segment.position()
            );
        } else if hot {
            info!(
                items = outcome.verification.items_verified,
                bytes = outcome.verification.bytes_verified,
                skipped = outcome.verification.items_skipped,
                listed = cut.items_through,
                "segment {} verified by the destination (hot backup)",
                segment.position()
            );
        } else {
            info!(
                items = outcome.verification.items_verified,
                bytes = outcome.verification.bytes_verified,
                listed = cut.items_through,
                "segment {} verified by the destination; segment source unchanged",
                segment.position()
            );
        }
        bytes_sent = bytes_sent.saturating_add(outcome.bytes_sent);
        reports.push(outcome.verification);
        let Some(next) = next else {
            return Ok(SourceOutcome {
                plan: outcome.plan,
                bytes_sent,
                verification: crate::verification::run_report(&reports),
            });
        };
        upcoming = next;
        index = index.checked_add(1).ok_or_else(|| {
            BackupError::phase(Phase::Analyze, "progressive run has too many segments")
        })?;
    }
}

/// A destination that predates segmented runs refuses the first segment —
/// 1.1 answers `unsupported plan format_version 2`, and a build that does not
/// skip progress frames on the plan stream `expected Plan frame` — with a
/// reason that does not say why; this says it.
fn older_destination_hint(error: BackupError, plan: &BackupPlan) -> BackupError {
    match error {
        // Checked first: a destination from 1.2 to 1.6 knows segments, but
        // not a progressive run's, and answers as an older one would.
        BackupError::PlanRejected(reason)
            if plan.format_version == crate::plan::PROGRESSIVE_PLAN_FORMAT_VERSION
                && plan.segment.is_some()
                && reason.contains("unsupported plan format_version") =>
        {
            BackupError::PlanRejected(format!(
                "{reason} — the destination predates progressive segmented runs: a source \
                 larger than one plan is segmented while it is listed, which needs rust-backup \
                 1.7.0 or later on both peers"
            ))
        }
        // A 1.2..=1.7.0 destination sends its refusal of a plan it cannot
        // read and exits at once, and the refusal can be lost with the
        // connection (measured against 1.6.1 in CI): the source sees the plan
        // stream end without an answer.
        BackupError::Phase {
            phase: Phase::Connect,
            message,
            source,
        } if plan.format_version == crate::plan::PROGRESSIVE_PLAN_FORMAT_VERSION
            && plan.segment.is_some()
            && message.contains("expected PlanAck, got None") =>
        {
            BackupError::Phase {
                phase: Phase::Connect,
                message: format!(
                    "{message}: the destination closed the plan stream without answering. A \
                     destination that predates progressive segmented runs refuses this plan and \
                     may close before its refusal arrives: a source larger than one plan is \
                     segmented while it is listed, which needs rust-backup 1.7.0 or later on \
                     both peers"
                ),
                source,
            }
        }
        BackupError::PlanRejected(reason)
            if plan.segment.is_some()
                && (reason.contains("expected Plan frame")
                    || reason.contains("unsupported plan format_version")) =>
        {
            BackupError::PlanRejected(format!(
                "{reason} — the destination predates segmented runs: a source larger than one \
                 plan needs rust-backup 1.2.0 or later on both peers"
            ))
        }
        other => other,
    }
}

/// What a segment of a segmented run was prepared with before its plan
/// stream is used: its audit baseline, or — a hot backup — its plan.
enum Prepared {
    Baseline(String),
    Plan(Box<BackupPlan>),
}

/// The closing record of a cold backup on the source: its source audited
/// unchanged, and the copy verified — or, from a destination that restored
/// best effort, not.
fn log_cold_backup_completed(report: &VerificationReport, segments: Option<u32>) {
    if report.unverified {
        log_best_effort_completed(report, segments, false);
        return;
    }
    info!(
        items = report.items_verified,
        bytes = report.bytes_verified,
        blake3 = %report.payload_blake3,
        detail = %report.detail,
        completion = verification_completion(report),
        segments,
        "BACKUP VERIFIED: source unchanged; destination read-back matches"
    );
}

/// The closing record on the source of a run whose destination restored best
/// effort (`--dangerous-skip-verify`): never "verified", and what the
/// destination reported failing.
fn log_best_effort_completed(report: &VerificationReport, segments: Option<u32>, hot: bool) {
    warn!(
        items = report.items_verified,
        bytes = report.bytes_verified,
        skipped = report.items_skipped,
        failures = report.failures,
        detail = %report.detail,
        segments,
        "{}",
        if hot {
            "BACKUP COMPLETED — NOT VERIFIED (hot backup): the destination restored best effort \
             (--dangerous-skip-verify) and read nothing back; the online source was not audited"
        } else {
            "BACKUP COMPLETED — NOT VERIFIED: source unchanged; the destination restored best \
             effort (--dangerous-skip-verify) and read nothing back"
        }
    );
    for line in report.extra_lines() {
        warn!("{line}");
    }
    for line in report.failure_report_lines() {
        warn!("{line}");
    }
}

/// The closing record of a hot backup on the source.
fn log_hot_backup_verified(report: &VerificationReport, segments: Option<u32>) {
    if report.unverified {
        log_best_effort_completed(report, segments, true);
        return;
    }
    info!(
        items = report.items_verified,
        bytes = report.bytes_verified,
        skipped = report.items_skipped,
        blake3 = %report.payload_blake3,
        detail = %report.detail,
        completion = verification_completion(report),
        segments,
        "BACKUP VERIFIED (hot backup): destination read-back matches what the source read; \
         the online source was not audited"
    );
    if report.items_skipped > 0 {
        warn!(
            skipped = report.items_skipped,
            "{} item(s) changed or were removed on the online source before they could be read \
             whole, and are not in the copy (named in the warnings above)",
            report.items_skipped
        );
    }
}

/// Which part of a run [`source_run`] carries.
struct RunPart<'a> {
    /// What to audit before acknowledging the destination's verdict.
    audit: Audit<'a>,
    /// The segment, when the run is segmented.
    segment: Option<&'a PlanSegment>,
    /// The plan stream, when the session already took it (every segment of a
    /// segmented run, kept alive while the segment is audited).
    control: Option<Box<dyn crate::channel::DuplexStream>>,
    /// The segment's plan, when it was already analyzed (a hot backup's
    /// segment, analyzed while its plan stream was kept alive).
    analyzed: Option<BackupPlan>,
}

/// Turn a caught panic payload into a phase-free error that names it. The
/// payload is a `&str` for `panic!("literal")` and a `String` for a formatted
/// panic; anything else (a custom payload type) is reported as such rather than
/// silently becoming an empty message.
fn panicked(payload: Box<dyn std::any::Any + Send>) -> BackupError {
    let message = payload
        .downcast_ref::<&str>()
        .map(|text| (*text).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "<non-string panic>".to_string());
    error!("source pipeline panicked: {message}");
    BackupError::Other(anyhow::anyhow!("source pipeline panicked: {message}"))
}

/// The source failed before it took the destination's plan stream: take the
/// stream — the destination opens it as soon as it is connected — and say
/// why no plan will come, then hand the error back.
///
/// Without this the destination saw the plan stream close and failed with
/// `[Connect] expected Plan frame, got None`: a transport fault, exit 7, in
/// place of the source's own error — and in a session running both sides the
/// most severe exit code, so the run was reported by the wrong one. A 1.9.0
/// S3 source whose listing timed out did exactly this. The wait is bounded by
/// [`NO_PLAN_NOTICE_WAIT`]: a destination that never connected is not waited
/// for.
async fn tell_destination_no_plan(channel: &dyn DataChannel, error: BackupError) -> BackupError {
    if let Ok(Ok(mut stream)) =
        tokio::time::timeout(NO_PLAN_NOTICE_WAIT, channel.accept_stream()).await
    {
        info!("telling the destination why no plan will come");
        let _ = channel::abort_plan(&mut stream, &error.to_string()).await;
    }
    error
}

/// The source run proper (analyze → plan exchange → stream → Done), without the
/// success-path immutability audit. [`run_source_limited`] also audits every
/// failure path.
async fn source_run(
    source: &dyn Source,
    channel: &dyn DataChannel,
    progress: &Progress,
    max_rate: Option<u64>,
    part: RunPart<'_>,
) -> Result<SourceOutcome> {
    let RunPart {
        audit,
        segment,
        control,
        analyzed,
    } = part;
    // 2. Analyze and build the self-contained plan (read-only).
    progress.set_stage(Stage::Analyzing);
    let analyzed = match (segment, analyzed) {
        (Some(segment), analyzed) => {
            let plan = match analyzed {
                Some(plan) => Ok(plan),
                None => source.analyze_segment(segment.index).await,
            };
            plan.map(|mut plan| {
                plan.format_version = segment.format_version();
                plan.segment = Some(segment.clone());
                plan
            })
        }
        (None, Some(plan)) => Ok(plan),
        (None, None) => source.analyze().await,
    };
    // The keepalive the destination of a later segment is waiting on has
    // stopped: a refusal must reach it as a reason, not as a closed stream.
    let mut control = control;
    let plan = match analyzed {
        Ok(plan) => plan,
        Err(error) => {
            return Err(match control.as_mut() {
                Some(control) => {
                    let _ = channel::abort_plan(control, &error.to_string()).await;
                    error
                }
                None => tell_destination_no_plan(channel, error).await,
            });
        }
    };
    // From here until the PlanAck the source only waits: for the destination
    // to connect, run its preflight checks and decide.
    progress.set_stage(Stage::Handshake);
    // The plan's mode is what makes the destination ask its own operator for
    // consent, so a source that skips the audit must say so in the plan — and
    // a plan that claims a snapshot must come from a source that took one.
    let hot_plan = plan.mode == BackupMode::HotSnapshot;
    if hot_plan != source.hot_backup() {
        return Err(BackupError::phase(
            Phase::Analyze,
            format!(
                "module {} built a {:?} plan from a source opened with hot_backup={}",
                plan.module,
                plan.mode,
                source.hot_backup()
            ),
        ));
    }
    // The destination enforces the same bounds the moment it decodes the plan
    // (`channel::recv_plan`). Checking them here as well is what turns "the
    // peer rejected your plan after the whole source was read and sent" into a
    // refusal the source raises itself, naming the ceiling, before a byte of
    // payload leaves. A tree or bucket above `MAX_PLAN_ITEMS` is not a
    // transport fault and must not be reported as one.
    if let Err(error) = channel::validate_plan_bounds(&plan) {
        return Err(match control.as_mut() {
            Some(control) => {
                let _ = channel::abort_plan(control, &error.to_string()).await;
                error
            }
            None => tell_destination_no_plan(channel, error).await,
        });
    }
    match &plan.segment {
        // A progressive run's size is known only from its last segment.
        Some(segment) if segment.is_progressive() && !segment.last => {
            progress.open_totals(plan.items.len(), plan.estimated_bytes)
        }
        Some(segment) => progress.set_totals(
            usize::try_from(segment.run_items).unwrap_or(usize::MAX),
            segment.run_bytes,
        ),
        None => progress.set_totals(plan.items.len(), plan.estimated_bytes),
    }
    info!(module = %plan.module, items = plan.items.len(), "source plan ready");
    info!("\n{}", plan.render_summary());

    // 3. Provider accepts the consumer's substream; exchange plan + decision.
    // The wait is bounded like every other handshake step: a destination that
    // never connects must end the run with a reason, not leave the source
    // printing "handshake" forever.
    progress.set_detail(
        "plan ready; waiting for the destination to connect to the channel and open the plan \
         stream",
    );
    let mut stream = match control {
        Some(stream) => stream,
        None => {
            info!("waiting for the destination to open the plan stream");
            exchange_timeout(
                "the destination to open the plan stream (is the destination running, on the \
                 same channel and coordinator?)",
                channel.accept_stream(),
            )
            .await?
        }
    };
    info!("destination connected; sending the plan");
    channel::send_plan(&mut stream, &plan, channel.carriers()).await?;
    progress.set_detail("plan sent; waiting for the destination's preflight checks and decision");
    info!("plan sent; waiting for the destination's preflight checks and decision");
    // recv_ack errors out (PlanRejected) without ever touching the source.
    // A destination whose operator decides at a prompt keeps the wait alive
    // with its progress lines, for as long as the operator takes.
    let view = progress.clone();
    let accepted = channel::recv_ack_waiting(&mut stream, plan_exchange_timeout(), &mut |line| {
        view.set_detail(&format!(
            "plan sent; waiting for the destination's decision; destination: {line}"
        ));
    })
    .await
    .map_err(|error| older_destination_hint(error, &plan))?;
    let (peer_carriers, separate_data_streams) =
        (accepted.carriers, accepted.separate_data_streams);
    if accepted.best_effort {
        warn!(
            "the destination restores best effort (--dangerous-skip-verify): it reads nothing \
             back and goes on past every failure; the copy will NOT be verified. The source is \
             read only{}",
            if hot_plan {
                " (a hot backup: not audited)"
            } else {
                ", and audited as in any other run"
            }
        );
    }
    progress.set_stage(Stage::Transferring);
    let agreed_carriers = channel.carriers().min(peer_carriers as usize).max(1);
    if agreed_carriers != channel.carriers() {
        info!(
            requested = channel.carriers(),
            agreed = agreed_carriers,
            "destination downgraded carrier count"
        );
    }
    // I-OBSERV: state the negotiated data plane positively, not only when it is
    // downgraded. Without this line no observer — an operator or an e2e case —
    // can tell a four-carrier run from a run that silently fell back to one, so
    // a multi-carrier test could pass while proving nothing.
    info!(
        carriers = agreed_carriers,
        separate_data_streams, "negotiated data plane"
    );
    info!("destination accepted plan; streaming payload");

    if separate_data_streams || agreed_carriers > 1 {
        return source_stream_multi(
            SourceAudit { source, audit },
            channel,
            progress,
            max_rate,
            plan,
            Negotiated {
                control: stream,
                carriers: agreed_carriers,
                peer_progress: accepted.peer_progress,
                best_effort: accepted.best_effort,
            },
        )
        .await;
    }

    // Legacy peer layout: plan/control and payload share one substream. New
    // peers negotiate a separate data stream above so their control reader can
    // observe aborts concurrently without splitting a yamux payload stream.
    let bytes_before = progress.bytes();
    let mut stream_sink = StreamChunkSink::new_counted(stream, progress.clone());
    let (streamed, payload_digest) = {
        let mut sink = PacedSink::new(&mut stream_sink, max_rate)
            .hot(plan.mode == BackupMode::HotSnapshot)
            .best_effort_restore(accepted.best_effort);
        let result = match source.stream_out(&plan, &mut sink).await {
            Ok(()) => sink.finish().await,
            Err(e) => Err(e),
        };
        if result.is_ok() {
            sink.report_time(&plan);
        }
        (result, channel::completion_digest(&sink.completed_items))
    };
    let mut stream = stream_sink.into_inner();

    // A source-side failure is told to the destination explicitly, so it aborts
    // its restore with a real reason instead of interpreting a mid-stream EOF.
    // Best-effort: the channel may already be gone, which is not a new fault.
    if let Err(e) = streamed {
        let _ = wire::send_frame(
            &mut stream,
            &crate::wire::DataFrame::Abort {
                reason: e.to_string(),
            },
        )
        .await;
        let _ = stream.shutdown().await;
        return Err(e);
    }

    // 5. Completion frame.
    let bytes_sent = progress.bytes().saturating_sub(bytes_before);
    wire::send_frame(
        &mut stream,
        &ControlFrame::Done {
            total_bytes: bytes_sent,
            blake3: payload_digest,
        },
    )
    .await?;
    progress.set_stage(Stage::AwaitingPeer);
    let completion = tokio::time::timeout(
        destination_verify_timeout(),
        wire::recv_frame::<_, ControlFrame>(&mut stream),
    )
    .await
    .map_err(|_| {
        BackupError::phase(
            Phase::Verify,
            "timed out waiting for destination completion acknowledgement",
        )
    })??;
    let verification =
        check_report_kind(validate_completion_ack(completion)?, accepted.best_effort)?;
    if audit.audits() {
        progress.set_stage(Stage::Auditing);
    }
    audit_source_before_ack(source, audit, &mut stream).await?;
    send_completion_ack_ack(&mut stream).await?;

    Ok(SourceOutcome {
        plan,
        bytes_sent,
        verification,
    })
}

struct SourceAudit<'a> {
    source: &'a dyn Source,
    audit: Audit<'a>,
}

/// The control stream of a separate-data run and what was agreed on it.
struct Negotiated {
    control: Box<dyn crate::channel::DuplexStream>,
    carriers: usize,
    /// The destination sends `PeerProgress` frames on `control`.
    peer_progress: bool,
    /// The destination restores best effort (`--dangerous-skip-verify`).
    best_effort: bool,
}

/// Source payload path for the negotiated separate-data layout. The plan/control
/// stream is kept out of the data plane even with one carrier; an item always
/// maps to exactly one data substream.
async fn source_stream_multi(
    audit: SourceAudit<'_>,
    channel: &dyn DataChannel,
    progress: &Progress,
    max_rate: Option<u64>,
    plan: BackupPlan,
    negotiated: Negotiated,
) -> Result<SourceOutcome> {
    let Negotiated {
        control,
        carriers,
        peer_progress,
        best_effort,
    } = negotiated;
    let mut streams = Vec::with_capacity(carriers);
    for index in 0..carriers {
        let mut stream = exchange_timeout(
            &format!("destination opening data carrier {index}"),
            channel.accept_stream(),
        )
        .await?;
        wire::send_frame(
            &mut stream,
            &wire::DataFrame::CarrierHello {
                carrier: carrier_index(index)?,
            },
        )
        .await?;
        streams.push(stream);
    }
    // Start the sole control reader only after carrier setup.  Starting it
    // before a fallible setup step detached the task whenever `?` returned.
    // An Abort sent during setup remains buffered on the control stream.
    let (control_read, mut control_write) = tokio::io::split(control);
    let (abort_tx, mut abort_rx) = watch::channel(None::<String>);
    let peer_view = progress.clone();
    let mut abort_task = tokio::spawn(async move {
        let mut control_read = control_read;
        // A negotiated destination interleaves its progress lines before its
        // verdict; they are shown, never treated as the verdict. Without the
        // negotiation one is an unexpected frame and fails the run below.
        let received = loop {
            match wire::recv_frame::<_, ControlFrame>(&mut control_read).await {
                Ok(Some(ControlFrame::PeerProgress { line, .. })) if peer_progress => {
                    peer_view.set_peer_line(&line);
                }
                other => break other,
            }
        };
        let observed = match &received {
            Ok(Some(ControlFrame::CompleteAck | ControlFrame::VerificationAck { .. })) => None,
            Ok(Some(ControlFrame::Abort { reason })) => {
                Some(format!("destination aborted: {reason}"))
            }
            Ok(Some(other)) => Some(format!(
                "unexpected control frame while streaming: {other:?}"
            )),
            Ok(None) => Some("control stream closed while streaming".to_string()),
            Err(error) => Some(error.to_string()),
        };
        if let Some(observed) = observed {
            let _ = abort_tx.send(Some(observed));
        }
        (received, control_read)
    });
    let bytes_before = progress.bytes();
    let mut data_sink = MultiStreamChunkSink::new_counted(streams, progress.clone())?;
    let (streamed, payload_digest) = {
        let mut sink = PacedSink::new(&mut data_sink, max_rate)
            .hot(plan.mode == BackupMode::HotSnapshot)
            .best_effort_restore(best_effort)
            .with_abort_watch(&mut abort_rx);
        let result = match audit.source.stream_out(&plan, &mut sink).await {
            Ok(()) => sink.finish().await,
            Err(e) => Err(e),
        };
        if result.is_ok() {
            sink.report_time(&plan);
        }
        (result, channel::completion_digest(&sink.completed_items))
    };
    if let Err(error) = streamed {
        let destination_aborted = abort_rx.borrow().is_some();
        if destination_aborted {
            // Acknowledge on the independent control plane before touching
            // data streams that the failed destination may no longer drain.
            let _ = wire::send_frame(&mut control_write, &ControlFrame::AbortAck).await;
            let _ = abort_task.await;
        } else {
            let _ =
                tokio::time::timeout(DATA_ABORT_TIMEOUT, data_sink.abort(&error.to_string())).await;
            let _ = wire::send_frame(
                &mut control_write,
                &ControlFrame::Abort {
                    reason: error.to_string(),
                },
            )
            .await;
            abort_task.abort();
            let _ = abort_task.await;
        }
        return Err(error);
    }
    let bytes_sent = progress.bytes().saturating_sub(bytes_before);
    let done_result = wire::send_frame(
        &mut control_write,
        &ControlFrame::Done {
            total_bytes: bytes_sent,
            blake3: payload_digest,
        },
    )
    .await;
    if let Err(error) = done_result {
        abort_task.abort();
        let _ = abort_task.await;
        return Err(error);
    }
    progress.set_stage(Stage::AwaitingPeer);
    // Borrow the handle rather than moving it: `timeout` drops its inner future
    // when the deadline elapses, and dropping a `JoinHandle` does *not* cancel
    // the task. Moving it here left the control-plane watcher — which owns the
    // read half of the control substream — running forever on the one exit path
    // that never aborts it, so a wedged destination leaked a task and a
    // substream per target for the life of a `run --config` session.
    let joined = match tokio::time::timeout(destination_verify_timeout(), &mut abort_task).await {
        Ok(joined) => joined,
        Err(_) => {
            abort_task.abort();
            let _ = abort_task.await;
            return Err(BackupError::phase(
                Phase::Verify,
                "timed out waiting for destination completion acknowledgement",
            ));
        }
    };
    let (completion, mut control_read) = joined.map_err(|error| {
        BackupError::phase(
            Phase::Transfer,
            format!("completion watcher task failed: {error}"),
        )
    })?;
    let completion = completion?;
    let verification = check_report_kind(validate_completion_ack(completion)?, best_effort)?;
    if audit.audit.audits() {
        progress.set_stage(Stage::Auditing);
    }
    audit_source_before_ack(audit.source, audit.audit, &mut control_write).await?;
    send_completion_ack_ack_split(&mut control_read, &mut control_write).await?;
    Ok(SourceOutcome {
        plan,
        bytes_sent,
        verification,
    })
}

struct PacedSink<'a> {
    inner: &'a mut dyn ChunkSink,
    rate: Option<u64>,
    started: Instant,
    sent: u64,
    completed_items: BTreeMap<u32, String>,
    /// Whether the plan is a hot backup's, which may skip items.
    hot: bool,
    /// Whether the destination restores best effort (`--dangerous-skip-verify`),
    /// which lets the source give up an item it cannot read.
    best_effort: bool,
    skipped_items: usize,
    abort_watch: Option<&'a mut watch::Receiver<Option<String>>>,
    /// Where the transfer's time goes: reading the source, waiting for the
    /// channel, or held back by `--max-rate` (logged by [`Self::report_time`]).
    clock: crate::timing::SourceClock,
}

/// Skipped items named one by one in the source's log; the rest are counted.
const SKIPS_NAMED: usize = 100;

impl<'a> PacedSink<'a> {
    fn new(inner: &'a mut dyn ChunkSink, rate: Option<u64>) -> Self {
        Self {
            inner,
            rate: rate.filter(|rate| *rate > 0),
            started: Instant::now(),
            sent: 0,
            completed_items: BTreeMap::new(),
            hot: false,
            best_effort: false,
            skipped_items: 0,
            abort_watch: None,
            clock: crate::timing::SourceClock::start(),
        }
    }
    /// Log how this plan's transfer time divided, once it was sent whole.
    fn report_time(&self, plan: &BackupPlan) {
        self.clock
            .split()
            .log(plan.segment.as_ref().map(PlanSegment::position));
    }
    /// A hot backup's sink: the module may skip an item.
    fn hot(mut self, hot: bool) -> Self {
        self.hot = hot;
        self
    }
    /// The destination restores best effort: the module may give up an item
    /// it cannot read ([`ChunkSink::best_effort`]).
    fn best_effort_restore(mut self, best_effort: bool) -> Self {
        self.best_effort = best_effort;
        self
    }
    fn with_abort_watch(mut self, abort_watch: &'a mut watch::Receiver<Option<String>>) -> Self {
        self.abort_watch = Some(abort_watch);
        self
    }
    fn delay_for(rate: u64, sent: u64, elapsed: Duration) -> Option<Duration> {
        Duration::from_secs_f64(sent as f64 / rate as f64).checked_sub(elapsed)
    }
    fn abort_error(abort_watch: &watch::Receiver<Option<String>>) -> BackupError {
        BackupError::phase(
            Phase::Transfer,
            abort_watch
                .borrow()
                .clone()
                .unwrap_or_else(|| "destination control stream closed".to_string()),
        )
    }
    async fn prefer_destination_abort(
        local_error: BackupError,
        abort_watch: &mut watch::Receiver<Option<String>>,
    ) -> BackupError {
        if abort_watch.borrow().is_some() {
            return Self::abort_error(abort_watch);
        }
        if matches!(
            tokio::time::timeout(DESTINATION_ABORT_GRACE, abort_watch.changed()).await,
            Ok(Ok(()))
        ) && abort_watch.borrow().is_some()
        {
            Self::abort_error(abort_watch)
        } else {
            local_error
        }
    }
    async fn pace(&mut self, bytes: usize) -> Result<()> {
        let Some(rate) = self.rate else { return Ok(()) };
        self.sent = self.sent.saturating_add(bytes as u64);
        if let Some(delay) = Self::delay_for(rate, self.sent, self.started.elapsed()) {
            let held = Instant::now();
            if let Some(abort_watch) = self.abort_watch.as_deref_mut() {
                if abort_watch.borrow().is_some() {
                    return Err(Self::abort_error(abort_watch));
                }
                tokio::select! {
                    biased;
                    _ = abort_watch.changed() => return Err(Self::abort_error(abort_watch)),
                    _ = tokio::time::sleep(delay) => {}
                }
            } else {
                tokio::time::sleep(delay).await;
            }
            self.clock.rate(held.elapsed());
        }
        Ok(())
    }
}

#[async_trait]
impl ChunkSink for PacedSink<'_> {
    async fn send_chunk(&mut self, item_id: u32, offset: u64, data: &[u8]) -> Result<()> {
        self.pace(data.len()).await?;
        let inner = &mut self.inner;
        let waiting = Instant::now();
        let Some(abort_watch) = self.abort_watch.as_deref_mut() else {
            let result = inner.send_chunk(item_id, offset, data).await;
            self.clock.channel(waiting.elapsed());
            return result;
        };
        if abort_watch.borrow().is_some() {
            return Err(Self::abort_error(abort_watch));
        }
        let result = tokio::select! {
            biased;
            _ = abort_watch.changed() => Err(Self::abort_error(abort_watch)),
            result = inner.send_chunk(item_id, offset, data) => result,
        };
        self.clock.channel(waiting.elapsed());
        match result {
            Ok(()) => Ok(()),
            Err(error) => Err(Self::prefer_destination_abort(error, abort_watch).await),
        }
    }
    async fn finish_item(&mut self, item_id: u32, total: u64, blake3: &str) -> Result<()> {
        if self.completed_items.contains_key(&item_id) {
            return Err(BackupError::phase(
                Phase::Verify,
                format!("source emitted duplicate ItemEnd for item={item_id}"),
            ));
        }
        let inner = &mut self.inner;
        let waiting = Instant::now();
        if let Some(abort_watch) = self.abort_watch.as_deref_mut() {
            if abort_watch.borrow().is_some() {
                return Err(Self::abort_error(abort_watch));
            }
            let result = tokio::select! {
                biased;
                _ = abort_watch.changed() => Err(Self::abort_error(abort_watch)),
                result = inner.finish_item(item_id, total, blake3) => result,
            };
            if let Err(error) = result {
                return Err(Self::prefer_destination_abort(error, abort_watch).await);
            }
        } else {
            inner.finish_item(item_id, total, blake3).await?;
        }
        self.clock.channel(waiting.elapsed());
        self.completed_items.insert(item_id, blake3.to_string());
        Ok(())
    }
    fn best_effort(&self) -> bool {
        self.best_effort
    }
    async fn skip_item(&mut self, item_id: u32, reason: &str) -> Result<()> {
        // Only a hot backup, or a run whose destination restores best effort,
        // gives up an item; anywhere else the module's reason is a failure of
        // the run, as it always was.
        if !self.hot && !self.best_effort {
            return Err(BackupError::phase(Phase::Transfer, reason.to_string()));
        }
        if self.completed_items.contains_key(&item_id) {
            return Err(BackupError::phase(
                Phase::Verify,
                format!("source skipped item={item_id} after finishing it"),
            ));
        }
        let inner = &mut self.inner;
        let waiting = Instant::now();
        if let Some(abort_watch) = self.abort_watch.as_deref_mut() {
            if abort_watch.borrow().is_some() {
                return Err(Self::abort_error(abort_watch));
            }
            let result = tokio::select! {
                biased;
                _ = abort_watch.changed() => Err(Self::abort_error(abort_watch)),
                result = inner.skip_item(item_id, reason) => result,
            };
            if let Err(error) = result {
                return Err(Self::prefer_destination_abort(error, abort_watch).await);
            }
        } else {
            inner.skip_item(item_id, reason).await?;
        }
        self.clock.channel(waiting.elapsed());
        self.skipped_items += 1;
        let kind = if self.hot {
            "hot backup"
        } else {
            "best-effort restore (--dangerous-skip-verify)"
        };
        if self.skipped_items <= SKIPS_NAMED {
            warn!("{kind}: skipped, not in the copy: {reason}");
        } else {
            tracing::debug!("{kind}: skipped, not in the copy: {reason}");
            if self.skipped_items == SKIPS_NAMED + 1 {
                warn!(
                    "{kind}: more than {SKIPS_NAMED} items skipped; the rest are counted, and \
                     named at debug level"
                );
            }
        }
        Ok(())
    }
    async fn finish(&mut self) -> Result<()> {
        let inner = &mut self.inner;
        let waiting = Instant::now();
        let Some(abort_watch) = self.abort_watch.as_deref_mut() else {
            let result = inner.finish().await;
            self.clock.channel(waiting.elapsed());
            return result;
        };
        if abort_watch.borrow().is_some() {
            return Err(Self::abort_error(abort_watch));
        }
        let result = tokio::select! {
            biased;
            _ = abort_watch.changed() => Err(Self::abort_error(abort_watch)),
            result = inner.finish() => result,
        };
        self.clock.channel(waiting.elapsed());
        match result {
            Ok(()) => Ok(()),
            Err(error) => Err(Self::prefer_destination_abort(error, abort_watch).await),
        }
    }
}

/// Run the DESTINATION side: receive plan → validate → (async-accept) confirm →
/// apply streamed payload.
///
/// `accept` is the async-accept policy: given the plan it returns whether to
/// proceed (interactive `yes`, or auto-accept). It is only consulted when
/// preflight passes.
pub async fn run_destination(
    dest: &dyn Destination,
    channel: &dyn DataChannel,
    progress: &Progress,
    accept: &mut (dyn FnMut(&BackupPlan) -> bool + Send),
) -> Result<BackupPlan> {
    run_destination_with_accept(dest, channel, progress, &mut |plan| {
        std::future::ready(accept(plan))
    })
    .await
}

/// Async form of [`run_destination`]. Interactive callers must use this so
/// stdin reads can run in Tokio's blocking pool rather than stall I/O workers.
///
/// `accept` sees the plan only, so it cannot approve an overwrite: a
/// destination whose [`Destination::overwrite_target`] is `Some` is refused
/// here. A caller that shows the operator what will be overwritten uses
/// [`run_destination_reviewed`].
pub async fn run_destination_with_accept<F, Fut>(
    dest: &dyn Destination,
    channel: &dyn DataChannel,
    progress: &Progress,
    accept: &mut F,
) -> Result<BackupPlan>
where
    F: FnMut(&BackupPlan) -> Fut + Send,
    Fut: std::future::Future<Output = bool> + Send,
{
    run_destination_reviewed(dest, channel, progress, &mut |review: &PlanReview<'_>| {
        let decision = match review.overwrite {
            None => Some(accept(review.plan)),
            Some(target) => {
                warn!(
                    destination = %target.confirm,
                    "refusing an overwrite nobody confirmed: this caller cannot show the \
                     operator what will be overwritten"
                );
                None
            }
        };
        async move {
            match decision {
                Some(accepted) => accepted.await,
                None => false,
            }
        }
    })
    .await
}

/// What the destination's operator decides on, once the preflight passed.
pub struct PlanReview<'a> {
    /// The plan the source sent.
    pub plan: &'a BackupPlan,
    /// The destination's preflight of that plan — passed, and including what
    /// it found already there.
    pub preflight: &'a Preflight,
    /// What this run will overwrite, when the destination was opened with
    /// overwrite permission ([`Destination::overwrite_target`]). A review that
    /// approves the plan while this is `Some` approves the overwrite too, so
    /// it must have been shown to (and confirmed by) the operator.
    pub overwrite: Option<&'a OverwriteTarget>,
}

/// Run the DESTINATION side with a review that sees the whole decision: the
/// plan, the passing preflight and the overwrite target (see [`PlanReview`]).
/// `review` is only consulted when the preflight passes; `true` applies the
/// plan.
pub async fn run_destination_reviewed<F, Fut>(
    dest: &dyn Destination,
    channel: &dyn DataChannel,
    progress: &Progress,
    review: &mut F,
) -> Result<BackupPlan>
where
    F: FnMut(&PlanReview<'_>) -> Fut + Send,
    Fut: std::future::Future<Output = bool> + Send,
{
    // Everything that can fail *after* the payload is on disk has to leave the
    // destination without an uncertified copy of the source, so the run is
    // wrapped here rather than at each of its return sites.
    let applied = ApplyState::default();
    let mut run = Box::pin(progress::scope(
        progress.clone(),
        run_destination_applied(dest, channel, progress, review, &applied),
    ));
    let outcome = tokio::select! {
        biased;
        outcome = &mut run => outcome,
        signal = interrupt::wait() => {
            if applied.applying() {
                // Mid-apply: the chunk stream now fails, so the module unwinds
                // through its own error path and removes what it created.
                (&mut run).await
            } else {
                Err(interrupt::error(signal))
            }
        }
    };
    drop(run);
    let best_effort = dest.best_effort();
    // A best-effort restore (`--dangerous-skip-verify`) removes nothing it
    // wrote, whatever stopped it: what is there stays, and the report says
    // what failed.
    if outcome.is_err() && applied.applied() && best_effort.is_none() {
        dest.abandon().await;
    }
    if let Some(failures) = &best_effort {
        if applied.started() || failures.total() > 0 {
            if let Err(error) = &outcome {
                error!(
                    %error,
                    "best-effort restore (--dangerous-skip-verify) STOPPED: it cannot go on past \
                     this; everything it wrote so far is kept, nothing was removed"
                );
            }
            failures.log_report(outcome.is_ok());
        }
    }
    outcome
}

/// Where a destination run stands relative to its payload.
#[derive(Default)]
struct ApplyState {
    /// Some payload was applied: a segment of a segmented run, or the plan.
    applied: AtomicBool,
    /// A `stream_in` started and has not yet returned successfully.
    running: AtomicBool,
    in_flight: std::sync::OnceLock<interrupt::RestoreInFlight>,
}

impl ApplyState {
    /// `keeping`: a best-effort restore, which an interrupt leaves in place.
    fn begin(&self, keeping: bool) {
        let _ = self.in_flight.get_or_init(|| {
            if keeping {
                interrupt::RestoreInFlight::keeping()
            } else {
                interrupt::RestoreInFlight::begin()
            }
        });
        self.running.store(true, Ordering::Relaxed);
    }
    fn mark_applied(&self) {
        self.running.store(false, Ordering::Relaxed);
        self.applied.store(true, Ordering::Relaxed);
    }
    fn applied(&self) -> bool {
        self.applied.load(Ordering::Relaxed)
    }
    /// A `stream_in` started: something may have been written.
    fn started(&self) -> bool {
        self.in_flight.get().is_some()
    }
    /// `stream_in` is running: started, not yet returned successfully.
    fn applying(&self) -> bool {
        self.running.load(Ordering::Relaxed)
    }
}

/// Fails the chunk stream once the operator interrupts, so a restore unwinds
/// through the module's error path instead of being dropped mid-write.
struct Interruptible<'a>(&'a mut dyn ChunkSource);

#[async_trait]
impl ChunkSource for Interruptible<'_> {
    async fn next(&mut self) -> Result<ChunkEvent> {
        tokio::select! {
            biased;
            signal = interrupt::wait() => Err(interrupt::error(signal)),
            event = self.0.next() => event,
        }
    }
}

/// Run `stream_in` under the interrupt: an interrupt that lands after the last
/// chunk was read still fails the apply, so the copy is undone, not certified.
async fn apply_interruptibly(
    dest: &dyn Destination,
    plan: &BackupPlan,
    src: &mut dyn ChunkSource,
    applied: &ApplyState,
) -> Result<()> {
    applied.begin(dest.best_effort().is_some());
    let mut clocked = Clocked {
        inner: src,
        clock: crate::timing::DestinationClock::start(),
    };
    let result = dest.stream_in(plan, &mut Interruptible(&mut clocked)).await;
    if result.is_ok() {
        applied.mark_applied();
        clocked
            .clock
            .split()
            .log(plan.segment.as_ref().map(PlanSegment::position));
    }
    result.and_then(|()| interrupt::check())
}

/// Measures how long the module's `stream_in` waits for each chunk, so the
/// destination can say whether the source and the network or its own writes
/// set the pace (`timing.rs`).
struct Clocked<'a> {
    inner: &'a mut dyn ChunkSource,
    clock: crate::timing::DestinationClock,
}

#[async_trait]
impl ChunkSource for Clocked<'_> {
    async fn next(&mut self) -> Result<ChunkEvent> {
        let from = Instant::now();
        let event = self.inner.next().await;
        let ended = matches!(event, Ok(ChunkEvent::End) | Err(_));
        self.clock.waited(from, Instant::now(), ended);
        event
    }
}

async fn run_destination_applied<F, Fut>(
    dest: &dyn Destination,
    channel: &dyn DataChannel,
    progress: &Progress,
    review: &mut F,
    applied: &ApplyState,
) -> Result<BackupPlan>
where
    F: FnMut(&PlanReview<'_>) -> Fut + Send,
    Fut: std::future::Future<Output = bool> + Send,
{
    let mut previous: Option<Continuation> = None;
    let mut reports: Vec<VerificationReport> = Vec::new();
    loop {
        let (plan, report) =
            destination_plan(dest, channel, progress, review, applied, previous.as_ref()).await?;
        let Some(segment) = plan.segment.clone() else {
            progress.complete();
            log_restore_completed(&plan, &report, channel.carriers(), None);
            return Ok(plan);
        };
        reports.push(report);
        if segment.is_last() {
            progress.set_segment(None);
            progress.complete();
            let run = crate::verification::run_report(&reports);
            log_restore_completed(&plan, &run, channel.carriers(), Some(segment.count));
            return Ok(plan);
        }
        let report = reports.last();
        if report.is_some_and(|report| report.unverified) {
            warn!(
                items = report.map_or(0, |report| report.items_verified),
                bytes = report.map_or(0, |report| report.bytes_verified),
                failures = report.map_or(0, |report| report.failures),
                "segment {} restored best effort (--dangerous-skip-verify), NOT verified; waiting \
                 for the next one",
                segment.position()
            );
        } else {
            info!(
                items = report.map_or(0, |report| report.items_verified),
                bytes = report.map_or(0, |report| report.bytes_verified),
                "segment {} restored and verified; waiting for the next one",
                segment.position()
            );
        }
        previous = Some(Continuation {
            segment,
            module: plan.module.clone(),
            mode: plan.mode.clone(),
        });
    }
}

/// What the next plan of a segmented run must continue.
struct Continuation {
    segment: PlanSegment,
    module: String,
    mode: BackupMode,
}

/// Why `plan` cannot be the next plan this destination restores, if it
/// cannot: a segment must follow the one before it, of the same run, and only
/// a destination that restores segmented runs takes one.
fn segment_refusal(
    previous: Option<&Continuation>,
    plan: &BackupPlan,
    dest: &dyn Destination,
) -> Option<String> {
    match (previous, &plan.segment) {
        (None, None) => None,
        (None, Some(segment)) if segment.index != 0 => Some(format!(
            "segment {} arrived without the segments before it",
            segment.position()
        )),
        (None, Some(_)) if !dest.accepts_segments() => Some(format!(
            "the source cut its run into segments, which the {} destination does not restore",
            crate::plan::printable(&plan.module)
        )),
        (None, Some(_)) => None,
        (Some(previous), Some(segment))
            if previous.segment.is_followed_by(segment)
                && previous.module == plan.module
                && previous.mode == plan.mode =>
        {
            None
        }
        (Some(previous), _) => Some(format!(
            "expected segment {} of run {} after segment {}, got {}",
            previous.segment.next_position(),
            previous.segment.run_id,
            previous.segment.position(),
            match &plan.segment {
                Some(segment) => format!(
                    "segment {} of run {}",
                    segment.position(),
                    crate::plan::printable(&segment.run_id)
                ),
                None => "a plan that is not a segment".to_string(),
            }
        )),
    }
}

/// Receive, check, apply and verify one plan — the run's only plan, or one
/// segment of a segmented run — and return its verification report.
async fn destination_plan<F, Fut>(
    dest: &dyn Destination,
    channel: &dyn DataChannel,
    progress: &Progress,
    review: &mut F,
    applied: &ApplyState,
    previous: Option<&Continuation>,
) -> Result<(BackupPlan, VerificationReport)>
where
    F: FnMut(&PlanReview<'_>) -> Fut + Send,
    Fut: std::future::Future<Output = bool> + Send,
{
    // A best-effort restore's failures so far: this plan's report carries the
    // ones recorded from here on.
    let best_effort = dest.best_effort();
    let mark = best_effort.as_ref().map_or(0, Failures::total);
    // 1. Consumer opens the substream and receives the plan.
    progress.set_detail("opening the plan stream to the source");
    let stream = channel.open_stream().await?;
    let mut stream = stream;
    let received = match previous {
        None => {
            progress.set_detail(
                "plan stream open; waiting for the source's plan (the source sends it after its \
                 audit and analysis)",
            );
            info!("plan stream open; waiting for the source's plan");
            // A source cutting its run into segments keeps this wait alive
            // with progress lines; any other sends the plan first.
            let view = progress.clone();
            channel::recv_segment_plan(&mut stream, plan_exchange_timeout(), &mut |line| {
                view.set_detail(&format!(
                    "plan stream open; waiting for the source's plan; source: {line}"
                ));
            })
            .await
        }
        Some(previous) => {
            let next = previous.segment.next_position();
            progress.set_segment(Some((
                previous.segment.index.saturating_add(1),
                previous.segment.count,
            )));
            progress.begin_work(
                Stage::Handshake,
                &if previous.segment.is_progressive() {
                    format!(
                        "waiting for segment {next}: the source cuts it from its listing, \
                         audits and analyzes it"
                    )
                } else {
                    format!("waiting for segment {next}: the source audits and analyzes it")
                },
                0,
                0,
            );
            info!("plan stream open; waiting for segment {next}");
            let view = progress.clone();
            channel::recv_segment_plan(&mut stream, plan_exchange_timeout(), &mut |line| {
                view.set_detail(&format!("waiting for segment {next}; source: {line}"));
            })
            .await
        }
    };
    // An unreadable/unsupported plan is refused on the wire too, so the source
    // fails fast with the reason instead of blocking on a PlanAck that never comes.
    // Like every other refusal, it waits for the source to take it before
    // the stream closes: returning at once let the process exit before the
    // frame left, and the source saw the stream end with no reason.
    let received = match received {
        Ok(received) => received,
        Err(e) => {
            let _ =
                channel::send_ack(&mut stream, false, &e.to_string(), 1, false, false, false).await;
            let _ = tokio::time::timeout(
                ABORT_ACK_TIMEOUT,
                wire::recv_frame::<_, ControlFrame>(&mut stream),
            )
            .await;
            let _ = stream.shutdown().await;
            return Err(e);
        }
    };
    let refusal = segment_refusal(previous, &received.plan, dest).or_else(|| {
        (best_effort.is_some() && !received.best_effort_restore).then(|| {
            "this destination restores best effort (--dangerous-skip-verify), which the source \
             does not support: it is older than 1.9.0 and would report the copy as verified. \
             Upgrade the source, or restore without --dangerous-skip-verify"
                .to_string()
        })
    });
    if let Some(reason) = refusal {
        let _ = channel::send_ack(&mut stream, false, &reason, 1, false, false, false).await;
        let _ = tokio::time::timeout(
            ABORT_ACK_TIMEOUT,
            wire::recv_frame::<_, ControlFrame>(&mut stream),
        )
        .await;
        let _ = stream.shutdown().await;
        return Err(BackupError::PlanRejected(reason));
    }
    let channel::ReceivedPlan {
        plan,
        carriers: source_requested_carriers,
        separate_data_streams,
        peer_progress,
        decision_progress,
        best_effort_restore: _,
    } = received;
    // The control stream carries progress only when it carries no payload.
    let peer_progress = peer_progress && separate_data_streams;
    match &plan.segment {
        Some(segment) if segment.is_progressive() && !segment.last => {
            progress.set_segment(Some((segment.index, 0)));
            progress.open_totals(plan.items.len(), plan.estimated_bytes);
        }
        Some(segment) => {
            progress.set_segment(Some((segment.index, segment.count)));
            progress.set_totals(
                usize::try_from(segment.run_items).unwrap_or(usize::MAX),
                segment.run_bytes,
            );
        }
        None => progress.set_totals(plan.items.len(), plan.estimated_bytes),
    }
    info!(module = %plan.module, "destination received plan");
    info!("\n{}", plan.render_summary());

    // 2. Preflight (disk space, accessibility, version compat, privileges).
    progress.set_stage(Stage::Preflight);
    // A preflight that cannot run at all (the backend is unreachable, the plan
    // payload does not decode) is a refusal like any failed check: without a
    // PlanAck the source only saw the stream close and reported a transport
    // failure with no reason.
    let validated = match dest.validate(&plan).await {
        Ok(preflight) => preflight,
        Err(error) => {
            let reason = format!("destination preflight failed: {error}");
            let _ = channel::send_ack(&mut stream, false, &reason, 1, false, false, false).await;
            let _ = tokio::time::timeout(
                ABORT_ACK_TIMEOUT,
                wire::recv_frame::<_, ControlFrame>(&mut stream),
            )
            .await;
            let _ = stream.shutdown().await;
            return Err(error);
        }
    };
    let preflight = hot_backup_consent(validated, &plan, dest);
    // A best-effort restore goes past every failed check that does not guard
    // what the destination already holds, and records it.
    let overridden = best_effort.as_ref().and_then(|_| {
        (!preflight.ok)
            .then(|| preflight.overridable_failures())
            .flatten()
    });
    for c in &preflight.checks {
        if c.passed {
            info!(check = %c.name, "{}", c.detail);
        } else if overridden.is_some() {
            warn!(
                check = %c.name,
                "FAILED: {} (going on: --dangerous-skip-verify)",
                c.detail
            );
        } else {
            warn!(check = %c.name, "FAILED: {}", c.detail);
        }
    }
    if let (Some(failures), Some(failed)) = (&best_effort, &overridden) {
        for check in failed {
            failures.record(format!("preflight check {}", check.name), &check.detail);
        }
    }
    let preflight_ok = preflight.ok || overridden.is_some();
    if best_effort.is_some() && preflight_ok && previous.is_none() {
        warn!(
            "DANGEROUS: --dangerous-skip-verify: this restore is best effort. Each failure is \
             recorded and gone past, nothing it writes is removed, nothing is read back, and \
             the copy will be reported NOT VERIFIED; the source stays read only"
        );
    }

    // 3. Decide: preflight must pass AND the review must approve — the
    // overwrite included, when the destination was opened with one.
    let overwrite = dest.overwrite_target();
    let approved = if preflight_ok && previous.is_none() {
        progress.begin_work(
            Stage::Confirming,
            if overwrite.is_some() {
                "waiting for the operator to type the destination's name at the prompt \
                 (--confirm-overwrite confirms it ahead of time)"
            } else {
                "waiting for the operator's yes/no at the prompt (--yes accepts ahead of time)"
            },
            0,
            0,
        );
        let decision = review(&PlanReview {
            plan: &plan,
            preflight: &preflight,
            overwrite: overwrite.as_ref(),
        });
        let (decided, returned) =
            decide_while_the_source_waits(stream, decision, progress, decision_progress).await;
        stream = returned;
        decided?
    } else {
        // A later segment of a run the operator approved — overwrite included —
        // is part of that decision: it is checked by its own preflight, not
        // asked about again.
        preflight_ok
    };
    // The failed checks themselves, on both peers: the WARN lines above are on
    // the destination only, and the source learns the reason from this ack.
    let failed_checks = failed_check_summary(&preflight);
    let reason = if !preflight_ok {
        format!("destination preflight failed: {failed_checks}")
    } else if !approved && overwrite.is_some() {
        "rejected by operator: the overwrite was not confirmed".to_string()
    } else if !approved {
        "rejected by operator".to_string()
    } else {
        "accepted".to_string()
    };
    let agreed_carriers = (source_requested_carriers as usize)
        .min(channel.carriers())
        .min(dest.max_carriers())
        .max(1);
    channel::send_ack(
        &mut stream,
        approved,
        &reason,
        agreed_carriers,
        separate_data_streams,
        peer_progress,
        approved && best_effort.is_some(),
    )
    .await?;
    if approved {
        progress.set_stage(Stage::Transferring);
    }
    if !approved {
        // That frame is the only way the source learns *why* it is stopping:
        // with it, the source reports a plan rejection (exit 4); without it,
        // an EOF, which is a transport failure (exit 7). Sending it is not
        // enough — returning here ends the process while the frame may still
        // be buffered in the relay, so the source intermittently saw EOF
        // instead. Wait, bounded, for the peer to consume it and close, the
        // same way an apply-time `Abort` waits for its ack.
        let _ = tokio::time::timeout(
            ABORT_ACK_TIMEOUT,
            wire::recv_frame::<_, ControlFrame>(&mut stream),
        )
        .await;
        let _ = stream.shutdown().await;
        return Err(if !preflight_ok {
            BackupError::Preflight(failed_checks)
        } else {
            BackupError::PlanRejected(reason)
        });
    }

    // The same observable on the destination side (see the source path).
    info!(
        carriers = agreed_carriers,
        separate_data_streams, "negotiated data plane"
    );

    if separate_data_streams || agreed_carriers > 1 {
        return destination_stream_multi(
            dest,
            channel,
            progress,
            plan,
            Negotiated {
                control: stream,
                carriers: agreed_carriers,
                peer_progress,
                best_effort: best_effort.is_some(),
            },
            applied,
            mark,
        )
        .await;
    }

    // 4. Apply the streamed payload (no temp files).
    let bytes_before = progress.bytes();
    let mut src = StreamChunkSource::new_counted(stream, progress.clone())
        .allowing_skips(plan.mode == BackupMode::HotSnapshot || best_effort.is_some())
        .tolerating(best_effort.clone());
    let apply_result = apply_interruptibly(dest, &plan, &mut src, applied).await;
    let received_items = src.completed_item_ids();
    let received_item_digests = src.completed_item_digests();
    let received_digest = src.completion_digest();
    let skipped = src.skipped_items();
    let discarded_bytes = src.discarded_bytes();
    let mut stream = src.into_inner();
    if let Err(error) = apply_result {
        // Same substream is parsing data frames at this point; a data-plane
        // abort preserves the reason for a source that is between item writes.
        let _ = wire::send_frame(
            &mut stream,
            &wire::DataFrame::Abort {
                reason: error.to_string(),
            },
        )
        .await;
        let _ = stream.shutdown().await;
        return Err(error);
    }

    check_item_completion(&plan, &received_items, &skipped, best_effort.as_ref())?;

    // 5. Completion frame.
    match wire::recv_frame::<_, ControlFrame>(&mut stream).await? {
        Some(ControlFrame::Done {
            total_bytes,
            blake3,
        }) => {
            let received_bytes = progress.bytes().saturating_sub(bytes_before);
            check_done(
                total_bytes,
                &blake3,
                received_bytes,
                &received_digest,
                best_effort.as_ref(),
            )?;
            let evidence = RestoreEvidence {
                total_bytes: total_bytes.saturating_sub(discarded_bytes),
                payload_blake3: blake3,
                item_blake3: received_item_digests,
                skipped,
            };
            let verdict = match &best_effort {
                Some(failures) => {
                    Ok(finish_best_effort(dest, &plan, &evidence, failures, mark).await)
                }
                None => verify_destination(dest, &plan, &evidence).await,
            };
            let report = match verdict {
                Ok(report) => report,
                Err(error) => {
                    let _ = wire::send_frame(
                        &mut stream,
                        &ControlFrame::Abort {
                            reason: error.to_string(),
                        },
                    )
                    .await;
                    let _ = stream.shutdown().await;
                    return Err(error);
                }
            };
            send_completion_ack(&mut stream, report.clone()).await?;
            Ok((plan, report))
        }
        Some(ControlFrame::Abort { reason }) => Err(BackupError::phase(
            Phase::Apply,
            format!("source aborted: {reason}"),
        )),
        other => Err(BackupError::phase(
            Phase::Verify,
            format!("expected Done, got {other:?}"),
        )),
    }
}

/// Fold the destination's consent to a hot-backup plan into its preflight.
///
/// A [`BackupMode::HotSnapshot`] plan comes from a source that stayed online
/// and was not audited for immutability: the copy will match the snapshot the
/// source read, not the source as it is by the time the restore ends. The
/// source operator accepted that with `--hot-backup`; the destination's
/// operator has to accept it too, or the plan fails preflight (exit 3) before a
/// byte is applied.
fn hot_backup_consent(
    preflight: Preflight,
    plan: &BackupPlan,
    dest: &dyn Destination,
) -> Preflight {
    if plan.mode != BackupMode::HotSnapshot {
        return preflight;
    }
    if dest.accepts_hot_backup() {
        preflight.check(
            "hot backup",
            true,
            format!(
                "hot backup accepted: the copy will match what the online source held when \
                 it was read (from {}), not the source as it is afterwards",
                plan.created_at
            ),
        )
    } else if dest.best_effort().is_some() {
        preflight.check(
            "hot backup",
            true,
            format!(
                "hot backup accepted by --dangerous-skip-verify: the copy will be of what the \
                 online source held when it was read (from {}), restored best effort",
                plan.created_at
            ),
        )
    } else {
        preflight.check(
            "hot backup",
            false,
            "the source ran as a hot backup (online, not audited for immutability); \
             pass --hot-backup to the destination to accept a copy of an online source",
        )
    }
}

fn verification_completion(report: &VerificationReport) -> &'static str {
    if report.deviations.is_empty() && report.items_skipped == 0 {
        "completed"
    } else {
        "completed with warnings"
    }
}

/// The operator-facing `RESTORE VERIFIED` headline for `plan`.
fn restore_verified_headline(plan: &BackupPlan) -> &'static str {
    if plan.mode == BackupMode::HotSnapshot {
        "RESTORE VERIFIED (hot backup): persisted destination matches what the online source sent"
    } else {
        "RESTORE VERIFIED: persisted destination matches source"
    }
}

/// The destination's closing record: `RESTORE VERIFIED`, or — a best-effort
/// restore — `RESTORE COMPLETED — NOT VERIFIED`, followed by what the module
/// proved or counted beyond bytes.
fn log_restore_completed(
    plan: &BackupPlan,
    report: &VerificationReport,
    carriers: usize,
    segments: Option<u32>,
) {
    if report.unverified {
        warn!(
            items = report.items_verified,
            bytes = report.bytes_verified,
            skipped = report.items_skipped,
            failures = report.failures,
            detail = %report.detail,
            carriers,
            segments,
            "{}",
            if plan.mode == BackupMode::HotSnapshot {
                "RESTORE COMPLETED — NOT VERIFIED (hot backup, --dangerous-skip-verify): \
                 restored best effort, nothing was read back"
            } else {
                "RESTORE COMPLETED — NOT VERIFIED (--dangerous-skip-verify): restored best \
                 effort, nothing was read back"
            }
        );
        for line in report.extra_lines() {
            warn!("{line}");
        }
        return;
    }
    info!(
        items = report.items_verified,
        bytes = report.bytes_verified,
        blake3 = %report.payload_blake3,
        detail = %report.detail,
        completion = verification_completion(report),
        carriers,
        segments,
        "{}",
        restore_verified_headline(plan)
    );
    log_verification_extras(report);
}

/// Print what the module proved beyond bytes, one line each, under the
/// `RESTORE VERIFIED` record it belongs to (I-OBSERV). The record itself is
/// untouched, and a module that counts none of these prints nothing new.
fn log_verification_extras(report: &VerificationReport) {
    for line in report.extra_lines() {
        info!("{line}");
    }
}

/// Destination payload path for the negotiated separate-data layout. Reader
/// tasks merge one or more independent item-pinned streams back into the
/// module's single `ChunkSource` interface.
async fn destination_stream_multi(
    dest: &dyn Destination,
    channel: &dyn DataChannel,
    progress: &Progress,
    plan: BackupPlan,
    negotiated: Negotiated,
    applied: &ApplyState,
    mark: u64,
) -> Result<(BackupPlan, VerificationReport)> {
    let Negotiated {
        control,
        carriers,
        peer_progress,
        best_effort: _,
    } = negotiated;
    let best_effort = dest.best_effort();
    let mut streams = Vec::with_capacity(carriers);
    for index in 0..carriers {
        streams.push(
            exchange_timeout(
                &format!("source accepting data carrier {index}"),
                channel.open_stream(),
            )
            .await?,
        );
    }
    // `open_stream` and `accept_stream` are independently scheduled through
    // the relay.  Bind their logical indexes from the explicit hello, never
    // from arrival order.
    let mut by_carrier: Vec<Option<Box<dyn crate::channel::DuplexStream>>> =
        (0..carriers).map(|_| None).collect();
    for mut stream in streams {
        let hello = wire::recv_frame::<_, wire::DataFrame>(&mut stream).await?;
        let Some(wire::DataFrame::CarrierHello { carrier }) = hello else {
            return Err(BackupError::phase(
                Phase::Connect,
                "data carrier missing CarrierHello",
            ));
        };
        let carrier = carrier as usize;
        if carrier >= carriers || by_carrier[carrier].is_some() {
            return Err(BackupError::phase(
                Phase::Connect,
                format!("invalid or duplicate data carrier index={carrier}"),
            ));
        }
        by_carrier[carrier] = Some(stream);
    }
    let streams: Vec<_> = by_carrier
        .into_iter()
        .enumerate()
        .map(|(carrier, stream)| {
            stream.ok_or_else(|| {
                BackupError::phase(
                    Phase::Connect,
                    format!("missing data carrier index={carrier}"),
                )
            })
        })
        .collect::<Result<_>>()?;
    let expected_item_ids = plan
        .items
        .iter()
        .filter(|item| item.expects_data())
        .map(|item| item.id)
        .collect();
    let mut src =
        MultiStreamChunkSource::new_ordered(streams, expected_item_ids, progress.clone())?
            .allowing_skips(plan.mode == BackupMode::HotSnapshot || best_effort.is_some())
            .tolerating(best_effort.clone());
    // From here to the verdict the source only waits; it is told what this
    // side is doing on the (payload-free) control stream. The forwarder owns
    // the write half and hands it back before any other frame is written.
    let (control_read, control_write) = tokio::io::split(control);
    let forwarder = PeerProgressForwarder::start(control_write, progress.clone(), peer_progress);
    let (verdict, mut control) = destination_multi_until_verdict(
        dest,
        &plan,
        &mut src,
        control_read,
        forwarder,
        progress,
        Applying {
            state: applied,
            best_effort: best_effort.as_ref(),
            mark,
        },
    )
    .await?;
    let report = match verdict {
        Ok(report) => report,
        Err(VerdictError::Apply(error)) => {
            let sent = wire::send_frame(
                &mut control,
                &ControlFrame::Abort {
                    reason: error.to_string(),
                },
            )
            .await
            .is_ok();
            if sent {
                // Keep the multiplexed connection alive until the source confirms
                // receipt. Older peers simply hit this short best-effort timeout.
                let _ = tokio::time::timeout(
                    ABORT_ACK_TIMEOUT,
                    wire::recv_frame::<_, ControlFrame>(&mut control),
                )
                .await;
            }
            let _ = control.shutdown().await;
            return Err(error);
        }
        Err(VerdictError::Verify(error)) => {
            let _ = wire::send_frame(
                &mut control,
                &ControlFrame::Abort {
                    reason: error.to_string(),
                },
            )
            .await;
            let _ = control.shutdown().await;
            return Err(error);
        }
        Err(VerdictError::Plain(error)) => return Err(error),
    };
    send_completion_ack(&mut control, report.clone()).await?;
    Ok((plan, report))
}

/// Every data-bearing item of `plan` arrived exactly once: delivered, or —
/// a hot backup only, which the transport enforces — skipped by the source.
fn check_item_completion(
    plan: &BackupPlan,
    received: &BTreeSet<u32>,
    skipped: &BTreeMap<u32, String>,
    best_effort: Option<&Failures>,
) -> Result<()> {
    let expected_items: BTreeSet<u32> = plan
        .items
        .iter()
        .filter(|item| item.expects_data())
        .map(|item| item.id)
        .collect();
    let accounted: BTreeSet<u32> = received.iter().chain(skipped.keys()).copied().collect();
    if accounted.len() != received.len() + skipped.len() || accounted != expected_items {
        let missing: Vec<_> = expected_items.difference(&accounted).copied().collect();
        let unexpected: Vec<_> = accounted.difference(&expected_items).copied().collect();
        let error = BackupError::phase(
            Phase::Verify,
            format!("item completion mismatch; missing={missing:?} unexpected={unexpected:?}"),
        );
        match best_effort {
            Some(failures) => failures.record_error("the items the source sent", &error),
            None => return Err(error),
        }
    }
    if let Some(failures) = best_effort {
        // Not in the copy: the report says which, and why.
        for (item_id, reason) in skipped {
            let name = plan
                .items
                .iter()
                .find(|item| item.id == *item_id)
                .map_or_else(String::new, |item| format!(" ({})", item.name));
            failures.record(
                format!("item={item_id}{name}"),
                format!("given up by the source, not in the copy: {reason}"),
            );
        }
    }
    if !skipped.is_empty() && best_effort.is_some() {
        warn!(
            skipped = skipped.len(),
            "best-effort restore: {} item(s) were skipped by the source (changed, removed or \
             unreadable there) and are not in the copy",
            skipped.len()
        );
    } else if !skipped.is_empty() {
        warn!(
            skipped = skipped.len(),
            "hot backup: {} item(s) were skipped by the source (changed or removed on the online \
             source before they could be read whole) and are not in the copy",
            skipped.len()
        );
    }
    Ok(())
}

/// The source's `Done` against what arrived. A best-effort restore records a
/// mismatch and goes on; any other fails on it.
fn check_done(
    total_bytes: u64,
    blake3: &str,
    received_bytes: u64,
    received_digest: &str,
    best_effort: Option<&Failures>,
) -> Result<()> {
    let mut errors = Vec::new();
    if total_bytes != received_bytes {
        errors.push(BackupError::phase(
            Phase::Verify,
            format!("Done.total_bytes={total_bytes} but received={received_bytes}"),
        ));
    }
    if blake3 != received_digest {
        errors.push(BackupError::phase(
            Phase::Verify,
            "Done.blake3 does not match verified item digests",
        ));
    }
    for error in errors {
        match best_effort {
            Some(failures) => failures.record_error("the payload the source sent", &error),
            None => return Err(error),
        }
    }
    Ok(())
}

/// Where a best-effort restore (`--dangerous-skip-verify`) stands in for the
/// read-back: the module finishes what its `verify` would have finished, and
/// the report says what arrived and what failed — never that it was verified.
async fn finish_best_effort(
    dest: &dyn Destination,
    plan: &BackupPlan,
    evidence: &RestoreEvidence,
    failures: &Failures,
    mark: u64,
) -> VerificationReport {
    warn!(
        items = evidence.item_blake3.len(),
        bytes = evidence.total_bytes,
        "--dangerous-skip-verify: the restored data is NOT read back; the copy is reported as \
         not verified"
    );
    if let Some(progress) = progress::current() {
        progress.set_detail("finishing the best-effort restore (nothing is read back)");
    }
    if let Err(error) = dest.finish_unverified(plan).await {
        failures.record_error("finishing the restore", &error);
    }
    let (count, lines) = failures.since(mark);
    evidence.unverified_report(count, lines)
}

/// What [`destination_multi_verdict`] needs to know about the apply.
struct Applying<'a> {
    state: &'a ApplyState,
    best_effort: Option<&'a Failures>,
    mark: u64,
}

/// `name: detail` for every failed preflight check, `; `-separated.
fn failed_check_summary(preflight: &Preflight) -> String {
    let failed: Vec<String> = preflight
        .checks
        .iter()
        .filter(|check| !check.passed)
        .map(|check| format!("{}: {}", check.name, check.detail))
        .collect();
    if failed.is_empty() {
        "a check failed without a named reason".to_string()
    } else {
        failed.join("; ")
    }
}

/// How the destination's multi-stream run ended before its verdict frame, so
/// the caller — which holds the rejoined control stream — tells the source the
/// right way: an apply failure waits for the source's `AbortAck`; a verify
/// failure — the read-back, or a payload that does not add up to the source's
/// `Done` — sends the reason without waiting; a failure the source already
/// knows (its own abort, a broken control stream) sends nothing.
enum VerdictError {
    Apply(BackupError),
    Verify(BackupError),
    Plain(BackupError),
}

/// Apply, check completion and read back, while the forwarder reports progress
/// to the source. Always stops the forwarder and returns the rejoined control
/// stream, whatever happened; only a forwarder that could not hand the stream
/// back (its task died) leaves nothing to write the verdict to.
async fn destination_multi_until_verdict(
    dest: &dyn Destination,
    plan: &BackupPlan,
    src: &mut MultiStreamChunkSource,
    mut control_read: tokio::io::ReadHalf<Box<dyn crate::channel::DuplexStream>>,
    forwarder: PeerProgressForwarder,
    progress: &Progress,
    applying: Applying<'_>,
) -> Result<(
    std::result::Result<VerificationReport, VerdictError>,
    Box<dyn crate::channel::DuplexStream>,
)> {
    let outcome =
        destination_multi_verdict(dest, plan, src, &mut control_read, progress, applying).await;
    let control_write = forwarder.stop().await?;
    Ok((outcome, control_read.unsplit(control_write)))
}

async fn destination_multi_verdict(
    dest: &dyn Destination,
    plan: &BackupPlan,
    src: &mut MultiStreamChunkSource,
    control_read: &mut tokio::io::ReadHalf<Box<dyn crate::channel::DuplexStream>>,
    progress: &Progress,
    applying: Applying<'_>,
) -> std::result::Result<VerificationReport, VerdictError> {
    let Applying {
        state: applied,
        best_effort,
        mark,
    } = applying;
    let bytes_before = progress.bytes();
    let apply_result = apply_interruptibly(dest, plan, src, applied).await;
    apply_result.map_err(VerdictError::Apply)?;
    let received_items = src.completed_item_ids();
    let received_item_digests = src.completed_item_digests();
    let received_digest = src.completion_digest();
    let skipped = src.skipped_items();
    let discarded_bytes = src.discarded_bytes();
    check_item_completion(plan, &received_items, &skipped, best_effort)
        .map_err(VerdictError::Verify)?;

    let done = wire::recv_frame::<_, ControlFrame>(control_read)
        .await
        .map_err(VerdictError::Plain)?;
    match done {
        Some(ControlFrame::Done {
            total_bytes,
            blake3,
        }) => {
            let received_bytes = progress.bytes().saturating_sub(bytes_before);
            check_done(
                total_bytes,
                &blake3,
                received_bytes,
                &received_digest,
                best_effort,
            )
            .map_err(VerdictError::Verify)?;
            let evidence = RestoreEvidence {
                total_bytes: total_bytes.saturating_sub(discarded_bytes),
                payload_blake3: blake3,
                item_blake3: received_item_digests,
                skipped,
            };
            match best_effort {
                Some(failures) => {
                    Ok(finish_best_effort(dest, plan, &evidence, failures, mark).await)
                }
                None => verify_destination(dest, plan, &evidence)
                    .await
                    .map_err(VerdictError::Verify),
            }
        }
        Some(ControlFrame::Abort { reason }) => Err(VerdictError::Plain(BackupError::phase(
            Phase::Apply,
            format!("source aborted: {reason}"),
        ))),
        other => Err(VerdictError::Plain(BackupError::phase(
            Phase::Verify,
            format!("expected Done, got {other:?}"),
        ))),
    }
}

/// Sends this destination's progress line to the source every
/// [`PEER_PROGRESS_INTERVAL`] while the source waits for the verdict. It owns
/// the control stream's write half, and [`PeerProgressForwarder::stop`] only
/// returns it between two frames — a frame is never cut in half, since the next
/// writer (the verdict) shares the stream. Without the negotiated capability it
/// only holds the half and sends nothing.
/// Wait for the operator's `decision` on the plan with the source watched.
///
/// An operator at a prompt takes as long as they take, and the source waits
/// for the `PlanAck` meanwhile. With `keepalive` (the source takes progress
/// lines before its `PlanAck`), this destination's progress lines keep that
/// wait alive. Either way the control stream is read: the source sends
/// nothing before the `PlanAck`, so anything that arrives — its `Abort`, the
/// stream closing because it gave up or died — ends the decision with the
/// reason instead of leaving the prompt open on a run that is already over.
/// The stream is handed back whole for the `PlanAck`.
async fn decide_while_the_source_waits<Fut>(
    stream: Box<dyn crate::channel::DuplexStream>,
    decision: Fut,
    progress: &Progress,
    keepalive: bool,
) -> (Result<bool>, Box<dyn crate::channel::DuplexStream>)
where
    Fut: std::future::Future<Output = bool> + Send,
{
    let (mut read, write) = tokio::io::split(stream);
    let forwarder = PeerProgressForwarder::start(write, progress.clone(), keepalive);
    // One task per direction: this one reads, the forwarder writes. The read
    // is dropped mid-frame only if the decision lands while a frame the
    // source should never send is arriving; the run then fails on the next
    // read of that stream anyway.
    let decided = tokio::select! {
        biased;
        decided = decision => Ok(decided),
        frame = wire::recv_frame::<_, ControlFrame>(&mut read) => Err(source_left_the_decision(frame)),
    };
    let write = match forwarder.stop().await {
        Ok(write) => write,
        Err(error) => {
            // The write half is lost with the task: the stream cannot carry
            // the PlanAck, so the run ends here with why.
            let (empty, _) = tokio::io::duplex(1);
            let empty: Box<dyn crate::channel::DuplexStream> = Box::new(empty);
            return (Err(error), empty);
        }
    };
    (decided, read.unsplit(write))
}

/// Why the source stopped waiting for the decision, from what it sent.
fn source_left_the_decision(frame: Result<Option<ControlFrame>>) -> BackupError {
    let why = match frame {
        Ok(Some(ControlFrame::Abort { reason })) => format!("it aborted: {reason}"),
        Ok(None) => "it closed the plan stream (a source waits at most \
                     RUST_BACKUP_PLAN_TIMEOUT, 600 s by default, for the decision unless both \
                     peers are 1.3.2 or later)"
            .to_string(),
        Ok(Some(other)) => format!("it sent {other:?} before the decision"),
        Err(error) => format!("the plan stream failed: {error}"),
    };
    BackupError::phase(
        Phase::Connect,
        format!(
            "the source stopped waiting while the plan awaited the operator's decision: {why}; \
             nothing was applied. Answer the prompt sooner, or confirm ahead of time with --yes \
             (and --confirm-overwrite for an overwrite)"
        ),
    )
}

struct PeerProgressForwarder {
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<tokio::io::WriteHalf<Box<dyn crate::channel::DuplexStream>>>,
}

/// How often the destination tells a waiting source what it is doing.
const PEER_PROGRESS_INTERVAL: Duration = Duration::from_secs(2);

impl PeerProgressForwarder {
    fn start(
        mut control_write: tokio::io::WriteHalf<Box<dyn crate::channel::DuplexStream>>,
        progress: Progress,
        enabled: bool,
    ) -> Self {
        let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            if !enabled {
                let _ = stopped.await;
                return control_write;
            }
            let start = Instant::now();
            let mut ticker = crate::progress::Ticker::new(&progress.snapshot(), start);
            let mut poll = tokio::time::interval(Duration::from_millis(250));
            let mut next_send = start + PEER_PROGRESS_INTERVAL;
            loop {
                tokio::select! {
                    _ = &mut stopped => break,
                    _ = poll.tick() => {}
                }
                let now = Instant::now();
                let snapshot = progress.snapshot();
                if now < next_send {
                    ticker.observe(&snapshot, now);
                    continue;
                }
                next_send += PEER_PROGRESS_INTERVAL;
                let frame = ControlFrame::PeerProgress {
                    stage: snapshot.stage.label().to_string(),
                    line: ticker.line(&snapshot, now),
                };
                // Outside the select: a cancelled write would leave half a
                // frame on the stream the verdict is written to next.
                if wire::send_frame(&mut control_write, &frame).await.is_err() {
                    // The verdict write will surface the broken stream.
                    let _ = stopped.await;
                    break;
                }
            }
            control_write
        });
        PeerProgressForwarder {
            stop: Some(stop),
            task,
        }
    }

    async fn stop(mut self) -> Result<tokio::io::WriteHalf<Box<dyn crate::channel::DuplexStream>>> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        (&mut self.task).await.map_err(|error| {
            BackupError::phase(
                Phase::Verify,
                format!("destination progress forwarder failed: {error}"),
            )
        })
    }
}

#[cfg(test)]
mod pacing_tests {
    use super::{
        carrier_index, exchange_timeout_with, send_completion_ack, send_completion_ack_ack,
        validate_completion_ack, PacedSink,
    };
    use crate::channel::ChunkSink;
    use crate::error::{BackupError, Phase, Result};
    use async_trait::async_trait;
    use std::time::Duration;
    use tokio::sync::watch;

    // A carrier index that does not fit the wire must be refused, not wrapped:
    // `index as u16` turned 65536 into carrier 0, which introduces a second
    // stream under the first one's identity.
    #[test]
    fn a_carrier_index_the_wire_cannot_name_is_refused() {
        assert_eq!(carrier_index(0).expect("index 0"), 0);
        assert_eq!(
            carrier_index(u16::MAX as usize).expect("highest nameable index"),
            u16::MAX
        );
        let error = carrier_index(u16::MAX as usize + 1).expect_err("65536 must not wrap to 0");
        assert!(
            matches!(
                &error,
                BackupError::Phase {
                    phase: Phase::Connect,
                    ..
                }
            ),
            "the refusal must be Connect-phase: {error:?}"
        );
        assert!(
            error.to_string().contains("65536"),
            "the error must name the rejected index: {error}"
        );
    }

    #[test]
    fn legacy_completion_without_readback_evidence_fails_closed() {
        let error = validate_completion_ack(Some(crate::wire::ControlFrame::CompleteAck))
            .expect_err("legacy completion must not be accepted as verified");
        assert!(error
            .to_string()
            .contains("did not provide persisted read-back evidence"));
    }

    #[tokio::test]
    async fn source_success_waits_for_destination_final_confirmation() {
        let (mut source, mut destination) = tokio::io::duplex(4096);
        let mut confirmation =
            tokio::spawn(async move { send_completion_ack_ack(&mut source).await });
        let frame = crate::wire::recv_frame::<_, crate::wire::ControlFrame>(&mut destination)
            .await
            .unwrap();
        assert!(matches!(
            frame,
            Some(crate::wire::ControlFrame::CompleteAckAck)
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut confirmation)
                .await
                .is_err(),
            "source must remain pending until destination confirms both proofs"
        );
        crate::wire::send_frame(
            &mut destination,
            &crate::wire::ControlFrame::VerificationComplete,
        )
        .await
        .unwrap();
        assert!(
            crate::wire::recv_frame::<_, crate::wire::ControlFrame>(&mut destination)
                .await
                .unwrap()
                .is_none()
        );
        drop(destination);
        confirmation.await.unwrap().unwrap();
    }

    // The source's close is the last thing its destination waits for, so the
    // source must not exit the moment it queues it: it stays until the
    // destination has read it and closed in turn. Exiting at once let a QUIC
    // FIN — and the CONNECTION_CLOSE behind it — die with the process.
    #[tokio::test]
    async fn the_source_stays_until_the_destination_has_read_its_close() {
        use tokio::io::AsyncWriteExt;
        let (mut source, mut destination) = tokio::io::duplex(4096);
        let mut confirmation =
            tokio::spawn(async move { send_completion_ack_ack(&mut source).await });
        let frame = crate::wire::recv_frame::<_, crate::wire::ControlFrame>(&mut destination)
            .await
            .unwrap();
        assert!(matches!(
            frame,
            Some(crate::wire::ControlFrame::CompleteAckAck)
        ));
        crate::wire::send_frame(
            &mut destination,
            &crate::wire::ControlFrame::VerificationComplete,
        )
        .await
        .unwrap();
        assert!(
            crate::wire::recv_frame::<_, crate::wire::ControlFrame>(&mut destination)
                .await
                .unwrap()
                .is_none(),
            "the source closes its side once it holds the final confirmation"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut confirmation)
                .await
                .is_err(),
            "the source must wait for the destination to close in turn"
        );
        destination.shutdown().await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), confirmation)
            .await
            .expect("the destination's close releases the source at once")
            .unwrap()
            .unwrap();
    }

    /// A stream whose peer vanished without closing: its end reads as the
    /// error a QUIC connection reports when its idle timeout fires.
    struct LostAtEnd(tokio::io::DuplexStream);

    impl tokio::io::AsyncRead for LostAtEnd {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            let before = buf.filled().len();
            match std::pin::Pin::new(&mut self.0).poll_read(cx, buf) {
                std::task::Poll::Ready(Ok(())) if buf.filled().len() == before => {
                    std::task::Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "connection lost: timed out",
                    )))
                }
                other => other,
            }
        }
    }

    impl tokio::io::AsyncWrite for LostAtEnd {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::pin::Pin::new(&mut self.0).poll_write(cx, buf)
        }

        fn poll_flush(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.0).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.0).poll_shutdown(cx)
        }
    }

    // Production, MongoDB 9, 6 GiB over the direct path: the source verified
    // and exited; neither its FIN nor its CONNECTION_CLOSE reached the
    // destination, whose QUIC idle timeout fired 10 s later. The destination
    // already held both proofs, yet it failed with `frame len read: connection
    // lost: timed out` and dropped the four collections it had restored.
    #[tokio::test]
    async fn a_certified_restore_survives_a_source_that_vanishes_without_closing() {
        let (destination, mut source) = tokio::io::duplex(4096);
        let mut destination = LostAtEnd(destination);
        let report = crate::verification::run_report(&[]);
        let certify =
            tokio::spawn(async move { send_completion_ack(&mut destination, report).await });
        let frame = crate::wire::recv_frame::<_, crate::wire::ControlFrame>(&mut source)
            .await
            .unwrap();
        assert!(matches!(
            frame,
            Some(crate::wire::ControlFrame::VerificationAck { .. })
        ));
        crate::wire::send_frame(&mut source, &crate::wire::ControlFrame::CompleteAckAck)
            .await
            .unwrap();
        let frame = crate::wire::recv_frame::<_, crate::wire::ControlFrame>(&mut source)
            .await
            .unwrap();
        assert!(matches!(
            frame,
            Some(crate::wire::ControlFrame::VerificationComplete)
        ));
        drop(source);
        tokio::time::timeout(Duration::from_secs(2), certify)
            .await
            .expect("the destination ends without waiting out a timeout")
            .unwrap()
            .expect("both proofs were exchanged: the restore stays certified");
    }

    struct BlockingSink;

    struct FailingSink;

    #[async_trait]
    impl ChunkSink for BlockingSink {
        async fn send_chunk(&mut self, _: u32, _: u64, _: &[u8]) -> Result<()> {
            std::future::pending().await
        }

        async fn finish_item(&mut self, _: u32, _: u64, _: &str) -> Result<()> {
            std::future::pending().await
        }

        async fn finish(&mut self) -> Result<()> {
            std::future::pending().await
        }
    }

    #[async_trait]
    impl ChunkSink for FailingSink {
        async fn send_chunk(&mut self, _: u32, _: u64, _: &[u8]) -> Result<()> {
            Err(BackupError::phase(Phase::Transfer, "injected data EOF"))
        }

        async fn finish_item(&mut self, _: u32, _: u64, _: &str) -> Result<()> {
            Err(BackupError::phase(Phase::Transfer, "injected data EOF"))
        }

        async fn finish(&mut self) -> Result<()> {
            Err(BackupError::phase(Phase::Transfer, "injected data EOF"))
        }
    }

    #[test]
    fn limiter_waits_only_when_ahead_of_schedule() {
        assert_eq!(
            PacedSink::delay_for(100, 100, Duration::ZERO),
            Some(Duration::from_secs(1))
        );
        assert_eq!(PacedSink::delay_for(100, 100, Duration::from_secs(2)), None);
    }

    #[tokio::test]
    async fn plan_exchange_has_an_explicit_timeout() {
        let err = exchange_timeout_with(
            Duration::from_millis(1),
            "test peer",
            std::future::pending::<Result<()>>(),
        )
        .await
        .expect_err("pending plan exchange must time out");
        assert!(format!("{err}").contains("plan exchange timed out"));
    }

    #[tokio::test]
    async fn destination_abort_interrupts_rate_wait_and_blocked_write() {
        for rate in [Some(1), None] {
            let mut inner = BlockingSink;
            let (abort_tx, mut abort_rx) = watch::channel(None::<String>);
            let mut sink = PacedSink::new(&mut inner, rate).with_abort_watch(&mut abort_rx);
            let notify = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(10)).await;
                abort_tx.send(Some("injected apply failure".into())).ok();
            });
            let error =
                tokio::time::timeout(Duration::from_secs(1), sink.send_chunk(7, 0, &[0; 1024]))
                    .await
                    .expect("destination abort must bound the source")
                    .expect_err("destination abort must fail the source");
            assert!(error.to_string().contains("injected apply failure"));
            notify.await.expect("abort notifier");
        }
    }

    #[tokio::test]
    async fn destination_abort_reason_wins_data_close_race() {
        let mut inner = FailingSink;
        let (abort_tx, mut abort_rx) = watch::channel(None::<String>);
        let mut sink = PacedSink::new(&mut inner, None).with_abort_watch(&mut abort_rx);
        let notify = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            abort_tx
                .send(Some("destination aborted: injected ENOSPC".into()))
                .ok();
        });

        let error = sink
            .send_chunk(7, 0, &[0; 1024])
            .await
            .expect_err("data close must retain the pending destination reason");
        assert!(error
            .to_string()
            .contains("destination aborted: injected ENOSPC"));
        assert!(!error.to_string().contains("injected data EOF"));
        notify.await.expect("abort notifier");
    }
}

#[cfg(test)]
mod segment_hint_tests {
    use super::older_destination_hint;
    use crate::error::BackupError;
    use crate::plan::{BackupMode, BackupPlan, IntegritySpec, PlanSegment};

    fn plan(segment: Option<PlanSegment>) -> BackupPlan {
        BackupPlan {
            format_version: 2,
            module: "s3".into(),
            mode: BackupMode::Copy1to1,
            created_at: String::new(),
            source_summary: String::new(),
            items: Vec::new(),
            estimated_bytes: 0,
            integrity: IntegritySpec::default(),
            payload: serde_json::Value::Null,
            segment,
        }
    }

    /// The refusal a 1.1 destination sends for the first segment — measured
    /// against the released 1.1.0 binary — gains the reason; any other
    /// refusal, and a refusal of a single plan, stay as they are.
    #[test]
    fn an_older_destinations_refusal_names_the_version_it_needs() {
        let segment = PlanSegment {
            run_id: "run".into(),
            index: 0,
            count: 3,
            run_items: 3,
            run_bytes: 3,
            last: false,
        };
        let old = || {
            BackupError::PlanRejected(
                "plan rejected: unsupported plan format_version 2 (this build understands 1)"
                    .into(),
            )
        };
        let hinted = older_destination_hint(old(), &plan(Some(segment)));
        assert!(hinted.to_string().contains("1.2.0 or later on both peers"));
        let single = older_destination_hint(old(), &plan(None));
        assert!(!single.to_string().contains("1.2.0"));
        let other = older_destination_hint(
            BackupError::PlanRejected("operator said no".into()),
            &plan(None),
        );
        assert_eq!(other.to_string(), "plan rejected: operator said no");
    }

    /// A 1.2..=1.6 destination refuses a progressive run's first segment as an
    /// unknown format; the hint names the release that restores one.
    #[test]
    fn a_progressive_runs_refusal_names_1_7_0() {
        let segment = PlanSegment {
            run_id: "run".into(),
            index: 0,
            count: 0,
            run_items: 0,
            run_bytes: 0,
            last: false,
        };
        let mut progressive = plan(Some(segment));
        progressive.format_version = crate::plan::PROGRESSIVE_PLAN_FORMAT_VERSION;
        // As 1.6.1 words it.
        let refusal = BackupError::PlanRejected(
            "unsupported plan format_version 3 for a segmented plan (this build understands 1 \
             for a single plan and 2 for a segment of a segmented run)"
                .into(),
        );
        let hinted = older_destination_hint(refusal, &progressive).to_string();
        assert!(hinted.contains("1.7.0 or later on both peers"), "{hinted}");
        assert!(!hinted.contains("1.2.0"), "{hinted}");

        // The same refusal lost with the connection.
        let lost =
            || BackupError::phase(crate::error::Phase::Connect, "expected PlanAck, got None");
        let hinted = older_destination_hint(lost(), &progressive).to_string();
        assert!(hinted.contains("1.7.0 or later on both peers"), "{hinted}");
        assert!(
            hinted.starts_with("[Connect] expected PlanAck, got None"),
            "{hinted}"
        );
        // Only for a progressive segment: any other plan keeps the bare error.
        let single = older_destination_hint(lost(), &plan(None)).to_string();
        assert_eq!(single, "[Connect] expected PlanAck, got None");
    }
}
