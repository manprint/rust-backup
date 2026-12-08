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
use futures_util::FutureExt;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::watch;
use tracing::{error, info, warn};

use crate::channel::{
    self, ChunkEvent, ChunkSink, ChunkSource, DataChannel, MultiStreamChunkSink,
    MultiStreamChunkSource, StreamChunkSink, StreamChunkSource,
};
use crate::error::{BackupError, Phase, Result};
use crate::interrupt;
use crate::module::{Destination, OverwriteTarget, Source};
use crate::plan::{BackupMode, BackupPlan, Preflight};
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
    await_peer_close(stream, "source").await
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
    })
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
    })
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

/// `baseline` is `None` for a hot backup, which is not audited: its source was
/// read through one snapshot while it kept changing.
async fn audit_source_before_ack<S>(
    source: &dyn Source,
    baseline: Option<&str>,
    stream: &mut S,
) -> Result<()>
where
    S: AsyncWrite + Unpin,
{
    let Some(baseline) = baseline else {
        return Ok(());
    };
    let current = match source.fingerprint().await {
        Ok(current) => current,
        Err(error) => {
            let error = BackupError::phase_src(
                Phase::Verify,
                "post-run source fingerprint audit failed",
                error,
            );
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
    };
    if current != baseline {
        let error = BackupError::SourceMutated(format!(
            "source fingerprint changed during backup ({baseline} -> {current})"
        ));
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
    tokio::time::timeout(destination_verify_timeout(), dest.verify(plan, evidence))
        .await
        .map_err(|_| {
            BackupError::phase(
                Phase::Verify,
                "destination read-back verification timed out",
            )
        })?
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
    let fp_before = if hot {
        warn!(
            "hot backup: the source stays online and is not audited for immutability; \
             the destination is verified against the snapshot the source was read from"
        );
        None
    } else {
        progress.set_stage(Stage::Auditing);
        Some(source.fingerprint().await?)
    };

    // A panic must not become a way to skip the audit. I-IMMUT (`CLAUDE.md`)
    // holds on *every* exit path, and the run that panicked halfway through
    // reading the source is exactly the one whose source state is least
    // certain. `catch_unwind` turns the unwind into an ordinary error, which
    // then goes through the same failure-path fingerprint check as any other.
    let outcome = AssertUnwindSafe(source_run(
        source,
        channel,
        progress,
        max_rate,
        fp_before.as_deref(),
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
                info!(
                    items = outcome.verification.items_verified,
                    bytes = outcome.verification.bytes_verified,
                    blake3 = %outcome.verification.payload_blake3,
                    detail = %outcome.verification.detail,
                    "BACKUP VERIFIED (hot backup): destination read-back matches the source \
                     snapshot; the online source was not audited"
                );
                Ok(outcome)
            }
            Err(run_error) => Err(run_error),
        };
    };
    match outcome {
        Ok(outcome) => {
            progress.complete();
            info!(
                items = outcome.verification.items_verified,
                bytes = outcome.verification.bytes_verified,
                blake3 = %outcome.verification.payload_blake3,
                detail = %outcome.verification.detail,
                "BACKUP VERIFIED: source unchanged; destination read-back matches"
            );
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

/// The source run proper (analyze → plan exchange → stream → Done), without the
/// success-path immutability audit. [`run_source_limited`] also audits every
/// failure path.
async fn source_run(
    source: &dyn Source,
    channel: &dyn DataChannel,
    progress: &Progress,
    max_rate: Option<u64>,
    source_baseline: Option<&str>,
) -> Result<SourceOutcome> {
    // 2. Analyze and build the self-contained plan (read-only).
    progress.set_stage(Stage::Analyzing);
    let plan = source.analyze().await?;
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
    channel::validate_plan_bounds(&plan)?;
    progress.set_totals(plan.items.len(), plan.estimated_bytes);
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
    info!("waiting for the destination to open the plan stream");
    let stream = exchange_timeout(
        "the destination to open the plan stream (is the destination running, on the same \
         channel and coordinator?)",
        channel.accept_stream(),
    )
    .await?;
    let mut stream = stream;
    info!("destination connected; sending the plan");
    channel::send_plan(&mut stream, &plan, channel.carriers()).await?;
    progress.set_detail("plan sent; waiting for the destination's preflight checks and decision");
    info!("plan sent; waiting for the destination's preflight checks and decision");
    // recv_ack errors out (PlanRejected) without ever touching the source.
    let accepted = exchange_timeout("destination PlanAck", channel::recv_ack(&mut stream)).await?;
    let (peer_carriers, separate_data_streams) =
        (accepted.carriers, accepted.separate_data_streams);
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
            SourceAudit {
                source,
                baseline: source_baseline,
            },
            channel,
            progress,
            max_rate,
            plan,
            Negotiated {
                control: stream,
                carriers: agreed_carriers,
                peer_progress: accepted.peer_progress,
            },
        )
        .await;
    }

    // Legacy peer layout: plan/control and payload share one substream. New
    // peers negotiate a separate data stream above so their control reader can
    // observe aborts concurrently without splitting a yamux payload stream.
    let mut stream_sink = StreamChunkSink::new_counted(stream, progress.clone());
    let (streamed, payload_digest) = {
        let mut sink = PacedSink::new(&mut stream_sink, max_rate);
        let result = match source.stream_out(&plan, &mut sink).await {
            Ok(()) => sink.finish().await,
            Err(e) => Err(e),
        };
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
    let bytes_sent = progress.bytes();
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
    let verification = validate_completion_ack(completion)?;
    if source_baseline.is_some() {
        progress.set_stage(Stage::Auditing);
    }
    audit_source_before_ack(source, source_baseline, &mut stream).await?;
    send_completion_ack_ack(&mut stream).await?;

    Ok(SourceOutcome {
        plan,
        bytes_sent,
        verification,
    })
}

struct SourceAudit<'a> {
    source: &'a dyn Source,
    baseline: Option<&'a str>,
}

/// The control stream of a separate-data run and what was agreed on it.
struct Negotiated {
    control: Box<dyn crate::channel::DuplexStream>,
    carriers: usize,
    /// The destination sends `PeerProgress` frames on `control`.
    peer_progress: bool,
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
    let mut data_sink = MultiStreamChunkSink::new_counted(streams, progress.clone())?;
    let (streamed, payload_digest) = {
        let mut sink = PacedSink::new(&mut data_sink, max_rate).with_abort_watch(&mut abort_rx);
        let result = match audit.source.stream_out(&plan, &mut sink).await {
            Ok(()) => sink.finish().await,
            Err(e) => Err(e),
        };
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
    let bytes_sent = progress.bytes();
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
    let verification = validate_completion_ack(completion)?;
    if audit.baseline.is_some() {
        progress.set_stage(Stage::Auditing);
    }
    audit_source_before_ack(audit.source, audit.baseline, &mut control_write).await?;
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
    abort_watch: Option<&'a mut watch::Receiver<Option<String>>>,
}

impl<'a> PacedSink<'a> {
    fn new(inner: &'a mut dyn ChunkSink, rate: Option<u64>) -> Self {
        Self {
            inner,
            rate: rate.filter(|rate| *rate > 0),
            started: Instant::now(),
            sent: 0,
            completed_items: BTreeMap::new(),
            abort_watch: None,
        }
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
        }
        Ok(())
    }
}

#[async_trait]
impl ChunkSink for PacedSink<'_> {
    async fn send_chunk(&mut self, item_id: u32, offset: u64, data: &[u8]) -> Result<()> {
        self.pace(data.len()).await?;
        let inner = &mut self.inner;
        let Some(abort_watch) = self.abort_watch.as_deref_mut() else {
            return inner.send_chunk(item_id, offset, data).await;
        };
        if abort_watch.borrow().is_some() {
            return Err(Self::abort_error(abort_watch));
        }
        let result = tokio::select! {
            biased;
            _ = abort_watch.changed() => Err(Self::abort_error(abort_watch)),
            result = inner.send_chunk(item_id, offset, data) => result,
        };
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
        self.completed_items.insert(item_id, blake3.to_string());
        Ok(())
    }
    async fn finish(&mut self) -> Result<()> {
        let inner = &mut self.inner;
        let Some(abort_watch) = self.abort_watch.as_deref_mut() else {
            return inner.finish().await;
        };
        if abort_watch.borrow().is_some() {
            return Err(Self::abort_error(abort_watch));
        }
        let result = tokio::select! {
            biased;
            _ = abort_watch.changed() => Err(Self::abort_error(abort_watch)),
            result = inner.finish() => result,
        };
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
    if outcome.is_err() && applied.applied() {
        dest.abandon().await;
    }
    outcome
}

/// Where a destination run stands relative to its payload.
#[derive(Default)]
struct ApplyState {
    applied: AtomicBool,
    in_flight: std::sync::OnceLock<interrupt::RestoreInFlight>,
}

impl ApplyState {
    fn begin(&self) {
        let _ = self.in_flight.set(interrupt::RestoreInFlight::begin());
    }
    fn mark_applied(&self) {
        self.applied.store(true, Ordering::Relaxed);
    }
    fn applied(&self) -> bool {
        self.applied.load(Ordering::Relaxed)
    }
    /// `stream_in` is running: started, not yet returned successfully.
    fn applying(&self) -> bool {
        self.in_flight.get().is_some() && !self.applied()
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
    applied.begin();
    let result = dest.stream_in(plan, &mut Interruptible(src)).await;
    if result.is_ok() {
        applied.mark_applied();
    }
    result.and_then(|()| interrupt::check())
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
    // 1. Consumer opens the substream and receives the plan.
    progress.set_detail("opening the plan stream to the source");
    let stream = channel.open_stream().await?;
    let mut stream = stream;
    progress.set_detail(
        "plan stream open; waiting for the source's plan (the source sends it after its audit \
         and analysis)",
    );
    info!("plan stream open; waiting for the source's plan");
    // An unreadable/unsupported plan is refused on the wire too, so the source
    // fails fast with the reason instead of blocking on a PlanAck that never comes.
    let received = match exchange_timeout("source plan", channel::recv_plan(&mut stream)).await {
        Ok(received) => received,
        Err(e) => {
            let _ = channel::send_ack(&mut stream, false, &e.to_string(), 1, false, false).await;
            return Err(e);
        }
    };
    let channel::ReceivedPlan {
        plan,
        carriers: source_requested_carriers,
        separate_data_streams,
        peer_progress,
    } = received;
    // The control stream carries progress only when it carries no payload.
    let peer_progress = peer_progress && separate_data_streams;
    progress.set_totals(plan.items.len(), plan.estimated_bytes);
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
            let _ = channel::send_ack(&mut stream, false, &reason, 1, false, false).await;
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
    for c in &preflight.checks {
        if c.passed {
            info!(check = %c.name, "{}", c.detail);
        } else {
            warn!(check = %c.name, "FAILED: {}", c.detail);
        }
    }

    // 3. Decide: preflight must pass AND the review must approve — the
    // overwrite included, when the destination was opened with one.
    let overwrite = dest.overwrite_target();
    let approved = preflight.ok
        && review(&PlanReview {
            plan: &plan,
            preflight: &preflight,
            overwrite: overwrite.as_ref(),
        })
        .await;
    // The failed checks themselves, on both peers: the WARN lines above are on
    // the destination only, and the source learns the reason from this ack.
    let failed_checks = failed_check_summary(&preflight);
    let reason = if !preflight.ok {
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
        return Err(if !preflight.ok {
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
            },
            applied,
        )
        .await;
    }

    // 4. Apply the streamed payload (no temp files).
    let mut src = StreamChunkSource::new_counted(stream, progress.clone());
    let apply_result = apply_interruptibly(dest, &plan, &mut src, applied).await;
    let received_items = src.completed_item_ids();
    let received_item_digests = src.completed_item_digests();
    let received_digest = src.completion_digest();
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

    let expected_items: BTreeSet<u32> = plan
        .items
        .iter()
        .filter(|item| item.expects_data())
        .map(|item| item.id)
        .collect();
    if received_items != expected_items {
        let missing: Vec<_> = expected_items
            .difference(&received_items)
            .copied()
            .collect();
        let unexpected: Vec<_> = received_items
            .difference(&expected_items)
            .copied()
            .collect();
        return Err(BackupError::phase(
            Phase::Verify,
            format!("item completion mismatch; missing={missing:?} unexpected={unexpected:?}"),
        ));
    }

    // 5. Completion frame.
    match wire::recv_frame::<_, ControlFrame>(&mut stream).await? {
        Some(ControlFrame::Done {
            total_bytes,
            blake3,
        }) => {
            if total_bytes != progress.bytes() {
                return Err(BackupError::phase(
                    Phase::Verify,
                    format!(
                        "Done.total_bytes={total_bytes} but received={}",
                        progress.bytes()
                    ),
                ));
            }
            if blake3 != received_digest {
                return Err(BackupError::phase(
                    Phase::Verify,
                    "Done.blake3 does not match verified item digests",
                ));
            }
            let evidence = RestoreEvidence {
                total_bytes,
                payload_blake3: blake3,
                item_blake3: received_item_digests,
            };
            let report = match verify_destination(dest, &plan, &evidence).await {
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
            progress.complete();
            info!(
                items = report.items_verified,
                bytes = report.bytes_verified,
                blake3 = %report.payload_blake3,
                detail = %report.detail,
                "{}",
                restore_verified_headline(&plan)
            );
            log_verification_extras(&report);
        }
        Some(ControlFrame::Abort { reason }) => {
            return Err(BackupError::phase(
                Phase::Apply,
                format!("source aborted: {reason}"),
            ));
        }
        other => {
            return Err(BackupError::phase(
                Phase::Verify,
                format!("expected Done, got {other:?}"),
            ));
        }
    }
    Ok(plan)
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
                "hot backup accepted: the copy will match the source snapshot of {}, \
                 not the online source",
                plan.created_at
            ),
        )
    } else {
        preflight.check(
            "hot backup",
            false,
            "the source ran as a hot backup (online, not audited for immutability); \
             pass --hot-backup to the destination to accept a copy of its snapshot",
        )
    }
}

/// The operator-facing `RESTORE VERIFIED` headline for `plan`.
fn restore_verified_headline(plan: &BackupPlan) -> &'static str {
    if plan.mode == BackupMode::HotSnapshot {
        "RESTORE VERIFIED (hot backup): persisted destination matches the source snapshot"
    } else {
        "RESTORE VERIFIED: persisted destination matches source"
    }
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
) -> Result<BackupPlan> {
    let Negotiated {
        control,
        carriers,
        peer_progress,
    } = negotiated;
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
        MultiStreamChunkSource::new_ordered(streams, expected_item_ids, progress.clone())?;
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
        applied,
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
    progress.complete();
    info!(
        items = report.items_verified,
        bytes = report.bytes_verified,
        blake3 = %report.payload_blake3,
        detail = %report.detail,
        carriers = channel.carriers(),
        "{}",
        restore_verified_headline(&plan)
    );
    log_verification_extras(&report);
    Ok(plan)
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
    applied: &ApplyState,
) -> Result<(
    std::result::Result<VerificationReport, VerdictError>,
    Box<dyn crate::channel::DuplexStream>,
)> {
    let outcome =
        destination_multi_verdict(dest, plan, src, &mut control_read, progress, applied).await;
    let control_write = forwarder.stop().await?;
    Ok((outcome, control_read.unsplit(control_write)))
}

async fn destination_multi_verdict(
    dest: &dyn Destination,
    plan: &BackupPlan,
    src: &mut MultiStreamChunkSource,
    control_read: &mut tokio::io::ReadHalf<Box<dyn crate::channel::DuplexStream>>,
    progress: &Progress,
    applied: &ApplyState,
) -> std::result::Result<VerificationReport, VerdictError> {
    let apply_result = apply_interruptibly(dest, plan, src, applied).await;
    apply_result.map_err(VerdictError::Apply)?;
    let received_items = src.completed_item_ids();
    let received_item_digests = src.completed_item_digests();
    let received_digest = src.completion_digest();

    let expected_items: BTreeSet<u32> = plan
        .items
        .iter()
        .filter(|item| item.expects_data())
        .map(|item| item.id)
        .collect();
    if received_items != expected_items {
        let missing: Vec<_> = expected_items
            .difference(&received_items)
            .copied()
            .collect();
        let unexpected: Vec<_> = received_items
            .difference(&expected_items)
            .copied()
            .collect();
        return Err(VerdictError::Verify(BackupError::phase(
            Phase::Verify,
            format!("item completion mismatch; missing={missing:?} unexpected={unexpected:?}"),
        )));
    }

    let done = wire::recv_frame::<_, ControlFrame>(control_read)
        .await
        .map_err(VerdictError::Plain)?;
    match done {
        Some(ControlFrame::Done {
            total_bytes,
            blake3,
        }) => {
            if total_bytes != progress.bytes() {
                return Err(VerdictError::Verify(BackupError::phase(
                    Phase::Verify,
                    format!(
                        "Done.total_bytes={total_bytes} but received={}",
                        progress.bytes()
                    ),
                )));
            }
            if blake3 != received_digest {
                return Err(VerdictError::Verify(BackupError::phase(
                    Phase::Verify,
                    "Done.blake3 does not match verified item digests",
                )));
            }
            let evidence = RestoreEvidence {
                total_bytes,
                payload_blake3: blake3,
                item_blake3: received_item_digests,
            };
            verify_destination(dest, plan, &evidence)
                .await
                .map_err(VerdictError::Verify)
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
        carrier_index, exchange_timeout_with, send_completion_ack_ack, validate_completion_ack,
        PacedSink,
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
        confirmation.await.unwrap().unwrap();
        assert!(
            crate::wire::recv_frame::<_, crate::wire::ControlFrame>(&mut destination)
                .await
                .unwrap()
                .is_none()
        );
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
