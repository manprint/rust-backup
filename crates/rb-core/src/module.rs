//! Backup-module trait surface and registry.
//!
//! MODULARITY INVARIANT: a new backend (the next heterogeneous target) is added
//! by implementing [`BackupModule`] in its own crate and registering it — no
//! core change. Everything a module needs flows through these traits plus the
//! transport-agnostic [`crate::channel`] types.
//!
//! SOURCE-IMMUTABILITY INVARIANT: [`Source`] exposes only read/analyze/stream
//! operations and a [`Source::fingerprint`] used by the session to assert the
//! source is byte/logically unchanged before and after every run.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use serde::de::DeserializeOwned;

use crate::channel::{ChunkSink, ChunkSource};
use crate::error::{BackupError, Result};
use crate::plan::{printable, BackupPlan, Preflight};
use crate::verification::{RestoreEvidence, VerificationReport};

/// Readers an immutability audit runs at once when the operator sets none
/// (`audit_jobs`, `--audit-jobs`).
///
/// A full-content audit reads the whole source, before and after every run;
/// one reader at a time leaves a database server's other cores, and a disk's
/// queue, idle while a large source takes hours. Four keeps the extra load on a
/// production source modest. The operator raises it toward the source's core
/// count when the source can take it.
pub const DEFAULT_AUDIT_JOBS: u32 = 4;
/// The most readers an audit may be asked for: each is one database
/// connection or one thread on the source.
pub const MAX_AUDIT_JOBS: u32 = 64;

/// Validate a module's `audit_jobs` parameter and apply the default.
pub fn audit_jobs(requested: Option<u32>) -> Result<usize> {
    match requested {
        None => Ok(DEFAULT_AUDIT_JOBS as usize),
        Some(jobs) if (1..=MAX_AUDIT_JOBS).contains(&jobs) => Ok(jobs as usize),
        Some(jobs) => Err(BackupError::Config(format!(
            "audit_jobs={jobs} is outside the supported range 1..={MAX_AUDIT_JOBS}"
        ))),
    }
}

/// Plan items one segment of a segmented run carries at most
/// ([`Source::segment_layout`]). A peer's memory peaks with the plan it holds,
/// at several KiB per item while a plan is decoded and applied, and each
/// segment boundary drains and refills the request pipelines. Measured on 1.05
/// million S3 objects: segments of ~95 000 took 768 s at 0.97 GB peak, of
/// 50 000 786 s at 0.68 GB, of 20 000 891 s at 0.31 GB. Far below the plan
/// ceiling ([`crate::channel::MAX_PLAN_ITEMS`]), so a segment that grew while
/// the run went on still fits one plan.
pub const SEGMENT_ITEMS: usize = 50_000;

/// The largest source a module still sends as one ordinary plan instead of
/// cutting it into segments: a run that fits stays byte for byte what it was
/// before segmented runs existed, and works with a peer that predates them.
pub const SINGLE_PLAN_ITEMS: usize = 100_000;

/// The segment size a module cuts its runs at: [`SEGMENT_ITEMS`], or, for the
/// test suites only, `RUST_BACKUP_TEST_SEGMENT_ITEMS`
/// (1..=[`SINGLE_PLAN_ITEMS`]), so a segmented run can be exercised on a tree
/// or bucket of a few objects.
pub fn segment_items() -> usize {
    test_segment_items().unwrap_or(SEGMENT_ITEMS)
}

/// The largest source a module sends as one plan: [`SINGLE_PLAN_ITEMS`], or
/// under `RUST_BACKUP_TEST_SEGMENT_ITEMS` the test segment size, so that any
/// source larger than one test segment is segmented.
pub fn single_plan_items() -> usize {
    test_segment_items().unwrap_or(SINGLE_PLAN_ITEMS)
}

fn test_segment_items() -> Option<usize> {
    std::env::var("RUST_BACKUP_TEST_SEGMENT_ITEMS")
        .ok()
        .and_then(|items| items.parse::<usize>().ok())
        .filter(|items| (1..=SINGLE_PLAN_ITEMS).contains(items))
}

/// How a source cut its run into segments ([`Source::segment_layout`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentLayout {
    /// The run-level fingerprint, measured by the same read that cut the
    /// segments; [`Source::run_fingerprint`] measures it again.
    pub fingerprint: String,
    /// How many segments the run has (at least one).
    pub segments: u32,
    /// Plan items of the whole run (progress only).
    pub items: u64,
    /// Payload bytes of the whole run (progress only).
    pub bytes: u64,
}

/// How a progressive source starts its run ([`Source::begin_progressive`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProgressiveStart {
    /// The source fits one plan: the run is the single plan of
    /// [`Source::analyze`], which every destination understands.
    Single,
    /// The source is larger: its segments follow, from
    /// [`Source::next_segment`], while it is still being listed.
    Segmented,
}

/// One segment a progressive source has cut ([`Source::next_segment`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentCut {
    /// 0-based; the segments of a run come in order, from `0`.
    pub index: u32,
    /// The source's listing ended with this segment.
    pub last: bool,
    /// Items of the source through this segment, as listed (progress only):
    /// on the last segment, the whole run's.
    pub items_through: u64,
    /// Payload bytes of the source through this segment, likewise.
    pub bytes_through: u64,
    /// The run-level fingerprint of every segment up to and including this
    /// one, measured by the read that cut them — on the last segment, the
    /// whole run's. [`Source::run_fingerprint_through`] measures it again.
    pub fingerprint_through: String,
}

/// Opaque per-target parameter bag (merged from CLI/env/yaml). Each module
/// deserializes it into its own typed params struct.
#[derive(Clone, Debug, Default)]
pub struct TargetParams(pub serde_json::Value);

impl TargetParams {
    /// Deserialize into a module-defined params type.
    pub fn deserialize<T: DeserializeOwned>(&self) -> Result<T> {
        serde_json::from_value(self.0.clone()).map_err(|e| {
            let mut message = format!("invalid module params: {e}");
            // `-P key=123456` is typed as a number by the CLI escape, so a
            // digit-only password or bucket name lands here. Name the escape
            // instead of leaving the operator with a type error they did not
            // write.
            if message.contains("invalid type: integer")
                || message.contains("invalid type: boolean")
            {
                message.push_str(
                    "; a `-P key=value` escape is typed by shape — quote a value that \
                     must stay a string: -P key='\"value\"'",
                );
            }
            BackupError::Config(message)
        })
    }

    /// Build from any serializable struct (used by the CLI layer).
    pub fn from_value(v: serde_json::Value) -> Self {
        TargetParams(v)
    }
}

/// The source side of a target: analyze (read-only) and stream payload out.
#[async_trait]
pub trait Source: Send + Sync {
    /// Check that the configured backend can be reached with the configured
    /// credentials, as cheaply as the backend allows: one connection, one
    /// request, one `stat`. The binary calls it right after
    /// [`BackupModule::open_source`] and before the transport opens, so a
    /// wrong endpoint fails the run at once instead of after the peer was
    /// waited for. It proves reachability only — every later step still checks
    /// what it needs. MUST NOT mutate the source. Default: nothing to check.
    async fn probe(&self) -> Result<()> {
        Ok(())
    }

    /// Inspect the backend and build a complete, self-describing [`BackupPlan`].
    /// MUST NOT mutate the source.
    async fn analyze(&self) -> Result<BackupPlan>;

    /// Stream the payload described by `plan` into `sink`, chunk by chunk, with
    /// no local temp files. MUST NOT mutate the source.
    async fn stream_out(&self, plan: &BackupPlan, sink: &mut dyn ChunkSink) -> Result<()>;

    /// A stable fingerprint of source state (catalog hash, fs tree hash, object
    /// listing hash…). Used by the session to prove immutability. Read-only.
    async fn fingerprint(&self) -> Result<String>;

    /// Whether this source was opened for a hot backup: it reads one consistent
    /// snapshot of a backend that keeps being written, and its plan is
    /// [`crate::plan::BackupMode::HotSnapshot`]. The session then skips the
    /// fingerprint audit, which a live backend fails by construction. Only a
    /// module whose [`BackupModule::supports_hot_backup`] is true may return
    /// true here.
    fn hot_backup(&self) -> bool {
        false
    }

    /// Cut the run into segments, when the source can be larger than one plan.
    ///
    /// The session calls this first, before anything else touches the
    /// source. `Ok(None)` — the default — means the source is never
    /// segmented, and the run is the single plan of [`Source::analyze`]. A
    /// layout of one segment means it fits one plan this time: the session then
    /// runs the single-plan path, which any destination understands. With two
    /// or more, the session runs segment by segment — for each one
    /// [`Source::segment_fingerprint`], [`Source::analyze_segment`],
    /// [`Source::stream_out`] and [`Source::segment_fingerprint`] again — and
    /// compares [`Source::run_fingerprint`] with [`SegmentLayout::fingerprint`]
    /// after the last one and on every failure path.
    ///
    /// The segments must partition the source: every item belongs to exactly
    /// one of them, whatever the source holds when the segment is read, so that
    /// the union of the segments is the whole source and an item added at a
    /// boundary is not lost between two of them. MUST NOT mutate the source.
    async fn segment_layout(&self) -> Result<Option<SegmentLayout>> {
        Ok(None)
    }

    /// The run-level fingerprint of a segmented run, the same measurement as
    /// [`SegmentLayout::fingerprint`]. It may be cheaper than a full
    /// [`Source::fingerprint`] — each segment's content is audited by
    /// [`Source::segment_fingerprint`] — but must change with any write to the
    /// source. Read-only.
    async fn run_fingerprint(&self) -> Result<String> {
        Err(BackupError::phase(
            crate::error::Phase::Analyze,
            "this source is not segmented",
        ))
    }

    /// The full fingerprint of segment `index` of the layout: what
    /// [`Source::fingerprint`] is to a single plan. Read-only.
    async fn segment_fingerprint(&self, index: u32) -> Result<String> {
        let _ = index;
        Err(BackupError::phase(
            crate::error::Phase::Analyze,
            "this source is not segmented",
        ))
    }

    /// The plan of segment `index` of the layout. The session stamps the
    /// segment's position ([`crate::plan::BackupPlan::segment`]) on it. MUST NOT
    /// mutate the source.
    async fn analyze_segment(&self, index: u32) -> Result<BackupPlan> {
        let _ = index;
        Err(BackupError::phase(
            crate::error::Phase::Analyze,
            "this source is not segmented",
        ))
    }

    /// Start a progressive run: the source lists itself once, in the
    /// background, and cuts segments as the listing goes, so the first one
    /// can be transferred while the rest is still being listed.
    ///
    /// The session calls this first, before anything else touches the source,
    /// and falls back to [`Source::segment_layout`] on `Ok(None)` — the
    /// default: the source is not progressive. [`ProgressiveStart::Single`]:
    /// the listing ended within one plan, and the run is the single plan of
    /// [`Source::analyze`]. [`ProgressiveStart::Segmented`]: the session takes
    /// the segments from [`Source::next_segment`] and runs each as a segment
    /// of a laid-out run is run — [`Source::segment_fingerprint`],
    /// [`Source::analyze_segment`], [`Source::stream_out`] and
    /// [`Source::segment_fingerprint`] again — preparing the next segment
    /// while the current one is transferred, so the source must take these
    /// calls for two segments at once. That preparation runs beside the
    /// current segment's stages, so it must not report to the run's progress
    /// line ([`crate::progress::current`]) as a stage of its own.
    ///
    /// The segments must partition the source exactly as a layout's do: every
    /// item in exactly one of them, the last open-ended, whatever the source
    /// holds when a segment is read. MUST NOT mutate the source.
    async fn begin_progressive(&self) -> Result<Option<ProgressiveStart>> {
        Ok(None)
    }

    /// The next segment of a progressive run, waiting for the listing to cut
    /// it; `None` once the segment marked [`SegmentCut::last`] was returned.
    /// The listing runs at most a segment or two ahead of the run, so memory
    /// stays bounded whatever the source's size. Read-only.
    async fn next_segment(&self) -> Result<Option<SegmentCut>> {
        Err(BackupError::phase(
            crate::error::Phase::Analyze,
            "this source is not progressive",
        ))
    }

    /// The run-level fingerprint of segments `0..=index` of a progressive run,
    /// the same measurement as [`SegmentCut::fingerprint_through`]: through
    /// the last segment, the whole source. It may be cheaper than the segment
    /// fingerprints — each segment's content is audited by
    /// [`Source::segment_fingerprint`] — but must change with any write to the
    /// part of the source it covers. Read-only.
    async fn run_fingerprint_through(&self, index: u32) -> Result<String> {
        let _ = index;
        Err(BackupError::phase(
            crate::error::Phase::Analyze,
            "this source is not progressive",
        ))
    }
}

/// The destination side of a target: validate and apply the streamed payload.
#[async_trait]
pub trait Destination: Send + Sync {
    /// Check that the configured backend can be reached with the configured
    /// credentials, as cheaply as the backend allows. The binary calls it
    /// right after [`BackupModule::open_destination`] and before the transport
    /// opens: a destination whose endpoint is wrong must not let the source
    /// analyze for minutes only to fail the preflight. It needs no plan, proves
    /// reachability only — [`Destination::validate`] still runs every check —
    /// and MUST NOT write anything. Default: nothing to check.
    async fn probe(&self) -> Result<()> {
        Ok(())
    }

    /// Maximum independent data carriers this destination can apply safely.
    /// The conservative default protects new modules until they opt in.
    fn max_carriers(&self) -> usize {
        1
    }
    /// Preflight the plan: disk space, accessibility, version compatibility,
    /// privilege checks. The transfer proceeds only if `Preflight::ok`.
    async fn validate(&self, plan: &BackupPlan) -> Result<Preflight>;

    /// Whether this destination's operator accepted a hot-backup plan
    /// ([`crate::plan::BackupMode::HotSnapshot`]). The session fails the
    /// preflight of such a plan otherwise: the restored copy matches a snapshot
    /// of a source that kept changing, and consent to that belongs to both
    /// sides.
    fn accepts_hot_backup(&self) -> bool {
        false
    }

    /// Whether this destination restores a segmented run
    /// ([`crate::plan::BackupPlan::segment`]): each segment's plan describes one
    /// contiguous part of the source, and the restored parts must add up to the
    /// whole — preflight and `--overwrite` scoped to the segment, the read-back
    /// to the segment. The session refuses a segmented plan for a destination
    /// that does not say so (the default).
    fn accepts_segments(&self) -> bool {
        false
    }

    /// The destination this run may overwrite, when it was opened with
    /// overwrite permission (`--overwrite`); `None` otherwise, and always for a
    /// module that never replaces anything it did not create (the default).
    ///
    /// Overwriting is the one step of a restore that cannot be undone, and the
    /// one a destination pointed at the wrong server — or at the source — turns
    /// into a loss. So the operator confirms this target by name before the
    /// session applies anything: typing [`OverwriteTarget::confirm`] at the
    /// prompt, or passing it ahead of time (`--confirm-overwrite`). Only
    /// [`crate::session::run_destination_reviewed`] can approve a plan for a
    /// destination that returns `Some` here.
    fn overwrite_target(&self) -> Option<OverwriteTarget> {
        None
    }

    /// Apply the streamed payload to reach 1:1 with the source. No temp files.
    async fn stream_in(&self, plan: &BackupPlan, src: &mut dyn ChunkSource) -> Result<()>;

    /// Read the persisted destination back and prove that every selected item
    /// matches the source commitment. Success is not acknowledged to the
    /// source until this verification completes.
    async fn verify(
        &self,
        plan: &BackupPlan,
        evidence: &RestoreEvidence,
    ) -> Result<VerificationReport>;

    /// The ledger of a best-effort restore, when this destination was opened
    /// with `dangerous_skip_verify` (`--dangerous-skip-verify`); `None`
    /// otherwise, and always for a module that does not offer it (the
    /// default).
    ///
    /// A destination that returns `Some` promises, for the whole run: it goes
    /// on past every failure it can survive and records it here
    /// ([`crate::best_effort::Failures::record`]); it never removes anything
    /// to undo the run — not even what its `stream_in` wrote before an error
    /// it could not survive; and only `--overwrite` deletes, as it always did.
    /// The session then skips [`Destination::verify`], calls
    /// [`Destination::finish_unverified`] instead, never calls
    /// [`Destination::abandon`], goes past the failed preflight checks that
    /// are not guards ([`crate::plan::Preflight::guard`]), and reports the copy
    /// as NOT VERIFIED on both peers.
    fn best_effort(&self) -> Option<crate::best_effort::Failures> {
        None
    }

    /// What a best-effort restore still has to do where the read-back would
    /// have run, because [`Destination::verify`] does it after reading back:
    /// MongoDB builds its TTL indexes there. Called instead of `verify`, once
    /// per plan; an error is recorded as a failure and the run goes on.
    /// Default: nothing.
    async fn finish_unverified(&self, _plan: &BackupPlan) -> Result<()> {
        Ok(())
    }

    /// The run failed *after* the payload was applied — read-back verification
    /// said no, or the source rejected the completion (it mutated under us).
    /// What the destination holds is then a complete-looking but uncertified
    /// copy, which is exactly the thing this tool refuses to leave behind, so a
    /// module that can tell what this run created removes it here. Best effort
    /// by construction: the run already failed and its error is the real
    /// outcome, so this cannot return one. Default: nothing to undo.
    async fn abandon(&self) {}
}

/// The destination an overwrite will replace, described for the operator who
/// confirms it (see [`Destination::overwrite_target`]). It names *where* — the
/// server, bucket or directory the parameters point at — and never carries a
/// credential, because all of it is printed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OverwriteTarget {
    /// What the operator types to confirm, and what `--confirm-overwrite` must
    /// equal: the destination's own name as configured — `host:port`, a
    /// bucket, a directory. Short, and checked exactly.
    pub confirm: String,
    /// `(label, value)` lines identifying the destination: server, account,
    /// bucket and prefix, directory.
    pub identity: Vec<(String, String)>,
    /// What overwriting does on this backend, in a sentence or two.
    pub effect: String,
}

/// At most this many preflight findings are listed in the confirmation; the
/// rest are counted (a MongoDB plan has one check per collection).
const CONFIRMATION_CHECKS: usize = 20;

impl OverwriteTarget {
    /// Whether `answer` confirms this target: the [`OverwriteTarget::confirm`]
    /// text, exactly, ignoring only the whitespace around it.
    pub fn is_confirmed_by(&self, answer: &str) -> bool {
        !self.confirm.is_empty() && answer.trim() == self.confirm
    }

    /// The confirmation block: the destination that will be overwritten, the
    /// source it will be replaced with, and what the destination's preflight
    /// found there. Every peer-supplied text is made printable, so a plan
    /// cannot rewrite the operator's terminal while asking for consent.
    pub fn render_confirmation(
        &self,
        module: &str,
        plan: &BackupPlan,
        preflight: &Preflight,
    ) -> String {
        const RULE: &str =
            "==========================================================================";
        let width = self
            .identity
            .iter()
            .map(|(label, _)| label.chars().count())
            .chain(["module".len(), "effect".len()])
            .max()
            .unwrap_or(0);
        let line = |out: &mut String, label: &str, value: &str| {
            out.push_str(&format!("    {label:<width$}  {}\n", printable(value)));
        };
        let mut out = String::new();
        out.push_str(&format!(
            "{RULE}\n  OVERWRITE — CONFIRM THE DESTINATION\n{RULE}\n"
        ));
        out.push_str(
            "  This restore runs with --overwrite: it DELETES or REPLACES data on the\n  \
             destination below, as its effect line says. Check that these are the\n  \
             server, account and location you mean to overwrite.\n\n",
        );
        out.push_str("  DESTINATION  (will be overwritten)\n");
        line(&mut out, "module", module);
        for (label, value) in &self.identity {
            line(&mut out, label, value);
        }
        line(&mut out, "effect", &self.effect);
        out.push_str("\n  SOURCE  (what it will be replaced with, as the source describes it)\n");
        out.push_str(&format!("    {}\n", printable(&plan.source_summary)));
        out.push_str(&format!(
            "    {} item(s), about {}, plan created {}\n",
            plan.items.len(),
            crate::plan::human_bytes(plan.estimated_bytes),
            printable(&plan.created_at)
        ));
        match &plan.segment {
            Some(segment) if segment.is_progressive() && !segment.last => {
                out.push_str(&format!(
                    "    segment {} of one run, whose size the source is still listing; this \
                     confirmation covers every segment\n",
                    segment.position(),
                ));
            }
            Some(segment) => {
                out.push_str(&format!(
                    "    segment {} of one run: {} item(s), about {} in the whole run; this \
                     confirmation covers every segment\n",
                    segment.position(),
                    segment.run_items,
                    crate::plan::human_bytes(segment.run_bytes)
                ));
            }
            None => {}
        }
        out.push_str("\n  FOUND ON THE DESTINATION  (preflight)\n");
        for check in preflight.checks.iter().take(CONFIRMATION_CHECKS) {
            out.push_str(&format!(
                "    {} {}: {}\n",
                if check.passed { "-" } else { "!" },
                printable(&check.name),
                printable(&check.detail)
            ));
        }
        if preflight.checks.len() > CONFIRMATION_CHECKS {
            out.push_str(&format!(
                "    … and {} more check(s), in the log above\n",
                preflight.checks.len() - CONFIRMATION_CHECKS
            ));
        }
        out.push_str(RULE);
        out
    }
}

/// A backup-capable backend type. One instance per module, registered once.
#[async_trait]
pub trait BackupModule: Send + Sync {
    /// CLI/identifier name ("postgres", "mongodb", "filesystem", "s3").
    fn name(&self) -> &'static str;

    /// Maximum independent data carriers this module can restore safely.
    /// Defaulting to one keeps third-party modules conservative by design.
    fn max_carriers(&self) -> u32 {
        1
    }

    /// Human-readable supported-version range (e.g. "PostgreSQL 10+").
    fn version_support(&self) -> &'static str;

    /// Whether this module can take a hot backup (`hot_backup` param): read a
    /// consistent snapshot of a source that stays online. The binary refuses
    /// the param for a module that cannot, rather than let it run a cold copy
    /// of a live backend and fail the immutability audit — or worse, restore
    /// tables read at different moments.
    fn supports_hot_backup(&self) -> bool {
        false
    }

    /// The parameters the module reads, as a session file or a `-P` escape
    /// writes them: the binary refuses any other before the run starts
    /// ([`crate::config::check_params`]) instead of ignoring it in silence. A
    /// module's params struct gives them with
    /// [`crate::config::struct_fields`]. Empty, the default: not checked.
    fn param_names(&self) -> &'static [&'static str] {
        &[]
    }

    /// Open a read-only source from connection params.
    async fn open_source(&self, params: &TargetParams) -> Result<Box<dyn Source>>;

    /// Open a read-write destination from connection params.
    async fn open_destination(&self, params: &TargetParams) -> Result<Box<dyn Destination>>;
}

#[cfg(test)]
mod overwrite_tests {
    use super::OverwriteTarget;
    use crate::plan::{BackupMode, BackupPlan, IntegritySpec, PlanItem, Preflight};

    fn target(confirm: &str) -> OverwriteTarget {
        OverwriteTarget {
            confirm: confirm.into(),
            identity: vec![
                ("server".into(), "db.example:5432".into()),
                ("user".into(), "restore".into()),
            ],
            effect: "existing databases are DROPPED".into(),
        }
    }

    fn plan(summary: &str) -> BackupPlan {
        BackupPlan {
            format_version: crate::plan::PLAN_FORMAT_VERSION,
            module: "postgres".into(),
            mode: BackupMode::Copy1to1,
            created_at: "2026-12-08T10:00:00Z".into(),
            source_summary: summary.into(),
            items: vec![PlanItem {
                id: 1,
                ordinal: 0,
                kind: "table".into(),
                name: "public.t".into(),
                estimated_bytes: 3 * 1024 * 1024,
                meta: serde_json::Value::Null,
            }],
            estimated_bytes: 3 * 1024 * 1024,
            integrity: IntegritySpec::default(),
            payload: serde_json::json!({}),
            segment: None,
        }
    }

    /// Only the destination's own name confirms it — exactly, around
    /// whitespace aside — and an empty name can never be confirmed.
    #[test]
    fn only_the_exact_name_confirms_an_overwrite() {
        let target = target("db.example:5432");
        assert!(target.is_confirmed_by("db.example:5432"));
        assert!(target.is_confirmed_by("  db.example:5432\n"));
        for wrong in [
            "yes",
            "y",
            "",
            "db.example",
            "DB.EXAMPLE:5432",
            "db.example:54321",
        ] {
            assert!(!target.is_confirmed_by(wrong), "{wrong:?} must not confirm");
        }
        let nameless = super::OverwriteTarget {
            confirm: String::new(),
            ..target
        };
        assert!(!nameless.is_confirmed_by(""));
        assert!(!nameless.is_confirmed_by("  \n"));
    }

    /// The confirmation names the destination, the source and what is there;
    /// peer-supplied text cannot drive the terminal, and a long preflight is
    /// cut to a readable list with the rest counted.
    #[test]
    fn the_confirmation_shows_destination_source_and_findings_printably() {
        let mut preflight = Preflight::pass();
        for n in 0..25 {
            preflight = preflight.check(
                format!("exists:{n}"),
                true,
                format!("'db{n}' exists — will be overwritten (--overwrite)"),
            );
        }
        let hostile = plan("PostgreSQL 16 cluster\x1b[2J\x1b]0;owned\x07\nDESTINATION fake");
        let shown = target("db.example:5432").render_confirmation("postgres", &hostile, &preflight);

        for expected in [
            "OVERWRITE — CONFIRM THE DESTINATION",
            "db.example:5432",
            "restore",
            "existing databases are DROPPED",
            "postgres",
            "1 item(s), about 3.00 MiB",
            "2026-12-08T10:00:00Z",
            "'db0' exists",
            "'db19' exists",
            "and 5 more check(s)",
        ] {
            assert!(
                shown.contains(expected),
                "missing {expected:?} in:\n{shown}"
            );
        }
        assert!(!shown.contains("'db20' exists"), "{shown}");
        assert!(
            !shown.chars().any(|c| c.is_control() && c != '\n'),
            "a control character reached the terminal:\n{shown}"
        );
        assert!(
            shown.contains("cluster\\u{1b}[2J") && shown.contains("\\nDESTINATION fake"),
            "the source's text is escaped, on its own line:\n{shown}"
        );
        let destination = shown
            .find("DESTINATION  (will be overwritten)")
            .expect("heading");
        let source = shown.find("SOURCE  (").expect("heading");
        assert!(
            destination < source,
            "the destination comes first:\n{shown}"
        );
    }
}

#[cfg(test)]
mod param_tests {
    use super::TargetParams;

    #[derive(Debug, serde::Deserialize)]
    struct Params {
        // Only the deserialization outcome is under test; the value is never read.
        #[allow(dead_code)]
        password: String,
    }

    /// A shape-typed `-P` value that the module wants as a string must say how
    /// to force the string, not just report a type the operator never typed.
    #[test]
    fn a_numeric_typed_param_names_the_quoting_escape() {
        let params = TargetParams(serde_json::json!({ "password": 123456 }));
        let error = params
            .deserialize::<Params>()
            .expect_err("an integer is not a password");
        let text = error.to_string();
        assert!(text.contains("invalid type: integer"), "{text}");
        assert!(text.contains("quote a value"), "{text}");
    }
}

/// Registry of available modules, populated at startup by the binary.
#[derive(Default, Clone)]
pub struct ModuleRegistry {
    modules: HashMap<&'static str, Arc<dyn BackupModule>>,
}

impl ModuleRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a module under its `name()`.
    pub fn register(&mut self, module: Arc<dyn BackupModule>) {
        self.modules.insert(module.name(), module);
    }

    /// Look up a module by name.
    pub fn get(&self, name: &str) -> Option<Arc<dyn BackupModule>> {
        self.modules.get(name).cloned()
    }

    /// All registered module names (sorted).
    pub fn names(&self) -> Vec<&'static str> {
        let mut v: Vec<_> = self.modules.keys().copied().collect();
        v.sort_unstable();
        v
    }
}
