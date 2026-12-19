#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)
)]

//! POSIX filesystem backup module.
//!
//! The source side only reads directory metadata and regular-file bytes.  The
//! plan is self-contained: it contains every path and its restore metadata;
//! only regular-file contents travel on the chunk channel.

mod dest;
mod immutability;
mod source;
mod walk;

/// Run a long synchronous filesystem pass (tree walk, whole-tree hash,
/// metadata apply) on tokio's blocking pool.
///
/// On a runtime worker it pins that worker for as long as the tree takes —
/// minutes on a large filestore — and every task queued behind it waits,
/// including the transport heartbeat. The coordinator reaps a registration
/// whose control stream is silent for 60 s, so a source fingerprinting a big
/// tree lost its channel and the destination then waited for a source that no
/// longer existed.
pub(crate) async fn blocking<T, F>(phase: Phase, work: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    tokio::task::spawn_blocking(work).await.map_err(|error| {
        BackupError::phase(phase, format!("filesystem worker task failed: {error}"))
    })?
}

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use rb_core::channel::{ChunkSink, ChunkSource};
use rb_core::error::{BackupError, Phase, Result};
use rb_core::module::{BackupModule, Destination, OverwriteTarget, Source, TargetParams};
use rb_core::plan::{BackupPlan, Preflight};
use rb_core::verification::{RestoreEvidence, VerificationReport, VerificationSink};

/// Filesystem backup parameters.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FilesystemParams {
    /// Root directory to back up or restore into.
    pub root: String,
    /// Following links is deliberately rejected: it can escape the declared root
    /// and cannot preserve a link as a link.
    #[serde(default)]
    pub follow_symlinks: bool,
    /// Attempt to restore uid/gid.  Requires root or CAP_CHOWN at destination.
    #[serde(default = "default_preserve_ownership")]
    pub preserve_ownership: bool,
    /// Reserved for a later safe, cross-platform xattr implementation.
    #[serde(default)]
    pub preserve_xattr: bool,
    /// Source only: accept that reading a file moves its access time.
    ///
    /// `O_NOATIME` needs file ownership or `CAP_FOWNER`; without either the
    /// kernel answers `EPERM` and reading the file updates its atime, which is
    /// a change to the source (I-IMMUT). Off by default, so such a run fails
    /// during the first fingerprint instead of silently touching the tree.
    #[serde(default)]
    pub allow_atime_updates: bool,
    /// Destination only: delete every existing entry under the root before
    /// the first payload byte is written. The root directory itself stays (it
    /// may be a mount point); nothing outside it is touched and no symlink is
    /// followed. Without it a non-empty root fails preflight.
    #[serde(default)]
    pub overwrite: bool,
    /// Source: threads the immutability audit hashes file contents with
    /// (`--audit-jobs`, 1..=64, default 4). A large file is hashed in
    /// segments by several threads at once.
    #[serde(default)]
    pub audit_jobs: Option<u32>,
    /// Both sides: a hot backup of a tree that stays in use
    /// (`--hot-backup`). The source is not audited for immutability; every
    /// file is copied as it reads when it is read, and one removed, replaced
    /// or resized since the walk is skipped instead of failing the run. The
    /// destination accepts such a plan only with it.
    #[serde(default)]
    pub hot_backup: bool,
    /// Destination: restore best effort (`--dangerous-skip-verify`). Nothing
    /// is read back; a file, node or metadata change that fails is recorded
    /// and the restore goes on with the next; nothing it wrote is removed —
    /// a file it could not finish stays as far as it got. The run is reported
    /// NOT VERIFIED.
    #[serde(default)]
    pub dangerous_skip_verify: bool,
}

fn default_preserve_ownership() -> bool {
    true
}

/// Complete filesystem descriptor carried in [`BackupPlan::payload`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FilesystemPlan {
    /// Source root, for display only; restore always uses destination `root`.
    pub root: String,
    /// Entries sorted in deterministic relative-path order.
    pub entries: Vec<FilesystemEntry>,
    pub total_bytes: u64,
    pub ownership_note: String,
    /// The part of the tree this plan covers when it is one segment of a
    /// segmented run; `None` for the whole tree. The destination scopes its
    /// preflight and read-back to the same part.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range: Option<PathRange>,
    /// A segment's directories that lie outside its range but hold some of
    /// its entries (the ancestors of its first entry), with their metadata:
    /// writing the segment's entries into them changes their modification
    /// time, so the destination applies their metadata again afterwards.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub context: Vec<FilesystemEntry>,
}

/// A contiguous part of a tree in walk order: the paths `after < path <=
/// upto`, either bound absent for "unbounded", compared component by
/// component (`Path`'s order), which is the order the walk visits a tree in:
/// a directory, then everything below it, then its next sibling. Every
/// directory's subtree is therefore one contiguous run of paths, which is what
/// lets a walk of a range skip every subtree outside it. The segments of a run
/// are cut so that their ranges cover every possible path exactly once — the
/// first has no lower bound, the last no upper one, and each upper bound is the
/// next one's lower bound.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathRange {
    #[serde(default)]
    pub after: Option<String>,
    #[serde(default)]
    pub upto: Option<String>,
}

impl PathRange {
    /// Whether relative path `path` lies in the range.
    pub fn contains(&self, path: &str) -> bool {
        let path = std::path::Path::new(path);
        self.after
            .as_deref()
            .is_none_or(|after| path > std::path::Path::new(after))
            && self
                .upto
                .as_deref()
                .is_none_or(|upto| path <= std::path::Path::new(upto))
    }

    /// Whether some path strictly below directory `dir` may lie in the range.
    /// The descendants of `dir` are exactly the paths that follow it up to its
    /// next sibling; they can reach the range only if the upper bound comes
    /// after `dir` and the lower bound does not come after the whole subtree.
    pub fn reaches_below(&self, dir: &str) -> bool {
        let dir = std::path::Path::new(dir);
        self.upto
            .as_deref()
            .is_none_or(|upto| std::path::Path::new(upto) > dir)
            && self.after.as_deref().is_none_or(|after| {
                let after = std::path::Path::new(after);
                after < dir || after.starts_with(dir)
            })
    }

    /// Whether `path` comes before the range: at or before its lower bound.
    pub fn precedes(&self, path: &str) -> bool {
        self.after
            .as_deref()
            .is_some_and(|after| std::path::Path::new(path) <= std::path::Path::new(after))
    }
}

/// One entry in a filesystem plan.  `path` is always a validated relative path.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FilesystemEntry {
    pub path: String,
    /// `file`, `dir`, `symlink`, `hardlink`, `fifo`, `chardev` or `blockdev`.
    pub kind: String,
    #[serde(default)]
    pub size: u64,
    #[serde(default)]
    pub mode: u32,
    #[serde(default)]
    pub uid: u32,
    #[serde(default)]
    pub gid: u32,
    /// Signed: pre-1970 modification times are legal and must round-trip.
    #[serde(default)]
    pub mtime: i64,
    #[serde(default)]
    pub mtime_nsec: u32,
    #[serde(default)]
    pub target: Option<String>,
    #[serde(default)]
    pub hardlink_to: Option<String>,
    /// Device number of a `chardev`/`blockdev` entry, `None` for every other
    /// kind. Absent from plans written before device nodes were supported,
    /// which is why it defaults.
    #[serde(default)]
    pub rdev: Option<u64>,
    /// Kept in the plan format for forward compatibility.  Xattrs are not
    /// collected until a safe std+nix-only API is available.
    #[serde(default)]
    pub xattrs: BTreeMap<String, Vec<u8>>,
}

/// The filesystem module registration object.
pub struct Module;

#[async_trait]
impl BackupModule for Module {
    fn name(&self) -> &'static str {
        "filesystem"
    }

    fn max_carriers(&self) -> u32 {
        32
    }

    fn version_support(&self) -> &'static str {
        "Filesystem (POSIX; ownership+perms preserved on Linux)"
    }

    fn param_names(&self) -> &'static [&'static str] {
        rb_core::config::struct_fields::<FilesystemParams>()
    }

    fn supports_hot_backup(&self) -> bool {
        // Not a snapshot, but every file read whole, and the ones that changed
        // shape meanwhile skipped.
        true
    }

    async fn open_source(&self, params: &TargetParams) -> Result<Box<dyn Source>> {
        let params: FilesystemParams = params.deserialize()?;
        source::validate_source_params(&params)?;
        let audit_jobs = rb_core::module::audit_jobs(params.audit_jobs)?;
        Ok(Box::new(FilesystemSource {
            params,
            audit_jobs,
            baseline: std::sync::Mutex::new(None),
            layout: std::sync::Mutex::new(None),
            segment_baseline: std::sync::Mutex::new(None),
        }))
    }

    async fn open_destination(&self, params: &TargetParams) -> Result<Box<dyn Destination>> {
        let params: FilesystemParams = params.deserialize()?;
        dest::validate_destination_params(&params)?;
        Ok(Box::new(FilesystemDestination::new(params)))
    }
}

struct FilesystemSource {
    params: FilesystemParams,
    /// Threads the immutability audit hashes with.
    audit_jobs: usize,
    /// The tree the last fingerprint walked, handed to the analysis that
    /// follows it (the session fingerprints the source and analyzes it
    /// straight after): the plan describes exactly the tree the immutability
    /// baseline committed to, and the tree is walked once instead of twice.
    /// Every fingerprint still walks and reads the tree afresh.
    baseline: std::sync::Mutex<Option<FilesystemPlan>>,
    /// How the last layout cut the tree, for a segmented run.
    layout: std::sync::Mutex<Option<Arc<immutability::TreeLayout>>>,
    /// The segment whose tree its pre-transfer fingerprint walked, handed to
    /// its analysis — the per-segment twin of `baseline`.
    segment_baseline: std::sync::Mutex<Option<(u32, FilesystemPlan)>>,
}

impl FilesystemSource {
    fn current_layout(&self) -> Result<Arc<immutability::TreeLayout>> {
        self.layout
            .lock()
            .map_err(|_| BackupError::phase(Phase::Analyze, "filesystem layout lock poisoned"))?
            .clone()
            .ok_or_else(|| {
                BackupError::phase(Phase::Analyze, "filesystem run was not cut into segments")
            })
    }

    /// Cut the tree into segments of at most `per_segment` entries, unless it
    /// has at most `single_plan` and runs as one plan.
    async fn layout_with(
        &self,
        per_segment: usize,
        single_plan: usize,
    ) -> Result<Option<rb_core::module::SegmentLayout>> {
        let params = self.params.clone();
        let layout = blocking(Phase::Analyze, move || {
            immutability::scan_tree(&params, Some((per_segment, single_plan)))
        })
        .await?;
        let segments = u32::try_from(layout.bounds.len() + 1)
            .ok()
            .filter(|segments| *segments <= rb_core::plan::MAX_RUN_SEGMENTS)
            .ok_or_else(|| {
                BackupError::phase(
                    Phase::Analyze,
                    format!(
                        "filesystem tree {} needs {} segments of at most {per_segment} entries, \
                         more than the {} one run may have; back up its subdirectories as \
                         separate targets",
                        self.params.root,
                        layout.bounds.len() + 1,
                        rb_core::plan::MAX_RUN_SEGMENTS
                    ),
                )
            })?;
        let summary = rb_core::module::SegmentLayout {
            fingerprint: layout.fingerprint.clone(),
            segments,
            items: layout.files,
            bytes: layout.bytes,
        };
        if let Ok(mut current) = self.layout.lock() {
            *current = Some(Arc::new(layout));
        }
        Ok(Some(summary))
    }

    /// Walk and hash segment `index`.
    async fn walk_segment(&self, index: u32) -> Result<(String, FilesystemPlan)> {
        let layout = self.current_layout()?;
        let range = layout.range(index)?;
        let (params, jobs) = (self.params.clone(), self.audit_jobs);
        let progress = rb_core::progress::current()
            .filter(|progress| progress.stage() == rb_core::progress::Stage::Auditing);
        blocking(Phase::Analyze, move || {
            immutability::fingerprint_segment(&params, &layout, &range, jobs, progress.as_ref())
        })
        .await
    }
}

#[async_trait]
impl Source for FilesystemSource {
    async fn probe(&self) -> Result<()> {
        let params = self.params.clone();
        blocking(Phase::Connect, move || {
            walk::checked_root(&params, Phase::Connect).map(drop)
        })
        .await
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
        match baseline {
            Some(walked) => source::analyze_walked(&self.params, walked).await,
            None => source::analyze(&self.params).await,
        }
    }

    async fn stream_out(&self, plan: &BackupPlan, sink: &mut dyn ChunkSink) -> Result<()> {
        source::stream_out(&self.params, plan, sink, self.params.hot_backup).await
    }

    async fn fingerprint(&self) -> Result<String> {
        let (digest, walked) = immutability::fingerprint(&self.params, self.audit_jobs).await?;
        if let Ok(mut cached) = self.baseline.lock() {
            *cached = Some(walked);
        }
        Ok(digest)
    }

    async fn segment_layout(&self) -> Result<Option<rb_core::module::SegmentLayout>> {
        self.layout_with(
            rb_core::module::segment_items(),
            rb_core::module::single_plan_items(),
        )
        .await
    }

    async fn run_fingerprint(&self) -> Result<String> {
        let params = self.params.clone();
        Ok(blocking(Phase::Analyze, move || {
            immutability::scan_tree(&params, None)
        })
        .await?
        .fingerprint)
    }

    async fn segment_fingerprint(&self, index: u32) -> Result<String> {
        let (digest, walked) = self.walk_segment(index).await?;
        if let Ok(mut cached) = self.segment_baseline.lock() {
            *cached = Some((index, walked));
        }
        Ok(digest)
    }

    async fn analyze_segment(&self, index: u32) -> Result<BackupPlan> {
        let cached = self
            .segment_baseline
            .lock()
            .ok()
            .and_then(|mut cached| cached.take());
        let walked = match cached {
            Some((cached, walked)) if cached == index => walked,
            // A hot backup's segment is walked by its analysis alone, and
            // its contents are read once, by the transfer.
            _ if self.params.hot_backup => {
                let layout = self.current_layout()?;
                let range = layout.range(index)?;
                let params = self.params.clone();
                blocking(Phase::Analyze, move || {
                    immutability::walk_live_segment(&params, &layout, &range)
                })
                .await?
            }
            _ => self.walk_segment(index).await?.1,
        };
        source::analyze_walked(&self.params, walked).await
    }
}

struct FilesystemDestination {
    params: FilesystemParams,
    /// The ledger of a best-effort restore (`--dangerous-skip-verify`).
    failures: Option<rb_core::best_effort::Failures>,
}

impl FilesystemDestination {
    fn new(params: FilesystemParams) -> Self {
        Self {
            failures: params
                .dangerous_skip_verify
                .then(rb_core::best_effort::Failures::new),
            params,
        }
    }
}

#[async_trait]
impl Destination for FilesystemDestination {
    async fn probe(&self) -> Result<()> {
        let root = std::path::PathBuf::from(&self.params.root);
        blocking(Phase::Connect, move || dest::probe_root(&root)).await
    }

    fn max_carriers(&self) -> usize {
        32
    }

    fn accepts_hot_backup(&self) -> bool {
        self.params.hot_backup
    }

    fn best_effort(&self) -> Option<rb_core::best_effort::Failures> {
        self.failures.clone()
    }

    fn accepts_segments(&self) -> bool {
        // A segment's preflight, restore and read-back are scoped to its range
        // (`FilesystemPlan::range`); the root is emptied (`--overwrite`) for the
        // first segment only.
        true
    }

    async fn validate(&self, plan: &BackupPlan) -> Result<Preflight> {
        dest::validate(&self.params, plan).await
    }

    fn overwrite_target(&self) -> Option<OverwriteTarget> {
        dest::overwrite_target(&self.params)
    }

    async fn stream_in(&self, plan: &BackupPlan, src: &mut dyn ChunkSource) -> Result<()> {
        dest::stream_in(&self.params, plan, src, self.failures.as_ref()).await
    }

    async fn verify(
        &self,
        plan: &BackupPlan,
        evidence: &RestoreEvidence,
    ) -> Result<VerificationReport> {
        // A hot backup's skipped files, and what went with them, are not in
        // the copy: the read-back holds it to the rest.
        let (params, owned_plan, skipped) =
            (self.params.clone(), plan.clone(), evidence.skipped.clone());
        let restored = blocking(Phase::Verify, move || {
            let restored = dest::restored_plan(&params, &owned_plan, &skipped)?;
            dest::verify_metadata(&params, &restored)?;
            Ok(restored)
        })
        .await?;
        let mut verifier = VerificationSink::new(evidence);
        source::stream_out(&self.params, &restored, &mut verifier, false)
            .await
            .map_err(|error| {
                BackupError::phase_src(
                    Phase::Verify,
                    "read back restored filesystem contents",
                    error,
                )
            })?;
        verifier.finish().await?;
        verifier.report(if self.params.preserve_ownership {
            "filesystem requested metadata contract and file contents read back exactly"
        } else {
            "filesystem metadata except opted-out ownership and file contents read back exactly"
        })
    }
}

/// Register the filesystem module.
pub fn module() -> Arc<dyn BackupModule> {
    Arc::new(Module)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::collections::VecDeque;
    use std::fs;
    use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
    use std::path::{Path, PathBuf};
    use std::time::{SystemTime, UNIX_EPOCH};

    use async_trait::async_trait;
    use rb_core::channel::{ChunkEvent, ChunkSink, ChunkSource};
    use rb_core::verification::RestoreEvidence;

    use super::*;

    /// The reachability probe: a source root must be a directory; a
    /// destination root must be one, or be creatable under one.
    #[tokio::test]
    async fn probe_checks_the_root_before_any_transport() {
        let dir = tempdir("probe");
        let at = |path: &Path| TargetParams::from_value(serde_json::json!({ "root": path }));
        let missing = dir.join("missing");
        let file = dir.join("file");
        fs::write(&file, b"x").unwrap();

        let source = |path: &Path| {
            let params = at(path);
            async move { Module.open_source(&params).await.unwrap().probe().await }
        };
        let dest = |path: &Path| {
            let params = at(path);
            async move {
                Module
                    .open_destination(&params)
                    .await
                    .unwrap()
                    .probe()
                    .await
            }
        };

        source(&dir).await.unwrap();
        for bad in [&missing, &file] {
            let err = source(bad).await.expect_err("source probe must fail");
            assert!(err.to_string().contains("[Connect]"), "got: {err}");
        }

        dest(&dir).await.unwrap();
        dest(&missing).await.unwrap();
        for bad in [&file, &missing.join("deeper")] {
            let err = dest(bad).await.expect_err("destination probe must fail");
            assert!(err.to_string().contains("[Connect]"), "got: {err}");
        }
    }

    /// The capability probe must read the real effective set, uid 0 included.
    /// Root with `--cap-drop=CHOWN` is an ordinary container, and answering
    /// "root, therefore yes" made preflight approve a restore whose `fchownat`
    /// then failed with EPERM after the whole payload had already landed.
    #[test]
    fn root_without_the_capability_is_not_treated_as_having_it() {
        // CAP_CHOWN is bit 0, CAP_MKNOD bit 27.
        let with_chown = "Name:\tx\nCapEff:\t0000000000000001\n";
        let without = "Name:\tx\nCapEff:\t0000000000000000\n";
        let full = "Name:\tx\nCapEff:\t000001ffffffffff\n";
        assert_eq!(dest::capability_bits(with_chown), Some(1));
        assert_eq!(dest::capability_bits(without), Some(0));
        assert_eq!(
            dest::capability_bits(full).map(|bits| bits & (1 << 27) != 0),
            Some(true),
            "CAP_MKNOD must be read out of a full set"
        );
        assert_eq!(
            dest::capability_bits("Name:\tx\nThreads:\t1\n"),
            None,
            "a status without CapEff must say so, not answer zero"
        );
        assert_eq!(
            dest::capability_bits("CapEff:\tnot-hex\n"),
            None,
            "an unparsable mask must say so, not answer zero"
        );
    }

    #[derive(Default)]
    struct RecordingSink {
        chunks: Vec<(u32, u64, Vec<u8>)>,
        completed: Vec<(u32, u64, String)>,
        skipped: Vec<(u32, String)>,
        /// Every call, in order, for [`RecordingSink::events`].
        order: Vec<Recorded>,
        /// The destination restores best effort (`--dangerous-skip-verify`).
        best_effort: bool,
    }

    enum Recorded {
        Chunk(usize),
        End(usize),
        Skip(usize),
    }

    #[async_trait]
    impl ChunkSink for RecordingSink {
        async fn send_chunk(&mut self, id: u32, offset: u64, data: &[u8]) -> Result<()> {
            self.order.push(Recorded::Chunk(self.chunks.len()));
            self.chunks.push((id, offset, data.to_vec()));
            Ok(())
        }
        async fn finish_item(&mut self, id: u32, total: u64, digest: &str) -> Result<()> {
            self.order.push(Recorded::End(self.completed.len()));
            self.completed.push((id, total, digest.into()));
            Ok(())
        }
        async fn skip_item(&mut self, id: u32, reason: &str) -> Result<()> {
            self.order.push(Recorded::Skip(self.skipped.len()));
            self.skipped.push((id, reason.into()));
            Ok(())
        }
        async fn finish(&mut self) -> Result<()> {
            Ok(())
        }
        fn best_effort(&self) -> bool {
            self.best_effort
        }
    }

    impl RecordingSink {
        fn evidence(&self) -> RestoreEvidence {
            let item_blake3: BTreeMap<_, _> = self
                .completed
                .iter()
                .map(|(id, _, digest)| (*id, digest.clone()))
                .collect();
            RestoreEvidence {
                total_bytes: self.completed.iter().map(|(_, total, _)| total).sum(),
                payload_blake3: rb_core::channel::completion_digest(&item_blake3),
                item_blake3,
                skipped: self.skipped.iter().cloned().collect(),
            }
        }

        /// What the destination reads for what was recorded, in order.
        fn events(&self) -> VecDeque<ChunkEvent> {
            let mut events: VecDeque<ChunkEvent> = self
                .order
                .iter()
                .map(|recorded| match *recorded {
                    Recorded::Chunk(i) => ChunkEvent::Chunk {
                        item_id: self.chunks[i].0,
                        offset: self.chunks[i].1,
                        data: self.chunks[i].2.clone(),
                    },
                    Recorded::End(i) => ChunkEvent::ItemEnd {
                        item_id: self.completed[i].0,
                        total: self.completed[i].1,
                        blake3: self.completed[i].2.clone(),
                    },
                    Recorded::Skip(i) => ChunkEvent::ItemSkipped {
                        item_id: self.skipped[i].0,
                        reason: self.skipped[i].1.clone(),
                    },
                })
                .collect();
            events.push_back(ChunkEvent::End);
            events
        }
    }

    struct EventSource(VecDeque<ChunkEvent>);

    #[async_trait]
    impl ChunkSource for EventSource {
        async fn next(&mut self) -> Result<ChunkEvent> {
            Ok(self.0.pop_front().unwrap_or(ChunkEvent::End))
        }
    }

    fn tempdir(label: &str) -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "rb-filesystem-{label}-{}-{nonce}",
            std::process::id()
        ));
        fs::create_dir_all(&path).unwrap();
        path
    }

    fn params(root: &Path) -> FilesystemParams {
        FilesystemParams {
            root: root.display().to_string(),
            follow_symlinks: false,
            preserve_ownership: false,
            preserve_xattr: false,
            allow_atime_updates: false,
            overwrite: false,
            audit_jobs: None,
            hot_backup: false,
            dangerous_skip_verify: false,
        }
    }

    /// The overwrite is confirmed by the root exactly as configured, and the
    /// directory a relative root resolves to is shown next to it.
    #[test]
    fn overwrite_target_names_the_root_as_configured() {
        let root = tempdir("overwrite-target");
        let mut configured = params(&root);
        assert_eq!(dest::overwrite_target(&configured), None);
        configured.overwrite = true;
        let target = dest::overwrite_target(&configured).expect("overwrite is set");
        assert_eq!(target.confirm, root.display().to_string());
        assert!(target.effect.contains("DELETED"), "{}", target.effect);

        configured.root = "relative/restore".into();
        let relative = dest::overwrite_target(&configured).expect("overwrite is set");
        assert_eq!(relative.confirm, "relative/restore");
        let resolved = relative
            .identity
            .iter()
            .find(|(label, _)| label == "resolves to")
            .map(|(_, value)| value.clone())
            .expect("a relative root is resolved");
        assert!(resolved.starts_with('/') && resolved.ends_with("relative/restore"));
        fs::remove_dir_all(root).unwrap();
    }

    /// The whole-tree passes run on the blocking pool. On a single-threaded
    /// runtime a task spawned before the pass can only run while the pass is
    /// in flight if the pass yields; run inline, it finished first and every
    /// other task — the transport heartbeat among them — waited behind it.
    ///
    /// The one blocking thread is held until that other task has run, so the
    /// outcome does not depend on how fast the pass is: a pass on the pool
    /// cannot start before the task releases it, and a pass run inline finishes
    /// before the task gets its turn.
    #[test]
    fn tree_passes_leave_the_runtime_free() {
        tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap()
            .block_on(tree_passes_yield_to_other_tasks());
    }

    async fn tree_passes_yield_to_other_tasks() {
        let root = tempdir("off-runtime");
        for index in 0..64 {
            fs::write(root.join(format!("f{index}")), vec![7_u8; 64 * 1024]).unwrap();
        }
        let source = FilesystemSource {
            params: params(&root),
            audit_jobs: 1,
            baseline: std::sync::Mutex::new(None),
            layout: std::sync::Mutex::new(None),
            segment_baseline: std::sync::Mutex::new(None),
        };
        let plan = source.analyze().await.unwrap();
        for pass in ["fingerprint", "analyze", "stream_out"] {
            let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let flag = Arc::clone(&ran);
            let (release, held) = std::sync::mpsc::channel::<()>();
            let pool = tokio::task::spawn_blocking(move || {
                let _ = held.recv();
            });
            let other = tokio::spawn(async move {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
                let _ = release.send(());
            });
            match pass {
                "fingerprint" => {
                    source.fingerprint().await.unwrap();
                }
                "stream_out" => {
                    source
                        .stream_out(&plan, &mut RecordingSink::default())
                        .await
                        .unwrap();
                }
                _ => {
                    source.analyze().await.unwrap();
                }
            }
            assert!(
                ran.load(std::sync::atomic::Ordering::SeqCst),
                "{pass} held the runtime thread for its whole run"
            );
            other.await.unwrap();
            pool.await.unwrap();
        }
        fs::remove_dir_all(root).unwrap();
    }

    // --- the atime guard (I-IMMUT) ------------------------------------------

    #[test]
    fn noatime_open_succeeds_for_owner() {
        // The test process owns the file it just created, so `O_NOATIME` is
        // permitted and nothing falls back.
        let root = tempdir("noatime-owner");
        fs::write(root.join("f"), b"x").unwrap();
        let mut tree = crate::source::Tree::open(&root, false, Phase::Analyze).unwrap();
        assert!(tree.open_file("f").is_ok(), "owner open must succeed");
        fs::remove_dir_all(&root).ok();
    }

    fn root_fd(root: &Path) -> std::os::fd::OwnedFd {
        nix::fcntl::open(
            root,
            nix::fcntl::OFlag::O_RDONLY | nix::fcntl::OFlag::O_DIRECTORY,
            nix::sys::stat::Mode::empty(),
        )
        .unwrap()
    }

    #[test]
    fn noatime_eperm_is_refused_without_flag() {
        use std::os::fd::AsFd;
        let root = tempdir("noatime-eperm");
        let file = root.join("f");
        fs::write(&file, b"x").unwrap();
        let dir = root_fd(&root);
        let mut attempts = 0;
        let error = crate::source::NoAtimeReader::open_at_with(
            dir.as_fd(),
            std::ffi::OsStr::new("f"),
            &file,
            false,
            Phase::Analyze,
            |_, _, _| {
                attempts += 1;
                Err(nix::errno::Errno::EPERM)
            },
        )
        .expect_err("EPERM without the flag must fail the run");
        assert_eq!(attempts, 1, "the refusal must not retry without O_NOATIME");
        let text = error.to_string();
        assert!(text.contains("without updating its access time"), "{text}");
        assert!(text.contains("--allow-atime-updates"), "{text}");
        assert!(text.contains("[Analyze]"), "the caller's phase: {text}");
        fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn noatime_eperm_falls_back_with_flag() {
        use std::os::fd::AsFd;
        let root = tempdir("noatime-accepted");
        let file = root.join("f");
        fs::write(&file, b"payload").unwrap();
        let dir = root_fd(&root);
        let mut flags_seen = Vec::new();
        let reader = crate::source::NoAtimeReader::open_at_with(
            dir.as_fd(),
            std::ffi::OsStr::new("f"),
            &file,
            true,
            Phase::Transfer,
            |dir, name, flags| {
                flags_seen.push(flags);
                if flags.contains(nix::fcntl::OFlag::O_NOATIME) {
                    return Err(nix::errno::Errno::EPERM);
                }
                nix::fcntl::openat(dir, name, flags, nix::sys::stat::Mode::empty())
            },
        );
        let mut reader = reader.expect("the flag must allow the plain open");
        assert_eq!(flags_seen.len(), 2, "one O_NOATIME attempt, one fallback");
        assert!(!flags_seen[1].contains(nix::fcntl::OFlag::O_NOATIME));
        assert!(
            flags_seen[1].contains(nix::fcntl::OFlag::O_NOFOLLOW),
            "the fallback must keep refusing symlinks"
        );
        let mut buf = [0_u8; 16];
        assert_eq!(reader.fill(&mut buf).unwrap(), 7, "and the file reads");
        fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn allow_atime_updates_defaults_to_refusing() {
        // A plan or session file written before the flag existed must not
        // silently opt in.
        let params: FilesystemParams =
            serde_json::from_value(serde_json::json!({ "root": "/tmp" })).unwrap();
        assert!(!params.allow_atime_updates);
    }

    /// Set `path`'s access time three days back, its mtime untouched. Under
    /// `relatime` (the usual default) a read then moves the atime, where a
    /// fresh one — newer than mtime and ctime, younger than a day — would
    /// hide it.
    fn age_atime(path: &Path) {
        use nix::sys::stat::{utimensat, UtimensatFlags};
        use nix::sys::time::TimeSpec;
        let aged = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
            - 3 * 86_400;
        utimensat(
            nix::fcntl::AT_FDCWD,
            path,
            &TimeSpec::new(aged as i64, 0),
            &TimeSpec::UTIME_OMIT,
            UtimensatFlags::NoFollowSymlink,
        )
        .unwrap();
    }

    fn atime_of(path: &Path) -> (i64, i64) {
        let meta = fs::symlink_metadata(path).unwrap();
        (meta.atime(), meta.atime_nsec())
    }

    /// T-FS-ATIME for directories: the walk lists every directory of the tree
    /// on each source pass, and must leave their access times — and the
    /// files' — exactly as it found them. A control directory listed the
    /// plain way proves the filesystem records directory reads at all; on a
    /// `noatime` mount there is nothing to observe and the check says so.
    #[test]
    fn the_walk_leaves_directory_access_times_alone() {
        let root = tempdir("walk-atime");
        fs::create_dir_all(root.join("a/b")).unwrap();
        fs::create_dir(root.join("c")).unwrap();
        fs::write(root.join("a/b/file"), b"x").unwrap();
        let control = tempdir("walk-atime-control");
        let watched = [
            root.clone(),
            root.join("a"),
            root.join("a/b"),
            root.join("c"),
            root.join("a/b/file"),
        ];
        for path in watched.iter().chain([&control]) {
            age_atime(path);
        }
        let before: Vec<_> = watched.iter().map(|path| atime_of(path)).collect();

        let plan = crate::walk::collect(&root, crate::walk::Atime::Preserve, false).unwrap();
        assert_eq!(plan.entries.len(), 4, "a, a/b, a/b/file, c");
        let after: Vec<_> = watched.iter().map(|path| atime_of(path)).collect();

        let control_before = atime_of(&control);
        fs::read_dir(&control).unwrap().for_each(drop);
        if atime_of(&control) == control_before {
            eprintln!("this filesystem does not record directory reads (noatime?): nothing to see");
        } else {
            assert_eq!(
                before, after,
                "listing the tree moved an access time a plain listing would"
            );
        }
        fs::remove_dir_all(&root).ok();
        fs::remove_dir_all(&control).ok();
    }

    /// A directory the kernel will not open with `O_NOATIME` gets the same
    /// treatment as such a file: refused by default, listed the plain way
    /// (warned) under `--allow-atime-updates`, and the destination's own
    /// read-back never asks for `O_NOATIME` at all.
    #[test]
    fn a_foreign_directory_is_refused_unless_atime_updates_are_accepted() {
        use crate::walk::{list_names, Atime};
        use nix::fcntl::OFlag;
        let root = tempdir("foreign-dir");
        fs::write(root.join("x"), b"").unwrap();
        fs::create_dir(root.join("y")).unwrap();
        let foreign = |seen: &mut Vec<OFlag>, path: &Path, flags: OFlag| {
            seen.push(flags);
            if flags.contains(OFlag::O_NOATIME) {
                return Err(nix::errno::Errno::EPERM);
            }
            nix::fcntl::open(path, flags, nix::sys::stat::Mode::empty())
        };

        let mut seen = Vec::new();
        let error = list_names(&root, true, Atime::Preserve, |p, f| {
            foreign(&mut seen, p, f)
        })
        .expect_err("EPERM without the flag must fail the run");
        assert_eq!(
            seen.len(),
            1,
            "the refusal must not retry without O_NOATIME"
        );
        let text = error.to_string();
        assert!(text.contains("without updating its access time"), "{text}");
        assert!(text.contains("--allow-atime-updates"), "{text}");

        let mut seen = Vec::new();
        let names = list_names(&root, true, Atime::Accept, |p, f| foreign(&mut seen, p, f))
            .expect("the flag must allow the plain listing");
        assert_eq!(names, ["x", "y"], "sorted, without . and ..");
        assert_eq!(seen.len(), 2, "one O_NOATIME attempt, one fallback");
        assert!(!seen[1].contains(OFlag::O_NOATIME));
        assert!(
            seen[1].contains(OFlag::O_NOFOLLOW),
            "the fallback must keep refusing symlinks"
        );

        let mut seen = Vec::new();
        list_names(&root, true, Atime::Ignore, |p, f| foreign(&mut seen, p, f))
            .expect("the destination lists its own tree");
        assert_eq!(seen.len(), 1);
        assert!(!seen[0].contains(OFlag::O_NOATIME));
        fs::remove_dir_all(&root).ok();
    }

    /// A directory swapped for a symlink after its parent was listed is
    /// refused, not followed out of the root; the root itself may be a
    /// symlink the operator named.
    #[test]
    fn a_directory_swapped_for_a_symlink_is_not_listed() {
        use crate::walk::{list_names, Atime};
        let root = tempdir("swapped-dir");
        let outside = tempdir("swapped-dir-outside");
        fs::write(outside.join("secret"), b"s").unwrap();
        std::os::unix::fs::symlink(&outside, root.join("d")).unwrap();
        let error = list_names(&root.join("d"), true, Atime::Preserve, |p, f| {
            nix::fcntl::open(p, f, nix::sys::stat::Mode::empty())
        })
        .expect_err("a symlink is not a directory to list");
        assert!(
            error.to_string().contains("no longer a directory"),
            "{error}"
        );

        let named = tempdir("swapped-dir-named").join("root-link");
        std::os::unix::fs::symlink(&outside, &named).unwrap();
        let plan = crate::walk::collect(&named, crate::walk::Atime::Preserve, false)
            .expect("an operator-named symlinked root is walked");
        assert_eq!(plan.entries.len(), 1);
        fs::remove_dir_all(&root).ok();
        fs::remove_dir_all(&outside).ok();
        fs::remove_dir_all(named.parent().unwrap()).ok();
    }

    fn fixture(root: &Path) {
        fs::create_dir(root.join("nested")).unwrap();
        let data: Vec<u8> = (0..(64 * 1024 + 19)).map(|n| (n % 251) as u8).collect();
        fs::write(root.join("nested/data.bin"), data).unwrap();
        fs::set_permissions(
            root.join("nested/data.bin"),
            fs::Permissions::from_mode(0o4640),
        )
        .unwrap();
        std::os::unix::fs::symlink("nested/data.bin", root.join("data-link")).unwrap();
        fs::hard_link(root.join("nested/data.bin"), root.join("data-hardlink")).unwrap();
        fs::write(root.join("empty"), []).unwrap();
    }

    #[tokio::test]
    async fn analyze_and_stream_are_complete_and_chunked() {
        let root = tempdir("source");
        fixture(&root);
        let source = FilesystemSource {
            params: params(&root),
            audit_jobs: 1,
            baseline: std::sync::Mutex::new(None),
            layout: std::sync::Mutex::new(None),
            segment_baseline: std::sync::Mutex::new(None),
        };
        let plan = source.analyze().await.unwrap();
        let payload: FilesystemPlan = serde_json::from_value(plan.payload.clone()).unwrap();
        assert!(payload
            .entries
            .iter()
            .any(|entry| entry.kind == "dir" && entry.path == "nested"));
        assert!(payload
            .entries
            .iter()
            .any(|entry| entry.kind == "symlink" && entry.path == "data-link"));
        assert!(payload.entries.iter().any(|entry| entry.kind == "hardlink"));
        assert_eq!(plan.items.len(), 2, "only unique regular files carry bytes");
        let mut sink = RecordingSink::default();
        source.stream_out(&plan, &mut sink).await.unwrap();
        // 64 KiB + 19 bytes travels as one chunk: the reader fills whole wire
        // chunks instead of sending each read.
        assert_eq!(sink.chunks.len(), 1, "one non-empty file, one chunk");
        assert_eq!(sink.completed.len(), 2);
        assert_eq!(
            sink.completed
                .iter()
                .map(|(_, total, _)| total)
                .sum::<u64>(),
            64 * 1024 + 19
        );
        fs::remove_dir_all(root).unwrap();
    }

    // --- source reads: chunking and the tree changing under them ------------

    async fn plan_of(root: &Path) -> (FilesystemSource, BackupPlan) {
        let source = FilesystemSource {
            params: params(root),
            audit_jobs: 1,
            baseline: std::sync::Mutex::new(None),
            layout: std::sync::Mutex::new(None),
            segment_baseline: std::sync::Mutex::new(None),
        };
        let plan = source.analyze().await.unwrap();
        (source, plan)
    }

    /// Stream with a deadline: a regression that blocks (a FIFO open waiting
    /// for a writer) must fail the test, not hang it.
    async fn stream(source: &FilesystemSource, plan: &BackupPlan) -> (RecordingSink, Result<()>) {
        let mut sink = RecordingSink::default();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            source.stream_out(plan, &mut sink),
        )
        .await
        .expect("stream_out must not block");
        (sink, result)
    }

    fn streamed_bytes(sink: &RecordingSink) -> Vec<u8> {
        sink.chunks
            .iter()
            .flat_map(|(_, _, bytes)| bytes.iter().copied())
            .collect()
    }

    #[tokio::test]
    async fn a_large_file_streams_in_full_wire_chunks() {
        use rb_core::wire::CHUNK_SIZE;
        let root = tempdir("full-chunks");
        let data: Vec<u8> = (0..(2 * CHUNK_SIZE + CHUNK_SIZE / 2))
            .map(|n| (n % 253) as u8)
            .collect();
        fs::write(root.join("big"), &data).unwrap();
        let (source, plan) = plan_of(&root).await;
        let (sink, result) = stream(&source, &plan).await;
        result.unwrap();
        let shape: Vec<(u64, usize)> = sink
            .chunks
            .iter()
            .map(|(_, offset, bytes)| (*offset, bytes.len()))
            .collect();
        assert_eq!(
            shape,
            [
                (0, CHUNK_SIZE),
                (CHUNK_SIZE as u64, CHUNK_SIZE),
                (2 * CHUNK_SIZE as u64, CHUNK_SIZE / 2)
            ]
        );
        assert_eq!(streamed_bytes(&sink), data);
        assert_eq!(
            sink.completed,
            [(
                1,
                data.len() as u64,
                blake3::hash(&data).to_hex().to_string()
            )]
        );
        fs::remove_dir_all(root).ok();
    }

    /// A file that grows after the walk (a live log) is refused at the first
    /// byte past its planned size, not after streaming however much it grew.
    #[tokio::test]
    async fn a_growing_file_is_refused_before_its_extra_bytes_are_sent() {
        let root = tempdir("grows");
        fs::write(root.join("log"), b"0123456789").unwrap();
        let (source, plan) = plan_of(&root).await;
        fs::write(root.join("log"), vec![b'x'; 3 * 1024 * 1024]).unwrap();
        let (sink, result) = stream(&source, &plan).await;
        let error = result.expect_err("a grown file must be refused");
        assert!(
            error.to_string().contains("grew while streaming"),
            "{error}"
        );
        assert!(error.to_string().contains("[Transfer]"), "{error}");
        assert!(
            streamed_bytes(&sink).len() <= 10,
            "nothing past the planned size may be sent"
        );
        fs::remove_dir_all(root).ok();
    }

    /// The walk records a regular file; a symlink swapped in before the read
    /// must not stream its target — a file outside the declared root.
    #[tokio::test]
    async fn a_file_swapped_for_a_symlink_is_never_followed() {
        let root = tempdir("swap-file");
        let outside = tempdir("swap-file-outside");
        fs::write(outside.join("secret"), b"SECRET").unwrap();
        fs::write(root.join("f"), b"public").unwrap();
        let (source, plan) = plan_of(&root).await;
        fs::remove_file(root.join("f")).unwrap();
        std::os::unix::fs::symlink(outside.join("secret"), root.join("f")).unwrap();
        let (sink, result) = stream(&source, &plan).await;
        let error = result.expect_err("a swapped-in symlink must be refused");
        assert!(
            error.to_string().contains("no longer a regular file"),
            "{error}"
        );
        assert!(sink.chunks.is_empty(), "the link target must not be read");
        fs::remove_dir_all(root).ok();
        fs::remove_dir_all(outside).ok();
    }

    /// The same through a directory on the path: `root.join(path)` would
    /// follow `a -> /outside` and stream `/outside/f`.
    #[tokio::test]
    async fn a_directory_swapped_for_a_symlink_is_never_followed() {
        let root = tempdir("swap-dir");
        let outside = tempdir("swap-dir-outside");
        fs::write(outside.join("f"), b"SECRET").unwrap();
        fs::create_dir(root.join("a")).unwrap();
        fs::write(root.join("a/f"), b"public").unwrap();
        let (source, plan) = plan_of(&root).await;
        fs::rename(root.join("a"), root.join("a.orig")).unwrap();
        std::os::unix::fs::symlink(&outside, root.join("a")).unwrap();
        let (sink, result) = stream(&source, &plan).await;
        let error = result.expect_err("a swapped-in directory link must be refused");
        assert!(
            error.to_string().contains("no longer a regular file"),
            "{error}"
        );
        assert!(error.to_string().contains("a/f"), "the path: {error}");
        assert!(
            sink.chunks.is_empty(),
            "nothing outside the root may be read"
        );
        fs::remove_dir_all(root).ok();
        fs::remove_dir_all(outside).ok();
    }

    /// A FIFO swapped in for a file would block a plain `open` until some
    /// writer appeared — forever, holding the run.
    #[tokio::test]
    async fn a_file_swapped_for_a_fifo_is_refused_without_blocking() {
        let root = tempdir("swap-fifo");
        fs::write(root.join("f"), b"data").unwrap();
        let (source, plan) = plan_of(&root).await;
        fs::remove_file(root.join("f")).unwrap();
        nix::unistd::mkfifo(
            &root.join("f"),
            nix::sys::stat::Mode::from_bits_truncate(0o600),
        )
        .unwrap();
        let (sink, result) = stream(&source, &plan).await;
        let error = result.expect_err("a FIFO in place of a file must be refused");
        assert!(
            error.to_string().contains("no longer a regular file"),
            "{error}"
        );
        assert!(sink.chunks.is_empty());
        fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn a_vanished_file_names_its_path_and_phase() {
        let root = tempdir("vanished");
        fs::create_dir(root.join("d")).unwrap();
        fs::write(root.join("d/gone"), b"data").unwrap();
        let (source, plan) = plan_of(&root).await;
        fs::remove_file(root.join("d/gone")).unwrap();
        let (_, result) = stream(&source, &plan).await;
        let error = result
            .expect_err("a vanished file must fail the run")
            .to_string();
        assert!(error.contains("d/gone"), "{error}");
        assert!(error.contains("[Transfer]"), "{error}");
        fs::remove_dir_all(root).ok();
    }

    /// The sink's failure is the run's error, and the reader thread — which
    /// may be blocked on the full channel — is stopped and joined before
    /// `stream_out` returns.
    #[tokio::test]
    async fn a_failed_sink_stops_the_reader_and_reports_its_own_error() {
        struct FailingSink;
        #[async_trait]
        impl ChunkSink for FailingSink {
            async fn send_chunk(&mut self, _: u32, _: u64, _: &[u8]) -> Result<()> {
                Err(BackupError::phase(Phase::Transfer, "sink is gone"))
            }
            async fn finish_item(&mut self, _: u32, _: u64, _: &str) -> Result<()> {
                Ok(())
            }
            async fn finish(&mut self) -> Result<()> {
                Ok(())
            }
        }
        let root = tempdir("failing-sink");
        for index in 0..32 {
            fs::write(root.join(format!("f{index:02}")), vec![1_u8; 300 * 1024]).unwrap();
        }
        let (source, plan) = plan_of(&root).await;
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            source.stream_out(&plan, &mut FailingSink),
        )
        .await
        .expect("a failed sink must stop the reader, not wait on it")
        .expect_err("the sink's failure must fail the stream");
        assert!(error.to_string().contains("sink is gone"), "{error}");
        fs::remove_dir_all(root).ok();
    }

    // --- destination TOCTOU (§ 5.4) -----------------------------------------

    /// `create_dir_all` follows a symlink that points at a directory and calls
    /// it an existing directory. One planted between the emptiness check and
    /// directory creation would therefore redirect the whole restore outside
    /// the declared root.
    #[tokio::test]
    async fn a_planted_symlink_directory_is_refused_during_restore() {
        let destination_root = tempdir("toctou-destination");
        let outside = tempdir("toctou-outside");
        std::os::unix::fs::symlink(&outside, destination_root.join("a")).unwrap();
        let payload = FilesystemPlan {
            root: destination_root.display().to_string(),
            entries: vec![
                entry("a", "dir", 0o040_755),
                entry("a/f.txt", "file", 0o100_644),
            ],
            total_bytes: 0,
            ownership_note: String::new(),
            range: None,
            context: Vec::new(),
        };
        let error = crate::dest::create_directories(&destination_root, &payload)
            .expect_err("a symlink in place of a planned directory must be refused");
        assert!(
            matches!(
                &error,
                rb_core::error::BackupError::Phase {
                    phase: Phase::Apply,
                    ..
                }
            ),
            "the refusal must be Apply-phase: {error:?}"
        );
        assert!(
            error.to_string().contains("replaced by a symlink"),
            "unexpected error: {error}"
        );
        assert!(
            fs::read_dir(&outside).unwrap().next().is_none(),
            "nothing may have been created through the link"
        );
        fs::remove_dir_all(&destination_root).ok();
        fs::remove_dir_all(&outside).ok();
    }

    /// And the same for the root itself: a symlinked destination root would
    /// redirect every path under it.
    #[tokio::test]
    async fn a_symlink_destination_root_is_refused() {
        let parent = tempdir("toctou-root");
        let real = parent.join("real");
        fs::create_dir_all(&real).unwrap();
        let link = parent.join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let error = crate::dest::create_destination_root(&link)
            .expect_err("a symlinked destination root must be refused");
        assert!(
            matches!(
                &error,
                rb_core::error::BackupError::Phase {
                    phase: Phase::Validate,
                    ..
                }
            ),
            "the refusal must be Validate-phase: {error:?}"
        );
        assert!(
            error.to_string().contains("destination root is a symlink"),
            "unexpected error: {error}"
        );
        // A real, absent root is still created.
        let fresh = parent.join("fresh");
        crate::dest::create_destination_root(&fresh).unwrap();
        assert!(fs::symlink_metadata(&fresh).unwrap().is_dir());
        fs::remove_dir_all(&parent).ok();
    }

    // --- special files (§ 5.1) ----------------------------------------------

    /// A FIFO is a node, not a stream: nothing is read from it, and what has to
    /// survive is the node plus its mode and mtime.
    #[tokio::test]
    async fn a_fifo_roundtrips_with_mode_and_mtime() {
        let source_root = tempdir("fifo-source");
        let destination_root = tempdir("fifo-destination");
        let pipe = source_root.join("pipe");
        nix::unistd::mkfifo(&pipe, nix::sys::stat::Mode::from_bits_truncate(0o640)).unwrap();
        // mkfifo(2) applies the umask, so state the mode instead of assuming it.
        fs::set_permissions(&pipe, fs::Permissions::from_mode(0o640)).unwrap();
        let source_meta = fs::symlink_metadata(&pipe).unwrap();

        let source = FilesystemSource {
            params: params(&source_root),
            audit_jobs: 1,
            baseline: std::sync::Mutex::new(None),
            layout: std::sync::Mutex::new(None),
            segment_baseline: std::sync::Mutex::new(None),
        };
        let plan = source.analyze().await.unwrap();
        let payload = crate::source::payload(&plan, Phase::Analyze).unwrap();
        let entry = payload
            .entries
            .iter()
            .find(|entry| entry.path == "pipe")
            .expect("the FIFO must be in the plan");
        assert_eq!(entry.kind, "fifo");
        assert_eq!(entry.size, 0);
        assert!(entry.rdev.is_none(), "a FIFO has no device number");
        assert!(plan.items.is_empty(), "a FIFO carries no data item");

        let mut sink = RecordingSink::default();
        source.stream_out(&plan, &mut sink).await.unwrap();
        assert!(sink.chunks.is_empty());
        let evidence = sink.evidence();

        let destination = FilesystemDestination::new(params(&destination_root));
        destination
            .stream_in(&plan, &mut EventSource(VecDeque::from([ChunkEvent::End])))
            .await
            .unwrap();
        destination.verify(&plan, &evidence).await.unwrap();

        let restored = fs::symlink_metadata(destination_root.join("pipe")).unwrap();
        assert!(
            restored.file_type().is_fifo(),
            "the node must still be a FIFO"
        );
        assert_eq!(restored.mode() & 0o7777, 0o640);
        assert_eq!(restored.mtime(), source_meta.mtime());
        assert_eq!(restored.mtime_nsec(), source_meta.mtime_nsec());
        fs::remove_dir_all(&source_root).ok();
        fs::remove_dir_all(&destination_root).ok();
    }

    /// A unix socket only exists while a process holds it bound. Recreating the
    /// inode would certify something the source does not have, so the run is
    /// refused while analyzing rather than restored as a dead node.
    #[tokio::test]
    async fn a_unix_socket_is_refused_at_analyze() {
        let root = tempdir("socket-source");
        let listener = std::os::unix::net::UnixListener::bind(root.join("sock")).unwrap();
        let source = FilesystemSource {
            params: params(&root),
            audit_jobs: 1,
            baseline: std::sync::Mutex::new(None),
            layout: std::sync::Mutex::new(None),
            segment_baseline: std::sync::Mutex::new(None),
        };
        let error = source
            .analyze()
            .await
            .expect_err("a unix socket must not be planned");
        assert!(
            matches!(
                &error,
                rb_core::error::BackupError::Phase {
                    phase: Phase::Analyze,
                    ..
                }
            ),
            "the refusal must be Analyze-phase: {error:?}"
        );
        assert!(
            error.to_string().contains("unix socket"),
            "the message must say what was refused: {error}"
        );
        drop(listener);
        fs::remove_dir_all(&root).ok();
    }

    /// Device nodes are the one kind whose creation needs a capability, and a
    /// destination without it has to say so at preflight.
    #[tokio::test]
    async fn device_entries_need_cap_mknod_at_validate() {
        let destination_root = tempdir("mknod-destination");
        let mut device = entry("null", "chardev", 0o020_666);
        device.rdev = Some(259);
        let plan = hostile_plan(&destination_root, vec![device]);
        let without_mknod = crate::dest::Capabilities {
            chown: true,
            mknod: false,
        };
        let report =
            crate::dest::validate_with(&params(&destination_root), &plan, without_mknod).unwrap();
        assert!(!report.ok, "a device node without CAP_MKNOD must not pass");
        let check = report
            .checks
            .iter()
            .find(|check| check.name == "special_files")
            .expect("the special_files check must be reported");
        assert!(!check.passed);
        assert!(
            check.detail.contains("CAP_MKNOD"),
            "the operator has to learn what is missing: {}",
            check.detail
        );

        let with_mknod = crate::dest::Capabilities {
            chown: true,
            mknod: true,
        };
        let report =
            crate::dest::validate_with(&params(&destination_root), &plan, with_mknod).unwrap();
        assert!(report.ok, "with the capability the same plan is restorable");
        fs::remove_dir_all(&destination_root).ok();
    }

    /// Device number and kind belong together: a device entry without one, or a
    /// non-device entry carrying one, describes something this build cannot
    /// reproduce.
    #[tokio::test]
    async fn device_entry_without_rdev_is_rejected() {
        let destination_root = tempdir("rdev-destination");
        let plan = hostile_plan(
            &destination_root,
            vec![entry("null", "blockdev", 0o060_600)],
        );
        let destination = FilesystemDestination::new(params(&destination_root));
        let error = destination
            .validate(&plan)
            .await
            .expect_err("a device entry without a device number must be refused");
        assert!(
            error.to_string().contains("device number"),
            "unexpected error: {error}"
        );

        let mut file = entry("f", "file", 0o100_644);
        file.rdev = Some(259);
        let plan = hostile_plan(&destination_root, vec![file]);
        let error = destination
            .validate(&plan)
            .await
            .expect_err("a plain file must not carry a device number");
        assert!(
            error.to_string().contains("must not carry a device number"),
            "unexpected error: {error}"
        );
        fs::remove_dir_all(&destination_root).ok();
    }

    /// The new kinds widen the allowlist; they do not remove it.
    #[tokio::test]
    async fn unknown_entry_kind_is_still_rejected() {
        let destination_root = tempdir("kind-destination");
        let plan = hostile_plan(&destination_root, vec![entry("w", "whiteout", 0o100_644)]);
        let destination = FilesystemDestination::new(params(&destination_root));
        let error = destination
            .validate(&plan)
            .await
            .expect_err("an unknown kind must be refused");
        assert!(
            error.to_string().contains("unknown filesystem entry kind"),
            "unexpected error: {error}"
        );
        fs::remove_dir_all(&destination_root).ok();
    }

    /// A plan written before device nodes existed has no `rdev` field at all,
    /// and must still deserialize — the destination is allowed to be newer than
    /// the source.
    #[test]
    fn older_plan_without_rdev_deserializes() {
        let older = r#"{"path":"f","kind":"file","size":3,"mode":33188,"uid":0,"gid":0,
                        "mtime":1,"mtime_nsec":0,"target":null,"hardlink_to":null,"xattrs":{}}"#;
        let entry: FilesystemEntry = serde_json::from_str(older).unwrap();
        assert_eq!(entry.path, "f");
        assert!(entry.rdev.is_none());
    }

    /// Build a plan whose payload is exactly `entries`, with no data items.
    fn hostile_plan(root: &Path, entries: Vec<FilesystemEntry>) -> BackupPlan {
        let payload = FilesystemPlan {
            root: root.display().to_string(),
            entries,
            total_bytes: 0,
            ownership_note: String::new(),
            range: None,
            context: Vec::new(),
        };
        BackupPlan {
            format_version: rb_core::plan::PLAN_FORMAT_VERSION,
            module: "filesystem".into(),
            mode: rb_core::plan::BackupMode::Copy1to1,
            created_at: "1970-01-01T00:00:00Z".into(),
            source_summary: "hostile".into(),
            items: Vec::new(),
            estimated_bytes: 0,
            integrity: rb_core::plan::IntegritySpec::default(),
            payload: serde_json::to_value(payload).unwrap(),
            segment: None,
        }
    }

    fn entry(path: &str, kind: &str, mode: u32) -> FilesystemEntry {
        FilesystemEntry {
            path: path.into(),
            kind: kind.into(),
            size: 0,
            mode,
            uid: 0,
            gid: 0,
            mtime: 0,
            mtime_nsec: 0,
            target: None,
            hardlink_to: None,
            rdev: None,
            xattrs: BTreeMap::new(),
        }
    }

    /// A plan that plants a symlink at a path and then declares a FILE at the
    /// same path must never reach `chmod`: the mode would be applied to the
    /// link's target, i.e. to an arbitrary file outside the destination root,
    /// with setuid bits included, on a restore that runs as root.
    #[tokio::test]
    async fn a_plan_cannot_chmod_through_a_planted_symlink() {
        let destination_root = tempdir("symlink-chmod-destination");
        let victim_dir = tempdir("symlink-chmod-victim");
        let victim = victim_dir.join("victim");
        fs::write(&victim, b"untouched").unwrap();
        fs::set_permissions(&victim, fs::Permissions::from_mode(0o600)).unwrap();

        let mut link = entry("x", "symlink", 0o120_777);
        link.target = Some(victim.display().to_string());
        let plan = hostile_plan(&destination_root, vec![link, entry("x", "file", 0o104_777)]);

        let destination = FilesystemDestination::new(params(&destination_root));
        let mut source = EventSource(VecDeque::from([ChunkEvent::End]));
        let error = destination
            .stream_in(&plan, &mut source)
            .await
            .expect_err("a duplicate plan path must be refused");
        assert!(
            error
                .to_string()
                .contains("duplicate filesystem plan entry"),
            "unexpected error: {error}"
        );

        assert_eq!(
            fs::symlink_metadata(&victim).unwrap().permissions().mode() & 0o7777,
            0o600,
            "the victim's mode must be untouched"
        );
        assert_eq!(fs::read(&victim).unwrap(), b"untouched");
        let _ = fs::remove_dir_all(&destination_root);
        let _ = fs::remove_dir_all(&victim_dir);
    }

    /// A plan whose non-directory entry is an ancestor of another entry must be
    /// refused up front: the restore materialises ancestors as real directories
    /// before it ever looks at the entry that claims the same path, so the run
    /// used to die mid-apply on an unlink of a non-empty directory and leave
    /// stray directories behind instead of rejecting the plan.
    #[tokio::test]
    async fn a_non_directory_entry_may_not_be_an_ancestor_of_another() {
        let destination_root = tempdir("ancestor-kind-destination");
        let mut link = entry("x", "symlink", 0o120_777);
        link.target = Some("/etc/shadow".to_string());
        let plan = hostile_plan(
            &destination_root,
            vec![link, entry("x/sub", "dir", 0o040_755)],
        );

        let destination = FilesystemDestination::new(params(&destination_root));
        let mut source = EventSource(VecDeque::from([ChunkEvent::End]));
        let error = destination
            .stream_in(&plan, &mut source)
            .await
            .expect_err("an entry under a symlink must be refused");
        assert!(
            error.to_string().contains("is an ancestor of"),
            "unexpected error: {error}"
        );
        assert!(
            !destination_root.join("x").exists(),
            "the refused plan must not have created anything"
        );
        let _ = fs::remove_dir_all(&destination_root);
    }

    /// A hardlink must name a regular file the same plan restores. `link(2)` not
    /// dereferencing a symlink source is Linux behaviour, not a guarantee, and
    /// nothing later in the restore re-checks what the target actually is.
    #[tokio::test]
    async fn a_hardlink_must_name_a_file_in_the_plan() {
        let destination_root = tempdir("hardlink-kind-destination");
        let mut link = entry("victim-link", "symlink", 0o120_777);
        link.target = Some("/etc/shadow".to_string());
        let mut hard = entry("copy", "hardlink", 0o100_644);
        hard.hardlink_to = Some("victim-link".to_string());
        let plan = hostile_plan(&destination_root, vec![link, hard]);

        let destination = FilesystemDestination::new(params(&destination_root));
        let mut source = EventSource(VecDeque::from([ChunkEvent::End]));
        let error = destination
            .stream_in(&plan, &mut source)
            .await
            .expect_err("a hardlink onto a symlink entry must be refused");
        assert!(
            error.to_string().contains("not a file"),
            "unexpected error: {error}"
        );

        let mut dangling = entry("orphan", "hardlink", 0o100_644);
        dangling.hardlink_to = Some("absent".to_string());
        let plan = hostile_plan(&destination_root, vec![dangling]);
        let mut source = EventSource(VecDeque::from([ChunkEvent::End]));
        let error = destination
            .stream_in(&plan, &mut source)
            .await
            .expect_err("a hardlink to an absent entry must be refused");
        assert!(
            error.to_string().contains("does not contain"),
            "unexpected error: {error}"
        );
        let _ = fs::remove_dir_all(&destination_root);
    }

    /// The source's real mode is applied in a single pass after every item has
    /// streamed, so whatever a restored file is created with is its mode for the
    /// rest of the run. Creating at the OS default published a file destined to
    /// be 0o600 as 0o644 for that whole window; it must start owner-only and be
    /// widened later, never the other way round. The same holds for the
    /// directories the restore creates on the way.
    #[test]
    fn a_restored_file_and_its_parents_start_owner_only() {
        let root = tempdir("private-until-applied");
        let active = crate::dest::ActiveFile::open(&root, 1, "nested/deep/secret.key")
            .expect("open the restored file");

        let file_mode = fs::symlink_metadata(root.join("nested/deep/secret.key"))
            .expect("the restored file exists")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            file_mode,
            crate::dest::OWNER_ONLY_FILE,
            "a restored file must not be readable by anyone else before its mode is applied"
        );

        for parent in ["nested", "nested/deep"] {
            let mode = fs::symlink_metadata(root.join(parent))
                .expect("the parent directory exists")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(
                mode,
                crate::dest::OWNER_ONLY_DIR,
                "parent {parent} must not be traversable by anyone else yet"
            );
        }

        drop(active);
        let _ = fs::remove_dir_all(&root);
    }

    /// The mode application itself must be no-follow, independently of the
    /// plan-level guards above: a symlink at the target path fails the open
    /// rather than re-permissioning whatever it points at.
    #[test]
    fn chmod_never_follows_a_symlink() {
        let root = tempdir("nofollow");
        let victim = root.join("victim");
        fs::write(&victim, b"untouched").unwrap();
        fs::set_permissions(&victim, fs::Permissions::from_mode(0o600)).unwrap();
        let planted = root.join("planted");
        std::os::unix::fs::symlink(&victim, &planted).unwrap();

        let error = crate::dest::chmod_no_follow(&planted, &entry("planted", "file", 0o104_777))
            .expect_err("chmod through a symlink must fail");
        assert!(
            error.to_string().to_lowercase().contains("symbolic link"),
            "unexpected error: {error}"
        );
        assert_eq!(
            fs::symlink_metadata(&victim).unwrap().permissions().mode() & 0o7777,
            0o600,
            "the victim's mode must be untouched"
        );
        assert_eq!(fs::read(&victim).unwrap(), b"untouched");

        // A real file at the path is still chmod'd exactly.
        let real = root.join("real");
        fs::write(&real, b"x").unwrap();
        crate::dest::chmod_no_follow(&real, &entry("real", "file", 0o104_755)).unwrap();
        assert_eq!(
            fs::metadata(&real).unwrap().permissions().mode() & 0o7777,
            0o4755
        );
        let _ = fs::remove_dir_all(&root);
    }

    /// The destination refuses to restore into a non-empty root, so a plan can
    /// never act on state it did not create.
    #[tokio::test]
    async fn a_non_empty_destination_is_refused() {
        let destination_root = tempdir("non-empty-destination");
        fs::write(destination_root.join("pre-existing"), b"x").unwrap();
        let mut plan = hostile_plan(&destination_root, vec![entry("f", "file", 0o100_644)]);
        plan.items = vec![item(1, "f", 0)];
        let destination = FilesystemDestination::new(params(&destination_root));
        let mut source = EventSource(VecDeque::from([ChunkEvent::End]));
        let error = destination
            .stream_in(&plan, &mut source)
            .await
            .expect_err("a non-empty destination must be refused");
        assert!(
            error.to_string().contains("must be empty"),
            "unexpected error: {error}"
        );
        let _ = fs::remove_dir_all(&destination_root);
    }

    /// `--overwrite` empties the root before the restore, keeps the root, and
    /// unlinks a symlink found there without touching what it points to.
    #[tokio::test]
    async fn overwrite_empties_the_root_without_following_symlinks() {
        let destination_root = tempdir("overwrite-destination");
        let outside = tempdir("overwrite-outside");
        fs::write(outside.join("keep"), b"outside").unwrap();
        fs::write(destination_root.join("old-file"), b"x").unwrap();
        fs::create_dir_all(destination_root.join("old-dir/nested")).unwrap();
        fs::write(destination_root.join("old-dir/nested/f"), b"y").unwrap();
        std::os::unix::fs::symlink(&outside, destination_root.join("old-link")).unwrap();
        std::os::unix::fs::symlink(&outside, destination_root.join("old-dir/link")).unwrap();
        let plan = hostile_plan(&destination_root, vec![entry("fresh", "dir", 0o040_755)]);
        let caps = crate::dest::Capabilities {
            chown: true,
            mknod: true,
        };

        let refused = crate::dest::validate_with(&params(&destination_root), &plan, caps).unwrap();
        assert!(!refused.ok, "a non-empty root needs --overwrite");
        let mut overwrite = params(&destination_root);
        overwrite.overwrite = true;
        let accepted = crate::dest::validate_with(&overwrite, &plan, caps).unwrap();
        let check = accepted
            .checks
            .iter()
            .find(|check| check.name == "destination-empty")
            .unwrap();
        assert!(check.passed, "{}", check.detail);
        assert!(
            check.detail.contains("3 existing entries"),
            "{}",
            check.detail
        );

        let destination = FilesystemDestination::new(overwrite);
        let mut source = EventSource(VecDeque::from([ChunkEvent::End]));
        destination.stream_in(&plan, &mut source).await.unwrap();
        let mut left: Vec<_> = fs::read_dir(&destination_root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        left.sort();
        assert_eq!(left, ["fresh"], "only the restored tree remains");
        assert_eq!(fs::read(outside.join("keep")).unwrap(), b"outside");
        let _ = fs::remove_dir_all(&destination_root);
        let _ = fs::remove_dir_all(&outside);
    }

    /// A symlinked root would redirect the deletion: `--overwrite` refuses it.
    /// `--overwrite` empties a root holding read-only directories — what a
    /// previous restore of such a tree leaves — as a non-root user too.
    #[tokio::test]
    async fn overwrite_empties_read_only_directories() {
        let root = tempdir("overwrite-read-only");
        fs::create_dir_all(root.join("ro/inner")).unwrap();
        fs::write(root.join("ro/inner/file"), b"x").unwrap();
        fs::write(root.join("ro/file"), b"x").unwrap();
        fs::set_permissions(root.join("ro/inner"), fs::Permissions::from_mode(0o555)).unwrap();
        fs::set_permissions(root.join("ro"), fs::Permissions::from_mode(0o555)).unwrap();
        dest::clear_destination_root(&root).unwrap();
        assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn overwrite_refuses_a_symlinked_root() {
        let real = tempdir("overwrite-real");
        fs::write(real.join("precious"), b"x").unwrap();
        let link = real.with_file_name(format!(
            "{}-link",
            real.file_name().unwrap().to_string_lossy()
        ));
        let _ = fs::remove_file(&link);
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let mut overwrite = params(&link);
        overwrite.overwrite = true;
        let plan = hostile_plan(&link, Vec::new());
        let caps = crate::dest::Capabilities {
            chown: true,
            mknod: true,
        };
        let preflight = crate::dest::validate_with(&overwrite, &plan, caps).unwrap();
        assert!(!preflight.ok);
        assert!(real.join("precious").exists());
        let _ = fs::remove_file(&link);
        let _ = fs::remove_dir_all(&real);
    }

    /// `"."`, `"a/./b"` and `".."` are all outside the set of restorable paths.
    #[test]
    fn only_canonical_plain_relative_paths_are_accepted() {
        for path in [".", "a/./b", "..", "a/../b", "/abs", "", "a//b", "./a"] {
            assert!(
                crate::walk::relative_path(path, Phase::Validate).is_err(),
                "{path:?} must be refused"
            );
        }
        for path in ["a", "a/b", "a/b/c.txt"] {
            assert!(
                crate::walk::relative_path(path, Phase::Validate).is_ok(),
                "{path:?} must be accepted"
            );
        }
    }

    /// The plan cannot claim extended attributes this build never restores.
    #[tokio::test]
    async fn a_plan_carrying_xattrs_is_refused_at_validate() {
        let destination_root = tempdir("xattr-destination");
        let mut with_xattr = entry("f", "file", 0o100_644);
        with_xattr
            .xattrs
            .insert("user.thing".into(), b"value".to_vec());
        let plan = hostile_plan(&destination_root, vec![with_xattr]);
        let destination = FilesystemDestination::new(params(&destination_root));
        let preflight = destination.validate(&plan).await;
        let error = match preflight {
            Ok(report) => {
                assert!(!report.ok, "xattrs must fail preflight");
                let _ = fs::remove_dir_all(&destination_root);
                return;
            }
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("extended attributes"),
            "unexpected error: {error}"
        );
        let _ = fs::remove_dir_all(&destination_root);
    }

    /// A pre-1970 modification time must round-trip instead of being clamped.
    #[test]
    fn pre_epoch_mtimes_are_preserved() {
        let root = tempdir("pre-epoch");
        let file = root.join("old");
        fs::write(&file, b"x").unwrap();
        nix::sys::stat::utimensat(
            nix::fcntl::AT_FDCWD,
            &file,
            &nix::sys::time::TimeSpec::new(-86_400, 0),
            &nix::sys::time::TimeSpec::new(-86_400, 0),
            nix::sys::stat::UtimensatFlags::NoFollowSymlink,
        )
        .unwrap();
        let plan = crate::walk::collect(&root, crate::walk::Atime::Preserve, false).unwrap();
        let old = plan
            .entries
            .iter()
            .find(|entry| entry.path == "old")
            .unwrap();
        assert_eq!(old.mtime, -86_400);
        let _ = fs::remove_dir_all(&root);
    }

    // A `DirEntry` keeps an `Arc` on the directory stream it came from, so
    // holding the children of one level while the walk recurses into them
    // pinned one descriptor per level: a tree deeper than `RLIMIT_NOFILE` died
    // with "Too many open files" and `MAX_WALK_DEPTH` could never report its
    // own refusal. Walk a tree deeper than a deliberately small descriptor
    // budget; the limit is restored before the test returns, and 512 leaves
    // ample room for whatever else the test binary has open.
    #[test]
    fn walk_holds_no_descriptor_per_directory_level() {
        use nix::sys::resource::{getrlimit, setrlimit, Resource};

        const DEPTH: usize = 600;
        const BUDGET: u64 = 512;

        let root = tempdir("walk-fd-budget");
        let mut deep = root.clone();
        for _ in 0..DEPTH {
            deep.push("d");
        }
        fs::create_dir_all(&deep).unwrap();
        fs::write(deep.join("bottom.txt"), b"m29").unwrap();

        let (soft, hard) = getrlimit(Resource::RLIMIT_NOFILE).unwrap();
        if soft <= BUDGET {
            // The ambient budget is already at or under what the tree needs to
            // prove anything; lowering it further would test nothing.
            let _ = fs::remove_dir_all(&root);
            return;
        }
        setrlimit(Resource::RLIMIT_NOFILE, BUDGET, hard).unwrap();
        // `visit` recurses, and a test thread's default stack is far smaller
        // than the main thread's: run the walk with room to reach the bottom,
        // so the test measures descriptors rather than stack.
        let walk_root = root.clone();
        let walked = std::thread::Builder::new()
            .stack_size(32 * 1024 * 1024)
            .spawn(move || crate::walk::collect(&walk_root, crate::walk::Atime::Preserve, false))
            .unwrap()
            .join()
            .unwrap();
        setrlimit(Resource::RLIMIT_NOFILE, soft, hard).unwrap();

        let plan = walked.expect("a tree deeper than the descriptor budget must still walk");
        assert!(
            plan.entries.iter().any(|entry| entry.kind == "file"),
            "the walk reached the bottom of the tree"
        );
        let _ = fs::remove_dir_all(&root);
    }

    /// The chunk events a destination reads for what `sink` recorded.
    fn events_of(sink: &RecordingSink) -> VecDeque<ChunkEvent> {
        let mut events = VecDeque::new();
        let mut ended = std::collections::HashSet::new();
        for (id, offset, data) in &sink.chunks {
            events.push_back(ChunkEvent::Chunk {
                item_id: *id,
                offset: *offset,
                data: data.clone(),
            });
            if let Some((_, total, digest)) = sink.completed.iter().find(|(done, _, _)| done == id)
            {
                if offset + data.len() as u64 == *total {
                    ended.insert(*id);
                    events.push_back(ChunkEvent::ItemEnd {
                        item_id: *id,
                        total: *total,
                        blake3: digest.clone(),
                    });
                }
            }
        }
        for (id, total, digest) in &sink.completed {
            if !ended.contains(id) {
                events.push_back(ChunkEvent::ItemEnd {
                    item_id: *id,
                    total: *total,
                    blake3: digest.clone(),
                });
            }
        }
        events.push_back(ChunkEvent::End);
        events
    }

    fn source_of(root: &Path) -> FilesystemSource {
        FilesystemSource {
            params: params(root),
            audit_jobs: 2,
            baseline: std::sync::Mutex::new(None),
            layout: std::sync::Mutex::new(None),
            segment_baseline: std::sync::Mutex::new(None),
        }
    }

    /// A tree whose segments of three entries cut through a read-only
    /// directory, put a hard link in a later segment than its file, and order
    /// `a-b` between `a` and `a/...` by byte but after `a/...` by walk.
    fn segmented_fixture(root: &Path) {
        fs::create_dir_all(root.join("a/sub")).unwrap();
        for name in ["f1", "f2", "f3", "f4"] {
            fs::write(root.join("a").join(name), name.repeat(100)).unwrap();
        }
        fs::write(root.join("a/sub/g1"), b"g1").unwrap();
        fs::write(root.join("a-b"), b"dash").unwrap();
        fs::create_dir(root.join("b")).unwrap();
        fs::hard_link(root.join("a/f1"), root.join("b/link")).unwrap();
        std::os::unix::fs::symlink("a/f2", root.join("c")).unwrap();
        fs::write(root.join("z"), vec![7_u8; 3 * 1024 * 1024 + 5]).unwrap();
        fs::set_permissions(root.join("a/sub"), fs::Permissions::from_mode(0o555)).unwrap();
        fs::set_permissions(root.join("a"), fs::Permissions::from_mode(0o555)).unwrap();
    }

    fn writable_again(root: &Path) {
        for dir in ["a", "a/sub"] {
            let _ = fs::set_permissions(root.join(dir), fs::Permissions::from_mode(0o755));
        }
    }

    /// Restore every segment of `source`'s layout into `destination`, as the
    /// session does: fingerprint, plan, preflight, stream, read back,
    /// fingerprint again. Returns the number of segments.
    async fn restore_segmented(
        source: &FilesystemSource,
        destination: &FilesystemDestination,
        per_segment: usize,
    ) -> Result<u32> {
        let layout = source.layout_with(per_segment, per_segment).await?.unwrap();
        for index in 0..layout.segments {
            let before = source.segment_fingerprint(index).await?;
            let mut plan = source.analyze_segment(index).await?;
            plan.format_version = rb_core::plan::SEGMENTED_PLAN_FORMAT_VERSION;
            plan.segment = Some(rb_core::plan::PlanSegment {
                run_id: "run".into(),
                index,
                count: layout.segments,
                run_items: layout.items,
                run_bytes: layout.bytes,
                last: false,
            });
            let preflight = destination.validate(&plan).await?;
            assert!(preflight.ok, "segment {index}: {preflight:?}");
            let mut sink = RecordingSink::default();
            source.stream_out(&plan, &mut sink).await?;
            let evidence = sink.evidence();
            destination
                .stream_in(&plan, &mut EventSource(events_of(&sink)))
                .await?;
            destination.verify(&plan, &evidence).await?;
            assert_eq!(source.segment_fingerprint(index).await?, before);
        }
        assert_eq!(source.run_fingerprint().await?, layout.fingerprint);
        Ok(layout.segments)
    }

    /// A tree restored segment by segment is the tree restored at once: every
    /// entry, mode, modification time — of directories filled by several
    /// segments too — and hard link.
    #[tokio::test]
    async fn a_tree_restored_in_segments_is_the_whole_tree() {
        let source_root = tempdir("segmented-source");
        let destination_root = tempdir("segmented-destination");
        segmented_fixture(&source_root);
        let source = source_of(&source_root);
        let destination = FilesystemDestination::new(params(&destination_root));
        let segments = restore_segmented(&source, &destination, 3).await.unwrap();
        assert_eq!(segments, 4, "12 entries in segments of 3");

        // The whole destination against the whole source, by the single-run
        // read-back.
        let whole = source.analyze().await.unwrap();
        dest::verify_metadata(&destination.params, &whole).unwrap();
        assert_eq!(
            fs::metadata(destination_root.join("a/f1")).unwrap().ino(),
            fs::metadata(destination_root.join("b/link")).unwrap().ino()
        );
        assert_eq!(
            fs::metadata(destination_root.join("a")).unwrap().mode() & 0o7777,
            0o555
        );
        writable_again(&source_root);
        writable_again(&destination_root);
        fs::remove_dir_all(source_root).unwrap();
        fs::remove_dir_all(destination_root).unwrap();
    }

    /// The run-level fingerprint sees a change to a segment that was already
    /// restored and verified — content rewritten with its old size and
    /// modification time put back — through the change time.
    #[tokio::test]
    async fn the_run_fingerprint_sees_a_rewrite_that_hides_its_mtime() {
        let root = tempdir("segmented-run-fingerprint");
        fs::create_dir(root.join("d")).unwrap();
        fs::write(root.join("d/one"), b"original").unwrap();
        fs::write(root.join("d/two"), b"second").unwrap();
        let source = source_of(&root);
        let layout = source.layout_with(2, 2).await.unwrap().unwrap();
        assert_eq!(layout.segments, 2);
        assert_eq!(source.run_fingerprint().await.unwrap(), layout.fingerprint);
        let mtime = fs::metadata(root.join("d/one"))
            .unwrap()
            .modified()
            .unwrap();
        // Same size, then the old mtime back: only the change time remembers.
        std::thread::sleep(std::time::Duration::from_millis(20));
        fs::write(root.join("d/one"), b"tampered").unwrap();
        fs::File::options()
            .write(true)
            .open(root.join("d/one"))
            .unwrap()
            .set_modified(mtime)
            .unwrap();
        assert_ne!(source.run_fingerprint().await.unwrap(), layout.fingerprint);
        fs::remove_dir_all(root).unwrap();
    }

    /// A tree that fits one plan is not cut, whatever the segment size: it
    /// runs as an ordinary plan, which a peer that predates segmented runs
    /// still restores.
    #[tokio::test]
    async fn a_tree_that_fits_one_plan_is_not_segmented() {
        let root = tempdir("segmented-single");
        for name in ["a", "b", "c", "d", "e"] {
            fs::write(root.join(name), name).unwrap();
        }
        let source = source_of(&root);
        assert_eq!(source.layout_with(2, 5).await.unwrap().unwrap().segments, 1);
        assert_eq!(source.layout_with(2, 4).await.unwrap().unwrap().segments, 3);
        fs::remove_dir_all(root).unwrap();
    }

    /// A later segment refuses a destination where something already sits in
    /// its range, and never empties the root, even with `--overwrite`.
    #[tokio::test]
    async fn a_later_segment_refuses_an_occupied_range_and_never_empties_the_root() {
        let source_root = tempdir("segmented-occupied-source");
        let destination_root = tempdir("segmented-occupied-destination");
        for name in ["a", "b", "c", "d"] {
            fs::write(source_root.join(name), name).unwrap();
        }
        let source = source_of(&source_root);
        let mut overwrite = params(&destination_root);
        overwrite.overwrite = true;
        let destination = FilesystemDestination::new(overwrite);
        let layout = source.layout_with(2, 2).await.unwrap().unwrap();
        fs::write(destination_root.join("a"), b"earlier segment").unwrap();
        fs::write(destination_root.join("c"), b"intruder").unwrap();
        let mut plan = source.analyze_segment(1).await.unwrap();
        plan.format_version = rb_core::plan::SEGMENTED_PLAN_FORMAT_VERSION;
        plan.segment = Some(rb_core::plan::PlanSegment {
            run_id: "run".into(),
            index: 1,
            count: layout.segments,
            run_items: layout.items,
            run_bytes: layout.bytes,
            last: false,
        });
        let preflight = destination.validate(&plan).await.unwrap();
        assert!(!preflight.ok);
        assert!(
            format!("{preflight:?}").contains("already exist"),
            "{preflight:?}"
        );
        let error = destination
            .stream_in(&plan, &mut EventSource(VecDeque::from([ChunkEvent::End])))
            .await
            .expect_err("an occupied range is refused");
        assert!(error.to_string().contains("already exist"), "{error}");
        assert_eq!(
            fs::read(destination_root.join("a")).unwrap(),
            b"earlier segment"
        );
        fs::remove_dir_all(source_root).unwrap();
        fs::remove_dir_all(destination_root).unwrap();
    }

    /// A segment plan may name nothing outside its range: no entry, no context
    /// directory that is not above it.
    #[test]
    fn a_segment_plan_stays_inside_its_range() {
        let range = PathRange {
            after: Some("m/x".into()),
            upto: Some("q".into()),
        };
        let mut plan = FilesystemPlan {
            root: "/r".into(),
            entries: vec![entry("n", "file", 0o644)],
            total_bytes: 0,
            ownership_note: String::new(),
            range: Some(range.clone()),
            context: vec![entry("m", "dir", 0o755)],
        };
        dest::validate_segment_scope(&plan).unwrap();
        plan.entries.push(entry("r", "file", 0o644));
        assert!(dest::validate_segment_scope(&plan).is_err());
        plan.entries.pop();
        plan.context = vec![entry("etc", "dir", 0o755)];
        assert!(dest::validate_segment_scope(&plan).is_err());
        plan.context = vec![entry("m", "file", 0o755)];
        assert!(dest::validate_segment_scope(&plan).is_err());
        // `a-b` sorts after everything below `a` in walk order.
        let walk = PathRange {
            after: Some("a/z".into()),
            upto: None,
        };
        assert!(walk.contains("a-b"));
        assert!(!walk.contains("a/b"));
        assert!(walk.reaches_below("a"));
        assert!(!walk.reaches_below("a/b"));
    }

    #[tokio::test]
    async fn roundtrip_restores_contents_links_and_mode() {
        let source_root = tempdir("roundtrip-source");
        let destination_root = tempdir("roundtrip-destination");
        fixture(&source_root);
        let source = FilesystemSource {
            params: params(&source_root),
            audit_jobs: 1,
            baseline: std::sync::Mutex::new(None),
            layout: std::sync::Mutex::new(None),
            segment_baseline: std::sync::Mutex::new(None),
        };
        let plan = source.analyze().await.unwrap();
        let mut sink = RecordingSink::default();
        source.stream_out(&plan, &mut sink).await.unwrap();
        let evidence = sink.evidence();
        let mut events = VecDeque::new();
        for (id, offset, data) in sink.chunks {
            events.push_back(ChunkEvent::Chunk {
                item_id: id,
                offset,
                data,
            });
            if let Some((_, total, digest)) = sink.completed.iter().find(|(done, _, _)| *done == id)
            {
                let last = events.back().is_some_and(|event| matches!(event, ChunkEvent::Chunk { data, .. } if offset + data.len() as u64 == *total));
                if last {
                    events.push_back(ChunkEvent::ItemEnd {
                        item_id: id,
                        total: *total,
                        blake3: digest.clone(),
                    });
                }
            }
        }
        for (id, total, digest) in &sink.completed {
            if !events
                .iter()
                .any(|event| matches!(event, ChunkEvent::ItemEnd { item_id, .. } if item_id == id))
            {
                events.push_back(ChunkEvent::ItemEnd {
                    item_id: *id,
                    total: *total,
                    blake3: digest.clone(),
                });
            }
        }
        events.push_back(ChunkEvent::End);
        let destination = FilesystemDestination::new(params(&destination_root));
        destination
            .stream_in(&plan, &mut EventSource(events))
            .await
            .unwrap();
        let report = destination.verify(&plan, &evidence).await.unwrap();
        assert_eq!(report.items_verified, plan.items.len());
        assert_eq!(report.bytes_verified, evidence.total_bytes);
        assert_eq!(
            fs::read(destination_root.join("nested/data.bin")).unwrap(),
            fs::read(source_root.join("nested/data.bin")).unwrap()
        );
        assert_eq!(
            fs::read_link(destination_root.join("data-link")).unwrap(),
            PathBuf::from("nested/data.bin")
        );
        assert_eq!(
            fs::metadata(destination_root.join("nested/data.bin"))
                .unwrap()
                .ino(),
            fs::metadata(destination_root.join("data-hardlink"))
                .unwrap()
                .ino()
        );
        assert_eq!(
            fs::metadata(destination_root.join("nested/data.bin"))
                .unwrap()
                .mode()
                & 0o7777,
            0o4640
        );

        fs::write(
            destination_root.join("nested/data.bin"),
            b"post-restore corruption",
        )
        .unwrap();
        let error = destination
            .verify(&plan, &evidence)
            .await
            .expect_err("persisted corruption must invalidate a completed restore");
        assert!(
            error.to_string().contains("mismatch"),
            "unexpected verification error: {error}"
        );
        fs::remove_dir_all(source_root).unwrap();
        fs::remove_dir_all(destination_root).unwrap();
    }

    fn item(id: u32, name: &str, bytes: u64) -> rb_core::plan::PlanItem {
        rb_core::plan::PlanItem {
            id,
            ordinal: id,
            kind: "file".into(),
            name: name.into(),
            estimated_bytes: bytes,
            meta: serde_json::Value::Null,
        }
    }

    #[tokio::test]
    async fn stream_items_must_be_the_plans_regular_files() {
        let root = tempdir("items-destination");
        let destination = FilesystemDestination::new(params(&root));
        let cases: Vec<(Vec<FilesystemEntry>, Vec<rb_core::plan::PlanItem>, &str)> = vec![
            (
                vec![entry("d", "dir", 0o040_755)],
                vec![item(1, "d", 0)],
                "not a distinct regular-file entry",
            ),
            (
                vec![entry("a", "file", 0o100_644)],
                vec![item(1, "a", 0), item(2, "a", 0)],
                "not a distinct regular-file entry",
            ),
            (
                vec![entry("a", "file", 0o100_644)],
                vec![item(1, "a", 0), item(1, "a", 0)],
                "duplicate filesystem plan item id",
            ),
            (
                vec![entry("a", "file", 0o100_644)],
                Vec::new(),
                "carries no stream item",
            ),
            (
                vec![entry("a", "file", 0o100_644)],
                vec![item(1, "a", 7)],
                "announces 7 bytes",
            ),
        ];
        for (entries, items, expected) in cases {
            let mut plan = hostile_plan(&root, entries);
            plan.items = items;
            let error = destination
                .validate(&plan)
                .await
                .expect_err("preflight must refuse the plan");
            assert!(error.to_string().contains(expected), "preflight: {error}");
            let mut source = EventSource(VecDeque::from([ChunkEvent::End]));
            let error = destination
                .stream_in(&plan, &mut source)
                .await
                .expect_err("apply must refuse the plan");
            assert!(error.to_string().contains(expected), "apply: {error}");
        }
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a_directory_size_is_not_part_of_the_restore_contract() {
        let source_root = tempdir("dirsize-source");
        let destination_root = tempdir("dirsize-destination");
        for root in [&source_root, &destination_root] {
            fs::create_dir(root.join("d")).unwrap();
            fs::write(root.join("d/f"), b"x").unwrap();
        }
        let mtime = fs::metadata(source_root.join("d")).unwrap();
        for path in ["d/f", "d", ""] {
            let times = fs::FileTimes::new().set_modified(mtime.modified().unwrap());
            fs::File::open(destination_root.join(path))
                .unwrap()
                .set_times(times)
                .unwrap();
            fs::File::open(source_root.join(path))
                .unwrap()
                .set_times(times)
                .unwrap();
        }
        let mut payload =
            crate::walk::collect(&source_root, crate::walk::Atime::Preserve, false).unwrap();
        for entry in &mut payload.entries {
            if entry.kind == "dir" {
                entry.size += 4096;
            }
        }
        let plan = hostile_plan(&source_root, payload.entries.clone());
        let mut plan = plan;
        let mut value: FilesystemPlan = serde_json::from_value(plan.payload).unwrap();
        value.total_bytes = payload.total_bytes;
        plan.payload = serde_json::to_value(value).unwrap();
        let mut destination = params(&destination_root);
        destination.preserve_ownership = false;
        dest::verify_metadata(&destination, &plan).expect("directory size must be ignored");

        fs::write(destination_root.join("d/f"), b"xy").unwrap();
        dest::verify_metadata(&destination, &plan)
            .expect_err("a file size difference must still be caught");
        let _ = fs::remove_dir_all(&source_root);
        let _ = fs::remove_dir_all(&destination_root);
    }

    #[tokio::test]
    async fn interrupted_restore_removes_the_active_partial_file() {
        let source_root = tempdir("partial-source");
        let destination_root = tempdir("partial-destination");
        fixture(&source_root);
        let source = FilesystemSource {
            params: params(&source_root),
            audit_jobs: 1,
            baseline: std::sync::Mutex::new(None),
            layout: std::sync::Mutex::new(None),
            segment_baseline: std::sync::Mutex::new(None),
        };
        let plan = source.analyze().await.unwrap();
        let item = plan
            .items
            .iter()
            .find(|item| item.estimated_bytes > 16)
            .expect("fixture has a data item")
            .clone();
        let mut events = VecDeque::from([
            ChunkEvent::Chunk {
                item_id: item.id,
                offset: 0,
                data: vec![0x5a; 16],
            },
            ChunkEvent::End,
        ]);
        let destination = FilesystemDestination::new(params(&destination_root));
        destination
            .stream_in(&plan, &mut EventSource(std::mem::take(&mut events)))
            .await
            .expect_err("truncated item must fail");
        assert!(
            !destination_root.join(&item.name).exists(),
            "an interrupted item must not remain at its final path"
        );
        fs::remove_dir_all(source_root).unwrap();
        fs::remove_dir_all(destination_root).unwrap();
    }

    #[tokio::test]
    async fn fingerprint_is_stable_then_detects_content_change() {
        let root = tempdir("fingerprint");
        fixture(&root);
        let source = FilesystemSource {
            params: params(&root),
            audit_jobs: 1,
            baseline: std::sync::Mutex::new(None),
            layout: std::sync::Mutex::new(None),
            segment_baseline: std::sync::Mutex::new(None),
        };
        let before = source.fingerprint().await.unwrap();
        assert_eq!(before, source.fingerprint().await.unwrap());
        fs::write(root.join("nested/data.bin"), b"changed").unwrap();
        assert_ne!(before, source.fingerprint().await.unwrap());
        fs::remove_dir_all(root).unwrap();
    }

    /// Rewrite `path` with `content`, keeping its mtime: only the bytes change.
    fn rewrite_in_place(path: &Path, content: &[u8]) {
        let mtime = fs::metadata(path).unwrap().modified().unwrap();
        fs::write(path, content).unwrap();
        fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(mtime)
            .unwrap();
    }

    /// The digest does not depend on how many threads read the tree, and a
    /// one-byte change inside any segment of a split file — size and mtime
    /// kept — changes it.
    #[test]
    fn the_digest_is_thread_independent_and_sees_every_segment() {
        let root = tempdir("audit-segments");
        let big = root.join("big");
        let mut content: Vec<u8> = (0..10_000_u32).map(|i| (i % 251) as u8).collect();
        fs::write(&big, &content).unwrap();
        fs::create_dir(root.join("sub")).unwrap();
        for index in 0..20_u8 {
            fs::write(root.join(format!("sub/f{index}")), vec![index; 300]).unwrap();
        }
        let params = params(&root);
        let digest = |jobs| {
            immutability::fingerprint_tree(&params, jobs, 1024, None)
                .unwrap()
                .0
        };
        let one = digest(1);
        for jobs in [2, 4, 64] {
            assert_eq!(digest(jobs), one, "jobs {jobs}");
        }
        assert_eq!(
            immutability::fingerprint_tree(&params, 3, 4096, None)
                .unwrap()
                .0,
            immutability::fingerprint_tree(&params, 1, 4096, None)
                .unwrap()
                .0
        );

        for offset in [0, 1023, 1024, 5000, 9999] {
            content[offset] ^= 0xff;
            rewrite_in_place(&big, &content);
            assert_ne!(digest(4), one, "a change at byte {offset} went unseen");
            content[offset] ^= 0xff;
            rewrite_in_place(&big, &content);
            assert_eq!(digest(4), one, "restoring byte {offset}");
        }
        fs::remove_dir_all(&root).unwrap();
    }

    // --- hot backup: a tree in use ------------------------------------------

    fn hot_params(root: &Path) -> FilesystemParams {
        FilesystemParams {
            hot_backup: true,
            ..params(root)
        }
    }

    fn hot_source_of(root: &Path) -> FilesystemSource {
        FilesystemSource {
            params: hot_params(root),
            ..source_of(root)
        }
    }

    /// A hot backup copies every file as it is when it is read; one removed,
    /// resized or replaced since the walk is skipped — named, not sent — and
    /// the run goes on. A file rewritten in place at its size is copied as it
    /// reads. The same changes fail a cold run, as they always did.
    #[tokio::test]
    async fn a_hot_backup_skips_the_files_that_changed_under_it() {
        let root = tempdir("hot-changes");
        for name in ["gone", "grown", "keep", "rewritten", "shrunk", "swapped"] {
            fs::write(root.join(name), name.repeat(10)).unwrap();
        }
        let source = hot_source_of(&root);
        let plan = source.analyze().await.unwrap();
        assert_eq!(plan.mode, rb_core::plan::BackupMode::HotSnapshot);
        fs::remove_file(root.join("gone")).unwrap();
        fs::write(root.join("grown"), "grown".repeat(11)).unwrap();
        fs::write(root.join("shrunk"), "shrunk".repeat(9)).unwrap();
        fs::write(root.join("rewritten"), "REWRITTEN".repeat(10)).unwrap();
        fs::remove_file(root.join("swapped")).unwrap();
        std::os::unix::fs::symlink("keep", root.join("swapped")).unwrap();

        let (sink, result) = stream(&source, &plan).await;
        result.expect("a hot backup does not fail on a changed file");
        let id = |name: &str| plan.items.iter().find(|item| item.name == name).unwrap().id;
        let finished: Vec<u32> = sink.completed.iter().map(|(id, _, _)| *id).collect();
        assert_eq!(finished, vec![id("keep"), id("rewritten")]);
        let skipped: BTreeMap<u32, String> = sink.skipped.iter().cloned().collect();
        assert_eq!(
            skipped.keys().copied().collect::<Vec<_>>(),
            vec![id("gone"), id("grown"), id("shrunk"), id("swapped")]
        );
        for (name, why) in [
            ("gone", "removed"),
            ("grown", "not the 50"),
            ("shrunk", "not the 60"),
            ("swapped", "no longer a regular file"),
        ] {
            let reason = &skipped[&id(name)];
            assert!(reason.contains(name) && reason.contains(why), "{reason}");
        }
        assert!(streamed_bytes(&sink)
            .windows(9)
            .any(|window| window == b"REWRITTEN"));

        let cold = source_of(&root);
        let (_, cold_result) = stream(&cold, &plan).await;
        cold_result.expect_err("a cold run still fails on the first changed file");
        fs::remove_dir_all(root).ok();
    }

    /// The destination of a hot backup holds nothing for a skipped file — not
    /// the part of it that arrived, not the hard links to it — and its
    /// read-back holds the rest to the plan.
    #[tokio::test]
    async fn a_hot_restore_holds_nothing_for_a_skipped_file() {
        let source_root = tempdir("hot-restore-source");
        let destination_root = tempdir("hot-restore-destination");
        fs::write(source_root.join("f"), vec![1_u8; 4096]).unwrap();
        fs::hard_link(source_root.join("f"), source_root.join("h")).unwrap();
        fs::write(source_root.join("g"), b"stays").unwrap();
        let source = hot_source_of(&source_root);
        let plan = source.analyze().await.unwrap();
        let f = plan.items.iter().find(|item| item.name == "f").unwrap().id;

        let mut sink = RecordingSink::default();
        source.stream_out(&plan, &mut sink).await.unwrap();
        // The source gave `f` up after its bytes had left: its end becomes a
        // skip.
        let end = sink
            .order
            .iter()
            .position(|recorded| matches!(recorded, Recorded::End(i) if sink.completed[*i].0 == f))
            .unwrap();
        sink.order[end] = Recorded::Skip(0);
        sink.skipped.push((f, "file \"f\" changed".into()));
        let evidence = RecordingSink {
            completed: sink
                .completed
                .iter()
                .filter(|(id, _, _)| *id != f)
                .cloned()
                .collect(),
            skipped: sink.skipped.clone(),
            ..RecordingSink::default()
        }
        .evidence();

        let destination = FilesystemDestination::new(hot_params(&destination_root));
        destination
            .stream_in(&plan, &mut EventSource(sink.events()))
            .await
            .expect("the restore takes the skip");
        assert!(!destination_root.join("f").exists());
        assert!(!destination_root.join("h").exists());
        assert_eq!(fs::read(destination_root.join("g")).unwrap(), b"stays");
        destination
            .verify(&plan, &evidence)
            .await
            .expect("the read-back holds the copy to what arrived");
        // Without the skip on record, the missing file is a failure.
        let mut unskipped = evidence.clone();
        unskipped.skipped.clear();
        destination
            .verify(&plan, &unskipped)
            .await
            .expect_err("a file missing for no reason fails the read-back");
        fs::remove_dir_all(source_root).ok();
        fs::remove_dir_all(destination_root).ok();
    }

    /// A hot backup is cut into segments without a fingerprint, and a hard
    /// link in a later segment to a file an earlier segment skipped is not
    /// restored either: there is nothing in the destination to link to.
    #[tokio::test]
    async fn a_hot_segmented_restore_drops_links_to_a_file_skipped_earlier() {
        let source_root = tempdir("hot-segmented-source");
        let destination_root = tempdir("hot-segmented-destination");
        segmented_fixture(&source_root);
        let source = hot_source_of(&source_root);
        let destination = FilesystemDestination::new(hot_params(&destination_root));
        let layout = source.layout_with(3, 3).await.unwrap().unwrap();
        let mut skipped_total = 0;
        for index in 0..layout.segments {
            let mut plan = source.analyze_segment(index).await.unwrap();
            assert_eq!(plan.mode, rb_core::plan::BackupMode::HotSnapshot);
            if plan.items.iter().any(|item| item.name == "a/f1") {
                // Rewritten at another size once planned: skipped.
                fs::write(source_root.join("a/f1"), b"f1, longer than it was").unwrap();
            }
            plan.format_version = rb_core::plan::SEGMENTED_PLAN_FORMAT_VERSION;
            plan.segment = Some(rb_core::plan::PlanSegment {
                run_id: "run".into(),
                index,
                count: layout.segments,
                run_items: layout.items,
                run_bytes: layout.bytes,
                last: false,
            });
            let preflight = destination.validate(&plan).await.unwrap();
            assert!(preflight.ok, "segment {index}: {preflight:?}");
            let mut sink = RecordingSink::default();
            source.stream_out(&plan, &mut sink).await.unwrap();
            skipped_total += sink.skipped.len();
            destination
                .stream_in(&plan, &mut EventSource(sink.events()))
                .await
                .unwrap();
            destination
                .verify(&plan, &sink.evidence())
                .await
                .unwrap_or_else(|error| panic!("segment {index}: {error}"));
        }
        assert_eq!(skipped_total, 1);
        assert!(!destination_root.join("a/f1").exists());
        assert!(!destination_root.join("b/link").exists());
        assert_eq!(
            fs::read(destination_root.join("a/f2")).unwrap(),
            b"f2".repeat(100)
        );
        writable_again(&source_root);
        writable_again(&destination_root);
        fs::remove_dir_all(source_root).ok();
        fs::remove_dir_all(destination_root).ok();
    }

    // --- best-effort restore (--dangerous-skip-verify) ----------------------

    fn best_effort_params(root: &Path) -> FilesystemParams {
        FilesystemParams {
            dangerous_skip_verify: true,
            ..params(root)
        }
    }

    /// `files`, planned and streamed; and the id of the one named `corrupt`.
    async fn streamed(
        source_root: &Path,
        files: &[(&str, &[u8])],
        corrupt: &str,
    ) -> (BackupPlan, RecordingSink, u32) {
        for (name, content) in files {
            fs::write(source_root.join(name), content).unwrap();
        }
        let source = source_of(source_root);
        let plan = source.analyze().await.unwrap();
        let mut sink = RecordingSink::default();
        source.stream_out(&plan, &mut sink).await.unwrap();
        let bad = plan
            .items
            .iter()
            .find(|item| item.name == corrupt)
            .expect("planned")
            .id;
        (plan, sink, bad)
    }

    /// What the destination reads of `sink`, item `bad` ending with a digest
    /// that is not its content's.
    fn with_a_bad_digest(sink: &RecordingSink, bad: u32) -> EventSource {
        EventSource(
            sink.events()
                .into_iter()
                .map(|event| match event {
                    ChunkEvent::ItemEnd { item_id, total, .. } if item_id == bad => {
                        ChunkEvent::ItemEnd {
                            item_id,
                            total,
                            blake3: "0".repeat(64),
                        }
                    }
                    other => other,
                })
                .collect(),
        )
    }

    /// A best-effort restore records a file that fails its integrity check,
    /// keeps it as it arrived and goes on with the next; nothing is removed.
    /// Without the flag the same run fails and the file is not left behind.
    #[tokio::test]
    async fn a_best_effort_restore_keeps_a_broken_file_and_goes_on() {
        let source_root = tempdir("best-effort-source");
        let files: [(&str, &[u8]); 3] = [
            ("a.txt", b"alpha"),
            ("b.txt", b"bravo"),
            ("c.txt", b"charlie"),
        ];
        let (plan, sink, bad) = streamed(&source_root, &files, "b.txt").await;

        let destination_root = tempdir("best-effort-destination");
        let destination = FilesystemDestination::new(best_effort_params(&destination_root));
        let failures = destination.best_effort().expect("best effort");
        destination
            .stream_in(&plan, &mut with_a_bad_digest(&sink, bad))
            .await
            .expect("a best-effort restore goes on");
        assert_eq!(failures.total(), 1);
        let (_, lines) = failures.since(0);
        assert!(lines[0].contains("file b.txt"), "{lines:?}");
        for (name, content) in files {
            assert_eq!(
                fs::read(destination_root.join(name)).unwrap(),
                content,
                "{name}"
            );
        }

        let strict_root = tempdir("best-effort-strict");
        let strict = FilesystemDestination::new(params(&strict_root));
        assert!(strict.best_effort().is_none());
        let error = strict
            .stream_in(&plan, &mut with_a_bad_digest(&sink, bad))
            .await
            .expect_err("a verified restore fails on it");
        assert!(error.to_string().contains("b.txt"), "{error}");
        assert!(!strict_root.join("b.txt").exists());
        for root in [source_root, destination_root, strict_root] {
            fs::remove_dir_all(root).ok();
        }
    }

    /// The source gives up a file it cannot read only for a destination that
    /// restores best effort; for any other the run fails on it, as before.
    /// The tree is only read either way.
    #[tokio::test]
    async fn the_source_gives_up_an_unreadable_file_only_for_a_best_effort_destination() {
        if nix::unistd::geteuid().is_root() {
            // Root reads a mode-000 file.
            return;
        }
        let source_root = tempdir("best-effort-unreadable");
        fs::write(source_root.join("open.txt"), b"readable").unwrap();
        fs::write(source_root.join("locked.txt"), b"secret").unwrap();
        let source = source_of(&source_root);
        let plan = source.analyze().await.unwrap();
        fs::set_permissions(
            source_root.join("locked.txt"),
            fs::Permissions::from_mode(0o000),
        )
        .unwrap();
        let mut sink = RecordingSink {
            best_effort: true,
            ..RecordingSink::default()
        };
        source.stream_out(&plan, &mut sink).await.expect("given up");
        assert_eq!(sink.skipped.len(), 1, "{:?}", sink.skipped);
        assert!(
            sink.skipped[0].1.contains("locked.txt")
                && sink.skipped[0].1.contains("could not be read"),
            "{:?}",
            sink.skipped
        );
        assert_eq!(sink.completed.len(), 1);

        let mut strict = RecordingSink::default();
        source
            .stream_out(&plan, &mut strict)
            .await
            .expect_err("any other run fails on it");
        assert!(strict.skipped.is_empty());
        fs::set_permissions(
            source_root.join("locked.txt"),
            fs::Permissions::from_mode(0o600),
        )
        .unwrap();
        assert_eq!(fs::read(source_root.join("locked.txt")).unwrap(), b"secret");
        fs::remove_dir_all(source_root).ok();
    }

    /// What the destination already holds is replaced only with
    /// `--overwrite`, best effort or not: a non-empty root is a guard.
    #[tokio::test]
    async fn a_non_empty_root_is_a_guard_even_for_a_best_effort_restore() {
        let source_root = tempdir("best-effort-guard-source");
        fs::write(source_root.join("a.txt"), b"alpha").unwrap();
        let plan = source_of(&source_root).analyze().await.unwrap();
        let destination_root = tempdir("best-effort-guard-destination");
        fs::write(destination_root.join("keep.txt"), b"mine").unwrap();
        let destination = FilesystemDestination::new(best_effort_params(&destination_root));
        let preflight = destination.validate(&plan).await.unwrap();
        assert!(!preflight.ok);
        assert!(
            preflight.overridable_failures().is_none(),
            "a non-empty root is never gone past: {preflight:?}"
        );
        fs::remove_dir_all(source_root).ok();
        fs::remove_dir_all(destination_root).ok();
    }
}
