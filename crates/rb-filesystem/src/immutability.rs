use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use rb_core::error::{BackupError, Phase, Result};
use rb_core::progress::{self, Progress, Stage};
use rb_core::wire::CHUNK_SIZE;

use crate::source::Tree;
use crate::walk::checked_root;
use crate::{FilesystemParams, FilesystemPlan};

/// A file is hashed in segments of this size, by as many threads as are free:
/// 256 MiB. One thread reading a 100 GB file was the whole audit's wall clock.
const SEGMENT_BYTES: u64 = 256 << 20;

/// Deterministic tree hash over paths, metadata, link targets and file
/// contents, read by up to `jobs` threads; returns the walk too, so the
/// analysis that follows can reuse it.
pub(crate) async fn fingerprint(
    params: &FilesystemParams,
    jobs: usize,
) -> Result<(String, FilesystemPlan)> {
    let params = params.clone();
    // The progress handle is task-local; the hashing threads get a clone.
    let progress = progress::current().filter(|progress| progress.stage() == Stage::Auditing);
    crate::blocking(Phase::Analyze, move || {
        fingerprint_tree(&params, jobs, SEGMENT_BYTES, progress.as_ref())
    })
    .await
}

/// One piece of hashing work: `len` bytes of entry `entry` from `offset`, or
/// (`len == None`) everything from `offset` to the end of the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Segment {
    entry: usize,
    offset: u64,
    len: Option<u64>,
}

pub(crate) fn fingerprint_tree(
    params: &FilesystemParams,
    jobs: usize,
    segment_bytes: u64,
    progress: Option<&Progress>,
) -> Result<(String, FilesystemPlan)> {
    let root = checked_root(params, Phase::Analyze)?;
    let plan = crate::walk::collect(&root, crate::walk::Atime::of_source(params), false)?;
    let digest = fingerprint_walked(params, &root, &plan, jobs, segment_bytes, progress)?;
    Ok((digest, plan))
}

/// The tree hash of an already walked `plan`: its entries, their metadata and
/// the contents of its files, read by up to `jobs` threads.
fn fingerprint_walked(
    params: &FilesystemParams,
    root: &Path,
    plan: &FilesystemPlan,
    jobs: usize,
    segment_bytes: u64,
    progress: Option<&Progress>,
) -> Result<String> {
    let segments = segments(plan, segment_bytes);
    if let Some(progress) = progress {
        let files = plan.entries.iter().filter(|e| e.kind == "file").count();
        progress.begin_work(
            Stage::Auditing,
            &format!("hashing every file ({files} files, {jobs} thread(s))"),
            segments.len() as u64,
            plan.total_bytes,
        );
    }
    let digests = hash_segments(
        root,
        params.allow_atime_updates,
        plan,
        &segments,
        jobs,
        progress,
    )?;

    let mut hasher = blake3::Hasher::new();
    hasher.update(b"rust-backup/fs-fingerprint/v2\n");
    let mut next = 0;
    for (index, entry) in plan.entries.iter().enumerate() {
        hash_entry(&mut hasher, entry);
        // The content, as the digests of its segments in file order. Segments
        // are listed per file in order, so they are consumed in order here.
        while next < segments.len() && segments[next].entry == index {
            hasher.update(&digests[next]);
            next += 1;
        }
    }
    // A segment of a segmented run also carries the directories above it,
    // whose metadata its restore applies again.
    if !plan.context.is_empty() {
        hasher.update(b"\ncontext\n");
        for entry in &plan.context {
            hash_entry(&mut hasher, entry);
        }
    }
    Ok(hasher.finalize().to_hex().to_string())
}

/// An entry's path, kind and restorable metadata, into `hasher`.
fn hash_entry(hasher: &mut blake3::Hasher, entry: &crate::FilesystemEntry) {
    {
        hasher.update(entry.path.as_bytes());
        hasher.update(entry.kind.as_bytes());
        hasher.update(&entry.size.to_le_bytes());
        hasher.update(&entry.mode.to_le_bytes());
        hasher.update(&entry.uid.to_le_bytes());
        hasher.update(&entry.gid.to_le_bytes());
        hasher.update(&entry.mtime.to_le_bytes());
        hasher.update(&entry.mtime_nsec.to_le_bytes());
        if let Some(target) = &entry.target {
            hasher.update(target.as_bytes());
        }
        if let Some(target) = &entry.hardlink_to {
            hasher.update(target.as_bytes());
        }
        // A device node's identity is its device number: same path, same mode,
        // different major/minor is a different device.
        if let Some(rdev) = entry.rdev {
            hasher.update(&rdev.to_le_bytes());
        }
    }
}

/// Plan bytes a segment may fill with entries before it is cut, whatever its
/// entry count: each entry costs its path twice (the entry and, for a file, the
/// stream item), its link target and a fixed share for the metadata. Far below
/// the plan frame limit, so a tree of long paths still cuts into plans that
/// travel.
const SEGMENT_PLAN_BUDGET: u64 = 64 << 20;
const ENTRY_PLAN_COST: u64 = 320;

/// How a tree is cut into the segments of one run.
pub(crate) struct TreeLayout {
    /// The path that closes each segment but the last, in walk order: segment
    /// `i` holds the paths `bounds[i - 1] < path <= bounds[i]`.
    pub(crate) bounds: Vec<String>,
    /// The first path of every hard-linked inode, in walk order. A segment's
    /// walk is seeded with it, so a hard link always points at the inode's
    /// first path — which lies in its own segment or an earlier one, never a
    /// later one — exactly as in a walk of the whole tree.
    pub(crate) hardlinks: crate::walk::Hardlinks,
    /// Digest of the whole tree's metadata (see [`scan_tree`]).
    pub(crate) fingerprint: String,
    /// Regular files and their bytes.
    pub(crate) files: u64,
    pub(crate) bytes: u64,
}

impl TreeLayout {
    /// The range of segment `index`.
    pub(crate) fn range(&self, index: u32) -> Result<crate::PathRange> {
        let index = index as usize;
        if index > self.bounds.len() {
            return Err(BackupError::phase(
                Phase::Analyze,
                format!(
                    "filesystem segment {} does not exist: the run has {}",
                    index + 1,
                    self.bounds.len() + 1
                ),
            ));
        }
        Ok(crate::PathRange {
            after: index
                .checked_sub(1)
                .and_then(|before| self.bounds.get(before).cloned()),
            upto: self.bounds.get(index).cloned(),
        })
    }
}

/// One metadata-only walk of the whole tree — no file is opened — hashing
/// every entry's path, kind, size, mode, owner, modification time, link
/// target, device number, inode, link count and **change time** as it goes;
/// with `cut = (per_segment, single_plan)`, it also cuts the tree into
/// segments of at most `per_segment` entries (fewer when their paths are
/// long) — unless the whole tree has at most `single_plan` entries and fits
/// the plan budget, which then runs as one ordinary plan.
///
/// This digest brackets a segmented run. The change time is what makes a
/// metadata walk enough to see a write anywhere in the tree — in a segment
/// verified long ago as much as in one still to come: the kernel moves it on
/// every write to a file's content or metadata, and no system call sets it
/// back. Each segment's contents are hashed in full before and after it is
/// transferred, as a single run hashes the whole tree.
pub(crate) fn scan_tree(
    params: &FilesystemParams,
    cut: Option<(usize, usize)>,
) -> Result<TreeLayout> {
    use std::os::unix::fs::MetadataExt;
    let root = checked_root(params, Phase::Analyze)?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"rust-backup/fs-run-fingerprint/v1\n");
    let (mut files, mut bytes) = (0_u64, 0_u64);
    let (mut in_segment, mut cost, mut total_cost, mut entries) = (0_usize, 0_u64, 0_u64, 0_u64);
    let mut bounds = Vec::new();
    let mut pending: Option<String> = None;
    // A hot backup's layout is read once, to cut the run, and never compared:
    // its walk takes the tree as it finds it.
    let mut links = crate::walk::Links {
        live: params.hot_backup,
        ..Default::default()
    };
    crate::walk::walk(
        &root,
        crate::walk::Atime::of_source(params),
        None,
        &mut links,
        &mut |entry, meta| {
            hash_entry(&mut hasher, &entry);
            hasher.update(&meta.ino().to_le_bytes());
            hasher.update(&meta.nlink().to_le_bytes());
            hasher.update(&meta.ctime().to_le_bytes());
            hasher.update(&meta.ctime_nsec().to_le_bytes());
            if entry.kind == "file" {
                files += 1;
                bytes = bytes.saturating_add(entry.size);
            }
            if let Some((per_segment, _)) = cut {
                if let Some(bound) = pending.take() {
                    bounds.push(bound);
                }
                in_segment += 1;
                entries += 1;
                let entry_cost = 2 * entry.path.len() as u64
                    + entry
                        .target
                        .as_ref()
                        .map_or(0, |target| target.len() as u64)
                    + ENTRY_PLAN_COST;
                cost += entry_cost;
                total_cost = total_cost.saturating_add(entry_cost);
                if in_segment >= per_segment || cost >= SEGMENT_PLAN_BUDGET {
                    pending = Some(entry.path.clone());
                    (in_segment, cost) = (0, 0);
                }
            }
            Ok(())
        },
    )?;
    if let Some((_, single_plan)) = cut {
        if entries <= single_plan as u64 && total_cost < SEGMENT_PLAN_BUDGET {
            bounds.clear();
        }
    }
    Ok(TreeLayout {
        bounds,
        hardlinks: links.seen,
        fingerprint: hasher.finalize().to_hex().to_string(),
        files,
        bytes,
    })
}

/// The tree hash of segment `range` of `layout` — its entries, their metadata,
/// the contents of its files and the directories above it — and its walk,
/// with those directories as the plan's `context`.
pub(crate) fn fingerprint_segment(
    params: &FilesystemParams,
    layout: &TreeLayout,
    range: &crate::PathRange,
    jobs: usize,
    progress: Option<&Progress>,
) -> Result<(String, FilesystemPlan)> {
    let root = checked_root(params, Phase::Analyze)?;
    let mut plan = crate::walk::collect_range(
        &root,
        crate::walk::Atime::of_source(params),
        Some(range),
        Some(&layout.hardlinks),
        false,
    )?;
    plan.context = context_of(&root, &plan)?;
    let digest = fingerprint_walked(params, &root, &plan, jobs, SEGMENT_BYTES, progress)?;
    Ok((digest, plan))
}

/// The walk of segment `range` of a hot backup's `layout`, with its context:
/// what [`fingerprint_segment`] walks, taken as the tree is found and hashing
/// nothing.
pub(crate) fn walk_live_segment(
    params: &FilesystemParams,
    layout: &TreeLayout,
    range: &crate::PathRange,
) -> Result<FilesystemPlan> {
    let root = checked_root(params, Phase::Analyze)?;
    let mut plan = crate::walk::collect_range(
        &root,
        crate::walk::Atime::of_source(params),
        Some(range),
        Some(&layout.hardlinks),
        true,
    )?;
    // A directory above the segment removed or replaced meanwhile takes the
    // segment's context with it; the entries below it went too.
    plan.context = context_of(&root, &plan).unwrap_or_default();
    Ok(plan)
}

/// The directories above a segment's entries that lie outside it: the
/// ancestors of its first entry in walk order. Every other entry's ancestors
/// outside the range are among them, since a directory's subtree is one
/// contiguous run of paths.
fn context_of(root: &Path, plan: &FilesystemPlan) -> Result<Vec<crate::FilesystemEntry>> {
    let first = plan
        .entries
        .iter()
        .map(|entry| Path::new(&entry.path))
        .min();
    let Some(first) = first else {
        return Ok(Vec::new());
    };
    let mut context = Vec::new();
    for ancestor in first.ancestors().skip(1) {
        if ancestor.as_os_str().is_empty() {
            break;
        }
        let on_disk = root.join(ancestor);
        let meta = std::fs::symlink_metadata(&on_disk)
            .map_err(|e| crate::walk::io_error(Phase::Analyze, &on_disk, e))?;
        if !meta.is_dir() {
            return Err(BackupError::phase(
                Phase::Analyze,
                format!(
                    "{} is no longer a directory (it changed type during the run)",
                    on_disk.display()
                ),
            ));
        }
        let mut entry = crate::walk::entry_from_meta(ancestor, &meta);
        entry.kind = "dir".into();
        context.push(entry);
    }
    context.reverse();
    Ok(context)
}

/// Every regular file's content as segments, in entry order: one per file up
/// to `segment_bytes`, more for a larger one. The last segment of a file has
/// no end and reads to end of file, so a file that grew since the walk is still
/// hashed whole and reads as changed.
fn segments(plan: &FilesystemPlan, segment_bytes: u64) -> Vec<Segment> {
    let segment_bytes = segment_bytes.max(1);
    let mut out = Vec::new();
    for (entry, file) in plan.entries.iter().enumerate() {
        if file.kind != "file" {
            continue;
        }
        let count = file.size.div_ceil(segment_bytes).max(1);
        for i in 0..count {
            out.push(Segment {
                entry,
                offset: i * segment_bytes,
                len: (i + 1 < count).then_some(segment_bytes),
            });
        }
    }
    out
}

/// The BLAKE3 of every segment, by up to `jobs` threads. Each thread opens
/// files through its own [`Tree`], the same opener the transfer reads with,
/// so the audit reads exactly the objects the stream reads.
fn hash_segments(
    root: &Path,
    allow_atime_updates: bool,
    plan: &FilesystemPlan,
    segments: &[Segment],
    jobs: usize,
    progress: Option<&Progress>,
) -> Result<Vec<[u8; 32]>> {
    let threads = jobs.clamp(1, segments.len().max(1));
    let next = AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    let results: Vec<Result<Hashed>> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                scope.spawn(|| {
                    let outcome = hash_worker(
                        root,
                        allow_atime_updates,
                        plan,
                        segments,
                        &next,
                        &failed,
                        progress,
                    );
                    if outcome.is_err() {
                        failed.store(true, Ordering::Relaxed);
                    }
                    outcome
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|worker| {
                worker.join().unwrap_or_else(|_| {
                    Err(BackupError::phase(
                        Phase::Analyze,
                        "filesystem audit thread panicked",
                    ))
                })
            })
            .collect()
    });
    let mut digests = vec![[0_u8; 32]; segments.len()];
    let mut seen = 0;
    for result in results {
        for (index, digest) in result? {
            digests[index] = digest;
            seen += 1;
        }
    }
    if seen != segments.len() {
        return Err(BackupError::phase(
            Phase::Analyze,
            format!(
                "filesystem audit hashed {seen} of {} segments",
                segments.len()
            ),
        ));
    }
    Ok(digests)
}

/// What one hashing thread produced: segment index and digest.
type Hashed = Vec<(usize, [u8; 32])>;

fn hash_worker(
    root: &Path,
    allow_atime_updates: bool,
    plan: &FilesystemPlan,
    segments: &[Segment],
    next: &AtomicUsize,
    failed: &AtomicBool,
    progress: Option<&Progress>,
) -> Result<Hashed> {
    let mut tree = Tree::open(root, allow_atime_updates, Phase::Analyze)?;
    let mut buf = vec![0_u8; CHUNK_SIZE];
    let mut out = Vec::new();
    loop {
        if failed.load(Ordering::Relaxed) {
            return Ok(out);
        }
        let index = next.fetch_add(1, Ordering::Relaxed);
        let Some(segment) = segments.get(index) else {
            return Ok(out);
        };
        let path = &plan.entries[segment.entry].path;
        let reader = tree.open_file(path)?;
        let mut hasher = blake3::Hasher::new();
        let mut offset = segment.offset;
        loop {
            let want = match segment.len {
                Some(len) => {
                    let left = segment.offset + len - offset;
                    if left == 0 {
                        break;
                    }
                    buf.len().min(usize::try_from(left).unwrap_or(usize::MAX))
                }
                None => buf.len(),
            };
            let used = reader.fill_at(offset, &mut buf[..want])?;
            hasher.update(&buf[..used]);
            offset += used as u64;
            if let Some(progress) = progress {
                progress.work_bytes(used as u64);
            }
            if used < want {
                break;
            }
        }
        if let Some(progress) = progress {
            progress.work_step();
        }
        out.push((index, *hasher.finalize().as_bytes()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FilesystemEntry;

    fn entry(path: &str, kind: &str, size: u64) -> FilesystemEntry {
        FilesystemEntry {
            path: path.into(),
            kind: kind.into(),
            size,
            mode: 0o644,
            uid: 0,
            gid: 0,
            mtime: 0,
            mtime_nsec: 0,
            target: None,
            hardlink_to: None,
            rdev: None,
            xattrs: Default::default(),
        }
    }

    /// Every file gets at least one segment, a large one several, in order,
    /// back to back, and only its last one is open-ended.
    #[test]
    fn files_are_cut_into_contiguous_segments() {
        let plan = FilesystemPlan {
            root: "/r".into(),
            entries: vec![
                entry("a", "dir", 0),
                entry("a/empty", "file", 0),
                entry("a/big", "file", 2 * SEGMENT_BYTES + 1),
                entry("a/link", "symlink", 0),
                entry("a/small", "file", 10),
            ],
            total_bytes: 2 * SEGMENT_BYTES + 11,
            ownership_note: String::new(),
            range: None,
            context: Vec::new(),
        };
        assert_eq!(
            segments(&plan, SEGMENT_BYTES),
            vec![
                Segment {
                    entry: 1,
                    offset: 0,
                    len: None
                },
                Segment {
                    entry: 2,
                    offset: 0,
                    len: Some(SEGMENT_BYTES)
                },
                Segment {
                    entry: 2,
                    offset: SEGMENT_BYTES,
                    len: Some(SEGMENT_BYTES)
                },
                Segment {
                    entry: 2,
                    offset: 2 * SEGMENT_BYTES,
                    len: None
                },
                Segment {
                    entry: 4,
                    offset: 0,
                    len: None
                },
            ]
        );
    }
}
