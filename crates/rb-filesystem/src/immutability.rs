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
    let plan = crate::walk::collect(&root, crate::walk::Atime::of_source(params))?;

    let segments = segments(&plan, segment_bytes);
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
        &root,
        params.allow_atime_updates,
        &plan,
        &segments,
        jobs,
        progress,
    )?;

    let mut hasher = blake3::Hasher::new();
    hasher.update(b"rust-backup/fs-fingerprint/v2\n");
    let mut next = 0;
    for (index, entry) in plan.entries.iter().enumerate() {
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
        // The content, as the digests of its segments in file order. Segments
        // are listed per file in order, so they are consumed in order here.
        while next < segments.len() && segments[next].entry == index {
            hasher.update(&digests[next]);
            next += 1;
        }
    }
    Ok((hasher.finalize().to_hex().to_string(), plan))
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
