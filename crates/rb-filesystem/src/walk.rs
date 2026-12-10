use std::collections::{BTreeMap, HashMap};
use std::ffi::OsString;
use std::fs;
use std::os::fd::OwnedFd;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Component, Path, PathBuf};

use nix::dir::Dir;
use nix::errno::Errno;
use nix::fcntl::{open, OFlag};
use nix::sys::stat::Mode;
use rb_core::error::{BackupError, Phase, Result};

use crate::{FilesystemEntry, FilesystemParams, FilesystemPlan, PathRange};

/// How the walk treats the access times of the directories it lists. Listing
/// a directory reads it, and the kernel moves the access time of a directory
/// read through a plain descriptor — for every directory of the tree, on each
/// of the three walks of a source run (analyze, and the fingerprint before and
/// after).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Atime {
    /// The source: every directory is listed through `O_NOATIME`, and one the
    /// kernel will not open that way (not ours, no `CAP_FOWNER`) is refused.
    Preserve,
    /// The source with `--allow-atime-updates`: `O_NOATIME` wherever the kernel
    /// allows it, a plain open (warned once per run) where it does not.
    Accept,
    /// The destination's read-back of its own tree, whose access times are no
    /// part of the contract.
    Ignore,
}

impl Atime {
    /// The policy of a source walk with `params`.
    pub(crate) fn of_source(params: &FilesystemParams) -> Self {
        if params.allow_atime_updates {
            Atime::Accept
        } else {
            Atime::Preserve
        }
    }
}

pub(crate) fn checked_root(params: &FilesystemParams, phase: Phase) -> Result<PathBuf> {
    if params.follow_symlinks {
        return Err(BackupError::phase(
            phase,
            "filesystem follow_symlinks is unsupported: it can escape the declared root",
        ));
    }
    if params.preserve_xattr {
        return Err(BackupError::phase(
            phase,
            "filesystem preserve_xattr is not implemented by the safe std+nix backend",
        ));
    }
    let root = PathBuf::from(&params.root);
    let meta = fs::metadata(&root).map_err(|e| io_error(phase, &root, e))?;
    if !meta.is_dir() {
        return Err(BackupError::phase(
            phase,
            format!("filesystem root is not a directory: {}", root.display()),
        ));
    }
    Ok(root)
}

/// Maximum directory nesting the walk will follow. `visit` recurses, so an
/// adversarially deep tree would otherwise overflow the stack — which aborts
/// the process instead of returning an error.
pub(crate) const MAX_WALK_DEPTH: usize = 1024;

pub(crate) fn relative_path(path: &str, phase: Phase) -> Result<PathBuf> {
    let rel = Path::new(path);
    // EVERY component must be a plain name. `CurDir` was previously accepted,
    // so a plan entry with path "." resolved to the destination root itself and
    // let peer-supplied mode/uid/gid/mtime be applied to an operator-chosen
    // directory; "a/./b" also aliased a second entry onto one target.
    if rel.as_os_str().is_empty()
        || rel.is_absolute()
        || !rel.components().all(|c| matches!(c, Component::Normal(_)))
    {
        return Err(BackupError::phase(
            phase,
            format!("unsafe filesystem plan path: {path:?}"),
        ));
    }
    // The stored string must be exactly the canonical component join, so the
    // plan cannot carry two spellings of one path. Compare the raw bytes:
    // `Path`'s own equality is component-based and would call "a/./b" equal to
    // "a/b".
    if rel.components().collect::<PathBuf>().as_os_str() != rel.as_os_str() {
        return Err(BackupError::phase(
            phase,
            format!("non-canonical filesystem plan path: {path:?}"),
        ));
    }
    Ok(rel.to_path_buf())
}

pub(crate) fn at_root(root: &Path, path: &str, phase: Phase) -> Result<PathBuf> {
    Ok(root.join(relative_path(path, phase)?))
}

/// `live`: the tree is a hot backup's, in use while it is walked. An entry
/// removed or replaced between its directory's listing and its own `lstat`
/// is left out, as if the walk had come a moment later, instead of failing
/// the walk.
pub(crate) fn collect(root: &Path, atime: Atime, live: bool) -> Result<FilesystemPlan> {
    collect_range(root, atime, None, None, live)
}

/// Hard-linked files seen so far, by `(device, inode)`: the path the walk met
/// first, which every other path of the inode becomes a `hardlink` entry to.
pub(crate) type Hardlinks = HashMap<(u64, u64), String>;

/// The entries of `range` (the whole tree when `None`), as [`collect`] lists
/// them. `seed` names the first path of known hard-linked inodes: a
/// multi-link file whose inode it names under another path becomes a
/// `hardlink` entry to that path, even when the path lies outside the range —
/// a segment's hard links to a file of an earlier segment.
pub(crate) fn collect_range(
    root: &Path,
    atime: Atime,
    range: Option<&PathRange>,
    seed: Option<&Hardlinks>,
    live: bool,
) -> Result<FilesystemPlan> {
    let mut entries = Vec::new();
    let mut links = Links {
        seed,
        seen: Hardlinks::new(),
        live,
    };
    walk(root, atime, range, &mut links, &mut |entry, _| {
        entries.push(entry);
        Ok(())
    })?;
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    let total_bytes = entries
        .iter()
        .filter(|e| e.kind == "file")
        .map(|e| e.size)
        .sum();
    Ok(FilesystemPlan {
        root: root.display().to_string(),
        entries,
        total_bytes,
        ownership_note: "uid/gid are restored only when destination has root or CAP_CHOWN".into(),
        range: range.cloned(),
        context: Vec::new(),
    })
}

/// What the walk hands each entry to: the entry and the `lstat` it came from.
pub(crate) type Visitor<'a> = dyn FnMut(FilesystemEntry, &fs::Metadata) -> Result<()> + 'a;

/// Walk the tree under `root` — limited to `range` when given — and hand every
/// entry to `out`, in walk order: a directory, then everything below it, then
/// its next sibling, siblings in byte order of their names. That is `Path`'s
/// own order, so the entries arrive sorted by it, and a range is a contiguous
/// run of them. A subtree that cannot reach the range is not listed at all, and
/// a name outside it is not even `lstat`ed unless it may be a directory that
/// leads into the range.
pub(crate) fn walk(
    root: &Path,
    atime: Atime,
    range: Option<&PathRange>,
    links: &mut Links<'_>,
    out: &mut Visitor<'_>,
) -> Result<()> {
    visit(root, Path::new(""), 0, atime, range, links, out)
}

/// The hard-link bookkeeping of one walk: the inodes it met itself, and the
/// first paths it was told of beforehand, which win.
#[derive(Default)]
pub(crate) struct Links<'a> {
    pub(crate) seed: Option<&'a Hardlinks>,
    pub(crate) seen: Hardlinks,
    /// The walk of a tree in use (a hot backup): see [`collect`].
    pub(crate) live: bool,
}

impl Links<'_> {
    /// The first path of inode `key`, if one is known.
    fn first(&self, key: &(u64, u64)) -> Option<&String> {
        self.seed
            .and_then(|seed| seed.get(key))
            .or_else(|| self.seen.get(key))
    }
}

fn visit(
    root: &Path,
    rel: &Path,
    depth: usize,
    atime: Atime,
    range: Option<&PathRange>,
    hardlinks: &mut Links<'_>,
    out: &mut Visitor<'_>,
) -> Result<()> {
    // `root.join("")` would add a trailing slash to every message about the root.
    let dir = if rel.as_os_str().is_empty() {
        root.to_path_buf()
    } else {
        root.join(rel)
    };
    if depth > MAX_WALK_DEPTH {
        return Err(BackupError::phase(
            Phase::Analyze,
            format!(
                "filesystem tree deeper than {MAX_WALK_DEPTH} levels at {}",
                dir.display()
            ),
        ));
    }
    // Keep the NAMES, not the `DirEntry`s. On Linux a `DirEntry` holds an `Arc`
    // on the directory stream it came from, so a `Vec<DirEntry>` alive across
    // the recursive call below pins that directory's file descriptor for the
    // whole subtree — one descriptor per level. A tree deeper than
    // `RLIMIT_NOFILE` then died with "Too many open files" instead of walking,
    // and `MAX_WALK_DEPTH` could never be reached to report its own refusal.
    // Nothing is lost: the entry's type comes from `symlink_metadata` below,
    // never from the directory stream. `list_names` closes its descriptor
    // before returning, for the same reason.
    //
    // The root may be a symlink the operator named; every directory below it
    // is opened with `O_NOFOLLOW`, so one swapped for a link since its parent
    // was listed fails instead of listing what the link points at.
    let names = match list_names(&dir, !rel.as_os_str().is_empty(), atime, |path, flags| {
        open(path, flags, Mode::empty())
    }) {
        Ok(names) => names,
        // Removed or replaced since its parent was listed: its subtree is
        // gone with it.
        Err(_) if hardlinks.live && !rel.as_os_str().is_empty() && !is_dir_now(&dir) => {
            return Ok(())
        }
        Err(error) => return Err(error),
    };

    for name in names {
        let path = dir.join(&name);
        let child_rel = rel.join(&name);
        // A POSIX name is an arbitrary byte string. Recording it lossily
        // renamed the entry (invalid bytes became U+FFFD), the destination
        // created the renamed path, and verification compared mangled against
        // mangled — so it passed. The plan carries names as UTF-8, so a name
        // that is not UTF-8 is refused here instead.
        let child_rel = require_utf8(&child_rel, &path, "name")?;
        let (in_range, below) = match (range, child_rel.to_str()) {
            (Some(range), Some(name)) => (range.contains(name), range.reaches_below(name)),
            _ => (true, true),
        };
        if !in_range && !below {
            continue;
        }
        let meta = match fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(error) if hardlinks.live && error.kind() == std::io::ErrorKind::NotFound => {
                continue
            }
            Err(error) => return Err(io_error(Phase::Analyze, &path, error)),
        };
        let file_type = meta.file_type();
        let mut entry = entry_from_meta(&child_rel, &meta);
        if file_type.is_dir() {
            entry.kind = "dir".into();
            if in_range {
                out(entry, &meta)?;
            }
            if below {
                visit(root, &child_rel, depth + 1, atime, range, hardlinks, out)?;
            }
            continue;
        }
        if !in_range {
            continue;
        }
        if file_type.is_symlink() {
            entry.kind = "symlink".into();
            // readlink(2) touches the link's own access time and has no
            // `O_NOATIME`: recording a link target moves it (subject to the
            // mount's `relatime`/`noatime`). A documented limit
            // (docs/modules/FILESYSTEM.md), not an oversight.
            let link = match fs::read_link(&path) {
                Ok(link) => link,
                // Removed, or replaced by something that is not a link.
                Err(error)
                    if hardlinks.live
                        && matches!(
                            error.kind(),
                            std::io::ErrorKind::NotFound | std::io::ErrorKind::InvalidInput
                        ) =>
                {
                    continue
                }
                Err(error) => return Err(io_error(Phase::Analyze, &path, error)),
            };
            entry.target = Some(
                require_utf8(&link, &path, "symlink target")?
                    .to_string_lossy()
                    .into_owned(),
            );
            out(entry, &meta)?;
        } else if file_type.is_file() {
            let key = (meta.dev(), meta.ino());
            if meta.nlink() > 1 {
                match hardlinks.first(&key) {
                    // A seeded walk knows this inode's first path already; the
                    // entry at that path itself stays a file.
                    Some(first) if *first != entry.path => {
                        entry.kind = "hardlink".into();
                        entry.size = 0;
                        entry.hardlink_to = Some(first.clone());
                    }
                    Some(_) => {}
                    None => {
                        hardlinks.seen.insert(key, entry.path.clone());
                    }
                }
            }
            out(entry, &meta)?;
        } else if file_type.is_fifo() {
            // A FIFO carries no data: what has to survive is the node itself
            // plus its metadata. Whatever is queued inside it belongs to the
            // processes at either end, not to the filesystem.
            entry.kind = "fifo".into();
            entry.size = 0;
            out(entry, &meta)?;
        } else if file_type.is_char_device() || file_type.is_block_device() {
            entry.kind = if file_type.is_char_device() {
                "chardev".into()
            } else {
                "blockdev".into()
            };
            entry.size = 0;
            entry.rdev = Some(meta.rdev());
            out(entry, &meta)?;
        } else if file_type.is_socket() {
            // A unix socket exists only while a process holds it bound: the
            // inode can be recreated, but it would be a dead node that no
            // listener owns. Copying it would certify something the source
            // does not have.
            return Err(BackupError::phase(
                Phase::Analyze,
                format!(
                    "unsupported filesystem entry (a unix socket cannot be reproduced): {}",
                    path.display()
                ),
            ));
        } else {
            return Err(BackupError::phase(
                Phase::Analyze,
                format!("unsupported filesystem entry: {}", path.display()),
            ));
        }
    }
    Ok(())
}

/// The entry names of directory `dir`, sorted, without `.` and `..`, read
/// through a descriptor opened by `opener` and closed before returning.
/// `nofollow` refuses a symlink in place of the directory. Under
/// [`Atime::Preserve`] and [`Atime::Accept`] the descriptor carries
/// `O_NOATIME`, so listing leaves the directory's access time alone — the same
/// guard, the same refusal and the same `--allow-atime-updates` escape as for
/// file reads (`source::NoAtimeReader`).
///
/// `opener` is a seam: `O_NOATIME` fails with `EPERM` only on a directory this
/// process neither owns nor has `CAP_FOWNER` over, which a unit test cannot
/// create without root. The tests inject that answer instead.
pub(crate) fn list_names(
    dir: &Path,
    nofollow: bool,
    atime: Atime,
    mut opener: impl FnMut(&Path, OFlag) -> nix::Result<OwnedFd>,
) -> Result<Vec<OsString>> {
    let mut flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC;
    if nofollow {
        flags |= OFlag::O_NOFOLLOW;
    }
    let opened = match atime {
        Atime::Ignore => opener(dir, flags),
        Atime::Preserve | Atime::Accept => match opener(dir, flags | OFlag::O_NOATIME) {
            Err(Errno::EPERM) if atime == Atime::Preserve => {
                return Err(BackupError::phase(
                    Phase::Analyze,
                    format!(
                        "cannot list {} without updating its access time (O_NOATIME needs \
                         ownership or CAP_FOWNER); run as the directory owner or root, or pass \
                         --allow-atime-updates to accept atime changes on the source",
                        dir.display()
                    ),
                ));
            }
            Err(Errno::EPERM) => {
                crate::source::atime_fallback_accepted();
                opener(dir, flags)
            }
            other => other,
        },
    };
    let fd = opened.map_err(|error| match error {
        // A symlink under `O_NOFOLLOW`, or no longer a directory at all.
        Errno::ELOOP | Errno::ENOTDIR => BackupError::phase(
            Phase::Analyze,
            format!(
                "{} is no longer a directory below the root (it changed type since its parent \
                 was listed)",
                dir.display()
            ),
        ),
        error => BackupError::phase(Phase::Analyze, format!("{}: {error}", dir.display())),
    })?;
    let listing_error =
        |error: Errno| BackupError::phase(Phase::Analyze, format!("{}: {error}", dir.display()));
    let mut names = Vec::new();
    for entry in Dir::from_fd(fd).map_err(listing_error)? {
        let name = entry
            .map_err(listing_error)?
            .file_name()
            .to_bytes()
            .to_vec();
        if name != b"." && name != b".." {
            names.push(OsString::from_vec(name));
        }
    }
    names.sort();
    Ok(names)
}

/// Whether `path` is a directory, not following a symlink, at this moment.
fn is_dir_now(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|meta| meta.is_dir())
}

/// Return `path` unchanged when it is valid UTF-8, otherwise a phase-tagged
/// error naming the offending on-disk path.
fn require_utf8(path: &Path, on_disk: &Path, what: &str) -> Result<PathBuf> {
    if path.to_str().is_some() {
        return Ok(path.to_path_buf());
    }
    Err(BackupError::phase(
        Phase::Analyze,
        format!(
            "{} is not valid UTF-8 and cannot be carried in a plan: {}",
            what,
            on_disk.display()
        ),
    ))
}

pub(crate) fn entry_from_meta(rel: &Path, meta: &fs::Metadata) -> FilesystemEntry {
    FilesystemEntry {
        path: rel.to_string_lossy().into_owned(),
        kind: "file".into(),
        size: meta.len(),
        mode: meta.mode(),
        uid: meta.uid(),
        gid: meta.gid(),
        // Pre-1970 mtimes are legal on ext4/xfs; clamping them to the epoch
        // silently changed the timestamp AND made verification agree with the
        // clamped value.
        mtime: meta.mtime(),
        mtime_nsec: meta.mtime_nsec().max(0) as u32,
        target: None,
        hardlink_to: None,
        rdev: None,
        xattrs: BTreeMap::new(),
    }
}

pub(crate) fn io_error(phase: Phase, path: &Path, error: std::io::Error) -> BackupError {
    BackupError::phase(phase, format!("{}: {error}", path.display()))
}
