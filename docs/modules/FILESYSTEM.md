# filesystem module

1:1 copy of a directory tree from source to an empty destination root over the
streaming channel. The destination must be absent or empty, unless
`overwrite=true` (`--overwrite`): then every existing entry under the root is
deleted after preflight and before the first payload byte. The overwrite is
confirmed by naming the root exactly as configured — typed at the prompt, which
also shows the directory a relative or symlinked path resolves to, or given
ahead with `--confirm-overwrite`; `--yes` never confirms it. The root directory
itself stays (it may be a mount point); entries are classified without following
links, so a symlink is unlinked and never traversed, and nothing outside the
root is touched. A symlinked root, a non-directory root and `/` are refused.

## What is preserved

| Attribute | Source (read) | Destination (restore) | Privilege |
|-----------|---------------|------------------------|-----------|
| file contents | always | always | none |
| mode (rwx, setuid/gid, sticky) | always | always | none |
| mtime | always | always | none |
| symlinks / hardlinks | always | recreated | none |
| FIFOs (named pipes) | the node, never its contents | recreated | none |
| character / block device nodes | the node and its device number | recreated | **root or `CAP_MKNOD`** |
| unix sockets | **refused while analyzing** | — | — |
| **uid / gid (ownership)** | always (recorded in plan) | **only when privileged** | **root or `CAP_CHOWN`** |
| xattrs | not yet supported | not yet supported | — |
| **access time (atime) of the source** | left untouched (`O_NOATIME`, files **and** directories); symlinks excepted, see Current limits | — | **ownership or `CAP_FOWNER`** of every file and directory; without it the run fails unless `--allow-atime-updates` is passed |

On privileged restores ownership is applied before the final permission bits:
POSIX `chown` clears setuid/setgid on regular files, so the reverse order would
silently turn modes such as `04755` into `0755`.

The **destination root itself** is not restored: its own mode, ownership and
mtime stay whatever the operator created them as. Only the entries *inside* the
tree are reproduced. Give the root the permissions you want before the run.

Files and directories are created owner-only (`0600` / `0700`) and widened to
their recorded mode once the content and ownership are in place, so a restore
never leaves a world-readable window on a file whose final mode is private. The
same applies to FIFOs and device nodes; their mode is set without ever opening
them, because opening a FIFO waits for a peer and opening a device talks to the
device.

A FIFO carries no data item: what is in the pipe belongs to the processes at
either end, not to the filesystem. A unix socket is refused instead of
recreated — the inode can be made, but it would be a dead node that no listener
owns, and copying it would certify something the source does not have:

```text
[Analyze] unsupported filesystem entry (a unix socket cannot be reproduced): /srv/data/app.sock
```

Device nodes are the one kind whose restore needs a capability of its own, and
the destination says so at preflight rather than failing halfway through:

```text
restoring device nodes needs root or CAP_MKNOD (2 device entries in the plan)
```

## The sudo / ownership case (important)

`chown`-ing a restored file to an arbitrary `uid`/`gid` is a privileged operation on
Linux. It requires the **destination** process to run as `root` or hold `CAP_CHOWN`.

- **With privilege** (recommended for system backups): run the destination under
  `sudo`. Ownership is restored exactly:
  ```sh
  sudo rust-backup filesystem destination --to coord:7835 --channel fs --root /restore --yes
  ```
- **Without privilege**: the default ownership-preserving contract fails during
  **preflight** if any planned `uid`/`gid` cannot be honored. Use
  `--no-preserve-ownership` only when running-user ownership is intentional;
  this explicit reduced contract still verifies contents, modes, mtimes and links.

The **source** never needs privilege — it only reads (opened read-only, with
`O_NOATIME` where the platform allows, so the source's access times are not even
touched, upholding I-IMMUT).

Ownership preservation is on by default and has no positive flag of its own:
`--no-preserve-ownership` is the explicit opt-out. In YAML and `-P` the setting
keeps its underlying name, `preserve_ownership: true|false`.

## Completion proof

Before reporting verified completion, the destination rescans the root and
compares the exact planned path/type set, sizes, modes, mtimes, symlink and
hardlink topology, requested ownership and xattrs. It then reopens every regular
file and reproduces all item and payload BLAKE3 commitments. Extra, missing,
unreadable, changed or truncated entries fail the run. A directory's own
`st_size` is not compared: it is an allocation detail of the destination file
system, not content (it differs between ext4, XFS, btrfs and tmpfs for the same
entries), and comparing it failed cross-filesystem restores of correct trees.

After the last metadata is applied the destination flushes the restored file
system (`syncfs` on Linux), so "verified" is not reported for data still only in
the page cache.

## Plan hardening (the destination treats the plan as hostile input)

The plan arrives over the wire, so every path and mode in it is attacker-
controlled from the destination's point of view. Concretely:

- Every entry path must be a **canonical relative path made only of plain
  components**. `..`, absolute paths, `.`, `a/./b` and `a//b` are all refused.
  `.` used to be accepted, which let a plan re-permission and re-own the
  operator's destination root itself.
- Entry paths must be **unique**, and `kind` must agree with the presence of a
  symlink/hardlink target. Two entries for one path let a later entry act on
  what an earlier one created there.
- The mode is applied with `open(O_NOFOLLOW)` + `fchmod`, never with
  `chmod(2)`, which follows symlinks. Payload bytes are written through
  `O_NOFOLLOW` too. Without this, a plan could plant a symlink and have the
  restore chmod (setuid included) or overwrite the link's target — anywhere on
  a host whose restore runs as root, which is exactly how ownership-preserving
  restores run.
- A plan that carries extended attributes is refused at preflight, since this
  build does not restore them.
- Directory creation never follows a symlink planted in the destination.
  `create_dir_all` treats a symlink that points at a directory as an existing
  directory, so anything able to write the destination's parent between the
  emptiness check and the restore could redirect the whole tree elsewhere.
  Planned directories are therefore created one level at a time, and a path that
  already exists must be a real directory (`symlink_metadata`, which does not
  follow) or the restore stops:

  ```text
  [Apply] destination path was replaced by a symlink during restore: /restore/a
  ```

  The destination root gets the same check, reported as
  `destination root is a symlink: /restore`.
- Metadata verification sorts the received entries before comparing, so it does
  not depend on the peer's ordering.
- The plan's stream items must be exactly its regular-file entries: one item
  per distinct file (hardlink aliases share one), with a unique id and the
  entry's size. A plan that announces an item for a directory, repeats an id,
  omits a file's item or disagrees on a size is refused before anything is
  written.

Names are carried in the plan as UTF-8. A source path or symlink target that is
not valid UTF-8 fails analysis with the offending on-disk path, rather than
being silently renamed to contain U+FFFD — which the destination would then
create, and which verification (comparing mangled against mangled) would
accept. Modification times are signed, so pre-1970 timestamps round-trip
instead of being clamped to the epoch.

The source walk is depth-bounded (1024 levels): it recurses, and an
adversarially deep tree would abort the process rather than return an error.

## Immutability

Files are read with `O_RDONLY` and `O_NOATIME`, and directories are listed
through a descriptor opened `O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_NOATIME`,
so a backup leaves even the access times untouched. Directories matter as much
as files: listing one is a read (`getdents`), the walk lists every directory of
the tree on each source walk (the fingerprint before, whose walk the analysis
reuses, and the fingerprint after), and through a plain descriptor each of them moved the directory's atime
— on a `relatime` mount whenever it was older than a day or not newer than the
directory's mtime/ctime. The kernel allows `O_NOATIME` only to the owner or to a
process with `CAP_FOWNER`; for anything else it answers `EPERM`, and the read
would move the atime — a change to the source. That is a failure, not a
fallback:

```text
[Analyze] cannot open /srv/data/file.bin without updating its access time
(O_NOATIME needs file ownership or CAP_FOWNER); run as the file owner or root,
or pass --allow-atime-updates to accept atime changes on the source
[Analyze] cannot list /srv/data/spool without updating its access time
(O_NOATIME needs ownership or CAP_FOWNER); run as the directory owner or root,
or pass --allow-atime-updates to accept atime changes on the source
```

The refusal comes from the first fingerprint, so it lands before any byte is
transferred and nothing on either host has been touched. Run as the owner or as
root, or pass `--allow-atime-updates` to accept the atime change explicitly —
with the flag the run continues and warns once, for files and directories
alike, `atime updates on the source accepted by --allow-atime-updates`.

The destination's read-back of its own tree lists without `O_NOATIME`: its
access times are not part of the contract.

Nothing on the source is written, and the run is bracketed by two fingerprints
over paths, metadata, link targets and contents. The vector list, the
fingerprint contract and the access-time rule are in
[docs/IMMUTABILITY.md](../IMMUTABILITY.md).

### Reading a tree that changes under the run

The plan is the walk's record of the tree, and the tree can change before a
file is read. The source therefore opens every planned file **below the root
without following a symlink anywhere on its path**: each directory is opened
from the one before it with `O_NOFOLLOW`, and the file itself with
`O_NOFOLLOW | O_NONBLOCK`, then checked to still be a regular file. Opening
`root/path` by name would follow a directory swapped for a link
(`a -> /root`) and stream a file from outside the declared root — and the
closing fingerprint only notices after the bytes have left. Such a swap, a
symlink or FIFO put in place of a file (a FIFO would otherwise block the open
forever, waiting for a writer), and a file that vanished all fail the run,
naming the path:

```text
[Transfer] /srv/data/a/f is no longer a regular file below the root (it, or a
directory on its path, changed type since the tree was walked)
```

A file that grows is refused at the first byte past its planned size —
`source file grew while streaming: <path>` — instead of after streaming however
much it grew; one that shrinks fails with `source file changed size while
streaming`. The fingerprint reads through the same opener, so the audit reads
exactly the objects the transfer reads. The root itself is resolved normally: a
symlinked source root is followed, as the operator named it.

Files are read by one blocking thread in full 1 MiB wire chunks, at most four
chunks ahead of the sink, and hashed there; a slow source filesystem stalls the
item, never a runtime worker (and with it the transport heartbeats). A sink
waiting on a full transport window fills that queue and stops the reader, so
backpressure still reaches the disk.

**What that costs.** The fingerprint hashes every file's full contents, and it
runs twice — before the transfer and after it. A backup therefore reads the
source tree **three times**: once for the baseline, once to stream it, once to
prove it did not change. On a tree of a few gigabytes this is the dominant cost
of the run, and on a slow disk it roughly triples the time a plain copy would
take. It is not an optimisation that was forgotten: it is the evidence behind
`BACKUP VERIFIED: source unchanged`, and a fingerprint over metadata alone would
certify a tree whose contents had been rewritten in place.

What can be made faster is how it reads. The fingerprint hashes file contents
with `audit_jobs` threads (default 4, `--audit-jobs`, 1..=64), each opening
files through its own `Tree` with the same opener the transfer uses, and cuts
a file larger than 256 MiB into segments that different threads read with
`pread`; the content enters the digest as the BLAKE3 of each segment, in order
(prefix `rust-backup/fs-fingerprint/v2`). The last segment of a file reads to
end of file, so a file that grew after the walk still reads as changed. The
analysis reuses the walk the pre-run fingerprint made instead of walking the
tree again. On a single spinning disk, concurrent reads can be slower than one;
`--audit-jobs 1` reads one file at a time as before.

## Hot backup (`hot_backup`)

`--hot-backup` on both peers copies a tree that stays in use. No fingerprint is
taken — not before, not after, not per segment; a segmented hot run plans each
segment with a fresh walk of its range. The walk leaves out an entry that
vanishes under it (`ENOENT` on `lstat`, a link gone before `readlink`, a
directory removed while it is listed). Each file is then read whole when it is
streamed:

- removed, or replaced by another kind of entry (`ENOENT`, `ELOOP`, `ENOTDIR`,
  not a regular file at open), or of another size than the walk saw — at open,
  or growing or shrinking while it is read — it is **skipped**: the source sends
  `ItemSkipped` with the reason and goes on;
- rewritten in place at the same size, it is copied as it reads.

The destination drops the uncommitted active file of a skipped item, leaves out
every hard link to it (in a later segment too: a link whose earlier-segment
target is absent is not restored, where a cold run would refuse the segment),
and verifies the rest against the bytes and BLAKE3 the source read; restored
metadata are the walk's. The plan is `BackupMode::HotSnapshot`, which a
destination restores only with its own `hot_backup`; a cold plan refuses
`ItemSkipped`.

## Best-effort restore (`dangerous_skip_verify`)

`--dangerous-skip-verify` (destination only) writes what the filesystem takes
and records the rest; nothing is read back and nothing the run wrote is
removed — not the active file of a failed or interrupted run either
(`ActiveFile::keep`). The guard `destination-empty` still refuses a non-empty
root unless `--overwrite`; every other failed check (`ownership`,
`special_files`, …) is recorded and the run goes on.

- An entry that cannot be created (`directory …`, `file …`, `symlink …`,
  `hardlink …`, a special node) is recorded and the next one is created. A
  file whose write fails part-way keeps what was written, is recorded, and the
  rest of its stream is discarded.
- Metadata are applied per entry and recorded per entry (`metadata of …`); a
  file that was never created is recorded once, not again for its metadata.
- On a hot backup the source gives up a file it cannot open (`ItemSkipped`)
  instead of failing — only for a best-effort destination, which records it.
  A cold backup's audit reads every file before the transfer and still stops
  at an unreadable one: that is the source, and it does not change.

`e2e/dangerous_skip_verify.sh filesystem` is the live proof.

## Current limits

- `--follow-symlinks` is rejected. Following a link could escape the declared
  source root and would no longer preserve that link faithfully.
- `--preserve-xattr` is rejected for now. The module uses only safe `std` +
  `nix` APIs under the workspace `forbid(unsafe_code)` rule; xattr support will
  be added when a safe implementation fits that constraint.
- Regular file reads and directory listings use Linux `O_NOATIME`. If the
  caller neither owns the file or directory nor holds `CAP_FOWNER`, the kernel
  rejects that flag and the run fails unless `--allow-atime-updates` accepts
  the access-time change (see "Immutability").
- **Symlink access times move.** Recording a link's target is a `readlink(2)`,
  which touches the link's own atime and has no `O_NOATIME` equivalent; the
  mount's `relatime`/`noatime` options are the only control. Back up through a
  `noatime` mount (a read-only `noatime` bind mount of the tree will do) if
  even that must not change. Files and directories are unaffected.
- **`O_NOATIME` is advisory on some filesystems.** NFS clients ignore it (the
  server decides the atime), as do some FUSE filesystems; there a backup can
  move access times whatever the flags. Mount such sources `noatime`, or accept
  it explicitly.
- The destination root's own metadata is never restored (see above).
- **Sparse files are restored dense.** A file with holes comes back with the
  same size and byte-for-byte the same content — the holes read as zeros, and
  that is what is written — so the restore is correct but can occupy more disk
  space than the source did. Nothing in the plan records where the holes were.
- Extended attributes and POSIX ACLs are **not captured at all**, so a restore
  cannot reproduce them; asking for them with `--preserve-xattr` is refused
  while connecting rather than silently dropped.
- **A tree larger than one plan is copied as a segmented run** (1.2.0). A plan
  is still bounded by the item ceiling (`MAX_PLAN_ITEMS`), but a tree of more
  than 100 000 entries is cut into segments, each run through the whole cycle
  in turn (see "Segmented runs" below). At most 10 000 segments per run.
- **The source tree is read three times per run**: the fingerprint before, the
  transfer, and the fingerprint after. The fingerprint hashes every file's
  contents, which is what lets it catch a change that preserved size and mtime,
  and I-IMMUT requires it on both sides of the run — including a run that
  failed. Budget roughly three times the tree's size in source reads, and note
  that the destination read-back adds a fourth full read on its own side.
- **The walk itself reads by path.** File contents are opened without
  following any symlink below the root (see "Reading a tree that changes under
  the run"), but the directory listing and `lstat` metadata of the walk are
  path-based: a directory swapped for a link *during the walk* is listed through
  that link, so the plan can carry names and metadata (never contents) from
  outside the root. The read of any such file then fails the run, and the
  closing fingerprint reports the drift. Back up trees whose directories
  untrusted users cannot rename while the run is in progress.
- Unix sockets are refused while analyzing (see "What is preserved"). FIFOs and
  device nodes round-trip, devices only where the destination has root or
  `CAP_MKNOD`.
- `SIGINT`/`SIGTERM` abort the run: the active item is removed, no `VERIFIED`
  line is printed, and the process exits non-zero with an explicit "interrupted
  by SIGINT/SIGTERM" message. Items already completed before the signal stay on
  disk — an interrupted restore leaves a partial *tree*, never a partial *file*,
  and nothing about it is certified.

## Invariant notes

- **I-IMMUT**: the source tree is opened read-only; the module computes a tree
  fingerprint (path + metadata + content hash) before and after and asserts equality.
- **I-NOTEMP**: files stream in full 1 MiB chunks straight into the channel, at
  most four chunks read ahead; nothing is copied to a staging directory.
- An item is published directly at its final path, but its active file is removed
  on EOF, Abort, integrity failure, write error, or ENOSPC; a truncated active
  file is never left looking committed.
- The privileged matrix verifies exact ownership/modes, default non-root
  preflight refusal, the explicit ownership opt-out, interrupted-file cleanup,
  source immutability, and formal persisted read-back evidence.

## Segmented runs

A tree of more than 100 000 entries is copied as one run cut into segments
(`Source::segment_layout`, `rb_core::session`):

- **Walk order.** The walk lists a directory, then everything below it, then
  its next sibling, siblings in byte order of their names: `Path`'s own
  component order. In that order every directory's subtree is one contiguous
  run of paths, so a segment is a range `after < path <= upto`
  (`FilesystemPlan::range`) and a walk of the range never lists a subtree that
  cannot reach it (`PathRange::reaches_below`). The first range has no lower
  bound, the last no upper one, so the ranges cover every possible path once.
- **Layout and run fingerprint.** One metadata-only walk — no file is opened —
  hashes every entry's path, kind, size, mode, owner, mtime, link target,
  device number, inode, link count and **ctime**, and cuts the tree into
  ranges of at most 50 000 entries (fewer when paths are long: a 64 MiB plan
  budget). The same walk again after the last segment must give the same
  digest. The ctime is what makes a metadata walk enough: the kernel moves it on
  every write to a file's content or metadata and no system call sets it back,
  so a file rewritten in place with its size and mtime restored — in a segment
  already verified — still fails the run (`SourceMutated`).
- **Segment fingerprint.** Each segment's entries and the full content of its
  files are hashed before and after its transfer, as a single run hashes the
  whole tree: file contents are still read three times per run.
- **Hard links.** The layout records the first path of every multi-link inode
  in walk order and seeds each segment's walk with it, so a hard link always
  names a file in its own segment or an earlier one, already restored. The
  destination accepts a link target outside the plan only if it precedes the
  range, and links it only if it is a regular file.
- **Directories spanning segments.** A segment carries the directories above
  its first entry (`FilesystemPlan::context`, the only directories above any of
  its entries that lie outside it) with their metadata. The destination makes
  them owner-writable before writing (an earlier segment may have given them a
  read-only mode) and applies their mode, owner and mtime again afterwards, so
  the final tree equals a single run's. The destination refuses a context entry
  that is not a directory above the range's lower bound.
- **Destination scope.** The first segment finds the root empty or empties it
  (`--overwrite`); later segments never delete anything and refuse to start if
  anything already sits in their range. Preflight and read-back walk the range
  only.

