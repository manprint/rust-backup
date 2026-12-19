use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::Path;

use nix::fcntl::{AtFlags, OFlag, AT_FDCWD};
use nix::sys::stat::{fchmodat, mknod, utimensat, FchmodatFlags, Mode, SFlag, UtimensatFlags};
use nix::sys::time::TimeSpec;
use nix::unistd::{fchownat, mkfifo, Gid, Uid};
use rb_core::best_effort::Failures;
use rb_core::channel::{ChunkEvent, ChunkSource};
use rb_core::error::{BackupError, Phase, Result};
use rb_core::module::OverwriteTarget;
use rb_core::plan::{BackupMode, BackupPlan, Preflight};

use crate::source::payload;
use crate::walk::{at_root, io_error};
use crate::{FilesystemEntry, FilesystemParams, FilesystemPlan};

pub(crate) fn validate_destination_params(params: &FilesystemParams) -> Result<()> {
    if params.follow_symlinks || params.preserve_xattr {
        return Err(BackupError::phase(
            Phase::Connect,
            "filesystem follow_symlinks and preserve_xattr are not supported by this safe backend",
        ));
    }
    Ok(())
}

/// The reachability check made before the transport opens: the restore needs
/// `root` to be a directory, or to be creatable — absent, under a directory
/// that exists. Reads metadata only; the preflight still decides the rest.
pub(crate) fn probe_root(root: &Path) -> Result<()> {
    match std::fs::metadata(root) {
        Ok(meta) if meta.is_dir() => Ok(()),
        Ok(_) => Err(BackupError::phase(
            Phase::Connect,
            format!(
                "filesystem destination root is not a directory: {}",
                root.display()
            ),
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let parent = match root.parent() {
                Some(parent) if !parent.as_os_str().is_empty() => parent,
                _ => Path::new("."),
            };
            if parent.is_dir() {
                Ok(())
            } else {
                Err(BackupError::phase(
                    Phase::Connect,
                    format!(
                        "filesystem destination root {} is absent and cannot be created: \
                         {} is not a directory",
                        root.display(),
                        parent.display()
                    ),
                ))
            }
        }
        Err(error) => Err(BackupError::phase(
            Phase::Connect,
            format!("filesystem destination root {}: {error}", root.display()),
        )),
    }
}

/// What this process is allowed to do, resolved once so preflight and the
/// tests can answer the same question the same way — the tests build the
/// capability set instead of the kernel.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Capabilities {
    pub(crate) chown: bool,
    pub(crate) mknod: bool,
}

impl Capabilities {
    fn current() -> Self {
        Self {
            chown: has_cap_chown(),
            mknod: has_cap_mknod(),
        }
    }
}

/// What `--overwrite` puts at stake, for the operator to confirm before
/// anything is applied; `None` without `--overwrite`. Named by the root as
/// configured; the directory it resolves to is shown too, because a symlink or
/// a relative path can put a familiar name on an unexpected place.
pub(crate) fn overwrite_target(params: &FilesystemParams) -> Option<OverwriteTarget> {
    if !params.overwrite {
        return None;
    }
    let root = Path::new(&params.root);
    let resolved = fs::canonicalize(root)
        .or_else(|_| std::path::absolute(root))
        .map_or_else(|_| params.root.clone(), |path| path.display().to_string());
    let mut identity = vec![("root".to_string(), params.root.clone())];
    if resolved != params.root {
        identity.push(("resolves to".to_string(), resolved));
    }
    Some(OverwriteTarget {
        confirm: params.root.clone(),
        identity,
        effect: "every entry already under the root is DELETED before the first payload byte, \
                 then the source tree is restored in its place"
            .into(),
    })
}

pub(crate) async fn validate(params: &FilesystemParams, plan: &BackupPlan) -> Result<Preflight> {
    let (params, plan) = (params.clone(), plan.clone());
    crate::blocking(Phase::Validate, move || {
        validate_with(&params, &plan, Capabilities::current())
    })
    .await
}

pub(crate) fn validate_with(
    params: &FilesystemParams,
    plan: &BackupPlan,
    caps: Capabilities,
) -> Result<Preflight> {
    let payload = payload(plan, Phase::Validate)?;
    validate_entries(&payload)?;
    validate_items(&plan.items, &payload)?;
    let root = Path::new(&params.root);
    let parent = root.parent().unwrap_or_else(|| Path::new("."));
    let parent_ok = parent.is_dir();
    let (empty_ok, empty_detail) = if !first_part(plan) {
        // A later segment of a run lands next to the earlier ones: the root is
        // not empty, but nothing may sit in this segment's own range yet, and
        // what it builds on — the directories above it, the files its hard
        // links point at — must be what the earlier segments restored.
        let hot = plan.mode == BackupMode::HotSnapshot;
        match later_segment_refusal(root, &payload, hot)? {
            Some(reason) => (false, reason),
            None => (
                true,
                String::from(
                    "the segment's part of the destination is empty; earlier segments in place",
                ),
            ),
        }
    } else if destination_is_empty(root)? {
        (true, String::from("destination root is absent or empty"))
    } else if !params.overwrite {
        (
            false,
            String::from(
                "destination root must be absent or empty; pass --overwrite to delete its \
                 existing entries first",
            ),
        )
    } else {
        match overwrite_refusal(root) {
            Some(reason) => (false, reason),
            None => (
                true,
                format!(
                    "--overwrite: the {} existing entries in {} will be deleted before the \
                     first payload byte",
                    top_level_entries(root)?,
                    root.display()
                ),
            ),
        }
    };
    let ownership_possible = caps.chown;
    // Device nodes are the one kind whose creation needs a capability of its
    // own. Saying so at preflight is the difference between "this restore
    // cannot work here" and a run that fails halfway through apply.
    let device_entries = payload
        .entries
        .iter()
        .filter(|entry| matches!(entry.kind.as_str(), "chardev" | "blockdev"))
        .count();
    let ownership_needed = params.preserve_ownership
        && payload
            .entries
            .iter()
            .any(|entry| entry.uid != current_uid() || entry.gid != current_gid());
    Ok(Preflight::pass()
        .check(
            "destination-parent",
            parent_ok,
            format!("{}", parent.display()),
        )
        // A guard: what the root already holds is replaced only with
        // `--overwrite`, best effort or not.
        .guard("destination-empty", empty_ok, empty_detail)
        .check(
            "ownership",
            !ownership_needed || ownership_possible,
            if ownership_needed && !ownership_possible {
                String::from(
                    "exact uid/gid restore requires root or CAP_CHOWN; use --no-preserve-ownership to explicitly exclude ownership from the restore contract",
                )
            } else if params.preserve_ownership {
                String::from("uid/gid restoration is available")
            } else {
                String::from("uid/gid restoration intentionally disabled")
            },
        )
        .check(
            "special_files",
            device_entries == 0 || caps.mknod,
            if device_entries > 0 && !caps.mknod {
                format!(
                    "restoring device nodes needs root or CAP_MKNOD ({device_entries} device entries in the plan)"
                )
            } else if device_entries > 0 {
                format!("{device_entries} device nodes can be recreated")
            } else {
                String::from("no device nodes in the plan")
            },
        )
        .check(
            "estimated-bytes",
            true,
            format!("{} bytes to restore", payload.total_bytes),
        ))
}

pub(crate) async fn stream_in(
    params: &FilesystemParams,
    plan: &BackupPlan,
    src: &mut dyn ChunkSource,
    failures: Option<&Failures>,
) -> Result<()> {
    let payload = std::sync::Arc::new(payload(plan, Phase::Apply)?);
    let items = plan.items.clone();
    let prepared = std::sync::Arc::clone(&payload);
    let overwrite = params.overwrite;
    let first = first_part(plan);
    let hot = plan.mode == BackupMode::HotSnapshot;
    let root_path = std::path::PathBuf::from(&params.root);
    let ledger = failures.cloned();
    crate::blocking(Phase::Apply, move || {
        validate_entries(&prepared)?;
        validate_items(&items, &prepared)?;
        let root = root_path.as_path();
        if !first {
            // Never emptied: the root holds the earlier segments of the run.
            if let Some(reason) = later_segment_refusal(root, &prepared, hot)? {
                return Err(BackupError::phase(Phase::Apply, reason));
            }
            create_destination_root(root)?;
            open_context(root, &prepared)?;
            return create_directories_with(root, &prepared, ledger.as_ref());
        }
        if !destination_is_empty(root)? {
            if !overwrite {
                return Err(BackupError::phase(
                    Phase::Apply,
                    format!(
                        "filesystem destination must be empty before restore: {}",
                        root.display()
                    ),
                ));
            }
            clear_destination_root(root)?;
        }
        create_destination_root(root)?;
        create_directories_with(root, &prepared, ledger.as_ref())
    })
    .await?;
    let root = Path::new(&params.root);

    let by_id: HashMap<_, _> = plan.items.iter().map(|item| (item.id, item)).collect();
    let mut active: Option<ActiveFile> = None;
    // The files the source gave up, by path.
    let mut skipped: HashSet<String> = HashSet::new();
    // A best-effort restore keeps what it wrote of a file it could not finish,
    // and drops the rest of that file's events.
    let keep = failures.is_some();
    let mut broken: Option<u32> = None;
    // The files a best-effort restore could not write, by path.
    let mut unwritten: Vec<String> = Vec::new();
    loop {
        let event = src.next().await?;
        let (item_id, ends) = match &event {
            ChunkEvent::Chunk { item_id, .. } => (*item_id, false),
            ChunkEvent::ItemEnd { item_id, .. } | ChunkEvent::ItemSkipped { item_id, .. } => {
                (*item_id, true)
            }
            ChunkEvent::End => break,
        };
        if broken == Some(item_id) {
            if ends {
                broken = None;
            }
            continue;
        }
        let applied = apply_event(root, &by_id, &mut active, &mut skipped, event, keep);
        let Err(error) = applied else { continue };
        let Some(failures) = failures else {
            return Err(error);
        };
        let name = by_id.get(&item_id).map_or("?", |item| item.name.as_str());
        failures.record_error(format!("file {name}"), &error);
        unwritten.push(name.to_string());
        // Kept as far as it got: a best-effort file is never removed.
        drop(active.take());
        if !ends {
            broken = Some(item_id);
        }
    }
    if let Some(file) = active.take() {
        let error = BackupError::phase(
            Phase::Apply,
            "filesystem stream ended before item completion",
        );
        let Some(failures) = failures else {
            return Err(error);
        };
        failures.record_error(format!("file {}", file.path.display()), &error);
    }
    // A file that failed before any of it was written is as absent as one the
    // source gave up: its metadata is not applied, which would only record a
    // second failure for it.
    for name in unwritten {
        let exists = at_root(root, &name, Phase::Apply)
            .ok()
            .and_then(|path| fs::symlink_metadata(path).ok())
            .is_some();
        if !exists {
            skipped.insert(name);
        }
    }
    let chown = params.preserve_ownership && has_cap_chown();
    let root_path = root.to_path_buf();
    let ledger = failures.cloned();
    crate::blocking(Phase::Apply, move || {
        // A hot backup — or a best-effort restore — restores what arrived:
        // nothing for a skipped file, nor for the hard links to it.
        let absent = if hot || ledger.is_some() {
            absent_entries(&root_path, &payload, &skipped)
        } else {
            HashSet::new()
        };
        let restored = if absent.is_empty() {
            payload
        } else {
            std::sync::Arc::new(without(&payload, &absent))
        };
        let ledger = ledger.as_ref();
        create_nodes_with(&root_path, &restored, ledger)?;
        apply_metadata_with(&root_path, &restored, chown, ledger)?;
        settle(
            ledger,
            || "sync the destination".to_string(),
            sync_destination(&root_path),
        )
    })
    .await
}

/// `result`, or — a best-effort restore — `Ok` once its error is recorded as
/// `what`.
fn settle(
    failures: Option<&Failures>,
    what: impl FnOnce() -> String,
    result: Result<()>,
) -> Result<()> {
    rb_core::best_effort::tolerate(failures, what, result).map(drop)
}

/// Apply one payload event to the file being restored.
fn apply_event(
    root: &Path,
    by_id: &HashMap<u32, &rb_core::plan::PlanItem>,
    active: &mut Option<ActiveFile>,
    skipped: &mut HashSet<String>,
    event: ChunkEvent,
    keep: bool,
) -> Result<()> {
    match event {
        ChunkEvent::Chunk {
            item_id,
            offset,
            data,
        } => {
            let item = by_id.get(&item_id).ok_or_else(|| {
                BackupError::phase(Phase::Apply, format!("unknown filesystem item {item_id}"))
            })?;
            if active.as_ref().map(|file| file.item_id) != Some(item_id) {
                if active.is_some() {
                    return Err(BackupError::phase(
                        Phase::Apply,
                        "filesystem items arrived out of order",
                    ));
                }
                *active = Some(ActiveFile::open(root, item_id, &item.name)?.keeping(keep));
            }
            let file = active.as_mut().ok_or_else(|| {
                BackupError::phase(Phase::Apply, "missing active filesystem item")
            })?;
            if offset != file.offset {
                return Err(BackupError::phase(
                    Phase::Apply,
                    format!("non-contiguous file chunk for {}", item.name),
                ));
            }
            file.file
                .write_all(&data)
                .map_err(|e| io_error(Phase::Apply, &file.path, e))?;
            file.hasher.update(&data);
            file.offset += data.len() as u64;
        }
        ChunkEvent::ItemEnd {
            item_id,
            total,
            blake3,
        } => {
            let item = by_id.get(&item_id).ok_or_else(|| {
                BackupError::phase(Phase::Apply, format!("unknown filesystem item {item_id}"))
            })?;
            if active.is_none() {
                *active = Some(ActiveFile::open(root, item_id, &item.name)?.keeping(keep));
            }
            let complete = active.take().ok_or_else(|| {
                BackupError::phase(Phase::Apply, "missing active filesystem item")
            })?;
            if complete.item_id != item_id
                || complete.offset != total
                || complete.digest() != blake3
            {
                return Err(BackupError::Integrity(format!(
                    "filesystem item digest/length mismatch: {}",
                    item.name
                )));
            }
            complete.commit();
        }
        // Only a hot backup's transport, or a best-effort restore's, lets one
        // through.
        ChunkEvent::ItemSkipped { item_id, .. } => {
            let item = by_id.get(&item_id).ok_or_else(|| {
                BackupError::phase(Phase::Apply, format!("unknown filesystem item {item_id}"))
            })?;
            match active.take() {
                // Dropping it uncommitted removes what was written of it —
                // unless the restore is best effort, which keeps it.
                Some(file) if file.item_id == item_id => drop(file),
                Some(_) => {
                    return Err(BackupError::phase(
                        Phase::Apply,
                        "filesystem items arrived out of order",
                    ))
                }
                None => {}
            }
            skipped.insert(item.name.clone());
        }
        ChunkEvent::End => {}
    }
    Ok(())
}

/// The entries of a hot backup's `plan` its restore holds nothing for: the
/// files the source skipped (`skipped`, by path), the hard links to them, and
/// — in a later segment — the hard links to a file of an earlier segment that
/// is not in the destination, because that segment's source skipped it.
fn absent_entries(
    root: &Path,
    plan: &FilesystemPlan,
    skipped: &HashSet<String>,
) -> HashSet<String> {
    let mut absent = skipped.clone();
    for entry in &plan.entries {
        let Some(target) = entry.hardlink_to.as_deref() else {
            continue;
        };
        let earlier = plan
            .range
            .as_ref()
            .is_some_and(|range| !range.contains(target));
        let missing = earlier
            && !at_root(root, target, Phase::Apply)
                .ok()
                .and_then(|path| fs::symlink_metadata(path).ok())
                .is_some_and(|meta| meta.is_file());
        if skipped.contains(target) || missing {
            absent.insert(entry.path.clone());
        }
    }
    absent
}

/// `plan` without the entries named in `absent`.
fn without(plan: &FilesystemPlan, absent: &HashSet<String>) -> FilesystemPlan {
    let entries: Vec<FilesystemEntry> = plan
        .entries
        .iter()
        .filter(|entry| !absent.contains(&entry.path))
        .cloned()
        .collect();
    FilesystemPlan {
        total_bytes: entries
            .iter()
            .filter(|entry| entry.kind == "file")
            .map(|entry| entry.size)
            .sum(),
        entries,
        root: plan.root.clone(),
        ownership_note: plan.ownership_note.clone(),
        range: plan.range.clone(),
        context: plan.context.clone(),
    }
}

/// The plan the destination holds after a hot backup's restore: `plan`
/// without the files the source skipped (by item id, `skipped`) and the
/// entries that went with them ([`absent_entries`]). Any other plan as it is.
pub(crate) fn restored_plan(
    params: &FilesystemParams,
    plan: &BackupPlan,
    skipped: &std::collections::BTreeMap<u32, String>,
) -> Result<BackupPlan> {
    if plan.mode != BackupMode::HotSnapshot {
        return Ok(plan.clone());
    }
    let payload = payload(plan, Phase::Verify)?;
    let skipped: HashSet<String> = plan
        .items
        .iter()
        .filter(|item| skipped.contains_key(&item.id))
        .map(|item| item.name.clone())
        .collect();
    let absent = absent_entries(Path::new(&params.root), &payload, &skipped);
    if absent.is_empty() {
        return Ok(plan.clone());
    }
    let kept = without(&payload, &absent);
    let mut restored = plan.clone();
    restored.items.retain(|item| !absent.contains(&item.name));
    restored.estimated_bytes = kept.total_bytes;
    restored.payload = serde_json::to_value(kept).map_err(|error| {
        BackupError::phase(Phase::Verify, format!("filesystem payload: {error}"))
    })?;
    Ok(restored)
}

/// Flush the restored tree to stable storage. The read-back verification is
/// served from the page cache, so without this a delayed-allocation `ENOSPC`
/// or a write-back `EIO` would surface only after the run reported success.
fn sync_destination(root: &Path) -> Result<()> {
    let dir = File::open(root).map_err(|e| io_error(Phase::Apply, root, e))?;
    #[cfg(target_os = "linux")]
    nix::unistd::syncfs(&dir).map_err(|e| {
        BackupError::phase(
            Phase::Apply,
            format!("flush restored filesystem {}: {e}", root.display()),
        )
    })?;
    #[cfg(not(target_os = "linux"))]
    dir.sync_all()
        .map_err(|e| io_error(Phase::Apply, root, e))?;
    Ok(())
}

/// Every stream item must be exactly one regular-file entry of the payload,
/// and every regular-file entry must be an item: an item naming anything else
/// would write bytes at a path the plan describes as a directory, a link or
/// nothing at all.
fn validate_items(items: &[rb_core::plan::PlanItem], payload: &FilesystemPlan) -> Result<()> {
    let mut files: HashMap<&str, u64> = payload
        .entries
        .iter()
        .filter(|entry| entry.kind == "file")
        .map(|entry| (entry.path.as_str(), entry.size))
        .collect();
    let mut ids = std::collections::HashSet::new();
    for item in items {
        if !ids.insert(item.id) {
            return Err(BackupError::phase(
                Phase::Validate,
                format!("duplicate filesystem plan item id {}", item.id),
            ));
        }
        match files.remove(item.name.as_str()) {
            Some(size) if size == item.estimated_bytes => {}
            Some(size) => {
                return Err(BackupError::phase(
                    Phase::Validate,
                    format!(
                        "filesystem plan item {:?} announces {} bytes but its entry records {size}",
                        item.name, item.estimated_bytes
                    ),
                ));
            }
            None => {
                return Err(BackupError::phase(
                    Phase::Validate,
                    format!(
                        "filesystem plan item {:?} is not a distinct regular-file entry of the plan",
                        item.name
                    ),
                ));
            }
        }
    }
    if let Some(path) = files.keys().min() {
        return Err(BackupError::phase(
            Phase::Validate,
            format!("filesystem plan carries no stream item for file {path:?}"),
        ));
    }
    Ok(())
}

/// Re-scan the destination after apply and compare every selected path and
/// restorable metadata field with the source plan. File bytes are verified by
/// the shared read-back sink in `lib.rs`.
pub(crate) fn verify_metadata(params: &FilesystemParams, plan: &BackupPlan) -> Result<()> {
    let expected = payload(plan, Phase::Verify)?;
    let root = crate::walk::checked_root(params, Phase::Verify)?;
    let actual = crate::walk::collect_range(
        &root,
        crate::walk::Atime::Ignore,
        expected.range.as_ref(),
        Some(&earlier_link_targets(&root, &expected, Phase::Verify)?),
        false,
    )
    .map_err(|error| BackupError::phase_src(Phase::Verify, "scan restored filesystem", error))?;
    verify_context(params, &root, &expected)?;
    if actual.entries.len() != expected.entries.len() {
        return Err(BackupError::phase(
            Phase::Verify,
            format!(
                "filesystem entry count mismatch: source={} destination={}",
                expected.entries.len(),
                actual.entries.len()
            ),
        ));
    }
    // `actual` is sorted by the walk; `expected` arrives in whatever order the
    // peer chose. Compare like against like.
    let mut expected_entries: Vec<_> = expected.entries.iter().collect();
    expected_entries.sort_by(|a, b| a.path.cmp(&b.path));
    for (source, destination) in expected_entries.into_iter().zip(&actual.entries) {
        if !same_entry(params, source, destination) {
            return Err(BackupError::phase(
                Phase::Verify,
                format!(
                    "filesystem metadata mismatch at {:?}: source={source:?} destination={destination:?}",
                    source.path
                ),
            ));
        }
    }
    if actual.total_bytes != expected.total_bytes {
        return Err(BackupError::phase(
            Phase::Verify,
            format!(
                "filesystem byte total mismatch: source={} destination={}",
                expected.total_bytes, actual.total_bytes
            ),
        ));
    }
    Ok(())
}

/// Whether `destination` restores `source`: path, kind and every restorable
/// metadata field the run asked for.
fn same_entry(
    params: &FilesystemParams,
    source: &FilesystemEntry,
    destination: &FilesystemEntry,
) -> bool {
    let ownership_matches = !params.preserve_ownership
        || (source.uid == destination.uid && source.gid == destination.gid);
    source.path == destination.path
        && source.kind == destination.kind
        // A directory's `st_size` is the filesystem's own bookkeeping (it never
        // shrinks on ext4), not restorable state.
        && (source.kind == "dir" || source.size == destination.size)
        && source.mode == destination.mode
        && source.mtime == destination.mtime
        && source.mtime_nsec == destination.mtime_nsec
        && source.target == destination.target
        && source.hardlink_to == destination.hardlink_to
        && source.rdev == destination.rdev
        && source.xattrs == destination.xattrs
        && ownership_matches
}

/// Whether `plan` is a whole restore or the first segment of a run: the one
/// that finds the root empty or, with `--overwrite`, empties it.
fn first_part(plan: &BackupPlan) -> bool {
    plan.segment
        .as_ref()
        .is_none_or(|segment| segment.index == 0)
}

/// A segment's entries must all lie in its range, and its context must be
/// directories above them that an earlier segment restored: the ancestors of
/// the range's lower bound. The destination applies the context's metadata,
/// so nothing else may be named there.
pub(crate) fn validate_segment_scope(plan: &FilesystemPlan) -> Result<()> {
    let Some(range) = &plan.range else {
        if plan.context.is_empty() {
            return Ok(());
        }
        return Err(BackupError::phase(
            Phase::Validate,
            "filesystem plan carries context directories but no segment range",
        ));
    };
    for entry in &plan.entries {
        if !range.contains(&entry.path) {
            return Err(BackupError::phase(
                Phase::Validate,
                format!(
                    "filesystem entry {:?} lies outside the range of its segment",
                    entry.path
                ),
            ));
        }
    }
    let mut seen = std::collections::HashSet::new();
    for entry in &plan.context {
        let path = crate::walk::relative_path(&entry.path, Phase::Validate)?;
        let above = range
            .after
            .as_deref()
            .is_some_and(|after| Path::new(after).starts_with(&path));
        if entry.kind != "dir" || !above || !seen.insert(entry.path.as_str()) {
            return Err(BackupError::phase(
                Phase::Validate,
                format!(
                    "filesystem segment context {:?} is not a directory above the segment",
                    entry.path
                ),
            ));
        }
        if entry.target.is_some()
            || entry.hardlink_to.is_some()
            || entry.rdev.is_some()
            || !entry.xattrs.is_empty()
        {
            return Err(BackupError::phase(
                Phase::Validate,
                format!(
                    "filesystem segment context {:?} carries more than directory metadata",
                    entry.path
                ),
            ));
        }
    }
    Ok(())
}

/// Why a later segment of a run cannot be restored into `root`, if it cannot:
/// something already sits in its range, a context directory is not the
/// directory an earlier segment restored, or a hard link's target is not a
/// regular file.
///
/// `hot`: a hot backup's earlier segment may have skipped a hard link's
/// target; then nothing is there, and the link is not restored either
/// ([`absent_entries`]). Something else in its place is still refused.
fn later_segment_refusal(root: &Path, plan: &FilesystemPlan, hot: bool) -> Result<Option<String>> {
    let meta = match fs::symlink_metadata(root) {
        Ok(meta) => meta,
        Err(error) => {
            return Ok(Some(format!(
                "destination root {} of a running segmented restore: {error}",
                root.display()
            )))
        }
    };
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Ok(Some(format!(
            "destination root {} is no longer a directory",
            root.display()
        )));
    }
    let Some(range) = &plan.range else {
        return Ok(Some(String::from(
            "a later segment of a run must carry its range",
        )));
    };
    let mut present = Vec::new();
    crate::walk::walk(
        root,
        crate::walk::Atime::Ignore,
        Some(range),
        &mut crate::walk::Links::default(),
        &mut |entry, _| {
            present.push(entry.path);
            Ok(())
        },
    )
    .map_err(|error| BackupError::phase_src(Phase::Validate, "scan destination", error))?;
    if !present.is_empty() {
        let shown = present
            .iter()
            .take(5)
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        return Ok(Some(format!(
            "{} entries already exist in this segment's part of the destination ({shown}): \
             something else is writing to it",
            present.len()
        )));
    }
    for entry in &plan.context {
        let path = at_root(root, &entry.path, Phase::Validate)?;
        if !fs::symlink_metadata(&path).is_ok_and(|meta| meta.is_dir()) {
            return Ok(Some(format!(
                "{} is not the directory an earlier segment restored",
                path.display()
            )));
        }
    }
    for target in outside_link_targets(plan) {
        let path = at_root(root, target, Phase::Validate)?;
        let found = fs::symlink_metadata(&path);
        let skipped_earlier = hot
            && found
                .as_ref()
                .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound);
        if !skipped_earlier && !found.is_ok_and(|meta| meta.is_file()) {
            return Ok(Some(format!(
                "{} is not the regular file an earlier segment restored",
                path.display()
            )));
        }
    }
    Ok(None)
}

/// The hard-link targets of a segment that lie outside it (in an earlier
/// segment).
fn outside_link_targets(plan: &FilesystemPlan) -> impl Iterator<Item = &str> {
    let range = plan.range.as_ref();
    plan.entries
        .iter()
        .filter_map(|entry| entry.hardlink_to.as_deref())
        .filter(move |target| range.is_some_and(|range| !range.contains(target)))
}

/// Seed for the read-back walk of a segment: the destination inode of each
/// hard-link target outside it, so a restored link reads as a link to that
/// path, exactly as the source's walk saw it.
fn earlier_link_targets(
    root: &Path,
    plan: &FilesystemPlan,
    phase: Phase,
) -> Result<crate::walk::Hardlinks> {
    use std::os::unix::fs::MetadataExt;
    let mut seeds = crate::walk::Hardlinks::new();
    for target in outside_link_targets(plan) {
        let path = at_root(root, target, phase)?;
        let meta = fs::symlink_metadata(&path).map_err(|e| io_error(phase, &path, e))?;
        seeds.insert((meta.dev(), meta.ino()), target.to_owned());
    }
    Ok(seeds)
}

/// A segment's context directories must carry, once it is restored, the
/// metadata the source has: its entries were written into them.
fn verify_context(params: &FilesystemParams, root: &Path, plan: &FilesystemPlan) -> Result<()> {
    for source in &plan.context {
        let path = at_root(root, &source.path, Phase::Verify)?;
        let meta = fs::symlink_metadata(&path).map_err(|e| io_error(Phase::Verify, &path, e))?;
        let mut destination = crate::walk::entry_from_meta(Path::new(&source.path), &meta);
        destination.kind = if meta.is_dir() { "dir" } else { "other" }.into();
        if !same_entry(params, source, &destination) {
            return Err(BackupError::phase(
                Phase::Verify,
                format!(
                    "filesystem metadata mismatch at {:?}: source={source:?} \
                     destination={destination:?}",
                    source.path
                ),
            ));
        }
    }
    Ok(())
}

/// Before a segment writes into the directories above it, make them writable
/// by the restore again: an earlier segment gave them their final mode, which
/// may deny it. Owner-only, like every directory the restore creates; the
/// final mode comes back with `apply_metadata`.
fn open_context(root: &Path, plan: &FilesystemPlan) -> Result<()> {
    for entry in &plan.context {
        let path = at_root(root, &entry.path, Phase::Apply)?;
        let private = FilesystemEntry {
            mode: OWNER_ONLY_DIR,
            ..entry.clone()
        };
        chmod_no_follow(&path, &private)?;
    }
    Ok(())
}

pub(crate) struct ActiveFile {
    item_id: u32,
    path: std::path::PathBuf,
    file: File,
    offset: u64,
    hasher: blake3::Hasher,
    committed: bool,
    /// A best-effort restore (`--dangerous-skip-verify`): what was written of
    /// the file stays, even when it is not committed.
    keep: bool,
}

impl ActiveFile {
    pub(crate) fn open(root: &Path, item_id: u32, name: &str) -> Result<Self> {
        let path = at_root(root, name, Phase::Apply)?;
        if let Some(parent) = path.parent() {
            create_private_dir_all(root, parent)?;
        }
        // O_NOFOLLOW: a plan that planted a symlink at this path must not have
        // the restore write the item's bytes into the link's target.
        //
        // `.mode(OWNER_ONLY_FILE)`: the source's real mode is applied later, in
        // one pass after every item has streamed. Creating at the OS default
        // (0o666 minus the destination's umask, so typically 0o644) published a
        // file that is meant to be 0o600 — a private key, a credentials file —
        // world-readable for the whole rest of the restore. Start closed and let
        // `apply_metadata` open it up; a restore that fails in between leaves
        // the restrictive mode, never the permissive one.
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(OWNER_ONLY_FILE)
            .custom_flags(libc_o_nofollow())
            .open(&path)
            .map_err(|e| io_error(Phase::Apply, &path, e))?;
        Ok(Self {
            item_id,
            path,
            file,
            offset: 0,
            hasher: blake3::Hasher::new(),
            committed: false,
            keep: false,
        })
    }

    /// Keep what is written of the file even when it is not committed.
    pub(crate) fn keeping(mut self, keep: bool) -> Self {
        self.keep = keep;
        self
    }
    fn digest(&self) -> String {
        self.hasher.finalize().to_hex().to_string()
    }

    fn commit(mut self) {
        self.committed = true;
    }
}

impl Drop for ActiveFile {
    fn drop(&mut self) {
        if !self.committed && !self.keep {
            // The destination starts empty, so this path was created by this
            // restore.  Never leave a truncated file looking like committed
            // state after EOF, Abort, an integrity error, or ENOSPC.
            let _ = fs::remove_file(&self.path);
        }
    }
}

/// A file is created owner-only and widened later; the same rule applies to the
/// directories that hold it.
pub(crate) const OWNER_ONLY_FILE: u32 = 0o600;
pub(crate) const OWNER_ONLY_DIR: u32 = 0o700;

/// Create one directory, owner-only, and refuse anything else already sitting
/// at that path.
///
/// `create_dir_all` and `DirBuilder::recursive(true)` *follow* a symlink that
/// points at a directory and call it an existing directory. Between
/// `destination_is_empty` and this call, anything that can write the
/// destination's parent can therefore plant `root/a -> /elsewhere` and have the
/// restore write the tree outside the declared root. `create` (non-recursive)
/// fails with `AlreadyExists` instead, and what is actually there is then
/// checked with `symlink_metadata`, which does not follow.
///
/// The plan's own mode is applied by `apply_metadata` once the tree is complete,
/// so a directory that is meant to be 0o700 must not be readable in the
/// meantime — and an intermediate component the plan never names keeps the
/// restrictive mode rather than inheriting 0o777 minus the umask.
fn create_private_dir(path: &Path) -> Result<()> {
    match fs::DirBuilder::new().mode(OWNER_ONLY_DIR).create(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            let existing =
                fs::symlink_metadata(path).map_err(|e| io_error(Phase::Apply, path, e))?;
            if existing.is_dir() {
                Ok(())
            } else {
                Err(BackupError::phase(
                    Phase::Apply,
                    format!(
                        "destination path was replaced by a symlink during restore: {}",
                        path.display()
                    ),
                ))
            }
        }
        Err(error) => Err(io_error(Phase::Apply, path, error)),
    }
}

/// `create_private_dir` for a path and every component of it below `root`,
/// parent first. `root` itself is created by `create_destination_root`.
fn create_private_dir_all(root: &Path, path: &Path) -> Result<()> {
    let relative = path.strip_prefix(root).unwrap_or(path);
    let mut current = root.to_path_buf();
    for component in relative.components() {
        current.push(component);
        create_private_dir(&current)?;
    }
    Ok(())
}

/// The destination root may legitimately not exist yet. Create it — and then
/// insist that what is there is a real directory: a symlink at the root would
/// redirect the whole restore, and `create_dir_all` would have accepted it.
pub(crate) fn create_destination_root(root: &Path) -> Result<()> {
    if let Err(error) = fs::create_dir_all(root) {
        return Err(io_error(Phase::Apply, root, error));
    }
    let meta = fs::symlink_metadata(root).map_err(|e| io_error(Phase::Apply, root, e))?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(BackupError::phase(
            Phase::Validate,
            format!("destination root is a symlink: {}", root.display()),
        ));
    }
    Ok(())
}

/// Planned directories are created parent first: the plan's paths are sorted and
/// every one of them is a canonical relative path, so a parent always precedes
/// its children.
#[cfg(test)]
pub(crate) fn create_directories(root: &Path, plan: &FilesystemPlan) -> Result<()> {
    create_directories_with(root, plan, None)
}

/// [`create_directories`]; a best-effort restore records a directory it
/// cannot create and goes on.
fn create_directories_with(
    root: &Path,
    plan: &FilesystemPlan,
    failures: Option<&Failures>,
) -> Result<()> {
    for entry in &plan.entries {
        if entry.kind == "dir" {
            let created = at_root(root, &entry.path, Phase::Apply)
                .and_then(|path| create_private_dir_all(root, &path));
            settle(failures, || format!("directory {}", entry.path), created)?;
        }
    }
    Ok(())
}

/// Create everything that is not a directory and carries no data: symlinks,
/// hardlinks, FIFOs and device nodes. Runs after the payload has landed, so a
/// hardlink always finds the file it names.
fn create_nodes_with(
    root: &Path,
    plan: &FilesystemPlan,
    failures: Option<&Failures>,
) -> Result<()> {
    for entry in &plan.entries {
        let created = create_node(root, entry);
        settle(
            failures,
            || format!("{} {}", entry.kind, entry.path),
            created,
        )?;
    }
    Ok(())
}

/// Create one entry that is not a directory and carries no data.
fn create_node(root: &Path, entry: &FilesystemEntry) -> Result<()> {
    {
        let path = at_root(root, &entry.path, Phase::Apply)?;
        match entry.kind.as_str() {
            "symlink" => {
                let target = entry.target.as_deref().ok_or_else(|| {
                    BackupError::phase(
                        Phase::Apply,
                        format!("missing symlink target: {}", entry.path),
                    )
                })?;
                if fs::symlink_metadata(&path).is_ok() {
                    fs::remove_file(&path).map_err(|e| io_error(Phase::Apply, &path, e))?;
                }
                std::os::unix::fs::symlink(target, &path)
                    .map_err(|e| io_error(Phase::Apply, &path, e))?;
            }
            "hardlink" => {
                let first = entry.hardlink_to.as_deref().ok_or_else(|| {
                    BackupError::phase(
                        Phase::Apply,
                        format!("missing hardlink target: {}", entry.path),
                    )
                })?;
                let target = at_root(root, first, Phase::Apply)?;
                // A link to a file of an earlier segment of the run names a
                // path this restore did not create in this pass: it must be a
                // regular file, as the plan says.
                if !fs::symlink_metadata(&target).is_ok_and(|meta| meta.is_file()) {
                    return Err(BackupError::phase(
                        Phase::Apply,
                        format!(
                            "hardlink {} names {}, which is not a regular file in the destination",
                            entry.path,
                            target.display()
                        ),
                    ));
                }
                if fs::symlink_metadata(&path).is_ok() {
                    fs::remove_file(&path).map_err(|e| io_error(Phase::Apply, &path, e))?;
                }
                fs::hard_link(&target, &path).map_err(|e| io_error(Phase::Apply, &path, e))?;
            }
            // Created owner-only and widened by `apply_metadata`, exactly like a
            // regular file: a FIFO or a device must not be readable by anyone
            // else for the window between creation and the final chmod.
            "fifo" => {
                mkfifo(&path, Mode::from_bits_truncate(OWNER_ONLY_FILE)).map_err(|e| {
                    BackupError::phase(Phase::Apply, format!("{}: {e}", path.display()))
                })?;
            }
            "chardev" | "blockdev" => {
                let rdev = entry.rdev.ok_or_else(|| {
                    BackupError::phase(
                        Phase::Apply,
                        format!("missing device number: {}", entry.path),
                    )
                })?;
                let kind = if entry.kind == "chardev" {
                    SFlag::S_IFCHR
                } else {
                    SFlag::S_IFBLK
                };
                mknod(&path, kind, Mode::from_bits_truncate(OWNER_ONLY_FILE), rdev).map_err(
                    |e| BackupError::phase(Phase::Apply, format!("{}: {e}", path.display())),
                )?;
            }
            _ => {}
        }
    }
    Ok(())
}

fn apply_metadata_with(
    root: &Path,
    plan: &FilesystemPlan,
    chown: bool,
    failures: Option<&Failures>,
) -> Result<()> {
    // Apply directories last so child creation cannot change their final mtime.
    // A segment's context directories — above its entries, restored by an
    // earlier segment — get theirs again: this segment's entries just moved it.
    let mut entries: Vec<_> = plan.entries.iter().chain(&plan.context).collect();
    entries.sort_by_key(|entry| (entry.kind == "dir", std::cmp::Reverse(entry.path.len())));
    for entry in entries {
        if entry.kind == "hardlink" {
            continue;
        }
        let applied = apply_entry_metadata(root, entry, chown);
        settle(failures, || format!("metadata of {}", entry.path), applied)?;
    }
    Ok(())
}

/// Ownership, mode and modification time of one entry.
fn apply_entry_metadata(root: &Path, entry: &FilesystemEntry, chown: bool) -> Result<()> {
    {
        let path = at_root(root, &entry.path, Phase::Apply)?;
        if chown {
            fchownat(
                AT_FDCWD,
                &path,
                Some(Uid::from_raw(entry.uid)),
                Some(Gid::from_raw(entry.gid)),
                AtFlags::AT_SYMLINK_NOFOLLOW,
            )
            .map_err(|e| BackupError::phase(Phase::Apply, format!("{}: {e}", path.display())))?;
        }
        if entry.kind != "symlink" {
            // Files, directories, FIFOs and device nodes all get their exact
            // mode here; a symlink has none of its own.
            //
            // chown(2) clears setuid/setgid on regular files. Apply ownership
            // first and the exact permission bits last, otherwise a successful
            // privileged restore silently turns 04755 into 0755.
            //
            // NEVER `fs::set_permissions` here: that is chmod(2), which FOLLOWS
            // symlinks. A plan could then plant a symlink at a path and have the
            // following entry chmod the link's target — arbitrary mode change,
            // setuid included, anywhere on a host whose restore runs as root
            // (which is exactly how ownership-preserving restores run). Open the
            // path with O_NOFOLLOW and fchmod the descriptor, so the kernel, not
            // a preceding stat, enforces it.
            chmod_no_follow(&path, entry)?;
        }
        let mtime = TimeSpec::new(entry.mtime, entry.mtime_nsec as i64);
        utimensat(
            AT_FDCWD,
            &path,
            &TimeSpec::UTIME_OMIT,
            &mtime,
            UtimensatFlags::NoFollowSymlink,
        )
        .map_err(|e| BackupError::phase(Phase::Apply, format!("{}: {e}", path.display())))?;
    }
    Ok(())
}

fn validate_entries(plan: &FilesystemPlan) -> Result<()> {
    let mut seen: std::collections::HashSet<&str> = std::collections::HashSet::new();
    for entry in &plan.entries {
        let _ = crate::walk::relative_path(&entry.path, Phase::Validate)?;
        if !matches!(
            entry.kind.as_str(),
            "file" | "dir" | "symlink" | "hardlink" | "fifo" | "chardev" | "blockdev"
        ) {
            return Err(BackupError::phase(
                Phase::Validate,
                format!("unknown filesystem entry kind: {}", entry.kind),
            ));
        }
        // Two entries for one path let a later entry act on whatever an earlier
        // entry created there — the symlink-then-chmod pattern above.
        if !seen.insert(entry.path.as_str()) {
            return Err(BackupError::phase(
                Phase::Validate,
                format!("duplicate filesystem plan entry: {:?}", entry.path),
            ));
        }
        if (entry.kind == "symlink") != entry.target.is_some() {
            return Err(BackupError::phase(
                Phase::Validate,
                format!(
                    "filesystem entry {:?} of kind {} must {}carry a symlink target",
                    entry.path,
                    entry.kind,
                    if entry.kind == "symlink" { "" } else { "not " }
                ),
            ));
        }
        if (entry.kind == "hardlink") != entry.hardlink_to.is_some() {
            return Err(BackupError::phase(
                Phase::Validate,
                format!(
                    "filesystem entry {:?} of kind {} must {}carry a hardlink target",
                    entry.path,
                    entry.kind,
                    if entry.kind == "hardlink" { "" } else { "not " }
                ),
            ));
        }
        if let Some(target) = &entry.hardlink_to {
            let _ = crate::walk::relative_path(target, Phase::Validate)?;
        }
        // A device node is its device number: without one there is nothing to
        // create, and carrying one on any other kind would mean the plan
        // describes something this build does not understand.
        let is_device = matches!(entry.kind.as_str(), "chardev" | "blockdev");
        if is_device != entry.rdev.is_some() {
            return Err(BackupError::phase(
                Phase::Validate,
                format!(
                    "filesystem entry {:?} of kind {} must {}carry a device number",
                    entry.path,
                    entry.kind,
                    if is_device { "" } else { "not " }
                ),
            ));
        }
        // Xattrs are never collected by this build, so a plan carrying them
        // would only fail much later, in verification.
        if !entry.xattrs.is_empty() {
            return Err(BackupError::phase(
                Phase::Validate,
                format!(
                    "filesystem entry {:?} carries extended attributes, which this build does not restore",
                    entry.path
                ),
            ));
        }
    }

    validate_segment_scope(plan)?;

    // Two cross-entry rules. Both are about what one entry can make another
    // entry's path mean, which the per-entry checks above cannot see.
    let kinds: HashMap<&str, &str> = plan
        .entries
        .iter()
        .map(|entry| (entry.path.as_str(), entry.kind.as_str()))
        .collect();
    for entry in &plan.entries {
        // 1. A non-directory entry must not be an ancestor of another entry.
        //    `create_directories` and the per-item `create_dir_all` materialise
        //    ancestors as real directories, so a plan holding both `x` (symlink)
        //    and `x/sub` made `x` a directory before `create_links` ever saw it,
        //    and the run then died on an unlink of a non-empty directory instead
        //    of refusing the plan.
        let mut ancestor = entry.path.as_str();
        while let Some(cut) = ancestor.rfind('/') {
            ancestor = &ancestor[..cut];
            if let Some(kind) = kinds.get(ancestor) {
                if *kind != "dir" {
                    return Err(BackupError::phase(
                        Phase::Validate,
                        format!(
                            "filesystem plan entry {:?} of kind {kind} is an ancestor of {:?}",
                            ancestor, entry.path
                        ),
                    ));
                }
            }
        }
        // 2. A hardlink must name a regular file in the same plan. `link(2)` on
        //    Linux does not dereference a symlink source, so pointing one at a
        //    symlink entry is not an escape today — but that is POSIX-
        //    unspecified, and nothing else in the restore re-checks it.
        if let Some(target) = &entry.hardlink_to {
            match kinds.get(target.as_str()) {
                Some(&"file") => {}
                // A segment's link to a file of an earlier segment: the target
                // must come before the segment's range, and is checked to be a
                // regular file in the destination before it is linked.
                None if plan
                    .range
                    .as_ref()
                    .is_some_and(|range| range.precedes(target)) => {}
                Some(kind) => {
                    return Err(BackupError::phase(
                        Phase::Validate,
                        format!(
                            "filesystem entry {:?} hardlinks to {:?}, which the plan declares as {kind}, not a file",
                            entry.path, target
                        ),
                    ));
                }
                None => {
                    return Err(BackupError::phase(
                        Phase::Validate,
                        format!(
                            "filesystem entry {:?} hardlinks to {:?}, which the plan does not contain",
                            entry.path, target
                        ),
                    ));
                }
            }
        }
    }
    Ok(())
}

/// `chmod` a restored path without ever following a symlink.
///
/// Linux's `fchmodat` rejects `AT_SYMLINK_NOFOLLOW`, so the no-follow guarantee
/// comes from opening the path with `O_NOFOLLOW` and calling `fchmod` on the
/// resulting descriptor: if the path is a symlink the open itself fails.
pub(crate) fn chmod_no_follow(path: &Path, entry: &FilesystemEntry) -> Result<()> {
    if matches!(entry.kind.as_str(), "fifo" | "chardev" | "blockdev") {
        return chmod_node_no_follow(path, entry.mode);
    }
    let mut options = OpenOptions::new();
    options.read(true);
    let flags = if entry.kind == "dir" {
        libc_o_directory() | libc_o_nofollow()
    } else {
        libc_o_nofollow()
    };
    options.custom_flags(flags);
    let file = options
        .open(path)
        .map_err(|e| io_error(Phase::Apply, path, e))?;
    // `File::set_permissions` is `fchmod(2)` on the already-open descriptor, so
    // it cannot be redirected by anything at `path` after the open.
    file.set_permissions(fs::Permissions::from_mode(entry.mode & 0o7777))
        .map_err(|e| io_error(Phase::Apply, path, e))
}

/// `chmod` a node that must not be opened.
///
/// Opening a FIFO blocks until a peer appears at the other end, and opening a
/// device node talks to the device — neither is acceptable during a restore. An
/// `O_PATH` descriptor names the inode without opening it, and `/proc/self/fd/N`
/// resolves back to exactly that inode, which is how a no-follow `chmod` is done
/// on Linux (`fchmodat` rejects `AT_SYMLINK_NOFOLLOW`). `O_NOFOLLOW` on the
/// `O_PATH` open is what makes it symlink-safe.
fn chmod_node_no_follow(path: &Path, mode: u32) -> Result<()> {
    let fd = nix::fcntl::open(
        path,
        OFlag::O_PATH | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
        Mode::empty(),
    )
    .map_err(|e| BackupError::phase(Phase::Apply, format!("{}: {e}", path.display())))?;
    // `fd` stays open (and the inode pinned) until the chmod below returns.
    let by_fd = format!("/proc/self/fd/{}", fd.as_raw_fd());
    fchmodat(
        AT_FDCWD,
        by_fd.as_str(),
        Mode::from_bits_truncate(mode & 0o7777),
        FchmodatFlags::FollowSymlink,
    )
    .map_err(|e| BackupError::phase(Phase::Apply, format!("{}: {e}", path.display())))
}

fn libc_o_nofollow() -> i32 {
    0o400_000 // O_NOFOLLOW on Linux
}

fn libc_o_directory() -> i32 {
    0o200_000 // O_DIRECTORY on Linux
}

/// Is `bit` set in this process's effective capability set?
///
/// Read from `/proc/self/status` for EVERY process, root included. "Effective
/// uid 0, therefore yes" is false on any hardened runtime: `docker run
/// --cap-drop=CHOWN`, a systemd unit with `CapabilityBoundingSet=`, a CI
/// sandbox — all run as root without the capability. Answering yes there made
/// the `ownership` and `special_files` preflight checks approve a restore whose
/// `fchownat`/`mknod` then failed with `EPERM` *after* the whole payload had
/// landed, which is exactly the outcome those checks exist to prevent. The uid
/// survives only as the fallback for a host with no readable `/proc`.
fn has_cap(bit: u32) -> bool {
    match effective_capabilities() {
        Some(bits) => bits & (1u64 << bit) != 0,
        None => Uid::effective().is_root(),
    }
}

/// This process's `CapEff` mask, or `None` when `/proc` cannot answer.
fn effective_capabilities() -> Option<u64> {
    capability_bits(&fs::read_to_string("/proc/self/status").ok()?)
}

/// Pure half of [`effective_capabilities`], so the parse is testable without a
/// `/proc` to point it at.
pub(crate) fn capability_bits(status: &str) -> Option<u64> {
    let raw = status
        .lines()
        .find_map(|line| line.strip_prefix("CapEff:"))?;
    u64::from_str_radix(raw.trim(), 16).ok()
}

/// CAP_CHOWN — restoring uid/gid.
fn has_cap_chown() -> bool {
    has_cap(0)
}

/// CAP_MKNOD — creating device nodes. FIFOs need no capability.
fn has_cap_mknod() -> bool {
    has_cap(27)
}

fn current_uid() -> u32 {
    Uid::current().as_raw()
}
fn current_gid() -> u32 {
    Gid::current().as_raw()
}

/// Why `root` cannot be emptied by `--overwrite`, if it cannot: a symlink
/// would redirect the deletion, a non-directory has no entries to delete, and
/// `/` is never a restore target worth a recursive delete.
fn overwrite_refusal(root: &Path) -> Option<String> {
    let meta = match fs::symlink_metadata(root) {
        Ok(meta) => meta,
        Err(error) => return Some(format!("cannot inspect {}: {error}", root.display())),
    };
    if meta.file_type().is_symlink() {
        return Some(format!(
            "--overwrite refused: destination root {} is a symlink",
            root.display()
        ));
    }
    if !meta.is_dir() {
        return Some(format!(
            "--overwrite refused: destination root {} is not a directory",
            root.display()
        ));
    }
    match fs::canonicalize(root) {
        Ok(real) if real == Path::new("/") => Some(String::from(
            "--overwrite refused: the destination root is /",
        )),
        Ok(_) => None,
        Err(error) => Some(format!("cannot resolve {}: {error}", root.display())),
    }
}

fn top_level_entries(root: &Path) -> Result<usize> {
    let mut count = 0;
    for entry in fs::read_dir(root).map_err(|e| io_error(Phase::Validate, root, e))? {
        entry.map_err(|e| io_error(Phase::Validate, root, e))?;
        count += 1;
    }
    Ok(count)
}

/// `--overwrite`: delete every entry under `root`, keeping `root` itself (it
/// may be a mount point). Entries are classified without following links: a
/// symlink is unlinked, never traversed, and `remove_dir_all` does not follow
/// symlinks inside the trees it removes, so nothing outside `root` is touched.
pub(crate) fn clear_destination_root(root: &Path) -> Result<()> {
    if let Some(reason) = overwrite_refusal(root) {
        return Err(BackupError::phase(Phase::Validate, reason));
    }
    let mut deleted = 0usize;
    for entry in fs::read_dir(root).map_err(|e| io_error(Phase::Apply, root, e))? {
        let entry = entry.map_err(|e| io_error(Phase::Apply, root, e))?;
        let path = entry.path();
        let kind = entry
            .file_type()
            .map_err(|e| io_error(Phase::Apply, &path, e))?;
        let removed = if kind.is_dir() {
            remove_tree(&path)
        } else {
            fs::remove_file(&path).map_err(|e| io_error(Phase::Apply, &path, e))
        };
        removed?;
        deleted += 1;
    }
    tracing::info!(
        root = %root.display(),
        deleted,
        "--overwrite: deleted the existing entries of the destination root"
    );
    Ok(())
}

/// Remove directory `path` and everything below it, never following a
/// symlink. A directory without write permission for the restore — a
/// read-only directory a previous restore reproduced, as a non-root user —
/// cannot have its entries unlinked: `remove_dir_all` then failed halfway
/// through, with part of the root already gone. Such a run makes every
/// directory of the tree owner-writable (through `O_NOFOLLOW` descriptors)
/// and removes it again.
fn remove_tree(path: &Path) -> Result<()> {
    match fs::remove_dir_all(path) {
        Ok(()) => return Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {}
        Err(error) => return Err(io_error(Phase::Apply, path, error)),
    }
    let mut pending = vec![path.to_path_buf()];
    while let Some(dir) = pending.pop() {
        let writable = FilesystemEntry {
            path: String::new(),
            kind: "dir".into(),
            size: 0,
            mode: OWNER_ONLY_DIR,
            uid: 0,
            gid: 0,
            mtime: 0,
            mtime_nsec: 0,
            target: None,
            hardlink_to: None,
            rdev: None,
            xattrs: std::collections::BTreeMap::new(),
        };
        chmod_no_follow(&dir, &writable)?;
        for entry in fs::read_dir(&dir).map_err(|e| io_error(Phase::Apply, &dir, e))? {
            let entry = entry.map_err(|e| io_error(Phase::Apply, &dir, e))?;
            if entry
                .file_type()
                .map_err(|e| io_error(Phase::Apply, &entry.path(), e))?
                .is_dir()
            {
                pending.push(entry.path());
            }
        }
    }
    fs::remove_dir_all(path).map_err(|e| io_error(Phase::Apply, path, e))
}

fn destination_is_empty(path: &Path) -> Result<bool> {
    if !path.exists() {
        return Ok(true);
    }
    if !path.is_dir() {
        return Ok(false);
    }
    fs::read_dir(path)
        .map_err(|e| io_error(Phase::Validate, path, e))?
        .next()
        .transpose()
        .map_err(|e| io_error(Phase::Validate, path, e))
        .map(|entry| entry.is_none())
}
