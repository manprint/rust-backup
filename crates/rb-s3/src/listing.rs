//! Ordered, parallel listing of an S3 prefix.
//!
//! `ListObjectsV2` is sequential by design: each page needs the continuation
//! token of the one before it, so one listing of a large bucket is one round
//! trip per 1 000 keys, one after the other. On a MinIO of 2022 serving an Odoo
//! filestore (`filestore/00/…` to `filestore/ff/…`) a recursive listing ran at
//! 490 keys/s — 669 s for 330 000 objects — while the same keys listed one
//! "directory" at a time came three times faster, and sixteen directories at
//! once thirteen times faster.
//!
//! So the prefix is listed with the delimiter `/`, level by level: every
//! common prefix a level returns is listed as a level of its own, by a task of
//! its own, up to [`LIST_CONCURRENCY`] requests in flight. The result is still
//! one stream in key order: the keys under a common prefix `C` are exactly the
//! keys that sort between `C` and the entry after it, so splicing each level's
//! listing in place of its common prefix rebuilds the flat listing, key for
//! key. A level runs ahead of the consumer by at most a few pages, and at most
//! twice [`LIST_CONCURRENCY`] upcoming levels are started ahead of it — the
//! others start, in key order, as those are consumed — so memory stays bounded
//! whatever the bucket's size and the listing stays parallel however wide a
//! level is.
//!
//! Every request is a `ListObjectsV2`: the module issues them through the
//! [`PageFn`] its side provides (the source's read-only handle, or the
//! destination's client).

use std::sync::{Arc, Mutex, PoisonError, Weak};

use futures_util::future::BoxFuture;
use futures_util::stream::{self, BoxStream, StreamExt};
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};

use rb_core::error::{BackupError, Phase, Result};

use crate::KeyRange;

/// `ListObjectsV2` requests one listing keeps in flight at most.
pub(crate) const LIST_CONCURRENCY: usize = 32;

/// Pages a level's task may fetch ahead of the consumer.
const PAGES_AHEAD: usize = 2;

/// The delimiter the levels are cut at.
const DELIMITER: &str = "/";

/// One object as the listing describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Listed {
    pub(crate) key: String,
    pub(crate) size: u64,
    pub(crate) e_tag: String,
    /// `seconds.nanoseconds`, empty when the server sent none.
    pub(crate) last_modified: String,
    /// As the listing reports it (`STANDARD` for an ordinary object, where
    /// `HeadObject` reports none).
    pub(crate) storage_class: Option<String>,
}

/// One `ListObjectsV2` request: a level (`prefix`, delimiter `/`).
#[derive(Debug, Clone)]
pub(crate) struct PageRequest {
    pub(crate) prefix: String,
    pub(crate) start_after: Option<String>,
    pub(crate) token: Option<String>,
}

/// One `ListObjectsV2` response.
#[derive(Debug, Default)]
pub(crate) struct Page {
    pub(crate) objects: Vec<Listed>,
    pub(crate) prefixes: Vec<String>,
    pub(crate) next: Option<String>,
}

/// How a side issues one `ListObjectsV2` with delimiter `/`.
pub(crate) type PageFn = Arc<dyn Fn(PageRequest) -> BoxFuture<'static, Result<Page>> + Send + Sync>;

/// A `ListObjectsV2` response as a [`Page`].
pub(crate) fn page_of(
    page: &aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Output,
    phase: Phase,
) -> Result<Page> {
    let objects = page
        .contents()
        .iter()
        .map(|object| {
            Ok(Listed {
                key: object
                    .key()
                    .ok_or_else(|| BackupError::phase(phase, "S3 object without key"))?
                    .to_owned(),
                size: object.size().unwrap_or(0).max(0) as u64,
                e_tag: object.e_tag().unwrap_or_default().to_owned(),
                last_modified: object
                    .last_modified()
                    .map(|time| format!("{}.{:09}", time.secs(), time.subsec_nanos()))
                    .unwrap_or_default(),
                storage_class: object
                    .storage_class()
                    .map(|class| class.as_str().to_owned()),
            })
        })
        .collect::<Result<_>>()?;
    Ok(Page {
        objects,
        prefixes: page
            .common_prefixes()
            .iter()
            .filter_map(|prefix| prefix.prefix().map(str::to_owned))
            .collect(),
        next: page.next_continuation_token().map(str::to_owned),
    })
}

#[derive(Clone)]
struct Ctx {
    pages: PageFn,
    /// `ListObjectsV2` requests in flight.
    permits: Arc<Semaphore>,
    /// Levels started ahead of the consumer: each holds up to [`PAGES_AHEAD`]
    /// pages until it is consumed.
    slots: Arc<Semaphore>,
    /// Full keys `after < key <= upto`.
    range: Option<Arc<KeyRange>>,
    phase: Phase,
}

/// A level's listing, page by page, and the slot it holds while it runs
/// ahead of the consumer.
struct Level {
    rx: mpsc::Receiver<Result<Vec<Entry>>>,
    _slot: Option<OwnedSemaphorePermit>,
}

enum Entry {
    Object(Listed),
    /// A common prefix whose level is already being listed.
    Started(Level),
    /// A common prefix seen while every slot was taken. Its page's starter
    /// task starts it as soon as a slot frees ([`start_when_free`]); the
    /// consumer starts it itself, without a slot, if it gets there first.
    Pending(Arc<Pending>),
}

/// A common prefix waiting for a slot, shared by the consumer and the starter
/// task of its page.
struct Pending {
    state: Mutex<PendingState>,
}

enum PendingState {
    Waiting(String),
    Started(Level),
    /// The consumer has taken it.
    Claimed,
}

/// Every object under `prefix` — limited to `range` (full keys) when given —
/// in key order, listed level by level with up to `concurrency` requests in
/// flight.
pub(crate) fn list(
    pages: PageFn,
    prefix: Option<&str>,
    range: Option<&KeyRange>,
    concurrency: usize,
    phase: Phase,
) -> BoxStream<'static, Result<Listed>> {
    let concurrency = concurrency.max(1);
    let ctx = Ctx {
        pages,
        permits: Arc::new(Semaphore::new(concurrency)),
        slots: Arc::new(Semaphore::new(concurrency * 2)),
        range: range.cloned().map(Arc::new),
        phase,
    };
    let root = spawn_level(ctx.clone(), prefix.unwrap_or_default().to_owned(), None);
    flatten(ctx, root)
}

/// The flat listing of a level: its own objects, and in place of each common
/// prefix that level's flat listing. The levels below were started by the
/// level's task as soon as it saw them, so they are listed while the
/// consumer is still busy with the ones before.
fn flatten(ctx: Ctx, level: Level) -> BoxStream<'static, Result<Listed>> {
    stream::unfold(level, |mut level| async move {
        level.rx.recv().await.map(|batch| (batch, level))
    })
    .flat_map(move |batch| match batch {
        Ok(entries) => {
            let ctx = ctx.clone();
            stream::iter(entries)
                .flat_map(move |entry| entry_stream(&ctx, entry))
                .boxed()
        }
        Err(error) => stream::once(async move { Err(error) }).boxed(),
    })
    .boxed()
}

/// An entry as the consumer reads it. A pending level its starter has not
/// reached yet is started now, without a slot: nothing comes before it any
/// more, so it is the next thing the consumer waits for, and waiting for a
/// slot could wait on the consumer itself.
fn entry_stream(ctx: &Ctx, entry: Entry) -> BoxStream<'static, Result<Listed>> {
    match entry {
        Entry::Object(object) => stream::once(async move { Ok(object) }).boxed(),
        Entry::Started(level) => flatten(ctx.clone(), level),
        Entry::Pending(pending) => {
            let state = std::mem::replace(
                &mut *pending.state.lock().unwrap_or_else(PoisonError::into_inner),
                PendingState::Claimed,
            );
            match state {
                PendingState::Started(level) => flatten(ctx.clone(), level),
                PendingState::Waiting(prefix) => {
                    flatten(ctx.clone(), spawn_level(ctx.clone(), prefix, None))
                }
                PendingState::Claimed => {
                    let phase = ctx.phase;
                    stream::once(async move {
                        Err(BackupError::phase(
                            phase,
                            "S3 listing: a common prefix was consumed twice",
                        ))
                    })
                    .boxed()
                }
            }
        }
    }
}

/// List level `prefix` on a task of its own, page by page, into a channel a
/// few pages deep. The task ends when the level does, when the range is past,
/// or when the consumer is gone.
fn spawn_level(ctx: Ctx, prefix: String, slot: Option<OwnedSemaphorePermit>) -> Level {
    let (tx, rx) = mpsc::channel(PAGES_AHEAD);
    tokio::spawn(async move {
        if let Err(error) = list_level(&ctx, &prefix, &tx).await {
            let _ = tx.send(Err(error)).await;
        }
    });
    Level { rx, _slot: slot }
}

/// Start the level of a common prefix now if a slot is free; otherwise leave
/// it pending, for its page's starter or the consumer.
fn start(ctx: &Ctx, prefix: String) -> Entry {
    match Arc::clone(&ctx.slots).try_acquire_owned() {
        Ok(slot) => Entry::Started(spawn_level(ctx.clone(), prefix, Some(slot))),
        Err(_) => Entry::Pending(Arc::new(Pending {
            state: Mutex::new(PendingState::Waiting(prefix)),
        })),
    }
}

/// Start a page's pending levels, in key order, each as soon as a slot frees.
///
/// Without this a page with more common prefixes than free slots — an Odoo
/// filestore's 256 `filestore/xx/` directories in one page, against 64 slots —
/// left the rest to the consumer, which starts a level only when it reaches
/// it: past the first 64 directories the listing ran one request at a time,
/// 22 minutes for 331 000 objects on a MinIO that lists a range of 50 000 in
/// 30 seconds.
///
/// The starter holds the pending levels weakly and never blocks the consumer:
/// one the consumer reaches first is started by the consumer, and the slot the
/// starter then gets for it goes to the next. A listing that is dropped drops
/// its levels and their slots, so a waiting starter wakes, finds nothing left
/// and ends.
fn start_when_free(ctx: Ctx, pending: Vec<Weak<Pending>>) {
    tokio::spawn(async move {
        for weak in pending {
            if weak.strong_count() == 0 {
                continue;
            }
            let Ok(slot) = Arc::clone(&ctx.slots).acquire_owned().await else {
                return;
            };
            let Some(pending) = weak.upgrade() else {
                continue;
            };
            let mut state = pending.state.lock().unwrap_or_else(PoisonError::into_inner);
            if let PendingState::Waiting(prefix) =
                std::mem::replace(&mut *state, PendingState::Claimed)
            {
                *state = PendingState::Started(spawn_level(ctx.clone(), prefix, Some(slot)));
            }
        }
    });
}

async fn list_level(ctx: &Ctx, prefix: &str, tx: &mpsc::Sender<Result<Vec<Entry>>>) -> Result<()> {
    let start_after = ctx
        .range
        .as_ref()
        .and_then(|range| start_after(prefix, range.after.as_deref()));
    let mut token = None;
    loop {
        let page = {
            let _permit = ctx.permits.acquire().await.map_err(|_| {
                BackupError::phase(ctx.phase, "S3 listing stopped: request budget closed")
            })?;
            (ctx.pages)(PageRequest {
                prefix: prefix.to_owned(),
                start_after: start_after.clone(),
                token,
            })
            .await?
        };
        let next = page.next.clone();
        let (names, past) = merge(page, ctx.range.as_deref());
        let entries: Vec<Entry> = names
            .into_iter()
            .map(|name| match name {
                Name::Object(object) => Entry::Object(object),
                Name::Prefix(prefix) => start(ctx, prefix),
            })
            .collect();
        let pending: Vec<Weak<Pending>> = entries
            .iter()
            .filter_map(|entry| match entry {
                Entry::Pending(pending) => Some(Arc::downgrade(pending)),
                _ => None,
            })
            .collect();
        if !pending.is_empty() {
            start_when_free(ctx.clone(), pending);
        }
        if tx.send(Ok(entries)).await.is_err() {
            return Ok(());
        }
        // Drive the loop off the continuation token alone: a missing
        // `IsTruncated` must never end a listing early, and `IsTruncated=true`
        // with no token must never re-fetch the first page.
        token = match next {
            Some(token) if !past => Some(token),
            _ => return Ok(()),
        };
    }
}

/// Where a level's listing may start for a range whose lower bound is
/// `after`: past every key and common prefix that lies wholly before it. When
/// `after` lies below a common prefix of this level, that prefix must still be
/// listed, so the start is the prefix without its delimiter, which sorts just
/// before it.
fn start_after(prefix: &str, after: Option<&str>) -> Option<String> {
    let rest = after?.strip_prefix(prefix)?;
    Some(match rest.find(DELIMITER) {
        Some(cut) => format!("{prefix}{}", &rest[..cut]),
        None => format!("{prefix}{rest}"),
    })
}

/// A page's objects and common prefixes as one sequence in key order, without
/// what lies outside `range`; and whether the page reached past the range's
/// upper bound, which ends the level.
///
/// The two lists of a page merge by plain comparison: a key that is not rolled
/// up into common prefix `C` sorts either before `C` or after every key below
/// it.
/// An entry of a page, before its level is started.
enum Name {
    Object(Listed),
    Prefix(String),
}

fn merge(page: Page, range: Option<&KeyRange>) -> (Vec<Name>, bool) {
    let mut entries = Vec::with_capacity(page.objects.len() + page.prefixes.len());
    let mut objects = page.objects.into_iter().peekable();
    let mut prefixes = page.prefixes.into_iter().peekable();
    let upto = range.and_then(|range| range.upto.as_deref());
    let after = range.and_then(|range| range.after.as_deref());
    loop {
        let take_object = match (objects.peek(), prefixes.peek()) {
            (Some(object), Some(prefix)) => object.key.as_str() < prefix.as_str(),
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => return (entries, false),
        };
        let (name, entry) = if take_object {
            match objects.next() {
                Some(object) => (object.key.clone(), Name::Object(object)),
                None => return (entries, false),
            }
        } else {
            match prefixes.next() {
                Some(prefix) => (prefix.clone(), Name::Prefix(prefix)),
                None => return (entries, false),
            }
        };
        // Everything at or below `name` sorts at or after `name`.
        if upto.is_some_and(|upto| name.as_str() > upto) {
            return (entries, true);
        }
        let wanted = match &entry {
            Name::Object(object) => after.is_none_or(|after| object.key.as_str() > after),
            // Some key below the prefix lies past `after` unless the whole
            // prefix sorts before it.
            Name::Prefix(prefix) => {
                after.is_none_or(|after| after < prefix.as_str() || after.starts_with(prefix))
            }
        };
        if wanted {
            entries.push(entry);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// An S3 server over `keys`, with ListObjectsV2's delimiter, start-after
    /// and continuation semantics and pages of `page` entries.
    fn server(
        keys: &[&str],
        page: usize,
        requests: Arc<AtomicUsize>,
        in_flight: Arc<AtomicUsize>,
        peak: Arc<AtomicUsize>,
        delay: std::time::Duration,
    ) -> PageFn {
        let keys: Arc<BTreeSet<String>> = Arc::new(keys.iter().map(|k| k.to_string()).collect());
        Arc::new(move |request: PageRequest| {
            let keys = Arc::clone(&keys);
            let (requests, in_flight, peak) = (
                Arc::clone(&requests),
                Arc::clone(&in_flight),
                Arc::clone(&peak),
            );
            Box::pin(async move {
                requests.fetch_add(1, Ordering::SeqCst);
                let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                if delay.is_zero() {
                    tokio::task::yield_now().await;
                } else {
                    tokio::time::sleep(delay).await;
                }
                // The level's entries in order, rolled up at the delimiter.
                let mut entries: Vec<(String, bool)> = Vec::new();
                for key in keys.iter().filter(|key| key.starts_with(&request.prefix)) {
                    if request
                        .start_after
                        .as_ref()
                        .is_some_and(|after| key <= after)
                    {
                        continue;
                    }
                    let rest = &key[request.prefix.len()..];
                    let entry = match rest.find('/') {
                        Some(cut) => (format!("{}{}", request.prefix, &rest[..=cut]), true),
                        None => (key.clone(), false),
                    };
                    if entries.last() != Some(&entry) {
                        entries.push(entry);
                    }
                }
                let start = match &request.token {
                    Some(token) => entries.iter().position(|(name, _)| name == token).unwrap() + 1,
                    None => 0,
                };
                let chunk: Vec<_> = entries.iter().skip(start).take(page).cloned().collect();
                let next =
                    (start + chunk.len() < entries.len()).then(|| chunk.last().unwrap().0.clone());
                in_flight.fetch_sub(1, Ordering::SeqCst);
                Ok(Page {
                    objects: chunk
                        .iter()
                        .filter(|(_, prefix)| !prefix)
                        .map(|(key, _)| Listed {
                            key: key.clone(),
                            size: key.len() as u64,
                            e_tag: String::new(),
                            last_modified: String::new(),
                            storage_class: None,
                        })
                        .collect(),
                    prefixes: chunk
                        .iter()
                        .filter(|(_, prefix)| *prefix)
                        .map(|(name, _)| name.clone())
                        .collect(),
                    next,
                })
            })
        })
    }

    fn bucket() -> Vec<String> {
        let mut keys = vec![
            "a.txt".to_string(),
            "a/".into(),
            "a/x".into(),
            "a-b/y".into(),
            "a//double".into(),
            "b".into(),
            "z/".into(),
        ];
        for dir in 0..40 {
            for file in 0..(dir % 7) * 3 {
                keys.push(format!("filestore/{dir:02x}/{file:04}"));
            }
            keys.push(format!("filestore/{dir:02x}-flat"));
        }
        for deep in 0..9 {
            keys.push(format!("deep/{deep}/a/b/c/{deep}"));
        }
        keys
    }

    async fn collect(pages: PageFn, prefix: Option<&str>, range: Option<&KeyRange>) -> Vec<String> {
        list(pages, prefix, range, 8, Phase::Analyze)
            .map(|listed| listed.unwrap().key)
            .collect()
            .await
    }

    /// The level-by-level listing is the flat listing, key for key, in key
    /// order, for the whole bucket, a prefix, and any range — bounds on keys,
    /// on common prefixes, inside them and between them.
    #[tokio::test]
    async fn the_parallel_listing_is_the_flat_listing() {
        let owned = bucket();
        let keys: Vec<&str> = owned.iter().map(String::as_str).collect();
        let sorted: Vec<String> = keys
            .iter()
            .map(|k| k.to_string())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let counters = || Arc::new(AtomicUsize::new(0));
        let pages = server(
            &keys,
            3,
            counters(),
            counters(),
            counters(),
            std::time::Duration::ZERO,
        );
        assert_eq!(collect(Arc::clone(&pages), None, None).await, sorted);
        let filestore: Vec<String> = sorted
            .iter()
            .filter(|k| k.starts_with("filestore/"))
            .cloned()
            .collect();
        assert_eq!(
            collect(Arc::clone(&pages), Some("filestore/"), None).await,
            filestore
        );
        let unslashed: Vec<String> = sorted
            .iter()
            .filter(|k| k.starts_with("a"))
            .cloned()
            .collect();
        assert_eq!(
            collect(Arc::clone(&pages), Some("a"), None).await,
            unslashed
        );

        let mut bounds: Vec<Option<String>> = vec![None];
        bounds.extend(sorted.iter().step_by(23).map(|k| Some(k.clone())));
        bounds.extend(
            [
                "a",
                "a/",
                "filestore/0",
                "filestore/0a/",
                "filestore/1",
                "deep/3/a",
                "zz",
            ]
            .map(|b| Some(b.to_string())),
        );
        for after in &bounds {
            for upto in &bounds {
                let range = KeyRange {
                    after: after.clone(),
                    upto: upto.clone(),
                };
                let expected: Vec<String> = sorted
                    .iter()
                    .filter(|k| range.contains(k))
                    .cloned()
                    .collect();
                assert_eq!(
                    collect(Arc::clone(&pages), None, Some(&range)).await,
                    expected,
                    "range {range:?}"
                );
            }
        }
    }

    /// Levels are listed side by side — the whole budget at once, while the
    /// consumer is still reading the first one — and never past it.
    #[tokio::test]
    async fn levels_are_listed_in_parallel_within_the_budget() {
        let owned = bucket();
        let keys: Vec<&str> = owned.iter().map(String::as_str).collect();
        let (requests, in_flight, peak) = (
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
        );
        let pages = server(
            &keys,
            3,
            Arc::clone(&requests),
            in_flight,
            Arc::clone(&peak),
            std::time::Duration::from_millis(20),
        );
        let started = std::time::Instant::now();
        let listed = list(pages, Some("filestore/"), None, 4, Phase::Analyze)
            .collect::<Vec<_>>()
            .await;
        assert!(listed.iter().all(Result::is_ok));
        assert_eq!(peak.load(Ordering::SeqCst), 4);
        // One request at a time would take a request's delay per request.
        let requests = requests.load(Ordering::SeqCst);
        assert!(requests > 40);
        assert!(
            started.elapsed() < std::time::Duration::from_millis(20 * requests as u64 / 2),
            "{requests} requests took {:?}",
            started.elapsed()
        );
    }

    /// A level with more common prefixes than slots — an Odoo filestore's 256
    /// directories in one page — is listed in parallel to its end, not one
    /// directory at a time once the first slots are spent.
    #[tokio::test]
    async fn a_wide_level_stays_parallel_past_the_slots() {
        let owned: Vec<String> = (0..300)
            .flat_map(|dir| (0..3).map(move |file| format!("filestore/{dir:03x}/{file}")))
            .collect();
        let keys: Vec<&str> = owned.iter().map(String::as_str).collect();
        let (requests, in_flight, peak) = (
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
        );
        let delay = std::time::Duration::from_millis(20);
        let pages = server(
            &keys,
            1000,
            Arc::clone(&requests),
            in_flight,
            Arc::clone(&peak),
            delay,
        );
        let started = std::time::Instant::now();
        let listed: Vec<String> = list(pages, Some("filestore/"), None, 4, Phase::Analyze)
            .map(|listed| listed.unwrap().key)
            .collect()
            .await;
        let elapsed = started.elapsed();
        let mut sorted = owned.clone();
        sorted.sort();
        assert_eq!(listed, sorted);
        let requests = requests.load(Ordering::SeqCst);
        assert_eq!(requests, 301);
        assert_eq!(peak.load(Ordering::SeqCst), 4);
        // Four at a time: about a quarter of the serial time. One directory at
        // a time past the first eight would take nearly all of it.
        assert!(
            elapsed < delay * (requests as u32) / 2,
            "{requests} requests took {elapsed:?}"
        );
    }

    /// A listing dropped while levels still wait for a slot ends cleanly: its
    /// starter tasks find nothing left to start.
    #[tokio::test]
    async fn a_dropped_listing_leaves_no_level_running() {
        let owned: Vec<String> = (0..200).map(|dir| format!("d/{dir:03}/k")).collect();
        let keys: Vec<&str> = owned.iter().map(String::as_str).collect();
        let requests = Arc::new(AtomicUsize::new(0));
        let pages = server(
            &keys,
            1000,
            Arc::clone(&requests),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            std::time::Duration::from_millis(5),
        );
        let first: Vec<_> = list(pages, Some("d/"), None, 2, Phase::Analyze)
            .take(3)
            .collect()
            .await;
        assert_eq!(first.len(), 3);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let settled = requests.load(Ordering::SeqCst);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert_eq!(requests.load(Ordering::SeqCst), settled);
        assert!(
            settled < 50,
            "{settled} requests after the listing was dropped"
        );
    }

    /// A failed page ends the listing with its error.
    #[tokio::test]
    async fn a_failed_page_fails_the_listing() {
        let pages: PageFn = Arc::new(|request: PageRequest| {
            Box::pin(async move {
                if request.prefix == "b/" {
                    return Err(BackupError::phase(Phase::Analyze, "boom"));
                }
                Ok(Page {
                    objects: vec![],
                    prefixes: if request.prefix.is_empty() {
                        vec!["a/".into(), "b/".into()]
                    } else {
                        vec![]
                    },
                    next: None,
                })
            })
        });
        let listed: Vec<_> = list(pages, None, None, 4, Phase::Analyze).collect().await;
        assert!(listed
            .iter()
            .any(|item| item.as_ref().is_err_and(|e| e.to_string().contains("boom"))));
    }
}
