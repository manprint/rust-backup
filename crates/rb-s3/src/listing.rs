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
//!
//! A page the server leaves unanswered for the response timeout is asked again
//! as a fresh listing from the last name its level received, without the
//! server's continuation token ([`fetch_page`]), and each request for it waits
//! twice as long as the one before; after [`PAGE_ATTEMPTS`] unanswered
//! requests the listing fails, naming the level. Every unanswered page also
//! halves the requests the listing keeps in flight ([`Budget`]): a server that
//! slows down under the listing's own load gets less of it.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use futures_util::future::BoxFuture;
use futures_util::stream::{self, BoxStream, StreamExt};
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore, SemaphorePermit};

use rb_core::error::{BackupError, Phase, Result};

use crate::KeyRange;

/// `ListObjectsV2` requests one listing keeps in flight at most, by default
/// ([`list_concurrency`]).
///
/// Sixteen directories at once listed an Odoo filestore thirteen times faster
/// than one flat listing (module doc). Thirty-two — the default up to 1.9.0 —
/// overwhelmed a MinIO of 2022 on a busy host: listing 32 filestore
/// directories at once, its first pages took four minutes each, where 8 at
/// once took ten seconds, so every one of them outlived the response timeout
/// and the analysis failed.
pub(crate) const LIST_CONCURRENCY: usize = 16;

/// The largest `RUST_BACKUP_S3_LIST_CONCURRENCY` accepted.
const MAX_LIST_CONCURRENCY: usize = 256;

/// `ListObjectsV2` requests one listing keeps in flight at most:
/// `RUST_BACKUP_S3_LIST_CONCURRENCY` (1 to 256), else [`LIST_CONCURRENCY`].
/// A server that leaves pages unanswered gets fewer during the listing
/// ([`Budget`]).
pub(crate) fn list_concurrency() -> usize {
    parse_list_concurrency(
        std::env::var("RUST_BACKUP_S3_LIST_CONCURRENCY")
            .ok()
            .as_deref(),
    )
}

fn parse_list_concurrency(raw: Option<&str>) -> usize {
    raw.and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|value| (1..=MAX_LIST_CONCURRENCY).contains(value))
        .unwrap_or(LIST_CONCURRENCY)
}

/// Pages a level's task may fetch ahead of the consumer.
const PAGES_AHEAD: usize = 2;

/// The delimiter the levels are cut at.
const DELIMITER: &str = "/";

/// Requests one page gets before an unanswered listing fails: the one the
/// listing stands at, then fresh ones.
const PAGE_ATTEMPTS: u32 = 4;

/// Pause before the second request for an unanswered page, doubled before each
/// one after it.
const PAGE_RETRY_PAUSE: Duration = Duration::from_secs(1);

/// How long request `attempt` (from 1) for a page may go unanswered: the
/// response timeout, doubled for each request before it. A server that is
/// slow rather than stuck gets the time it needs (2, 4, 8 and 16 minutes with
/// the default timeout: half an hour in all); a request that is stuck — the
/// case the timeout is there for — is still given up after the first.
fn attempt_timeout(page_timeout: Duration, attempt: u32) -> Duration {
    page_timeout.saturating_mul(1 << attempt.saturating_sub(1).min(8))
}

/// The `ListObjectsV2` requests one listing keeps in flight.
///
/// It starts at the listing's concurrency, and every page the server leaves
/// unanswered halves it, down to one: requests the server cannot answer in
/// time are the listing's own load — on a MinIO of 2022, 32 listings at once
/// took four minutes a page where 8 took ten seconds — and asking again with
/// the same load in flight times out again. The cut is made once per round:
/// the requests that started before a cut, and time out after it, were
/// already counted by it. A listing that was cut stays cut; the next listing
/// starts again from the full budget.
struct Budget {
    permits: Semaphore,
    /// Requests allowed in flight now.
    limit: AtomicUsize,
    /// Permits still held by requests when the budget was cut: each is retired
    /// as it is given back instead of being returned.
    retire: AtomicUsize,
    /// Cuts made so far; a request carries the count it started under.
    round: AtomicU64,
}

/// One request's share of the [`Budget`], and the round it started in.
struct Grant<'a> {
    budget: &'a Budget,
    permit: Option<SemaphorePermit<'a>>,
    round: u64,
}

impl Budget {
    fn new(limit: usize) -> Self {
        Budget {
            permits: Semaphore::new(limit),
            limit: AtomicUsize::new(limit),
            retire: AtomicUsize::new(0),
            round: AtomicU64::new(0),
        }
    }

    async fn grant(&self, phase: Phase) -> Result<Grant<'_>> {
        let permit =
            self.permits.acquire().await.map_err(|_| {
                BackupError::phase(phase, "S3 listing stopped: request budget closed")
            })?;
        Ok(Grant {
            budget: self,
            permit: Some(permit),
            round: self.round.load(Ordering::SeqCst),
        })
    }

    /// A request of round `round` went unanswered: halve the budget, unless a
    /// request of the same round already did. The new limit, when it changed.
    fn cut(&self, round: u64) -> Option<(usize, usize)> {
        self.round
            .compare_exchange(round, round + 1, Ordering::SeqCst, Ordering::SeqCst)
            .ok()?;
        let was = self.limit.load(Ordering::SeqCst);
        let now = (was / 2).max(1);
        if now == was {
            return None;
        }
        self.limit.store(now, Ordering::SeqCst);
        let excess = was - now;
        let free = self.permits.forget_permits(excess);
        self.retire.fetch_add(excess - free, Ordering::SeqCst);
        Some((was, now))
    }
}

impl Drop for Grant<'_> {
    fn drop(&mut self) {
        if let Some(permit) = self.permit.take() {
            let owed = self
                .budget
                .retire
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok();
            if owed {
                permit.forget();
            }
        }
    }
}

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
    budget: Arc<Budget>,
    /// Levels started ahead of the consumer: each holds up to [`PAGES_AHEAD`]
    /// pages until it is consumed.
    slots: Arc<Semaphore>,
    /// Full keys `after < key <= upto`.
    range: Option<Arc<KeyRange>>,
    phase: Phase,
    /// How long one request for a page may go unanswered.
    page_timeout: Duration,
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
/// flight, each page within the S3 response timeout.
pub(crate) fn list(
    pages: PageFn,
    prefix: Option<&str>,
    range: Option<&KeyRange>,
    concurrency: usize,
    phase: Phase,
) -> BoxStream<'static, Result<Listed>> {
    list_within(
        pages,
        prefix,
        range,
        concurrency,
        phase,
        crate::response_timeout(),
    )
}

/// [`list`], with each request for a page answered within `page_timeout`.
fn list_within(
    pages: PageFn,
    prefix: Option<&str>,
    range: Option<&KeyRange>,
    concurrency: usize,
    phase: Phase,
    page_timeout: Duration,
) -> BoxStream<'static, Result<Listed>> {
    let concurrency = concurrency.max(1);
    let ctx = Ctx {
        pages,
        budget: Arc::new(Budget::new(concurrency)),
        slots: Arc::new(Semaphore::new(concurrency * 2)),
        range: range.cloned().map(Arc::new),
        phase,
        page_timeout,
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
    let mut token: Option<String> = None;
    // The last name — key or common prefix — the level has received.
    let mut last: Option<String> = None;
    loop {
        // A listing that is dropped — it failed elsewhere, or its consumer
        // stopped — stops asking for this level's pages at once: the request
        // in flight is dropped, which closes its connection, and an
        // unanswered page is not asked again. Left alone, a level waiting on
        // a slow server went on asking for minutes after its run had failed.
        let page = tokio::select! {
            page = fetch_page(
                ctx,
                prefix,
                start_after.as_deref(),
                token.as_deref(),
                last.as_deref(),
            ) => page?,
            () = tx.closed() => return Ok(()),
        };
        if let Some(name) = last_name(&page) {
            last = Some(name);
        }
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

/// One page of level `prefix`, from a request the server answered in time:
/// within the page timeout, doubled for each request before it
/// ([`attempt_timeout`]).
///
/// The first request is the one the listing stands at: the level's start, or
/// the server's continuation `token`. A request left unanswered is dropped,
/// which closes its connection, and the page is asked again as a fresh
/// listing from `last`, the last name the level received, without the token.
/// A MinIO of 2022 whose cached listing had lost a block kept the request
/// that carried that listing's token waiting for hours — it retried the
/// missing block four times a second and never answered — while the same keys
/// listed afresh came back at once. Whatever the fresh page repeats up to
/// `last` (the common prefix `last` itself, rolled up again from the keys
/// below it) is dropped, so the level still lists every name once. A page
/// with no name before it is simply asked again as it was.
///
/// A request the server answers with an error fails the listing as before:
/// the SDK has already retried what was transient. The SDK's own response
/// timeout is off for listing requests ([`crate::listing_timeouts`]): this one
/// decides, so an unanswered page is always asked again here, never failed by
/// the SDK at the same instant.
async fn fetch_page(
    ctx: &Ctx,
    prefix: &str,
    start_after: Option<&str>,
    token: Option<&str>,
    last: Option<&str>,
) -> Result<Page> {
    let mut pause = PAGE_RETRY_PAUSE;
    for attempt in 1..=PAGE_ATTEMPTS {
        let resume = if attempt > 1 && token.is_some() {
            last
        } else {
            None
        };
        let request = match resume {
            Some(last) => PageRequest {
                prefix: prefix.to_owned(),
                start_after: Some(last.to_owned()),
                token: None,
            },
            None => PageRequest {
                prefix: prefix.to_owned(),
                start_after: start_after.map(str::to_owned),
                token: token.map(str::to_owned),
            },
        };
        let waited = attempt_timeout(ctx.page_timeout, attempt);
        let (answered, round) = {
            let grant = ctx.budget.grant(ctx.phase).await?;
            let round = grant.round;
            (
                tokio::time::timeout(waited, (ctx.pages)(request)).await,
                round,
            )
        };
        match answered {
            Ok(page) => {
                let mut page = page?;
                if let Some(last) = resume {
                    page.objects.retain(|object| object.key.as_str() > last);
                    page.prefixes.retain(|name| name.as_str() > last);
                }
                return Ok(page);
            }
            Err(_) => {
                if let Some((was, now)) = ctx.budget.cut(round) {
                    tracing::warn!(
                        was,
                        now,
                        "S3 listing: the server is slow to answer under the listing's load; \
                         {now} request(s) at a time from now on, instead of {was} \
                         (RUST_BACKUP_S3_LIST_CONCURRENCY sets the starting number)"
                    );
                }
                if attempt == PAGE_ATTEMPTS {
                    break;
                }
                let how = if token.is_some() && last.is_some() {
                    "afresh from the last key received, without the server's continuation token"
                } else {
                    "again"
                };
                tracing::warn!(
                    level = %level_name(prefix),
                    attempt,
                    attempts = PAGE_ATTEMPTS,
                    "S3 listing: the server left a page unanswered for {}; asking {how} in {}, \
                     waiting up to {} this time",
                    shown(waited),
                    shown(pause),
                    shown(attempt_timeout(ctx.page_timeout, attempt + 1)),
                );
                tokio::time::sleep(pause).await;
                pause *= 2;
            }
        }
    }
    Err(BackupError::phase(
        ctx.phase,
        format!(
            "S3 listing of {} stalled: the server left {PAGE_ATTEMPTS} requests for the same page \
             unanswered, the last for {} (raise RUST_BACKUP_S3_RESPONSE_TIMEOUT if the server is \
             only slow, or lower RUST_BACKUP_S3_LIST_CONCURRENCY if it is overloaded)",
            level_name(prefix),
            shown(attempt_timeout(ctx.page_timeout, PAGE_ATTEMPTS)),
        ),
    ))
}

/// A duration as the messages show it: `2m00s`.
fn shown(duration: Duration) -> String {
    rb_core::progress::human_duration(duration.as_secs_f64())
}

/// A level as the messages name it.
fn level_name(prefix: &str) -> String {
    if prefix.is_empty() {
        "the bucket root".to_owned()
    } else {
        format!("{prefix:?}")
    }
}

/// The last name of a page: its last key or common prefix, whichever sorts
/// later.
fn last_name(page: &Page) -> Option<String> {
    let key = page.objects.last().map(|object| object.key.as_str());
    let prefix = page.prefixes.last().map(String::as_str);
    key.max(prefix).map(str::to_owned)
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

    /// `pages`, except that a request `stall` picks is never answered.
    fn stalling(
        pages: PageFn,
        stall: impl Fn(&PageRequest) -> bool + Send + Sync + 'static,
        stalled: Arc<AtomicUsize>,
    ) -> PageFn {
        Arc::new(move |request: PageRequest| {
            if stall(&request) {
                stalled.fetch_add(1, Ordering::SeqCst);
                return Box::pin(futures_util::future::pending());
            }
            pages(request)
        })
    }

    async fn collect_within(
        pages: PageFn,
        prefix: Option<&str>,
        range: Option<&KeyRange>,
    ) -> Vec<String> {
        list_within(
            pages,
            prefix,
            range,
            8,
            Phase::Verify,
            Duration::from_secs(120),
        )
        .map(|listed| listed.unwrap().key)
        .collect()
        .await
    }

    /// The incident of a MinIO whose cached listing lost a block: every
    /// request that carries a continuation token is left unanswered, every
    /// fresh one is answered. Each page past a level's first is then asked
    /// afresh from the last name received, and the listing is still the flat
    /// one, key for key — for the whole bucket and for ranges, with pages
    /// that end on a common prefix, which the fresh page repeats.
    #[tokio::test(start_paused = true)]
    async fn an_unanswered_page_is_asked_afresh_without_the_token() {
        let owned = bucket();
        let keys: Vec<&str> = owned.iter().map(String::as_str).collect();
        let sorted: Vec<String> = owned
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let counters = || Arc::new(AtomicUsize::new(0));
        let stalled = counters();
        let pages = stalling(
            server(&keys, 3, counters(), counters(), counters(), Duration::ZERO),
            |request| request.token.is_some(),
            Arc::clone(&stalled),
        );
        assert_eq!(collect_within(Arc::clone(&pages), None, None).await, sorted);
        let unanswered = stalled.load(Ordering::SeqCst);
        assert!(
            unanswered > 10,
            "{unanswered} requests were left unanswered"
        );

        for (after, upto) in [
            (Some("filestore/0a/"), Some("filestore/1")),
            (Some("a/"), None),
            (Some("deep/3/a"), Some("filestore/05/0003")),
            (None, Some("filestore/0e/0005")),
        ] {
            let range = KeyRange {
                after: after.map(str::to_owned),
                upto: upto.map(str::to_owned),
            };
            let expected: Vec<String> = sorted
                .iter()
                .filter(|key| range.contains(key))
                .cloned()
                .collect();
            assert_eq!(
                collect_within(Arc::clone(&pages), None, Some(&range)).await,
                expected,
                "range {range:?}"
            );
        }
    }

    /// A level's first page, which has no token to drop, is simply asked
    /// again.
    #[tokio::test(start_paused = true)]
    async fn an_unanswered_first_page_is_asked_again() {
        let owned = bucket();
        let keys: Vec<&str> = owned.iter().map(String::as_str).collect();
        let counters = || Arc::new(AtomicUsize::new(0));
        let stalled = counters();
        let first = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let pages = stalling(
            server(&keys, 3, counters(), counters(), counters(), Duration::ZERO),
            move |request| {
                request.prefix == "filestore/"
                    && request.token.is_none()
                    && first.swap(false, Ordering::SeqCst)
            },
            Arc::clone(&stalled),
        );
        let expected: Vec<String> = owned
            .iter()
            .filter(|key| key.starts_with("filestore/"))
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        assert_eq!(
            collect_within(pages, Some("filestore/"), None).await,
            expected
        );
        assert_eq!(stalled.load(Ordering::SeqCst), 1);
    }

    /// A page the server never answers fails the listing after
    /// [`PAGE_ATTEMPTS`] requests, with an error that names its level; what
    /// came before it was listed.
    #[tokio::test(start_paused = true)]
    async fn a_page_never_answered_fails_the_listing_naming_its_level() {
        let counters = || Arc::new(AtomicUsize::new(0));
        let stalled = counters();
        let pages = stalling(
            server(
                &["a/1", "b/1", "b/2", "c/1"],
                1000,
                counters(),
                counters(),
                counters(),
                Duration::ZERO,
            ),
            |request| request.prefix == "b/",
            Arc::clone(&stalled),
        );
        let started = tokio::time::Instant::now();
        let mut listing = list_within(pages, None, None, 4, Phase::Verify, Duration::from_secs(5));
        let mut keys = Vec::new();
        let error = loop {
            match listing.next().await {
                Some(Ok(listed)) => keys.push(listed.key),
                Some(Err(error)) => break error,
                None => panic!("the listing ended without the stalled level"),
            }
        };
        assert_eq!(keys, ["a/1"]);
        let message = error.to_string();
        assert!(
            message.contains("S3 listing of \"b/\" stalled")
                && message.contains("4 requests")
                && message.contains("RUST_BACKUP_S3_RESPONSE_TIMEOUT"),
            "{message}"
        );
        assert_eq!(stalled.load(Ordering::SeqCst), PAGE_ATTEMPTS as usize);
        // Four timeouts, each twice the one before (5 s, 10 s, 20 s, 40 s),
        // and the pauses between them (1 s, 2 s, 4 s): bounded.
        let waited = started.elapsed();
        assert!(
            waited >= Duration::from_secs(82) && waited < Duration::from_secs(85),
            "{waited:?}"
        );
    }

    /// `pages`, answered as a server slow under its own load answers: each
    /// request waits `per_request` for every request in flight when it
    /// arrives, itself included. Requests in flight are counted until they are
    /// answered or dropped.
    fn loaded(pages: PageFn, per_request: Duration, peaks: Arc<Mutex<Vec<usize>>>) -> PageFn {
        struct InFlight(Arc<AtomicUsize>);
        impl Drop for InFlight {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let in_flight = Arc::new(AtomicUsize::new(0));
        Arc::new(move |request: PageRequest| {
            let (pages, in_flight, peaks) = (
                Arc::clone(&pages),
                Arc::clone(&in_flight),
                Arc::clone(&peaks),
            );
            Box::pin(async move {
                let load = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                let _counted = InFlight(Arc::clone(&in_flight));
                peaks.lock().unwrap().push(load);
                tokio::time::sleep(per_request * load as u32).await;
                pages(request).await
            })
        })
    }

    /// The 1.9.0 failure against a MinIO of 2022 on a busy host: listed 32
    /// directories at once its first pages took four minutes each, past the
    /// response timeout, and asking again with the same load in flight timed
    /// out again until the analysis failed. Here eight requests at once take
    /// up to 80 s against a 30 s timeout: the unanswered pages cut the
    /// requests in flight and are waited for longer, and the listing is still
    /// the flat one, key for key.
    #[tokio::test(start_paused = true)]
    async fn a_server_slow_under_load_gets_fewer_requests_and_longer_waits() {
        let owned: Vec<String> = (0..24)
            .flat_map(|dir| (0..3).map(move |file| format!("filestore/{dir:02x}/{file}")))
            .collect();
        let keys: Vec<&str> = owned.iter().map(String::as_str).collect();
        let counters = || Arc::new(AtomicUsize::new(0));
        let peaks = Arc::new(Mutex::new(Vec::new()));
        let pages = loaded(
            server(
                &keys,
                1000,
                counters(),
                counters(),
                counters(),
                Duration::ZERO,
            ),
            Duration::from_secs(10),
            Arc::clone(&peaks),
        );
        let listed: Vec<String> = list_within(
            pages,
            Some("filestore/"),
            None,
            8,
            Phase::Analyze,
            Duration::from_secs(30),
        )
        .map(|listed| listed.unwrap().key)
        .collect()
        .await;
        let mut sorted = owned.clone();
        sorted.sort();
        assert_eq!(listed, sorted);
        let peaks = peaks.lock().unwrap();
        assert_eq!(peaks.iter().max(), Some(&8), "{peaks:?}");
        // Once cut, the listing never again loads the server as it did.
        let last = &peaks[peaks.len() - 8..];
        assert!(last.iter().all(|load| *load <= 4), "{peaks:?}");
    }

    /// A listing dropped while its levels wait on pages the server leaves
    /// unanswered — the analysis failed elsewhere — stops asking for them at
    /// once: no level asks again afterwards. In 1.9.0 the levels of a failed
    /// S3 analysis kept asking for minutes after the run had failed.
    #[tokio::test(start_paused = true)]
    async fn a_dropped_listing_stops_asking_for_unanswered_pages() {
        let counters = || Arc::new(AtomicUsize::new(0));
        let stalled = counters();
        let pages = stalling(
            server(
                &["a/1", "b/1", "c/1"],
                1000,
                counters(),
                counters(),
                counters(),
                Duration::ZERO,
            ),
            |request| !request.prefix.is_empty(),
            Arc::clone(&stalled),
        );
        let mut listing = list_within(
            pages,
            None,
            None,
            4,
            Phase::Analyze,
            Duration::from_secs(120),
        );
        let waited = tokio::time::timeout(Duration::from_secs(60), listing.next()).await;
        assert!(waited.is_err(), "the stalled levels answered");
        let asked = stalled.load(Ordering::SeqCst);
        assert_eq!(asked, 3);
        drop(listing);
        tokio::time::sleep(Duration::from_secs(3600)).await;
        assert_eq!(stalled.load(Ordering::SeqCst), asked);
    }

    /// The request budget halves on the first unanswered page of a round and
    /// only on it, retires the permits of requests still in flight as they
    /// end, and never drops below one.
    #[tokio::test]
    async fn the_request_budget_halves_once_per_round() {
        let budget = Budget::new(8);
        let mut grants = Vec::new();
        for _ in 0..8 {
            grants.push(budget.grant(Phase::Analyze).await.unwrap());
        }
        assert!(grants.iter().all(|grant| grant.round == 0));
        assert_eq!(budget.cut(0), Some((8, 4)));
        // Another request of the same round timed out too: already counted.
        assert_eq!(budget.cut(0), None);
        grants.clear();
        assert_eq!(budget.permits.available_permits(), 4);

        let held = budget.grant(Phase::Analyze).await.unwrap();
        assert_eq!(held.round, 1);
        assert_eq!(budget.cut(1), Some((4, 2)));
        assert_eq!(budget.permits.available_permits(), 1);
        drop(held);
        assert_eq!(budget.permits.available_permits(), 2);
        assert_eq!(budget.cut(2), Some((2, 1)));
        assert_eq!(budget.cut(3), None);
        assert_eq!(budget.permits.available_permits(), 1);
    }

    #[test]
    fn each_request_for_a_page_waits_twice_as_long_as_the_one_before() {
        let timeout = Duration::from_secs(120);
        let waits: Vec<u64> = (1..=PAGE_ATTEMPTS)
            .map(|attempt| attempt_timeout(timeout, attempt).as_secs())
            .collect();
        assert_eq!(waits, [120, 240, 480, 960]);
        assert_eq!(attempt_timeout(timeout, 40), timeout * 256);
    }

    #[test]
    fn list_concurrency_is_read_within_bounds() {
        assert_eq!(parse_list_concurrency(None), LIST_CONCURRENCY);
        assert_eq!(parse_list_concurrency(Some("4")), 4);
        assert_eq!(parse_list_concurrency(Some(" 64 ")), 64);
        assert_eq!(parse_list_concurrency(Some("256")), 256);
        for refused in ["0", "257", "-1", "eight", ""] {
            assert_eq!(
                parse_list_concurrency(Some(refused)),
                LIST_CONCURRENCY,
                "{refused:?}"
            );
        }
    }

    /// The last name of a page is its last key or common prefix, whichever
    /// sorts later.
    #[test]
    fn the_last_name_of_a_page_is_its_greatest() {
        let object = |key: &str| Listed {
            key: key.to_owned(),
            size: 0,
            e_tag: String::new(),
            last_modified: String::new(),
            storage_class: None,
        };
        let page = |objects: &[&str], prefixes: &[&str]| Page {
            objects: objects.iter().map(|key| object(key)).collect(),
            prefixes: prefixes.iter().map(|name| name.to_string()).collect(),
            next: None,
        };
        assert_eq!(last_name(&page(&[], &[])), None);
        assert_eq!(last_name(&page(&["a", "c"], &["b/"])).as_deref(), Some("c"));
        assert_eq!(last_name(&page(&["a"], &["b/"])).as_deref(), Some("b/"));
        assert_eq!(last_name(&page(&[], &["b/"])).as_deref(), Some("b/"));
    }
}
