//! The abstraction modules program against: a paired bidirectional byte channel
//! between source and destination, plus chunk-level sink/source framing on top.
//!
//! LAYERING: `rb-transport` provides the concrete [`DataChannel`] (coordination
//! server, relay + direct QUIC, carriers). Modules never see transport details —
//! they get [`ChunkSink`] / [`ChunkSource`]. This keeps the byte plane swappable
//! and lets modules be unit-tested against in-memory channels.
//!
//! BACKPRESSURE INVARIANT: chunk writes go straight onto a substream whose flow
//! control is consumer-paced (yamux window / QUIC stream window). A slow
//! destination stalls the source's writes, which stalls its backend reads — so
//! the producer never outruns the consumer and the source is never forced to
//! buffer locally. This is how the producer/consumer bandwidth gap is balanced.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use async_trait::async_trait;
use tokio::io::{AsyncRead, AsyncWrite};

use crate::error::{BackupError, Phase, Result};
use crate::progress::Progress;
use crate::wire::{self, ControlFrame, DataFrame};

/// Bounds for peer-supplied plan and stream bookkeeping. They prevent a valid
/// frame from still forcing unbounded allocation or millions of hashers.
///
/// [`MAX_PLAN_ITEMS`] is a product limit as much as a safety one — an ordinary
/// filesystem root or a busy bucket runs into it — so it is paired with
/// [`wire::PLAN_FRAME_LIMIT`], which must stay large enough to carry a plan of
/// that many items. Raise one and the wire test that ties them together will
/// tell you to raise the other.
pub const MAX_PLAN_ITEMS: usize = 200_000;
pub const MAX_PLAN_ITEM_NAME_BYTES: usize = 4 * 1024;
pub const MAX_PLAN_ITEM_META_BYTES: usize = 64 * 1024;
pub const MAX_IN_FLIGHT_ITEM_HASHERS: usize = 1024;

/// Any bidirectional byte stream usable as a substream.
pub trait DuplexStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> DuplexStream for T {}

/// A paired byte channel between source and destination, provided by the
/// transport layer. The destination ("consumer") drives substream opening; the
/// source ("provider") accepts. The first substream is the control channel.
#[async_trait]
pub trait DataChannel: Send + Sync {
    /// Open the next outbound substream (destination/consumer side).
    async fn open_stream(&self) -> Result<Box<dyn DuplexStream>>;
    /// Accept the next inbound substream (source/provider side).
    async fn accept_stream(&self) -> Result<Box<dyn DuplexStream>>;
    /// Number of parallel data carriers negotiated for this channel.
    fn carriers(&self) -> usize;
}

/// One event drawn from a [`ChunkSource`].
#[derive(Debug)]
pub enum ChunkEvent {
    /// Payload bytes for `item_id` at `offset`.
    Chunk {
        item_id: u32,
        offset: u64,
        data: Vec<u8>,
    },
    /// `item_id` fully delivered; verify against `blake3`.
    ItemEnd {
        item_id: u32,
        total: u64,
        blake3: String,
    },
    /// Hot backup only: `item_id` will not be delivered — the online source
    /// found it changed or removed when it came to read it. The module drops
    /// whatever it received of the item and restores nothing in its place;
    /// the item counts as skipped, not as missing. Never seen in a run that is
    /// not a hot backup: the transport refuses it there.
    ItemSkipped { item_id: u32, reason: String },
    /// No further data on this stream.
    End,
}

/// Longest skip reason kept from a peer: enough for a path or key and why.
pub const MAX_SKIP_REASON_BYTES: usize = 8 * 1024;

/// Producer side: modules push backend bytes into the channel chunk by chunk.
#[async_trait]
pub trait ChunkSink: Send {
    /// Send one chunk of `item_id`. `data.len()` must be ≤ [`wire::CHUNK_SIZE`].
    async fn send_chunk(&mut self, item_id: u32, offset: u64, data: &[u8]) -> Result<()>;
    /// Mark `item_id` complete with its whole-item digest.
    async fn finish_item(&mut self, item_id: u32, total: u64, blake3: &str) -> Result<()>;
    /// Hot backup only: give up `item_id`, which the online source changed or
    /// removed before it could be read whole, instead of finishing it. Chunks
    /// already sent for it are discarded by the destination. `reason` names the
    /// item and what happened to it. A sink outside a hot backup refuses it,
    /// which is also the default.
    async fn skip_item(&mut self, item_id: u32, reason: &str) -> Result<()> {
        Err(BackupError::phase(
            Phase::Transfer,
            format!("item={item_id} cannot be skipped here: {reason}"),
        ))
    }
    /// Close the stream (no more items).
    async fn finish(&mut self) -> Result<()>;
    /// Whether the destination restores best effort (`--dangerous-skip-verify`
    /// on its side): a source module may then give up an item it cannot read
    /// with [`ChunkSink::skip_item`] instead of failing the run. Reading is
    /// all it does either way — the source is never written. False by
    /// default, and in every other run.
    fn best_effort(&self) -> bool {
        false
    }
}

/// Consumer side: modules pull backend bytes out of the channel.
#[async_trait]
pub trait ChunkSource: Send {
    /// Next event; [`ChunkEvent::End`] terminates.
    async fn next(&mut self) -> Result<ChunkEvent>;
}

/// A [`ChunkSink`] backed by a single transport substream.
pub struct StreamChunkSink<S: AsyncWrite + Unpin + Send> {
    stream: S,
    progress: Option<Progress>,
}

impl<S: AsyncWrite + Unpin + Send> StreamChunkSink<S> {
    pub fn new(stream: S) -> Self {
        Self {
            stream,
            progress: None,
        }
    }
    /// As [`Self::new`] but increments `progress` as chunks/items flow.
    pub fn new_counted(stream: S, progress: Progress) -> Self {
        Self {
            stream,
            progress: Some(progress),
        }
    }
    /// Recover the underlying stream (e.g. to send a trailing control frame).
    pub fn into_inner(self) -> S {
        self.stream
    }
}

#[async_trait]
impl<S: AsyncWrite + Unpin + Send> ChunkSink for StreamChunkSink<S> {
    async fn send_chunk(&mut self, item_id: u32, offset: u64, data: &[u8]) -> Result<()> {
        if data.len() > wire::CHUNK_SIZE {
            return Err(BackupError::phase(
                Phase::Transfer,
                "chunk exceeds CHUNK_SIZE",
            ));
        }
        let header = DataFrame::ChunkStart {
            item_id,
            offset,
            len: data.len() as u32,
            blake3: wire::blake3_hex(data),
        };
        wire::send_frame(&mut self.stream, &header).await?;
        // Raw payload follows the header (not JSON-wrapped) — backpressure here.
        wire::write_all_idle(&mut self.stream, data).await?;
        if let Some(p) = &self.progress {
            p.add_bytes(data.len() as u64);
        }
        Ok(())
    }

    async fn finish_item(&mut self, item_id: u32, total: u64, blake3: &str) -> Result<()> {
        let f = DataFrame::ItemEnd {
            item_id,
            total,
            blake3: blake3.to_string(),
        };
        wire::send_frame(&mut self.stream, &f).await?;
        if let Some(p) = &self.progress {
            p.item_done();
        }
        Ok(())
    }

    async fn skip_item(&mut self, item_id: u32, reason: &str) -> Result<()> {
        let f = DataFrame::ItemSkipped {
            item_id,
            reason: bounded_reason(reason),
        };
        wire::send_frame(&mut self.stream, &f).await?;
        if let Some(p) = &self.progress {
            p.item_done();
        }
        Ok(())
    }

    async fn finish(&mut self) -> Result<()> {
        wire::send_frame(&mut self.stream, &DataFrame::StreamEnd).await
    }
}

/// `reason`, cut to [`MAX_SKIP_REASON_BYTES`] at a character boundary.
fn bounded_reason(reason: &str) -> String {
    if reason.len() <= MAX_SKIP_REASON_BYTES {
        return reason.to_string();
    }
    let mut end = MAX_SKIP_REASON_BYTES;
    while !reason.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &reason[..end])
}

/// A [`ChunkSource`] backed by a single transport substream.
///
/// Verifies integrity at two levels without ever buffering an item: every chunk
/// is checked against its own `ChunkStart.blake3`, and a running per-item hasher
/// is folded chunk by chunk and compared against `ItemEnd.blake3`. A module
/// therefore never applies bytes that failed either check.
pub struct StreamChunkSource<S: DuplexStream> {
    stream: S,
    progress: Option<Progress>,
    /// Running whole-item hashers, keyed by item id. An entry lives only while
    /// the item is in flight (removed at `ItemEnd`), so memory is O(items in
    /// flight), never O(bytes).
    item_hashers: HashMap<u32, blake3::Hasher>,
    /// Bytes received for each in-flight item, checked against ItemEnd.total.
    item_totals: HashMap<u32, u64>,
    /// Finished data-bearing item ids and their verified whole-item digests.
    completed_items: BTreeMap<u32, String>,
    /// Items the source skipped (hot backup), with its reason.
    skipped_items: BTreeMap<u32, String>,
    /// Bytes received for items that were then skipped, and discarded.
    discarded_bytes: u64,
    /// Whether the run is a hot backup or a best-effort restore, the only
    /// kinds that may skip items.
    allow_skips: bool,
    /// A best-effort restore's ledger: a chunk or an item whose digest or
    /// length does not match what the source declared is recorded there and
    /// delivered as it arrived, instead of failing the run.
    failures: Option<crate::best_effort::Failures>,
    /// Items whose mismatch a best-effort restore already recorded.
    tolerated_items: BTreeSet<u32>,
    /// Shared only by a multi-carrier session; bounds all carrier hashers, not
    /// N independent per-stream limits.
    session_hashers: Option<Arc<AtomicUsize>>,
}

impl<S: DuplexStream> StreamChunkSource<S> {
    pub fn new(stream: S) -> Self {
        Self {
            stream,
            progress: None,
            item_hashers: HashMap::new(),
            item_totals: HashMap::new(),
            completed_items: BTreeMap::new(),
            skipped_items: BTreeMap::new(),
            discarded_bytes: 0,
            allow_skips: false,
            failures: None,
            tolerated_items: BTreeSet::new(),
            session_hashers: None,
        }
    }
    /// As [`Self::new`] but increments `progress` as chunks/items arrive.
    pub fn new_counted(stream: S, progress: Progress) -> Self {
        Self {
            progress: Some(progress),
            ..Self::new(stream)
        }
    }
    /// Accept [`DataFrame::ItemSkipped`]: only for a hot backup's plan, or a
    /// best-effort restore.
    pub fn allowing_skips(mut self, allow: bool) -> Self {
        self.allow_skips = allow;
        self
    }
    /// A best-effort restore (`--dangerous-skip-verify`): record a digest or
    /// length mismatch in `failures` and deliver the bytes as they arrived.
    pub fn tolerating(mut self, failures: Option<crate::best_effort::Failures>) -> Self {
        self.failures = failures;
        self
    }
    /// Items the source skipped, with its reasons.
    pub fn skipped_items(&self) -> BTreeMap<u32, String> {
        self.skipped_items.clone()
    }
    /// Bytes received for skipped items and discarded.
    pub fn discarded_bytes(&self) -> u64 {
        self.discarded_bytes
    }

    /// `error`, unless a best-effort restore records it — once per item — and
    /// goes on.
    fn integrity(&mut self, item_id: u32, error: BackupError) -> Result<()> {
        match &self.failures {
            Some(failures) => {
                if self.tolerated_items.insert(item_id) {
                    failures.record(
                        format!("item={item_id}"),
                        format!("{error}; restored as it arrived"),
                    );
                }
                Ok(())
            }
            None => Err(error),
        }
    }
    /// Recover the underlying stream (e.g. to read a trailing control frame).
    pub fn into_inner(self) -> S {
        self.stream
    }

    fn with_session_hasher_limit(mut self, session_hashers: Arc<AtomicUsize>) -> Self {
        self.session_hashers = Some(session_hashers);
        self
    }

    /// Verified item ids received before the stream ended.
    pub fn completed_item_ids(&self) -> BTreeSet<u32> {
        self.completed_items.keys().copied().collect()
    }

    /// Verified source digest for every completed item.
    pub fn completed_item_digests(&self) -> BTreeMap<u32, String> {
        self.completed_items.clone()
    }

    /// Order-independent whole-payload commitment, derived from verified item
    /// digests. Stable ordering by item id makes the trailing `Done` frame
    /// meaningful without buffering payload bytes.
    pub fn completion_digest(&self) -> String {
        completion_digest(&self.completed_items)
    }
}

/// Produce the session-level payload commitment from completed item digests.
pub fn completion_digest(completed: &BTreeMap<u32, String>) -> String {
    let mut hasher = blake3::Hasher::new();
    for (id, digest) in completed {
        hasher.update(&id.to_le_bytes());
        hasher.update(digest.as_bytes());
        hasher.update(&[0]);
    }
    hasher.finalize().to_hex().to_string()
}

#[async_trait]
impl<S: DuplexStream> ChunkSource for StreamChunkSource<S> {
    async fn next(&mut self) -> Result<ChunkEvent> {
        let frame: Option<DataFrame> = wire::recv_frame(&mut self.stream).await?;
        match frame {
            None => Err(BackupError::phase(
                Phase::Transfer,
                "data carrier closed before StreamEnd",
            )),
            Some(DataFrame::StreamEnd) => {
                if !self.item_hashers.is_empty() {
                    let mut incomplete: Vec<_> = self.item_hashers.keys().copied().collect();
                    incomplete.sort_unstable();
                    return Err(BackupError::phase(
                        Phase::Transfer,
                        format!("StreamEnd with incomplete items={incomplete:?}"),
                    ));
                }
                Ok(ChunkEvent::End)
            }
            Some(DataFrame::CarrierHello { carrier }) => Err(BackupError::phase(
                Phase::Transfer,
                format!("unexpected CarrierHello carrier={carrier} after data stream setup"),
            )),
            Some(DataFrame::ItemSkipped { item_id, reason }) => {
                let reason = crate::plan::printable(&bounded_reason(&reason)).into_owned();
                if !self.allow_skips {
                    return Err(BackupError::phase(
                        Phase::Transfer,
                        format!(
                            "the source skipped item={item_id} in a run that is not a hot \
                             backup: {reason}"
                        ),
                    ));
                }
                if self.completed_items.contains_key(&item_id)
                    || self.skipped_items.contains_key(&item_id)
                {
                    return Err(BackupError::phase(
                        Phase::Verify,
                        format!("item={item_id}: skipped after it was already finished"),
                    ));
                }
                // Whatever arrived of it is dropped, hasher and count alike.
                if self.item_hashers.remove(&item_id).is_some() {
                    if let Some(session_hashers) = &self.session_hashers {
                        session_hashers.fetch_sub(1, Ordering::AcqRel);
                    }
                }
                let partial = self.item_totals.remove(&item_id).unwrap_or_default();
                self.discarded_bytes = self.discarded_bytes.saturating_add(partial);
                self.skipped_items.insert(item_id, reason.clone());
                if let Some(p) = &self.progress {
                    p.item_done();
                }
                Ok(ChunkEvent::ItemSkipped { item_id, reason })
            }
            Some(DataFrame::Abort { reason }) => Err(BackupError::phase(
                Phase::Transfer,
                format!("source aborted mid-stream: {reason}"),
            )),
            Some(DataFrame::ChunkStart {
                item_id,
                offset,
                len,
                blake3,
            }) => {
                // A peer-declared length is never trusted for allocation: the
                // sender is bound by CHUNK_SIZE, so anything larger is a protocol
                // violation, not a 4 GiB buffer to allocate.
                if len as usize > wire::CHUNK_SIZE {
                    return Err(BackupError::phase(
                        Phase::Transfer,
                        format!("incoming chunk len {len} exceeds CHUNK_SIZE"),
                    ));
                }
                let expected_offset = self.item_totals.get(&item_id).copied().unwrap_or_default();
                if offset != expected_offset {
                    return Err(BackupError::phase(
                        Phase::Transfer,
                        format!(
                            "non-contiguous chunk for item={item_id}: offset={offset} expected={expected_offset}"
                        ),
                    ));
                }
                let mut data = vec![0u8; len as usize];
                wire::read_exact_idle(&mut self.stream, &mut data).await?;
                let got = wire::blake3_hex(&data);
                if got != blake3 {
                    self.integrity(
                        item_id,
                        BackupError::Integrity(format!(
                            "chunk item={item_id} offset={offset}: blake3 mismatch"
                        )),
                    )?;
                }
                if !self.item_hashers.contains_key(&item_id) {
                    let too_many = if let Some(session_hashers) = &self.session_hashers {
                        session_hashers
                            .try_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                                (count < MAX_IN_FLIGHT_ITEM_HASHERS).then_some(count + 1)
                            })
                            .is_err()
                    } else {
                        self.item_hashers.len() >= MAX_IN_FLIGHT_ITEM_HASHERS
                    };
                    if too_many {
                        return Err(BackupError::phase(
                            Phase::Transfer,
                            format!(
                                "too many in-flight items (limit {MAX_IN_FLIGHT_ITEM_HASHERS})"
                            ),
                        ));
                    }
                }
                self.item_hashers.entry(item_id).or_default().update(&data);
                *self.item_totals.entry(item_id).or_default() += data.len() as u64;
                if let Some(p) = &self.progress {
                    p.add_bytes(data.len() as u64);
                }
                Ok(ChunkEvent::Chunk {
                    item_id,
                    offset,
                    data,
                })
            }
            Some(DataFrame::ItemEnd {
                item_id,
                total,
                blake3,
            }) => {
                // Whole-item integrity: fold of every chunk received for this id.
                // An item with no chunks hashes the empty input, which is exactly
                // what the sender's whole-item digest is for a zero-byte item.
                let had_hasher = self.item_hashers.contains_key(&item_id);
                let hasher = self.item_hashers.remove(&item_id).unwrap_or_default();
                if had_hasher {
                    if let Some(session_hashers) = &self.session_hashers {
                        session_hashers.fetch_sub(1, Ordering::AcqRel);
                    }
                }
                let observed_total = self.item_totals.remove(&item_id).unwrap_or_default();
                // A best-effort restore hands the module what arrived — its
                // length and digest — so the module stores it as it is
                // instead of failing it again; the run's commitment stays
                // the source's, so the mismatch is not reported again at
                // `Done`.
                let mut delivered_total = total;
                if observed_total != total {
                    self.integrity(
                        item_id,
                        BackupError::phase(
                            Phase::Verify,
                            format!(
                                "item={item_id}: ItemEnd.total={total} but \
                                 delivered={observed_total}"
                            ),
                        ),
                    )?;
                    delivered_total = observed_total;
                }
                let computed = hasher.finalize().to_hex().to_string();
                let mut delivered_digest = blake3.clone();
                if computed != blake3 {
                    self.integrity(
                        item_id,
                        BackupError::Integrity(format!(
                            "item={item_id}: whole-item blake3 mismatch (declared {blake3}, \
                             computed {computed})"
                        )),
                    )?;
                    delivered_digest = computed;
                }
                if self.skipped_items.contains_key(&item_id)
                    || self.completed_items.insert(item_id, blake3).is_some()
                {
                    return Err(BackupError::phase(
                        Phase::Verify,
                        format!("item={item_id}: duplicate ItemEnd"),
                    ));
                }
                if let Some(p) = &self.progress {
                    p.item_done();
                }
                Ok(ChunkEvent::ItemEnd {
                    item_id,
                    total: delivered_total,
                    blake3: delivered_digest,
                })
            }
        }
    }
}

/// A set of item-pinned data carriers.  An item is always assigned to exactly
/// one carrier (`item_id % carriers`), so chunks within an item cannot reorder.
/// This deliberately does not stripe a single item across streams.
pub struct MultiStreamChunkSink {
    streams: Vec<StreamChunkSink<Box<dyn DuplexStream>>>,
}

impl MultiStreamChunkSink {
    pub fn new_counted(streams: Vec<Box<dyn DuplexStream>>, progress: Progress) -> Result<Self> {
        if streams.is_empty() {
            return Err(BackupError::phase(
                Phase::Connect,
                "no data carriers negotiated",
            ));
        }
        Ok(Self {
            streams: streams
                .into_iter()
                .map(|stream| StreamChunkSink::new_counted(stream, progress.clone()))
                .collect(),
        })
    }

    fn carrier(&self, item_id: u32) -> usize {
        (item_id as usize) % self.streams.len()
    }

    /// Best-effort abort delivered to every carrier after a source failure.
    pub async fn abort(&mut self, reason: &str) {
        for stream in &mut self.streams {
            let _ = wire::send_frame(
                &mut stream.stream,
                &DataFrame::Abort {
                    reason: reason.to_string(),
                },
            )
            .await;
        }
    }
}

#[async_trait]
impl ChunkSink for MultiStreamChunkSink {
    async fn send_chunk(&mut self, item_id: u32, offset: u64, data: &[u8]) -> Result<()> {
        let carrier = self.carrier(item_id);
        self.streams[carrier]
            .send_chunk(item_id, offset, data)
            .await
    }

    async fn finish_item(&mut self, item_id: u32, total: u64, blake3: &str) -> Result<()> {
        let carrier = self.carrier(item_id);
        self.streams[carrier]
            .finish_item(item_id, total, blake3)
            .await
    }

    async fn skip_item(&mut self, item_id: u32, reason: &str) -> Result<()> {
        let carrier = self.carrier(item_id);
        self.streams[carrier].skip_item(item_id, reason).await
    }

    async fn finish(&mut self) -> Result<()> {
        for stream in &mut self.streams {
            stream.finish().await?;
        }
        Ok(())
    }
}

/// Plan-ordered view over item-pinned carriers.
///
/// A module has always consumed one contiguous, plan-ordered event stream.  Do
/// not turn the carriers into an mpsc merge: that lets item N+1 reach a module
/// while it still owns the sink for item N.  Instead, pull only the stream that
/// owns the next planned item.  The other streams remain flow-controlled by the
/// transport until their turn, so this also preserves consumer-paced backpressure.
pub struct MultiStreamChunkSource {
    streams: Vec<StreamChunkSource<Box<dyn DuplexStream>>>,
    expected_item_ids: Vec<u32>,
    item_cursor: usize,
    end_cursor: usize,
    completed_items: BTreeMap<u32, String>,
    skipped_items: BTreeMap<u32, String>,
}

impl MultiStreamChunkSource {
    pub fn new_ordered(
        streams: Vec<Box<dyn DuplexStream>>,
        expected_item_ids: Vec<u32>,
        progress: Progress,
    ) -> Result<Self> {
        if streams.is_empty() {
            return Err(BackupError::phase(
                Phase::Connect,
                "no data carriers negotiated",
            ));
        }
        let session_hashers = Arc::new(AtomicUsize::new(0));
        Ok(Self {
            streams: streams
                .into_iter()
                .map(|stream| {
                    StreamChunkSource::new_counted(stream, progress.clone())
                        .with_session_hasher_limit(session_hashers.clone())
                })
                .collect(),
            expected_item_ids,
            item_cursor: 0,
            end_cursor: 0,
            completed_items: BTreeMap::new(),
            skipped_items: BTreeMap::new(),
        })
    }

    /// Accept skipped items on every carrier: only for a hot backup's plan,
    /// or a best-effort restore.
    pub fn allowing_skips(mut self, allow: bool) -> Self {
        self.streams = self
            .streams
            .into_iter()
            .map(|stream| stream.allowing_skips(allow))
            .collect();
        self
    }

    /// A best-effort restore on every carrier
    /// ([`StreamChunkSource::tolerating`]).
    pub fn tolerating(mut self, failures: Option<crate::best_effort::Failures>) -> Self {
        self.streams = self
            .streams
            .into_iter()
            .map(|stream| stream.tolerating(failures.clone()))
            .collect();
        self
    }

    /// Items the source skipped, with its reasons.
    pub fn skipped_items(&self) -> BTreeMap<u32, String> {
        self.skipped_items.clone()
    }

    /// Bytes received for skipped items and discarded, on every carrier.
    pub fn discarded_bytes(&self) -> u64 {
        self.streams
            .iter()
            .map(StreamChunkSource::discarded_bytes)
            .fold(0, u64::saturating_add)
    }

    pub fn completed_item_ids(&self) -> BTreeSet<u32> {
        self.completed_items.keys().copied().collect()
    }

    /// Verified source digest for every completed item.
    pub fn completed_item_digests(&self) -> BTreeMap<u32, String> {
        self.completed_items.clone()
    }

    pub fn completion_digest(&self) -> String {
        completion_digest(&self.completed_items)
    }
}

#[async_trait]
impl ChunkSource for MultiStreamChunkSource {
    async fn next(&mut self) -> Result<ChunkEvent> {
        if let Some(&expected_item_id) = self.expected_item_ids.get(self.item_cursor) {
            let carrier = expected_item_id as usize % self.streams.len();
            let event = self.streams[carrier].next().await?;
            match event {
                ChunkEvent::End => Err(BackupError::phase(
                    Phase::Transfer,
                    format!(
                        "carrier={carrier} ended before planned item={expected_item_id} completed"
                    ),
                )),
                ChunkEvent::Chunk {
                    item_id,
                    offset,
                    data,
                } => {
                    if item_id != expected_item_id {
                        return Err(BackupError::phase(
                            Phase::Transfer,
                            format!(
                                "item={item_id} arrived on carrier={carrier}; expected item={expected_item_id}"
                            ),
                        ));
                    }
                    Ok(ChunkEvent::Chunk {
                        item_id,
                        offset,
                        data,
                    })
                }
                ChunkEvent::ItemEnd {
                    item_id,
                    total,
                    blake3,
                } => {
                    if item_id != expected_item_id {
                        return Err(BackupError::phase(
                            Phase::Transfer,
                            format!(
                                "ItemEnd item={item_id} arrived on carrier={carrier}; expected item={expected_item_id}"
                            ),
                        ));
                    }
                    // The source's digest, not what a best-effort carrier
                    // delivered: the run's commitment is the source's.
                    let declared = self.streams[carrier]
                        .completed_items
                        .get(&item_id)
                        .cloned()
                        .unwrap_or_else(|| blake3.clone());
                    if self.completed_items.insert(item_id, declared).is_some() {
                        return Err(BackupError::phase(
                            Phase::Verify,
                            format!("item={item_id}: duplicate ItemEnd across carriers"),
                        ));
                    }
                    self.item_cursor += 1;
                    Ok(ChunkEvent::ItemEnd {
                        item_id,
                        total,
                        blake3,
                    })
                }
                ChunkEvent::ItemSkipped { item_id, reason } => {
                    if item_id != expected_item_id {
                        return Err(BackupError::phase(
                            Phase::Transfer,
                            format!(
                                "ItemSkipped item={item_id} arrived on carrier={carrier}; expected item={expected_item_id}"
                            ),
                        ));
                    }
                    self.skipped_items.insert(item_id, reason.clone());
                    self.item_cursor += 1;
                    Ok(ChunkEvent::ItemSkipped { item_id, reason })
                }
            }
        } else {
            while self.end_cursor < self.streams.len() {
                let carrier = self.end_cursor;
                match self.streams[carrier].next().await? {
                    ChunkEvent::End => self.end_cursor += 1,
                    ChunkEvent::Chunk { item_id, .. }
                    | ChunkEvent::ItemEnd { item_id, .. }
                    | ChunkEvent::ItemSkipped { item_id, .. } => {
                        return Err(BackupError::phase(
                            Phase::Transfer,
                            format!("carrier={carrier} emitted unexpected item={item_id} after plan end"),
                        ));
                    }
                }
            }
            Ok(ChunkEvent::End)
        }
    }
}

/// The events of one plan item, for a destination module that restores its
/// items one at a time and, in a best-effort restore
/// (`--dangerous-skip-verify`), goes on past an item it could not restore.
///
/// It passes the events through and remembers two things: whether the item's
/// own end (`ItemEnd` or `ItemSkipped`) went by, and whether the channel
/// itself failed. A module that gives up on the item mid-way calls
/// [`ItemEvents::discard_rest`], so the next item starts at its first event.
pub struct ItemEvents<'a> {
    inner: &'a mut dyn ChunkSource,
    item_id: u32,
    ended: bool,
    channel_failed: bool,
}

impl<'a> ItemEvents<'a> {
    /// The events of `item_id`, read from `inner`.
    pub fn new(inner: &'a mut dyn ChunkSource, item_id: u32) -> Self {
        Self {
            inner,
            item_id,
            ended: false,
            channel_failed: false,
        }
    }

    /// The item's end went by.
    pub fn ended(&self) -> bool {
        self.ended
    }

    /// The channel failed while this item was read: nothing further can be
    /// restored.
    pub fn channel_failed(&self) -> bool {
        self.channel_failed
    }

    /// Read and drop what is left of the item, up to and including its end.
    /// `false` when the channel failed — before, or while reading — or ended
    /// without the item's end: nothing further can be restored, and the
    /// module fails with its own error.
    pub async fn discard_rest(&mut self) -> bool {
        if self.channel_failed {
            return false;
        }
        while !self.ended {
            match self.inner.next().await {
                Ok(
                    ChunkEvent::ItemEnd { item_id, .. } | ChunkEvent::ItemSkipped { item_id, .. },
                ) if item_id == self.item_id => {
                    self.ended = true;
                }
                Ok(ChunkEvent::Chunk { item_id, .. }) if item_id == self.item_id => {}
                Ok(other) => {
                    tracing::error!(
                        item = self.item_id,
                        ?other,
                        "the stream left item {} without its end",
                        self.item_id
                    );
                    self.channel_failed = true;
                    return false;
                }
                Err(error) => {
                    tracing::error!(
                        item = self.item_id,
                        %error,
                        "the channel failed while the rest of item {} was dropped",
                        self.item_id
                    );
                    self.channel_failed = true;
                    return false;
                }
            }
        }
        true
    }
}

#[async_trait]
impl ChunkSource for ItemEvents<'_> {
    async fn next(&mut self) -> Result<ChunkEvent> {
        let event = self.inner.next().await;
        match &event {
            Ok(ChunkEvent::ItemEnd { item_id, .. } | ChunkEvent::ItemSkipped { item_id, .. })
                if *item_id == self.item_id =>
            {
                self.ended = true;
            }
            Ok(_) => {}
            Err(_) => self.channel_failed = true,
        }
        event
    }
}

// --- Plan-exchange handshake (carried on the control substream) -------------

/// Borrowing twin of [`ControlFrame::Plan`] for the sending side. It encodes to
/// exactly the same JSON (a test pins it), without cloning a plan that reaches
/// ~100 MB for an S3 bucket at the item ceiling.
#[derive(serde::Serialize)]
enum OutgoingPlan<'a> {
    Plan {
        plan: &'a crate::plan::BackupPlan,
        carriers: u32,
        separate_data_streams: bool,
        peer_progress: bool,
        decision_progress: bool,
        best_effort_restore: bool,
    },
}

/// Source → Destination: send the plan.
pub async fn send_plan<S: DuplexStream>(
    ctrl: &mut S,
    plan: &crate::plan::BackupPlan,
    carriers: usize,
) -> Result<()> {
    let frame = OutgoingPlan::Plan {
        plan,
        carriers: carriers.clamp(1, u32::MAX as usize) as u32,
        separate_data_streams: true,
        peer_progress: true,
        decision_progress: true,
        best_effort_restore: true,
    };
    let body = wire::encode_frame(&frame, Phase::Connect)?;
    if body.len() > wire::PLAN_FRAME_LIMIT {
        return Err(plan_too_large(body.len(), plan.items.len()));
    }
    wire::send_encoded(ctrl, &body, Phase::Connect).await
}

/// The refusal for a plan under the item ceiling whose encoding still outgrows
/// the plan frame — long names or large metadata. It says what to do, not only
/// the two numbers.
fn plan_too_large(encoded: usize, items: usize) -> BackupError {
    BackupError::phase(
        Phase::Connect,
        format!(
            "the plan encodes to {} bytes for {items} item(s); limit is {} bytes (the plan \
             travels as one frame). Back up a narrower scope: one database, a key prefix, \
             a sub-directory",
            encoded,
            wire::PLAN_FRAME_LIMIT
        ),
    )
}

/// Destination: receive the plan.
///
/// A plan whose `format_version` this build does not understand is rejected here
/// (the plan is self-contained, so a version we cannot interpret must never be
/// half-applied).
pub async fn recv_plan<S: DuplexStream>(ctrl: &mut S) -> Result<ReceivedPlan> {
    received_plan(
        wire::recv_frame_bounded::<_, ControlFrame>(ctrl, wire::PLAN_FRAME_LIMIT, Phase::Connect)
            .await?,
    )
}

/// Destination: receive the plan, accepting the progress lines a source of a
/// segmented run sends before it.
///
/// Such a source takes the plan stream as soon as it is opened and only then
/// audits and analyzes the segment, which can take far longer than a plan
/// exchange may stall; meanwhile it sends `PeerProgress` lines, each of which
/// is handed to `on_progress` and restarts the `idle` budget. A source that
/// goes silent for `idle` fails the wait. A source that sends its plan first —
/// a single plan, or a build that predates segmented runs — is received
/// exactly as [`recv_plan`] receives it.
pub async fn recv_segment_plan<S: DuplexStream>(
    ctrl: &mut S,
    idle: std::time::Duration,
    on_progress: &mut (dyn FnMut(&str) + Send),
) -> Result<ReceivedPlan> {
    loop {
        let frame = tokio::time::timeout(
            idle,
            wire::recv_frame_bounded::<_, ControlFrame>(
                ctrl,
                wire::PLAN_FRAME_LIMIT,
                Phase::Connect,
            ),
        )
        .await
        .map_err(|_| {
            BackupError::phase(
                Phase::Connect,
                "plan exchange timed out waiting for source plan",
            )
        })??;
        match frame {
            Some(ControlFrame::PeerProgress { line, .. }) => on_progress(&line),
            other => return received_plan(other),
        }
    }
}

/// Source: tell a destination waiting for a plan why none will come.
pub async fn abort_plan<S: DuplexStream>(ctrl: &mut S, reason: &str) -> Result<()> {
    use tokio::io::AsyncWriteExt;
    wire::send_frame(
        ctrl,
        &ControlFrame::Abort {
            reason: reason.to_string(),
        },
    )
    .await?;
    ctrl.shutdown()
        .await
        .map_err(|error| BackupError::phase_src(Phase::Connect, "close the plan stream", error))
}

fn received_plan(frame: Option<ControlFrame>) -> Result<ReceivedPlan> {
    match frame {
        Some(ControlFrame::Plan {
            plan: p,
            carriers,
            separate_data_streams,
            peer_progress,
            decision_progress,
            best_effort_restore,
        }) => {
            validate_plan_format(&p)?;
            validate_plan_bounds(&p)?;
            Ok(ReceivedPlan {
                plan: *p,
                carriers: carriers.max(1),
                separate_data_streams,
                peer_progress,
                decision_progress,
                best_effort_restore,
            })
        }
        // The source failed before its plan: its own error, not a refusal —
        // nothing here was rejected, and it is no transport fault either.
        Some(ControlFrame::Abort { reason }) => Err(BackupError::phase(
            Phase::Analyze,
            format!("the source stopped before sending its plan: {reason}"),
        )),
        None => Err(BackupError::phase(
            Phase::Connect,
            "expected Plan frame, got None: the source closed the plan stream without a plan or a \
             reason — it stopped, or its connection was lost; the source's own log says why",
        )),
        other => Err(BackupError::phase(
            Phase::Connect,
            format!("expected Plan frame, got {other:?}"),
        )),
    }
}

/// The plan's `format_version` must be one this build understands, and match
/// what the plan is: [`crate::plan::PLAN_FORMAT_VERSION`] for a single plan,
/// [`crate::plan::SEGMENTED_PLAN_FORMAT_VERSION`] for a segment of a run laid
/// out up front, [`crate::plan::PROGRESSIVE_PLAN_FORMAT_VERSION`] for a segment
/// of a progressive run; a segment's position must make sense on its own.
pub fn validate_plan_format(plan: &crate::plan::BackupPlan) -> Result<()> {
    use crate::plan::{
        MAX_RUN_ID_BYTES, MAX_RUN_SEGMENTS, PLAN_FORMAT_VERSION, PROGRESSIVE_PLAN_FORMAT_VERSION,
        SEGMENTED_PLAN_FORMAT_VERSION,
    };
    let run_id_ok = |segment: &crate::plan::PlanSegment| {
        !segment.run_id.is_empty() && segment.run_id.len() <= MAX_RUN_ID_BYTES
    };
    match (&plan.segment, plan.format_version) {
        (None, PLAN_FORMAT_VERSION) => Ok(()),
        (Some(segment), PROGRESSIVE_PLAN_FORMAT_VERSION) => {
            // Before the last segment nothing is known of the run's size; the
            // last carries its count (at least two: a run of one segment is a
            // single plan) and totals.
            let shape_ok = if segment.last {
                segment.index >= 1 && segment.index.checked_add(1) == Some(segment.count)
            } else {
                segment.count == 0 && segment.run_items == 0 && segment.run_bytes == 0
            };
            if !shape_ok || segment.index >= MAX_RUN_SEGMENTS || !run_id_ok(segment) {
                return Err(BackupError::PlanRejected(format!(
                    "invalid progressive plan segment {} (last: {}, count {}) of run {:?} (at \
                     most {MAX_RUN_SEGMENTS} segments, a run id of 1..={MAX_RUN_ID_BYTES} bytes)",
                    segment.position(),
                    segment.last,
                    segment.count,
                    crate::plan::printable(&segment.run_id)
                )));
            }
            Ok(())
        }
        (Some(segment), SEGMENTED_PLAN_FORMAT_VERSION) => {
            if segment.count < 2
                || segment.count > MAX_RUN_SEGMENTS
                || segment.index >= segment.count
                || segment.last
                || !run_id_ok(segment)
            {
                return Err(BackupError::PlanRejected(format!(
                    "invalid plan segment {}/{} of run {:?} (at most {MAX_RUN_SEGMENTS} segments, \
                     a run id of 1..={MAX_RUN_ID_BYTES} bytes)",
                    u64::from(segment.index) + 1,
                    segment.count,
                    crate::plan::printable(&segment.run_id)
                )));
            }
            Ok(())
        }
        (Some(_), version) | (None, version) => Err(BackupError::PlanRejected(format!(
            "unsupported plan format_version {version} for a {} plan (this build understands \
             {PLAN_FORMAT_VERSION} for a single plan, and {SEGMENTED_PLAN_FORMAT_VERSION} or \
             {PROGRESSIVE_PLAN_FORMAT_VERSION} for a segment of a segmented run)",
            if plan.segment.is_some() {
                "segmented"
            } else {
                "single"
            }
        ))),
    }
}

/// What the destination learns from the source's `Plan` frame.
#[derive(Debug)]
pub struct ReceivedPlan {
    pub plan: crate::plan::BackupPlan,
    /// Carriers the source requested (at least one).
    pub carriers: u32,
    /// The source keeps payload off the control stream.
    pub separate_data_streams: bool,
    /// The source renders `PeerProgress` frames.
    pub peer_progress: bool,
    /// The source takes `PeerProgress` frames before the `PlanAck` too, so
    /// the destination may keep the stream alive while its operator decides.
    pub decision_progress: bool,
    /// The source takes a best-effort restore (`--dangerous-skip-verify`):
    /// a peer of 1.9.0 or later.
    pub best_effort_restore: bool,
}

/// What the source learns from an accepting `PlanAck`.
#[derive(Debug, Clone, Copy)]
pub struct AcceptedPlan {
    pub carriers: u32,
    pub separate_data_streams: bool,
    /// The destination will send `PeerProgress` frames.
    pub peer_progress: bool,
    /// The destination restores best effort (`--dangerous-skip-verify`):
    /// nothing will be read back, and the source may give up an item it
    /// cannot read.
    pub best_effort: bool,
}

/// Validate allocations induced by an otherwise syntactically valid plan.
pub fn validate_plan_bounds(plan: &crate::plan::BackupPlan) -> Result<()> {
    if plan.items.len() > MAX_PLAN_ITEMS {
        return Err(BackupError::phase(
            Phase::Connect,
            format!(
                "plan has {} items; limit is {MAX_PLAN_ITEMS}",
                plan.items.len()
            ),
        ));
    }
    for item in &plan.items {
        if item.name.len() > MAX_PLAN_ITEM_NAME_BYTES || item.kind.len() > MAX_PLAN_ITEM_NAME_BYTES
        {
            return Err(BackupError::phase(
                Phase::Connect,
                format!(
                    "plan item {} name/kind exceeds {MAX_PLAN_ITEM_NAME_BYTES} bytes",
                    item.id
                ),
            ));
        }
        let meta_size = serde_json::to_vec(&item.meta)
            .map_err(|error| {
                BackupError::phase_src(Phase::Connect, "plan item meta serialize", error)
            })?
            .len();
        if meta_size > MAX_PLAN_ITEM_META_BYTES {
            return Err(BackupError::phase(
                Phase::Connect,
                format!(
                    "plan item {} meta exceeds {MAX_PLAN_ITEM_META_BYTES} bytes",
                    item.id
                ),
            ));
        }
    }
    Ok(())
}

/// Destination → Source: send the accept/reject decision.
pub async fn send_ack<S: DuplexStream>(
    ctrl: &mut S,
    accepted: bool,
    reason: &str,
    carriers: usize,
    separate_data_streams: bool,
    peer_progress: bool,
    best_effort: bool,
) -> Result<()> {
    wire::send_frame(
        ctrl,
        &ControlFrame::PlanAck {
            accepted,
            reason: reason.to_string(),
            carriers: carriers.clamp(1, u32::MAX as usize) as u32,
            separate_data_streams,
            peer_progress,
            best_effort,
        },
    )
    .await
}

/// Source: await the destination's decision.
pub async fn recv_ack<S: DuplexStream>(ctrl: &mut S) -> Result<AcceptedPlan> {
    accepted_plan(wire::recv_frame::<_, ControlFrame>(ctrl).await?)
}

/// Source: await the destination's decision, taking the progress lines a
/// destination sends while its operator decides at a prompt.
///
/// Each line is handed to `on_progress` and restarts the `idle` budget, so a
/// destination waits on its operator for as long as it takes while it stays
/// alive; one that goes silent for `idle` — a destination before 1.3.2 at its
/// prompt, a dead one — fails the wait.
pub async fn recv_ack_waiting<S: DuplexStream>(
    ctrl: &mut S,
    idle: std::time::Duration,
    on_progress: &mut (dyn FnMut(&str) + Send),
) -> Result<AcceptedPlan> {
    loop {
        let frame = tokio::time::timeout(idle, wire::recv_frame::<_, ControlFrame>(ctrl))
            .await
            .map_err(|_| {
                BackupError::phase(
                    Phase::Connect,
                    format!(
                        "plan exchange timed out waiting for destination PlanAck: the \
                         destination sent nothing for {} s (RUST_BACKUP_PLAN_TIMEOUT). A \
                         destination before 1.3.2 waiting for its operator at a prompt sends \
                         nothing: answer it in time, or start it with --yes and, for an \
                         overwrite, --confirm-overwrite",
                        idle.as_secs()
                    ),
                )
            })??;
        match frame {
            Some(ControlFrame::PeerProgress { line, .. }) => on_progress(&line),
            other => return accepted_plan(other),
        }
    }
}

fn accepted_plan(frame: Option<ControlFrame>) -> Result<AcceptedPlan> {
    match frame {
        Some(ControlFrame::PlanAck {
            accepted: true,
            carriers,
            separate_data_streams,
            peer_progress,
            best_effort,
            ..
        }) => Ok(AcceptedPlan {
            carriers: carriers.max(1),
            // Only meaningful with the control stream free of payload.
            peer_progress: peer_progress && separate_data_streams,
            separate_data_streams,
            best_effort,
        }),
        Some(ControlFrame::PlanAck { reason, .. }) => Err(BackupError::PlanRejected(reason)),
        other => Err(BackupError::phase(
            Phase::Connect,
            format!("expected PlanAck, got {other:?}"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::{BackupMode, BackupPlan, IntegritySpec, PlanItem, PLAN_FORMAT_VERSION};

    /// A skip is taken only where the run allows it, drops whatever arrived
    /// of the item — counted as discarded — and closes the item for good.
    #[tokio::test]
    async fn a_skipped_item_is_discarded_and_only_where_allowed() {
        for allow in [false, true] {
            let (tx, rx) = tokio::io::duplex(1 << 16);
            let mut sink = StreamChunkSink::new(tx);
            sink.send_chunk(1, 0, b"part").await.unwrap();
            sink.skip_item(1, "item 1 changed").await.unwrap();
            sink.send_chunk(2, 0, b"whole").await.unwrap();
            sink.finish_item(2, 5, &wire::blake3_hex(b"whole"))
                .await
                .unwrap();
            sink.skip_item(2, "late").await.unwrap();
            let mut source = StreamChunkSource::new(rx).allowing_skips(allow);
            assert!(matches!(
                source.next().await.unwrap(),
                ChunkEvent::Chunk { item_id: 1, .. }
            ));
            let skipped = source.next().await;
            if !allow {
                let error = skipped.expect_err("a cold run refuses a skip");
                assert!(error.to_string().contains("not a hot backup"), "{error}");
                continue;
            }
            assert!(matches!(
                skipped.unwrap(),
                ChunkEvent::ItemSkipped { item_id: 1, ref reason } if reason == "item 1 changed"
            ));
            assert_eq!(source.discarded_bytes(), 4);
            assert!(source.completed_item_ids().is_empty());
            source.next().await.unwrap();
            assert!(matches!(
                source.next().await.unwrap(),
                ChunkEvent::ItemEnd { item_id: 2, .. }
            ));
            let late = source
                .next()
                .await
                .expect_err("a finished item stays finished");
            assert!(late.to_string().contains("already finished"), "{late}");
            assert_eq!(
                source.skipped_items(),
                BTreeMap::from([(1, "item 1 changed".to_string())])
            );
        }
    }

    /// A peer's reason is cut to a bounded, printable line.
    #[test]
    fn a_skip_reason_is_bounded() {
        let long = "é".repeat(MAX_SKIP_REASON_BYTES);
        let cut = bounded_reason(&long);
        assert!(cut.len() <= MAX_SKIP_REASON_BYTES + "…".len());
        assert!(cut.ends_with('…'));
        assert_eq!(bounded_reason("short"), "short");
    }

    fn plan() -> BackupPlan {
        BackupPlan {
            format_version: PLAN_FORMAT_VERSION,
            module: "s3".to_string(),
            mode: BackupMode::Copy1to1,
            created_at: "2026-10-21T00:00:00Z".to_string(),
            source_summary: "bucket \"b\" — ünïcode".to_string(),
            items: vec![PlanItem {
                id: 3,
                ordinal: 3,
                kind: "object".to_string(),
                name: "a/b+c%20d".to_string(),
                estimated_bytes: 42,
                meta: serde_json::json!({"nested": [1, null, {"k": "v"}]}),
            }],
            estimated_bytes: 42,
            integrity: IntegritySpec::default(),
            payload: serde_json::json!({"objects": [{"key": "a/b+c%20d", "size": 42}]}),
            segment: None,
        }
    }

    fn segmented(format_version: u16, segment: crate::plan::PlanSegment) -> BackupPlan {
        BackupPlan {
            format_version,
            segment: Some(segment),
            ..plan()
        }
    }

    fn progressive(index: u32, count: u32, last: bool) -> crate::plan::PlanSegment {
        crate::plan::PlanSegment {
            run_id: "run".into(),
            index,
            count,
            run_items: if last { 9 } else { 0 },
            run_bytes: if last { 99 } else { 0 },
            last,
        }
    }

    /// A progressive segment knows nothing of the run's size until its last,
    /// which closes it with a count that matches its own position.
    #[test]
    fn a_progressive_segment_must_be_well_formed() {
        use crate::plan::{PROGRESSIVE_PLAN_FORMAT_VERSION, SEGMENTED_PLAN_FORMAT_VERSION};
        let ok =
            |segment| validate_plan_format(&segmented(PROGRESSIVE_PLAN_FORMAT_VERSION, segment));
        ok(progressive(0, 0, false)).expect("first");
        ok(progressive(7, 0, false)).expect("middle");
        ok(progressive(3, 4, true)).expect("last");
        // A count before the last segment, a last segment whose count is not
        // its position, a run of one segment, totals before the last.
        assert!(ok(progressive(1, 4, false)).is_err());
        assert!(ok(progressive(3, 5, true)).is_err());
        assert!(ok(progressive(0, 1, true)).is_err());
        let mut early_totals = progressive(1, 0, false);
        early_totals.run_items = 5;
        assert!(ok(early_totals).is_err());
        assert!(ok(progressive(crate::plan::MAX_RUN_SEGMENTS, 0, false)).is_err());
        // Each shape travels in its own format only.
        assert!(validate_plan_format(&segmented(
            SEGMENTED_PLAN_FORMAT_VERSION,
            progressive(0, 0, false)
        ))
        .is_err());
        let mut laid_out = progressive(0, 3, false);
        laid_out.run_items = 9;
        assert!(
            validate_plan_format(&segmented(SEGMENTED_PLAN_FORMAT_VERSION, laid_out.clone()))
                .is_ok()
        );
        assert!(
            validate_plan_format(&segmented(PROGRESSIVE_PLAN_FORMAT_VERSION, laid_out)).is_err()
        );
        // An unset `last` is not on the wire: a laid-out segment serializes as
        // it did before progressive runs.
        let wire = serde_json::to_string(&progressive(0, 0, false)).unwrap();
        assert!(!wire.contains("last"), "{wire}");
    }

    /// Which segment may follow which.
    #[test]
    fn progressive_segments_follow_each_other() {
        let (first, second, last) = (
            progressive(0, 0, false),
            progressive(1, 0, false),
            progressive(2, 3, true),
        );
        assert!(first.is_followed_by(&second));
        assert!(second.is_followed_by(&last));
        assert!(!first.is_followed_by(&last), "a segment skipped");
        assert!(
            !last.is_followed_by(&progressive(3, 0, false)),
            "past the last"
        );
        let mut other_run = second.clone();
        other_run.run_id = "other".into();
        assert!(!first.is_followed_by(&other_run));
        let mut laid_out = second.clone();
        laid_out.count = 3;
        assert!(!first.is_followed_by(&laid_out), "a shape switched mid-run");
        assert!(last.is_last() && !second.is_last());
        assert_eq!(second.position(), "2/?");
        assert_eq!(last.position(), "3/3");
        assert_eq!(first.next_position(), "2/?");
    }

    /// Every peer, old or new, decodes the plan as a `ControlFrame`: the
    /// borrowing twin must produce exactly its bytes.
    #[test]
    fn the_outgoing_plan_frame_encodes_exactly_like_control_frame_plan() {
        let plan = plan();
        let borrowed = wire::encode_frame(
            &OutgoingPlan::Plan {
                plan: &plan,
                carriers: 4,
                separate_data_streams: true,
                peer_progress: true,
                decision_progress: true,
                best_effort_restore: true,
            },
            Phase::Connect,
        )
        .unwrap();
        let owned = wire::encode_frame(
            &ControlFrame::Plan {
                plan: Box::new(plan),
                carriers: 4,
                separate_data_streams: true,
                peer_progress: true,
                decision_progress: true,
                best_effort_restore: true,
            },
            Phase::Connect,
        )
        .unwrap();
        assert_eq!(borrowed, owned);
    }

    #[test]
    fn an_oversized_plan_frame_names_the_sizes_and_the_way_out() {
        let text = plan_too_large(wire::PLAN_FRAME_LIMIT + 1, 150_000).to_string();
        assert!(text.contains("[Connect]"), "{text}");
        assert!(text.contains("150000 item(s)"), "{text}");
        assert!(text.contains("limit is"), "{text}");
        assert!(text.contains("narrower scope"), "{text}");
    }
}
