//! In-stream object headers for listing-only plans (`listing_only`).
//!
//! A listing-only plan is built from `ListObjectsV2` alone, which says nothing
//! about an object's user metadata or entity headers. The source learns them
//! from the `GetObject` that reads the object and sends them first, as the
//! opening bytes of the item's own stream:
//!
//! ```text
//! b"RBS3HDR1" | u32 big-endian JSON length | JSON (S3Object) | object bytes
//! ```
//!
//! The header is part of the item, so the transport's per-item BLAKE3 covers
//! it exactly as it covers the object bytes. [`ItemSource`] strips it on the
//! destination: the restore code downstream sees the object's bytes alone, at
//! offsets from zero, with a digest of those bytes — after the adapter itself
//! has checked the item's full digest, header included. The read-back emits the
//! same header bytes again ahead of the restored object, so its digest matches
//! the evidence byte for byte.

use async_trait::async_trait;

use rb_core::channel::{ChunkEvent, ChunkSource};
use rb_core::error::{BackupError, Phase, Result};
use rb_core::plan::PlanItem;

use crate::{unsupported_object_features, S3Object};

/// Opens every in-stream header.
pub(crate) const MAGIC: &[u8; 8] = b"RBS3HDR1";
/// Magic plus the JSON length.
const PREAMBLE: usize = MAGIC.len() + 4;
/// The largest header JSON either side accepts. S3 caps user metadata at
/// 2 KiB and an object key at 1 KiB, so a real description is a few KiB at
/// most; the bound keeps a hostile peer from making the destination buffer
/// an arbitrary amount before the object bytes start.
pub(crate) const MAX_HEADER_JSON: usize = 64 * 1024;

/// The most header bytes one plan's items may carry together. The destination
/// keeps every header of a plan until its read-back, so the bound is the one a
/// plan already has: a listing-only plan costs no more memory than the full
/// catalog of an ordinary plan, which has to fit one plan frame. Real headers
/// are a few hundred bytes; a segment of 50 000 objects stays far below.
pub(crate) const MAX_PLAN_HEADER_BYTES: usize = rb_core::wire::PLAN_FRAME_LIMIT;

/// `held` header bytes plus one more header of `len`, refused past
/// [`MAX_PLAN_HEADER_BYTES`].
pub(crate) fn within_budget(held: usize, len: usize) -> Result<usize> {
    let total = held.saturating_add(len);
    if total > MAX_PLAN_HEADER_BYTES {
        return Err(BackupError::phase(
            Phase::Apply,
            format!(
                "S3 in-stream headers of one plan exceed {MAX_PLAN_HEADER_BYTES} bytes, the bound \
                 of a plan's own catalog"
            ),
        ));
    }
    Ok(total)
}

/// The header bytes for `object`.
pub(crate) fn encode(object: &S3Object, phase: Phase) -> Result<Vec<u8>> {
    let json = serde_json::to_vec(object)
        .map_err(|error| BackupError::phase_src(phase, "serialize S3 object header", error))?;
    if json.len() > MAX_HEADER_JSON {
        return Err(BackupError::phase(
            phase,
            format!(
                "S3 object {:?}: its headers take {} bytes, more than the {MAX_HEADER_JSON} an \
                 in-stream header may carry",
                object.key,
                json.len()
            ),
        ));
    }
    let mut out = Vec::with_capacity(PREAMBLE + json.len());
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&(json.len() as u32).to_be_bytes());
    out.extend_from_slice(&json);
    Ok(out)
}

/// The JSON length a complete preamble announces, refused past the bound.
fn announced(preamble: &[u8], phase: Phase) -> Result<usize> {
    if &preamble[..MAGIC.len()] != MAGIC {
        return Err(BackupError::phase(
            phase,
            "S3 item does not open with an in-stream object header",
        ));
    }
    let len = u32::from_be_bytes([preamble[8], preamble[9], preamble[10], preamble[11]]) as usize;
    if len > MAX_HEADER_JSON {
        return Err(BackupError::phase(
            phase,
            format!("S3 in-stream header announces {len} bytes, more than {MAX_HEADER_JSON}"),
        ));
    }
    Ok(len)
}

/// The description a complete header carries.
pub(crate) fn decode(header: &[u8], phase: Phase) -> Result<S3Object> {
    if header.len() < PREAMBLE {
        return Err(BackupError::phase(
            phase,
            "S3 in-stream header is truncated",
        ));
    }
    let len = announced(&header[..PREAMBLE], phase)?;
    if header.len() != PREAMBLE + len {
        return Err(BackupError::phase(
            phase,
            "S3 in-stream header length does not match its preamble",
        ));
    }
    serde_json::from_slice(&header[PREAMBLE..])
        .map_err(|error| BackupError::phase_src(phase, "decode S3 in-stream header", error))
}

/// Collects a header from the first bytes of an item, across chunk boundaries.
#[derive(Default)]
pub(crate) struct HeaderReader {
    buf: Vec<u8>,
}

impl HeaderReader {
    /// Take bytes from the front of `data`. Once the header is complete,
    /// returns it and the bytes of `data` that follow it.
    pub(crate) fn push(&mut self, data: &[u8], phase: Phase) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        let mut rest = data;
        if self.buf.len() < PREAMBLE {
            let take = (PREAMBLE - self.buf.len()).min(rest.len());
            self.buf.extend_from_slice(&rest[..take]);
            rest = &rest[take..];
            if self.buf.len() < PREAMBLE {
                return Ok(None);
            }
        }
        let total = PREAMBLE + announced(&self.buf[..PREAMBLE], phase)?;
        let take = (total - self.buf.len()).min(rest.len());
        self.buf.extend_from_slice(&rest[..take]);
        rest = &rest[take..];
        if self.buf.len() < total {
            return Ok(None);
        }
        Ok(Some((std::mem::take(&mut self.buf), rest.to_vec())))
    }
}

/// The destination's checks of a description that arrived in the stream,
/// against the listing entry the plan carries for the same item. The
/// destination never trusts the source's own gate: the features this build
/// cannot reproduce are refused here as `validate` refuses them in a plan.
pub(crate) fn check_described(listed: &S3Object, described: &S3Object) -> Result<()> {
    let mut faults = Vec::new();
    if described.key != listed.key {
        faults.push(format!("describes {:?}", described.key));
    }
    if described.size != listed.size {
        faults.push(format!(
            "declares {} bytes, the plan {}",
            described.size, listed.size
        ));
    }
    // The source reads with `If-Match` on the listed ETag, so the two agree;
    // quotes aside, which providers do not all place alike.
    let unquoted = |etag: &Option<String>| etag.as_deref().map(|e| e.trim_matches('"').to_owned());
    if let (Some(listed_etag), Some(described_etag)) =
        (unquoted(&listed.etag), unquoted(&described.etag))
    {
        if listed_etag != described_etag {
            faults.push(format!(
                "carries ETag {described_etag}, the plan {listed_etag}"
            ));
        }
    }
    faults.extend(unsupported_object_features(described));
    if faults.is_empty() {
        Ok(())
    } else {
        Err(BackupError::phase(
            Phase::Apply,
            format!(
                "S3 object {:?}: its in-stream header {}",
                listed.key,
                faults.join("; ")
            ),
        ))
    }
}

/// What opened an item of a listing-only plan.
pub(crate) enum Opened {
    /// Its header: the raw bytes, kept for the read-back, and what they say.
    Headed {
        header: Vec<u8>,
        described: Box<S3Object>,
    },
    /// The source skipped it (hot backup) before its header was complete.
    Skipped,
}

/// One plan item's events, as the restore code reads them.
///
/// Without `strip` it passes every event through unchanged. With it, the item
/// opens with an in-stream header that [`ItemSource::open`] reads first; every
/// later chunk of the item is shifted down by the header's length, and its
/// `ItemEnd` is checked against the digest of the whole item (header included)
/// and handed on with the length and digest of the object bytes alone.
pub(crate) struct ItemSource<'a> {
    inner: &'a mut dyn ChunkSource,
    item_id: u32,
    strip: bool,
    header_len: u64,
    /// Object bytes handed on so far.
    body_bytes: u64,
    full: blake3::Hasher,
    body: blake3::Hasher,
    /// Object bytes that arrived in the same chunk as the end of the header,
    /// handed on before the next event.
    pending: Option<Vec<u8>>,
}

impl<'a> ItemSource<'a> {
    pub(crate) fn new(inner: &'a mut dyn ChunkSource, item: &PlanItem, strip: bool) -> Self {
        Self {
            inner,
            item_id: item.id,
            strip,
            header_len: 0,
            body_bytes: 0,
            full: blake3::Hasher::new(),
            body: blake3::Hasher::new(),
            pending: None,
        }
    }

    /// Read the item's header. Only for an item with `strip`.
    pub(crate) async fn open(&mut self) -> Result<Opened> {
        let phase = Phase::Apply;
        let mut reader = HeaderReader::default();
        let mut received = 0_u64;
        loop {
            match self.inner.next().await? {
                ChunkEvent::Chunk {
                    item_id,
                    offset,
                    data,
                } if item_id == self.item_id && offset == received => {
                    received += data.len() as u64;
                    self.full.update(&data);
                    if let Some((header, rest)) = reader.push(&data, phase)? {
                        let described = decode(&header, phase)?;
                        self.header_len = header.len() as u64;
                        if !rest.is_empty() {
                            self.pending = Some(rest);
                        }
                        return Ok(Opened::Headed {
                            header,
                            described: Box::new(described),
                        });
                    }
                }
                ChunkEvent::ItemSkipped { item_id, .. } if item_id == self.item_id => {
                    return Ok(Opened::Skipped)
                }
                ChunkEvent::Chunk {
                    item_id, offset, ..
                } => {
                    return Err(BackupError::phase(
                        phase,
                        format!(
                            "S3 item {} header: unexpected chunk of item {item_id} at {offset}",
                            self.item_id
                        ),
                    ))
                }
                ChunkEvent::ItemEnd { item_id, .. } => {
                    return Err(BackupError::phase(
                        phase,
                        format!(
                        "S3 item {item_id} ended before item {}'s in-stream header was complete",
                        self.item_id
                    ),
                    ))
                }
                ChunkEvent::ItemSkipped { item_id, .. } => {
                    return Err(BackupError::phase(
                        phase,
                        format!(
                            "S3 item stream skipped item {item_id} while item {}'s header was open",
                            self.item_id
                        ),
                    ))
                }
                ChunkEvent::End => {
                    return Err(BackupError::phase(
                        phase,
                        "stream ended inside an S3 in-stream header",
                    ))
                }
            }
        }
    }
}

#[async_trait]
impl ChunkSource for ItemSource<'_> {
    async fn next(&mut self) -> Result<ChunkEvent> {
        if !self.strip {
            return self.inner.next().await;
        }
        if let Some(data) = self.pending.take() {
            let offset = self.body_bytes;
            self.body.update(&data);
            self.body_bytes += data.len() as u64;
            return Ok(ChunkEvent::Chunk {
                item_id: self.item_id,
                offset,
                data,
            });
        }
        let event = self.inner.next().await?;
        match event {
            ChunkEvent::Chunk {
                item_id,
                offset,
                data,
            } if item_id == self.item_id => {
                if offset != self.header_len + self.body_bytes {
                    return Err(BackupError::phase(
                        Phase::Apply,
                        format!(
                            "non-contiguous S3 item stream: item {item_id} at {offset}, expected {}",
                            self.header_len + self.body_bytes
                        ),
                    ));
                }
                self.full.update(&data);
                self.body.update(&data);
                let offset = self.body_bytes;
                self.body_bytes += data.len() as u64;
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
            } if item_id == self.item_id => {
                let full = self.full.finalize().to_hex().to_string();
                if total != self.header_len + self.body_bytes || blake3 != full {
                    return Err(BackupError::Integrity(format!(
                        "S3 item {item_id}: {total} bytes and digest {blake3} declared, {} bytes \
                         and digest {full} received (header included)",
                        self.header_len + self.body_bytes
                    )));
                }
                Ok(ChunkEvent::ItemEnd {
                    item_id,
                    total: self.body_bytes,
                    blake3: self.body.finalize().to_hex().to_string(),
                })
            }
            other => Ok(other),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, VecDeque};

    struct Scripted(VecDeque<ChunkEvent>);

    #[async_trait]
    impl ChunkSource for Scripted {
        async fn next(&mut self) -> Result<ChunkEvent> {
            Ok(self.0.pop_front().unwrap_or(ChunkEvent::End))
        }
    }

    fn described() -> S3Object {
        S3Object {
            key: "in/a.txt".into(),
            size: 5,
            content_type: Some("text/plain".into()),
            metadata: BTreeMap::from([("origin".into(), "e2e".into())]),
            ..S3Object::default()
        }
    }

    fn item(id: u32, bytes: u64) -> PlanItem {
        PlanItem {
            id,
            ordinal: id,
            kind: "object".into(),
            name: "in/a.txt".into(),
            estimated_bytes: bytes,
            meta: serde_json::Value::Null,
        }
    }

    /// The item's events as the source sends them, cut into `piece`-byte
    /// chunks: header and body in one stream, one digest over both.
    fn item_events(id: u32, stream: &[u8], piece: usize) -> VecDeque<ChunkEvent> {
        let mut events = VecDeque::new();
        let mut offset = 0_u64;
        for data in stream.chunks(piece.max(1)) {
            events.push_back(ChunkEvent::Chunk {
                item_id: id,
                offset,
                data: data.to_vec(),
            });
            offset += data.len() as u64;
        }
        events.push_back(ChunkEvent::ItemEnd {
            item_id: id,
            total: offset,
            blake3: rb_core::wire::blake3_hex(stream),
        });
        events
    }

    #[test]
    fn a_header_round_trips_and_a_foreign_one_is_refused() {
        let header = encode(&described(), Phase::Transfer).expect("encode");
        let back = decode(&header, Phase::Apply).expect("decode");
        assert_eq!(back.key, "in/a.txt");
        assert_eq!(back.metadata["origin"], "e2e");
        let mut bad = header.clone();
        bad[0] = b'X';
        assert!(decode(&bad, Phase::Apply).is_err());
        assert!(decode(&header[..header.len() - 1], Phase::Apply).is_err());
    }

    #[test]
    fn a_plan_s_headers_are_bounded_together() {
        assert_eq!(within_budget(10, 5).unwrap(), 15);
        assert_eq!(
            within_budget(MAX_PLAN_HEADER_BYTES - 5, 5).unwrap(),
            MAX_PLAN_HEADER_BYTES
        );
        assert!(within_budget(MAX_PLAN_HEADER_BYTES - 5, 6).is_err());
        assert!(within_budget(usize::MAX, 1).is_err());
    }

    #[test]
    fn an_oversized_header_is_refused_on_both_sides() {
        let huge = S3Object {
            metadata: BTreeMap::from([("x".into(), "y".repeat(MAX_HEADER_JSON))]),
            ..described()
        };
        assert!(encode(&huge, Phase::Transfer).is_err());
        let mut preamble = MAGIC.to_vec();
        preamble.extend_from_slice(&((MAX_HEADER_JSON + 1) as u32).to_be_bytes());
        assert!(HeaderReader::default()
            .push(&preamble, Phase::Apply)
            .is_err());
    }

    /// Whatever the chunking, the restore code downstream sees the object's
    /// bytes from offset zero and an `ItemEnd` with their own length and
    /// digest, and the opener gets the header.
    #[tokio::test]
    async fn the_header_is_stripped_whatever_the_chunking() {
        let header = encode(&described(), Phase::Transfer).expect("encode");
        let body = b"hello".to_vec();
        let mut stream = header.clone();
        stream.extend_from_slice(&body);
        for piece in [1, 3, header.len() - 1, header.len(), header.len() + 2, 4096] {
            let mut inner = Scripted(item_events(7, &stream, piece));
            let mut src = ItemSource::new(&mut inner, &item(7, 5), true);
            let Opened::Headed {
                header: got,
                described: object,
            } = src.open().await.expect("open")
            else {
                panic!("skipped");
            };
            assert_eq!(got, header);
            assert_eq!(object.size, 5);
            let mut received = Vec::new();
            loop {
                match src.next().await.expect("event") {
                    ChunkEvent::Chunk { offset, data, .. } => {
                        assert_eq!(offset, received.len() as u64, "piece={piece}");
                        received.extend_from_slice(&data);
                    }
                    ChunkEvent::ItemEnd { total, blake3, .. } => {
                        assert_eq!(total, 5);
                        assert_eq!(blake3, rb_core::wire::blake3_hex(&body));
                        break;
                    }
                    _ => panic!("unexpected event"),
                }
            }
            assert_eq!(received, body, "piece={piece}");
        }
    }

    #[tokio::test]
    async fn a_digest_that_does_not_cover_the_header_is_refused() {
        let header = encode(&described(), Phase::Transfer).expect("encode");
        let mut stream = header;
        stream.extend_from_slice(b"hello");
        let mut events = item_events(7, &stream, 4096);
        if let Some(ChunkEvent::ItemEnd { blake3, .. }) = events.back_mut() {
            *blake3 = rb_core::wire::blake3_hex(b"hello");
        }
        let mut inner = Scripted(events);
        let mut src = ItemSource::new(&mut inner, &item(7, 5), true);
        assert!(matches!(src.open().await, Ok(Opened::Headed { .. })));
        assert!(matches!(src.next().await, Ok(ChunkEvent::Chunk { .. })));
        assert!(matches!(src.next().await, Err(BackupError::Integrity(_))));
    }

    #[tokio::test]
    async fn a_skip_before_the_header_completes_is_a_skip() {
        let mut inner = Scripted(VecDeque::from([
            ChunkEvent::Chunk {
                item_id: 7,
                offset: 0,
                data: MAGIC[..4].to_vec(),
            },
            ChunkEvent::ItemSkipped {
                item_id: 7,
                reason: "changed".into(),
            },
        ]));
        let mut src = ItemSource::new(&mut inner, &item(7, 5), true);
        assert!(matches!(src.open().await, Ok(Opened::Skipped)));
    }

    #[tokio::test]
    async fn without_strip_every_event_passes_through() {
        let mut inner = Scripted(item_events(3, b"abc", 2));
        let mut src = ItemSource::new(&mut inner, &item(3, 3), false);
        assert!(matches!(
            src.next().await,
            Ok(ChunkEvent::Chunk { offset: 0, .. })
        ));
        assert!(matches!(
            src.next().await,
            Ok(ChunkEvent::Chunk { offset: 2, .. })
        ));
        assert!(matches!(
            src.next().await,
            Ok(ChunkEvent::ItemEnd { total: 3, .. })
        ));
    }

    #[test]
    fn the_destination_refuses_a_header_that_contradicts_the_plan() {
        let listed = S3Object {
            key: "in/a.txt".into(),
            size: 5,
            ..S3Object::default()
        };
        check_described(&listed, &described()).expect("matches");
        let other_key = S3Object {
            key: "in/b.txt".into(),
            ..described()
        };
        assert!(check_described(&listed, &other_key).is_err());
        let pinned = S3Object {
            etag: Some("\"abc\"".into()),
            ..listed.clone()
        };
        let same = S3Object {
            etag: Some("abc".into()),
            ..described()
        };
        check_described(&pinned, &same).expect("quotes aside, the same ETag");
        let other = S3Object {
            etag: Some("\"def\"".into()),
            ..described()
        };
        assert!(check_described(&pinned, &other).is_err());
        let kms = S3Object {
            server_side_encryption: Some("aws:kms".into()),
            ..described()
        };
        let error = check_described(&listed, &kms).expect_err("kms");
        assert!(error.to_string().contains("aws:kms"), "{error}");
    }
}
