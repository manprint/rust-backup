//! Order-independent commitment over a binary `COPY` stream.
//!
//! The source streams every table in physical (heap) order: no `ORDER BY`, so
//! PostgreSQL never sorts and never spills a table to the source's `pgsql_tmp`.
//! Heap order is not a database contract, so the destination's read-back sees
//! the same rows in another order and the two byte streams differ. What must
//! agree is the *multiset* of rows, and that is what this module commits to.
//!
//! [`RowSetHasher`] parses the `COPY … (FORMAT binary)` framing incrementally —
//! header, then one tuple after another, then the `-1` trailer — and hashes
//! each tuple (field count, every field length, every field byte) with BLAKE3.
//! The per-tuple digests are folded by wrapping addition into two 128-bit
//! lanes, which is commutative, so the result is independent of row order and
//! still counts duplicates. The parser holds only a few header bytes: a tuple
//! carrying a 1 GiB `bytea` is hashed as it streams, never buffered whole
//! (I-NOTEMP).
//!
//! The destination folds the stream it received — byte-for-byte the source's,
//! the transport proved that with the per-item BLAKE3 — and later folds its
//! own read-back of the restored table. Equal commitments mean the table holds
//! exactly the rows the source sent.

use std::collections::{BTreeMap, HashMap};

use async_trait::async_trait;

use rb_core::channel::{completion_digest, ChunkSink};
use rb_core::error::{BackupError, Phase, Result};
use rb_core::progress::Progress;
use rb_core::verification::{RestoreEvidence, VerificationReport};

/// `PGCOPY\n\377\r\n\0`: the fixed signature opening every binary `COPY`.
const SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";
/// Signature, flags (int32) and header-extension length (int32).
const FIXED_HEADER: usize = SIGNATURE.len() + 4 + 4;
/// Domain separation for the per-row digest.
const ROW_DOMAIN: &[u8] = b"rust-backup/pg-rowset/v1\n";

/// The commitment of one item: rows, bytes and the order-independent digest.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct RowSet {
    pub(crate) rows: u64,
    pub(crate) bytes: u64,
    pub(crate) digest: [u128; 2],
    /// Of `bytes`, the stream's own framing: header, header extension and
    /// trailer — what a table read in several parts carries once per part.
    pub(crate) framing: u64,
}

impl RowSet {
    /// The commitment of a table read in several parts (block ranges that
    /// partition it), as one read of the whole table would have produced it:
    /// the per-row digests and the row counts add up, and the framing is
    /// counted once.
    pub(crate) fn merge(parts: &[RowSet]) -> RowSet {
        let Some(first) = parts.first() else {
            return RowSet::default();
        };
        let mut merged = RowSet {
            framing: first.framing,
            bytes: first.framing,
            ..RowSet::default()
        };
        for part in parts {
            merged.rows += part.rows;
            merged.bytes += part.bytes.saturating_sub(part.framing);
            merged.digest[0] = merged.digest[0].wrapping_add(part.digest[0]);
            merged.digest[1] = merged.digest[1].wrapping_add(part.digest[1]);
        }
        merged
    }

    /// Printable form for an error line.
    pub(crate) fn hex(&self) -> String {
        format!("{:032x}{:032x}", self.digest[0], self.digest[1])
    }
}

#[derive(Debug)]
enum State {
    /// Collecting the fixed header into `small`.
    Header,
    /// Skipping `n` bytes of header extension.
    HeaderExt(u64),
    /// Collecting the int16 field count of the next tuple (or the trailer).
    TupleStart,
    /// Collecting an int32 field length; `left` fields still to read after it.
    FieldLen { left: u16 },
    /// Hashing `remaining` bytes of field data.
    FieldData { remaining: u64, left: u16 },
    /// Trailer seen: nothing may follow.
    Done,
}

/// Streaming parser + multiset hash over one item's binary `COPY` bytes.
pub(crate) struct RowSetHasher {
    state: State,
    /// Header / count / length bytes split across chunk boundaries.
    small: Vec<u8>,
    row: blake3::Hasher,
    set: RowSet,
    /// The phase a malformed stream is reported under: `Apply` for what
    /// arrived, `Verify` for the read-back.
    phase: Phase,
}

impl Default for RowSetHasher {
    fn default() -> Self {
        Self::new(Phase::Apply)
    }
}

impl RowSetHasher {
    pub(crate) fn new(phase: Phase) -> Self {
        Self {
            state: State::Header,
            small: Vec::with_capacity(FIXED_HEADER),
            row: blake3::Hasher::new(),
            set: RowSet::default(),
            phase,
        }
    }

    fn malformed(&self, what: &str) -> BackupError {
        BackupError::phase(self.phase, format!("row commitment: {what}"))
    }

    /// Move bytes from `data[*pos..]` into `small` until it holds `want`.
    /// Returns `true` once it does.
    fn fill(&mut self, data: &[u8], pos: &mut usize, want: usize) -> bool {
        let need = want - self.small.len();
        let take = need.min(data.len() - *pos);
        self.small.extend_from_slice(&data[*pos..*pos + take]);
        *pos += take;
        self.small.len() == want
    }

    fn start_row(&mut self) {
        self.row = blake3::Hasher::new();
        self.row.update(ROW_DOMAIN);
    }

    fn end_row(&mut self) {
        let digest = self.row.finalize();
        let bytes = digest.as_bytes();
        let mut lo = [0u8; 16];
        let mut hi = [0u8; 16];
        lo.copy_from_slice(&bytes[..16]);
        hi.copy_from_slice(&bytes[16..]);
        self.set.digest[0] = self.set.digest[0].wrapping_add(u128::from_le_bytes(lo));
        self.set.digest[1] = self.set.digest[1].wrapping_add(u128::from_le_bytes(hi));
        self.set.rows += 1;
        self.state = State::TupleStart;
    }

    /// Feed the next slice of the stream.
    pub(crate) fn update(&mut self, data: &[u8]) -> Result<()> {
        self.set.bytes += data.len() as u64;
        let mut pos = 0usize;
        while pos < data.len() {
            match self.state {
                State::Header => {
                    if !self.fill(data, &mut pos, FIXED_HEADER) {
                        continue;
                    }
                    if &self.small[..SIGNATURE.len()] != SIGNATURE {
                        return Err(self.malformed("bad binary COPY signature"));
                    }
                    let ext = be_u32(&self.small[FIXED_HEADER - 4..]);
                    self.small.clear();
                    self.set.framing += FIXED_HEADER as u64;
                    self.state = State::HeaderExt(u64::from(ext));
                }
                State::HeaderExt(n) => {
                    let take = n.min((data.len() - pos) as u64);
                    pos += take as usize;
                    self.set.framing += take;
                    let rest = n - take;
                    self.state = if rest == 0 {
                        State::TupleStart
                    } else {
                        State::HeaderExt(rest)
                    };
                }
                State::TupleStart => {
                    if !self.fill(data, &mut pos, 2) {
                        continue;
                    }
                    let count = i16::from_be_bytes([self.small[0], self.small[1]]);
                    self.start_row();
                    self.row.update(&self.small);
                    self.small.clear();
                    match count {
                        -1 => {
                            self.set.framing += 2;
                            self.state = State::Done;
                        }
                        0 => self.end_row(),
                        n if n > 0 => self.state = State::FieldLen { left: n as u16 },
                        n => return Err(self.malformed(&format!("negative field count {n}"))),
                    }
                }
                State::FieldLen { left } => {
                    if !self.fill(data, &mut pos, 4) {
                        continue;
                    }
                    let len = i32::from_be_bytes([
                        self.small[0],
                        self.small[1],
                        self.small[2],
                        self.small[3],
                    ]);
                    self.row.update(&self.small);
                    self.small.clear();
                    let left = left - 1;
                    match len {
                        // NULL: no data bytes follow.
                        -1 => self.next_field(left),
                        n if n >= 0 => {
                            if n == 0 {
                                self.next_field(left);
                            } else {
                                self.state = State::FieldData {
                                    remaining: n as u64,
                                    left,
                                };
                            }
                        }
                        n => return Err(self.malformed(&format!("negative field length {n}"))),
                    }
                }
                State::FieldData { remaining, left } => {
                    let take = remaining.min((data.len() - pos) as u64) as usize;
                    self.row.update(&data[pos..pos + take]);
                    pos += take;
                    let remaining = remaining - take as u64;
                    if remaining == 0 {
                        self.next_field(left);
                    } else {
                        self.state = State::FieldData { remaining, left };
                    }
                }
                State::Done => {
                    return Err(self.malformed("bytes after the binary COPY trailer"));
                }
            }
        }
        Ok(())
    }

    fn next_field(&mut self, left: u16) {
        if left == 0 {
            self.end_row();
        } else {
            self.state = State::FieldLen { left };
        }
    }

    /// The commitment, once the stream ended on its trailer.
    pub(crate) fn finish(self) -> Result<RowSet> {
        match self.state {
            State::Done => Ok(self.set),
            _ => Err(self.malformed("binary COPY stream ended before its trailer")),
        }
    }
}

fn be_u32(b: &[u8]) -> u32 {
    u32::from_be_bytes([b[0], b[1], b[2], b[3]])
}

/// The destination read-back sink: folds each restored table into a
/// [`RowSet`] and holds it against the one taken from the bytes that arrived.
///
/// It replaces rb-core's byte-comparing `VerificationSink` for PostgreSQL,
/// whose streams legitimately differ in row order. The chain of proof is the
/// same: the transport proved the received bytes are the source's (per-item
/// BLAKE3), the received bytes fold to a commitment, and the restored table
/// must fold to the same one. A verified item is recorded under its
/// transport digest, so the payload digest still matches the evidence.
pub(crate) struct RowSetVerifier {
    evidence: RestoreEvidence,
    expected: BTreeMap<u32, RowSet>,
    active: HashMap<u32, RowSetHasher>,
    verified: BTreeMap<u32, String>,
    bytes: u64,
    finished: bool,
    progress: Option<Progress>,
}

impl RowSetVerifier {
    pub(crate) fn new(evidence: &RestoreEvidence, expected: BTreeMap<u32, RowSet>) -> Self {
        Self {
            evidence: evidence.clone(),
            expected,
            active: HashMap::new(),
            verified: BTreeMap::new(),
            bytes: 0,
            finished: false,
            progress: rb_core::progress::current(),
        }
    }

    pub(crate) fn report(&self, detail: impl Into<String>) -> Result<VerificationReport> {
        if !self.finished {
            return Err(BackupError::phase(
                Phase::Verify,
                "destination read-back verifier did not finish",
            ));
        }
        Ok(VerificationReport {
            items_verified: self.verified.len(),
            bytes_verified: self.bytes,
            payload_blake3: completion_digest(&self.verified),
            detail: detail.into(),
            table_rows_verified: 0,
            derived_rows_verified: 0,
            constraints_verified: 0,
            constraints_not_valid: 0,
            deviations: Vec::new(),
            items_skipped: self.evidence.skipped.len() as u64,
            unverified: false,
            failures: 0,
            failure_lines: Vec::new(),
        })
    }

    fn ensure_open(&self) -> Result<()> {
        if self.finished {
            Err(BackupError::phase(
                Phase::Verify,
                "destination emitted data after read-back verification finished",
            ))
        } else {
            Ok(())
        }
    }

    fn ensure_expected(&self, item_id: u32) -> Result<()> {
        if self.evidence.item_blake3.contains_key(&item_id) {
            Ok(())
        } else {
            Err(BackupError::phase(
                Phase::Verify,
                format!("destination read-back returned unexpected item={item_id}"),
            ))
        }
    }

    /// Hold a restored item's commitment, read back whole or in block ranges
    /// and merged ([`RowSet::merge`], `readback.rs`), against the one taken
    /// while restoring it.
    pub(crate) fn verify_rows(&mut self, item_id: u32, actual: RowSet) -> Result<()> {
        self.ensure_open()?;
        self.ensure_expected(item_id)?;
        self.settle(item_id, actual)
    }

    /// Record `item_id` as verified when `actual` is the commitment taken
    /// while restoring it.
    fn settle(&mut self, item_id: u32, actual: RowSet) -> Result<()> {
        if self.verified.contains_key(&item_id) {
            return Err(BackupError::phase(
                Phase::Verify,
                format!("destination read-back duplicated item={item_id}"),
            ));
        }
        let expected = self.expected.get(&item_id).ok_or_else(|| {
            BackupError::Integrity(format!(
                "destination read-back item={item_id}: no row commitment was taken while \
                 restoring it"
            ))
        })?;
        if actual != *expected {
            return Err(BackupError::Integrity(format!(
                "destination read-back mismatch item={item_id}: rows={}/{} bytes={}/{} \
                 rowset source={} destination={}",
                actual.rows,
                expected.rows,
                actual.bytes,
                expected.bytes,
                expected.hex(),
                actual.hex()
            )));
        }
        let digest = self
            .evidence
            .item_blake3
            .get(&item_id)
            .cloned()
            .unwrap_or_default();
        self.bytes += actual.bytes;
        self.verified.insert(item_id, digest);
        if let Some(progress) = &self.progress {
            progress.work_step();
        }
        Ok(())
    }
}

#[async_trait]
impl ChunkSink for RowSetVerifier {
    async fn send_chunk(&mut self, item_id: u32, offset: u64, data: &[u8]) -> Result<()> {
        self.ensure_open()?;
        self.ensure_expected(item_id)?;
        let hasher = self
            .active
            .entry(item_id)
            .or_insert_with(|| RowSetHasher::new(Phase::Verify));
        if offset != hasher.set.bytes {
            return Err(BackupError::phase(
                Phase::Verify,
                format!(
                    "destination read-back item={item_id} offset={offset}, expected={}",
                    hasher.set.bytes
                ),
            ));
        }
        hasher.update(data)?;
        if let Some(progress) = &self.progress {
            progress.work_bytes(data.len() as u64);
        }
        Ok(())
    }

    async fn finish_item(&mut self, item_id: u32, total: u64, _declared: &str) -> Result<()> {
        self.ensure_open()?;
        self.ensure_expected(item_id)?;
        if self.verified.contains_key(&item_id) {
            return Err(BackupError::phase(
                Phase::Verify,
                format!("destination read-back duplicated item={item_id}"),
            ));
        }
        let actual = self
            .active
            .remove(&item_id)
            .unwrap_or_else(|| RowSetHasher::new(Phase::Verify))
            .finish()?;
        if actual.bytes != total {
            return Err(BackupError::Integrity(format!(
                "destination read-back item={item_id}: {} bytes read, {total} declared",
                actual.bytes
            )));
        }
        self.settle(item_id, actual)
    }

    async fn finish(&mut self) -> Result<()> {
        self.ensure_open()?;
        if !self.active.is_empty() {
            let mut ids: Vec<u32> = self.active.keys().copied().collect();
            ids.sort_unstable();
            return Err(BackupError::phase(
                Phase::Verify,
                format!(
                    "destination read-back left {} item(s) incomplete: {}",
                    ids.len(),
                    summarize_ids(&ids)
                ),
            ));
        }
        let missing: Vec<u32> = self
            .evidence
            .item_blake3
            .keys()
            .filter(|id| !self.verified.contains_key(id))
            .copied()
            .collect();
        if !missing.is_empty() {
            return Err(BackupError::phase(
                Phase::Verify,
                format!(
                    "destination read-back is missing {} of {} item(s): {}",
                    missing.len(),
                    self.evidence.item_blake3.len(),
                    summarize_ids(&missing)
                ),
            ));
        }
        let payload = completion_digest(&self.verified);
        if self.bytes != self.evidence.total_bytes || payload != self.evidence.payload_blake3 {
            return Err(BackupError::Integrity(format!(
                "destination read-back payload mismatch: bytes={}/{} digest={}/{}",
                self.bytes, self.evidence.total_bytes, payload, self.evidence.payload_blake3
            )));
        }
        self.finished = true;
        Ok(())
    }
}

fn summarize_ids(ids: &[u32]) -> String {
    let rendered: Vec<String> = ids.iter().map(|id| format!("item={id}")).collect();
    rb_core::plan::summarize(&rendered)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A binary COPY stream of `rows`, each a list of fields (`None` = NULL).
    fn copy_stream(rows: &[Vec<Option<&[u8]>>], ext: &[u8]) -> Vec<u8> {
        let mut out = SIGNATURE.to_vec();
        out.extend_from_slice(&0u32.to_be_bytes());
        out.extend_from_slice(&(ext.len() as u32).to_be_bytes());
        out.extend_from_slice(ext);
        for row in rows {
            out.extend_from_slice(&(row.len() as i16).to_be_bytes());
            for field in row {
                match field {
                    None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(v) => {
                        out.extend_from_slice(&(v.len() as i32).to_be_bytes());
                        out.extend_from_slice(v);
                    }
                }
            }
        }
        out.extend_from_slice(&(-1i16).to_be_bytes());
        out
    }

    fn commit(bytes: &[u8], chunk: usize) -> Result<RowSet> {
        let mut h = RowSetHasher::new(Phase::Verify);
        for piece in bytes.chunks(chunk.max(1)) {
            h.update(piece)?;
        }
        h.finish()
    }

    fn sample() -> Vec<Vec<Option<&'static [u8]>>> {
        vec![
            vec![Some(b"1"), Some(b"alice"), None],
            vec![Some(b"2"), Some(b""), Some(b"x")],
            vec![Some(b"3"), Some(b"carol"), Some(b"yy")],
        ]
    }

    #[test]
    fn row_order_does_not_matter() {
        let rows = sample();
        let mut reversed = rows.clone();
        reversed.reverse();
        let a = commit(&copy_stream(&rows, b""), 1 << 20).expect("a");
        let b = commit(&copy_stream(&reversed, b""), 1 << 20).expect("b");
        assert_eq!(a, b);
        assert_eq!(a.rows, 3);
    }

    #[test]
    fn every_chunking_gives_the_same_commitment() {
        let bytes = copy_stream(&sample(), b"ext!");
        let whole = commit(&bytes, bytes.len()).expect("whole");
        for chunk in 1..bytes.len() {
            assert_eq!(
                commit(&bytes, chunk).expect("chunked"),
                whole,
                "chunk={chunk}"
            );
        }
    }

    #[test]
    fn a_changed_value_shows() {
        let rows = sample();
        let mut changed = rows.clone();
        changed[1][2] = Some(b"z");
        let a = commit(&copy_stream(&rows, b""), 7).expect("a");
        let b = commit(&copy_stream(&changed, b""), 7).expect("b");
        assert_ne!(a.digest, b.digest);
    }

    #[test]
    fn null_and_empty_differ() {
        let a = commit(&copy_stream(&[vec![None]], b""), 64).expect("a");
        let b = commit(&copy_stream(&[vec![Some(b"")]], b""), 64).expect("b");
        assert_ne!(a.digest, b.digest);
    }

    #[test]
    fn field_boundaries_are_committed() {
        let a = commit(&copy_stream(&[vec![Some(b"ab"), Some(b"c")]], b""), 64).expect("a");
        let b = commit(&copy_stream(&[vec![Some(b"a"), Some(b"bc")]], b""), 64).expect("b");
        assert_ne!(a.digest, b.digest);
    }

    #[test]
    fn duplicates_are_counted() {
        let one = vec![vec![Some(&b"1"[..])]];
        let two = vec![vec![Some(&b"1"[..])], vec![Some(&b"1"[..])]];
        let a = commit(&copy_stream(&one, b""), 64).expect("a");
        let b = commit(&copy_stream(&two, b""), 64).expect("b");
        assert_ne!(a.digest, b.digest);
        assert_eq!(b.rows, 2);
    }

    #[test]
    fn zero_column_rows_and_empty_tables() {
        let empty = commit(&copy_stream(&[], b""), 64).expect("empty");
        assert_eq!(empty.rows, 0);
        let zero_cols = commit(&copy_stream(&[vec![], vec![]], b""), 3).expect("zero");
        assert_eq!(zero_cols.rows, 2);
        assert_ne!(empty.digest, zero_cols.digest);
    }

    /// What the transport and `apply_data` hand the verifier for one item.
    fn received(item: u32, bytes: &[u8]) -> (RestoreEvidence, BTreeMap<u32, RowSet>) {
        let item_blake3 = BTreeMap::from([(item, rb_core::wire::blake3_hex(bytes))]);
        let evidence = RestoreEvidence {
            total_bytes: bytes.len() as u64,
            payload_blake3: completion_digest(&item_blake3),
            item_blake3,
            skipped: Default::default(),
        };
        let sets = BTreeMap::from([(item, commit(bytes, 1 << 20).expect("received"))]);
        (evidence, sets)
    }

    async fn read_back(verifier: &mut RowSetVerifier, item: u32, bytes: &[u8]) -> Result<()> {
        let mut offset = 0u64;
        for piece in bytes.chunks(5) {
            verifier.send_chunk(item, offset, piece).await?;
            offset += piece.len() as u64;
        }
        verifier.finish_item(item, offset, "ignored").await?;
        verifier.finish().await
    }

    /// The read-back of a table restored from a heap-ordered stream arrives
    /// in another order, and verifies — with the payload digest of the
    /// transport evidence, so both peers print the same one.
    #[tokio::test]
    async fn a_reordered_read_back_verifies_against_the_evidence() {
        let rows = sample();
        let mut reordered = rows.clone();
        reordered.rotate_left(1);
        let sent = copy_stream(&rows, b"");
        let (evidence, sets) = received(3, &sent);
        let mut verifier = RowSetVerifier::new(&evidence, sets);
        read_back(&mut verifier, 3, &copy_stream(&reordered, b""))
            .await
            .expect("verified");
        let report = verifier.report("ok").expect("report");
        assert_eq!(report.payload_blake3, evidence.payload_blake3);
        assert_eq!(report.items_verified, 1);
        assert_eq!(report.bytes_verified, sent.len() as u64);
    }

    #[tokio::test]
    async fn a_changed_or_missing_row_fails_the_read_back() {
        let rows = sample();
        let (evidence, sets) = received(3, &copy_stream(&rows, b""));

        let mut changed = rows.clone();
        changed[0][1] = Some(b"alicf");
        let mut verifier = RowSetVerifier::new(&evidence, sets.clone());
        let err = read_back(&mut verifier, 3, &copy_stream(&changed, b""))
            .await
            .expect_err("changed row");
        assert!(matches!(err, BackupError::Integrity(_)), "{err}");

        let mut verifier = RowSetVerifier::new(&evidence, sets);
        let err = read_back(&mut verifier, 3, &copy_stream(&rows[..2], b""))
            .await
            .expect_err("missing row");
        assert!(matches!(err, BackupError::Integrity(_)), "{err}");
    }

    #[tokio::test]
    async fn an_item_without_a_restore_commitment_fails() {
        let bytes = copy_stream(&sample(), b"");
        let (evidence, _) = received(3, &bytes);
        let mut verifier = RowSetVerifier::new(&evidence, BTreeMap::new());
        let err = read_back(&mut verifier, 3, &bytes)
            .await
            .expect_err("no commitment");
        assert!(matches!(err, BackupError::Integrity(_)), "{err}");
    }

    /// A table read back in block ranges — each part its own `COPY`, with its
    /// own header and trailer, possibly empty — merges into the commitment of
    /// one read of the whole table, bytes included, and verifies.
    #[tokio::test]
    async fn a_table_read_in_parts_merges_into_the_whole() {
        let rows = sample();
        let whole = copy_stream(&rows, b"");
        let parts = [
            commit(&copy_stream(&rows[2..], b""), 3).expect("part"),
            commit(&copy_stream(&[], b""), 3).expect("empty part"),
            commit(&copy_stream(&rows[..2], b""), 3).expect("part"),
        ];
        let merged = RowSet::merge(&parts);
        assert_eq!(merged, commit(&whole, 64).expect("whole"));
        assert_eq!(merged.bytes, whole.len() as u64);
        assert_eq!(RowSet::merge(&parts[..1]), parts[0]);

        let (evidence, sets) = received(3, &whole);
        let mut verifier = RowSetVerifier::new(&evidence, sets.clone());
        verifier.verify_rows(3, merged).expect("verified");
        verifier.finish().await.expect("finished");
        assert_eq!(
            verifier.report("ok").expect("report").bytes_verified,
            whole.len() as u64
        );

        // A part missing, or read twice, does not.
        let mut verifier = RowSetVerifier::new(&evidence, sets.clone());
        let short = RowSet::merge(&parts[1..]);
        assert!(matches!(
            verifier.verify_rows(3, short),
            Err(BackupError::Integrity(_))
        ));
        let mut verifier = RowSetVerifier::new(&evidence, sets);
        let twice = RowSet::merge(&[parts[0], parts[0], parts[1], parts[2]]);
        assert!(verifier.verify_rows(3, twice).is_err());
    }

    #[test]
    fn truncated_and_trailing_streams_are_refused() {
        let bytes = copy_stream(&sample(), b"");
        assert!(commit(&bytes[..bytes.len() - 1], 64).is_err());
        let mut extra = bytes.clone();
        extra.push(0);
        assert!(commit(&extra, 64).is_err());
        let mut bad = bytes;
        bad[0] = b'X';
        assert!(commit(&bad, 64).is_err());
    }
}
