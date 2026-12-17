//! Source-immutability fingerprint (plan Phase 2.7).
//!
//! [`fingerprint`] produces a stable digest of the source: a structural catalog
//! hash (planner estimates normalized out, since autovacuum/ANALYZE moves them
//! without user mutation) plus, per data-bearing table, an order-independent
//! 128-bit commitment over its rows and the number of rows folded into it. The
//! session captures
//! it before and after every run and raises `BackupError::SourceMutated` on any
//! drift (I-IMMUT). All queries are read-only, on a `connect_read_only` session.
//!
//! The digest COMPOSITION is pure and unit-tested; the catalog/COUNT/checksum
//! queries are exercised by the postgres e2e (incl. the mid-`COPY`-abort case).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use futures_util::StreamExt;
use rb_core::error::{BackupError, Phase, Result};
use rb_core::progress::{self, Progress, Stage};
use rb_core::wire::blake3_hex;

use crate::connect::{ReadOnlyClient, SourcePool};
use crate::ddl::quote_qualified;
use crate::introspect;
use crate::model::{PgDatabase, PgPlanPayload, PgTable};

/// Snapshot the source fingerprint composes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceFingerprint {
    /// Hash of the structural catalog (estimates normalized out).
    pub catalog_hash: String,
    /// Per-table exact row count + complete content checksum.
    pub tables: Vec<TableStat>,
}

/// One table's immutability evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableStat {
    /// `database.schema.table`.
    pub name: String,
    /// Rows folded into the commitment — the exact count, taken from the same
    /// scan rather than from a second `COUNT(*)`.
    pub rows: u64,
    /// Order-independent commitment: the wrapping 128-bit sum of `md5(row)`.
    /// Addition and not XOR, because XOR cancels a duplicated row and would
    /// read `{A, A, C}` and `{B, B, C}` as the same table.
    pub commitment: u128,
}

/// Folds a stream of `md5(row)` lines into `(rows, commitment)`.
///
/// The server streams the hashes unordered and unaggregated, so nothing sorts
/// and nothing spills to `pgsql_tmp`; the commutative fold is what makes the
/// result independent of the order the rows arrive in. A line can be split
/// across two `COPY` frames, so the tail of a frame is carried over.
#[derive(Default)]
struct RowCommitment {
    sum: u128,
    rows: u64,
    residual: Vec<u8>,
}

impl RowCommitment {
    fn update(&mut self, chunk: &[u8], table: &str) -> Result<()> {
        let mut rest = chunk;
        while let Some(end) = rest.iter().position(|byte| *byte == b'\n') {
            let (line, tail) = rest.split_at(end);
            if self.residual.is_empty() {
                self.fold(line, table)?;
            } else {
                let mut whole = std::mem::take(&mut self.residual);
                whole.extend_from_slice(line);
                self.fold(&whole, table)?;
            }
            rest = &tail[1..];
        }
        self.residual.extend_from_slice(rest);
        Ok(())
    }

    fn fold(&mut self, line: &[u8], table: &str) -> Result<()> {
        let text = std::str::from_utf8(line)
            .map_err(|_| malformed_row_hash(table))?
            .trim_end_matches('\r');
        if text.is_empty() {
            return Ok(());
        }
        let hash = u128::from_str_radix(text, 16).map_err(|_| malformed_row_hash(table))?;
        self.sum = self.sum.wrapping_add(hash);
        self.rows += 1;
        Ok(())
    }

    fn finish(mut self, table: &str) -> Result<(u64, u128)> {
        if !self.residual.is_empty() {
            let residual = std::mem::take(&mut self.residual);
            self.fold(&residual, table)?;
        }
        Ok((self.rows, self.sum))
    }
}

/// A row hash that is not 32 hex digits means the stream is not what we asked
/// for: report it against the table it came from rather than fold garbage.
fn malformed_row_hash(table: &str) -> BackupError {
    BackupError::Integrity(format!(
        "source fingerprint: {table} produced a row hash that is not hexadecimal"
    ))
}

/// Which relation a row count belongs to. An extension configuration table is
/// counted in the scope of its registered condition, so it is a key of its own
/// even when an ordinary table of the same name exists.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum RowsKey {
    Table {
        database: String,
        schema: String,
        table: String,
    },
    Config {
        database: String,
        schema: String,
        table: String,
    },
}

impl RowsKey {
    /// `database.schema.table`, the name the digest commits to.
    fn name(&self) -> String {
        match self {
            RowsKey::Table {
                database,
                schema,
                table,
            }
            | RowsKey::Config {
                database,
                schema,
                table,
            } => format!("{database}.{schema}.{table}"),
        }
    }
}

/// What the pre-run audit read, handed to the analysis that follows it: the
/// catalog it introspected and the exact rows of every streamed relation,
/// counted by the same scans that built the commitments.
///
/// The analysis used to introspect the catalog again and `count(*)` every
/// table — one more full read of the source before the first byte moved,
/// for numbers the audit had just produced.
pub(crate) struct Baseline {
    pub(crate) payload: PgPlanPayload,
    pub(crate) rows: HashMap<RowsKey, u64>,
}

/// Heap bytes one audit query reads when a table is split: 256 MiB. Small
/// enough that a table of a few GB already spreads over every reader, large
/// enough that a query's own overhead (milliseconds) is noise.
const AUDIT_CHUNK_BYTES: u64 = 256 << 20;
/// Test-only hook: a smaller split size, so the e2e fixtures — kilobytes, not
/// gigabytes — exercise split tables. Read by the source's audit and by the
/// destination's read-back (`readback.rs`), which splits tables the same way.
pub(crate) fn audit_chunk_bytes() -> u64 {
    std::env::var("RUST_BACKUP_PG_TEST_AUDIT_CHUNK_BYTES")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .map_or(AUDIT_CHUNK_BYTES, |bytes| bytes.max(1))
}
/// A table is split into block ranges only from this major on: a TID range
/// scan (PostgreSQL 14) reads just the blocks of its range, where an older
/// server reads the whole table for each range.
pub(crate) const TID_RANGE_SCAN_MAJOR: u32 = 14;
/// At most this many ranges per table, whatever its size.
const MAX_CHUNKS_PER_TABLE: u64 = 4096;

/// One audit query: a relation, or one block range of it.
struct AuditUnit {
    key: RowsKey,
    sql: String,
    /// Estimated heap bytes, to schedule the largest first and to report
    /// progress.
    bytes: u64,
}

/// Compute the source fingerprint (read-only) with up to `jobs` connections
/// per database, and the [`Baseline`] the analysis may reuse.
///
/// The commitment of a table is a wrapping sum of one `md5` per row, so it is
/// the same whichever reader folds which rows, in whatever order: a table
/// split into block ranges and audited by several connections at once yields
/// exactly the digest one sequential scan yields.
pub(crate) async fn fingerprint(pool: &SourcePool, jobs: usize) -> Result<(String, Baseline)> {
    let payload = introspect::introspect_cluster(pool).await?;

    let mut normalized = payload.clone();
    normalize(&mut normalized);
    let catalog_hash = hash_catalog(&normalized);

    let split = jobs > 1 && payload.server_major >= TID_RANGE_SCAN_MAJOR;
    let mut plan = Vec::with_capacity(payload.databases.len());
    for db in &payload.databases {
        let heap = if split {
            let conn = pool.get(Some(&db.name)).await?;
            Some(heap_layout(&conn.client, &db.name).await?)
        } else {
            None
        };
        plan.push(audit_units(db, heap.as_ref(), audit_chunk_bytes()));
    }

    let progress = audit_progress(&plan, jobs);
    let mut sums: HashMap<RowsKey, (u64, u128)> = HashMap::new();
    for (db, units) in payload.databases.iter().zip(plan) {
        for (key, rows, sum) in run_units(pool, &db.name, units, jobs, progress.as_ref()).await? {
            let entry = sums.entry(key).or_insert((0, 0));
            entry.0 += rows;
            entry.1 = entry.1.wrapping_add(sum);
        }
    }

    let mut tables = Vec::with_capacity(sums.len());
    let mut rows = HashMap::with_capacity(sums.len());
    for (key, (count, commitment)) in sums {
        tables.push(TableStat {
            name: key.name(),
            rows: count,
            commitment,
        });
        rows.insert(key, count);
    }
    Ok((
        compose(&SourceFingerprint {
            catalog_hash,
            tables,
        }),
        Baseline { payload, rows },
    ))
}

/// The heap size of every ordinary table of a database, in blocks: what
/// decides how many ranges a table is split into. Only a schedule: the last
/// range of a table is open-ended, so a table that grew since (or an estimate
/// that is wrong) still has every row read exactly once.
pub(crate) struct HeapLayout {
    pub(crate) block_size: u64,
    pub(crate) bytes: HashMap<String, u64>,
}

pub(crate) async fn heap_layout(client: &ReadOnlyClient, database: &str) -> Result<HeapLayout> {
    let context = |e| {
        BackupError::phase_src(
            Phase::Analyze,
            format!("read heap sizes of database {database}"),
            e,
        )
    };
    let block_size = client
        .query_one("SELECT pg_catalog.current_setting('block_size')::int8", &[])
        .await
        .map_err(context)?
        .get::<_, i64>(0)
        .max(1) as u64;
    let rows = client
        .query(
            "SELECT n.nspname, c.relname, pg_catalog.pg_relation_size(c.oid)::int8 \
             FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relkind = 'r'",
            &[],
        )
        .await
        .map_err(context)?;
    let bytes = rows
        .iter()
        .map(|row| {
            let schema: String = row.get(0);
            let table: String = row.get(1);
            let size: i64 = row.get(2);
            (format!("{schema}.{table}"), size.max(0) as u64)
        })
        .collect();
    Ok(HeapLayout { block_size, bytes })
}

/// The audit queries of one database, largest first.
fn audit_units(db: &PgDatabase, heap: Option<&HeapLayout>, chunk_bytes: u64) -> Vec<AuditUnit> {
    let tables: Vec<&PgTable> = db.schemas.iter().flat_map(|s| s.tables.iter()).collect();
    // Classic inheritance children hold their own rows and are counted as
    // their own tables, so the parent is measured with `ONLY` — exactly the
    // scope its plan item streams.
    let inheritance_parents: HashSet<&str> = tables
        .iter()
        .flat_map(|t| t.inherits.iter().map(|p| p.as_str()))
        .collect();
    // A partitioned parent has no heap of its own: its rows live in its
    // leaves, and a block range applied to it is applied to every leaf. Its
    // split follows its largest leaf.
    let parent_of: HashMap<String, &str> = tables
        .iter()
        .filter_map(|t| {
            t.partition_of
                .as_ref()
                .map(|p| (format!("{}.{}", t.schema, t.name), p.parent.as_str()))
        })
        .collect();
    let mut largest_leaf: HashMap<String, u64> = HashMap::new();
    if let Some(heap) = heap {
        for t in &tables {
            let qual = format!("{}.{}", t.schema, t.name);
            let Some(&size) = heap.bytes.get(&qual) else {
                continue;
            };
            let mut current = qual;
            let mut hops = 0;
            while let Some(parent) = parent_of.get(&current) {
                let slot = largest_leaf.entry((*parent).to_string()).or_insert(0);
                *slot = (*slot).max(size);
                current = (*parent).to_string();
                hops += 1;
                if hops > tables.len() {
                    break;
                }
            }
        }
    }

    let mut units = Vec::new();
    for t in &tables {
        // Child partitions are covered by the parent's scan.
        if t.partition_of.is_some() {
            continue;
        }
        let qual = format!("{}.{}", t.schema, t.name);
        let only = t.kind != "p" && inheritance_parents.contains(qual.as_str());
        let key = RowsKey::Table {
            database: db.name.clone(),
            schema: t.schema.clone(),
            table: t.name.clone(),
        };
        let heap_bytes = heap.and_then(|heap| {
            if t.kind == "p" {
                largest_leaf.get(&qual).copied()
            } else {
                heap.bytes.get(&qual).copied()
            }
        });
        let estimate = heap_bytes.unwrap_or(t.estimated_bytes.max(0) as u64);
        let ranges = match (heap, heap_bytes) {
            (Some(heap), Some(bytes)) => block_ranges(bytes, heap.block_size, chunk_bytes),
            _ => vec![(None, None)],
        };
        let share = estimate / ranges.len() as u64;
        for (from, to) in ranges {
            units.push(AuditUnit {
                key: key.clone(),
                sql: checksum_sql(&t.schema, &t.name, only, None, (from, to)),
                bytes: share,
            });
        }
    }
    // Extension configuration tables hold user rows the plan streams, so they
    // are part of the source's evidence too — restricted to the same scope the
    // item streams. They are small, and their condition already carries a
    // `WHERE`, so they are never split.
    for config in &db.extension_configs {
        units.push(AuditUnit {
            key: RowsKey::Config {
                database: db.name.clone(),
                schema: config.schema.clone(),
                table: config.table.clone(),
            },
            sql: checksum_sql(
                &config.schema,
                &config.table,
                false,
                config.condition.as_deref(),
                (None, None),
            ),
            bytes: config.estimated_bytes.max(0) as u64,
        });
    }
    units.sort_by_key(|unit| std::cmp::Reverse(unit.bytes));
    units
}

/// Block ranges `[from, to)` covering a heap of `bytes`: one unbounded range
/// for a table under `chunk_bytes`; otherwise consecutive ranges
/// whose first starts at block 0 with no lower bound and whose last has no
/// upper bound, so together they cover every block whatever the heap's size
/// is by the time each query runs.
pub(crate) fn block_ranges(
    bytes: u64,
    block_size: u64,
    chunk_bytes: u64,
) -> Vec<(Option<u64>, Option<u64>)> {
    let chunks = bytes
        .div_ceil(chunk_bytes.max(1))
        .clamp(1, MAX_CHUNKS_PER_TABLE);
    if chunks == 1 {
        return vec![(None, None)];
    }
    let blocks = bytes.div_ceil(block_size.max(1));
    let step = blocks.div_ceil(chunks).max(1);
    (0..chunks)
        .map(|i| {
            let from = (i > 0).then(|| i * step);
            let to = (i + 1 < chunks).then(|| (i + 1) * step);
            (from, to)
        })
        .collect()
}

/// Announce the audit's work on the run's progress line, when there is one.
fn audit_progress(plan: &[Vec<AuditUnit>], jobs: usize) -> Option<Progress> {
    let progress = progress::current()?;
    if progress.stage() != Stage::Auditing {
        return None;
    }
    let units: usize = plan.iter().map(Vec::len).sum();
    let bytes: u64 = plan.iter().flatten().map(|unit| unit.bytes).sum();
    progress.begin_work(
        Stage::Auditing,
        &format!("checksumming every row ({units} scans, {jobs} connection(s) per database)"),
        units as u64,
        bytes,
    );
    Some(progress)
}

/// Run one database's audit queries over up to `jobs` connections: the pooled
/// one, plus `jobs - 1` readers of its own when there is work for them, so
/// the audit adds at most `jobs - 1` connections to the run's.
async fn run_units(
    pool: &SourcePool,
    database: &str,
    units: Vec<AuditUnit>,
    jobs: usize,
    progress: Option<&Progress>,
) -> Result<Vec<(RowsKey, u64, u128)>> {
    let readers = jobs.min(units.len());
    if readers <= 1 {
        let conn = pool.get(Some(database)).await?;
        let mut out = Vec::with_capacity(units.len());
        for unit in units {
            let (rows, sum) = table_stat(&conn.client, &unit, progress).await?;
            out.push((unit.key, rows, sum));
        }
        return Ok(out);
    }
    let mut extra = Vec::with_capacity(readers - 1);
    for _ in 1..readers {
        extra.push(pool.open_reader(database).await?);
    }
    // The pool is not used elsewhere while the audit runs, so holding its
    // connection for the duration costs nothing.
    let pooled = pool.get(Some(database)).await?;
    let clients: Vec<&ReadOnlyClient> = std::iter::once(&pooled.client)
        .chain(extra.iter().map(|conn| &conn.client))
        .collect();
    // Largest first, taken by whichever reader is free: the long scans start
    // early and the short ones fill in around them.
    let next = AtomicUsize::new(0);
    let units = &units;
    let next = &next;
    let per_reader =
        futures_util::future::try_join_all(clients.into_iter().map(|client| async move {
            let mut out = Vec::new();
            loop {
                let index = next.fetch_add(1, AtomicOrdering::Relaxed);
                let Some(unit) = units.get(index) else {
                    break;
                };
                let (rows, sum) = table_stat(client, unit, progress).await?;
                out.push((unit.key.clone(), rows, sum));
            }
            Ok::<_, BackupError>(out)
        }))
        .await?;
    Ok(per_reader.into_iter().flatten().collect())
}

/// Fold a snapshot into a single deterministic hex digest. Order-independent in
/// the table list (sorted by name) so introspection ordering cannot perturb it.
pub fn compose(snap: &SourceFingerprint) -> String {
    let mut tables = snap.tables.clone();
    tables.sort_by(|a, b| a.name.cmp(&b.name));

    let mut hasher = blake3::Hasher::new();
    hasher.update(b"rust-backup/pg-fingerprint/v2\n");
    hasher.update(b"catalog:");
    hasher.update(snap.catalog_hash.as_bytes());
    for t in &tables {
        hasher.update(format!("\n{}\t{}\t{:032x}", t.name, t.rows, t.commitment).as_bytes());
    }
    hasher.finalize().to_hex().to_string()
}

/// Zero out planner estimates that drift without user mutation. Sequence state
/// is retained because it is restored state and any change is real source drift.
fn normalize(p: &mut PgPlanPayload) {
    for db in &mut p.databases {
        for config in &mut db.extension_configs {
            config.estimated_bytes = 0;
            config.expected_rows = None;
        }
        for s in &mut db.schemas {
            for v in &mut s.views {
                v.expected_rows = None;
            }
            for t in &mut s.tables {
                t.estimated_rows = 0;
                t.estimated_bytes = 0;
                t.expected_rows = None;
            }
        }
    }
}

/// Hash the normalized catalog. `serde_json` serializes struct fields in a fixed
/// order, so this is deterministic.
fn hash_catalog(p: &PgPlanPayload) -> String {
    let bytes = serde_json::to_vec(p).unwrap_or_default();
    blake3_hex(&bytes)
}

/// Row count and order-independent row commitment for one audit query, from a
/// single streaming scan.
async fn table_stat(
    client: &ReadOnlyClient,
    unit: &AuditUnit,
    progress: Option<&Progress>,
) -> Result<(u64, u128)> {
    let name = unit.key.name();
    let stream = client
        .copy_out(&unit.sql)
        .await
        .map_err(|e| BackupError::phase_src(Phase::Analyze, format!("checksum {name}"), e))?;
    futures_util::pin_mut!(stream);
    let mut fold = RowCommitment::default();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk
            .map_err(|e| BackupError::phase_src(Phase::Analyze, format!("checksum {name}"), e))?;
        fold.update(&chunk, &name)?;
    }
    let counted = fold.finish(&name)?;
    if let Some(progress) = progress {
        progress.work_step();
        progress.work_bytes(unit.bytes);
    }
    Ok(counted)
}

/// The statement behind [`table_stat`]: one `md5` per row, streamed.
///
/// No `ORDER BY` and no aggregate: the server streams one hash per row, the
/// fold happens here, and neither side ever holds the table — so the source
/// writes no temporary file on our behalf (I-NOTEMP). The row count comes out
/// of the same scan instead of a second one.
///
/// The row is rendered as `ROW(t.*)::text`, never `t::text`. The two print the
/// same text, but `t` is a value of the *table's own* row type, and its owner
/// may `CREATE CAST (t AS text) WITH FUNCTION …` — a cast is found by type,
/// not by name, so no search path keeps it out, and its function then ran as
/// the backup role on every row of the fingerprint (reproduced: two rows
/// written to the source by a role holding only `pg_read_all_data`). `ROW(…)`
/// is an anonymous `record`, and a cast from `record` can only be created by a
/// superuser.
///
/// `blocks` restricts the scan to the heap blocks `[from, to)` (either end
/// open) through `ctid`, which PostgreSQL 14+ answers with a TID range scan;
/// on a partitioned parent the range applies to each leaf. A condition and a
/// range are never combined: only an extension configuration table has a
/// condition, and those are not split.
pub(crate) fn checksum_sql(
    schema: &str,
    table: &str,
    only: bool,
    condition: Option<&str>,
    blocks: (Option<u64>, Option<u64>),
) -> String {
    let qual = quote_qualified(schema, table);
    let scope = if only { format!("ONLY {qual}") } else { qual };
    // An extension configuration table's condition (`WHERE …`, verbatim from
    // `pg_extension.extcondition`); empty for an ordinary table.
    let mut cond = condition.map(|c| format!(" {c}")).unwrap_or_default();
    if condition.is_none() {
        let bounds: Vec<String> = [
            blocks.0.map(|from| format!("t.ctid >= '({from},0)'::tid")),
            blocks.1.map(|to| format!("t.ctid < '({to},0)'::tid")),
        ]
        .into_iter()
        .flatten()
        .collect();
        if !bounds.is_empty() {
            cond = format!(" WHERE {}", bounds.join(" AND "));
        }
    }
    format!("COPY (SELECT md5(ROW(t.*)::text) FROM {scope} t{cond}) TO STDOUT")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snap() -> SourceFingerprint {
        SourceFingerprint {
            catalog_hash: "cat".to_string(),
            tables: vec![
                TableStat {
                    name: "d.app.b".to_string(),
                    rows: 2,
                    commitment: 0x2222,
                },
                TableStat {
                    name: "d.app.a".to_string(),
                    rows: 1,
                    commitment: 0x1111,
                },
            ],
        }
    }

    fn fold_rows(table: &str, rows: &[&str]) -> Result<(u64, u128)> {
        let mut fold = RowCommitment::default();
        for row in rows {
            fold.update(format!("{row}\n").as_bytes(), table)?;
        }
        fold.finish(table)
    }

    fn md5_like(seed: u8) -> String {
        format!("{:032x}", u128::from(seed) * 0x0123_4567_89ab_cdef)
    }

    #[test]
    fn row_commitment_is_order_independent() {
        let (a, b, c) = (md5_like(1), md5_like(2), md5_like(3));
        let forward = fold_rows("t", &[&a, &b, &c]).expect("fold");
        let shuffled = fold_rows("t", &[&c, &a, &b]).expect("fold");
        assert_eq!(forward, shuffled);
    }

    #[test]
    fn row_commitment_detects_single_row_change() {
        let (a, b, c) = (md5_like(1), md5_like(2), md5_like(3));
        let base = fold_rows("t", &[&a, &b, &c]).expect("fold");
        let changed = fold_rows("t", &[&a, &b, &md5_like(4)]).expect("fold");
        assert_ne!(base, changed);
    }

    #[test]
    fn row_commitment_detects_duplicate_swap() {
        // XOR would fold {A, A, C} and {B, B, C} to the same value: both pairs
        // cancel. The wrapping sum does not, which is why it is the operation.
        let (a, b, c) = (md5_like(1), md5_like(2), md5_like(3));
        let left = fold_rows("t", &[&a, &a, &c]).expect("fold");
        let right = fold_rows("t", &[&b, &b, &c]).expect("fold");
        assert_ne!(left, right);
    }

    #[test]
    fn row_commitment_counts_every_row() {
        let a = md5_like(7);
        let (rows, _) = fold_rows("t", &[&a, &a, &a]).expect("fold");
        assert_eq!(rows, 3, "duplicate rows are still rows");
    }

    #[test]
    fn row_commitment_survives_a_line_split_across_frames() {
        let a = md5_like(9);
        let whole = fold_rows("t", &[&a]).expect("fold");
        let mut fold = RowCommitment::default();
        let line = format!("{a}\n");
        let (head, tail) = line.as_bytes().split_at(7);
        fold.update(head, "t").expect("head");
        fold.update(tail, "t").expect("tail");
        assert_eq!(fold.finish("t").expect("fold"), whole);
    }

    #[test]
    fn row_commitment_rejects_malformed_line() {
        let error = fold_rows("d.app.t", &["not-a-hash"]).expect_err("must refuse");
        assert!(
            matches!(error, BackupError::Integrity(ref m) if m.contains("d.app.t")),
            "{error:?}"
        );
    }

    #[test]
    fn fingerprint_prefix_is_v2() {
        // The prefix is what keeps a v1 digest from ever comparing equal to a
        // v2 one; assert it through a known composition rather than by reading
        // the constant back.
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"rust-backup/pg-fingerprint/v2\n");
        hasher.update(b"catalog:");
        hasher.update(b"cat");
        hasher.update(b"\nd.app.a\t1\t00000000000000000000000000001111");
        hasher.update(b"\nd.app.b\t2\t00000000000000000000000000002222");
        assert_eq!(compose(&snap()), hasher.finalize().to_hex().to_string());
    }

    #[test]
    fn compose_is_deterministic_and_order_independent() {
        let a = snap();
        let mut b = snap();
        b.tables.reverse(); // different input order, same content
        assert_eq!(compose(&a), compose(&b), "table order must not matter");
        assert_eq!(compose(&a), compose(&a));
    }

    #[test]
    fn compose_changes_on_any_drift() {
        let base = compose(&snap());

        let mut more_rows = snap();
        more_rows.tables[0].rows += 1;
        assert_ne!(base, compose(&more_rows), "row count change must show");

        let mut new_commitment = snap();
        new_commitment.tables[0].commitment = 0x3333;
        assert_ne!(base, compose(&new_commitment), "content change must show");

        let mut new_catalog = snap();
        new_catalog.catalog_hash = "cat2".to_string();
        assert_ne!(base, compose(&new_catalog), "schema change must show");
    }

    #[test]
    fn normalize_zeroes_volatile_estimates() {
        let mut p = crate::model::test_fixture();
        // Planner estimates are volatile; sequence state is not.
        assert_ne!(p.databases[0].schemas[0].tables[0].estimated_bytes, 0);
        let sequence_value = p.databases[0].schemas[0].sequences[0].last_value;

        normalize(&mut p);
        assert_eq!(p.databases[0].schemas[0].tables[0].estimated_bytes, 0);
        assert_eq!(p.databases[0].schemas[0].tables[0].estimated_rows, 0);
        assert_eq!(
            p.databases[0].schemas[0].sequences[0].last_value,
            sequence_value
        );
    }

    #[test]
    fn catalog_hash_ignores_estimate_drift_but_not_structure() {
        let base = crate::model::test_fixture();
        let mut base_n = base.clone();
        normalize(&mut base_n);
        let h0 = hash_catalog(&base_n);

        // Estimate drift (autovacuum) must NOT change the normalized hash.
        let mut drifted = base.clone();
        drifted.databases[0].schemas[0].tables[0].estimated_bytes += 4096;
        drifted.databases[0].schemas[0].tables[0].estimated_rows += 50;
        normalize(&mut drifted);
        assert_eq!(
            h0,
            hash_catalog(&drifted),
            "estimate drift must not change hash"
        );

        // A real structural change MUST change the hash.
        let mut renamed = base.clone();
        renamed.databases[0].schemas[0].tables[0].name = "renamed".to_string();
        normalize(&mut renamed);
        assert_ne!(h0, hash_catalog(&renamed), "schema change must change hash");
    }

    /// The fingerprint never casts the table's own row type: a cast from it is
    /// the table owner's to define, and its function would run as the backup
    /// role on every row.
    #[test]
    fn checksum_sql_renders_rows_through_an_anonymous_record() {
        for (only, condition) in [
            (false, None),
            (true, None),
            (false, Some("WHERE k >= 1000")),
        ] {
            let sql = checksum_sql("public", "t", only, condition, (None, None));
            assert!(sql.contains("md5(ROW(t.*)::text)"), "{sql}");
            assert!(!sql.contains("t::text"), "{sql}");
            assert!(crate::connect::guard_read_only(&sql).is_ok(), "{sql}");
        }
        assert_eq!(
            checksum_sql("ext", "cfg", false, Some("WHERE k >= 1000"), (None, None)),
            "COPY (SELECT md5(ROW(t.*)::text) FROM \"ext\".\"cfg\" t WHERE k >= 1000) TO STDOUT"
        );
        assert_eq!(
            checksum_sql("public", "t", true, None, (None, None)),
            "COPY (SELECT md5(ROW(t.*)::text) FROM ONLY \"public\".\"t\" t) TO STDOUT"
        );
    }

    /// A split table's ranges start unbounded, end unbounded and meet exactly:
    /// every block belongs to one range whatever the heap's size is when each
    /// query runs.
    #[test]
    fn block_ranges_cover_the_heap_exactly_once() {
        assert_eq!(block_ranges(0, 8192, AUDIT_CHUNK_BYTES), vec![(None, None)]);
        assert_eq!(
            block_ranges(AUDIT_CHUNK_BYTES, 8192, AUDIT_CHUNK_BYTES),
            vec![(None, None)]
        );
        for bytes in [AUDIT_CHUNK_BYTES + 1, 10 * AUDIT_CHUNK_BYTES + 7, 250 << 30] {
            let ranges = block_ranges(bytes, 8192, AUDIT_CHUNK_BYTES);
            assert_eq!(ranges.len() as u64, bytes.div_ceil(AUDIT_CHUNK_BYTES));
            assert_eq!(ranges[0].0, None);
            assert_eq!(ranges[ranges.len() - 1].1, None);
            for pair in ranges.windows(2) {
                assert!(pair[0].1.is_some());
                assert_eq!(pair[0].1, pair[1].0, "ranges must meet");
            }
            // Every range but the open last one ends past where it starts.
            for (from, to) in &ranges {
                if let (Some(from), Some(to)) = (from, to) {
                    assert!(to > from);
                }
            }
        }
        // The count is capped, and the ranges then still cover the heap.
        let huge = block_ranges(u64::MAX / 2, 8192, AUDIT_CHUNK_BYTES);
        assert_eq!(huge.len() as u64, MAX_CHUNKS_PER_TABLE);
        assert_eq!(huge[huge.len() - 1].1, None);
    }

    #[test]
    fn a_block_range_is_a_ctid_condition_the_guard_accepts() {
        let first = checksum_sql("public", "t", false, None, (None, Some(131_072)));
        let middle = checksum_sql("public", "t", true, None, (Some(131_072), Some(262_144)));
        let last = checksum_sql("public", "t", false, None, (Some(262_144), None));
        assert_eq!(
            first,
            "COPY (SELECT md5(ROW(t.*)::text) FROM \"public\".\"t\" t \
             WHERE t.ctid < '(131072,0)'::tid) TO STDOUT"
        );
        assert_eq!(
            middle,
            "COPY (SELECT md5(ROW(t.*)::text) FROM ONLY \"public\".\"t\" t \
             WHERE t.ctid >= '(131072,0)'::tid AND t.ctid < '(262144,0)'::tid) TO STDOUT"
        );
        assert_eq!(
            last,
            "COPY (SELECT md5(ROW(t.*)::text) FROM \"public\".\"t\" t \
             WHERE t.ctid >= '(262144,0)'::tid) TO STDOUT"
        );
        for sql in [first, middle, last] {
            assert!(crate::connect::guard_read_only(&sql).is_ok(), "{sql}");
        }
        // A condition is never combined with a range.
        assert_eq!(
            checksum_sql(
                "ext",
                "cfg",
                false,
                Some("WHERE k >= 1000"),
                (Some(1), Some(2))
            ),
            "COPY (SELECT md5(ROW(t.*)::text) FROM \"ext\".\"cfg\" t WHERE k >= 1000) TO STDOUT"
        );
    }
}
