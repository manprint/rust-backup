//! Source-side streaming (plan Phase 2.4).
//!
//! Per data-bearing plan item, run `COPY <table> (<cols>) TO STDOUT (FORMAT
//! binary)` and push the raw COPY-binary bytes into the channel's [`ChunkSink`]
//! in ≤ `CHUNK_SIZE` chunks — no temp files (I-NOTEMP). The byte stream is
//! consumer-paced: `send_chunk` rides the substream's flow control, so a slow
//! destination stalls these `COPY` reads (I-BANDWIDTH). Strictly read-only on the
//! source (I-IMMUT).
//!
//! The re-chunking is decoupled from `tokio-postgres` (generic over any byte
//! stream) so it is unit-tested in-process; the live `copy_out` integration is
//! exercised by the postgres e2e.

use bytes::Bytes;
use futures_util::Stream;
use serde::Deserialize;

use rb_core::channel::ChunkSink;
use rb_core::error::{BackupError, Phase, Result};
use rb_core::plan::BackupPlan;
use rb_core::wire::CHUNK_SIZE;

use crate::connect::{describe_pg_error, SourcePool};
use crate::ddl::{quote_ident, quote_qualified};
use crate::omit::{OmittedColumn, PARTIAL_TABLE};

/// The per-item COPY descriptor carried in `PlanItem::meta` (set by `build_plan`,
/// consumed by both source `stream_out` and destination `stream_in`).
#[derive(Debug, Deserialize)]
pub(crate) struct ItemMeta {
    /// Item kind, mirrored from `PlanItem::kind` so the COPY shape is decided
    /// from the meta alone. Older plans have no `kind` key and only ever
    /// contained tables.
    #[serde(default = "default_kind")]
    pub(crate) kind: String,
    pub(crate) database: String,
    pub(crate) schema: String,
    pub(crate) table: String,
    #[serde(default)]
    pub(crate) columns: Vec<String>,
    /// Read with `FROM ONLY`, set for a table that has classic inheritance
    /// children. A plain `SELECT` on such a parent expands into its children,
    /// so the parent's item would carry their rows as well — and, since an
    /// inheritance child is its own item too, the destination received every
    /// child row twice.
    #[serde(default)]
    pub(crate) only: bool,
    /// For `extension_config` items: the condition the extension registered
    /// with `pg_extension_config_dump`, verbatim and including its leading
    /// `WHERE`. `None` means the whole relation is configuration data.
    #[serde(default)]
    pub(crate) condition: Option<String>,
    /// Rows the source counted in this item's scope during `analyze`. Absent in
    /// a plan written before the count existed, which the destination reports
    /// as an unverified restore rather than treating as zero.
    #[serde(default)]
    pub(crate) expected_rows: Option<u64>,
    /// For a [`PARTIAL_TABLE`]: the columns of `columns` the source reads as
    /// `NULL` (`omit_columns`, see `omit.rs`).
    #[serde(default)]
    pub(crate) omitted: Vec<OmittedColumn>,
}

fn default_kind() -> String {
    "table".to_string()
}

/// Item kinds this build can stream. Kept next to [`ItemMeta`] because both
/// sides read it: the source to pick the COPY shape, the destination to refuse
/// a plan written by a newer build (I-FAILCLOSED).
pub(crate) const DATA_ITEM_KINDS: [&str; 3] = ["table", "extension_config", PARTIAL_TABLE];

/// Stream every data-bearing item of `plan` into `sink`. Does NOT close the sink
/// (the session calls `finish` once all items are done).
pub async fn stream_out(
    pool: &SourcePool,
    plan: &BackupPlan,
    sink: &mut dyn ChunkSink,
) -> Result<()> {
    for item in &plan.items {
        if !DATA_ITEM_KINDS.contains(&item.kind.as_str()) {
            continue;
        }
        let meta: ItemMeta = serde_json::from_value(item.meta.clone()).map_err(|e| {
            BackupError::phase(
                Phase::Transfer,
                format!("bad item meta '{}': {e}", item.name),
            )
        })?;

        // One pooled connection per database, reused across the consecutive
        // items of that database (the plan lists items grouped by database).
        // The guard covers exactly one `COPY` and is dropped before the next
        // item asks the pool again.
        let conn = pool.get(Some(&meta.database)).await?;
        let copy_sql = copy_out_sql(&meta);
        let stream = conn.client.copy_out(&copy_sql).await.map_err(|e| {
            BackupError::phase_src(Phase::Transfer, format!("copy_out {}", item.name), e)
        })?;
        // `tokio_postgres::Error` displays a server error as the bare words
        // "db error": the SQLSTATE and message ("No space left on device")
        // are only reachable through `as_db_error`.
        let name = item.name.clone();
        let stream = futures_util::TryStreamExt::map_err(stream, move |e| {
            format!("{name}: {}", describe_pg_error(&e))
        });
        copy_stream_to_sink(item.id, stream, sink).await?;
    }
    Ok(())
}

/// Build the binary `COPY … TO STDOUT` statement for an item. Uses an explicit
/// column list (so it matches the destination's `COPY … FROM STDIN` column list)
/// unless none were captured. A partial table's omitted columns are read as
/// `NULL`: their values never leave the source.
fn copy_out_sql(meta: &ItemMeta) -> String {
    copy_sql(meta, (None, None), true)
}

/// The destination's read-back of an item, or of the heap blocks `[from, to)`
/// of a large table (`readback.rs`). It reads every column as it is stored —
/// an omitted one too, so the read-back proves the restored column holds the
/// `NULL`s that arrived. An open bound reads to the end of the heap, so ranges
/// whose outer bounds are open cover every row once, whatever the heap's size.
/// An extension's configuration rows are never split, and ignore `blocks`.
pub(crate) fn copy_out_sql_in(meta: &ItemMeta, blocks: (Option<u64>, Option<u64>)) -> String {
    copy_sql(meta, blocks, false)
}

/// `omit`: read a partial table's omitted columns as `NULL` (the source), or
/// as stored (the read-back). A binary `COPY` sends a `NULL` as a field of
/// length -1 whatever its type, so both read the same bytes for a restored
/// column that holds only `NULL`s.
fn copy_sql(meta: &ItemMeta, blocks: (Option<u64>, Option<u64>), omit: bool) -> String {
    let qual = quote_qualified(&meta.schema, &meta.table);
    let within = [
        blocks.0.map(|from| format!("ctid >= '({from},0)'::tid")),
        blocks.1.map(|to| format!("ctid < '({to},0)'::tid")),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>();
    let within = if within.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", within.join(" AND "))
    };
    if meta.kind == "extension_config" {
        // The relation belongs to the extension and is recreated by `CREATE
        // EXTENSION`, so only the rows matching the registered condition are
        // data. `extcondition` already carries its own `WHERE`, and the column
        // list is the extension's, identical on both sides — so `SELECT *`
        // matches the destination's column-less `COPY … FROM STDIN`.
        let cond = meta
            .condition
            .as_deref()
            .map(|c| format!(" {c}"))
            .unwrap_or_default();
        return format!("COPY (SELECT * FROM {qual}{cond}) TO STDOUT (FORMAT binary)");
    }
    if meta.columns.is_empty() {
        // A table with no COPY-able columns (`CREATE TABLE t ();`) still has
        // rows and can still be a classic-inheritance parent. `COPY t TO` has no
        // `ONLY` form, so the parent's item silently streamed its children's
        // rows too and the restore duplicated them into the parent — the
        // read-back then failed with an integrity error on a perfectly legal
        // source. `SELECT` with an empty select list is the zero-column
        // counterpart of the column list below and matches the destination's
        // column-less `COPY … FROM STDIN`.
        let only = if meta.only { "ONLY " } else { "" };
        format!("COPY (SELECT FROM {only}{qual}{within}) TO STDOUT (FORMAT binary)")
    } else {
        let omitted = |column: &String| {
            omit && meta.kind == PARTIAL_TABLE && meta.omitted.iter().any(|o| o.name == *column)
        };
        let cols = meta
            .columns
            .iter()
            .map(|c| {
                if omitted(c) {
                    format!("NULL AS {}", quote_ident(c))
                } else {
                    quote_ident(c)
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        // `ONLY` for an inheritance parent; never for a partitioned one, whose
        // rows live entirely in its partitions.
        let only = if meta.only { "ONLY " } else { "" };
        // No `ORDER BY`: rows leave in heap order. A sort would be a blocking
        // operation that spills the whole table to the source's `pgsql_tmp`
        // before the first byte — on a table of documents that is a full disk.
        // The destination read-back compares an order-independent commitment
        // over the rows (`rowset.rs`), not the streamed bytes.
        format!("COPY (SELECT {cols} FROM {only}{qual}{within}) TO STDOUT (FORMAT binary)")
    }
}

/// Re-chunk a byte stream into ≤ `CHUNK_SIZE` pieces, push each to `sink` with a
/// running offset, hash the whole item, and emit `finish_item`. Returns the total
/// byte count. Generic over the stream so it is unit-testable without a live DB.
async fn copy_stream_to_sink<E, St>(
    item_id: u32,
    stream: St,
    sink: &mut dyn ChunkSink,
) -> Result<u64>
where
    St: Stream<Item = std::result::Result<Bytes, E>>,
    E: std::fmt::Display,
{
    use futures_util::StreamExt;

    tokio::pin!(stream);
    let mut buf: Vec<u8> = Vec::with_capacity(CHUNK_SIZE);
    let mut offset: u64 = 0;
    let mut hasher = blake3::Hasher::new();

    while let Some(frame) = stream.next().await {
        let bytes =
            frame.map_err(|e| BackupError::phase(Phase::Transfer, format!("copy_out: {e}")))?;
        buf.extend_from_slice(&bytes);
        while buf.len() >= CHUNK_SIZE {
            // Send from the buffer itself, then shift out what was sent: a
            // `drain(..).collect()` copied every MiB into a fresh allocation.
            let chunk = &buf[..CHUNK_SIZE];
            hasher.update(chunk);
            sink.send_chunk(item_id, offset, chunk).await?;
            buf.drain(..CHUNK_SIZE);
            offset += CHUNK_SIZE as u64;
        }
    }
    if !buf.is_empty() {
        hasher.update(&buf);
        sink.send_chunk(item_id, offset, &buf).await?;
        offset += buf.len() as u64;
    }
    let digest = hasher.finalize().to_hex().to_string();
    sink.finish_item(item_id, offset, &digest).await?;
    Ok(offset)
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;

    #[derive(Default)]
    struct RecordingSink {
        chunks: Vec<(u32, u64, Vec<u8>)>,
        finished: Vec<(u32, u64, String)>,
        closed: bool,
    }

    #[async_trait]
    impl ChunkSink for RecordingSink {
        async fn send_chunk(&mut self, item_id: u32, offset: u64, data: &[u8]) -> Result<()> {
            self.chunks.push((item_id, offset, data.to_vec()));
            Ok(())
        }
        async fn finish_item(&mut self, item_id: u32, total: u64, blake3: &str) -> Result<()> {
            self.finished.push((item_id, total, blake3.to_string()));
            Ok(())
        }
        async fn finish(&mut self) -> Result<()> {
            self.closed = true;
            Ok(())
        }
    }

    #[test]
    fn copy_sql_with_and_without_columns() {
        let m = ItemMeta {
            kind: "table".into(),
            database: "d".into(),
            schema: "app".into(),
            table: "accounts".into(),
            columns: vec!["id".into(), "email".into()],
            only: false,
            condition: None,
            expected_rows: None,
            omitted: Vec::new(),
        };
        assert_eq!(
            copy_out_sql(&m),
            "COPY (SELECT \"id\", \"email\" FROM \"app\".\"accounts\") TO STDOUT (FORMAT binary)"
        );
        let m2 = ItemMeta {
            columns: vec![],
            ..m
        };
        assert_eq!(
            copy_out_sql(&m2),
            "COPY (SELECT FROM \"app\".\"accounts\") TO STDOUT (FORMAT binary)"
        );
    }

    /// The `ONLY` rule holds for a table with no COPY-able columns too. A
    /// zero-column inheritance parent read without it streams its children's
    /// rows as its own, and the restore duplicates them into the parent.
    #[test]
    fn a_zero_column_inheritance_parent_is_still_read_with_only() {
        let m = ItemMeta {
            kind: "table".into(),
            database: "d".into(),
            schema: "app".into(),
            table: "marker".into(),
            columns: vec![],
            only: true,
            condition: None,
            expected_rows: None,
            omitted: Vec::new(),
        };
        assert_eq!(
            copy_out_sql(&m),
            "COPY (SELECT FROM ONLY \"app\".\"marker\") TO STDOUT (FORMAT binary)"
        );
    }

    /// An extension configuration table streams the rows matching the condition
    /// the extension registered, and nothing else: the relation itself is
    /// recreated by `CREATE EXTENSION` on the destination.
    #[test]
    fn extension_config_item_streams_conditioned_rows() {
        let m = ItemMeta {
            kind: "extension_config".into(),
            database: "d".into(),
            schema: "s".into(),
            table: "t".into(),
            columns: vec![],
            only: false,
            condition: Some("WHERE k >= 1000".into()),
            expected_rows: None,
            omitted: Vec::new(),
        };
        assert_eq!(
            copy_out_sql(&m),
            "COPY (SELECT * FROM \"s\".\"t\" WHERE k >= 1000) TO STDOUT (FORMAT binary)"
        );
        // No condition registered: the whole relation is configuration data.
        let all = ItemMeta {
            condition: None,
            ..m
        };
        assert_eq!(
            copy_out_sql(&all),
            "COPY (SELECT * FROM \"s\".\"t\") TO STDOUT (FORMAT binary)"
        );
    }

    /// An inheritance parent must be read with `ONLY`: a plain `SELECT` on it
    /// expands into its children, whose rows are already their own items.
    #[test]
    fn an_inheritance_parent_is_read_with_only() {
        let m = ItemMeta {
            kind: "table".into(),
            database: "d".into(),
            schema: "app".into(),
            table: "log".into(),
            columns: vec!["id".into()],
            only: true,
            condition: None,
            expected_rows: None,
            omitted: Vec::new(),
        };
        assert_eq!(
            copy_out_sql(&m),
            "COPY (SELECT \"id\" FROM ONLY \"app\".\"log\") TO STDOUT (FORMAT binary)"
        );
    }

    /// A partial table's source read sends `NULL` in an omitted column's
    /// place, keeping the column list the destination loads with; its
    /// read-back reads the column as restored. Only a partial table omits:
    /// a `table` item never does, whatever its meta says.
    #[test]
    fn a_partial_table_is_read_without_its_omitted_columns_and_read_back_whole() {
        let m = ItemMeta {
            kind: PARTIAL_TABLE.into(),
            database: "d".into(),
            schema: "public".into(),
            table: "files".into(),
            columns: vec!["id".into(), "content".into(), "name".into()],
            only: false,
            condition: None,
            expected_rows: None,
            omitted: vec![OmittedColumn {
                name: "content".into(),
                values: 2,
                bytes: 10,
            }],
        };
        assert_eq!(
            copy_out_sql(&m),
            "COPY (SELECT \"id\", NULL AS \"content\", \"name\" FROM \"public\".\"files\") \
             TO STDOUT (FORMAT binary)"
        );
        assert_eq!(
            copy_out_sql_in(&m, (Some(8), None)),
            "COPY (SELECT \"id\", \"content\", \"name\" FROM \"public\".\"files\" \
             WHERE ctid >= '(8,0)'::tid) TO STDOUT (FORMAT binary)"
        );
        let table = ItemMeta {
            kind: "table".into(),
            ..m
        };
        assert!(!copy_out_sql(&table).contains("NULL"));
    }

    /// Every shape `copy_out_sql` builds passes the read-only guard, with
    /// column names that are SQL keywords and function names.
    #[test]
    fn every_copy_shape_passes_the_read_only_guard() {
        let meta = |kind: &str, columns: &[&str], only: bool, condition: Option<&str>| ItemMeta {
            kind: kind.into(),
            database: "d".into(),
            schema: "app".into(),
            table: "t".into(),
            columns: columns.iter().map(|c| c.to_string()).collect(),
            only,
            condition: condition.map(str::to_string),
            expected_rows: None,
            omitted: Vec::new(),
        };
        let columns = ["id", "delete", "md5", "set_config"];
        let shapes = [
            meta("table", &columns, false, None),
            meta("table", &columns, true, None),
            meta("table", &[], false, None),
            meta("table", &[], true, None),
            meta("extension_config", &[], false, Some("WHERE k >= 1000")),
            meta("extension_config", &[], false, None),
            // PostGIS registers `spatial_ref_sys` with a condition of this shape.
            meta(
                "extension_config",
                &[],
                false,
                Some("WHERE NOT (srid BETWEEN 2000 AND 2217 OR srid BETWEEN 2219 AND 2220)"),
            ),
        ];
        let partial = ItemMeta {
            kind: PARTIAL_TABLE.into(),
            omitted: vec![OmittedColumn {
                name: "set_config".into(),
                values: 1,
                bytes: 1,
            }],
            ..meta("table", &columns, true, None)
        };
        for meta in shapes.iter().chain([&partial]) {
            for sql in [
                copy_out_sql(meta),
                copy_out_sql_in(meta, (Some(1), Some(2))),
            ] {
                assert!(
                    crate::connect::guard_read_only(&sql).is_ok(),
                    "refused: {sql}"
                );
            }
        }
        assert!(copy_out_sql(&partial).contains("NULL AS \"set_config\""));
        // A registered condition is the extension's own SQL, evaluated by the
        // backup role: one that calls a function outside the allowlist is
        // refused, naming it, rather than run (documented in POSTGRES.md).
        let calling = meta(
            "extension_config",
            &[],
            false,
            Some("WHERE lower(name) <> 'default'"),
        );
        let refused = crate::connect::guard_read_only(&copy_out_sql(&calling))
            .expect_err("an unlisted function in a condition is refused");
        assert!(refused.to_string().contains("LOWER"), "{refused}");
    }

    #[tokio::test]
    async fn chunks_split_offsets_and_hash() {
        let big = vec![7u8; 2_500_000];
        let small = vec![9u8; 10];
        let mut expected = big.clone();
        expected.extend_from_slice(&small);

        let frames: Vec<std::result::Result<Bytes, std::io::Error>> =
            vec![Ok(Bytes::from(big)), Ok(Bytes::from(small))];
        let mut sink = RecordingSink::default();
        let total = copy_stream_to_sink(5, futures_util::stream::iter(frames), &mut sink)
            .await
            .expect("stream");

        assert_eq!(total, 2_500_010);
        let sizes: Vec<usize> = sink.chunks.iter().map(|c| c.2.len()).collect();
        assert_eq!(
            sizes,
            vec![CHUNK_SIZE, CHUNK_SIZE, 2_500_010 - 2 * CHUNK_SIZE]
        );
        let offsets: Vec<u64> = sink.chunks.iter().map(|c| c.1).collect();
        assert_eq!(offsets, vec![0, CHUNK_SIZE as u64, 2 * CHUNK_SIZE as u64]);
        assert!(sink.chunks.iter().all(|c| c.0 == 5));

        let mut got = Vec::new();
        for c in &sink.chunks {
            got.extend_from_slice(&c.2);
        }
        assert_eq!(got, expected, "reassembled bytes must equal the input");

        assert_eq!(sink.finished.len(), 1);
        assert_eq!(sink.finished[0].0, 5);
        assert_eq!(sink.finished[0].1, 2_500_010);
        assert_eq!(sink.finished[0].2, rb_core::wire::blake3_hex(&expected));
        assert!(!sink.closed, "stream_out must not close the sink");
    }

    #[tokio::test]
    async fn empty_stream_finishes_item_with_zero() {
        let frames: Vec<std::result::Result<Bytes, std::io::Error>> = vec![];
        let mut sink = RecordingSink::default();
        let total = copy_stream_to_sink(1, futures_util::stream::iter(frames), &mut sink)
            .await
            .expect("stream");
        assert_eq!(total, 0);
        assert!(sink.chunks.is_empty());
        assert_eq!(sink.finished[0].0, 1);
        assert_eq!(sink.finished[0].1, 0);
        assert_eq!(sink.finished[0].2, rb_core::wire::blake3_hex(&[]));
    }
}
