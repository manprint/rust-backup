//! The destination's read-back of the restored tables, over several
//! connections.
//!
//! Every restored item is read back with the same binary `COPY` the source
//! streamed it with and folded into its order-independent row commitment
//! (`rowset.rs`), which must equal the commitment of the bytes that arrived.
//! One table after another on one connection, a cluster whose size is one
//! large table spent the whole read-back on it while every other connection
//! stayed idle. Here the items of a database are read by up to `verify_jobs`
//! connections at once, largest first; on PostgreSQL 14+ a table over
//! [`immutability::audit_chunk_bytes`] is read in `ctid` block ranges, exactly
//! as the source's immutability audit splits it. The commitment is a sum, so
//! the parts of a table merge into the commitment one read of the whole table
//! yields ([`RowSet::merge`]), whichever connection read which part.
//!
//! The read-back pool is read-only (`ReadOnlyClient`): every statement passes
//! the same guard as a source read, and it only ever reaches the destination.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::StreamExt;

use rb_core::error::{BackupError, Phase, Result};
use rb_core::plan::BackupPlan;
use rb_core::progress::Progress;

use crate::connect::{describe_pg_error, ReadOnlyClient, SourcePool};
use crate::immutability::{self, HeapLayout};
use crate::rowset::{RowSet, RowSetHasher, RowSetVerifier};
use crate::source::{copy_out_sql_in, ItemMeta, DATA_ITEM_KINDS};

/// The default connections per database the read-back reads with.
pub const DEFAULT_VERIFY_JOBS: u32 = 4;
/// The most connections a read-back may be asked for.
pub const MAX_VERIFY_JOBS: u32 = 64;

/// Validate the `verify_jobs` parameter and apply the default.
pub(crate) fn verify_jobs(requested: Option<u32>) -> Result<usize> {
    match requested {
        None => Ok(DEFAULT_VERIFY_JOBS as usize),
        Some(jobs) if (1..=MAX_VERIFY_JOBS).contains(&jobs) => Ok(jobs as usize),
        Some(jobs) => Err(BackupError::Config(format!(
            "verify_jobs={jobs} is outside the supported range 1..={MAX_VERIFY_JOBS}"
        ))),
    }
}

/// One read-back query: an item, or one block range of it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Unit {
    item_id: u32,
    name: String,
    sql: String,
    /// Estimated bytes, to schedule the largest first.
    bytes: u64,
    /// One block range of a table split into several.
    part: bool,
}

/// One data item of the plan, with its `COPY` descriptor.
struct DataItem {
    id: u32,
    name: String,
    meta: ItemMeta,
    bytes: u64,
}

/// Read every data item of `plan` back from the destination and hand each
/// item's commitment to `verifier`, in plan order.
pub(crate) async fn read_back(
    pool: &SourcePool,
    plan: &BackupPlan,
    jobs: usize,
    verifier: &mut RowSetVerifier,
) -> Result<()> {
    // Items grouped by database, in plan order: one database's readers are
    // closed before the next database's open.
    let mut databases: Vec<(String, Vec<DataItem>)> = Vec::new();
    for item in &plan.items {
        if !DATA_ITEM_KINDS.contains(&item.kind.as_str()) {
            continue;
        }
        let meta: ItemMeta = serde_json::from_value(item.meta.clone()).map_err(|e| {
            BackupError::phase(Phase::Verify, format!("bad item meta '{}': {e}", item.name))
        })?;
        let data = DataItem {
            id: item.id,
            name: item.name.clone(),
            bytes: item.estimated_bytes,
            meta,
        };
        match databases.last_mut() {
            Some((name, items)) if *name == data.meta.database => items.push(data),
            _ => databases.push((data.meta.database.clone(), vec![data])),
        }
    }
    let progress = rb_core::progress::current();
    let mut parts: BTreeMap<u32, Vec<RowSet>> = BTreeMap::new();
    for (database, items) in &databases {
        for (item_id, rows) in read_database(pool, database, items, jobs, progress.as_ref()).await?
        {
            parts.entry(item_id).or_default().push(rows);
        }
    }
    for item in databases.iter().flat_map(|(_, items)| items) {
        let merged = RowSet::merge(parts.get(&item.id).map_or(&[][..], Vec::as_slice));
        verifier.verify_rows(item.id, merged)?;
    }
    Ok(())
}

/// Read one database's items over up to `jobs` connections: the pooled one,
/// plus `jobs - 1` readers of its own when there is work for them.
async fn read_database(
    pool: &SourcePool,
    database: &str,
    items: &[DataItem],
    jobs: usize,
    progress: Option<&Progress>,
) -> Result<Vec<(u32, RowSet)>> {
    let pooled = pool.get(Some(database)).await?;
    let heap = if jobs > 1 && pooled.server_major >= immutability::TID_RANGE_SCAN_MAJOR {
        Some(
            immutability::heap_layout(&pooled.client, database)
                .await
                .map_err(|e| {
                    BackupError::phase_src(
                        Phase::Verify,
                        format!("read the heap sizes of restored database {database}"),
                        e,
                    )
                })?,
        )
    } else {
        None
    };
    let units = units(items, heap.as_ref(), immutability::audit_chunk_bytes());
    let readers = jobs.min(units.len()).max(1);
    let split: std::collections::BTreeSet<u32> = units
        .iter()
        .filter(|unit| unit.part)
        .map(|unit| unit.item_id)
        .collect();
    tracing::info!(
        database,
        tables = items.len(),
        split = split.len(),
        reads = units.len(),
        connections = readers,
        "read-back of database {database}: {} table(s), {} of them split into block ranges, {} \
         read(s) over {readers} connection(s)",
        items.len(),
        split.len(),
        units.len(),
    );
    let mut extra = Vec::with_capacity(readers - 1);
    for _ in 1..readers {
        extra.push(pool.open_reader(database).await?);
    }
    let clients: Vec<&ReadOnlyClient> = std::iter::once(&pooled.client)
        .chain(extra.iter().map(|conn| &conn.client))
        .collect();
    // Largest first, taken by whichever reader is free: the long reads start
    // early and the short ones fill in around them.
    let next = AtomicUsize::new(0);
    let (units, next) = (&units, &next);
    let per_reader =
        futures_util::future::try_join_all(clients.into_iter().map(|client| async move {
            let mut out = Vec::new();
            loop {
                let index = next.fetch_add(1, Ordering::Relaxed);
                let Some(unit) = units.get(index) else {
                    break;
                };
                out.push((unit.item_id, read_unit(client, unit, progress).await?));
            }
            Ok::<_, BackupError>(out)
        }))
        .await?;
    Ok(per_reader.into_iter().flatten().collect())
}

/// One query's rows, folded as they stream: nothing is buffered beyond the
/// `COPY` frame being hashed (I-NOTEMP).
async fn read_unit(
    client: &ReadOnlyClient,
    unit: &Unit,
    progress: Option<&Progress>,
) -> Result<RowSet> {
    let failed = |error: String| {
        BackupError::phase(
            Phase::Verify,
            format!("read back restored PostgreSQL table data: {error}"),
        )
    };
    let stream = client
        .copy_out(&unit.sql)
        .await
        .map_err(|e| failed(format!("copy_out {}: {e}", unit.name)))?;
    futures_util::pin_mut!(stream);
    let mut hasher = RowSetHasher::new(Phase::Verify);
    while let Some(frame) = stream.next().await {
        let frame =
            frame.map_err(|e| failed(format!("{}: {}", unit.name, describe_pg_error(&e))))?;
        hasher.update(&frame)?;
        if let Some(progress) = progress {
            progress.work_bytes(frame.len() as u64);
        }
    }
    hasher.finish()
}

/// The read-back queries of one database, largest first. Only an ordinary
/// table, partial or not (`relkind = 'r'`, so with a heap of its own) that `heap` sizes over
/// `chunk_bytes` is split; a partitioned parent, an extension's configuration
/// rows and every item of a server before PostgreSQL 14 are read whole.
fn units(items: &[DataItem], heap: Option<&HeapLayout>, chunk_bytes: u64) -> Vec<Unit> {
    let mut units = Vec::with_capacity(items.len());
    for item in items {
        let qual = format!("{}.{}", item.meta.schema, item.meta.table);
        let ranges = match heap.and_then(|heap| {
            (item.meta.kind == "table" || item.meta.kind == crate::omit::PARTIAL_TABLE)
                .then(|| heap.bytes.get(&qual).map(|bytes| (heap, *bytes)))
                .flatten()
        }) {
            Some((heap, bytes)) => immutability::block_ranges(bytes, heap.block_size, chunk_bytes),
            None => vec![(None, None)],
        };
        let share = item.bytes / ranges.len() as u64;
        let part = ranges.len() > 1;
        for blocks in ranges {
            units.push(Unit {
                item_id: item.id,
                name: item.name.clone(),
                sql: copy_out_sql_in(&item.meta, blocks),
                bytes: share,
                part,
            });
        }
    }
    units.sort_by_key(|unit| std::cmp::Reverse(unit.bytes));
    units
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn item(id: u32, table: &str, kind: &str, bytes: u64) -> DataItem {
        DataItem {
            id,
            name: format!("d.app.{table}"),
            meta: ItemMeta {
                kind: kind.into(),
                database: "d".into(),
                schema: "app".into(),
                table: table.into(),
                columns: vec!["id".into()],
                only: false,
                condition: None,
                expected_rows: None,
                omitted: Vec::new(),
            },
            bytes,
        }
    }

    #[test]
    fn verify_jobs_default_and_bounds() {
        assert_eq!(verify_jobs(None).expect("default"), 4);
        assert_eq!(verify_jobs(Some(1)).expect("one"), 1);
        assert_eq!(verify_jobs(Some(64)).expect("max"), 64);
        assert!(verify_jobs(Some(0)).is_err());
        assert!(verify_jobs(Some(65)).is_err());
    }

    /// A large ordinary table is split into block ranges that cover it once;
    /// a small one, an extension's configuration and anything the heap does
    /// not size (a partitioned parent) are read whole. The largest go first.
    #[test]
    fn only_large_ordinary_tables_are_split_and_the_largest_go_first() {
        let items = [
            item(0, "small", "table", 10),
            item(1, "big", "table", 3000),
            item(2, "conf", "extension_config", 5000),
            item(3, "parent", "table", 9000),
        ];
        let heap = HeapLayout {
            block_size: 8192,
            bytes: HashMap::from([
                ("app.small".to_string(), 8192),
                ("app.big".to_string(), 3 * 8192 * 4),
                ("app.conf".to_string(), 1 << 30),
            ]),
        };
        let units = units(&items, Some(&heap), 4 * 8192);
        let of = |id: u32| units.iter().filter(|u| u.item_id == id).collect::<Vec<_>>();
        assert_eq!(of(0).len(), 1);
        assert_eq!(of(2).len(), 1, "extension configuration is never split");
        assert_eq!(
            of(3).len(),
            1,
            "a table the heap does not size is read whole"
        );
        let big = of(1);
        assert_eq!(big.len(), 3);
        assert!(big.iter().all(|unit| unit.part));
        assert!(units
            .iter()
            .filter(|unit| unit.item_id != 1)
            .all(|unit| !unit.part));
        assert!(big[0].sql.contains("ctid"), "{}", big[0].sql);
        assert!(
            units[0].item_id == 3 && units[1].item_id == 2,
            "largest first"
        );
        for unit in &units {
            assert!(
                crate::connect::guard_read_only(&unit.sql).is_ok(),
                "{}",
                unit.sql
            );
        }

        // Without a heap layout (one connection, or a server before 14).
        assert_eq!(units_without_heap(&items), 4);
    }

    fn units_without_heap(items: &[DataItem]) -> usize {
        units(items, None, 1).len()
    }
}
