//! Source-immutability fingerprint (plan Phase 3.6).
//!
//! [`fingerprint`] produces a stable digest of the source: a structural hash of
//! the introspected catalog (volatile size/count estimates normalized out, since
//! they drift without any user mutation) plus, per collection, the document
//! count and a complete content commitment, both from the same read. The
//! session captures it before and after every run and raises
//! `BackupError::SourceMutated` on any drift (I-IMMUT). All queries are reads.
//!
//! A collection's commitment is the wrapping 128-bit sum of one BLAKE3 per
//! document. `_id` is unique, so the set of documents is the collection, and a
//! sum does not depend on the order the documents arrive in: the collection is
//! read in storage order (a collection scan, no `_id` index walk), and a large
//! one is read in `_id` ranges by several readers at once. A capped
//! collection is the exception: its insertion order is state, so it is read in
//! `$natural` order by one reader and hashed in that order.
//!
//! The digest COMPOSITION is pure and unit-tested; the live reads are
//! exercised by the mongodb e2e (incl. the mid-transfer-abort case).

use mongodb::bson::{doc, Bson, Document};
use mongodb::options::{FindOptions, Hint};
use tokio::task::JoinSet;

use rb_core::error::{BackupError, Phase, Result};
use rb_core::progress::{self, Progress, Stage};
use rb_core::wire::blake3_hex;

use crate::connect::{read_order, ReadOnlyClient, ReadOnlyConnection};
use crate::introspect;
use crate::model::{MongoCollection, MongoPlanPayload};
use crate::MongoDbParams;

/// Snapshot the source fingerprint composes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceFingerprint {
    /// Hash of the structural catalog (estimates normalized out).
    pub catalog_hash: String,
    /// Per-collection exact doc count + complete content checksum.
    pub collections: Vec<CollStat>,
}

/// One collection's immutability evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollStat {
    /// `database.collection`.
    pub name: String,
    pub docs: i64,
    /// The content commitment, in hex: the order-independent sum, or for a
    /// capped collection the BLAKE3 of its documents in `$natural` order.
    pub checksum: String,
}

/// A collection is read in `_id` ranges from this estimated size on: 256 MiB.
const SPLIT_BYTES: u64 = 256 << 20;
/// Test-only hook: a smaller split size, so the e2e fixtures — kilobytes, not
/// gigabytes — exercise collections read in ranges. Read on the source only.
fn split_bytes() -> u64 {
    std::env::var("RUST_BACKUP_MONGO_TEST_AUDIT_SPLIT_BYTES")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .map_or(SPLIT_BYTES, |bytes| bytes.max(1))
}
/// At most this many ranges per collection.
const MAX_RANGES: u64 = 1024;
/// Sampled `_id`s per range, to place the split points evenly.
const SAMPLES_PER_RANGE: u64 = 20;

/// One read of the audit: a whole collection, or one `_id` range of it.
struct AuditUnit {
    database: String,
    collection: String,
    capped: bool,
    /// `[from, to)` in `_id` index order, either end open; `None` reads the
    /// whole collection in storage order.
    range: Option<(Option<Bson>, Option<Bson>)>,
    /// Estimated bytes, to start the largest reads first and to report
    /// progress.
    bytes: u64,
}

/// What one unit read.
enum Folded {
    /// Count and order-independent sum.
    Sum(i64, u128),
    /// Count and ordered digest (a capped collection).
    Ordered(i64, String),
}

/// Compute the source fingerprint (read-only) with up to `jobs` concurrent
/// reads, and return the catalog it introspected so the analysis can reuse
/// it.
pub async fn fingerprint(
    params: &MongoDbParams,
    jobs: usize,
) -> Result<(String, MongoPlanPayload)> {
    let conn = ReadOnlyConnection::connect(params).await?;
    let payload = introspect::introspect_with(&conn, params).await?;

    let mut normalized = payload.clone();
    normalize(&mut normalized);
    let catalog_hash = hash_catalog(&normalized);

    let mut units = Vec::new();
    for db in &payload.databases {
        for coll in &db.collections {
            units.extend(audit_units(&conn, &db.name, coll, jobs).await?);
        }
    }
    units.sort_by_key(|unit| std::cmp::Reverse(unit.bytes));

    // Each read runs as a task of its own, so documents are hashed on as many
    // cores as there are readers; at most `jobs` at a time, the largest first.
    // Dropping the set (an error) aborts the reads still running.
    let progress = audit_progress(&units, jobs);
    let jobs = jobs.max(1);
    let mut pending = units.into_iter();
    let mut running: JoinSet<Result<(String, Folded)>> = JoinSet::new();
    let mut folded = Vec::new();
    loop {
        while running.len() < jobs {
            let Some(unit) = pending.next() else {
                break;
            };
            let client = conn.client.clone();
            let progress = progress.clone();
            running.spawn(async move {
                let name = format!("{}.{}", unit.database, unit.collection);
                let read = read_unit(&client, &unit).await?;
                if let Some(progress) = progress {
                    progress.work_step();
                    progress.work_bytes(unit.bytes);
                }
                Ok((name, read))
            });
        }
        let Some(done) = running.join_next().await else {
            break;
        };
        folded.push(done.map_err(|error| {
            BackupError::phase(Phase::Analyze, format!("audit read task failed: {error}"))
        })??);
    }

    let mut sums: std::collections::BTreeMap<String, (i64, u128)> = Default::default();
    let mut collections = Vec::new();
    for (name, folded) in folded {
        match folded {
            Folded::Sum(docs, sum) => {
                let entry = sums.entry(name).or_insert((0, 0));
                entry.0 += docs;
                entry.1 = entry.1.wrapping_add(sum);
            }
            Folded::Ordered(docs, checksum) => collections.push(CollStat {
                name,
                docs,
                checksum,
            }),
        }
    }
    collections.extend(sums.into_iter().map(|(name, (docs, sum))| CollStat {
        name,
        docs,
        checksum: format!("{sum:032x}"),
    }));

    Ok((
        compose(&SourceFingerprint {
            catalog_hash,
            collections,
        }),
        payload,
    ))
}

/// The reads of one collection: one, or `_id` ranges when it is large, more
/// than one reader may read, and it can be split safely.
///
/// A capped collection is never split (its order is hashed). Neither is one
/// whose options name a clustered index: its documents live in the `_id`
/// order itself, and there is no separate `_id` index to bound a range with.
async fn audit_units(
    conn: &ReadOnlyConnection,
    database: &str,
    coll: &MongoCollection,
    jobs: usize,
) -> Result<Vec<AuditUnit>> {
    let capped = coll.is_capped();
    let clustered = coll
        .options
        .as_ref()
        .and_then(|options| options.get("clusteredIndex"))
        .is_some_and(|index| !index.is_null());
    let whole = || AuditUnit {
        database: database.to_string(),
        collection: coll.name.clone(),
        capped,
        range: None,
        bytes: coll.estimated_bytes,
    };
    let wanted = coll.estimated_bytes.div_ceil(split_bytes()).min(MAX_RANGES);
    if jobs <= 1 || capped || clustered || wanted < 2 {
        return Ok(vec![whole()]);
    }
    let samples = conn
        .client
        .database(database)
        .sample_ids(&coll.name, wanted * SAMPLES_PER_RANGE)
        .await
        .map_err(|e| {
            BackupError::phase_src(
                Phase::Analyze,
                format!("sample split points of {database}.{}", coll.name),
                e,
            )
        })?;
    let bounds = split_points(samples, wanted);
    if bounds.is_empty() {
        return Ok(vec![whole()]);
    }
    let share = coll.estimated_bytes / (bounds.len() as u64 + 1);
    let mut lower = None;
    let mut units = Vec::with_capacity(bounds.len() + 1);
    for bound in bounds.into_iter().map(Some).chain(std::iter::once(None)) {
        units.push(AuditUnit {
            database: database.to_string(),
            collection: coll.name.clone(),
            capped,
            range: Some((lower.clone(), bound.clone())),
            bytes: share,
        });
        lower = bound;
    }
    Ok(units)
}

/// Up to `wanted - 1` split points from `sorted` sampled `_id`s (already in
/// index order), evenly spaced and strictly increasing. The ranges between
/// them, with the first open below and the last open above, cover the whole
/// index whatever the sample was.
fn split_points(sorted: Vec<Bson>, wanted: u64) -> Vec<Bson> {
    let mut distinct: Vec<Bson> = Vec::with_capacity(sorted.len());
    for id in sorted {
        if distinct.last() != Some(&id) {
            distinct.push(id);
        }
    }
    let wanted = usize::try_from(wanted).unwrap_or(usize::MAX);
    if wanted < 2 || distinct.is_empty() {
        return Vec::new();
    }
    let step = distinct.len().div_ceil(wanted).max(1);
    distinct.into_iter().skip(step).step_by(step).collect()
}

/// Announce the audit's work on the run's progress line, when there is one.
fn audit_progress(units: &[AuditUnit], jobs: usize) -> Option<Progress> {
    let progress = progress::current()?;
    if progress.stage() != Stage::Auditing {
        return None;
    }
    let bytes: u64 = units.iter().map(|unit| unit.bytes).sum();
    progress.begin_work(
        Stage::Auditing,
        &format!(
            "hashing every document ({} reads, {jobs} at a time)",
            units.len()
        ),
        units.len() as u64,
        bytes,
    );
    Some(progress)
}

/// Read one unit and fold its documents.
async fn read_unit(client: &ReadOnlyClient, unit: &AuditUnit) -> Result<Folded> {
    let (db, coll) = (&unit.database, &unit.collection);
    let options = if unit.capped {
        read_order(true)
    } else {
        match &unit.range {
            None => FindOptions::builder()
                .hint(Hint::Keys(doc! { "$natural": 1 }))
                .no_cursor_timeout(true)
                .build(),
            Some((from, to)) => FindOptions::builder()
                .hint(Hint::Keys(doc! { "_id": 1 }))
                .min(from.clone().map(|id| doc! { "_id": id }))
                .max(to.clone().map(|id| doc! { "_id": id }))
                .no_cursor_timeout(true)
                .build(),
        }
    };
    let mut cursor = client
        .database(db)
        .find(coll, Document::new(), Some(options))
        .await
        .map_err(|e| BackupError::phase_src(Phase::Analyze, format!("scan {db}.{coll}"), e))?;

    let mut docs: i64 = 0;
    let mut sum: u128 = 0;
    let mut ordered = unit.capped.then(blake3::Hasher::new);
    while cursor
        .advance()
        .await
        .map_err(|e| BackupError::phase_src(Phase::Analyze, format!("read {db}.{coll}"), e))?
    {
        let bytes = cursor.current().as_bytes();
        match ordered.as_mut() {
            Some(hasher) => {
                hasher.update(bytes);
            }
            None => sum = sum.wrapping_add(document_hash(bytes)),
        }
        docs += 1;
    }
    Ok(match ordered {
        Some(hasher) => Folded::Ordered(docs, hasher.finalize().to_hex().to_string()),
        None => Folded::Sum(docs, sum),
    })
}

/// One document's term of the sum: the first 128 bits of its BLAKE3.
fn document_hash(bytes: &[u8]) -> u128 {
    let digest = blake3::hash(bytes);
    let mut head = [0_u8; 16];
    head.copy_from_slice(&digest.as_bytes()[..16]);
    u128::from_le_bytes(head)
}

/// Fold a snapshot into a single deterministic hex digest. Order-independent in
/// the collection list (sorted by name) so introspection ordering cannot
/// perturb it.
pub fn compose(snap: &SourceFingerprint) -> String {
    let mut colls = snap.collections.clone();
    colls.sort_by(|a, b| a.name.cmp(&b.name));

    let mut hasher = blake3::Hasher::new();
    hasher.update(b"rust-backup/mongo-fingerprint/v2\n");
    hasher.update(b"catalog:");
    hasher.update(snap.catalog_hash.as_bytes());
    for c in &colls {
        hasher.update(format!("\n{}|{}|{}", c.name, c.docs, c.checksum).as_bytes());
    }
    hasher.finalize().to_hex().to_string()
}

/// Zero out fields that drift without user mutation (size/count estimates) so
/// the structural hash reflects collections/options/indexes only.
fn normalize(p: &mut MongoPlanPayload) {
    for db in &mut p.databases {
        // The user probe is best-effort: `usersInfo` can fail transiently (an
        // election, a step-down, a momentary auth error) and then yields an
        // empty list. Hashing it made such a blip look like a source mutation —
        // the one error class documented as "must never happen" — on a source
        // nothing had touched. Users are never restored either, so they have no
        // business in the immutability digest.
        db.users.clear();
        for c in &mut db.collections {
            c.estimated_docs = 0;
            c.estimated_bytes = 0;
        }
    }
}

/// Hash the normalized catalog. `serde` serializes struct fields in a fixed
/// order, so this is deterministic.
fn hash_catalog(p: &MongoPlanPayload) -> String {
    let bytes = serde_json::to_vec(p).unwrap_or_default();
    blake3_hex(&bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snap() -> SourceFingerprint {
        SourceFingerprint {
            catalog_hash: "cat".to_string(),
            collections: vec![
                CollStat {
                    name: "d.b".to_string(),
                    docs: 2,
                    checksum: "y".to_string(),
                },
                CollStat {
                    name: "d.a".to_string(),
                    docs: 1,
                    checksum: "x".to_string(),
                },
            ],
        }
    }

    /// Split points are distinct, increasing, evenly spaced, and fewer than
    /// the ranges asked for; a sample with nothing to split yields none.
    #[test]
    fn split_points_are_distinct_and_evenly_spaced() {
        let ids: Vec<Bson> = (0..100).map(|i| Bson::Int32(i / 2)).collect();
        let points = split_points(ids, 5);
        assert_eq!(
            points,
            vec![
                Bson::Int32(10),
                Bson::Int32(20),
                Bson::Int32(30),
                Bson::Int32(40)
            ]
        );
        assert!(split_points(Vec::new(), 8).is_empty());
        assert!(split_points(vec![Bson::Int32(1)], 8).is_empty());
        assert!(split_points((0..10).map(Bson::Int32).collect(), 1).is_empty());
        let few = split_points((0..3).map(Bson::Int32).collect(), 8);
        assert_eq!(few, vec![Bson::Int32(1), Bson::Int32(2)]);
    }

    /// The sum over documents does not depend on the order they are read in,
    /// and any changed byte changes it.
    #[test]
    fn the_document_sum_is_order_independent_and_content_sensitive() {
        let docs: [&[u8]; 3] = [b"alpha", b"beta", b"gamma"];
        let forward = docs
            .iter()
            .fold(0_u128, |sum, doc| sum.wrapping_add(document_hash(doc)));
        let backward = docs
            .iter()
            .rev()
            .fold(0_u128, |sum, doc| sum.wrapping_add(document_hash(doc)));
        assert_eq!(forward, backward);
        let changed = [b"alpha".as_slice(), b"beta", b"gammb"]
            .iter()
            .fold(0_u128, |sum, doc| sum.wrapping_add(document_hash(doc)));
        assert_ne!(forward, changed);
    }

    #[test]
    fn compose_is_deterministic_and_order_independent() {
        let a = snap();
        let mut b = snap();
        b.collections.reverse();
        assert_eq!(compose(&a), compose(&b), "collection order must not matter");
        assert_eq!(compose(&a), compose(&a));
    }

    #[test]
    fn compose_changes_on_any_drift() {
        let base = compose(&snap());

        let mut more = snap();
        more.collections[0].docs += 1;
        assert_ne!(base, compose(&more), "doc count change must show");

        let mut content = snap();
        content.collections[0].checksum = "z".to_string();
        assert_ne!(base, compose(&content), "content change must show");

        let mut cat = snap();
        cat.catalog_hash = "cat2".to_string();
        assert_ne!(base, compose(&cat), "schema change must show");
    }

    #[test]
    fn normalize_zeroes_volatile_estimates() {
        let mut p = crate::model::test_fixture();
        assert_ne!(p.databases[0].collections[0].estimated_bytes, 0);
        assert_ne!(p.databases[0].collections[0].estimated_docs, 0);

        normalize(&mut p);
        assert_eq!(p.databases[0].collections[0].estimated_bytes, 0);
        assert_eq!(p.databases[0].collections[0].estimated_docs, 0);
    }

    #[test]
    fn catalog_hash_ignores_estimate_drift_but_not_structure() {
        let base = crate::model::test_fixture();
        let mut base_n = base.clone();
        normalize(&mut base_n);
        let h0 = hash_catalog(&base_n);

        // Estimate drift must NOT change the normalized hash.
        let mut drifted = base.clone();
        drifted.databases[0].collections[0].estimated_bytes += 4096;
        drifted.databases[0].collections[0].estimated_docs += 50;
        normalize(&mut drifted);
        assert_eq!(
            h0,
            hash_catalog(&drifted),
            "estimate drift must not change hash"
        );

        // A real structural change MUST change the hash.
        let mut renamed = base.clone();
        renamed.databases[0].collections[0].name = "renamed".to_string();
        normalize(&mut renamed);
        assert_ne!(h0, hash_catalog(&renamed), "schema change must change hash");
    }
}
