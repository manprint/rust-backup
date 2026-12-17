//! Progressive segmentation (1.7.0): the source's one listing, cut into
//! segments while it is still running.
//!
//! A segmented run used to list the whole bucket to lay the run out, then list
//! each segment again before planning it: on a bucket of a million objects the
//! first byte left after the whole listing, and every segment paid a listing of
//! its own on top. Here one listing runs in the background, and every segment
//! it closes is handed over at once, with its entries: the first segment can
//! be transferred while the rest of the bucket is still being listed, and its
//! plan is built from those entries rather than from a second listing.
//!
//! The cut follows the rules of a laid-out run exactly — at most
//! `per_segment` objects or `budget` plan bytes per segment, and a listing that
//! ends within one plan is not segmented at all — so a run is cut where it
//! always was. The listing is held back by the channel it feeds: it runs at
//! most a segment ahead of the run, and memory stays bounded whatever the size
//! of the bucket.
//!
//! The run fingerprint is hashed as the listing streams past, exactly as
//! `S3Source::scan_listing` hashes it, and handed over with each segment for
//! the segments up to it, so a later listing of the same key range measures
//! the same value. Nothing here touches the bucket: the listing comes in as a
//! stream, so this file is pure and is tested on its own.

use futures_util::stream::{BoxStream, StreamExt};
use tokio::sync::mpsc;

use rb_core::error::{BackupError, Phase, Result};

use crate::listing::Listed;

/// The domain tag every run fingerprint of a bucket starts with — shared with
/// `S3Source::scan_listing`, which measures the same value again.
pub(crate) const RUN_FINGERPRINT_TAG: &[u8] = b"rust-backup/s3-run-fingerprint/v1\n";

/// One listing entry as the run fingerprint commits to it.
pub(crate) fn fingerprint_line(object: &Listed) -> String {
    format!(
        "{}\t{}\t{}\t{}\n",
        object.key, object.size, object.e_tag, object.last_modified
    )
}

/// The run fingerprint of what `hasher` has seen, closed with the bucket's
/// canonical policy bytes.
pub(crate) fn close_fingerprint(hasher: &blake3::Hasher, policy: &[u8]) -> String {
    let mut hasher = hasher.clone();
    hasher.update(b"\npolicy:");
    hasher.update(policy);
    hasher.finalize().to_hex().to_string()
}

/// How a listing is cut: the rules of a laid-out run.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Rules {
    /// Objects a segment holds at most.
    pub(crate) per_segment: usize,
    /// The most objects a run that is not segmented may hold.
    pub(crate) single_plan: usize,
    /// Plan bytes a segment may fill before it is cut, and the whole run
    /// before it must be segmented.
    pub(crate) budget: u64,
    /// The fixed share of an object's plan bytes, beside twice its key.
    pub(crate) object_cost: u64,
}

impl Rules {
    fn cost(&self, object: &Listed) -> u64 {
        2 * object.key.len() as u64 + self.object_cost
    }
}

/// One segment the listing closed.
#[derive(Debug)]
pub(crate) struct Cut {
    /// Its objects, in key order.
    pub(crate) entries: Vec<Listed>,
    /// The full key that closes it; `None` on the last segment, which is
    /// open-ended.
    pub(crate) upto: Option<String>,
    /// The listing ended with it.
    pub(crate) last: bool,
    /// Objects listed through it.
    pub(crate) items_through: u64,
    /// Object bytes listed through it.
    pub(crate) bytes_through: u64,
    /// The run fingerprint of every object listed through it.
    pub(crate) fingerprint_through: String,
}

/// What the listing hands over.
#[derive(Debug)]
pub(crate) enum Feed {
    /// The listing ended within one plan: the run is not segmented, and these
    /// are all of its objects.
    Single(Vec<Listed>),
    /// The next segment of a segmented run.
    Segment(Cut),
}

/// Where the listing stands.
struct Cutter<'a> {
    rules: Rules,
    policy: &'a [u8],
    hasher: blake3::Hasher,
    count: u64,
    bytes: u64,
    total_cost: u64,
    /// The objects of the segment being filled.
    current: Vec<Listed>,
    cost: u64,
    /// A segment that is full, held until the listing shows whether any
    /// object follows it — whether it is the last.
    full: Option<Cut>,
    /// Whether the run is segmented. Until it is known, the closed segments
    /// are held: a listing that ends within one plan is one plan.
    segmented: bool,
    held: Vec<Cut>,
}

impl Cutter<'_> {
    /// Take in the next object. Returns the segments to hand over now.
    fn push(&mut self, object: Listed) -> Vec<Cut> {
        let mut ready = Vec::new();
        // An object follows the full segment: it is not the last.
        if let Some(full) = self.full.take() {
            if self.segmented {
                ready.push(full);
            } else {
                self.held.push(full);
            }
        }
        self.hasher.update(fingerprint_line(&object).as_bytes());
        self.count += 1;
        self.bytes = self.bytes.saturating_add(object.size);
        let cost = self.rules.cost(&object);
        self.cost = self.cost.saturating_add(cost);
        self.total_cost = self.total_cost.saturating_add(cost);
        self.current.push(object);
        if !self.segmented
            && (self.count > self.rules.single_plan as u64 || self.total_cost >= self.rules.budget)
        {
            self.segmented = true;
            ready.splice(0..0, std::mem::take(&mut self.held));
        }
        if self.current.len() >= self.rules.per_segment || self.cost >= self.rules.budget {
            let entries = std::mem::take(&mut self.current);
            self.cost = 0;
            self.full = Some(Cut {
                upto: entries.last().map(|object| object.key.clone()),
                entries,
                last: false,
                items_through: self.count,
                bytes_through: self.bytes,
                fingerprint_through: close_fingerprint(&self.hasher, self.policy),
            });
        }
        ready
    }

    /// The listing ended: what is left to hand over.
    fn finish(mut self) -> Vec<Feed> {
        if !self.segmented {
            let mut all: Vec<Listed> = Vec::new();
            for cut in self.held.drain(..).chain(self.full.take()) {
                all.extend(cut.entries);
            }
            all.append(&mut self.current);
            return vec![Feed::Single(all)];
        }
        let fingerprint_through = close_fingerprint(&self.hasher, self.policy);
        let last = match self.full.take() {
            Some(full) => Cut {
                upto: None,
                last: true,
                ..full
            },
            None => Cut {
                entries: std::mem::take(&mut self.current),
                upto: None,
                last: true,
                items_through: self.count,
                bytes_through: self.bytes,
                fingerprint_through,
            },
        };
        vec![Feed::Segment(last)]
    }
}

/// Cut `listing` by `rules` and hand what it closes to `feed`, until the
/// listing ends, fails — the error is handed over in its place — or the
/// receiving side goes away. `policy` is the bucket's canonical policy, which
/// closes every run fingerprint.
pub(crate) async fn cut(
    mut listing: BoxStream<'static, Result<Listed>>,
    rules: Rules,
    policy: Vec<u8>,
    bucket: String,
    phase: Phase,
    feed: mpsc::Sender<Result<Feed>>,
) {
    let rules = Rules {
        per_segment: rules.per_segment.max(1),
        ..rules
    };
    let mut hasher = blake3::Hasher::new();
    hasher.update(RUN_FINGERPRINT_TAG);
    let mut cutter = Cutter {
        rules,
        policy: &policy,
        hasher,
        count: 0,
        bytes: 0,
        total_cost: 0,
        current: Vec::new(),
        cost: 0,
        full: None,
        segmented: false,
        held: Vec::new(),
    };
    let mut previous: Option<String> = None;
    while let Some(object) = listing.next().await {
        let object = match object {
            Ok(object) => object,
            Err(error) => {
                let _ = feed.send(Err(error)).await;
                return;
            }
        };
        // The segments are key ranges, so the listing must come in key order
        // — as S3 and MinIO list a general-purpose bucket.
        if let Some(previous) = previous
            .as_deref()
            .filter(|previous| *previous >= object.key.as_str())
        {
            let _ = feed
                .send(Err(BackupError::phase(
                    phase,
                    format!(
                        "S3 bucket {bucket:?} lists {:?} after {previous:?}: the listing is not \
                         in key order, which a segmented run depends on",
                        object.key
                    ),
                )))
                .await;
            return;
        }
        previous = Some(object.key.clone());
        if cutter.count > 0 && cutter.count.is_multiple_of(100_000) {
            tracing::info!(listed = cutter.count, "S3 listing in progress");
        }
        for ready in cutter.push(object) {
            if feed.send(Ok(Feed::Segment(ready))).await.is_err() {
                return;
            }
        }
    }
    tracing::info!(
        bucket = %bucket,
        objects = cutter.count,
        bytes = cutter.bytes,
        "S3 listing complete"
    );
    for ready in cutter.finish() {
        if feed.send(Ok(ready)).await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object(key: &str, size: u64) -> Listed {
        Listed {
            key: key.into(),
            size,
            e_tag: format!("\"{key}\""),
            last_modified: "1.0".into(),
            storage_class: Some("STANDARD".into()),
        }
    }

    fn rules(per_segment: usize, single_plan: usize) -> Rules {
        Rules {
            per_segment,
            single_plan,
            budget: u64::MAX,
            object_cost: 512,
        }
    }

    async fn run(objects: Vec<Result<Listed>>, rules: Rules) -> Vec<Result<Feed>> {
        let (tx, mut rx) = mpsc::channel(1);
        let task = tokio::spawn(cut(
            futures_util::stream::iter(objects).boxed(),
            rules,
            b"{}".to_vec(),
            "bucket".into(),
            Phase::Analyze,
            tx,
        ));
        let mut out = Vec::new();
        while let Some(feed) = rx.recv().await {
            out.push(feed);
        }
        task.await.unwrap();
        out
    }

    fn keys(n: usize) -> Vec<Result<Listed>> {
        (0..n)
            .map(|i| Ok(object(&format!("k{i:03}"), i as u64)))
            .collect()
    }

    /// The fingerprint `scan_listing` computes over the same objects.
    fn scan_fingerprint(objects: &[Listed]) -> String {
        let mut hasher = blake3::Hasher::new();
        hasher.update(RUN_FINGERPRINT_TAG);
        for object in objects {
            hasher.update(fingerprint_line(object).as_bytes());
        }
        close_fingerprint(&hasher, b"{}")
    }

    #[tokio::test]
    async fn a_listing_within_one_plan_is_not_segmented() {
        for n in [0, 1, 5, 10] {
            let out = run(keys(n), rules(4, 10)).await;
            assert_eq!(out.len(), 1, "{n} objects");
            match out.into_iter().next().unwrap().unwrap() {
                Feed::Single(all) => assert_eq!(all.len(), n),
                Feed::Segment(_) => panic!("{n} objects were segmented"),
            }
        }
    }

    #[tokio::test]
    async fn a_larger_listing_is_cut_as_a_laid_out_run_is() {
        let all: Vec<Listed> = keys(11).into_iter().map(Result::unwrap).collect();
        let out = run(keys(11), rules(4, 10)).await;
        let cuts: Vec<Cut> = out
            .into_iter()
            .map(|feed| match feed.unwrap() {
                Feed::Segment(cut) => cut,
                Feed::Single(_) => panic!("not segmented"),
            })
            .collect();
        assert_eq!(cuts.len(), 3);
        let sizes: Vec<usize> = cuts.iter().map(|cut| cut.entries.len()).collect();
        assert_eq!(sizes, [4, 4, 3]);
        assert_eq!(cuts[0].upto.as_deref(), Some("k003"));
        assert_eq!(cuts[1].upto.as_deref(), Some("k007"));
        assert_eq!(cuts[2].upto, None);
        assert_eq!(
            cuts.iter().map(|cut| cut.last).collect::<Vec<_>>(),
            [false, false, true]
        );
        assert_eq!(cuts[1].items_through, 8);
        assert_eq!(cuts[2].items_through, 11);
        assert_eq!(cuts[2].bytes_through, (0..11).sum::<u64>());
        // Each fingerprint is the one a listing of the keys through the
        // segment measures; the last is the whole run's.
        assert_eq!(cuts[0].fingerprint_through, scan_fingerprint(&all[..4]));
        assert_eq!(cuts[1].fingerprint_through, scan_fingerprint(&all[..8]));
        assert_eq!(cuts[2].fingerprint_through, scan_fingerprint(&all));
    }

    /// A segment that fills exactly as the listing ends is the last one: no
    /// empty segment follows it.
    #[tokio::test]
    async fn a_full_last_segment_is_marked_last() {
        let all: Vec<Listed> = keys(8).into_iter().map(Result::unwrap).collect();
        let out = run(keys(8), rules(4, 4)).await;
        let cuts: Vec<Cut> = out
            .into_iter()
            .map(|feed| match feed.unwrap() {
                Feed::Segment(cut) => cut,
                Feed::Single(_) => panic!("not segmented"),
            })
            .collect();
        assert_eq!(cuts.len(), 2);
        assert!(!cuts[0].last && cuts[1].last);
        assert_eq!(cuts[1].entries.len(), 4);
        assert_eq!(cuts[1].upto, None);
        assert_eq!(cuts[1].fingerprint_through, scan_fingerprint(&all));
    }

    /// The plan-byte budget cuts a segment, and segments the run, whatever the
    /// object count.
    #[tokio::test]
    async fn the_budget_cuts_like_the_count() {
        let budget = Rules {
            budget: 3 * (2 * 4 + 512),
            ..rules(1000, 1000)
        };
        let out = run(keys(7), budget).await;
        let sizes: Vec<usize> = out
            .into_iter()
            .map(|feed| match feed.unwrap() {
                Feed::Segment(cut) => cut.entries.len(),
                Feed::Single(_) => panic!("not segmented"),
            })
            .collect();
        assert_eq!(sizes, [3, 3, 1]);
    }

    #[tokio::test]
    async fn a_listing_out_of_key_order_is_refused() {
        let mut objects = keys(3);
        objects.push(Ok(object("k001x", 1)));
        objects.swap(1, 3);
        let out = run(objects, rules(2, 2)).await;
        let error = out
            .into_iter()
            .find_map(|feed| feed.err())
            .expect("refused");
        assert!(error.to_string().contains("not in key order"), "{error}");
    }

    #[tokio::test]
    async fn a_listing_error_is_handed_over_in_place() {
        let mut objects = keys(5);
        objects.push(Err(BackupError::phase(Phase::Analyze, "listing broke")));
        let out = run(objects, rules(2, 2)).await;
        let last = out.last().expect("something").as_ref().expect_err("error");
        assert!(last.to_string().contains("listing broke"));
        // The two segments closed before the error came first.
        assert_eq!(out.iter().filter(|feed| feed.is_ok()).count(), 2);
    }

    /// The listing waits on the run: with nobody taking segments, it stops a
    /// segment or two ahead instead of listing the whole bucket into memory.
    #[tokio::test]
    async fn the_listing_runs_at_most_a_segment_ahead() {
        let pulled = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = pulled.clone();
        let listing = futures_util::stream::iter(0..10_000)
            .map(move |i| {
                counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Ok(object(&format!("k{i:05}"), 1))
            })
            .boxed();
        let (tx, mut rx) = mpsc::channel(1);
        let task = tokio::spawn(cut(
            listing,
            rules(10, 10),
            Vec::new(),
            "bucket".into(),
            Phase::Analyze,
            tx,
        ));
        let first = rx.recv().await.unwrap().unwrap();
        assert!(matches!(first, Feed::Segment(_)));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let listed = pulled.load(std::sync::atomic::Ordering::Relaxed);
        assert!(
            listed <= 50,
            "listed {listed} objects with one segment taken"
        );
        drop(rx);
        task.await.unwrap();
    }
}
