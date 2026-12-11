//! The S3 source: listing, fidelity checks, object streaming and the
//! fingerprint (plan § 4.4).
//!
//! Split out of `lib.rs` so that the whole read side of the module is one file
//! and the I-IMMUT lint (`scripts/source_readonly_lint.sh`) can assert that
//! nothing in it names a writing S3 operation. The type does the same job at
//! compile time: the only handle here is [`ReadOnlyS3`], which exposes the
//! seven read operations the source needs and no way to reach the client that
//! could `PutObject`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use aws_sdk_s3::operation::get_bucket_location::builders::GetBucketLocationFluentBuilder;
use aws_sdk_s3::operation::get_bucket_policy::builders::GetBucketPolicyFluentBuilder;
use aws_sdk_s3::operation::get_bucket_versioning::builders::GetBucketVersioningFluentBuilder;
use aws_sdk_s3::operation::get_object::builders::GetObjectFluentBuilder;
use aws_sdk_s3::operation::get_object_acl::builders::GetObjectAclFluentBuilder;
use aws_sdk_s3::operation::get_object_tagging::builders::GetObjectTaggingFluentBuilder;
use aws_sdk_s3::operation::head_object::builders::HeadObjectFluentBuilder;
use aws_sdk_s3::operation::list_objects_v2::builders::ListObjectsV2FluentBuilder;
use aws_sdk_s3::Client;
use futures_util::stream::FuturesOrdered;
use futures_util::stream::{self, StreamExt};
use tokio::io::AsyncRead;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use rb_core::channel::{ChunkSink, MAX_PLAN_ITEMS};
use rb_core::error::{BackupError, Phase, Result};
use rb_core::module::{segment_items, single_plan_items, SegmentLayout, Source};
use rb_core::plan::{BackupMode, BackupPlan, IntegritySpec, PlanItem, PLAN_FORMAT_VERSION};
use rb_core::wire::CHUNK_SIZE;

use crate::{
    acl_is_owner_only_full_control, canonical_policy_bytes, client, decode_plan, http_status,
    now_rfc3339, pipeline_permits, read_resuming, sdk_error, unsupported_object_features,
    AbortOnDrop, KeyRange, S3Object, S3Params, S3Plan, PIPELINE_BUDGET_KIB, PIPELINE_OBJECT_BYTES,
    REQUEST_CONCURRENCY,
};

/// The only handle the S3 source holds on the bucket it reads.
///
/// A newtype rather than a trait: the AWS SDK's fluent builders are concrete
/// types, so the wrapper hands each one back unchanged and simply has no method
/// for any writing operation — nothing that stores, removes, copies or
/// multipart-uploads an object, and nothing that changes a bucket. There is no
/// accessor for the inner client either, so the read side of this crate cannot
/// reach one (I-IMMUT, layer 1). The names of the operations it refuses are in
/// `scripts/source_readonly_lint.sh`, which greps this file for them.
///
/// `Clone` hands out another read-only handle on the same client (the SDK
/// client is reference-counted), for the transfer's read-ahead tasks.
#[derive(Clone)]
pub(crate) struct ReadOnlyS3 {
    inner: Client,
}

impl ReadOnlyS3 {
    pub(crate) fn new(inner: Client) -> Self {
        Self { inner }
    }

    pub(crate) fn list_objects_v2(&self) -> ListObjectsV2FluentBuilder {
        self.inner.list_objects_v2()
    }

    pub(crate) fn head_object(&self) -> HeadObjectFluentBuilder {
        self.inner.head_object()
    }

    pub(crate) fn get_object(&self) -> GetObjectFluentBuilder {
        self.inner.get_object()
    }

    pub(crate) fn get_object_tagging(&self) -> GetObjectTaggingFluentBuilder {
        self.inner.get_object_tagging()
    }

    pub(crate) fn get_object_acl(&self) -> GetObjectAclFluentBuilder {
        self.inner.get_object_acl()
    }

    pub(crate) fn get_bucket_policy(&self) -> GetBucketPolicyFluentBuilder {
        self.inner.get_bucket_policy()
    }

    pub(crate) fn get_bucket_versioning(&self) -> GetBucketVersioningFluentBuilder {
        self.inner.get_bucket_versioning()
    }

    /// Part of the read-only surface rather than of a call site: a read the
    /// wrapper does not expose is a read somebody would otherwise take from a
    /// raw client.
    #[allow(dead_code)]
    pub(crate) fn get_bucket_location(&self) -> GetBucketLocationFluentBuilder {
        self.inner.get_bucket_location()
    }
}

/// The S3 source. Owns the read-only handle every phase of the run uses.
pub(crate) struct S3Source {
    params: S3Params,
    s3: ReadOnlyS3,
    /// The bucket state the last fingerprint read, handed to the analysis
    /// that follows it.
    ///
    /// The session fingerprints the source and analyzes it straight after, and
    /// both need the same `ListObjectsV2` pages plus one `HeadObject` per key:
    /// reading them twice doubled the dominant pre-transfer cost of a large
    /// bucket. The plan is then also built from exactly the state the
    /// immutability baseline committed to. Every fingerprint still reads the
    /// bucket afresh — the post-run audit must never see a cached answer.
    baseline: Mutex<Option<BucketState>>,
    /// Whether the analysis has run. Until it has, a fingerprint also makes the
    /// analysis' per-object tag and ACL probes alongside each `HeadObject`
    /// (see [`BucketState::probes`]); the post-run fingerprint does not.
    analyzed: AtomicBool,
    /// Whether the "bucket policy not readable" warning was already printed:
    /// the policy is read up to three times per run.
    policy_warned: AtomicBool,
    /// The segments of a segmented run, as cut by the last layout.
    layout: Mutex<Option<Layout>>,
    /// The segment whose state its pre-transfer fingerprint read, handed to its
    /// analysis — the per-segment twin of `baseline`.
    segment_baseline: Mutex<Option<(u32, BucketState)>>,
    /// The segments analyzed so far: a segment's first fingerprint (before its
    /// transfer) also makes the tag and ACL probes, its second does not.
    analyzed_segments: Mutex<std::collections::BTreeSet<u32>>,
}

/// Plan bytes a segment may fill before it is cut, whatever its object count:
/// each object costs its key twice (the object and its stream item) and a
/// fixed share for its metadata. Far below the plan frame limit, so a bucket of
/// long keys still cuts into plans that travel.
const SEGMENT_PLAN_BUDGET: u64 = 64 << 20;
const OBJECT_PLAN_COST: u64 = 512;

/// How a run was cut: the full keys that close each segment but the last.
/// Segment `i` holds the keys `bounds[i - 1] < key <= bounds[i]`, the first
/// with no lower bound and the last with no upper one, so the segments cover
/// every key under the prefix exactly once — including one created after the
/// layout was read, which the run-level audit then reports.
struct Layout {
    bounds: Vec<String>,
    /// The bucket policy as the layout read it, carried by every segment.
    policy: Option<String>,
}

impl Layout {
    /// The full-key range of segment `index`.
    fn range(&self, index: u32) -> Result<KeyRange> {
        let index = index as usize;
        if index > self.bounds.len() {
            return Err(BackupError::phase(
                Phase::Analyze,
                format!(
                    "S3 segment {} does not exist: the run has {}",
                    index + 1,
                    self.bounds.len() + 1
                ),
            ));
        }
        Ok(KeyRange {
            after: index
                .checked_sub(1)
                .and_then(|before| self.bounds.get(before).cloned()),
            upto: self.bounds.get(index).cloned(),
        })
    }
}

/// What one read of the bucket returns: its objects in key order and its
/// policy.
struct BucketState {
    objects: Vec<S3Object>,
    policy: Option<String>,
    /// The outcome of each object's tag and ACL probe, aligned with `objects`,
    /// when they were made in the same pass as the headers: `Some(error)` for
    /// an object the analysis must refuse or could not probe. Issued together
    /// with the `HeadObject`, the three reads of an object cost one round-trip
    /// of waiting, and the bucket is walked once before the plan instead of
    /// twice.
    probes: Option<Vec<Option<BackupError>>>,
}

impl S3Source {
    pub(crate) async fn new(params: S3Params) -> Self {
        let s3 = ReadOnlyS3::new(client(&params).await);
        Self {
            params,
            s3,
            baseline: Mutex::new(None),
            analyzed: AtomicBool::new(false),
            policy_warned: AtomicBool::new(false),
            layout: Mutex::new(None),
            segment_baseline: Mutex::new(None),
            analyzed_segments: Mutex::new(std::collections::BTreeSet::new()),
        }
    }

    /// The full-key range of segment `index` of the current layout.
    fn segment_range(&self, index: u32) -> Result<KeyRange> {
        self.layout
            .lock()
            .map_err(|_| BackupError::phase(Phase::Analyze, "S3 layout lock poisoned"))?
            .as_ref()
            .ok_or_else(|| BackupError::phase(Phase::Analyze, "S3 run was not cut into segments"))?
            .range(index)
    }

    /// The policy the layout read.
    fn layout_policy(&self) -> Result<Option<String>> {
        Ok(self
            .layout
            .lock()
            .map_err(|_| BackupError::phase(Phase::Analyze, "S3 layout lock poisoned"))?
            .as_ref()
            .and_then(|layout| layout.policy.clone()))
    }

    /// Read the objects of segment `index`, with the probes when the segment
    /// has not been analyzed yet.
    async fn read_segment(&self, index: u32, phase: Phase) -> Result<BucketState> {
        let range = self.segment_range(index)?;
        let probe = !self
            .analyzed_segments
            .lock()
            .map_err(|_| BackupError::phase(phase, "S3 segment lock poisoned"))?
            .contains(&index);
        let (objects, probes) =
            list_objects_in(&self.s3, &self.params, phase, probe, Some(&range)).await?;
        Ok(BucketState {
            objects,
            policy: self.layout_policy()?,
            probes,
        })
    }

    /// One pass over the listing alone — key, size, ETag and last-modified
    /// time of every object, plus the bucket policy — hashed as it streams
    /// past; with `cut`, the segment bounds as well. A request per 1 000 keys,
    /// [`crate::listing::LIST_CONCURRENCY`] at a time, and no per-object
    /// request: cheap enough to bracket a run of millions of objects. Any write to an object — new content, new metadata (a copy
    /// onto itself), a new or removed key — changes its listing entry.
    ///
    /// `cut` is `(per_segment, single_plan)`: a listing of at most
    /// `single_plan` objects whose plan fits the budget is not cut at all, so
    /// it runs as one ordinary plan.
    async fn scan_listing(
        &self,
        cut: Option<(usize, usize)>,
    ) -> Result<(String, u64, u64, Layout)> {
        let phase = Phase::Analyze;
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"rust-backup/s3-run-fingerprint/v1\n");
        let (mut count, mut bytes) = (0_u64, 0_u64);
        let mut bounds = Vec::new();
        let (mut in_segment, mut cost, mut total_cost) = (0_usize, 0_u64, 0_u64);
        let mut pending_bound: Option<String> = None;
        let mut previous: Option<String> = None;
        let mut listing = crate::listing::list(
            source_pages(&self.s3, &self.params.bucket, phase),
            self.params.prefix.as_deref(),
            None,
            crate::listing::LIST_CONCURRENCY,
            phase,
        );
        {
            while let Some(object) = listing.next().await {
                let object = object?;
                let key = object.key.as_str();
                // The segments are key ranges, so the listing must come in key
                // order — as S3 and MinIO list a general-purpose bucket.
                if previous.as_deref().is_some_and(|previous| previous >= key) {
                    return Err(BackupError::phase(
                        phase,
                        format!(
                            "S3 bucket {:?} lists {key:?} after {:?}: the listing is not in key \
                             order, which a segmented run depends on",
                            self.params.bucket,
                            previous.as_deref().unwrap_or_default()
                        ),
                    ));
                }
                if let Some(bound) = pending_bound.take() {
                    bounds.push(bound);
                }
                let size = object.size;
                hasher.update(
                    format!(
                        "{key}\t{size}\t{}\t{}\n",
                        object.e_tag, object.last_modified
                    )
                    .as_bytes(),
                );
                count += 1;
                bytes = bytes.saturating_add(size);
                if let Some((per_segment, _)) = cut {
                    in_segment += 1;
                    let object_cost = 2 * key.len() as u64 + OBJECT_PLAN_COST;
                    cost += object_cost;
                    total_cost = total_cost.saturating_add(object_cost);
                    if in_segment >= per_segment || cost >= SEGMENT_PLAN_BUDGET {
                        pending_bound = Some(key.to_owned());
                        (in_segment, cost) = (0, 0);
                    }
                }
                previous = Some(key.to_owned());
                if count.is_multiple_of(PROGRESS_EVERY as u64 * 10) {
                    tracing::info!(listed = count, "S3 listing in progress");
                }
            }
        }
        if let Some((_, single_plan)) = cut {
            if count <= single_plan as u64 && total_cost < SEGMENT_PLAN_BUDGET {
                bounds.clear();
            }
        }
        let policy = self.read_policy(phase).await?;
        hasher.update(b"\npolicy:");
        hasher.update(&canonical_policy_bytes(policy.as_deref(), phase)?);
        Ok((
            hasher.finalize().to_hex().to_string(),
            count,
            bytes,
            Layout { bounds, policy },
        ))
    }

    /// One read of the bucket; with `probe`, every object's tag and ACL probe
    /// too.
    async fn read_bucket(&self, phase: Phase, probe: bool) -> Result<BucketState> {
        let (objects, probes) = list_objects(&self.s3, &self.params, phase, probe).await?;
        let policy = self.read_policy(phase).await?;
        Ok(BucketState {
            objects,
            policy,
            probes,
        })
    }

    /// The bucket policy, `None` when the bucket has none.
    ///
    /// Only "there is no policy" may become `None`. Every error used to: a
    /// throttled or timed-out `GetBucketPolicy` silently dropped the policy
    /// from the plan, so the restore certified a bucket without it — or the
    /// post-run fingerprint read `None` where the baseline had a policy and
    /// reported a source mutation that never happened. A credential that may
    /// not read the policy still yields `None`, as documented, but now says so.
    async fn read_policy(&self, phase: Phase) -> Result<Option<String>> {
        let error = match self
            .s3
            .get_bucket_policy()
            .bucket(&self.params.bucket)
            .send()
            .await
        {
            Ok(response) => return Ok(response.policy().map(str::to_owned)),
            Err(error) => error,
        };
        let code = error
            .as_service_error()
            .and_then(|service| service.meta().code());
        match policy_error_kind(code, http_status(&error)) {
            PolicyError::Absent => Ok(None),
            PolicyError::Unreadable(why) => {
                if !self.policy_warned.swap(true, Ordering::Relaxed) {
                    tracing::warn!(
                        bucket = %self.params.bucket,
                        "{why}: the bucket policy is not part of this backup and the \
                         destination keeps its own"
                    );
                }
                Ok(None)
            }
            PolicyError::Failed => Err(sdk_error(
                phase,
                format!("read S3 bucket policy of {:?}", self.params.bucket),
                error,
            )),
        }
    }

    /// Send one large object, read in `buffer`-sized steps straight onto the
    /// wire: its memory is one wire chunk, whatever its size.
    async fn stream_object(
        &self,
        item: &PlanItem,
        object: &S3Object,
        buffer: &mut [u8],
        sink: &mut dyn ChunkSink,
    ) -> Result<()> {
        let bucket = self.params.bucket.as_str();
        let mut body = open_body(&self.s3, bucket, object, 0).await?;
        let mut hasher = blake3::Hasher::new();
        let mut offset = 0_u64;
        let mut resumes = 0_u32;
        loop {
            let read = read_object(
                &self.s3,
                bucket,
                object,
                &mut body,
                buffer,
                offset,
                &mut resumes,
            )
            .await?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
            sink.send_chunk(item.id, offset, &buffer[..read]).await?;
            offset += read as u64;
        }
        if offset != item.estimated_bytes {
            return Err(changed_size(&object.key));
        }
        let digest = hasher.finalize().to_hex();
        sink.finish_item(item.id, offset, digest.as_ref()).await
    }
}

/// Open the body of `object` from byte `at`.
///
/// `If-Match` pins the read to the object the plan describes. An object
/// replaced since analysis used to stream its new bytes under the old catalog
/// entry, and only the post-run audit, after the whole transfer, said the
/// source had changed. A resumed read (`at > 0`) carries the same condition, so
/// it can only continue the object it started.
async fn open_body(
    s3: &ReadOnlyS3,
    bucket: &str,
    object: &S3Object,
    at: u64,
) -> Result<ObjectBody> {
    let response = s3
        .get_object()
        .bucket(bucket)
        .key(&object.key)
        .set_if_match(object.etag.clone())
        .set_range((at > 0).then(|| format!("bytes={at}-")))
        .send()
        .await
        .map_err(|error| {
            if http_status(&error) == Some(412) {
                BackupError::SourceMutated(format!(
                    "S3 object {:?} changed after the plan was made (ETag no longer {})",
                    object.key,
                    object.etag.as_deref().unwrap_or("?")
                ))
            } else if http_status(&error) == Some(404) {
                BackupError::SourceMutated(format!(
                    "S3 object {:?} was removed after the plan was made",
                    object.key
                ))
            } else {
                sdk_error(
                    Phase::Transfer,
                    format!("get S3 object {:?}", object.key),
                    error,
                )
            }
        })?;
    Ok(Box::new(response.body.into_async_read()))
}

/// An object body being read. Boxed so that a resumed body has the same type
/// as the one it replaces, wherever it was opened.
type ObjectBody = Box<dyn AsyncRead + Unpin + Send>;

/// Read the next `buffer.len()` bytes (or fewer, at the end) of `object` from
/// `body`, which starts at byte `offset`, reopening it where it broke — only
/// when the plan recorded an ETag, since nothing else pins a resumed range to
/// the object the first bytes came from.
async fn read_object(
    s3: &ReadOnlyS3,
    bucket: &str,
    object: &S3Object,
    body: &mut ObjectBody,
    buffer: &mut [u8],
    offset: u64,
    resumes: &mut u32,
) -> Result<usize> {
    read_resuming(
        body,
        buffer,
        offset,
        object.size,
        resumes,
        |at| async move {
            if object.etag.is_none() {
                return Ok(None);
            }
            open_body(s3, bucket, object, at).await.map(Some)
        },
        |e| {
            BackupError::phase(
                Phase::Transfer,
                format!("read S3 object {:?}: {e}", object.key),
            )
        },
    )
    .await
}

/// Read one small object whole, for the transfer pipeline. Exactly
/// `object.size` bytes or an error: a body that ends early or runs on means
/// the object is no longer the one the plan describes.
async fn fetch_whole(s3: ReadOnlyS3, bucket: String, object: S3Object) -> Result<Vec<u8>> {
    let size = usize::try_from(object.size).map_err(|_| {
        BackupError::phase(
            Phase::Transfer,
            format!("S3 object {:?} is too large to read whole", object.key),
        )
    })?;
    let mut whole = vec![0_u8; size];
    let mut body = open_body(&s3, &bucket, &object, 0).await?;
    let mut filled = 0;
    let mut resumes = 0_u32;
    while filled < size {
        let read = read_object(
            &s3,
            &bucket,
            &object,
            &mut body,
            &mut whole[filled..],
            filled as u64,
            &mut resumes,
        )
        .await?;
        if read == 0 {
            break;
        }
        filled += read;
    }
    // One byte past the declared end must not exist.
    let mut beyond = [0_u8; 1];
    let extra = read_object(
        &s3,
        &bucket,
        &object,
        &mut body,
        &mut beyond,
        filled as u64,
        &mut resumes,
    )
    .await?;
    if filled != size || extra != 0 {
        return Err(changed_size(&object.key));
    }
    Ok(whole)
}

/// An object whose body is not the size its plan entry says: it was replaced
/// while it was read.
fn changed_size(key: &str) -> BackupError {
    BackupError::SourceMutated(format!("S3 object {key:?} changed size during transfer"))
}

/// The reason to skip an object a hot backup could not read whole, if that is
/// why `error` happened: [`BackupError::SourceMutated`] is what a read reports
/// for an object replaced (`If-Match` failed, or its size moved) or removed
/// since its plan entry was made. Anything else still fails the run.
fn changed_since_planned(hot: bool, error: BackupError) -> Result<String> {
    match error {
        BackupError::SourceMutated(reason) if hot => Ok(reason),
        error => Err(error),
    }
}

/// What the transfer pipeline hands the sender for one plan item (by its
/// index in the plan), in plan order.
enum Ahead {
    /// A small object, already read whole, with the budget it occupies.
    Fetched {
        index: usize,
        body: Vec<u8>,
        _permit: OwnedSemaphorePermit,
    },
    /// A large object, streamed by the sender itself.
    Stream { index: usize },
    /// A hot backup's small object that could not be read whole: replaced or
    /// removed since it was planned.
    Changed { index: usize, reason: String },
}

/// How a failed `GetBucketPolicy` is taken.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PolicyError {
    /// The bucket has no policy: nothing to copy.
    Absent,
    /// The policy exists or may exist but cannot be read here; documented as
    /// "captured only when the source credential allows it".
    Unreadable(&'static str),
    /// Anything else — throttling, a timeout, a 5xx — fails the read.
    Failed,
}

pub(crate) fn policy_error_kind(code: Option<&str>, status: Option<u16>) -> PolicyError {
    match (code, status) {
        (Some("NoSuchBucketPolicy"), _) => PolicyError::Absent,
        (Some("AccessDenied"), _) | (_, Some(403)) => {
            PolicyError::Unreadable("the source credential may not read the bucket policy")
        }
        (Some("NotImplemented"), _) | (_, Some(501)) => {
            PolicyError::Unreadable("the S3 provider does not implement bucket policies")
        }
        _ => PolicyError::Failed,
    }
}

#[async_trait]
impl Source for S3Source {
    async fn probe(&self) -> Result<()> {
        // One key of the listing the analysis is about to page through: it
        // answers for the endpoint, the credential and the bucket at once.
        let mut request = self
            .s3
            .list_objects_v2()
            .bucket(&self.params.bucket)
            .max_keys(1);
        if let Some(prefix) = &self.params.prefix {
            request = request.prefix(prefix);
        }
        request.send().await.map(drop).map_err(|error| {
            sdk_error(
                Phase::Connect,
                format!("reach source S3 bucket {:?}", self.params.bucket),
                error,
            )
        })
    }

    fn hot_backup(&self) -> bool {
        self.params.hot_backup
    }

    async fn analyze(&self) -> Result<BackupPlan> {
        let baseline = self
            .baseline
            .lock()
            .ok()
            .and_then(|mut cached| cached.take());
        self.analyzed.store(true, Ordering::Relaxed);
        let state = match baseline {
            Some(state) => state,
            // A hot backup has no fingerprint before it: its analysis reads the
            // bucket itself, and probes every object in the same pass.
            None => {
                self.read_bucket(Phase::Analyze, self.params.hot_backup)
                    .await?
            }
        };
        validate_source_fidelity(&self.s3, &self.params, &state.objects, state.probes).await?;
        build_plan(&self.params, state.objects, state.policy, now_rfc3339())
    }

    async fn stream_out(&self, plan: &BackupPlan, sink: &mut dyn ChunkSink) -> Result<()> {
        let payload = decode_plan(plan, Phase::Transfer)?;
        let mut objects = Vec::with_capacity(plan.items.len());
        for item in &plan.items {
            let object = payload
                .objects
                .get(item.id as usize)
                .ok_or_else(|| BackupError::phase(Phase::Transfer, "plan item has no S3 object"))?;
            objects.push(object);
        }
        // Small objects are read ahead by spawned tasks — up to
        // REQUEST_CONCURRENCY items and PIPELINE_BUDGET_KIB of bytes — while
        // the current item is sent, so a bucket of small objects is not one
        // GET round-trip per object. The wire still carries one item after
        // another, in plan order (`FuturesOrdered` keeps it); only the reads
        // overlap. The budget is taken in plan order and never waited for: when
        // it is spent, the sender first sends what was already read, which is
        // what gives it back. Dropping the queue aborts every read in flight.
        let budget = Arc::new(Semaphore::new(PIPELINE_BUDGET_KIB as usize));
        let mut ahead: FuturesOrdered<AbortOnDrop<Result<Ahead>>> = FuturesOrdered::new();
        let mut queued = 0;
        // One buffer for the streamed objects, filled to a full wire chunk per
        // read.
        let mut buffer = vec![0_u8; CHUNK_SIZE];
        loop {
            while queued < objects.len() && ahead.len() < REQUEST_CONCURRENCY {
                let bytes = plan.items[queued].estimated_bytes;
                let index = queued;
                if bytes > PIPELINE_OBJECT_BYTES {
                    ahead.push_back(AbortOnDrop(tokio::spawn(async move {
                        Ok(Ahead::Stream { index })
                    })));
                } else {
                    let Ok(permit) =
                        Arc::clone(&budget).try_acquire_many_owned(pipeline_permits(bytes))
                    else {
                        break;
                    };
                    let object = objects[index].clone();
                    let fetch = fetch_whole(self.s3.clone(), self.params.bucket.clone(), object);
                    let hot = self.params.hot_backup;
                    ahead.push_back(AbortOnDrop(tokio::spawn(async move {
                        match fetch.await {
                            Ok(body) => Ok(Ahead::Fetched {
                                index,
                                body,
                                _permit: permit,
                            }),
                            Err(error) => changed_since_planned(hot, error)
                                .map(|reason| Ahead::Changed { index, reason }),
                        }
                    })));
                }
                queued += 1;
            }
            let Some(next) = ahead.next().await else {
                if queued < objects.len() {
                    // Unreachable: with nothing queued the whole budget is
                    // free, and one object never needs more than all of it.
                    return Err(BackupError::phase(
                        Phase::Transfer,
                        "S3 read-ahead budget exhausted with nothing in flight",
                    ));
                }
                break;
            };
            let next = next.map_err(|error| {
                BackupError::phase(Phase::Transfer, format!("S3 read task failed: {error}"))
            })?;
            match next? {
                Ahead::Fetched { index, body, .. } => {
                    let item = &plan.items[index];
                    if body.len() as u64 != item.estimated_bytes {
                        let error = changed_size(&item.name);
                        let reason = changed_since_planned(self.params.hot_backup, error)?;
                        sink.skip_item(item.id, &reason).await?;
                        continue;
                    }
                    let mut hasher = blake3::Hasher::new();
                    let mut offset = 0_u64;
                    for chunk in body.chunks(CHUNK_SIZE) {
                        hasher.update(chunk);
                        sink.send_chunk(item.id, offset, chunk).await?;
                        offset += chunk.len() as u64;
                    }
                    let digest = hasher.finalize().to_hex();
                    sink.finish_item(item.id, offset, digest.as_ref()).await?;
                }
                Ahead::Stream { index } => {
                    let item = &plan.items[index];
                    if let Err(error) = self
                        .stream_object(item, objects[index], &mut buffer, sink)
                        .await
                    {
                        // Whatever was sent of it is dropped by the destination.
                        let reason = changed_since_planned(self.params.hot_backup, error)?;
                        sink.skip_item(item.id, &reason).await?;
                    }
                }
                Ahead::Changed { index, reason } => {
                    sink.skip_item(plan.items[index].id, &reason).await?;
                }
            }
        }
        Ok(())
    }

    async fn fingerprint(&self) -> Result<String> {
        let probe = !self.analyzed.load(Ordering::Relaxed);
        let state = self.read_bucket(Phase::Analyze, probe).await?;
        let objects = serde_json::to_vec(&state.objects).map_err(|error| {
            BackupError::phase_src(Phase::Analyze, "serialize S3 fingerprint listing", error)
        })?;
        let mut hash = blake3::Hasher::new();
        hash.update(b"rust-backup/s3-fingerprint/v2\n");
        hash.update(&objects);
        hash.update(b"\npolicy:");
        hash.update(&canonical_policy_bytes(
            state.policy.as_deref(),
            Phase::Analyze,
        )?);
        if let Ok(mut cached) = self.baseline.lock() {
            *cached = Some(state);
        }
        Ok(hash.finalize().to_hex().to_string())
    }

    async fn segment_layout(&self) -> Result<Option<SegmentLayout>> {
        let per_segment = segment_items();
        let (fingerprint, items, bytes, layout) = self
            .scan_listing(Some((per_segment, single_plan_items())))
            .await?;
        let segments = u32::try_from(layout.bounds.len() + 1).map_err(|_| {
            BackupError::phase(
                Phase::Analyze,
                "S3 run has more segments than a run may have",
            )
        })?;
        if segments > rb_core::plan::MAX_RUN_SEGMENTS {
            return Err(BackupError::phase(
                Phase::Analyze,
                format!(
                    "S3 bucket {:?} holds {items} objects under the selected prefix: {segments} \
                     segments of {per_segment}, more than the {} one run may have; narrow \
                     --prefix",
                    self.params.bucket,
                    rb_core::plan::MAX_RUN_SEGMENTS
                ),
            ));
        }
        tracing::info!(
            bucket = %self.params.bucket,
            objects = items,
            bytes,
            segments,
            "S3 listing complete"
        );
        if let Ok(mut current) = self.layout.lock() {
            *current = Some(layout);
        }
        Ok(Some(SegmentLayout {
            fingerprint,
            segments,
            items,
            bytes,
        }))
    }

    async fn run_fingerprint(&self) -> Result<String> {
        Ok(self.scan_listing(None).await?.0)
    }

    async fn segment_fingerprint(&self, index: u32) -> Result<String> {
        let state = self.read_segment(index, Phase::Analyze).await?;
        let objects = serde_json::to_vec(&state.objects).map_err(|error| {
            BackupError::phase_src(Phase::Analyze, "serialize S3 segment listing", error)
        })?;
        let mut hash = blake3::Hasher::new();
        hash.update(b"rust-backup/s3-segment-fingerprint/v1\n");
        hash.update(&index.to_le_bytes());
        hash.update(&objects);
        if let Ok(mut cached) = self.segment_baseline.lock() {
            *cached = Some((index, state));
        }
        Ok(hash.finalize().to_hex().to_string())
    }

    async fn analyze_segment(&self, index: u32) -> Result<BackupPlan> {
        let cached = self
            .segment_baseline
            .lock()
            .ok()
            .and_then(|mut cached| cached.take());
        // Read before it counts as analyzed: a segment read here for the first
        // time — a hot backup's, which has no fingerprint before it — makes
        // its tag and ACL probes in the same pass as its headers.
        let state = match cached {
            Some((cached, state)) if cached == index => state,
            _ => self.read_segment(index, Phase::Analyze).await?,
        };
        if let Ok(mut analyzed) = self.analyzed_segments.lock() {
            analyzed.insert(index);
        }
        validate_source_fidelity(&self.s3, &self.params, &state.objects, state.probes).await?;
        let range = self.segment_range(index)?;
        let prefix = self.params.prefix.as_deref().unwrap_or("");
        let relative = |key: Option<String>| {
            key.map(|key| key.strip_prefix(prefix).unwrap_or(&key).to_owned())
        };
        let mut plan = build_plan(&self.params, state.objects, state.policy, now_rfc3339())?;
        let mut payload = decode_plan(&plan, Phase::Analyze)?;
        payload.range = Some(KeyRange {
            after: relative(range.after),
            upto: relative(range.upto),
        });
        plan.payload = serde_json::to_value(payload)
            .map_err(|e| BackupError::phase(Phase::Analyze, format!("serialize S3 plan: {e}")))?;
        Ok(plan)
    }
}

/// The plan for one read of the bucket.
///
/// The object catalog travels once, in the payload: every consumer — preflight,
/// restore and read-back — looks an item's object up there by id. Plan items
/// used to carry a second full copy of it in `meta`, which nothing read and
/// which doubled the plan; an S3 plan near the item ceiling then outgrew the
/// plan frame and the run died in the handshake.
pub(crate) fn build_plan(
    params: &S3Params,
    objects: Vec<S3Object>,
    policy: Option<String>,
    created_at: String,
) -> Result<BackupPlan> {
    let items = objects
        .iter()
        .enumerate()
        .map(|(id, object)| PlanItem {
            id: id as u32,
            ordinal: id as u32,
            kind: "object".into(),
            name: object.key.clone(),
            estimated_bytes: object.size,
            meta: serde_json::Value::Null,
        })
        .collect();
    let estimated_bytes = objects.iter().map(|o| o.size).sum();
    let payload = S3Plan {
        source_endpoint: params.endpoint.clone(),
        source_bucket: params.bucket.clone(),
        source_prefix: params.prefix.clone(),
        objects,
        policy,
        range: None,
    };
    Ok(BackupPlan {
        format_version: PLAN_FORMAT_VERSION,
        module: "s3".into(),
        mode: if params.hot_backup {
            BackupMode::HotSnapshot
        } else {
            BackupMode::Copy1to1
        },
        created_at,
        source_summary: format!("S3 bucket {}", params.bucket),
        estimated_bytes,
        integrity: IntegritySpec::default(),
        items,
        payload: serde_json::to_value(payload)
            .map_err(|e| BackupError::phase(Phase::Analyze, format!("serialize S3 plan: {e}")))?,
        segment: None,
    })
}

async fn validate_source_fidelity(
    s3: &ReadOnlyS3,
    params: &S3Params,
    objects: &[S3Object],
    probes: Option<Vec<Option<BackupError>>>,
) -> Result<()> {
    let versioning = s3
        .get_bucket_versioning()
        .bucket(&params.bucket)
        .send()
        .await
        .map_err(|e| sdk_error(Phase::Analyze, "read S3 bucket versioning", e))?;
    if versioning.status().is_some() {
        return Err(BackupError::phase(
            Phase::Analyze,
            "versioned S3 buckets are unsupported: versions/delete markers cannot be reproduced",
        ));
    }
    // What the headers already say costs no request, so it is checked for
    // every object before the first probe: a bucket that cannot be copied for
    // such a reason is refused at once, not after a probe per object.
    for object in objects {
        let unsupported = unsupported_object_features(object);
        if !unsupported.is_empty() {
            return Err(BackupError::phase(
                Phase::Analyze,
                format!("S3 object {:?}: {}", object.key, unsupported.join("; ")),
            ));
        }
    }
    // The probes made with the headers: the refusal names the first offending
    // object in key order, as below.
    if let Some(probes) = probes {
        return match probes.into_iter().flatten().next() {
            Some(fault) => Err(fault),
            None => Ok(()),
        };
    }
    // `objects` arrives in key order and `buffered` preserves it, so the object
    // named in the refusal is the first offending key and not whichever probe
    // happened to answer first. The probes are made lazily, REQUEST_CONCURRENCY
    // alive at a time: an unstarted probe is a ~6 KiB future, and collecting
    // one per object first cost over a gigabyte at the 200 000-item ceiling.
    let total = objects.len();
    tracing::info!(
        bucket = %params.bucket,
        objects = total,
        "checking S3 object tags and ACLs"
    );
    let mut probes = stream::iter(0..total)
        .map(move |index| check_object_fidelity(s3, params, &objects[index]))
        .buffered(REQUEST_CONCURRENCY);
    let mut checked = 0_usize;
    while let Some(probe) = probes.next().await {
        probe?;
        checked += 1;
        if checked.is_multiple_of(PROGRESS_EVERY) {
            tracing::info!(checked, total, "S3 object tags and ACLs checked");
        }
    }
    Ok(())
}

/// The per-object probes of [`validate_source_fidelity`]: tags and ACLs, which
/// this build refuses to copy rather than drop silently.
async fn check_object_fidelity(
    s3: &ReadOnlyS3,
    params: &S3Params,
    object: &S3Object,
) -> Result<()> {
    probe_object_fidelity(s3, params, &object.key).await
}

/// [`check_object_fidelity`] by key, for the pass that has not described the
/// object yet.
async fn probe_object_fidelity(s3: &ReadOnlyS3, params: &S3Params, key: &str) -> Result<()> {
    // The two probes are independent reads: issued together, an object costs
    // one round-trip of waiting instead of two. Their answers are still judged
    // in a fixed order, so the refusal does not depend on which came first.
    let (tags, acl) = futures_util::future::join(
        s3.get_object_tagging()
            .bucket(&params.bucket)
            .key(key)
            .send(),
        s3.get_object_acl().bucket(&params.bucket).key(key).send(),
    )
    .await;
    // A hot backup's object may be gone by now; its GET will say so, and the
    // object is skipped then.
    let gone = |status: Option<u16>| params.hot_backup && status == Some(404);
    if tags.as_ref().err().is_some_and(|e| gone(http_status(e)))
        || acl.as_ref().err().is_some_and(|e| gone(http_status(e)))
    {
        return Ok(());
    }
    let tags =
        tags.map_err(|e| sdk_error(Phase::Analyze, format!("read S3 object tags {:?}", key), e))?;
    if !tags.tag_set().is_empty() {
        return Err(BackupError::phase(
            Phase::Analyze,
            format!(
                "S3 object {:?} has tags; object tags are not preserved",
                key
            ),
        ));
    }
    let acl =
        acl.map_err(|e| sdk_error(Phase::Analyze, format!("read S3 object ACL {:?}", key), e))?;
    let owner_id = acl.owner().and_then(|owner| owner.id());
    if !acl_is_owner_only_full_control(owner_id, acl.grants()) {
        return Err(BackupError::phase(
            Phase::Analyze,
            format!(
                "S3 object {:?} has a non-default ACL; object ACLs are not preserved",
                key
            ),
        ));
    }
    Ok(())
}

/// How often a pass over every object of the bucket reports how far it got.
const PROGRESS_EVERY: usize = 10_000;

/// Every object under the selected prefix, described by its `HeadObject`, in
/// key order; with `probe`, each object's tag and ACL probe outcome as well.
async fn list_objects(
    s3: &ReadOnlyS3,
    params: &S3Params,
    phase: Phase,
    probe: bool,
) -> Result<(Vec<S3Object>, Option<Vec<Option<BackupError>>>)> {
    list_objects_in(s3, params, phase, probe, None).await
}

/// [`list_objects`] for the keys of `range` (full keys) only.
async fn list_objects_in(
    s3: &ReadOnlyS3,
    params: &S3Params,
    phase: Phase,
    probe: bool,
    range: Option<&KeyRange>,
) -> Result<(Vec<S3Object>, Option<Vec<Option<BackupError>>>)> {
    let keys = list_keys(s3, params, phase, range).await?;
    let total = keys.len();
    if probe {
        tracing::info!(
            bucket = %params.bucket,
            objects = total,
            "S3 listing complete; reading object headers, tags and ACLs"
        );
    } else {
        tracing::info!(
            bucket = %params.bucket,
            objects = total,
            "S3 listing complete; reading object headers"
        );
    }
    // The HEAD per key is not avoidable — `ListObjectsV2` carries neither the
    // user metadata nor the entity headers a 1:1 copy has to reproduce — but
    // serialising it made the listing one round-trip deep per object. One
    // stream over the whole listing, not one per page, so no page waits for
    // the slowest HEAD of the one before it; `buffered` keeps the key order.
    let mut heads = stream::iter(keys)
        .map(|key| async move {
            if !probe {
                return Ok((describe_object(s3, params, key, phase).await?, None));
            }
            let (object, fidelity) = futures_util::future::join(
                describe_object(s3, params, key.clone(), phase),
                probe_object_fidelity(s3, params, &key),
            )
            .await;
            Ok::<_, BackupError>((object?, fidelity.err()))
        })
        .buffered(REQUEST_CONCURRENCY);
    let mut described = Vec::with_capacity(total);
    let (mut headed, mut gone) = (0_usize, 0_usize);
    while let Some(object) = heads.next().await {
        let (object, probe) = object?;
        headed += 1;
        // Listed, then removed before its `HeadObject`: only a hot backup
        // gets here, and the object is simply not in its plan.
        match object {
            Some(object) => described.push((object, probe)),
            None => gone += 1,
        }
        if headed.is_multiple_of(PROGRESS_EVERY) {
            tracing::info!(described = headed, total, "S3 object headers read");
        }
    }
    if gone > 0 {
        tracing::info!(
            gone,
            "hot backup: S3 objects listed but removed before their headers were read; not in \
             the plan"
        );
    }
    described.sort_by(|a, b| a.0.key.cmp(&b.0.key));
    let (objects, probes): (Vec<_>, Vec<_>) = described.into_iter().unzip();
    Ok((objects, probe.then_some(probes)))
}

/// The keys under the selected prefix, refused past [`MAX_PLAN_ITEMS`].
///
/// The whole listing comes first and costs one request per 1 000 keys, so an
/// oversized bucket is refused after a few hundred listing requests. Checking
/// the ceiling page by page between the HEADs refused it only after 200 000
/// HEADs — 38 minutes on a remote endpoint — for a run that could never start.
async fn list_keys(
    s3: &ReadOnlyS3,
    params: &S3Params,
    phase: Phase,
    range: Option<&KeyRange>,
) -> Result<Vec<String>> {
    let mut keys: Vec<String> = Vec::new();
    let mut listing = crate::listing::list(
        source_pages(s3, &params.bucket, phase),
        params.prefix.as_deref(),
        range,
        crate::listing::LIST_CONCURRENCY,
        phase,
    );
    while let Some(object) = listing.next().await {
        keys.push(object?.key);
        if keys.len() > MAX_PLAN_ITEMS {
            // A run cuts a bucket into segments of at most half this many
            // objects; a segment only reaches it when objects keep arriving in
            // its key range after the run was cut.
            return Err(BackupError::phase(
                phase,
                if range.is_some() {
                    format!(
                        "a segment of S3 bucket {:?} grew past {MAX_PLAN_ITEMS} objects while the \
                         run went on: the bucket is being written to",
                        params.bucket
                    )
                } else {
                    format!(
                        "S3 bucket {:?} holds more than {MAX_PLAN_ITEMS} objects under the \
                         selected prefix, the most one plan can carry",
                        params.bucket
                    )
                },
            ));
        }
    }
    Ok(keys)
}

/// The source's `ListObjectsV2` pages for [`crate::listing::list`], through
/// the read-only handle.
fn source_pages(s3: &ReadOnlyS3, bucket: &str, phase: Phase) -> crate::listing::PageFn {
    let (s3, bucket) = (s3.clone(), bucket.to_owned());
    std::sync::Arc::new(move |request: crate::listing::PageRequest| {
        let (s3, bucket) = (s3.clone(), bucket.clone());
        Box::pin(async move {
            let page = s3
                .list_objects_v2()
                .bucket(&bucket)
                .set_prefix((!request.prefix.is_empty()).then_some(request.prefix))
                .delimiter("/")
                .set_start_after(request.start_after)
                .set_continuation_token(request.token)
                .send()
                .await
                .map_err(|e| sdk_error(phase, format!("list S3 bucket {bucket:?}"), e))?;
            crate::listing::page_of(&page, phase)
        })
    })
}

/// One object's restorable description, from a single `HeadObject`; `None`
/// for an object a hot backup listed and then found removed.
async fn describe_object(
    s3: &ReadOnlyS3,
    params: &S3Params,
    key: String,
    phase: Phase,
) -> Result<Option<S3Object>> {
    let head = match s3
        .head_object()
        .bucket(&params.bucket)
        .key(&key)
        .send()
        .await
    {
        Ok(head) => head,
        Err(error) if params.hot_backup && http_status(&error) == Some(404) => return Ok(None),
        Err(error) => return Err(sdk_error(phase, format!("head S3 object {key:?}"), error)),
    };
    Ok(Some(S3Object {
        key,
        size: head.content_length().unwrap_or(0).max(0) as u64,
        etag: head.e_tag().map(str::to_owned),
        content_type: head.content_type().map(str::to_owned),
        storage_class: head.storage_class().map(|v| v.as_str().to_owned()),
        server_side_encryption: head.server_side_encryption().map(|v| v.as_str().to_owned()),
        metadata: head
            .metadata()
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .collect(),
        content_encoding: head.content_encoding().map(str::to_owned),
        cache_control: head.cache_control().map(str::to_owned),
        content_disposition: head.content_disposition().map(str::to_owned),
        content_language: head.content_language().map(str::to_owned),
        expires: head.expires_string().map(str::to_owned),
        website_redirect_location: head.website_redirect_location().map(str::to_owned),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A hot backup skips an object replaced or removed since it was planned,
    /// and nothing else; a cold run fails on it as always.
    #[test]
    fn only_a_hot_backup_skips_and_only_a_changed_object() {
        let reason = changed_since_planned(true, changed_size("k")).expect("hot: a skip");
        assert!(reason.contains("\"k\" changed size"), "{reason}");
        assert!(matches!(
            changed_since_planned(false, changed_size("k")),
            Err(BackupError::SourceMutated(_))
        ));
        let transfer = BackupError::phase(Phase::Transfer, "connection reset");
        assert!(changed_since_planned(true, transfer).is_err());
    }
}
