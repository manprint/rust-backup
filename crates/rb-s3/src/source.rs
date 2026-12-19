//! The S3 source: listing, fidelity checks, object streaming and the
//! fingerprint (plan § 4.4).
//!
//! Split out of `lib.rs` so that the whole read side of the module is one file
//! and the I-IMMUT lint (`scripts/source_readonly_lint.sh`) can assert that
//! nothing in it names a writing S3 operation. The type does the same job at
//! compile time: the only handle here is [`ReadOnlyS3`], which exposes the
//! seven read operations the source needs and no way to reach the client that
//! could `PutObject`.

use std::collections::{BTreeMap, BTreeSet};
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
use rb_core::module::{segment_items, single_plan_items, ProgressiveStart, SegmentCut, Source};
use rb_core::plan::{BackupMode, BackupPlan, IntegritySpec, PlanItem, PLAN_FORMAT_VERSION};
use rb_core::wire::CHUNK_SIZE;

use crate::listing::Listed;
use crate::progressive::{close_fingerprint, fingerprint_line, Cut, Feed, RUN_FINGERPRINT_TAG};
use crate::{
    acl_is_owner_only_full_control, canonical_policy_bytes, client, decode_plan, encode_payload,
    http_status, now_rfc3339, pipeline_permits, read_resuming, sdk_error,
    unsupported_object_features, AbortOnDrop, KeyRange, S3Object, S3Params, S3Plan,
    PIPELINE_BUDGET_KIB, PIPELINE_OBJECT_BYTES, REQUEST_CONCURRENCY,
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
    /// The segments of a segmented run, as the listing cut them so far.
    layout: Mutex<Option<Layout>>,
    /// The state each segment's pre-transfer fingerprint read, handed to its
    /// analysis — the per-segment twin of `baseline`. Keyed by segment: the
    /// next segment is read while the current one is transferred.
    segment_baseline: Mutex<BTreeMap<u32, BucketState>>,
    /// The segments analyzed so far: a segment's first fingerprint (before its
    /// transfer) also makes the tag and ACL probes, its second does not.
    analyzed_segments: Mutex<BTreeSet<u32>>,
    /// The background listing of a progressive run, once begun.
    feed: tokio::sync::Mutex<Option<FeedState>>,
    /// The objects of each segment the listing cut and nobody read yet: a
    /// segment's first read takes them instead of listing it again.
    cut_entries: Mutex<BTreeMap<u32, Vec<Listed>>>,
    /// The listing of a run that fit one plan, taken by its first read.
    single_listing: Mutex<Option<Vec<Listed>>>,
    /// Whether the listing-only notice was printed (once per run, not per
    /// segment).
    listing_only_announced: AtomicBool,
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
/// listing passed, which the run-level audit then reports.
struct Layout {
    bounds: Vec<String>,
    /// The bucket policy as the run read it, carried by every segment.
    policy: Option<String>,
    /// Whether the last segment was cut. Until it is, the segment after the
    /// last bound is still being listed and has no range yet.
    complete: bool,
}

impl Layout {
    /// The full-key range of segment `index`.
    fn range(&self, index: u32) -> Result<KeyRange> {
        let index = index as usize;
        if !self.complete && index >= self.bounds.len() {
            return Err(BackupError::phase(
                Phase::Analyze,
                format!(
                    "S3 segment {} was not cut yet: the listing has cut {}",
                    index + 1,
                    self.bounds.len()
                ),
            ));
        }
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

/// The background listing of a progressive run and where the run stands in
/// it.
struct FeedState {
    feed: tokio::sync::mpsc::Receiver<Result<Feed>>,
    /// The first segment, taken to learn that the run is segmented.
    first: Option<Cut>,
    next_index: u32,
    /// The last segment was handed out.
    done: bool,
    /// The listing task, stopped with the run.
    _task: AbortOnDrop<()>,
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
            segment_baseline: Mutex::new(BTreeMap::new()),
            analyzed_segments: Mutex::new(BTreeSet::new()),
            feed: tokio::sync::Mutex::new(None),
            cut_entries: Mutex::new(BTreeMap::new()),
            single_listing: Mutex::new(None),
            listing_only_announced: AtomicBool::new(false),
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

    /// Say, once per run, what a listing-only plan moves into the transfer.
    fn announce_listing_only(&self, objects: usize) {
        if self.params.listing_only && !self.listing_only_announced.swap(true, Ordering::Relaxed) {
            tracing::info!(
                bucket = %self.params.bucket,
                objects,
                "listing-only plan: each object's headers, tags and ACL are read with its bytes \
                 during the transfer; an object this build cannot copy stops the run there"
            );
        }
    }

    /// Whether segment `index` was analyzed.
    fn segment_analyzed(&self, index: u32, phase: Phase) -> Result<bool> {
        Ok(self
            .analyzed_segments
            .lock()
            .map_err(|_| BackupError::phase(phase, "S3 segment lock poisoned"))?
            .contains(&index))
    }

    /// Read the objects of segment `index`, with the probes when the segment
    /// has not been analyzed yet. Its first read takes the objects the
    /// listing cut it with; any later read — the audit after its transfer —
    /// lists its key range again.
    async fn read_segment(&self, index: u32, phase: Phase) -> Result<BucketState> {
        let range = self.segment_range(index)?;
        let probe = !self.segment_analyzed(index, phase)?;
        let cut = self
            .cut_entries
            .lock()
            .map_err(|_| BackupError::phase(phase, "S3 segment lock poisoned"))?
            .remove(&index);
        let (objects, probes) = match cut {
            Some(listed) => describe_listed(&self.s3, &self.params, phase, probe, listed).await?,
            None => list_objects_in(&self.s3, &self.params, phase, probe, Some(&range)).await?,
        };
        Ok(BucketState {
            objects,
            policy: self.layout_policy()?,
            probes,
        })
    }

    /// One pass over the listing of `range` (full keys; the whole prefix when
    /// `None`) alone — key, size, ETag and last-modified time of every
    /// object, plus the bucket policy — hashed as it streams past, as the
    /// progressive listing hashed it ([`crate::progressive`]). A request per
    /// 1 000 keys, [`crate::listing::list_concurrency`] at a time, and no
    /// per-object request: cheap enough to bracket a run of millions of
    /// objects. Any write to an object — new content, new metadata (a copy
    /// onto itself), a new or removed key — changes its listing entry.
    async fn scan_fingerprint(&self, range: Option<&KeyRange>) -> Result<String> {
        let phase = Phase::Analyze;
        let mut hasher = blake3::Hasher::new();
        hasher.update(RUN_FINGERPRINT_TAG);
        let mut count = 0_u64;
        let mut listing = crate::listing::list(
            source_pages(&self.s3, &self.params.bucket, phase),
            self.params.prefix.as_deref(),
            range,
            crate::listing::list_concurrency(),
            phase,
        );
        while let Some(object) = listing.next().await {
            hasher.update(fingerprint_line(&object?).as_bytes());
            count += 1;
            if count.is_multiple_of(PROGRESS_EVERY as u64 * 10) {
                tracing::info!(listed = count, "S3 listing in progress");
            }
        }
        let policy = self.read_policy(phase).await?;
        Ok(close_fingerprint(
            &hasher,
            &canonical_policy_bytes(policy.as_deref(), phase)?,
        ))
    }

    /// One read of the bucket; with `probe`, every object's tag and ACL probe
    /// too. The first read of a run that fit one plan takes the objects its
    /// progressive listing found instead of listing the bucket again.
    async fn read_bucket(&self, phase: Phase, probe: bool) -> Result<BucketState> {
        let listed = self
            .single_listing
            .lock()
            .map_err(|_| BackupError::phase(phase, "S3 listing lock poisoned"))?
            .take();
        let (objects, probes) = match listed {
            Some(listed) => describe_listed(&self.s3, &self.params, phase, probe, listed).await?,
            None => list_objects(&self.s3, &self.params, phase, probe).await?,
        };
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
    /// wire: its memory is one wire chunk, whatever its size. In a
    /// listing-only plan the item opens with the object's in-stream header,
    /// taken from the `GetObject` that reads it.
    async fn stream_object(
        &self,
        item: &PlanItem,
        object: &S3Object,
        headed: bool,
        buffer: &mut [u8],
        sink: &mut dyn ChunkSink,
    ) -> Result<()> {
        let bucket = self.params.bucket.as_str();
        let (opened, probe) = futures_util::future::join(
            open_object(&self.s3, bucket, object, 0),
            transfer_probe(&self.s3, &self.params, &object.key, headed),
        )
        .await;
        let (mut body, described) = opened?;
        probe?;
        let mut hasher = blake3::Hasher::new();
        let mut offset = 0_u64;
        if headed {
            let header = object_header(object, described)?;
            hasher.update(&header);
            sink.send_chunk(item.id, 0, &header).await?;
            offset = header.len() as u64;
        }
        // Where the object's own bytes start within the item.
        let body_start = offset;
        let mut resumes = 0_u32;
        loop {
            let read = read_object(
                &self.s3,
                bucket,
                object,
                &mut body,
                buffer,
                offset - body_start,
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
        if offset - body_start != item.estimated_bytes {
            return Err(changed_size(&object.key));
        }
        let digest = hasher.finalize().to_hex();
        sink.finish_item(item.id, offset, digest.as_ref()).await
    }
}

/// A listing-only plan's tag and ACL probe for one object, made while the
/// object is read instead of before the plan; nothing for any other plan.
async fn transfer_probe(s3: &ReadOnlyS3, params: &S3Params, key: &str, headed: bool) -> Result<()> {
    if !headed {
        return Ok(());
    }
    probe_object_fidelity(s3, params, key, Phase::Transfer).await
}

/// The in-stream header for an object of a listing-only plan, from the
/// description its `GetObject` returned. The features this build refuses to
/// copy are refused here, before a byte of the object is sent: the listing
/// could not show them.
fn object_header(listed: &S3Object, described: S3Object) -> Result<Vec<u8>> {
    if described.size != listed.size {
        return Err(changed_size(&listed.key));
    }
    let unsupported = unsupported_object_features(&described);
    if !unsupported.is_empty() {
        return Err(BackupError::phase(
            Phase::Transfer,
            format!("S3 object {:?}: {}", listed.key, unsupported.join("; ")),
        ));
    }
    crate::headed::encode(&described, Phase::Transfer)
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
    Ok(open_object(s3, bucket, object, at).await?.0)
}

/// [`open_body`], with the object's description as this `GetObject` returned
/// it — the same fields `HeadObject` gives, read from the same response as
/// the bytes. Its size is the length of what was opened: the whole object only
/// from byte 0.
async fn open_object(
    s3: &ReadOnlyS3,
    bucket: &str,
    object: &S3Object,
    at: u64,
) -> Result<(ObjectBody, S3Object)> {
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
    let described = S3Object {
        key: object.key.clone(),
        size: response.content_length().unwrap_or(0).max(0) as u64,
        etag: response.e_tag().map(str::to_owned),
        content_type: response.content_type().map(str::to_owned),
        storage_class: response.storage_class().map(|v| v.as_str().to_owned()),
        server_side_encryption: response
            .server_side_encryption()
            .map(|v| v.as_str().to_owned()),
        metadata: response
            .metadata()
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .collect(),
        content_encoding: response.content_encoding().map(str::to_owned),
        cache_control: response.cache_control().map(str::to_owned),
        content_disposition: response.content_disposition().map(str::to_owned),
        content_language: response.content_language().map(str::to_owned),
        expires: response.expires_string().map(str::to_owned),
        website_redirect_location: response.website_redirect_location().map(str::to_owned),
        last_modified: None,
    };
    Ok((Box::new(response.body.into_async_read()), described))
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
/// the object is no longer the one the plan describes. With `headed` (a
/// listing-only plan), also the object's in-stream header, from the same
/// `GetObject`, and its tag and ACL probe, made alongside it.
async fn fetch_whole(
    s3: ReadOnlyS3,
    params: Arc<S3Params>,
    object: S3Object,
    headed: bool,
) -> Result<(Option<Vec<u8>>, Vec<u8>)> {
    let (fetched, probe) = futures_util::future::join(
        fetch_body(&s3, &params.bucket, &object),
        transfer_probe(&s3, &params, &object.key, headed),
    )
    .await;
    let (body, described) = fetched?;
    probe?;
    let header = headed
        .then(|| object_header(&object, described))
        .transpose()?;
    Ok((header, body))
}

/// The body of [`fetch_whole`], and the description its `GetObject` returned.
async fn fetch_body(
    s3: &ReadOnlyS3,
    bucket: &str,
    object: &S3Object,
) -> Result<(Vec<u8>, S3Object)> {
    let (s3, bucket, object) = (s3.clone(), bucket.to_owned(), object.clone());
    let size = usize::try_from(object.size).map_err(|_| {
        BackupError::phase(
            Phase::Transfer,
            format!("S3 object {:?} is too large to read whole", object.key),
        )
    })?;
    let mut whole = vec![0_u8; size];
    let (mut body, described) = open_object(&s3, &bucket, &object, 0).await?;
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
    Ok((whole, described))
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

/// The reason to give up the object `key`: [`changed_since_planned`]'s, or —
/// the destination restores best effort (`--dangerous-skip-verify`) — any
/// failure to read it. The source is only read either way; a cold run's audit
/// still compares it, whole, before and after.
fn given_up(hot: bool, best_effort: bool, key: &str, error: BackupError) -> Result<String> {
    match changed_since_planned(hot, error) {
        Ok(reason) => Ok(reason),
        Err(error) if best_effort => Ok(format!("S3 object {key:?} could not be read: {error}")),
        Err(error) => Err(error),
    }
}

/// What the transfer pipeline hands the sender for one plan item (by its
/// index in the plan), in plan order.
enum Ahead {
    /// A small object, already read whole, with the budget it occupies (and
    /// its in-stream header, in a listing-only plan).
    Fetched {
        index: usize,
        header: Option<Vec<u8>>,
        body: Vec<u8>,
        _permit: OwnedSemaphorePermit,
    },
    /// A large object, streamed by the sender itself.
    Stream { index: usize },
    /// A hot backup's small object that could not be read whole: replaced or
    /// removed since it was planned; or, for a destination that restores best
    /// effort, one that could not be read at all.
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
        self.announce_listing_only(state.objects.len());
        build_plan(&self.params, state.objects, state.policy, now_rfc3339())
    }

    async fn stream_out(&self, plan: &BackupPlan, sink: &mut dyn ChunkSink) -> Result<()> {
        let payload = decode_plan(plan, Phase::Transfer)?;
        // The plan, not this side's setting, says how its items are framed: the
        // destination reads them as the plan says.
        let headed = payload.headers_in_stream;
        let params = Arc::new(self.params.clone());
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
        // The destination restores best effort: an object that cannot be read
        // is given up, not a failure of the run.
        let best_effort = sink.best_effort();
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
                    let key = object.key.clone();
                    let fetch = fetch_whole(self.s3.clone(), Arc::clone(&params), object, headed);
                    let hot = self.params.hot_backup;
                    ahead.push_back(AbortOnDrop(tokio::spawn(async move {
                        match fetch.await {
                            Ok((header, body)) => Ok(Ahead::Fetched {
                                index,
                                header,
                                body,
                                _permit: permit,
                            }),
                            Err(error) => given_up(hot, best_effort, &key, error)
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
                Ahead::Fetched {
                    index,
                    header,
                    body,
                    ..
                } => {
                    let item = &plan.items[index];
                    if body.len() as u64 != item.estimated_bytes {
                        let error = changed_size(&item.name);
                        let reason =
                            given_up(self.params.hot_backup, best_effort, &item.name, error)?;
                        sink.skip_item(item.id, &reason).await?;
                        continue;
                    }
                    let mut hasher = blake3::Hasher::new();
                    let mut offset = 0_u64;
                    if let Some(header) = &header {
                        hasher.update(header);
                        sink.send_chunk(item.id, 0, header).await?;
                        offset = header.len() as u64;
                    }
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
                        .stream_object(item, objects[index], headed, &mut buffer, sink)
                        .await
                    {
                        // Whatever was sent of it is dropped by the destination.
                        let reason =
                            given_up(self.params.hot_backup, best_effort, &item.name, error)?;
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

    async fn begin_progressive(&self) -> Result<Option<ProgressiveStart>> {
        let phase = Phase::Analyze;
        let policy = self.read_policy(phase).await?;
        let policy_bytes = canonical_policy_bytes(policy.as_deref(), phase)?;
        let listing = crate::listing::list(
            source_pages(&self.s3, &self.params.bucket, phase),
            self.params.prefix.as_deref(),
            None,
            crate::listing::list_concurrency(),
            phase,
        );
        let (sender, mut feed) = tokio::sync::mpsc::channel(1);
        let task = AbortOnDrop(tokio::spawn(crate::progressive::cut(
            listing,
            crate::progressive::Rules {
                per_segment: segment_items(),
                single_plan: single_plan_items(),
                budget: SEGMENT_PLAN_BUDGET,
                object_cost: OBJECT_PLAN_COST,
            },
            policy_bytes,
            self.params.bucket.clone(),
            phase,
            sender,
        )));
        tracing::info!(
            bucket = %self.params.bucket,
            per_segment = segment_items(),
            "S3 listing started; a bucket larger than one plan is cut into segments as it is \
             listed, and the first is transferred while the rest is still being listed"
        );
        let first = feed.recv().await.ok_or_else(|| {
            BackupError::phase(phase, "S3 listing stopped before it handed anything over")
        })??;
        match first {
            Feed::Single(listed) => {
                *self
                    .single_listing
                    .lock()
                    .map_err(|_| BackupError::phase(phase, "S3 listing lock poisoned"))? =
                    Some(listed);
                Ok(Some(ProgressiveStart::Single))
            }
            Feed::Segment(cut) => {
                *self
                    .layout
                    .lock()
                    .map_err(|_| BackupError::phase(phase, "S3 layout lock poisoned"))? =
                    Some(Layout {
                        bounds: Vec::new(),
                        policy,
                        complete: false,
                    });
                *self.feed.lock().await = Some(FeedState {
                    feed,
                    first: Some(cut),
                    next_index: 0,
                    done: false,
                    _task: task,
                });
                Ok(Some(ProgressiveStart::Segmented))
            }
        }
    }

    async fn next_segment(&self) -> Result<Option<SegmentCut>> {
        let phase = Phase::Analyze;
        let mut feed = self.feed.lock().await;
        let state = feed
            .as_mut()
            .ok_or_else(|| BackupError::phase(phase, "S3 run was not cut into segments"))?;
        if state.done {
            return Ok(None);
        }
        let cut = match state.first.take() {
            Some(cut) => cut,
            None => match state.feed.recv().await {
                Some(Ok(Feed::Segment(cut))) => cut,
                Some(Ok(Feed::Single(_))) => {
                    return Err(BackupError::phase(
                        phase,
                        "S3 listing handed over a whole run in the middle of a segmented one",
                    ))
                }
                Some(Err(error)) => return Err(error),
                None => {
                    return Err(BackupError::phase(
                        phase,
                        "S3 listing stopped before it cut the last segment",
                    ))
                }
            },
        };
        let index = state.next_index;
        if index >= rb_core::plan::MAX_RUN_SEGMENTS {
            return Err(BackupError::phase(
                phase,
                format!(
                    "S3 bucket {:?} holds more than {} objects under the selected prefix: more \
                     than the {} segments of {} one run may have; narrow --prefix",
                    self.params.bucket,
                    cut.items_through.saturating_sub(cut.entries.len() as u64),
                    rb_core::plan::MAX_RUN_SEGMENTS,
                    segment_items()
                ),
            ));
        }
        {
            let mut layout = self
                .layout
                .lock()
                .map_err(|_| BackupError::phase(phase, "S3 layout lock poisoned"))?;
            let layout = layout
                .as_mut()
                .ok_or_else(|| BackupError::phase(phase, "S3 run was not cut into segments"))?;
            if layout.bounds.len() != index as usize || layout.complete {
                return Err(BackupError::phase(
                    phase,
                    format!("S3 segment {} was cut out of order", u64::from(index) + 1),
                ));
            }
            match &cut.upto {
                Some(upto) if !cut.last => layout.bounds.push(upto.clone()),
                None if cut.last => layout.complete = true,
                _ => {
                    return Err(BackupError::phase(
                        phase,
                        format!(
                            "S3 segment {} was cut without its bound",
                            u64::from(index) + 1
                        ),
                    ))
                }
            }
        }
        state.next_index = index.saturating_add(1);
        state.done = cut.last;
        tracing::info!(
            objects = cut.entries.len(),
            listed = cut.items_through,
            last = cut.last,
            "S3 segment {} cut from the listing",
            rb_core::plan::position(index, if cut.last { index + 1 } else { 0 })
        );
        self.cut_entries
            .lock()
            .map_err(|_| BackupError::phase(phase, "S3 segment lock poisoned"))?
            .insert(index, cut.entries);
        Ok(Some(SegmentCut {
            index,
            last: cut.last,
            items_through: cut.items_through,
            bytes_through: cut.bytes_through,
            fingerprint_through: cut.fingerprint_through,
        }))
    }

    async fn run_fingerprint_through(&self, index: u32) -> Result<String> {
        let upto = self.segment_range(index)?.upto;
        match upto {
            Some(upto) => {
                self.scan_fingerprint(Some(&KeyRange {
                    after: None,
                    upto: Some(upto),
                }))
                .await
            }
            None => self.scan_fingerprint(None).await,
        }
    }

    async fn run_fingerprint(&self) -> Result<String> {
        self.scan_fingerprint(None).await
    }

    async fn segment_fingerprint(&self, index: u32) -> Result<String> {
        // A segment's first fingerprint comes before its analysis, which takes
        // the state it read; a later one is an audit, and keeps nothing.
        let first = !self.segment_analyzed(index, Phase::Analyze)?;
        let state = self.read_segment(index, Phase::Analyze).await?;
        let objects = serde_json::to_vec(&state.objects).map_err(|error| {
            BackupError::phase_src(Phase::Analyze, "serialize S3 segment listing", error)
        })?;
        let mut hash = blake3::Hasher::new();
        hash.update(b"rust-backup/s3-segment-fingerprint/v1\n");
        hash.update(&index.to_le_bytes());
        hash.update(&objects);
        if first {
            if let Ok(mut cached) = self.segment_baseline.lock() {
                cached.insert(index, state);
            }
        }
        Ok(hash.finalize().to_hex().to_string())
    }

    async fn analyze_segment(&self, index: u32) -> Result<BackupPlan> {
        let cached = self
            .segment_baseline
            .lock()
            .ok()
            .and_then(|mut cached| cached.remove(&index));
        // Read before it counts as analyzed: a segment read here for the first
        // time — a hot backup's, which has no fingerprint before it — makes
        // its tag and ACL probes in the same pass as its headers.
        let state = match cached {
            Some(state) => state,
            None => self.read_segment(index, Phase::Analyze).await?,
        };
        if let Ok(mut analyzed) = self.analyzed_segments.lock() {
            analyzed.insert(index);
        }
        validate_source_fidelity(&self.s3, &self.params, &state.objects, state.probes).await?;
        self.announce_listing_only(state.objects.len());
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
        plan.payload = encode_payload(payload, Phase::Analyze)?;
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
        listed: None,
        headers_in_stream: params.listing_only,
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
        payload: encode_payload(payload, Phase::Analyze)?,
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
    // A listing-only plan probes each object while it reads it (`fetch_whole`,
    // `stream_object`): nothing more before the plan.
    if params.listing_only {
        return Ok(());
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
    probe_object_fidelity(s3, params, &object.key, Phase::Analyze).await
}

/// [`check_object_fidelity`] by key, for the pass that has not described the
/// object yet, and for a listing-only plan's transfer (`phase`).
async fn probe_object_fidelity(
    s3: &ReadOnlyS3,
    params: &S3Params,
    key: &str,
    phase: Phase,
) -> Result<()> {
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
    let tags = tags.map_err(|e| sdk_error(phase, format!("read S3 object tags {:?}", key), e))?;
    if !tags.tag_set().is_empty() {
        return Err(BackupError::phase(
            phase,
            format!(
                "S3 object {:?} has tags; object tags are not preserved",
                key
            ),
        ));
    }
    let acl = acl.map_err(|e| sdk_error(phase, format!("read S3 object ACL {:?}", key), e))?;
    let owner_id = acl.owner().and_then(|owner| owner.id());
    if !acl_is_owner_only_full_control(owner_id, acl.grants()) {
        return Err(BackupError::phase(
            phase,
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
    let listed = list_entries(s3, params, phase, range).await?;
    tracing::info!(
        bucket = %params.bucket,
        objects = listed.len(),
        "S3 listing complete"
    );
    describe_listed(s3, params, phase, probe, listed).await
}

/// The objects of `listed`, in key order, as a plan describes them; with
/// `probe`, each object's tag and ACL probe outcome as well.
async fn describe_listed(
    s3: &ReadOnlyS3,
    params: &S3Params,
    phase: Phase,
    probe: bool,
    listed: Vec<Listed>,
) -> Result<(Vec<S3Object>, Option<Vec<Option<BackupError>>>)> {
    let total = listed.len();
    if params.listing_only {
        // The listing is the catalog: key, size, ETag, storage class and
        // modification time. Each object's other headers come from the
        // `GetObject` that copies it, its tags and ACL with them.
        tracing::info!(
            bucket = %params.bucket,
            objects = total,
            "S3 catalog taken from the listing (listing-only: no per-object request before the \
             plan)"
        );
        return Ok((listed.into_iter().map(listed_object).collect(), None));
    }
    let keys: Vec<String> = listed.into_iter().map(|entry| entry.key).collect();
    if probe {
        tracing::info!(
            bucket = %params.bucket,
            objects = total,
            "reading S3 object headers, tags and ACLs"
        );
    } else {
        tracing::info!(
            bucket = %params.bucket,
            objects = total,
            "reading S3 object headers"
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
                probe_object_fidelity(s3, params, &key, phase),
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
async fn list_entries(
    s3: &ReadOnlyS3,
    params: &S3Params,
    phase: Phase,
    range: Option<&KeyRange>,
) -> Result<Vec<Listed>> {
    let mut keys: Vec<Listed> = Vec::new();
    let mut listing = crate::listing::list(
        source_pages(s3, &params.bucket, phase),
        params.prefix.as_deref(),
        range,
        crate::listing::list_concurrency(),
        phase,
    );
    while let Some(object) = listing.next().await {
        keys.push(object?);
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
                .customize()
                .config_override(crate::listing_timeouts())
                .send()
                .await
                .map_err(|e| sdk_error(phase, format!("list S3 bucket {bucket:?}"), e))?;
            crate::listing::page_of(&page, phase)
        })
    })
}

/// A listing-only plan's catalog entry: what `ListObjectsV2` says of the
/// object. The modification time makes the fingerprints built from it see a
/// copy of the object onto itself (new metadata, same bytes and ETag).
fn listed_object(listed: Listed) -> S3Object {
    S3Object {
        key: listed.key,
        size: listed.size,
        etag: (!listed.e_tag.is_empty()).then_some(listed.e_tag),
        storage_class: listed.storage_class,
        last_modified: (!listed.last_modified.is_empty()).then_some(listed.last_modified),
        ..S3Object::default()
    }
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
        last_modified: None,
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

    /// For a destination that restores best effort, any object that cannot be
    /// read is given up and named; for any other, only a hot backup's changed
    /// object is.
    #[test]
    fn a_best_effort_destination_lets_the_source_give_up_an_unreadable_object() {
        let denied = || BackupError::phase(Phase::Transfer, "AccessDenied");
        let reason = given_up(false, true, "k", denied()).expect("best effort: a skip");
        assert!(reason.contains("\"k\" could not be read"), "{reason}");
        assert!(reason.contains("AccessDenied"), "{reason}");
        assert!(given_up(false, false, "k", denied()).is_err());
        assert!(given_up(true, false, "k", denied()).is_err());
        let reason = given_up(true, false, "k", changed_size("k")).expect("hot: a skip");
        assert!(reason.contains("changed size"), "{reason}");
    }
}
