#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)
)]

//! S3-compatible, read-only source and streaming restore module.
//!
//! GET bodies are forwarded in wire-sized chunks. Restores use bounded (5 MiB)
//! multipart parts, never a staging file or a whole-object buffer.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use aws_config::BehaviorVersion;
use aws_credential_types::Credentials;
use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_sdk_s3::error::DisplayErrorContext;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart, ServerSideEncryption};
use aws_sdk_s3::Client;
use aws_types::region::Region;
use futures_util::stream::{self, StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::{mpsc, Semaphore};
use tokio::task::JoinSet;

use rb_core::best_effort::Failures;
use rb_core::channel::{ChunkEvent, ChunkSink, ChunkSource, ItemEvents};
use rb_core::error::{BackupError, Phase, Result};
use rb_core::module::{BackupModule, Destination, OverwriteTarget, Source, TargetParams};
use rb_core::plan::{human_bytes, summarize, BackupPlan, PlanItem, Preflight};
use rb_core::verification::{RestoreEvidence, VerificationReport, VerificationSink};
use rb_core::wire::CHUNK_SIZE;

mod headed;
mod listing;
mod progressive;
mod source;

use source::S3Source;

const PART_SIZE: usize = 5 * 1024 * 1024;
/// Bytes reserved for the part buffer before it grows. The part size itself is
/// derived from a peer-supplied item size, so it must never be handed to
/// `Vec::with_capacity` directly.
const INITIAL_PART_RESERVE: usize = 16 * CHUNK_SIZE;
const MAX_MULTIPART_PARTS: u64 = 10_000;
const MAX_S3_OBJECT_BYTES: u64 = 5 * 1024 * 1024 * 1024 * 1024;
/// The one server-side encryption mode a copy can reproduce: SSE-S3, whose
/// keys the provider owns. SSE-KMS names a key that exists in one account and
/// SSE-C needs the caller's key, so neither is portable.
const SSE_S3: &str = "AES256";

/// How many independent S3 requests the module keeps in flight at once: the
/// source's per-object probes, the destination's stale-key removal and its
/// read-back.
///
/// Every one of them is a network round-trip, and a bucket has as many objects
/// as it has. Issued one after another, a 1 000 000-object bucket cost roughly
/// five million *sequential* round-trips across the pre-run fingerprint,
/// analysis and the post-run fingerprint — days of wall clock spent almost
/// entirely waiting.
///
/// At 16 a bucket on a remote endpoint (~180 ms per round-trip) still read
/// fewer than 90 headers a second: describing 200 000 objects took 38 minutes.
/// 64 keeps the request rate far below what S3 allows per
/// prefix (thousands a second) and what a MinIO node serves, while cutting
/// every latency-bound pass four times.
pub(crate) const REQUEST_CONCURRENCY: usize = 64;

/// Objects up to this size travel through the transfer pipeline: the source
/// reads several of them ahead while it sends the current one, and the
/// destination stores several at once while it receives the next. One request
/// at a time made a bucket of small objects one round-trip per object on each
/// side — hours of waiting for a few gigabytes. Larger objects keep the
/// streaming path (multipart on the destination), whose memory is one part.
pub(crate) const PIPELINE_OBJECT_BYTES: u64 = PART_SIZE as u64;

/// Default of [`response_timeout`].
const DEFAULT_RESPONSE_TIMEOUT: Duration = Duration::from_secs(120);

/// How long an S3 request may wait for the first byte of its answer
/// (`RUST_BACKUP_S3_RESPONSE_TIMEOUT`, whole seconds; `0` or text that is not a
/// number fall back to the default, 120 s).
///
/// Without it a request the server never answered was waited for forever: a
/// MinIO of 2022 whose cached listing had lost a block kept one
/// `ListObjectsV2` of a segment's verification open for hours — the run stood
/// at "verify 100 %" until the 24 h verification bound. An unanswered request
/// now fails as a timeout, which the SDK retries on a new connection, and a
/// listing page is asked again afresh (`listing.rs`).
pub(crate) fn response_timeout() -> Duration {
    parse_response_timeout(
        std::env::var("RUST_BACKUP_S3_RESPONSE_TIMEOUT")
            .ok()
            .as_deref(),
    )
}

fn parse_response_timeout(raw: Option<&str>) -> Duration {
    raw.and_then(|seconds| seconds.trim().parse::<u64>().ok())
        .filter(|seconds| *seconds > 0)
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_RESPONSE_TIMEOUT)
}

/// The timeouts of an upload (`PutObject`, `UploadPart`): no response timeout.
///
/// The SDK counts the response timeout from the start of the request, and an
/// upload's request is its body: at the pace of a slow link a part would time
/// out while it is still being sent, and a body already sent cannot be retried.
/// A body that stops moving is caught by the SDK's stalled-stream protection
/// instead.
fn upload_timeouts() -> aws_sdk_s3::config::Builder {
    aws_sdk_s3::config::Builder::new()
        .timeout_config(TimeoutConfig::builder().disable_read_timeout().build())
}

/// The timeouts of a listing request (`ListObjectsV2` of [`listing::list`]):
/// no response timeout of the SDK's own.
///
/// The listing waits for each page itself, and asks again — for longer — a
/// page the server left unanswered (`listing.rs`). With the SDK's timeout on
/// as well, both ran out at the same instant: the SDK's turned the request
/// into a "dispatch failure: timeout", which failed the whole analysis of a
/// 1.9.0 run against a MinIO slow under load, instead of the page being asked
/// again.
pub(crate) fn listing_timeouts() -> aws_sdk_s3::config::Builder {
    upload_timeouts()
}

/// Object bytes either side keeps in the pipeline at once, in KiB (the unit of
/// the semaphore permits that enforce it): 64 MiB. The pipeline holds whole
/// objects in memory — never on disk (I-NOTEMP) — so this is what bounds it.
pub(crate) const PIPELINE_BUDGET_KIB: u32 = 64 * 1024;

/// The permits one object of `bytes` takes from [`PIPELINE_BUDGET_KIB`]: its
/// size rounded up to KiB, at least one so that empty objects count too, and
/// never more than the whole budget (a single object must always fit).
pub(crate) fn pipeline_permits(bytes: u64) -> u32 {
    u32::try_from(bytes.div_ceil(1024))
        .unwrap_or(u32::MAX)
        .clamp(1, PIPELINE_BUDGET_KIB)
}

/// A spawned task that is aborted when its handle is dropped, so a pipeline
/// that fails or is interrupted does not leave requests running behind it.
pub(crate) struct AbortOnDrop<T>(pub(crate) tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl<T> std::future::Future for AbortOnDrop<T> {
    type Output = std::result::Result<T, tokio::task::JoinError>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::pin::Pin::new(&mut self.0).poll(cx)
    }
}

/// How many times one object's interrupted body is reopened before the run
/// fails.
const MAX_BODY_RESUMES: u32 = 3;

/// The longest key S3 accepts, in UTF-8 bytes.
const MAX_KEY_BYTES: usize = 1024;

#[derive(Clone, Serialize, Deserialize)]
pub struct S3Params {
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub region: Option<String>,
    pub bucket: String,
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(default)]
    pub access_key: Option<String>,
    #[serde(default)]
    pub secret_key: Option<String>,
    /// Force path-style addressing. Unset means "path style when a custom
    /// endpoint is configured", which is what MinIO and most S3-compatible
    /// deployments need; an explicit value always wins so `path_style: false`
    /// against a custom endpoint is honoured instead of silently overridden.
    #[serde(default)]
    pub path_style: Option<bool>,
    /// Permit destination bucket creation when absent.
    #[serde(default)]
    pub create_bucket: bool,
    /// Permit replacement of an existing destination object.
    #[serde(default)]
    pub overwrite: bool,
    /// Both sides: a hot backup of a bucket that stays in use
    /// (`--hot-backup`). The source is not audited for immutability; every
    /// object is copied as it is when it is read, and one replaced or removed
    /// by then is skipped instead of failing the run. The destination accepts
    /// such a plan only with it.
    #[serde(default)]
    pub hot_backup: bool,
    /// Source: build the plan from the listing alone (`--listing-only`). No
    /// `HeadObject`, `GetObjectTagging` or `GetObjectAcl` per object before the
    /// plan: each object's headers travel in its own stream, ahead of its
    /// bytes, taken from the `GetObject` that reads it, and its tag and ACL
    /// probes run alongside that read. The destination follows the plan and
    /// needs no setting of its own.
    #[serde(default)]
    pub listing_only: bool,
    /// Destination: restore best effort (`--dangerous-skip-verify`). Nothing
    /// is read back; an object that cannot be stored is recorded and the
    /// restore goes on with the next; nothing is removed to undo the run (an
    /// unfinished multipart upload is still aborted: S3 shows no object for
    /// it). The run is reported NOT VERIFIED.
    #[serde(default)]
    pub dangerous_skip_verify: bool,
}

impl fmt::Debug for S3Params {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Params")
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("access_key", &self.access_key)
            .field(
                "secret_key",
                &self.secret_key.as_ref().map(|_| "[REDACTED]"),
            )
            .field("path_style", &self.path_style)
            .field("create_bucket", &self.create_bucket)
            .field("overwrite", &self.overwrite)
            .field("hot_backup", &self.hot_backup)
            .field("listing_only", &self.listing_only)
            .field("dangerous_skip_verify", &self.dangerous_skip_verify)
            .finish()
    }
}

/// Self-contained object catalog carried in [`BackupPlan::payload`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct S3Plan {
    #[serde(default)]
    pub source_endpoint: Option<String>,
    pub source_bucket: String,
    #[serde(default)]
    pub source_prefix: Option<String>,
    /// The object catalog. A listing-only plan carries it under `listed`
    /// instead and leaves this key out of the JSON, so a release that cannot
    /// read headers from the stream fails to decode the plan at preflight
    /// rather than storing header bytes as object content.
    #[serde(default)]
    pub objects: Vec<S3Object>,
    /// A listing-only plan's catalog (see `objects`); decoding the plan moves
    /// it into `objects` and sets [`S3Plan::headers_in_stream`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listed: Option<Vec<S3Object>>,
    /// Each item's stream opens with its object's description (`headed.rs`):
    /// the catalog came from the listing alone and holds only key, size, ETag,
    /// storage class and modification time.
    #[serde(skip)]
    pub headers_in_stream: bool,
    /// Captured only when source credentials allow it.
    #[serde(default)]
    pub policy: Option<String>,
    /// The part of the prefix this plan covers when it is one segment of a
    /// segmented run; `None` for the whole prefix. The destination scopes its
    /// preflight, `--overwrite` and read-back to the same part.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range: Option<KeyRange>,
}

/// A contiguous part of a prefix, as keys relative to the prefix:
/// `after < key <= upto`, either bound absent for "unbounded". The segments of
/// a run are cut so that their ranges cover every possible key exactly once —
/// the first has no lower bound, the last no upper one, and each upper bound is
/// the next one's lower bound — so an object that appears between two
/// listings still lands in exactly one segment.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyRange {
    #[serde(default)]
    pub after: Option<String>,
    #[serde(default)]
    pub upto: Option<String>,
}

impl KeyRange {
    /// Whether relative key `key` lies in the range.
    pub fn contains(&self, key: &str) -> bool {
        self.after.as_deref().is_none_or(|after| key > after)
            && self.upto.as_deref().is_none_or(|upto| key <= upto)
    }

    /// The range as full keys under `prefix`.
    pub(crate) fn under(&self, prefix: Option<&str>) -> KeyRange {
        let prefix = prefix.unwrap_or("");
        KeyRange {
            after: self.after.as_ref().map(|after| format!("{prefix}{after}")),
            upto: self.upto.as_ref().map(|upto| format!("{prefix}{upto}")),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct S3Object {
    pub key: String,
    pub size: u64,
    #[serde(default)]
    pub etag: Option<String>,
    #[serde(default)]
    pub content_type: Option<String>,
    #[serde(default)]
    pub storage_class: Option<String>,
    /// Source SSE mode. It is deliberately rejected because destination SSE
    /// headers/keys are not portable across S3 providers.
    #[serde(default)]
    pub server_side_encryption: Option<String>,
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
    /// HTTP entity headers. They are part of the object, not decoration: an
    /// object stored gzip-compressed is unreadable without its
    /// `Content-Encoding`, and the payload digest cannot notice their loss
    /// because the bytes are identical either way.
    #[serde(default)]
    pub content_encoding: Option<String>,
    #[serde(default)]
    pub cache_control: Option<String>,
    #[serde(default)]
    pub content_disposition: Option<String>,
    #[serde(default)]
    pub content_language: Option<String>,
    #[serde(default)]
    pub expires: Option<String>,
    #[serde(default)]
    pub website_redirect_location: Option<String>,
    /// The listing's modification time (`seconds.nanoseconds`), set only for
    /// an object described by the listing alone (`listing_only`): its
    /// fingerprint then commits to it, so a copy of the object onto itself
    /// with new metadata — same ETag, same size — still shows. Absent, and
    /// left out of the JSON, for one described by `HeadObject`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_modified: Option<String>,
}

impl S3Object {
    /// The entity headers that must survive a 1:1 restore, as (name, value)
    /// pairs, for diagnostics and comparison.
    fn entity_headers(&self) -> [(&'static str, Option<&str>); 6] {
        [
            ("content-type", self.content_type.as_deref()),
            ("content-encoding", self.content_encoding.as_deref()),
            ("cache-control", self.cache_control.as_deref()),
            ("content-disposition", self.content_disposition.as_deref()),
            ("content-language", self.content_language.as_deref()),
            (
                "website-redirect-location",
                self.website_redirect_location.as_deref(),
            ),
        ]
    }
}

pub struct Module;

#[async_trait]
impl BackupModule for Module {
    fn name(&self) -> &'static str {
        "s3"
    }

    fn max_carriers(&self) -> u32 {
        // Multipart upload processing follows strict plan order.
        1
    }
    fn version_support(&self) -> &'static str {
        "S3-compatible (AWS S3, MinIO)"
    }
    fn param_names(&self) -> &'static [&'static str] {
        rb_core::config::struct_fields::<S3Params>()
    }

    fn supports_hot_backup(&self) -> bool {
        // Not a snapshot — S3 has none — but every object read whole under
        // `If-Match`, and the ones that changed meanwhile skipped.
        true
    }
    async fn open_source(&self, params: &TargetParams) -> Result<Box<dyn Source>> {
        let params: S3Params = params.deserialize()?;
        validate_params(&params)?;
        Ok(Box::new(S3Source::new(params).await))
    }
    async fn open_destination(&self, params: &TargetParams) -> Result<Box<dyn Destination>> {
        let params: S3Params = params.deserialize()?;
        validate_params(&params)?;
        Ok(Box::new(S3Destination {
            failures: params.dangerous_skip_verify.then(Failures::new),
            params,
            headers: std::sync::Mutex::new(BTreeMap::new()),
            scope: std::sync::Mutex::new(None),
        }))
    }
}

pub fn module() -> Arc<dyn BackupModule> {
    Arc::new(Module)
}
struct S3Destination {
    params: S3Params,
    /// The header that opened each item of a listing-only plan, exactly as it
    /// arrived (transport-verified as part of the item's digest), kept from
    /// `stream_in` for `verify`: the read-back emits it again ahead of the
    /// object it reads, and checks the restored headers against it.
    headers: std::sync::Mutex<BTreeMap<u32, Vec<u8>>>,
    /// With `--overwrite`, the destination keys the preflight listed, and the
    /// range they were listed in, taken by the `stream_in` that follows: the
    /// stale keys it removes are the ones the preflight found, instead of a
    /// second listing of the same range before the first byte.
    scope: std::sync::Mutex<Option<ListedScope>>,
    /// The ledger of a best-effort restore (`--dangerous-skip-verify`).
    failures: Option<Failures>,
}

/// The small-object upload pipeline of one `stream_in`, and the in-stream
/// headers of a listing-only plan it received.
struct Pipeline {
    budget: Arc<Semaphore>,
    /// Each upload in flight, ending with the source key it stores.
    uploads: JoinSet<(String, Result<()>)>,
    headers: BTreeMap<u32, Vec<u8>>,
    header_bytes: usize,
}

/// The destination keys of one range, as the preflight listed them.
struct ListedScope {
    range: Option<KeyRange>,
    keys: BTreeSet<String>,
}

/// What `--overwrite` puts at stake, for the operator to confirm before
/// anything is applied; `None` without `--overwrite`. Named by the bucket, and
/// the prefix is spelled out, because an empty one puts the whole bucket in
/// scope of the stale-object removal. The keys are never shown.
fn overwrite_target(params: &S3Params) -> Option<OverwriteTarget> {
    if !params.overwrite {
        return None;
    }
    let prefix = params
        .prefix
        .as_deref()
        .filter(|prefix| !prefix.is_empty())
        .map_or_else(|| "(none: the WHOLE bucket)".to_string(), str::to_string);
    Some(OverwriteTarget {
        confirm: params.bucket.clone(),
        identity: vec![
            (
                "endpoint".into(),
                params
                    .endpoint
                    .clone()
                    .unwrap_or_else(|| "AWS S3 (default endpoint)".into()),
            ),
            (
                "region".into(),
                params.region.clone().unwrap_or_else(|| "(default)".into()),
            ),
            ("bucket".into(), params.bucket.clone()),
            ("prefix".into(), prefix),
        ],
        effect: "every object under the prefix that the plan does not name is DELETED before \
                 the first payload byte, the objects it names are REPLACED as they arrive, and \
                 a different bucket policy is replaced by the source's"
            .into(),
    })
}

fn validate_params(params: &S3Params) -> Result<()> {
    if params.bucket.trim().is_empty() {
        return Err(BackupError::Config("s3.bucket must not be empty".into()));
    }
    if params.access_key.is_some() != params.secret_key.is_some() {
        return Err(BackupError::Config(
            "s3.access_key and s3.secret_key must be supplied together".into(),
        ));
    }
    Ok(())
}

/// An AWS SDK failure as a phase-tagged error that says what went wrong.
///
/// The SDK's own `Display` names only the error's variant — `service error`,
/// `dispatch failure` — so `get S3 object "a/b": service error` was all an
/// operator ever saw of a missing key, a denied request or a refused
/// connection. [`DisplayErrorContext`] walks the source chain down to the
/// provider's code and message.
pub(crate) fn sdk_error<E: std::error::Error>(
    phase: Phase,
    context: impl fmt::Display,
    error: E,
) -> BackupError {
    BackupError::phase(phase, format!("{context}: {}", DisplayErrorContext(error)))
}

/// The HTTP status of a failed request, when a response came back at all.
pub(crate) fn http_status<E>(
    error: &aws_sdk_s3::error::SdkError<E, aws_sdk_s3::config::http::HttpResponse>,
) -> Option<u16> {
    error
        .raw_response()
        .map(|response| response.status().as_u16())
}

/// Create the destination bucket, supplying the location constraint every AWS
/// region except `us-east-1` requires. Without it AWS answers
/// `IllegalLocationConstraintException` and every restore into a missing bucket
/// outside `us-east-1` fails after the plan was already accepted.
async fn create_destination_bucket(client: &Client, params: &S3Params) -> Result<()> {
    let mut request = client.create_bucket().bucket(&params.bucket);
    if let Some(region) = client.config().region().map(|region| region.to_string()) {
        if region != "us-east-1" {
            request = request.create_bucket_configuration(
                aws_sdk_s3::types::CreateBucketConfiguration::builder()
                    .location_constraint(aws_sdk_s3::types::BucketLocationConstraint::from(
                        region.as_str(),
                    ))
                    .build(),
            );
        }
    }
    request.send().await.map_err(|e| {
        sdk_error(
            Phase::Apply,
            format!("create S3 bucket {:?}", params.bucket),
            e,
        )
    })?;
    Ok(())
}

/// Whether the destination bucket exists.
///
/// Only a 404 means "missing". Any other failure — a 403 from a credential
/// that may not `HeadBucket`, a refused connection — used to read as missing
/// too: preflight then promised `create_bucket` a bucket it could never
/// create, and the run failed at `CreateBucket` after the plan was accepted.
async fn bucket_exists(client: &Client, bucket: &str, phase: Phase) -> Result<bool> {
    match client.head_bucket().bucket(bucket).send().await {
        Ok(_) => Ok(true),
        Err(error)
            if error
                .as_service_error()
                .is_some_and(|service| service.is_not_found())
                || http_status(&error) == Some(404) =>
        {
            Ok(false)
        }
        Err(error) => Err(sdk_error(
            phase,
            format!("check destination S3 bucket {bucket:?}"),
            error,
        )),
    }
}

pub(crate) fn unsupported_object_features(object: &S3Object) -> Vec<String> {
    let mut unsupported = Vec::new();
    if object.size > MAX_S3_OBJECT_BYTES {
        unsupported.push("object exceeds S3's 5 TiB object limit".into());
    }
    if let Some(storage_class) = &object.storage_class {
        if storage_class != "STANDARD" {
            unsupported.push(format!("storage class {storage_class} is not preserved"));
        }
    }
    if let Some(mode) = &object.server_side_encryption {
        if mode != SSE_S3 {
            unsupported.push(format!(
                "server-side encryption {mode} is not preserved (only {SSE_S3}, SSE-S3, is)"
            ));
        }
    }
    if let Some(expires) = &object.expires {
        // S3 exposes `Expires` as an HTTP date on read but takes a timestamp on
        // write; rather than guess at a lossy re-encoding, refuse the object so
        // the header is never silently dropped.
        unsupported.push(format!("Expires header {expires:?} is not preserved"));
    }
    unsupported
}

pub(crate) fn acl_is_owner_only_full_control(
    owner_id: Option<&str>,
    grants: &[aws_sdk_s3::types::Grant],
) -> bool {
    let [grant] = grants else { return false };
    let Some(grantee) = grant.grantee() else {
        return false;
    };
    let owner_id = owner_id.filter(|id| !id.is_empty());
    let grantee_id = grantee.id().filter(|id| !id.is_empty());
    grant
        .permission()
        .is_some_and(|permission| permission.as_str() == "FULL_CONTROL")
        && grantee.r#type().as_str() == "CanonicalUser"
        && grantee_id == owner_id
        && grantee.email_address().is_none()
        && grantee.uri().is_none()
}

pub(crate) async fn client(params: &S3Params) -> Client {
    let region = Region::new(params.region.clone().unwrap_or_else(|| "us-east-1".into()));
    let mut loader = aws_config::defaults(BehaviorVersion::latest()).region(region);
    if let (Some(access), Some(secret)) = (&params.access_key, &params.secret_key) {
        loader = loader.credentials_provider(Credentials::new(
            access,
            secret,
            None,
            None,
            "rust-backup",
        ));
    }
    let shared = loader.load().await;
    let mut config = aws_sdk_s3::config::Builder::from(&shared);
    if let Some(endpoint) = &params.endpoint {
        config = config.endpoint_url(endpoint);
    }
    config = config.force_path_style(
        params
            .path_style
            .unwrap_or_else(|| params.endpoint.is_some()),
    );
    // Merged into the SDK's defaults: the connect timeout stays as it is.
    config = config.timeout_config(
        TimeoutConfig::builder()
            .read_timeout(response_timeout())
            .build(),
    );
    Client::from_conf(config.build())
}

/// The destination keys under `prefix`, limited to `range` (full keys) when
/// the plan is one segment of a segmented run: listing starts after the
/// range's lower bound and stops past its upper one, so a segment costs the
/// listing of its own part, not of the whole prefix.
async fn list_keys(
    client: &Client,
    bucket: &str,
    prefix: Option<&str>,
    range: Option<&KeyRange>,
    phase: Phase,
) -> Result<BTreeSet<String>> {
    let (client, owned_bucket) = (client.clone(), bucket.to_owned());
    let pages: listing::PageFn = std::sync::Arc::new(move |request: listing::PageRequest| {
        let (client, bucket) = (client.clone(), owned_bucket.clone());
        Box::pin(async move {
            let page = client
                .list_objects_v2()
                .bucket(&bucket)
                .set_prefix((!request.prefix.is_empty()).then_some(request.prefix))
                .delimiter("/")
                .set_start_after(request.start_after)
                .set_continuation_token(request.token)
                .customize()
                .config_override(listing_timeouts())
                .send()
                .await
                .map_err(|error| sdk_error(phase, "list destination S3 scope", error))?;
            listing::page_of(&page, phase)
        })
    });
    let mut keys = BTreeSet::new();
    let mut listed = listing::list(pages, prefix, range, listing::list_concurrency(), phase);
    while let Some(object) = listed.next().await {
        keys.insert(object?.key);
    }
    Ok(keys)
}

/// The destination part of the plan's scope, as full keys, when the plan is a
/// segment.
fn destination_range(payload: &S3Plan, params: &S3Params) -> Option<KeyRange> {
    payload
        .range
        .as_ref()
        .map(|range| range.under(params.prefix.as_deref()))
}

pub(crate) fn now_rfc3339() -> String {
    let seconds = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    let days = seconds.div_euclid(86_400);
    let rem = seconds.rem_euclid(86_400);
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    let y = y + if m <= 2 { 1 } else { 0 };
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60
    )
}

pub(crate) fn decode_plan(plan: &BackupPlan, phase: Phase) -> Result<S3Plan> {
    if plan.module != "s3" {
        return Err(BackupError::phase(phase, "plan is not an S3 plan"));
    }
    let mut payload: S3Plan = serde_json::from_value(plan.payload.clone())
        .map_err(|e| BackupError::phase(phase, format!("invalid S3 plan payload: {e}")))?;
    if let Some(listed) = payload.listed.take() {
        if !payload.objects.is_empty() {
            return Err(BackupError::phase(
                phase,
                "invalid S3 plan payload: both `objects` and `listed`",
            ));
        }
        payload.objects = listed;
        payload.headers_in_stream = true;
    }
    Ok(payload)
}

/// The JSON of `payload` as a plan carries it: a listing-only catalog under
/// `listed`, with no `objects` key at all (see [`S3Plan::objects`]).
pub(crate) fn encode_payload(mut payload: S3Plan, phase: Phase) -> Result<serde_json::Value> {
    let headed = payload.headers_in_stream;
    if headed {
        payload.listed = Some(std::mem::take(&mut payload.objects));
    }
    let mut value = serde_json::to_value(payload)
        .map_err(|e| BackupError::phase(phase, format!("serialize S3 plan: {e}")))?;
    if headed {
        if let Some(map) = value.as_object_mut() {
            map.remove("objects");
        }
    }
    Ok(value)
}

fn target_key(payload: &S3Plan, target_prefix: Option<&str>, source_key: &str) -> Result<String> {
    let relative = match payload.source_prefix.as_deref() {
        Some(prefix) => source_key.strip_prefix(prefix).ok_or_else(|| {
            BackupError::phase(Phase::Validate, "S3 plan object lies outside source prefix")
        })?,
        None => source_key,
    };
    Ok(format!("{}{}", target_prefix.unwrap_or(""), relative))
}

/// The target keys S3 would refuse, each with the source key it comes from.
fn unstorable_target_keys(payload: &S3Plan, target_keys: &[String]) -> Vec<String> {
    payload
        .objects
        .iter()
        .zip(target_keys)
        .filter_map(|(object, key)| {
            if key.is_empty() {
                Some(format!(
                    "{:?} maps to an empty key (it equals the source prefix; set a destination prefix)",
                    object.key
                ))
            } else if key.len() > MAX_KEY_BYTES {
                Some(format!(
                    "{:?} maps to a {}-byte key, over the {MAX_KEY_BYTES}-byte limit",
                    object.key,
                    key.len()
                ))
            } else {
                None
            }
        })
        .collect()
}

/// The bucket policy an existing destination bucket carries before the restore.
#[derive(Debug)]
enum DestinationPolicy {
    Absent,
    Present(String),
    /// Not readable or not supported; the restore would fail on it at the end.
    Unusable(String),
}

async fn read_destination_policy(client: &Client, bucket: &str) -> Result<DestinationPolicy> {
    let error = match client.get_bucket_policy().bucket(bucket).send().await {
        Ok(response) => {
            return Ok(match response.policy() {
                Some(policy) => DestinationPolicy::Present(policy.to_owned()),
                None => DestinationPolicy::Absent,
            })
        }
        Err(error) => error,
    };
    let code = error
        .as_service_error()
        .and_then(|service| service.meta().code());
    match source::policy_error_kind(code, http_status(&error)) {
        source::PolicyError::Absent => Ok(DestinationPolicy::Absent),
        source::PolicyError::Unreadable(_) => Ok(DestinationPolicy::Unusable(
            sdk_error(Phase::Validate, "read destination bucket policy", error).to_string(),
        )),
        source::PolicyError::Failed => Err(sdk_error(
            Phase::Validate,
            "read destination bucket policy",
            error,
        )),
    }
}

/// Whether the source's bucket policy (`wanted`, canonical bytes) may be put
/// on a destination bucket that already exists.
///
/// The policy governs the whole bucket, not the restored prefix: replacing a
/// different one is as destructive as replacing an object, so it takes the same
/// `overwrite` consent. A destination that cannot read or hold a policy is
/// refused here rather than after the last object, where the restore used to
/// fail on `PutBucketPolicy` or on the policy read-back.
fn policy_replacement(
    wanted: &[u8],
    current: &DestinationPolicy,
    overwrite: bool,
) -> (bool, String) {
    match current {
        DestinationPolicy::Absent => (
            true,
            "destination bucket has no policy; the source's will be applied".to_string(),
        ),
        DestinationPolicy::Unusable(why) => (
            false,
            format!("the source bucket policy cannot be restored and verified here: {why}"),
        ),
        DestinationPolicy::Present(policy) => {
            // A policy the destination already holds but that is not valid
            // JSON can only differ from the source's.
            let same = canonical_policy_bytes(Some(policy), Phase::Validate)
                .map(|bytes| bytes == wanted)
                .unwrap_or(false);
            if same {
                (
                    true,
                    "destination bucket policy already matches the source's".to_string(),
                )
            } else if overwrite {
                (
                    true,
                    "destination bucket policy will be replaced by the source's (--overwrite)"
                        .to_string(),
                )
            } else {
                (
                    false,
                    "destination bucket has a different policy, which governs the whole bucket; \
                     set overwrite=true to permit replacing it with the source's"
                        .to_string(),
                )
            }
        }
    }
}

/// Preserve bucket-policy semantics when source and destination bucket names
/// differ. S3 policies address the bucket by ARN, so copying the source JSON
/// verbatim would produce a policy that no longer governs the restored bucket.
fn translated_policy(
    policy: &str,
    source_bucket: &str,
    destination_bucket: &str,
    phase: Phase,
) -> Result<String> {
    let mut value: serde_json::Value = serde_json::from_str(policy).map_err(|error| {
        BackupError::phase(phase, format!("source S3 policy is invalid JSON: {error}"))
    })?;
    let source_arn = format!("arn:aws:s3:::{source_bucket}");
    let destination_arn = format!("arn:aws:s3:::{destination_bucket}");
    rewrite_bucket_arns(&mut value, &source_arn, &destination_arn);
    serde_json::to_string(&value)
        .map_err(|error| BackupError::phase_src(phase, "serialize translated S3 policy", error))
}

fn rewrite_bucket_arns(value: &mut serde_json::Value, source: &str, destination: &str) {
    match value {
        serde_json::Value::String(string) => {
            if string == source {
                *string = destination.to_string();
            } else if let Some(suffix) = string.strip_prefix(source) {
                if suffix.starts_with('/') {
                    *string = format!("{destination}{suffix}");
                }
            }
        }
        serde_json::Value::Array(values) => {
            for value in values {
                rewrite_bucket_arns(value, source, destination);
            }
        }
        serde_json::Value::Object(values) => {
            for value in values.values_mut() {
                rewrite_bucket_arns(value, source, destination);
            }
        }
        _ => {}
    }
}

fn canonicalize_policy(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Array(values) => {
            for value in values.iter_mut() {
                canonicalize_policy(value);
            }
            // IAM policy Statement/Action/Resource/condition-value arrays are
            // sets. Providers may return them in a different order after PUT.
            values.sort_by_key(|value| serde_json::to_string(value).unwrap_or_default());
        }
        serde_json::Value::Object(values) => {
            for value in values.values_mut() {
                canonicalize_policy(value);
            }
            // `serde_json/preserve_order` can be enabled transitively in the
            // full workspace.  Sort keys explicitly so fingerprint bytes do
            // not depend on provider or feature-set insertion order.
            values.sort_keys();
        }
        _ => {}
    }
}

pub(crate) fn canonical_policy_bytes(policy: Option<&str>, phase: Phase) -> Result<Vec<u8>> {
    let Some(policy) = policy else {
        return Ok(Vec::new());
    };
    let mut value: serde_json::Value = serde_json::from_str(policy).map_err(|error| {
        BackupError::phase(phase, format!("source S3 policy is invalid JSON: {error}"))
    })?;
    canonicalize_policy(&mut value);
    serde_json::to_vec(&value)
        .map_err(|error| BackupError::phase_src(phase, "serialize canonical S3 policy", error))
}

#[async_trait]
impl Destination for S3Destination {
    async fn probe(&self) -> Result<()> {
        let client = client(&self.params).await;
        match bucket_exists(&client, &self.params.bucket, Phase::Connect).await? {
            true => Ok(()),
            false if self.params.create_bucket => Ok(()),
            false => Err(BackupError::phase(
                Phase::Connect,
                format!(
                    "destination S3 bucket {:?} is missing; set create_bucket=true to permit \
                     creation",
                    self.params.bucket
                ),
            )),
        }
    }

    fn overwrite_target(&self) -> Option<OverwriteTarget> {
        overwrite_target(&self.params)
    }

    fn accepts_hot_backup(&self) -> bool {
        self.params.hot_backup
    }

    fn best_effort(&self) -> Option<Failures> {
        self.failures.clone()
    }

    fn accepts_segments(&self) -> bool {
        // Preflight, `--overwrite` and the read-back are all scoped to the
        // plan's key range (`S3Plan::range`), and the ranges of a run's
        // segments partition the prefix.
        true
    }

    fn max_carriers(&self) -> usize {
        // One ordered multipart loop: `restore_object` consumes exactly one
        // item's events inline. Stated here because this is the value the
        // session actually negotiates against.
        1
    }

    async fn validate(&self, plan: &BackupPlan) -> Result<Preflight> {
        let payload = decode_plan(plan, Phase::Validate)?;
        let client = client(&self.params).await;
        let (exists, result) =
            match bucket_exists(&client, &self.params.bucket, Phase::Validate).await {
                Ok(true) => (
                    true,
                    Preflight::pass().check("bucket", true, "destination bucket is accessible"),
                ),
                Ok(false) if self.params.create_bucket => (
                    false,
                    Preflight::pass().check("bucket", true, "destination bucket will be created"),
                ),
                // Guards: a bucket nobody allowed this run to create, or one it
                // cannot reach, is a refusal even for a best-effort restore.
                Ok(false) => (
                    false,
                    Preflight::pass().guard(
                        "bucket",
                        false,
                        "destination bucket is missing; set create_bucket=true to permit creation",
                    ),
                ),
                Err(error) => (
                    false,
                    Preflight::pass().guard("bucket", false, error.to_string()),
                ),
            };
        // The destination never trusts the source's own fidelity gate: the plan
        // arrives over the wire, so every bound the restore relies on is
        // re-checked here, before any byte is applied.
        let mut plan_faults: Vec<String> = Vec::new();
        for object in &payload.objects {
            for fault in unsupported_object_features(object) {
                plan_faults.push(format!("{}: {fault}", object.key));
            }
        }
        for item in &plan.items {
            match payload.objects.get(item.id as usize) {
                Some(object) if object.size == item.estimated_bytes => {}
                Some(object) => plan_faults.push(format!(
                    "{}: plan item {} declares {} bytes but the object catalog says {}",
                    object.key, item.id, item.estimated_bytes, object.size
                )),
                None => plan_faults.push(format!("plan item {} has no S3 object", item.id)),
            }
        }
        // A segment's objects must all lie in its key range: the destination
        // scopes the collision check, `--overwrite` and the read-back to the
        // range, so an object outside it would land in another segment's part
        // of the prefix unchecked.
        if let Some(range) = &payload.range {
            for object in &payload.objects {
                let relative = match payload.source_prefix.as_deref() {
                    Some(prefix) => object.key.strip_prefix(prefix),
                    None => Some(object.key.as_str()),
                };
                if !relative.is_some_and(|relative| range.contains(relative)) {
                    plan_faults.push(format!(
                        "{}: outside the key range of its segment",
                        object.key
                    ));
                }
            }
        }
        let mut result = result.check(
            "plan-fidelity",
            plan_faults.is_empty(),
            if plan_faults.is_empty() {
                "every plan item matches a restorable object catalog entry".to_string()
            } else {
                format!("unrestorable plan: {}", summarize(&plan_faults))
            },
        );

        // Two plan items that map to the same target key would silently
        // overwrite each other and still verify, because the expected key set
        // is a set.
        let mut target_keys = Vec::with_capacity(payload.objects.len());
        for object in &payload.objects {
            target_keys.push(target_key(
                &payload,
                self.params.prefix.as_deref(),
                &object.key,
            )?);
        }
        let mut duplicates: Vec<String> = Vec::new();
        {
            let mut seen = BTreeSet::new();
            for key in &target_keys {
                if !seen.insert(key.clone()) {
                    duplicates.push(key.clone());
                }
            }
        }
        // A multipart part is assembled whole in memory before it is uploaded,
        // and `part_size_for` scales it with the object so the part count stays
        // under S3's 10 000 limit — an object near the 5 TiB ceiling therefore
        // needs a ~524 MiB buffer on this host. Nothing on disk (I-NOTEMP
        // holds), but it is the destination's real peak and an operator must
        // see it before accepting the plan, not discover it as an OOM.
        let peak_part = peak_part_bytes(&payload.objects);
        result = result.check(
            "multipart-memory",
            true,
            format!(
                "largest object needs {} of destination memory for one multipart part",
                human_bytes(peak_part)
            ),
        );

        result = result.check(
            "target-keys",
            duplicates.is_empty(),
            if duplicates.is_empty() {
                "every source object maps to a distinct destination key".to_string()
            } else {
                format!(
                    "source objects collide on destination key(s): {}",
                    summarize(&duplicates)
                )
            },
        );

        // A key S3 cannot store was only discovered by the `PutObject` that
        // carried it, after the plan had been accepted and earlier objects
        // written.
        let unstorable = unstorable_target_keys(&payload, &target_keys);
        result = result.check(
            "target-key-names",
            unstorable.is_empty(),
            if unstorable.is_empty() {
                format!("every destination key is 1..={MAX_KEY_BYTES} bytes long")
            } else {
                format!(
                    "destination key(s) S3 cannot store: {}",
                    summarize(&unstorable)
                )
            },
        );

        if exists {
            if let Some(policy) = &payload.policy {
                let wanted = canonical_policy_bytes(
                    Some(&translated_policy(
                        policy,
                        &payload.source_bucket,
                        &self.params.bucket,
                        Phase::Validate,
                    )?),
                    Phase::Validate,
                )?;
                let current = read_destination_policy(&client, &self.params.bucket).await?;
                let (ok, detail) = policy_replacement(&wanted, &current, self.params.overwrite);
                // A guard: the policy the bucket has is replaced only with
                // `--overwrite`, best effort or not.
                result = result.guard("bucket-policy", ok, detail);
            }
            let expected: BTreeSet<_> = target_keys.iter().cloned().collect();
            let range = destination_range(&payload, &self.params);
            let actual = list_keys(
                &client,
                &self.params.bucket,
                self.params.prefix.as_deref(),
                range.as_ref(),
                Phase::Validate,
            )
            .await?;
            if !self.params.overwrite {
                // One aggregate check, not one per object: a 200 000-object
                // plan used to emit 200 000 log lines and bury the handful of
                // keys an operator actually has to act on.
                let collisions: Vec<String> = expected.intersection(&actual).cloned().collect();
                // A guard: an object the bucket holds is replaced only with
                // `--overwrite`, best effort or not.
                result = result.guard(
                    "object-collisions",
                    collisions.is_empty(),
                    if collisions.is_empty() {
                        format!("none of the {} target keys exist yet", expected.len())
                    } else {
                        format!(
                            "{} target object(s) already exist; set overwrite=true to permit replacement: {}",
                            collisions.len(),
                            summarize(&collisions)
                        )
                    },
                );
            }
            let unexpected: Vec<_> = actual.difference(&expected).cloned().collect();
            result = result.check(
                "destination-scope",
                unexpected.is_empty() || self.params.overwrite,
                if unexpected.is_empty() {
                    "destination prefix contains no objects outside the backup plan".to_string()
                } else if self.params.overwrite {
                    format!(
                        "{} stale object(s) will be removed from the destination prefix (--overwrite)",
                        unexpected.len()
                    )
                } else {
                    format!(
                        "destination prefix contains {} stale object(s) not in the source: {}; use --overwrite to replace the scope",
                        unexpected.len(),
                        summarize(&unexpected)
                    )
                },
            );
            if self.params.overwrite {
                self.keep_scope(ListedScope {
                    range,
                    keys: actual,
                });
            }
        }
        Ok(result)
    }

    async fn stream_in(&self, plan: &BackupPlan, source: &mut dyn ChunkSource) -> Result<()> {
        let payload = decode_plan(plan, Phase::Apply)?;
        let client = client(&self.params).await;
        if !bucket_exists(&client, &self.params.bucket, Phase::Apply).await? {
            if !self.params.create_bucket {
                return Err(BackupError::phase(
                    Phase::Apply,
                    "destination S3 bucket does not exist",
                ));
            }
            create_destination_bucket(&client, &self.params).await?;
        }
        if self.params.overwrite {
            self.remove_stale(&client, &payload).await?;
        }
        // Small objects are received whole and stored by background tasks, at
        // most REQUEST_CONCURRENCY and PIPELINE_BUDGET_KIB of them at a time,
        // while the next item is already being received. Each is one atomic
        // `PutObject` of a distinct key, so their completion order does not
        // matter; all of them have finished before the policy, the end of
        // stream and the read-back. Dropping the set (an error, an interrupt)
        // aborts whatever is still in flight.
        let mut pipeline = Pipeline {
            budget: Arc::new(Semaphore::new(PIPELINE_BUDGET_KIB as usize)),
            uploads: JoinSet::new(),
            headers: BTreeMap::new(),
            header_bytes: 0,
        };
        for item in &plan.items {
            while let Some(done) = pipeline.uploads.try_join_next() {
                let (what, outcome) = upload_outcome(done);
                self.settle(&what, outcome)?;
            }
            let mut events = ItemEvents::new(source, item.id);
            let restored = self
                .restore_item(&client, &payload, item, &mut events, &mut pipeline)
                .await;
            let Err(error) = restored else { continue };
            // A best-effort restore goes on with the next object, unless the
            // stream itself failed: then nothing further can arrive.
            let Some(failures) = &self.failures else {
                return Err(error);
            };
            if events.channel_failed() {
                return Err(error);
            }
            failures.record_error(format!("S3 object {:?}", item.name), &error);
            if !events.discard_rest().await {
                return Err(error);
            }
        }
        while let Some(done) = pipeline.uploads.join_next().await {
            let (what, outcome) = upload_outcome(done);
            self.settle(&what, outcome)?;
        }
        // A poisoned lock means a panic elsewhere; the read-back then finds no
        // header and fails closed, so the value is stored either way.
        *self
            .headers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = pipeline.headers;
        if let Some(policy) = &payload.policy {
            let restored = async {
                let policy = translated_policy(
                    policy,
                    &payload.source_bucket,
                    &self.params.bucket,
                    Phase::Apply,
                )?;
                client
                    .put_bucket_policy()
                    .bucket(&self.params.bucket)
                    .policy(policy)
                    .send()
                    .await
                    .map(drop)
                    .map_err(|e| sdk_error(Phase::Apply, "restore bucket policy", e))
            }
            .await;
            self.settle("the bucket policy", restored)?;
        }
        match source.next().await? {
            ChunkEvent::End => Ok(()),
            _ => Err(BackupError::phase(
                Phase::Apply,
                "received data beyond S3 plan",
            )),
        }
    }

    async fn verify(
        &self,
        plan: &BackupPlan,
        evidence: &RestoreEvidence,
    ) -> Result<VerificationReport> {
        let headers = std::mem::take(
            &mut *self
                .headers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        verify_restored_objects(&self.params, plan, evidence, &headers).await
    }
}

impl S3Destination {
    /// `result`, or — a best-effort restore — `Ok` once its error is recorded
    /// as `what`.
    fn settle(&self, what: &str, result: Result<()>) -> Result<()> {
        rb_core::best_effort::tolerate(self.failures.as_ref(), || what.to_string(), result)
            .map(drop)
    }

    /// `--overwrite`: remove the keys of the destination scope that are not in
    /// the plan, before the first payload byte. A best-effort restore records
    /// a key it cannot remove and goes on.
    async fn remove_stale(&self, client: &Client, payload: &S3Plan) -> Result<()> {
        let mut expected_keys = BTreeSet::new();
        for object in &payload.objects {
            let key = target_key(payload, self.params.prefix.as_deref(), &object.key);
            // A key that has no destination name has nothing to keep either;
            // its own item records why.
            if let Some(key) = rb_core::best_effort::tolerate(
                self.failures.as_ref(),
                || format!("S3 object {:?}", object.key),
                key,
            )? {
                expected_keys.insert(key);
            }
        }
        let range = destination_range(payload, &self.params);
        // The preflight of this plan listed the same range a moment ago.
        // A key that appeared in it since is not removed here, and the
        // read-back, which lists the range again, fails on it: the copy is
        // never certified with a stranger in its scope.
        let actual_keys = match self.take_scope(range.as_ref()) {
            Some(keys) => keys,
            None => {
                list_keys(
                    client,
                    &self.params.bucket,
                    self.params.prefix.as_deref(),
                    range.as_ref(),
                    Phase::Apply,
                )
                .await?
            }
        };
        // Independent requests: one at a time, an --overwrite into a
        // prefix of 100 000 stale keys was 100 000 sequential round-trips
        // before the first payload byte.
        let removals: Vec<_> = actual_keys
            .difference(&expected_keys)
            .map(|stale| {
                let request = client
                    .delete_object()
                    .bucket(&self.params.bucket)
                    .key(stale);
                async move {
                    request.send().await.map(|_| ()).map_err(|error| {
                        sdk_error(
                            Phase::Apply,
                            format!("remove stale S3 object {stale:?}"),
                            error,
                        )
                    })
                }
            })
            .collect();
        let mut removed = 0_usize;
        let mut outcomes = stream::iter(removals).buffer_unordered(REQUEST_CONCURRENCY);
        while let Some(outcome) = outcomes.next().await {
            if outcome.is_ok() {
                removed += 1;
            }
            self.settle("--overwrite", outcome)?;
        }
        if removed > 0 {
            tracing::info!(
                removed,
                bucket = %self.params.bucket,
                "removed stale destination objects (--overwrite)"
            );
        }
        Ok(())
    }

    /// Restore one plan item, reading its events from `source`: stored now (a
    /// large object), handed to the upload pipeline (a small one), or — the
    /// source skipped it — nothing.
    async fn restore_item(
        &self,
        client: &Client,
        payload: &S3Plan,
        item: &PlanItem,
        source: &mut dyn ChunkSource,
        pipeline: &mut Pipeline,
    ) -> Result<()> {
        let listed = payload
            .objects
            .get(item.id as usize)
            .ok_or_else(|| BackupError::phase(Phase::Apply, "plan item has no S3 object"))?;
        let key = target_key(payload, self.params.prefix.as_deref(), &listed.key)?;
        // A listing-only plan's item opens with its object's description
        // (`headed`): the catalog entry holds only what the listing said.
        let mut item_source = headed::ItemSource::new(source, item, payload.headers_in_stream);
        let described;
        let object = if payload.headers_in_stream {
            match item_source.open().await? {
                headed::Opened::Skipped => return self.forget_skipped(client, &key).await,
                headed::Opened::Headed {
                    header,
                    described: object,
                } => {
                    headed::check_described(listed, &object)?;
                    pipeline.header_bytes =
                        headed::within_budget(pipeline.header_bytes, header.len())?;
                    pipeline.headers.insert(item.id, header);
                    described = *object;
                    &described
                }
            }
        } else {
            listed
        };
        let source: &mut dyn ChunkSource = &mut item_source;
        if item.estimated_bytes > PIPELINE_OBJECT_BYTES {
            return match restore_object(client, &self.params.bucket, &key, object, item, source)
                .await?
            {
                Restored::Stored => Ok(()),
                Restored::Skipped => self.forget_skipped(client, &key).await,
            };
        }
        ensure_declared_size_matches(&key, object, item)?;
        while pipeline.uploads.len() >= REQUEST_CONCURRENCY {
            if let Some(done) = pipeline.uploads.join_next().await {
                let (what, outcome) = upload_outcome(done);
                self.settle(&what, outcome)?;
            }
        }
        let permit = Arc::clone(&pipeline.budget)
            .acquire_many_owned(pipeline_permits(item.estimated_bytes))
            .await
            .map_err(|_| BackupError::phase(Phase::Apply, "S3 upload budget closed"))?;
        // Stored only once the whole item has arrived and its digest
        // matched: one `PutObject` instead of the three round-trips of a
        // multipart upload, and a plain-MD5 ETag as the source has.
        let Some(body) = receive_whole_object(item, source).await? else {
            drop(permit);
            return self.forget_skipped(client, &key).await;
        };
        let (client, bucket, object) = (client.clone(), self.params.bucket.clone(), object.clone());
        let name = item.name.clone();
        pipeline.uploads.spawn(async move {
            let _permit = permit;
            (
                name,
                put_whole_object(&client, &bucket, &key, &object, body).await,
            )
        });
        Ok(())
    }

    /// Keep the preflight's listing for the `stream_in` of the same plan. A
    /// poisoned lock means a panic elsewhere; the listing is then simply
    /// repeated.
    fn keep_scope(&self, listed: ListedScope) {
        if let Ok(mut scope) = self.scope.lock() {
            *scope = Some(listed);
        }
    }

    /// The keys the preflight listed in `range`, once; `None` when it listed
    /// another range (or nothing: a bucket it found missing).
    fn take_scope(&self, range: Option<&KeyRange>) -> Option<BTreeSet<String>> {
        let listed = self.scope.lock().ok()?.take()?;
        (listed.range.as_ref() == range).then_some(listed.keys)
    }

    /// A hot backup's source skipped the object at `key`: the copy holds
    /// nothing for it. Without `--overwrite` nothing can be there (preflight
    /// found the range free); with it, an older copy from an earlier run may
    /// be, and is removed rather than left looking like this run's.
    ///
    /// A best-effort restore removes nothing to undo the run: the older copy
    /// stays, and the operator is told.
    async fn forget_skipped(&self, client: &Client, key: &str) -> Result<()> {
        if !self.params.overwrite {
            return Ok(());
        }
        if self.failures.is_some() {
            tracing::warn!(
                key,
                "the source gave this object up; a copy the destination held before this run, if \
                 any, is kept (--dangerous-skip-verify removes nothing)"
            );
            return Ok(());
        }
        client
            .delete_object()
            .bucket(&self.params.bucket)
            .key(key)
            .send()
            .await
            .map(drop)
            .map_err(|error| {
                sdk_error(
                    Phase::Apply,
                    format!("remove the destination copy of skipped S3 object {key:?}"),
                    error,
                )
            })
    }
}

async fn verify_restored_objects(
    params: &S3Params,
    plan: &BackupPlan,
    evidence: &RestoreEvidence,
    headers: &BTreeMap<u32, Vec<u8>>,
) -> Result<VerificationReport> {
    let mut payload = decode_plan(plan, Phase::Verify)?;
    // A listing-only plan: each restored object is checked against the
    // description its own stream carried, which replaces the listing entry
    // (header bytes kept as they arrived; their digest is in the evidence).
    // Without one — a destination that lost its `stream_in` state — the
    // read-back cannot reproduce the item and fails closed.
    if payload.headers_in_stream {
        for item in plan
            .items
            .iter()
            .filter(|item| !evidence.skipped.contains_key(&item.id))
        {
            let header = headers.get(&item.id).ok_or_else(|| {
                BackupError::phase(
                    Phase::Verify,
                    format!("S3 item {}: no in-stream header was received", item.id),
                )
            })?;
            let described = headed::decode(header, Phase::Verify)?;
            let slot = payload
                .objects
                .get_mut(item.id as usize)
                .ok_or_else(|| BackupError::phase(Phase::Verify, "plan item has no S3 object"))?;
            *slot = described;
        }
    }
    let client = client(params).await;
    // A hot backup's skipped objects are not in the copy, and must not be.
    let skipped_objects: BTreeSet<usize> = plan
        .items
        .iter()
        .filter(|item| evidence.skipped.contains_key(&item.id))
        .map(|item| item.id as usize)
        .collect();
    let expected_keys: BTreeSet<_> = payload
        .objects
        .iter()
        .enumerate()
        .filter(|(index, _)| !skipped_objects.contains(index))
        .map(|(_, object)| target_key(&payload, params.prefix.as_deref(), &object.key))
        .collect::<Result<_>>()?;
    // The scope is listed while the objects are read back, not before: on a
    // bucket of small objects the listing of a 50 000-key segment alone took
    // one to two minutes in which nothing was read. Its verdict still comes
    // first — a read that fails on a missing key is reported as the key set
    // that differs, which names every key at fault.
    let range = destination_range(&payload, params);
    let listing = async {
        let actual_keys = list_keys(
            &client,
            &params.bucket,
            params.prefix.as_deref(),
            range.as_ref(),
            Phase::Verify,
        )
        .await?;
        restored_key_set(&expected_keys, &actual_keys)
    };
    let mut reads = Vec::with_capacity(plan.items.len());
    for item in plan
        .items
        .iter()
        .filter(|item| !evidence.skipped.contains_key(&item.id))
    {
        let object = payload
            .objects
            .get(item.id as usize)
            .ok_or_else(|| BackupError::phase(Phase::Verify, "plan item has no S3 object"))?;
        reads.push((
            item.id,
            target_key(&payload, params.prefix.as_deref(), &object.key)?,
        ));
    }

    // Read the objects back REQUEST_CONCURRENCY at a time; one verifier
    // consumes what they read. Strictly one object after another, read-back
    // was a round-trip per object for a bucket of small ones (two, with the
    // HEAD it used to issue first). The verifier tracks each item on its own,
    // so interleaved chunks are fine; the channel bound keeps the memory
    // in flight at REQUEST_CONCURRENCY chunks.
    let mut verifier = VerificationSink::new(evidence);
    let (events, mut received) = mpsc::channel::<ReadBack>(REQUEST_CONCURRENCY);
    //
    // The reads are made lazily: an unstarted read is an ~11 KiB future, so
    // building all of them up front cost gigabytes at the item ceiling.
    let (client, objects, bucket) = (&client, &payload.objects, params.bucket.as_str());
    let readers = async move {
        let read = stream::iter(reads)
            .map(move |(item_id, key)| {
                // Every id was resolved against the catalog above.
                let object = &objects[item_id as usize];
                let header = headers.get(&item_id).map(Vec::as_slice);
                read_back_object(client, bucket, key, object, header, item_id, events.clone())
            })
            .buffer_unordered(REQUEST_CONCURRENCY)
            .try_collect::<Vec<()>>()
            .await;
        // The stream — and the sender its closure owns — is gone by now, so
        // the consumer below sees the channel close once the last read ends.
        read.map(drop)
    };
    let consumer = async {
        while let Some(event) = received.recv().await {
            match event {
                ReadBack::Chunk {
                    item_id,
                    offset,
                    data,
                } => verifier.send_chunk(item_id, offset, &data).await?,
                ReadBack::End {
                    item_id,
                    total,
                    digest,
                } => verifier.finish_item(item_id, total, &digest).await?,
            }
        }
        Ok::<_, BackupError>(())
    };
    {
        let reading = async { tokio::try_join!(readers, consumer).map(drop) };
        tokio::pin!(listing, reading);
        tokio::select! {
            listed = &mut listing => {
                listed?;
                reading.await?;
            }
            read = &mut reading => {
                if read.is_ok() {
                    // The progress line stands at 100 % from here on: say
                    // what the verdict still waits for.
                    tracing::info!(
                        "every restored object was read back; waiting for the listing of the destination scope, to compare the key sets"
                    );
                }
                listing.await?;
                read?;
            }
        }
    }

    if let Some(expected_policy) = &payload.policy {
        let actual_policy = client
            .get_bucket_policy()
            .bucket(&params.bucket)
            .send()
            .await
            .map_err(|error| sdk_error(Phase::Verify, "read restored S3 policy", error))?
            .policy()
            .map(str::to_owned)
            .ok_or_else(|| BackupError::phase(Phase::Verify, "restored S3 policy is missing"))?;
        let expected_policy = translated_policy(
            expected_policy,
            &payload.source_bucket,
            &params.bucket,
            Phase::Verify,
        )?;
        let mut expected_json: serde_json::Value =
            serde_json::from_str(&expected_policy).map_err(|e| {
                BackupError::phase(
                    Phase::Verify,
                    format!("translated S3 policy is invalid JSON: {e}"),
                )
            })?;
        let mut actual_json: serde_json::Value =
            serde_json::from_str(&actual_policy).map_err(|e| {
                BackupError::phase(
                    Phase::Verify,
                    format!("destination S3 policy is invalid JSON: {e}"),
                )
            })?;
        canonicalize_policy(&mut expected_json);
        canonicalize_policy(&mut actual_json);
        if actual_json != expected_json {
            return Err(BackupError::phase(
                Phase::Verify,
                format!(
                    "restored S3 bucket policy differs from source: source={} destination={}",
                    compact_json(&expected_json),
                    compact_json(&actual_json)
                ),
            ));
        }
    }

    verifier.finish().await?;
    verifier.report("S3 object metadata, policy and GET read-back match")
}

/// The restored scope holds exactly the keys the plan restored: the
/// differences, not both whole sets, when it does not — at 200 000 keys the old
/// message was megabytes long and hid the handful of keys that mattered.
fn restored_key_set(expected: &BTreeSet<String>, actual: &BTreeSet<String>) -> Result<()> {
    if actual == expected {
        return Ok(());
    }
    let missing: Vec<_> = expected.difference(actual).cloned().collect();
    let extra: Vec<_> = actual.difference(expected).cloned().collect();
    Err(BackupError::phase(
        Phase::Verify,
        format!(
            "restored S3 prefix key set differs: {} missing ({}), {} unexpected ({})",
            missing.len(),
            summarize(&missing),
            extra.len(),
            summarize(&extra)
        ),
    ))
}

/// What one read-back reader hands the verifier.
enum ReadBack {
    Chunk {
        item_id: u32,
        offset: u64,
        data: Vec<u8>,
    },
    End {
        item_id: u32,
        total: u64,
        digest: String,
    },
}

/// Read one restored object with a single `GetObject`, check the headers that
/// came with it against the plan, and stream its body to the verifier — after
/// `header`, the in-stream header its item opened with in a listing-only plan,
/// so the item read back is the item that was sent.
async fn read_back_object(
    client: &Client,
    bucket: &str,
    key: String,
    object: &S3Object,
    header: Option<&[u8]>,
    item_id: u32,
    events: mpsc::Sender<ReadBack>,
) -> Result<()> {
    let response = client
        .get_object()
        .bucket(bucket)
        .key(&key)
        .send()
        .await
        .map_err(|error| {
            sdk_error(
                Phase::Verify,
                format!("read restored S3 object {key:?}"),
                error,
            )
        })?;
    let size = response.content_length().unwrap_or(-1).max(0) as u64;
    let metadata: BTreeMap<_, _> = response
        .metadata()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .collect();
    let restored = S3Object {
        key: key.clone(),
        size,
        etag: None,
        content_type: response.content_type().map(str::to_owned),
        storage_class: None,
        server_side_encryption: response
            .server_side_encryption()
            .map(|mode| mode.as_str().to_owned()),
        metadata,
        content_encoding: response.content_encoding().map(str::to_owned),
        cache_control: response.cache_control().map(str::to_owned),
        content_disposition: response.content_disposition().map(str::to_owned),
        content_language: response.content_language().map(str::to_owned),
        expires: response.expires_string().map(str::to_owned),
        website_redirect_location: response.website_redirect_location().map(str::to_owned),
        last_modified: None,
    };
    let faults = restored_object_faults(object, &restored);
    if !faults.is_empty() {
        return Err(BackupError::phase(
            Phase::Verify,
            format!(
                "restored S3 metadata mismatch for {key:?}: {}",
                faults.join("; ")
            ),
        ));
    }

    let etag = response.e_tag().map(str::to_owned);
    let mut body = response.body.into_async_read();
    let mut hasher = blake3::Hasher::new();
    let mut offset = 0_u64;
    if let Some(header) = header {
        hasher.update(header);
        events
            .send(ReadBack::Chunk {
                item_id,
                offset: 0,
                data: header.to_vec(),
            })
            .await
            .map_err(|_| verifier_gone())?;
        offset = header.len() as u64;
    }
    // Where the object's own bytes start within the item.
    let body_start = offset;
    let mut resumes = 0_u32;
    // Sized to the object, up to one wire chunk: a zeroed 1 MiB buffer per
    // object was a 1 MiB memset per GET on a bucket of small objects. A body
    // longer than planned is still read to its end, one buffer at a time.
    let mut buffer = vec![0_u8; read_buffer_len(object.size)];
    loop {
        let read = read_resuming(
            &mut body,
            &mut buffer,
            offset - body_start,
            object.size,
            &mut resumes,
            |at| {
                let (key, etag) = (&key, etag.as_deref());
                async move {
                    let Some(etag) = etag else {
                        return Ok(None);
                    };
                    let resumed = client
                        .get_object()
                        .bucket(bucket)
                        .key(key)
                        .if_match(etag)
                        .range(format!("bytes={at}-"))
                        .send()
                        .await
                        .map_err(|error| {
                            sdk_error(
                                Phase::Verify,
                                format!("resume reading restored S3 object {key:?}"),
                                error,
                            )
                        })?;
                    Ok(Some(resumed.body.into_async_read()))
                }
            },
            |error| {
                BackupError::phase(
                    Phase::Verify,
                    format!("stream restored S3 object {key:?}: {error}"),
                )
            },
        )
        .await?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        let data = buffer[..read].to_vec();
        events
            .send(ReadBack::Chunk {
                item_id,
                offset,
                data,
            })
            .await
            .map_err(|_| verifier_gone())?;
        offset += read as u64;
    }
    events
        .send(ReadBack::End {
            item_id,
            total: offset,
            digest: hasher.finalize().to_hex().to_string(),
        })
        .await
        .map_err(|_| verifier_gone())
}

/// The buffer one object is read through: its size, at least one byte, at
/// most one wire chunk.
pub(crate) fn read_buffer_len(size: u64) -> usize {
    usize::try_from(size).map_or(CHUNK_SIZE, |size| size.clamp(1, CHUNK_SIZE))
}

/// The verifier stopped consuming, which it only does after failing; that
/// failure is the one `try_join!` reports.
fn verifier_gone() -> BackupError {
    BackupError::phase(Phase::Verify, "S3 read-back verifier stopped")
}

/// Every way a restored object's stored description differs from the plan's.
///
/// Server-side encryption is compared one way: an object that was SSE-S3 at
/// the source must be SSE-S3 at the destination, never silently decrypted. An
/// object without SSE may come back encrypted, because a destination bucket
/// with default encryption (every AWS bucket since January 2023) applies it to
/// whatever is stored there.
fn restored_object_faults(source: &S3Object, restored: &S3Object) -> Vec<String> {
    let mut faults = Vec::new();
    if restored.size != source.size {
        faults.push(format!("bytes={}/{}", restored.size, source.size));
    }
    if restored.metadata != source.metadata {
        faults.push("user metadata differs".to_string());
    }
    faults.extend(
        source
            .entity_headers()
            .into_iter()
            .zip(restored.entity_headers())
            .filter(|((_, source), (_, restored))| source != restored)
            .map(|((name, source), (_, restored))| {
                format!("{name}: source={source:?} destination={restored:?}")
            }),
    );
    if source.server_side_encryption.is_some()
        && restored.server_side_encryption != source.server_side_encryption
    {
        faults.push(format!(
            "server-side encryption: source={:?} destination={:?}",
            source.server_side_encryption, restored.server_side_encryption
        ));
    }
    faults
}

/// Fill `buffer` from `reader` until it is full or the reader is exhausted, and
/// return how many bytes it holds.
///
/// One `read` returns whatever the HTTP body has buffered — typically a few
/// KiB — so forwarding each read as-is cut a 1 MiB object into hundreds of
/// wire chunks, each with its own frame header and per-chunk digest.
///
/// `filled` lives with the caller so that a failed read keeps the bytes it
/// already delivered: a resumed body continues from them.
async fn read_more<R: AsyncRead + Unpin>(
    reader: &mut R,
    buffer: &mut [u8],
    filled: &mut usize,
) -> std::io::Result<()> {
    while *filled < buffer.len() {
        match reader.read(&mut buffer[*filled..]).await? {
            0 => break,
            read => *filled += read,
        }
    }
    Ok(())
}

/// Fill `buffer` from an object body that starts at byte `offset` of an object
/// `total` bytes long, reopening the body where it broke.
///
/// The SDK retries a request until its response headers arrive, but not the
/// body that follows: one reset connection in the middle of a multi-gigabyte
/// object used to fail the whole run. `reopen` is asked for a body starting at
/// the first byte not yet read and answers `None` when it cannot guarantee
/// that body belongs to the same object; `resumes` counts the reopenings of
/// one object and is bounded by `MAX_BODY_RESUMES`.
pub(crate) async fn read_resuming<R, F, Fut>(
    body: &mut R,
    buffer: &mut [u8],
    offset: u64,
    total: u64,
    resumes: &mut u32,
    mut reopen: F,
    fail: impl Fn(std::io::Error) -> BackupError,
) -> Result<usize>
where
    R: AsyncRead + Unpin,
    F: FnMut(u64) -> Fut,
    Fut: std::future::Future<Output = Result<Option<R>>>,
{
    let mut filled = 0;
    loop {
        let error = match read_more(body, buffer, &mut filled).await {
            Ok(()) => return Ok(filled),
            Err(error) => error,
        };
        let at = offset.saturating_add(filled as u64);
        if at >= total {
            // Every declared byte arrived before the connection broke.
            return Ok(filled);
        }
        if *resumes >= MAX_BODY_RESUMES {
            return Err(fail(error));
        }
        match reopen(at).await? {
            Some(fresh) => {
                *resumes += 1;
                tracing::warn!(
                    at,
                    attempt = *resumes,
                    "S3 object body interrupted ({error}); resuming from the byte reached"
                );
                *body = fresh;
            }
            None => return Err(fail(error)),
        }
    }
}

fn compact_json(value: &serde_json::Value) -> String {
    const MAX: usize = 500;
    let rendered = value.to_string();
    if rendered.chars().count() <= MAX {
        rendered
    } else {
        format!("{}…", rendered.chars().take(MAX).collect::<String>())
    }
}

/// Part size for an object: S3's 5 MiB minimum, raised just enough to keep the
/// part count within S3's 10 000-part limit.
fn part_size_for(total_bytes: u64) -> usize {
    let needed = total_bytes.div_ceil(MAX_MULTIPART_PARTS);
    (PART_SIZE as u64)
        .max(needed)
        .try_into()
        .unwrap_or(usize::MAX)
}

/// The largest single multipart part this plan will make the destination hold
/// in memory: one part of its biggest object, since `restore_object` assembles
/// a part whole before uploading it and never keeps two.
fn peak_part_bytes(objects: &[S3Object]) -> u64 {
    objects
        .iter()
        .map(|object| object.size)
        .max()
        .map(|largest| part_size_for(largest) as u64)
        .unwrap_or(0)
}

/// Refuse an object whose catalog size and plan-item size disagree.
///
/// Defence in depth: `validate` already refuses such a plan, but `restore_object`
/// derives the multipart part size and its closing byte-count assertion from
/// `item.estimated_bytes` while every piece of object metadata comes from
/// `object`. Re-checking at the point of use means no future caller can reach the
/// upload with the two out of step and store an object under a size the catalog
/// never declared.
fn ensure_declared_size_matches(key: &str, object: &S3Object, item: &PlanItem) -> Result<()> {
    if object.size != item.estimated_bytes {
        return Err(BackupError::phase(
            Phase::Apply,
            format!(
                "{key:?}: plan item {} declares {} bytes but the object catalog says {}",
                item.id, item.estimated_bytes, object.size
            ),
        ));
    }
    Ok(())
}

/// How one streamed item ended on the destination.
#[derive(Debug, PartialEq, Eq)]
enum Restored {
    Stored,
    /// The source skipped it (hot backup): nothing was stored.
    Skipped,
}

async fn restore_object(
    client: &Client,
    bucket: &str,
    key: &str,
    object: &S3Object,
    item: &PlanItem,
    source: &mut dyn ChunkSource,
) -> Result<Restored> {
    ensure_declared_size_matches(key, object, item)?;
    if item.estimated_bytes <= PART_SIZE as u64 {
        // An object that fits one part is one `PutObject`, issued only once the
        // whole item has arrived and its digest matched. A multipart upload of
        // it took three round-trips instead of one — the dominant cost of a
        // bucket of small objects — and stored it under a `<md5>-1` ETag where
        // the source had a plain MD5. `stream_in` pipelines these itself; this
        // branch keeps the function correct for any caller.
        let Some(body) = receive_whole_object(item, source).await? else {
            return Ok(Restored::Skipped);
        };
        return put_whole_object(client, bucket, key, object, body)
            .await
            .map(|()| Restored::Stored);
    }
    let upload = client
        .create_multipart_upload()
        .bucket(bucket)
        .key(key)
        .set_content_type(object.content_type.clone())
        .set_content_encoding(object.content_encoding.clone())
        .set_cache_control(object.cache_control.clone())
        .set_content_disposition(object.content_disposition.clone())
        .set_content_language(object.content_language.clone())
        .set_website_redirect_location(object.website_redirect_location.clone())
        .set_server_side_encryption(server_side_encryption(object))
        .set_metadata(Some(object.metadata.clone().into_iter().collect()))
        .send()
        .await
        .map_err(|e| sdk_error(Phase::Apply, format!("start multipart upload {key:?}"), e))?;
    let upload_id = upload
        .upload_id()
        .ok_or_else(|| BackupError::phase(Phase::Apply, "S3 did not return multipart upload id"))?
        .to_owned();
    let mut bytes = 0_u64;
    let mut hasher = blake3::Hasher::new();
    let part_size = part_size_for(item.estimated_bytes);
    // Reserve a bounded amount up front and let the buffer grow: `part_size`
    // is derived from a peer-supplied `estimated_bytes`, and a single
    // `with_capacity(part_size)` on a hostile value aborts the process.
    let part_reserve = part_size.min(INITIAL_PART_RESERVE);
    let mut part = Vec::with_capacity(part_reserve);
    let mut parts = Vec::new();
    let mut part_number = 1_i32;
    loop {
        // `next()` is the most failure-prone call here (transport read error,
        // idle timeout, digest mismatch, peer abort). Propagating it with `?`
        // left the multipart upload open, so a dropped relay mid-object leaked
        // every uploaded part as invisible, billed storage.
        let event = match source.next().await {
            Ok(event) => event,
            Err(error) => {
                let _: Result<()> =
                    abort_upload(client, bucket, key, &upload_id, &error.to_string()).await;
                return Err(error);
            }
        };
        match event {
            ChunkEvent::Chunk {
                item_id,
                offset,
                data,
            } => {
                if item_id != item.id
                    || offset != bytes
                    || bytes.saturating_add(data.len() as u64) > item.estimated_bytes
                {
                    return abort_upload(
                        client,
                        bucket,
                        key,
                        &upload_id,
                        "S3 item stream is not contiguous or exceeds its declared size",
                    )
                    .await;
                }
                bytes += data.len() as u64;
                hasher.update(&data);
                let mut rest = data.as_slice();
                while !rest.is_empty() {
                    if !fill_part(&mut part, part_size, &mut rest) {
                        continue;
                    }
                    let full = std::mem::replace(&mut part, Vec::with_capacity(part_reserve));
                    if let Err(error) = upload_part(
                        client,
                        bucket,
                        key,
                        &upload_id,
                        part_number,
                        full,
                        &mut parts,
                    )
                    .await
                    {
                        return abort_upload(client, bucket, key, &upload_id, &error.to_string())
                            .await;
                    }
                    if multipart_fault_after_part(part_number) {
                        return abort_upload(
                            client,
                            bucket,
                            key,
                            &upload_id,
                            "injected multipart failure after upload_part",
                        )
                        .await;
                    }
                    part_number += 1;
                }
            }
            ChunkEvent::ItemEnd {
                item_id,
                total,
                blake3,
            } => {
                if item_id != item.id
                    || total != bytes
                    || bytes != item.estimated_bytes
                    || blake3 != hasher.finalize().to_hex().as_str()
                {
                    return abort_upload(
                        client,
                        bucket,
                        key,
                        &upload_id,
                        "S3 item integrity mismatch",
                    )
                    .await;
                }
                break;
            }
            ChunkEvent::ItemSkipped { item_id, .. } if item_id == item.id => {
                // The parts already uploaded are dropped with the upload.
                discard_upload(client, bucket, key, &upload_id).await;
                return Ok(Restored::Skipped);
            }
            ChunkEvent::ItemSkipped { .. } => {
                return abort_upload(
                    client,
                    bucket,
                    key,
                    &upload_id,
                    "S3 item stream skipped another item mid-object",
                )
                .await
            }
            ChunkEvent::End => {
                return abort_upload(
                    client,
                    bucket,
                    key,
                    &upload_id,
                    "stream ended before S3 item completion",
                )
                .await
            }
        }
    }
    if !part.is_empty() {
        if let Err(error) = upload_part(
            client,
            bucket,
            key,
            &upload_id,
            part_number,
            part,
            &mut parts,
        )
        .await
        {
            return abort_upload(client, bucket, key, &upload_id, &error.to_string()).await;
        }
        if multipart_fault_after_part(part_number) {
            return abort_upload(
                client,
                bucket,
                key,
                &upload_id,
                "injected multipart failure after upload_part",
            )
            .await;
        }
    }
    let completed = CompletedMultipartUpload::builder()
        .set_parts(Some(parts))
        .build();
    let completed = client
        .complete_multipart_upload()
        .bucket(bucket)
        .key(key)
        .upload_id(&upload_id)
        .multipart_upload(completed)
        .send()
        .await;
    if let Err(error) = completed {
        return abort_upload(
            client,
            bucket,
            key,
            &upload_id,
            &format!(
                "complete multipart upload {key:?}: {}",
                DisplayErrorContext(error)
            ),
        )
        .await;
    }
    Ok(Restored::Stored)
}

/// The result of one background `PutObject`, and what it stored for a report
/// line (`S3 object "<source key>"`): its own error, or the task's failure (a
/// panic, or an abort that can only come from shutting down).
fn upload_outcome(
    done: std::result::Result<(String, Result<()>), tokio::task::JoinError>,
) -> (String, Result<()>) {
    match done {
        Ok((name, outcome)) => (format!("S3 object {name:?}"), outcome),
        Err(error) => (
            "S3 upload".to_string(),
            Err(BackupError::phase(
                Phase::Apply,
                format!("S3 upload task failed: {error}"),
            )),
        ),
    }
}

/// Move bytes from `rest` into `part` until the part holds exactly
/// `part_size` bytes or `rest` is empty, and say whether the part is full.
///
/// Parts are cut at exactly `part_size`: a chunk that straddles the boundary
/// used to overshoot the part's capacity and make the buffer reallocate (and
/// copy) to twice its size.
fn fill_part(part: &mut Vec<u8>, part_size: usize, rest: &mut &[u8]) -> bool {
    let take = part_size.saturating_sub(part.len()).min(rest.len());
    part.extend_from_slice(&rest[..take]);
    *rest = &rest[take..];
    part.len() >= part_size
}

/// The SSE mode to request for a restored object: the source's own, which the
/// fidelity gate has already narrowed to SSE-S3 or none.
fn server_side_encryption(object: &S3Object) -> Option<ServerSideEncryption> {
    object
        .server_side_encryption
        .as_deref()
        .map(ServerSideEncryption::from)
}

/// Collect one item that fits a single part, checking it exactly as the
/// multipart path does: contiguous chunks of this item only, never more bytes
/// than declared (the buffer is sized from the declaration, so a peer cannot
/// grow it), and a total and digest that match before anything is stored.
///
/// `None`: the source skipped the item (hot backup), and what arrived of it is
/// dropped.
async fn receive_whole_object(
    item: &PlanItem,
    source: &mut dyn ChunkSource,
) -> Result<Option<Vec<u8>>> {
    let declared = item.estimated_bytes;
    let mut body = Vec::with_capacity(usize::try_from(declared).unwrap_or(PART_SIZE));
    let mut hasher = blake3::Hasher::new();
    loop {
        match source.next().await? {
            ChunkEvent::Chunk {
                item_id,
                offset,
                data,
            } => {
                let end = offset.saturating_add(data.len() as u64);
                if item_id != item.id || offset != body.len() as u64 || end > declared {
                    return Err(BackupError::phase(
                        Phase::Apply,
                        format!(
                            "non-contiguous S3 item stream: item {item_id} bytes {offset}..{end} \
                             (expected item {} at {} of {declared})",
                            item.id,
                            body.len()
                        ),
                    ));
                }
                hasher.update(&data);
                body.extend_from_slice(&data);
            }
            ChunkEvent::ItemEnd {
                item_id,
                total,
                blake3,
            } => {
                if item_id != item.id
                    || total != declared
                    || body.len() as u64 != declared
                    || blake3 != hasher.finalize().to_hex().as_str()
                {
                    return Err(BackupError::phase(
                        Phase::Apply,
                        format!(
                            "S3 item integrity mismatch: item {} received {} of {declared} bytes",
                            item.id,
                            body.len()
                        ),
                    ));
                }
                return Ok(Some(body));
            }
            ChunkEvent::ItemSkipped { item_id, .. } if item_id == item.id => return Ok(None),
            ChunkEvent::ItemSkipped { item_id, .. } => {
                return Err(BackupError::phase(
                    Phase::Apply,
                    format!(
                        "S3 item stream skipped item {item_id} while item {} was open",
                        item.id
                    ),
                ))
            }
            ChunkEvent::End => {
                return Err(BackupError::phase(
                    Phase::Apply,
                    "stream ended before S3 item completion",
                ))
            }
        }
    }
}

async fn put_whole_object(
    client: &Client,
    bucket: &str,
    key: &str,
    object: &S3Object,
    body: Vec<u8>,
) -> Result<()> {
    client
        .put_object()
        .bucket(bucket)
        .key(key)
        .set_content_type(object.content_type.clone())
        .set_content_encoding(object.content_encoding.clone())
        .set_cache_control(object.cache_control.clone())
        .set_content_disposition(object.content_disposition.clone())
        .set_content_language(object.content_language.clone())
        .set_website_redirect_location(object.website_redirect_location.clone())
        .set_server_side_encryption(server_side_encryption(object))
        .set_metadata(Some(object.metadata.clone().into_iter().collect()))
        .content_length(body.len() as i64)
        .body(ByteStream::from(body))
        .customize()
        .config_override(upload_timeouts())
        .send()
        .await
        .map_err(|e| sdk_error(Phase::Apply, format!("put S3 object {key:?}"), e))?;
    Ok(())
}

/// Test-only process fault hook.  It is opt-in and deliberately outside the
/// public configuration surface; MinIO e2e uses it to exercise cleanup after a
/// real uploaded part without killing the process before `abort_upload` runs.
fn multipart_fault_after_part(number: i32) -> bool {
    std::env::var("RUST_BACKUP_S3_TEST_FAIL_AFTER_PART")
        .ok()
        .and_then(|value| value.parse::<i32>().ok())
        == Some(number)
}

async fn upload_part(
    client: &Client,
    bucket: &str,
    key: &str,
    upload_id: &str,
    number: i32,
    data: Vec<u8>,
    parts: &mut Vec<CompletedPart>,
) -> Result<()> {
    let output = client
        .upload_part()
        .bucket(bucket)
        .key(key)
        .upload_id(upload_id)
        .part_number(number)
        .content_length(data.len() as i64)
        .body(ByteStream::from(data))
        .customize()
        .config_override(upload_timeouts())
        .send()
        .await
        .map_err(|e| sdk_error(Phase::Apply, format!("upload multipart part {number}"), e))?;
    let etag = output
        .e_tag()
        .ok_or_else(|| BackupError::phase(Phase::Apply, "S3 did not return multipart part ETag"))?;
    parts.push(
        CompletedPart::builder()
            .part_number(number)
            .e_tag(etag)
            .build(),
    );
    Ok(())
}

async fn abort_upload<T>(
    client: &Client,
    bucket: &str,
    key: &str,
    upload_id: &str,
    detail: &str,
) -> Result<T> {
    discard_upload(client, bucket, key, upload_id).await;
    Err(BackupError::phase(Phase::Apply, detail))
}

/// Abort the multipart upload `upload_id`, dropping its parts; a failure is
/// logged, not returned — the caller's outcome stands either way.
async fn discard_upload(client: &Client, bucket: &str, key: &str, upload_id: &str) {
    if let Err(error) = client
        .abort_multipart_upload()
        .bucket(bucket)
        .key(key)
        .upload_id(upload_id)
        .send()
        .await
    {
        // The primary failure is what the operator must act on, but a failed
        // abort leaves billed parts behind and must not be silent.
        tracing::error!(
            error = %DisplayErrorContext(error),
            bucket,
            key,
            upload_id,
            "failed to abort the multipart upload; incomplete parts remain and must be cleaned up"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The reachability probe of both sides fails in the Connect phase when
    /// nothing listens at the configured endpoint — before any transport.
    #[tokio::test]
    async fn probe_fails_without_endpoint() {
        let params = TargetParams::from_value(serde_json::json!({
            "endpoint": "http://127.0.0.1:1",
            "bucket": "probe",
            "access_key": "k",
            "secret_key": "s",
        }));
        let source = Module.open_source(&params).await.unwrap();
        let err = source.probe().await.expect_err("source probe must fail");
        assert!(err.to_string().contains("[Connect]"), "got: {err}");
        let dest = Module.open_destination(&params).await.unwrap();
        let err = dest.probe().await.expect_err("destination probe must fail");
        assert!(err.to_string().contains("[Connect]"), "got: {err}");
    }

    fn object(key: &str, size: u64) -> S3Object {
        S3Object {
            key: key.into(),
            size,
            etag: None,
            content_type: None,
            storage_class: None,
            server_side_encryption: None,
            metadata: BTreeMap::new(),
            content_encoding: None,
            cache_control: None,
            content_disposition: None,
            content_language: None,
            expires: None,
            website_redirect_location: None,
            last_modified: None,
        }
    }

    fn plan_item(id: u32, estimated_bytes: u64) -> PlanItem {
        PlanItem {
            id,
            name: format!("item-{id}"),
            kind: "object".into(),
            ordinal: id,
            estimated_bytes,
            meta: serde_json::Value::Null,
        }
    }

    /// `validate` is not the only gate: the restore re-checks the two sizes it
    /// mixes, so a plan that reaches `restore_object` without a preflight cannot
    /// upload an object under a size the catalog never declared.
    #[test]
    fn a_restore_refuses_an_item_whose_size_the_catalog_contradicts() {
        let object = object("a/b.bin", 1024);
        assert!(ensure_declared_size_matches("a/b.bin", &object, &plan_item(3, 1024)).is_ok());
        let error = ensure_declared_size_matches("a/b.bin", &object, &plan_item(3, 2048))
            .expect_err("a contradicted size must be refused")
            .to_string();
        assert!(
            error.contains("declares 2048 bytes") && error.contains("catalog says 1024"),
            "the error must name both sizes: {error}"
        );
    }

    /// The preflight line an operator reads before accepting a plan must name
    /// the destination's real peak: one part of the biggest object, because a
    /// part is assembled whole in memory and `part_size_for` scales it with the
    /// object to stay under S3's 10 000-part limit.
    #[test]
    fn the_peak_part_is_one_part_of_the_largest_object() {
        assert_eq!(peak_part_bytes(&[]), 0);
        assert_eq!(
            peak_part_bytes(&[object("small", 1), object("tiny", 2)]),
            PART_SIZE as u64,
            "small objects still cost one minimum part"
        );
        assert_eq!(
            peak_part_bytes(&[
                object("small", 1),
                object("huge", MAX_S3_OBJECT_BYTES),
                object("medium", 4096),
            ]),
            MAX_S3_OBJECT_BYTES.div_ceil(MAX_MULTIPART_PARTS),
            "the largest object sets the peak, wherever it sits in the catalog"
        );
    }

    /// A part size derived from a peer-supplied item size must never reach
    /// `Vec::with_capacity` unbounded, and must still respect S3's limits.
    #[test]
    fn part_size_respects_s3_limits_and_stays_allocatable() {
        assert_eq!(part_size_for(0), PART_SIZE);
        assert_eq!(part_size_for(1), PART_SIZE);
        // 100 GiB needs parts above the 5 MiB floor to fit 10 000 of them.
        let huge = 100 * 1024 * 1024 * 1024_u64;
        let size = part_size_for(huge);
        assert!(size > PART_SIZE);
        assert!(huge.div_ceil(size as u64) <= MAX_MULTIPART_PARTS);
        // A hostile size still yields a value we only ever `min` before use.
        let hostile = part_size_for(u64::MAX);
        assert!(hostile > 0);
        assert!(hostile.min(INITIAL_PART_RESERVE) <= INITIAL_PART_RESERVE);
    }

    /// The overwrite is confirmed by the bucket; an empty prefix is spelled out
    /// as the whole bucket, and neither key is ever shown.
    #[test]
    fn overwrite_target_names_the_bucket_and_its_scope() {
        let params = |prefix: Option<&str>| -> S3Params {
            serde_json::from_value(serde_json::json!({
                "bucket": "backups",
                "prefix": prefix,
                "endpoint": "http://minio:9000",
                "access_key": "AKIDEXAMPLE",
                "secret_key": "wJalrXUtnFEMI",
                "overwrite": true,
            }))
            .expect("params")
        };
        let target = overwrite_target(&params(Some("out/"))).expect("overwrite is set");
        assert_eq!(target.confirm, "backups");
        let shown = format!("{target:?}");
        assert!(
            shown.contains("out/") && shown.contains("http://minio:9000"),
            "{shown}"
        );
        assert!(
            !shown.contains("wJalrXUtnFEMI") && !shown.contains("AKIDEXAMPLE"),
            "{shown}"
        );
        for empty in [None, Some("")] {
            let whole = overwrite_target(&params(empty)).expect("overwrite is set");
            assert!(format!("{whole:?}").contains("WHOLE bucket"));
        }
        let mut off = params(None);
        off.overwrite = false;
        assert_eq!(overwrite_target(&off), None);
    }

    /// Entity headers are part of the object: their loss must be detectable.
    #[test]
    fn entity_headers_are_compared_field_by_field() {
        let mut source = object("assets/app.js", 10);
        source.content_encoding = Some("gzip".into());
        source.cache_control = Some("public, max-age=31536000".into());
        let restored = object("assets/app.js", 10);
        let faults: Vec<_> = source
            .entity_headers()
            .into_iter()
            .zip(restored.entity_headers())
            .filter(|((_, a), (_, b))| a != b)
            .map(|((name, _), _)| name)
            .collect();
        assert_eq!(faults, vec!["content-encoding", "cache-control"]);
    }

    /// `Expires` cannot be reproduced faithfully, so it must fail loudly rather
    /// than be dropped in silence.
    #[test]
    fn unpreservable_headers_are_reported_as_unsupported() {
        let mut with_expires = object("k", 1);
        with_expires.expires = Some("Wed, 21 Oct 2026 07:28:00 GMT".into());
        let faults = unsupported_object_features(&with_expires);
        assert_eq!(faults.len(), 1, "{faults:?}");
        assert!(faults[0].contains("Expires"));
        assert!(unsupported_object_features(&object("k", 1)).is_empty());
    }

    /// An explicit `path_style` must win over the endpoint-derived default.
    #[test]
    fn explicit_path_style_is_honoured() {
        let with_endpoint = |path_style| S3Params {
            endpoint: Some("https://s3.example.com".into()),
            region: None,
            bucket: "b".into(),
            prefix: None,
            access_key: None,
            secret_key: None,
            path_style,
            create_bucket: false,
            overwrite: false,
            hot_backup: false,
            listing_only: false,
            dangerous_skip_verify: false,
        };
        let resolve = |params: &S3Params| {
            params
                .path_style
                .unwrap_or_else(|| params.endpoint.is_some())
        };
        assert!(resolve(&with_endpoint(None)));
        assert!(resolve(&with_endpoint(Some(true))));
        assert!(!resolve(&with_endpoint(Some(false))));
    }

    /// `RUST_BACKUP_S3_RESPONSE_TIMEOUT` is whole seconds; `0` and text that
    /// is not a number fall back to the default, as the other timeouts do.
    #[test]
    fn the_response_timeout_reads_whole_seconds() {
        assert_eq!(parse_response_timeout(None), DEFAULT_RESPONSE_TIMEOUT);
        assert_eq!(parse_response_timeout(Some("30")), Duration::from_secs(30));
        assert_eq!(parse_response_timeout(Some(" 7 ")), Duration::from_secs(7));
        for fallback in ["0", "", "2m", "-1", "1.5"] {
            assert_eq!(
                parse_response_timeout(Some(fallback)),
                DEFAULT_RESPONSE_TIMEOUT,
                "{fallback:?}"
            );
        }
    }

    /// Every request of the client waits for an answer for the response
    /// timeout at most, on top of the SDK's own connect timeout; an upload
    /// overrides only the response timeout, which it does not have.
    #[tokio::test]
    async fn requests_wait_for_an_answer_for_the_response_timeout_and_uploads_do_not() {
        let params = S3Params {
            endpoint: Some("http://127.0.0.1:9".into()),
            region: Some("eu-south-1".into()),
            bucket: "b".into(),
            prefix: None,
            access_key: Some("access".into()),
            secret_key: Some("secret".into()),
            path_style: None,
            create_bucket: false,
            overwrite: false,
            hot_backup: false,
            listing_only: false,
            dangerous_skip_verify: false,
        };
        let client = client(&params).await;
        let timeouts = client
            .config()
            .timeout_config()
            .cloned()
            .expect("the client has timeouts");
        assert_eq!(timeouts.read_timeout(), Some(response_timeout()));
        assert!(timeouts.connect_timeout().is_some(), "{timeouts:?}");

        let mut upload = upload_timeouts()
            .build()
            .timeout_config()
            .cloned()
            .expect("the upload override has timeouts");
        upload.take_defaults_from(&timeouts);
        assert_eq!(upload.read_timeout(), None, "{upload:?}");
        assert_eq!(upload.connect_timeout(), timeouts.connect_timeout());

        // A listing request waits on the listing's own page timeout only.
        let mut listing = listing_timeouts()
            .build()
            .timeout_config()
            .cloned()
            .expect("the listing override has timeouts");
        listing.take_defaults_from(&timeouts);
        assert_eq!(listing.read_timeout(), None, "{listing:?}");
        assert_eq!(listing.connect_timeout(), timeouts.connect_timeout());
    }

    #[test]
    fn bucket_policy_arns_follow_the_destination_bucket() {
        let source = r#"{
          "Statement": [{
            "Resource": ["arn:aws:s3:::source", "arn:aws:s3:::source/in/*"],
            "Unrelated": "arn:aws:s3:::source-extra/in/*"
          }]
        }"#;
        let translated = translated_policy(source, "source", "destination", Phase::Apply).unwrap();
        let json: serde_json::Value = serde_json::from_str(&translated).unwrap();
        assert_eq!(
            json["Statement"][0]["Resource"],
            serde_json::json!(["arn:aws:s3:::destination", "arn:aws:s3:::destination/in/*"])
        );
        assert_eq!(
            json["Statement"][0]["Unrelated"],
            "arn:aws:s3:::source-extra/in/*"
        );
    }

    #[test]
    fn policy_array_order_is_semantically_irrelevant() {
        let mut first = serde_json::json!({
            "Statement": [{"Action": ["s3:GetObject", "s3:ListBucket"]}, {"Sid": "b"}]
        });
        let mut second = serde_json::json!({
            "Statement": [{"Sid": "b"}, {"Action": ["s3:ListBucket", "s3:GetObject"]}]
        });
        canonicalize_policy(&mut first);
        canonicalize_policy(&mut second);
        assert_eq!(first, second);
    }

    #[test]
    fn source_fingerprint_canonicalizes_semantically_equal_policies() {
        let first = r#"{
            "Version": "2012-10-17",
            "Statement": [
                {"Sid": "b"},
                {"Action": ["s3:GetObject", "s3:ListBucket"]}
            ]
        }"#;
        let second = r#"{
            "Statement": [
                {"Action": ["s3:ListBucket", "s3:GetObject"]},
                {"Sid": "b"}
            ],
            "Version": "2012-10-17"
        }"#;
        assert_eq!(
            canonical_policy_bytes(Some(first), Phase::Analyze).unwrap(),
            canonical_policy_bytes(Some(second), Phase::Analyze).unwrap()
        );
    }
    #[test]
    fn destination_prefix_rewrites_only_source_prefix() {
        let plan = S3Plan {
            source_endpoint: None,
            source_bucket: "a".into(),
            source_prefix: Some("in/".into()),
            objects: vec![],
            listed: None,
            headers_in_stream: false,
            policy: None,
            range: None,
        };
        assert_eq!(
            target_key(&plan, Some("out/"), "in/a.txt").unwrap(),
            "out/a.txt"
        );
        assert!(target_key(&plan, None, "outside").is_err());
    }
    #[test]
    fn keys_s3_cannot_store_are_named_before_the_restore() {
        let mut plan = S3Plan {
            source_endpoint: None,
            source_bucket: "a".into(),
            source_prefix: Some("in/".into()),
            objects: vec![object("in/", 0), object("in/a.txt", 1)],
            listed: None,
            headers_in_stream: false,
            policy: None,
            range: None,
        };
        let keys = |plan: &S3Plan, prefix: Option<&str>| -> Vec<String> {
            plan.objects
                .iter()
                .map(|object| target_key(plan, prefix, &object.key).unwrap())
                .collect()
        };
        // The folder marker that equals the source prefix has no key left.
        let faults = unstorable_target_keys(&plan, &keys(&plan, None));
        assert_eq!(faults.len(), 1);
        assert!(faults[0].contains("empty key"), "{faults:?}");
        assert!(unstorable_target_keys(&plan, &keys(&plan, Some("out/"))).is_empty());

        // A longer destination prefix pushes a legal source key over the limit.
        plan.objects = vec![object(&format!("in/{}", "k".repeat(1020)), 1)];
        assert!(unstorable_target_keys(&plan, &keys(&plan, None)).is_empty());
        let faults = unstorable_target_keys(&plan, &keys(&plan, Some("restored/")));
        assert!(faults[0].contains("1029-byte key"), "{faults:?}");
    }

    #[test]
    fn a_different_destination_policy_is_replaced_only_with_overwrite() {
        let policy = |sid: &str| {
            format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Sid":"{sid}","Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}}]}}"#
            )
        };
        let wanted = canonical_policy_bytes(Some(&policy("a")), Phase::Validate).unwrap();
        let check = |current: DestinationPolicy, overwrite| {
            policy_replacement(&wanted, &current, overwrite).0
        };
        assert!(check(DestinationPolicy::Absent, false));
        assert!(check(DestinationPolicy::Present(policy("a")), false));
        assert!(!check(DestinationPolicy::Present(policy("b")), false));
        assert!(check(DestinationPolicy::Present(policy("b")), true));
        assert!(!check(DestinationPolicy::Present("not json".into()), false));
        // A bucket that cannot hold or show a policy fails even with overwrite:
        // the restore would end on it.
        assert!(!check(DestinationPolicy::Unusable("501".into()), true));
    }

    fn destination(overwrite: bool) -> S3Destination {
        let params: S3Params = serde_json::from_value(serde_json::json!({
            "bucket": "test", "access_key": "a", "secret_key": "b", "overwrite": overwrite
        }))
        .expect("params");
        S3Destination {
            failures: params.dangerous_skip_verify.then(Failures::new),
            params,
            headers: std::sync::Mutex::new(BTreeMap::new()),
            scope: std::sync::Mutex::new(None),
        }
    }

    /// The `stream_in` of an `--overwrite` plan removes the stale keys its
    /// preflight listed — once, and only for the range the preflight listed:
    /// another plan's range, or a second apply, lists afresh.
    #[test]
    fn the_preflight_listing_serves_one_apply_of_the_same_range() {
        let dest = destination(true);
        let range = |after: &str| {
            Some(KeyRange {
                after: Some(after.into()),
                upto: None,
            })
        };
        let keys: BTreeSet<String> = ["a".to_string(), "b".to_string()].into();
        dest.keep_scope(ListedScope {
            range: range("k"),
            keys: keys.clone(),
        });
        assert_eq!(dest.take_scope(range("m").as_ref()), None);
        // A mismatch consumed it: nothing stale is ever reused.
        assert_eq!(dest.take_scope(range("k").as_ref()), None);

        dest.keep_scope(ListedScope {
            range: range("k"),
            keys: keys.clone(),
        });
        assert_eq!(dest.take_scope(range("k").as_ref()), Some(keys.clone()));
        assert_eq!(dest.take_scope(range("k").as_ref()), None);

        // A plan that is not a segment has no range.
        dest.keep_scope(ListedScope { range: None, keys });
        assert!(dest.take_scope(None).is_some());
    }

    #[test]
    fn a_restored_key_set_that_differs_names_both_sides() {
        let expected: BTreeSet<String> = ["p/a", "p/b"].map(String::from).into();
        assert!(restored_key_set(&expected, &expected).is_ok());
        let actual: BTreeSet<String> = ["p/b", "p/z"].map(String::from).into();
        let error = restored_key_set(&expected, &actual)
            .expect_err("differs")
            .to_string();
        assert!(
            error.contains("1 missing") && error.contains("p/a"),
            "{error}"
        );
        assert!(
            error.contains("1 unexpected") && error.contains("p/z"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn parameters_open_without_network() {
        let params = TargetParams::from_value(
            serde_json::json!({"bucket":"test","access_key":"a","secret_key":"b"}),
        );
        assert!(Module.open_source(&params).await.is_ok());
    }

    #[test]
    fn fidelity_rejects_unrestorable_object_features() {
        let standard = S3Object {
            key: "ok+%/unicode-è".into(),
            storage_class: Some("STANDARD".into()),
            ..object("ok+%/unicode-è", 0)
        };
        assert!(unsupported_object_features(&standard).is_empty());
        let glacier = S3Object {
            storage_class: Some("GLACIER".into()),
            ..standard.clone()
        };
        assert!(unsupported_object_features(&glacier)
            .join(" ")
            .contains("storage class"));
        let huge = S3Object {
            size: MAX_S3_OBJECT_BYTES + 1,
            ..standard
        };
        assert!(unsupported_object_features(&huge)
            .join(" ")
            .contains("5 TiB"));
    }

    #[test]
    fn fidelity_accepts_only_the_default_owner_acl() {
        fn grant(id: &str, permission: aws_sdk_s3::types::Permission) -> aws_sdk_s3::types::Grant {
            let grantee = aws_sdk_s3::types::Grantee::builder()
                .id(id)
                .r#type(aws_sdk_s3::types::Type::CanonicalUser)
                .build()
                .unwrap();
            aws_sdk_s3::types::Grant::builder()
                .grantee(grantee)
                .permission(permission)
                .build()
        }

        let owner = grant("owner", aws_sdk_s3::types::Permission::FullControl);
        assert!(acl_is_owner_only_full_control(
            Some("owner"),
            std::slice::from_ref(&owner)
        ));
        assert!(!acl_is_owner_only_full_control(Some("other"), &[owner]));
        let public = grant("owner", aws_sdk_s3::types::Permission::Read);
        assert!(!acl_is_owner_only_full_control(Some("owner"), &[public]));
        assert!(!acl_is_owner_only_full_control(Some("owner"), &[]));
        let minio_default = aws_sdk_s3::types::Grant::builder()
            .grantee(
                aws_sdk_s3::types::Grantee::builder()
                    .r#type(aws_sdk_s3::types::Type::CanonicalUser)
                    .build()
                    .unwrap(),
            )
            .permission(aws_sdk_s3::types::Permission::FullControl)
            .build();
        assert!(acl_is_owner_only_full_control(Some(""), &[minio_default]));
    }

    /// Replays a fixed list of events, then `End`.
    struct Scripted(std::collections::VecDeque<ChunkEvent>);

    #[async_trait]
    impl ChunkSource for Scripted {
        async fn next(&mut self) -> Result<ChunkEvent> {
            Ok(self.0.pop_front().unwrap_or(ChunkEvent::End))
        }
    }

    fn chunk(item_id: u32, offset: u64, data: &[u8]) -> ChunkEvent {
        ChunkEvent::Chunk {
            item_id,
            offset,
            data: data.to_vec(),
        }
    }

    fn item_end(item_id: u32, data: &[u8]) -> ChunkEvent {
        ChunkEvent::ItemEnd {
            item_id,
            total: data.len() as u64,
            blake3: blake3::hash(data).to_hex().to_string(),
        }
    }

    #[tokio::test]
    async fn a_whole_object_is_collected_only_when_its_digest_matches() {
        let mut source = Scripted(
            [
                chunk(3, 0, b"hello "),
                chunk(3, 6, b"world"),
                item_end(3, b"hello world"),
            ]
            .into(),
        );
        let body = receive_whole_object(&plan_item(3, 11), &mut source)
            .await
            .expect("a contiguous, matching item is accepted");
        assert_eq!(body.as_deref(), Some(&b"hello world"[..]));

        let mut empty = Scripted([item_end(4, b"")].into());
        assert_eq!(
            receive_whole_object(&plan_item(4, 0), &mut empty)
                .await
                .expect("an empty object is one ItemEnd"),
            Some(Vec::new())
        );

        // A hot backup's source gave the object up after part of it: what
        // arrived is dropped, and the next item is untouched.
        let mut skipped = Scripted(
            [
                chunk(5, 0, b"hel"),
                ChunkEvent::ItemSkipped {
                    item_id: 5,
                    reason: "gone".into(),
                },
                chunk(6, 0, b"x"),
            ]
            .into(),
        );
        assert_eq!(
            receive_whole_object(&plan_item(5, 11), &mut skipped)
                .await
                .expect("a skipped item is not an error"),
            None
        );
        assert!(matches!(
            skipped.0.front(),
            Some(ChunkEvent::Chunk { item_id: 6, .. })
        ));
        // Skipping any other item while one is open is a broken stream.
        let mut crossed = Scripted(
            [ChunkEvent::ItemSkipped {
                item_id: 9,
                reason: "gone".into(),
            }]
            .into(),
        );
        assert!(receive_whole_object(&plan_item(5, 11), &mut crossed)
            .await
            .is_err());

        let mut corrupted =
            Scripted([chunk(3, 0, b"hello world"), item_end(3, b"HELLO WORLD")].into());
        let error = receive_whole_object(&plan_item(3, 11), &mut corrupted)
            .await
            .expect_err("a digest mismatch must not reach PutObject");
        assert!(error.to_string().contains("integrity mismatch"), "{error}");
    }

    #[tokio::test]
    async fn a_whole_object_never_grows_past_its_declared_size() {
        let mut oversized = Scripted([chunk(1, 0, b"0123"), chunk(1, 4, b"4567")].into());
        let error = receive_whole_object(&plan_item(1, 5), &mut oversized)
            .await
            .expect_err("bytes beyond the declaration are refused as they arrive");
        assert!(error.to_string().contains("non-contiguous"), "{error}");

        for script in [
            vec![chunk(1, 1, b"x")],
            vec![chunk(2, 0, b"x")],
            vec![chunk(1, 0, b"x")],
        ] {
            let mut source = Scripted(script.into());
            assert!(
                receive_whole_object(&plan_item(1, 2), &mut source)
                    .await
                    .is_err(),
                "a gap, a foreign item or an early End is refused"
            );
        }
    }

    #[test]
    fn parts_are_cut_at_exactly_the_part_size() {
        let part_size = 10;
        let mut part = Vec::with_capacity(part_size);
        let mut parts = Vec::new();
        for chunk in [&[1_u8; 7][..], &[2; 7], &[3; 13], &[4; 1]] {
            let mut rest = chunk;
            while !rest.is_empty() {
                if fill_part(&mut part, part_size, &mut rest) {
                    assert_eq!(part.capacity(), part_size, "a part never reallocates");
                    parts.push(std::mem::replace(&mut part, Vec::with_capacity(part_size)));
                }
            }
        }
        assert_eq!(parts.len(), 2);
        assert!(parts.iter().all(|part| part.len() == part_size));
        assert_eq!(part.len(), 8, "the remainder stays for the last part");
        let joined: Vec<u8> = parts.concat().into_iter().chain(part).collect();
        let expected: Vec<u8> = [vec![1; 7], vec![2; 7], vec![3; 13], vec![4; 1]].concat();
        assert_eq!(joined, expected, "no byte is lost or reordered at a cut");
    }

    #[tokio::test]
    async fn read_full_fills_the_buffer_across_short_reads() {
        let data: Vec<u8> = (0..=255).collect();
        let mut reader = tokio_test_reader(&data, 7);
        let mut buffer = [0_u8; 100];
        assert_eq!(read_full(&mut reader, &mut buffer).await.unwrap(), 100);
        assert_eq!(&buffer[..], &data[..100]);
        assert_eq!(read_full(&mut reader, &mut buffer).await.unwrap(), 100);
        assert_eq!(read_full(&mut reader, &mut buffer).await.unwrap(), 56);
        assert_eq!(&buffer[..56], &data[200..]);
        assert_eq!(read_full(&mut reader, &mut buffer).await.unwrap(), 0);
    }

    async fn read_full<R: AsyncRead + Unpin>(
        reader: &mut R,
        buffer: &mut [u8],
    ) -> std::io::Result<usize> {
        let mut filled = 0;
        read_more(reader, buffer, &mut filled)
            .await
            .map(|()| filled)
    }

    /// A body that delivers `data[at..]` and breaks once it has yielded
    /// `fail_after` bytes.
    struct Breaking {
        data: Vec<u8>,
        position: usize,
        left: usize,
    }

    impl Breaking {
        fn new(data: &[u8], at: usize, fail_after: usize) -> Self {
            Self {
                data: data.to_vec(),
                position: at,
                left: fail_after,
            }
        }
    }

    impl AsyncRead for Breaking {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            if self.left == 0 {
                return std::task::Poll::Ready(Err(std::io::ErrorKind::ConnectionReset.into()));
            }
            let n = 7
                .min(self.left)
                .min(self.data.len() - self.position)
                .min(buf.remaining());
            let start = self.position;
            buf.put_slice(&self.data[start..start + n]);
            self.position += n;
            self.left -= n;
            std::task::Poll::Ready(Ok(()))
        }
    }

    async fn drain(data: &[u8], fail_after: usize, resumable: bool) -> (Result<Vec<u8>>, Vec<u64>) {
        let mut body = Breaking::new(data, 0, fail_after);
        let mut buffer = [0_u8; 64];
        let (mut out, mut reopened, mut resumes) = (Vec::new(), Vec::new(), 0_u32);
        loop {
            let read = read_resuming(
                &mut body,
                &mut buffer,
                out.len() as u64,
                data.len() as u64,
                &mut resumes,
                |at| {
                    reopened.push(at);
                    let fresh = resumable.then(|| Breaking::new(data, at as usize, fail_after));
                    async move { Ok(fresh) }
                },
                |error| BackupError::phase(Phase::Transfer, error.to_string()),
            )
            .await;
            match read {
                Ok(0) => return (Ok(out), reopened),
                Ok(read) => out.extend_from_slice(&buffer[..read]),
                Err(error) => return (Err(error), reopened),
            }
        }
    }

    #[tokio::test]
    async fn an_interrupted_body_resumes_from_the_byte_it_reached() {
        let data: Vec<u8> = (0..=255).collect();
        // Breaks every 100 bytes: two resumes, at the exact bytes reached.
        let (out, reopened) = drain(&data, 100, true).await;
        assert_eq!(out.unwrap(), data);
        assert_eq!(reopened, vec![100, 200]);
    }

    #[tokio::test]
    async fn an_interrupted_body_fails_once_resumes_are_spent_or_refused() {
        let data: Vec<u8> = (0..=255).collect();
        let (out, reopened) = drain(&data, 50, true).await;
        assert!(out.is_err(), "a body that keeps breaking must fail the run");
        assert_eq!(reopened.len(), MAX_BODY_RESUMES as usize);
        let (out, reopened) = drain(&data, 100, false).await;
        assert!(out.is_err(), "no ETag, no resume");
        assert_eq!(reopened, vec![100]);
    }

    #[tokio::test]
    async fn a_break_after_the_last_declared_byte_is_not_an_error() {
        let data: Vec<u8> = (0..=255).collect();
        let (out, reopened) = drain(&data, 256, true).await;
        assert_eq!(out.unwrap(), data);
        assert!(reopened.is_empty());
    }

    /// A reader that returns at most `step` bytes per read, as an HTTP body does.
    fn tokio_test_reader(data: &[u8], step: usize) -> impl AsyncRead + Unpin {
        struct Trickle {
            data: Vec<u8>,
            position: usize,
            step: usize,
        }
        impl AsyncRead for Trickle {
            fn poll_read(
                mut self: std::pin::Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
                buf: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                let n = self
                    .step
                    .min(self.data.len() - self.position)
                    .min(buf.remaining());
                let start = self.position;
                buf.put_slice(&self.data[start..start + n]);
                self.position += n;
                std::task::Poll::Ready(Ok(()))
            }
        }
        Trickle {
            data: data.to_vec(),
            position: 0,
            step,
        }
    }

    #[test]
    fn sse_s3_is_restorable_and_other_modes_are_not() {
        let encrypted = S3Object {
            server_side_encryption: Some("AES256".into()),
            ..object("k", 1)
        };
        assert!(unsupported_object_features(&encrypted).is_empty());
        for mode in ["aws:kms", "aws:kms:dsse"] {
            let kms = S3Object {
                server_side_encryption: Some(mode.into()),
                ..object("k", 1)
            };
            let faults = unsupported_object_features(&kms).join(" ");
            assert!(
                faults.contains(mode) && faults.contains("not preserved"),
                "{faults}"
            );
        }
        assert_eq!(
            server_side_encryption(&encrypted),
            Some(ServerSideEncryption::Aes256)
        );
        assert_eq!(server_side_encryption(&object("k", 1)), None);
    }

    #[test]
    fn read_back_never_accepts_a_decrypted_copy() {
        let plain = object("k", 3);
        let encrypted = S3Object {
            server_side_encryption: Some("AES256".into()),
            ..plain.clone()
        };
        assert!(restored_object_faults(&encrypted, &encrypted).is_empty());
        let faults = restored_object_faults(&encrypted, &plain).join(" ");
        assert!(faults.contains("server-side encryption"), "{faults}");
        // A destination bucket that encrypts by default may encrypt a copy of
        // a plain object: that is not a loss.
        assert!(restored_object_faults(&plain, &encrypted).is_empty());
    }

    #[test]
    fn read_back_names_every_differing_field() {
        let source = S3Object {
            content_type: Some("text/plain".into()),
            metadata: BTreeMap::from([("origin".into(), "e2e".into())]),
            ..object("k", 3)
        };
        let restored = S3Object {
            size: 2,
            content_type: Some("binary/octet-stream".into()),
            ..object("k", 3)
        };
        let faults = restored_object_faults(&source, &restored).join("; ");
        assert!(faults.contains("bytes=2/3"), "{faults}");
        assert!(faults.contains("user metadata differs"), "{faults}");
        assert!(faults.contains("content-type"), "{faults}");
    }

    #[test]
    fn s3_params_debug_never_prints_the_secret_key() {
        let params: S3Params = serde_json::from_value(serde_json::json!({
            "bucket": "b",
            "access_key": "AKIAEXAMPLE",
            "secret_key": "wJalrXUtnFEMI-very-secret",
        }))
        .unwrap();
        let rendered = format!("{params:?}");
        assert!(!rendered.contains("very-secret"), "{rendered}");
        assert!(rendered.contains("[REDACTED]"), "{rendered}");
    }

    #[test]
    fn a_policy_read_fails_unless_the_policy_is_absent_or_unreadable() {
        use source::{policy_error_kind, PolicyError};
        assert_eq!(
            policy_error_kind(Some("NoSuchBucketPolicy"), Some(404)),
            PolicyError::Absent
        );
        assert!(matches!(
            policy_error_kind(Some("AccessDenied"), Some(403)),
            PolicyError::Unreadable(_)
        ));
        assert!(matches!(
            policy_error_kind(None, Some(501)),
            PolicyError::Unreadable(_)
        ));
        // Transient and unknown failures must never read as "no policy": that
        // dropped the policy from the plan, or faked a source mutation.
        for (code, status) in [
            (Some("SlowDown"), Some(503)),
            (Some("InternalError"), Some(500)),
            (Some("NoSuchBucket"), Some(404)),
            (None, None),
        ] {
            assert_eq!(policy_error_kind(code, status), PolicyError::Failed);
        }
    }

    #[test]
    fn plan_items_carry_no_second_copy_of_the_catalog() {
        let params: S3Params = serde_json::from_value(serde_json::json!({"bucket": "b"})).unwrap();
        let plan = source::build_plan(
            &params,
            vec![object("a", 1), object("b", 2)],
            None,
            "2026-10-21T00:00:00Z".into(),
        )
        .unwrap();
        assert_eq!(plan.estimated_bytes, 3);
        for (index, item) in plan.items.iter().enumerate() {
            assert_eq!(item.id as usize, index, "an item id indexes the catalog");
            assert!(item.meta.is_null());
            assert!(item.expects_data());
        }
        let payload = decode_plan(&plan, Phase::Validate).unwrap();
        assert_eq!(payload.objects[1].key, "b");
        assert!(!payload.headers_in_stream);
    }

    /// A listing-only plan carries its catalog under `listed` and no `objects`
    /// key at all: a release that does not read in-stream headers fails to
    /// decode it at preflight (`objects` was a required field) instead of
    /// storing each header as the first bytes of its object. This build
    /// decodes it back into `objects`, flagged as headed.
    #[test]
    fn a_listing_only_plan_cannot_be_read_as_an_ordinary_one() {
        let params: S3Params =
            serde_json::from_value(serde_json::json!({"bucket": "b", "listing_only": true}))
                .unwrap();
        let listed = S3Object {
            etag: Some("\"e\"".into()),
            last_modified: Some("1700000000.000000000".into()),
            ..object("a", 1)
        };
        let plan = source::build_plan(
            &params,
            vec![listed, object("b", 2)],
            None,
            "2026-10-21T00:00:00Z".into(),
        )
        .unwrap();
        let raw = plan.payload.as_object().unwrap();
        assert!(!raw.contains_key("objects"), "{raw:?}");
        assert_eq!(raw["listed"].as_array().unwrap().len(), 2);

        #[derive(Deserialize)]
        #[allow(dead_code)]
        struct OlderPlan {
            objects: Vec<S3Object>,
        }
        assert!(serde_json::from_value::<OlderPlan>(plan.payload.clone()).is_err());

        let payload = decode_plan(&plan, Phase::Validate).unwrap();
        assert!(payload.headers_in_stream);
        assert_eq!(payload.objects.len(), 2);
        assert_eq!(
            payload.objects[0].last_modified.as_deref(),
            Some("1700000000.000000000")
        );
        // Re-encoded (a segment adds its range), it stays a listing-only plan.
        let again = encode_payload(payload, Phase::Analyze).unwrap();
        assert!(!again.as_object().unwrap().contains_key("objects"));
        let mut both = again.clone();
        both["objects"] = serde_json::json!([{"key": "x", "size": 0}]);
        let mut forged = plan.clone();
        forged.payload = both;
        assert!(decode_plan(&forged, Phase::Validate).is_err());
    }

    /// The S3 plan is the fattest plan shape; at the item ceiling, with keys
    /// and headers as a real bucket has them, it must still fit the plan frame.
    #[test]
    fn an_s3_plan_at_the_item_ceiling_fits_the_plan_frame() {
        let params: S3Params = serde_json::from_value(serde_json::json!({
            "bucket": "warehouse-events",
            "prefix": "warehouse/events/"
        }))
        .unwrap();
        let objects: Vec<S3Object> = (0..rb_core::channel::MAX_PLAN_ITEMS)
            .map(|i| S3Object {
                etag: Some("\"9bb58f26192e4ba00f01e2e7b136bbd8\"".into()),
                content_type: Some("application/octet-stream".into()),
                storage_class: Some("STANDARD".into()),
                server_side_encryption: Some("AES256".into()),
                ..object(
                    &format!("warehouse/events/2026/09/22/part-{i:06}.parquet"),
                    1_234_567,
                )
            })
            .collect();
        let plan =
            source::build_plan(&params, objects, None, "2026-10-21T00:00:00Z".into()).unwrap();
        rb_core::channel::validate_plan_bounds(&plan).unwrap();
        let encoded = serde_json::to_vec(&plan).unwrap().len();
        assert!(
            encoded <= rb_core::wire::PLAN_FRAME_LIMIT,
            "an S3 plan of {} objects encodes to {encoded} bytes, past PLAN_FRAME_LIMIT {}",
            rb_core::channel::MAX_PLAN_ITEMS,
            rb_core::wire::PLAN_FRAME_LIMIT
        );
    }

    /// Every pipelined object fits the budget on its own (else the source's
    /// read-ahead could never take it), empty objects still count, and the
    /// largest pipelined object takes exactly its size in KiB.
    #[test]
    fn pipeline_permits_are_bounded_by_the_budget() {
        assert_eq!(pipeline_permits(0), 1);
        assert_eq!(pipeline_permits(1), 1);
        assert_eq!(pipeline_permits(1024), 1);
        assert_eq!(pipeline_permits(1025), 2);
        assert_eq!(pipeline_permits(PIPELINE_OBJECT_BYTES), 5 * 1024);
        assert!(pipeline_permits(PIPELINE_OBJECT_BYTES) <= PIPELINE_BUDGET_KIB);
        assert_eq!(pipeline_permits(u64::MAX), PIPELINE_BUDGET_KIB);
    }

    /// Dropping the handle of a pipelined request stops it: a failed or
    /// interrupted transfer must not keep reading or writing behind itself.
    #[tokio::test]
    async fn dropping_an_abort_on_drop_handle_cancels_the_task() {
        let (alive, mut gone) = tokio::sync::oneshot::channel::<()>();
        let handle = AbortOnDrop(tokio::spawn(async move {
            let _alive = alive;
            std::future::pending::<()>().await;
        }));
        drop(handle);
        // The task's state, `alive` included, is dropped once it is aborted.
        tokio::time::timeout(std::time::Duration::from_secs(5), &mut gone)
            .await
            .expect("the aborted task released its state")
            .expect_err("the sender is dropped, never used");
    }

    #[tokio::test]
    async fn an_abort_on_drop_handle_yields_the_task_output() {
        let handle = AbortOnDrop(tokio::spawn(async { 7_u8 }));
        assert_eq!(handle.await.expect("task ran"), 7);
    }
}
