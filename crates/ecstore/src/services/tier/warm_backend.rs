// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
#![allow(unused_imports)]
#![allow(unused_variables)]
#![allow(unused_mut)]
#![allow(unused_assignments)]

use crate::error::is_err_bucket_not_found;
#[cfg(feature = "gcs")]
use crate::services::tier::warm_backend_gcs::WarmBackendGCS;
use crate::services::tier::{
    tier::{ERR_TIER_BACKEND_IN_USE, ERR_TIER_INVALID_CONFIG, ERR_TIER_TYPE_UNSUPPORTED},
    tier_config::{TierConfig, TierType},
    tier_handlers::{ERR_TIER_BUCKET_NOT_FOUND, ERR_TIER_INVALID_CREDENTIALS, ERR_TIER_NOT_FOUND, ERR_TIER_PERM_ERR},
    warm_backend_aliyun::WarmBackendAliyun,
    warm_backend_azure::WarmBackendAzure,
    warm_backend_azure_blob::{AzureBlobError, WarmBackendAzureBlob},
    warm_backend_huaweicloud::WarmBackendHuaweicloud,
    warm_backend_minio::WarmBackendMinIO,
    warm_backend_r2::WarmBackendR2,
    warm_backend_rustfs::WarmBackendRustFS,
    warm_backend_s3::WarmBackendS3,
    warm_backend_tencent::WarmBackendTencent,
    warm_backend_wasabi::WarmBackendWasabi,
};
use bytes::Bytes;
use futures::FutureExt as _;
use http::StatusCode;
use rustfs_filemeta::metadata_keys;
use rustfs_gateway_types::dto::{ObjectLockLegalHoldStatus, ObjectLockMode, ReplicationStatus};
use rustfs_s3_client::credentials::{Credentials, SignatureType, Static, Value};
use rustfs_s3_client::remote_error_code::RemoteErrorCode;
use rustfs_s3_client::transition_api::{BucketLookupType, Options, TransitionClient, TransitionClientTimeouts, TransitionCore};
use rustfs_s3_client::{
    admin_handler_utils::AdminError,
    api_error_response::{ErrorResponse, to_error_response},
    api_put_object::{AdvancedPutOptions, PutObjectOptions},
    transition_api::{ReadCloser, ReaderImpl, UploadInfo},
};
use rustfs_scanner_metrics::metrics::{TierRequestOperation, TierRequestOutcome, global_metrics};
use rustfs_utils::egress::OutboundPolicy;
use rustfs_utils::http::headers::{
    CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_ENCODING, CONTENT_LANGUAGE, CONTENT_TYPE, EXPIRES, HeaderExt as _,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use time::OffsetDateTime;
use time::format_description::well_known::{Rfc2822, Rfc3339};
use tokio::io::AsyncReadExt;
use tracing::{info, warn};

pub type WarmBackendImpl = Box<dyn WarmBackend + Send + Sync + 'static>;

/// Largest object the S3-compatible warm backends accept for a multipart put.
pub(crate) const MAX_MULTIPART_PUT_OBJECT_SIZE: i64 = 1024 * 1024 * 1024 * 1024 * 5;
/// Part-count ceiling S3-compatible services impose on a multipart upload.
pub(crate) const MAX_PARTS_COUNT: i64 = 10000;
pub(crate) const WARM_BACKEND_PROBE_TIMEOUT: Duration = Duration::from_secs(30);
pub(super) const WARM_BACKEND_PROBE_RECONCILE_INTERVAL: Duration = Duration::from_secs(1);
const EVENT_TIER_PROBE_CLEANUP: &str = "tier_probe_cleanup";

#[derive(Default)]
pub struct WarmBackendGetOpts {
    pub start_offset: i64,
    pub length: i64,
}

/// Evidence held only for one validation request. A normal transition never uses this path.
pub struct ValidationProbe {
    pub(super) version_id: String,
    pub(super) payload: Bytes,
    pub(super) guard: ProbeDeleteGuard,
}

pub(super) enum ProbeDeleteGuard {
    SingleAttempt,
    ExactVersion,
    IfMatch(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TransitionCandidateProbe {
    Missing,
    UnversionedPresent,
    VersionedPresent(String),
    Ambiguous,
    Unsupported,
}

/// Live evidence for repairing legacy metadata. Ordinary candidate GETs do not
/// establish the bucket's versioning model and cannot supply this authority.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LegacyTransitionStateProbe {
    Missing,
    UnversionedPresent,
    SuspendedNullPresent,
    VersionedPresent(String),
    Ambiguous,
    Unsupported,
}

#[derive(Clone, Copy)]
pub(crate) struct TransitionCandidateIdentity {
    pub transaction_id: uuid::Uuid,
    pub destination_id: [u8; 32],
}

#[async_trait::async_trait]
pub(crate) trait TransitionCandidateReconciler {
    async fn probe_legacy_transition_state(
        &self,
        _object: &str,
        _remote_version: Option<&str>,
    ) -> Result<LegacyTransitionStateProbe, std::io::Error> {
        Ok(LegacyTransitionStateProbe::Unsupported)
    }

    async fn probe_transition_candidate_for(
        &self,
        object: &str,
        identity: TransitionCandidateIdentity,
    ) -> Result<TransitionCandidateProbe, std::io::Error>;
}

#[async_trait::async_trait]
pub trait WarmBackend {
    async fn probe_legacy_metadata(
        &self,
        _object: &str,
        _remote_version: Option<&str>,
    ) -> Result<LegacyTransitionStateProbe, std::io::Error> {
        Ok(LegacyTransitionStateProbe::Unsupported)
    }

    async fn validate(&self) -> Result<(), std::io::Error> {
        Ok(())
    }

    fn validate_remote_version_id(&self, _remote_version_id: &str) -> Result<(), std::io::Error> {
        Ok(())
    }

    /// Only providers that verify ownership after a lost PUT may extend mutation cleanup.
    fn has_guarded_validation_probe(&self) -> bool {
        false
    }

    /// Recover the version selector for a mutable PUT with a missing version header.
    async fn recover_probe_target(&self, object: &str) -> std::io::Result<TransitionCandidateProbe> {
        self.probe_transition_candidate(object).await
    }

    /// Write a validation object and retain the provider's cleanup evidence until verification.
    async fn put_validation_probe(&self, object: &str, _nonce: uuid::Uuid) -> std::io::Result<ValidationProbe> {
        let payload = Bytes::from_static(b"RustFS");
        let version_id = self.put(object, ReaderImpl::Body(payload.clone()), 6).await?;
        Ok(ValidationProbe {
            version_id,
            payload,
            guard: ProbeDeleteGuard::SingleAttempt,
        })
    }

    /// Reconcile a PUT whose response was lost. Providers with a per-write nonce
    /// must verify it before acting on the discovered version.
    async fn remove_discovered_probe(&self, object: &str, version: &str, _nonce: uuid::Uuid) -> std::io::Result<()> {
        if version.is_empty() {
            self.remove(object, "").await
        } else {
            self.remove_exact(object, version).await
        }
    }

    /// Remove a validation probe by immutable version or under its original ETag.
    /// The backend must reject delete markers and never drop an ETag precondition.
    async fn remove_guarded_probe(&self, _object: &str, _version: &str, _etag: Option<&str>) -> std::io::Result<()> {
        Err(std::io::ErrorKind::Unsupported.into())
    }

    /// Return `Ok` only after the backend has consumed the complete declared
    /// body and its storage service has acknowledged the PUT. The built-in S3
    /// family uses the transition client's declared-length request plus
    /// Content-MD5 for multipart parts, while GCS materializes the body before
    /// awaiting its buffered write response. Test backends may deliberately
    /// violate this contract to exercise transition compensation.
    async fn put(&self, object: &str, r: ReaderImpl, length: i64) -> Result<String, std::io::Error>;
    /// The same completion contract as [`WarmBackend::put`] applies when
    /// metadata is attached.
    async fn put_with_meta(
        &self,
        object: &str,
        r: ReaderImpl,
        length: i64,
        meta: HashMap<String, String>,
    ) -> Result<String, std::io::Error>;
    async fn get(&self, object: &str, rv: &str, opts: WarmBackendGetOpts) -> Result<ReadCloser, std::io::Error>;
    async fn remove(&self, object: &str, rv: &str) -> Result<(), std::io::Error>;
    async fn remove_exact(&self, object: &str, rv: &str) -> Result<(), std::io::Error> {
        if rv.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "an exact tier delete requires a remote version ID",
            ));
        }
        self.remove(object, rv).await
    }
    async fn probe_transition_candidate(&self, _object: &str) -> Result<TransitionCandidateProbe, std::io::Error> {
        Ok(TransitionCandidateProbe::Unsupported)
    }
    async fn probe_transition_version(
        &self,
        object: &str,
        remote_version_id: &str,
    ) -> Result<TransitionCandidateProbe, std::io::Error> {
        if remote_version_id.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "an exact tier probe requires a remote version ID",
            ));
        }
        self.validate_remote_version_id(remote_version_id)?;
        match self
            .get(
                object,
                remote_version_id,
                WarmBackendGetOpts {
                    start_offset: 0,
                    length: 1,
                },
            )
            .await
        {
            Ok(_) => Ok(TransitionCandidateProbe::VersionedPresent(remote_version_id.to_string())),
            Err(err) if matches!(to_error_response(&err).code, RemoteErrorCode::INVALID_RANGE) => {
                Ok(TransitionCandidateProbe::VersionedPresent(remote_version_id.to_string()))
            }
            Err(err)
                if err.kind() == std::io::ErrorKind::NotFound
                    || matches!(
                        to_error_response(&err).code,
                        RemoteErrorCode::NO_SUCH_KEY | RemoteErrorCode::NO_SUCH_VERSION
                    ) =>
            {
                Ok(TransitionCandidateProbe::Missing)
            }
            Err(err) => Err(err),
        }
    }
    async fn in_use(&self) -> Result<bool, std::io::Error>;
}

fn parse_http_timestamp(value: &str) -> Option<OffsetDateTime> {
    OffsetDateTime::parse(value, &Rfc3339)
        .or_else(|_| OffsetDateTime::parse(value, &Rfc2822))
        .ok()
}

pub fn build_transition_put_options(storage_class: String, mut metadata: HashMap<String, String>) -> PutObjectOptions {
    let mut opts = PutObjectOptions {
        storage_class,
        send_content_md5: true,
        legalhold: ObjectLockLegalHoldStatus::custom(""),
        internal: AdvancedPutOptions {
            replication_status: ReplicationStatus::custom(""),
            ..Default::default()
        },
        ..Default::default()
    };

    if let Some(content_type) = metadata.lookup(CONTENT_TYPE) {
        opts.content_type = content_type.to_string();
    }

    if let Some(content_encoding) = metadata.lookup(CONTENT_ENCODING) {
        opts.content_encoding = content_encoding.to_string();
    }

    if let Some(content_language) = metadata.lookup(CONTENT_LANGUAGE) {
        opts.content_language = content_language.to_string();
    }

    if let Some(content_disposition) = metadata.lookup(CONTENT_DISPOSITION) {
        opts.content_disposition = content_disposition.to_string();
    }

    if let Some(cache_control) = metadata.lookup(CACHE_CONTROL) {
        opts.cache_control = cache_control.to_string();
    }

    if let Some(expires) = metadata.lookup(EXPIRES).and_then(parse_http_timestamp) {
        opts.expires = expires;
    }

    if let Some(mode) = metadata.lookup(metadata_keys::OBJECT_LOCK_MODE) {
        opts.mode = ObjectLockMode::custom(mode.to_ascii_uppercase());
    }

    if let Some(retain_until_date) = metadata
        .lookup(metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE)
        .and_then(parse_http_timestamp)
    {
        opts.retain_until_date = retain_until_date;
    }

    if let Some(legalhold) = metadata.lookup(metadata_keys::OBJECT_LOCK_LEGAL_HOLD) {
        opts.legalhold = ObjectLockLegalHoldStatus::custom(legalhold.to_ascii_uppercase());
    }

    // Promoted keys are read above through `lookup`, which accepts more than
    // one spelling, so strip every ASCII-case spelling here. The replication
    // status is persisted as `X-Amz-Replication-Status`; the former exact
    // lowercase removal left that spelling in the forwarded user metadata.
    const PROMOTED_KEYS: [&str; 11] = [
        CONTENT_TYPE,
        CONTENT_ENCODING,
        CONTENT_LANGUAGE,
        CONTENT_DISPOSITION,
        CACHE_CONTROL,
        EXPIRES,
        metadata_keys::OBJECT_LOCK_MODE,
        metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE,
        metadata_keys::OBJECT_LOCK_LEGAL_HOLD,
        metadata_keys::REPLICATION_STATUS,
        metadata_keys::STORAGE_CLASS,
    ];
    metadata.retain(|key, _| !PROMOTED_KEYS.iter().any(|promoted| key.eq_ignore_ascii_case(promoted)));

    for suffix in [
        rustfs_utils::http::metadata_compat::SUFFIX_TRANSITION_TRANSACTION_ID,
        rustfs_utils::http::metadata_compat::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
    ] {
        for key in [
            rustfs_utils::http::metadata_compat::internal_key_rustfs(suffix),
            format!("{}{}", rustfs_utils::http::metadata_compat::MINIO_INTERNAL_PREFIX, suffix),
        ] {
            if let Some(value) = metadata.remove(&key) {
                metadata.insert(format!("x-amz-meta-{key}"), value);
            }
        }
    }

    // x-minio-internal-* is reserved by MinIO and its derivatives; they reject
    // any request carrying it with 400 InvalidArgument. The transition ids above
    // are the only internal keys the remote needs, and they travel as x-amz-meta-*.
    metadata.retain(|key, _| !rustfs_utils::http::is_internal_key(key));

    opts.user_metadata = metadata;
    opts
}

/// Outbound address policy enforced at both URL validation and connection-time DNS resolution
/// for S3-compatible warm backends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TierEndpointPolicy {
    /// Cloud object stores: public destinations only unless explicitly allowlisted via
    /// `RUSTFS_OUTBOUND_ALLOW_ORIGINS`.
    PublicOnly,
    /// Self-hosted S3-compatible tiers (MinIO, S3): public and non-metadata RFC1918/ULA
    /// private destinations allowed; exact origins in `RUSTFS_OUTBOUND_ALLOW_ORIGINS` may also
    /// admit shared or reserved answers. Loopback, link-local, metadata, and special-use stay
    /// blocked; the allowlist does not override loopback.
    AllowPrivate,
    /// RustFS tier: private destinations allowed plus debug-only env-gated loopback for tests.
    /// Exact origins in `RUSTFS_OUTBOUND_ALLOW_ORIGINS` may also admit shared or reserved answers,
    /// but the allowlist does not override the loopback rule.
    AllowPrivateAndDebugLoopback { allow_loopback: bool },
}

impl TierEndpointPolicy {
    pub(crate) fn build_resolver(
        self,
        url: &url::Url,
        virtual_bucket: Option<&str>,
    ) -> Result<rustfs_utils::egress::OutboundDnsResolver, rustfs_utils::egress::OutboundPolicyError> {
        self.build_resolver_with_policy(OutboundPolicy::from_env_cached()?, url, virtual_bucket)
    }

    fn build_resolver_with_policy(
        self,
        policy: &OutboundPolicy,
        url: &url::Url,
        virtual_bucket: Option<&str>,
    ) -> Result<rustfs_utils::egress::OutboundDnsResolver, rustfs_utils::egress::OutboundPolicyError> {
        match self {
            Self::PublicOnly => match virtual_bucket {
                Some(bucket) => policy.resolver_for_virtual_bucket(url, bucket),
                None => policy.resolver_for(url),
            },
            Self::AllowPrivate => policy.resolver_for_storage_endpoint(url, true, false),
            Self::AllowPrivateAndDebugLoopback { allow_loopback } => {
                policy.resolver_for_storage_endpoint(url, true, allow_loopback)
            }
        }
    }
}

/// Connection parameters every S3-compatible warm backend provider supplies.
///
/// The Aliyun, legacy Azure, Huaweicloud, Tencent, MinIO, R2, and RustFS backends all
/// wrap [`WarmBackendS3`] around a statically-credentialed [`TransitionClient`]
/// built from exactly these values. `bucket_lookup` is a parameter rather than a
/// constant because the providers split into two families: Aliyun, legacy Azure,
/// Huaweicloud, and Tencent pin [`BucketLookupType::BucketLookupDNS`], while
/// MinIO, R2, and RustFS leave it at [`BucketLookupType::BucketLookupAuto`].
pub(crate) struct S3CompatibleWarmBackendParams<'a> {
    pub endpoint: &'a str,
    pub access_key: &'a str,
    pub secret_key: &'a str,
    pub bucket: &'a str,
    pub prefix: &'a str,
    pub region: &'a str,
    pub bucket_lookup: BucketLookupType,
    /// Tag handed to [`TransitionClient::new`] so per-provider client behavior
    /// and metrics stay attributable.
    pub provider_tag: &'a str,
    /// Connection-time DNS and URL SSRF policy for this tier provider.
    pub endpoint_policy: TierEndpointPolicy,
}

/// A bucket can become a host prefix or the first path segment. Keep legacy
/// uppercase and underscore names, but never permit URL syntax in that field.
pub(crate) fn validate_tier_bucket(bucket: &str) -> std::io::Result<()> {
    if bucket.is_empty() {
        return Err(std::io::Error::other("no bucket name was provided"));
    }
    if bucket
        .split('.')
        .any(|label| label.is_empty() || !label.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')))
    {
        return Err(std::io::Error::other("invalid tier bucket name"));
    }
    Ok(())
}

/// Return the authority format accepted by `TransitionClient::new` while
/// retaining an explicitly configured port. `url::Url::host_str()` omits the
/// brackets needed when an IPv6 literal is combined with a port.
pub(crate) fn endpoint_authority(url: &url::Url) -> Result<String, std::io::Error> {
    let host = url
        .host_str()
        .ok_or_else(|| std::io::Error::other("Invalid endpoint URL: missing host"))?;
    if !matches!(url.scheme(), "https" | "http") {
        return Err(std::io::Error::other("tier endpoint must use HTTP or HTTPS"));
    }
    let port = url.port().unwrap_or(if url.scheme() == "https" { 443 } else { 80 });
    if host.starts_with('[') && host.ends_with(']') {
        Ok(format!("{host}:{port}"))
    } else if host.contains(':') {
        Ok(format!("[{host}]:{port}"))
    } else {
        Ok(format!("{host}:{port}"))
    }
}

fn transition_timeout_from_env(env_key: &str, default_secs: u64) -> Duration {
    Duration::from_secs(rustfs_utils::get_env_u64(env_key, default_secs))
}

pub(crate) fn transition_client_timeouts_from_env() -> TransitionClientTimeouts {
    TransitionClientTimeouts::new(
        transition_timeout_from_env(
            rustfs_config::ENV_TIER_REMOTE_CONNECT_TIMEOUT_SECS,
            rustfs_config::DEFAULT_TIER_REMOTE_CONNECT_TIMEOUT_SECS,
        ),
        transition_timeout_from_env(
            rustfs_config::ENV_TIER_REMOTE_REQUEST_TIMEOUT_SECS,
            rustfs_config::DEFAULT_TIER_REMOTE_REQUEST_TIMEOUT_SECS,
        ),
        transition_timeout_from_env(
            rustfs_config::ENV_TIER_REMOTE_RESPONSE_BODY_IDLE_TIMEOUT_SECS,
            rustfs_config::DEFAULT_TIER_REMOTE_RESPONSE_BODY_IDLE_TIMEOUT_SECS,
        ),
    )
}

/// Build the [`WarmBackendS3`] shared by the S3-compatible warm backend providers.
///
/// Credential, bucket, and endpoint validation run in this order because the
/// existing provider constructors report the first failure they hit, and their
/// error texts are user-visible through the tier admin API.
pub(crate) async fn new_s3_compatible_warm_backend(
    params: S3CompatibleWarmBackendParams<'_>,
) -> Result<WarmBackendS3, std::io::Error> {
    if params.access_key.is_empty() || params.secret_key.is_empty() {
        return Err(std::io::Error::other("both access and secret keys are required"));
    }

    validate_tier_bucket(params.bucket)?;

    let u = match url::Url::parse(params.endpoint) {
        Ok(u) => u,
        Err(e) => {
            return Err(std::io::Error::other(e.to_string()));
        }
    };

    let creds = Credentials::new(Static(Value {
        access_key_id: params.access_key.to_string(),
        secret_access_key: params.secret_key.to_string(),
        session_token: "".to_string(),
        signer_type: SignatureType::SignatureV4,
        ..Default::default()
    }));
    let timeouts = transition_client_timeouts_from_env();
    let endpoint = endpoint_authority(&u)?;
    // Run the SSRF guard after the host-presence check so a host-less endpoint
    // keeps this constructor's stable error text.
    let dns_resolver = params
        .endpoint_policy
        .build_resolver(&u, (params.bucket_lookup == BucketLookupType::BucketLookupDNS).then_some(params.bucket))
        .map_err(|err| std::io::Error::other(format!("tier endpoint is not allowed: {err}")))?;
    let opts = Options {
        creds,
        secure: u.scheme() == "https",
        trailing_headers: true,
        region: params.region.to_string(),
        bucket_lookup: params.bucket_lookup,
        ..Default::default()
    };
    let client = TransitionClient::new_with_dns_resolver(&endpoint, opts, params.provider_tag, timeouts, dns_resolver).await?;

    let client = Arc::new(client);
    let core = TransitionCore(Arc::clone(&client));
    Ok(WarmBackendS3 {
        client,
        core,
        bucket: params.bucket.to_string(),
        prefix: params.prefix.strip_suffix("/").unwrap_or(params.prefix).to_owned(),
        storage_class: "".to_string(),
    })
}

#[cfg(test)]
pub(super) async fn fixture_transition_client(
    endpoint: &str,
    options: Options,
    provider: &str,
) -> std::io::Result<TransitionClient<rustfs_s3_client::transition_api::TierConnector>> {
    let url = url::Url::parse(&format!("http://{endpoint}")).unwrap();
    let resolver = OutboundPolicy::default()
        .resolver_for_storage_endpoint(&url, true, true)
        .unwrap();
    TransitionClient::new_with_dns_resolver(endpoint, options, provider, TransitionClientTimeouts::default(), resolver).await
}

/// Round the multipart part size up to a whole multiple of `min_part_size` that
/// keeps the upload within [`MAX_PARTS_COUNT`] parts.
///
/// `object_size == -1` means "length unknown", so the caller is charged the
/// worst case of a full [`MAX_MULTIPART_PUT_OBJECT_SIZE`] object.
pub(crate) fn optimal_part_size(object_size: i64, min_part_size: i64) -> Result<i64, std::io::Error> {
    let mut object_size = object_size;
    if object_size == -1 {
        object_size = MAX_MULTIPART_PUT_OBJECT_SIZE;
    }

    if object_size > MAX_MULTIPART_PUT_OBJECT_SIZE {
        return Err(std::io::Error::other("entity too large"));
    }

    let configured_part_size = min_part_size;
    let mut part_size_flt = object_size as f64 / MAX_PARTS_COUNT as f64;
    part_size_flt = (part_size_flt / configured_part_size as f64).ceil() * configured_part_size as f64;

    let part_size = part_size_flt as i64;
    if part_size == 0 {
        return Ok(min_part_size);
    }
    Ok(part_size)
}

pub(super) async fn put_s3_compatible_with_meta(
    s3: &WarmBackendS3,
    object: &str,
    r: ReaderImpl,
    length: i64,
    meta: HashMap<String, String>,
) -> Result<UploadInfo, std::io::Error> {
    const MIN_PART_SIZE: i64 = 1024 * 1024 * 128;
    let part_size = optimal_part_size(length, MIN_PART_SIZE)?;
    let client = s3.client.clone();
    client
        .put_object(&s3.bucket, &s3.get_dest(object), r, length, &{
            let mut opts = build_transition_put_options(s3.storage_class.clone(), meta);
            opts.part_size = part_size.cast_unsigned();
            opts.disable_content_sha256 = true;
            opts
        })
        .await
}

/// Opt in only when both the upload policy and the standard S3 candidate probe match.
/// Native S3 keeps the client's part size and SHA-256 defaults. Legacy Azure
/// explicitly checks the raw version header during candidate probes.
///
/// Generates concrete `WarmBackend` impls instead of a blanket `impl<T: ...> WarmBackend for T`
/// because `WarmBackend` is publicly re-exported and a blanket impl over a local trait blocks
/// future `#[fundamental]` wrapper/blanket impls inside `rustfs-ecstore` and leaks the private
/// trait into downstream diagnostics.
macro_rules! impl_s3_compatible_warm_backend {
    ($ty:ty, $config:ty, $provider:literal, $bucket_lookup:expr, $endpoint_policy:expr $(,)?) => {
        impl $ty {
            pub async fn new(conf: &$config, _tier: &str) -> Result<Self, std::io::Error> {
                use $crate::services::tier::warm_backend::{S3CompatibleWarmBackendParams, new_s3_compatible_warm_backend};

                Ok(Self(
                    new_s3_compatible_warm_backend(S3CompatibleWarmBackendParams {
                        endpoint: &conf.endpoint,
                        access_key: &conf.access_key,
                        secret_key: &conf.secret_key,
                        bucket: &conf.bucket,
                        prefix: &conf.prefix,
                        region: &conf.region,
                        bucket_lookup: $bucket_lookup,
                        provider_tag: $provider,
                        endpoint_policy: $endpoint_policy,
                    })
                    .await?,
                ))
            }
        }

        impl_s3_compatible_warm_backend!($ty);
    };
    ($ty:ty $(, { $($probe:item)* })?) => {
        #[async_trait::async_trait]
        impl $crate::services::tier::warm_backend::WarmBackend for $ty {
            $($($probe)*)?

            async fn put_with_meta(
                &self,
                object: &str,
                r: rustfs_s3_client::transition_api::ReaderImpl,
                length: i64,
                meta: std::collections::HashMap<String, String>,
            ) -> Result<String, std::io::Error> {
                $crate::services::tier::warm_backend::put_s3_compatible_with_meta(&self.0, object, r, length, meta)
                    .await
                    .map(|upload| upload.version_id)
            }

            async fn put(
                &self,
                object: &str,
                r: rustfs_s3_client::transition_api::ReaderImpl,
                length: i64,
            ) -> Result<String, std::io::Error> {
                $crate::services::tier::warm_backend::put_s3_compatible_with_meta(
                    &self.0,
                    object,
                    r,
                    length,
                    std::collections::HashMap::new(),
                )
                .await
                .map(|upload| upload.version_id)
            }

            async fn get(
                &self,
                object: &str,
                rv: &str,
                opts: $crate::services::tier::warm_backend::WarmBackendGetOpts,
            ) -> Result<rustfs_s3_client::transition_api::ReadCloser, std::io::Error> {
                use $crate::services::tier::warm_backend::WarmBackend as _;
                self.0.get(object, rv, opts).await
            }

            async fn remove(&self, object: &str, rv: &str) -> Result<(), std::io::Error> {
                use $crate::services::tier::warm_backend::WarmBackend as _;
                self.0.remove(object, rv).await
            }

            async fn probe_transition_candidate(
                &self,
                object: &str,
            ) -> Result<$crate::services::tier::warm_backend::TransitionCandidateProbe, std::io::Error> {
                use $crate::services::tier::warm_backend::WarmBackend as _;
                self.0.probe_transition_candidate(object).await
            }

            async fn in_use(&self) -> Result<bool, std::io::Error> {
                use $crate::services::tier::warm_backend::WarmBackend as _;
                self.0.in_use().await
            }
        }
    };
}
pub(super) use impl_s3_compatible_warm_backend;

/// Counts every remote-tier request exactly once, whatever backend performs it.
///
/// The counters are the only production update path for the `tier` request
/// metrics, and they must not grow with tier names, endpoints or object keys,
/// so the wrapper deliberately records nothing but the fixed operation and
/// outcome labels. Wrapping here rather than inside each provider keeps a new
/// backend counted by construction, and keeps one call per request: the
/// overridden `remove_exact` delegates to the inner backend, so the inner
/// default's own `remove` cannot count the same request a second time.
struct MeteredWarmBackend {
    inner: WarmBackendImpl,
}

impl MeteredWarmBackend {
    fn record<T>(operation: TierRequestOperation, result: Result<T, std::io::Error>) -> Result<T, std::io::Error> {
        let outcome = match &result {
            Ok(_) => TierRequestOutcome::Success,
            Err(err) => TierRequestOutcome::from_error(err),
        };
        global_metrics().record_tier_request(operation, outcome);
        result
    }
}

#[async_trait::async_trait]
impl WarmBackend for MeteredWarmBackend {
    async fn probe_legacy_metadata(
        &self,
        object: &str,
        remote_version: Option<&str>,
    ) -> Result<LegacyTransitionStateProbe, std::io::Error> {
        let result = self.inner.probe_legacy_metadata(object, remote_version).await;
        if matches!(result, Ok(LegacyTransitionStateProbe::Unsupported)) {
            return result;
        }
        Self::record(TierRequestOperation::Probe, result)
    }

    /// Delegated without a counter: only one backend issues a remote request
    /// here, and every other one takes the trait default, so a `validate`
    /// counter would mostly record requests that never happened.
    async fn validate(&self) -> Result<(), std::io::Error> {
        self.inner.validate().await
    }

    /// A local check of a value this process already holds; it issues no
    /// remote request, so it is delegated without a counter.
    fn validate_remote_version_id(&self, remote_version_id: &str) -> Result<(), std::io::Error> {
        self.inner.validate_remote_version_id(remote_version_id)
    }

    fn has_guarded_validation_probe(&self) -> bool {
        self.inner.has_guarded_validation_probe()
    }

    async fn recover_probe_target(&self, object: &str) -> std::io::Result<TransitionCandidateProbe> {
        let result = self.inner.recover_probe_target(object).await;
        if matches!(result, Ok(TransitionCandidateProbe::Unsupported)) {
            return result;
        }
        Self::record(TierRequestOperation::Probe, result)
    }

    async fn put_validation_probe(&self, object: &str, nonce: uuid::Uuid) -> std::io::Result<ValidationProbe> {
        Self::record(TierRequestOperation::Put, self.inner.put_validation_probe(object, nonce).await)
    }

    async fn remove_discovered_probe(&self, object: &str, version: &str, nonce: uuid::Uuid) -> std::io::Result<()> {
        Self::record(
            TierRequestOperation::Remove,
            self.inner.remove_discovered_probe(object, version, nonce).await,
        )
    }

    async fn remove_guarded_probe(&self, object: &str, version: &str, etag: Option<&str>) -> std::io::Result<()> {
        Self::record(TierRequestOperation::Remove, self.inner.remove_guarded_probe(object, version, etag).await)
    }

    async fn put(&self, object: &str, r: ReaderImpl, length: i64) -> Result<String, std::io::Error> {
        Self::record(TierRequestOperation::Put, self.inner.put(object, r, length).await)
    }

    async fn put_with_meta(
        &self,
        object: &str,
        r: ReaderImpl,
        length: i64,
        meta: HashMap<String, String>,
    ) -> Result<String, std::io::Error> {
        Self::record(TierRequestOperation::Put, self.inner.put_with_meta(object, r, length, meta).await)
    }

    async fn get(&self, object: &str, rv: &str, opts: WarmBackendGetOpts) -> Result<ReadCloser, std::io::Error> {
        Self::record(TierRequestOperation::Get, self.inner.get(object, rv, opts).await)
    }

    async fn remove(&self, object: &str, rv: &str) -> Result<(), std::io::Error> {
        Self::record(TierRequestOperation::Remove, self.inner.remove(object, rv).await)
    }

    async fn remove_exact(&self, object: &str, rv: &str) -> Result<(), std::io::Error> {
        Self::record(TierRequestOperation::Remove, self.inner.remove_exact(object, rv).await)
    }

    async fn probe_transition_candidate(&self, object: &str) -> Result<TransitionCandidateProbe, std::io::Error> {
        let result = self.inner.probe_transition_candidate(object).await;
        // `Unsupported` is the trait default: the backend issued no request,
        // so counting it would inflate the probe counter on every backend that
        // does not implement probing.
        if matches!(result, Ok(TransitionCandidateProbe::Unsupported)) {
            return result;
        }
        Self::record(TierRequestOperation::Probe, result)
    }

    async fn probe_transition_version(
        &self,
        object: &str,
        remote_version_id: &str,
    ) -> Result<TransitionCandidateProbe, std::io::Error> {
        Self::record(
            TierRequestOperation::Probe,
            self.inner.probe_transition_version(object, remote_version_id).await,
        )
    }

    async fn in_use(&self) -> Result<bool, std::io::Error> {
        Self::record(TierRequestOperation::InUse, self.inner.in_use().await)
    }
}

/// The reconciler is a second remote probe path, reached from recovery rather
/// than from the `WarmBackend` handle, so it needs its own counter: a `probe`
/// counter that saw only one of the two paths would read as a complete count
/// while missing every recovery probe.
struct MeteredTransitionCandidateReconciler {
    inner: Box<dyn TransitionCandidateReconciler + Send + Sync + 'static>,
}

#[async_trait::async_trait]
impl TransitionCandidateReconciler for MeteredTransitionCandidateReconciler {
    async fn probe_legacy_transition_state(
        &self,
        object: &str,
        remote_version: Option<&str>,
    ) -> Result<LegacyTransitionStateProbe, std::io::Error> {
        let result = self.inner.probe_legacy_transition_state(object, remote_version).await;
        if matches!(result, Ok(LegacyTransitionStateProbe::Unsupported)) {
            return result;
        }
        MeteredWarmBackend::record(TierRequestOperation::Probe, result)
    }

    async fn probe_transition_candidate_for(
        &self,
        object: &str,
        identity: TransitionCandidateIdentity,
    ) -> Result<TransitionCandidateProbe, std::io::Error> {
        let result = self.inner.probe_transition_candidate_for(object, identity).await;
        if matches!(result, Ok(TransitionCandidateProbe::Unsupported)) {
            return result;
        }
        MeteredWarmBackend::record(TierRequestOperation::Probe, result)
    }
}

fn discovered_probe_version(candidate: &TransitionCandidateProbe) -> std::io::Result<Option<&str>> {
    match candidate {
        TransitionCandidateProbe::Missing => Ok(None),
        TransitionCandidateProbe::VersionedPresent(version) if version.is_empty() => Err(std::io::ErrorKind::InvalidData.into()),
        TransitionCandidateProbe::VersionedPresent(version) => Ok(Some(version)),
        TransitionCandidateProbe::UnversionedPresent => Ok(Some("")),
        TransitionCandidateProbe::Ambiguous => {
            Err(std::io::Error::other("remote tier probe PUT produced multiple possible versions"))
        }
        TransitionCandidateProbe::Unsupported => Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "remote tier cannot discover the outcome of a probe PUT",
        )),
    }
}

// A newer head can hide an exact version or remain present after we remove it.
// Only the RustFS probe protocol guarantees version-specific reads, including "null".
async fn probe_cleanup_target(
    w: &WarmBackendImpl,
    object: &str,
    version: &str,
    guarded: bool,
) -> std::io::Result<TransitionCandidateProbe> {
    if guarded && !version.is_empty() {
        w.probe_transition_version(object, version).await
    } else {
        w.probe_transition_candidate(object).await
    }
}

pub(super) fn retryable_probe_delete_error(err: &std::io::Error) -> bool {
    if is_remote_tier_auth_rejection(err) {
        return false;
    }
    if let Some(response) = err.get_ref().and_then(|e| e.downcast_ref::<ErrorResponse>()) {
        let code = response.code.as_str();
        return response.status_code != StatusCode::PRECONDITION_FAILED
            && !matches!(code, "ExpiredToken" | "ExpiredTokenException" | "PreconditionFailed")
            && (rustfs_utils::retry::is_http_status_retryable(&response.status_code)
                || rustfs_utils::retry::is_s3code_retryable(code));
    }
    rustfs_s3_client::transition_api::is_retryable_transport_error(err)
}

async fn compensate_uncertain_probe_put(
    w: &WarmBackendImpl,
    probe_object: &str,
    nonce: uuid::Uuid,
    cleanup_deadline: tokio::time::Instant,
) -> std::io::Result<()> {
    // A missing key immediately after a timeout does not rule out a late commit.
    // Once a candidate is removed, a subsequent observation is never a second
    // authorization to delete. The new value could belong to a different writer.
    let guarded = w.has_guarded_validation_probe();
    let final_deadline = if guarded {
        cleanup_deadline
    } else {
        // Keep the original final lookup allowance for providers with a short settle window.
        cleanup_deadline + WARM_BACKEND_PROBE_RECONCILE_INTERVAL
    };
    tokio::time::timeout_at(final_deadline, async {
        loop {
            let candidate = w.probe_transition_candidate(probe_object).await?;
            if let Some(version) = discovered_probe_version(&candidate)? {
                w.remove_discovered_probe(probe_object, version, nonce).await?;
                // Keep the two absence checks for a write whose acknowledgement
                // was lost. Give a delayed commit time to appear between reads.
                for observation in 0..2 {
                    if observation != 0 {
                        if !guarded && tokio::time::Instant::now() >= cleanup_deadline {
                            // The legacy final lookup has only one confirmation round trip.
                            break;
                        }
                        let next = tokio::time::Instant::now() + WARM_BACKEND_PROBE_RECONCILE_INTERVAL;
                        tokio::time::sleep_until(next.min(cleanup_deadline)).await;
                    }
                    if !matches!(
                        probe_cleanup_target(w, probe_object, version, guarded).await?,
                        TransitionCandidateProbe::Missing
                    ) {
                        return Err(std::io::Error::other("remote tier probe cleanup could not be confirmed"));
                    }
                }
                return Ok(());
            }
            let now = tokio::time::Instant::now();
            let next = now + WARM_BACKEND_PROBE_RECONCILE_INTERVAL;
            if now >= cleanup_deadline || (guarded && next >= cleanup_deadline) {
                return Ok(());
            }
            tokio::time::sleep_until(next.min(cleanup_deadline)).await;
        }
    })
    .await
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "timed out reconciling a remote tier probe PUT"))?
}

fn probe_cleanup_error(stage: &'static str, cause: &std::io::Error) -> AdminError {
    let status = cause
        .get_ref()
        .and_then(|e| e.downcast_ref::<ErrorResponse>())
        .map(|r| r.status_code.as_u16());
    warn!(
        event = EVENT_TIER_PROBE_CLEANUP,
        component = super::tier::LOG_COMPONENT_ECSTORE,
        subsystem = super::tier::LOG_SUBSYSTEM_TIER,
        result = "incomplete",
        stage,
        status,
        error_kind = ?cause.kind(),
        "remote tier validation cleanup failed"
    );
    let mut err = ERR_TIER_PERM_ERR.clone();
    let reason = match status {
        Some(code) => format!("HTTP {code}"),
        None => format!("{:?}", cause.kind()),
    };
    err.message = format!("Remote tier probe outcome is uncertain; cleanup is incomplete ({stage}: {reason})");
    err
}

impl ValidationProbe {
    fn matches(&self, candidate: &TransitionCandidateProbe) -> bool {
        match candidate {
            TransitionCandidateProbe::UnversionedPresent => self.version_id.is_empty(),
            TransitionCandidateProbe::VersionedPresent(version) => version == &self.version_id,
            _ => false,
        }
    }

    // A failed read cannot validate the tier. Re-establish the selector for cleanup only.
    // Never replace a known immutable version with the version discovered on a later GET.
    async fn reconcile_selector(
        &mut self,
        w: &WarmBackendImpl,
        object: &str,
        observed: Option<TransitionCandidateProbe>,
    ) -> std::io::Result<()> {
        if !self.version_id.is_empty() {
            // Head drift still fails admission, but cannot invalidate the original
            // cleanup selector. The mutable null slot retains its If-Match guard.
            return Ok(());
        }
        let current = match observed {
            None | Some(TransitionCandidateProbe::Missing) => w.recover_probe_target(object).await?,
            Some(candidate) => candidate,
        };
        if self.matches(&current) {
            return Ok(());
        }
        if let TransitionCandidateProbe::VersionedPresent(version) = current
            && version == "null"
        {
            self.version_id = version;
            return Ok(());
        }
        Err(std::io::ErrorKind::InvalidData.into())
    }

    async fn verify_body(&self, w: &WarmBackendImpl, object: &str) -> Result<(), AdminError> {
        let limit = i64::try_from(self.payload.len() + 1).map_err(|_| ERR_TIER_INVALID_CONFIG.clone())?;
        let mut reader = w
            .get(
                object,
                &self.version_id,
                WarmBackendGetOpts {
                    start_offset: 0,
                    length: limit,
                },
            )
            .await
            .map_err(|_| ERR_TIER_PERM_ERR.clone())?;
        let mut body = Vec::new();
        reader
            .take(limit.unsigned_abs())
            .read_to_end(&mut body)
            .await
            .map_err(|_| ERR_TIER_PERM_ERR.clone())?;
        if body != self.payload {
            return Err(ERR_TIER_PERM_ERR.clone());
        }
        Ok(())
    }

    async fn remove(&self, w: &WarmBackendImpl, object: &str) -> std::io::Result<()> {
        match &self.guard {
            ProbeDeleteGuard::IfMatch(etag) => w.remove_guarded_probe(object, &self.version_id, Some(etag)).await,
            ProbeDeleteGuard::ExactVersion => w.remove_guarded_probe(object, &self.version_id, None).await,
            ProbeDeleteGuard::SingleAttempt if self.version_id.is_empty() => w.remove(object, "").await,
            ProbeDeleteGuard::SingleAttempt => w.remove_exact(object, &self.version_id).await,
        }
    }

    async fn cleanup(&self, w: &WarmBackendImpl, object: &str) -> Result<(), AdminError> {
        let guarded = !matches!(self.guard, ProbeDeleteGuard::SingleAttempt);
        if let Err(err) = self.remove(w, object).await {
            if !guarded || !retryable_probe_delete_error(&err) {
                return Err(probe_cleanup_error("DELETE", &err));
            }
            // A response can be lost after commit. Never replay a plain DELETE, or infer
            // permission from a missing current key (which could hide a prior version).
            tokio::time::sleep(WARM_BACKEND_PROBE_RECONCILE_INTERVAL).await;
            let current = probe_cleanup_target(w, object, &self.version_id, guarded)
                .await
                .map_err(|e| probe_cleanup_error("GET after DELETE error", &e))?;
            if !self.matches(&current) {
                return Err(probe_cleanup_error("DELETE", &err));
            }
            self.remove(w, object)
                .await
                .map_err(|e| probe_cleanup_error("guarded DELETE", &e))?;
        }
        match probe_cleanup_target(w, object, &self.version_id, guarded)
            .await
            .map_err(|e| probe_cleanup_error("GET after DELETE", &e))?
        {
            TransitionCandidateProbe::Missing => Ok(()),
            _ => Err(probe_cleanup_error(
                "object still visible after DELETE",
                &std::io::ErrorKind::AlreadyExists.into(),
            )),
        }
    }
}

fn is_remote_tier_auth_rejection(err: &std::io::Error) -> bool {
    if AzureBlobError::from_io(err).is_some() && err.kind() == std::io::ErrorKind::PermissionDenied {
        return true;
    }
    let Some(response) = err.get_ref().and_then(|err| err.downcast_ref::<ErrorResponse>()) else {
        return false;
    };
    matches!(response.status_code, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)
        || matches!(
            response.code,
            RemoteErrorCode::ACCESS_DENIED | RemoteErrorCode::INVALID_ACCESS_KEY_ID | RemoteErrorCode::SIGNATURE_DOES_NOT_MATCH
        )
}

/// Validate a backend using a caller-owned deadline while retaining a bounded
/// reconciliation window for an uncertain probe PUT. The validation future is
/// kept alive through cleanup so an outer timeout cannot abandon the remote
/// probe object.
pub(crate) async fn check_warm_backend_until(
    w: Option<&WarmBackendImpl>,
    deadline: tokio::time::Instant,
) -> Result<(), AdminError> {
    let w = w.ok_or_else(|| ERR_TIER_NOT_FOUND.clone())?;
    // Preserve the previous mutation window for backends without a write-specific nonce.
    let extra = if w.has_guarded_validation_probe() {
        WARM_BACKEND_PROBE_TIMEOUT
    } else {
        WARM_BACKEND_PROBE_RECONCILE_INTERVAL
    };
    check_warm_backend_with_deadlines(w, deadline, deadline + extra).await
}

async fn check_warm_backend_with_deadlines(
    w: &WarmBackendImpl,
    deadline: tokio::time::Instant,
    cleanup_deadline: tokio::time::Instant,
) -> Result<(), AdminError> {
    async move {
        let probe_object = format!("rustfs-tier-probe-{}", uuid::Uuid::new_v4());
        let timeout_error = || {
            let mut err = ERR_TIER_BACKEND_IN_USE.clone();
            err.message = "Timed out validating the remote tier mutation".to_string();
            err
        };
        tokio::time::timeout_at(deadline, w.validate())
            .await
            .map_err(|_| timeout_error())?
            .map_err(|_| ERR_TIER_INVALID_CONFIG.clone())?;
        let nonce = uuid::Uuid::new_v4();
        let put_result = tokio::time::timeout_at(deadline, w.put_validation_probe(&probe_object, nonce)).await;
        let mut upload = match put_result {
            Ok(Ok(upload)) => upload,
            Ok(Err(err)) if is_remote_tier_auth_rejection(&err) => {
                return Err(ERR_TIER_INVALID_CREDENTIALS.clone());
            }
            Ok(Err(err)) => {
                if let Some(rejection) = AzureBlobError::from_io(&err).filter(|error| error.rejects_write()) {
                    let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
                    admin_err.message = rejection.to_string();
                    return Err(admin_err);
                }
                return Err(match compensate_uncertain_probe_put(w, &probe_object, nonce, cleanup_deadline).await {
                    Ok(()) => {
                        let mut admin_err = ERR_TIER_PERM_ERR.clone();
                        if let Some(original) = AzureBlobError::from_io(&err) {
                            admin_err.message = original.to_string();
                        }
                        admin_err
                    }
                    Err(cause) => {
                        let mut admin_err = probe_cleanup_error("PUT reconciliation", &cause);
                        if let Some(original) = AzureBlobError::from_io(&err) {
                            admin_err.message.push_str(&format!(": {original}"));
                        }
                        admin_err
                    }
                });
            }
            Err(_) => {
                let err = timeout_error();
                return Err(match compensate_uncertain_probe_put(w, &probe_object, nonce, cleanup_deadline).await {
                    Ok(()) => err,
                    Err(cause) => probe_cleanup_error("PUT reconciliation", &cause),
                });
            }
        };

        // S3-family backends do not replay a failed request before returning `Ok`,
        // while GCS discovers every matching generation. The authoritative probe
        // below therefore closes the acknowledged-PUT path; only an error or
        // timeout needs the longer visibility reconciliation above.
        let candidate = tokio::time::timeout_at(deadline, w.probe_transition_candidate(&probe_object)).await;
        let read_result = match candidate {
            Ok(Ok(ref current)) if upload.matches(current) && w.validate_remote_version_id(&upload.version_id).is_ok() => {
                tokio::time::timeout_at(deadline, upload.verify_body(w, &probe_object))
                    .await
                    .unwrap_or_else(|_| Err(timeout_error()))
            }
            _ => {
                let original = if candidate.is_err() {
                    timeout_error()
                } else {
                    ERR_TIER_INVALID_CONFIG.clone()
                };
                if matches!(upload.guard, ProbeDeleteGuard::SingleAttempt) {
                    return Err(match compensate_uncertain_probe_put(w, &probe_object, nonce, cleanup_deadline).await {
                        Ok(()) => original,
                        Err(cause) => probe_cleanup_error("probe GET reconciliation", &cause),
                    });
                }
                tokio::time::timeout_at(
                    cleanup_deadline,
                    upload.reconcile_selector(w, &probe_object, candidate.ok().and_then(Result::ok)),
                )
                .await
                .map_err(|_| probe_cleanup_error("probe discovery", &std::io::ErrorKind::TimedOut.into()))?
                .map_err(|cause| probe_cleanup_error("probe identity changed", &cause))?;
                Err(original)
            }
        };
        tokio::time::timeout_at(cleanup_deadline, upload.cleanup(w, &probe_object))
            .await
            .map_err(|_| probe_cleanup_error("cleanup", &std::io::ErrorKind::TimedOut.into()))??;
        read_result?;
        // The cleanup allowance must never extend admission, including force Add and Edit.
        if tokio::time::Instant::now() >= deadline {
            return Err(timeout_error());
        }
        Ok(())
    }
    .boxed()
    .await
}

pub async fn check_warm_backend(w: Option<&WarmBackendImpl>) -> Result<(), AdminError> {
    let w = w.ok_or_else(|| ERR_TIER_NOT_FOUND.clone())?;
    let deadline = tokio::time::Instant::now() + WARM_BACKEND_PROBE_TIMEOUT;
    check_warm_backend_with_deadlines(w, deadline, deadline + WARM_BACKEND_PROBE_TIMEOUT).await
}

pub async fn new_warm_backend(tier: &TierConfig, probe: bool) -> Result<WarmBackendImpl, AdminError> {
    async move {
        let mut d: Option<WarmBackendImpl> = None;
        match tier.tier_type {
            TierType::S3 => {
                if let Some(s3_config) = tier.s3.as_ref() {
                    let dd = WarmBackendS3::new(s3_config, &tier.name).await;
                    if let Err(err) = dd {
                        warn!("{}", err);
                        return Err(AdminError {
                            code: "XRustFSAdminTierInvalidConfig".to_string(),
                            message: format!("Unable to setup remote tier, check tier configuration: {err}"),
                            status_code: StatusCode::BAD_REQUEST,
                        });
                    }
                    d = Some(Box::new(dd.expect("Failed to create S3 backend")));
                } else {
                    return Err(AdminError {
                        code: "XRustFSAdminTierInvalidConfig".to_string(),
                        message: "S3 tier configuration not found".to_string(),
                        status_code: StatusCode::BAD_REQUEST,
                    });
                }
            }
            TierType::Wasabi => {
                if let Some(wasabi_config) = tier.wasabi.as_ref() {
                    match WarmBackendWasabi::new(wasabi_config, &tier.name).await {
                        Ok(backend) => d = Some(Box::new(backend)),
                        Err(err) => {
                            warn!("{}", err);
                            return Err(AdminError {
                                code: "XRustFSAdminTierInvalidConfig".to_string(),
                                message: format!("Unable to setup remote tier, check tier configuration: {err}"),
                                status_code: StatusCode::BAD_REQUEST,
                            });
                        }
                    }
                } else {
                    return Err(AdminError {
                        code: "XRustFSAdminTierInvalidConfig".to_string(),
                        message: "Wasabi tier configuration not found".to_string(),
                        status_code: StatusCode::BAD_REQUEST,
                    });
                }
            }
            TierType::RustFS => {
                if let Some(rustfs_config) = tier.rustfs.as_ref() {
                    let dd = WarmBackendRustFS::new(rustfs_config, &tier.name).await;
                    if let Err(err) = dd {
                        warn!("{}", err);
                        return Err(AdminError {
                            code: "XRustFSAdminTierInvalidConfig".to_string(),
                            message: format!("Unable to setup remote tier, check tier configuration: {err}"),
                            status_code: StatusCode::BAD_REQUEST,
                        });
                    }
                    d = Some(Box::new(dd.expect("Failed to create RustFS backend")));
                } else {
                    return Err(AdminError {
                        code: "XRustFSAdminTierInvalidConfig".to_string(),
                        message: "RustFS tier configuration not found".to_string(),
                        status_code: StatusCode::BAD_REQUEST,
                    });
                }
            }
            TierType::MinIO => {
                if let Some(minio_config) = tier.minio.as_ref() {
                    let dd = WarmBackendMinIO::new(minio_config, &tier.name).await;
                    if let Err(err) = dd {
                        warn!("{}", err);
                        return Err(AdminError {
                            code: "XRustFSAdminTierInvalidConfig".to_string(),
                            message: format!("Unable to setup remote tier, check tier configuration: {err}"),
                            status_code: StatusCode::BAD_REQUEST,
                        });
                    }
                    d = Some(Box::new(dd.expect("Failed to create MinIO backend")));
                } else {
                    return Err(AdminError {
                        code: "XRustFSAdminTierInvalidConfig".to_string(),
                        message: "MinIO tier configuration not found".to_string(),
                        status_code: StatusCode::BAD_REQUEST,
                    });
                }
            }
            TierType::Aliyun => {
                if let Some(aliyun_config) = tier.aliyun.as_ref() {
                    let dd = WarmBackendAliyun::new(aliyun_config, &tier.name).await;
                    if let Err(err) = dd {
                        warn!("{}", err);
                        return Err(AdminError {
                            code: "XRustFSAdminTierInvalidConfig".to_string(),
                            message: format!("Unable to setup remote tier, check tier configuration: {err}"),
                            status_code: StatusCode::BAD_REQUEST,
                        });
                    }
                    d = Some(Box::new(dd.expect("Failed to create Aliyun backend")));
                } else {
                    return Err(AdminError {
                        code: "XRustFSAdminTierInvalidConfig".to_string(),
                        message: "Aliyun tier configuration not found".to_string(),
                        status_code: StatusCode::BAD_REQUEST,
                    });
                }
            }
            TierType::Tencent => {
                if let Some(tencent_config) = tier.tencent.as_ref() {
                    let dd = WarmBackendTencent::new(tencent_config, &tier.name).await;
                    if let Err(err) = dd {
                        warn!("{}", err);
                        return Err(AdminError {
                            code: "XRustFSAdminTierInvalidConfig".to_string(),
                            message: format!("Unable to setup remote tier, check tier configuration: {err}"),
                            status_code: StatusCode::BAD_REQUEST,
                        });
                    }
                    d = Some(Box::new(dd.expect("Failed to create Tencent backend")));
                } else {
                    return Err(AdminError {
                        code: "XRustFSAdminTierInvalidConfig".to_string(),
                        message: "Tencent tier configuration not found".to_string(),
                        status_code: StatusCode::BAD_REQUEST,
                    });
                }
            }
            TierType::Huaweicloud => {
                if let Some(huaweicloud_config) = tier.huaweicloud.as_ref() {
                    let dd = WarmBackendHuaweicloud::new(huaweicloud_config, &tier.name).await;
                    if let Err(err) = dd {
                        warn!("{}", err);
                        return Err(AdminError {
                            code: "XRustFSAdminTierInvalidConfig".to_string(),
                            message: format!("Unable to setup remote tier, check tier configuration: {err}"),
                            status_code: StatusCode::BAD_REQUEST,
                        });
                    }
                    d = Some(Box::new(dd.expect("Failed to create Huaweicloud backend")));
                } else {
                    return Err(AdminError {
                        code: "XRustFSAdminTierInvalidConfig".to_string(),
                        message: "Huaweicloud tier configuration not found".to_string(),
                        status_code: StatusCode::BAD_REQUEST,
                    });
                }
            }
            TierType::Azure => {
                let azure = tier.azure.as_ref().ok_or_else(|| AdminError {
                    code: "XRustFSAdminTierInvalidConfig".to_string(),
                    message: "Azure tier configuration not found".to_string(),
                    status_code: StatusCode::BAD_REQUEST,
                })?;
                let driver = if tier.is_native_azure() {
                    WarmBackendAzureBlob::new(azure).map(|driver| -> WarmBackendImpl { Box::new(driver) })
                } else {
                    WarmBackendAzure::new(azure, &tier.name)
                        .await
                        .map(|driver| -> WarmBackendImpl { Box::new(driver) })
                };
                d = Some(driver.map_err(|err| AdminError {
                    code: "XRustFSAdminTierInvalidConfig".to_string(),
                    message: format!("Unable to setup remote tier, check tier configuration: {err}"),
                    status_code: StatusCode::BAD_REQUEST,
                })?);
            }
            #[cfg(not(feature = "gcs"))]
            TierType::GCS => {
                return Err(AdminError {
                    code: ERR_TIER_TYPE_UNSUPPORTED.code.clone(),
                    message: "This build does not include the GCS backend; rebuild with the gcs feature".to_string(),
                    status_code: StatusCode::NOT_IMPLEMENTED,
                });
            }
            #[cfg(feature = "gcs")]
            TierType::GCS => {
                if let Some(gcs_config) = tier.gcs.as_ref() {
                    let dd = WarmBackendGCS::new(gcs_config, &tier.name).await;
                    if let Err(err) = dd {
                        warn!("{}", err);
                        return Err(AdminError {
                            code: "XRustFSAdminTierInvalidConfig".to_string(),
                            message: format!("Unable to setup remote tier, check tier configuration: {err}"),
                            status_code: StatusCode::BAD_REQUEST,
                        });
                    }
                    d = Some(Box::new(dd.expect("Failed to create GCS backend")));
                } else {
                    return Err(AdminError {
                        code: "XRustFSAdminTierInvalidConfig".to_string(),
                        message: "GCS tier configuration not found".to_string(),
                        status_code: StatusCode::BAD_REQUEST,
                    });
                }
            }
            TierType::R2 => {
                if let Some(r2_config) = tier.r2.as_ref() {
                    let dd = WarmBackendR2::new(r2_config, &tier.name).await;
                    if let Err(err) = dd {
                        warn!("{}", err);
                        return Err(AdminError {
                            code: "XRustFSAdminTierInvalidConfig".to_string(),
                            message: format!("Unable to setup remote tier, check tier configuration: {err}"),
                            status_code: StatusCode::BAD_REQUEST,
                        });
                    }
                    d = Some(Box::new(dd.expect("Failed to create R2 backend")));
                } else {
                    return Err(AdminError {
                        code: "XRustFSAdminTierInvalidConfig".to_string(),
                        message: "R2 tier configuration not found".to_string(),
                        status_code: StatusCode::BAD_REQUEST,
                    });
                }
            }
            _ => {
                return Err(ERR_TIER_TYPE_UNSUPPORTED.clone());
            }
        }

        let d = d.ok_or_else(|| AdminError {
            code: "XRustFSAdminTierInvalidConfig".to_string(),
            message: "Tier backend not initialized".to_string(),
            status_code: StatusCode::BAD_REQUEST,
        })?;

        let d: WarmBackendImpl = Box::new(MeteredWarmBackend { inner: d });

        if probe {
            check_warm_backend(Some(&d)).await?;
        }
        Ok(d)
    }
    .boxed()
    .await
}

pub(crate) async fn new_transition_candidate_reconciler(
    tier: &TierConfig,
) -> Result<Option<Box<dyn TransitionCandidateReconciler + Send + Sync + 'static>>, AdminError> {
    async move {
        let reconciler: Box<dyn TransitionCandidateReconciler + Send + Sync + 'static> = match tier.tier_type {
            TierType::Azure if tier.is_native_azure() => Box::new(
                WarmBackendAzureBlob::new(tier.azure.as_ref().ok_or_else(|| ERR_TIER_INVALID_CONFIG.clone())?).map_err(
                    |err| {
                        let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
                        admin_err.message = err.to_string();
                        admin_err
                    },
                )?,
            ),
            TierType::S3 => Box::new(
                WarmBackendS3::new(tier.s3.as_ref().ok_or_else(|| ERR_TIER_INVALID_CONFIG.clone())?, &tier.name)
                    .await
                    .map_err(|err| {
                        let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
                        admin_err.message = err.to_string();
                        admin_err
                    })?,
            ),
            TierType::MinIO => Box::new(
                WarmBackendMinIO::new(tier.minio.as_ref().ok_or_else(|| ERR_TIER_INVALID_CONFIG.clone())?, &tier.name)
                    .await
                    .map_err(|err| {
                        let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
                        admin_err.message = err.to_string();
                        admin_err
                    })?,
            ),
            TierType::RustFS => Box::new(
                WarmBackendRustFS::new(tier.rustfs.as_ref().ok_or_else(|| ERR_TIER_INVALID_CONFIG.clone())?, &tier.name)
                    .await
                    .map_err(|err| {
                        let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
                        admin_err.message = err.to_string();
                        admin_err
                    })?,
            ),
            TierType::R2 => Box::new(
                WarmBackendR2::new(tier.r2.as_ref().ok_or_else(|| ERR_TIER_INVALID_CONFIG.clone())?, &tier.name)
                    .await
                    .map_err(|err| {
                        let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
                        admin_err.message = err.to_string();
                        admin_err
                    })?,
            ),
            _ => return Ok(None),
        };
        let metered: Box<dyn TransitionCandidateReconciler + Send + Sync + 'static> =
            Box::new(MeteredTransitionCandidateReconciler { inner: reconciler });
        Ok(Some(metered))
    }
    .boxed()
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::tier::test_util::{MockWarmBackend, MockWarmOp};
    use crate::services::tier::tier_config::TierWasabi;
    use crate::services::tier::warm_backend_rustfs::tests::{scripted_rustfs_probe, version_listing};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    const PROBE_VERSION: &str = "remote-v2";

    #[cfg(not(feature = "gcs"))]
    #[tokio::test]
    async fn gcs_backend_not_compiled_preserves_config() {
        let json = r#"{"name":"ARCHIVE","type":"gcs","gcs":{"bucket":"archive","creds":"secret"}}"#;
        let tier: TierConfig = serde_json::from_str(json).expect("GCS config remains readable without the backend");
        assert_eq!(tier.tier_type, TierType::GCS);
        let encoded = serde_json::to_vec(&tier).expect("GCS config remains writable");
        let restored: TierConfig = serde_json::from_slice(&encoded).expect("GCS config round trips");
        assert_eq!(restored.tier_type, TierType::GCS);
        let restored_gcs = restored.gcs.as_ref().expect("GCS settings preserved");
        assert_eq!(restored_gcs.bucket, "archive");
        assert_eq!(restored_gcs.creds, "secret");
        assert_eq!(tier.redacted().gcs.expect("redacted GCS settings").creds, "REDACTED");
        let error = match new_warm_backend(&tier, false).await {
            Ok(_) => panic!("an excluded GCS backend cannot be constructed"),
            Err(error) => error,
        };
        assert_eq!(error.code, ERR_TIER_TYPE_UNSUPPORTED.code);
        assert_eq!(error.status_code, StatusCode::NOT_IMPLEMENTED);
    }

    struct CountingBackend {
        put_result: fn() -> Result<String, std::io::Error>,
        removes: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl WarmBackend for CountingBackend {
        async fn put(&self, _object: &str, _r: ReaderImpl, _length: i64) -> Result<String, std::io::Error> {
            (self.put_result)()
        }

        async fn put_with_meta(
            &self,
            object: &str,
            r: ReaderImpl,
            length: i64,
            _meta: HashMap<String, String>,
        ) -> Result<String, std::io::Error> {
            self.put(object, r, length).await
        }

        async fn get(&self, _object: &str, _rv: &str, _opts: WarmBackendGetOpts) -> Result<ReadCloser, std::io::Error> {
            Err(std::io::Error::other("unused"))
        }

        async fn remove(&self, _object: &str, _rv: &str) -> Result<(), std::io::Error> {
            self.removes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn in_use(&self) -> Result<bool, std::io::Error> {
            Ok(false)
        }
    }

    fn tier_cell(operation: TierRequestOperation, outcome: TierRequestOutcome) -> u64 {
        global_metrics()
            .tier_request_counts()
            .into_iter()
            .find(|count| count.operation == operation && count.outcome == outcome)
            .map(|count| count.count)
            .expect("every operation/outcome cell must be reported")
    }

    #[tokio::test]
    async fn a_metered_put_counts_its_outcome_once() {
        let before_success = tier_cell(TierRequestOperation::Put, TierRequestOutcome::Success);
        let before_failure = tier_cell(TierRequestOperation::Put, TierRequestOutcome::BackendError);
        let backend = MeteredWarmBackend {
            inner: Box::new(CountingBackend {
                put_result: || Ok("remote-v1".to_string()),
                removes: Arc::new(AtomicUsize::new(0)),
            }),
        };

        backend
            .put("object", ReaderImpl::Body(Bytes::from_static(b"payload")), 7)
            .await
            .expect("the fake backend accepts the put");

        assert_eq!(
            tier_cell(TierRequestOperation::Put, TierRequestOutcome::Success),
            before_success + 1,
            "an acknowledged put must be counted once"
        );
        assert_eq!(
            tier_cell(TierRequestOperation::Put, TierRequestOutcome::BackendError),
            before_failure,
            "a success must not also increment a failure cell"
        );
    }

    #[tokio::test]
    async fn a_metered_put_failure_is_classified_by_error_kind() {
        let before_timeout = tier_cell(TierRequestOperation::Put, TierRequestOutcome::Timeout);
        let backend = MeteredWarmBackend {
            inner: Box::new(CountingBackend {
                put_result: || Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "endpoint stalled")),
                removes: Arc::new(AtomicUsize::new(0)),
            }),
        };

        backend
            .put("object", ReaderImpl::Body(Bytes::from_static(b"payload")), 7)
            .await
            .expect_err("the fake backend rejects the put");

        assert_eq!(
            tier_cell(TierRequestOperation::Put, TierRequestOutcome::Timeout),
            before_timeout + 1,
            "a timed-out request must land in the timeout cell"
        );
    }

    fn tier_probe_total() -> u64 {
        global_metrics()
            .tier_request_counts()
            .into_iter()
            .filter(|count| count.operation == TierRequestOperation::Probe)
            .map(|count| count.count)
            .sum()
    }

    #[tokio::test]
    async fn an_unsupported_probe_is_not_counted_as_a_request() {
        let before = tier_probe_total();
        let backend = MeteredWarmBackend {
            inner: Box::new(CountingBackend {
                put_result: || Ok(String::new()),
                removes: Arc::new(AtomicUsize::new(0)),
            }),
        };

        let probe = backend
            .probe_transition_candidate("object")
            .await
            .expect("the trait default answers without a remote request");

        assert_eq!(probe, TransitionCandidateProbe::Unsupported);
        assert_eq!(
            tier_probe_total(),
            before,
            "a backend that issues no probe request must not appear in the probe counters"
        );
    }

    #[tokio::test]
    async fn an_exact_remove_is_counted_once_not_twice() {
        let before = tier_cell(TierRequestOperation::Remove, TierRequestOutcome::Success);
        let removes = Arc::new(AtomicUsize::new(0));
        let backend = MeteredWarmBackend {
            inner: Box::new(CountingBackend {
                put_result: || Ok(String::new()),
                removes: Arc::clone(&removes),
            }),
        };

        backend
            .remove_exact("object", "remote-v1")
            .await
            .expect("the fake backend accepts the remove");

        assert_eq!(removes.load(Ordering::SeqCst), 1, "the inner backend performs one request");
        assert_eq!(
            tier_cell(TierRequestOperation::Remove, TierRequestOutcome::Success),
            before + 1,
            "the default remove_exact must not count its own inner remove a second time"
        );
    }

    struct RejectingValidationBackend {
        validations: Arc<AtomicUsize>,
        puts: Arc<AtomicUsize>,
        removes: Arc<AtomicUsize>,
    }

    struct RejectingProbeVersionBackend {
        gets: Arc<AtomicUsize>,
        present: Arc<std::sync::atomic::AtomicBool>,
        removed_versions: Arc<tokio::sync::Mutex<Vec<String>>>,
        returned_version: String,
    }

    struct RecordingProbeBackend {
        get_versions: Arc<tokio::sync::Mutex<Vec<String>>>,
        present: Arc<std::sync::atomic::AtomicBool>,
        removed_versions: Arc<tokio::sync::Mutex<Vec<String>>>,
        remove_clears_candidate: bool,
        first_delete_error: Option<StatusCode>,
        fail_get: bool,
        body: ProbeBody,
    }

    struct HangingProbePutBackend {
        round_trip: Duration,
        put_started: Arc<tokio::sync::Notify>,
        present: Arc<std::sync::atomic::AtomicBool>,
        probes: Arc<AtomicUsize>,
        removed_versions: Arc<tokio::sync::Mutex<Vec<String>>>,
    }

    struct LateVisibleProbeBackend {
        guarded: bool,
        visible_at: tokio::time::Instant,
        removed: Arc<std::sync::atomic::AtomicBool>,
        probes: Arc<AtomicUsize>,
        removed_versions: Arc<tokio::sync::Mutex<Vec<String>>>,
    }

    struct AuthRejectingProbePutBackend {
        status_code: StatusCode,
        code: RemoteErrorCode,
        probes: Arc<AtomicUsize>,
        removes: Arc<AtomicUsize>,
    }

    #[derive(Clone, Copy)]
    enum ProbeBody {
        Exact,
        Mismatch,
        SlowCleanup,
    }

    #[async_trait::async_trait]
    impl WarmBackend for RejectingValidationBackend {
        async fn validate(&self) -> Result<(), std::io::Error> {
            self.validations.fetch_add(1, Ordering::SeqCst);
            Err(std::io::Error::other("invalid backend configuration"))
        }

        async fn put(&self, _object: &str, _r: ReaderImpl, _length: i64) -> Result<String, std::io::Error> {
            self.puts.fetch_add(1, Ordering::SeqCst);
            Ok(String::new())
        }

        async fn put_with_meta(
            &self,
            object: &str,
            r: ReaderImpl,
            length: i64,
            _meta: HashMap<String, String>,
        ) -> Result<String, std::io::Error> {
            self.put(object, r, length).await
        }

        async fn get(&self, _object: &str, _rv: &str, _opts: WarmBackendGetOpts) -> Result<ReadCloser, std::io::Error> {
            Err(std::io::Error::other("get must not run after validation failure"))
        }

        async fn remove(&self, _object: &str, _rv: &str) -> Result<(), std::io::Error> {
            self.removes.fetch_add(1, Ordering::SeqCst);
            Err(std::io::Error::other("remove must not run after validation failure"))
        }

        async fn in_use(&self) -> Result<bool, std::io::Error> {
            Err(std::io::Error::other("in_use must not run after validation failure"))
        }
    }

    #[async_trait::async_trait]
    impl WarmBackend for RejectingProbeVersionBackend {
        fn validate_remote_version_id(&self, remote_version_id: &str) -> Result<(), std::io::Error> {
            if remote_version_id.is_empty() {
                Ok(())
            } else {
                Err(std::io::Error::other("probe returned a version ID"))
            }
        }

        async fn put(&self, _object: &str, _r: ReaderImpl, _length: i64) -> Result<String, std::io::Error> {
            Ok(self.returned_version.clone())
        }

        async fn put_with_meta(
            &self,
            object: &str,
            r: ReaderImpl,
            length: i64,
            _meta: HashMap<String, String>,
        ) -> Result<String, std::io::Error> {
            self.put(object, r, length).await
        }

        async fn get(&self, _object: &str, _rv: &str, _opts: WarmBackendGetOpts) -> Result<ReadCloser, std::io::Error> {
            self.gets.fetch_add(1, Ordering::SeqCst);
            Err(std::io::Error::other("GET must not run for a rejected probe version"))
        }

        async fn remove(&self, _object: &str, _rv: &str) -> Result<(), std::io::Error> {
            Err(std::io::Error::other("generic remove must not run for a rejected fresh PUT response"))
        }

        async fn remove_exact(&self, _object: &str, rv: &str) -> Result<(), std::io::Error> {
            self.present.store(false, Ordering::SeqCst);
            self.removed_versions.lock().await.push(rv.to_string());
            Ok(())
        }

        async fn probe_transition_candidate(&self, _object: &str) -> Result<TransitionCandidateProbe, std::io::Error> {
            if self.present.load(Ordering::SeqCst) {
                Ok(TransitionCandidateProbe::VersionedPresent(PROBE_VERSION.to_string()))
            } else {
                Ok(TransitionCandidateProbe::Missing)
            }
        }

        async fn in_use(&self) -> Result<bool, std::io::Error> {
            Ok(false)
        }
    }

    #[async_trait::async_trait]
    impl WarmBackend for RecordingProbeBackend {
        async fn put(&self, _object: &str, _r: ReaderImpl, _length: i64) -> Result<String, std::io::Error> {
            Ok(PROBE_VERSION.to_string())
        }

        async fn put_with_meta(
            &self,
            object: &str,
            r: ReaderImpl,
            length: i64,
            _meta: HashMap<String, String>,
        ) -> Result<String, std::io::Error> {
            self.put(object, r, length).await
        }

        async fn get(&self, _object: &str, rv: &str, _opts: WarmBackendGetOpts) -> Result<ReadCloser, std::io::Error> {
            self.get_versions.lock().await.push(rv.to_string());
            if self.fail_get {
                Err(std::io::Error::other("probe GET failed"))
            } else {
                match self.body {
                    ProbeBody::Exact | ProbeBody::SlowCleanup => Ok(ReadCloser::new(std::io::Cursor::new(b"RustFS".to_vec()))),
                    ProbeBody::Mismatch => Ok(ReadCloser::new(std::io::Cursor::new(b"RustFT".to_vec()))),
                }
            }
        }

        async fn remove(&self, _object: &str, rv: &str) -> Result<(), std::io::Error> {
            if matches!(self.body, ProbeBody::SlowCleanup) {
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
            let mut removed = self.removed_versions.lock().await;
            removed.push(rv.to_string());
            if removed.len() == 1
                && let Some(status_code) = self.first_delete_error
            {
                return Err(std::io::Error::other(ErrorResponse {
                    status_code,
                    message: "sensitive remote details".into(),
                    ..Default::default()
                }));
            }
            if self.remove_clears_candidate {
                self.present.store(false, Ordering::SeqCst);
            }
            Ok(())
        }

        async fn remove_guarded_probe(&self, object: &str, version: &str, etag: Option<&str>) -> std::io::Result<()> {
            assert!(etag.is_none());
            self.remove_exact(object, version).await
        }

        async fn probe_transition_version(&self, object: &str, version: &str) -> std::io::Result<TransitionCandidateProbe> {
            if version == PROBE_VERSION {
                self.probe_transition_candidate(object).await
            } else {
                Ok(TransitionCandidateProbe::Missing)
            }
        }

        async fn probe_transition_candidate(&self, _object: &str) -> Result<TransitionCandidateProbe, std::io::Error> {
            if self.present.load(Ordering::SeqCst) {
                Ok(TransitionCandidateProbe::VersionedPresent(PROBE_VERSION.to_string()))
            } else {
                Ok(TransitionCandidateProbe::Missing)
            }
        }

        async fn in_use(&self) -> Result<bool, std::io::Error> {
            Ok(false)
        }
    }

    #[async_trait::async_trait]
    impl WarmBackend for HangingProbePutBackend {
        fn has_guarded_validation_probe(&self) -> bool {
            true
        }

        async fn put(&self, _object: &str, _r: ReaderImpl, _length: i64) -> Result<String, std::io::Error> {
            self.put_started.notify_one();
            std::future::pending().await
        }

        async fn put_with_meta(
            &self,
            object: &str,
            r: ReaderImpl,
            length: i64,
            _meta: HashMap<String, String>,
        ) -> Result<String, std::io::Error> {
            self.put(object, r, length).await
        }

        async fn get(&self, _object: &str, _rv: &str, _opts: WarmBackendGetOpts) -> Result<ReadCloser, std::io::Error> {
            Err(std::io::Error::other("GET must not run after a timed out probe PUT"))
        }

        async fn remove(&self, _object: &str, _rv: &str) -> Result<(), std::io::Error> {
            Err(std::io::Error::other("generic remove must not replace exact probe cleanup"))
        }

        async fn remove_exact(&self, _object: &str, rv: &str) -> Result<(), std::io::Error> {
            tokio::time::sleep(self.round_trip).await;
            self.present.store(false, Ordering::SeqCst);
            self.removed_versions.lock().await.push(rv.to_string());
            Ok(())
        }

        async fn probe_transition_version(&self, object: &str, version: &str) -> std::io::Result<TransitionCandidateProbe> {
            assert_eq!(version, PROBE_VERSION);
            self.probe_transition_candidate(object).await
        }

        async fn probe_transition_candidate(&self, _object: &str) -> Result<TransitionCandidateProbe, std::io::Error> {
            tokio::time::sleep(self.round_trip).await;
            self.probes.fetch_add(1, Ordering::SeqCst);
            if self.present.load(Ordering::SeqCst) {
                Ok(TransitionCandidateProbe::VersionedPresent(PROBE_VERSION.to_string()))
            } else {
                Ok(TransitionCandidateProbe::Missing)
            }
        }

        async fn in_use(&self) -> Result<bool, std::io::Error> {
            Ok(false)
        }
    }

    #[async_trait::async_trait]
    impl WarmBackend for LateVisibleProbeBackend {
        fn has_guarded_validation_probe(&self) -> bool {
            self.guarded
        }

        async fn put(&self, _object: &str, _r: ReaderImpl, _length: i64) -> Result<String, std::io::Error> {
            Err(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "probe PUT response was lost before the object became visible",
            ))
        }

        async fn put_with_meta(
            &self,
            object: &str,
            r: ReaderImpl,
            length: i64,
            _meta: HashMap<String, String>,
        ) -> Result<String, std::io::Error> {
            self.put(object, r, length).await
        }

        async fn get(&self, _object: &str, _rv: &str, _opts: WarmBackendGetOpts) -> Result<ReadCloser, std::io::Error> {
            Err(std::io::Error::other("GET must not run after a lost probe PUT response"))
        }

        async fn remove(&self, _object: &str, _rv: &str) -> Result<(), std::io::Error> {
            Err(std::io::Error::other("generic remove must not replace exact probe cleanup"))
        }

        async fn remove_exact(&self, _object: &str, rv: &str) -> Result<(), std::io::Error> {
            self.removed.store(true, Ordering::SeqCst);
            self.removed_versions.lock().await.push(rv.to_string());
            Ok(())
        }

        async fn probe_transition_version(&self, object: &str, version: &str) -> std::io::Result<TransitionCandidateProbe> {
            assert_eq!(version, PROBE_VERSION);
            self.probe_transition_candidate(object).await
        }

        async fn probe_transition_candidate(&self, _object: &str) -> Result<TransitionCandidateProbe, std::io::Error> {
            self.probes.fetch_add(1, Ordering::SeqCst);
            if tokio::time::Instant::now() >= self.visible_at && !self.removed.load(Ordering::SeqCst) {
                Ok(TransitionCandidateProbe::VersionedPresent(PROBE_VERSION.to_string()))
            } else {
                Ok(TransitionCandidateProbe::Missing)
            }
        }

        async fn in_use(&self) -> Result<bool, std::io::Error> {
            Ok(false)
        }
    }

    #[async_trait::async_trait]
    impl WarmBackend for AuthRejectingProbePutBackend {
        async fn put(&self, _object: &str, _r: ReaderImpl, _length: i64) -> Result<String, std::io::Error> {
            Err(std::io::Error::other(rustfs_s3_client::api_error_response::ErrorResponse {
                status_code: self.status_code,
                code: self.code.clone(),
                message: "remote credentials rejected".to_string(),
                ..Default::default()
            }))
        }

        async fn put_with_meta(
            &self,
            object: &str,
            r: ReaderImpl,
            length: i64,
            _meta: HashMap<String, String>,
        ) -> Result<String, std::io::Error> {
            self.put(object, r, length).await
        }

        async fn get(&self, _object: &str, _rv: &str, _opts: WarmBackendGetOpts) -> Result<ReadCloser, std::io::Error> {
            Err(std::io::Error::other("GET must not run after an auth-rejected probe PUT"))
        }

        async fn remove(&self, _object: &str, _rv: &str) -> Result<(), std::io::Error> {
            self.removes.fetch_add(1, Ordering::SeqCst);
            Err(std::io::Error::other("remove must not run after a deterministic auth rejection"))
        }

        async fn probe_transition_candidate(&self, _object: &str) -> Result<TransitionCandidateProbe, std::io::Error> {
            self.probes.fetch_add(1, Ordering::SeqCst);
            Err(std::io::Error::other("probe must not run after a deterministic auth rejection"))
        }

        async fn in_use(&self) -> Result<bool, std::io::Error> {
            Ok(false)
        }
    }

    #[tokio::test]
    async fn check_warm_backend_validates_before_probe_io() {
        let validations = Arc::new(AtomicUsize::new(0));
        let puts = Arc::new(AtomicUsize::new(0));
        let removes = Arc::new(AtomicUsize::new(0));
        let backend: WarmBackendImpl = Box::new(RejectingValidationBackend {
            validations: validations.clone(),
            puts: puts.clone(),
            removes: removes.clone(),
        });

        let err = check_warm_backend(Some(&backend))
            .await
            .expect_err("invalid backend configuration should fail before probe I/O");

        assert_eq!(err.code, ERR_TIER_INVALID_CONFIG.code);
        assert_eq!(validations.load(Ordering::SeqCst), 1);
        assert_eq!(puts.load(Ordering::SeqCst), 0);
        assert_eq!(removes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn default_exact_remove_rejects_an_empty_version() {
        let removes = Arc::new(AtomicUsize::new(0));
        let backend = RejectingValidationBackend {
            validations: Arc::new(AtomicUsize::new(0)),
            puts: Arc::new(AtomicUsize::new(0)),
            removes: removes.clone(),
        };

        let err = backend
            .remove_exact("remote-object", "")
            .await
            .expect_err("an empty exact constraint must fail closed");

        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        assert_eq!(removes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn default_transition_candidate_probe_is_unsupported() {
        let backend = RejectingValidationBackend {
            validations: Arc::new(AtomicUsize::new(0)),
            puts: Arc::new(AtomicUsize::new(0)),
            removes: Arc::new(AtomicUsize::new(0)),
        };

        let probe = backend
            .probe_transition_candidate("remote-object")
            .await
            .expect("default candidate probe should be a safe capability response");

        assert_eq!(probe, TransitionCandidateProbe::Unsupported);
    }

    #[tokio::test(start_paused = true)]
    async fn check_warm_backend_removes_exact_probe_when_versioning_drifts() {
        let gets = Arc::new(AtomicUsize::new(0));
        let removed_versions = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let backend: WarmBackendImpl = Box::new(RejectingProbeVersionBackend {
            gets: gets.clone(),
            present: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            removed_versions: removed_versions.clone(),
            returned_version: uuid::Uuid::nil().to_string(),
        });

        let err = check_warm_backend(Some(&backend))
            .await
            .expect_err("a probe version ID must fail an unversioned backend check");

        assert_eq!(err.code, ERR_TIER_INVALID_CONFIG.code);
        assert_eq!(gets.load(Ordering::SeqCst), 0);
        assert_eq!(removed_versions.lock().await.as_slice(), [PROBE_VERSION]);
    }

    #[tokio::test(start_paused = true)]
    async fn check_warm_backend_rejects_empty_put_version_for_a_versioned_candidate() {
        let gets = Arc::new(AtomicUsize::new(0));
        let removed_versions = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let backend: WarmBackendImpl = Box::new(RejectingProbeVersionBackend {
            gets: gets.clone(),
            present: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            removed_versions: removed_versions.clone(),
            returned_version: String::new(),
        });

        let err = check_warm_backend(Some(&backend))
            .await
            .expect_err("an empty PUT version must not read or generically delete a versioned object");

        assert_eq!(err.code, ERR_TIER_INVALID_CONFIG.code);
        assert_eq!(gets.load(Ordering::SeqCst), 0);
        assert_eq!(removed_versions.lock().await.as_slice(), [PROBE_VERSION]);
    }

    #[tokio::test]
    async fn check_warm_backend_forwards_probe_version_to_get_and_remove() {
        let get_versions = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let removed_versions = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let backend: WarmBackendImpl = Box::new(RecordingProbeBackend {
            get_versions: get_versions.clone(),
            present: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            removed_versions: removed_versions.clone(),
            remove_clears_candidate: true,
            first_delete_error: None,
            fail_get: false,
            body: ProbeBody::Exact,
        });

        check_warm_backend(Some(&backend))
            .await
            .expect("a successful probe should validate, read, and remove its object");

        assert_eq!(get_versions.lock().await.as_slice(), [PROBE_VERSION]);
        assert_eq!(removed_versions.lock().await.as_slice(), [PROBE_VERSION]);
    }

    #[tokio::test]
    async fn check_warm_backend_removes_probe_after_get_failure() {
        let get_versions = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let removed_versions = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let backend: WarmBackendImpl = Box::new(RecordingProbeBackend {
            get_versions: get_versions.clone(),
            present: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            removed_versions: removed_versions.clone(),
            remove_clears_candidate: true,
            first_delete_error: None,
            fail_get: true,
            body: ProbeBody::Exact,
        });

        let err = check_warm_backend(Some(&backend))
            .await
            .expect_err("a failed probe GET should return a permission error after cleanup");

        assert_eq!(err.code, ERR_TIER_PERM_ERR.code);
        assert_eq!(get_versions.lock().await.as_slice(), [PROBE_VERSION]);
        assert_eq!(removed_versions.lock().await.as_slice(), [PROBE_VERSION]);
    }

    #[tokio::test]
    async fn check_warm_backend_removes_probe_after_body_mismatch() {
        let get_versions = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let removed_versions = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let backend: WarmBackendImpl = Box::new(RecordingProbeBackend {
            get_versions,
            present: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            removed_versions: removed_versions.clone(),
            remove_clears_candidate: true,
            first_delete_error: None,
            fail_get: false,
            body: ProbeBody::Mismatch,
        });

        let err = check_warm_backend(Some(&backend))
            .await
            .expect_err("a mismatched body should fail after cleanup");

        assert_eq!(err.code, ERR_TIER_PERM_ERR.code);
        assert_eq!(removed_versions.lock().await.as_slice(), [PROBE_VERSION]);
    }

    #[tokio::test]
    async fn check_warm_backend_rejects_a_stale_candidate_after_successful_delete() {
        let removed_versions = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let backend: WarmBackendImpl = Box::new(RecordingProbeBackend {
            get_versions: Arc::new(tokio::sync::Mutex::new(Vec::new())),
            present: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            removed_versions: removed_versions.clone(),
            remove_clears_candidate: false,
            first_delete_error: None,
            fail_get: false,
            body: ProbeBody::Exact,
        });

        let err = check_warm_backend(Some(&backend))
            .await
            .expect_err("cleanup must not succeed while the deleted candidate remains visible");

        assert_eq!(err.code, ERR_TIER_PERM_ERR.code);
        assert!(err.message.contains("cleanup is incomplete"));
        assert_eq!(removed_versions.lock().await.as_slice(), [PROBE_VERSION]);
    }

    #[tokio::test(start_paused = true)]
    async fn cleanup_after_the_validation_deadline_never_admits_a_tier() {
        let removed = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let backend: WarmBackendImpl = Box::new(RecordingProbeBackend {
            get_versions: Arc::default(),
            present: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            removed_versions: removed.clone(),
            remove_clears_candidate: true,
            first_delete_error: None,
            fail_get: false,
            body: ProbeBody::SlowCleanup,
        });
        let now = tokio::time::Instant::now();
        let err = check_warm_backend_with_deadlines(&backend, now + Duration::from_secs(1), now + Duration::from_secs(3))
            .await
            .expect_err("cleanup must not extend admission");
        assert_eq!(removed.lock().await.as_slice(), [PROBE_VERSION]);
        assert_eq!(err.code, ERR_TIER_BACKEND_IN_USE.code);
    }

    const PROBE_MISSING: &str = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    const PROBE_DELETED: &str = "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n";
    const PROBE_V1: &str =
        "HTTP/1.1 206 Partial Content\r\nx-amz-version-id: v1\r\nContent-Length: 16\r\nConnection: close\r\n\r\nunique-probe-123";

    #[tokio::test]
    async fn guarded_probe_rejects_a_delete_marker_instead_of_an_exact_delete() {
        let marker = "HTTP/1.1 204 No Content\r\nx-amz-delete-marker: true\r\nConnection: close\r\n\r\n";
        let (backend, requests) = scripted_rustfs_probe(vec![marker.to_owned(), PROBE_MISSING.to_owned()]).await;
        let upload = ValidationProbe {
            version_id: "v1".into(),
            payload: Bytes::from_static(b"unique-probe-123"),
            guard: ProbeDeleteGuard::ExactVersion,
        };
        let err = upload
            .cleanup(&backend, "probe")
            .await
            .expect_err("a marker could hide a live version");
        assert!(err.message.contains("DELETE"));
        backend
            .probe_transition_candidate("probe")
            .await
            .expect("read the hidden head");
        let requests = requests.await.expect("capture marker response");
        assert!(requests[0].starts_with("DELETE /bucket/probe?versionId=v1 "));
    }

    #[tokio::test]
    async fn guarded_probe_cleans_only_the_acknowledged_slot_on_head_drift() {
        for version in ["v1", "null"] {
            let put = format!(
                "HTTP/1.1 200 OK\r\nETag: \"original\"\r\nx-amz-version-id: {version}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            for head in [PROBE_V1.replace("v1", "v2"), PROBE_MISSING.to_owned()] {
                let (backend, requests) =
                    scripted_rustfs_probe(vec![put.clone(), head, PROBE_DELETED.into(), PROBE_MISSING.into()]).await;
                let err = check_warm_backend(Some(&backend))
                    .await
                    .expect_err("changed head cannot validate a tier");
                assert_eq!(err.code, ERR_TIER_INVALID_CONFIG.code);
                let requests = tokio::time::timeout(Duration::from_secs(5), requests)
                    .await
                    .expect("cleanup must still run")
                    .expect("capture drifted probe requests");
                assert!(requests[0].starts_with("PUT "));
                assert!(!requests[1].contains("versionId="));
                for (req, method) in requests[2..].iter().zip(["DELETE ", "GET "]) {
                    assert!(req.starts_with(method));
                    assert!(req.contains(&format!("?versionId={version} ")));
                }
                assert_eq!(requests[2].to_ascii_lowercase().contains("if-match: \"original\""), version == "null");
            }
        }
    }

    #[tokio::test]
    async fn guarded_probe_retries_and_confirms_the_exact_version_on_transient_s3_codes() {
        for (extra, code) in [
            ("", "RequestTimeout"),
            ("", "Throttling"),
            ("x-minio-error-code: SlowDown\r\n", "BadRequest"),
        ] {
            let body = format!("<Error><Code>{code}</Code><Message>retry</Message></Error>");
            let timeout = format!(
                "HTTP/1.1 400 Bad Request\r\n{extra}Content-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let (backend, requests) =
                scripted_rustfs_probe(vec![timeout, PROBE_V1.into(), PROBE_DELETED.into(), PROBE_MISSING.into()]).await;
            let upload = ValidationProbe {
                version_id: "v1".into(),
                payload: Bytes::from_static(b"unique-probe-123"),
                guard: ProbeDeleteGuard::ExactVersion,
            };
            upload.cleanup(&backend, "probe").await.expect("retry a transient S3 code");
            let requests = requests.await.expect("capture retry requests");
            assert_eq!(requests.len(), 4);
            for (req, method) in requests.iter().zip(["DELETE", "GET", "DELETE", "GET"]) {
                assert!(req.starts_with(&format!("{method} /bucket/probe?versionId=v1 ")));
            }
        }
    }

    #[tokio::test]
    async fn guarded_probe_rechecks_lost_put_ownership_after_a_transient_delete() {
        let transient = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        let (backend, requests) = scripted_rustfs_probe(vec![
            PROBE_V1.into(),
            PROBE_V1.into(),
            version_listing("v1", ""),
            transient.into(),
            PROBE_V1.into(),
            version_listing("v1", ""),
            PROBE_DELETED.into(),
            PROBE_MISSING.into(),
            PROBE_MISSING.into(),
        ])
        .await;
        let nonce = uuid::Uuid::from_bytes(*b"unique-probe-123");
        compensate_uncertain_probe_put(&backend, "probe", nonce, tokio::time::Instant::now() + WARM_BACKEND_PROBE_TIMEOUT)
            .await
            .expect("recover a guarded DELETE after the PUT response was lost");
        let requests = requests.await.expect("capture reconciliation requests");
        for triplet in requests[1..7].as_chunks::<3>().0 {
            assert!(triplet[0].starts_with("GET /bucket/probe?versionId=v1 "));
            assert!(triplet[1].contains("versions="));
            assert!(triplet[2].starts_with("DELETE /bucket/probe?versionId=v1 "));
        }
        assert!(
            requests[7..]
                .iter()
                .all(|req| req.starts_with("GET /bucket/probe?versionId=v1 "))
        );
    }

    #[tokio::test]
    async fn guarded_probe_never_retargets_a_lost_put_retry_to_another_value() {
        let read = "HTTP/1.1 206 Partial Content\r\nETag: \"original\"\r\nContent-Length: 16\r\nConnection: close\r\n\r\nunique-probe-123";
        let transient = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        let nonce = uuid::Uuid::from_bytes(*b"unique-probe-123");
        for changed in [
            read.replace("original", "replaced"),
            read.replace("unique-probe-123", "replaced-content"),
            PROBE_V1.to_owned(),
        ] {
            let (backend, requests) =
                scripted_rustfs_probe(vec![read.into(), transient.into(), changed, PROBE_MISSING.into()]).await;
            let err = backend
                .remove_discovered_probe("probe", "", nonce)
                .await
                .expect_err("changed probe must survive");
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
            backend
                .probe_transition_candidate("probe")
                .await
                .expect("read after rejection");
            let requests = requests.await.expect("capture original condition");
            assert!(requests[1].starts_with("DELETE /bucket/probe "));
            assert!(requests[1].to_ascii_lowercase().contains("if-match: \"original\""));
            assert!(requests[2..].iter().all(|req| req.starts_with("GET /bucket/probe ")));
        }
    }

    #[tokio::test]
    async fn guarded_probe_recovery_counts_the_remote_probe_once() {
        let (inner, requests) = scripted_rustfs_probe(vec![PROBE_V1.into()]).await;
        let backend = MeteredWarmBackend { inner };
        let before = tier_probe_total();
        backend.recover_probe_target("probe").await.expect("recover probe version");
        assert_eq!(tier_probe_total(), before + 1);
        assert_eq!(requests.await.expect("capture probe").len(), 1);
    }

    #[tokio::test]
    async fn a_missing_first_read_cannot_bind_an_unknown_selector_to_an_immutable_head() {
        let backend: WarmBackendImpl = Box::new(RecordingProbeBackend {
            get_versions: Arc::default(),
            present: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            removed_versions: Arc::default(),
            remove_clears_candidate: true,
            first_delete_error: None,
            fail_get: false,
            body: ProbeBody::Exact,
        });
        let mut upload = ValidationProbe {
            version_id: String::new(),
            payload: Bytes::from_static(b"unique-probe-123"),
            guard: ProbeDeleteGuard::IfMatch("original".to_owned()),
        };
        let err = upload
            .reconcile_selector(&backend, "key", Some(TransitionCandidateProbe::Missing))
            .await
            .expect_err("a different immutable version cannot authorize a delete");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(upload.version_id.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn probe_delete_retries_only_transient_errors_for_the_original_version() {
        for (status, guard, original, success) in [
            (StatusCode::SERVICE_UNAVAILABLE, ProbeDeleteGuard::ExactVersion, PROBE_VERSION, true),
            (StatusCode::FORBIDDEN, ProbeDeleteGuard::ExactVersion, PROBE_VERSION, false),
            (StatusCode::SERVICE_UNAVAILABLE, ProbeDeleteGuard::ExactVersion, "previous-version", false),
            (StatusCode::SERVICE_UNAVAILABLE, ProbeDeleteGuard::SingleAttempt, PROBE_VERSION, false),
        ] {
            let removed = Arc::new(tokio::sync::Mutex::new(Vec::new()));
            let backend: WarmBackendImpl = Box::new(RecordingProbeBackend {
                get_versions: Arc::default(),
                present: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                removed_versions: removed.clone(),
                remove_clears_candidate: true,
                first_delete_error: Some(status),
                fail_get: false,
                body: ProbeBody::Exact,
            });
            let upload = ValidationProbe {
                version_id: original.to_owned(),
                payload: Bytes::from_static(b"RustFS"),
                guard,
            };
            let result = upload.cleanup(&backend, "probe").await;
            let attempts = removed.lock().await;
            if success {
                result.expect("transient failure on the same exact version should recover");
                assert_eq!(attempts.as_slice(), [PROBE_VERSION, PROBE_VERSION]);
            } else {
                let err = result.expect_err("a denied, changed or unguarded delete must not be repeated");
                assert_eq!(attempts.as_slice(), [original]);
                assert!(err.message.contains("DELETE"));
                assert!(err.message.contains(&status.as_u16().to_string()));
                assert!(!err.message.contains("sensitive remote details"));
            }
        }
    }

    #[tokio::test]
    async fn check_warm_backend_reports_auth_rejected_probe_put_as_invalid_credentials() {
        for (status_code, code) in [
            (StatusCode::FORBIDDEN, RemoteErrorCode::ACCESS_DENIED),
            (StatusCode::UNAUTHORIZED, RemoteErrorCode::custom("")),
            (StatusCode::OK, RemoteErrorCode::INVALID_ACCESS_KEY_ID),
            (StatusCode::OK, RemoteErrorCode::SIGNATURE_DOES_NOT_MATCH),
        ] {
            let probes = Arc::new(AtomicUsize::new(0));
            let removes = Arc::new(AtomicUsize::new(0));
            let backend: WarmBackendImpl = Box::new(AuthRejectingProbePutBackend {
                status_code,
                code,
                probes: probes.clone(),
                removes: removes.clone(),
            });

            let err = check_warm_backend(Some(&backend))
                .await
                .expect_err("a deterministic remote-auth rejection should not become an uncertain probe error");

            assert_eq!(err.code, ERR_TIER_INVALID_CREDENTIALS.code);
            assert_eq!(err.status_code, StatusCode::BAD_REQUEST);
            assert_eq!(probes.load(Ordering::SeqCst), 0);
            assert_eq!(removes.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn check_warm_backend_reconciles_a_lost_put_response() {
        let backend = MockWarmBackend::new();
        backend.lose_next_put_response();
        let driver: WarmBackendImpl = Box::new(backend.clone());

        let start = tokio::time::Instant::now();
        let err = check_warm_backend(Some(&driver))
            .await
            .expect_err("a lost probe PUT response must fail after compensation");
        assert!(
            start.elapsed() >= WARM_BACKEND_PROBE_RECONCILE_INTERVAL,
            "unguarded absence checks must be separated"
        );

        assert_eq!(err.code, ERR_TIER_PERM_ERR.code);
        assert_eq!(backend.object_count().await, 0);
        assert_eq!(backend.exact_remove_count(), 1);
        let operations = backend.op_log().await;
        let put = operations.iter().find_map(|operation| match operation {
            MockWarmOp::Put { object } => Some(object),
            _ => None,
        });
        let probe = operations.iter().find_map(|operation| match operation {
            MockWarmOp::Probe { object } => Some(object),
            _ => None,
        });
        let remove = operations.iter().find_map(|operation| match operation {
            MockWarmOp::Remove { object } => Some(object),
            _ => None,
        });
        let (Some(put), Some(probe), Some(remove)) = (put, probe, remove) else {
            panic!("lost-response compensation should PUT, probe, and remove");
        };
        assert_eq!(put, probe);
        assert_eq!(probe, remove);
    }

    #[tokio::test(start_paused = true)]
    async fn check_warm_backend_retries_until_a_late_put_becomes_visible() {
        let probes = Arc::new(AtomicUsize::new(0));
        let removed_versions = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let driver: WarmBackendImpl = Box::new(LateVisibleProbeBackend {
            guarded: false,
            visible_at: tokio::time::Instant::now() + Duration::from_secs(5),
            removed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            probes: probes.clone(),
            removed_versions: removed_versions.clone(),
        });

        let err = check_warm_backend(Some(&driver))
            .await
            .expect_err("a late-visible probe PUT must still report the lost response");

        assert_eq!(err.code, ERR_TIER_PERM_ERR.code);
        assert!(
            probes.load(Ordering::SeqCst) > 5,
            "reconciliation must not stop at the first Missing result"
        );
        assert_eq!(removed_versions.lock().await.as_slice(), [PROBE_VERSION]);
    }

    #[tokio::test]
    async fn check_warm_backend_reports_incomplete_cleanup_without_guessing() {
        for candidate in [TransitionCandidateProbe::Unsupported, TransitionCandidateProbe::Ambiguous] {
            let backend = MockWarmBackend::new();
            backend.set_transition_candidate_probe_override(Some(candidate)).await;
            backend.lose_next_put_response();
            let driver: WarmBackendImpl = Box::new(backend.clone());

            let err = check_warm_backend(Some(&driver))
                .await
                .expect_err("an uncertain candidate must fail without a guessed delete");

            assert_eq!(err.code, ERR_TIER_PERM_ERR.code);
            assert!(err.message.contains("cleanup is incomplete"));
            assert_eq!(backend.remove_count().await, 0);
            assert_eq!(backend.object_count().await, 1);
        }
    }

    #[tokio::test]
    async fn check_warm_backend_reports_an_exact_cleanup_failure() {
        let backend = MockWarmBackend::new();
        backend.set_remove_failure(true);
        backend.lose_next_put_response();
        let driver: WarmBackendImpl = Box::new(backend.clone());

        let err = check_warm_backend(Some(&driver))
            .await
            .expect_err("an exact cleanup failure must replace the ambiguous PUT error");

        assert_eq!(err.code, ERR_TIER_PERM_ERR.code);
        assert!(err.message.contains("cleanup is incomplete"));
        assert_eq!(backend.exact_remove_count(), 1);
        assert_eq!(backend.object_count().await, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn check_warm_backend_reconciles_a_timed_out_put() {
        let put_started = Arc::new(tokio::sync::Notify::new());
        let probes = Arc::new(AtomicUsize::new(0));
        let removed_versions = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let driver: WarmBackendImpl = Box::new(HangingProbePutBackend {
            round_trip: Duration::ZERO,
            put_started: put_started.clone(),
            present: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            probes: probes.clone(),
            removed_versions: removed_versions.clone(),
        });
        let check = check_warm_backend(Some(&driver));
        tokio::pin!(check);
        tokio::select! {
            _ = put_started.notified() => {}
            result = &mut check => panic!("probe completed before the PUT timeout: {result:?}"),
        }

        tokio::time::advance(WARM_BACKEND_PROBE_TIMEOUT + Duration::from_millis(1)).await;
        let err = check.await.expect_err("a timed out probe PUT must fail after compensation");

        assert_eq!(err.code, ERR_TIER_BACKEND_IN_USE.code);
        assert!(
            probes.load(Ordering::SeqCst) > 1,
            "timed-out PUT reconciliation must keep checking through the visibility window"
        );
        assert_eq!(removed_versions.lock().await.as_slice(), [PROBE_VERSION]);
    }

    #[tokio::test(start_paused = true)]
    async fn tier_mutation_reconciles_a_write_committed_after_the_validation_deadline() {
        let deadline = tokio::time::Instant::now() + WARM_BACKEND_PROBE_TIMEOUT;
        let removed_versions = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let driver: WarmBackendImpl = Box::new(LateVisibleProbeBackend {
            guarded: true,
            visible_at: deadline + Duration::from_secs(2),
            removed: Arc::default(),
            probes: Arc::default(),
            removed_versions: removed_versions.clone(),
        });
        check_warm_backend_until(Some(&driver), deadline)
            .await
            .expect_err("a lost PUT response still rejects validation");
        assert_eq!(removed_versions.lock().await.as_slice(), [PROBE_VERSION]);
        assert!(tokio::time::Instant::now() <= deadline + WARM_BACKEND_PROBE_TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn unguarded_final_lookup_can_confirm_a_late_cleanup() {
        let deadline = tokio::time::Instant::now() + WARM_BACKEND_PROBE_TIMEOUT;
        let removed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let driver: WarmBackendImpl = Box::new(LateVisibleProbeBackend {
            guarded: false,
            visible_at: deadline + Duration::from_millis(500),
            removed: removed.clone(),
            probes: Arc::default(),
            removed_versions: Arc::default(),
        });
        let err = check_warm_backend_until(Some(&driver), deadline)
            .await
            .expect_err("cleanup cannot validate a lost PUT");
        assert!(removed.load(Ordering::SeqCst));
        assert!(!err.message.contains("cleanup is incomplete"));
        assert!(tokio::time::Instant::now() < deadline + Duration::from_secs(2));
    }

    #[tokio::test(start_paused = true)]
    async fn mutation_does_not_expand_discovery_for_unguarded_providers() {
        let deadline = tokio::time::Instant::now() + WARM_BACKEND_PROBE_TIMEOUT;
        let removed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let driver: WarmBackendImpl = Box::new(LateVisibleProbeBackend {
            guarded: false,
            visible_at: deadline + Duration::from_secs(5),
            removed: removed.clone(),
            probes: Arc::default(),
            removed_versions: Arc::default(),
        });
        check_warm_backend_until(Some(&driver), deadline)
            .await
            .expect_err("an uncertain PUT must reject validation");
        assert!(!removed.load(Ordering::SeqCst));
        assert!(tokio::time::Instant::now() <= deadline + Duration::from_secs(2));
    }

    #[tokio::test(start_paused = true)]
    async fn tier_mutation_timeout_still_allows_remote_cleanup_round_trips() {
        let removed_versions = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let driver: WarmBackendImpl = Box::new(HangingProbePutBackend {
            round_trip: Duration::from_millis(1250),
            put_started: Arc::new(tokio::sync::Notify::new()),
            present: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            probes: Arc::new(AtomicUsize::new(0)),
            removed_versions: removed_versions.clone(),
        });
        let deadline = tokio::time::Instant::now() + WARM_BACKEND_PROBE_TIMEOUT;
        let err = check_warm_backend_until(Some(&driver), deadline)
            .await
            .expect_err("cleaning up a timed-out write must not admit the tier");

        assert_eq!(removed_versions.lock().await.as_slice(), [PROBE_VERSION]);
        assert_eq!(err.code, ERR_TIER_BACKEND_IN_USE.code);
        assert!(tokio::time::Instant::now() <= deadline + WARM_BACKEND_PROBE_TIMEOUT);
    }

    #[tokio::test]
    async fn new_wasabi_backend_honors_probe_flag() {
        let tier = TierConfig {
            name: "WASABI".to_string(),
            tier_type: TierType::Wasabi,
            wasabi: Some(TierWasabi {
                name: "WASABI".to_string(),
                access_key: "invalid\naccess-key".to_string(),
                secret_key: "secret-key".to_string(),
                bucket: "tier-bucket".to_string(),
                prefix: "archive".to_string(),
                region: "us-east-1".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        };

        let backend = new_warm_backend(&tier, false)
            .await
            .expect("valid Wasabi config should initialize without probing the remote service");

        assert!(backend.validate_remote_version_id("").is_ok());
        assert!(backend.validate_remote_version_id("unexpected-version").is_err());

        let err = match new_warm_backend(&tier, true).await {
            Ok(_) => panic!("probing a Wasabi backend must validate its credentials"),
            Err(err) => err,
        };
        assert_eq!(err.code, ERR_TIER_INVALID_CONFIG.code);
    }

    /// Every S3-compatible provider file pins this same floor today.
    const PROVIDER_MIN_PART_SIZE: i64 = 1024 * 1024 * 128;

    fn s3_compatible_params(endpoint: &str) -> S3CompatibleWarmBackendParams<'_> {
        S3CompatibleWarmBackendParams {
            endpoint,
            access_key: "access",
            secret_key: "secret",
            bucket: "tier-bucket",
            prefix: "archive",
            region: "us-east-1",
            bucket_lookup: BucketLookupType::BucketLookupDNS,
            provider_tag: "aliyun",
            endpoint_policy: TierEndpointPolicy::PublicOnly,
        }
    }

    /// `WarmBackendS3` has no `Debug`, so `Result::expect_err` is unavailable.
    async fn init_error(params: S3CompatibleWarmBackendParams<'_>, must_fail_because: &str) -> std::io::Error {
        match new_s3_compatible_warm_backend(params).await {
            Ok(_) => panic!("{must_fail_because}"),
            Err(err) => err,
        }
    }

    #[tokio::test]
    async fn s3_compatible_backend_rejects_missing_credentials_before_parsing_the_endpoint() {
        let mut params = s3_compatible_params("://not-a-url");
        params.access_key = "";
        let err = init_error(params, "an empty access key must be rejected").await;
        assert_eq!(err.to_string(), "both access and secret keys are required");

        let mut params = s3_compatible_params("://not-a-url");
        params.secret_key = "";
        let err = init_error(params, "an empty secret key must be rejected").await;
        assert_eq!(err.to_string(), "both access and secret keys are required");
    }

    #[tokio::test]
    async fn s3_compatible_backend_rejects_an_empty_bucket_before_parsing_the_endpoint() {
        let mut params = s3_compatible_params("://not-a-url");
        params.bucket = "";

        let err = init_error(params, "an empty bucket must be rejected").await;

        assert_eq!(err.to_string(), "no bucket name was provided");
    }

    #[tokio::test]
    async fn s3_compatible_backend_rejects_an_unparsable_endpoint() {
        let err = init_error(s3_compatible_params("://not-a-url"), "an endpoint that is not a URL must be rejected").await;

        assert_eq!(err.to_string(), url::ParseError::RelativeUrlWithoutBase.to_string());
    }

    #[tokio::test]
    async fn s3_compatible_backend_rejects_an_endpoint_without_a_host() {
        let err = init_error(s3_compatible_params("rustfs://"), "an endpoint without a host must be rejected").await;

        assert_eq!(err.to_string(), "Invalid endpoint URL: missing host");
    }

    /// Cloud providers retain the strict literal guard through the shared
    /// constructor; self-hosted providers inject their own policy.
    #[tokio::test]
    async fn s3_compatible_backend_rejects_a_loopback_endpoint_before_any_network_setup() {
        let err = init_error(s3_compatible_params("https://127.0.0.1:9000"), "a loopback endpoint must be rejected").await;

        assert!(err.to_string().contains("not allowed"), "unexpected error: {err}");
    }

    #[test]
    fn allowlisted_tier_origins_admit_shared_addresses_while_keeping_forbidden_ranges_blocked() {
        use rustfs_utils::egress::find_outbound_dns_policy_rejection;

        let url = url::Url::parse("http://cold.example.internal").expect("tier endpoint URL should parse");
        let literal = url::Url::parse("http://100.64.0.40").expect("shared literal URL should parse");
        let metadata_url = url::Url::parse("http://169.254.169.254").expect("metadata URL should parse");
        let loopback_url = url::Url::parse("http://127.0.0.1:9000").expect("loopback URL should parse");
        let localhost_url = url::Url::parse("http://localhost:9000").expect("localhost URL should parse");
        let allowed = OutboundPolicy::from_allowed_origins("http://cold.example.internal").expect("allowed origin should parse");
        let allowed_literal = OutboundPolicy::from_allowed_origins("http://100.64.0.40").expect("allowed literal should parse");
        let allowed_metadata =
            OutboundPolicy::from_allowed_origins("http://169.254.169.254").expect("metadata origin should parse");
        let allowed_loopback =
            OutboundPolicy::from_allowed_origins("http://127.0.0.1:9000,http://localhost:9000").expect("loopback origins");
        let wrong_port = OutboundPolicy::from_allowed_origins("http://cold.example.internal:81").expect("wrong-port origin");
        let wrong_host = OutboundPolicy::from_allowed_origins("http://other.example.internal").expect("wrong-host origin");
        let shared: std::net::SocketAddr = "100.64.0.40:80".parse().expect("shared socket address should parse");
        let loopback: std::net::SocketAddr = "127.0.0.1:80".parse().expect("loopback socket address should parse");
        let metadata: std::net::SocketAddr = "169.254.169.254:80".parse().expect("metadata socket address should parse");
        let metadata_v6: std::net::SocketAddr = "[fd00:ec2::254]:80"
            .parse()
            .expect("IPv6 metadata socket address should parse");
        let link_local: std::net::SocketAddr = "[fe80::1]:80".parse().expect("link-local socket address should parse");
        let unspecified: std::net::SocketAddr = "0.0.0.0:80".parse().expect("unspecified socket address should parse");
        let default_policy = OutboundPolicy::default();
        let policies = [
            TierEndpointPolicy::PublicOnly,
            TierEndpointPolicy::AllowPrivate,
            TierEndpointPolicy::AllowPrivateAndDebugLoopback { allow_loopback: false },
        ];

        for endpoint_policy in policies {
            let resolver = endpoint_policy
                .build_resolver_with_policy(&allowed, &url, None)
                .expect("allowlisted hostname should construct a resolver");
            assert_eq!(
                resolver
                    .filter_resolved_addresses("cold.example.internal", vec![shared])
                    .expect("allowlisted origin must admit shared answers"),
                vec![shared],
                "{endpoint_policy:?}"
            );
            for forbidden in [metadata, metadata_v6, link_local, unspecified] {
                let err = resolver
                    .filter_resolved_addresses("cold.example.internal", vec![forbidden])
                    .expect_err("forbidden DNS answers must remain blocked");
                assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied, "{endpoint_policy:?}");
                let rejection = find_outbound_dns_policy_rejection(&err).expect("typed DNS rejection");
                assert!(
                    !rejection.allow_origin_can_recover(),
                    "forbidden address must not claim an origin can recover: {endpoint_policy:?}"
                );
            }
            for policy in [&default_policy, &wrong_port, &wrong_host] {
                let resolver = endpoint_policy
                    .build_resolver_with_policy(policy, &url, None)
                    .expect("hostname URL shape should remain valid");
                let err = resolver
                    .filter_resolved_addresses("cold.example.internal", vec![shared])
                    .expect_err("shared answers require an exact allowlisted origin");
                assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied, "{endpoint_policy:?}");
                let rejection = find_outbound_dns_policy_rejection(&err).expect("typed DNS rejection");
                assert!(
                    rejection.allow_origin_can_recover(),
                    "adding the exact origin can admit shared answers: {endpoint_policy:?}"
                );
            }
            assert!(
                endpoint_policy
                    .build_resolver_with_policy(&allowed_literal, &literal, None)
                    .is_ok(),
                "allowlisted shared literal must be admitted: {endpoint_policy:?}"
            );
            let metadata_err = endpoint_policy
                .build_resolver_with_policy(&allowed_metadata, &metadata_url, None)
                .expect_err("metadata literals must remain forbidden even when allowlisted");
            assert!(
                !metadata_err.allow_origin_can_recover(),
                "metadata literal must not claim an origin can recover: {endpoint_policy:?}"
            );
        }

        // Self-hosted tiers keep their own loopback rules independently of the origin allowlist.
        for endpoint_policy in [
            TierEndpointPolicy::AllowPrivate,
            TierEndpointPolicy::AllowPrivateAndDebugLoopback { allow_loopback: false },
        ] {
            let resolver = endpoint_policy
                .build_resolver_with_policy(&allowed_loopback, &url, None)
                .expect("allowlisted hostname should construct a resolver");
            let err = resolver
                .filter_resolved_addresses("cold.example.internal", vec![loopback])
                .expect_err("the allowlist must not override the tier loopback rule");
            assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied, "{endpoint_policy:?}");
            let rejection = find_outbound_dns_policy_rejection(&err).expect("typed DNS rejection");
            assert!(
                !rejection.allow_origin_can_recover(),
                "tier loopback rejection must not claim an origin can recover: {endpoint_policy:?}"
            );
            for blocked_url in [&loopback_url, &localhost_url] {
                let err = endpoint_policy
                    .build_resolver_with_policy(&allowed_loopback, blocked_url, None)
                    .expect_err("allowlisted loopback literals stay blocked for self-hosted tiers");
                assert!(
                    !err.allow_origin_can_recover(),
                    "tier loopback URL error must not claim an origin can recover: {endpoint_policy:?}"
                );
            }
        }

        // The RustFS debug loopback opt-in still works, without weakening forbidden ranges.
        let debug_loopback = TierEndpointPolicy::AllowPrivateAndDebugLoopback { allow_loopback: true };
        let resolver = debug_loopback
            .build_resolver_with_policy(&default_policy, &url, None)
            .expect("hostname URL shape should remain valid");
        assert_eq!(
            resolver
                .filter_resolved_addresses("cold.example.internal", vec![loopback])
                .expect("debug loopback opt-in must admit loopback answers"),
            vec![loopback]
        );
        assert!(
            resolver
                .filter_resolved_addresses("cold.example.internal", vec![metadata])
                .is_err(),
            "debug loopback opt-in must not admit metadata"
        );
        assert!(
            debug_loopback
                .build_resolver_with_policy(&allowed_loopback, &loopback_url, None)
                .is_ok(),
            "debug loopback opt-in must admit loopback literals"
        );
    }

    #[tokio::test]
    async fn s3_compatible_backend_carries_provider_options_to_the_transition_client() {
        let backend = new_s3_compatible_warm_backend(s3_compatible_params("http://tier.example.com:9000"))
            .await
            .expect("a well-formed S3-compatible tier config should initialize offline");

        assert_eq!(backend.bucket, "tier-bucket");
        assert_eq!(backend.prefix, "archive");
        assert_eq!(backend.storage_class, "");
        assert!(!backend.client.secure);
        assert_eq!(backend.client.endpoint_url.scheme(), "http");
        assert_eq!(backend.client.endpoint_url.host_str(), Some("tier.example.com"));
        assert_eq!(backend.client.endpoint_url.port(), Some(9000));
        assert_eq!(backend.client.region, "us-east-1");
        assert_eq!(backend.client.lookup, BucketLookupType::BucketLookupDNS);
        // The provider constructors all request `trailing_headers: true`, but
        // `TransitionClient` gates the feature on an explicitly overridden SigV4
        // signer, which none of them set. Pin the resulting `false` so migrating
        // a provider onto this constructor cannot silently flip wire behavior.
        assert!(!backend.client.trailing_header_support);
        assert_eq!(backend.client.tier_type, "aliyun");
    }

    #[tokio::test]
    async fn s3_compatible_backend_derives_tls_and_the_default_port_from_the_scheme() {
        let secure = new_s3_compatible_warm_backend(s3_compatible_params("https://tier.example.com"))
            .await
            .expect("an https endpoint should initialize offline");
        assert!(secure.client.secure);
        assert_eq!(secure.client.endpoint_url.scheme(), "https");
        assert_eq!(secure.client.endpoint_url.port_or_known_default(), Some(443));

        let insecure = new_s3_compatible_warm_backend(s3_compatible_params("http://tier.example.com"))
            .await
            .expect("an http endpoint should initialize offline");
        assert!(!insecure.client.secure);
        assert_eq!(insecure.client.endpoint_url.scheme(), "http");
        assert_eq!(insecure.client.endpoint_url.port_or_known_default(), Some(80));
    }

    #[test]
    fn endpoint_authority_preserves_ipv6_brackets_and_explicit_port() {
        let url = url::Url::parse("https://[2001:db8::1]:9443").expect("the IPv6 endpoint should parse");
        assert_eq!(
            endpoint_authority(&url).expect("the endpoint should have an authority"),
            "[2001:db8::1]:9443"
        );
    }

    #[test]
    fn tier_bucket_is_a_name_not_a_url_component() {
        assert!(validate_tier_bucket("archive.EU_1").is_ok());
        for bucket in ["a:b", "a/b", "a?b", "a#b", "a@b", "a%2Fb", "a\\b", "a..b"] {
            assert!(validate_tier_bucket(bucket).is_err());
        }
    }

    #[test]
    fn endpoint_authority_requires_http_transport() {
        let url = url::Url::parse("ftp://archive.example").expect("valid URL");
        assert!(endpoint_authority(&url).is_err());
    }

    #[tokio::test]
    async fn s3_compatible_backend_strips_only_a_trailing_prefix_separator() {
        let mut params = s3_compatible_params("http://tier.example.com:9000");
        params.prefix = "archive/";
        let trimmed = new_s3_compatible_warm_backend(params)
            .await
            .expect("a prefix with a trailing separator should initialize offline");
        assert_eq!(trimmed.prefix, "archive");

        let mut params = s3_compatible_params("http://tier.example.com:9000");
        params.prefix = "archive/nested";
        let untouched = new_s3_compatible_warm_backend(params)
            .await
            .expect("a nested prefix should initialize offline");
        assert_eq!(untouched.prefix, "archive/nested");

        let mut params = s3_compatible_params("http://tier.example.com:9000");
        params.prefix = "";
        let empty = new_s3_compatible_warm_backend(params)
            .await
            .expect("an empty prefix should initialize offline");
        assert_eq!(empty.prefix, "");
    }

    #[tokio::test]
    async fn s3_compatible_backend_honors_the_auto_bucket_lookup_family() {
        let mut params = s3_compatible_params("http://tier.example.com:9000");
        params.bucket_lookup = BucketLookupType::BucketLookupAuto;
        params.provider_tag = "minio";

        let backend = new_s3_compatible_warm_backend(params)
            .await
            .expect("the auto-lookup provider family should initialize offline");

        assert_eq!(backend.client.lookup, BucketLookupType::BucketLookupAuto);
        assert_eq!(backend.client.tier_type, "minio");
    }

    #[test]
    fn optimal_part_size_charges_an_unknown_length_the_multipart_ceiling() {
        let unknown = optimal_part_size(-1, PROVIDER_MIN_PART_SIZE).expect("an unknown length must be accepted");
        let ceiling =
            optimal_part_size(MAX_MULTIPART_PUT_OBJECT_SIZE, PROVIDER_MIN_PART_SIZE).expect("the exact ceiling must be accepted");

        assert_eq!(unknown, ceiling);
        assert_eq!(unknown, 5 * PROVIDER_MIN_PART_SIZE);
        assert!(unknown * MAX_PARTS_COUNT >= MAX_MULTIPART_PUT_OBJECT_SIZE);
    }

    #[test]
    fn optimal_part_size_rejects_an_object_above_the_multipart_ceiling() {
        let err = optimal_part_size(MAX_MULTIPART_PUT_OBJECT_SIZE + 1, PROVIDER_MIN_PART_SIZE)
            .expect_err("an object past the multipart ceiling must fail closed");

        assert_eq!(err.to_string(), "entity too large");
    }

    #[test]
    fn optimal_part_size_never_returns_less_than_one_part() {
        assert_eq!(
            optimal_part_size(0, PROVIDER_MIN_PART_SIZE).expect("a zero-length object must be accepted"),
            PROVIDER_MIN_PART_SIZE
        );
        assert_eq!(
            optimal_part_size(1024, PROVIDER_MIN_PART_SIZE).expect("a tiny object must be accepted"),
            PROVIDER_MIN_PART_SIZE
        );
        assert_eq!(
            optimal_part_size(PROVIDER_MIN_PART_SIZE, PROVIDER_MIN_PART_SIZE)
                .expect("an object of exactly one part must be accepted"),
            PROVIDER_MIN_PART_SIZE
        );
    }

    #[test]
    fn build_transition_put_options_preserves_content_headers() {
        let mut metadata = HashMap::new();
        metadata.insert("content-type".to_string(), "text/plain".to_string());
        metadata.insert("content-encoding".to_string(), "gzip".to_string());
        metadata.insert("cache-control".to_string(), "max-age=60".to_string());

        let opts = build_transition_put_options("COLD".to_string(), metadata);

        assert_eq!(opts.content_type, "text/plain");
        assert_eq!(opts.content_encoding, "gzip");
        assert_eq!(opts.cache_control, "max-age=60");
        assert_eq!(opts.internal.replication_status.as_str(), "");
        assert_eq!(opts.legalhold.as_str(), "");
    }

    #[test]
    fn build_transition_put_options_preserves_object_lock_headers_when_present() {
        let mut metadata = HashMap::new();
        metadata.insert(
            metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE.to_string(),
            "2026-03-23T00:00:00Z".to_string(),
        );
        metadata.insert(
            metadata_keys::OBJECT_LOCK_LEGAL_HOLD.to_string(),
            ObjectLockLegalHoldStatus::ON.to_string(),
        );
        metadata.insert(metadata_keys::OBJECT_LOCK_MODE.to_string(), ObjectLockMode::GOVERNANCE.to_string());

        let opts = build_transition_put_options("COLD".to_string(), metadata);

        assert_eq!(opts.mode, ObjectLockMode::GOVERNANCE);
        assert_eq!(opts.legalhold, ObjectLockLegalHoldStatus::ON);
        assert_ne!(opts.retain_until_date, OffsetDateTime::UNIX_EPOCH);
    }

    #[test]
    fn build_transition_put_options_sends_no_object_lock_or_replication_headers_by_default() {
        let opts = build_transition_put_options("COLD".to_string(), HashMap::new());
        assert_eq!(opts.mode.as_str(), "");
        assert_eq!(opts.legalhold.as_str(), "");
        assert_eq!(opts.internal.replication_status.as_str(), "");
        let header = opts.header();
        for name in [
            "x-amz-object-lock-mode",
            "x-amz-object-lock-legal-hold",
            "x-amz-replication-status",
        ] {
            assert!(header.get(name).is_none(), "{name} must not be sent: {header:?}");
        }
    }

    #[test]
    fn build_transition_put_options_filters_promoted_headers_from_user_metadata() {
        let mut metadata = HashMap::new();
        metadata.insert("name".to_string(), "object".to_string());
        metadata.insert(CONTENT_TYPE.to_string(), "text/plain".to_string());
        metadata.insert(
            metadata_keys::OBJECT_LOCK_LEGAL_HOLD.to_string(),
            ObjectLockLegalHoldStatus::ON.to_string(),
        );
        metadata.insert("x-amz-replication-status".to_string(), "PENDING".to_string());

        let opts = build_transition_put_options("COLD".to_string(), metadata);

        assert_eq!(opts.user_metadata.get("name"), Some(&"object".to_string()));
        assert!(!opts.user_metadata.contains_key(CONTENT_TYPE));
        assert!(!opts.user_metadata.contains_key(metadata_keys::OBJECT_LOCK_LEGAL_HOLD));
        assert!(!opts.user_metadata.contains_key("x-amz-replication-status"));
    }

    /// Object metadata read back from xl.meta carries the replication status
    /// under its persisted mixed-case key; it must not be forwarded to the
    /// tier as user metadata either.
    #[test]
    fn build_transition_put_options_filters_persisted_replication_status_key() {
        let metadata = HashMap::from([
            ("name".to_string(), "object".to_string()),
            (metadata_keys::REPLICATION_STATUS.to_string(), "COMPLETED".to_string()),
            (metadata_keys::STORAGE_CLASS.to_string(), "STANDARD".to_string()),
        ]);

        let opts = build_transition_put_options("COLD".to_string(), metadata);

        assert_eq!(opts.user_metadata.len(), 1, "{:?}", opts.user_metadata);
        assert_eq!(opts.user_metadata.get("name"), Some(&"object".to_string()));
    }

    #[test]
    fn build_transition_put_options_persists_both_candidate_identity_keys_as_s3_metadata() {
        let mut metadata = HashMap::new();
        rustfs_utils::http::metadata_compat::insert_str(
            &mut metadata,
            rustfs_utils::http::metadata_compat::SUFFIX_TRANSITION_TRANSACTION_ID,
            "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa".to_string(),
        );
        rustfs_utils::http::metadata_compat::insert_str(
            &mut metadata,
            rustfs_utils::http::metadata_compat::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
            "5a".repeat(32),
        );

        let opts = build_transition_put_options("COLD".to_string(), metadata);

        for suffix in [
            rustfs_utils::http::metadata_compat::SUFFIX_TRANSITION_TRANSACTION_ID,
            rustfs_utils::http::metadata_compat::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
        ] {
            assert!(opts.user_metadata.contains_key(&format!(
                "x-amz-meta-{}",
                rustfs_utils::http::metadata_compat::internal_key_rustfs(suffix)
            )));
            assert!(opts.user_metadata.contains_key(&format!(
                "x-amz-meta-{}{suffix}",
                rustfs_utils::http::metadata_compat::MINIO_INTERNAL_PREFIX
            )));
        }
    }

    #[test]
    fn build_transition_put_options_drops_reserved_internal_headers() {
        let transaction_suffix = rustfs_utils::http::metadata_compat::SUFFIX_TRANSITION_TRANSACTION_ID;
        let mut metadata = HashMap::new();
        for suffix in [
            rustfs_utils::http::SUFFIX_INLINE_DATA,
            rustfs_utils::http::SUFFIX_ACTUAL_SIZE,
            rustfs_utils::http::SUFFIX_PART_CHECKSUMS,
            transaction_suffix,
        ] {
            rustfs_utils::http::metadata_compat::insert_str(&mut metadata, suffix, "x".to_string());
        }
        metadata.insert("X-Minio-Internal-Compression".to_string(), "klauspost/compress/s2".to_string());
        metadata.insert("x-amz-meta-foo".to_string(), "bar".to_string());
        metadata.insert("name".to_string(), "object".to_string());

        let opts = build_transition_put_options("COLD".to_string(), metadata);

        let leaked: Vec<_> = opts
            .user_metadata
            .keys()
            .filter(|key| rustfs_utils::http::is_internal_key(key))
            .collect();
        assert!(leaked.is_empty(), "reserved internal keys must not reach the remote: {leaked:?}");
        assert_eq!(opts.user_metadata.get("x-amz-meta-foo").map(String::as_str), Some("bar"));
        assert_eq!(opts.user_metadata.get("name").map(String::as_str), Some("object"));
        assert!(opts.user_metadata.contains_key(&format!(
            "x-amz-meta-{}",
            rustfs_utils::http::metadata_compat::internal_key_rustfs(transaction_suffix)
        )));
    }

    #[test]
    fn build_transition_put_options_requests_no_checksum_and_content_md5() {
        // Regression for rustfs/rustfs#4811: transition uploads must leave the
        // additional-checksum modes unset and rely on Content-MD5. If `checksum`
        // were (incorrectly) reported as set, the >128 MiB multipart put path
        // would call `ChecksumNone.hasher()` and fail with "unsupported checksum
        // type". Objects <=128 MiB take the single-part path and only worked by
        // silently dropping the checksum, so pin both invariants here.
        let opts = build_transition_put_options("COLD".to_string(), HashMap::new());

        assert!(!opts.checksum.is_set(), "transition put must not request an additional checksum");
        assert!(!opts.auto_checksum.is_set(), "transition put must not preset auto_checksum");
        assert!(opts.send_content_md5, "transition put must send Content-MD5");
    }
}
