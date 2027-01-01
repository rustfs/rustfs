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

use crate::services::tier::{
    tier_config::TierRustFS,
    warm_backend::{
        ProbeDeleteGuard, S3CompatibleWarmBackendParams, TierEndpointPolicy, TransitionCandidateProbe, ValidationProbe,
        WARM_BACKEND_PROBE_RECONCILE_INTERVAL, WarmBackend, WarmBackendGetOpts, impl_s3_compatible_warm_backend,
        new_s3_compatible_warm_backend, put_s3_compatible_with_meta, retryable_probe_delete_error,
    },
    warm_backend_s3::{RemoteBucketVersioning, WarmBackendS3},
};
use bytes::Bytes;
use rustfs_s3_client::api_list::ListObjectsOptions;
use rustfs_s3_client::transition_api::{BucketLookupType, ReaderImpl};
#[cfg(test)]
use rustfs_utils::egress::{OutboundPolicy, OutboundPolicyError};
use std::collections::HashMap;
use tokio::io::AsyncReadExt;

// Debug-only opt-in for single-host test/dev setups; release builds always reject loopback.
const ALLOW_LOOPBACK_TIER_ENDPOINT_ENV: &str = "RUSTFS_TIER_RUSTFS_ALLOW_LOOPBACK_ENDPOINT";

fn allow_loopback_rustfs_tier_endpoint() -> bool {
    cfg!(debug_assertions)
        && std::env::var(ALLOW_LOOPBACK_TIER_ENDPOINT_ENV)
            .map(|value| value == "1" || value.eq_ignore_ascii_case("true"))
            .unwrap_or(false)
}

#[cfg(test)]
fn validate_rustfs_tier_endpoint_inner(url: &url::Url, allow_loopback: bool) -> Result<(), OutboundPolicyError> {
    OutboundPolicy::default().validate_storage_url(url, true, allow_loopback)
}

pub struct WarmBackendRustFS(WarmBackendS3);

impl WarmBackendRustFS {
    pub async fn new(conf: &TierRustFS, tier: &str) -> Result<Self, std::io::Error> {
        // Check credentials and bucket before parsing the endpoint to preserve error order.
        // Parsing here keeps the RustFS tier's error message and its url::ParseError source.
        if conf.access_key.is_empty() || conf.secret_key.is_empty() {
            return Err(std::io::Error::other("both access and secret keys are required"));
        }

        if conf.bucket.is_empty() {
            return Err(std::io::Error::other("no bucket name was provided"));
        }

        let u = match url::Url::parse(&conf.endpoint) {
            Ok(u) => u,
            Err(e) => return Err(std::io::Error::other(e)),
        };

        if u.host_str().is_none() {
            return Err(std::io::Error::other("endpoint URL must include a host"));
        }

        Ok(Self(
            new_s3_compatible_warm_backend(S3CompatibleWarmBackendParams {
                endpoint: &conf.endpoint,
                access_key: &conf.access_key,
                secret_key: &conf.secret_key,
                bucket: &conf.bucket,
                prefix: &conf.prefix,
                region: &conf.region,
                // RustFS tier endpoints are path-style, so bucket addressing stays on
                // `BucketLookupAuto`; pinning DNS here would break those endpoints.
                bucket_lookup: BucketLookupType::BucketLookupAuto,
                provider_tag: "rustfs",
                // Private storage endpoints are allowed; loopback remains a debug-only,
                // env-gated exception for this provider's own e2e tier tests.
                endpoint_policy: TierEndpointPolicy::AllowPrivateAndDebugLoopback {
                    allow_loopback: allow_loopback_rustfs_tier_endpoint(),
                },
            })
            .await?,
        ))
    }

    // A copied probe can retain the nonce while acquiring a different version.
    // Only a lost PUT response needs this additional proof. A second entry or
    // incomplete history is enough to stop, so there is no unbounded scan.
    async fn require_unique_probe_version(&self, object: &str, version: &str) -> std::io::Result<()> {
        let key = self.0.get_dest(object);
        let mut opts = ListObjectsOptions::default();
        opts.set("prefix", &key);
        opts.set("max-keys", "2");
        let page = self
            .0
            .client
            .list_object_versions_query(&self.0.bucket, &opts, "", "", "")
            .await?;
        let mut versions = page.versions.iter().filter(|item| item.key == key);
        let unique =
            matches!(versions.next(), Some(item) if item.is_latest && item.version_id == version) && versions.next().is_none();
        if page.is_truncated || page.delete_markers.iter().any(|marker| marker.key == key) || !unique {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
        Ok(())
    }

    async fn discovered_probe_etag(&self, object: &str, version: &str, nonce: uuid::Uuid) -> std::io::Result<Option<String>> {
        // The object name alone cannot prove that we still own the current value.
        let (headers, reader) = self
            .0
            .get_with_headers(
                object,
                version,
                WarmBackendGetOpts {
                    start_offset: 0,
                    length: 17,
                },
            )
            .await?;
        let mut body = Vec::new();
        reader.take(17).read_to_end(&mut body).await?;
        if body.as_slice() != nonce.as_bytes() || self.0.client.raw_version_id(&headers)?.unwrap_or_default() != version {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
        if !version.is_empty() {
            self.require_unique_probe_version(object, version).await?;
        }
        if matches!(version, "" | "null") {
            let etag = headers
                .get(http::header::ETAG)
                .and_then(|v| v.to_str().ok())
                .ok_or(std::io::ErrorKind::InvalidData)?;
            Ok(Some(rustfs_utils::path::trim_etag(etag)))
        } else {
            Ok(None)
        }
    }
}

impl_s3_compatible_warm_backend!(WarmBackendRustFS, {
    fn has_guarded_validation_probe(&self) -> bool {
        true
    }

    async fn recover_probe_target(&self, object: &str) -> std::io::Result<TransitionCandidateProbe> {
        // A suspended bucket may omit the PUT version header. A bare DELETE
        // there creates a marker even when the ETag matches.
        match self.probe_transition_candidate(object).await {
            Ok(candidate) => Ok(candidate),
            Err(err) => match self.0.remote_bucket_versioning().await? {
                RemoteBucketVersioning::Disabled => Ok(TransitionCandidateProbe::UnversionedPresent),
                RemoteBucketVersioning::Suspended => Ok(TransitionCandidateProbe::VersionedPresent("null".to_owned())),
                RemoteBucketVersioning::Enabled => Err(err),
            },
        }
    }

    async fn put_validation_probe(&self, object: &str, nonce: uuid::Uuid) -> std::io::Result<ValidationProbe> {
        // Make the ETag specific to this write, including on unversioned destinations.
        let payload = Bytes::copy_from_slice(nonce.as_bytes());
        let response =
            put_s3_compatible_with_meta(&self.0, object, ReaderImpl::Body(payload.clone()), 16, HashMap::new()).await?;
        let guard = match response.version_id.as_str() {
            // A suspended bucket can replace its null version without changing the ID.
            "" | "null" if response.etag.is_empty() => return Err(std::io::ErrorKind::InvalidData.into()),
            "" | "null" => ProbeDeleteGuard::IfMatch(response.etag),
            _ => ProbeDeleteGuard::ExactVersion,
        };
        Ok(ValidationProbe {
            version_id: response.version_id,
            payload,
            guard,
        })
    }

    async fn remove_discovered_probe(&self, object: &str, version: &str, nonce: uuid::Uuid) -> std::io::Result<()> {
        let etag = self.discovered_probe_etag(object, version, nonce).await?;
        match self.remove_guarded_probe(object, version, etag.as_deref()).await {
            Err(err) if retryable_probe_delete_error(&err) => {
                // A lost DELETE response cannot authorize a second discovery by key.
                // Re-prove ownership of the same version and retain the first ETag.
                tokio::time::sleep(WARM_BACKEND_PROBE_RECONCILE_INTERVAL).await;
                if self.discovered_probe_etag(object, version, nonce).await? != etag {
                    return Err(std::io::ErrorKind::InvalidData.into());
                }
                self.remove_guarded_probe(object, version, etag.as_deref()).await
            }
            result => result,
        }
    }

    async fn remove_guarded_probe(&self, object: &str, version: &str, etag: Option<&str>) -> std::io::Result<()> {
        let removed = match etag {
            Some(etag) => {
                self.0
                    .client
                    .remove_object_if_match(&self.0.bucket, &self.0.get_dest(object), version, etag)
                    .await?
            }
            None if matches!(version, "" | "null") => return Err(std::io::ErrorKind::InvalidInput.into()),
            None => self.0.remove_with_result(object, version).await?,
        };
        if removed.delete_marker {
            return Err(std::io::Error::other("probe cleanup returned a delete marker"));
        }
        Ok(())
    }
});

#[async_trait::async_trait]
impl crate::services::tier::warm_backend::TransitionCandidateReconciler for WarmBackendRustFS {
    async fn probe_legacy_transition_state(
        &self,
        object: &str,
        remote_version: Option<&str>,
    ) -> Result<super::warm_backend::LegacyTransitionStateProbe, std::io::Error> {
        crate::services::tier::warm_backend::TransitionCandidateReconciler::probe_legacy_transition_state(
            &self.0,
            object,
            remote_version,
        )
        .await
    }

    async fn probe_transition_candidate_for(
        &self,
        object: &str,
        identity: crate::services::tier::warm_backend::TransitionCandidateIdentity,
    ) -> Result<TransitionCandidateProbe, std::io::Error> {
        crate::services::tier::warm_backend::TransitionCandidateReconciler::probe_transition_candidate_for(
            &self.0, object, identity,
        )
        .await
    }
}

#[cfg(test)]
pub(super) mod tests {
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;

    use super::*;

    pub(in crate::services::tier) async fn scripted_rustfs_probe(
        responses: Vec<String>,
    ) -> (super::super::warm_backend::WarmBackendImpl, tokio::task::JoinHandle<Vec<String>>) {
        use crate::services::tier::{tier::shared_backend_proxy, warm_backend_s3::tests::scripted_probe_fixture_for_tier};
        let (inner, requests) = scripted_probe_fixture_for_tier(responses, "rustfs")
            .await
            .expect("bind RustFS probe fixture");
        (shared_backend_proxy(std::sync::Arc::new(WarmBackendRustFS(inner))), requests)
    }

    fn rustfs_tier(endpoint: &str) -> TierRustFS {
        TierRustFS {
            endpoint: endpoint.to_string(),
            access_key: "access".to_string(),
            secret_key: "secret".to_string(),
            bucket: "bucket".to_string(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn shared_rustfs_probe_requires_the_nonce_and_a_conditional_delete_for_mutable_values() {
        use crate::services::tier::{tier::shared_backend_proxy, warm_backend_s3::tests::scripted_probe_fixture_for_tier};
        let nonce = uuid::Uuid::from_bytes(*b"unique-probe-123");
        for version in ["", "null"] {
            let header = if version.is_empty() {
                ""
            } else {
                "x-amz-version-id: null\r\n"
            };
            let reply = |body: &str| {
                format!(
                    "HTTP/1.1 206 Partial Content\r\n{header}ETag: \"id-1\"\r\nContent-Length: 16\r\nConnection: close\r\n\r\n{body}"
                )
            };
            let mut responses = vec![reply("replaced-content"), reply("unique-probe-123")];
            if version == "null" {
                responses.push(version_listing("null", ""));
            }
            responses.push("HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n".to_owned());
            let (inner, requests) = scripted_probe_fixture_for_tier(responses, "rustfs")
                .await
                .expect("bind validation fixture");
            let backend = shared_backend_proxy(std::sync::Arc::new(WarmBackendRustFS(inner)));
            let err = backend
                .remove_discovered_probe("probe", version, nonce)
                .await
                .expect_err("replacement must survive");
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
            backend
                .remove_discovered_probe("probe", version, nonce)
                .await
                .expect("verified nonce and ETag");
            let requests = requests.await.expect("capture requests");
            assert!(requests[0].starts_with("GET "));
            assert!(requests[1].starts_with("GET "));
            let delete = requests.last().expect("final conditional DELETE");
            assert!(delete.starts_with("DELETE "));
            assert_eq!(delete.contains("?versionId=null"), version == "null");
            assert!(delete.to_ascii_lowercase().contains("if-match: \"id-1\""));
        }
    }

    fn xml_reply(body: &str) -> String {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    pub(in crate::services::tier) fn version_listing(version: &str, extra: &str) -> String {
        xml_reply(&format!(
            "<ListVersionsResult><Version><Key>probe</Key><VersionId>{version}</VersionId><IsLatest>true</IsLatest></Version>{extra}</ListVersionsResult>"
        ))
    }

    const DENIED: &str = "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

    #[tokio::test]
    async fn lost_probe_put_requires_a_unique_version_even_when_the_nonce_matches() {
        use crate::services::tier::warm_backend_s3::tests::scripted_probe_fixture_for_tier;
        let nonce = uuid::Uuid::from_bytes(*b"unique-probe-123");
        let read = "HTTP/1.1 206 Partial Content\r\nx-amz-version-id: v2\r\nContent-Length: 16\r\nConnection: close\r\n\r\nunique-probe-123";
        for (listing, unique) in [
            (
                version_listing("v2", "<Version><Key>probe</Key><VersionId>v1</VersionId></Version>"),
                false,
            ),
            (
                version_listing("v2", "<DeleteMarker><Key>probe</Key><VersionId>v1</VersionId></DeleteMarker>"),
                false,
            ),
            (
                version_listing("v2", "<IsTruncated>true</IsTruncated><NextKeyMarker>probe</NextKeyMarker>"),
                false,
            ),
            (version_listing("v1", ""), false),
            (DENIED.to_owned(), false),
            (version_listing("v2", ""), true),
        ] {
            // Keep a live listener for negative cases so an unexpected DELETE
            // cannot be mistaken for a correct rejection due to connection loss.
            let last = if unique {
                "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n"
            } else {
                read
            };
            let responses = vec![read.to_owned(), listing, last.to_owned()];
            let (inner, requests) = scripted_probe_fixture_for_tier(responses, "rustfs")
                .await
                .expect("bind version fixture");
            let backend = WarmBackendRustFS(inner);
            let result = backend.remove_discovered_probe("probe", "v2", nonce).await;
            assert_eq!(result.is_ok(), unique, "unexpected removal result {result:?}");
            if !unique {
                backend
                    .probe_transition_candidate("probe")
                    .await
                    .expect("final read after rejection");
            }
            let requests = requests.await.expect("capture probe requests");
            assert!(requests[1].starts_with("GET ") && requests[1].contains("versions=") && requests[1].contains("prefix=probe"));
            if unique {
                assert!(requests[2].starts_with("DELETE /bucket/probe?versionId=v2 "));
            } else {
                assert!(requests[2].starts_with("GET /bucket/probe "));
            }
        }
    }

    #[tokio::test]
    async fn failed_probe_read_only_recovers_a_known_mutable_slot() {
        use crate::services::tier::warm_backend_s3::tests::scripted_probe_fixture_for_tier;
        for (status, expected) in [
            ("", Some(TransitionCandidateProbe::UnversionedPresent)),
            (
                "<Status>Suspended</Status>",
                Some(TransitionCandidateProbe::VersionedPresent("null".to_owned())),
            ),
            ("<Status>Enabled</Status>", None),
        ] {
            let versioning = xml_reply(&format!("<VersioningConfiguration>{status}</VersioningConfiguration>"));
            let (inner, requests) = scripted_probe_fixture_for_tier(vec![DENIED.to_owned(), versioning], "rustfs")
                .await
                .expect("bind versioning fixture");
            let backend = WarmBackendRustFS(inner);
            assert_eq!(backend.recover_probe_target("probe").await.ok(), expected);
            let requests = requests.await.expect("capture recovery requests");
            assert!(requests[0].starts_with("GET /bucket/probe "));
            assert!(requests[1].contains("versioning"));
        }
    }

    #[tokio::test]
    async fn new_returns_error_when_endpoint_has_no_host() {
        let conf = rustfs_tier("rustfs://");

        let outcome = AssertUnwindSafe(WarmBackendRustFS::new(&conf, "tier")).catch_unwind().await;

        let result = outcome.expect("initialization should return an error instead of panicking");
        let err = match result {
            Ok(_) => panic!("endpoint without host must be rejected"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("host"), "expected host validation error, got: {err}");
    }

    #[tokio::test]
    async fn new_rejects_loopback_endpoint_before_network_setup() {
        let conf = rustfs_tier("https://127.0.0.1:9000");

        match WarmBackendRustFS::new(&conf, "tier").await {
            Ok(_) => panic!("loopback endpoint should be rejected"),
            Err(err) => assert!(err.to_string().contains("not allowed")),
        }
    }

    #[test]
    fn loopback_opt_in_preserves_private_storage_and_metadata_boundaries() {
        let loopback = url::Url::parse("https://127.0.0.1:9000").expect("loopback URL should parse");
        let private = url::Url::parse("https://10.0.0.1:9000").expect("private URL should parse");
        for allow_loopback in [false, true] {
            assert_eq!(validate_rustfs_tier_endpoint_inner(&loopback, allow_loopback).is_ok(), allow_loopback);
            assert!(validate_rustfs_tier_endpoint_inner(&private, allow_loopback).is_ok());
            for endpoint in ["http://169.254.169.254", "http://[fd00:ec2::254]", "http://[fe80::1]"] {
                let url = url::Url::parse(endpoint).expect("restricted URL should parse");
                assert!(validate_rustfs_tier_endpoint_inner(&url, allow_loopback).is_err(), "{endpoint}");
            }
        }
    }

    #[tokio::test]
    async fn issue_8717_private_endpoint_constructs_without_network_setup() {
        for endpoint in ["http://192.168.10.200:9000", "https://[fd12:3456::1]:9443"] {
            let backend = WarmBackendRustFS::new(&rustfs_tier(endpoint), "tier")
                .await
                .expect("private RustFS tier should initialize offline");
            assert_eq!(backend.0.client.endpoint_url.as_str().trim_end_matches('/'), endpoint);
            assert_eq!(backend.0.bucket, "bucket");
        }
    }
}
