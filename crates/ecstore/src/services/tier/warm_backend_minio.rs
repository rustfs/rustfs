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
    tier_config::TierMinIO,
    warm_backend::{
        S3CompatibleTier, S3CompatibleWarmBackendParams, TierEndpointPolicy, TransitionCandidateProbe,
        new_s3_compatible_warm_backend,
    },
    warm_backend_s3::WarmBackendS3,
};
use rustfs_s3_client::transition_api::BucketLookupType;

pub struct WarmBackendMinIO(WarmBackendS3);

impl WarmBackendMinIO {
    pub async fn new(conf: &TierMinIO, tier: &str) -> Result<Self, std::io::Error> {
        Ok(Self(
            new_s3_compatible_warm_backend(S3CompatibleWarmBackendParams {
                endpoint: &conf.endpoint,
                access_key: &conf.access_key,
                secret_key: &conf.secret_key,
                bucket: &conf.bucket,
                prefix: &conf.prefix,
                region: &conf.region,
                // MinIO tier endpoints are commonly path-style, so bucket addressing stays on
                // `BucketLookupAuto`; pinning DNS here would break those deployments.
                bucket_lookup: BucketLookupType::BucketLookupAuto,
                provider_tag: "minio",
                endpoint_policy: TierEndpointPolicy::AllowPrivate,
            })
            .await?,
        ))
    }
}

impl S3CompatibleTier for WarmBackendMinIO {
    fn s3(&self) -> &WarmBackendS3 {
        &self.0
    }
}

#[async_trait::async_trait]
impl crate::services::tier::warm_backend::TransitionCandidateReconciler for WarmBackendMinIO {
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
mod tests {
    use super::*;
    use crate::services::tier::tier_config::TierMinIO;

    /// Pin the provider's policy wiring independently of the shared constructor.
    #[tokio::test]
    async fn new_rejects_loopback_endpoint_before_network_setup() {
        let conf = TierMinIO {
            endpoint: "https://127.0.0.1:9000".to_string(),
            bucket: "tier-bucket".to_string(),
            access_key: "access".to_string(),
            secret_key: "secret".to_string(),
            region: "us-east-1".to_string(),
            ..Default::default()
        };

        match WarmBackendMinIO::new(&conf, "tier").await {
            Ok(_) => panic!("loopback endpoint should be rejected"),
            Err(err) => assert!(err.to_string().contains("not allowed")),
        }
    }

    #[tokio::test]
    async fn issue_8717_private_endpoint_constructs_without_network_setup() {
        for endpoint in ["http://192.168.10.200:9000", "https://[fd12:3456::1]:9443"] {
            let conf = TierMinIO {
                endpoint: endpoint.to_string(),
                bucket: "tier-bucket".to_string(),
                access_key: "access".to_string(),
                secret_key: "secret".to_string(),
                region: "us-east-1".to_string(),
                ..Default::default()
            };
            let backend = WarmBackendMinIO::new(&conf, "tier")
                .await
                .expect("private MinIO tier should initialize offline");
            assert_eq!(backend.0.client.endpoint_url.as_str().trim_end_matches('/'), endpoint);
            assert_eq!(backend.0.bucket, "tier-bucket");
        }
    }
}
