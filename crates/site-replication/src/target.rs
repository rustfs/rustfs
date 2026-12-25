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

//! Engine-independent bucket-target and ARN types mirrored across the
//! `SiteReplicationHost` boundary.

use jiff::Timestamp;
use std::fmt::{self, Display};
use std::str::FromStr;
use std::time::Duration;
use time::OffsetDateTime;
use uuid::Uuid;

const REDACTED_CREDENTIAL: &str = "<redacted>";

#[derive(Default, Clone, PartialEq, Eq)]
pub struct SiteTargetCredentials {
    pub access_key: String,
    pub secret_key: String,
    pub session_token: Option<String>,
    pub expiration: Option<Timestamp>,
}

impl fmt::Debug for SiteTargetCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SiteTargetCredentials")
            .field("access_key", &self.access_key)
            .field("secret_key", &REDACTED_CREDENTIAL)
            .field("session_token", &self.session_token.as_ref().map(|_| REDACTED_CREDENTIAL))
            .field("expiration", &self.expiration)
            .finish()
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SiteTargetLatencyStat {
    pub curr: Duration,
    pub avg: Duration,
    pub max: Duration,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum SiteBucketTargetType {
    #[default]
    None,
    ReplicationService,
    IlmService,
}

impl FromStr for SiteBucketTargetType {
    type Err = std::io::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "replication" => Ok(Self::ReplicationService),
            "ilm" => Ok(Self::IlmService),
            _ => Ok(Self::None),
        }
    }
}

impl Display for SiteBucketTargetType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => write!(f, ""),
            Self::ReplicationService => write!(f, "replication"),
            Self::IlmService => write!(f, "ilm"),
        }
    }
}

#[derive(Clone)]
pub struct SiteReplicaRepairEndpoint {
    pub origin: String,
    pub deployment_id: Option<Uuid>,
}

#[derive(Default, Clone)]
pub struct SiteBucketTarget {
    pub source_bucket: String,
    pub endpoint: String,
    pub credentials: Option<SiteTargetCredentials>,
    pub target_bucket: String,
    pub secure: bool,
    pub path: String,
    pub api: String,
    pub arn: String,
    pub target_type: SiteBucketTargetType,
    pub region: String,
    pub bandwidth_limit: i64,
    pub replication_sync: bool,
    pub storage_class: String,
    pub skip_tls_verify: bool,
    pub ca_cert_pem: String,
    pub health_check_duration: Duration,
    pub disable_proxy: bool,
    pub reset_before_date: Option<OffsetDateTime>,
    pub reset_id: String,
    pub total_downtime: Duration,
    pub last_online: Option<OffsetDateTime>,
    pub online: bool,
    pub latency: SiteTargetLatencyStat,
    pub deployment_id: String,
    pub replica_repair_endpoint: Option<SiteReplicaRepairEndpoint>,
    pub edge: bool,
    pub edge_sync_before_expiry: bool,
    pub offline_count: u64,
}

impl fmt::Debug for SiteBucketTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SiteBucketTarget")
            .field("source_bucket", &self.source_bucket)
            .field("endpoint", &self.endpoint)
            .field("credentials", &self.credentials)
            .field("target_bucket", &self.target_bucket)
            .field("secure", &self.secure)
            .field("arn", &self.arn)
            .field("target_type", &self.target_type)
            .field("region", &self.region)
            .field("skip_tls_verify", &self.skip_tls_verify)
            .field("has_custom_ca", &!self.ca_cert_pem.trim().is_empty())
            .field("deployment_id", &self.deployment_id)
            .finish()
    }
}

#[derive(Debug, Default, Clone)]
pub struct SiteBucketTargets {
    pub targets: Vec<SiteBucketTarget>,
}

/// Bucket-target ARN in the MinIO/RustFS partition (`arn:minio:...` / `arn:rustfs:...`).
pub struct SiteTargetArn {
    pub arn_type: SiteBucketTargetType,
    pub id: String,
    pub region: String,
    pub bucket: String,
}

impl SiteTargetArn {
    pub fn new(arn_type: SiteBucketTargetType, id: String, region: String, bucket: String) -> Self {
        Self {
            arn_type,
            id,
            region,
            bucket,
        }
    }
}

impl Display for SiteTargetArn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The `minio` partition matches madmin-go's ParseARN (backlog#1675 P1-7).
        write!(f, "arn:minio:{}:{}:{}:{}", self.arn_type, self.region, self.id, self.bucket)
    }
}

impl FromStr for SiteTargetArn {
    type Err = std::io::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if !s.starts_with("arn:minio:") && !s.starts_with("arn:rustfs:") {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "Invalid ARN format"));
        }
        let parts: Vec<&str> = s.split(':').collect();
        if parts.len() != 6 {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "Invalid ARN format"));
        }
        Ok(Self {
            arn_type: SiteBucketTargetType::from_str(parts[2]).unwrap_or_default(),
            region: parts[3].to_string(),
            id: parts[4].to_string(),
            bucket: parts[5].to_string(),
        })
    }
}
