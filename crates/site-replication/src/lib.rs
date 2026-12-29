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

//! Site-replication service subsystem (`rustfs-site-replication`).
//!
//! Owns persisted cluster state and its RMW transaction, peer HTTP transport,
//! retry queue, repair state machine, decommissioning contract, and bucket/IAM
//! broadcast hooks without depending on `rustfs-ecstore`, `rustfs-iam`,
//! `rustfs-scanner`, or `s3s`. Everything it needs from the running server
//! arrives through [`SiteReplicationHost`].

pub mod admin_endpoint;
pub mod hooks;
pub mod host;
pub mod identity;
pub mod removal;
pub mod repair;
pub mod retry;
pub mod state;
pub mod state_lock;
pub mod target;
pub mod transport;
pub mod xml;

#[cfg(test)]
mod tests;

pub use self::hooks::*;
pub use self::host::*;
pub use self::removal::*;
pub use self::repair::*;
pub use self::retry::*;
pub use self::state::*;
pub use self::state_lock::{
    SITE_REPLICATION_INITIAL_SYNC_LOCK_PATH, SITE_REPLICATION_STATE_PATH, with_site_replication_state_lock,
    with_site_replication_state_read_lock,
};
pub use self::target::*;
pub use self::transport::*;

use self::identity::{
    canonical_endpoint, deployment_id_for_endpoint, mark_unknown_peer_sync_enabled, normalize_peer_map_by_identity_with,
    same_identity_endpoint,
};
use self::xml::{deserialize, serialize};
use base64_simd::STANDARD as BASE64_STANDARD;
use base64_simd::URL_SAFE_NO_PAD;
use futures::future::BoxFuture;
use hmac::{Hmac, Mac};
use http::header::{CONTENT_TYPE, HOST};
use http::{HeaderMap, HeaderValue, Uri};
use hyper::{Method, StatusCode};
use rustfs_config::{DEFAULT_RUSTFS_TLS_PATH, ENV_RUSTFS_TLS_PATH};
use rustfs_gateway_types::dto::Status;
use rustfs_gateway_types::persistence::PersistedVersioningConfiguration as VersioningConfiguration;
use rustfs_gateway_types::persistence::{
    PersistedLifecycleConfiguration, PersistedLifecycleRule, PersistedOptionalReplicationStatus,
    PersistedReplicationConfiguration, PersistedReplicationDestination, PersistedReplicationRule, PersistedReplicationStatus,
    PersistedSourceSelectionCriteria,
};
use rustfs_madmin::{
    AccountStatus, AddOrUpdateUserReq, GroupAddRemove, GroupStatus, PeerInfo, PeerSite, ReplicateEditStatus,
    SITE_REPL_API_VERSION, SRBucketInfo, SRBucketMeta, SRGroupInfo, SRIAMItem, SRInfo, SRRemoveReq, SRResyncOpStatus,
    SRRetryStats, SRSessionPolicy, SRStateInfo, SRSvcAccChange, SRSvcAccCreate, SRSvcAccDelete, SRSvcAccReplicationEnvelope,
    SyncStatus,
};
use rustfs_policy::policy::Policy;
use rustfs_replication::{
    OperatorRuleContract, assign_site_replication_rule_priorities, is_site_replication_role,
    replication_target_arn_deployment_id, site_replication_rule_deployment_id,
};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result};
use rustfs_signer::constants::UNSIGNED_PAYLOAD;
use rustfs_signer::sign_v4;
use rustfs_tls_runtime::GlobalPublishedOutboundTlsState;
use rustfs_utils::egress::{OutboundUrlError, validate_outbound_url};
use rustls_pki_types::pem::PemObject;
use serde::Deserialize;
use serde::Serialize;
use serde::de::IgnoredAny;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, LazyLock};
use std::time::Duration;
use subtle::ConstantTimeEq;
use time::OffsetDateTime;
use tokio::sync::{Mutex, RwLock};
use tracing::{info, warn};
use url::{Url, form_urlencoded};
use uuid::Uuid;

/// Claim key marking an OIDC virtual parent on service accounts (pinned to
/// `rustfs_iam::federation::OIDC_VIRTUAL_PARENT_CLAIM`).
pub const OIDC_VIRTUAL_PARENT_CLAIM: &str = "x-rustfs-internal-oidc-parent";

/// Built-in service account access key used for site-to-site replication
/// (pinned to `rustfs_iam::sys::SITE_REPLICATOR_SERVICE_ACCOUNT`).
pub const SITE_REPLICATOR_SERVICE_ACCOUNT: &str = "site-replicator-0";

pub(crate) fn constant_time_eq(a: &str, b: &str) -> bool {
    a.as_bytes().ct_eq(b.as_bytes()).into()
}

/// Serialize `value` with every JSON object's keys sorted, for hashing and
/// equality checks. `HashMap` fields (service-account claims) iterate in a
/// per-instance random order and `serde_json` is built with `preserve_order`,
/// so two identical plans would otherwise hash differently: the repair
/// preflight token went stale between dry-run and execute, and a retry
/// snapshot resend never looked "stable" (backlog#2289 follow-up).
pub fn canonical_json_vec<T: Serialize>(value: &T) -> serde_json::Result<Vec<u8>> {
    fn sort_keys(value: Value) -> Value {
        match value {
            Value::Object(map) => {
                let sorted: BTreeMap<String, Value> = map.into_iter().map(|(key, value)| (key, sort_keys(value))).collect();
                Value::Object(sorted.into_iter().collect())
            }
            Value::Array(items) => Value::Array(items.into_iter().map(sort_keys).collect()),
            other => other,
        }
    }
    serde_json::to_vec(&sort_keys(serde_json::to_value(value)?))
}

pub const LOG_COMPONENT_ADMIN: &str = "admin";

pub const LOG_SUBSYSTEM_SITE_REPLICATION: &str = "site_replication";

pub const EVENT_ADMIN_SITE_REPLICATION_STATE: &str = "admin_site_replication_state";

/// Layer-local mirror of `crate::admin::utils::owned_json_response` (the repair
/// executor answers the admin HTTP surface without importing upward from the
/// infra layer). The tuple is status, headers, and body.
fn json_response<T: Serialize>(status: StatusCode, value: &T) -> S3Result<(StatusCode, HeaderMap, rustfs_s3_types::Body)> {
    let data = serde_json::to_vec(value)
        .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("failed to serialize response: {e}")))?;
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    Ok((status, headers, rustfs_s3_types::Body::from(data)))
}
