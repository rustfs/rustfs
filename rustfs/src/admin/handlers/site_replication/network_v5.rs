// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Measure authenticated peer-state round trips on the registered management
//! transport. The legacy netperf endpoint has no throughput implementation.

use super::{
    AdminAction, AdminRequest, AdminResponse, Operation, Params, PeerInfo, S3Result, SiteReplicationState, admin_endpoint,
    app_context_from_envelope, current_deployment_id, fetch_peer_sr_info, health_v5, load_site_replication_state,
    owned_json_response, reject_site_replicator_on_public_admin, site_replicator_service_account_secret,
};
use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::handlers::{
    admin_v5::read_json_body,
    bucket_settings_v5::present_value,
    operation_claims_v5::credential_digest,
    site_resync_v5::check_context,
    upload_v5::{canonical_id, request_id, request_id_reused},
};
use crate::storage::storage_api::{
    ECStore, ecstore_error::Error as StorageError, ecstore_object::WriteCommitGuard, with_config_object_write_lock,
};
use futures::future::try_join_all;
use http::{StatusCode, Uri};
use rustfs_policy::policy::action::Action;
use rustfs_s3_types::{S3Error, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::time::{Instant, sleep_until, timeout_at};
use uuid::Uuid;

mod receipt;
#[cfg(test)]
mod tests;

use receipt::{Key, Record};
pub(in crate::admin::handlers) use receipt::{get, list_ids, visible};

pub(crate) struct TestSiteNetworkV5Handler;

const MAX_SITES: usize = 4;
const MIN_NS: u64 = 100_000_000;
const MAX_NS: u64 = 5_000_000_000;
const INTERVAL: Duration = Duration::from_millis(250);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    sites: Vec<String>,
    duration: String,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

struct Measurement {
    sites: Vec<Uuid>,
    nanos: u64,
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn duration_ns(raw: &str) -> Option<u64> {
    let body = raw.strip_suffix('s')?;
    let (seconds, fraction) = match body.split_once('.') {
        Some((_, "")) => return None,
        Some(parts) => parts,
        None => (body, ""),
    };
    if seconds.len() != 1
        || !seconds.as_bytes()[0].is_ascii_digit()
        || fraction.len() > 9
        || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let mut value = seconds.parse::<u64>().ok()?;
    for digit in fraction.bytes().chain(std::iter::repeat(b'0')).take(9) {
        value = value * 10 + u64::from(digit - b'0');
    }
    (MIN_NS..=MAX_NS).contains(&value).then_some(value)
}

fn site_id(raw: &str) -> S3Result<Uuid> {
    let raw = raw.strip_prefix("replicationSites/").unwrap_or(raw);
    Uuid::try_parse(raw)
        .ok()
        .filter(|id| !id.is_nil() && id.to_string() == raw)
        .ok_or_else(|| s3_error!(InvalidArgument))
}

impl Request {
    fn validate(self) -> S3Result<(Uuid, Measurement)> {
        if self.sites.is_empty() || self.sites.len() > MAX_SITES {
            return Err(s3_error!(InvalidArgument));
        }
        let mut sites = self.sites.iter().map(|name| site_id(name)).collect::<S3Result<Vec<_>>>()?;
        sites.sort_unstable();
        if sites.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(s3_error!(InvalidArgument));
        }
        let nanos = duration_ns(&self.duration).ok_or_else(|| s3_error!(InvalidArgument))?;
        let id = request_id(self.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4);
        Ok((id, Measurement { sites, nanos }))
    }
}

impl Measurement {
    fn digest(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"rustfs.admin.v5.test-site-network.v1\0");
        hash.update(self.nanos.to_be_bytes());
        for site in &self.sites {
            hash.update(site.as_bytes());
        }
        hash.finalize().into()
    }

    fn peers<'a>(&self, state: &'a SiteReplicationState, local: Uuid) -> S3Result<Vec<&'a PeerInfo>> {
        if !state.enabled()
            || !state.peers.contains_key(&local.to_string())
            || state.removal_pending()
            || state.pending_rotation.is_some()
            || state.pending_endpoint_refresh.is_some()
        {
            return Err(unavailable());
        }
        self.sites
            .iter()
            .map(|site| {
                if *site == local {
                    return Err(s3_error!(InvalidArgument));
                }
                let id = site.to_string();
                let peer = state.peers.get(&id).ok_or_else(|| s3_error!(NoSuchResource))?;
                if peer.deployment_id != id {
                    return Err(unavailable());
                }
                Ok(peer)
            })
            .collect()
    }
}

async fn authorize(req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<[u8; 32]> {
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    check_context(req, &app)?;
    if store.id.is_nil() || !Arc::ptr_eq(&app.object_store(), store) {
        return Err(unavailable());
    }
    let cred = authorize_admin_envelope_with_context_and_scope(
        req.envelope(),
        vec![Action::AdminAction(AdminAction::SiteReplicationOperationAction)],
        AdminResourceScope::bucket_object("", ""),
    )
    .await?;
    reject_site_replicator_on_public_admin(&cred)?;
    Ok(credential_digest(&cred))
}

async fn topology(state: &SiteReplicationState) -> S3Result<String> {
    let snapshot = health_v5::topology(state, &admin_endpoint::registered_peers().await?)?;
    snapshot["etag"].as_str().map(str::to_owned).ok_or_else(unavailable)
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Sample {
    site: Uuid,
    latency_ns: u64,
}

async fn sample(
    peer: &PeerInfo,
    state: &SiteReplicationState,
    secret: &str,
    deadline: Instant,
    guard: &WriteCommitGuard,
) -> S3Result<Sample> {
    let uri = Uri::from_static("/rustfs/admin/peer/v5/siteReplication/metadata?peer-state=true");
    let mut total = Duration::ZERO;
    let mut count = 0u32;
    // Space probes from their actual start. A delayed request must never
    // cause an interval timer to catch up by bursting extra requests.
    loop {
        let start = Instant::now();
        if start >= deadline || guard.is_lock_lost() {
            return Err(unavailable());
        }
        let reply = timeout_at(deadline, fetch_peer_sr_info(peer, state, secret, &uri))
            .await
            .map_err(|_| unavailable())?
            .map_err(|_| unavailable())?;
        let elapsed = start.elapsed();
        if Instant::now() > deadline || reply.deployment_id != peer.deployment_id {
            return Err(unavailable());
        }
        total += elapsed;
        count += 1;
        let next = start + INTERVAL;
        if next + INTERVAL > deadline || Instant::now() + INTERVAL > deadline {
            break;
        }
        sleep_until(next).await;
    }
    let latency_ns = u64::try_from((total / count).as_nanos()).map_err(|_| unavailable())?;
    Ok(Sample {
        site: site_id(&peer.deployment_id)?,
        latency_ns,
    })
}

async fn run(req: AdminRequest, store: Arc<ECStore>, key: Key, input: Measurement, guard: WriteCommitGuard) -> S3Result<Value> {
    key.check_owner(&req, &store).await?;
    let digest = input.digest();
    if let Some((receipt, _)) = key.read(&store).await? {
        return receipt.replay(digest);
    }
    let state = load_site_replication_state().await?;
    if current_deployment_id() != Some(store.id.to_string()) {
        return Err(unavailable());
    }
    let peers = input.peers(&state, store.id)?;
    let before = topology(&state).await?;
    let secret = site_replicator_service_account_secret(&state.service_account_access_key)
        .await
        .map_err(|_| unavailable())?;
    if secret.is_empty() || guard.is_lock_lost() {
        return Err(unavailable());
    }
    let receipt = Record::new(key, digest);
    let tag = receipt.admit(&store).await?;
    if guard.is_lock_lost() {
        return Err(unavailable());
    }
    let deadline = Instant::now() + Duration::from_nanos(input.nanos);
    let samples = try_join_all(peers.into_iter().map(|peer| sample(peer, &state, &secret, deadline, &guard))).await;
    // Do not present samples from a previous topology or a rebound address.
    let result = match load_site_replication_state().await {
        Ok(current)
            if !guard.is_lock_lost()
                && current_deployment_id() == Some(store.id.to_string())
                && input.peers(&current, store.id).is_ok()
                && topology(&current).await.is_ok_and(|tag| tag == before) =>
        {
            samples.ok()
        }
        _ => None,
    };
    let operation = receipt.finish(&store, tag, result).await?;
    key.check_owner(&req, &store).await?;
    Ok(operation)
}

#[async_trait::async_trait]
impl Operation for TestSiteNetworkV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = app_context_from_envelope(req.envelope())
            .ok_or_else(unavailable)?
            .object_store();
        let owner = authorize(&req, &store).await?;
        let (id, input) = read_json_body::<Request>(&mut req).await?.validate()?;
        let key = Key::new(store.id, owner, id);
        if let Some((receipt, _)) = key.read(&store).await? {
            return owned_json_response(StatusCode::OK, &receipt.replay(input.digest())?);
        }
        // One measurement per deployment, with at most four probes in flight.
        // Use a separate lock key: receipts retain their own object-level CAS.
        let lock = format!("admin-v5/operations/test-site-network/{}/measurement.lock", store.id);
        let result = with_config_object_write_lock(store.clone(), lock, move |guard| run(req, store, key, input, guard))
            .await
            .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &result)
    }
}
