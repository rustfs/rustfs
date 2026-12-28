// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Bounded diagnostic observations. The legacy object and cross-site speed
//! tests return placeholders, so they are not accepted as measurements here.
use super::{
    AdminAction, AdminRequest, AdminResponse, CancellationToken, Deserialize, Duration, Method, NETWORK_PROBE_ADMISSION,
    NETWORK_PROBE_MAX_BYTES, NETWORK_PROBE_MAX_DURATION, Operation, Params, S3Error, S3Result, Serialize, StatusCode,
    owned_json_response,
};
use crate::admin::handlers::{
    admin_v5::{deployment_methods, read_json_body_with_validated_query},
    bucket_settings_v5::present_value,
    cluster_v5,
    operation_claims_v5::credential_digest,
    pagination_v5::parse_query,
    upload_v5::{request_id, request_id_reused},
};
use crate::admin::runtime_sources::object_store_from_envelope;
use crate::admin::storage_api::contract::admin::StorageAdminApi;
use crate::storage::helper::spawn_detached_mutation_owner;
use crate::storage::storage_api::{
    ECStore, ecstore_object::WriteCommitGuard, ecstore_rpc::NetworkPeerProbeClient, with_config_object_write_lock,
};
use rustfs_s3_types::s3_error;
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::{SemaphorePermit, oneshot};
use tokio::time::{Instant, timeout};
use uuid::Uuid;

mod receipt;
#[cfg(test)]
mod tests;

use receipt::{Key, Receipt};
pub(in crate::admin::handlers) use receipt::{get, list_ids, visible};

pub(in crate::admin::handlers) struct CreateSpeedTestV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    request_id: Option<String>,
}

#[derive(Deserialize, Serialize, PartialEq, Eq, Clone, Copy)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Kind {
    Drive,
    Net,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    kind: Kind,
    duration: String,
    concurrency: u32,
    #[serde(default, deserialize_with = "present_value")]
    target: Option<String>,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Plan {
    kind: Kind,
    nanos: u64,
    target: Option<String>,
}

fn invalid() -> S3Error {
    s3_error!(InvalidArgument)
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn duration_ns(raw: &str) -> Option<u64> {
    let seconds = raw.strip_suffix('s')?;
    let (whole, fraction) = match seconds.split_once('.') {
        Some((_, "")) => return None,
        Some(parts) => parts,
        None => (seconds, ""),
    };
    if whole.is_empty()
        || whole.len() > 2
        || whole.len() > 1 && whole.starts_with('0')
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || fraction.len() > 9
        || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let mut nanos = whole.parse::<u64>().ok()?;
    for digit in fraction.bytes().chain(std::iter::repeat(b'0')).take(9) {
        nanos = nanos * 10 + u64::from(digit - b'0');
    }
    (nanos != 0 && Duration::from_nanos(nanos) <= NETWORK_PROBE_MAX_DURATION).then_some(nanos)
}

impl Request {
    fn validate(self) -> S3Result<Plan> {
        let plan = Plan {
            kind: self.kind,
            nanos: duration_ns(&self.duration).ok_or_else(invalid)?,
            target: self.target,
        };
        if self.concurrency != 1 || !plan.valid() {
            return Err(invalid());
        }
        Ok(plan)
    }
}

impl Plan {
    fn valid(&self) -> bool {
        self.nanos != 0
            && Duration::from_nanos(self.nanos) <= NETWORK_PROBE_MAX_DURATION
            && self.target.as_deref().is_none_or(|target| {
                self.kind == Kind::Net
                    && target.strip_prefix("peer-").is_some_and(|id| {
                        !id.starts_with('0') && id.bytes().all(|b| b.is_ascii_digit()) && id.parse::<u32>().is_ok()
                    })
            })
    }
}

struct NetworkProbe {
    client: NetworkPeerProbeClient,
    peers: Vec<String>,
    _permit: SemaphorePermit<'static>,
}

impl NetworkProbe {
    fn prepare(store: &ECStore, target: Option<&str>) -> S3Result<Self> {
        let pools = store.instance_endpoints().ok_or_else(unavailable)?;
        let client = NetworkPeerProbeClient::from_endpoint_pools(&pools);
        let peers: Vec<_> = client
            .targets()
            .into_iter()
            .map(|peer| peer.alias)
            .filter(|alias| target.is_none_or(|wanted| wanted == alias))
            .collect();
        if peers.is_empty() || peers.len() as u64 > NETWORK_PROBE_MAX_BYTES {
            return Err(s3_error!(PreconditionFailed));
        }
        // Share v3 admission. A caller cannot run a second network probe by
        // selecting a different API version.
        let permit = NETWORK_PROBE_ADMISSION
            .try_acquire()
            .map_err(|_| s3_error!(OperationAborted))?;
        Ok(Self {
            client,
            peers,
            _permit: permit,
        })
    }
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Sample {
    nanos: u64,
    bytes_per_second: Option<u64>,
}

impl Sample {
    fn network(bytes: u64, elapsed: Duration) -> Option<Self> {
        if bytes == 0 || bytes > NETWORK_PROBE_MAX_BYTES || elapsed.is_zero() {
            return None;
        }
        let rate = u128::from(bytes) * 1_000_000_000 / elapsed.as_nanos();
        Some(Self {
            nanos: u64::try_from(elapsed.as_nanos()).ok()?,
            bytes_per_second: Some(u64::try_from(rate).ok()?),
        })
    }

    fn drive(disks: &[rustfs_madmin::Disk], elapsed: Duration) -> Option<Self> {
        if disks.is_empty() || disks.iter().any(|disk| disk.state != "ok") || elapsed.is_zero() {
            return None;
        }
        // This is the live v3 drive observation, not a synthetic write. The
        // storage backend defaults missing throughput fields to zero. Omit
        // the aggregate if even one drive lacks an actual observation.
        let rate = disks.iter().try_fold(0.0, |total, disk| {
            let read = disk.read_throughput;
            let write = disk.write_throughput;
            let sum = total + read + write;
            (read >= 0.0 && write >= 0.0 && read + write > 0.0 && sum < u64::MAX as f64).then_some(sum)
        });
        Some(Self {
            nanos: u64::try_from(elapsed.as_nanos()).ok()?,
            bytes_per_second: rate.map(|value| value as u64),
        })
    }
}

struct Attempt<'a> {
    key: Key,
    req: &'a AdminRequest,
    store: &'a Arc<ECStore>,
    lock: &'a WriteCommitGuard,
    generation: u64,
}

impl Attempt<'_> {
    async fn check(&self) -> S3Result<()> {
        self.key.authorize(self.req, self.store).await?;
        if !deployment_methods(self.req, self.store).await.contains(&"CreateSpeedTest")
            || self.lock.is_lock_lost()
            || self.generation != self.store.topology_generation()
        {
            return Err(unavailable());
        }
        Ok(())
    }

    async fn sample(&self, network: Option<NetworkProbe>, limit: Duration) -> Option<Sample> {
        let start = Instant::now();
        let Some(network) = network else {
            let info = StorageAdminApi::storage_info(self.store.as_ref()).await;
            return Sample::drive(&info.disks, start.elapsed());
        };
        let bytes = NETWORK_PROBE_MAX_BYTES / network.peers.len() as u64;
        let cancel = CancellationToken::new();
        let mut total = 0;
        let mut measured = Duration::ZERO;
        for alias in &network.peers {
            self.check().await.ok()?;
            let left = limit.checked_sub(start.elapsed())?;
            let result = network.client.probe(alias, bytes, left, &cancel).await.ok()?;
            if result.transferred_bytes != bytes || result.duration.is_zero() {
                return None;
            }
            total += result.transferred_bytes;
            measured = measured.checked_add(result.duration)?;
        }
        // The wall deadline includes authorization checks, but they are
        // not part of the peer transport rate.
        Sample::network(total, measured)
    }

    async fn run(&self, plan: Plan, admitted: oneshot::Sender<Value>) -> S3Result<Value> {
        self.check().await?;
        if let Some(row) = self.key.existing(self.store, &plan).await? {
            return Ok(row);
        }
        let network = match plan.kind {
            Kind::Drive => None,
            Kind::Net => Some(NetworkProbe::prepare(self.store, plan.target.as_deref())?),
        };
        let limit = Duration::from_nanos(plan.nanos);
        let mut receipt = Receipt::new(self.key, plan);
        let revision = receipt.save(self.store, self.lock, None).await?;
        let _ = admitted.send(receipt.render()?);
        let sample = if self.check().await.is_ok() {
            timeout(limit, self.sample(network, limit)).await.ok().flatten()
        } else {
            None
        };
        let sample = sample.filter(|s| Duration::from_nanos(s.nanos) <= limit);
        let authorized = self.check().await;
        receipt.finish(sample.filter(|_| authorized.is_ok()));
        receipt.save(self.store, self.lock, Some(revision)).await?;
        authorized?;
        receipt.render()
    }
}

#[async_trait::async_trait]
impl Operation for CreateSpeedTestV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.method() != Method::POST {
            return Err(s3_error!(MethodNotAllowed));
        }
        let (app, credential) = cluster_v5::authorize_with_credentials(&req, AdminAction::HealthInfoAdminAction).await?;
        let store = app.object_store();
        if !deployment_methods(&req, &store).await.contains(&"CreateSpeedTest") {
            return Err(unavailable());
        }
        let query: Query = parse_query(req.uri().query())?;
        let id = request_id(query.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4);
        let key = Key::derive(store.id, credential_digest(&credential), id);
        let input: Request = read_json_body_with_validated_query(&mut req, 4096).await?;
        let plan = input.validate()?;
        if let Some(row) = key.existing(&store, &plan).await? {
            key.authorize(&req, &store).await?;
            return owned_json_response(StatusCode::OK, &row);
        }

        // One run per deployment. Admission and the terminal result use
        // separate record CAS so reads never have to wait for the probe.
        let path = format!("admin-v5/operations/speed-test/{}/measurement.lock", store.id);
        let (tx, rx) = oneshot::channel();
        let mut worker = spawn_detached_mutation_owner(async move {
            with_config_object_write_lock(store.clone(), path, move |lock| async move {
                Attempt {
                    key,
                    req: &req,
                    store: &store,
                    lock: &lock,
                    generation: store.topology_generation(),
                }
                .run(plan, tx)
                .await
            })
            .await
            .map_err(|_| unavailable())?
        });
        let operation = tokio::select! {
            biased;
            result = &mut worker => result,
            admitted = rx => match admitted {
                Ok(operation) => return owned_json_response(StatusCode::OK, &operation),
                Err(_) => worker.await,
            }
        }
        .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &operation)
    }
}
