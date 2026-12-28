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

use super::NodeService;
use futures::future::BoxFuture;
use rustfs_lock::{BatchAcquireOutcome, LockRequest};
use rustfs_protos::proto_gen::node_service::*;
use tokio::time::Instant;
use tonic::{Request, Response, Status};

fn lock_result_from_acquire(outcome: BatchAcquireOutcome) -> GenerallyLockResult {
    match outcome {
        BatchAcquireOutcome::Granted {
            lock_info,
            cache_fence_stamp,
            ..
        } => GenerallyLockResult {
            success: true,
            lock_info: lock_info.and_then(|info| serde_json::to_string(&info).ok()),
            cache_fence_stamp: cache_fence_stamp.map(|stamp| stamp.encode().to_vec().into()),
            ..Default::default()
        },
        BatchAcquireOutcome::RetryableNoGrant { error } => lock_result_from_no_grant(error, LockAcquireStatus::RetryableNoGrant),
        BatchAcquireOutcome::TerminalNoGrant { error } => lock_result_from_no_grant(error, LockAcquireStatus::RejectedNoGrant),
        BatchAcquireOutcome::Ambiguous { error, .. } => lock_result_from_error(error.to_string()),
    }
}

fn lock_result_from_no_grant(error: rustfs_lock::LockError, status: LockAcquireStatus) -> GenerallyLockResult {
    let message = match error {
        rustfs_lock::LockError::Timeout { .. } => "Lock acquisition timeout".to_string(),
        rustfs_lock::LockError::Internal { message } => message,
        error => error.to_string(),
    };
    GenerallyLockResult {
        acquire_status: status.into(),
        ..lock_result_from_error(message)
    }
}

fn lock_result_from_error(error: impl Into<String>) -> GenerallyLockResult {
    GenerallyLockResult {
        success: false,
        error_info: Some(error.into()),
        lock_info: None,
        ..Default::default()
    }
}

/// Delegate a refresh RPC to the node's lock backend (`LocalClient::refresh`).
///
/// Extracted as a free function (decoupled from the `current_lock_client()` OnceLock
/// global) so it can be unit-tested against a real `LocalClient`, mirroring the existing
/// `lock_result_from_release` free-function test style.
///
/// Contract (see backlog#899 design, open question on not-found signalling): a lock the
/// backend no longer holds returns `success=false` with `error_info=None`, so
/// `RemoteClient::refresh` keeps mapping it to `Ok(false)` (a real not_found signal for the
/// coordinator heartbeat) rather than `Err`. `error_info` is reserved for genuine RPC/backend
/// errors. TODO(backlog#899): maintainers to confirm whether not-found should instead carry a
/// distinguishable error_info prefix that `RemoteClient::refresh` decodes explicitly.
fn refresh_lock<'a>(
    lock_client: &'a std::sync::Arc<dyn rustfs_lock::client::LockClient>,
    args: &'a LockRequest,
) -> BoxFuture<'a, GenerallyLockResponse> {
    Box::pin(async move {
        if args
            .owner_incarnation
            .is_some_and(|incarnation| rustfs_lock::client::local::is_local_owner_incarnation_retired(&args.owner, incarnation))
        {
            return GenerallyLockResponse {
                success: false,
                error_info: None,
                lock_info: None,
                ..Default::default()
            };
        }
        match lock_client.refresh(&args.lock_id).await {
            Ok(true) => GenerallyLockResponse {
                success: true,
                error_info: None,
                lock_info: None,
                ..Default::default()
            },
            Ok(false) => GenerallyLockResponse {
                success: false,
                error_info: None,
                lock_info: None,
                ..Default::default()
            },
            Err(err) => GenerallyLockResponse {
                success: false,
                error_info: Some(format!("can not refresh, resource: {0}, err: {1}", args.resource, err)),
                lock_info: None,
                ..Default::default()
            },
        }
    })
}

fn lock_result_from_release(lock_id: &rustfs_lock::LockId, success: bool) -> GenerallyLockResult {
    GenerallyLockResult {
        success,
        error_info: (!success).then(|| format!("lock not found for release: {lock_id}")),
        lock_info: None,
        release_status: if success {
            LockReleaseStatus::Released.into()
        } else {
            LockReleaseStatus::AlreadyAbsent.into()
        },
        ..Default::default()
    }
}

fn release_lock<'a>(
    lock_client: &'a std::sync::Arc<dyn rustfs_lock::client::LockClient>,
    args: &'a LockRequest,
) -> BoxFuture<'a, GenerallyLockResponse> {
    Box::pin(async move {
        match lock_client.release(&args.lock_id).await {
            Ok(success) => {
                let result = lock_result_from_release(&args.lock_id, success);
                GenerallyLockResponse {
                    success: result.success,
                    error_info: result.error_info,
                    lock_info: None,
                    release_status: result.release_status,
                    cache_fence_stamp: None,
                }
            }
            Err(err) => GenerallyLockResponse {
                success: false,
                error_info: Some(format!(
                    "can not unlock, resource: {0}, owner: {1}, err: {2}",
                    args.resource, args.owner, err
                )),
                lock_info: None,
                ..Default::default()
            },
        }
    })
}

fn release_locks_batch<'a>(
    lock_client: &'a std::sync::Arc<dyn rustfs_lock::client::LockClient>,
    requests: &'a [LockRequest],
) -> BoxFuture<'a, Vec<GenerallyLockResult>> {
    Box::pin(async move {
        let lock_ids: Vec<rustfs_lock::LockId> = requests.iter().map(|req| req.lock_id.clone()).collect();
        match lock_client.release_locks_batch(&lock_ids).await {
            Ok(batch_results) => (0..lock_ids.len())
                .map(|result_idx| match (lock_ids.get(result_idx), batch_results.get(result_idx)) {
                    (Some(lock_id), Some(&success)) => lock_result_from_release(lock_id, success),
                    _ => lock_result_from_error(format!("unlock response index out of range: {result_idx}")),
                })
                .collect(),
            Err(err) => (0..lock_ids.len())
                .map(|_| lock_result_from_error(format!("can not batch unlock, err: {err}")))
                .collect(),
        }
    })
}

/// Maximum accepted past age (`now - signed_at`) and forward skew (`signed_at - now`)
/// for inbound `Lock` / `LockBatch` RPCs.
///
/// Keeping the full symmetric acceptance span (`150s + 150s = 300s`) strictly below
/// [`rustfs_lock::client::local::CANCELLED_LOCK_TOMBSTONE_TTL`] (`330s`) guarantees
/// that a delayed `Lock` / `LockBatch` RPC cannot be granted after its cancellation
/// tombstone could have expired — even at the boundary of accepted clock skew and
/// strictly inside `http_auth`'s ±300s `SIGNATURE_VALID_DURATION`.
const MAX_INBOUND_LOCK_SIGNED_PAST_SECS: i64 = 150;
const MAX_INBOUND_LOCK_SIGNED_FUTURE_SECS: i64 = 150;

const _: () = assert!(
    (MAX_INBOUND_LOCK_SIGNED_PAST_SECS as u64) + (MAX_INBOUND_LOCK_SIGNED_FUTURE_SECS as u64)
        < rustfs_lock::client::local::CANCELLED_LOCK_TOMBSTONE_TTL.as_secs()
);

fn validate_inbound_lock_signed_timestamp(signed_at: Option<i64>, now_unix_secs: i64) -> Result<(), &'static str> {
    let Some(signed_at) = signed_at else {
        return Ok(());
    };
    if now_unix_secs.saturating_sub(signed_at) >= MAX_INBOUND_LOCK_SIGNED_PAST_SECS {
        return Err("Lock request signature timestamp expired for lock admission");
    }
    if signed_at.saturating_sub(now_unix_secs) > MAX_INBOUND_LOCK_SIGNED_FUTURE_SECS {
        return Err("Lock request signature timestamp exceeds allowed clock skew");
    }
    Ok(())
}

fn request_signed_timestamp<T>(request: &Request<T>) -> Option<i64> {
    request
        .metadata()
        .get("x-rustfs-timestamp")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<i64>().ok())
}

fn observe_inbound_lock_incarnation<'a>(
    owner: &'a str,
    owner_incarnation: Option<uuid::Uuid>,
    signed_at: Option<i64>,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let Some(incarnation) = owner_incarnation.filter(|id| !id.is_nil()) else {
            return;
        };
        if owner.trim().is_empty() {
            return;
        }
        let (reclaimed, retired_incarnations) =
            rustfs_lock::client::local::observe_inbound_owner_incarnation_and_reclaim(owner, incarnation, signed_at).await;
        if reclaimed > 0 {
            tracing::info!(
                event = "internode_peer_locks_reclaimed_on_inbound_incarnation",
                component = "rpc",
                subsystem = "node_service_lock",
                owner = %owner,
                new_incarnation = %incarnation,
                retired_incarnations = ?retired_incarnations,
                reclaimed,
                "Reclaimed stale local lock guards after observing new inbound peer incarnation"
            );
        }
    })
}

fn observe_inbound_lock_batch_incarnations<'a>(requests: &'a [LockRequest], signed_at: Option<i64>) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let mut seen: Vec<(&str, uuid::Uuid)> = Vec::new();
        for request in requests {
            let Some(incarnation) = request.owner_incarnation.filter(|id| !id.is_nil()) else {
                continue;
            };
            let owner = request.owner.as_str();
            if owner.trim().is_empty() {
                continue;
            }
            if seen
                .iter()
                .any(|(seen_owner, seen_incarnation)| *seen_incarnation == incarnation && seen_owner.eq_ignore_ascii_case(owner))
            {
                continue;
            }
            seen.push((owner, incarnation));
            observe_inbound_lock_incarnation(owner, Some(incarnation), signed_at).await;
        }
    })
}

fn acquire_lock_for_request<'a>(
    lock_client: &'a std::sync::Arc<dyn rustfs_lock::client::LockClient>,
    args: &'a LockRequest,
    signed_at: Option<i64>,
) -> BoxFuture<'a, GenerallyLockResponse> {
    Box::pin(async move {
        acquire_lock_for_request_at(lock_client, args, signed_at, time::OffsetDateTime::now_utc().unix_timestamp()).await
    })
}

fn acquire_lock_for_request_at<'a>(
    lock_client: &'a std::sync::Arc<dyn rustfs_lock::client::LockClient>,
    args: &'a LockRequest,
    signed_at: Option<i64>,
    now_unix_secs: i64,
) -> BoxFuture<'a, GenerallyLockResponse> {
    Box::pin(async move {
        if let Err(reason) = validate_inbound_lock_signed_timestamp(signed_at, now_unix_secs) {
            return GenerallyLockResponse {
                success: false,
                error_info: Some(reason.to_string()),
                lock_info: None,
                ..Default::default()
            };
        }
        observe_inbound_lock_incarnation(&args.owner, args.owner_incarnation, signed_at).await;
        let start = std::time::Instant::now();
        let result = lock_client.acquire_lock(args).await;
        let done = std::time::Instant::now();
        let _ = rustfs_io_metrics::put_path::GRANT.try_with(|t| t.set(Some((start, done))));
        match result {
            Ok(result) => {
                // Serialize lock_info if available
                let lock_info_json = result.lock_info.as_ref().and_then(|info| serde_json::to_string(info).ok());
                GenerallyLockResponse {
                    success: result.success,
                    error_info: result.error,
                    lock_info: lock_info_json,
                    cache_fence_stamp: result.cache_fence_stamp.map(|stamp| stamp.encode().to_vec().into()),
                    ..Default::default()
                }
            }
            Err(err) => GenerallyLockResponse {
                success: false,
                error_info: Some(format!(
                    "can not lock, resource: {0}, owner: {1}, err: {2}",
                    args.resource, args.owner, err
                )),
                lock_info: None,
                ..Default::default()
            },
        }
    })
}

fn acquire_locks_batch_for_request<'a>(
    lock_client: &'a std::sync::Arc<dyn rustfs_lock::client::LockClient>,
    valid_requests: &'a [LockRequest],
    deadline: Instant,
    signed_at: Option<i64>,
) -> BoxFuture<'a, Vec<BatchAcquireOutcome>> {
    Box::pin(async move {
        acquire_locks_batch_for_request_at(
            lock_client,
            valid_requests,
            deadline,
            signed_at,
            time::OffsetDateTime::now_utc().unix_timestamp(),
        )
        .await
    })
}

fn acquire_locks_batch_for_request_at<'a>(
    lock_client: &'a std::sync::Arc<dyn rustfs_lock::client::LockClient>,
    valid_requests: &'a [LockRequest],
    deadline: Instant,
    signed_at: Option<i64>,
    now_unix_secs: i64,
) -> BoxFuture<'a, Vec<BatchAcquireOutcome>> {
    Box::pin(async move {
        if let Err(reason) = validate_inbound_lock_signed_timestamp(signed_at, now_unix_secs) {
            return valid_requests
                .iter()
                .map(|_| BatchAcquireOutcome::TerminalNoGrant {
                    error: rustfs_lock::LockError::internal(reason),
                })
                .collect();
        }
        observe_inbound_lock_batch_incarnations(valid_requests, signed_at).await;
        lock_client.acquire_locks_batch_until(valid_requests, deadline).await
    })
}

impl NodeService {
    pub(super) fn handle_refresh<'a>(
        &'a self,
        request: Request<GenerallyLockRequest>,
    ) -> BoxFuture<'a, Result<Response<GenerallyLockResponse>, Status>> {
        Box::pin(async move {
            let request = request.into_inner();
            let args: LockRequest = match serde_json::from_str(&request.args) {
                Ok(args) => args,
                Err(err) => {
                    return Ok(Response::new(GenerallyLockResponse {
                        success: false,
                        error_info: Some(format!("can not decode args, err: {err}")),
                        lock_info: None,
                        ..Default::default()
                    }));
                }
            };

            let lock_client = self.get_lock_client()?;
            Ok(Response::new(refresh_lock(&lock_client, &args).await))
        })
    }

    pub(super) fn handle_force_un_lock<'a>(
        &'a self,
        request: Request<GenerallyLockRequest>,
    ) -> BoxFuture<'a, Result<Response<GenerallyLockResponse>, Status>> {
        Box::pin(async move {
            let request = request.into_inner();
            let args: LockRequest = match serde_json::from_str(&request.args) {
                Ok(args) => args,
                Err(err) => {
                    return Ok(Response::new(GenerallyLockResponse {
                        success: false,
                        error_info: Some(format!("can not decode args, err: {err}")),
                        lock_info: None,
                        ..Default::default()
                    }));
                }
            };

            let lock_client = self.get_lock_client()?;
            match lock_client.force_release(&args.lock_id).await {
                Ok(success) => {
                    let result = lock_result_from_release(&args.lock_id, success);
                    Ok(Response::new(GenerallyLockResponse {
                        success: result.success,
                        error_info: result.error_info,
                        lock_info: None,
                        release_status: result.release_status,
                        cache_fence_stamp: None,
                    }))
                }
                Err(err) => Ok(Response::new(GenerallyLockResponse {
                    success: false,
                    error_info: Some(format!(
                        "can not force_unlock, resource: {0}, owner: {1}, err: {2}",
                        args.resource, args.owner, err
                    )),
                    lock_info: None,
                    ..Default::default()
                })),
            }
        })
    }

    pub(super) fn handle_un_lock<'a>(
        &'a self,
        request: Request<GenerallyLockRequest>,
    ) -> BoxFuture<'a, Result<Response<GenerallyLockResponse>, Status>> {
        Box::pin(async move {
            let request = request.into_inner();
            let args: LockRequest = match serde_json::from_str(&request.args) {
                Ok(args) => args,
                Err(err) => {
                    return Ok(Response::new(GenerallyLockResponse {
                        success: false,
                        error_info: Some(format!("can not decode args, err: {err}")),
                        lock_info: None,
                        ..Default::default()
                    }));
                }
            };

            let lock_client = self.get_lock_client()?;
            Ok(Response::new(release_lock(&lock_client, &args).await))
        })
    }

    pub(super) fn handle_lock<'a>(
        &'a self,
        request: Request<GenerallyLockRequest>,
    ) -> BoxFuture<'a, Result<Response<GenerallyLockResponse>, Status>> {
        Box::pin(async move {
            let signed_at = request_signed_timestamp(&request);
            #[cfg(feature = "e2e-test-hooks")]
            let request_id = super::e2e_rpc_delay::request_id(&request);
            let request = request.into_inner();
            // Parse the request to extract resource and owner
            let args: LockRequest = match serde_json::from_str(&request.args) {
                Ok(args) => args,
                Err(err) => {
                    return Ok(Response::new(GenerallyLockResponse {
                        success: false,
                        error_info: Some(format!("can not decode args, err: {err}")),
                        lock_info: None,
                        ..Default::default()
                    }));
                }
            };

            #[cfg(feature = "e2e-test-hooks")]
            super::e2e_rpc_delay::locks(super::e2e_rpc_delay::Method::Lock, std::slice::from_ref(&args), request_id.as_deref())
                .await;
            let lock_client = self.get_lock_client()?;
            Ok(Response::new(acquire_lock_for_request(&lock_client, &args, signed_at).await))
        })
    }

    pub(super) fn handle_lock_batch<'a>(
        &'a self,
        request: Request<BatchGenerallyLockRequest>,
    ) -> BoxFuture<'a, Result<Response<BatchGenerallyLockResponse>, Status>> {
        Box::pin(async move {
            let entered = Instant::now();
            let signed_at = request_signed_timestamp(&request);
            #[cfg(feature = "e2e-test-hooks")]
            let request_id = super::e2e_rpc_delay::request_id(&request);
            let request = request.into_inner();
            let mut results = vec![lock_result_from_error("request was not processed"); request.args.len()];
            let mut valid_requests = Vec::with_capacity(request.args.len());
            let mut valid_indices = Vec::with_capacity(request.args.len());

            for (idx, arg) in request.args.iter().enumerate() {
                match serde_json::from_str::<LockRequest>(arg) {
                    Ok(args) => {
                        valid_requests.push(args);
                        valid_indices.push(idx);
                    }
                    Err(err) => {
                        results[idx] = GenerallyLockResult {
                            acquire_status: LockAcquireStatus::RejectedNoGrant.into(),
                            ..lock_result_from_error(format!("can not decode args, err: {err}"))
                        };
                    }
                }
            }

            if !valid_requests.is_empty() {
                #[cfg(feature = "e2e-test-hooks")]
                if valid_requests.len() == request.args.len() {
                    super::e2e_rpc_delay::locks(super::e2e_rpc_delay::Method::LockBatch, &valid_requests, request_id.as_deref())
                        .await;
                }
                let lock_client = self.get_lock_client()?;
                // The payload's wait budget also pays for decoding and handler admission.
                let wait = valid_requests
                    .iter()
                    .map(|request| request.acquire_timeout)
                    .max()
                    .unwrap_or_default();
                let deadline = entered.checked_add(wait).unwrap_or(entered);
                let batch_results = acquire_locks_batch_for_request(&lock_client, &valid_requests, deadline, signed_at).await;
                for (result_idx, outcome) in batch_results.into_iter().enumerate() {
                    if let Some(request_idx) = valid_indices.get(result_idx) {
                        results[*request_idx] = lock_result_from_acquire(outcome);
                    }
                }
            }

            Ok(Response::new(BatchGenerallyLockResponse { results }))
        })
    }

    pub(super) fn handle_un_lock_batch<'a>(
        &'a self,
        request: Request<BatchGenerallyLockRequest>,
    ) -> BoxFuture<'a, Result<Response<BatchGenerallyLockResponse>, Status>> {
        Box::pin(async move {
            let request = request.into_inner();
            let mut results = vec![lock_result_from_error("request was not processed"); request.args.len()];
            let mut valid_requests = Vec::with_capacity(request.args.len());
            let mut valid_indices = Vec::with_capacity(request.args.len());

            for (idx, arg) in request.args.iter().enumerate() {
                match serde_json::from_str::<LockRequest>(arg) {
                    Ok(args) => {
                        valid_requests.push(args);
                        valid_indices.push(idx);
                    }
                    Err(err) => {
                        results[idx] = lock_result_from_error(format!("can not decode args, err: {err}"));
                    }
                }
            }

            if !valid_requests.is_empty() {
                let lock_client = self.get_lock_client()?;
                let batch_results = release_locks_batch(&lock_client, &valid_requests).await;
                for (result_idx, result) in batch_results.into_iter().enumerate() {
                    if let Some(request_idx) = valid_indices.get(result_idx) {
                        results[*request_idx] = result;
                    }
                }
            }

            Ok(Response::new(BatchGenerallyLockResponse { results }))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{lock_result_from_acquire, lock_result_from_release};

    fn test_lock_id() -> rustfs_lock::LockId {
        rustfs_lock::LockRequest::new(rustfs_lock::ObjectKey::new("bucket", "object"), rustfs_lock::LockType::Exclusive, "owner")
            .lock_id
    }

    #[test]
    fn lock_result_from_release_reports_missing_lock() {
        let lock_id = test_lock_id();
        let result = lock_result_from_release(&lock_id, false);

        assert!(!result.success);
        assert_eq!(result.release_status, super::LockReleaseStatus::AlreadyAbsent as i32);
        assert!(result.lock_info.is_none());
        assert!(
            result
                .error_info
                .expect("missing release should include error")
                .contains("lock not found for release")
        );
    }

    #[test]
    fn batch_acquire_mapping_preserves_explicit_and_ambiguous_failures() {
        for (outcome, status) in [
            (
                rustfs_lock::BatchAcquireOutcome::RetryableNoGrant {
                    error: rustfs_lock::LockError::internal("lock conflict"),
                },
                super::LockAcquireStatus::RetryableNoGrant,
            ),
            (
                rustfs_lock::BatchAcquireOutcome::TerminalNoGrant {
                    error: rustfs_lock::LockError::internal("invalid request"),
                },
                super::LockAcquireStatus::RejectedNoGrant,
            ),
            (
                rustfs_lock::BatchAcquireOutcome::Ambiguous {
                    error: rustfs_lock::LockError::internal("legacy batch failed"),
                    cleanup_owned_by_client: false,
                },
                super::LockAcquireStatus::Unspecified,
            ),
        ] {
            let result = lock_result_from_acquire(outcome);
            assert!(!result.success);
            assert!(result.error_info.is_some());
            assert!(result.lock_info.is_none());
            assert_eq!(result.acquire_status, status as i32);
            assert_eq!(result.release_status, super::LockReleaseStatus::Unspecified as i32);
        }
    }

    #[test]
    fn batch_acquire_timeout_preserves_legacy_business_error_text() {
        let result = lock_result_from_acquire(rustfs_lock::BatchAcquireOutcome::RetryableNoGrant {
            error: rustfs_lock::LockError::timeout("bucket/object", std::time::Duration::from_millis(50)),
        });
        assert_eq!(result.error_info.as_deref(), Some("Lock acquisition timeout"));
        assert_eq!(result.acquire_status, super::LockAcquireStatus::RetryableNoGrant as i32);
    }

    #[test]
    fn batch_acquire_mapping_preserves_legacy_success() {
        let result = lock_result_from_acquire(rustfs_lock::BatchAcquireOutcome::Granted {
            lock_info: None,
            wait_time: std::time::Duration::ZERO,
            cache_fence_stamp: None,
        });
        assert!(result.success);
        assert!(result.error_info.is_none());
        assert_eq!(result.acquire_status, super::LockAcquireStatus::Unspecified as i32);
    }

    #[tokio::test]
    async fn batch_acquire_mapping_preserves_cache_fence_stamp() {
        use rustfs_lock::{CACHE_FENCE_SHARD_COUNT, CacheFenceStamp, LocalClient, LockClient, LockRequest, LockType, ObjectKey};
        use std::sync::Arc;
        use tokio::time::Instant;

        let client: Arc<dyn LockClient> = Arc::new(LocalClient::new());
        let request =
            LockRequest::new(ObjectKey::new("bucket", "cache-proof"), LockType::Shared, "reader").request_cache_fence_stamp();
        let outcome = client
            .acquire_locks_batch_until(std::slice::from_ref(&request), Instant::now() + std::time::Duration::from_secs(1))
            .await
            .into_iter()
            .next()
            .expect("one batch outcome");
        let result = lock_result_from_acquire(outcome);
        let encoded = result.cache_fence_stamp.expect("server response carries the voter stamp");
        let decoded = CacheFenceStamp::decode(&encoded).expect("server emits the current fixed-width stamp");
        assert!(usize::from(decoded.shard_index()) < CACHE_FENCE_SHARD_COUNT);
        assert_eq!(decoded.generation(), 0);
    }

    #[tokio::test]
    async fn release_lock_preserves_strict_failure_and_reports_authoritative_absence() {
        use rustfs_lock::{GlobalLockManager, LocalClient, LockClient, LockRequest, LockType, ObjectKey};
        use std::sync::Arc;

        let client: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(Arc::new(GlobalLockManager::new())));
        let request = LockRequest::new(ObjectKey::new("bucket", "release-result"), LockType::Exclusive, "owner");
        assert!(client.acquire_lock(&request).await.expect("acquire grant").success);

        let released = super::release_lock(&client, &request).await;
        assert!(released.success);
        assert!(released.error_info.is_none());
        assert_eq!(released.release_status, super::LockReleaseStatus::Released as i32);
        let absent = super::release_lock(&client, &request).await;
        assert!(!absent.success, "ordinary release remains strict");
        assert!(absent.error_info.is_some());
        assert_eq!(absent.release_status, super::LockReleaseStatus::AlreadyAbsent as i32);

        let successor = LockRequest::new(request.resource.clone(), LockType::Exclusive, "successor");
        assert!(client.acquire_lock(&successor).await.expect("acquire successor").success);
        let absent = super::release_lock(&client, &request).await;
        assert!(!absent.success);
        assert_eq!(absent.release_status, super::LockReleaseStatus::AlreadyAbsent as i32);
        assert!(
            client
                .check_status(&successor.lock_id)
                .await
                .expect("check successor")
                .is_some()
        );
        assert!(client.release(&successor.lock_id).await.expect("release successor"));
    }

    // B1 -- refresh_lock delegates to LocalClient::refresh for a held lock, returns
    //        success=true, and actually extends expires_at (inverts the "parse then drop" stub).
    #[tokio::test]
    async fn refresh_lock_delegates_to_lock_client_and_extends_entry() {
        use super::refresh_lock;
        use rustfs_lock::client::LockClient;
        use rustfs_lock::{LocalClient, LockRequest, LockStatus, LockType, ObjectKey};
        use std::sync::Arc;

        let client: Arc<dyn LockClient> = Arc::new(LocalClient::new());
        let req = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_ttl(std::time::Duration::from_secs(30));
        let acquired = client.acquire_lock(&req).await.expect("acquire");
        assert!(acquired.success, "precondition: lock acquired");

        let resp = refresh_lock(&client, &req).await;
        assert!(
            resp.success,
            "handle_refresh must delegate to lock_client.refresh and succeed for a held lock"
        );
        assert!(resp.error_info.is_none());

        let status = client.check_status(&req.lock_id).await.unwrap().expect("entry present");
        assert_eq!(status.status, LockStatus::Acquired, "refresh must extend the entry, keeping it Acquired");
    }

    // B2 -- refresh_lock reports a non-existent lock_id as success=false
    //        (feeds broadcast_refresh a real not_found signal; the stub's unconditional
    //         true would permanently mask lock loss).
    #[tokio::test]
    async fn refresh_lock_reports_missing_lock_as_failure() {
        use super::refresh_lock;
        use rustfs_lock::client::LockClient;
        use rustfs_lock::{LocalClient, LockRequest, LockType, ObjectKey};
        use std::sync::Arc;

        let client: Arc<dyn LockClient> = Arc::new(LocalClient::new());
        let req = LockRequest::new(ObjectKey::new("bucket", "ghost"), LockType::Exclusive, "owner");

        let resp = refresh_lock(&client, &req).await;
        assert!(
            !resp.success,
            "refresh of a non-existent lock must return success=false (not the stub's unconditional true)"
        );
    }

    #[tokio::test]
    async fn inbound_lock_reclaims_orphaned_old_incarnation_and_rejects_late_retired_request() {
        use super::{acquire_lock_for_request_at, refresh_lock};
        use rustfs_lock::client::LockClient;
        use rustfs_lock::{GlobalLockManager, LocalClient, LockRequest, LockType, ObjectKey};
        use std::sync::Arc;
        use std::time::Duration;

        let client: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(Arc::new(GlobalLockManager::new())));
        let owner = format!("node3-restarted-{}:9000", uuid::Uuid::new_v4());
        let old_epoch = uuid::Uuid::new_v4();
        let new_epoch = uuid::Uuid::new_v4();
        let key = ObjectKey::new("bucket", "publication.lock");

        // Peer n3 acquires an exclusive lock under old_epoch before crashing.
        let old_req = LockRequest::new(key.clone(), LockType::Exclusive, &owner)
            .with_owner_incarnation(old_epoch)
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        let old_resp = acquire_lock_for_request_at(&client, &old_req, Some(1000), 1000).await;
        assert!(old_resp.success, "initial old_epoch lock should succeed");

        // Unverified inbound Lock RPC with a different incarnation must NOT retire old_epoch
        // purely from wall-clock timestamps.
        let unverified_new_req = LockRequest::new(key.clone(), LockType::Exclusive, &owner)
            .with_owner_incarnation(new_epoch)
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        let unverified_resp = acquire_lock_for_request_at(&client, &unverified_new_req, Some(1005), 1005).await;
        assert!(
            !unverified_resp.success,
            "unverified inbound timestamp must not reclaim live old_epoch guard"
        );
        assert!(
            client
                .check_status(&old_req.lock_id)
                .await
                .expect("check old status after unverified attempt")
                .is_some(),
            "old_epoch guard must remain held until authenticated boot-epoch transition"
        );

        // Authenticated boot-epoch transition promotes new_epoch and reclaims old_epoch's guard.
        let retired_active = rustfs_lock::client::local::promote_authenticated_owner_incarnation(&owner, new_epoch);
        assert_eq!(retired_active, Some(old_epoch));
        let (reclaimed, retired) = rustfs_lock::client::local::reclaim_stale_local_guards_for_authenticated_incarnation(
            &owner,
            new_epoch,
            retired_active,
        )
        .await;
        assert_eq!(reclaimed, 1);
        assert_eq!(retired, vec![old_epoch]);

        let new_req = LockRequest::new(key, LockType::Exclusive, &owner)
            .with_owner_incarnation(new_epoch)
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        let new_resp = acquire_lock_for_request_at(&client, &new_req, Some(1005), 1005).await;
        assert!(
            new_resp.success,
            "new_epoch inbound lock must succeed immediately after authenticated boot-epoch reclaim"
        );
        assert!(
            client
                .check_status(&old_req.lock_id)
                .await
                .expect("check old status")
                .is_none(),
            "old_epoch guard must be removed"
        );

        // Late delayed inbound Lock / Refresh RPC carrying the retired old_epoch must be rejected
        // and must NOT disturb new_epoch.
        let late_req = LockRequest::new(ObjectKey::new("bucket", "late-after-restart"), LockType::Exclusive, &owner)
            .with_owner_incarnation(old_epoch)
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        let late_resp = acquire_lock_for_request_at(&client, &late_req, Some(1006), 1006).await;
        assert!(!late_resp.success, "late request carrying retired old_epoch must be rejected");
        let late_refresh = refresh_lock(&client, &late_req).await;
        assert!(!late_refresh.success, "late refresh carrying retired old_epoch must fail closed");
        assert!(
            client
                .check_status(&new_req.lock_id)
                .await
                .expect("check new status")
                .is_some(),
            "late retired request must never disturb new_epoch's active guard"
        );

        assert!(client.release(&new_req.lock_id).await.expect("release new_req"));
    }

    #[tokio::test]
    async fn inbound_lock_batch_reclaims_orphaned_old_incarnation_before_acquire() {
        use super::{acquire_lock_for_request_at, acquire_locks_batch_for_request_at};
        use rustfs_lock::client::LockClient;
        use rustfs_lock::{BatchAcquireOutcome, GlobalLockManager, LocalClient, LockRequest, LockType, ObjectKey};
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::time::Instant;

        let client: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(Arc::new(GlobalLockManager::new())));
        let owner = format!("node3-batch-restart-{}:9000", uuid::Uuid::new_v4());
        let old_epoch = uuid::Uuid::new_v4();
        let new_epoch = uuid::Uuid::new_v4();

        let key_a = ObjectKey::new("bucket", "batch-key-a");
        let key_b = ObjectKey::new("bucket", "batch-key-b");
        let orphan_req = LockRequest::new(key_a.clone(), LockType::Exclusive, &owner)
            .with_owner_incarnation(old_epoch)
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        assert!(
            acquire_lock_for_request_at(&client, &orphan_req, Some(2000), 2000)
                .await
                .success
        );

        // Simulate authenticated retirement clearing the active incarnation before the async
        // shard sweep runs: the restarted peer's first inbound LockBatch discovers & reclaims
        // the orphaned old_epoch guard synchronously before acquiring the batch.
        rustfs_lock::retire_local_owner_incarnation(&owner, old_epoch);

        let batch = vec![
            LockRequest::new(key_a, LockType::Exclusive, &owner)
                .with_owner_incarnation(new_epoch)
                .with_ttl(Duration::from_secs(30))
                .with_acquire_timeout(Duration::from_millis(50)),
            LockRequest::new(key_b, LockType::Exclusive, &owner)
                .with_owner_incarnation(new_epoch)
                .with_ttl(Duration::from_secs(30))
                .with_acquire_timeout(Duration::from_millis(50)),
        ];
        let outcomes =
            acquire_locks_batch_for_request_at(&client, &batch, Instant::now() + Duration::from_millis(200), Some(2005), 2005)
                .await;
        assert_eq!(outcomes.len(), 2);
        assert!(matches!(outcomes[0], BatchAcquireOutcome::Granted { .. }));
        assert!(matches!(outcomes[1], BatchAcquireOutcome::Granted { .. }));
        assert!(
            client
                .check_status(&orphan_req.lock_id)
                .await
                .expect("check orphan")
                .is_none()
        );

        for req in &batch {
            assert!(client.release(&req.lock_id).await.expect("release batch lock"));
        }
    }

    #[tokio::test]
    async fn unseen_old_epoch_refresh_unlock_and_unlock_batch_never_reclaim_active_new_epoch() {
        use super::{acquire_lock_for_request_at, refresh_lock, release_lock, release_locks_batch};
        use rustfs_lock::client::LockClient;
        use rustfs_lock::{GlobalLockManager, LocalClient, LockRequest, LockType, ObjectKey};
        use std::sync::Arc;
        use std::time::Duration;

        let client: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(Arc::new(GlobalLockManager::new())));
        let owner = format!("node4-live-{}:9000", uuid::Uuid::new_v4());
        let new_epoch = uuid::Uuid::new_v4();
        let unseen_old_epoch = uuid::Uuid::new_v4();
        let key = ObjectKey::new("bucket", "live-new-epoch.lock");

        // First observation is `new_epoch` at t=T with no preexisting old guards.
        let new_req = LockRequest::new(key.clone(), LockType::Exclusive, &owner)
            .with_owner_incarnation(new_epoch)
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        let new_resp = acquire_lock_for_request_at(&client, &new_req, Some(5000), 5000).await;
        assert!(new_resp.success, "initial new_epoch lock should succeed");

        // Delayed Refresh, Unlock, and UnlockBatch carrying an unseen old_epoch must NEVER
        // promote old_epoch or reclaim new_epoch's active guard.
        let old_refresh = LockRequest::new(key.clone(), LockType::Exclusive, &owner).with_owner_incarnation(unseen_old_epoch);
        assert!(!refresh_lock(&client, &old_refresh).await.success);

        let old_unlock = LockRequest::new(key.clone(), LockType::Exclusive, &owner).with_owner_incarnation(unseen_old_epoch);
        let unlock_resp = release_lock(&client, &old_unlock).await;
        assert!(!unlock_resp.success);
        assert_eq!(unlock_resp.release_status, super::LockReleaseStatus::AlreadyAbsent as i32);

        let old_unlock_batch =
            LockRequest::new(key.clone(), LockType::Exclusive, &owner).with_owner_incarnation(unseen_old_epoch);
        let batch_unlock_res = release_locks_batch(&client, std::slice::from_ref(&old_unlock_batch)).await;
        assert_eq!(batch_unlock_res.len(), 1);
        assert!(!batch_unlock_res[0].success);
        assert_eq!(batch_unlock_res[0].release_status, super::LockReleaseStatus::AlreadyAbsent as i32);

        // Delayed Lock carrying unseen old_epoch at t=T (equal seconds), t=T+1 (later seconds),
        // or missing signed_at (`None`) must also leave new_epoch active and its guard intact.
        for (label, signed_at, now_secs) in [
            ("equal timestamp t=T", Some(5000), 5000),
            ("later timestamp t=T+1", Some(5001), 5001),
            ("missing timestamp", None, 5001),
        ] {
            let old_lock = LockRequest::new(key.clone(), LockType::Exclusive, &owner)
                .with_owner_incarnation(unseen_old_epoch)
                .with_ttl(Duration::from_secs(30))
                .with_acquire_timeout(Duration::from_millis(20));
            let resp = acquire_lock_for_request_at(&client, &old_lock, signed_at, now_secs).await;
            assert!(!resp.success, "{label} must not reclaim new_epoch's active guard");
        }

        assert!(
            !rustfs_lock::client::local::is_local_owner_incarnation_retired(&owner, new_epoch),
            "new_epoch must never be retired by unseen old_epoch RPCs"
        );
        assert!(
            client
                .check_status(&new_req.lock_id)
                .await
                .expect("check new_epoch status")
                .is_some(),
            "new_epoch's active guard must remain intact"
        );
        assert!(
            refresh_lock(&client, &new_req).await.success,
            "new_epoch must still be able to refresh its live guard"
        );
        let contender = LockRequest::new(key, LockType::Exclusive, "other-peer:9000")
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(20));
        assert!(
            !acquire_lock_for_request_at(&client, &contender, Some(5001), 5001)
                .await
                .success,
            "key must remain exclusively held by new_epoch"
        );

        assert!(client.release(&new_req.lock_id).await.expect("release new_req"));
    }

    #[tokio::test(start_paused = true)]
    async fn stale_signed_lock_and_batch_after_tombstone_window_rejected_fail_closed() {
        use super::{acquire_lock_for_request_at, acquire_locks_batch_for_request_at, release_lock};
        use rustfs_lock::client::LockClient;
        use rustfs_lock::{BatchAcquireOutcome, GlobalLockManager, LocalClient, LockRequest, LockType, ObjectKey};
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::time::Instant;

        let client: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(Arc::new(GlobalLockManager::new())));
        let key = ObjectKey::new("jepsen", "stale-signed-after-tombstone");
        let signed_at = 10_000_i64;
        let late_single = LockRequest::new(key.clone(), LockType::Exclusive, "peer-n4")
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        let late_batch = LockRequest::new(key.clone(), LockType::Shared, "peer-n4")
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));

        // Speculative cancellation tombstones arrive at t=signed_at, then advance paused time
        // past CANCELLED_LOCK_TOMBSTONE_TTL so the local tombstones expire and are pruned.
        assert!(!release_lock(&client, &late_single).await.success);
        assert!(!release_lock(&client, &late_batch).await.success);
        tokio::time::advance(rustfs_lock::client::local::CANCELLED_LOCK_TOMBSTONE_TTL + Duration::from_secs(5)).await;
        tokio::task::yield_now().await;

        // Even after tombstones expire, a delayed Lock / LockBatch carrying a stale signed_at
        // — both inside http_auth's 300s SIGNATURE_VALID_DURATION (200s old) and past the 330s
        // tombstone TTL (335s old), as well as excessive forward skew (+151s) — must be rejected
        // fail-closed without installing an orphan lease.
        for (label, now_secs) in [
            ("stale inside 300s auth window (200s old)", signed_at + 200),
            ("stale past 330s tombstone TTL (335s old)", signed_at + 335),
            ("excessive forward clock skew (+151s)", signed_at - 151),
        ] {
            let single_resp = acquire_lock_for_request_at(&client, &late_single, Some(signed_at), now_secs).await;
            assert!(!single_resp.success, "{label}: single Lock must fail closed");
            assert!(
                single_resp
                    .error_info
                    .as_deref()
                    .is_some_and(|err| err.contains("signature timestamp")),
                "{label}: expected signature timestamp rejection, got {:?}",
                single_resp.error_info
            );

            let batch_outcomes = acquire_locks_batch_for_request_at(
                &client,
                std::slice::from_ref(&late_batch),
                Instant::now() + Duration::from_millis(100),
                Some(signed_at),
                now_secs,
            )
            .await;
            assert_eq!(batch_outcomes.len(), 1);
            assert!(
                matches!(batch_outcomes[0], BatchAcquireOutcome::TerminalNoGrant { .. }),
                "{label}: LockBatch must return TerminalNoGrant"
            );
            let wire_result = super::lock_result_from_acquire(batch_outcomes.into_iter().next().expect("batch outcome"));
            assert!(!wire_result.success);
            assert_eq!(wire_result.acquire_status, super::LockAcquireStatus::RejectedNoGrant as i32);
            assert!(
                client.list_lock_leases().await.is_empty(),
                "{label}: rejected request must never install an orphan lease"
            );
        }

        // Freshly signed Lock RPC succeeds normally on the same resource.
        let fresh_now = signed_at + 335;
        let fresh = LockRequest::new(key, LockType::Exclusive, "peer-n4")
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        let fresh_resp = acquire_lock_for_request_at(&client, &fresh, Some(fresh_now), fresh_now).await;
        assert!(fresh_resp.success, "freshly signed Lock RPC must succeed");
        assert!(client.release(&fresh.lock_id).await.expect("release fresh lock"));
    }

    #[tokio::test]
    async fn release_lock_tombstones_late_arriving_single_and_batch_acquires() {
        use super::{acquire_lock_for_request, acquire_locks_batch_for_request, release_lock};
        use rustfs_lock::client::LockClient;
        use rustfs_lock::{BatchAcquireOutcome, GlobalLockManager, LocalClient, LockRequest, LockType, ObjectKey};
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::time::Instant;

        let client: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(Arc::new(GlobalLockManager::new())));
        let key = ObjectKey::new("jepsen", "coh-late-rpc");
        let late_single = LockRequest::new(key.clone(), LockType::Exclusive, "peer-n4")
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        let late_batch = LockRequest::new(key.clone(), LockType::Shared, "peer-n4")
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));

        // Speculative unlock arrives before retransmitted Lock / LockBatch frames.
        let single_unlock = release_lock(&client, &late_single).await;
        assert!(!single_unlock.success);
        assert_eq!(single_unlock.release_status, super::LockReleaseStatus::AlreadyAbsent as i32);
        let batch_unlock = release_lock(&client, &late_batch).await;
        assert!(!batch_unlock.success);
        assert_eq!(batch_unlock.release_status, super::LockReleaseStatus::AlreadyAbsent as i32);

        // Late retransmitted single Lock RPC must be rejected without installing a zombie lock.
        let single_resp = acquire_lock_for_request(&client, &late_single, None).await;
        assert!(!single_resp.success);
        assert!(
            single_resp
                .error_info
                .as_deref()
                .is_some_and(|err| err.contains("already cancelled"))
        );

        // Late retransmitted LockBatch RPC must return TerminalNoGrant -> RejectedNoGrant.
        let batch_outcomes = acquire_locks_batch_for_request(
            &client,
            std::slice::from_ref(&late_batch),
            Instant::now() + Duration::from_millis(100),
            None,
        )
        .await;
        assert_eq!(batch_outcomes.len(), 1);
        assert!(matches!(batch_outcomes[0], BatchAcquireOutcome::TerminalNoGrant { .. }));
        let wire_result = super::lock_result_from_acquire(batch_outcomes.into_iter().next().expect("batch outcome"));
        assert!(!wire_result.success);
        assert_eq!(wire_result.acquire_status, super::LockAcquireStatus::RejectedNoGrant as i32);
        assert!(client.list_lock_leases().await.is_empty());

        // Fresh LockRequest with a new LockId on the same resource succeeds immediately.
        let fresh = LockRequest::new(key, LockType::Exclusive, "peer-n4")
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        let fresh_resp = acquire_lock_for_request(&client, &fresh, None).await;
        assert!(fresh_resp.success);
        assert!(client.release(&fresh.lock_id).await.expect("release fresh lock"));
    }
}
