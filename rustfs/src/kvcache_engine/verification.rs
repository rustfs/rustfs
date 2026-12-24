// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Bounded owner-side verification. Neither hop transports the stored value.

use super::*;
use rustfs_kvcache::{KvResult, MAX_KEY_LEN};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest as _, Sha256};
use tokio::sync::{Semaphore, TryAcquireError};
use tokio_util::task::AbortOnDropHandle;

#[cfg(test)]
mod tests;

pub(super) const MAX_CONCURRENT_READS: usize = 4;
const MAX_VALUE_BYTES: u64 = 256 << 20;
// Even a full key consisting entirely of JSON control escapes fits.
const MAX_FRAME_BYTES: usize = 8 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct VerifyRequest {
    entry: KeyRequest,
    scope: [u8; 32],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct VerifyReply {
    scope: [u8; 32],
    result: ReadVerification,
}

fn unavailable() -> EngineError {
    EngineError::Unavailable("KV read verification unavailable".into())
}

// PeerCall authenticates the outer bucket, incarnation and engine. Bind both
// directions to the same configuration, placement and literal key as well.
fn scope(bucket: &BucketContext, entry: &KeyRequest) -> EngineResult<[u8; 32]> {
    let mut binding = bucket.binding.clone();
    binding.config.sort_all_objects();
    let encoded = serde_json::to_vec(&(
        "rustfs-kv-verify-read-v1",
        &bucket.bucket,
        bucket.incarnation.to_be_bytes(),
        binding,
        entry,
    ))
    .map_err(|_| unavailable())?;
    Ok(Sha256::digest(encoded).into())
}

fn decode<T: DeserializeOwned + Serialize>(frame: Bytes) -> EngineResult<T> {
    if frame.len() > MAX_FRAME_BYTES {
        return Err(unavailable());
    }
    let (header, payload) = wire::decode::<T>(frame.clone()).map_err(|_| unavailable())?;
    // Require the header-only form produced by this private operation. In
    // particular, serde's positional struct and unit-enum aliases are not replies.
    if !payload.is_empty() || wire::encode(&header, &[])? != frame {
        return Err(unavailable());
    }
    Ok(header)
}

fn verify_reply(frame: Bytes, expected: [u8; 32]) -> EngineResult<ReadVerification> {
    let reply: VerifyReply = decode(frame)?;
    if reply.scope != expected || matches!(reply.result, ReadVerification::Readable(bytes) if bytes > MAX_VALUE_BYTES) {
        return Err(unavailable());
    }
    Ok(reply.result)
}

async fn bounded_read(
    slots: &Arc<Semaphore>,
    cancellation: CancellationToken,
    read: impl FnOnce(&CancellationToken) -> KvResult<Option<u64>> + Send + 'static,
) -> EngineResult<ReadVerification> {
    let permit = match slots.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(TryAcquireError::NoPermits) => return Ok(ReadVerification::Exhausted),
        Err(TryAcquireError::Closed) => return Err(unavailable()),
    };
    let _cancel_on_drop = cancellation.clone().drop_guard();
    let task = AbortOnDropHandle::new(tokio::task::spawn_blocking(move || {
        // A cancelled caller cannot release capacity ahead of a running disk read.
        let _permit = permit;
        if cancellation.is_cancelled() {
            return Err(unavailable());
        }
        let result = read(&cancellation);
        if cancellation.is_cancelled() {
            return Err(unavailable());
        }
        match result {
            Ok(Some(bytes)) if bytes <= MAX_VALUE_BYTES => Ok(ReadVerification::Readable(bytes)),
            Ok(None) => Ok(ReadVerification::Missing),
            Err(KvError::ValueTooLarge { .. }) => Ok(ReadVerification::Exhausted),
            _ => Err(unavailable()),
        }
    }));
    tokio::time::timeout(PEER_TIMEOUT, task)
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())?
}

impl KvCacheEngine {
    pub(super) async fn verify_read(&self, bucket: &BucketContext, key: &str) -> EngineResult<ReadVerification> {
        if !(1..=MAX_KEY_LEN).contains(&key.len()) {
            return Err(EngineError::InvalidRequest("invalid KV key length".into()));
        }
        Ok(self.verify_entry(bucket, self.key_request(key), None).await?.result)
    }

    pub(super) async fn verify_peer_read(&self, bucket: &BucketContext, body: Bytes) -> EngineResult<Bytes> {
        let request: VerifyRequest = decode(body)?;
        let reply = self.verify_entry(bucket, request.entry, Some(request.scope)).await?;
        wire::encode(&reply, &[])
    }

    async fn verify_entry(
        &self,
        bucket: &BucketContext,
        entry: KeyRequest,
        peer_scope: Option<[u8; 32]>,
    ) -> EngineResult<VerifyReply> {
        let state = self.bucket(bucket)?;
        let attached = Arc::clone(&state.context.read());
        if attached.as_ref() != bucket
            || bucket.incarnation == 0
            || bucket.binding.engine.as_str() != KV_CACHE_ENGINE
            || !(1..=MAX_KEY_LEN).contains(&entry.key.len())
        {
            return Err(unavailable());
        }
        let view = self.environment.placement();
        let owner = view.owner(entry.key.as_bytes()).ok_or_else(unavailable)?;
        let local = owner.node == self.environment.node();
        if entry.view != view.version || (peer_scope.is_some() && !local) {
            return Err(EngineError::StalePlacement {
                client: entry.view,
                current: view.version,
            });
        }
        let scope = scope(bucket, &entry)?;
        if !view.is_online(&owner.node) || peer_scope.is_some_and(|expected| expected != scope) {
            return Err(unavailable());
        }
        let result = if local {
            let store = state.store.clone();
            bounded_read(&self.verification_slots, state.maintenance.child_token(), move |cancel| {
                store.verify_read(&entry.key, MAX_VALUE_BYTES, || cancel.is_cancelled())
            })
            .await?
        } else {
            let body = wire::encode(&VerifyRequest { entry, scope }, &[])?;
            let reply = self
                .forward(bucket, owner.node.clone(), wire::PEER_VERIFY_READ, body)
                .await
                .map_err(|_| unavailable())?;
            verify_reply(reply, scope)?
        };
        let current = self.environment.placement();
        if view.version != current.version {
            return Err(EngineError::StalePlacement {
                client: view.version,
                current: current.version,
            });
        }
        if !current.is_online(&owner.node) || !Arc::ptr_eq(&attached, &self.bucket(bucket)?.context.read()) {
            return Err(unavailable());
        }
        Ok(VerifyReply { scope, result })
    }
}
