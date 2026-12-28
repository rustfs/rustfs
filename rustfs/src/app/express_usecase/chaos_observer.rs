// Copyright 2026 RustFS Team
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

//! Private evidence for an isolated S3Chaos CHAOS-01 fixture.

use super::*;
use serde_json::{Value, json};
use std::path::PathBuf;
use tokio::io::AsyncWriteExt;

pub(crate) fn is_append_reset_key(key: &str) -> bool {
    let Some((run_id, variant)) = key.strip_prefix("chaos01/run-").and_then(|name| name.rsplit_once('-')) else {
        return false;
    };
    matches!(variant, "0.bin" | "1.bin") && uuid::Uuid::parse_str(run_id).is_ok()
}

pub(super) struct Probe {
    dir: PathBuf,
    bucket: String,
    key: String,
}

fn unavailable() -> ExpressError {
    ExpressError::ServiceUnavailable("Cannot establish CHAOS-01 append evidence".into())
}

impl Probe {
    pub(super) fn new(bucket: &str, key: &str) -> Option<Self> {
        if !bucket.starts_with("s3c-run") || !bucket.ends_with("--x-s3") || !is_append_reset_key(key) {
            return None;
        }
        let dir = PathBuf::from(std::env::var_os("RUSTFS_EXPRESS_CHAOS_TRACE_DIR")?);
        dir.is_absolute().then(|| Self {
            dir,
            bucket: bucket.into(),
            key: key.into(),
        })
    }

    async fn emit(&self, mut event: Value) -> Result<(), ExpressError> {
        // Never use any request field as a path. A torn write fails validation.
        event["bucket"] = json!(self.bucket);
        event["key"] = json!(self.key);
        let path = self.dir.join(format!("{}.json", Uuid::new_v4()));
        let mut file = tokio::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path)
            .await
            .map_err(|_| unavailable())?;
        file.write_all(event.to_string().as_bytes())
            .await
            .map_err(|_| unavailable())?;
        file.sync_data().await.map_err(|_| unavailable())
    }

    pub(super) async fn sealed(
        &self,
        id: &DirectoryEncryptionIdentity,
        nonce: &[u8],
        algorithm: DirectorySseAlgorithm,
        offset: u64,
    ) -> Result<(), ExpressError> {
        let variant = match algorithm {
            DirectorySseAlgorithm::Aes256 => "sse-s3",
            DirectorySseAlgorithm::AwsKms => "sse-kms",
        };
        // Hash only the actual nonce. Mixing in the attempt ID would hide nonce reuse.
        self.emit(json!({
            "event":"seal", "bucketInstanceId":id.bucket_instance_id, "objectId":id.object_id,
            "attemptId":id.attempt_id, "segmentId":id.segment_id, "offsetBytes":offset,
            "encryptionVariant":variant, "nonceOrKeyFingerprint":faster_hex::hex_string(&Sha256::digest(nonce)),
        }))
        .await
    }

    pub(super) async fn healed(
        &self,
        bucket: Uuid,
        object: Uuid,
        offset: u64,
        base: Uuid,
        attempt: Uuid,
    ) -> Result<(), ExpressError> {
        self.emit(json!({
            "event":"deepHeal","bucketInstanceId":bucket,"objectId":object,"offsetBytes":offset,
            "baseAttemptId":base,"attemptId":attempt,
        }))
        .await
    }

    pub(super) async fn checkpoint(
        &self,
        store: &Arc<ECStore>,
        bucket_id: Uuid,
        result: &CommandResult,
    ) -> Result<(), ExpressError> {
        let CommandResult::ObjectCommitted {
            object_id,
            etag,
            logical_size,
            ..
        } = result
        else {
            return Err(unavailable());
        };
        let Checkpoint::Loaded(state, _) = load_state(store, None).await? else {
            return Err(unavailable());
        };
        let bucket = active_bucket(&state, &self.bucket)?;
        let object = bucket.objects.get(&self.key).ok_or_else(unavailable)?;
        if bucket.bucket_instance_id != bucket_id
            || object.object_id != *object_id
            || object.etag != *etag
            || object.logical_size != *logical_size
        {
            return Err(unavailable());
        }
        let remaining = chaos_staging::count_staging_shards(store, bucket_id, object).await?;
        let attempts = object.segments.iter().map(|s| s.attempt_id).collect::<Vec<_>>();
        self.emit(json!({
            "event":"checkpoint","bucketInstanceId":bucket_id,"objectId":object.object_id,
            "rawEtag":object.etag,"logicalSize":object.logical_size,"committedAttemptIds":attempts,
            "stagingShardsRemaining":remaining,
        }))
        .await
    }
}

pub(crate) fn observe_incomplete_append(bucket: &str, key: &str, offset: u64, declared: u64, received: u64) {
    let Some(probe) = Probe::new(bucket, key) else { return };
    // The transport can cancel the handler immediately after a socket error.
    // The reader requires this positive record even if every later append succeeds.
    tokio::spawn(async move {
        probe
            .emit(json!({"event":"incomplete","offsetBytes":offset,"declaredBytes":declared,"receivedBytes":received}))
            .await
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn append_reset_fingerprint_tracks_nonce_reuse_across_attempt_ids() {
        let dir = tempfile::tempdir().unwrap();
        let probe = Probe {
            dir: dir.path().into(),
            bucket: "test".into(),
            key: "chaos01/task".into(),
        };
        let mut id = DirectoryEncryptionIdentity {
            bucket_instance_id: Uuid::new_v4(),
            object_id: Uuid::new_v4(),
            segment_id: 1,
            attempt_id: Uuid::new_v4(),
            format_version: DirectoryEncryptionIdentity::FORMAT_WRAPPED,
        };
        for _ in 0..2 {
            probe
                .sealed(&id, &[123; 12], DirectorySseAlgorithm::Aes256, 4096)
                .await
                .unwrap();
            id.attempt_id = Uuid::new_v4();
        }
        let mut files = tokio::fs::read_dir(dir.path()).await.unwrap();
        let mut events = Vec::new();
        while let Some(file) = files.next_entry().await.unwrap() {
            let bytes = tokio::fs::read(file.path()).await.unwrap();
            events.push(serde_json::from_slice::<Value>(&bytes).unwrap());
        }
        assert_eq!(events.len(), 2);
        assert_ne!(events[0]["attemptId"], events[1]["attemptId"]);
        for event in events {
            assert_eq!(event["nonceOrKeyFingerprint"], faster_hex::hex_string(&Sha256::digest([123; 12])));
            assert!(event.get("nonce").is_none());
        }
    }
}
