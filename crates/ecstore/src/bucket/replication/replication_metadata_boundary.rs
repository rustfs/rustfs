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

use std::sync::Arc;

pub(crate) use crate::bucket::metadata::{BucketMetadata, load_bucket_metadata_parse_with_presence};
use crate::bucket::metadata_sys;
pub(crate) use crate::bucket::metadata_sys::{
    capture_commit_metadata_snapshot_for_options_in, get_cached_bucket_incarnation_id_in,
};
use crate::disk::{BUCKET_META_PREFIX, RUSTFS_META_BUCKET};
use crate::runtime::instance::InstanceContext;
use rustfs_gateway_types::persistence::PersistedReplicationConfiguration;
use rustfs_utils::path::path_join_buf;
use time::OffsetDateTime;

use super::replication_error_boundary::{Error, Result};
use super::replication_target_boundary::BucketTargets;
#[cfg(test)]
pub(crate) use crate::bucket::metadata_sys::{
    bucket_metadata_sys_of, init_bucket_metadata_sys, set_bucket_metadata_in, test_support,
};

pub(crate) type ReplicationInstanceContext = InstanceContext;

const REPLICATION_DIR: &str = ".replication";
const RESYNC_FILE_NAME: &str = "resync.bin";

pub(crate) struct ReplicationMetadataStore;

impl ReplicationMetadataStore {
    pub(crate) const MRF_REPLICATION_FILE: &'static str = "config/replication/mrf.bin";
    pub(crate) const MRF_REPLICATION_RECOVERY_LOCK: &'static str = "config/replication/mrf.bin.recovery";
    pub(crate) const MRF_REPLICATION_REPLAY_STAMP: &'static str = "config/replication/mrf.bin.replay";
    pub(crate) const FORCE_DELETE_REPLICATION_FILE: &'static str = "config/replication/force-delete.bin";
    pub(crate) const FORCE_DELETE_REPLICATION_TRANSACTION_LOCK: &'static str = "config/replication/force-delete.bin.transaction";

    pub(crate) async fn replication_config(bucket: &str) -> Result<(PersistedReplicationConfiguration, OffsetDateTime)> {
        metadata_sys::get_replication_config(bucket).await
    }

    /// The ARNs of the bucket's persisted replication targets, read from the
    /// bucket metadata (loaded from disk when not cached) rather than the
    /// target client cache, which can be empty while targets sync. No
    /// persisted targets reads as an empty set.
    pub(crate) async fn persisted_bucket_target_arns(bucket: &str) -> Result<std::collections::HashSet<String>> {
        let targets = Self::persisted_bucket_targets(bucket).await?;
        Ok(targets.targets.into_iter().map(|target| target.arn).collect())
    }

    /// The definitions behind [`Self::persisted_bucket_target_arns`].
    pub(crate) async fn persisted_bucket_targets(bucket: &str) -> Result<BucketTargets> {
        match metadata_sys::get_bucket_targets_config(bucket).await {
            Ok(targets) => Ok(targets),
            Err(Error::ConfigNotFound) => Ok(BucketTargets::default()),
            Err(err) => Err(err),
        }
    }

    pub(crate) async fn optional_replication_config(bucket: &str) -> Result<Option<PersistedReplicationConfiguration>> {
        let config = match Self::replication_config(bucket).await {
            Ok((config, _)) => Some(config),
            Err(err) => {
                if err != Error::ConfigNotFound {
                    return Err(err);
                }
                None
            }
        };
        Ok(config)
    }

    pub(crate) async fn delete_metadata(bucket: &str) -> Result<Arc<BucketMetadata>> {
        let sys = metadata_sys::get_bucket_metadata_sys()?;
        let sys = sys.read().await;
        Ok(sys.get_config(bucket).await?.0)
    }

    pub(crate) async fn delete_metadata_in(ctx: &ReplicationInstanceContext, bucket: &str) -> Result<Arc<BucketMetadata>> {
        let sys = ctx
            .bucket_metadata_sys()
            .ok_or_else(|| Error::other("request instance bucket metadata system is not initialized"))?;
        let sys = sys.read().await;
        Ok(sys.get_config(bucket).await?.0)
    }

    pub(crate) fn rustfs_meta_bucket() -> &'static str {
        RUSTFS_META_BUCKET
    }

    pub(crate) fn resync_lock_key(bucket: &str, arn: &str) -> String {
        format!("{REPLICATION_DIR}/{bucket}/{arn}")
    }

    pub(crate) fn resync_admission_lock_key(bucket: &str) -> String {
        format!("{REPLICATION_DIR}/{bucket}/admission.lock")
    }

    pub(crate) fn bucket_resync_dir_path(bucket: &str) -> String {
        path_join_buf(&[BUCKET_META_PREFIX, bucket, REPLICATION_DIR])
    }

    pub(crate) fn bucket_resync_file_path(bucket: &str) -> String {
        let resync_dir_path = Self::bucket_resync_dir_path(bucket);
        path_join_buf(&[&resync_dir_path, RESYNC_FILE_NAME])
    }

    pub(crate) fn batch_result_path(bucket: &str, reset_id: &str, before: Option<time::OffsetDateTime>) -> Option<String> {
        let id = uuid::Uuid::parse_str(reset_id.strip_prefix("batch-")?).ok()?;
        let cutoff = before?.unix_timestamp_nanos();
        Some(path_join_buf(&[
            &Self::bucket_resync_dir_path(bucket),
            "jobs",
            &format!("{id}-{cutoff}.bin"),
        ]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replication_metadata_paths_match_existing_layout() {
        assert_eq!(
            ReplicationMetadataStore::resync_lock_key("bucket-a", "arn-a"),
            ".replication/bucket-a/arn-a"
        );
        assert_eq!(
            ReplicationMetadataStore::resync_admission_lock_key("bucket-a"),
            ".replication/bucket-a/admission.lock"
        );
        assert_eq!(
            ReplicationMetadataStore::bucket_resync_dir_path("bucket-a"),
            "buckets/bucket-a/.replication"
        );
        assert_eq!(
            ReplicationMetadataStore::bucket_resync_file_path("bucket-a"),
            "buckets/bucket-a/.replication/resync.bin"
        );
        assert_eq!(ReplicationMetadataStore::MRF_REPLICATION_FILE, "config/replication/mrf.bin");
        assert_eq!(
            ReplicationMetadataStore::MRF_REPLICATION_RECOVERY_LOCK,
            "config/replication/mrf.bin.recovery"
        );
        assert_eq!(
            ReplicationMetadataStore::MRF_REPLICATION_REPLAY_STAMP,
            "config/replication/mrf.bin.replay"
        );
        assert_eq!(
            ReplicationMetadataStore::FORCE_DELETE_REPLICATION_FILE,
            "config/replication/force-delete.bin"
        );
        assert_eq!(
            ReplicationMetadataStore::FORCE_DELETE_REPLICATION_TRANSACTION_LOCK,
            "config/replication/force-delete.bin.transaction"
        );
    }
}
