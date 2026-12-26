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

use super::{LocalMutationTarget, NodeService};
use crate::storage::storage_api::rpc_consumer::node_service::contract::bucket::{
    BucketOptions, DeleteBucketOptions, MakeBucketOptions,
};
use crate::storage::storage_api::rpc_consumer::node_service::{
    DiskError, Error as StorageError, StoragePeerS3ClientExt as _, decode_heal_bucket_rpc_options, reload_bucket_metadata,
    remove_bucket_metadata_if_absent,
};
use futures::future::BoxFuture;
use rustfs_protos::proto_gen::node_service::*;
use tonic::{Request, Response, Status};
use tracing::debug;
use uuid::Uuid;

impl NodeService {
    pub(super) fn handle_delete_bucket_metadata<'a>(
        &'a self,
        request: Request<DeleteBucketMetadataRequest>,
    ) -> BoxFuture<'a, Result<Response<DeleteBucketMetadataResponse>, Status>> {
        Box::pin(async move {
            let request = request.into_inner();
            let bucket = request.bucket;
            if bucket.is_empty() {
                return Ok(Response::new(DeleteBucketMetadataResponse {
                    success: false,
                    error_info: Some("bucket name is missing".to_string()),
                }));
            }

            // Drop the bucket's cached metadata only if the namespace is still
            // absent. A delayed delete notification must not erase metadata for a
            // same-name bucket that has already been recreated.
            let Some(store) = self.resolve_object_store() else {
                return Ok(Response::new(DeleteBucketMetadataResponse {
                    success: false,
                    error_info: Some("errServerNotInitialized".to_string()),
                }));
            };
            match remove_bucket_metadata_if_absent(store, &bucket).await {
                Ok(_) => Ok(Response::new(DeleteBucketMetadataResponse {
                    success: true,
                    error_info: None,
                })),
                Err(err) => Ok(Response::new(DeleteBucketMetadataResponse {
                    success: false,
                    error_info: Some(err.to_string()),
                })),
            }
        })
    }

    pub(super) fn handle_load_bucket_metadata<'a>(
        &'a self,
        request: Request<LoadBucketMetadataRequest>,
    ) -> BoxFuture<'a, Result<Response<LoadBucketMetadataResponse>, Status>> {
        Box::pin(async move {
            let request = request.into_inner();
            let scanner_maintenance_change = request.scanner_maintenance_change;
            let bucket = request.bucket;
            if bucket.is_empty() {
                return Ok(Response::new(LoadBucketMetadataResponse {
                    error_code: None,
                    success: false,
                    error_info: Some("bucket name is missing".to_string()),
                }));
            }

            let Some(store) = self.resolve_object_store() else {
                return Ok(Response::new(LoadBucketMetadataResponse {
                    success: false,
                    error_info: Some("errServerNotInitialized".to_string()),
                    error_code: Some(ControlPlaneErrorCode::ControlPlaneErrorNotInitialized as i32),
                }));
            };

            match reload_bucket_metadata(store.clone(), &bucket).await {
                Ok(()) => {
                    if scanner_maintenance_change {
                        rustfs_scanner::record_scanner_maintenance_change(&bucket);
                    }
                    // A table bucket's enablement activates its catalog only after every node
                    // has finished the ordinary-bucket writes it admitted before the marker.
                    if let Err(err) = crate::storage::authorization::drain_ordinary_bucket_writers_after_reload(
                        &store,
                        &bucket,
                        crate::storage::storage_api::get_lock_acquire_timeout(),
                    )
                    .await
                    {
                        return Ok(Response::new(LoadBucketMetadataResponse {
                            error_code: None,
                            success: false,
                            error_info: Some(err.to_string()),
                        }));
                    }
                    Ok(Response::new(LoadBucketMetadataResponse {
                        error_code: None,
                        success: true,
                        error_info: None,
                    }))
                }
                Err(err) => Ok(Response::new(LoadBucketMetadataResponse {
                    error_code: None,
                    success: false,
                    error_info: Some(err.to_string()),
                })),
            }
        })
    }

    pub(super) fn handle_delete_bucket<'a>(
        &'a self,
        request: Request<DeleteBucketRequest>,
    ) -> BoxFuture<'a, Result<Response<DeleteBucketResponse>, Status>> {
        Box::pin(async move {
            debug!("delete bucket");

            let request = request.into_inner();
            let options = if request.options.is_empty() {
                DeleteBucketOptions::default()
            } else {
                match serde_json::from_str::<DeleteBucketOptions>(&request.options) {
                    Ok(options) => options,
                    Err(err) => {
                        return Ok(Response::new(DeleteBucketResponse {
                            success: false,
                            error: Some(DiskError::other(format!("decode DeleteBucketOptions failed: {err}")).into()),
                        }));
                    }
                }
            };
            match self.local_peer.delete_bucket(&request.bucket, &options).await {
                Ok(_) => Ok(Response::new(DeleteBucketResponse {
                    success: true,
                    error: None,
                })),
                Err(err) => Ok(Response::new(DeleteBucketResponse {
                    success: false,
                    error: Some(err.into()),
                })),
            }
        })
    }

    pub(super) fn handle_get_bucket_info<'a>(
        &'a self,
        request: Request<GetBucketInfoRequest>,
    ) -> BoxFuture<'a, Result<Response<GetBucketInfoResponse>, Status>> {
        Box::pin(async move {
            debug!("get bucket info");

            let request = request.into_inner();
            let options = match serde_json::from_str::<BucketOptions>(&request.options) {
                Ok(options) => options,
                Err(err) => {
                    return Ok(Response::new(GetBucketInfoResponse {
                        success: false,
                        bucket_info: String::new(),
                        error: Some(DiskError::other(format!("decode BucketOptions failed: {err}")).into()),
                    }));
                }
            };
            match self.local_peer.get_bucket_info(&request.bucket, &options).await {
                Ok(bucket_info) => {
                    let bucket_info = match serde_json::to_string(&bucket_info) {
                        Ok(bucket_info) => bucket_info,
                        Err(err) => {
                            return Ok(Response::new(GetBucketInfoResponse {
                                success: false,
                                bucket_info: String::new(),
                                error: Some(DiskError::other(format!("encode data failed: {err}")).into()),
                            }));
                        }
                    };

                    Ok(Response::new(GetBucketInfoResponse {
                        success: true,
                        bucket_info,
                        error: None,
                    }))
                }

                Err(err) => Ok(Response::new(GetBucketInfoResponse {
                    success: false,
                    bucket_info: String::new(),
                    error: Some(err.into()),
                })),
            }
        })
    }

    pub(super) fn handle_make_bucket<'a>(
        &'a self,
        request: Request<MakeBucketRequest>,
    ) -> BoxFuture<'a, Result<Response<MakeBucketResponse>, Status>> {
        Box::pin(async move {
            debug!("make bucket");

            let request = request.into_inner();
            let options = match serde_json::from_str::<MakeBucketOptions>(&request.options) {
                Ok(options) => options,
                Err(err) => {
                    return Ok(Response::new(MakeBucketResponse {
                        success: false,
                        error: Some(DiskError::other(format!("decode MakeBucketOptions failed: {err}")).into()),
                    }));
                }
            };
            match self.local_peer.make_bucket(&request.name, &options).await {
                Ok(_) => Ok(Response::new(MakeBucketResponse {
                    success: true,
                    error: None,
                })),
                Err(err) => Ok(Response::new(MakeBucketResponse {
                    success: false,
                    error: Some(err.into()),
                })),
            }
        })
    }

    pub(super) fn handle_list_bucket<'a>(
        &'a self,
        request: Request<ListBucketRequest>,
    ) -> BoxFuture<'a, Result<Response<ListBucketResponse>, Status>> {
        Box::pin(async move {
            debug!("list bucket");

            let request = request.into_inner();
            let options = match serde_json::from_str::<BucketOptions>(&request.options) {
                Ok(options) => options,
                Err(err) => {
                    return Ok(Response::new(ListBucketResponse {
                        success: false,
                        bucket_infos: Vec::new(),
                        error: Some(DiskError::other(format!("decode BucketOptions failed: {err}")).into()),
                    }));
                }
            };
            match self.local_peer.list_bucket(&options).await {
                Ok(bucket_infos) => match encode_bucket_infos(&bucket_infos) {
                    Ok(bucket_infos) => Ok(Response::new(ListBucketResponse {
                        success: true,
                        bucket_infos,
                        error: None,
                    })),
                    Err(err) => Ok(Response::new(ListBucketResponse {
                        success: false,
                        bucket_infos: Vec::new(),
                        error: Some(err.into()),
                    })),
                },

                Err(err) => Ok(Response::new(ListBucketResponse {
                    success: false,
                    bucket_infos: Vec::new(),
                    error: Some(err.into()),
                })),
            }
        })
    }

    pub(super) fn handle_heal_bucket<'a>(
        &'a self,
        request: Request<HealBucketRequest>,
    ) -> BoxFuture<'a, Result<Response<HealBucketResponse>, Status>> {
        Box::pin(async move {
            debug!("heal bucket");
            let request = request.into_inner();
            let (options, fenced_pools, lifecycle_writer) = match decode_heal_bucket_rpc_options(&request.options) {
                Ok(options) => options,
                Err(err) => {
                    return Ok(Response::new(HealBucketResponse {
                        success: false,
                        error: Some(DiskError::other(format!("decode HealOpts failed: {err}")).into()),
                    }));
                }
            };

            let result = if request.bucket_incarnation_id.is_empty() {
                if lifecycle_writer {
                    return Err(Status::invalid_argument(
                        "only an incarnation-bound bucket heal can run under the coordinator's lifecycle writer",
                    ));
                }
                self.local_peer
                    .heal_bucket_with_fence(&request.bucket, &options, &fenced_pools)
                    .await
            } else {
                let expected = Uuid::from_slice(&request.bucket_incarnation_id)
                    .ok()
                    .filter(|id| !id.is_nil())
                    .ok_or_else(|| Status::invalid_argument("bucket incarnation must be a non-nil UUID"))?;
                let LocalMutationTarget::Ready(store) = self.local_mutation_target() else {
                    return Err(Status::failed_precondition("bucket heal requires a ready storage instance"));
                };
                // Under the coordinator's lifecycle writer, asking for the lifecycle lock
                // here would wait behind it: validate the local incarnation only.
                store
                    .heal_local_bucket_at_incarnation(
                        &request.bucket,
                        expected,
                        &options,
                        fenced_pools,
                        self.local_peer.pools.clone(),
                        lifecycle_writer,
                    )
                    .await
                    .map_err(incarnation_heal_error)
            };
            match result {
                Ok(_) => Ok(Response::new(HealBucketResponse {
                    success: true,
                    error: None,
                })),

                Err(err) => Ok(Response::new(HealBucketResponse {
                    success: false,
                    error: Some(err.into()),
                })),
            }
        })
    }
}

fn incarnation_heal_error(error: StorageError) -> DiskError {
    // A restarting peer may lack read quorum for the incarnation or be waiting
    // for pool metadata recovery. Preserve the retry signal across the RPC.
    match error {
        StorageError::InsufficientReadQuorum(_, _) | StorageError::ErasureReadQuorum => DiskError::ErasureReadQuorum,
        StorageError::SlowDown | StorageError::TooManyOpenFiles => DiskError::TooManyOpenFiles,
        other => DiskError::other(other.to_string()),
    }
}

fn encode_bucket_infos<T: serde::Serialize>(bucket_infos: &[T]) -> Result<Vec<String>, DiskError> {
    bucket_infos
        .iter()
        .enumerate()
        .map(|(index, bucket_info)| {
            serde_json::to_string(bucket_info)
                .map_err(|err| DiskError::other(format!("encode BucketInfo entry {index} failed: {err}")))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{DiskError, StorageError, encode_bucket_infos, incarnation_heal_error};
    use crate::storage::storage_api::rpc_consumer::node_service::contract::bucket::BucketInfo;
    use serde::ser::{Error as SerError, Serializer};

    fn round_trip_heal_error(error: StorageError) -> DiskError {
        let wire = rustfs_protos::proto_gen::node_service::Error::from(incarnation_heal_error(error));
        wire.into()
    }

    #[test]
    fn incarnation_heal_preserves_read_quorum_and_busy_errors_on_the_wire() {
        for error in [
            StorageError::InsufficientReadQuorum(".rustfs.sys".into(), "buckets/test/.bucket-incarnation".into()),
            StorageError::ErasureReadQuorum,
        ] {
            assert_eq!(round_trip_heal_error(error), DiskError::ErasureReadQuorum);
        }
        for error in [StorageError::TooManyOpenFiles, StorageError::SlowDown] {
            assert_eq!(round_trip_heal_error(error), DiskError::TooManyOpenFiles);
        }
    }

    #[test]
    fn incarnation_heal_keeps_identity_failures_and_untyped_errors_distinct_from_busy() {
        for error in [
            StorageError::BucketNotFound("retired".into()),
            StorageError::PreconditionFailed,
            StorageError::FileCorrupt,
            StorageError::other(StorageError::TooManyOpenFiles.to_string()),
        ] {
            assert!(matches!(round_trip_heal_error(error), DiskError::Io(_)));
        }
    }

    struct FailingBucketInfo;

    impl serde::Serialize for FailingBucketInfo {
        fn serialize<S: Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
            Err(S::Error::custom("injected serialization failure"))
        }
    }

    #[test]
    fn encode_bucket_infos_serializes_valid_entries_and_fails_closed_on_error() {
        let valid = vec![BucketInfo {
            name: "alpha".to_string(),
            created: None,
            deleted: None,
            versioning: false,
            object_locking: false,
        }];
        let encoded = encode_bucket_infos(&valid).expect("valid bucket list should serialize");
        assert_eq!(encoded.len(), 1);
        let roundtrip: BucketInfo = serde_json::from_str(&encoded[0]).expect("encoded entry must deserialize");
        assert_eq!(roundtrip.name, "alpha");

        let err = encode_bucket_infos(&[FailingBucketInfo]).expect_err("serialization error must fail closed");
        let msg = err.to_string();
        assert!(msg.contains("entry 0"), "error must identify failing index: {msg}");
    }
}
