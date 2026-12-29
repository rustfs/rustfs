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
use crate::storage::rpc::encode_msgpack_map;
use crate::storage::storage_api::rpc_consumer::node_service::contract::admin::StorageAdminApi;
use crate::storage::storage_api::rpc_consumer::node_service::{get_local_server_property, supports_revisioned_writes};
use crate::storage::storage_api::runtime_sources_consumer::runtime_sources;
use bytes::Bytes;
use futures::future::BoxFuture;
use rustfs_madmin::health::{
    get_cpus, get_mem_info, get_os_info, get_partitions, get_proc_info, get_sys_config, get_sys_errors, get_sys_services,
};
use rustfs_madmin::net::get_net_info;
use rustfs_protos::proto_gen::node_service::*;
use tonic::{Request, Response, Status};

impl NodeService {
    pub(super) fn handle_get_proc_info<'a>(
        &'a self,
        _request: Request<GetProcInfoRequest>,
    ) -> BoxFuture<'a, Result<Response<GetProcInfoResponse>, Status>> {
        Box::pin(async move {
            let addr = runtime_sources::current_local_node_name().await;
            let info = get_proc_info(&addr);
            match encode_msgpack_map(&info) {
                Ok(buf) => Ok(Response::new(GetProcInfoResponse {
                    success: true,
                    proc_info: buf.into(),
                    error_info: None,
                })),
                Err(err) => Ok(Response::new(GetProcInfoResponse {
                    success: false,
                    proc_info: Bytes::new(),
                    error_info: Some(err.to_string()),
                })),
            }
        })
    }

    pub(super) fn handle_get_mem_info<'a>(
        &'a self,
        _request: Request<GetMemInfoRequest>,
    ) -> BoxFuture<'a, Result<Response<GetMemInfoResponse>, Status>> {
        Box::pin(async move {
            let addr = runtime_sources::current_local_node_name().await;
            let info = get_mem_info(&addr);
            match encode_msgpack_map(&info) {
                Ok(buf) => Ok(Response::new(GetMemInfoResponse {
                    success: true,
                    mem_info: buf.into(),
                    error_info: None,
                })),
                Err(err) => Ok(Response::new(GetMemInfoResponse {
                    success: false,
                    mem_info: Bytes::new(),
                    error_info: Some(err.to_string()),
                })),
            }
        })
    }

    pub(super) fn handle_get_sys_errors<'a>(
        &'a self,
        _request: Request<GetSysErrorsRequest>,
    ) -> BoxFuture<'a, Result<Response<GetSysErrorsResponse>, Status>> {
        Box::pin(async move {
            let addr = runtime_sources::current_local_node_name().await;
            let info = get_sys_errors(&addr);
            match encode_msgpack_map(&info) {
                Ok(buf) => Ok(Response::new(GetSysErrorsResponse {
                    success: true,
                    sys_errors: buf.into(),
                    error_info: None,
                })),
                Err(err) => Ok(Response::new(GetSysErrorsResponse {
                    success: false,
                    sys_errors: Bytes::new(),
                    error_info: Some(err.to_string()),
                })),
            }
        })
    }

    pub(super) fn handle_get_sys_config<'a>(
        &'a self,
        _request: Request<GetSysConfigRequest>,
    ) -> BoxFuture<'a, Result<Response<GetSysConfigResponse>, Status>> {
        Box::pin(async move {
            let addr = runtime_sources::current_local_node_name().await;
            let info = get_sys_config(&addr);
            match encode_msgpack_map(&info) {
                Ok(buf) => Ok(Response::new(GetSysConfigResponse {
                    success: true,
                    sys_config: buf.into(),
                    error_info: None,
                })),
                Err(err) => Ok(Response::new(GetSysConfigResponse {
                    success: false,
                    sys_config: Bytes::new(),
                    error_info: Some(err.to_string()),
                })),
            }
        })
    }

    pub(super) fn handle_get_se_linux_info<'a>(
        &'a self,
        _request: Request<GetSeLinuxInfoRequest>,
    ) -> BoxFuture<'a, Result<Response<GetSeLinuxInfoResponse>, Status>> {
        Box::pin(async move {
            let addr = runtime_sources::current_local_node_name().await;
            let info = get_sys_services(&addr);
            match encode_msgpack_map(&info) {
                Ok(buf) => Ok(Response::new(GetSeLinuxInfoResponse {
                    success: true,
                    sys_services: buf.into(),
                    error_info: None,
                })),
                Err(err) => Ok(Response::new(GetSeLinuxInfoResponse {
                    success: false,
                    sys_services: Bytes::new(),
                    error_info: Some(err.to_string()),
                })),
            }
        })
    }

    pub(super) fn handle_get_os_info<'a>(
        &'a self,
        _request: Request<GetOsInfoRequest>,
    ) -> BoxFuture<'a, Result<Response<GetOsInfoResponse>, Status>> {
        Box::pin(async move {
            let os_info = get_os_info();
            match encode_msgpack_map(&os_info) {
                Ok(buf) => Ok(Response::new(GetOsInfoResponse {
                    success: true,
                    os_info: buf.into(),
                    error_info: None,
                })),
                Err(err) => Ok(Response::new(GetOsInfoResponse {
                    success: false,
                    os_info: Bytes::new(),
                    error_info: Some(err.to_string()),
                })),
            }
        })
    }

    pub(super) fn handle_get_partitions<'a>(
        &'a self,
        _request: Request<GetPartitionsRequest>,
    ) -> BoxFuture<'a, Result<Response<GetPartitionsResponse>, Status>> {
        Box::pin(async move {
            let partitions = get_partitions();
            match encode_msgpack_map(&partitions) {
                Ok(buf) => Ok(Response::new(GetPartitionsResponse {
                    success: true,
                    partitions: buf.into(),
                    error_info: None,
                })),
                Err(err) => Ok(Response::new(GetPartitionsResponse {
                    success: false,
                    partitions: Bytes::new(),
                    error_info: Some(err.to_string()),
                })),
            }
        })
    }

    pub(super) fn handle_get_net_info<'a>(
        &'a self,
        _request: Request<GetNetInfoRequest>,
    ) -> BoxFuture<'a, Result<Response<GetNetInfoResponse>, Status>> {
        Box::pin(async move {
            let addr = runtime_sources::current_local_node_name().await;
            let info = get_net_info(&addr, "");
            match encode_msgpack_map(&info) {
                Ok(buf) => Ok(Response::new(GetNetInfoResponse {
                    success: true,
                    net_info: buf.into(),
                    error_info: None,
                })),
                Err(err) => Ok(Response::new(GetNetInfoResponse {
                    success: false,
                    net_info: Bytes::new(),
                    error_info: Some(err.to_string()),
                })),
            }
        })
    }

    pub(super) fn handle_get_cpus<'a>(
        &'a self,
        _request: Request<GetCpusRequest>,
    ) -> BoxFuture<'a, Result<Response<GetCpusResponse>, Status>> {
        Box::pin(async move {
            let info = get_cpus();
            match encode_msgpack_map(&info) {
                Ok(buf) => Ok(Response::new(GetCpusResponse {
                    success: true,
                    cpus: buf.into(),
                    error_info: None,
                })),
                Err(err) => Ok(Response::new(GetCpusResponse {
                    success: false,
                    cpus: Bytes::new(),
                    error_info: Some(err.to_string()),
                })),
            }
        })
    }

    pub(super) fn handle_server_info<'a>(
        &'a self,
        request: Request<ServerInfoRequest>,
    ) -> BoxFuture<'a, Result<Response<ServerInfoResponse>, Status>> {
        Box::pin(async move {
            if request.into_inner().admin_v5_capabilities_only {
                let capabilities = self.server_ctx.as_ref().and_then(|slot| {
                    let store = slot.installed_object_store()?;
                    let mut capabilities = slot.admin_v5_peer_capabilities.get()?.clone();
                    if !supports_revisioned_writes(&store) {
                        capabilities.methods.retain(|method| method != "ImportServerLicense");
                    }
                    if slot.kms_reload_handler().is_none() {
                        capabilities.methods.retain(|method| method != "ReloadKms");
                    }
                    Some(capabilities)
                });
                return Ok(Response::new(ServerInfoResponse {
                    success: capabilities.is_some(),
                    admin_v5_capabilities: capabilities,
                    ..Default::default()
                }));
            }
            let info = get_local_server_property().await;
            match encode_msgpack_map(&info) {
                Ok(buf) => Ok(Response::new(ServerInfoResponse {
                    success: true,
                    server_properties: buf.into(),
                    error_info: None,
                    admin_v5_capabilities: None,
                })),
                Err(err) => Ok(Response::new(ServerInfoResponse {
                    success: false,
                    server_properties: Bytes::new(),
                    error_info: Some(err.to_string()),
                    admin_v5_capabilities: None,
                })),
            }
        })
    }

    pub(super) fn handle_local_storage_info<'a>(
        &'a self,
        request: Request<LocalStorageInfoRequest>,
    ) -> BoxFuture<'a, Result<Response<LocalStorageInfoResponse>, Status>> {
        Box::pin(async move {
            let Some(store) = self.resolve_object_store() else {
                return Ok(Response::new(LocalStorageInfoResponse {
                    success: false,
                    storage_info: Bytes::new(),
                    error_info: Some("errServerNotInitialized".to_string()),
                    error_code: Some(ControlPlaneErrorCode::ControlPlaneErrorNotInitialized as i32),
                }));
            };

            Ok(Response::new(local_storage_info_response(store.as_ref(), request.into_inner()).await))
        })
    }
}

fn local_storage_info_response<'a, S>(store: &'a S, request: LocalStorageInfoRequest) -> BoxFuture<'a, LocalStorageInfoResponse>
where
    S: StorageAdminApi<StorageInfo = rustfs_madmin::StorageInfo> + Sync,
{
    Box::pin(async move {
        let info = store.local_storage_info_with_metrics(request.metrics).await;
        match encode_msgpack_map(&info) {
            Ok(buf) => LocalStorageInfoResponse {
                error_code: None,
                success: true,
                storage_info: buf.into(),
                error_info: None,
            },
            Err(err) => LocalStorageInfoResponse {
                error_code: None,
                success: false,
                storage_info: Bytes::new(),
                error_info: Some(err.to_string()),
            },
        }
    })
}

#[cfg(test)]
mod tests {
    use super::{LocalStorageInfoRequest, StorageAdminApi, local_storage_info_response};
    use crate::storage::rpc::encode_msgpack_map;
    use crate::storage::storage_api::contract::admin::DiskSetSelector;
    use rmp_serde::Deserializer;
    use serde::Deserialize;
    use std::io::Cursor;
    use std::sync::atomic::{AtomicU8, Ordering};

    #[derive(Debug, Default)]
    struct MetricsInventory {
        requested_metrics: AtomicU8,
    }

    #[async_trait::async_trait]
    impl StorageAdminApi for MetricsInventory {
        type BackendInfo = ();
        type StorageInfo = rustfs_madmin::StorageInfo;
        type Disk = ();
        type Error = std::io::Error;

        async fn backend_info(&self) {}

        async fn storage_info(&self) -> Self::StorageInfo {
            panic!("local inventory RPC must not query cluster inventory")
        }

        async fn local_storage_info(&self) -> Self::StorageInfo {
            panic!("RPC must forward its metrics flag")
        }

        async fn local_storage_info_with_metrics(&self, include_metrics: bool) -> Self::StorageInfo {
            self.requested_metrics.store(u8::from(include_metrics), Ordering::SeqCst);
            rustfs_madmin::StorageInfo {
                disks: vec![rustfs_madmin::Disk {
                    endpoint: "/disk".to_string(),
                    metrics: include_metrics.then(rustfs_madmin::DiskMetrics::default),
                    ..Default::default()
                }],
                ..Default::default()
            }
        }

        async fn disk_set_inventory(&self, _selector: DiskSetSelector) -> Result<Vec<Option<Self::Disk>>, Self::Error> {
            panic!("RPC must use the local storage inventory owner")
        }

        fn set_drive_counts(&self) -> Vec<usize> {
            Vec::new()
        }
    }

    #[tokio::test]
    async fn local_storage_info_rpc_preserves_metrics_request_flag() {
        let store = MetricsInventory::default();
        for include_metrics in [false, true] {
            store.requested_metrics.store(2, Ordering::SeqCst);
            let response = local_storage_info_response(
                &store,
                LocalStorageInfoRequest {
                    metrics: include_metrics,
                },
            )
            .await;
            assert!(response.success);
            assert_eq!(store.requested_metrics.load(Ordering::SeqCst), u8::from(include_metrics));
            let decoded: rustfs_madmin::StorageInfo =
                rmp_serde::from_slice(&response.storage_info).expect("local inventory RPC response must decode");
            assert_eq!(decoded.disks[0].endpoint, "/disk");
            assert_eq!(decoded.disks[0].metrics.is_some(), include_metrics);
        }
    }

    #[test]
    fn local_storage_info_rpc_payload_uses_msgpack_map_encoding() {
        let info = rustfs_madmin::StorageInfo {
            disks: Vec::new(),
            backend: rustfs_madmin::BackendInfo {
                backend_type: rustfs_madmin::BackendByte::Erasure,
                standard_sc_data: vec![2, 2],
                total_sets: vec![1, 1],
                drives_per_set: vec![4, 4],
                ..Default::default()
            },
            ..Default::default()
        };

        let encoded = encode_msgpack_map(&info).expect("storage info should serialize");
        assert_eq!(encoded.first().copied(), Some(0x82));

        let mut decoder = Deserializer::new(Cursor::new(encoded));
        let decoded: rustfs_madmin::StorageInfo = Deserialize::deserialize(&mut decoder).expect("storage info should decode");
        assert_eq!(decoded.backend.drives_per_set, vec![4, 4]);
        assert_eq!(decoded.backend.total_sets, vec![1, 1]);
    }
}
