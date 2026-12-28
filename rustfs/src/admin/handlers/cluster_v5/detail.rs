// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Full, read-only views. The default resources and their page/section
//! selectors keep independent contracts. A detail request has no selectors.

use super::*;
use crate::admin::handlers::{cluster_snapshot, system};
use crate::admin::runtime_sources::current_app_context;
use rustfs_s3_types::s3_error;

pub(in crate::admin::handlers) const CAPABILITIES: &str = "/rustfs/admin/v5/runtimeCapabilities";
pub(in crate::admin::handlers) const SNAPSHOT: &str = "/rustfs/admin/v5/clusterSnapshot?view=DETAIL";
pub(in crate::admin::handlers) const EXTENSIONS: &str = "/rustfs/admin/v5/extensions?view=DETAIL";

pub(in crate::admin::handlers) fn requested(req: &AdminRequest) -> S3Result<bool> {
    if req.uri().query() != Some("view=DETAIL") {
        return Ok(false);
    }
    if req.method() != http::Method::GET {
        return Err(s3_error!(MethodNotAllowed));
    }
    if !req.body_is_known_empty() {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(true)
}

// Several detail collectors read the running instance.
// Refuse to return their results across a reload or to a different instance.
fn current(req: &AdminRequest) -> S3Result<Arc<AppContext>> {
    let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    if !current_app_context().is_some_and(|active| Arc::ptr_eq(&app, &active)) {
        return Err(s3_error!(ServiceUnavailable));
    }
    Ok(app)
}

pub(in crate::admin::handlers) fn require_enabled(req: &AdminRequest, methods: &[&str]) -> S3Result<()> {
    if req
        .disabled_v5_methods
        .as_deref()
        .unwrap_or_default()
        .iter()
        .any(|disabled| methods.contains(&disabled.as_str()))
    {
        return Err(s3_error!(NotImplemented));
    }
    Ok(())
}

pub(in crate::admin::handlers) async fn running<T>(
    req: &AdminRequest,
    app: &Arc<AppContext>,
    read: impl Future<Output = S3Result<T>>,
) -> S3Result<T> {
    if !Arc::ptr_eq(app, &current(req)?) {
        return Err(s3_error!(ServiceUnavailable));
    }
    let store = app.object_store();
    if store.id.is_nil() {
        return Err(s3_error!(ServiceUnavailable));
    }
    let generation = store.topology_generation();
    let result = timeout(SECTION_TIMEOUT, read)
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))??;
    if !Arc::ptr_eq(app, &current(req)?) || store.topology_generation() != generation || !Arc::ptr_eq(&store, &app.object_store())
    {
        return Err(s3_error!(ServiceUnavailable));
    }
    Ok(result)
}

pub(super) async fn system(req: &AdminRequest, storage: bool) -> S3Result<AdminResponse> {
    let action = if storage {
        AdminAction::StorageInfoAdminAction
    } else {
        AdminAction::ServerInfoAdminAction
    };
    let app = authorize(req, action).await?;
    let usecase = DefaultAdminUsecase::from_context(app.clone());
    running(req, &app, system::detail_response(&usecase, storage)).await
}

pub(in crate::admin::handlers) const SNAPSHOT_METHODS: &[&str] = &["GetCluster", "GetStorage", "GetDataUsage"];

// Both the full snapshot and the extension catalog embed live storage
// readiness and cluster-wide usage counters, even without any bucket names.
pub(in crate::admin::handlers) async fn require_snapshot_data_access(req: &AdminRequest, app: &Arc<AppContext>) -> S3Result<()> {
    for action in [AdminAction::StorageInfoAdminAction, AdminAction::DataUsageInfoAdminAction] {
        if !Arc::ptr_eq(app, &authorize(req, action).await?) {
            return Err(s3_error!(ServiceUnavailable));
        }
    }
    Ok(())
}

async fn snapshot_access(req: &AdminRequest) -> S3Result<Arc<AppContext>> {
    require_enabled(req, SNAPSHOT_METHODS)?;
    let app = authorize(req, AdminAction::ServerInfoAdminAction).await?;
    require_snapshot_data_access(req, &app).await?;
    Ok(app)
}

pub(super) async fn snapshot(req: &AdminRequest) -> S3Result<AdminResponse> {
    let app = snapshot_access(req).await?;
    let usecase = DefaultAdminUsecase::from_context(app.clone());
    let (raw, endpoint) = running(req, &app, async {
        Ok((
            usecase.execute_collect_cluster_read_only_snapshot().await,
            crate::runtime_sources::current_local_node_name().await,
        ))
    })
    .await?;
    let snapshot = raw.map(|value| {
        let mut view = cluster_snapshot::ClusterSnapshotView::from_snapshot(value, endpoint);
        view.runtime_capabilities_path = CAPABILITIES.into();
        view.extensions_catalog_path = EXTENSIONS.into();
        view
    });
    owned_json_response(StatusCode::OK, &cluster_snapshot::ClusterSnapshotResponse { snapshot })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use http::Method;

    #[test]
    fn details_are_explicit_bodyless_reads_with_current_discovery_links() {
        for path in [SNAPSHOT, EXTENSIONS] {
            assert!(requested(&TestRequest::new(Method::GET, path).build()).unwrap());
            assert!(requested(&TestRequest::new(Method::POST, path).build()).is_err());
            assert!(requested(&TestRequest::new(Method::GET, path).body(b"{}".to_vec()).build()).is_err());
        }
        for path in [SNAPSHOT, EXTENSIONS, CAPABILITIES] {
            assert!(path.starts_with("/rustfs/admin/v5/"));
        }
        for suffix in [
            "",
            "?sections=system",
            "?view=DETAIL&sections=usage",
            "?view=DETAIL&view=DETAIL",
            "?view=detail",
        ] {
            assert!(
                !requested(&TestRequest::new(Method::GET, format!("/rustfs/admin/v5/clusterSnapshot{suffix}")).build()).unwrap()
            );
        }
    }

    #[tokio::test]
    async fn snapshot_preserves_each_section_gate() {
        for method in ["GetCluster", "GetStorage", "GetDataUsage"] {
            let mut req = TestRequest::new(Method::GET, SNAPSHOT).build();
            req.disabled_v5_methods = Some(vec![method.to_owned()].into());
            let error = snapshot_access(&req).await.err().unwrap();
            assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::NotImplemented);
        }
    }

    #[test]
    fn details_do_not_reattach_disabled_resources() {
        let mut req = TestRequest::new(Method::GET, SNAPSHOT).build();
        for method in [
            "GetCluster",
            "GetStorage",
            "GetDataUsage",
            "GetBackgroundHeal",
            "GetRuntimeCapabilities",
        ] {
            req.disabled_v5_methods = Some(vec![method.to_owned()].into());
            assert!(require_enabled(&req, &[method]).is_err());
            assert!(require_enabled(&req, &["Unrelated"]).is_ok());
        }
    }

    #[test]
    #[serial_test::serial]
    fn detail_views_cannot_return_production_data_without_authentication() {
        crate::app::gating_test_env::run_large_stack_test("anonymous-detail-views", || async {
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            let slot = crate::storage::authorization::tests::fixture::server_context(store);
            use crate::admin::handlers::{
                heal_summary_v5::GetHealSummaryV5Handler,
                health_report_v5::GetHealthReportV5Handler,
                plugins_instances::reads_v5::ListExtensionsV5Handler,
                replication::{GetReplicationMetricsV5Handler, ListReplicationFailuresV5Handler},
                scanner_v5::GetScannerV5Handler,
                usage_v5::GetDataUsageV5Handler,
            };
            let routes: [(&str, &dyn Operation); 10] = [
                ("cluster", &GetClusterV5Handler),
                ("storage", &GetStorageV5Handler),
                ("clusterSnapshot", &GetClusterSnapshotV5Handler),
                ("extensions", &ListExtensionsV5Handler),
                ("healSummary", &GetHealSummaryV5Handler),
                ("healthReport", &GetHealthReportV5Handler),
                ("scanner", &GetScannerV5Handler),
                ("dataUsage", &GetDataUsageV5Handler),
                ("replicationMetrics", &GetReplicationMetricsV5Handler),
                ("replicationFailures", &ListReplicationFailuresV5Handler),
            ];
            for (route, handler) in routes {
                let selector = if route.starts_with("replication") {
                    "bucket=photos&"
                } else {
                    ""
                };
                let req = TestRequest::new(Method::GET, format!("/rustfs/admin/v5/{route}?{selector}view=DETAIL"))
                    .extension(slot.clone())
                    .build();
                let expected = if route.starts_with("replication") {
                    S3ErrorCode::AccessDenied
                } else {
                    S3ErrorCode::InvalidRequest
                };
                let err = handler.call(req, Params::new()).await.expect_err("anonymous detail request");
                assert_eq!(err.code(), &expected, "{route}");
            }
        });
    }

    #[test]
    #[serial_test::serial]
    fn snapshot_and_catalog_require_all_three_read_permissions() {
        use crate::admin::handlers::plugins_instances::reads_v5::{ListExtensionsV5Handler, ListPluginsV5Handler};
        use crate::admin::runtime_sources::ServerContextSlot;
        use crate::app::gating_test_env::{isolated_multi_pool_ecstore, run_large_stack_test};
        use rustfs_iam::store::{
            Store as _, UserType,
            object::{IAM_CONFIG_PREFIX, ObjectStore},
        };
        use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
        use rustfs_policy::policy::Policy;

        run_large_stack_test("snapshot-detail-permissions", || async {
            let (_dir, _paths, store) = isolated_multi_pool_ecstore().await;
            ObjectStore::new(store.clone())
                .save_iam_config(json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
                .await
                .unwrap();
            let iam = rustfs_iam::build_iam_sys(store.clone()).await.unwrap();
            let app = Arc::new(AppContext::with_default_interfaces(
                store,
                iam.clone(),
                Arc::new(rustfs_kms::KmsServiceManager::new()),
            ));
            assert!(app.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: "snapshot-test-root".into(),
                secret_key: Uuid::new_v4().to_string(),
                status: "on".into(),
                ..Default::default()
            }));
            let slot = ServerContextSlot::new();
            assert!(slot.install(app));
            let actions = [
                AdminAction::ServerInfoAdminAction,
                AdminAction::StorageInfoAdminAction,
                AdminAction::DataUsageInfoAdminAction,
            ];
            let routes: [(&str, &dyn Operation); 2] = [
                (SNAPSHOT, &GetClusterSnapshotV5Handler),
                (EXTENSIONS, &ListExtensionsV5Handler),
            ];
            for missing in 0..=actions.len() {
                let key = format!("detail-user-{missing}");
                let secret = Uuid::new_v4().to_string();
                let granted = actions
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| *index != missing)
                    .map(|(_, action)| *action)
                    .collect::<Vec<_>>();
                let policy = Policy::parse_config(
                    &serde_json::to_vec(&json!({
                        "Version": "2012-10-17", "Statement": [{"Effect":"Allow", "Action":granted, "Resource":["*"]}]
                    }))
                    .unwrap(),
                )
                .unwrap();
                iam.set_policy(&key, policy).await.unwrap();
                iam.create_user(
                    &key,
                    &AddOrUpdateUserReq {
                        secret_key: secret.clone(),
                        policy: None,
                        status: AccountStatus::Enabled,
                    },
                )
                .await
                .unwrap();
                iam.policy_db_set(&key, UserType::Reg, false, &key).await.unwrap();
                if missing == 0 {
                    let req = TestRequest::new(Method::GET, EXTENSIONS)
                        .extension(slot.clone())
                        .credentials(&key, &secret, None)
                        .body(b"{}".to_vec())
                        .build();
                    let err = ListExtensionsV5Handler
                        .call(req, Params::new())
                        .await
                        .expect_err("authorize before validating the detail body");
                    assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
                }
                // A catalog page needs server info alone, even if a detail section is disabled.
                let catalogs: [(&str, &dyn Operation); 2] = [
                    ("/rustfs/admin/v5/extensions", &ListExtensionsV5Handler),
                    ("/rustfs/admin/v5/plugins", &ListPluginsV5Handler),
                ];
                for (path, catalog) in catalogs {
                    let mut req = TestRequest::new(Method::GET, path)
                        .extension(slot.clone())
                        .credentials(&key, &secret, None)
                        .build();
                    req.disabled_v5_methods = Some(vec!["GetStorage".to_owned()].into());
                    let page = catalog.call(req, Params::new()).await;
                    if missing == 0 {
                        assert_eq!(page.expect_err("missing server info").code(), &S3ErrorCode::AccessDenied);
                    } else {
                        page.expect("catalog must not require storage or usage access");
                    }
                }
                for (route, handler) in routes {
                    let req = TestRequest::new(Method::GET, route)
                        .extension(slot.clone())
                        .credentials(&key, &secret, None)
                        .build();
                    for (index, action) in actions.iter().enumerate() {
                        let result = authorize(&req, *action).await;
                        if index == missing {
                            assert_eq!(result.err().unwrap().code(), &S3ErrorCode::AccessDenied);
                        } else {
                            result.unwrap();
                        }
                    }
                    if missing == actions.len() {
                        snapshot_access(&req).await.unwrap();
                    } else {
                        let err = handler.call(req, Params::new()).await.expect_err("partial detail grant");
                        assert_eq!(err.code(), &S3ErrorCode::AccessDenied, "{route}, missing {:?}", actions[missing]);
                    }
                }
            }
        });
    }
}
