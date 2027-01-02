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

#[test]
fn recursive_delete_null_versions_require_version_permission_under_excluded_parents() {
    crate::app::gating_test_env::run_large_stack_test("recursive-delete-null-permissions", || async {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use rustfs_gateway_types::persistence::PersistedVersioningConfiguration;
        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
        let slot = crate::app::runtime_sources::ServerContextSlot::new();
        assert!(slot.install(Arc::new(AppContext::new(store.clone(), ambient.iam(), ambient.kms()))));
        let bucket = format!("recursive-null-{}", Uuid::new_v4());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        store
            .put_object(
                &bucket,
                "team/null",
                &mut PutObjReader::from_vec(b"null version".to_vec()),
                &ObjectOptions::default(),
            )
            .await
            .expect("seed a stored null version");
        store
            .update_bucket_metadata_config(
                &bucket,
                crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_POLICY_CONFIG,
                serde_json::to_vec(&serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Principal":{"AWS":"*"},"Action":"s3:DeleteObject","Resource":format!("arn:aws:s3:::{bucket}/*")},
                    {"Effect":"Deny","Principal":{"AWS":"*"},"Action":"s3:DeleteObjectVersion","Resource":format!("arn:aws:s3:::{bucket}/*")}
                ]})).expect("encode policy"),
            )
            .await
            .expect("install null version deletion deny");
        for status in [None, Some("Enabled"), Some("Suspended")] {
            let version_cfg = PersistedVersioningConfiguration {
                status: status.map(str::to_owned),
                exclude_folders: Some(true),
                excluded_prefixes: Some(vec![Some("team/".to_owned())]),
                ..Default::default()
            };
            assert!(!crate::storage::storage_api::ecstore_bucket::versioning::VersioningApi::prefix_enabled(
                &version_cfg,
                "team/"
            ));
            let mut extensions = http::Extensions::new();
            extensions.insert(slot.clone());
            extensions.insert(crate::storage::req_info::ReqInfo {
                bucket: Some(bucket.clone()),
                object: Some("team/".to_owned()),
                ..Default::default()
            });
            let mut envelope = delete_envelope(Method::DELETE, http::Uri::from_static("/"), extensions);
            let result = authorize_recursive_delete(
                &mut envelope,
                &store,
                &bucket,
                "team/",
                version_cfg.enabled() || version_cfg.suspended(),
                false,
                None,
            )
            .await;
            if status.is_some() {
                assert_eq!(
                    result
                        .expect_err("stored null versions require version deletion authority")
                        .code(),
                    &rustfs_s3_types::S3ErrorCode::AccessDenied
                );
            } else {
                let plan = result.expect("unversioned DeleteObject remains allowed");
                assert_eq!(plan.targets, vec![("team/null".to_owned(), Uuid::nil())]);
                // A peer that was away replays the delete. What was written since stays.
                let written = plan.newest.expect("time of the newest version");
                for (deleted_at, removed) in [(written, 1), (written - time::Duration::seconds(1), 0)] {
                    let replayed =
                        authorize_recursive_delete(&mut envelope, &store, &bucket, "team/", false, false, Some(deleted_at))
                            .await
                            .expect("replayed delete");
                    assert_eq!(replayed.targets.len(), removed, "written {written}, deleted {deleted_at}");
                }
            }
            assert_eq!(req_info_ref(&envelope).expect("request info restored").object.as_deref(), Some("team/"));
        }
    });
}

#[test]
fn recursive_replica_delete_checks_each_descendant_delete_permission() {
    crate::app::gating_test_env::run_large_stack_test("recursive-replica-permissions", || async {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
        let slot = crate::app::runtime_sources::ServerContextSlot::new();
        assert!(slot.install(Arc::new(AppContext::new(store.clone(), ambient.iam(), ambient.kms()))));
        let mut unrestored = Vec::new();
        let mut unexpected = Vec::new();
        for versioned in [false, true] {
            let bucket = format!("recursive-replica-{}", Uuid::new_v4());
            store
                .make_bucket(
                    &bucket,
                    &MakeBucketOptions {
                        versioning_enabled: versioned,
                        ..Default::default()
                    },
                )
                .await
                .expect("create bucket");
            for key in ["team/public", "team/secret"] {
                for _ in 0..2 {
                    store
                        .put_object(
                            &bucket,
                            key,
                            &mut PutObjReader::from_vec(b"protected payload".to_vec()),
                            &ObjectOptions {
                                versioned,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("seed descendant");
                }
            }
            let before = store
                .clone()
                .list_object_versions(&bucket, "team/", None, None, None, 1000)
                .await
                .expect("list fixture")
                .objects
                .len();
            for (grant_delete, deny_delete, denied_action) in [
                (false, false, None),
                (true, true, None),
                (true, false, None),
                (true, false, Some("s3:ReplicateDelete")),
                (true, false, Some("s3:BypassGovernanceRetention")),
            ] {
                let mut statements = vec![
                    serde_json::json!({"Effect":"Allow","Principal":{"AWS":"*"},"Action":["s3:ReplicateDelete","s3:BypassGovernanceRetention"],"Resource":format!("arn:aws:s3:::{bucket}/*")}),
                ];
                if let Some(action) = denied_action {
                    statements.push(serde_json::json!({"Effect":"Deny","Principal":{"AWS":"*"},"Action":action,"Resource":format!("arn:aws:s3:::{bucket}/team/secret")}));
                }
                if grant_delete {
                    statements.push(serde_json::json!({"Effect":"Allow","Principal":{"AWS":"*"},"Action":["s3:DeleteObject","s3:DeleteObjectVersion"],"Resource":format!("arn:aws:s3:::{bucket}/*")}));
                }
                if deny_delete {
                    statements.push(serde_json::json!({"Effect":"Deny","Principal":{"AWS":"*"},"Action":["s3:DeleteObject","s3:DeleteObjectVersion"],"Resource":format!("arn:aws:s3:::{bucket}/team/secret")}));
                }
                store
                    .update_bucket_metadata_config(
                        &bucket,
                        crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_POLICY_CONFIG,
                        serde_json::to_vec(&serde_json::json!({"Version":"2012-10-17","Statement":statements})).unwrap(),
                    )
                    .await
                    .expect("publish policy");
                for (replica, bypass) in [(false, false), (true, false), (false, true), (true, true)] {
                    let mut extensions = http::Extensions::new();
                    extensions.insert(slot.clone());
                    extensions.insert(crate::storage::req_info::ReqInfo {
                        bucket: Some(bucket.clone()),
                        object: Some("team/".to_owned()),
                        ..Default::default()
                    });
                    let mut envelope = delete_envelope(Method::DELETE, http::Uri::from_static("/"), extensions);
                    if bypass {
                        envelope
                            .headers_mut()
                            .insert("x-amz-bypass-governance-retention", HeaderValue::from_static("true"));
                    }
                    let result =
                        authorize_recursive_delete(&mut envelope, &store, &bucket, "team/", versioned, replica, None).await;
                    let allowed = grant_delete
                        && !deny_delete
                        && !(replica && denied_action == Some("s3:ReplicateDelete"))
                        && !(bypass && denied_action == Some("s3:BypassGovernanceRetention"));
                    let observed = result.map_err(|error| error.code().clone());
                    let matched = match &observed {
                        Ok(_) => allowed,
                        Err(code) => !allowed && code == &rustfs_s3_types::S3ErrorCode::AccessDenied,
                    };
                    if !matched {
                        unexpected.push((versioned, grant_delete, deny_delete, denied_action, replica, bypass, observed));
                    }
                    let info = req_info_ref(&envelope).unwrap();
                    if (info.object.as_deref(), info.version_id.as_deref()) != (Some("team/"), None) {
                        unrestored.push((versioned, grant_delete, deny_delete, denied_action, replica, bypass));
                    }
                    assert_eq!(
                        store
                            .clone()
                            .list_object_versions(&bucket, "team/", None, None, None, 1000)
                            .await
                            .expect("versions survive preflight")
                            .objects
                            .len(),
                        before
                    );
                }
            }
        }
        assert!(unrestored.is_empty(), "authorization context was not restored: {unrestored:?}");
        assert!(unexpected.is_empty(), "unexpected descendant authorization results: {unexpected:?}");
    });
}

use super::*;
use crate::app::test_seams::{
    get_envelope, get_object_gateway, get_object_input, head_envelope, head_object_gateway, head_object_input, read_get_body,
};
use http::{HeaderMap, HeaderValue, Method};
use rustfs_gateway_types::dto::Status;
use rustfs_gateway_types::persistence::{
    PersistedOptionalReplicationStatus, PersistedReplicationConfiguration, PersistedReplicationDestination,
    PersistedReplicationRule, PersistedReplicationStatus, PersistedSourceSelectionCriteria,
};
use std::sync::Arc;

#[test]
#[serial_test::serial]
fn delete_marker_notifications_preserve_committed_version_identity() {
    crate::app::gating_test_env::run_large_stack_test("delete-marker-notifications", || async {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
        let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
        let usecase = DefaultObjectUsecase::with_context(Some(context));
        let system = rustfs_notify::ensure_live_events();
        let mut events = system.subscribe_live_events();

        for status in [Some("Enabled"), Some("Suspended"), None] {
            for (batch_quiet, directory) in [(None, false), (Some(false), false), (Some(true), false), (None, true)] {
                if directory && status.is_some() {
                    continue;
                }
                let bucket = format!("delete-event-{}", Uuid::new_v4());
                store
                    .make_bucket(
                        &bucket,
                        &MakeBucketOptions {
                            versioning_enabled: status.is_some(),
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("create notification fixture bucket");
                let keys: &[&str] = if directory {
                    &["directory/"]
                } else if batch_quiet.is_some() {
                    &["first", "second"]
                } else {
                    &["single"]
                };
                for key in keys {
                    store
                        .put_object(
                            &bucket,
                            key,
                            &mut PutObjReader::from_vec(b"historical payload".to_vec()),
                            &ObjectOptions {
                                versioned: status.is_some(),
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("write notification fixture object");
                }
                if status == Some("Suspended") {
                    store
                        .update_bucket_metadata_config(
                            &bucket,
                            crate::app::storage_api::test::bucket::metadata::BUCKET_VERSIONING_CONFIG,
                            b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>".to_vec(),
                        )
                        .await
                        .expect("suspend fixture versioning");
                }
                let metadata = store.get_bucket_metadata(&bucket).await.expect("fixture metadata");
                crate::app::storage_api::test::set_bucket_metadata(bucket.clone(), (*metadata).clone())
                    .await
                    .expect("publish fixture metadata");

                let mut versions = vec![None; keys.len()];
                // First create markers (or delete unversioned data), then remove
                // the exact markers. Removing a marker is not marker creation.
                for remove_marker in [false, true] {
                    if remove_marker && status.is_none() {
                        break;
                    }
                    let mut response_versions = vec![None; keys.len()];
                    if let Some(quiet) = batch_quiet {
                        let input = DeleteBatchInput {
                            bucket: bucket.clone(),
                            objects: keys
                                .iter()
                                .zip(&versions)
                                .map(|(key, version_id)| DeleteBatchEntry {
                                    key: (*key).to_owned(),
                                    version_id: version_id.clone(),
                                    ..Default::default()
                                })
                                .collect(),
                            quiet: Some(quiet),
                        };
                        let mut envelope = method_only_delete_envelope(Method::POST);
                        envelope.install_req_info(crate::storage::req_info::ReqInfo {
                            bucket: Some(bucket.clone()),
                            cred: Some(rustfs_credentials::Credentials::default()),
                            is_owner: true,
                            ..Default::default()
                        });
                        let output = Box::pin(usecase.execute_delete_objects(envelope, input))
                            .await
                            .expect("batch delete");
                        assert!(output.errors.as_ref().is_none_or(Vec::is_empty), "{:?}", output.errors);
                        if quiet {
                            assert!(output.deleted.is_none(), "quiet mode must still emit notifications");
                        } else {
                            let deleted = output.deleted.expect("verbose deleted entries");
                            assert_eq!(deleted.len(), keys.len());
                            for (idx, entry) in deleted.into_iter().enumerate() {
                                assert_eq!(entry.key.as_deref(), Some(keys[idx]));
                                response_versions[idx] = if remove_marker {
                                    entry.version_id
                                } else {
                                    assert!(entry.version_id.is_none(), "marker creation uses DeleteMarkerVersionId");
                                    entry.delete_marker_version_id
                                };
                            }
                        }
                    } else {
                        let mut envelope = method_only_delete_envelope(Method::DELETE);
                        envelope.install_req_info(crate::storage::req_info::ReqInfo {
                            bucket: Some(bucket.clone()),
                            object: Some(keys[0].to_string()),
                            cred: Some(rustfs_credentials::Credentials::default()),
                            is_owner: true,
                            ..Default::default()
                        });
                        let output = Box::pin(usecase.execute_delete_object_fields(
                            envelope,
                            bucket.clone(),
                            keys[0].to_owned(),
                            versions[0].clone(),
                        ))
                        .await
                        .expect("single delete");
                        assert_eq!(output.delete_marker, Some(status.is_some()));
                        response_versions[0] = output.version_id;
                    }
                    if !remove_marker && status.is_some() {
                        let listed = store
                            .clone()
                            .list_object_versions(&bucket, "", None, None, None, 1000)
                            .await
                            .expect("list committed marker identities");
                        for (idx, key) in keys.iter().enumerate() {
                            let marker = listed
                                .objects
                                .iter()
                                .find(|obj| obj.name == *key && obj.delete_marker)
                                .expect("committed delete marker");
                            versions[idx] = delete_response_version_id(marker.version_id, false);
                            assert!(versions[idx].is_some());
                            assert_eq!(versions[idx].as_deref() == Some("null"), status == Some("Suspended"));
                        }
                    }
                    if batch_quiet != Some(true) {
                        assert_eq!(response_versions, versions, "S3 response must identify the committed version");
                    }
                    let expected_name = if status.is_some() && !remove_marker {
                        EventName::ObjectRemovedDeleteMarkerCreated
                    } else {
                        EventName::ObjectRemovedDelete
                    };
                    let encoded_keys = keys
                        .iter()
                        .map(|key| url::form_urlencoded::byte_serialize(key.as_bytes()).collect::<String>())
                        .collect::<Vec<_>>();
                    let mut remaining = keys.to_vec();
                    tokio::time::timeout(std::time::Duration::from_secs(10), async {
                        while !remaining.is_empty() {
                            let event = events.recv().await.expect("live notification stream");
                            if event.s3.bucket.name != bucket {
                                continue;
                            }
                            let idx = encoded_keys
                                .iter()
                                .position(|key| *key == event.s3.object.key)
                                .expect("deleted key");
                            assert_eq!(event.event_name, expected_name);
                            assert_eq!(event.s3.object.version_id, versions[idx], "status={status:?}, batch={batch_quiet:?}");
                            let json = serde_json::to_value(&*event).expect("serialize notification");
                            assert_eq!(
                                json.pointer("/s3/object/versionId").and_then(serde_json::Value::as_str),
                                versions[idx].as_deref()
                            );
                            assert!(json.pointer("/s3/object/size").is_none());
                            assert!(json.pointer("/s3/object/eTag").is_none());
                            assert!(json.pointer("/s3/object/userMetadata").is_none());
                            let pos = remaining.iter().position(|key| *key == keys[idx]).expect("one event per key");
                            remaining.swap_remove(pos);
                        }
                    })
                    .await
                    .expect("delete notifications must arrive");
                }
            }
        }
    });
}

#[test]
#[serial_test::serial]
fn repeated_versioned_delete_returns_204_with_legacy_residue() {
    crate::app::gating_test_env::run_large_stack_test("repeated-versioned-delete-http", || async {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use http_body_util::BodyExt;

        let (paths, store) = crate::app::gating_test_env::shared_gating_ecstore_and_disk_paths().await;
        let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
        let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
        let slot = crate::app::runtime_sources::ServerContextSlot::new();
        assert!(slot.install(Arc::clone(&context)));
        let gateway = crate::server::TestGateway::over(&context, slot);
        let bucket = format!("repeated-delete-http-{}", Uuid::new_v4());
        let key = "history";
        let payload = b"historical version behind repeated delete markers";
        store
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create versioned HTTP fixture");
        let original = store
            .put_object(
                &bucket,
                key,
                &mut PutObjReader::from_vec(payload.to_vec()),
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("write historical version");
        // HTTP decoding and serialization through the gateway stack, signed by its root.
        let gateway = &gateway;
        let request = |method: Method, uri: String| async move { gateway.signed(method, &uri, Vec::new(), Bytes::new()).await };
        let mut marker_ids = Vec::new();
        let mut backup = None;
        for attempt in 0..2 {
            let response = request(Method::DELETE, format!("/{bucket}/{key}"))
                .await
                .expect("DELETE HTTP response");
            assert_eq!(response.status(), StatusCode::NO_CONTENT);
            assert_eq!(response.headers()["x-amz-delete-marker"], "true");
            marker_ids.push(
                response.headers()["x-amz-version-id"]
                    .to_str()
                    .expect("marker version ID")
                    .to_owned(),
            );
            assert!(
                BodyExt::collect(response.into_body())
                    .await
                    .expect("DELETE body")
                    .to_bytes()
                    .is_empty()
            );
            if attempt == 0 {
                let root = paths[0].join(&bucket).join(key);
                let dir = root.join(Uuid::new_v4().to_string());
                tokio::fs::create_dir(&dir).await.expect("legacy backup directory");
                let path = dir.join("xl.meta.bkp");
                tokio::fs::copy(root.join("xl.meta"), &path)
                    .await
                    .expect("legacy metadata backup");
                let bytes = tokio::fs::read(&path).await.expect("backup bytes");
                backup = Some((path, bytes));
            }
        }
        assert_ne!(marker_ids[0], marker_ids[1]);
        for id in marker_ids {
            assert!(!Uuid::parse_str(&id).expect("UUID marker version").is_nil());
        }
        let (path, bytes) = backup.expect("legacy backup fixture");
        assert_eq!(tokio::fs::read(path).await.expect("legacy backup remains"), bytes);
        let response = request(
            Method::GET,
            format!("/{bucket}/{key}?versionId={}", original.version_id.expect("historical version ID")),
        )
        .await
        .expect("historical GET HTTP response");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            BodyExt::collect(response.into_body())
                .await
                .expect("historical GET body")
                .to_bytes()
                .as_ref(),
            payload
        );
    });
}

#[test]
#[serial_test::serial]
fn execute_read_delete_marker_headers_in_single_and_multi_pool() {
    crate::app::gating_test_env::run_large_stack_test("read-marker-headers", || async {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        let single_pool = crate::app::gating_test_env::shared_gating_ecstore().await;
        if current_app_context().is_none() {
            crate::app::runtime_sources::install_test_app_context(Arc::clone(&single_pool)).await;
        }
        let ambient = current_app_context().expect("read API test context");
        let (_temp_dir, _disk_paths, multi_pool) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        for (pool_count, store) in [(1, single_pool), (2, multi_pool)] {
            let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
            let usecase = DefaultObjectUsecase::with_context(Some(context));
            for suspended in [false, true] {
                let bucket = format!("read-marker-headers-{pool_count}-{}", Uuid::new_v4());
                store
                    .make_bucket(
                        &bucket,
                        &MakeBucketOptions {
                            versioning_enabled: true,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("create versioned read fixture");
                let key = "history";
                let payload = b"historical payload behind the marker";
                let original = store
                    .put_object(
                        &bucket,
                        key,
                        &mut PutObjReader::from_vec(payload.to_vec()),
                        &ObjectOptions {
                            versioned: true,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("write historical version");
                if suspended {
                    store
                        .update_bucket_metadata_config(
                            &bucket,
                            crate::app::storage_api::test::bucket::metadata::BUCKET_VERSIONING_CONFIG,
                            b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>".to_vec(),
                        )
                        .await
                        .expect("suspend versioning before creating the null marker");
                }
                // get_opts still reads versioning through the ambient metadata
                // facade. Publish the fixture's actual config there while the
                // request-bound context keeps object I/O on the selected store.
                let metadata = store.get_bucket_metadata(&bucket).await.expect("fixture bucket metadata");
                crate::app::storage_api::test::set_bucket_metadata(bucket.clone(), (*metadata).clone())
                    .await
                    .expect("publish fixture versioning config");
                let read_opts = get_opts(&bucket, key, None, None, &HeaderMap::new())
                    .await
                    .expect("read fixture versioning config");
                assert_eq!(read_opts.versioned, !suspended);
                assert_eq!(read_opts.version_suspended, suspended);
                let marker = store
                    .delete_object(
                        &bucket,
                        key,
                        ObjectOptions {
                            versioned: !suspended,
                            version_suspended: suspended,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("create latest delete marker");
                let marker_id = delete_response_version_id(marker.version_id, false).expect("marker identity");
                assert_eq!(marker_id == "null", suspended);

                for explicit in [false, true] {
                    let requested_version = explicit.then(|| marker_id.clone());
                    let get = get_object_input(&bucket, key, requested_version.clone());
                    let head = head_object_input(&bucket, key, requested_version);
                    let get_error = get_object_gateway(&usecase, get_envelope(HeaderMap::new(), http::Extensions::new()), get)
                        .await
                        .expect_err("marker GET");
                    let head_error =
                        head_object_gateway(&usecase, head_envelope(HeaderMap::new(), http::Extensions::new()), head)
                            .await
                            .expect_err("marker HEAD");
                    for (method, code, headers) in [
                        ("GET", get_error.code().as_str(), get_error.headers()),
                        ("HEAD", head_error.code().as_str(), head_error.headers()),
                    ] {
                        assert_eq!(code, if explicit { "MethodNotAllowed" } else { "NoSuchKey" });
                        let headers = headers.unwrap_or_else(|| panic!("{method} marker response omitted headers"));
                        assert_eq!(headers.get("x-amz-delete-marker").expect("marker header"), "true");
                        assert_eq!(headers.get("x-amz-version-id").expect("version header"), marker_id.as_str());
                        if explicit {
                            let modified = marker
                                .mod_time
                                .expect("marker timestamp")
                                .format(&RFC1123)
                                .expect("HTTP date");
                            assert_eq!(headers.get("last-modified").expect("marker timestamp header"), modified.as_str());
                        }
                    }

                    // Retain the pinned XML error contract for both use-case results.
                    let get_wire = get_error
                        .to_http_response()
                        .expect("serialize GET marker error")
                        .into_parts()
                        .0;
                    let head_wire = head_error
                        .to_http_response()
                        .expect("serialize HEAD marker error")
                        .into_parts()
                        .0;
                    for wire in [get_wire, head_wire] {
                        assert_eq!(
                            wire.status,
                            if explicit {
                                StatusCode::METHOD_NOT_ALLOWED
                            } else {
                                StatusCode::NOT_FOUND
                            }
                        );
                        assert_eq!(wire.headers["x-amz-delete-marker"], "true");
                        assert_eq!(wire.headers["x-amz-version-id"], marker_id.as_str());
                        assert_eq!(wire.headers[http::header::CONTENT_TYPE], "application/xml");
                    }
                }

                let original_id = original.version_id.expect("historical version id").to_string();
                let get = get_object_input(&bucket, key, Some(original_id.clone()));
                let response = get_object_gateway(&usecase, get_envelope(HeaderMap::new(), http::Extensions::new()), get)
                    .await
                    .expect("historical GET");
                assert!(!response.headers.contains_key("x-amz-delete-marker"));
                let body = response.output.body.expect("historical body");
                assert_eq!(read_get_body(body).await.as_ref(), payload);
                let head = head_object_input(&bucket, key, Some(original_id.clone()));
                let response = head_object_gateway(&usecase, head_envelope(HeaderMap::new(), http::Extensions::new()), head)
                    .await
                    .expect("historical HEAD");
                assert_eq!(response.output.dto.content_length, Some(i64::try_from(payload.len()).unwrap()));
                assert_eq!(response.output.dto.version_id.as_deref(), Some(original_id.as_str()));
                assert!(!response.headers.contains_key("x-amz-delete-marker"));

                for (absent_key, version) in [("missing", None), (key, Some(Uuid::new_v4().to_string()))] {
                    let get = get_object_input(&bucket, absent_key, version.clone());
                    let head = head_object_input(&bucket, absent_key, version);
                    let get_error = get_object_gateway(&usecase, get_envelope(HeaderMap::new(), http::Extensions::new()), get)
                        .await
                        .expect_err("missing GET");
                    let head_error =
                        head_object_gateway(&usecase, head_envelope(HeaderMap::new(), http::Extensions::new()), head)
                            .await
                            .expect_err("missing HEAD");
                    for (status, headers) in [
                        (get_error.code().status_code(), get_error.headers()),
                        (head_error.code().status_code(), head_error.headers()),
                    ] {
                        assert_eq!(status, Some(StatusCode::NOT_FOUND));
                        assert!(headers.is_none_or(|headers| !headers.contains_key("x-amz-delete-marker")));
                        assert!(headers.is_none_or(|headers| !headers.contains_key("x-amz-version-id")));
                    }
                }
            }
        }
    });
}

#[test]
#[serial_test::serial]
fn execute_delete_marker_versions_in_single_and_multi_pool() {
    crate::app::gating_test_env::run_large_stack_test("delete-marker-api", || async {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        let single_pool = crate::app::gating_test_env::shared_gating_ecstore().await;
        if current_app_context().is_none() {
            crate::app::runtime_sources::install_test_app_context(Arc::clone(&single_pool)).await;
        }
        let ambient = current_app_context().expect("delete API test context");
        let (_temp_dir, _disk_paths, multi_pool) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        for (pool_count, store) in [(2, multi_pool), (1, single_pool)] {
            let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
            let usecase = DefaultObjectUsecase::with_context(Some(context));
            for (suspended, batch) in [(false, false), (false, true), (true, false), (true, true)] {
                let bucket = format!("delete-marker-api-{pool_count}-{}", Uuid::new_v4());
                store
                    .make_bucket(
                        &bucket,
                        &MakeBucketOptions {
                            versioning_enabled: true,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("create versioned API fixture");
                let key = if batch { "batch" } else { "single" };
                let payload = b"historical payload must survive marker removal";
                let mut reader = PutObjReader::from_vec(payload.to_vec());
                let original = store
                    .put_object(
                        &bucket,
                        key,
                        &mut reader,
                        &ObjectOptions {
                            versioned: true,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("write historical version");
                if suspended {
                    store
                        .update_bucket_metadata_config(
                            &bucket,
                            crate::app::storage_api::test::bucket::metadata::BUCKET_VERSIONING_CONFIG,
                            b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>".to_vec(),
                        )
                        .await
                        .expect("suspend versioning after writing the historical UUID version");
                }
                let marker = store
                    .delete_object(
                        &bucket,
                        key,
                        ObjectOptions {
                            versioned: !suspended,
                            version_suspended: suspended,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("create marker");
                assert!(marker.delete_marker);
                let marker_id = delete_response_version_id(marker.version_id, false).expect("marker has a version identity");
                assert_eq!(marker_id == "null", suspended);
                let get = get_object_input(&bucket, key, Some(marker_id.clone()));
                let get_err =
                    Box::pin(get_object_gateway(&usecase, get_envelope(HeaderMap::new(), http::Extensions::new()), get))
                        .await
                        .expect_err("GET of a marker remains forbidden");
                assert_eq!(get_err.code(), &rustfs_s3_types::S3ErrorCode::MethodNotAllowed);
                let head = head_object_input(&bucket, key, Some(marker_id.clone()));
                let head_err = Box::pin(head_object_gateway(
                    &usecase,
                    head_envelope(HeaderMap::new(), http::Extensions::new()),
                    head,
                ))
                .await
                .expect_err("HEAD of a marker remains forbidden");
                assert_eq!(head_err.code(), &rustfs_s3_types::S3ErrorCode::MethodNotAllowed);

                if batch {
                    let input = DeleteBatchInput {
                        bucket: bucket.clone(),
                        objects: vec![DeleteBatchEntry {
                            key: key.to_string(),
                            version_id: Some(marker_id.clone()),
                            ..Default::default()
                        }],
                        quiet: None,
                    };
                    let mut req = method_only_delete_envelope(Method::POST);
                    req.install_req_info(crate::storage::req_info::ReqInfo {
                        cred: Some(rustfs_credentials::Credentials::default()),
                        is_owner: true,
                        ..Default::default()
                    });
                    let response = Box::pin(usecase.execute_delete_objects(req, input))
                        .await
                        .expect("batch marker delete must reach the authoritative mutation");
                    assert!(response.errors.as_ref().is_none_or(Vec::is_empty), "{:?}", response.errors);
                    let deleted = response.deleted.expect("batch deleted entries");
                    assert_eq!(deleted.len(), 1);
                    assert_eq!(deleted[0].version_id.as_deref(), Some(marker_id.as_str()));
                    assert_eq!(deleted[0].delete_marker, Some(true));
                } else {
                    let mut req = method_only_delete_envelope(Method::DELETE);
                    req.install_req_info(crate::storage::req_info::ReqInfo {
                        cred: Some(rustfs_credentials::Credentials::default()),
                        is_owner: true,
                        ..Default::default()
                    });
                    let response = Box::pin(usecase.execute_delete_object_fields(
                        req,
                        bucket.clone(),
                        key.to_owned(),
                        Some(marker_id.clone()),
                    ))
                    .await
                    .expect("single marker delete must reach the authoritative mutation");
                    assert_eq!(response.version_id.as_deref(), Some(marker_id.as_str()));
                    assert_eq!(response.delete_marker, Some(true));
                }
                let remaining = store
                    .get_object_info(
                        &bucket,
                        key,
                        &ObjectOptions {
                            versioned: !suspended,
                            version_suspended: suspended,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("historical version is current after removing the marker");
                assert_eq!(remaining.version_id, original.version_id);
                assert!(!remaining.delete_marker);
                assert_eq!(remaining.size, payload.len() as i64);
                let removed = get_object_input(&bucket, key, Some(marker_id));
                let missing = Box::pin(get_object_gateway(
                    &usecase,
                    get_envelope(HeaderMap::new(), http::Extensions::new()),
                    removed,
                ))
                .await
                .expect_err("the marker version must actually be gone");
                assert_eq!(
                    missing.code(),
                    &rustfs_s3_types::S3ErrorCode::NoSuchVersion,
                    "pool_count={pool_count} suspended={suspended} batch={batch}: removed marker lookup returned {missing:?}"
                );
                let get = get_object_input(&bucket, key, None);
                let response =
                    Box::pin(get_object_gateway(&usecase, get_envelope(HeaderMap::new(), http::Extensions::new()), get))
                        .await
                        .expect("GET restores the historical payload");
                let body = response.output.body.expect("GET body");
                assert_eq!(read_get_body(body).await.as_ref(), payload);
            }
        }
    });
}

#[test]
#[serial_test::serial]
fn execute_delete_marker_batch_isolates_pre_stat_errors_and_retention() {
    crate::app::gating_test_env::run_large_stack_test("delete-marker-batch-errors", || async {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        let shared = crate::app::gating_test_env::shared_gating_ecstore().await;
        if current_app_context().is_none() {
            crate::app::runtime_sources::install_test_app_context(shared).await;
        }
        let ambient = current_app_context().expect("delete API test context");
        let (_temp_dir, disk_paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
        let usecase = DefaultObjectUsecase::with_context(Some(context));
        let bucket = format!("delete-marker-batch-errors-{}", Uuid::new_v4());
        store
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    lock_enabled: true,
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create locked versioned bucket");
        let mut objects = Vec::new();
        for key in ["damaged", "healthy", "retained"] {
            let mut user_defined = HashMap::new();
            if key == "retained" {
                user_defined.insert("x-amz-object-lock-mode".to_string(), "COMPLIANCE".to_string());
                user_defined.insert(
                    "x-amz-object-lock-retain-until-date".to_string(),
                    (time::OffsetDateTime::now_utc() + time::Duration::days(30))
                        .format(&time::format_description::well_known::Rfc3339)
                        .unwrap(),
                );
            }
            let mut reader = PutObjReader::from_vec(b"must not silently disappear".to_vec());
            let original = store
                .put_object(
                    &bucket,
                    key,
                    &mut reader,
                    &ObjectOptions {
                        versioned: true,
                        user_defined,
                        ..Default::default()
                    },
                )
                .await
                .expect("write batch fixture");
            objects.push(DeleteBatchEntry {
                key: key.to_string(),
                version_id: original.version_id.map(|id| id.to_string()),
                ..Default::default()
            });
        }
        let marker = store
            .delete_object(
                &bucket,
                "marker",
                ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create explicit marker fixture");
        objects.push(DeleteBatchEntry {
            key: "marker".to_string(),
            version_id: marker.version_id.map(|id| id.to_string()),
            ..Default::default()
        });
        objects.push(DeleteBatchEntry {
            key: "invalid-version".to_string(),
            version_id: Some("not-a-uuid".to_string()),
            ..Default::default()
        });
        let retained_id = objects[2].version_id.clone();
        let all_pre_stat_failures = vec![objects[0].clone(), objects[4].clone()];
        let mut corrupted = 0;
        for path in disk_paths.iter().flatten() {
            let metadata = path.join(&bucket).join("damaged").join("xl.meta");
            if metadata.is_file() {
                tokio::fs::write(metadata, b"invalid xl metadata")
                    .await
                    .expect("corrupt only this test object's metadata");
                corrupted += 1;
            }
        }
        assert!(corrupted >= 3, "the corrupt-metadata failure must cover read quorum");
        let input = DeleteBatchInput {
            bucket: bucket.clone(),
            objects,
            quiet: None,
        };
        let mut req = method_only_delete_envelope(Method::POST);
        req.install_req_info(crate::storage::req_info::ReqInfo {
            cred: Some(rustfs_credentials::Credentials::default()),
            is_owner: true,
            ..Default::default()
        });
        let response = Box::pin(usecase.execute_delete_objects(req, input))
            .await
            .expect("a pre-stat failure must not abort independent batch entries");
        let deleted = response.deleted.expect("per-key successes");
        assert_eq!(
            deleted.iter().map(|item| item.key.as_deref().unwrap()).collect::<Vec<_>>(),
            vec!["healthy", "marker"]
        );
        let errors = response.errors.expect("per-key errors");
        assert_eq!(
            errors.iter().map(|item| item.key.as_deref().unwrap()).collect::<Vec<_>>(),
            vec!["damaged", "retained", "invalid-version"]
        );
        assert_eq!(errors[0].code.as_deref(), Some("InternalError"));
        assert_eq!(errors[0].message.as_deref(), Some("File is corrupted"));
        assert_eq!(errors[1].code.as_deref(), Some("AccessDenied"));
        assert_eq!(errors[2].code.as_deref(), Some("NoSuchVersion"));
        for quiet in [false, true] {
            let input = DeleteBatchInput {
                bucket: bucket.clone(),
                objects: all_pre_stat_failures.clone(),
                quiet: Some(quiet),
            };
            let mut req = method_only_delete_envelope(Method::POST);
            req.install_req_info(crate::storage::req_info::ReqInfo {
                cred: Some(rustfs_credentials::Credentials::default()),
                is_owner: true,
                ..Default::default()
            });
            let response = Box::pin(usecase.execute_delete_objects(req, input))
                .await
                .expect("all pre-stat failures still produce per-key results");
            assert!(response.deleted.as_ref().is_none_or(Vec::is_empty));
            let errors = response.errors.expect("quiet mode must not suppress errors");
            assert_eq!(
                errors.iter().map(|item| item.key.as_deref().unwrap()).collect::<Vec<_>>(),
                vec!["damaged", "invalid-version"]
            );
            assert_eq!(errors[0].code.as_deref(), Some("InternalError"));
            assert_eq!(errors[0].version_id, all_pre_stat_failures[0].version_id);
            assert_eq!(errors[1].code.as_deref(), Some("NoSuchVersion"));
        }
        let mut req = method_only_delete_envelope(Method::DELETE);
        req.install_req_info(crate::storage::req_info::ReqInfo {
            cred: Some(rustfs_credentials::Credentials::default()),
            is_owner: true,
            ..Default::default()
        });
        let error =
            Box::pin(usecase.execute_delete_object_fields(req, bucket.clone(), "retained".to_owned(), retained_id.clone()))
                .await
                .expect_err("single delete must also retain Object Lock protection");
        assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied);
        store
            .get_object_info(
                &bucket,
                "retained",
                &ObjectOptions {
                    versioned: true,
                    version_id: retained_id,
                    ..Default::default()
                },
            )
            .await
            .expect("both rejected deletes preserve the retained version");
        for key in ["healthy", "marker"] {
            let error = store
                .get_object_info(
                    &bucket,
                    key,
                    &ObjectOptions {
                        versioned: true,
                        ..Default::default()
                    },
                )
                .await
                .expect_err("successful entries must actually be removed");
            assert!(is_err_object_not_found(&error) || is_err_version_not_found(&error));
        }
    });
}

#[test]
fn delete_objects_pre_stat_error_preserves_request_scope_and_version_identity() {
    let error = project_delete_objects_pre_stat_error(
        ObjectToDelete::default(),
        false,
        ApiError::from(StorageError::BucketNotFound("missing".to_string())),
    )
    .expect_err("shared bucket loss remains a request failure");
    assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::NoSuchBucket);

    let version = Uuid::new_v4();
    for (version_id, synthetic, expected) in [
        (Some(version), false, Some(version.to_string())),
        (Some(Uuid::nil()), false, Some("null".to_string())),
        (Some(Uuid::nil()), true, None),
        (None, false, None),
    ] {
        let error = project_delete_objects_pre_stat_error(
            ObjectToDelete {
                object_name: "damaged".to_string(),
                version_id,
                ..Default::default()
            },
            synthetic,
            ApiError::from(StorageError::FileCorrupt),
        )
        .expect("metadata corruption belongs to the addressed entry");
        assert_eq!(error.code.as_deref(), Some("InternalError"));
        assert_eq!(error.message.as_deref(), Some("File is corrupted"));
        assert_eq!(error.key.as_deref(), Some("damaged"));
        assert_eq!(error.version_id, expected);
    }
}

#[test]
fn delete_response_version_id_preserves_null_and_synthetic_semantics() {
    let version_id = Uuid::new_v4();

    assert_eq!(delete_response_version_id(Some(version_id), false), Some(version_id.to_string()));
    assert_eq!(delete_response_version_id(Some(Uuid::nil()), false), Some("null".to_string()));
    assert_eq!(delete_response_version_id(Some(Uuid::nil()), true), None);
    assert_eq!(delete_response_version_id(None, false), None);
}

#[test]
fn delete_objects_created_null_marker_response_uses_the_committed_marker_identity() {
    let uuid = Uuid::new_v4();
    assert_eq!(delete_marker_response_version_id(None, true, false), Some("null".to_string()));
    assert_eq!(delete_marker_response_version_id(None, false, false), None);
    assert_eq!(delete_marker_response_version_id(None, true, true), None);
    assert_eq!(delete_marker_response_version_id(Some(uuid), false, false), Some(uuid.to_string()));
    assert_eq!(
        delete_marker_response_version_id(Some(uuid), true, false),
        Some(uuid.to_string()),
        "the committed identity takes precedence over any null fallback"
    );
    assert_eq!(
        delete_marker_response_version_id(Some(Uuid::nil()), false, false),
        Some("null".to_string()),
        "explicit null-marker removal keeps its existing response identity"
    );
    assert_eq!(delete_marker_response_version_id(Some(Uuid::nil()), true, true), None);
}

#[test]
fn delete_entry_response_version_id_echoes_requested_identity_for_marker_removal() {
    let version_id = Uuid::new_v4();

    // Marker removed by explicit null version id: echo `null`.
    assert_eq!(
        delete_entry_response_version_id(None, true, Some(Uuid::nil()), false),
        Some("null".to_string())
    );
    // Marker removed by a real version id: echo that id.
    assert_eq!(
        delete_entry_response_version_id(None, true, Some(version_id), false),
        Some(version_id.to_string())
    );
    // Marker creation (no version in the request): no version identity.
    assert_eq!(delete_entry_response_version_id(None, true, None, false), None);
    // Non-marker deletes keep the committed identity and never fall back.
    assert_eq!(
        delete_entry_response_version_id(Some(version_id), false, Some(Uuid::nil()), false),
        Some(version_id.to_string())
    );
    assert_eq!(delete_entry_response_version_id(None, false, Some(version_id), false), None);
    // Synthetic directory deletes stay without a version identity.
    assert_eq!(delete_entry_response_version_id(None, true, Some(Uuid::nil()), true), None);
}

fn method_only_delete_envelope(method: Method) -> RequestEnvelope {
    delete_envelope(method, http::Uri::from_static("/"), http::Extensions::new())
}

fn delete_envelope(method: Method, uri: http::Uri, extensions: http::Extensions) -> RequestEnvelope {
    RequestEnvelope::from_parts(
        crate::app::RequestHead {
            method,
            uri,
            headers: HeaderMap::new(),
            credentials: None,
            region: None,
            service: None,
        },
        extensions,
    )
}

#[tokio::test]
async fn execute_delete_object_rejects_invalid_object_key() {
    let usecase = DefaultObjectUsecase::without_context();
    let err = Box::pin(usecase.execute_delete_object_fields(
        method_only_delete_envelope(Method::DELETE),
        "test-bucket".to_owned(),
        "bad\0key".to_owned(),
        None,
    ))
    .await
    .unwrap_err();
    assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
}

#[test]
fn delete_not_found_completes_noop_event_with_version_context() {
    temp_env::with_var(rustfs_config::ENV_NOTIFY_ENABLE, Some("true"), || {
        crate::server::refresh_notify_module_enabled();
        for (version_id, expected_version) in [(None, ""), (Some("requested-version".to_string()), "requested-version")] {
            let mut envelope = method_only_delete_envelope(Method::DELETE);
            envelope.install_req_info(crate::storage::req_info::ReqInfo {
                bucket: Some("test-bucket".to_string()),
                object: Some("missing-key".to_string()),
                version_id: version_id.clone(),
                ..Default::default()
            });
            let helper =
                OperationHelper::from_view(&envelope.audit_view(), EventName::ObjectRemovedDelete, S3Operation::DeleteObject);

            let (result, helper) = complete_delete_noop(helper, "test-bucket".to_string(), "missing-key".to_string(), version_id);
            let event = helper.event_args().expect("successful no-op delete should retain an event");

            // The answer carries no member; its 204 is the operation's declared status on both edges.
            let output = result.expect("no-op delete should succeed");
            assert_eq!((output.delete_marker, output.version_id), (None, None));
            assert_eq!(event.event_name, EventName::ObjectRemovedNoOP);
            assert_eq!(event.bucket_name, "test-bucket");
            assert_eq!(event.object.name, "missing-key");
            assert_eq!(event.version_id, expected_version);
        }
    });
    crate::server::refresh_notify_module_enabled();
}

#[test]
fn undo_delete_requires_version_id_to_match_expected_current() {
    let expected = Uuid::new_v4().to_string();
    assert!(validate_undo_delete_version(Some(&expected), Some(&expected)).is_ok());
    let different = Uuid::new_v4().to_string();
    for requested in [Some(different.as_str()), None] {
        let error = validate_undo_delete_version(Some(&expected), requested).unwrap_err();
        assert_eq!(error.code(), &S3ErrorCode::PreconditionFailed);
        assert_eq!(error.message(), Some("At least one of the preconditions you specified did not hold."));
        assert_eq!(error.status_code(), Some(http::StatusCode::PRECONDITION_FAILED));
    }
    assert!(validate_undo_delete_version(None, None).is_ok());
    assert!(validate_undo_delete_version(None, Some(&expected)).is_ok());
}

#[tokio::test]
async fn execute_delete_objects_rejects_empty_object_list() {
    let input = DeleteBatchInput {
        bucket: "test-bucket".to_owned(),
        objects: Vec::new(),
        quiet: None,
    };
    let usecase = DefaultObjectUsecase::without_context();
    let err = usecase
        .execute_delete_objects(method_only_delete_envelope(Method::POST), input)
        .await
        .unwrap_err();
    assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
}

#[tokio::test]
async fn execute_delete_objects_rejects_more_than_one_thousand_objects_before_store_lookup() {
    let input = DeleteBatchInput {
        bucket: "test-bucket".to_owned(),
        objects: (0..1001)
            .map(|idx| DeleteBatchEntry {
                key: format!("test-key-{idx}"),
                ..Default::default()
            })
            .collect(),
        quiet: None,
    };
    let usecase = DefaultObjectUsecase::without_context();
    let err = usecase
        .execute_delete_objects(method_only_delete_envelope(Method::POST), input)
        .await
        .unwrap_err();
    assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
}

#[tokio::test]
async fn execute_delete_objects_returns_internal_error_when_store_uninitialized() {
    let input = DeleteBatchInput {
        bucket: "test-bucket".to_owned(),
        objects: vec![DeleteBatchEntry {
            key: "test-key".to_owned(),
            ..Default::default()
        }],
        quiet: None,
    };
    let usecase = DefaultObjectUsecase::without_context();
    let err = usecase
        .execute_delete_objects(method_only_delete_envelope(Method::POST), input)
        .await
        .unwrap_err();
    assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
    assert_eq!(err.message(), Some("Not init"));
}

#[tokio::test]
#[serial_test::serial]
async fn execute_plain_unversioned_bulk_delete_reaches_storage_for_disabled_and_suspended_buckets() {
    use crate::app::storage_api::test::DeleteAfterObjectLockSnapshotBarrier;
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};

    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
    let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
    for suspended in [false, true] {
        let bucket = format!("delete-objects-contended-{}", Uuid::new_v4());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create authorized bucket");
        let mut reader = PutObjReader::from_vec(b"contended object".to_vec());
        store
            .put_object(&bucket, "object", &mut reader, &ObjectOptions::default())
            .await
            .expect("put contended object");
        if suspended {
            store
                .update_bucket_metadata_config(
                    &bucket,
                    crate::app::storage_api::test::bucket::metadata::BUCKET_VERSIONING_CONFIG,
                    b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>".to_vec(),
                )
                .await
                .expect("suspend fixture versioning");
        }

        let policy_json = format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:DeleteObject"],"Resource":["arn:aws:s3:::{bucket}/*"]}}]}}"#
        );
        let mut metadata = (*store
            .get_bucket_metadata(&bucket)
            .await
            .expect("authorized bucket metadata should be cached"))
        .clone();
        metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("test policy should parse"));
        metadata.policy_config_json = policy_json.clone().into_bytes();
        crate::storage::storage_api::set_bucket_metadata(bucket.clone(), metadata)
            .await
            .expect("publish test bucket policy");

        let writer = store
            .new_ns_lock(&bucket, "object")
            .await
            .expect("open object namespace lock")
            .get_write_lock(tokio::time::Duration::from_secs(5))
            .await
            .expect("hold a concurrent writer's lock");
        let admission = DeleteAfterObjectLockSnapshotBarrier::install(&bucket);
        let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
        let input = DeleteBatchInput {
            bucket: bucket.clone(),
            objects: (0..16)
                .map(|_| DeleteBatchEntry {
                    key: "object".to_owned(),
                    ..Default::default()
                })
                .collect(),
            quiet: None,
        };
        let mut req = method_only_delete_envelope(Method::POST);
        req.install_req_info(crate::storage::req_info::ReqInfo::default());
        let delete = tokio::spawn(async move { usecase.execute_delete_objects(req, input).await });

        tokio::time::timeout(tokio::time::Duration::from_secs(5), admission.wait_until_paused())
            .await
            .expect("a plain batch must reach storage admission without acquiring an advisory read lock");
        drop(writer);
        admission.release();
        let response = tokio::time::timeout(tokio::time::Duration::from_secs(10), delete)
            .await
            .expect("delete finishes once the writer releases the key")
            .expect("delete task joins")
            .expect("delete returns per-entry results");
        let deleted = response.deleted.expect("non-quiet delete");
        assert_eq!(deleted.len(), 16);
        assert!(
            deleted
                .iter()
                .all(|entry| entry.delete_marker.unwrap_or_default() == suspended)
        );
        assert!(response.errors.is_none_or(|errors| errors.is_empty()));
        let read = store
            .get_object_reader(&bucket, "object", None, HeaderMap::new(), &ObjectOptions::default())
            .await;
        assert!(matches!(read, Err(ref error) if is_err_object_not_found(error) || is_err_version_not_found(error)));
        store
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: suspended,
                    ..Default::default()
                },
            )
            .await
            .expect("remove verification bucket");
    }
}

#[tokio::test]
#[serial_test::serial]
async fn execute_delete_objects_rejects_bucket_recreated_before_publication_admission() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};

    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    if current_app_context().is_none() {
        crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
    }
    let context = current_app_context().expect("delete objects generation test requires an AppContext");
    let bucket = format!("delete-objects-generation-{}", Uuid::new_v4());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create authorized bucket generation");
    let mut reader = PutObjReader::from_vec(b"old generation".to_vec());
    store
        .put_object(&bucket, "object", &mut reader, &ObjectOptions::default())
        .await
        .expect("put old-generation object");

    let policy_json = format!(
        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:DeleteObject"],"Resource":["arn:aws:s3:::{bucket}/*"]}}]}}"#
    );
    let mut metadata = (*crate::storage::get_bucket_metadata(&bucket)
        .await
        .expect("authorized bucket metadata should be cached"))
    .clone();
    metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("test policy should parse"));
    metadata.policy_config_json = policy_json.clone().into_bytes();
    crate::storage::storage_api::set_bucket_metadata(bucket.clone(), metadata)
        .await
        .expect("publish test bucket policy");

    let input = DeleteBatchInput {
        bucket: bucket.clone(),
        objects: vec![DeleteBatchEntry {
            key: "object".to_string(),
            version_id: None,
            ..Default::default()
        }],
        quiet: None,
    };
    let mut req = method_only_delete_envelope(Method::POST);
    req.install_req_info(crate::storage::req_info::ReqInfo::default());
    let loaded = Arc::new(tokio::sync::Barrier::new(2));
    let resume = Arc::new(tokio::sync::Barrier::new(2));
    install_delete_objects_generation_test_hook(bucket.clone(), Arc::clone(&loaded), Arc::clone(&resume));

    let usecase = DefaultObjectUsecase::with_context(Some(context));
    let delete = tokio::spawn(async move { usecase.execute_delete_objects(req, input).await });
    loaded.wait().await;

    store
        .delete_bucket(
            &bucket,
            &DeleteBucketOptions {
                force: true,
                ..Default::default()
            },
        )
        .await
        .expect("delete authorized bucket generation");
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("recreate same bucket name");
    let mut metadata = (*crate::storage::get_bucket_metadata(&bucket)
        .await
        .expect("recreated bucket metadata should be cached"))
    .clone();
    metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("test policy should parse"));
    metadata.policy_config_json = policy_json.into_bytes();
    crate::storage::storage_api::set_bucket_metadata(bucket.clone(), metadata)
        .await
        .expect("republish the same policy for admission");
    let mut reader = PutObjReader::from_vec(b"new generation".to_vec());
    store
        .put_object(&bucket, "object", &mut reader, &ObjectOptions::default())
        .await
        .expect("put new-generation object");
    resume.wait().await;

    let err = delete
        .await
        .expect("delete objects task should join")
        .expect_err("the captured generation must not delete from the recreated bucket");
    assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::NoSuchBucket);
    store
        .get_object_info(&bucket, "object", &ObjectOptions::default())
        .await
        .expect("new-generation object must survive the stale batch request");
}

#[tokio::test]
#[serial_test::serial]
async fn bypass_governance_header_requires_an_object_lock_bucket() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};

    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    if current_app_context().is_none() {
        crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
    }
    for (lock_enabled, header, expect_unlocked) in [
        (false, "true", true),
        (false, "false", true),
        (true, "true", false),
        (true, "false", false),
    ] {
        let bucket = format!("bypass-governance-{}-{}", header, Uuid::new_v4().simple());
        store
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    lock_enabled,
                    versioning_enabled: lock_enabled,
                    ..Default::default()
                },
            )
            .await
            .expect("create bypass-governance bucket");
        for key in ["single", "batch"] {
            let mut reader = PutObjReader::from_vec(b"payload".to_vec());
            store
                .put_object(&bucket, key, &mut reader, &ObjectOptions::default())
                .await
                .expect("seed bypass-governance object");
        }

        let mut single_req = method_only_delete_envelope(Method::DELETE);
        single_req
            .headers_mut()
            .insert("x-amz-bypass-governance-retention", HeaderValue::from_str(header).expect("header value"));
        single_req.install_req_info(crate::storage::req_info::ReqInfo {
            cred: Some(rustfs_credentials::Credentials::default()),
            is_owner: true,
            ..Default::default()
        });
        let single = DefaultObjectUsecase::from_global()
            .execute_delete_object_fields(single_req, bucket.clone(), "single".to_owned(), None)
            .await;
        if expect_unlocked {
            let err = single.expect_err("bypass header on a non-lock bucket must fail");
            assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
            assert_eq!(
                err.message(),
                Some("x-amz-bypass-governance-retention is only applicable to Object Lock enabled buckets.")
            );
        } else {
            single.expect("bypass header on an Object Lock bucket must succeed");
        }

        let batch_input = DeleteBatchInput {
            bucket: bucket.clone(),
            objects: vec![DeleteBatchEntry {
                key: "batch".to_owned(),
                ..Default::default()
            }],
            quiet: None,
        };
        let mut batch_req = method_only_delete_envelope(Method::POST);
        batch_req
            .headers_mut()
            .insert("x-amz-bypass-governance-retention", HeaderValue::from_str(header).expect("header value"));
        batch_req.install_req_info(crate::storage::req_info::ReqInfo {
            cred: Some(rustfs_credentials::Credentials::default()),
            is_owner: true,
            ..Default::default()
        });
        let batch = DefaultObjectUsecase::from_global()
            .execute_delete_objects(batch_req, batch_input)
            .await;
        if expect_unlocked {
            let err = batch.expect_err("bypass header on a non-lock bucket must fail");
            assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
            assert_eq!(
                err.message(),
                Some("x-amz-bypass-governance-retention is only applicable to Object Lock enabled buckets.")
            );
        } else {
            batch.expect("bypass header on an Object Lock bucket must succeed");
        }

        if expect_unlocked {
            for key in ["single", "batch"] {
                store
                    .get_object_info(&bucket, key, &ObjectOptions::default())
                    .await
                    .expect("rejected bypass delete must leave the object in place");
            }
            store
                .delete_bucket(
                    &bucket,
                    &DeleteBucketOptions {
                        force: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("clean up bypass-governance bucket");
        } else {
            let listed = store
                .clone()
                .list_object_versions(&bucket, "", None, None, None, 1000)
                .await
                .expect("list bypass-governance versions");
            for object in listed.objects {
                let version_id = Some(object.version_id.unwrap_or_default().to_string());
                store
                    .delete_object(
                        &bucket,
                        &object.name,
                        ObjectOptions {
                            versioned: true,
                            version_id,
                            object_lock_delete: Some(StorageObjectLockDeleteOptions { bypass_governance: true }),
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("delete bypass-governance version");
            }
            store
                .delete_bucket(&bucket, &DeleteBucketOptions::default())
                .await
                .expect("clean up Object Lock bypass-governance bucket");
        }
    }
}

#[tokio::test]
#[serial_test::serial]
async fn empty_bypass_governance_header_is_absent_on_non_lock_buckets() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};

    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    if current_app_context().is_none() {
        crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
    }
    let bucket = format!("bypass-governance-empty-{}", Uuid::new_v4().simple());
    store
        .make_bucket(
            &bucket,
            &MakeBucketOptions {
                lock_enabled: false,
                versioning_enabled: false,
                ..Default::default()
            },
        )
        .await
        .expect("create non-lock bucket");
    for key in ["single", "batch"] {
        let mut reader = PutObjReader::from_vec(b"payload".to_vec());
        store
            .put_object(&bucket, key, &mut reader, &ObjectOptions::default())
            .await
            .expect("seed non-lock object");
    }

    let mut single_req = method_only_delete_envelope(Method::DELETE);
    single_req
        .headers_mut()
        .insert("x-amz-bypass-governance-retention", HeaderValue::from_static(""));
    single_req.install_req_info(crate::storage::req_info::ReqInfo {
        cred: Some(rustfs_credentials::Credentials::default()),
        is_owner: true,
        ..Default::default()
    });
    DefaultObjectUsecase::from_global()
        .execute_delete_object_fields(single_req, bucket.clone(), "single".to_owned(), None)
        .await
        .expect("a lone empty bypass header is decoded as absent on a non-lock bucket");
    assert!(
        store
            .get_object_info(&bucket, "single", &ObjectOptions::default())
            .await
            .is_err(),
        "delete with an empty bypass header must still delete the object"
    );

    let batch_input = DeleteBatchInput {
        bucket: bucket.clone(),
        objects: vec![DeleteBatchEntry {
            key: "batch".to_owned(),
            ..Default::default()
        }],
        quiet: None,
    };
    let mut batch_req = method_only_delete_envelope(Method::POST);
    batch_req
        .headers_mut()
        .insert("x-amz-bypass-governance-retention", HeaderValue::from_static(""));
    batch_req.install_req_info(crate::storage::req_info::ReqInfo {
        cred: Some(rustfs_credentials::Credentials::default()),
        is_owner: true,
        ..Default::default()
    });
    DefaultObjectUsecase::from_global()
        .execute_delete_objects(batch_req, batch_input)
        .await
        .expect("a lone empty bypass header is decoded as absent for DeleteObjects on a non-lock bucket");
    assert!(
        store
            .get_object_info(&bucket, "batch", &ObjectOptions::default())
            .await
            .is_err(),
        "batch delete with an empty bypass header must still delete the object"
    );

    store
        .delete_bucket(
            &bucket,
            &DeleteBucketOptions {
                force: true,
                ..Default::default()
            },
        )
        .await
        .expect("clean up non-lock bucket");
}

#[tokio::test]
async fn execute_delete_object_allows_non_force_request_without_req_info_until_store_lookup() {
    let err = DefaultObjectUsecase::without_context()
        .execute_delete_object_fields(
            method_only_delete_envelope(Method::DELETE),
            "test-bucket".to_owned(),
            "test-key".to_owned(),
            None,
        )
        .await
        .expect_err("an uninitialized store should be reported after non-force admission");
    assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
    assert_eq!(err.message(), Some("Not init"));
}

#[test]
fn delete_objects_key_normalization_matches_addressed_path_keys() {
    use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
    use rustfs_gateway::{Limits, MetaView, TargetKind, WireRequest};
    use rustfs_gateway_types::{BucketName, NamePolicy, NameRejection, SlashPolicy};

    const PATH_ESCAPE: &AsciiSet = &NON_ALPHANUMERIC.remove(b'/');
    let names = NamePolicy::default()
        .with_legacy_rustfs_key_floor()
        .with_legacy_rustfs_path_split()
        .with_slash_policy(SlashPolicy::RustfsLegacy);
    let bucket = BucketName::materialize("test-bucket", &names).unwrap();
    // Both addressing styles in s3s 5761ddf returned these keys after the URL had been decoded.
    for (key, expected) in [
        ("plain", "plain"),
        ("/a/b", "a/b"),
        ("//a/b", "a/b"),
        ("/dir///sub//file", "dir/sub/file"),
        ("/dir///", "dir/"),
        ("/", "/"),
        ("///", "/"),
        ("dir//file", "dir//file"),
        ("/literal%2F+名", "literal%2F+名"),
        ("/dir/../file", "dir/../file"),
        ("/dir/./file", "dir/./file"),
        ("/dir\\file", "dir\\file"),
        ("/a\0b", "a\0b"),
    ] {
        assert_eq!(normalize_delete_object_key(key), expected, "XML key {key:?}");
        // XML keys are decoded data. Supply the same bytes, encoded once, to the HTTP reader.
        let encoded = utf8_percent_encode(key, PATH_ESCAPE).to_string();
        for (path, host, host_bucket) in [
            (format!("/test-bucket/{encoded}"), "localhost", None),
            (format!("/{encoded}"), "test-bucket.localhost", Some(bucket.clone())),
        ] {
            let request = http::Request::builder()
                .method(Method::DELETE)
                .uri(path)
                .header("host", host)
                .body(())
                .unwrap();
            let wire = WireRequest::accept(request, &Limits::default()).expect("valid wire request");
            let view = MetaView::addressed_with(&wire, TargetKind::Object, host_bucket, &names);
            if key.contains('\0') {
                // The native key floor rejects NUL before storage receives it.
                assert_eq!(view.unwrap_err().key_rejection(), Some(&NameRejection::Nul), "{host} {key:?}");
            } else {
                let view = view.expect("valid object path");
                assert_eq!(view.bucket(), Some(&bucket), "{host} {key:?}");
                assert_eq!(view.key().unwrap().as_str(), expected, "{host} {key:?}");
            }
        }
    }
    assert_eq!(normalize_delete_object_key(""), "");
}

#[test]
fn delete_objects_audit_details_include_only_successful_request_entries() {
    let requested = vec![
        DeleteBatchEntry {
            key: "/first-key".to_string(),
            version_id: None,
            ..Default::default()
        },
        DeleteBatchEntry {
            key: "denied-key".to_string(),
            version_id: Some(Uuid::new_v4().to_string()),
            ..Default::default()
        },
        DeleteBatchEntry {
            key: "//versioned-key".to_string(),
            version_id: Some("requested-version".to_string()),
            ..Default::default()
        },
    ];

    let objects = successful_delete_audit_objects(&requested, [true, false, true]);

    assert_eq!(
        objects,
        vec![
            AuditObjectVersion::new("first-key".to_string(), None),
            AuditObjectVersion::new("versioned-key".to_string(), Some("requested-version".to_string())),
        ]
    );
}

#[test]
fn delete_objects_audit_details_are_empty_when_every_entry_fails() {
    let requested = vec![DeleteBatchEntry {
        key: "failed-key".to_string(),
        version_id: None,
        ..Default::default()
    }];

    assert!(successful_delete_audit_objects(&requested, [false]).is_empty());
}

#[test]
fn normalize_delete_objects_version_id_preserves_explicit_null_marker() {
    let (wire_version_id, internal_version_id) =
        normalize_delete_objects_version_id(Some("null".to_string())).expect("null version marker should parse");

    assert_eq!(wire_version_id.as_deref(), Some("null"));
    assert_eq!(internal_version_id, Some(Uuid::nil()));

    let (wire_version_id, internal_version_id) =
        normalize_delete_objects_version_id(Some(" \t ".to_string())).expect("empty version marker should normalize");
    assert_eq!(wire_version_id, None);
    assert_eq!(internal_version_id, None);
}

#[test]
fn delete_objects_condition_parser_preserves_presence_and_rejects_version_combinations() {
    let object = DeleteBatchEntry {
        key: "key".to_string(),
        ..Default::default()
    };
    assert_eq!(parse_delete_objects_condition(&object).expect("missing ETag is unconditional"), None);
    for etag in ["", "\"\"", " \t "] {
        let error = parse_delete_objects_condition(&DeleteBatchEntry {
            e_tag: Some(DeleteBatchETag {
                value: etag.to_string(),
                weak: false,
            }),
            ..object.clone()
        })
        .expect_err("an explicit empty ETag must never become an unconditional delete");
        assert_eq!(error.code.as_deref(), Some("InvalidArgument"));
        assert_eq!(error.key.as_deref(), Some("key"));
    }
    for version in ["null", "", "bad-version"] {
        let error = parse_delete_objects_condition(&DeleteBatchEntry {
            e_tag: Some(DeleteBatchETag {
                value: "*".to_string(),
                weak: false,
            }),
            version_id: Some(version.to_string()),
            ..object.clone()
        })
        .expect_err("any explicit VersionId is unsupported with a condition");
        assert_eq!(error.code.as_deref(), Some("InvalidRequest"));
        assert_eq!(error.version_id.as_deref(), Some(version));
    }
}

#[test]
fn delete_objects_action_identity_deduplicates_actions_without_losing_historical_targets() {
    let current = StorageDeletedObject {
        object_name: "key".to_string(),
        ..Default::default()
    };
    assert_eq!(
        delete_objects_action_identity(&current, None),
        delete_objects_action_identity(&current, Some(Uuid::nil()))
    );
    let historical = Uuid::new_v4();
    assert_ne!(
        delete_objects_action_identity(&current, None),
        delete_objects_action_identity(&current, Some(historical))
    );
    let marker = StorageDeletedObject {
        delete_marker: true,
        delete_marker_version_id: Some(historical),
        ..current
    };
    assert_ne!(
        delete_objects_action_identity(&marker, None),
        delete_objects_action_identity(&marker, Some(historical))
    );
}

#[test]
fn delete_objects_action_identity_counts_a_shared_marker_once() {
    let marker = StorageDeletedObject {
        object_name: "nested/object".to_owned(),
        delete_marker: true,
        delete_marker_version_id: Some(Uuid::from_u128(1)),
        ..Default::default()
    };
    let alias = StorageDeletedObject {
        object_name: r"nested\object".to_owned(),
        coalesced_delete_marker_key: Some(marker.object_name.clone()),
        ..marker.clone()
    };
    let mut committed_actions = HashSet::new();
    assert!(committed_actions.insert(delete_objects_action_identity(&marker, None)));
    assert!(!committed_actions.insert(delete_objects_action_identity(&alias, None)));

    let another_marker = StorageDeletedObject {
        delete_marker_version_id: Some(Uuid::from_u128(2)),
        ..alias.clone()
    };
    assert!(committed_actions.insert(delete_objects_action_identity(&another_marker, None)));
    for id in [Uuid::from_u128(1), Uuid::from_u128(2)] {
        assert!(committed_actions.insert(delete_objects_action_identity(&marker, Some(id))));
    }

    let null_marker = StorageDeletedObject {
        delete_marker_version_id: None,
        ..marker
    };
    let null_alias = StorageDeletedObject {
        delete_marker_version_id: Some(Uuid::nil()),
        ..alias
    };
    assert!(committed_actions.insert(delete_objects_action_identity(&null_marker, None)));
    assert!(!committed_actions.insert(delete_objects_action_identity(&null_alias, None)));
    assert!(committed_actions.insert(delete_objects_action_identity(&null_marker, Some(Uuid::nil()))));
    let independent_null_marker = StorageDeletedObject {
        coalesced_delete_marker_key: None,
        ..null_alias
    };
    assert!(committed_actions.insert(delete_objects_action_identity(&independent_null_marker, None)));
}

#[test]
fn delete_objects_condition_parser_rejects_weak_validators_without_dropping_the_condition() {
    for value in ["current-etag", "*", ""] {
        let object = DeleteBatchEntry {
            key: "key".to_string(),
            e_tag: Some(DeleteBatchETag {
                value: value.to_string(),
                weak: true,
            }),
            ..Default::default()
        };
        let error = parse_delete_objects_condition(&object)
            .expect_err("a weak validator must fail instead of falling back to an unconditional delete");
        assert_eq!(error.code.as_deref(), Some("InvalidArgument"));
        assert_eq!(error.key.as_deref(), Some("key"));
    }
    let object = DeleteBatchEntry {
        key: "key".to_string(),
        e_tag: Some(DeleteBatchETag {
            value: "current-etag".to_string(),
            weak: false,
        }),
        ..Default::default()
    };
    assert_eq!(
        parse_delete_objects_condition(&object).expect("strong validator retains its condition"),
        Some(DeleteObjectCondition::MatchEtag("current-etag".to_string()))
    );
}

#[test]
fn delete_objects_treats_raw_io_not_found_as_idempotent() {
    assert!(is_delete_objects_not_found(&StorageError::FileNotFound));
    assert!(is_delete_objects_not_found(&StorageError::Io(std::io::Error::from(
        std::io::ErrorKind::NotFound,
    ))));
    assert!(!is_delete_objects_not_found(&StorageError::Io(std::io::Error::from(
        std::io::ErrorKind::PermissionDenied,
    ))));
    assert!(!is_delete_objects_not_found(&StorageError::DiskNotFound));
}

#[test]
fn delete_objects_result_reducer_reports_raw_not_found_as_deleted() {
    let object = ObjectToDelete {
        object_name: "missing-key".to_string(),
        ..Default::default()
    };
    let deleted = StorageDeletedObject {
        object_name: object.object_name.clone(),
        ..Default::default()
    };
    let error = StorageError::Io(std::io::Error::from(std::io::ErrorKind::NotFound));

    let deleted = reduce_delete_objects_result(&object, &deleted, Some(&error), false)
        .expect("raw not-found must produce a deleted result");
    assert_eq!(deleted.object_name, "missing-key");
}

#[test]
fn delete_objects_result_reducer_preserves_conditional_not_found_errors() {
    let object = ObjectToDelete {
        object_name: "missing-key".to_string(),
        delete_condition: Some(DeleteObjectCondition::Exists),
        ..Default::default()
    };
    let deleted = StorageDeletedObject {
        object_name: object.object_name.clone(),
        ..Default::default()
    };
    let error = reduce_delete_objects_result(&object, &deleted, Some(&StorageError::FileNotFound), false)
        .expect_err("a failed existence condition is not an idempotent successful delete");
    assert_eq!(error.key.as_deref(), Some("missing-key"));
    assert_eq!(error.code.as_deref(), Some("NoSuchKey"));
}

#[test]
fn delete_objects_embedded_service_unavailable_records_s3_503_metrics() {
    use metrics::with_local_recorder;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use rustfs_io_metrics::s3_http_metrics::{S3HttpRequestGuard, observe_s3_http_operation};
    use rustfs_lock::LockError;
    use rustfs_s3_ops::S3Operation;

    let collect_counts = |recorder: &DebuggingRecorder| {
        let mut counts = BTreeMap::new();
        for (key, _, _, value) in recorder.snapshotter().snapshot().into_vec() {
            if key.key().name() != "rustfs_s3_503_responses_total" {
                continue;
            }
            let labels: BTreeMap<_, _> = key.key().labels().map(|label| (label.key(), label.value())).collect();
            let DebugValue::Counter(total) = value else {
                panic!("rustfs_s3_503_responses_total must be a counter");
            };
            counts.insert((labels["op"].to_owned(), labels["code"].to_owned(), labels["subcause"].to_owned()), total);
        }
        counts
    };

    // 1. Committed multi-object HTTP 200 response emits exact typed subcauses,
    // including namespace_lock_unavailable and namespace_lock_timeout.
    let recorder = DebuggingRecorder::new();
    with_local_recorder(&recorder, || {
        let mut guard = S3HttpRequestGuard::new("POST");
        guard.in_scope(|| {
            observe_s3_http_operation(S3Operation::DeleteObjects);
            let object = ObjectToDelete {
                object_name: "hot-key".to_string(),
                ..Default::default()
            };
            let mut pending_metrics = Vec::new();

            let lock_quorum_err = StorageError::NamespaceLockQuorumUnavailable {
                mode: "delete_objects_commit",
                bucket: "bucket".to_owned(),
                object: "hot-key".to_owned(),
                required: 3,
                achieved: 1,
            };
            let ReducedDeleteObject::Failed {
                error: err,
                embedded_503: metric,
            } = reduce_delete_objects_result_with_503(&object, Some(&lock_quorum_err), false)
            else {
                panic!("lock quorum error should produce embedded error");
            };
            assert_eq!(err.code.as_deref(), Some("ServiceUnavailable"));
            pending_metrics.push(metric);

            let lock_timeout_err = StorageError::Lock(LockError::Timeout {
                resource: "bucket/hot-key".to_owned(),
                timeout: std::time::Duration::from_secs(5),
            });
            let ReducedDeleteObject::Failed {
                error: err,
                embedded_503: metric,
            } = reduce_delete_objects_result_with_503(&object, Some(&lock_timeout_err), false)
            else {
                panic!("lock timeout error should produce embedded error");
            };
            assert_eq!(err.code.as_deref(), Some("ServiceUnavailable"));
            pending_metrics.push(metric);

            let ReducedDeleteObject::Failed {
                error: err,
                embedded_503: metric,
            } = reduce_delete_objects_result_with_503(&object, Some(&StorageError::ErasureWriteQuorum), false)
            else {
                panic!("write quorum error should produce embedded error");
            };
            assert_eq!(err.code.as_deref(), Some("ServiceUnavailable"));
            pending_metrics.push(metric);

            // Non-503 embedded error must produce None and never increment the 503 counter.
            let ReducedDeleteObject::Failed {
                embedded_503: metric, ..
            } = reduce_delete_objects_result_with_503(&object, Some(&StorageError::PreconditionFailed), false)
            else {
                panic!("precondition error should produce embedded error");
            };
            assert!(metric.is_none());
            pending_metrics.push(metric);

            // Pre-stat 503 error must remain buffered until final emission.
            let pre_stat_err = ApiError::from(StorageError::ErasureReadQuorum);
            let (batch_err, metric) = project_delete_objects_pre_stat_error_with_503(object, false, pre_stat_err)
                .expect("pre-stat 503 becomes embedded DeleteBatchError");
            assert_eq!(batch_err.code.as_deref(), Some("ServiceUnavailable"));
            pending_metrics.push(metric);

            // Nothing should be emitted before the HTTP 200 multi-object response is finalized.
            assert!(collect_counts(&recorder).is_empty());

            emit_delete_objects_embedded_503_metrics(pending_metrics);
        });
        guard.response(200);
    });

    let counts = collect_counts(&recorder);
    assert_eq!(
        counts.get(&(
            "s3:DeleteObjects".to_owned(),
            "ServiceUnavailable".to_owned(),
            "namespace_lock_unavailable".to_owned()
        )),
        Some(&1)
    );
    assert_eq!(
        counts.get(&(
            "s3:DeleteObjects".to_owned(),
            "ServiceUnavailable".to_owned(),
            "namespace_lock_timeout".to_owned()
        )),
        Some(&1)
    );
    assert_eq!(
        counts.get(&(
            "s3:DeleteObjects".to_owned(),
            "ServiceUnavailable".to_owned(),
            "storage_write_quorum".to_owned()
        )),
        Some(&1)
    );
    assert_eq!(
        counts.get(&(
            "s3:DeleteObjects".to_owned(),
            "ServiceUnavailable".to_owned(),
            "storage_read_quorum".to_owned()
        )),
        Some(&1)
    );
    assert_eq!(
        counts.values().sum::<u64>(),
        4,
        "expected exactly four embedded 503 attributions, got {counts:?}"
    );

    // 2. If a later NoSuchBucket aborts the pre-stat loop, earlier pre-stat 503 entries
    // are discarded and must not emit counters.
    let aborted_recorder = DebuggingRecorder::new();
    with_local_recorder(&aborted_recorder, || {
        let mut guard = S3HttpRequestGuard::new("POST");
        guard.in_scope(|| {
            observe_s3_http_operation(S3Operation::DeleteObjects);
            let first = ObjectToDelete {
                object_name: "k1".to_string(),
                ..Default::default()
            };
            let second = ObjectToDelete {
                object_name: "k2".to_string(),
                ..Default::default()
            };
            let pre_stat_results = [
                (first, ApiError::from(StorageError::ErasureReadQuorum)),
                (second, ApiError::from(StorageError::BucketNotFound("bucket".to_owned()))),
            ];
            let aborted: S3Result<Vec<Option<Embedded503Metric>>> = pre_stat_results
                .into_iter()
                .map(|(obj, err)| project_delete_objects_pre_stat_error_with_503(obj, false, err).map(|(_, metric)| metric))
                .collect();
            assert!(aborted.is_err(), "NoSuchBucket must abort the shared DeleteObjects request");
        });
        guard.response(404);
    });
    assert!(
        collect_counts(&aborted_recorder).is_empty(),
        "discarded pre-stat 503 entries must not emit counters when NoSuchBucket aborts the batch"
    );
}

#[test]
fn delete_objects_storage_diagnostics_preserve_mixed_result_semantics() {
    let mut objects = (0..7)
        .map(|index| ObjectToDelete {
            object_name: format!("key-{index}"),
            ..Default::default()
        })
        .collect::<Vec<_>>();
    objects[2].delete_condition = Some(DeleteObjectCondition::Exists);
    let errors = vec![
        None,
        Some(StorageError::FileNotFound),
        Some(StorageError::FileNotFound),
        Some(StorageError::NamespaceLockQuorumUnavailable {
            mode: "delete_objects_commit",
            bucket: "bucket".to_owned(),
            object: "key-3".to_owned(),
            required: 1,
            achieved: 0,
        }),
        Some(StorageError::ErasureWriteQuorum),
        Some(StorageError::Timeout),
        Some(StorageError::PreconditionFailed),
    ];
    assert_eq!(
        delete_objects_storage_error_counts(&objects, &errors),
        BTreeMap::from([
            ("condition", 1),
            ("namespace_lock_quorum", 1),
            ("not_found", 1),
            ("timeout", 1),
            ("write_quorum", 1),
        ])
    );
    let deleted = StorageDeletedObject::default();
    let results = objects
        .iter()
        .zip(&errors)
        .map(|(object, error)| reduce_delete_objects_result(object, &deleted, error.as_ref(), false))
        .collect::<Vec<_>>();
    assert!(results[0].is_ok(), "a successful storage result remains successful");
    assert!(results[1].is_ok(), "ordinary missing objects remain idempotent success");
    assert_eq!(
        results[2]
            .as_ref()
            .expect_err("conditional missing object must fail")
            .code
            .as_deref(),
        Some("NoSuchKey")
    );
    assert_eq!(
        results[3]
            .as_ref()
            .expect_err("lost namespace fence must fail")
            .code
            .as_deref(),
        Some("ServiceUnavailable")
    );
    assert!(results[4..].iter().all(Result::is_err));
}

#[test]
#[serial_test::serial]
fn execute_delete_objects_conditions_authorize_per_entry_and_keep_quiet_errors() {
    crate::app::gating_test_env::run_large_stack_test("conditional-bulk-delete-api", || async {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        if current_app_context().is_none() {
            crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        }
        let bucket = format!("conditional-bulk-api-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create conditional bulk-delete bucket");
        let mut readable_etag = String::new();
        let mut denied_etag = String::new();
        let mut total_size = 0;
        for key in [
            "readable",
            "denied",
            "wildcard",
            "unconditional",
            "invalid",
            "version-combination",
        ] {
            let object = store
                .put_object(
                    &bucket,
                    key,
                    &mut PutObjReader::from_vec(format!("payload-{key}").into_bytes()),
                    &ObjectOptions::default(),
                )
                .await
                .expect("seed object before request authorization");
            if key == "readable" {
                readable_etag = object.etag.expect("readable fixture has an ETag");
            } else if key == "denied" {
                denied_etag = object.etag.expect("denied fixture has an ETag");
            }
            total_size += u64::try_from(object.size).expect("fixture size is nonnegative");
        }
        crate::app::storage_api::test::data_usage::seed_bucket_usage_memory_for_test(&bucket, total_size).await;
        let policy_json = format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:DeleteObject"],"Resource":["arn:aws:s3:::{bucket}/*"]}},{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:GetObject"],"Resource":["arn:aws:s3:::{bucket}/readable"]}},{{"Effect":"Deny","Principal":{{"AWS":"*"}},"Action":["s3:GetObject"],"Resource":["arn:aws:s3:::{bucket}/denied","arn:aws:s3:::{bucket}/wildcard"]}}]}}"#
        );
        let mut metadata = (*crate::storage::get_bucket_metadata(&bucket)
            .await
            .expect("test bucket metadata"))
        .clone();
        metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("parse conditional delete policy"));
        metadata.policy_config_json = policy_json.into_bytes();
        crate::storage::storage_api::set_bucket_metadata(bucket.clone(), metadata)
            .await
            .expect("publish conditional delete authorization policy");
        let strong = |value| DeleteBatchETag { value, weak: false };
        let requests = vec![
            DeleteBatchEntry {
                key: "readable".to_string(),
                e_tag: Some(strong(readable_etag.clone())),
                ..Default::default()
            },
            DeleteBatchEntry {
                key: "readable".to_string(),
                e_tag: Some(strong("stale-etag".to_string())),
                ..Default::default()
            },
            DeleteBatchEntry {
                key: "readable".to_string(),
                e_tag: Some(strong(readable_etag)),
                ..Default::default()
            },
            DeleteBatchEntry {
                key: "denied".to_string(),
                e_tag: Some(strong(denied_etag)),
                ..Default::default()
            },
            DeleteBatchEntry {
                key: "wildcard".to_string(),
                e_tag: Some(strong("*".to_string())),
                ..Default::default()
            },
            DeleteBatchEntry {
                key: "missing".to_string(),
                e_tag: Some(strong("*".to_string())),
                ..Default::default()
            },
            DeleteBatchEntry {
                key: "invalid".to_string(),
                e_tag: Some(strong("".to_string())),
                ..Default::default()
            },
            DeleteBatchEntry {
                key: "version-combination".to_string(),
                e_tag: Some(strong("*".to_string())),
                version_id: Some("null".to_string()),
                ..Default::default()
            },
            DeleteBatchEntry {
                key: "unconditional".to_string(),
                ..Default::default()
            },
        ];
        let input = DeleteBatchInput {
            bucket: bucket.clone(),
            objects: requests,
            quiet: Some(false),
        };
        let mut req = method_only_delete_envelope(Method::POST);
        req.install_req_info(crate::storage::req_info::ReqInfo::default());
        let usecase = DefaultObjectUsecase::from_global();
        let response = usecase
            .execute_delete_objects(req, input)
            .await
            .expect("mixed batch returns per-entry outcomes");
        let deleted = response
            .deleted
            .expect("non-quiet batch reports every successful input entry");
        assert_eq!(
            deleted.iter().map(|object| object.key.as_deref()).collect::<Vec<_>>(),
            vec![Some("readable"), Some("readable"), Some("wildcard"), Some("unconditional")],
            "duplicate actions preserve both original input results"
        );
        let errors = response.errors.expect("failed entries remain visible in Quiet mode");
        let actual = errors
            .iter()
            .map(|error| (error.key.as_deref(), error.code.as_deref()))
            .collect::<Vec<_>>();
        assert_eq!(
            actual,
            vec![
                (Some("readable"), Some("PreconditionFailed")),
                (Some("denied"), Some("AccessDenied")),
                (Some("missing"), Some("NoSuchKey")),
                (Some("invalid"), Some("InvalidArgument")),
                (Some("version-combination"), Some("InvalidRequest")),
            ]
        );
        for key in ["denied", "invalid", "version-combination"] {
            store
                .get_object_info(&bucket, key, &ObjectOptions::default())
                .await
                .expect("rejected entry preserves data");
        }
        for key in ["readable", "wildcard", "unconditional"] {
            let error = store
                .get_object_info(&bucket, key, &ObjectOptions::default())
                .await
                .expect_err("successful entry deletes data");
            assert!(is_err_object_not_found(&error));
        }
        let mut usage = rustfs_data_usage::DataUsageInfo::default();
        crate::app::storage_api::test::data_usage::apply_bucket_usage_memory_overlay(&mut usage).await;
        let retained_size = ["denied", "invalid", "version-combination"]
            .into_iter()
            .map(|key| u64::try_from(format!("payload-{key}").len()).expect("fixture sizes fit u64"))
            .sum::<u64>();
        assert_eq!(
            usage.buckets_usage.get(&bucket).map(|value| value.size),
            Some(retained_size),
            "duplicate success and failed conditions must not subtract additional object bytes"
        );

        let quiet_input = DeleteBatchInput {
            bucket: bucket.clone(),
            objects: vec![
                DeleteBatchEntry {
                    key: "unconditional".to_string(),
                    ..Default::default()
                },
                DeleteBatchEntry {
                    key: "missing".to_string(),
                    e_tag: Some(strong("*".to_string())),
                    ..Default::default()
                },
            ],
            quiet: Some(true),
        };
        let mut quiet_req = method_only_delete_envelope(Method::POST);
        quiet_req.install_req_info(crate::storage::req_info::ReqInfo::default());
        let quiet_response = usecase
            .execute_delete_objects(quiet_req, quiet_input)
            .await
            .expect("quiet batch succeeds");
        assert!(quiet_response.deleted.is_none(), "Quiet hides only successful entries");
        let quiet_errors = quiet_response.errors.expect("Quiet preserves errors");
        assert_eq!(quiet_errors.len(), 1);
        assert_eq!(quiet_errors[0].key.as_deref(), Some("missing"));
        assert_eq!(quiet_errors[0].code.as_deref(), Some("NoSuchKey"));
        store
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: true,
                    ..Default::default()
                },
            )
            .await
            .expect("remove fixture bucket");
    });
}

#[test]
fn invalid_delete_key_still_records_an_audit() {
    crate::app::gating_test_env::run_large_stack_test("invalid-delete-audit", || async {
        let bucket = format!("invalid-delete-audit-{}", Uuid::new_v4());
        let probe = crate::app::storage_api::object_usecase::helper::MutationCompletionProbe::install(&bucket);
        let envelope = delete_envelope(Method::DELETE, format!("/{bucket}/key").parse().expect("URI"), http::Extensions::new());
        let error = Box::pin(DefaultObjectUsecase::from_global().execute_delete_object_fields(
            envelope,
            bucket,
            "bad\0key".to_owned(),
            None,
        ))
        .await
        .expect_err("invalid key");
        assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
        let audits = probe.audits.lock().expect("audits");
        assert_eq!(audits.len(), 1);
        assert_eq!(audits[0].api.status.as_deref(), Some("failure"));
        assert!(probe.events.lock().expect("events").is_empty());
    });
}

#[test]
#[serial_test::serial]
fn cancelled_delete_requests_complete_audit_and_notifications() {
    crate::app::gating_test_env::run_large_stack_test("owned-delete-events", || async {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        let (store, context) = real_store_test_context().await;
        for batch in [false, true] {
            let bucket = format!("delete-owned-event-{}", Uuid::new_v4());
            store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("bucket");
            for key in ["first", "second"] {
                let mut reader = PutObjReader::from_vec(b"object".to_vec());
                store
                    .put_object(&bucket, key, &mut reader, &ObjectOptions::default())
                    .await
                    .expect("object");
            }
            let policy_json = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:DeleteObject","s3:DeleteObjectVersion"],"Resource":["arn:aws:s3:::{bucket}/*"]}}]}}"#
            );
            let mut metadata = (*crate::storage::get_bucket_metadata(&bucket).await.expect("metadata")).clone();
            metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("policy"));
            metadata.policy_config_json = policy_json.into_bytes();
            crate::storage::storage_api::set_bucket_metadata(bucket.clone(), metadata)
                .await
                .expect("policy metadata");
            let probe = crate::app::storage_api::object_usecase::helper::MutationCompletionProbe::install(&bucket);
            let (entered, resume) = probe.pause_after_commit();
            let usecase = DefaultObjectUsecase::with_context(Some(context.clone()));
            let request_bucket = bucket.clone();
            let guards = TableDataPlanePublicationGuards::default();
            let publication = Arc::downgrade(&guards.state);
            let deletion = tokio::spawn(async move {
                if batch {
                    let input = DeleteBatchInput {
                        bucket: request_bucket.clone(),
                        objects: ["first", "second"]
                            .into_iter()
                            .map(|key| DeleteBatchEntry {
                                key: key.to_owned(),
                                ..Default::default()
                            })
                            .collect(),
                        quiet: Some(false),
                    };
                    let mut request = delete_envelope(
                        Method::POST,
                        format!("/{request_bucket}").parse().expect("URI"),
                        http::Extensions::new(),
                    );
                    request.install_table_publication_guards(guards);
                    request.install_req_info(crate::storage::req_info::ReqInfo::default());
                    usecase.execute_delete_objects(request, input).await.map(|_| ())
                } else {
                    let mut envelope = delete_envelope(
                        Method::DELETE,
                        format!("/{request_bucket}/first").parse().expect("URI"),
                        http::Extensions::new(),
                    );
                    envelope.install_table_publication_guards(guards);
                    usecase
                        .execute_delete_object_fields(envelope, request_bucket, "first".to_owned(), None)
                        .await
                        .map(|_| ())
                }
            });
            tokio::time::timeout(std::time::Duration::from_secs(10), entered.wait())
                .await
                .expect("committed delete");
            deletion.abort();
            assert!(deletion.await.expect_err("cancel waiter").is_cancelled());
            assert!(
                publication.upgrade().is_some(),
                "the delete owner must retain publication guards after disconnect"
            );
            resume.wait().await;
            probe.wait_for(1, if batch { 2 } else { 1 }).await;
            assert!(
                store
                    .get_object_info(&bucket, "first", &ObjectOptions::default())
                    .await
                    .is_err()
            );
            let audits = probe.audits.lock().expect("audits");
            assert_eq!(audits.len(), 1);
            assert_eq!(audits[0].api.status.as_deref(), Some("success"));
            let events = probe.events.lock().expect("events");
            assert_eq!(events.len(), if batch { 2 } else { 1 });
            assert!(events.iter().all(|event| event.event_name == EventName::ObjectRemovedDelete));
        }
    });
}

#[test]
#[serial_test::serial]
fn recursive_delete_holds_writer_exclusion_after_authorization() {
    crate::app::gating_test_env::run_large_stack_test("recursive-delete-writer-exclusion", || async {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};
        use std::time::Duration;

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        if current_app_context().is_none() {
            crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        }
        let context = current_app_context().expect("recursive delete test requires an AppContext");
        let bucket = format!("recursive-delete-writer-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create test bucket");
        let mut reader = PutObjReader::from_vec(b"old".to_vec());
        store
            .put_object(&bucket, "folder/old", &mut reader, &ObjectOptions::default())
            .await
            .expect("seed old object");

        let policy_json = format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:DeleteObject","s3:DeleteObjectVersion"],"Resource":["arn:aws:s3:::{bucket}/*"]}}]}}"#
        );
        let mut metadata = (*crate::storage::get_bucket_metadata(&bucket)
            .await
            .expect("load test metadata"))
        .clone();
        metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("parse test policy"));
        metadata.policy_config_json = policy_json.into_bytes();
        crate::storage::storage_api::set_bucket_metadata(bucket.clone(), metadata)
            .await
            .expect("publish test policy");

        let mut req = method_only_delete_envelope(Method::DELETE);
        req.headers_mut()
            .insert("x-rustfs-force-delete", HeaderValue::from_static("true"));
        req.install_req_info(crate::storage::req_info::ReqInfo {
            is_owner: true,
            bucket: Some(bucket.clone()),
            object: Some("folder/".to_owned()),
            ..Default::default()
        });
        let loaded = Arc::new(tokio::sync::Barrier::new(2));
        let resume = Arc::new(tokio::sync::Barrier::new(2));
        install_delete_source_test_hook(bucket.clone(), Arc::clone(&loaded), Arc::clone(&resume));
        let usecase = DefaultObjectUsecase::with_context(Some(context));
        let delete_bucket = bucket.clone();
        let delete = tokio::spawn(async move {
            usecase
                .execute_delete_object_fields(req, delete_bucket, "folder/".to_owned(), None)
                .await
        });
        tokio::time::timeout(Duration::from_secs(30), loaded.wait())
            .await
            .expect("force delete reaches authorized pre-commit pause");

        let writer_store = Arc::clone(&store);
        let writer_bucket = bucket.clone();
        let mut writer = tokio::spawn(async move {
            let mut reader = PutObjReader::from_vec(b"new".to_vec());
            writer_store
                .put_object(&writer_bucket, "folder/new", &mut reader, &ObjectOptions::default())
                .await
        });
        let before_delete = tokio::time::timeout(Duration::from_secs(1), &mut writer).await;
        resume.wait().await;
        tokio::time::timeout(Duration::from_secs(30), delete)
            .await
            .expect("force delete completes without lock recursion")
            .expect("delete task joins")
            .expect("force delete succeeds");
        assert!(
            before_delete.is_err(),
            "a writer must not enter the authorized subtree before deletion commits"
        );
        tokio::time::timeout(Duration::from_secs(30), writer)
            .await
            .expect("writer resumes after deletion")
            .expect("writer task joins")
            .expect("writer succeeds");
        store
            .get_object_info(&bucket, "folder/new", &ObjectOptions::default())
            .await
            .expect("post-delete writer's object survives");
        assert!(
            store
                .get_object_info(&bucket, "folder/old", &ObjectOptions::default())
                .await
                .is_err(),
            "authorized old object is removed"
        );
        store
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: true,
                    ..Default::default()
                },
            )
            .await
            .expect("remove test bucket");
    });
}

#[test]
fn recursive_force_delete_requires_authenticated_or_replica_context() {
    let mut headers = HeaderMap::new();
    headers.insert("x-rustfs-force-delete", HeaderValue::from_static("true"));

    assert!(!recursive_force_delete_has_authenticated_caller(&headers, false, false));
    assert!(recursive_force_delete_has_authenticated_caller(&headers, true, false));
    assert!(recursive_force_delete_has_authenticated_caller(&headers, false, true));
    assert!(recursive_force_delete_has_authenticated_caller(&HeaderMap::new(), false, false));
}

#[tokio::test]
async fn execute_delete_object_rejects_untrusted_force_delete_before_store_access() {
    let mut req = method_only_delete_envelope(Method::DELETE);
    req.headers_mut()
        .insert("x-rustfs-force-delete", HeaderValue::from_static("true"));
    req.install_req_info(crate::storage::req_info::ReqInfo::default());

    let err = DefaultObjectUsecase::without_context()
        .execute_delete_object_fields(req, "test-bucket".to_owned(), "prefix/object".to_owned(), None)
        .await
        .expect_err("untrusted force-delete must be rejected before storage lookup");
    assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied);
}

#[test]
#[serial_test::serial]
fn replicated_version_purge_bypasses_governance_only_with_bypass_permission() {
    crate::app::gating_test_env::run_large_stack_test("replicated-purge-governance-bypass", || async {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};

        async fn may_bypass(bucket: &str, statements: &str, opts: &ObjectOptions) -> bool {
            let policy_json = format!(r#"{{"Version":"2012-10-17","Statement":[{statements}]}}"#).replace("BUCKET", bucket);
            let mut metadata = (*crate::storage::get_bucket_metadata(bucket).await.expect("load test metadata")).clone();
            metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("parse test policy"));
            metadata.policy_config_json = policy_json.into_bytes();
            crate::storage::storage_api::set_bucket_metadata(bucket.to_owned(), metadata)
                .await
                .expect("publish test policy");

            let mut envelope = method_only_delete_envelope(Method::DELETE);
            envelope.install_req_info(crate::storage::req_info::ReqInfo {
                bucket: Some(bucket.to_owned()),
                object: Some("object".to_owned()),
                version_id: opts.version_id.clone(),
                ..Default::default()
            });
            let allowed = delete_may_bypass_governance(&mut envelope, opts)
                .await
                .expect("a denied bypass probe is not a request error");
            assert!(
                !req_info_ref(&envelope).expect("request info").suppress_denial_log,
                "the quiet probe must restore suppress_denial_log"
            );
            allowed
        }

        const ALLOW_REPLICA_DELETE: &str = r#"{"Effect":"Allow","Principal":{"AWS":"*"},"Action":["s3:DeleteObjectVersion","s3:ReplicateDelete"],"Resource":["arn:aws:s3:::BUCKET/*"]}"#;
        const ALLOW_BYPASS: &str = r#"{"Effect":"Allow","Principal":{"AWS":"*"},"Action":["s3:BypassGovernanceRetention"],"Resource":["arn:aws:s3:::BUCKET/*"]}"#;
        const ALLOW_ALL: &str =
            r#"{"Effect":"Allow","Principal":{"AWS":"*"},"Action":["s3:*"],"Resource":["arn:aws:s3:::BUCKET/*"]}"#;
        const DENY_BYPASS: &str = r#"{"Effect":"Deny","Principal":{"AWS":"*"},"Action":["s3:BypassGovernanceRetention"],"Resource":["arn:aws:s3:::BUCKET/*"]}"#;

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        if current_app_context().is_none() {
            crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        }
        let bucket = format!("replicated-purge-bypass-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create test bucket");

        let replicated_purge = ObjectOptions {
            replication_request: true,
            version_id: Some(Uuid::new_v4().to_string()),
            ..Default::default()
        };
        assert!(
            !may_bypass(&bucket, ALLOW_REPLICA_DELETE, &replicated_purge).await,
            "s3:ReplicateDelete alone must not clear GOVERNANCE retention"
        );
        assert!(
            !may_bypass(&bucket, &format!("{ALLOW_ALL},{DENY_BYPASS}"), &replicated_purge).await,
            "an explicit Deny on s3:BypassGovernanceRetention must hold against replica headers"
        );
        assert!(
            may_bypass(&bucket, &format!("{ALLOW_REPLICA_DELETE},{ALLOW_BYPASS}"), &replicated_purge).await,
            "a replication identity holding s3:BypassGovernanceRetention still purges without the header"
        );

        let local_version_delete = ObjectOptions {
            replication_request: false,
            ..replicated_purge.clone()
        };
        assert!(
            !may_bypass(&bucket, ALLOW_ALL, &local_version_delete).await,
            "a local version delete without the bypass header never gets bypass"
        );
        let replicated_marker_creation = ObjectOptions {
            version_id: None,
            ..replicated_purge
        };
        assert!(
            !may_bypass(&bucket, ALLOW_ALL, &replicated_marker_creation).await,
            "a replicated delete without a version id creates a delete marker and gets no bypass"
        );

        store
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: true,
                    ..Default::default()
                },
            )
            .await
            .expect("remove test bucket");
    });
}

fn delete_marker_creating_opts() -> ObjectOptions {
    ObjectOptions {
        version_id: None,
        versioned: true,
        version_suspended: false,
        ..Default::default()
    }
}

#[test]
fn delete_objects_pre_stat_skippable_for_delete_marker_on_plain_bucket() {
    assert!(can_skip_delete_objects_pre_stat(false, &delete_marker_creating_opts(), true, false));
}

#[test]
fn delete_objects_pre_stat_kept_for_object_lock_buckets() {
    assert!(!can_skip_delete_objects_pre_stat(true, &delete_marker_creating_opts(), true, false));
}

#[test]
fn delete_objects_pre_stat_skips_unconditional_explicit_versions_only() {
    let opts = ObjectOptions {
        version_id: Some(Uuid::new_v4().to_string()),
        versioned: true,
        version_suspended: false,
        ..Default::default()
    };
    assert!(can_skip_delete_objects_pre_stat(false, &opts, false, false));
    assert!(!can_skip_delete_objects_pre_stat(true, &opts, false, false));
    assert!(!can_skip_delete_objects_pre_stat(false, &opts, true, false));
    assert!(!can_skip_delete_objects_pre_stat(false, &opts, false, true));
    let conditional = ObjectOptions {
        http_preconditions: Some(Default::default()),
        ..opts
    };
    assert!(!can_skip_delete_objects_pre_stat(false, &conditional, false, false));
}

#[test]
fn delete_objects_pre_stat_skips_plain_unversioned_entries() {
    let opts = ObjectOptions::default();
    assert!(can_skip_delete_objects_pre_stat(false, &opts, false, false));
    assert!(!can_skip_delete_objects_pre_stat(true, &opts, false, false));
    assert!(!can_skip_delete_objects_pre_stat(false, &opts, false, true));
}

#[test]
fn delete_objects_pre_stat_keeps_unversioned_http_conditions_and_version_ids() {
    let header_condition = ObjectOptions {
        http_preconditions: Some(Default::default()),
        ..Default::default()
    };
    assert!(!can_skip_delete_objects_pre_stat(false, &header_condition, false, false));

    for synthetic_version_id in [false, true] {
        let version_address = ObjectOptions {
            version_id: Some(Uuid::nil().to_string()),
            synthetic_version_id,
            ..Default::default()
        };
        assert!(!can_skip_delete_objects_pre_stat(false, &version_address, false, false));
    }
}

#[test]
fn delete_objects_pre_stat_skips_plain_suspended_entries() {
    let opts = ObjectOptions {
        version_suspended: true,
        ..Default::default()
    };
    assert!(can_skip_delete_objects_pre_stat(false, &opts, false, false));
    assert!(!can_skip_delete_objects_pre_stat(true, &opts, false, false));
    assert!(!can_skip_delete_objects_pre_stat(false, &opts, false, true));
}

#[test]
fn delete_objects_pre_stat_kept_when_accounting_snapshot_disagrees() {
    // Keep the existing marker-specific skip tied to the accounting decision.
    assert!(!can_skip_delete_objects_pre_stat(false, &delete_marker_creating_opts(), false, false));
}

#[test]
fn delete_accounting_recognizes_explicit_null_as_current_object() {
    let opts = ObjectOptions {
        version_id: Some(Uuid::nil().to_string()),
        version_suspended: true,
        ..Default::default()
    };
    assert!(delete_removes_current_object(&opts));
    assert!(delete_request_targets_current(Some(Uuid::nil())));
    assert!(!delete_request_targets_current(Some(Uuid::new_v4())));
    assert!(!delete_removes_current_object(&ObjectOptions {
        version_id: Some(Uuid::new_v4().to_string()),
        ..Default::default()
    }));
}

#[test]
fn compressed_object_delete_restores_usage_baseline() {
    let mut metadata = HashMap::new();
    insert_str(&mut metadata, SUFFIX_COMPRESSION, "klauspost/compress/s2".to_string());
    let object = ObjectInfo {
        size: 400,
        actual_size: 1000,
        user_defined: Arc::new(metadata),
        ..Default::default()
    };
    let accounting_size = quota_object_size(&object).expect("logical compressed size should be canonical");

    assert_eq!(
        delete_memory_update(false, false, true, Some(accounting_size), true),
        Some(DeleteMemoryUpdate::Object {
            size: 1000,
            removed_current_object: true,
        })
    );
}

#[test]
fn invalid_accounting_metadata_is_reconciled_without_overflow() {
    assert_eq!(delete_memory_update(false, false, true, None, true), None);
    assert_eq!(
        delete_memory_update(false, true, true, None, true),
        Some(DeleteMemoryUpdate::DeleteMarker)
    );
}

#[tokio::test]
#[serial_test::serial]
async fn compressed_delete_requests_update_observed_usage_without_releasing_quota_floor() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};
    use crate::app::storage_api::test::data_usage::apply_bucket_usage_memory_overlay;

    async fn observed_bucket_usage(bucket: &str) -> Option<u64> {
        let mut usage = rustfs_data_usage::DataUsageInfo::default();
        apply_bucket_usage_memory_overlay(&mut usage).await;
        usage.buckets_usage.get(bucket).map(|value| value.size)
    }

    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    if current_app_context().is_none() {
        crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
    }
    let bucket = format!("compressed-delete-request-{}", Uuid::new_v4().simple());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create compressed delete request bucket");

    // Seed the process-local usage with the canonical logical bytes. The
    // direct storage PUT below intentionally does not apply an app-layer
    // usage delta; the two real DELETE requests must remove exactly this
    // amount through their request-layer wiring.
    crate::app::storage_api::test::data_usage::seed_bucket_usage_memory_for_test(&bucket, 2_000).await;

    for object in ["single", "batch"] {
        let mut metadata = HashMap::new();
        insert_str(&mut metadata, SUFFIX_COMPRESSION, "klauspost/compress/s2".to_string());
        insert_str(&mut metadata, SUFFIX_ACTUAL_SIZE, "1000".to_string());
        let reader = HashReader::from_stream(std::io::Cursor::new(vec![0x5a; 400]), 400, 1000, None, None, false)
            .expect("compressed fixture reader should be valid");
        let mut reader = PutObjReader::new(reader);
        store
            .put_object(
                &bucket,
                object,
                &mut reader,
                &ObjectOptions {
                    user_defined: metadata,
                    ..Default::default()
                },
            )
            .await
            .expect("compressed fixture object should be written");
    }

    let mut single_req = method_only_delete_envelope(Method::DELETE);
    single_req.install_req_info(crate::storage::req_info::ReqInfo {
        cred: Some(rustfs_credentials::Credentials::default()),
        is_owner: true,
        ..Default::default()
    });
    DefaultObjectUsecase::from_global()
        .execute_delete_object_fields(single_req, bucket.clone(), "single".to_owned(), None)
        .await
        .expect("single compressed delete should succeed");
    assert_eq!(
        observed_bucket_usage(&bucket).await,
        Some(1_000),
        "single delete must subtract the logical accounting size"
    );
    assert_eq!(
        crate::app::storage_api::test::data_usage::get_bucket_usage_memory(&bucket).await,
        Some(2_000),
        "quota must retain the pre-delete floor until scanner reconciliation"
    );

    let input = DeleteBatchInput {
        bucket: bucket.clone(),
        objects: vec![DeleteBatchEntry {
            key: "batch".to_string(),
            ..Default::default()
        }],
        quiet: None,
    };
    let mut batch_req = method_only_delete_envelope(Method::POST);
    batch_req.install_req_info(crate::storage::req_info::ReqInfo {
        cred: Some(rustfs_credentials::Credentials::default()),
        is_owner: true,
        ..Default::default()
    });
    DefaultObjectUsecase::from_global()
        .execute_delete_objects(batch_req, input)
        .await
        .expect("batch compressed delete should succeed");
    assert_eq!(
        observed_bucket_usage(&bucket).await,
        Some(0),
        "batch delete must subtract the committed logical accounting size"
    );
    assert_eq!(
        crate::app::storage_api::test::data_usage::get_bucket_usage_memory(&bucket).await,
        Some(2_000),
        "quota must retain both pending deletes until scanner reconciliation"
    );

    store
        .delete_bucket(
            &bucket,
            &DeleteBucketOptions {
                force: true,
                ..Default::default()
            },
        )
        .await
        .expect("clean up compressed delete request bucket");
}

#[test]
fn delete_replication_state_from_config_tracks_downstream_delete_marker_targets() {
    let arn = "arn:aws:s3:::target-bucket".to_string();
    let config = PersistedReplicationConfiguration {
        role: arn.clone(),
        rules: vec![PersistedReplicationRule {
            delete_marker_replication: Some(PersistedOptionalReplicationStatus {
                status: Some(Status::ENABLED.to_string()),
            }),
            delete_replication: None,
            destination: PersistedReplicationDestination {
                bucket: arn.clone(),
                ..Default::default()
            },
            existing_object_replication: Some(PersistedReplicationStatus {
                status: Status::ENABLED.to_string(),
            }),
            filter: None,
            id: Some("rule-1".to_string()),
            prefix: Some("test/".to_string()),
            priority: Some(1),
            source_selection_criteria: Some(PersistedSourceSelectionCriteria {
                replica_modifications: Some(PersistedReplicationStatus {
                    status: Status::ENABLED.to_string(),
                }),
                sse_kms_encrypted_objects: None,
            }),
            status: Status::ENABLED.to_string(),
        }],
    };
    let obj_info = ObjectInfo {
        bucket: "bucket".to_string(),
        name: "test/object.txt".to_string(),
        delete_marker: true,
        replication_status: ReplicationStatusType::Replica,
        ..Default::default()
    };

    let state = delete_replication_state_from_config(&config, &obj_info, None, true)
        .expect("replica delete marker should be forwarded to downstream targets");
    let pending = format!("{arn}=PENDING;");

    assert_eq!(state.replication_status_internal.as_deref(), Some(pending.as_str()));
    assert_eq!(state.replicate_decision_str, format!("{arn}=true;false;{arn};"));
    assert!(state.targets.contains_key(&arn));
}

#[test]
fn delete_replication_state_from_config_skips_replica_delete_without_replica_modifications() {
    let arn = "arn:aws:s3:::target-bucket".to_string();
    let config = PersistedReplicationConfiguration {
        role: arn.clone(),
        rules: vec![PersistedReplicationRule {
            delete_marker_replication: Some(PersistedOptionalReplicationStatus {
                status: Some(Status::ENABLED.to_string()),
            }),
            delete_replication: None,
            destination: PersistedReplicationDestination {
                bucket: arn,
                ..Default::default()
            },
            existing_object_replication: Some(PersistedReplicationStatus {
                status: Status::ENABLED.to_string(),
            }),
            filter: None,
            id: Some("rule-1".to_string()),
            prefix: Some("test/".to_string()),
            priority: Some(1),
            source_selection_criteria: None,
            status: Status::ENABLED.to_string(),
        }],
    };
    let obj_info = ObjectInfo {
        bucket: "bucket".to_string(),
        name: "test/object.txt".to_string(),
        delete_marker: true,
        replication_status: ReplicationStatusType::Replica,
        ..Default::default()
    };

    assert!(
        delete_replication_state_from_config(&config, &obj_info, None, true).is_none(),
        "replica deletes must only fan out when ReplicaModifications are enabled"
    );
}

#[test]
fn delete_replication_state_from_config_requires_delete_switch_for_marker_version_purges() {
    let arn = "arn:aws:s3:::target-bucket".to_string();
    let mut config = PersistedReplicationConfiguration {
        role: arn.clone(),
        rules: vec![PersistedReplicationRule {
            delete_marker_replication: Some(PersistedOptionalReplicationStatus {
                status: Some(Status::ENABLED.to_string()),
            }),
            delete_replication: None,
            destination: PersistedReplicationDestination {
                bucket: arn.clone(),
                ..Default::default()
            },
            existing_object_replication: Some(PersistedReplicationStatus {
                status: Status::ENABLED.to_string(),
            }),
            filter: None,
            id: Some("rule-1".to_string()),
            prefix: Some("test/".to_string()),
            priority: Some(1),
            source_selection_criteria: None,
            status: Status::ENABLED.to_string(),
        }],
    };
    let obj_info = ObjectInfo {
        bucket: "bucket".to_string(),
        name: "test/object.txt".to_string(),
        delete_marker: true,
        replication_status: ReplicationStatusType::Completed,
        ..Default::default()
    };

    let version_id = Some(Uuid::new_v4());
    assert!(
        delete_replication_state_from_config(&config, &obj_info, version_id, false).is_none(),
        "delete-marker version purge must not use DeleteMarkerReplication"
    );

    config.rules[0].delete_replication = Some(PersistedReplicationStatus {
        status: Status::ENABLED.to_string(),
    });
    let state = delete_replication_state_from_config(&config, &obj_info, version_id, false)
        .expect("delete-marker version purge should honor DeleteReplication");
    let pending = format!("{arn}=PENDING;");

    assert_eq!(state.version_purge_status_internal.as_deref(), Some(pending.as_str()));
    assert_eq!(state.replicate_decision_str, format!("{arn}=true;false;{arn};"));
    assert!(state.purge_targets.contains_key(&arn));
}

#[test]
fn replica_delete_fanout_skips_site_replication_peers_but_keeps_chain_targets() {
    let peer_arn = "arn:rustfs:replication::peer-dep:bucket";
    let chain_arn = "arn:aws:s3:::downstream-bucket".to_string();
    let site_rule = crate::site_replication::build_site_replication_rule(peer_arn, 10, "site-repl-peer-dep");
    let mut chain_rule = site_rule.clone();
    chain_rule.id = Some("chain".to_string());
    chain_rule.priority = Some(1);
    chain_rule.destination.bucket = chain_arn.clone();
    let site_only = PersistedReplicationConfiguration {
        role: String::new(),
        rules: vec![site_rule.clone()],
    };
    let site_and_chain = PersistedReplicationConfiguration {
        role: String::new(),
        rules: vec![site_rule, chain_rule],
    };
    let marker = ObjectInfo {
        bucket: "bucket".to_string(),
        name: "object".to_string(),
        delete_marker: true,
        replication_status: ReplicationStatusType::Replica,
        ..Default::default()
    };
    let version = ObjectInfo {
        delete_marker: false,
        ..marker.clone()
    };
    // An ordinary bucket target ARN carries its target id, so an operator
    // rule named `site-repl-<target id>` has the derived shape.
    let shaped_operator_arn = "arn:minio:replication:us-east-1:target-1:downstream".to_string();
    let mut shaped_operator_rule =
        crate::site_replication::build_site_replication_rule(&shaped_operator_arn, 1, "site-repl-target-1");
    shaped_operator_rule.priority = Some(1);
    let shaped_operator_only = PersistedReplicationConfiguration {
        role: String::new(),
        rules: vec![shaped_operator_rule],
    };
    assert!(has_site_replication_shaped_rule(&shaped_operator_only));
    let site_peers = HashSet::from(["peer-dep".to_string()]);
    let no_site_peers = HashSet::new();
    let removed_peer_only = HashSet::from(["other-dep".to_string()]);
    let purged_version = Some(Uuid::new_v4());
    let fanout_targets = |state: ReplicationState, version_id: Option<Uuid>| {
        if version_id.is_some() {
            state.purge_targets.keys().cloned().collect::<Vec<_>>()
        } else {
            state.targets.keys().cloned().collect::<Vec<_>>()
        }
    };

    for (source, version_id) in [(&marker, None), (&marker, purged_version), (&version, purged_version)] {
        assert!(
            delete_replication_state_from_config(&site_only, source, version_id, true).is_some(),
            "the site-replication rule alone would forward the replica delete"
        );
        assert!(
            replica_delete_fanout_state_from_config(&site_only, source, version_id, &site_peers).is_none(),
            "a replica delete must not echo back across the site-replication mesh"
        );

        let state = replica_delete_fanout_state_from_config(&site_and_chain, source, version_id, &site_peers)
            .expect("a replica delete must still follow a chained operator rule");
        assert!(!state.replicate_decision_str.contains(peer_arn));
        assert_eq!(fanout_targets(state, version_id), vec![chain_arn.clone()]);

        for peers in [&no_site_peers, &removed_peer_only, &site_peers] {
            let state = replica_delete_fanout_state_from_config(&shaped_operator_only, source, version_id, peers)
                .expect("an operator rule naming no current site peer must keep forwarding replica deletes");
            assert_eq!(fanout_targets(state, version_id), vec![shaped_operator_arn.clone()]);
        }
        let state = replica_delete_fanout_state_from_config(&site_only, source, version_id, &no_site_peers)
            .expect("with site replication disabled a site-repl rule is an operator rule");
        assert_eq!(fanout_targets(state, version_id), vec![peer_arn.to_string()]);
    }
}

#[test]
fn replica_delete_enrichment_must_not_reuse_upstream_targets() {
    let upstream_state = ReplicationState {
        replicate_decision_str: "arn:aws:s3:::upstream=true;false;arn:aws:s3:::upstream;".to_string(),
        replication_status_internal: Some("arn:aws:s3:::upstream=COMPLETED;".to_string()),
        targets: replication_statuses_map("arn:aws:s3:::upstream=COMPLETED;"),
        ..Default::default()
    };
    let mut delete_object = StorageDeletedObject::default();
    set_deleted_object_replication_state(&mut delete_object, &upstream_state);
    let obj_info = ObjectInfo {
        replication_status: ReplicationStatusType::Replica,
        ..Default::default()
    };

    let should_keep_existing = delete_object.replication_state.as_ref().is_some_and(|state| {
        obj_info.replication_status != ReplicationStatusType::Replica
            && !state.replicate_decision_str.is_empty()
            && (!state.targets.is_empty() || !state.purge_targets.is_empty())
    });

    assert!(
        !should_keep_existing,
        "replica fanout deletes must recompute targets from the local bucket config instead of reusing upstream replication state"
    );
}

#[test]
fn delete_replication_version_id_uses_none_for_delete_marker_creation() {
    let source = ObjectInfo {
        delete_marker: true,
        version_id: Some(Uuid::new_v4()),
        ..Default::default()
    };

    assert_eq!(
        delete_replication_version_id(&source, false),
        None,
        "delete-marker creation must stay on the delete-marker replication path"
    );
}

#[test]
fn delete_replication_version_id_keeps_version_for_marker_purge() {
    let version_id = Uuid::new_v4();
    let source = ObjectInfo {
        delete_marker: true,
        version_id: Some(version_id),
        ..Default::default()
    };

    assert_eq!(
        delete_replication_version_id(&source, true),
        Some(version_id),
        "delete-marker version purge must preserve the concrete version id for downstream purge replication"
    );
}

#[test]
fn should_use_existing_delete_replication_info_ignores_replication_delete_marker_creation() {
    let opts = ObjectOptions {
        version_id: Some(Uuid::new_v4().to_string()),
        delete_marker: true,
        ..Default::default()
    };

    assert!(
        !should_use_existing_delete_replication_info(&opts, true),
        "replicated delete-marker creation carries a source version id header but must not be treated as a version purge"
    );
}

#[test]
fn should_use_existing_delete_replication_info_keeps_version_delete_requests() {
    let opts = ObjectOptions {
        version_id: Some(Uuid::new_v4().to_string()),
        ..Default::default()
    };

    assert!(
        should_use_existing_delete_replication_info(&opts, true),
        "true version-delete requests should keep using the pre-delete object info"
    );
}

#[tokio::test]
#[serial_test::serial]
async fn durable_quota_reclaims_overwrites_and_deleted_bytes() {
    let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("quota-delta-reconcile", 4096).await;

    for byte in [0x41, 0x42] {
        let mut reader = PutObjReader::from_vec(vec![byte; 4096]);
        store
            .put_object(&bucket, "object", &mut reader, &ObjectOptions::default())
            .await
            .expect("same-size overwrite must consume no additional quota");
    }

    store
        .delete_object(&bucket, "object", ObjectOptions::default())
        .await
        .expect("delete quota-tracked object");
    // Deleted bytes are reclaimed by the owned reconciliation job; requests
    // no longer scan the bucket synchronously under the ledger lock.
    crate::app::storage_api::test::set_disk::retry_quota_reconciliation_for_test(Arc::clone(&store), &bucket)
        .await
        .expect("reconcile the deleted object's usage through the production worker");
    let mut replacement = PutObjReader::from_vec(vec![0x43; 4096]);
    store
        .put_object(&bucket, "replacement", &mut replacement, &ObjectOptions::default())
        .await
        .expect("reconciled deleted bytes must admit a full-size replacement");

    let mut excess = PutObjReader::from_vec(vec![0x44]);
    let err = store
        .put_object(&bucket, "excess", &mut excess, &ObjectOptions::default())
        .await
        .expect_err("one byte beyond the reclaimed exact quota must be denied");
    assert!(matches!(
        err,
        StorageError::QuotaExceeded {
            current: 4096,
            limit: 4096
        }
    ));
}

#[test]
#[serial_test::serial]
fn delete_objects_enforces_size_and_last_modified_time_preconditions() {
    crate::app::gating_test_env::run_large_stack_test("delete-objects-size-mtime", || async {
        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("delete-size-mtime", 16_384).await;
        let payload = b"conditional-delete-size-and-mtime";
        let mut reader = PutObjReader::from_vec(payload.to_vec());
        let info = store
            .put_object(&bucket, "target", &mut reader, &ObjectOptions::default())
            .await
            .expect("put target object");
        let mod_secs = info.mod_time.expect("mod_time").unix_timestamp();

        let policy_json = format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:DeleteObject"],"Resource":["arn:aws:s3:::{bucket}/*"]}},{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:GetObject"],"Resource":["arn:aws:s3:::{bucket}/target"]}},{{"Effect":"Deny","Principal":{{"AWS":"*"}},"Action":["s3:GetObject"],"Resource":["arn:aws:s3:::{bucket}/denied"]}}]}}"#
        );
        let mut denied_reader = PutObjReader::from_vec(payload.to_vec());
        store
            .put_object(&bucket, "denied", &mut denied_reader, &ObjectOptions::default())
            .await
            .expect("put denied object");
        let mut metadata = (*crate::storage::get_bucket_metadata(&bucket).await.expect("bucket metadata")).clone();
        metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("parse policy"));
        metadata.policy_config_json = policy_json.into_bytes();
        crate::storage::storage_api::set_bucket_metadata(bucket.clone(), metadata)
            .await
            .expect("set bucket policy");

        let usecase = DefaultObjectUsecase::from_global();

        // Negative <Size>, version_id + conditional field, and missing s3:GetObject auth must be rejected.
        let mut req = method_only_delete_envelope(Method::POST);
        req.install_req_info(crate::storage::req_info::ReqInfo::default());
        let resp = usecase
            .execute_delete_objects(
                req,
                DeleteBatchInput {
                    bucket: bucket.clone(),
                    objects: vec![
                        DeleteBatchEntry {
                            key: "target".to_string(),
                            size: Some(-1),
                            ..Default::default()
                        },
                        DeleteBatchEntry {
                            key: "target".to_string(),
                            version_id: Some("null".to_string()),
                            size: Some(payload.len() as i64),
                            ..Default::default()
                        },
                        DeleteBatchEntry {
                            key: "denied".to_string(),
                            size: Some(payload.len() as i64),
                            ..Default::default()
                        },
                        DeleteBatchEntry {
                            key: "denied".to_string(),
                            last_modified_time: Some((mod_secs, 0)),
                            ..Default::default()
                        },
                    ],
                    quiet: Some(false),
                },
            )
            .await
            .expect("batch delete should return per-entry errors");
        let errors = resp.errors.unwrap_or_default();
        assert_eq!(
            errors
                .iter()
                .map(|e| (e.key.as_deref(), e.code.as_deref()))
                .collect::<Vec<_>>(),
            vec![
                (Some("target"), Some("InvalidArgument")),
                (Some("target"), Some("InvalidRequest")),
                (Some("denied"), Some("AccessDenied")),
                (Some("denied"), Some("AccessDenied")),
            ]
        );
        store
            .get_object_info(&bucket, "denied", &ObjectOptions::default())
            .await
            .expect("denied object must be preserved when s3:GetObject is denied");

        // Mismatched <Size> must return PreconditionFailed and preserve the object.
        let mut req = method_only_delete_envelope(Method::POST);
        req.install_req_info(crate::storage::req_info::ReqInfo::default());
        let resp = usecase
            .execute_delete_objects(
                req,
                DeleteBatchInput {
                    bucket: bucket.clone(),
                    objects: vec![DeleteBatchEntry {
                        key: "target".to_string(),
                        size: Some(payload.len() as i64 + 1),
                        ..Default::default()
                    }],
                    quiet: Some(false),
                },
            )
            .await
            .expect("batch delete should return per-entry error");
        let errors = resp.errors.unwrap_or_default();
        assert_eq!(
            errors
                .iter()
                .map(|e| (e.key.as_deref(), e.code.as_deref()))
                .collect::<Vec<_>>(),
            vec![(Some("target"), Some("PreconditionFailed"))],
            "mismatched <Size> must fail with PreconditionFailed"
        );
        store
            .get_object_info(&bucket, "target", &ObjectOptions::default())
            .await
            .expect("object must be preserved when <Size> mismatches");

        // Mismatched <LastModifiedTime> must return PreconditionFailed and preserve the object.
        let mut req = method_only_delete_envelope(Method::POST);
        req.install_req_info(crate::storage::req_info::ReqInfo::default());
        let resp = usecase
            .execute_delete_objects(
                req,
                DeleteBatchInput {
                    bucket: bucket.clone(),
                    objects: vec![DeleteBatchEntry {
                        key: "target".to_string(),
                        last_modified_time: Some((mod_secs - 60, 0)),
                        ..Default::default()
                    }],
                    quiet: Some(false),
                },
            )
            .await
            .expect("batch delete should return per-entry error");
        let errors = resp.errors.unwrap_or_default();
        assert_eq!(
            errors
                .iter()
                .map(|e| (e.key.as_deref(), e.code.as_deref()))
                .collect::<Vec<_>>(),
            vec![(Some("target"), Some("PreconditionFailed"))],
            "mismatched <LastModifiedTime> must fail with PreconditionFailed"
        );
        store
            .get_object_info(&bucket, "target", &ObjectOptions::default())
            .await
            .expect("object must be preserved when <LastModifiedTime> mismatches");

        // Matching <Size> and <LastModifiedTime> (second precision) must delete the object.
        let mut req = method_only_delete_envelope(Method::POST);
        req.install_req_info(crate::storage::req_info::ReqInfo::default());
        let resp = usecase
            .execute_delete_objects(
                req,
                DeleteBatchInput {
                    bucket: bucket.clone(),
                    objects: vec![DeleteBatchEntry {
                        key: "target".to_string(),
                        last_modified_time: Some((mod_secs, 0)),
                        size: Some(payload.len() as i64),
                        ..Default::default()
                    }],
                    quiet: Some(false),
                },
            )
            .await
            .expect("matching <Size> + <LastModifiedTime> should delete");
        assert!(resp.errors.unwrap_or_default().is_empty());
        assert_eq!(resp.deleted.unwrap_or_default().len(), 1);
        let missing = store
            .get_object_info(&bucket, "target", &ObjectOptions::default())
            .await
            .expect_err("object must be deleted when <Size> and <LastModifiedTime> match");
        assert!(is_err_object_not_found(&missing));
    });
}
