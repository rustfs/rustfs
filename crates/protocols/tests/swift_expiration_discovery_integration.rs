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

//! A fresh expiration worker instance must discover persisted `X-Delete-At`
//! metadata from storage and delete the expired object without prior in-memory
//! tracking.

#![cfg(feature = "swift")]

mod ecstore_test_compat;

use ecstore_test_compat::{ObjectIO as _, ObjectOperations as _, ObjectOptions, PutObjReader};
use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::http::{Method, Request, Response, StatusCode};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use rustfs_credentials::Credentials;
use rustfs_keystone::KEYSTONE_CREDENTIALS;
use rustfs_protocols::swift::container::ContainerMapper;
use rustfs_protocols::swift::expiration_worker::{
    ExpirationWorker, ExpirationWorkerConfig, start_global_expiration_worker, stop_global_expiration_worker,
};
use rustfs_protocols::swift::handler::SwiftService;
use rustfs_protocols::swift::{SwiftError, container, object, versioning};
use rustfs_s3_types::Body as S3Body;
use rustfs_test_utils::TestECStoreEnv;
use serde_json::json;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

type TestHttpBody = UnsyncBoxBody<Bytes, std::io::Error>;

fn keystone_credentials(project_id: &str) -> Credentials {
    let mut claims = HashMap::new();
    claims.insert("keystone_project_id".to_string(), json!(project_id));
    claims.insert("keystone_roles".to_string(), json!(["member"]));

    Credentials {
        access_key: format!("keystone:{project_id}"),
        claims: Some(claims),
        ..Default::default()
    }
}

async fn put_swift_object(path: &str, headers: &[(&str, &str)], creds: Credentials) -> StatusCode {
    let fallback = tower::service_fn(|_req: Request<TestHttpBody>| async {
        Ok::<_, std::convert::Infallible>(
            Response::builder()
                .status(StatusCode::IM_A_TEAPOT)
                .body(S3Body::empty())
                .expect("fallback response"),
        )
    });
    let service = SwiftService::new(true, None, fallback);
    let mut builder = Request::builder().method(Method::PUT).uri(path);
    for &(name, value) in headers {
        builder = builder.header(name, value);
    }
    let body: TestHttpBody =
        UnsyncBoxBody::new(Full::new(Bytes::from_static(b"expiring")).map_err(|never: std::convert::Infallible| match never {}));
    let req = builder.body(body).expect("build Swift PUT request");
    let response = KEYSTONE_CREDENTIALS
        .scope(Some(creds), async move { service.oneshot(req).await.expect("SwiftService call") })
        .await;
    let status = response.status();
    let _ = response.into_body().collect().await.expect("collect response body");
    status
}

#[test]
fn fresh_worker_discovers_and_deletes_persisted_expired_object() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_stack_size(16 * 1024 * 1024)
        .enable_all()
        .build()
        .expect("build multi-thread test runtime");

    let handle = runtime.spawn(Box::pin(async {
        let env = TestECStoreEnv::builder().prefix("swift_expiry_discovery").build().await;
        let project_id = "expirydiscoveryproj";
        let account = format!("AUTH_{project_id}");
        let creds = keystone_credentials(project_id);
        let container = "expiring-container";
        let bucket = ContainerMapper::default().swift_to_s3_bucket(container, project_id);
        env.make_bucket(&bucket, false).await;

        let delete_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_secs()
            + 3;
        let delete_at_header = delete_at.to_string();
        let path = format!("/v1/{account}/{container}/ephemeral.txt");
        let status = put_swift_object(
            &path,
            &[("content-length", "8"), ("x-delete-at", delete_at_header.as_str())],
            creds.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "seed expiring Swift object");

        // A fresh worker has no in-memory tracking for the object; its periodic
        // cleanup must discover the persisted metadata and delete it.
        let worker = ExpirationWorker::new(ExpirationWorkerConfig {
            scan_interval_secs: 1,
            batch_size: 10,
            ..Default::default()
        });
        worker.start().await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            match object::head_object(&account, container, "ephemeral.txt", &creds).await {
                Err(SwiftError::NotFound(_)) => break,
                Ok(_) if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Ok(_) => panic!("persisted expired object was not deleted before deadline"),
                Err(err) => panic!("unexpected head error while waiting for expiration: {err}"),
            }
        }

        let metrics = worker.get_metrics().await;
        assert!(metrics.scan_iterations >= 1, "worker ran discovery cleanup iterations");
        assert!(metrics.objects_deleted >= 1, "worker deleted the discovered expired object");
        worker.stop().await;
    }));
    runtime
        .block_on(handle)
        .expect("expiration discovery integration task panicked");
}

#[test]
fn fresh_worker_deletes_expired_s3_versioned_object() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_stack_size(16 * 1024 * 1024)
        .enable_all()
        .build()
        .expect("build multi-thread versioned test runtime");

    let handle = runtime.spawn(Box::pin(async {
        let env = TestECStoreEnv::builder().prefix("swift_expiry_versioned").build().await;
        let project_id = "expiryversionedproj";
        let container = "versioned-expiring-container";
        let bucket = ContainerMapper::default().swift_to_s3_bucket(container, project_id);
        env.make_bucket(&bucket, true).await;

        let object_key = "ephemeral-versioned.txt";
        let delete_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_secs()
            + 3;
        let put_opts = ObjectOptions {
            versioned: true,
            user_defined: HashMap::from([("x-delete-at".to_string(), delete_at.to_string())]),
            ..Default::default()
        };
        let mut reader = PutObjReader::from_vec(b"expiring-version".to_vec());
        let seeded = env
            .ecstore
            .put_object(&bucket, object_key, &mut reader, &put_opts)
            .await
            .expect("seed S3-versioned expiring object");
        let version_id = seeded
            .version_id
            .filter(|version_id| !version_id.is_nil())
            .expect("versioned object must carry a non-nil version id");
        let lookup_opts = ObjectOptions {
            versioned: true,
            version_id: Some(version_id.to_string()),
            ..Default::default()
        };
        env.ecstore
            .get_object_info(&bucket, object_key, &lookup_opts)
            .await
            .expect("seeded version must be readable before expiration");

        let worker = ExpirationWorker::new(ExpirationWorkerConfig {
            scan_interval_secs: 1,
            batch_size: 10,
            ..Default::default()
        });
        worker.start().await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut removed = false;
        loop {
            let still_present = env.ecstore.get_object_info(&bucket, object_key, &lookup_opts).await.is_ok();
            let metrics = worker.get_metrics().await;
            if !still_present && metrics.objects_deleted >= 1 && metrics.scan_iterations >= 1 {
                removed = true;
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert!(
            removed,
            "worker did not delete the discovered expired S3-versioned object version before deadline"
        );
        worker.stop().await;
    }));
    runtime
        .block_on(handle)
        .expect("versioned expiration discovery integration task panicked");
}

async fn put_expired_object(env: &TestECStoreEnv, bucket: &str, object_key: &str, expires_at: u64) {
    let opts = ObjectOptions {
        user_defined: HashMap::from([("x-delete-at".to_string(), expires_at.to_string())]),
        ..Default::default()
    };
    let mut reader = PutObjReader::from_vec(b"expiring".to_vec());
    env.ecstore
        .put_object(bucket, object_key, &mut reader, &opts)
        .await
        .unwrap_or_else(|err| panic!("seed expired test object {bucket}/{object_key}: {err}"));
}

#[test]
fn fresh_worker_discovers_live_expirations_but_skips_version_archive_buckets() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_stack_size(16 * 1024 * 1024)
        .enable_all()
        .build()
        .expect("build multi-thread archive discovery test runtime");

    let handle = runtime.spawn(Box::pin(async {
        let env = TestECStoreEnv::builder().prefix("swift_expiry_archive").build().await;
        let project_id = "expiryarchiveproj";
        let account = format!("AUTH_{project_id}");
        let creds = keystone_credentials(project_id);
        let mapper = ContainerMapper::default();
        let live_container = "versioned-live";
        let archive_container = "versioned-archive";
        let live_bucket = mapper.swift_to_s3_bucket(live_container, project_id);
        let archive_bucket = mapper.swift_to_s3_bucket(archive_container, project_id);
        env.make_bucket(&live_bucket, false).await;
        env.make_bucket(&archive_bucket, false).await;
        container::enable_versioning(&account, live_container, archive_container, &creds)
            .await
            .expect("enable versioning for archive discovery test");

        let expired_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_secs()
            .saturating_sub(60);
        put_expired_object(&env, &live_bucket, "expired-live.txt", expired_at).await;
        let archived_key = "1700000000.00000/versioned-live/expired-live.txt";
        put_expired_object(&env, &archive_bucket, archived_key, expired_at).await;

        let worker = ExpirationWorker::new(ExpirationWorkerConfig {
            scan_interval_secs: 1,
            batch_size: 10,
            ..Default::default()
        });
        worker.start().await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let live_present = env
                .ecstore
                .get_object_info(&live_bucket, "expired-live.txt", &ObjectOptions::default())
                .await
                .is_ok();
            let metrics = worker.get_metrics().await;
            if !live_present && metrics.objects_deleted >= 1 && metrics.scan_iterations >= 2 {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("worker did not expire the live object while skipping the archive bucket");
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        worker.stop().await;

        assert!(
            env.ecstore
                .get_object_info(&archive_bucket, archived_key, &ObjectOptions::default())
                .await
                .is_ok(),
            "boot-time discovery must not expire archived versions copied with x-delete-at"
        );
        let metrics = worker.get_metrics().await;
        assert_eq!(
            metrics.objects_deleted, 1,
            "only the live expired object may be deleted; archived versions must remain"
        );
    }));
    runtime
        .block_on(handle)
        .expect("archive expiration discovery integration task panicked");
}

#[test]
fn archived_versions_do_not_inherit_live_expiration() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_stack_size(16 * 1024 * 1024)
        .enable_all()
        .build()
        .expect("build multi-thread archived expiration test runtime");

    let handle = runtime.spawn(Box::pin(async {
        let env = TestECStoreEnv::builder().prefix("swift_archive_expiry").build().await;
        let project_id = "archiveexpirytest";
        let account = format!("AUTH_{project_id}");
        let creds = keystone_credentials(project_id);
        let mapper = ContainerMapper::default();
        let live_container = "live-expiring";
        let archive_container = "archive-expiring";
        let live_bucket = mapper.swift_to_s3_bucket(live_container, project_id);
        let archive_bucket = mapper.swift_to_s3_bucket(archive_container, project_id);
        env.make_bucket(&live_bucket, false).await;
        env.make_bucket(&archive_bucket, false).await;
        container::enable_versioning(&account, live_container, archive_container, &creds)
            .await
            .expect("enable versioning for archived expiration test");

        // Restoring a pre-existing archived version that still carries an
        // expired x-delete-at must not re-enqueue expiration on the live copy.
        let restore_object = "restore-expiring.txt";
        let restore_archive_name = versioning::generate_version_name(live_container, restore_object);
        let restore_archive_key = object::ObjectKeyMapper::swift_to_s3_key(&restore_archive_name)
            .expect("archive version name should map to an S3 key");
        let expired_delete_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_secs()
            .saturating_sub(60);
        let restore_opts = ObjectOptions {
            user_defined: HashMap::from([("x-delete-at".to_string(), expired_delete_at.to_string())]),
            ..Default::default()
        };
        let mut restore_reader = PutObjReader::from_vec(b"archived-before-fix".to_vec());
        env.ecstore
            .put_object(&archive_bucket, &restore_archive_key, &mut restore_reader, &restore_opts)
            .await
            .expect("seed archived version carrying x-delete-at");
        assert!(
            versioning::restore_previous_version(&account, live_container, restore_object, archive_container, &creds)
                .await
                .expect("restore archived version"),
            "archived version should be restored"
        );
        let restored_info = object::head_object(&account, live_container, restore_object, &creds)
            .await
            .expect("restored live object should exist");
        assert!(
            restored_info
                .user_defined
                .keys()
                .all(|key| !key.eq_ignore_ascii_case("x-delete-at")),
            "restored live object must not inherit the archived x-delete-at metadata"
        );

        let first_worker = start_global_expiration_worker(CancellationToken::new()).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let delete_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_secs()
            + 2;
        let delete_at_value = delete_at.to_string();
        let live_path = format!("/v1/{account}/{live_container}/ephemeral.txt");
        let status = put_swift_object(
            &live_path,
            &[("content-length", "8"), ("x-delete-at", delete_at_value.as_str())],
            creds.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "seed expiring Swift object");
        let status = put_swift_object(&live_path, &[("content-length", "8")], creds.clone()).await;
        assert_eq!(status, StatusCode::CREATED, "overwrite expiring Swift object");

        let versions = versioning::list_object_versions(&account, live_container, "ephemeral.txt", archive_container, &creds)
            .await
            .expect("list archived versions after overwrite");
        assert_eq!(versions.len(), 1, "overwrite must archive the previous version");
        let archived_version = versions[0].clone();
        let archived_info = object::head_object(&account, archive_container, &archived_version, &creds)
            .await
            .expect("read archived version metadata");
        assert!(
            archived_info
                .user_defined
                .keys()
                .all(|key| !key.eq_ignore_ascii_case("x-delete-at")),
            "archived version must not inherit the live object's x-delete-at metadata"
        );

        while SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_secs()
            <= delete_at + 1
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        stop_global_expiration_worker(first_worker).await;
        let replacement_worker = start_global_expiration_worker(CancellationToken::new()).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            object::head_object(&account, archive_container, &archived_version, &creds)
                .await
                .is_ok(),
            "archived version must survive tracked expiration while versioning is enabled"
        );

        container::disable_versioning(&account, live_container, &creds)
            .await
            .expect("disable versioning after overwrite");
        stop_global_expiration_worker(replacement_worker).await;
        let observer = ExpirationWorker::new(ExpirationWorkerConfig {
            scan_interval_secs: 1,
            batch_size: 10,
            ..Default::default()
        });
        observer.start().await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let metrics = observer.get_metrics().await;
            if metrics.scan_iterations >= 2 {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("discovery worker did not scan after disabling versioning");
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        observer.stop().await;
        assert!(
            object::head_object(&account, archive_container, &archived_version, &creds)
                .await
                .is_ok(),
            "archived version must survive discovery after versioning is disabled"
        );
    }));
    runtime
        .block_on(handle)
        .expect("archived expiration integration task panicked");
}
