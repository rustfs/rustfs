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

//! Swift container listings honor '=' in query values, paginate past the storage page size,
//! enforce the listing limit, emit delimiter subdirectories, and resume after literal markers.

#![cfg(feature = "swift")]

use std::collections::{BTreeSet, HashMap};

use axum::http::{Method, Request, Response, StatusCode};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use rustfs_credentials::Credentials;
use rustfs_keystone::KEYSTONE_CREDENTIALS;
use rustfs_protocols::swift::container::ContainerMapper;
use rustfs_protocols::swift::handler::SwiftService;
use rustfs_s3_types::Body as S3Body;
use rustfs_test_utils::TestECStoreEnv;
use serde_json::json;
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

async fn send_swift(
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
    body_bytes: &[u8],
    creds: Credentials,
) -> (StatusCode, Vec<u8>) {
    let fallback = tower::service_fn(|_req: Request<TestHttpBody>| async {
        Ok::<_, std::convert::Infallible>(
            Response::builder()
                .status(StatusCode::IM_A_TEAPOT)
                .body(S3Body::empty())
                .expect("fallback response"),
        )
    });
    let service = SwiftService::new(true, None, fallback);

    let mut builder = Request::builder().method(method).uri(uri);
    for &(name, value) in headers {
        builder = builder.header(name, value);
    }
    let body: TestHttpBody = UnsyncBoxBody::new(
        Full::new(Bytes::copy_from_slice(body_bytes)).map_err(|never: std::convert::Infallible| match never {}),
    );
    let req = builder.body(body).expect("build test Swift HTTP request");

    let response = KEYSTONE_CREDENTIALS
        .scope(Some(creds), async move { service.oneshot(req).await.expect("SwiftService call") })
        .await;
    let status = response.status();
    let body = response
        .into_body()
        .collect()
        .await
        .expect("collect Swift response body")
        .to_bytes()
        .to_vec();
    (status, body)
}

fn listed_json(body: &[u8]) -> Vec<serde_json::Value> {
    serde_json::from_slice(body).expect("parse listing JSON")
}

fn listed_names(body: &[u8]) -> BTreeSet<String> {
    listed_json(body)
        .into_iter()
        .map(|value| value["name"].as_str().expect("object name").to_string())
        .collect()
}

#[test]
fn container_listing_honors_query_values_containing_equals() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_stack_size(16 * 1024 * 1024)
        .enable_all()
        .build()
        .expect("build multi-thread test runtime");

    let handle = runtime.spawn(Box::pin(async {
        let env = TestECStoreEnv::builder().prefix("swift_listing_query").build().await;
        let project_id = "listqueryproj";
        let account = format!("AUTH_{project_id}");
        let creds = keystone_credentials(project_id);
        let container = "listing-query";
        let bucket = ContainerMapper::default().swift_to_s3_bucket(container, project_id);
        env.make_bucket(&bucket, false).await;

        for name in ["a=b.txt", "a=b/c.txt", "abc.txt", "zeta=1.txt"] {
            let path = format!("/v1/{account}/{container}/{name}");
            let (status, _) = send_swift(Method::PUT, &path, &[("content-length", "1")], b"x", creds.clone()).await;
            assert_eq!(status, StatusCode::CREATED, "seed {name}");
        }

        let list_path = format!("/v1/{account}/{container}");
        let (status, body) = send_swift(Method::GET, &format!("{list_path}?prefix=a=b"), &[], &[], creds.clone()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            listed_names(&body),
            BTreeSet::from(["a=b.txt".to_string(), "a=b/c.txt".to_string()]),
            "prefix containing '=' filters correctly"
        );

        let (status, body) = send_swift(Method::GET, &format!("{list_path}?prefix=zeta%3D"), &[], &[], creds.clone()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            listed_names(&body),
            BTreeSet::from(["zeta=1.txt".to_string()]),
            "percent-encoded '=' prefix is decoded before listing"
        );

        let (status, body) = send_swift(
            Method::GET,
            &format!("{list_path}?marker=a=b.txt&end_marker=abc.txt"),
            &[],
            &[],
            creds.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            listed_names(&body),
            BTreeSet::from(["a=b/c.txt".to_string()]),
            "marker and end_marker values containing '=' filter correctly"
        );

        // A listing larger than the storage page size follows continuation tokens.
        let pages_container = "listing-pages";
        let pages_bucket = ContainerMapper::default().swift_to_s3_bucket(pages_container, project_id);
        env.make_bucket(&pages_bucket, false).await;
        for index in 0..1005 {
            env.put_object_bytes(&pages_bucket, &format!("leaf-{index:04}"), vec![b'x'])
                .await;
        }
        let pages_path = format!("/v1/{account}/{pages_container}");
        let (status, body) = send_swift(Method::GET, &pages_path, &[], &[], creds.clone()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(listed_names(&body).len(), 1005, "listing crosses the 1000-key storage page");
        let (status, body) = send_swift(Method::GET, &format!("{pages_path}?limit=1001"), &[], &[], creds.clone()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(listed_names(&body).len(), 1001, "limit is honored across storage pages");
        for limit in ["10001", "2147483647", "2147483648"] {
            let (status, _) = send_swift(Method::GET, &format!("{pages_path}?limit={limit}"), &[], &[], creds.clone()).await;
            assert_eq!(status, StatusCode::PRECONDITION_FAILED, "limit {limit} exceeds the Swift listing ceiling");
        }
        for limit in ["abc", "-1", "-2147483649", ""] {
            let (status, _) = send_swift(Method::GET, &format!("{pages_path}?limit={limit}"), &[], &[], creds.clone()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "malformed limit {limit:?} must be rejected");
        }

        // Delimiter listings return subdirectories and count them toward the limit.
        let dirs_container = "listing-dirs";
        let dirs_bucket = ContainerMapper::default().swift_to_s3_bucket(dirs_container, project_id);
        env.make_bucket(&dirs_bucket, false).await;
        for dir in ["alpha", "beta", "gamma"] {
            for leaf in 0..3 {
                env.put_object_bytes(&dirs_bucket, &format!("{dir}/leaf-{leaf}"), vec![b'x'])
                    .await;
            }
        }
        env.put_object_bytes(&dirs_bucket, "root.txt", vec![b'x']).await;
        let dirs_path = format!("/v1/{account}/{dirs_container}");
        let (status, body) = send_swift(Method::GET, &format!("{dirs_path}?delimiter=/&limit=2"), &[], &[], creds.clone()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            listed_json(&body),
            vec![json!({"subdir": "alpha/"}), json!({"subdir": "beta/"})],
            "prefix-only pages return subdirectories and count toward the limit"
        );
        let next = urlencoding::encode("beta/");
        let (status, body) = send_swift(
            Method::GET,
            &format!("{dirs_path}?delimiter=/&limit=2&marker={next}"),
            &[],
            &[],
            creds.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let entries = listed_json(&body);
        assert_eq!(entries.len(), 2, "second page continues after the subdir marker");
        assert_eq!(entries[0], json!({"subdir": "gamma/"}));
        assert_eq!(entries[1]["name"], "root.txt");

        // A literal marker that looks like a legacy listing cursor resumes after that exact key.
        let marker_container = "listing-marker";
        let marker_bucket = ContainerMapper::default().swift_to_s3_bucket(marker_container, project_id);
        env.make_bucket(&marker_bucket, false).await;
        let cursor_like_key = "a[rustfs_cache:v2,id:literal]";
        for key in [cursor_like_key, "b.txt", "c.txt"] {
            env.put_object_bytes(&marker_bucket, key, vec![b'x']).await;
        }
        let marker_path = format!("/v1/{account}/{marker_container}");
        let marker = urlencoding::encode(cursor_like_key);
        let (status, body) = send_swift(Method::GET, &format!("{marker_path}?marker={marker}"), &[], &[], creds.clone()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            listed_names(&body),
            BTreeSet::from(["b.txt".to_string(), "c.txt".to_string()]),
            "a cursor-shaped literal marker resumes after that exact key"
        );
    }));
    runtime.block_on(handle).expect("listing query integration task panicked");
}
