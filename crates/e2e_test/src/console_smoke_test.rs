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

//! Over-the-wire smoke net for the embedded console listener (backlog#1154
//! peri-4). Exercises the public console endpoints, protected admin routes,
//! and S3 requests in both legacy and split-listener deployments.
//!
//! Pinned wire contract (real binary, real TCP):
//!   * `/rustfs/console/version` and `/rustfs/console/license` answer 200 JSON
//!     without authentication, with complete fields and no credential material.
//!   * `/rustfs/console/license` exposes only the coarse `licensed` flag.
//!   * the console SPA prefix dispatches to the static handler, never to the
//!     S3 API (no S3 error XML), whether or not console assets are embedded.
//!   * unauthenticated admin API requests are denied with 403 AccessDenied.
//!   * the same console endpoint supports authorized S3 operations and
//!     presigned downloads while protecting private objects and the Console origin.
//!   * a split data listener serves S3 operations and streams, while the
//!     management listener serves signed APIs independently of the static UI.

use crate::common::{
    RustFSTestEnvironment, admin_request, build_test_s3_config, init_logging, local_http_client, signed_request_with_client,
};
use aws_sdk_s3::{Client, error::ProvideErrorMetadata, presigning::PresigningConfig, primitives::ByteStream};
use reqwest::{StatusCode, header};
use std::error::Error;
use tokio::time::{Duration, sleep};

type TestResult = Result<(), Box<dyn Error + Send + Sync>>;

/// Polls the console version endpoint until the console listener accepts
/// requests. The harness readiness check only covers the S3 listener; the
/// console listener of the same process may come up moments later.
pub(crate) async fn wait_for_console_ready(console_base: &str) -> Result<reqwest::Response, Box<dyn Error + Send + Sync>> {
    let client = local_http_client();
    let url = format!("{console_base}/rustfs/console/version");
    let mut last_err = String::new();
    for _ in 0..40 {
        match client.get(&url).send().await {
            Ok(response) if response.status() == StatusCode::OK => return Ok(response),
            Ok(response) => last_err = format!("status {}", response.status()),
            Err(err) => last_err = err.to_string(),
        }
        sleep(Duration::from_millis(250)).await;
    }
    Err(format!("console listener at {console_base} never became ready: {last_err}").into())
}

#[tokio::test]
async fn test_console_over_the_wire_smoke() -> TestResult {
    init_logging();

    let mut env = RustFSTestEnvironment::new().await?;
    // A unique secret makes the credential-leak assertions below sharp: any
    // occurrence of it in a console response body is a genuine leak, not a
    // collision with a common default string.
    env.access_key = format!("peri4ak{}", uuid::Uuid::new_v4().simple());
    env.secret_key = format!("peri4sk{}", uuid::Uuid::new_v4().simple());

    let console_port = RustFSTestEnvironment::find_available_port().await?;
    let console_address = format!("127.0.0.1:{console_port}");
    let console_base = format!("http://{console_address}");
    env.start_rustfs_server_with_env(
        vec![],
        &[
            ("RUSTFS_CONSOLE_ENABLE", "true"),
            ("RUSTFS_CONSOLE_ADDRESS", console_address.as_str()),
        ],
    )
    .await?;

    let client = local_http_client();

    // --- /rustfs/console/version: 200 JSON, complete fields, no secrets ------
    let version_response = wait_for_console_ready(&console_base).await?;
    let content_type = version_response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    assert!(content_type.starts_with("application/json"), "version content-type: {content_type}");
    let version_body = version_response.text().await?;
    let version_json: serde_json::Value = serde_json::from_str(&version_body)?;
    for field in ["version", "version_info", "date"] {
        assert!(
            version_json[field].as_str().is_some_and(|v| !v.is_empty()),
            "console version field {field} missing or empty: {version_body}"
        );
    }
    assert!(
        !version_body.contains(&env.secret_key) && !version_body.contains(&env.access_key),
        "console version response leaks credentials: {version_body}"
    );

    // --- /rustfs/console/license: coarse licensed flag only ------------------
    let license_response = client.get(format!("{console_base}/rustfs/console/license")).send().await?;
    assert_eq!(license_response.status(), StatusCode::OK);
    let license_body = license_response.text().await?;
    let license_json: serde_json::Value = serde_json::from_str(&license_body)?;
    assert!(
        license_json["licensed"].is_boolean(),
        "license payload must expose a licensed bool: {license_body}"
    );
    let license_keys: Vec<&String> = license_json.as_object().map(|o| o.keys().collect()).unwrap_or_default();
    assert_eq!(
        license_keys,
        vec!["licensed"],
        "public license endpoint must not expose license metadata: {license_body}"
    );
    assert!(
        !license_body.contains(&env.secret_key) && !license_body.contains(&env.access_key),
        "console license response leaks credentials: {license_body}"
    );

    // --- console SPA prefix dispatches to the static handler, not the S3 API -
    // With release console assets embedded this is 200 text/html; a from-source
    // binary embeds an empty static dir and serves the handler's 404 fallback.
    // Either way it must never fall through to an S3 handler (S3 error XML).
    let spa_response = client.get(format!("{console_base}/rustfs/console/")).send().await?;
    let spa_status = spa_response.status();
    assert!(
        !spa_response.headers().contains_key(header::CONTENT_SECURITY_POLICY),
        "the object sandbox must not apply to the Console page"
    );
    let spa_content_type = spa_response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let spa_body = spa_response.text().await?;
    assert!(
        !spa_body.contains("<Error>"),
        "console SPA route fell through to the S3 API: status {spa_status}, body {spa_body}"
    );
    match spa_status {
        StatusCode::OK => {
            assert!(
                spa_content_type.starts_with("text/html"),
                "embedded console index must be html, got {spa_content_type}"
            );
        }
        StatusCode::NOT_FOUND => {
            assert!(
                spa_body.contains("RustFS"),
                "asset-less console 404 must come from the console static handler: {spa_body}"
            );
        }
        other => panic!("console SPA route returned unexpected status {other}: {spa_body}"),
    }

    // --- protected surface on the console listener stays authenticated -------
    let admin_response = client.get(format!("{console_base}/rustfs/admin/v3/info")).send().await?;
    assert_eq!(
        admin_response.status(),
        StatusCode::FORBIDDEN,
        "unauthenticated admin API on the console listener must be denied"
    );
    let admin_body = admin_response.text().await?;
    assert!(admin_body.contains("AccessDenied"), "admin denial must be AccessDenied: {admin_body}");

    let console_s3 = Client::from_conf(build_test_s3_config(
        &console_base,
        &env.access_key,
        &env.secret_key,
        None,
        "console-smoke",
    ));
    let bucket = "console-object-bucket";
    let key = "document.html";
    let document = "<p>Console download</p>";
    console_s3.create_bucket().bucket(bucket).send().await?;
    let buckets = signed_request_with_client(
        &client,
        http::Method::GET,
        &format!("{console_base}/?max-buckets=1000&x-id=ListBuckets"),
        &env.access_key,
        &env.secret_key,
        None,
        None,
    )
    .await?;
    assert_eq!(buckets.status(), StatusCode::OK);
    assert!(
        buckets.headers()[header::CONTENT_TYPE]
            .to_str()?
            .starts_with("application/xml")
    );
    assert!(!buckets.headers().contains_key(header::CONTENT_SECURITY_POLICY));
    assert!(
        buckets.text().await?.contains(&format!("<Name>{bucket}</Name>")),
        "same-origin ListBuckets must include the newly created bucket"
    );
    let notifications = signed_request_with_client(
        &client,
        http::Method::GET,
        &format!("{console_base}/{bucket}?events=s3%3AObjectCreated%3A%2A&ping=1"),
        &env.access_key,
        &env.secret_key,
        None,
        None,
    )
    .await?;
    assert_eq!(notifications.status(), StatusCode::OK);
    assert_eq!(notifications.headers()[header::CONTENT_TYPE], "text/event-stream");
    assert!(!notifications.headers().contains_key(header::CONTENT_SECURITY_POLICY));
    drop(notifications);

    console_s3
        .put_object()
        .bucket(bucket)
        .key(key)
        .content_type("text/html")
        .cache_control("max-age=600")
        .body(ByteStream::from_static(document.as_bytes()))
        .send()
        .await?;

    for url in [
        format!("{console_base}/?max-buckets=1000"),
        format!("{console_base}/{bucket}/{key}"),
    ] {
        let denied = client.get(url).send().await?;
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        assert!(denied.text().await?.contains("AccessDenied"));
    }

    let reader = "console-denied-reader";
    let reader_secret = uuid::Uuid::new_v4().to_string();
    // This compatibility scenario deliberately runs without a V5 listener.
    let (status, _) = admin_request(
        &console_base,
        http::Method::PUT,
        &format!("/rustfs/admin/v3/add-user?accessKey={reader}"),
        Some(serde_json::json!({"secretKey":reader_secret,"status":"enabled"}).to_string()),
        &env.access_key,
        &env.secret_key,
    )
    .await?;
    assert!(status.is_success(), "legacy reader setup failed with {status}");
    let denied_reader = Client::from_conf(build_test_s3_config(&console_base, reader, &reader_secret, None, "console-smoke"));
    let denied = denied_reader
        .get_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .expect_err("a signed user without object permissions must be denied");
    assert_eq!(denied.as_service_error().and_then(ProvideErrorMetadata::code), Some("AccessDenied"));

    let download = console_s3
        .get_object()
        .bucket(bucket)
        .key(key)
        .presigned(PresigningConfig::expires_in(Duration::from_secs(300))?)
        .await?;
    let response = client.get(download.uri()).send().await?;
    assert_eq!(response.url().port_or_known_default(), Some(console_port));
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CONTENT_TYPE], "text/html");
    assert_eq!(response.headers()[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
    let policy = response.headers()[header::CONTENT_SECURITY_POLICY].to_str()?;
    assert!(policy.split(';').any(|directive| directive.trim() == "sandbox"));
    assert_eq!(response.bytes().await?.as_ref(), document.as_bytes());

    for s3 in [&console_s3, &env.create_s3_client()] {
        let head = s3.head_object().bucket(bucket).key(key).send().await?;
        assert_eq!(head.content_type(), Some("text/html"));
        assert_eq!(head.cache_control(), Some("max-age=600"));
    }

    let pdf = b"%PDF-1.7\n%%EOF";
    console_s3
        .put_object()
        .bucket(bucket)
        .key("document.pdf")
        .content_type("application/pdf")
        .cache_control("max-age=600")
        .body(ByteStream::from_static(pdf))
        .send()
        .await?;
    let preview = console_s3
        .get_object()
        .bucket(bucket)
        .key("document.pdf")
        .presigned(PresigningConfig::expires_in(Duration::from_secs(300))?)
        .await?;
    let response = client.get(preview.uri()).send().await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/pdf");
    let etag = response.headers()[header::ETAG].clone();
    assert_eq!(response.bytes().await?.as_ref(), pdf);
    let partial = client.get(preview.uri()).header(header::RANGE, "bytes=0-4").send().await?;
    assert_eq!(partial.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(partial.headers()[header::CONTENT_RANGE], format!("bytes 0-4/{}", pdf.len()));
    assert_eq!(partial.headers()[header::CONTENT_TYPE], "application/pdf");
    assert!(partial.headers().contains_key(header::CONTENT_SECURITY_POLICY));
    assert_eq!(partial.bytes().await?.as_ref(), &pdf[..5]);

    let cached = client
        .get(preview.uri())
        .header(header::IF_NONE_MATCH, etag.clone())
        .send()
        .await?;
    assert_eq!(cached.status(), StatusCode::NOT_MODIFIED);
    assert!(!cached.headers().contains_key(header::CONTENT_TYPE));
    assert_eq!(cached.headers()[header::CACHE_CONTROL], "max-age=600");
    assert_eq!(cached.headers()[header::ETAG], etag);

    // The Console decides presentation after applying the presigned response override.
    for (s3, content_type, console) in [
        (&console_s3, "application/octet-stream", true),
        (&env.create_s3_client(), "application/javascript", false),
    ] {
        let script = s3
            .get_object()
            .bucket(bucket)
            .key(key)
            .response_content_type("application/javascript")
            .presigned(PresigningConfig::expires_in(Duration::from_secs(300))?)
            .await?;
        let download = client.get(script.uri()).send().await?;
        assert_eq!(download.status(), StatusCode::OK);
        assert_eq!(download.headers()[header::CONTENT_TYPE], content_type);
        assert_eq!(download.headers().contains_key(header::CONTENT_SECURITY_POLICY), console);
        if console {
            assert_eq!(download.headers()[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
            assert_eq!(download.headers()[header::CACHE_CONTROL], "no-store");
        }
        assert_eq!(download.bytes().await?.as_ref(), document.as_bytes());
    }

    // --- console disabled on a listener means no console surface at all ------
    // The main S3 listener of this same process runs with the console disabled,
    // so its console paths must not answer with the unauthenticated console
    // payloads (they fall through to the authenticated S3 surface instead).
    let s3_listener_console = client.get(format!("{}/rustfs/console/version", env.url)).send().await?;
    assert_ne!(
        s3_listener_console.status(),
        StatusCode::OK,
        "console endpoints must not be served on a console-disabled listener"
    );

    env.stop_server();
    Ok(())
}

#[tokio::test]
async fn test_console_over_the_wire_split_listeners() -> TestResult {
    init_logging();

    for ui_enabled in [true, false] {
        let mut env = RustFSTestEnvironment::new_with_management().await?;
        let console_flag = if ui_enabled { "true" } else { "false" };
        env.start_rustfs_server_without_cleanup_with_env(&[("RUSTFS_CONSOLE_ENABLE", console_flag)])
            .await?;

        let client = local_http_client();
        let management = env.management_url()?;
        let version_path = "/rustfs/console/version";
        let page = client.get(format!("{management}/rustfs/console/")).send().await?;
        let version = client.get(format!("{management}{version_path}")).send().await?;
        if ui_enabled {
            assert_eq!(version.status(), StatusCode::OK);
            // A source build can omit the Console archive.
            assert!(matches!(page.status(), StatusCode::OK | StatusCode::NOT_FOUND));
            if page.status() == StatusCode::OK {
                assert!(page.headers()[header::CONTENT_TYPE].to_str()?.starts_with("text/html"));
            }
            assert!(!page.text().await?.contains("<Error>"));
        } else {
            assert_eq!(version.status(), StatusCode::NOT_FOUND);
            assert_eq!(page.status(), StatusCode::NOT_FOUND);
        }
        let data_version = client.get(format!("{}{version_path}", env.url)).send().await?;
        assert_eq!(data_version.status(), StatusCode::FORBIDDEN);

        let capabilities = format!("{management}/rustfs/admin/v5/apiCapabilities");
        let unsigned = client.get(&capabilities).send().await?;
        assert_eq!(unsigned.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(unsigned.json::<serde_json::Value>().await?["error"]["status"], "UNAUTHENTICATED");
        let auth =
            signed_request_with_client(&client, http::Method::GET, &capabilities, &env.access_key, &env.secret_key, None, None)
                .await?;
        assert_eq!(auth.status(), StatusCode::OK);
        assert_eq!(auth.json::<serde_json::Value>().await?["name"], "apiCapabilities");

        let data = env.create_s3_client();
        let bucket = "console-split-listeners";
        let key = "document.pdf";
        let pdf = b"%PDF-1.7\n%%EOF";
        let list_query = "/?max-buckets=1000&x-id=ListBuckets";
        let events_path = format!("/{bucket}?events=s3%3AObjectCreated%3A%2A&ping=1");
        data.create_bucket().bucket(bucket).send().await?;
        let buckets = data.list_buckets().send().await?;
        assert!(buckets.buckets().iter().any(|entry| entry.name() == Some(bucket)));

        let mut events = signed_request_with_client(
            &client,
            http::Method::GET,
            &format!("{}{events_path}", env.url),
            &env.access_key,
            &env.secret_key,
            None,
            None,
        )
        .await?;
        assert_eq!(events.status(), StatusCode::OK);
        assert_eq!(events.headers()[header::CONTENT_TYPE], "text/event-stream");
        assert!(!events.headers().contains_key(header::CONTENT_SECURITY_POLICY));

        data.put_object()
            .bucket(bucket)
            .key(key)
            .content_type("application/pdf")
            .cache_control("max-age=600")
            .body(ByteStream::from_static(pdf))
            .send()
            .await?;
        tokio::time::timeout(Duration::from_secs(10), async {
            let mut pending = Vec::new();
            while let Some(chunk) = events.chunk().await? {
                pending.extend_from_slice(&chunk);
                for line in pending.split_inclusive(|byte| *byte == b'\n') {
                    if !line.ends_with(b"\n") {
                        break;
                    }
                    if line.iter().all(u8::is_ascii_whitespace) {
                        continue;
                    }
                    let payload: serde_json::Value = serde_json::from_slice(line)?;
                    if payload["Records"].as_array().is_some_and(|records| {
                        records.iter().any(|record| {
                            record["eventName"] == "s3:ObjectCreated:Put"
                                && record["s3"]["bucket"]["name"] == bucket
                                && record["s3"]["object"]["key"] == key
                        })
                    }) {
                        return Ok::<_, Box<dyn Error + Send + Sync>>(());
                    }
                }
                let incomplete = pending.iter().rposition(|byte| *byte == b'\n').map_or(0, |end| end + 1);
                pending.drain(..incomplete);
            }
            Err("notification stream closed before the matching PutObject event".into())
        })
        .await??;
        drop(events);

        let expiry = PresigningConfig::expires_in(Duration::from_secs(300))?;
        let download = data
            .get_object()
            .bucket(bucket)
            .key(key)
            .response_content_disposition("attachment; filename=\"document.pdf\"")
            .presigned(expiry.clone())
            .await?;
        let response = client.get(download.uri()).send().await?;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.url().origin(), reqwest::Url::parse(&env.url)?.origin());
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/pdf");
        assert_eq!(response.headers()[header::CONTENT_DISPOSITION], "attachment; filename=\"document.pdf\"");
        assert_eq!(response.headers()[header::CACHE_CONTROL], "max-age=600");
        let etag = response.headers()[header::ETAG].clone();
        assert_eq!(response.bytes().await?.as_ref(), pdf);

        let partial = client.get(download.uri()).header(header::RANGE, "bytes=0-4").send().await?;
        assert_eq!(partial.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(partial.headers()[header::CONTENT_RANGE], format!("bytes 0-4/{}", pdf.len()));
        assert_eq!(partial.headers()[header::CONTENT_TYPE], "application/pdf");
        assert!(!partial.headers().contains_key(header::CONTENT_SECURITY_POLICY));
        assert_eq!(partial.bytes().await?.as_ref(), &pdf[..5]);

        let cached = client
            .get(download.uri())
            .header(header::IF_NONE_MATCH, etag.clone())
            .send()
            .await?;
        assert_eq!(cached.status(), StatusCode::NOT_MODIFIED);
        assert!(!cached.headers().contains_key(header::CONTENT_TYPE));
        assert_eq!(cached.headers()[header::CACHE_CONTROL], "max-age=600");
        assert_eq!(cached.headers()[header::ETAG], etag);
        assert!(cached.bytes().await?.is_empty());

        for (method, path) in [
            (http::Method::PUT, "/console-must-not-create-bucket".to_owned()),
            (http::Method::GET, list_query.to_owned()),
            (http::Method::GET, events_path),
            (http::Method::GET, format!("/{bucket}/{key}")),
        ] {
            let response = signed_request_with_client(
                &client,
                method.clone(),
                &format!("{management}{path}"),
                &env.access_key,
                &env.secret_key,
                None,
                None,
            )
            .await?;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{method} {path}");
        }
        let management_s3 = Client::from_conf(build_test_s3_config(
            &management,
            &env.access_key,
            &env.secret_key,
            None,
            "console-smoke-split",
        ));
        let misplaced = management_s3.get_object().bucket(bucket).key(key).presigned(expiry).await?;
        assert_eq!(client.get(misplaced.uri()).send().await?.status(), StatusCode::NOT_FOUND);

        let buckets = data.list_buckets().send().await?;
        assert!(
            !buckets
                .buckets()
                .iter()
                .any(|entry| entry.name() == Some("console-must-not-create-bucket"))
        );
        env.stop_server();
    }
    Ok(())
}
