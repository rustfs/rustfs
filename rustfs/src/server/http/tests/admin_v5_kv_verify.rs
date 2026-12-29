// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::{signed_json, v5_json};
use super::*;

const PATH: &str = "/rustfs/admin/v5/buckets/kv-overview-test/kvEntries:verifyRead";
const BODY: &[u8] = br#"{"key":"private-key","bindingEtag":"\"earlier\""}"#;

#[test]
#[serial_test::serial]
fn admin_v5_kv_verify_follows_feature_and_independent_method_gates() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-kv-verify-gates", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        crate::app::storage_api::bucket::metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket("kv-verify-unbound", false).await;
        let path = PATH.replace("kv-overview-test", "kv-verify-unbound");
        for disabled in [None, Some("VerifyKvEntryRead"), Some("GetKvOverview")] {
            let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
            config.console_enable = true;
            config.admin_v5_disabled_methods = disabled.into_iter().map(str::to_owned).collect();
            let edge = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
            let caps = signed("/rustfs/admin/v5/apiCapabilities", "", "localhost", ROOT, ROOT_SECRET, Signed::Header);
            let caps = v5_json(answer(edge.clone(), caps).await, StatusCode::OK);
            let methods = caps["methods"].as_array().unwrap();
            for name in ["GetKvOverview", "VerifyKvEntryRead"] {
                let active = cfg!(feature = "bucket-engines") && disabled != Some(name);
                assert_eq!(methods.iter().any(|item| item == name), active, "{name}");
            }
            let expected = if cfg!(feature = "bucket-engines") && disabled != Some("VerifyKvEntryRead") {
                StatusCode::FORBIDDEN
            } else {
                StatusCode::NOT_FOUND
            };
            v5_json(answer(edge, signed_json(&path, "info-no-policy", BODY)).await, expected);
        }
    });
}

#[cfg(feature = "bucket-engines")]
#[test]
#[serial_test::serial]
fn admin_v5_kv_verify_requires_a_signed_bounded_key_and_quoted_binding() {
    use crate::server::gateway_handlers::test_support::signed_body_request;
    use http::header::{ALLOW, CONTENT_LENGTH, CONTENT_TYPE};
    use http_body_util::Full;

    crate::app::gating_test_env::run_large_stack_test("admin-v5-kv-verify-body", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let send = |request| answer(edge.clone(), request);
        for invalid in [
            r#"["private-key","\"earlier\""]"#,
            r#"{"key":"private-key"}"#,
            r#"{"bindingEtag":"\"earlier\""}"#,
            r#"{"key":"","bindingEtag":"\"earlier\""}"#,
            r#"{"key":"a","key":"b","bindingEtag":"\"earlier\""}"#,
            r#"{"key":"a","bindingEtag":"\"earlier\"","bindingEtag":"\"other\""}"#,
            r#"{"key":"a","bindingEtag":"unquoted"}"#,
            r#"{"key":"a","bindingEtag":"\"\""}"#,
            r#"{"key":"a","bindingEtag":"\"earlier\"","returnValue":true}"#,
        ] {
            let error = v5_json(send(signed_json(PATH, ROOT, invalid.as_bytes())).await, StatusCode::BAD_REQUEST);
            assert!(!error.to_string().contains("private-key"));
        }
        let too_long = format!("{}ab", "界".repeat(341));
        v5_json(send(signed_verify(ROOT, &too_long, "\"earlier\"")).await, StatusCode::BAD_REQUEST);
        let mut oversized = BODY.to_vec();
        oversized.resize(16 * 1024 + 1, b' ');
        v5_json(send(signed_json(PATH, ROOT, &oversized)).await, StatusCode::PAYLOAD_TOO_LARGE);
        for (query, secret, status) in [
            ("key=another", ROOT_SECRET, StatusCode::BAD_REQUEST),
            ("", "wrong-secret", StatusCode::UNAUTHORIZED),
        ] {
            let mut request = signed_body_request(Method::POST, PATH, query, ROOT, secret, Bytes::from_static(BODY));
            request
                .headers_mut()
                .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            v5_json(send(request).await, status);
        }
        let mut changed = signed_json(PATH, ROOT, BODY);
        *changed.body_mut() = Full::new(Bytes::from_static(br#"{"key":"private-keX","bindingEtag":"\"earlier\""}"#));
        v5_json(send(changed).await, StatusCode::BAD_REQUEST);
        let mut text = signed_json(PATH, ROOT, BODY);
        text.headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static("text/plain"));
        v5_json(send(text).await, StatusCode::BAD_REQUEST);
        let unsigned = signed_request_with_headers(Signed::Header, Method::POST, PATH, "", ROOT, ROOT_SECRET, HeaderMap::new());
        let mut unsigned = unsigned.map(|_| Full::new(Bytes::from_static(BODY)));
        unsigned
            .headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        unsigned.headers_mut().insert(CONTENT_LENGTH, HeaderValue::from(BODY.len()));
        v5_json(send(unsigned).await, StatusCode::BAD_REQUEST);
        let wrong_method = answer(edge, signed(PATH, "", "localhost", ROOT, ROOT_SECRET, Signed::Header)).await;
        assert_eq!(wrong_method.1[ALLOW], "POST");
        v5_json(wrong_method, StatusCode::METHOD_NOT_ALLOWED);
    });
}

#[cfg(feature = "bucket-engines")]
pub(super) fn signed_verify(caller: &str, key: &str, etag: &str) -> HttpRequest<http_body_util::Full<Bytes>> {
    let body = serde_json::to_vec(&serde_json::json!({"key":key,"bindingEtag":etag})).unwrap();
    signed_json(PATH, caller, &body)
}

#[cfg(feature = "bucket-engines")]
pub(super) async fn verify_bound_reads(
    slot: Arc<ServerContextSlot>,
    bound: &crate::bucket_engine::BoundBucket,
    drive: &std::path::Path,
    etag: &str,
) {
    use super::admin_v5_users::policy;
    use crate::bucket_engine::dispatch::test_support::put;
    use serde_json::json;

    const KEY: &str = "目录 +%/private-entry%2F+";
    const VALUE: &[u8] = b"private-kv-value";
    const READER: &str = "info-allowed";
    let iam = slot.installed_app_context().unwrap().iam().handle();
    let resource = format!("arn:aws:s3:::{}/{KEY}", bound.context.bucket);
    let allow = json!({"Effect":"Allow","Action":"s3:GetObject","Resource":resource});
    iam.set_policy(READER, policy(json!([allow]))).await.unwrap();
    let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
    config.console_enable = true;
    config.admin_v5_disabled_methods = vec!["GetKvOverview".into()];
    let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
    let post = |caller: &str, key: &str, binding: &str| answer(edge.clone(), signed_verify(caller, key, binding));
    let stale = format!("\"{}\"", "0".repeat(64));
    assert_ne!(stale, etag);
    let denied = v5_json(post("list-allowed", KEY, etag).await, StatusCode::FORBIDDEN);
    assert_eq!(denied.as_object().unwrap().len(), 1);
    assert_eq!(v5_json(post(READER, KEY, etag).await, StatusCode::OK), json!({"state":"MISSING"}));
    put(bound, KEY, VALUE).await;
    let sibling = format!("{KEY}-sibling");
    put(bound, &sibling, b"").await;
    for (caller, key) in [
        ("list-allowed", KEY),
        (READER, sibling.as_str()),
        (READER, "unrelated-missing"),
    ] {
        for binding in [etag, stale.as_str()] {
            assert_eq!(v5_json(post(caller, key, binding).await, StatusCode::FORBIDDEN), denied);
        }
    }
    let conflict = v5_json(post(READER, KEY, &stale).await, StatusCode::CONFLICT);
    assert_eq!(conflict["error"]["status"], "ABORTED");
    assert_eq!(
        v5_json(post(READER, KEY, etag).await, StatusCode::OK),
        json!({"state":"READABLE","bytesVerified":VALUE.len().to_string()})
    );
    assert_eq!(
        v5_json(post(ROOT, &sibling, etag).await, StatusCode::OK),
        json!({"state":"READABLE","bytesVerified":"0"})
    );
    let boundary = format!("{}a", "界".repeat(341));
    put(bound, &boundary, b"b").await;
    let mut body = serde_json::to_vec(&json!({"key":boundary,"bindingEtag":etag})).unwrap();
    body.resize(16 * 1024, b' ');
    assert_eq!(
        v5_json(answer(edge.clone(), signed_json(PATH, ROOT, &body)).await, StatusCode::OK),
        json!({"state":"READABLE","bytesVerified":"1"})
    );

    let deny = json!({"Effect":"Deny","Action":"s3:GetObject","Resource":resource});
    iam.set_policy(READER, policy(json!([allow, deny]))).await.unwrap();
    assert_eq!(v5_json(post(READER, KEY, etag).await, StatusCode::FORBIDDEN), denied);
    assert_eq!(v5_json(post(READER, KEY, &stale).await, StatusCode::FORBIDDEN), denied);

    // Damage only the value in the temporary drive's single, unsealed segment.
    // A normal cache read would silently evict it and report a miss.
    let dir = rustfs_bucket_engine::engine_dir(drive, &bound.context.binding.engine, bound.context.incarnation);
    tokio::task::spawn_blocking(move || {
        use rustfs_kvcache::{BLOCK_SIZE, scan_segment, segment_file_name};
        use std::io::{Seek, SeekFrom, Write};
        let path = dir.join(segment_file_name(1));
        let segment = scan_segment(&path, 1, false).unwrap();
        let (offset, _) = segment.entries.into_iter().find(|(_, entry)| entry.key == KEY).unwrap();
        let mut file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        file.seek(SeekFrom::Start(offset + BLOCK_SIZE as u64)).unwrap();
        file.write_all(b"!").unwrap();
    })
    .await
    .unwrap();
    let damaged = v5_json(post(ROOT, KEY, etag).await, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(v5_json(post(ROOT, KEY, etag).await, StatusCode::SERVICE_UNAVAILABLE), damaged);
    for response in [&denied, &conflict, &damaged] {
        let wire = response.to_string();
        for hidden in [
            KEY,
            "private-kv-value",
            etag.trim_matches('"'),
            "bytesVerified",
            "READABLE",
            "MISSING",
            ".seg",
        ] {
            assert!(!wire.contains(hidden));
        }
    }
}
