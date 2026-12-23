// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::admin_v5::v5_json;
use super::*;
use http::header::HOST;
use serde_json::json;

const AUTHORITY: &str = "localhost:9001";
const RUNTIME: &str = "/rustfs/admin/v5/runtimeCapabilities";
const RELEASE: &str = "/rustfs/admin/v5/releaseInfo";

#[test]
#[serial_test::serial]
fn admin_v5_runtime_and_release_reads_require_server_info() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-runtime", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).expect("management stack");
        let get = |path, key, query| answer(edge.clone(), signed(path, query, AUTHORITY, key, USER_SECRET, Signed::Header));

        for path in [RUNTIME, RELEASE] {
            for key in ["info-no-policy", "info-unrelated", "info-denied"] {
                v5_json(get(path, key, "").await, StatusCode::FORBIDDEN);
            }
            v5_json(get(path, "info-allowed", "force=true").await, StatusCode::BAD_REQUEST);
            let bad_signature = signed(path, "", AUTHORITY, "info-allowed", "wrong-secret", Signed::Header);
            v5_json(answer(edge.clone(), bad_signature).await, StatusCode::UNAUTHORIZED);
            let headers = HeaderMap::from_iter([(HOST, HeaderValue::from_static(AUTHORITY))]);
            let post = signed_request_with_headers(Signed::Header, Method::POST, path, "", ROOT, ROOT_SECRET, headers);
            v5_json(answer(edge.clone(), post).await, StatusCode::METHOD_NOT_ALLOWED);
        }

        let runtime = v5_json(get(RUNTIME, "info-allowed", "").await, StatusCode::OK);
        assert_eq!(runtime["name"], "runtimeCapabilities");
        let features = runtime["features"].as_array().expect("runtime features");
        assert!(features.contains(&json!({"id": "replication.bucketReplication", "supported": true})));
        assert!(
            features
                .contains(&json!({"id": "replication.remoteTargets.fields.edge", "supported": false, "reason": "UNSUPPORTED"}))
        );
        let sampled = runtime["sampleTime"].as_str().expect("UTC sample time");
        assert!(sampled.ends_with('Z') && sampled.parse::<jiff::Timestamp>().is_ok());
        assert!(!runtime.to_string().contains(USER_SECRET));

        let (snapshot, checked_at) = crate::update::current_version_check_snapshot_with_time();
        let release = v5_json(get(RELEASE, "info-allowed", "").await, StatusCode::OK);
        assert_eq!(release["name"], "releaseInfo");
        assert_eq!(release["currentVersion"], snapshot.current_version);
        assert_eq!(release["checkTime"].as_str(), checked_at.map(|t| t.to_string()).as_deref());
        assert_eq!(
            release["availableVersion"].as_str(),
            snapshot.latest_version.as_deref().filter(|_| snapshot.update_available)
        );
        assert!(release.get("downloadUrl").is_none() && release.get("releaseNotes").is_none());
        assert!(!release.to_string().contains(USER_SECRET));
    });
}
