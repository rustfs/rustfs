// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::test_support::TestServer;
use proptest::prelude::*;

const ID: &str = "00000000-0000-4000-8000-000000000001";
const RUN: &str = "00000000-0000-4000-8000-000000000002";
const TAG: &str = r#""aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa""#;

fn config() -> OnDemandMigrationConfig {
    serde_json::from_str(include_str!("../../../fixtures/on_demand_migration/set_request.json")).expect("S3 config")
}

fn client(server: &TestServer) -> AdminClient {
    AdminClient::new(&format!("http://{}", server.addr), "fixture", "fixture").expect("loopback")
}

fn reply(value: Value) -> (String, u16, String) {
    (value.to_string(), 200, String::new())
}

fn empty() -> Value {
    json!({"name":"buckets/photos/migration","etag":TAG,"bucketIncarnationId":ID,"configured":false,"credentialsConfigured":false,"enabled":false,"config":null,"updatedAt":null})
}

fn body(server: &TestServer, method: &str, path: &str) -> Value {
    let r = server.recorded();
    assert_eq!(r.method, method);
    assert_eq!(r.path, format!("/rustfs/admin/v5/buckets/photos/{path}"));
    assert_eq!(
        r.header("x-amz-content-sha256"),
        Some(rustfs_signer::request_signature_v4::payload_sha256(r.body.as_bytes()))
    );
    serde_json::from_str(&r.body).expect("signed JSON")
}

#[tokio::test]
async fn update_signs_the_observed_revision_and_splits_provider_secrets() {
    for dry_run in [true, false] {
        let cfg = config();
        let mut redacted = cfg.clone();
        redacted.source.credentials = None;
        let mut result = empty();
        result["config"] = json!(redacted);
        result["configured"] = json!(true);
        result["enabled"] = json!(true);
        result["credentialsConfigured"] = json!(true);
        let server = TestServer::sequence(vec![reply(empty()), reply(result)]).await;
        let actual = client(&server)
            .set_on_demand_migration("photos", &cfg, dry_run)
            .await
            .expect("updated");
        assert_eq!(actual.config, Some(redacted));
        assert_eq!(server.request_count(), 2);
        let b = body(&server, "PATCH", "migration");
        assert_eq!(b["etag"], TAG);
        assert_eq!(b["name"], "buckets/photos/migration");
        assert_eq!(b["source"]["provider"], "MINIO");
        assert!(b["source"].get("credentials").is_none());
        assert_eq!(
            b["credentials"]["accessKey"],
            cfg.source.credentials.expect("source credential").access_key
        );
        let q = server.recorded().query;
        assert!(q.starts_with("updateMask=enabled%2Csource%2Cfilter%2Cpolicy%2Ccredentials&"));
        if dry_run {
            assert!(q.ends_with("&validateOnly=true"));
        } else {
            assert!(uuid_v4(q.split_once("&requestId=").expect("request ID").1));
        }
    }
}

#[tokio::test]
async fn conditional_reset_and_conflict_never_reissue_writes() {
    let server = TestServer::sequence(vec![reply(empty()), reply(json!({}))]).await;
    client(&server).delete_on_demand_migration("photos").await.expect("reset");
    let b = body(&server, "POST", "migration:reset");
    assert_eq!(b["etag"], TAG);
    assert!(uuid_v4(b["requestId"].as_str().expect("request ID")));
    let server = TestServer::sequence(vec![reply(empty()), ("{}".into(), 409, String::new())]).await;
    assert!(matches!(
        client(&server).set_on_demand_migration("photos", &config(), false).await,
        Err(AdminClientError::HttpStatus { status: 409, .. })
    ));
    assert_eq!(server.request_count(), 2);
}

#[tokio::test]
async fn switching_to_anonymous_source_clears_credentials_while_unchanged_source_preserves_them() {
    let mut existing = config();
    existing.source.credentials = None;
    existing.source.region = "us-east-1".to_owned();
    let mut prior = empty();
    prior["configured"] = json!(true);
    prior["enabled"] = json!(true);
    prior["credentialsConfigured"] = json!(true);
    prior["config"] = json!(existing);

    // Unchanged source (with default region normalization) omits credentials to preserve stored secrets.
    let mut unchanged = existing.clone();
    unchanged.enabled = false;
    unchanged.source.region = String::new();
    let mut stored_unchanged = existing.clone();
    stored_unchanged.enabled = false;
    let mut preserved_reply = prior.clone();
    preserved_reply["enabled"] = json!(false);
    preserved_reply["config"] = json!(stored_unchanged);
    let server = TestServer::sequence(vec![reply(prior.clone()), reply(preserved_reply)]).await;
    client(&server)
        .set_on_demand_migration("photos", &unchanged, false)
        .await
        .expect("unchanged source update");
    let preserved_body = body(&server, "PATCH", "migration");
    assert_eq!(preserved_body["source"]["region"], "us-east-1");
    assert!(preserved_body.get("credentials").is_none());
    let preserved_query = server.recorded().query;
    assert!(preserved_query.starts_with("updateMask=enabled%2Csource%2Cfilter%2Cpolicy&"));

    // Changed source with no credentials explicitly sends credentials=null and includes credentials in updateMask.
    let mut moved = existing;
    moved.source.endpoint = Some("https://public-archive.example.org".to_owned());
    let mut cleared_reply = prior.clone();
    cleared_reply["credentialsConfigured"] = json!(false);
    cleared_reply["config"] = json!(moved);
    let server = TestServer::sequence(vec![reply(prior), reply(cleared_reply)]).await;
    client(&server)
        .set_on_demand_migration("photos", &moved, false)
        .await
        .expect("changed anonymous source update");
    let moved_body = body(&server, "PATCH", "migration");
    assert_eq!(moved_body.get("credentials"), Some(&Value::Null));
    let moved_query = server.recorded().query;
    assert!(moved_query.starts_with("updateMask=enabled%2Csource%2Cfilter%2Cpolicy%2Ccredentials&"));
}

fn backfill() -> Value {
    json!({"name":"buckets/photos/backfill","bucketIncarnationId":ID,"job":{"runId":RUN,"state":"running","prefix":null,"dryRun":false,"listed":"1","enqueued":"1","pulled":"0","skippedExisting":"0","failed":"0","bytes":"18446744073709551615","startedAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-01T00:00:00Z","lastError":null}})
}

#[tokio::test]
async fn start_poll_and_cancel_preserve_operation_and_run_identity() {
    let name = format!("operations/start-bucket-backfill-{ID}");
    let op = json!({"name":name,"done":false,"metadata":{"target":"buckets/photos/backfill","state":"RUNNING","runId":RUN}});
    let server = TestServer::sequence(vec![
        (op.to_string(), 202, String::new()),
        reply(op),
        reply(backfill()),
        reply(backfill()),
    ])
    .await;
    let sdk = client(&server);
    let operation = sdk
        .start_bucket_backfill_v5("photos", &OnDemandMigrationBackfillRequest::default(), TAG, ID)
        .await
        .expect("accepted");
    let b = body(&server, "POST", "backfill:start");
    assert_eq!(b, json!({"etag":TAG,"requestId":ID,"dryRun":false,"skipExisting":true}));
    assert!(
        !sdk.get_backfill_operation_v5("photos", &operation.name)
            .await
            .expect("poll")
            .done
    );
    let poll = server.recorded();
    assert_eq!(poll.method, "GET");
    assert_eq!(poll.path, format!("/rustfs/admin/v5/{name}"));
    let current = sdk.cancel_on_demand_migration_backfill("photos").await.expect("cancel");
    assert_eq!(current.job.bytes, u64::MAX);
    assert_eq!(body(&server, "POST", "backfill:cancel")["runId"], RUN);
    assert_eq!(server.request_count(), 4);
}

#[tokio::test]
async fn status_revision_is_independent_of_configuration_and_usage_counts_are_decimal() {
    let status = json!({"name":"buckets/photos/migrationStatus","bucketIncarnationId":ID,"etag":TAG,"configured":true,"enabled":true,"moduleEnabled":true,"queueDepth":"5","inflightPulls":"1"});
    let server = TestServer::sequence(vec![reply(status)]).await;
    let result = client(&server).on_demand_migration_status("photos").await.expect("status");
    assert_eq!(result.queue_depth, 5);
    assert_eq!(server.recorded().path, "/rustfs/admin/v5/buckets/photos/migrationStatus");
}

proptest! {
    #[test]
    fn bucket_names_cannot_change_the_resource_path(input in ".{0,80}") {
        if let Ok(path)=resource(&input,"migration"){
            prop_assert_eq!(path.split('/').count(),3);
            prop_assert!(!path.contains(['?','#','\\']));
        }
    }
}
