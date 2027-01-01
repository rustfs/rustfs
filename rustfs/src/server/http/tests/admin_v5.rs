use super::*;
use crate::app::storage_api::bucket::{metadata_sys, quota::BucketQuota};
use crate::app::storage_api::test::set_disk::initialize_quota_ledger_for_test;
use crate::storage_api::server::http::access::test_support::is_err_object_not_found;
use crate::storage_api::startup::heal_control::{heal_topology_fingerprint, start_remote_version_state_fleet_probe};
use crate::storage_api::startup::notification::new_global_notification_sys;
use http::header::{CACHE_CONTROL, CONTENT_TYPE, HOST};
use serde_json::{Value, json};

const AUTHORITY: &str = "localhost:9001";
const READER: &str = "quota-allowed";
const CAPABILITIES: &str = "/rustfs/admin/v5/apiCapabilities";
const ACCOUNT: &str = "/rustfs/admin/v5/account";
const UNITS: &str = "/rustfs/admin/v5/storageUnits";
const QUOTA: &str = "/rustfs/admin/v5/buckets/quota-test/quota";

pub(super) fn signed_json(path: &str, key: &str, body: &[u8]) -> HttpRequest<http_body_util::Full<Bytes>> {
    let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
    let mut request = crate::server::gateway_handlers::test_support::signed_body_request(
        Method::POST,
        path,
        "",
        key,
        secret,
        Bytes::copy_from_slice(body),
    );
    request
        .headers_mut()
        .insert(CONTENT_TYPE, "application/json".parse().unwrap());
    request
}

pub(super) fn v5_revision(value: &Value) -> &str {
    let tag = value.as_str().expect("revision string");
    let digest = tag
        .strip_prefix('"')
        .and_then(|v| v.strip_suffix('"'))
        .expect("quoted revision");
    assert_eq!(digest.len(), 64);
    assert!(digest.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()));
    tag
}

pub(super) fn v5_json((status, headers, body): (StatusCode, HeaderMap, Bytes), expected: StatusCode) -> Value {
    assert_eq!(status, expected, "unexpected Admin v5 response: {body:?}");
    assert_eq!(headers[CONTENT_TYPE], "application/json");
    assert!(
        headers[CACHE_CONTROL]
            .to_str()
            .expect("cache directive")
            .split(',')
            .any(|v| v.trim() == "no-store")
    );
    let json: Value = serde_json::from_slice(&body).expect("Admin v5 JSON");
    if !status.is_success() {
        let error = &json["error"];
        assert_eq!(error["code"], status.as_u16());
        assert!(error["message"].as_str().is_some_and(|s| !s.is_empty()));
        let info = error["details"]
            .as_array()
            .expect("error details")
            .iter()
            .find(|d| d["@type"] == "type.googleapis.com/google.rpc.ErrorInfo")
            .expect("ErrorInfo");
        assert_eq!(info["domain"], "admin.rustfs.com");
        assert!(info["reason"].as_str().is_some_and(|s| !s.is_empty()));
        match status {
            StatusCode::BAD_REQUEST => assert_eq!(error["status"], "INVALID_ARGUMENT"),
            StatusCode::UNAUTHORIZED => assert_eq!(error["status"], "UNAUTHENTICATED"),
            StatusCode::FORBIDDEN => assert_eq!(error["status"], "PERMISSION_DENIED"),
            StatusCode::NOT_FOUND => assert_eq!(error["status"], "NOT_FOUND"),
            _ => assert!(error["status"].is_string()),
        }
    }
    json
}

#[test]
#[serial_test::serial]
fn admin_v5_kms_reads_evaluate_service_and_configuration_permissions_independently() {
    use super::admin_v5_users::{policy, request};

    crate::app::gating_test_env::run_large_stack_test("admin-v5-kms-reads", || async {
        const OVERVIEW: &str = "/rustfs/admin/v5/kms";
        const STATUS: &str = "/rustfs/admin/v5/kms/status";
        const CONFIG: &str = "/rustfs/admin/v5/kms/config";
        const BACKUP: &str = "/rustfs/admin/v5/kms/backupStatus";
        const TLS: &str = "/rustfs/admin/v5/tlsCertificate";
        let (_env, slot, _legacy) = admin_fixture().await;
        let app = slot.installed_app_context().unwrap();
        let iam = app.iam().handle();
        let kms = app.kms().handle();
        for (user, statements) in [
            (READER, json!([{"Effect":"Allow","Action":"kms:ServiceControl"}])),
            ("info-unrelated", json!([{"Effect":"Allow","Action":"kms:Configure"}])),
            ("storage-allowed", json!([{"Effect":"Allow","Action":"kms:Backup"}])),
            ("usage-allowed", json!([{"Effect":"Allow","Action":"admin:TLSCertificateStatus"}])),
            (
                "info-allowed",
                json!([{"Effect":"Allow","Action":["kms:ServiceControl","kms:Configure"]}]),
            ),
            (
                "info-denied",
                json!([
                    {"Effect":"Allow","Action":"kms:*"},
                    {"Effect":"Deny","Action":"kms:Configure"}
                ]),
            ),
            ("quota-writer", json!([{"Effect":"Allow","Action":"admin:*"}])),
        ] {
            iam.set_policy(user, policy(statements)).await.unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |key: &str, path: &str, query: &str| answer(edge.clone(), request(key, path, query));
        let write = |key: &str, method, path: &str, query: &str, body: Value| {
            let mut req = crate::server::gateway_handlers::test_support::signed_body_request(
                method,
                path,
                query,
                key,
                USER_SECRET,
                Bytes::from(serde_json::to_vec(&body).unwrap()),
            );
            req.headers_mut().insert(CONTENT_TYPE, "application/json".parse().unwrap());
            answer(edge.clone(), req)
        };
        let request_id = "requestId=11d78956-51d2-42df-9060-4df0b465733f";
        let create_path = "/rustfs/admin/v5/kmsKeys";
        for user in [READER, "info-denied", "quota-writer"] {
            v5_json(write(user, Method::POST, create_path, request_id, json!({})).await, StatusCode::FORBIDDEN);
            let update = json!({"name":"kms/config","etag":format!("\"{}\"", "a".repeat(64)),"defaultKey":"existing"});
            v5_json(
                write(user, Method::PATCH, CONFIG, "updateMask=defaultKey", update).await,
                StatusCode::FORBIDDEN,
            );
        }
        v5_json(
            write("info-unrelated", Method::POST, create_path, "", json!({})).await,
            StatusCode::BAD_REQUEST,
        );
        v5_json(
            write(
                "info-unrelated",
                Method::PATCH,
                CONFIG,
                "updateMask=defaultKey",
                json!({"provider":"LOCAL"}),
            )
            .await,
            StatusCode::BAD_REQUEST,
        );
        let empty = v5_json(get(READER, OVERVIEW, "").await, StatusCode::OK);
        assert_eq!(empty["state"], "NOT_CONFIGURED");
        assert_eq!(empty["provider"], "unknown");
        v5_json(get(READER, STATUS, "").await, StatusCode::INTERNAL_SERVER_ERROR);
        v5_json(get("info-unrelated", CONFIG, "").await, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            v5_json(get("storage-allowed", BACKUP, "").await, StatusCode::OK),
            json!({"name":"kms/backupStatus","state":"NOT_CONFIGURED"})
        );
        // A signed, authorized request still needs native TLS at the serving listener.
        v5_json(get("usage-allowed", TLS, "").await, StatusCode::FORBIDDEN);
        let material = base64_simd::STANDARD.encode_to_string([0x41u8; 32]);
        kms.configure(rustfs_kms::KmsConfig::static_kms("private-key-id".into(), material.clone()))
            .await
            .unwrap();
        let configured = v5_json(get("info-allowed", OVERVIEW, "").await, StatusCode::OK);
        assert_eq!(configured["state"], "CONFIGURED");
        assert!(configured.get("healthy").is_none());
        kms.start().await.unwrap();
        let detail = "/rustfs/admin/v5/kmsKeys/private-key-id";
        for user in [READER, "info-unrelated", "quota-writer"] {
            for path in [create_path, detail] {
                v5_json(get(user, path, "").await, StatusCode::FORBIDDEN);
            }
        }
        let page = v5_json(get("info-denied", create_path, "pageSize=1").await, StatusCode::OK);
        assert_eq!(page["kmsKeys"].as_array().unwrap().len(), 1);
        assert_eq!(page["kmsKeys"][0]["name"], "kmsKeys/private-key-id");
        assert_eq!(page["kmsKeys"][0]["state"], "ENABLED");
        assert!(page.get("nextPageToken").is_none());
        assert!(!page.to_string().contains(&material));
        let key = v5_json(get("info-denied", detail, "").await, StatusCode::OK);
        assert_eq!(key["name"], page["kmsKeys"][0]["name"]);
        for field in ["createTime", "origin", "keyManager"] {
            assert!(key[field].as_str().is_some_and(|s| !s.is_empty()), "{field}");
        }
        assert!(key.get("impact").is_none());
        let with_impact = v5_json(get("info-denied", detail, "includeImpact=true").await, StatusCode::OK);
        assert!(with_impact["impact"]["completeness"].is_string());
        assert!(with_impact["impact"]["coverage"]["notScanned"].is_array());
        assert!(!with_impact.to_string().contains(&material));
        let mut repeated = request("info-denied", detail, "includeImpact=true");
        *repeated.uri_mut() = format!("{detail}?includeImpact=true&includeImpact=false").parse().unwrap();
        v5_json(answer(edge.clone(), repeated).await, StatusCode::BAD_REQUEST);
        for (path, query) in [
            (detail, "includeImpact=1"),
            (create_path, "pageSize=-1"),
            (create_path, "filter=unknown"),
            (create_path, "pageToken=not-a-cursor"),
        ] {
            v5_json(get("info-denied", path, query).await, StatusCode::BAD_REQUEST);
        }
        for path in [OVERVIEW, STATUS] {
            for key in ["info-unrelated", "quota-writer", "info-no-policy"] {
                v5_json(get(key, path, "").await, StatusCode::FORBIDDEN);
            }
            v5_json(get(READER, path, "debug=1").await, StatusCode::BAD_REQUEST);
            for key in [READER, "info-denied"] {
                let value = v5_json(get(key, path, "").await, StatusCode::OK);
                assert_eq!(value["provider"], "static");
                assert_eq!(value["state"], "RUNNING");
                assert!(!value.to_string().contains(&material));
                assert!(!value.to_string().contains("private-key-id"));
                for field in ["defaultKey", "configEtag", "configuration"] {
                    assert!(value.get(field).is_none());
                }
            }
        }
        let allowed = v5_json(get("info-allowed", OVERVIEW, "").await, StatusCode::OK);
        assert_eq!(allowed["healthy"], true);
        assert_eq!(allowed["defaultKey"], "private-key-id");
        assert_eq!(allowed["configuration"]["backendSummary"]["keyId"], "private-key-id");
        assert!(allowed["configEtag"].is_string());
        assert_eq!(configured["configEtag"], allowed["configEtag"]);
        assert_ne!(configured["etag"], allowed["etag"]);
        assert!(!allowed.to_string().contains(&material));
        for key in [READER, "info-denied", "storage-allowed", "quota-writer"] {
            v5_json(get(key, CONFIG, "").await, StatusCode::FORBIDDEN);
        }
        for key in [READER, "info-unrelated", "info-allowed", "quota-writer"] {
            v5_json(get(key, BACKUP, "").await, StatusCode::FORBIDDEN);
        }
        for (key, path) in [
            ("info-unrelated", CONFIG),
            ("storage-allowed", BACKUP),
            ("usage-allowed", TLS),
        ] {
            v5_json(get(key, path, "debug=1").await, StatusCode::BAD_REQUEST);
        }
        let config = v5_json(get("info-unrelated", CONFIG, "").await, StatusCode::OK);
        assert_eq!(config["provider"], "static");
        assert_eq!(config["credentialsConfigured"], true);
        assert_eq!(config["defaultKey"], "private-key-id");
        assert_eq!(config["etag"], allowed["configEtag"]);
        assert!(!config.to_string().contains(&material));
        assert_eq!(
            v5_json(get("storage-allowed", BACKUP, "").await, StatusCode::OK),
            json!({"name":"kms/backupStatus","state":"UNSUPPORTED"})
        );
        kms.stop().await.unwrap();
        v5_json(get("info-unrelated", CONFIG, "").await, StatusCode::INTERNAL_SERVER_ERROR);
    });
}

#[test]
#[serial_test::serial]
fn kms_reload_v5_gates_peer_dispatch_and_replays_only_the_original_signed_request() {
    use super::admin_v5_users::{policy, request};

    crate::app::gating_test_env::run_large_stack_test("kms-reload-receipt", || async {
        let (_directory, _store, slot) = isolated_admin_peer().await;
        let app = slot.installed_app_context().unwrap();
        let iam = app.iam().handle();
        for user in [READER, "info-allowed"] {
            iam.set_policy(user, policy(json!([{"Effect":"Allow","Action":"kms:ServiceControl"}])))
                .await
                .unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        config.admin_legacy_on_s3 = Some(false);
        let edge = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        assert!(slot.kms_reload_handler().is_some());
        for disabled in ["GetOperation", "GetKms", "ReloadKms"] {
            let restricted = ServerContextSlot::new();
            assert!(restricted.install(app.clone()));
            config.admin_v5_disabled_methods = vec![disabled.to_owned()];
            assemble_s3_stack(&config, None, assembly(restricted.clone())).unwrap();
            assert!(restricted.kms_reload_handler().is_none());
        }
        let read = |key: &str, path: &str| answer(edge.clone(), request(key, path, ""));
        let reload = |key: &str, body: &Value| {
            answer(
                edge.clone(),
                signed_json("/rustfs/admin/v5/kms:reload", key, &serde_json::to_vec(body).unwrap()),
            )
        };
        let observed = v5_json(read(READER, "/rustfs/admin/v5/kms").await, StatusCode::OK);
        let id = uuid::Uuid::new_v4();
        let body = json!({"requestId":id,"etag":observed["etag"]});
        v5_json(reload("info-unrelated", &body).await, StatusCode::FORBIDDEN);
        let saved = v5_json(reload(READER, &body).await, StatusCode::OK);
        assert_eq!(saved["metadata"]["state"], "FAILED");
        assert_eq!(saved["error"]["code"], 9);
        assert!(saved.get("response").is_none());
        let path = format!("/rustfs/admin/v5/{}", saved["name"].as_str().unwrap());
        assert_eq!(v5_json(read(READER, &path).await, StatusCode::OK), saved);
        v5_json(read("info-allowed", &path).await, StatusCode::NOT_FOUND);
        v5_json(read("info-unrelated", &path).await, StatusCode::FORBIDDEN);

        // A publication on another member has a different service revision.
        let other = ServerContextSlot::new();
        let peer = Arc::new(AppContext::with_default_interfaces(
            app.object_store(),
            iam,
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));
        assert!(peer.publish_action_credentials(app.action_credentials_ref().get_shared().unwrap().as_ref().clone()));
        assert!(other.install(peer));
        config.admin_v5_disabled_methods.clear();
        let other = assemble_s3_stack(&config, None, assembly(other)).unwrap();
        let retry = |body: &Value| {
            answer(
                other.clone(),
                signed_json("/rustfs/admin/v5/kms:reload", READER, &serde_json::to_vec(body).unwrap()),
            )
        };
        assert_eq!(v5_json(retry(&body).await, StatusCode::OK), saved);
        let changed = v5_json(answer(other.clone(), request(READER, "/rustfs/admin/v5/kms", "")).await, StatusCode::OK);
        assert_ne!(observed["etag"], changed["etag"]);
        let conflict = v5_json(retry(&json!({"requestId":id,"etag":changed["etag"]})).await, StatusCode::CONFLICT);
        assert_eq!(conflict["error"]["details"][0]["reason"], "REQUEST_ID_REUSED");
        v5_json(
            retry(&json!({"requestId":uuid::Uuid::new_v4(),"etag":observed["etag"]})).await,
            StatusCode::CONFLICT,
        );
    });
}

#[test]
#[serial_test::serial]
fn kms_signed_list_endpoints_filter_each_key_after_the_action_check() {
    use super::admin_v5_users::{policy, request};

    crate::app::gating_test_env::run_large_stack_test("kms-list-keys", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let app = slot.installed_app_context().unwrap();
        let iam = app.iam().handle();
        let kms = app.kms().handle();
        let key = "scope-b";
        let key_arn = "arn:aws:kms:::key/scope-b";
        for (actor, statements) in [
            (READER, json!([{"Effect":"Allow","Action":"kms:ListKeys","Resource":key_arn}])),
            (
                "info-unrelated",
                json!([{"Effect":"Allow","Action":"kms:ListKeys","Resource":"arn:aws:kms:::key/scope-a"}]),
            ),
            (
                "info-allowed",
                json!([
                    {"Effect":"Allow","Action":"kms:ListKeys","Resource":"*"},
                    {"Effect":"Deny","Action":"kms:ListKeys","Resource":key_arn}
                ]),
            ),
            ("info-denied", json!([{"Effect":"Allow","Action":"kms:ListKeys","NotResource":key_arn}])),
            ("quota-writer", json!([{"Effect":"Allow","Action":"admin:*"}])),
        ] {
            iam.set_policy(actor, policy(statements)).await.unwrap();
        }
        kms.configure(rustfs_kms::KmsConfig::static_kms(
            key.into(),
            base64_simd::STANDARD.encode_to_string([0x42u8; 32]),
        ))
        .await
        .unwrap();
        kms.start().await.unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        for path in ["/rustfs/admin/v3/kms/keys", "/rustfs/admin/v3/kms/list-keys"] {
            for actor in [READER, "info-unrelated", "info-allowed", "info-denied", "quota-writer"] {
                let (code, _, body) = answer(edge.clone(), request(actor, path, "limit=1")).await;
                if actor == "quota-writer" {
                    assert_eq!(code, StatusCode::FORBIDDEN, "{path}");
                    continue;
                }
                assert_eq!(code, StatusCode::OK, "{actor} on {path}");
                let page: Value = serde_json::from_slice(&body).unwrap();
                if actor == READER {
                    assert_eq!(page["keys"][0]["key_id"], key);
                } else {
                    assert_eq!(page["keys"], json!([]));
                    assert!(!page.to_string().contains(key));
                }
                assert_eq!(page["truncated"], false);
                assert!(page["next_marker"].is_null());
            }
        }
        let create_path = "/rustfs/admin/v5/kmsKeys";
        let detail = "/rustfs/admin/v5/kmsKeys/scope-b";
        let get = |who: &str, path: &str, query: &str| answer(edge.clone(), request(who, path, query));
        iam.set_policy(
            "info-allowed",
            policy(json!([{"Effect":"Allow","Action":"kms:DescribeKey","Resource":key_arn}])),
        )
        .await
        .unwrap();
        let key = v5_json(get("info-allowed", detail, "").await, StatusCode::OK);
        const DELETE_REVISION: &str = "deleteRevisionFor=scope-b";
        v5_json(get(READER, create_path, DELETE_REVISION).await, StatusCode::FORBIDDEN);
        for (actor, statements) in [
            (
                "storage-allowed",
                json!([
                    {"Effect":"Allow","Action":"kms:ListKeys","Resource":"*"},
                    {"Effect":"Allow","Action":"kms:DeleteKey","Resource":"arn:aws:kms:::key/scope-b"},
                    {"Effect":"Deny","Action":"kms:DescribeKey","Resource":"*"}
                ]),
            ),
            ("quota-writer", json!([{"Effect":"Allow","Action":"kms:ListKeys","Resource":"*"}])),
            (
                "usage-allowed",
                json!([
                    {"Effect":"Allow","Action":["kms:ListKeys","kms:DeleteKey"],"Resource":"*"},
                    {"Effect":"Deny","Action":"kms:ListKeys","Resource":"arn:aws:kms:::key/scope-b"}
                ]),
            ),
        ] {
            iam.set_policy(actor, policy(statements)).await.unwrap();
            v5_json(get(actor, detail, "").await, StatusCode::FORBIDDEN);
        }
        for actor in ["quota-writer", "usage-allowed"] {
            v5_json(get(actor, create_path, DELETE_REVISION).await, StatusCode::FORBIDDEN);
        }
        let revision = v5_json(get("storage-allowed", create_path, DELETE_REVISION).await, StatusCode::OK);
        assert_eq!(
            revision,
            json!({"kmsKeys":[{
                "name":key["name"], "state":key["state"], "keyUsage":key["keyUsage"], "etag":key["etag"]
            }]})
        );
        v5_json(
            get("storage-allowed", create_path, "deleteRevisionFor=other").await,
            StatusCode::FORBIDDEN,
        );

        kms.stop().await.unwrap();
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_heal_and_resync_reads_keep_independent_actions() {
    use super::admin_v5_users::{policy, request};

    crate::app::gating_test_env::run_large_stack_test("admin-v5-heal-and-resync", || async {
        const BACKGROUND: &str = "/rustfs/admin/v5/backgroundHeal";
        const RESYNC: &str = "/rustfs/admin/v5/siteResyncs/not-present";
        const TOPOLOGY: &str = "/rustfs/admin/v5/siteReplication";
        const STATUS: &str = "/rustfs/admin/v5/siteReplication/status";
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        for (key, action) in [(READER, "admin:Heal"), ("info-unrelated", "admin:SiteReplicationResync")] {
            iam.set_policy(key, policy(json!([{"Effect":"Allow","Action":action}])))
                .await
                .unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = false;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |key: &str, path: &str, query: &str| answer(edge.clone(), request(key, path, query));
        const METRICS: &str = "/rustfs/admin/v5/metricSamples";
        v5_json(get(READER, METRICS, "view=DETAIL").await, StatusCode::FORBIDDEN);
        let live = v5_json(get(ROOT, METRICS, "view=DETAIL").await, StatusCode::OK);
        assert!(live["http"]["requests"].is_array());
        assert!(live.get("hosts").is_none());
        let background = v5_json(get(READER, BACKGROUND, "").await, StatusCode::OK);
        assert_eq!(background["name"], "backgroundHeal");
        assert!(background["coverage"]["expected"].is_string());
        v5_json(get(READER, BACKGROUND, "pageSize=1").await, StatusCode::BAD_REQUEST);
        for name in ["healSummary", "replacementRecovery"] {
            let path = format!("/rustfs/admin/v5/{name}");
            v5_json(get("info-allowed", &path, "").await, StatusCode::FORBIDDEN);
            v5_json(get("info-unrelated", &path, "").await, StatusCode::FORBIDDEN);
            v5_json(get(READER, &path, "resume=true").await, StatusCode::BAD_REQUEST);
        }
        let recovery = v5_json(get(READER, "/rustfs/admin/v5/replacementRecovery", "set=0").await, StatusCode::OK);
        assert_eq!(recovery["name"], "replacementRecovery");
        assert!(recovery["progress"]["state"].is_string());
        for path in [TOPOLOGY, STATUS] {
            v5_json(get("info-unrelated", path, "").await, StatusCode::FORBIDDEN);
            v5_json(get(READER, path, "").await, StatusCode::FORBIDDEN);
        }
        let info = v5_json(get(ROOT, TOPOLOGY, "").await, StatusCode::OK);
        assert_eq!(info["enabled"], false);
        assert!(info.get("healthStatus").is_none());
        let health = v5_json(get(ROOT, TOPOLOGY, "view=HEALTH").await, StatusCode::OK);
        assert_eq!(health["etag"], info["etag"]);
        assert_eq!(health["healthStatus"]["state"], "NOT_CONFIGURED");
        assert!(health.get("health").is_none());
        assert_eq!(v5_json(get(ROOT, STATUS, "").await, StatusCode::OK)["state"], "DISABLED");
        v5_json(get(ROOT, TOPOLOGY, "view=OTHER").await, StatusCode::BAD_REQUEST);
        v5_json(get(ROOT, STATUS, "pageSize=-1").await, StatusCode::BAD_REQUEST);
        v5_json(get("info-unrelated", RESYNC, "").await, StatusCode::NOT_FOUND);
        v5_json(get("info-unrelated", RESYNC, "pageSize=-1").await, StatusCode::BAD_REQUEST);
        let mut repeated = request("info-unrelated", RESYNC, "pageSize=1");
        *repeated.uri_mut() = format!("{RESYNC}?pageSize=1&pageSize=2").parse().unwrap();
        v5_json(answer(edge.clone(), repeated).await, StatusCode::BAD_REQUEST);
        for (actor, path) in [
            ("info-allowed", RESYNC),
            ("info-allowed", BACKGROUND),
            (READER, RESYNC),
            ("info-unrelated", BACKGROUND),
        ] {
            v5_json(get(actor, path, "").await, StatusCode::FORBIDDEN);
        }
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_diagnostics_keep_profiling_separate_from_server_info() {
    use super::admin_v5_users::{policy, request};

    crate::app::gating_test_env::run_large_stack_test("admin-v5-diagnostics", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        iam.set_policy(READER, policy(json!([{"Effect":"Allow","Action":"admin:Profiling"}])))
            .await
            .unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = false;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |key: &str, path: &str, query: &str| answer(edge.clone(), request(key, path, query));
        for (name, allowed, denied) in [
            ("profilingStatus", READER, "info-allowed"),
            ("tlsDiagnostics", READER, "info-allowed"),
            ("objectDataCache", "info-allowed", READER),
        ] {
            let path = format!("/rustfs/admin/v5/{name}");
            let response = v5_json(get(allowed, &path, "").await, StatusCode::OK);
            assert_eq!(response["name"], name);
            v5_json(get(denied, &path, "").await, StatusCode::FORBIDDEN);
            v5_json(get(allowed, &path, "start=true").await, StatusCode::BAD_REQUEST);
        }
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_scanner_reads_separate_observation_from_recovery() {
    use super::admin_v5_users::{policy, request};

    crate::app::gating_test_env::run_large_stack_test("admin-v5-scanner", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        for (key, action) in [(READER, "admin:ServerInfo"), ("info-unrelated", "admin:ConfigUpdate")] {
            iam.set_policy(key, policy(json!([{"Effect":"Allow","Action":action}])))
                .await
                .unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = false;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |key: &str, path: &str, query: &str| answer(edge.clone(), request(key, path, query));
        for name in ["scanner", "expiryStatus"] {
            let path = format!("/rustfs/admin/v5/{name}");
            let response = v5_json(get(READER, &path, "").await, StatusCode::OK);
            assert_eq!(response["name"], name);
            v5_json(get(READER, &path, "reset=true").await, StatusCode::BAD_REQUEST);
            v5_json(get("info-unrelated", &path, "").await, StatusCode::FORBIDDEN);
        }
        let path = format!("/rustfs/admin/v5/usageRecoveryIntents/{}", "a".repeat(64));
        v5_json(get(READER, &path, "").await, StatusCode::FORBIDDEN);
        v5_json(get("info-unrelated", &path, "").await, StatusCode::NOT_FOUND);
        v5_json(get("info-unrelated", &path, "resume=true").await, StatusCode::BAD_REQUEST);
        v5_json(
            get("info-unrelated", "/rustfs/admin/v5/usageRecoveryIntents/invalid", "").await,
            StatusCode::BAD_REQUEST,
        );
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_method_rollback_updates_discovery_and_existing_signed_clients() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-rollout", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let original = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        for invalid in ["GetBucketQuotaa", "GetApiCapabilities", ""] {
            config.admin_v5_disabled_methods = vec![invalid.to_owned()];
            assert!(assemble_s3_stack(&config, None, assembly(slot.clone())).is_err());
        }
        config.admin_v5_disabled_methods = vec!["GetBucketQuota".into(), "GetAccount".into(), "GetAccount".into()];
        let restricted = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let request = |path| signed(path, "", AUTHORITY, READER, USER_SECRET, Signed::Header);
        let caps = v5_json(answer(restricted.clone(), request(CAPABILITIES)).await, StatusCode::OK);
        for disabled in ["GetAccount", "GetBucketQuota"] {
            assert!(!caps["methods"].as_array().unwrap().iter().any(|m| m == disabled));
            assert!(
                !caps["supportedViews"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|v| v["method"] == disabled)
            );
        }
        v5_json(answer(restricted.clone(), request(ACCOUNT)).await, StatusCode::NOT_FOUND);
        let disabled_quota = answer(restricted.clone(), request(QUOTA)).await;
        assert_eq!(disabled_quota.1[http::header::ALLOW], "PATCH");
        v5_json(disabled_quota, StatusCode::METHOD_NOT_ALLOWED);
        assert!(caps["methods"].as_array().unwrap().iter().any(|m| m == "UpdateBucketQuota"));
        v5_json(answer(restricted, request(UNITS)).await, StatusCode::OK);
        v5_json(answer(original, request(ACCOUNT)).await, StatusCode::OK);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_login_challenge_is_signed_and_has_no_account_selector() {
    use crate::server::gateway_handlers::test_support::signed_body_request;

    crate::app::gating_test_env::run_large_stack_test("admin-v5-mfa-challenge", || async {
        const PATH: &str = "/rustfs/admin/v5/account:beginMfaChallenge";
        let (_env, slot, _legacy) = admin_fixture().await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let original = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        let challenge = |query, bytes| signed_body_request(Method::POST, PATH, query, READER, USER_SECRET, bytes);
        let legacy = |path| signed(path, "", AUTHORITY, READER, USER_SECRET, Signed::Header);
        let old = answer(original.clone(), legacy("/rustfs/admin/v3/mfa/challenge")).await;
        assert_eq!(old.0, StatusCode::OK);
        let value = v5_json(answer(original.clone(), challenge("", Bytes::new())).await, StatusCode::OK);
        assert_eq!(value, json!({"required": false}));
        assert_eq!(value, serde_json::from_slice::<Value>(&old.2).unwrap());
        for request in [
            challenge("user=some-other-account", Bytes::new()),
            challenge("", Bytes::from_static(b"{}")),
        ] {
            v5_json(answer(original.clone(), request).await, StatusCode::BAD_REQUEST);
        }

        config.admin_v5_disabled_methods = vec!["BeginMfaChallenge".into()];
        let restricted = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let caps = v5_json(answer(restricted.clone(), legacy(CAPABILITIES)).await, StatusCode::OK);
        assert!(
            !caps["methods"]
                .as_array()
                .unwrap()
                .iter()
                .any(|method| method == "BeginMfaChallenge")
        );
        v5_json(answer(restricted.clone(), challenge("", Bytes::new())).await, StatusCode::NOT_FOUND);
        assert_eq!(answer(restricted, legacy("/rustfs/admin/v3/mfa/challenge")).await.0, StatusCode::OK);
    });
}

#[test]
#[serial_test::serial]
fn legacy_mfa_mutations_reach_their_handlers_and_enforce_explicit_deny() {
    use crate::server::gateway_handlers::test_support::signed_body_request;
    use rustfs_iam::mfa::TotpSecret;
    use rustfs_madmin::account::{MfaEnrollResponse, RecoveryCodesResponse};
    use time::OffsetDateTime;

    crate::app::gating_test_env::run_large_stack_test("admin-v3-mfa-mutations", || async {
        temp_env::async_with_vars([("RUSTFS_IAM_MASTER_KEY", Some("fixture-only-mfa-master-key"))], async {
            const ENROLL: &str = "/rustfs/admin/v3/account/mfa/enroll";
            const ACTIVATE: &str = "/rustfs/admin/v3/account/mfa/activate";
            const REGENERATE: &str = "/rustfs/admin/v3/account/mfa/recovery-codes";
            const DISABLE: &str = "/rustfs/admin/v3/account/mfa/disable";
            const CHALLENGE: &str = "/rustfs/admin/v5/account:beginMfaChallenge";

            let (_env, slot, _legacy) = admin_fixture().await;
            let iam = slot.installed_app_context().unwrap().iam().handle();
            let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
            config.console_enable = true;
            let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
            let post =
                |path, payload: Value| answer(edge.clone(), signed_json(path, READER, &serde_json::to_vec(&payload).unwrap()));
            let challenge = || {
                answer(
                    edge.clone(),
                    signed_body_request(Method::POST, CHALLENGE, "", READER, USER_SECRET, Bytes::new()),
                )
            };

            let empty = signed_body_request(Method::POST, ENROLL, "", READER, USER_SECRET, Bytes::new());
            let (status, _, body) = answer(edge.clone(), empty).await;
            assert_eq!(status, StatusCode::OK, "empty enrollment: {:?}", refusal(&body));

            let (status, _, body) = post(ENROLL, json!({})).await;
            assert_eq!(status, StatusCode::OK, "ENROLL: {:?}", refusal(&body));
            let enrollment: MfaEnrollResponse = serde_json::from_slice(&body).unwrap();
            let factor = TotpSecret::from_base32(&enrollment.secret_base32).unwrap();
            let code = factor.code_at(OffsetDateTime::now_utc().unix_timestamp() as u64);
            let (status, _, body) = post(ACTIVATE, json!({"code": code})).await;
            assert_eq!(status, StatusCode::OK, "ACTIVATE: {:?}", refusal(&body));
            let active: RecoveryCodesResponse = serde_json::from_slice(&body).unwrap();
            assert_eq!(v5_json(challenge().await, StatusCode::OK)["required"], true);

            let (status, _, body) = post(REGENERATE, json!({"code": active.recovery_codes[0]})).await;
            assert_eq!(status, StatusCode::OK, "REGENERATE: {:?}", refusal(&body));
            let replacement: RecoveryCodesResponse = serde_json::from_slice(&body).unwrap();
            let proof = json!({"code": replacement.recovery_codes[0], "current_secret_key": USER_SECRET});
            assert!(post(DISABLE, proof).await.0.is_success());
            assert_eq!(v5_json(challenge().await, StatusCode::OK), json!({"required": false}));

            let deny = json!({"Effect":"Deny", "Action":"admin:ManageOwnMFA"});
            iam.set_policy(READER, super::admin_v5_users::policy(json!([deny])))
                .await
                .unwrap();
            for path in [ENROLL, ACTIVATE, REGENERATE, DISABLE] {
                assert_eq!(post(path, json!({})).await.0, StatusCode::FORBIDDEN);
            }
        })
        .await;
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_federated_service_account_uses_its_virtual_parent() {
    use rustfs_iam::federation::OIDC_VIRTUAL_PARENT_CLAIM;
    use rustfs_iam::sys::{NewServiceAccountOpts, POLICYNAME};

    crate::app::gating_test_env::run_large_stack_test("admin-v5-oidc", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let parent = "oidc-virtual-parent";
        let caller = rustfs_credentials::Credentials {
            access_key: "temporary-oidc-session".into(),
            parent_user: parent.into(),
            session_token: "fixture-session".into(),
            claims: Some(std::collections::HashMap::from([
                ("iss".into(), Value::from("rustfs-oidc")),
                ("oidc_provider".into(), Value::from("default")),
                ("sub".into(), Value::from("subject")),
                ("parent".into(), Value::from(parent)),
                (OIDC_VIRTUAL_PARENT_CLAIM.into(), Value::from(parent)),
                (POLICYNAME.into(), Value::from(READER)),
            ])),
            ..Default::default()
        };
        let (key, _, _) = iam
            .new_service_account_from_caller(
                parent,
                None,
                NewServiceAccountOpts {
                    access_key: "quota-oidc-service".into(),
                    secret_key: USER_SECRET.into(),
                    ..Default::default()
                },
                &caller,
            )
            .await
            .expect("issue an OIDC-derived service account");
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let request = signed(ACCOUNT, "", AUTHORITY, &key.access_key, &key.secret_key, Signed::Header);
        let account = v5_json(answer(edge, request).await, StatusCode::OK);
        assert_eq!(account["identityType"], "SERVICE_ACCOUNT");
        assert_eq!(account["accessKey"], parent);
        assert_eq!(account["sessionAccessKey"], key.access_key);
        assert_eq!(account["status"], "ENABLED");
        assert_eq!(account["memberOf"], serde_json::json!([]));
        assert_eq!(account["isAdmin"], false);
        assert_eq!(account["mutable"]["password"], false);
        assert_eq!(
            account["mfa"],
            serde_json::json!({"enabled": false, "remainingCodes": 0, "enrollmentAvailable": false})
        );
        assert!(!account.to_string().contains(USER_SECRET));
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_streams_client_and_peer_speed_tests_above_the_control_plane_limit() {
    use crate::server::gateway_handlers::test_support::{CountedBody, signed_body_request};
    use std::sync::atomic::Ordering;

    crate::app::gating_test_env::run_large_stack_test("admin-v5-speed-tests", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let config = config::Config::new("127.0.0.1:9001", Vec::new());
        let edge = assemble_s3_stack(&config, None, assembly(slot)).expect("build the admin listener");
        let payload = Bytes::from(vec![b'a'; 1024 * 1024 + 1]);
        for (path, expected) in [
            ("/rustfs/admin/media/v5/speedTest", StatusCode::OK),
            ("/rustfs/admin/peer/v5/siteReplication/speedTest", StatusCode::NO_CONTENT),
        ] {
            let post = |user, secret| signed_body_request(Method::POST, path, "", user, secret, payload.clone());
            // The streaming window bounds each frame, not the total request length.
            let (oversized, _, _) = answer(edge.clone(), post(ROOT, ROOT_SECRET)).await;
            assert_eq!(oversized, StatusCode::PAYLOAD_TOO_LARGE, "{path}");
            let (frames, read) = CountedBody::new(payload.len());
            let (status, _, body) = answer(edge.clone(), post(ROOT, ROOT_SECRET).map(|_| frames)).await;
            assert_eq!(status, expected, "{path}");
            assert_eq!(read.load(Ordering::SeqCst), payload.len(), "{path}");
            if expected == StatusCode::OK {
                let measured: Value = serde_json::from_slice(&body).expect("speed test result");
                assert_eq!(measured["rx_bytes"], payload.len());
            } else {
                assert!(body.is_empty());
            }
            let (frames, read) = CountedBody::new(payload.len());
            let (refused, _, _) = answer(edge.clone(), post("info-no-policy", USER_SECRET).map(|_| frames)).await;
            assert_eq!(refused, StatusCode::FORBIDDEN, "{path}");
            assert_eq!(read.load(Ordering::SeqCst), 0, "{path}");
        }
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_upload_preserves_early_refusals() {
    use crate::server::gateway_handlers::test_support::signed_body_request;
    use sha2::{Digest, Sha256};

    crate::app::gating_test_env::run_large_stack_test("admin-v5-upload-refusals", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        iam.set_policy(
            READER,
            super::admin_v5_users::policy(json!([{"Effect":"Allow","Action":"admin:ImportIAM"}])),
        )
        .await
        .unwrap();
        let config = config::Config::new("127.0.0.1:9001", Vec::new());
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let payload = Bytes::from_static(b"iam upload fixture");
        let binding = json!({
            "purpose": "IAM_IMPORT",
            "target": "iamImports",
            "sizeBytes": payload.len().to_string(),
            "sha256": faster_hex::hex_string(&Sha256::digest(&payload)),
        });
        let create = signed_json("/rustfs/admin/v5/uploads", ROOT, &serde_json::to_vec(&binding).unwrap());
        let reserved = v5_json(answer(edge.clone(), create).await, StatusCode::OK);
        let upload = reserved["name"].as_str().unwrap();
        let media = format!("/rustfs/admin/media/v5/{upload}");
        let write = |key, secret| {
            let mut request = signed_body_request(Method::PUT, &media, "", key, secret, payload.clone());
            request
                .headers_mut()
                .insert(CONTENT_TYPE, http::HeaderValue::from_static("application/octet-stream"));
            answer(edge.clone(), request)
        };
        v5_json(write(READER, USER_SECRET).await, StatusCode::NOT_FOUND);
        v5_json(write("info-no-policy", USER_SECRET).await, StatusCode::FORBIDDEN);
        let lookup = format!("/rustfs/admin/v5/{upload}");
        let read = super::admin_v5_users::request(ROOT, &lookup, "");
        assert_eq!(v5_json(answer(edge.clone(), read).await, StatusCode::OK), reserved);

        assert_eq!(v5_json(write(ROOT, ROOT_SECRET).await, StatusCode::OK)["state"], "READY");
        let repeated = v5_json(write(ROOT, ROOT_SECRET).await, StatusCode::CONFLICT);
        assert_eq!(repeated["error"]["status"], "ABORTED");
        assert_eq!(repeated["error"]["details"][0]["reason"], "UPLOAD_STATE_CHANGED");
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_orphan_recovery_reports_a_live_bucket_as_an_existence_conflict() {
    crate::app::gating_test_env::run_large_stack_test("v5-orphan-conflict", || async {
        const BUCKET: &str = "live-recovery";
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        let incarnation = env.ecstore.bucket_incarnation_id_from_disk(BUCKET).await.unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let body = serde_json::to_vec(&json!({"expectedIncarnationId":incarnation})).unwrap();
        let request = signed_json("/rustfs/admin/v5/buckets/live-recovery:recover", ROOT, &body);
        let error = v5_json(answer(edge, request).await, StatusCode::CONFLICT);
        assert_eq!(error["error"]["status"], "ALREADY_EXISTS");
        assert_eq!(error["error"]["details"][0]["reason"], "BUCKET_ALREADY_EXISTS");
        assert_eq!(env.ecstore.bucket_incarnation_id_from_disk(BUCKET).await.unwrap(), incarnation);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_transfer_rejects_an_existing_destination_and_a_stale_source_as_distinct_conflicts() {
    crate::app::gating_test_env::run_large_stack_test("v5-transfer-conflicts", || async {
        use crate::server::gateway_handlers::test_support::signed_body_request;
        const BUCKET: &str = "transfer-conflicts";
        let (env, slot, _legacy) = admin_fixture().await;
        new_global_notification_sys(env.endpoint_pools.clone()).await.unwrap();
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        env.put_object_bytes(BUCKET, "source", b"source".to_vec()).await;
        env.put_object_bytes(BUCKET, "existing", b"keep".to_vec()).await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        for (destination, code, status, reason) in [
            ("existing", StatusCode::CONFLICT, "ALREADY_EXISTS", "OBJECT_ALREADY_EXISTS"),
            ("absent", StatusCode::PRECONDITION_FAILED, "FAILED_PRECONDITION", "PRECONDITION_FAILED"),
        ] {
            let mut plan = json!({"mode":"MOVE", "source":{"bucket":BUCKET,"object":"source"},
                "destination":{"bucket":BUCKET,"object":destination}});
            if destination == "absent" {
                plan["expectedSourceContentEtag"] = json!("stale");
            }
            let mut request = signed_body_request(
                Method::POST,
                "/rustfs/admin/v5/objectTransfers",
                &format!("requestId={}", uuid::Uuid::new_v4()),
                ROOT,
                ROOT_SECRET,
                Bytes::from(serde_json::to_vec(&plan).unwrap()),
            );
            request
                .headers_mut()
                .insert(CONTENT_TYPE, "application/json".parse().unwrap());
            let error = v5_json(answer(edge.clone(), request).await, code);
            assert_eq!(error["error"]["code"], code.as_u16());
            assert_eq!(error["error"]["status"], status);
            assert_eq!(error["error"]["details"][0]["reason"], reason);
        }
        for (key, size) in [("source", 6), ("existing", 4)] {
            let info = env
                .ecstore
                .get_object_info_for_delete(BUCKET, key, &Default::default())
                .await
                .unwrap();
            assert_eq!(info.size, size);
        }
        let absent = env
            .ecstore
            .get_object_info_for_delete(BUCKET, "absent", &Default::default())
            .await
            .unwrap_err();
        assert!(is_err_object_not_found(&absent));
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_deletion_receipt_is_private_paged_and_never_replays_against_a_replacement() {
    crate::app::gating_test_env::run_large_stack_test("v5-object-deletion", || async {
        const BUCKET: &str = "deletion-check";
        const PATH: &str = "/rustfs/admin/v5/buckets/deletion-check/objectDeletions";
        let (env, slot, _legacy) = admin_fixture().await;
        new_global_notification_sys(env.endpoint_pools.clone()).await.unwrap();
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        for key in ["one", "one/child", "one-more"] {
            env.put_object_bytes(BUCKET, key, b"initial".to_vec()).await;
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let request_id = uuid::Uuid::new_v4();
        let submit = |key: &str, input: &Value| {
            let mut request = crate::server::gateway_handlers::test_support::signed_body_request(
                Method::POST,
                PATH,
                &format!("requestId={request_id}"),
                key,
                if key == ROOT { ROOT_SECRET } else { USER_SECRET },
                Bytes::from(serde_json::to_vec(input).unwrap()),
            );
            request
                .headers_mut()
                .insert(CONTENT_TYPE, "application/json".parse().unwrap());
            answer(edge.clone(), request)
        };
        let get =
            |path: &str, query: &str| answer(edge.clone(), signed(path, query, AUTHORITY, ROOT, ROOT_SECRET, Signed::Header));
        let input =
            json!({"scope":"SELECTION","objects":[{"object":"one"},{"object":"missing"}],"confirm":true,"allVersions":false});
        v5_json(submit(READER, &input).await, StatusCode::FORBIDDEN);
        let accepted = v5_json(submit(ROOT, &input).await, StatusCode::ACCEPTED);
        assert_eq!(accepted["done"], false);
        let name = format!("operations/object-deletion-{request_id}");
        assert_eq!(accepted["name"], name);
        let path = format!("/rustfs/admin/v5/{name}");
        let operation = tokio::time::timeout(std::time::Duration::from_secs(20), async {
            loop {
                let row = v5_json(get(&path, "").await, StatusCode::OK);
                if row["done"] == true {
                    break row;
                }
                tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            }
        })
        .await
        .expect("deletion must reach terminal state");
        assert_eq!(operation["metadata"]["state"], "PARTIAL", "{operation}");
        assert_eq!(operation["response"]["deletedCount"], "1");
        assert_eq!(operation["response"]["skippedCount"], "1");
        assert_eq!(operation["response"]["failedCount"], "0");
        v5_json(
            answer(edge.clone(), signed(&path, "", AUTHORITY, READER, USER_SECRET, Signed::Header)).await,
            StatusCode::NOT_FOUND,
        );
        let results = format!("{path}/results");
        let first = v5_json(get(&results, "pageSize=1").await, StatusCode::OK);
        assert_eq!(first["results"][0]["state"], "SUCCEEDED");
        assert_eq!(first["results"][0]["inputIndex"], 0);
        let token = first["nextPageToken"].as_str().unwrap();
        let second = v5_json(get(&results, &format!("pageSize=1&pageToken={token}")).await, StatusCode::OK);
        assert_eq!(second["results"][0]["state"], "SKIPPED");
        assert_eq!(second["results"][0]["inputIndex"], 1);
        assert!(second.get("nextPageToken").is_none());
        assert!(!second.to_string().contains("missing"));
        let listed = v5_json(get("/rustfs/admin/v5/operations", "target=buckets/deletion-check").await, StatusCode::OK);
        assert_eq!(listed["operations"], json!([operation]));
        for key in ["one/child", "one-more"] {
            let info = env
                .ecstore
                .get_object_info_for_delete(BUCKET, key, &Default::default())
                .await
                .unwrap();
            assert_eq!(info.size, 7);
        }
        let removed = env
            .ecstore
            .get_object_info_for_delete(BUCKET, "one", &Default::default())
            .await
            .unwrap_err();
        assert!(is_err_object_not_found(&removed));
        env.put_object_bytes(BUCKET, "one", b"new".to_vec()).await;
        assert_eq!(v5_json(submit(ROOT, &input).await, StatusCode::OK), operation);
        let conflict = json!({"scope":"EXACT","object":"one","confirm":true,"allVersions":false});
        v5_json(submit(ROOT, &conflict).await, StatusCode::CONFLICT);
        let current = env
            .ecstore
            .get_object_info_for_delete(BUCKET, "one", &Default::default())
            .await
            .unwrap();
        assert_eq!(current.size, 3);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_zip_grants_do_not_follow_an_identically_recreated_user() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-zip-owner", || async {
        const USER: &str = "info-no-policy";
        const ZIP: &str = "/rustfs/admin/v5/objectZipDownloads";
        const LEGACY: &str = "/rustfs/admin/v3/object-zip-downloads";
        let (env, slot, _legacy) = admin_fixture().await;
        new_global_notification_sys(env.endpoint_pools.clone()).await.unwrap();
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket("zip-owner", false).await;
        env.put_object_bytes("zip-owner", "photo.txt", b"photo".to_vec()).await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let policy = json!({"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::zip-owner/*"}
        ]});
        iam.set_policy(USER, Policy::parse_config(&serde_json::to_vec(&policy).unwrap()).unwrap())
            .await
            .unwrap();
        iam.policy_db_set(USER, UserType::Reg, false, USER).await.unwrap();
        let config = config::Config::new("127.0.0.1:9001", Vec::new());
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let issue = |legacy| {
            let (path, selection) = if legacy {
                (LEGACY, json!({"bucket":"zip-owner","objects":["photo.txt"]}))
            } else {
                (ZIP, json!({"bucket":"zip-owner","objects":[{"object":"photo.txt"}]}))
            };
            answer(edge.clone(), signed_json(path, USER, &serde_json::to_vec(&selection).unwrap()))
        };
        let download = |ticket: &Value| {
            let url = ticket["artifact"]
                .as_str()
                .or_else(|| ticket["download_url"].as_str())
                .unwrap();
            let request = HttpRequest::get(url)
                .header(HOST, AUTHORITY)
                .body(http_body_util::Full::new(Bytes::new()))
                .unwrap();
            answer(edge.clone(), request)
        };
        let mut pending = Vec::new();
        for legacy in [false, true] {
            let (status, _, bytes) = issue(legacy).await;
            assert_eq!(status, StatusCode::OK);
            let ticket: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(download(&ticket).await.0, StatusCode::OK);
            pending.push(ticket);
        }
        iam.delete_user(USER, false).await.unwrap();
        iam.create_user(
            USER,
            &AddOrUpdateUserReq {
                secret_key: USER_SECRET.to_owned(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .unwrap();
        iam.policy_db_set(USER, UserType::Reg, false, USER).await.unwrap();
        for ticket in pending {
            let (status, _, bytes) = download(&ticket).await;
            assert_eq!(status, StatusCode::FORBIDDEN);
            assert!(!bytes.starts_with(b"PK"));
        }
        let fresh = v5_json(issue(false).await, StatusCode::OK);
        assert_eq!(download(&fresh).await.0, StatusCode::OK);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_empty_bucket_deletion_and_zip_use_the_listed_resources() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-bucket-actions", || async {
        const LIST: &str = "/rustfs/admin/v5/bucketSummaries";
        const ZIP: &str = "/rustfs/admin/v5/objectZipDownloads";
        let (env, slot, _legacy) = admin_fixture().await;
        new_global_notification_sys(env.endpoint_pools.clone()).await.unwrap();
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        for bucket in ["actions-empty", "actions-full"] {
            env.make_bucket(bucket, false).await;
        }
        env.put_object_bytes("actions-full", "dir/photo.txt", b"photo".to_vec()).await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let list = || answer(edge.clone(), signed(LIST, "view=FULL", AUTHORITY, ROOT, ROOT_SECRET, Signed::Header));
        let rows = v5_json(list().await, StatusCode::OK);
        let etag = |bucket: &str| {
            let row = rows["bucketSummaries"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["bucket"] == bucket)
                .unwrap();
            url::form_urlencoded::Serializer::new(String::new())
                .append_pair("etag", row["etag"].as_str().unwrap())
                .finish()
        };
        let delete = |bucket: &str, query: String| {
            let path = format!("/rustfs/admin/v5/buckets/{bucket}");
            let request = crate::server::gateway_handlers::test_support::signed_body_request(
                Method::DELETE,
                &path,
                &query,
                ROOT,
                ROOT_SECRET,
                Bytes::new(),
            );
            answer(edge.clone(), request)
        };
        let stale = v5_json(delete("actions-empty", etag("actions-full")).await, StatusCode::CONFLICT);
        assert_eq!(stale["error"]["details"][0]["reason"], "ETAG_MISMATCH");
        let full = v5_json(delete("actions-full", etag("actions-full")).await, StatusCode::CONFLICT);
        assert_eq!(full["error"]["status"], "FAILED_PRECONDITION");
        assert_eq!(full["error"]["details"][0]["reason"], "BUCKET_NOT_EMPTY");
        let zip = |user| {
            let selection = json!({"bucket":"actions-full","basePrefix":"dir/","objects":[{"object":"dir/photo.txt"}]});
            answer(edge.clone(), signed_json(ZIP, user, &serde_json::to_vec(&selection).unwrap()))
        };
        v5_json(zip(READER).await, StatusCode::FORBIDDEN);
        let ticket = v5_json(zip(ROOT).await, StatusCode::OK);
        assert!(ticket["name"].as_str().unwrap().starts_with("objectZipDownloads/"));
        assert!(ticket["artifact"].as_str().unwrap().starts_with("/rustfs/"));
        assert!(ticket["expireTime"].is_string());
        assert_eq!(v5_json(delete("actions-empty", etag("actions-empty")).await, StatusCode::OK), json!({}));
        let after = v5_json(list().await, StatusCode::OK);
        assert!(
            after["bucketSummaries"]
                .as_array()
                .unwrap()
                .iter()
                .all(|row| row["bucket"] != "actions-empty")
        );
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_provision_bucket_binds_protections_identity_and_receipts() {
    crate::app::gating_test_env::run_large_stack_test("v5-provision-bucket", || async {
        const PATH: &str = "/rustfs/admin/v5/buckets:provision";
        let (env, slot, _legacy) = admin_fixture().await;
        new_global_notification_sys(env.endpoint_pools.clone()).await.unwrap();
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let submit = |key, body: &Value| answer(edge.clone(), signed_json(PATH, key, &serde_json::to_vec(body).unwrap()));
        let get = |path: &str| answer(edge.clone(), signed(path, "", AUTHORITY, ROOT, ROOT_SECRET, Signed::Header));
        let id = uuid::Uuid::new_v4();
        let mut plan = json!({
            "bucket":"setup-photos", "versioning":true, "objectLock":true, "requestId":id,
            "quota":{"limitBytes":"9007199254740993"}, "retention":{"mode":"GOVERNANCE","days":30}
        });
        v5_json(submit(READER, &plan).await, StatusCode::FORBIDDEN);
        plan["versioning"] = json!(false);
        v5_json(submit(ROOT, &plan).await, StatusCode::BAD_REQUEST);
        plan["versioning"] = json!(true);
        let saved = v5_json(submit(ROOT, &plan).await, StatusCode::OK);
        assert_eq!(saved["name"], format!("operations/provision-bucket-{id}"));
        assert_eq!(saved["response"]["state"], "SUCCEEDED");
        assert_eq!(saved["response"]["steps"].as_array().unwrap().len(), 4);
        assert_eq!(saved["response"]["name"], format!("bucketSetups/{id}"));
        assert_eq!(v5_json(submit(ROOT, &plan).await, StatusCode::OK), saved);
        let operation = format!("/rustfs/admin/v5/operations/provision-bucket-{id}");
        assert_eq!(v5_json(get(&operation).await, StatusCode::OK), saved);
        let result = v5_json(get("/rustfs/admin/v5/operations").await, StatusCode::OK);
        assert!(result["operations"].as_array().unwrap().contains(&saved));
        let settings = v5_json(get("/rustfs/admin/v5/buckets/setup-photos/settings").await, StatusCode::OK);
        assert_eq!(settings["quota"]["limitBytes"], "9007199254740993");
        assert_eq!(settings["objectLock"]["defaultRetention"]["days"], 30);
        assert_eq!(settings["versioning"], "ENABLED");
        plan["quota"]["limitBytes"] = json!("7");
        let conflict = v5_json(submit(ROOT, &plan).await, StatusCode::CONFLICT);
        assert_eq!(conflict["error"]["details"][0]["reason"], "REQUEST_ID_REUSED");
        plan["requestId"] = json!(uuid::Uuid::new_v4());
        let existing = v5_json(submit(ROOT, &plan).await, StatusCode::CONFLICT);
        assert_eq!(existing["error"]["status"], "ALREADY_EXISTS");
        let body = json!({"etag":saved["response"]["etag"], "requestId":uuid::Uuid::new_v4()});
        let resume = format!("/rustfs/admin/v5/bucketSetups/{id}:resume");
        let retry = answer(edge.clone(), signed_json(&resume, ROOT, &serde_json::to_vec(&body).unwrap())).await;
        v5_json(retry, StatusCode::CONFLICT);
        assert_eq!(v5_json(get(&operation).await, StatusCode::OK), saved);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_signed_reads_enforce_real_iam_and_preserve_legacy_quota() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-reads", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        new_global_notification_sys(env.endpoint_pools.clone())
            .await
            .expect("initialize quota test notifications");
        let topology = heal_topology_fingerprint(&env.endpoint_pools).expect("hash quota test topology");
        start_remote_version_state_fleet_probe(topology);
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket("quota-test", false).await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).expect("management stack");
        let get = |key, path, query| answer(edge.clone(), signed(path, query, AUTHORITY, key, USER_SECRET, Signed::Header));

        let capabilities = v5_json(get(READER, CAPABILITIES, "").await, StatusCode::OK);
        assert_eq!(capabilities["apiVersion"], "v5");
        assert_eq!(capabilities["name"], "apiCapabilities");
        let methods = capabilities["methods"].as_array().expect("advertised methods");
        let expected_methods = [
            "GetApiCapabilities",
            "GetOperation",
            "CancelOperation",
            "ListOperations",
            "ListOperationResults",
            "CreateUpload",
            "GetUpload",
            "DeleteUpload",
            "WriteUpload",
            "CreateIamExport",
            "GetArtifact",
            "DownloadArtifact",
            "GetBucketQuota",
            "UpdateBucketQuota",
            "ClearBucketQuota",
            "GetAccount",
            "GetAccountUsage",
            "GetAccountAdminStatus",
            "GetAccountMfa",
            "ChangeAccountPassword",
            "EnrollAccountMfa",
            "ActivateAccountMfa",
            "DisableAccountMfa",
            "RegenerateMfaRecoveryCodes",
            "BeginMfaChallenge",
            "CheckAccountPermissions",
            "ListUsers",
            "GetUser",
            "GetUserMfa",
            "ListServiceAccounts",
            "GetServiceAccount",
            "ListAccessKeys",
            "GetAccessKey",
            "SearchAccessKeys",
            "GetTemporaryAccount",
            "ListIdentityProviders",
            "GetIdentityProvider",
            "GetOidcRuntime",
            "ValidateIdentityProvider",
            "ListGroups",
            "CreateGroup",
            "BatchModifyGroupMembers",
            "AddGroupMembers",
            "RemoveGroupMembers",
            "EnableGroup",
            "DisableGroup",
            "GetGroup",
            "ListPolicies",
            "GetPolicy",
            "SearchPolicyBindings",
            "GetStorageUnits",
            "GetServerLicense",
            "GetModuleSwitches",
            "GetConfigSection",
            "GetConfigSchema",
            "GetConfigurationDirectives",
            "ListConfigRevisions",
            "ListExtensions",
            "ListExtensionInstances",
            "ListPlugins",
            "ListPluginInstances",
            "GetPluginInstance",
            "ListAuditTargets",
            "ListNotificationTargets",
            "ListTargetSubscriptions",
            "GetBucketQuotaStats",
            "GetRuntimeCapabilities",
            "GetReleaseInfo",
            "GetCluster",
            "ListPools",
            "GetPool",
            "GetPoolMaintenance",
            "ListDecommissions",
            "CheckPoolConfig",
            "EnterPoolMaintenance",
            "ExitPoolMaintenance",
            "PreflightPoolReload",
            "ReloadPools",
            "FreezeNode",
            "UnfreezeNode",
            "FlushObjectDataCache",
            "ResetScannerCycle",
            "ResetScannerUsage",
            "StartRebalance",
            "CreateSpeedTest",
            "CreateDiagnosticReport",
            "CreateHealJob",
            "GetHealJob",
            "CancelHealJob",
            "ListHealResponsibilities",
            "ListNodeHealResponsibilities",
            "GetNodeHealResponsibility",
            "RefreshHealResponsibility",
            "RecheckHealResponsibility",
            "AcceptHealUnverifiedRisk",
            "RefreshNodeHealResponsibility",
            "RecheckNodeHealResponsibility",
            "AcceptNodeHealUnverifiedRisk",
            "ListDeleteResidues",
            "InspectDeleteResidue",
            "GetDeleteResidue",
            "DiscardDeleteResidue",
            "ListLogEntries",
            "ListTraceEntries",
            "ListMetricSamples",
            "GetRebalance",
            "GetKms",
            "GetKmsStatus",
            "GetKmsConfig",
            "UpdateKmsConfig",
            "ListKmsKeys",
            "GetKmsKey",
            "CreateKmsKey",
            "GetKmsBackupStatus",
            "GetKmsLocalBackupStatus",
            "CreatePluginDelegation",
            "GetPluginDelegation",
            "RevokePluginDelegation",
            "IssuePluginAttempt",
            "CreatePluginRun",
            "GetPluginRun",
            "ListPluginRuns",
            "ListPluginRunEvents",
            "CancelPluginRun",
            "ReplayPluginRun",
            "GetGatewayKeyInventory",
            "GetTlsCertificate",
            "GetKmsRekeyStatus",
            "GetStorage",
            "GetClusterSnapshot",
            "GetDataUsage",
            "GetHealthReport",
            "GetBackgroundHeal",
            "GetTopLocks",
            "GetHealSummary",
            "GetReplacementRecovery",
            "GetObjectDataCache",
            "GetProfilingStatus",
            "GetTlsDiagnostics",
            "GetScanner",
            "GetScannerProgress",
            "GetScannerConfig",
            "UpdateScannerConfig",
            "GetExpiryStatus",
            "GetUsageRecoveryIntent",
            "GetSiteReplication",
            "GetSiteReplicationStatus",
            "GetSiteAdminEndpoint",
            "RegisterSiteAdminEndpoint",
            "GetSiteResync",
            "ListBucketEngines",
            "GetBucketEngine",
            "ListBucketSummaries",
            "ProvisionBucket",
            "ResumeBucketProvisioning",
            "DeleteBucket",
            "ListObjectEntries",
            "GetBucketSettings",
            "UpdateBucketSettings",
            "ClearBucketSetting",
            "GetBucketNotifications",
            "GetBucketReplication",
            "GetBucketMigration",
            "GetBucketMigrationStatus",
            "GetBucketBackfill",
            "CancelBucketBackfill",
            "ListReplicationTargets",
            "DeleteReplicationTarget",
            "RemoveBucketReplicationRule",
            "SaveBucketReplicationRule",
            "SaveBucketNotificationRule",
            "RemoveBucketNotificationRule",
            "GetBucketLifecycle",
            "SaveBucketLifecycleRule",
            "RemoveBucketLifecycleRule",
            "ListTiers",
            "GetTierDeletionCheck",
            "SearchObjectVersions",
            "InspectObject",
            "ModifyObjectTags",
            "CreateObjectZipDownload",
            "CreateObjectDeletion",
            "CreateObjectTransfer",
            "UpdateBucketMigration",
            "ResetBucketMigration",
            "StartBucketBackfill",
            "GetBucketDurability",
            "UpdateBucketDurability",
            "ResetBucketDurability",
            "GetBucketEtagConfig",
            "UpdateBucketEtagConfig",
            "ResetBucketEtagConfig",
            "GetHourlyLifecycle",
            "UpdateHourlyLifecycle",
            "GetBucketUsage",
            "GetIntegrityReadiness",
            "GetBucketIntegrityInventory",
            "GetIntegrityJob",
            "GetSiteReplicationMetadata",
            "GetSiteRepairStatus",
            "GetSiteRemovalCapabilities",
            "CheckBucketQuota",
            "MigrateQuotaProtocol",
            "CreateIntegrityJob",
            "CreateIntegrityJobFromManifest",
            "PauseIntegrityJob",
            "ResumeIntegrityJob",
            "CancelIntegrityJob",
            "GetTierStats",
            "VerifyTier",
            "GetLatestTierMutation",
            "GetTierMutation",
            "GetTransitionJob",
            "GetTransitionTransaction",
            "GetTransitionState",
            "ListRecoveryRecords",
            "GetRecoveryRecord",
            "GetReplicationMetrics",
            "ListReplicationFailures",
            "GetLegacyReplicaMetadata",
            "TestSiteNetwork",
            "RecoverOrphanedBucket",
            "CreateBucketMetadataExport",
            "CreateBucketMetadataImport",
            "CreateReplicationDiff",
            "RepairReplicaMetadata",
            "RepairReplicaTags",
            "RepairLegacyReplicaMetadata",
            "EditSiteReplicationState",
            "CreateReplicationTarget",
            "UpdateReplicationTarget",
            "CreateTier",
            "UpdateTier",
            "DeleteTier",
            "ClearTiers",
            "RetryTierCleanup",
            "CancelTierMutation",
            "ExportRecoveryRecord",
            "CreateTransitionJob",
            "CancelTransitionJob",
            "ReconcileTransitionTransaction",
            "ReconcileTransitionState",
            "AbandonRemoteCleanup",
            "RetryTransitionRecovery",
            "RepairSiteReplication",
            "CheckVectorKeys",
            "QueryVectorsByKey",
        ];
        for method in expected_methods {
            assert!(methods.iter().any(|m| m == method), "missing {method}");
        }
        let node_methods = ["RestartNode", "StopNode"];
        let namespace_locks = env
            .ecstore
            .weak_instance_ctx()
            .upgrade()
            .is_some_and(|ctx| !ctx.lock_manager().is_disabled());
        assert_eq!(methods.iter().any(|method| method == "DeleteGroup"), namespace_locks);
        let settings_write = namespace_locks && !env.ecstore.id.is_nil();
        let batch_jobs = settings_write && crate::admin::runtime_sources::current_replication_pool_handle().is_some();
        let batch_methods = [
            "ListBatchJobs",
            "GetBatchJob",
            "GetBatchJobStatus",
            "CreateBatchJob",
            "CancelBatchJob",
        ];
        for method in batch_methods {
            assert_eq!(methods.iter().any(|m| m == method), batch_jobs, "{method}");
        }
        let settings_methods = [
            "AddReplicationSites",
            "RemoveReplicationSites",
            "UpdateSiteReplication",
            "UpdateReplicationSite",
            "RotateSiteServiceAccount",
            "CreateSiteResync",
            "CancelSiteResync",
            "StartKms",
            "ConfigureKms",
            "ReconfigureKms",
            "StopKms",
            "ReloadKms",
            "ClearKmsCache",
            "UpdateStorageUnits",
            "ImportServerLicense",
            "GetConfiguration",
            "UpdateConfiguration",
            "UpdateConfigurationDirectives",
            "RestoreConfigRevision",
            "PurgeConfigRevisions",
            "CreateInspectionArchive",
            "UpdateModuleSwitches",
            "CreatePluginInstance",
            "UpdatePluginInstance",
            "DeletePluginInstance",
            "UpdateConfigSection",
            "ResetConfigSection",
            "CreateAuditTarget",
            "UpdateAuditTarget",
            "DeleteAuditTarget",
            "CreateNotificationTarget",
            "UpdateNotificationTarget",
            "DeleteNotificationTarget",
        ];
        let iam_methods = [
            "CreateUser",
            "SetUserAccess",
            "ResetUserSecret",
            "ResetUserMfa",
            "CreateIdentityProvider",
            "UpdateIdentityProvider",
            "DeleteIdentityProvider",
            "RevokeIdentityProviderTokens",
            "RevokeAccessKeySessions",
            "BatchReplacePolicyBindings",
            "CreateIamImport",
            "BatchDeleteUsers",
            "BatchDeleteServiceAccounts",
            "CreateServiceAccount",
            "IssueServiceAccount",
            "UpdateServiceAccount",
            "RotateServiceAccountSecret",
            "DeleteServiceAccount",
            "EnableUser",
            "DisableUser",
            "DeleteUser",
            "CreatePolicy",
            "UpdatePolicy",
            "DeletePolicy",
            "AttachPolicies",
            "DetachPolicies",
            "ReplacePolicyBindings",
        ];
        // The fixture has no active site replication.
        for method in settings_methods.into_iter().chain(iam_methods) {
            assert_eq!(methods.iter().any(|m| m == method), settings_write, "{method}");
        }
        let profile_methods = ["CreateProfile", "StopProfile"];
        let sampling = !env.ecstore.id.is_nil() && rustfs_connect::diagnostics::RuntimeThreadSampler::supported();
        for method in profile_methods {
            assert_eq!(methods.iter().any(|m| m == method), sampling, "{method}");
        }
        let lock_methods = ["ListLocks", "ForceUnlock"];
        let local_locks = !env.ecstore.setup_is_dist_erasure().await
            && env
                .ecstore
                .weak_instance_ctx()
                .upgrade()
                .is_some_and(|ctx| ctx.lock_manager().as_fast_lock_manager().is_some());
        for method in lock_methods {
            assert_eq!(methods.iter().any(|m| m == method), local_locks);
        }
        for method in node_methods {
            assert_eq!(methods.iter().any(|m| m == method), cfg!(unix));
        }
        let engine_methods = ["GetKvOverview", "VerifyKvEntryRead"];
        for method in engine_methods {
            assert_eq!(methods.iter().any(|m| m == method), cfg!(feature = "bucket-engines"));
        }
        let unique: std::collections::HashSet<_> = methods.iter().map(|method| method.as_str().unwrap()).collect();
        assert_eq!(unique.len(), methods.len(), "duplicate discovery method");
        assert_eq!(
            methods.len(),
            expected_methods.len()
                + usize::from(namespace_locks)
                + batch_methods.len() * usize::from(batch_jobs)
                + (settings_methods.len() + iam_methods.len()) * usize::from(settings_write)
                + profile_methods.len() * usize::from(sampling)
                + lock_methods.len() * usize::from(local_locks)
                + engine_methods.len() * usize::from(cfg!(feature = "bucket-engines"))
                + node_methods.len() * usize::from(cfg!(unix))
        );
        assert!(capabilities["supportedViews"].as_array().unwrap().contains(&json!({
            "method": "GetSiteReplication", "views": ["BASIC", "HEALTH"]
        })));
        assert!(capabilities["supportedViews"].as_array().unwrap().contains(&json!({
            "method": "GetAccountUsage", "views": ["SNAPSHOT", "snapshot", "DETAIL"]
        })));
        assert!(capabilities["supportedViews"].as_array().unwrap().contains(&json!({
            "method": "GetBucketUsage", "views": ["BASIC", "DETAIL"]
        })));
        assert!(capabilities["supportedViews"].as_array().unwrap().contains(&json!({
            "method": "ListBucketSummaries", "views": ["BASIC", "FULL", "CATALOG"]
        })));
        let mut features = vec![
            "CLUSTER_SECTIONS",
            "BUCKET_KIND_FILTER",
            "BUCKET_QUOTA_REQUEST_ID",
            "BUCKET_SETTINGS_NAVIGATION",
            "BUCKET_SETTINGS_CORS_WRITE",
            "BUCKET_SETTINGS_ENCRYPTION_WRITE",
            "BUCKET_SETTINGS_POLICY_WRITE",
            "BUCKET_SETTINGS_OBJECT_LOCK_WRITE",
            "BUCKET_SETTINGS_VERSIONING_WRITE",
            "CANDIDATE_PAGING",
            "OBJECT_DELETED_VIEW",
            "SHARED_TARGET_CONFIRMATION",
            "SITE_DRIFT_PAGING",
            "ZIP_PREFIX_SELECTION",
        ];
        if settings_write {
            features.push("MODULE_CONVERGENCE");
        }
        if methods.iter().any(|method| method == "CreateUser") {
            features.push("CREATE_USER_INITIAL_ACCESS");
        }
        if settings_write {
            features.push("OBJECT_MANAGEMENT_V2");
        } else {
            features.extend([
                "OBJECT_MANAGEMENT_V2/CreateObjectDownload",
                "OBJECT_MANAGEMENT_V2/ReadObjectDownload",
                "OBJECT_MANAGEMENT_V2/GetObjectUpload",
                "OBJECT_MANAGEMENT_V2/WriteObjectUploadPart",
                "OBJECT_MANAGEMENT_V2/CompleteObjectUpload",
                "OBJECT_MANAGEMENT_V2/DeleteObjectUpload",
                "OBJECT_MANAGEMENT_V2/ListObjectEntries",
                "OBJECT_MANAGEMENT_V2/CreateObjectZipDownload",
                "OBJECT_MANAGEMENT_V2/SearchObjectVersions",
                "OBJECT_MANAGEMENT_V2/InspectObject",
            ]);
        }
        assert_eq!(capabilities["features"], json!(features));
        assert_eq!(
            capabilities["supportedViews"].as_array().unwrap().contains(&json!({
                "method": "ListMetricSamples", "views": ["DETAIL"]
            })),
            methods.iter().any(|method| method == "ListMetricSamples")
        );
        assert!(capabilities["supportedViews"].as_array().unwrap().contains(&json!({
            "method": "ListNotificationTargets", "views": ["FULL", "ARN", "ONLINE"]
        })));
        assert!(capabilities["supportedViews"].as_array().unwrap().contains(&json!({
            "method": "ListTiers", "views": ["BASIC", "WITH_STATS"]
        })));
        assert!(capabilities["supportedViews"].as_array().unwrap().contains(&json!({
            "method": "ListPools", "views": ["BASIC", "OPERATIONS", "DETAIL"]
        })));
        assert!(capabilities["supportedViews"].as_array().unwrap().contains(&json!({
            "method": "GetBucketQuota", "views": ["FULL", "CONFIG"]
        })));
        assert!(capabilities["supportedViews"].as_array().unwrap().contains(&json!({
            "method": "GetUser", "views": ["BASIC", "DETAIL", "ACCESS"]
        })));
        assert!(capabilities["supportedViews"].as_array().unwrap().contains(&json!({
            "method": "GetServiceAccount", "views": ["BASIC", "WITH_PARENT_POLICY"]
        })));
        assert!(capabilities["supportedViews"].as_array().unwrap().contains(&json!({
            "method": "GetKmsRekeyStatus", "views": ["BASIC", "FULL"]
        })));
        assert_eq!(v5_json(get("info-no-policy", CAPABILITIES, "").await, StatusCode::OK), capabilities);

        let account = v5_json(get(READER, ACCOUNT, "view=BASIC").await, StatusCode::OK);
        assert_eq!(account["name"], "account");
        assert_eq!(account["accessKey"], READER);
        assert_eq!(account["identityType"], "IAM");
        assert_eq!(account["isAdmin"], false);
        assert_eq!(account["isOwner"], false);
        assert!(!account.to_string().contains(USER_SECRET));
        assert!(account.get("policies").is_none() && account.get("secretKey").is_none());
        let units = v5_json(get(READER, UNITS, "").await, StatusCode::OK);
        assert_eq!(units["name"], "storageUnits");
        assert_eq!(units["mode"], "BINARY");
        assert_eq!(units["canUpdate"], false);
        assert!(units["etag"].is_string());

        let unset = v5_json(get(READER, QUOTA, "").await, StatusCode::OK);
        assert_eq!(unset["name"], "buckets/quota-test/quota");
        assert_eq!(unset["mode"], "UNLIMITED");
        assert_eq!(unset["usageState"], "UNKNOWN");
        assert!(unset.get("limitBytes").is_none() && unset.get("usedBytes").is_none());

        let quota = BucketQuota::new(Some(9_007_199_254_740_993));
        env.ecstore
            .update_bucket_metadata_config(
                "quota-test",
                rustfs_config::QUOTA_CONFIG_FILE,
                quota.marshal_msg().expect("quota bytes"),
            )
            .await
            .expect("configure a durable quota");
        initialize_quota_ledger_for_test(env.ecstore.clone(), "quota-test")
            .await
            .expect("measure empty bucket");
        let full = v5_json(get(READER, QUOTA, "view=FULL").await, StatusCode::OK);
        assert_eq!(full["mode"], "HARD");
        assert_eq!(full["limitBytes"], "9007199254740993");
        assert_eq!(full["usageState"], "MEASURED");
        assert_eq!(full["usedBytes"], "0");
        assert_ne!(full["etag"], unset["etag"]);
        let projection = v5_json(get("quota-writer", QUOTA, "view=CONFIG").await, StatusCode::OK);
        assert_eq!(projection["etag"], full["etag"]);
        assert_eq!(projection["limitBytes"], full["limitBytes"]);
        assert_eq!(projection["usageState"], "UNKNOWN");
        assert!(projection.get("usedBytes").is_none());

        for (key, path, query, expected) in [
            ("quota-denied", QUOTA, "", StatusCode::FORBIDDEN),
            ("info-no-policy", QUOTA, "", StatusCode::FORBIDDEN),
            (READER, QUOTA, "view=CONFIG", StatusCode::FORBIDDEN),
            ("quota-writer", QUOTA, "", StatusCode::FORBIDDEN),
            (READER, "/rustfs/admin/v5/buckets/missing/quota", "", StatusCode::NOT_FOUND),
            ("quota-denied", "/rustfs/admin/v5/buckets/missing/quota", "", StatusCode::FORBIDDEN),
            (READER, QUOTA, "view=OTHER", StatusCode::BAD_REQUEST),
            (READER, ACCOUNT, "accessKey=other", StatusCode::BAD_REQUEST),
            (READER, CAPABILITIES, "debug=1", StatusCode::BAD_REQUEST),
            (READER, UNITS, "mode=BINARY", StatusCode::BAD_REQUEST),
            (READER, "/rustfs/admin/v5/unknown", "", StatusCode::NOT_FOUND),
        ] {
            v5_json(get(key, path, query).await, expected);
        }
        for query in ["view=FULL&view=CONFIG", "view=FULL&%76iew=FULL"] {
            let mut request = signed(QUOTA, "view=FULL", AUTHORITY, READER, USER_SECRET, Signed::Header);
            *request.uri_mut() = format!("{QUOTA}?{query}").parse().expect("duplicate view URI");
            v5_json(answer(edge.clone(), request).await, StatusCode::BAD_REQUEST);
        }
        for request in [
            signed(CAPABILITIES, "", AUTHORITY, READER, "wrong-secret", Signed::Header),
            signed(CAPABILITIES, "", AUTHORITY, READER, USER_SECRET, Signed::Query),
            HttpRequest::builder()
                .uri(CAPABILITIES)
                .header(HOST, AUTHORITY)
                .body(Empty::new())
                .expect("unsigned request"),
        ] {
            v5_json(answer(edge.clone(), request).await, StatusCode::UNAUTHORIZED);
        }
        let headers = HeaderMap::from_iter([(HOST, HeaderValue::from_static(AUTHORITY))]);
        let delete = signed_request_with_headers(Signed::Header, Method::DELETE, QUOTA, "", ROOT, ROOT_SECRET, headers);
        let response = answer(edge.clone(), delete).await;
        assert_eq!(response.1[http::header::ALLOW], "GET, PATCH");
        v5_json(response, StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(v5_json(get(READER, QUOTA, "").await, StatusCode::OK), full);

        let old = "/rustfs/admin/v3/quota/quota-test";
        let (status, _, body) = get(READER, old, "").await;
        assert_eq!(status, StatusCode::OK);
        let legacy: Value = serde_json::from_slice(&body).expect("legacy JSON");
        assert_eq!(legacy["quota"], 9_007_199_254_740_993_u64);
        assert_eq!(legacy["size"], 0);
        assert!(legacy.get("etag").is_none());
        let (status, _, body) = get("quota-denied", old, "").await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(refusal(&body).0, "AccessDenied");

        let patch = |key, query, body: Value| {
            let mut request = crate::server::gateway_handlers::test_support::signed_body_request(
                Method::PATCH,
                QUOTA,
                query,
                key,
                USER_SECRET,
                Bytes::from(body.to_string()),
            );
            request
                .headers_mut()
                .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            request
        };
        let update = json!({"name": "buckets/quota-test/quota", "etag": full["etag"], "limitBytes": "9007199254740994"});
        let mask = "updateMask=limitBytes";
        v5_json(answer(edge.clone(), patch(READER, mask, update.clone())).await, StatusCode::FORBIDDEN);
        v5_json(
            answer(edge.clone(), patch("quota-denied", mask, update.clone())).await,
            StatusCode::FORBIDDEN,
        );
        let mut explicit_null = update.clone();
        explicit_null["reservationProtocol"] = Value::Null;
        for (query, request) in [
            ("", update.clone()),
            ("updateMask=reservationProtocol", update.clone()),
            ("updateMask=limitBytes%2CreservationProtocol", update.clone()),
            ("updateMask=limitBytes&requestId=b5d62c73-f18d-19b9-8d4e-cc7eb4913ed6", update.clone()),
            ("updateMask=limitBytes&requestId=", update.clone()),
            (mask, explicit_null),
        ] {
            v5_json(answer(edge.clone(), patch("quota-writer", query, request)).await, StatusCode::BAD_REQUEST);
        }
        let retry_mask = "updateMask=limitBytes&requestId=b5d62c73-f18d-49b9-8d4e-cc7eb4913ed6";
        let saved = v5_json(
            answer(edge.clone(), patch("quota-writer", retry_mask, update.clone())).await,
            StatusCode::OK,
        );
        assert_eq!(saved["limitBytes"], "9007199254740994");
        assert_eq!(saved["usageState"], "UNKNOWN");
        assert!(saved.get("usedBytes").is_none());
        assert!(matches!(saved["reloadState"].as_str(), Some("COMPLETE" | "INCOMPLETE" | "UNKNOWN")));
        let mut different = update.clone();
        different["limitBytes"] = json!("9007199254740995");
        let conflict = v5_json(
            answer(edge.clone(), patch("quota-writer", retry_mask, different)).await,
            StatusCode::CONFLICT,
        );
        assert_eq!(conflict["error"]["details"][0]["reason"], "REQUEST_ID_REUSED");
        v5_json(
            answer(edge.clone(), patch(READER, retry_mask, update.clone())).await,
            StatusCode::FORBIDDEN,
        );
        let stale = v5_json(
            answer(edge.clone(), patch("quota-writer", mask, update.clone())).await,
            StatusCode::CONFLICT,
        );
        assert_eq!(stale["error"]["status"], "ABORTED");
        assert_eq!(stale["error"]["details"][0]["reason"], "ETAG_MISMATCH");
        let clear_body = json!({"etag": saved["etag"], "requestId": "b5d62c73-f18d-49b9-8d4e-cc7eb4913ed6"}).to_string();
        let clear = || signed_json("/rustfs/admin/v5/buckets/quota-test/quota:clear", "quota-writer", clear_body.as_bytes());
        let cleared = v5_json(answer(edge.clone(), clear()).await, StatusCode::OK);
        assert_eq!(cleared["mode"], "UNLIMITED");
        assert_eq!(cleared["reservationProtocol"], 1);
        assert!(cleared.get("limitBytes").is_none() && cleared.get("usedBytes").is_none());
        // The same UUID addresses two distinct methods. Replaying an earlier
        // success returns its receipt even after a later change to the bucket.
        assert_eq!(
            v5_json(answer(edge.clone(), patch("quota-writer", retry_mask, update)).await, StatusCode::OK),
            saved
        );
        assert_eq!(v5_json(answer(edge.clone(), clear()).await, StatusCode::OK), cleared);
        let current = v5_json(get("quota-writer", QUOTA, "view=CONFIG").await, StatusCode::OK);
        assert_eq!(current["etag"], cleared["etag"]);
        assert_eq!(current["mode"], "UNLIMITED");
    });
}

#[test]
fn admin_v5_peer_capabilities_require_explicit_admin_listener_configuration() {
    for (console_enable, console_origin, admin_legacy_on_s3, expected_advertised) in [
        (true, false, None, false),
        (true, true, None, false),
        (false, true, None, false),
        (true, false, Some(true), true),
        (true, false, Some(false), true),
        (false, true, Some(false), true),
        (false, true, Some(true), true),
        (false, false, Some(false), false),
        (false, false, Some(true), false),
    ] {
        let slot = ServerContextSlot::new();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = console_enable;
        config.admin_legacy_on_s3 = admin_legacy_on_s3;
        let mut stack_assembly = assembly(Arc::clone(&slot));
        stack_assembly.console_origin = console_origin;
        assemble_s3_stack(&config, None, stack_assembly).expect("stack assembles");
        assert_eq!(
            slot.admin_v5_peer_capabilities.get().is_some(),
            expected_advertised,
            "console_enable={console_enable} console_origin={console_origin} admin_legacy_on_s3={admin_legacy_on_s3:?}"
        );
    }
}
