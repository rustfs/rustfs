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

//! Golden wire-contract tests for RustFS admin JSON payloads consumed by Console.
//!
//! Each test serializes the **real** production wire struct from `rustfs`,
//! `rustfs-kms`, `rustfs-iam`, or `rustfs-madmin` with edge values (`0`, `None`/`null`,
//! redacted booleans, omitted optional fields) and compares it byte-for-byte
//! against the checked-in fixture under `contracts/golden/*.json`.
//!
//! To regenerate fixtures after an intentional, coordinated wire-contract change:
//! ```sh
//! UPDATE_GOLDEN=1 cargo test -p rustfs --test golden_admin_wire_contracts
//! ```
//! Then synchronize `contracts/golden/*.json` into Console's `tests/contracts/golden/*.json`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use rustfs::admin::handlers::heal::{BackgroundHealCoverage, HealRuntimeState, encode_background_heal_status};
use rustfs::admin::handlers::oidc::{OidcConfigListResponse, OidcConfigView};
use rustfs::admin::handlers::quota::{BucketQuotaResponse, SetBucketQuotaRequest};
use rustfs::admin::handlers::rebalance::{
    RebalPoolProgress, RebalanceAdminStatus, RebalancePoolStatus, RebalanceStopPropagationStatus,
};
use rustfs::app::admin_usecase::{AdminPoolDecommissionInfo, AdminPoolStatus};
use rustfs_ecstore::api::rebalance::{RebalStatus, RebalanceCleanupWarnings};
use rustfs_heal::HealOperationsSnapshot;
use rustfs_heal_contracts::heal_channel::HealScanMode;
use rustfs_iam::oidc::{
    OidcProviderConfig, OidcProviderConfigInput, OidcProviderConfigSource, SourcedOidcProviderConfig,
    build_upsert_provider_config,
};
use rustfs_kms::{
    BackendConfig, CacheConfig, KmsBackend, KmsConfig, KmsConfigSummary, KmsServiceStatus, KmsStatusResponse, TlsConfig,
    VaultAuthMethod, VaultConfig,
};
use rustfs_madmin::client::BackgroundHealStatus as MadminBackgroundHealStatus;
use rustfs_madmin::{InfoServiceAccountResp, ResyncBucketStatus, SRResyncOpStatus, UpdateServiceAccountReq};
use rustfs_scanner::scanner::BackgroundHealInfo;
use serde::Serialize;
use serde_json::{Value, json};
use time::{Month, OffsetDateTime};

const EXPECTED_GOLDEN_FILES: [&str; 8] = [
    "background_heal_status.json",
    "bucket_quota_unmeasured.json",
    "kms_status.json",
    "oidc_config.json",
    "pool_status_drained.json",
    "rebalance_status_stopping.json",
    "service_account.json",
    "site_replication_resync.json",
];

fn golden_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../contracts/golden")
}

fn should_update_golden() -> bool {
    std::env::var("UPDATE_GOLDEN").is_ok_and(|value| value == "1" || value.eq_ignore_ascii_case("true"))
}

fn fixed_utc(year: i32, month: Month, day: u8, hour: u8, minute: u8, second: u8) -> OffsetDateTime {
    time::PrimitiveDateTime::new(
        time::Date::from_calendar_date(year, month, day).expect("valid fixture calendar date"),
        time::Time::from_hms(hour, minute, second).expect("valid fixture time"),
    )
    .assume_utc()
}

fn canonicalize_json(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let sorted: BTreeMap<String, Value> = map.into_iter().map(|(k, v)| (k, canonicalize_json(v))).collect();
            let mut out = serde_json::Map::with_capacity(sorted.len());
            for (k, v) in sorted {
                out.insert(k, v);
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.into_iter().map(canonicalize_json).collect()),
        other => other,
    }
}

fn assert_golden_bytes(fixture_name: &str, raw_wire_json: &[u8]) -> (String, Value) {
    let actual_value: Value = canonicalize_json(serde_json::from_slice(raw_wire_json).expect("wire bytes must be valid JSON"));
    let mut actual_pretty = serde_json::to_string_pretty(&actual_value).expect("pretty-print JSON value");
    actual_pretty.push('\n');

    let path = golden_dir().join(fixture_name);
    if should_update_golden() {
        fs::create_dir_all(golden_dir()).expect("create contracts/golden directory");
        fs::write(&path, &actual_pretty).expect("write golden fixture");
        return (actual_pretty, actual_value);
    }

    let expected_pretty = fs::read_to_string(&path).unwrap_or_else(|err| {
        panic!(
            "missing golden fixture {} ({err}); run `UPDATE_GOLDEN=1 cargo test -p rustfs --test golden_admin_wire_contracts`",
            path.display()
        )
    });
    let expected_value: Value =
        canonicalize_json(serde_json::from_str(&expected_pretty).expect("checked-in golden fixture must be valid JSON"));

    assert_eq!(
        actual_value, expected_value,
        "wire-contract structural drift detected in {fixture_name}; if intentional, regenerate with UPDATE_GOLDEN=1 and update Console contracts"
    );
    assert_eq!(
        actual_pretty, expected_pretty,
        "wire-contract byte drift detected in {fixture_name}; if intentional, regenerate with UPDATE_GOLDEN=1 and update Console contracts"
    );

    (actual_pretty, actual_value)
}

fn assert_golden_struct<T: Serialize>(fixture_name: &str, value: &T) -> (String, Value) {
    let raw = serde_json::to_vec(value).expect("serialize wire struct");
    assert_golden_bytes(fixture_name, &raw)
}

#[test]
fn golden_oidc_config_wire_contract() {
    let raw_secret = "super-secret-oidc-client-secret";
    let provider = SourcedOidcProviderConfig {
        source: OidcProviderConfigSource::Persisted,
        config: OidcProviderConfig {
            id: "corp_sso".to_string(),
            enabled: true,
            config_url: "https://idp.example.com/realms/rustfs/.well-known/openid-configuration".to_string(),
            issuer: Some("https://idp.example.com/realms/rustfs".to_string()),
            client_id: "rustfs-console".to_string(),
            client_secret: Some(raw_secret.to_string()),
            scopes: vec!["openid".to_string(), "profile".to_string(), "email".to_string()],
            other_audiences: vec!["rustfs-admin-api".to_string()],
            redirect_uri: None,
            redirect_uri_dynamic: true,
            claim_name: "groups".to_string(),
            claim_prefix: "rustfs-".to_string(),
            role_policy: "readwrite".to_string(),
            display_name: "Corporate SSO".to_string(),
            groups_claim: "groups".to_string(),
            allowed_groups: vec!["ops-admins".to_string(), "storage-sre".to_string()],
            allowed_groups_claim: "groups_direct".to_string(),
            roles_claim: "roles".to_string(),
            email_claim: "email".to_string(),
            username_claim: "preferred_username".to_string(),
            hide_from_ui: true,
        },
    };

    let response = OidcConfigListResponse {
        providers: vec![OidcConfigView::from(provider)],
        restart_required: false,
    };

    let (raw_json, value) = assert_golden_struct("oidc_config.json", &response);

    assert!(!raw_json.contains(raw_secret), "raw client_secret must never appear on wire");
    let view = &value["providers"][0];
    assert!(view.get("client_secret").is_none(), "client_secret field must be omitted on GET");
    assert_eq!(view["client_secret_configured"], json!(true));
    assert_eq!(view["issuer"], json!("https://idp.example.com/realms/rustfs"));
    assert_eq!(view["allowed_groups"], json!(["ops-admins", "storage-sre"]));
    assert_eq!(view["allowed_groups_claim"], json!("groups_direct"));
    assert_eq!(view["hide_from_ui"], json!(true));
    assert_eq!(view["redirect_uri"], Value::Null);

    // 1-field edit conservation check against real PUT input struct (`deny_unknown_fields`).
    let edited_put_payload = json!({
        "enabled": true,
        "display_name": "Corporate SSO (Primary)",
        "config_url": view["config_url"],
        "issuer": view["issuer"],
        "client_id": view["client_id"],
        "scopes": view["scopes"],
        "other_audiences": view["other_audiences"],
        "redirect_uri": view["redirect_uri"],
        "redirect_uri_dynamic": view["redirect_uri_dynamic"],
        "claim_name": view["claim_name"],
        "claim_prefix": view["claim_prefix"],
        "role_policy": view["role_policy"],
        "groups_claim": view["groups_claim"],
        "allowed_groups": view["allowed_groups"],
        "allowed_groups_claim": view["allowed_groups_claim"],
        "roles_claim": view["roles_claim"],
        "email_claim": view["email_claim"],
        "username_claim": view["username_claim"],
        "hide_from_ui": view["hide_from_ui"],
    });
    let parsed_input: OidcProviderConfigInput =
        serde_json::from_value(edited_put_payload).expect("PUT payload must deserialize into OidcProviderConfigInput");
    let upserted = build_upsert_provider_config("corp_sso", parsed_input, Some(raw_secret.to_string()))
        .expect("upserted OIDC config must validate");
    assert_eq!(upserted.display_name, "Corporate SSO (Primary)");
    assert_eq!(upserted.issuer.as_deref(), Some("https://idp.example.com/realms/rustfs"));
    assert_eq!(upserted.allowed_groups, vec!["ops-admins", "storage-sre"]);
    assert_eq!(upserted.allowed_groups_claim, "groups_direct");
    assert!(upserted.hide_from_ui);
    assert_eq!(upserted.client_secret.as_deref(), Some(raw_secret));
}

#[test]
fn golden_kms_status_wire_contract() {
    let raw_token = "hvs.secret-vault-token-do-not-leak";
    let ca_cert = "/etc/rustfs/tls/vault-ca.pem";
    let client_cert = "/etc/rustfs/tls/vault-client.crt";
    let client_key = "/etc/rustfs/tls/vault-client.key";

    let config = KmsConfig {
        backend: KmsBackend::VaultKv2,
        default_key_id: Some("rustfs-master-key".to_string()),
        backend_config: BackendConfig::VaultKv2(Box::new(VaultConfig {
            address: "https://vault.internal:8200".to_string(),
            auth_method: VaultAuthMethod::Token {
                token: raw_token.to_string(),
            },
            namespace: Some("prod/storage".to_string()),
            mount_path: "transit".to_string(),
            kv_mount: "secret".to_string(),
            key_path_prefix: "rustfs/kms/keys".to_string(),
            tls: Some(TlsConfig {
                ca_cert_path: Some(PathBuf::from(ca_cert)),
                client_cert_path: Some(PathBuf::from(client_cert)),
                client_key_path: Some(PathBuf::from(client_key)),
                skip_verify: false,
            }),
        })),
        allow_insecure_dev_defaults: false,
        allow_immediate_deletion: false,
        timeout: Duration::from_secs(30),
        retry_attempts: 3,
        enable_cache: true,
        cache_config: CacheConfig {
            max_keys: 1000,
            ttl: Duration::from_secs(600),
            enable_metrics: true,
        },
    };

    let response = KmsStatusResponse {
        status: KmsServiceStatus::Running,
        backend_type: Some(KmsBackend::VaultKv2),
        healthy: Some(true),
        config_summary: Some(KmsConfigSummary::from(&config)),
    };

    let (raw_json, value) = assert_golden_struct("kms_status.json", &response);

    for secret in [raw_token, ca_cert, client_cert, client_key] {
        assert!(!raw_json.contains(secret), "sensitive value `{secret}` must be redacted on wire");
    }
    let backend = &value["config_summary"]["backend_summary"];
    assert_eq!(backend["has_stored_credentials"], json!(true));
    assert_eq!(backend["has_custom_ca"], json!(true));
    assert_eq!(backend["has_client_identity"], json!(true));
    assert_eq!(backend["skip_tls_verify"], json!(false));

    let roundtrip: KmsStatusResponse = serde_json::from_str(&raw_json).expect("KmsStatusResponse must round-trip");
    assert_eq!(roundtrip.backend_type, Some(KmsBackend::VaultKv2));
    assert_eq!(roundtrip.healthy, Some(true));
}

#[test]
fn golden_pool_status_drained_wire_contract() {
    let total_size = 1_099_511_627_776usize; // 1 TiB
    let start_free = 549_755_813_888usize; // 512 GiB free at decommission start
    let timestamp = fixed_utc(2026, Month::January, 15, 12, 0, 0);

    let status = AdminPoolStatus {
        id: 0,
        cmd_line: "http://node{1...4}:9000/data{1...4}".to_string(),
        last_update: timestamp,
        total_size,
        current_size: total_size,
        used_size: 0,
        used: 0.0,
        status: "decommissioned".to_string(),
        decommission_status: "complete".to_string(),
        rebalance_status: "none".to_string(),
        decommission: Some(AdminPoolDecommissionInfo {
            start_time: Some(fixed_utc(2026, Month::January, 15, 10, 0, 0)),
            start_size: start_free,
            total_size,
            current_size: total_size,
            complete: true,
            failed: false,
            canceled: false,
            queued: false,
            queued_buckets: Vec::new(),
            decommissioned_buckets: vec!["analytics-lake".to_string(), "archive".to_string()],
            bucket: String::new(),
            prefix: String::new(),
            object: String::new(),
            stage: "complete".to_string(),
            items_decommissioned: 1_240,
            items_decommission_failed: 0,
            bytes_done: 549_755_813_888,
            bytes_failed: 0,
            waiting_reason: None,
            capacity_blocked_reason: None,
            unresolved_entries: Vec::new(),
        }),
        availability: Some("online".to_string()),
        pool_metadata_status: Some("fresh".to_string()),
        rebalance_metadata_status: Some("fresh".to_string()),
        capacity_status: Some("fresh".to_string()),
        observed_at: Some(timestamp),
    };

    let (_raw_json, value) = assert_golden_struct("pool_status_drained.json", &status);
    assert_eq!(value["usedSize"], json!(0));
    assert_eq!(value["used"], json!(0.0));
    assert_eq!(value["currentSize"], value["totalSize"]);
    assert_eq!(value["decommissionInfo"]["currentSize"], value["totalSize"]);
    assert_eq!(value["decommissionInfo"]["complete"], json!(true));
}

#[test]
fn golden_rebalance_status_stopping_wire_contract() {
    let stop_time = fixed_utc(2026, Month::January, 15, 12, 5, 0);
    let last_error = "peer node-2:9000 timed out acknowledging rebalance stop";

    let status = RebalanceAdminStatus {
        id: "01946a10-7c00-7000-8000-000000000001".to_string(),
        pools: vec![
            RebalancePoolStatus {
                id: 0,
                status: RebalStatus::Started.to_string(),
                stopping: true,
                used: 0.42,
                last_error: Some(last_error.to_string()),
                cleanup_warnings: RebalanceCleanupWarnings::default(),
                progress: Some(RebalPoolProgress {
                    num_objects: 320,
                    num_versions: 340,
                    bytes: 2_147_483_648,
                    remaining_buckets: 2,
                    bucket: "analytics-lake".to_string(),
                    object: "2026/01/part-00042.parquet".to_string(),
                    elapsed: 180,
                    eta: 240,
                }),
            },
            RebalancePoolStatus {
                id: 1,
                status: RebalStatus::None.to_string(),
                stopping: false,
                used: 0.0,
                last_error: None,
                cleanup_warnings: RebalanceCleanupWarnings::default(),
                progress: None,
            },
        ],
        stopped_at: Some(stop_time),
        stop_propagation: RebalanceStopPropagationStatus {
            last_attempt_at: Some(stop_time),
            failed_peers: vec!["node-2:9000".to_string()],
            terminal_reload_attempt_at: None,
            terminal_reload_failed_peers: Vec::new(),
            pending_terminal_reload: true,
        },
    };

    let (raw_json, value) = assert_golden_struct("rebalance_status_stopping.json", &status);
    assert!(value.get("message").is_none(), "rebalance status has no top-level message");
    assert_eq!(value["pools"][0]["stopping"], json!(true));
    assert_eq!(value["pools"][0]["lastError"], json!(last_error));
    assert_eq!(value["pools"][1]["used"], json!(0.0));

    let roundtrip: RebalanceAdminStatus = serde_json::from_str(&raw_json).expect("RebalanceAdminStatus must round-trip");
    assert!(roundtrip.pools[0].stopping);
    assert_eq!(roundtrip.pools[0].last_error.as_deref(), Some(last_error));
}

#[test]
fn golden_bucket_quota_unmeasured_wire_contract() {
    let fractional_quota_bytes = 1_610_612_736u64; // 1.5 GiB (1536 MiB)
    let response = BucketQuotaResponse {
        bucket: "analytics-lake".to_string(),
        quota: Some(fractional_quota_bytes),
        size: None,
        quota_type: rustfs_config::QUOTA_TYPE_HARD.to_string(),
        reservation_protocol: Some(2),
    };

    let (_raw_json, value) = assert_golden_struct("bucket_quota_unmeasured.json", &response);
    assert_eq!(value["quota"], json!(fractional_quota_bytes));
    assert_eq!(value["size"], Value::Null, "unmeasured bucket usage must stay null, never 0");
    assert_eq!(value["quota_type"], json!("HARD"));
    assert_eq!(value["reservation_protocol"], json!(2));

    let put_req: SetBucketQuotaRequest = serde_json::from_value(json!({
        "quota": fractional_quota_bytes,
        "quota_type": "HARD",
        "reservation_protocol": 2,
    }))
    .expect("SetBucketQuotaRequest must accept exact fractional GiB bytes");
    assert_eq!(put_req.quota, Some(fractional_quota_bytes));
    assert_eq!(put_req.quota_type, "HARD");
    assert_eq!(put_req.reservation_protocol, Some(2));
}

#[test]
fn golden_service_account_wire_contract() {
    let response = InfoServiceAccountResp {
        parent_user: "alice".to_string(),
        account_status: "on".to_string(),
        implied_policy: true,
        policy: None,
        name: Some("ci-deploy-key".to_string()),
        description: Some("Read-only deployment key".to_string()),
        expiration: None,
    };

    let (raw_json, value) = assert_golden_struct("service_account.json", &response);
    assert_eq!(value["impliedPolicy"], json!(true));
    assert!(value.get("policy").is_none(), "implied policy omits inline policy");
    assert!(value.get("expiration").is_none(), "unlimited native service account omits expiration");

    let roundtrip: InfoServiceAccountResp = serde_json::from_str(&raw_json).expect("InfoServiceAccountResp must round-trip");
    assert_eq!(roundtrip, response);

    // Epoch-0 sentinel deserialize & validation check: Console sends 1970-01-01T00:00:00Z
    // to clear an existing expiration back to never-expire, distinct from omitting/nulling.
    let clear_expiry_req: UpdateServiceAccountReq = serde_json::from_value(json!({
        "newName": "ci-deploy-key",
        "newDescription": "Read-only deployment key",
        "newStatus": "on",
        "newExpiration": "1970-01-01T00:00:00Z",
    }))
    .expect("epoch-0 expiration sentinel must deserialize");
    assert_eq!(clear_expiry_req.new_expiration, Some(OffsetDateTime::UNIX_EPOCH));
    assert!(clear_expiry_req.validate().is_ok(), "epoch-0 sentinel must pass validation");

    let keep_expiry_req: UpdateServiceAccountReq = serde_json::from_value(json!({
        "newName": "ci-deploy-key",
        "newExpiration": null,
    }))
    .expect("null newExpiration must deserialize");
    assert_eq!(keep_expiry_req.new_expiration, None);
    assert!(keep_expiry_req.validate().is_ok());
}

#[test]
fn golden_site_replication_resync_wire_contract() {
    let created_at = fixed_utc(2026, Month::January, 15, 11, 0, 0);
    let started_at = fixed_utc(2026, Month::January, 15, 11, 0, 5);
    let updated_at = fixed_utc(2026, Month::January, 15, 11, 12, 30);

    let status = SRResyncOpStatus {
        op_type: "status".to_string(),
        resync_id: "resync-2026-01-15-01".to_string(),
        status: "failed".to_string(),
        state: "running".to_string(),
        buckets: vec![
            ResyncBucketStatus {
                bucket: "pending-bucket".to_string(),
                target_arn: "arn:rustfs:replication:us-east-1:site-b:pending-bucket".to_string(),
                status: "pending".to_string(),
                err_detail: String::new(),
                created_at: Some(created_at),
                started_at: None,
                updated_at: Some(created_at),
                completed_at: None,
                generation: 1,
                replicated_objects: 0,
                replicated_bytes: 0,
                failed_objects: 0,
                failed_bytes: 0,
            },
            ResyncBucketStatus {
                bucket: "running-bucket".to_string(),
                target_arn: "arn:rustfs:replication:us-east-1:site-b:running-bucket".to_string(),
                status: "running".to_string(),
                err_detail: String::new(),
                created_at: Some(created_at),
                started_at: Some(started_at),
                updated_at: Some(updated_at),
                completed_at: None,
                generation: 1,
                replicated_objects: 120,
                replicated_bytes: 524_288_000,
                failed_objects: 0,
                failed_bytes: 0,
            },
            ResyncBucketStatus {
                bucket: "failed-bucket".to_string(),
                target_arn: "arn:rustfs:replication:us-east-1:site-b:failed-bucket".to_string(),
                status: "failed".to_string(),
                err_detail: "peer site-b returned 503 SlowDown".to_string(),
                created_at: Some(created_at),
                started_at: Some(started_at),
                updated_at: Some(updated_at),
                completed_at: Some(updated_at),
                generation: 1,
                replicated_objects: 0,
                replicated_bytes: 0,
                failed_objects: 2,
                failed_bytes: 4_096,
            },
        ],
        err_detail: String::new(),
        created_at: Some(created_at),
        started_at: Some(started_at),
        updated_at: Some(updated_at),
        completed_at: None,
        generation: 1,
        total_buckets: 3,
        pending_buckets: 1,
        running_buckets: 1,
        completed_buckets: 0,
        failed_buckets: 1,
        canceled_buckets: 0,
        replicated_objects: 120,
        replicated_bytes: 524_288_000,
        failed_objects: 2,
        failed_bytes: 4_096,
        truncated: false,
        next_continuation_token: String::new(),
    };

    let (raw_json, value) = assert_golden_struct("site_replication_resync.json", &status);
    assert_eq!(value["state"], json!("running"));
    assert_eq!(value["status"], json!("failed"));
    assert_eq!(value["pendingBuckets"], json!(1));
    assert_eq!(value["runningBuckets"], json!(1));
    assert_eq!(value["failedBuckets"], json!(1));
    assert!(
        value.get("completedBuckets").is_none(),
        "zero completedBuckets is omitted by skip_serializing_if"
    );
    assert!(
        value.get("canceledBuckets").is_none(),
        "zero canceledBuckets is omitted by skip_serializing_if"
    );

    let roundtrip: SRResyncOpStatus = serde_json::from_str(&raw_json).expect("SRResyncOpStatus must round-trip");
    assert_eq!(roundtrip.buckets.len(), 3);
    assert_eq!(roundtrip.pending_buckets, 1);
    assert_eq!(roundtrip.running_buckets, 1);
    assert_eq!(roundtrip.failed_buckets, 1);
    assert_eq!(roundtrip.completed_buckets, 0);
}

#[test]
fn golden_background_heal_status_wire_contract() {
    let info = BackgroundHealInfo {
        bitrot_start_time: Some("2026-01-15T12:00:00Z".parse().expect("valid jiff timestamp")),
        bitrot_start_cycle: 4,
        current_scan_mode: HealScanMode::Normal,
    };
    let coverage = BackgroundHealCoverage {
        expected: 4,
        responded: 4,
        unknown: 0,
        reasons: BTreeSet::new(),
    };

    let encoded = encode_background_heal_status(
        &info,
        HealRuntimeState::Idle,
        HealOperationsSnapshot::default(),
        None,
        42,
        true,
        &coverage,
    )
    .expect("encode background heal status");

    let (raw_json, value) = assert_golden_bytes("background_heal_status.json", &encoded);
    assert_eq!(value["state"], json!("idle"));
    assert_eq!(value["healQueueLength"], json!(0));
    assert_eq!(value["healActiveTasks"], json!(0));
    assert_eq!(value["healed_items"], json!(42));
    assert!(
        value.get("read_repair_count").is_none(),
        "zero read_repair_count is omitted by skip_serializing_if"
    );
    assert_eq!(value["eexist_failures"], json!(0));
    assert_eq!(value["clusterStatusComplete"], json!(true));
    assert!(value.get("progress").is_none());

    let decoded: MadminBackgroundHealStatus =
        serde_json::from_str(&raw_json).expect("madmin BackgroundHealStatus client type must decode golden JSON");
    assert_eq!(decoded.state, "idle");
    assert!(decoded.cluster_status_complete);
    assert_eq!(decoded.extra.get("healed_items"), Some(&json!(42)));
}

#[test]
fn golden_fixture_directory_matches_expected_manifest() {
    if should_update_golden() {
        return;
    }

    let mut actual_files: Vec<String> = fs::read_dir(golden_dir())
        .expect("read contracts/golden directory")
        .map(|entry| {
            entry
                .expect("read directory entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .filter(|name| name.ends_with(".json"))
        .collect();
    actual_files.sort();

    let expected_files: Vec<String> = EXPECTED_GOLDEN_FILES.iter().map(|name| (*name).to_string()).collect();
    assert_eq!(
        actual_files, expected_files,
        "contracts/golden must contain exactly the verified golden wire-contract fixtures"
    );
}
