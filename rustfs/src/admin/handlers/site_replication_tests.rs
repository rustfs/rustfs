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

use super::*;
use rustfs_madmin::SRSessionPolicy;

#[test]
#[serial_test::serial]
fn replicated_cors_policy_uses_compatible_action_names() {
    crate::app::gating_test_env::run_large_stack_test("replicated-cors-policy", || async {
        let context = crate::app::gating_test_env::shared_gating_ambient().await;
        let bucket = format!("cors-replica-{}", uuid::Uuid::new_v4().simple());
        context
            .object_store()
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let policy = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Deny", "Principal": "*", "Action": ["s3:GETBUCKETCORS", "s3:PutBucketCORS", "s3:DeleteBucketCORS"],
                "Resource": format!("arn:aws:s3:::{bucket}")
            }]
        });
        apply_bucket_meta_item(SRBucketMeta {
            r#type: "policy".to_owned(),
            bucket: bucket.clone(),
            policy: Some(policy),
            ..Default::default()
        })
        .await
        .expect("apply replicated policy");
        let metadata = metadata_sys::get(&bucket).await.expect("replicated bucket metadata");
        let stored: Value = serde_json::from_slice(&metadata.policy_config_json).expect("stored policy");
        assert_eq!(
            stored["Statement"][0]["Action"],
            serde_json::json!(["s3:GetBucketCors", "s3:PutBucketCors", "s3:DeleteBucketCors"])
        );
    });
}

#[test]
fn peer_states_preserve_each_sites_actual_membership_and_metadata() {
    let local = SRStateInfo {
        name: "local".to_string(),
        peers: BTreeMap::from([(
            "actual-remote".to_string(),
            PeerInfo {
                deployment_id: "actual-remote".to_string(),
                endpoint: "http://remote:9000".to_string(),
                ..Default::default()
            },
        )]),
        updated_at: Some(OffsetDateTime::UNIX_EPOCH),
        api_version: Some("1".to_string()),
    };
    let remote = SRStateInfo {
        name: "remote-reported-name".to_string(),
        peers: BTreeMap::from([(
            "legacy-placeholder".to_string(),
            PeerInfo {
                deployment_id: "legacy-placeholder".to_string(),
                endpoint: "http://local:9000".to_string(),
                ..Default::default()
            },
        )]),
        updated_at: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(10)),
        api_version: None,
    };
    let infos = BTreeMap::from([
        (
            "local".to_string(),
            SRInfo {
                state: local.clone(),
                ..Default::default()
            },
        ),
        (
            "remote".to_string(),
            SRInfo {
                state: remote.clone(),
                ..Default::default()
            },
        ),
    ]);
    let states = peer_states_from_infos(infos, &HashSet::from(["local".to_string(), "remote".to_string()]));
    assert_eq!(states.len(), 2);
    assert_eq!(serde_json::to_value(&states["local"]).unwrap(), serde_json::to_value(local).unwrap());
    assert_eq!(serde_json::to_value(&states["remote"]).unwrap(), serde_json::to_value(remote).unwrap());
}

#[test]
fn peer_states_omit_unreachable_peers_instead_of_defaulting_them() {
    let infos = BTreeMap::from([
        ("local".to_string(), SRInfo::default()),
        ("offline".to_string(), SRInfo::default()),
    ]);
    let states = peer_states_from_infos(infos, &HashSet::from(["local".to_string()]));
    assert_eq!(states.len(), 1);
    assert!(states.contains_key("local"));
    assert!(!states.contains_key("offline"));
}

#[test]
fn peer_states_preserve_a_reachable_peers_empty_membership() {
    let states = peer_states_from_infos(
        BTreeMap::from([(
            "remote".to_string(),
            SRInfo {
                enabled: false,
                state: SRStateInfo {
                    name: "remote".to_string(),
                    ..Default::default()
                },
                ..Default::default()
            },
        )]),
        &HashSet::from(["remote".to_string()]),
    );
    assert_eq!(states["remote"].name, "remote");
    assert!(states["remote"].peers.is_empty());
    assert!(states["remote"].updated_at.is_none());
    assert!(states["remote"].api_version.is_none());
}

/// A peer the status probe could not reach must render as offline.
///
/// Regression: `build_metrics_summary` used to hardcode `online: true` and
/// only ever emitted the local deployment, so a peer outage was invisible
/// on the status page — `Link: ● online` stayed green through a multi-minute
/// outage while replication was failing.
#[test]
fn peer_metric_entry_reports_unreachable_peer_as_offline() {
    let heartbeat_last_online = OffsetDateTime::UNIX_EPOCH;
    let entry = peer_metric_entry(
        "remote-deployment",
        "http://remote.example:9000",
        false,
        false,
        (5_000_000_000, Some(heartbeat_last_online)),
        (4096, 8),
        TimedErrStats::default(),
    );

    assert!(!entry.online, "an unreachable peer must not be reported online");
    assert_eq!(entry.total_downtime_ns, 5_000_000_000);
    assert_eq!(
        entry.last_online,
        Some(heartbeat_last_online),
        "an offline peer keeps the heartbeat's last-seen instead of being stamped 'now'"
    );
}

/// Node-local replication counters must not be copied onto remote entries,
/// or a two-site cluster would double-count its own traffic.
#[test]
fn peer_metric_entry_keeps_replication_counters_on_the_local_entry() {
    let local = peer_metric_entry(
        "local",
        "http://local.example:9000",
        true,
        true,
        (0, None),
        (4096, 8),
        TimedErrStats::default(),
    );
    let remote = peer_metric_entry(
        "remote",
        "http://remote.example:9000",
        false,
        true,
        (0, None),
        (4096, 8),
        TimedErrStats::default(),
    );

    assert_eq!(local.replicated_size, 4096);
    assert_eq!(local.replicated_count, 8);
    assert_eq!(remote.replicated_size, 0);
    assert_eq!(remote.replicated_count, 0);
    assert!(remote.online, "a reachable remote peer is still online");
}

#[test]
fn peer_metric_entry_wires_local_replication_failures() {
    let source = include_str!("site_replication.rs");
    let body = source
        .split("fn peer_metric_entry(")
        .nth(1)
        .and_then(|rest| rest.split("fn build_metrics_summary").next())
        .expect("peer metric builder");

    assert!(body.contains("failed:"), "the local site metric must expose failed replication totals");

    let failures = TimedErrStats {
        totals: RStat { count: 3.0, bytes: 900 },
        ..Default::default()
    };
    let local = peer_metric_entry("local", "http://local", true, true, (0, None), (0, 0), failures.clone());
    let remote = peer_metric_entry("remote", "http://remote", false, true, (0, None), (0, 0), failures);
    assert_eq!(local.failed.totals.count, 3.0);
    assert_eq!(local.failed.totals.bytes, 900);
    assert_eq!(remote.failed.totals.count, 0.0, "node-local failures must not be copied to peers");
}

#[test]
fn test_rotation_secret_candidates_try_the_installed_secret_before_the_new_one() {
    let mut pending = PendingRotation {
        id: "rotation-id".to_string(),
        access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
        parent: "root".to_string(),
        new_secret_key: "new-secret".to_string(),
        ..Default::default()
    };

    // Fresh rotation: nothing persisted yet, the installed secret is still
    // the pre-rotation one the peers hold — it must be tried first.
    assert_eq!(
        rotation_secret_candidates(&pending, Some("old-secret".to_string())),
        ["old-secret", "new-secret"]
    );

    // Resume after a failed first push: the old secret was persisted by
    // that attempt, and the installed secret is already the new one.
    pending.secret_candidates = vec!["old-secret".to_string()];
    assert_eq!(
        rotation_secret_candidates(&pending, Some("new-secret".to_string())),
        ["old-secret", "new-secret"]
    );

    // An unreadable installed secret must still leave the push a candidate.
    pending.secret_candidates = Vec::new();
    assert_eq!(rotation_secret_candidates(&pending, None), ["new-secret"]);
}
use axum::{Router, extract::State, routing::any};
use base64_simd::STANDARD as BASE64_STANDARD;
use http::Uri;
use rustfs_madmin::{SRBucketInfo, SRIAMPolicy};
use rustfs_policy::policy::action::S3Action;
use rustfs_tls_runtime::GlobalPublishedOutboundTlsState;
use serial_test::serial;
use std::sync::{
    Arc, Mutex as StdMutex,
    atomic::{AtomicBool, Ordering},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[test]
fn sts_replication_restores_groups_from_signed_claims() {
    let claims = HashMap::from([("groups".to_string(), serde_json::json!(["devs", "auditors"]))]);

    assert_eq!(
        string_list_claim(&claims, "groups"),
        Some(vec!["devs".to_string(), "auditors".to_string()])
    );
}

#[test]
fn oidc_sts_replication_uses_signed_policy_instead_of_virtual_parent_mapping() {
    let verified_claims = HashMap::from([(OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String("openid=parent".to_string()))]);
    let legacy_claims = HashMap::new();

    assert!(sts_replication_compatibility_policy(&verified_claims, "readonly").is_none());
    assert_eq!(sts_replication_compatibility_policy(&legacy_claims, "readonly"), Some("readonly"));
}

/// Publish a ready IAM app context so `apply_iam_item` gets past its IAM guard.
/// Tests using this real storage fixture keep the `durable_iam_state_` prefix so
/// nextest reserves capacity while their internal races retain production deadlines.
async fn publish_ready_iam_context() {
    if current_iam_handle().is_none() {
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("site_replication_iam_item")
            .disk_count(1)
            .init_bucket_metadata(false)
            .build()
            .await;
        publish_iam_context(&env).await;
    }
    assert!(current_iam_handle().is_some(), "test IAM should be published");
}

async fn publish_iam_context(env: &rustfs_test_utils::TestECStoreEnv) {
    use crate::admin::runtime_sources::{AppContext, publish_test_app_context};
    use rustfs_iam::store::{Store as _, object::IAM_CONFIG_PREFIX};

    let _ = rustfs_credentials::init_global_action_credentials(
        Some("TESTROOTACCESSKEY".to_string()),
        Some("TESTROOTSECRET123".to_string()),
    );
    rustfs_iam::store::object::ObjectStore::new(Arc::clone(&env.ecstore))
        .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
        .await
        .expect("seed IAM format");
    let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore))
        .await
        .expect("build test IAM");
    publish_test_app_context(Arc::new(AppContext::with_default_interfaces(
        Arc::clone(&env.ecstore),
        iam,
        Arc::new(rustfs_kms::KmsServiceManager::new()),
    )));
}

fn replicated_sts_item(item_type: &str) -> SRIAMItem {
    SRIAMItem {
        r#type: item_type.to_string(),
        sts_credential: Some(rustfs_madmin::SRSTSCredential {
            access_key: "REPLICATEDSTSACCESS".to_string(),
            secret_key: "replicatedStsSecret123".to_string(),
            session_token: "not-a-valid-session-token".to_string(),
            parent_user: "replicated-sts-parent".to_string(),
            parent_policy_mapping: String::new(),
            parent_updated_at: None,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        }),
        updated_at: Some(OffsetDateTime::UNIX_EPOCH),
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
        ..Default::default()
    }
}

// --- Review regressions on rustfs#7195 (backlog#2289 / #2291 / #2292):
// delivery order and concurrency through the real receiver.

/// Two-peer state so the apply transaction's persist keeps the state
/// object (a single-peer state is cleared on write) and the deletion
/// marks it records survive between items.
async fn seed_two_peer_state_for_iam_apply() {
    let seed = SiteReplicationState {
        peers: BTreeMap::from([
            (
                "site-a".to_string(),
                PeerInfo {
                    deployment_id: "site-a".to_string(),
                    ..peer("site-a", "https://a.example:9000")
                },
            ),
            (
                "site-b".to_string(),
                PeerInfo {
                    deployment_id: "site-b".to_string(),
                    ..peer("site-b", "https://b.example:9000")
                },
            ),
        ]),
        iam_marks_since: Some(OffsetDateTime::now_utc() - time::Duration::days(1)),
        ..Default::default()
    };
    save_site_replication_state(&seed).await.expect("seed state");
}

async fn clear_seeded_state() {
    save_site_replication_state(&SiteReplicationState::default())
        .await
        .expect("clear state");
}

fn sr_item(item_type: &str, updated_at: OffsetDateTime) -> SRIAMItem {
    SRIAMItem {
        r#type: item_type.to_string(),
        updated_at: Some(updated_at),
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
        ..Default::default()
    }
}

fn allow_actions_policy(actions: &[&str]) -> serde_json::Value {
    serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Action": actions, "Resource": ["arn:aws:s3:::*"]}]
    })
}

fn sr_policy_item(name: &str, body: serde_json::Value, updated_at: OffsetDateTime) -> SRIAMItem {
    let mut item = sr_item("policy", updated_at);
    item.name = name.to_string();
    item.policy = Some(body);
    item
}

fn sr_mapping_item(user: &str, policy: &str, updated_at: OffsetDateTime) -> SRIAMItem {
    let mut item = sr_item("policy-mapping", updated_at);
    item.policy_mapping = Some(SRPolicyMapping {
        user_or_group: user.to_string(),
        user_type: 0,
        is_group: false,
        policy: policy.to_string(),
        ..Default::default()
    });
    item
}

fn sr_group_item(group: &str, members: &[&str], is_remove: bool, updated_at: OffsetDateTime) -> SRIAMItem {
    sr_group_item_with_status(group, members, is_remove, rustfs_madmin::GroupStatus::Enabled, updated_at)
}

fn sr_group_item_with_status(
    group: &str,
    members: &[&str],
    is_remove: bool,
    status: rustfs_madmin::GroupStatus,
    updated_at: OffsetDateTime,
) -> SRIAMItem {
    let mut item = sr_item("group-info", updated_at);
    item.group_info = Some(SRGroupInfo {
        update_req: rustfs_madmin::GroupAddRemove {
            group: group.to_string(),
            members: members.iter().map(|member| member.to_string()).collect(),
            status,
            is_remove,
        },
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
        ..Default::default()
    });
    item
}

fn sr_user_item(access_key: &str, user_req: Option<rustfs_madmin::AddOrUpdateUserReq>, updated_at: OffsetDateTime) -> SRIAMItem {
    let mut item = sr_item("iam-user", updated_at);
    item.iam_user = Some(SRIAMUser {
        access_key: access_key.to_string(),
        is_delete_req: user_req.is_none(),
        user_req,
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
    });
    item
}

fn user_req(secret_key: &str, status: rustfs_madmin::AccountStatus) -> rustfs_madmin::AddOrUpdateUserReq {
    rustfs_madmin::AddOrUpdateUserReq {
        secret_key: secret_key.to_string(),
        policy: None,
        status,
    }
}

fn sr_service_account_create_item(parent: &str, access_key: &str, status: &str, updated_at: OffsetDateTime) -> SRIAMItem {
    let mut item = sr_item("service-account", updated_at);
    item.svc_acc_change = Some(SRSvcAccChange {
        create: Some(SRSvcAccCreate {
            parent: parent.to_string(),
            access_key: access_key.to_string(),
            secret_key: "replicated-svc-secret-123".to_string(),
            groups: Vec::new(),
            claims: HashMap::new(),
            session_policy: rustfs_madmin::SRSessionPolicy::default(),
            status: status.to_string(),
            name: String::new(),
            description: String::new(),
            expiration: None,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        }),
        ..Default::default()
    });
    item
}

async fn stored_policy_json(name: &str) -> (String, Option<OffsetDateTime>) {
    let iam = current_iam_handle().expect("test IAM");
    let doc = iam.get_policy_doc(name).await.expect("policy doc");
    (serde_json::to_string(&doc.policy).expect("serialize policy"), doc.update_date)
}

#[tokio::test]
#[serial]
async fn durable_iam_state_legacy_bootstrap_user_leaves_grants_to_policy_mappings() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let user = "sr-bootstrap-mapped-user";
    let user_time = OffsetDateTime::now_utc() - time::Duration::hours(2);
    let mapping_time = user_time - time::Duration::minutes(5);
    let user_type = rustfs_iam::store::UserType::Reg;
    let mut request = user_req("bootstrap-user-secret", rustfs_madmin::AccountStatus::Enabled);
    request.policy = Some("readwrite".to_string());
    apply_iam_item(sr_user_item(user, Some(request), user_time))
        .await
        .expect("legacy user snapshot");
    assert_eq!(iam.get_user(user).await.expect("user").update_at, Some(user_time));
    assert!(iam.get_mapped_policy_record(user, user_type, false).await.is_none());

    apply_iam_item(sr_mapping_item(user, "readonly", mapping_time))
        .await
        .expect("separate mapping");
    let mapping = iam.get_mapped_policy_record(user, user_type, false).await.expect("mapping");
    assert_eq!(mapping.policies, "readonly");
    assert_eq!(mapping.update_at, mapping_time);
    clear_seeded_state().await;
}

/// Review finding on rustfs#7195 (P1): two source edits T1 < T2 that both
/// predate their delivery. The record T1 writes must carry T1 — not the
/// later receive time — or T2 is judged stale against it and the newer
/// revoke is silently dropped. Exercised through the real receiver for
/// every gated item type.
#[tokio::test]
#[serial]
async fn durable_iam_state_apply_iam_item_applies_delayed_in_order_updates_through_the_receiver() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let t1 = OffsetDateTime::now_utc() - time::Duration::hours(2);
    let t2 = t1 + time::Duration::minutes(5);

    // policy: the grant, then the narrower revision.
    let policy = "sr-delayed-order-policy";
    apply_iam_item(sr_policy_item(policy, allow_actions_policy(&["s3:GetObject", "s3:PutObject"]), t1))
        .await
        .expect("T1 grant");
    apply_iam_item(sr_policy_item(policy, allow_actions_policy(&["s3:GetObject"]), t2))
        .await
        .expect("T2 narrowed body");
    let (stored, stamp) = stored_policy_json(policy).await;
    assert_eq!(stamp, Some(t2), "the stored stamp is the source time of the last applied edit");
    assert!(
        !stored.contains("s3:PutObject"),
        "the narrower T2 body must replace the T1 grant: {stored}"
    );

    // policy-mapping: attach the wide policy, then the narrow one.
    for (name, actions) in [
        ("sr-delayed-order-wide", &["s3:*"][..]),
        ("sr-delayed-order-narrow", &["s3:GetObject"][..]),
    ] {
        let body: rustfs_policy::policy::Policy = serde_json::from_value(allow_actions_policy(actions)).expect("policy body");
        iam.set_policy(name, body).await.expect("local policy");
    }
    let user = "sr-delayed-order-user";
    iam.create_user(user, &user_req("mapped-secret-key-123", rustfs_madmin::AccountStatus::Enabled))
        .await
        .expect("mapped user");
    apply_iam_item(sr_mapping_item(user, "sr-delayed-order-wide", t1))
        .await
        .expect("T1 attach");
    apply_iam_item(sr_mapping_item(user, "sr-delayed-order-narrow", t2))
        .await
        .expect("T2 attach");
    let mapping = iam
        .get_mapped_policy_record(user, rustfs_iam::store::UserType::Reg, false)
        .await
        .expect("mapping");
    assert_eq!(mapping.policies, "sr-delayed-order-narrow");
    assert_eq!(mapping.update_at, t2);

    // group: add the member, then remove it.
    let member = "sr-delayed-order-member";
    iam.create_user(member, &user_req("member-secret-key-123", rustfs_madmin::AccountStatus::Enabled))
        .await
        .expect("member");
    let group = "sr-delayed-order-group";
    apply_iam_item(sr_group_item(group, &[member], false, t1))
        .await
        .expect("T1 add");
    apply_iam_item(sr_group_item(group, &[member], true, t2))
        .await
        .expect("T2 remove");
    let info = iam.get_group_info(group).await.expect("group");
    assert!(info.members.is_empty(), "the T2 removal must land after the delayed T1 add");
    assert_eq!(info.update_at, Some(t2));

    // iam-user: create enabled, then the status-only disable.
    let access_key = "sr-delayed-order-account";
    apply_iam_item(sr_user_item(
        access_key,
        Some(user_req("account-secret-key-123", rustfs_madmin::AccountStatus::Enabled)),
        t1,
    ))
    .await
    .expect("T1 create");
    apply_iam_item(sr_user_item(access_key, Some(user_req("", rustfs_madmin::AccountStatus::Disabled)), t2))
        .await
        .expect("T2 disable");
    let identity = iam.get_user(access_key).await.expect("user");
    assert_eq!(identity.credentials.status, "off", "the T2 disable must land after the delayed T1 create");
    assert_eq!(identity.update_at, Some(t2));

    clear_seeded_state().await;
}

/// A group item changes some members, but the group has one time. A change that arrives after a
/// newer one of other members still counts, or a removed member keeps access here for good.
#[tokio::test]
#[serial]
async fn durable_iam_state_apply_group_member_changes_are_judged_per_member() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let group = "sr-per-member-group";
    let [alice, bob, carol, dave] = ["alice", "bob", "carol", "dave"].map(|name| format!("sr-per-member-{name}"));
    let start = OffsetDateTime::now_utc() - time::Duration::hours(2);
    let at = |minutes| start + time::Duration::minutes(minutes);
    for name in [&alice, &bob, &carol, &dave] {
        let create = user_req("member-secret-key-123", rustfs_madmin::AccountStatus::Enabled);
        apply_iam_item(sr_user_item(name, Some(create), at(0))).await.expect("member");
    }
    let members = || async {
        let info = iam.get_group_info(group).await.expect("group");
        let mut members = info.members;
        members.sort();
        (members, info.update_at.expect("group time"))
    };
    apply_iam_item(sr_group_item(group, &[&alice, &bob], false, at(1)))
        .await
        .expect("create");
    apply_iam_item(sr_group_item(group, &[&carol], false, at(9)))
        .await
        .expect("newest change");

    apply_iam_item(sr_group_item(group, &[&alice], true, at(5)))
        .await
        .expect("late removal");
    assert_eq!(members().await, (vec![bob.clone(), carol.clone()], at(9)), "a late removal still holds");
    apply_iam_item(sr_group_item(group, &[&dave], false, at(5)))
        .await
        .expect("late add");
    let all = vec![bob.clone(), carol.clone(), dave.clone()];
    assert_eq!(members().await, (all.clone(), at(9)), "a late add still holds");

    // Superseded by a newer change of the same member.
    apply_iam_item(sr_group_item(group, &[&alice], false, at(3)))
        .await
        .expect("older add");
    apply_iam_item(sr_group_item(group, &[&carol], true, at(5)))
        .await
        .expect("older removal");
    assert_eq!(members().await, (all, at(9)));

    // The snapshot carries the group's own time, not that of a policy attached earlier or later.
    iam.set_policy(
        "sr-per-member-policy",
        serde_json::from_value(allow_actions_policy(&["s3:GetObject"])).expect("policy"),
    )
    .await
    .expect("policy");
    let mut mapping = sr_mapping_item(group, "sr-per-member-policy", at(2));
    if let Some(mapping) = mapping.policy_mapping.as_mut() {
        mapping.is_group = true;
        mapping.user_type = -1;
    }
    apply_iam_item(mapping).await.expect("group policy");
    let snapshot = crate::site_replication::load_iam_info_snapshot_for_test().await;
    assert_eq!(snapshot.group_desc_map[group].updated_at, Some(at(9)));

    // Deleting a member keeps a newer time of the group, so that the changes made since arrive.
    apply_iam_item(sr_user_item(&bob, None, at(6))).await.expect("delete user");
    assert_eq!(members().await, (vec![carol, dave], at(9)));
    clear_seeded_state().await;
}

/// Site replication judges an item before the record is locked. The write itself must not undo a newer edit, and an
/// edit made here has to be later than a record from a site whose clock is ahead.
#[tokio::test]
#[serial]
async fn durable_iam_state_records_keep_the_newest_edit_in_any_order_of_writes() {
    publish_ready_iam_context().await;
    let iam = current_iam_handle().expect("test IAM");
    let now = OffsetDateTime::now_utc();
    let (older, ahead) = (now - time::Duration::minutes(5), now + time::Duration::minutes(5));
    let policy = |action: &str| {
        let document = format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":["{action}"],"Resource":["arn:aws:s3:::*"]}}]}}"#
        );
        Policy::parse_config(document.as_bytes()).expect("policy")
    };
    let user = |secret: &str| user_req(secret, rustfs_madmin::AccountStatus::Enabled);

    for name in ["order-a", "order-b"] {
        iam.set_policy_at(name, policy("s3:GetObject"), ahead)
            .await
            .expect("newer policy");
        assert_eq!(
            iam.set_policy_at(name, policy("s3:PutObject"), older)
                .await
                .expect("late policy"),
            ahead
        );
    }
    let document = iam.get_policy_doc("order-a").await.expect("policy document");
    assert_eq!(document.update_date, Some(ahead));
    assert!(iam.set_policy("order-a", policy("s3:PutObject")).await.expect("local policy") > ahead);

    iam.create_user_at("order-user", &user("newerSecret123"), ahead)
        .await
        .expect("newer user");
    iam.create_user_at("order-user", &user("olderSecret123"), older)
        .await
        .expect("late user");
    let status = rustfs_madmin::AccountStatus::Disabled;
    iam.set_user_status_at("order-user", status, older)
        .await
        .expect("late status");
    let stored = iam.get_user("order-user").await.expect("user");
    assert_eq!(stored.credentials.secret_key, "newerSecret123");
    assert_eq!((stored.credentials.status.as_str(), stored.update_at), ("on", Some(ahead)));

    let map = |policy, at| iam.policy_db_set_at("order-user", rustfs_iam::store::UserType::Reg, false, policy, at);
    map("order-a", ahead).await.expect("newer mapping");
    map("order-b", older).await.expect("late mapping");
    map("", older).await.expect("late detach");
    let mapping = iam
        .get_mapped_policy_record("order-user", rustfs_iam::store::UserType::Reg, false)
        .await
        .expect("mapping");
    assert_eq!((mapping.policies.as_str(), mapping.update_at), ("order-a", ahead));

    assert!(
        iam.create_user("order-user", &user("localSecret1234"))
            .await
            .expect("local user")
            > ahead
    );
    let detached = iam
        .policy_db_set("order-user", rustfs_iam::store::UserType::Reg, false, "order-b")
        .await
        .expect("local mapping");
    assert!(detached > ahead);
}

/// Deleting a user changes its groups. They take the time that the deletion has at its source, so that a change made there
/// since still counts here. A group with a later time keeps that.
#[tokio::test]
#[serial]
async fn durable_iam_state_a_replicated_user_deletion_dates_the_groups_of_the_user() {
    publish_ready_iam_context().await;
    let iam = current_iam_handle().expect("test IAM");
    let start = OffsetDateTime::now_utc() - time::Duration::hours(1);
    let at = |minutes| start + time::Duration::minutes(minutes);
    let user = "sr-dated-user";
    let request = user_req("dated-secret-key-123", rustfs_madmin::AccountStatus::Enabled);
    iam.create_user_at(user, &request, at(1)).await.expect("user");
    let groups = [("sr-dated-older", at(2), at(5)), ("sr-dated-newer", at(7), at(7))];
    for (group, changed_at, _) in groups {
        iam.add_users_to_group_at(group, vec![user.to_string()], changed_at)
            .await
            .expect("group");
    }

    assert!(iam.delete_user_at(user, true, at(5)).await.expect("replicated deletion"));
    for (name, _, expected) in groups {
        for source in ["cache", "storage"] {
            let group = iam.get_group_info(name).await.expect("group");
            assert_eq!((group.members.len(), group.update_at), (0, Some(expected)), "{name} in the {source}");
            iam.load_group(name).await.expect("read the group from storage");
        }
    }
}

fn sr_service_account_delete_item(access_key: &str, updated_at: OffsetDateTime) -> SRIAMItem {
    SRIAMItem {
        svc_acc_change: Some(SRSvcAccChange {
            delete: Some(rustfs_madmin::SRSvcAccDelete {
                access_key: access_key.to_string(),
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
            }),
            ..Default::default()
        }),
        ..sr_item("service-account", updated_at)
    }
}

/// A site whose clock is an hour ahead made the records, and every site has them. What is deleted here has to go on a peer too,
/// and what is made here again after that has to arrive.
#[tokio::test]
#[serial]
async fn durable_iam_state_deletions_reach_records_from_a_site_with_a_fast_clock() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let ahead = OffsetDateTime::now_utc() + time::Duration::hours(1);
    let request = || user_req("fast-clock-secret-123", rustfs_madmin::AccountStatus::Enabled);
    let (policy, user, account, group) = ("sr-fast-policy", "sr-fast-user", "sr-fast-account", "sr-fast-group");
    let parent = "sr-fast-parent";
    iam.create_user(parent, &request()).await.expect("parent");
    let body = allow_actions_policy(&["s3:GetObject"]);
    let records = [
        sr_policy_item(policy, body.clone(), ahead),
        sr_user_item(user, Some(request()), ahead),
        sr_service_account_create_item(parent, account, "on", ahead),
        sr_group_item(group, &[parent], false, ahead),
    ];

    // The peer holds the same records, so the receiver gets them once more after the deletions made here.
    for item in records.clone() {
        apply_iam_item(item).await.expect("record from the fast site");
    }
    let members = vec![parent.to_string()];
    let policy_deleted_at = iam.delete_policy(policy, true).await.expect("delete policy");
    let user_deleted_at = iam.delete_user(user, true).await.expect("delete user");
    let account_deleted_at = iam
        .delete_service_account_with_revision(account, true)
        .await
        .expect("delete account")
        .expect("deleted account");
    let removed_at = iam.remove_users_from_group(group, members).await.expect("remove member");
    let group_deleted_at = iam.remove_users_from_group(group, Vec::new()).await.expect("delete group");
    for item in records {
        apply_iam_item(item).await.expect("record of the peer");
    }
    let info = iam.get_group_info(group).await.expect("group of the peer");
    assert_eq!(info.update_at, Some(ahead));

    for deletion in [
        SRIAMItem {
            policy: None,
            ..sr_policy_item(policy, Value::Null, policy_deleted_at)
        },
        sr_user_item(user, None, user_deleted_at),
        sr_service_account_delete_item(account, account_deleted_at),
        sr_group_item(group, &[parent], true, removed_at),
    ] {
        apply_iam_item(deletion).await.expect("deletion");
    }
    assert!(iam.get_policy_doc(policy).await.is_err(), "the policy must be gone");
    assert!(iam.get_user(user).await.is_none(), "the user must be gone");
    assert!(iam.get_user(account).await.is_none(), "the service account must be gone");
    let info = iam.get_group_info(group).await.expect("group without the member");
    assert!(info.members.is_empty(), "the member must be gone: {:?}", info.members);
    apply_iam_item(sr_group_item(group, &[], true, group_deleted_at))
        .await
        .expect("group deletion");
    assert!(iam.get_group_info(group).await.is_none(), "the group must be gone");

    let statement = Policy::parse_config(body.to_string().as_bytes()).expect("policy");
    let made_at = iam.set_policy(policy, statement).await.expect("make policy again");
    assert!(made_at > policy_deleted_at);
    iam.delete_policy(policy, true).await.expect("delete it on the peer");
    apply_iam_item(sr_policy_item(policy, body, made_at))
        .await
        .expect("new policy");
    assert_eq!(stored_policy_json(policy).await.1, Some(made_at), "the new policy must arrive");
    clear_seeded_state().await;
}

/// A user from a site whose clock is ahead is deleted here, and the other member of its group and the group itself go next.
/// A peer hears of all that later. It has to give the group the time that it got here, or it takes what follows for old.
#[tokio::test]
#[serial]
async fn durable_iam_state_group_changes_after_the_deletion_of_a_user_from_a_fast_site_arrive() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let start = OffsetDateTime::now_utc();
    let ahead = start + time::Duration::hours(1);
    let request = || user_req("fast-member-secret-123", rustfs_madmin::AccountStatus::Enabled);
    let (user, member, group) = ("sr-fast-member", "sr-honest-member", "sr-honest-group");
    iam.create_user(member, &request()).await.expect("other member");
    let records = [
        sr_user_item(user, Some(request()), ahead),
        sr_group_item(group, &[user, member], false, start),
    ];
    for item in records.clone() {
        apply_iam_item(item).await.expect("record");
    }
    let deleted_at = iam.delete_user(user, true).await.expect("delete user");
    let changed_at = iam.get_group_info(group).await.expect("group").update_at;
    let members = vec![member.to_string()];
    let removed_at = iam.remove_users_from_group(group, members).await.expect("remove member");
    let group_deleted_at = iam.remove_users_from_group(group, Vec::new()).await.expect("delete group");

    // The peer holds the same records.
    for item in records {
        apply_iam_item(item).await.expect("record of the peer");
    }
    apply_iam_item(sr_user_item(user, None, deleted_at))
        .await
        .expect("user deletion");
    let info = iam.get_group_info(group).await.expect("group of the peer");
    assert_eq!(info.members, [member]);
    assert_eq!(info.update_at, changed_at);
    apply_iam_item(sr_group_item(group, &[member], true, removed_at))
        .await
        .expect("member removal");
    let info = iam.get_group_info(group).await.expect("group without members");
    assert!(info.members.is_empty(), "the member must be gone: {:?}", info.members);
    apply_iam_item(sr_group_item(group, &[], true, group_deleted_at))
        .await
        .expect("group deletion");
    assert!(iam.get_group_info(group).await.is_none(), "the group must be gone");
    clear_seeded_state().await;
}

/// The deletion of a user from a site whose clock is ahead gave the group a later time than a site of an older version has when
/// it disables the group. That site does not say when it set the status, and does not send the change again.
#[tokio::test]
#[serial]
async fn durable_iam_state_a_group_disabled_by_an_older_version_does_not_stay_open() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let start = OffsetDateTime::now_utc();
    let at = |minutes| start + time::Duration::minutes(minutes);
    let request = || Some(user_req("older-version-secret-123", rustfs_madmin::AccountStatus::Enabled));
    let (user, member, group) = ("sr-older-version-user", "sr-older-version-member", "sr-older-version-group");
    for item in [
        sr_user_item(user, request(), at(60)),
        sr_user_item(member, request(), at(0)),
        sr_group_item(group, &[user, member], false, at(0)),
        sr_user_item(user, None, at(61)),
    ] {
        apply_iam_item(item).await.expect("record");
    }
    let status = |status, minutes| sr_group_item_with_status(group, &[], false, status, at(minutes));
    let mut enabled = status(GroupStatus::Enabled, 10);
    stamp_group_change(&mut enabled);

    for (change, expected, reason) in [
        (status(GroupStatus::Disabled, 5), "disabled", "disabled by the older version"),
        (status(GroupStatus::Enabled, 6), "disabled", "its enable names no time"),
        (enabled, "enabled", "enabled after that"),
        (status(GroupStatus::Disabled, 8), "enabled", "disabled before that"),
    ] {
        apply_iam_item(change).await.expect("status");
        let info = iam.get_group_info(group).await.expect("group");
        assert_eq!(info.status, expected, "{reason}");
        assert_eq!((info.members, info.update_at), (vec![member.to_string()], Some(at(61))), "{reason}");
    }
    clear_seeded_state().await;
}

/// A site of an older version sets the status that the group has here already. An older change from another site, which may say
/// when it was made or not, arrives before or after that.
#[tokio::test]
#[serial]
async fn durable_iam_state_a_status_repeated_by_an_older_version_holds_against_an_older_change() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let start = OffsetDateTime::now_utc() - time::Duration::hours(2);
    let at = |minutes| start + time::Duration::minutes(minutes);

    for (repeated, other, expected) in [
        (GroupStatus::Enabled, GroupStatus::Disabled, "enabled"),
        (GroupStatus::Disabled, GroupStatus::Enabled, "disabled"),
    ] {
        for (reversed, dated) in [(false, false), (false, true), (true, false), (true, true)] {
            let group = format!("sr-repeated-status-{expected}-{reversed}-{dated}");
            let change = |status: &GroupStatus, minutes, dated| {
                let mut item = sr_group_item_with_status(&group, &[], false, status.clone(), at(minutes));
                if dated {
                    stamp_group_change(&mut item);
                }
                item
            };
            let mut changes = vec![change(&repeated, 10, false), change(&other, 5, dated)];
            if reversed {
                changes.reverse();
            }
            changes.insert(0, change(&repeated, 3, true));
            for change in changes {
                apply_iam_item(change).await.expect("status");
            }
            let info = iam.get_group_info(&group).await.expect("group");
            assert_eq!((info.status.as_str(), info.update_at), (expected, Some(at(10))), "{group}");
        }
    }
    clear_seeded_state().await;
}

/// Two sites change one record at the same time, and each receives the change of the other one. The removal wins on both.
#[tokio::test]
#[serial]
async fn durable_iam_state_a_deletion_wins_over_a_change_with_the_same_time_in_both_orders() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let start = OffsetDateTime::now_utc() - time::Duration::hours(1);
    let at = start + time::Duration::minutes(5);
    let request = || user_req("tied-secret-key-123", rustfs_madmin::AccountStatus::Enabled);
    let (parent, kept) = ("sr-tied-parent", "sr-tied-kept");
    for member in [parent, kept] {
        iam.create_user_at(member, &request(), start).await.expect("user");
    }

    for deletion_first in [false, true] {
        let name = |kind: &str| format!("sr-tied-{kind}-{deletion_first}");
        let (policy, user, account, group) = (name("policy"), name("user"), name("account"), name("group"));
        iam.add_users_to_group_at(&group, Vec::new(), start).await.expect("group");
        let body = allow_actions_policy(&["s3:GetObject"]);
        for (change, deletion) in [
            (
                sr_policy_item(&policy, body, at),
                SRIAMItem {
                    policy: None,
                    ..sr_policy_item(&policy, Value::Null, at)
                },
            ),
            (sr_user_item(&user, Some(request()), at), sr_user_item(&user, None, at)),
            (
                sr_service_account_create_item(parent, &account, "on", at),
                sr_service_account_delete_item(&account, at),
            ),
            (
                sr_group_item(&group, &[parent, kept], false, at),
                sr_group_item(&group, &[parent], true, at),
            ),
            (sr_mapping_item(parent, "readonly", at), sr_mapping_item(parent, "", at)),
        ] {
            let order = if deletion_first {
                [deletion, change]
            } else {
                [change, deletion]
            };
            for item in order {
                apply_iam_item(item).await.expect("apply");
            }
        }
        assert!(iam.get_policy_doc(&policy).await.is_err(), "policy, deletion first: {deletion_first}");
        assert!(iam.get_user(&user).await.is_none(), "user, deletion first: {deletion_first}");
        assert!(iam.get_user(&account).await.is_none(), "account, deletion first: {deletion_first}");
        let info = iam.get_group_info(&group).await.expect("group");
        assert_eq!(info.members, [kept], "deletion first: {deletion_first}");
        let mapping = iam
            .get_mapped_policy_record(parent, rustfs_iam::store::UserType::Reg, false)
            .await;
        assert!(mapping.is_none(), "mapping, deletion first: {deletion_first}");
    }
    clear_seeded_state().await;
}

/// This site missed a change of the secret. The next change names the status or name only, but gives the whole record its time.
/// The snapshot that the other site still has to send carries the right secret under the same time.
#[tokio::test]
#[serial]
async fn durable_iam_state_a_snapshot_repairs_a_secret_that_was_missed_here() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let start = OffsetDateTime::now_utc() - time::Duration::hours(1);
    let at = |minutes| start + time::Duration::minutes(minutes);
    let status = rustfs_madmin::AccountStatus::Enabled;
    // The old secret sorts after the new one.
    let (old, new) = ("z-missed-old-secret", "a-missed-new-secret");
    let (user, account) = ("sr-missed-user", "sr-missed-account");
    let complete_account = |secret: &str, minutes| {
        let mut item = sr_service_account_create_item(user, account, "on", at(minutes));
        let create = item.svc_acc_change.as_mut().and_then(|change| change.create.as_mut());
        create.expect("create item").secret_key = secret.to_string();
        item
    };
    let renamed_account = SRIAMItem {
        svc_acc_change: Some(SRSvcAccChange {
            update: Some(rustfs_madmin::SRSvcAccUpdate {
                access_key: account.to_string(),
                name: "renamed".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..sr_item("service-account", at(2))
    };

    for item in [
        sr_user_item(user, Some(user_req(old, status.clone())), at(0)),
        complete_account(old, 0),
        sr_user_item(user, Some(user_req("", status.clone())), at(2)),
        renamed_account,
    ] {
        apply_iam_item(item).await.expect("change from the other site");
    }
    for name in [user, account] {
        let stored = iam.get_user(name).await.expect("identity");
        assert_eq!((stored.credentials.secret_key.as_str(), stored.update_at), (old, Some(at(2))), "{name}");
    }

    for item in [
        sr_user_item(user, Some(user_req(new, status)), at(2)),
        complete_account(new, 2),
    ] {
        apply_iam_item(item).await.expect("snapshot of the other site");
    }
    for name in [user, account] {
        let stored = iam.get_user(name).await.expect("identity");
        assert_eq!((stored.credentials.secret_key.as_str(), stored.update_at), (new, Some(at(2))), "{name}");
    }
    clear_seeded_state().await;
}

/// The deletion was made through another node or before a restart, so only the site state has its time.
#[tokio::test]
#[serial]
async fn durable_iam_state_a_record_made_again_is_later_than_the_deletion_in_the_site_state() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let ahead = OffsetDateTime::now_utc() + time::Duration::hours(1);
    let (policy, user, account, group) = ("sr-recall-policy", "sr-recall-user", "sr-recall-account", "sr-recall-group");
    let mut state = load_site_replication_state().await.expect("state");
    let marks = [
        iam_policy_deletion_mark_entity(policy),
        iam_user_deletion_mark_entity(user),
        format!("svc-acc:{account}"),
        iam_group_deletion_mark_entity(group),
    ];
    assert!(record_iam_deletion_marks_at(&mut state, &marks, ahead, ahead));
    save_site_replication_state(&state).await.expect("save state");

    crate::site_replication::recall_iam_deletions().await;
    let body = allow_actions_policy(&["s3:GetObject"]);
    let document = Policy::parse_config(body.to_string().as_bytes()).expect("policy");
    assert!(iam.set_policy(policy, document).await.expect("policy") > ahead);
    let request = user_req("recall-secret-key-123", rustfs_madmin::AccountStatus::Enabled);
    let parent = "sr-recall-parent";
    iam.create_user(parent, &request).await.expect("parent");
    let (_, made_at) = iam
        .new_service_account(
            parent,
            None,
            NewServiceAccountOpts {
                access_key: account.to_string(),
                secret_key: "recall-account-secret".to_string(),
                ..Default::default()
            },
        )
        .await
        .expect("account");
    assert!(made_at > ahead);
    assert!(iam.add_users_to_group(group, Vec::new()).await.expect("group") > ahead);
    assert!(iam.create_user(user, &request).await.expect("user") > ahead);
    // The deletion took along what the earlier user had.
    let (_, made_at) = iam
        .new_service_account(user, None, NewServiceAccountOpts::default())
        .await
        .expect("account of the user");
    assert!(made_at > ahead);
    let attached_at = iam.policy_db_set(user, UserType::Reg, false, "readonly").await;
    assert!(attached_at.expect("policy of the user") > ahead);
    clear_seeded_state().await;
}

/// An attachment is judged before a detachment that arrives at the same moment, and written after it. Other products leave the
/// type of a group mapping open.
#[tokio::test]
#[serial]
async fn durable_iam_state_an_older_attachment_does_not_follow_a_replicated_detachment() {
    use rustfs_iam::store::UserType;
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let start = OffsetDateTime::now_utc() - time::Duration::hours(1);
    let at = |minutes| start + time::Duration::minutes(minutes);
    let group = "sr-detached-group";
    iam.add_users_to_group_at(group, Vec::new(), at(0)).await.expect("group");
    let mapping = |policy: &str, minutes| SRIAMItem {
        policy_mapping: Some(SRPolicyMapping {
            user_or_group: group.to_string(),
            user_type: -1,
            is_group: true,
            policy: policy.to_string(),
            ..Default::default()
        }),
        ..sr_item("policy-mapping", at(minutes))
    };
    apply_iam_item(mapping("readonly", 1)).await.expect("attach");
    apply_iam_item(mapping("", 3)).await.expect("detach");
    let late = iam.policy_db_set_at(group, UserType::Reg, true, "readonly", at(2)).await;
    assert_eq!(late.expect("late attachment"), at(3));
    assert!(iam.get_mapped_policy_record(group, UserType::Reg, true).await.is_none());
    clear_seeded_state().await;
}

fn sr_group_mapping_item(group: &str, policy: &str, updated_at: OffsetDateTime) -> SRIAMItem {
    let mut item = sr_mapping_item(group, policy, updated_at);
    let mapping = item.policy_mapping.as_mut().expect("mapping");
    (mapping.is_group, mapping.user_type) = (true, -1);
    item
}

/// An older change from a peer that is being applied while an operator changes something here ends after that change.
#[tokio::test]
#[serial]
async fn a_change_made_here_is_repeated_when_an_older_one_has_undone_it() {
    use rustfs_iam::store::UserType;
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let start = OffsetDateTime::now_utc() - time::Duration::hours(2);
    let at = |minutes| start + time::Duration::minutes(minutes);
    let (name, other, group) = ("sr-own-user", "sr-own-other", "sr-own-group");
    let request = user_req("member-secret-key-123", rustfs_madmin::AccountStatus::Enabled);
    let own = |mut item: SRIAMItem| async {
        stamp_group_change(&mut item);
        record_own_iam_change(item).await.expect("own change");
    };
    let described = || async { iam.get_group_info(group).await.expect("group") };
    let user_policy = || iam.get_mapped_policy_record(name, UserType::Reg, false);
    let group_policy = || iam.get_mapped_policy_record(group, UserType::Reg, true);
    for user in [name, other] {
        iam.create_user_at(user, &request, at(1)).await.expect("user");
    }
    iam.set_policy_at(
        "sr-own-policy",
        serde_json::from_value(allow_actions_policy(&["s3:GetObject"])).expect("policy"),
        at(1),
    )
    .await
    .expect("policy");

    // Disabled at 5 and without a member since 5, while a later change of the group is on its way to the record.
    iam.add_users_to_group_at(group, vec![name.to_string()], at(1))
        .await
        .expect("group");
    own(sr_group_item_with_status(group, &[], false, rustfs_madmin::GroupStatus::Disabled, at(5))).await;
    assert_eq!(described().await.status, "disabled");
    iam.add_users_to_group_at(group, vec![other.to_string()], at(6))
        .await
        .expect("another member");
    iam.set_group_status_at(group, true, at(6)).await.expect("older enable");
    own(sr_group_item(group, &[name], true, at(5))).await;
    assert_eq!(described().await.members, [other]);
    own(sr_group_item_with_status(group, &[], false, rustfs_madmin::GroupStatus::Disabled, at(6))).await;
    assert_eq!(described().await.status, "disabled");

    // The removal at 5 did not know of an add at 7 that was not on record yet.
    own(sr_group_item(group, &[name], false, at(7))).await;
    let mut members = described().await.members;
    members.sort();
    assert_eq!(members, [other, name]);
    own(sr_group_item(group, &[name], true, at(5))).await;
    assert!(described().await.members.contains(&name.to_string()), "added after the removal");

    // Neither an import nor a change of members enables a group.
    crate::site_replication::register_own_iam_change_handler(record_own_iam_change);
    let imported = rustfs_madmin::GroupAddRemove {
        group: group.to_string(),
        members: Vec::new(),
        status: rustfs_madmin::GroupStatus::Enabled,
        is_remove: false,
    };
    iam.add_users_to_group_at(group, Vec::new(), at(7)).await.expect("import");
    crate::site_replication::record_imported_group(imported, at(7))
        .await
        .expect("import");
    assert_eq!(described().await.status, "disabled");
    let mut members_only = sr_group_item(group, &[], false, at(7));
    members_only.group_info.as_mut().expect("group").member_added_at = Some(BTreeMap::new());
    own(members_only).await;
    assert_eq!(described().await.status, "disabled");

    // A deleted group, user or mapping leaves nothing that an older change can bring back.
    own(sr_group_item(group, &[name, other], true, at(8))).await;
    own(sr_group_item(group, &[], true, at(9))).await;
    assert!(iam.get_group_info(group).await.is_none());
    iam.policy_db_set_at(group, UserType::Reg, true, "sr-own-policy", at(4))
        .await
        .expect("older mapping");
    own(sr_group_item(group, &[], true, at(9))).await;
    assert!(group_policy().await.is_none());
    let map = |minutes| iam.policy_db_set_at(name, UserType::Reg, false, "sr-own-policy", at(minutes));
    map(4).await.expect("older mapping");
    own(sr_mapping_item(name, "", at(5))).await;
    assert!(user_policy().await.is_none());
    map(4).await.expect("older mapping");
    own(sr_user_item(name, None, at(5))).await;
    assert!(iam.get_user(name).await.is_none());
    map(4).await.expect("older mapping of a deleted user");
    own(sr_user_item(name, None, at(5))).await;
    assert!(user_policy().await.is_none());
    let mut stored = HashMap::new();
    iam.load_mapped_policies(UserType::Reg, false, &mut stored)
        .await
        .expect("stored mappings");
    assert!(!stored.contains_key(name), "a restart would bring it back");

    // What was made again since then stays, also when a peer deletes it late.
    iam.create_user_at(name, &request, at(6)).await.expect("created again");
    own(sr_user_item(name, None, at(5))).await;
    assert!(iam.get_user(name).await.is_some());
    assert!(!iam.delete_user_at(name, true, at(5)).await.expect("late deletion"));
    assert!(!iam.delete_policy_at("sr-own-policy", at(0)).await.expect("late deletion"));
    let account = "sr-own-account";
    apply_iam_item(sr_service_account_create_item(name, account, "on", at(7)))
        .await
        .expect("account");
    assert!(!iam.delete_service_account_at(account, at(6)).await.expect("late deletion"));
    assert!(iam.get_user(account).await.is_some());
    assert!(iam.delete_service_account_at(account, at(8)).await.expect("deletion"));
    assert!(iam.get_user(account).await.is_none());
    clear_seeded_state().await;
}

/// A group is made, given a policy, disabled and deleted. A site that has not heard of the deletion adds a member. The five
/// changes arrive in every possible order.
#[tokio::test]
#[serial]
async fn durable_iam_state_apply_a_group_made_again_ends_the_same_in_every_order() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let bob = "sr-every-order-bob";
    iam.create_user(bob, &user_req("member-secret-key-123", rustfs_madmin::AccountStatus::Enabled))
        .await
        .expect("member");
    let start = OffsetDateTime::now_utc() - time::Duration::hours(2);
    let at = |minutes| start + time::Duration::minutes(minutes);
    let nanos = |minutes| i64::try_from(at(minutes).unix_timestamp_nanos()).expect("time");
    let changes = |group: &str| {
        let members_only = |members: &[&str], status, minutes| {
            let mut item = sr_group_item_with_status(group, members, false, status, at(minutes));
            item.group_info.as_mut().expect("group").member_added_at = Some(BTreeMap::new());
            stamp_group_change(&mut item);
            item
        };
        let mut disable = sr_group_item_with_status(group, &[], false, rustfs_madmin::GroupStatus::Disabled, at(2));
        stamp_group_change(&mut disable);
        // The site that adds the member still has the group as it was before the deletion.
        let mut add = members_only(&[bob], rustfs_madmin::GroupStatus::Disabled, 4);
        add.group_info.as_mut().expect("group").status_changed_at = Some(nanos(2));
        [
            members_only(&[], rustfs_madmin::GroupStatus::Enabled, 1),
            sr_group_mapping_item(group, "readonly", at(1)),
            disable,
            sr_group_item(group, &[], true, at(3)),
            add,
        ]
    };
    let mut orders: Vec<Vec<usize>> = vec![Vec::new()];
    for next in 0..5 {
        let insert = |order: Vec<usize>| {
            (0..=order.len()).map(move |place| {
                let mut order = order.clone();
                order.insert(place, next);
                order
            })
        };
        orders = orders.into_iter().flat_map(insert).collect();
    }
    assert_eq!(orders.len(), 120);
    let mut wrong = Vec::new();
    for (index, order) in orders.iter().enumerate() {
        let group = format!("sr-every-order-{index}");
        let items = changes(&group);
        // What is refused, such as the status of a group that is not there yet, is sent once more.
        let mut refused = Vec::new();
        for &change in order {
            if apply_iam_item(items[change].clone()).await.is_err() {
                refused.push(change);
            }
        }
        for change in refused {
            apply_iam_item(items[change].clone()).await.expect("second delivery");
        }
        let end = iam.get_group_info(&group).await.map(|group| (group.members, group.status));
        let mapping = iam
            .get_mapped_policy_record(&group, rustfs_iam::store::UserType::Reg, true)
            .await;
        if end != Some((vec![bob.to_string()], "enabled".to_string())) || mapping.is_some() {
            wrong.push((order, end, mapping.map(|mapping| mapping.policies)));
        }
    }
    assert!(wrong.is_empty(), "{} of 120: {wrong:#?}", wrong.len());
    clear_seeded_state().await;
}

/// Each site drains its queue on its own, so the same changes can arrive in any order. The end must not depend on it.
#[tokio::test]
#[serial]
async fn durable_iam_state_apply_group_changes_end_the_same_in_any_order() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let [alice, bob, dave] = ["alice", "bob", "dave"].map(|name| format!("sr-any-order-{name}"));
    for name in [&alice, &bob] {
        iam.create_user(name, &user_req("member-secret-key-123", rustfs_madmin::AccountStatus::Enabled))
            .await
            .expect("member");
    }
    let start = OffsetDateTime::now_utc() - time::Duration::hours(2);
    let at = |minutes| start + time::Duration::minutes(minutes);
    let snapshot = |group: &str, members: &[(&str, Option<i64>)], updated_at: i64| {
        let names: Vec<&str> = members.iter().map(|(name, _)| *name).collect();
        let mut item = sr_group_item(group, &names, false, at(updated_at));
        let added = members.iter().filter_map(|(name, added)| {
            let added_at = at((*added)?).unix_timestamp_nanos();
            Some((name.to_string(), i64::try_from(added_at).expect("time")))
        });
        item.group_info.as_mut().expect("group").member_added_at = Some(added.collect());
        item
    };
    let change = |group: &str, members: &[&str], is_remove: bool, minutes: i64| {
        let mut item = sr_group_item(group, members, is_remove, at(minutes));
        stamp_group_change(&mut item);
        item
    };
    let apply = |items: Vec<SRIAMItem>| async {
        for item in items {
            apply_iam_item(item).await.expect("apply");
        }
    };
    let state = |group: &'static str| {
        let iam = iam.clone();
        async move {
            let mut info = iam.get_group_info(group).await.expect("group");
            info.members.sort();
            (info.members, info.status == "enabled")
        }
    };

    // Added again where the user was a member all along, after a removal elsewhere.
    apply(vec![
        change("sr-order-again", &[&alice], false, 1),
        change("sr-order-again", &[&alice, &bob], false, 9),
        change("sr-order-again", &[&alice], true, 5),
    ])
    .await;
    assert_eq!(state("sr-order-again").await.0, vec![alice.clone(), bob.clone()]);

    // Another site changed the group later without having heard of the removal, and its description arrives here.
    apply(vec![
        change("sr-order-snapshot", &[&alice], false, 1),
        change("sr-order-snapshot", &[&alice], true, 5),
        snapshot("sr-order-snapshot", &[(&alice, Some(1)), (&bob, Some(9))], 9),
    ])
    .await;
    assert_eq!(state("sr-order-snapshot").await.0, vec![bob.clone()], "the removal holds");
    // A sender that does not know when it added the member does not override the removal either.
    apply(vec![snapshot("sr-order-snapshot", &[(&alice, None), (&bob, Some(9))], 10)]).await;
    assert_eq!(state("sr-order-snapshot").await.0, vec![bob.clone()]);
    apply(vec![snapshot("sr-order-snapshot", &[(&alice, Some(11)), (&bob, Some(9))], 11)]).await;
    assert!(state("sr-order-snapshot").await.0.contains(&alice), "added again after the removal");

    // The removal arrives before the add that it is about.
    apply(vec![
        change("sr-order-absent", &[&bob], false, 9),
        change("sr-order-absent", &[&alice], true, 5),
        change("sr-order-absent", &[&alice], false, 3),
    ])
    .await;
    assert_eq!(state("sr-order-absent").await.0, vec![bob.clone()]);

    // A group that was disabled before another site changed its members.
    let status = |enabled, minutes| {
        let status = if enabled {
            rustfs_madmin::GroupStatus::Enabled
        } else {
            rustfs_madmin::GroupStatus::Disabled
        };
        let mut item = sr_group_item_with_status("sr-order-status", &[], false, status, at(minutes));
        stamp_group_change(&mut item);
        item
    };
    apply(vec![
        change("sr-order-status", &[&alice], false, 1),
        change("sr-order-status", &[&bob], false, 9),
        status(false, 5),
    ])
    .await;
    assert!(!state("sr-order-status").await.1, "the group is disabled");
    apply(vec![status(true, 7), status(false, 6)]).await;
    assert!(state("sr-order-status").await.1, "it was enabled again after that");

    // The description of a group whose last member was removed names no status time, and the group was disabled here.
    let mut described = snapshot("sr-order-status", &[], 12);
    apply(vec![status(false, 11), described.clone()]).await;
    assert!(!state("sr-order-status").await.1, "the group stays disabled");
    described.group_info.as_mut().expect("group").status_changed_at = i64::try_from(at(12).unix_timestamp_nanos()).ok();
    described.updated_at = Some(at(13));
    apply(vec![described]).await;
    assert!(state("sr-order-status").await.1, "enabled elsewhere after that");
    // An older version says nothing about the times, and its last status counts from then on.
    let older = |enabled, minutes| {
        let mut item = status(enabled, minutes);
        let group = item.group_info.as_mut().expect("group");
        (group.member_added_at, group.status_changed_at) = (None, None);
        item
    };
    apply(vec![older(false, 16), status(true, 15)]).await;
    assert!(!state("sr-order-status").await.1, "the older version disabled it last");

    // Deleted where nobody had heard of its member yet.
    let deletion = |minutes| change("sr-order-gone", &[], true, minutes);
    apply(vec![change("sr-order-gone", &[&alice], false, 3), deletion(2)]).await;
    assert_eq!(
        state("sr-order-gone").await.0,
        vec![alice.clone()],
        "the member was added after the deletion"
    );
    apply(vec![deletion(5), change("sr-order-gone", &[&bob], false, 4)]).await;
    assert!(iam.get_group_info("sr-order-gone").await.is_none());

    // One member was added before the group was deleted elsewhere, and one after that.
    let (early, late) = (
        change("sr-order-fork-1", &[&alice], false, 2),
        change("sr-order-fork-1", &[&bob], false, 4),
    );
    let gone = |group: &str| change(group, &[], true, 3);
    apply(vec![early, late, gone("sr-order-fork-1")]).await;
    assert_eq!(state("sr-order-fork-1").await.0, vec![bob.clone()]);
    let known = snapshot("sr-order-fork-2", &[(&alice, Some(2)), (&bob, Some(4))], 4);
    apply(vec![change("sr-order-fork-2", &[], false, 1), gone("sr-order-fork-2"), known]).await;
    assert_eq!(state("sr-order-fork-2").await.0, vec![bob.clone()], "the same as in the other order");

    // The policy and the status of a deleted group are not those of the group that was made after it.
    let disabled = |group: &str, minutes| {
        let mut item = sr_group_item_with_status(group, &[], false, rustfs_madmin::GroupStatus::Disabled, at(minutes));
        stamp_group_change(&mut item);
        item
    };
    let group_policy = |group: &'static str| {
        let iam = iam.clone();
        async move {
            let mapping = iam
                .get_mapped_policy_record(group, rustfs_iam::store::UserType::Reg, true)
                .await;
            mapping.map(|mapping| mapping.policies)
        }
    };
    let remade = |group: &str| {
        [
            change(group, &[&alice], false, 1),
            sr_group_mapping_item(group, "readonly", at(1)),
            change(group, &[&alice], true, 1),
            disabled(group, 2),
            change(group, &[], true, 3),
            change(group, &[&bob], false, 4),
        ]
    };
    apply(remade("sr-order-remade-1").into()).await;
    let [first, mapping, removal, disable, deletion, add] = remade("sr-order-remade-2");
    apply(vec![first, mapping, removal, disable, add, deletion]).await;
    let [first, mapping, removal, disable, deletion, add] = remade("sr-order-remade-3");
    apply(vec![first, removal, disable, deletion, mapping, add]).await;
    // The site that added the member describes the group before it hears of the deletion.
    let [first, mapping, removal, disable, deletion, _] = remade("sr-order-remade-5");
    let mut described = snapshot("sr-order-remade-5", &[(&bob, Some(4))], 4);
    let info = described.group_info.as_mut().expect("group");
    info.update_req.status = rustfs_madmin::GroupStatus::Disabled;
    info.status_changed_at = i64::try_from(at(2).unix_timestamp_nanos()).ok();
    apply(vec![first, mapping, removal, disable, deletion, described]).await;
    for group in [
        "sr-order-remade-1",
        "sr-order-remade-2",
        "sr-order-remade-3",
        "sr-order-remade-5",
    ] {
        assert_eq!(state(group).await, (vec![bob.clone()], true), "{group}");
        assert_eq!(group_policy(group).await, None, "{group}");
    }
    // Disabled before marks were kept, enabled elsewhere, and deleted and made again there.
    let group = "sr-order-remade-6";
    iam.add_users_to_group_at(group, Vec::new(), at(1)).await.expect("group");
    iam.set_group_status_at(group, false, at(1)).await.expect("disable");
    let mut described = snapshot(group, &[(&bob, Some(4))], 4);
    described.group_info.as_mut().expect("group").status_changed_at = i64::try_from(at(2).unix_timestamp_nanos()).ok();
    apply(vec![change(group, &[&bob], false, 4), change(group, &[], true, 3), described]).await;
    assert_eq!(state(group).await, (vec![bob.clone()], true));

    // A policy that the new group was given stays.
    apply(vec![
        change("sr-order-remade-4", &[&bob], false, 4),
        sr_group_mapping_item("sr-order-remade-4", "readonly", at(5)),
        change("sr-order-remade-4", &[], true, 3),
    ])
    .await;
    assert_eq!(group_policy("sr-order-remade-4").await.as_deref(), Some("readonly"));

    // So does one that was attached right after the deletion, wherever that is heard of first.
    let attached = |group: &str| {
        [
            change(group, &[], false, 1),
            change(group, &[], true, 3),
            sr_group_mapping_item(group, "readonly", at(5)),
        ]
    };
    apply(attached("sr-order-attached-1").into()).await;
    let [group, deletion, mapping] = attached("sr-order-attached-2");
    apply(vec![group, mapping, deletion]).await;
    for group in ["sr-order-attached-1", "sr-order-attached-2"] {
        assert!(iam.get_group_info(group).await.is_none(), "{group}");
        assert_eq!(group_policy(group).await.as_deref(), Some("readonly"), "{group}");
    }

    // Disabled before marks were kept. An older enable is not trusted then, but it must stay possible to apply it.
    iam.add_users_to_group_at("sr-order-unmarked", vec![alice.clone()], at(2))
        .await
        .expect("group");
    iam.set_group_status_at("sr-order-unmarked", false, at(4))
        .await
        .expect("disable");
    let mut enabled = snapshot("sr-order-unmarked", &[(&alice, None)], 7);
    enabled.group_info.as_mut().expect("group").status_changed_at = i64::try_from(at(7).unix_timestamp_nanos()).ok();
    apply(vec![change("sr-order-unmarked", &[&bob], false, 9), enabled.clone()]).await;
    assert!(!state("sr-order-unmarked").await.1, "nobody knows who set the status last");
    enabled.updated_at = Some(at(10));
    apply(vec![enabled]).await;
    assert!(state("sr-order-unmarked").await.1, "the description of the whole group settles it");

    // The user was deleted and created again for somebody else. The groups of the old one are not theirs.
    apply(vec![
        sr_user_item(
            &dave,
            Some(user_req("member-secret-key-123", rustfs_madmin::AccountStatus::Enabled)),
            at(1),
        ),
        change("sr-order-user", &[&bob], false, 1),
        sr_user_item(&dave, None, at(5)),
        sr_user_item(
            &dave,
            Some(user_req("member-secret-key-456", rustfs_madmin::AccountStatus::Enabled)),
            at(7),
        ),
        snapshot("sr-order-user", &[(&bob, Some(1)), (&dave, Some(1))], 9),
    ])
    .await;
    assert_eq!(state("sr-order-user").await.0, vec![bob.clone()]);

    // The removal of one member arrives before the group itself.
    apply(vec![
        change("sr-order-early", &[&alice], true, 5),
        snapshot("sr-order-early", &[(&alice, Some(1)), (&bob, Some(1))], 1),
    ])
    .await;
    assert_eq!(state("sr-order-early").await.0, vec![bob.clone()]);

    // Nothing was recorded before the site joined, so nothing shows whether an older change still holds.
    let joined = at(8);
    update_site_replication_state(move |state| {
        state.iam_marks_since = Some(joined);
        Ok(())
    })
    .await
    .expect("state");
    apply(vec![
        change("sr-order-joined", &[&bob], false, 9),
        change("sr-order-joined", &[&alice], false, 5),
    ])
    .await;
    assert_eq!(state("sr-order-joined").await.0, vec![bob.clone()]);
    clear_seeded_state().await;
}

/// The user who was made again arrives before the deletion. The groups of the deleted one are not theirs here either, and this
/// site must not tell the peers that they are.
#[tokio::test]
#[serial]
async fn durable_iam_state_a_late_user_deletion_takes_the_user_made_again_out_of_the_old_groups() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let start = OffsetDateTime::now_utc() - time::Duration::hours(2);
    let at = |minutes| start + time::Duration::minutes(minutes);
    let request = || Some(user_req("member-secret-key-123", rustfs_madmin::AccountStatus::Enabled));
    let add = |group: &str, members: &[&str], minutes| {
        let mut item = sr_group_item(group, members, false, at(minutes));
        stamp_group_change(&mut item);
        item
    };
    let described = async |group: &str| {
        let mut info = iam.get_group_info(group).await.expect("group");
        info.members.sort();
        (info.members, info.update_at)
    };

    // In the second round this site keeps marks only since a time after the deletion.
    for (round, marks_since) in [("marked", at(0)), ("unmarked", at(20))] {
        update_site_replication_state(move |state| {
            state.iam_marks_since = Some(marks_since);
            Ok(())
        })
        .await
        .expect("state");
        let [user, other, old, changed, joined] =
            ["user", "other", "old", "changed", "joined"].map(|name| format!("sr-late-deletion-{round}-{name}"));
        for item in [
            sr_user_item(&user, request(), at(1)),
            sr_user_item(&other, request(), at(1)),
            add(&old, &[&user, &other], 2),
            add(&changed, &[&user], 2),
            add(&joined, &[&user], 2),
            sr_user_item(&user, request(), at(6)),
            add(&changed, &[&other], 7),
            add(&joined, &[&user], 7),
            sr_user_item(&user, None, at(5)),
        ] {
            apply_iam_item(item).await.expect("change of a peer");
        }
        assert!(iam.get_user(&user).await.is_some(), "{round}");
        assert_eq!(described(&old).await, (vec![other.clone()], Some(at(5))), "{round}");
        let added_again = described(&joined).await;
        assert_eq!(added_again, (vec![user.clone()], Some(at(7))), "{round}: added after the deletion");
        // Nothing shows in the second round whether the later change of the group added the user.
        let kept = if round == "marked" {
            vec![other.clone()]
        } else {
            vec![other.clone(), user.clone()]
        };
        assert_eq!(described(&changed).await, (kept, Some(at(7))), "{round}");

        // A peer that has not heard of the deletion describes the group later.
        let mut snapshot = add(&old, &[&user, &other], 2);
        snapshot.updated_at = Some(at(9));
        apply_iam_item(snapshot).await.expect("snapshot of a peer");
        assert_eq!(described(&old).await, (vec![other], Some(at(9))), "{round}: the deletion holds");
    }
    clear_seeded_state().await;
}

/// A user is deleted, made again and given a policy on another site. A mapping without its user would keep the name in use
/// here, so the policy waits for the user.
#[tokio::test]
#[serial]
async fn durable_iam_state_apply_a_user_made_again_ends_the_same_in_every_order() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let start = OffsetDateTime::now_utc() - time::Duration::hours(2);
    let at = |minutes| start + time::Duration::minutes(minutes);
    let user = |name: &str, minutes| {
        let request = user_req("member-secret-key-123", rustfs_madmin::AccountStatus::Enabled);
        sr_user_item(name, Some(request), at(minutes))
    };
    let apply = |items: Vec<SRIAMItem>| async {
        for item in items {
            apply_iam_item(item).await.expect("apply");
        }
    };
    let mapping = |name: String| {
        let iam = iam.clone();
        async move {
            let record = iam
                .get_mapped_policy_record(&name, rustfs_iam::store::UserType::Reg, false)
                .await;
            record.map(|record| (record.policies, record.update_at))
        }
    };
    let waiting = || async {
        let state = load_site_replication_state().await.expect("state");
        state.early_user_policies.into_keys().collect::<Vec<_>>()
    };

    for order in [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]] {
        let name = format!("sr-remade-{}{}{}", order[0], order[1], order[2]);
        let changes = [
            sr_user_item(&name, None, at(3)),
            user(&name, 4),
            sr_mapping_item(&name, "readonly", at(5)),
        ];
        apply(vec![user(&name, 1)]).await;
        apply(order.map(|change| changes[change].clone()).into()).await;
        assert!(iam.get_user(&name).await.is_some(), "{name}");
        assert_eq!(mapping(name.clone()).await, Some(("readonly".to_string(), at(5))), "{name}");
        assert!(waiting().await.is_empty(), "{name}");
    }

    // The policy was detached again before the user arrives.
    let name = "sr-remade-detached";
    apply(vec![sr_user_item(name, None, at(3)), sr_mapping_item(name, "readonly", at(5))]).await;
    assert!(iam.get_user(name).await.is_none());
    assert_eq!(mapping(name.to_string()).await, None);
    assert_eq!(waiting().await, [name]);
    apply(vec![sr_mapping_item(name, "", at(6)), user(name, 4)]).await;
    assert_eq!(mapping(name.to_string()).await, None);

    // A policy that is older than the deletion was meant for the deleted user, also if the new one is here first. Whether the
    // deleted one was known here makes no difference.
    for known in [false, true] {
        for order in [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]] {
            let name = format!("sr-late-{known}-{}{}{}", order[0], order[1], order[2]);
            let changes = [
                sr_mapping_item(&name, "readonly", at(5)),
                sr_user_item(&name, None, at(6)),
                user(&name, 7),
            ];
            if known {
                apply(vec![user(&name, 1)]).await;
            }
            apply(order.map(|change| changes[change].clone()).into()).await;
            assert!(iam.get_user(&name).await.is_some(), "{name}");
            assert_eq!(mapping(name.clone()).await, None, "{name}");
            assert!(waiting().await.is_empty(), "{name}");
        }
    }
    // The new user is made here, or the deletion carries no time.
    let name = "sr-remade-here";
    apply(vec![sr_mapping_item(name, "readonly", at(5))]).await;
    let request = user_req("member-secret-key-123", rustfs_madmin::AccountStatus::Enabled);
    iam.create_user_at(name, &request, at(10)).await.expect("user made here");
    assert_eq!(waiting().await, [name]);
    apply(vec![sr_user_item(name, None, at(6))]).await;
    assert!(waiting().await.is_empty());
    apply(vec![user(name, 10)]).await;
    assert_eq!(mapping(name.to_string()).await, None);
    let name = "sr-remade-untimed";
    let mut deletion = sr_user_item(name, None, at(6));
    deletion.updated_at = None;
    apply(vec![sr_mapping_item(name, "readonly", at(5)), deletion, user(name, 7)]).await;
    assert!(iam.get_user(name).await.is_some());
    assert_eq!(mapping(name.to_string()).await, None);
    assert!(waiting().await.is_empty());

    // The policy was being attached here when an operator deleted the user.
    let name = "sr-remade-overtaken";
    apply(vec![user(name, 1)]).await;
    assert!(iam.delete_user_at(name, true, at(3)).await.expect("deletion made here"));
    iam.policy_db_set_at(name, rustfs_iam::store::UserType::Reg, false, "readonly", at(5))
        .await
        .expect("change under way");
    record_own_iam_change(sr_user_item(name, None, at(3)))
        .await
        .expect("own change");
    assert_eq!(mapping(name.to_string()).await, None);
    apply(vec![user(name, 4)]).await;
    assert_eq!(mapping(name.to_string()).await, Some(("readonly".to_string(), at(5))));

    // The policy itself is gone when the user arrives. That must not hold up what comes next.
    let name = "sr-remade-replaced";
    let body = serde_json::from_value(allow_actions_policy(&["s3:GetObject"])).expect("policy body");
    iam.set_policy("sr-remade-policy", body).await.expect("policy");
    apply(vec![sr_mapping_item(name, "sr-remade-policy", at(5))]).await;
    iam.delete_policy("sr-remade-policy", true).await.expect("delete policy");
    apply(vec![user(name, 4)]).await;
    assert_eq!(mapping(name.to_string()).await, None);
    apply(vec![sr_mapping_item(name, "readonly", at(6))]).await;
    assert_eq!(mapping(name.to_string()).await, Some(("readonly".to_string(), at(6))));
    assert!(waiting().await.is_empty());
    clear_seeded_state().await;
}

/// A policy that was attached on another site waits for its user, who is then made on this site. No change of a peer follows
/// that would pick the policy up, and the peers have attached it.
#[tokio::test]
#[serial]
async fn durable_iam_state_a_user_made_here_gets_the_policy_that_waits() {
    use rustfs_iam::store::UserType;
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let start = OffsetDateTime::now_utc() - time::Duration::hours(2);
    let at = |minutes| start + time::Duration::minutes(minutes);
    let request = user_req("member-secret-key-123", rustfs_madmin::AccountStatus::Enabled);
    let user = |name: &str, minutes| sr_user_item(name, Some(request.clone()), at(minutes));
    let attached = async |name: &str| {
        let record = iam.get_mapped_policy_record(name, UserType::Reg, false).await;
        record.map(|record| (record.policies, record.update_at))
    };
    let waiting = async || {
        let state = load_site_replication_state().await.expect("state");
        state.early_user_policies.into_keys().collect::<Vec<_>>()
    };

    // The policy is newer than the deletion, or older and meant for the deleted user.
    for (attached_at, stays) in [(5, true), (2, false)] {
        for mapping_first in [false, true] {
            for with_hook in [false, true] {
                let name = format!("sr-made-here-{attached_at}-{mapping_first}-{with_hook}");
                apply_iam_item(user(&name, 1)).await.expect("user");
                let mut changes = vec![
                    sr_user_item(&name, None, at(3)),
                    sr_mapping_item(&name, "readonly", at(attached_at)),
                ];
                if mapping_first {
                    changes.reverse();
                }
                for change in changes {
                    apply_iam_item(change).await.expect("change of a peer");
                }
                assert!(iam.get_user(&name).await.is_none(), "{name}");
                assert_eq!(waiting().await.len(), usize::from(stays), "{name}");

                iam.create_user_at(&name, &request, at(6)).await.expect("user made here");
                if with_hook {
                    record_own_iam_change(user(&name, 6)).await.expect("own change");
                } else {
                    attach_waiting_user_policies().await;
                }
                let expected = stays.then(|| ("readonly".to_string(), at(attached_at)));
                assert_eq!(attached(&name).await, expected, "{name}");
                assert!(waiting().await.is_empty(), "{name}");
            }
        }
    }

    // The policy arrives after the user was made here, and a deletion between the two times takes it along again.
    let name = "sr-made-here-before";
    iam.create_user_at(name, &request, at(6)).await.expect("user made here");
    record_own_iam_change(user(name, 6)).await.expect("own change");
    assert_eq!(attached(name).await, None);
    apply_iam_item(sr_mapping_item(name, "readonly", at(4)))
        .await
        .expect("late policy");
    assert_eq!(attached(name).await, Some(("readonly".to_string(), at(4))));
    apply_iam_item(sr_user_item(name, None, at(5))).await.expect("late deletion");
    assert!(iam.get_user(name).await.is_some());
    assert_eq!(attached(name).await, None);

    // A policy that cannot be attached yet does not hold up the change or the other ones.
    let (missing, other) = ("sr-made-here-missing", "sr-made-here-other");
    let body = serde_json::from_value(allow_actions_policy(&["s3:GetObject"])).expect("policy body");
    iam.set_policy("sr-made-here-policy", body).await.expect("policy");
    apply_iam_item(sr_mapping_item(missing, "sr-made-here-policy", at(5)))
        .await
        .expect("policy of a missing user");
    apply_iam_item(sr_mapping_item(other, "readonly", at(5)))
        .await
        .expect("policy of a missing user");
    iam.delete_policy("sr-made-here-policy", true).await.expect("delete policy");
    for name in [missing, other] {
        iam.create_user_at(name, &request, at(6)).await.expect("user made here");
    }
    record_own_iam_change(user(missing, 6)).await.expect("own change");
    attach_waiting_user_policies().await;
    assert_eq!(attached(other).await, Some(("readonly".to_string(), at(5))));
    assert_eq!(attached(missing).await, None);
    assert_eq!(waiting().await, [missing]);
    clear_seeded_state().await;
}

/// Two sites set the status of a group, or attach a policy to a user who is not here yet, at the same time.
#[tokio::test]
#[serial]
async fn durable_iam_state_group_status_and_waiting_policies_settle_equal_times() {
    use rustfs_iam::store::UserType;
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let start = OffsetDateTime::now_utc() - time::Duration::hours(2);
    let at = |minutes| start + time::Duration::minutes(minutes);
    let request = user_req("member-secret-key-123", rustfs_madmin::AccountStatus::Enabled);

    for reversed in [false, true] {
        // Once as the last change of the group, and once after a later one.
        for last_changed_at in [1, 9] {
            let group = format!("sr-tied-status-{reversed}-{last_changed_at}");
            let status = |status| {
                let mut item = sr_group_item_with_status(&group, &[], false, status, at(5));
                stamp_group_change(&mut item);
                item
            };
            let mut changes = vec![
                status(rustfs_madmin::GroupStatus::Enabled),
                status(rustfs_madmin::GroupStatus::Disabled),
            ];
            if reversed {
                changes.reverse();
            }
            iam.add_users_to_group_at(&group, Vec::new(), at(last_changed_at))
                .await
                .expect("group");
            for change in changes {
                apply_iam_item(change).await.expect("status");
            }
            let info = iam.get_group_info(&group).await.expect("group");
            assert_eq!(info.status, "disabled", "{group}");
        }

        let name = format!("sr-tied-waiting-{reversed}");
        let mut policies = ["readonly", "readwrite"];
        if reversed {
            policies.reverse();
        }
        for policy in policies {
            apply_iam_item(sr_mapping_item(&name, policy, at(5)))
                .await
                .expect("policy of a missing user");
        }
        apply_iam_item(sr_user_item(&name, Some(request.clone()), at(6)))
            .await
            .expect("user");
        let record = iam.get_mapped_policy_record(&name, UserType::Reg, false).await;
        assert_eq!(record.expect("attached policy").policies, "readwrite", "{name}");
    }
    clear_seeded_state().await;
}

/// A user whose record this node cannot decode is here all the same. A policy change must reach the stored mapping, or be
/// refused so that the peer sends it again. To take the user for a missing one would lose a detachment.
#[test]
#[serial]
fn durable_iam_state_apply_a_policy_change_of_a_user_who_cannot_be_decoded() {
    use rustfs_iam::store::{
        MappedPolicy, Store as _, UserType,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    };

    crate::app::gating_test_env::run_isolated_root_test("site-replication-undecodable-user", || async {
        let dir = tempfile::tempdir().expect("tempdir");
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(dir.path())
            .disk_count(1)
            .distributed_locks()
            .init_bucket_metadata(false)
            .build()
            .await;
        publish_iam_context(&env).await;
        seed_two_peer_state_for_iam_apply().await;
        let store = ObjectStore::new(Arc::clone(&env.ecstore));
        let start = OffsetDateTime::now_utc() - time::Duration::hours(2);
        let at = |minutes| start + time::Duration::minutes(minutes);
        let identity = |name: &str| format!("{}/users/{name}/identity.json", *IAM_CONFIG_PREFIX);
        // Whether the policy is attached, and since when that is so.
        let stored = async |name: &str| {
            let attached = store
                .load_mapped_policy(name, UserType::Reg, false, &mut HashMap::new())
                .await
                .is_ok();
            let changed_at = store.mapping_updated_at(name, UserType::Reg, false).await;
            (attached, changed_at.expect("stored mapping"))
        };
        // One record cannot be decrypted, the other one is no user.
        let seed = async |name: &str, record: &str| {
            crate::admin::storage_api::config::save_admin_config(
                Arc::clone(&env.ecstore),
                &identity(name),
                record.as_bytes().to_vec(),
            )
            .await
            .expect("record");
            let mut mapping = MappedPolicy::new("readonly");
            mapping.update_at = at(3);
            store
                .save_mapped_policy(name, UserType::Reg, false, mapping, None)
                .await
                .expect("mapping");
        };
        let users = [("{damaged", "sr-undecodable"), ("{\"version\":1}", "sr-malformed")];
        let users_of_several_nodes = [("{damaged", "sr-undecodable-2"), ("{\"version\":1}", "sr-malformed-2")];
        for (record, name) in users.into_iter().chain(users_of_several_nodes) {
            seed(name, record).await;
        }

        for (_, name) in users {
            apply_iam_item(sr_mapping_item(name, "", at(8))).await.expect("detach");
            assert_eq!(stored(name).await, (false, Some(at(8))), "{name}");
            apply_iam_item(sr_mapping_item(name, "readonly", at(9)))
                .await
                .expect("attach");
            assert_eq!(stored(name).await, (true, Some(at(9))), "{name}");
        }

        // Another node of the site may be able to read the user.
        let mut pools = env.endpoint_pools.clone();
        pools.0[0].endpoints.as_mut()[0].is_local = false;
        let instance = env.ecstore.weak_instance_ctx().upgrade().expect("test instance");
        instance.replace_endpoints(pools);
        let marks = async || load_site_replication_state().await.expect("state").iam_deletion_marks;
        let before = marks().await;
        for (_, name) in users_of_several_nodes {
            for policy in ["", "readonly"] {
                assert!(apply_iam_item(sr_mapping_item(name, policy, at(8))).await.is_err(), "{name}");
            }
            assert_eq!(stored(name).await, (true, Some(at(3))), "{name}");
        }
        assert_eq!(marks().await, before);
        let name = "sr-decodable-2";
        let request = user_req("member-secret-key-123", rustfs_madmin::AccountStatus::Enabled);
        apply_iam_item(sr_user_item(name, Some(request), at(1))).await.expect("user");
        apply_iam_item(sr_mapping_item(name, "readonly", at(3)))
            .await
            .expect("attach");
        assert_eq!(stored(name).await, (true, Some(at(3))));
        let state = load_site_replication_state().await.expect("state");
        assert!(state.early_user_policies.is_empty());
    });
}

/// Deleting a user takes its policy mapping and service accounts along. A site that missed the
/// deletion must not bring them back with its snapshot.
#[tokio::test]
#[serial]
async fn durable_iam_state_apply_grants_of_a_deleted_user_stay_deleted() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let user = "sr-deleted-owner";
    let start = OffsetDateTime::now_utc() - time::Duration::hours(2);
    let at = |minutes| start + time::Duration::minutes(minutes);
    let body: rustfs_policy::policy::Policy =
        serde_json::from_value(allow_actions_policy(&["s3:GetObject"])).expect("policy body");
    iam.set_policy("sr-deleted-owner-policy", body).await.expect("policy");
    let create = || Some(user_req("owner-secret-key-123", rustfs_madmin::AccountStatus::Enabled));
    apply_iam_item(sr_user_item(user, create(), at(1))).await.expect("create");
    apply_iam_item(sr_user_item(user, None, at(5))).await.expect("delete");

    let mapping = || async {
        iam.get_mapped_policy_record(user, rustfs_iam::store::UserType::Reg, false)
            .await
    };
    apply_iam_item(sr_mapping_item(user, "sr-deleted-owner-policy", at(2)))
        .await
        .expect("mapping from a snapshot");
    assert!(mapping().await.is_none(), "the mapping went with the user");
    let account = sr_service_account_create_item(user, "sr-deleted-owner-svc", "on", at(3));
    apply_iam_item(account).await.expect("account from a snapshot");
    assert!(iam.get_user("sr-deleted-owner-svc").await.is_none(), "the account went with the user");

    apply_iam_item(sr_user_item(user, create(), at(7)))
        .await
        .expect("create again");
    apply_iam_item(sr_mapping_item(user, "sr-deleted-owner-policy", at(8)))
        .await
        .expect("new mapping");
    assert!(mapping().await.is_some(), "a grant made after the deletion counts");
    clear_seeded_state().await;
}

#[tokio::test]
#[serial]
async fn durable_iam_state_apply_group_member_add_preserves_a_disabled_group_status() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let member = "sr-disabled-group-member";
    let group = "sr-disabled-group";
    iam.create_user(member, &user_req("member-secret-key-123", rustfs_madmin::AccountStatus::Enabled))
        .await
        .expect("member");
    iam.add_users_to_group(group, Vec::new()).await.expect("group");
    iam.set_group_status(group, false).await.expect("disable group");

    apply_iam_item(sr_group_item(
        group,
        &[member],
        false,
        OffsetDateTime::now_utc() + time::Duration::seconds(1),
    ))
    .await
    .expect("replicated member add");

    let info = iam.get_group_info(group).await.expect("group after replicated member add");
    assert_eq!(info.status, "disabled", "a membership-only update must not enable the group");
    assert!(info.members.iter().any(|current| current == member));
    clear_seeded_state().await;
}

/// A full-IAM snapshot always carries members and the sender's real group
/// status (`site_replication::hooks`). A peer that does not have the group
/// yet creates it through `GroupInfo::new`, which is enabled — so dropping
/// an explicit Disabled here would hand every member of a frozen group
/// live access on the peer, which is the same escalation the
/// membership-only guard above exists to prevent.
#[tokio::test]
#[serial]
async fn durable_iam_state_apply_group_snapshot_propagates_a_disabled_status_with_members() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let member = "sr-snapshot-group-member";
    let group = "sr-snapshot-disabled-group";
    iam.create_user(member, &user_req("member-secret-key-123", rustfs_madmin::AccountStatus::Enabled))
        .await
        .expect("member");

    apply_iam_item(sr_group_item_with_status(
        group,
        &[member],
        false,
        rustfs_madmin::GroupStatus::Disabled,
        OffsetDateTime::now_utc() + time::Duration::seconds(1),
    ))
    .await
    .expect("replicated group snapshot");

    let info = iam.get_group_info(group).await.expect("group after replicated snapshot");
    assert_eq!(
        info.status, "disabled",
        "a snapshot carrying an explicit disabled status must not create an enabled group"
    );
    assert!(info.members.iter().any(|current| current == member));
    clear_seeded_state().await;
}

/// Review finding on rustfs#7195: an older grant and a newer revoke for
/// the same record delivered concurrently must always leave the revoke,
/// whichever request reaches the transaction first — the verdict and
/// the write of one cannot interleave with the other's.
#[tokio::test]
#[serial]
async fn durable_iam_state_apply_iam_item_serializes_a_concurrent_older_grant_and_newer_revoke() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let t1 = OffsetDateTime::now_utc() - time::Duration::hours(2);
    let t2 = t1 + time::Duration::minutes(5);

    for round in 0..6u32 {
        let policy = format!("sr-race-policy-{round}");
        let grant = tokio::spawn(apply_iam_item(sr_policy_item(
            &policy,
            allow_actions_policy(&["s3:GetObject", "s3:PutObject"]),
            t1,
        )));
        let revoke = tokio::spawn(apply_iam_item(sr_policy_item(&policy, allow_actions_policy(&["s3:GetObject"]), t2)));
        let (grant, revoke) = if round % 2 == 0 {
            tokio::join!(grant, revoke)
        } else {
            let (revoke, grant) = tokio::join!(revoke, grant);
            (grant, revoke)
        };
        grant.expect("join grant").expect("grant delivery is acknowledged");
        revoke.expect("join revoke").expect("revoke delivery is acknowledged");
        let (stored, stamp) = stored_policy_json(&policy).await;
        assert!(
            !stored.contains("s3:PutObject"),
            "round {round}: the grant won over the newer revoke: {stored}"
        );
        assert_eq!(stamp, Some(t2), "round {round}");
    }

    clear_seeded_state().await;
}

/// A user item as a MinIO peer marshals it: every change slot present, the unused ones null.
fn minio_user_item(access_key: &str, user_req: serde_json::Value, updated_at: OffsetDateTime) -> SRIAMItem {
    let updated_at = updated_at
        .format(&time::format_description::well_known::Rfc3339)
        .expect("format updatedAt");
    serde_json::from_value(serde_json::json!({
        "type": "iam-user",
        "name": "",
        "policy": null,
        "policyMapping": null,
        "groupInfo": null,
        "credentialChange": null,
        "serviceAccountChange": null,
        "stsCredential": null,
        "iamUser": { "accessKey": access_key, "isDeleteReq": false, "userReq": user_req },
        "externalUser": null,
        "updatedAt": updated_at
    }))
    .expect("a MinIO user item must deserialize")
}

/// MinIO replicates `mc admin user disable` and `enable` as a user item whose request carries the
/// status alone (`secretKey` is marshalled with `omitempty`). The member changes the account
/// status and keeps the secret key it already holds.
#[tokio::test]
#[serial]
async fn durable_iam_state_apply_minio_status_only_user_item_keeps_the_secret_key() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let access_key = "sr-minio-status-account";
    let secret_key = "minio-status-secret-123";
    let created_at = OffsetDateTime::now_utc() - time::Duration::hours(2);
    apply_iam_item(minio_user_item(
        access_key,
        serde_json::json!({ "secretKey": secret_key, "status": "enabled" }),
        created_at,
    ))
    .await
    .expect("create");

    for (minutes, status, stored) in [(10, "disabled", "off"), (20, "enabled", "on")] {
        let changed_at = created_at + time::Duration::minutes(minutes);
        apply_iam_item(minio_user_item(access_key, serde_json::json!({ "status": status }), changed_at))
            .await
            .unwrap_or_else(|err| panic!("the `{status}` change must apply: {err:?}"));
        let identity = iam.get_user(access_key).await.expect("user");
        assert_eq!(identity.credentials.status, stored, "{status}");
        assert_eq!(identity.credentials.secret_key, secret_key, "`{status}` must not touch the secret key");
        assert_eq!(identity.update_at, Some(changed_at), "{status}");
    }

    clear_seeded_state().await;
}

/// Review finding on rustfs#7195: a replicated delete followed by the
/// delayed delivery of the older create must not resurrect the entity,
/// and the mark that fences it is committed by the same transaction that
/// applied the delete; a genuinely newer create still lands.
#[tokio::test]
#[serial]
async fn durable_iam_state_apply_iam_item_rejects_a_stale_recreate_after_a_replicated_delete() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let t1 = OffsetDateTime::now_utc() - time::Duration::hours(2);
    let t3 = t1 + time::Duration::minutes(10);
    let t4 = t3 + time::Duration::minutes(10);
    let access_key = "sr-recreate-account";
    let create = |at| {
        sr_user_item(
            access_key,
            Some(user_req("recreate-secret-key-123", rustfs_madmin::AccountStatus::Enabled)),
            at,
        )
    };

    apply_iam_item(create(t1)).await.expect("T1 create");
    assert!(iam.get_user(access_key).await.is_some());
    apply_iam_item(sr_user_item(access_key, None, t3)).await.expect("T3 delete");
    assert!(iam.get_user(access_key).await.is_none());
    let state = load_site_replication_state().await.expect("state");
    assert_eq!(
        state.iam_deletion_marks.get(&iam_user_deletion_mark_entity(access_key)),
        Some(&t3),
        "the delete's mark is committed with the delete"
    );

    apply_iam_item(create(t1)).await.expect("the stale replay is acknowledged");
    assert!(
        iam.get_user(access_key).await.is_none(),
        "a create older than the recorded deletion must not re-create the user"
    );

    apply_iam_item(create(t4)).await.expect("T4 create");
    let identity = iam.get_user(access_key).await.expect("a newer create lands");
    assert_eq!(identity.update_at, Some(t4));

    clear_seeded_state().await;
}

/// Review finding on rustfs#7195 (backlog#2289): a replicated disabled
/// service account is created disabled in one write, never enabled and
/// then switched off, and carries the source stamp.
#[tokio::test]
#[serial]
async fn durable_iam_state_apply_iam_item_creates_a_replicated_service_account_with_its_status() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let t1 = OffsetDateTime::now_utc() - time::Duration::hours(2);
    let parent = "sr-svc-parent";
    iam.create_user(parent, &user_req("parent-secret-key-123", rustfs_madmin::AccountStatus::Enabled))
        .await
        .expect("parent");

    for (access_key, status, expected) in [
        ("sr-svc-disabled", "off", "off"),
        ("sr-svc-enabled", "on", "on"),
        ("sr-svc-default", "", "on"),
    ] {
        apply_iam_item(sr_service_account_create_item(parent, access_key, status, t1))
            .await
            .expect("service account create");
        let (credentials, _) = iam.get_service_account(access_key).await.expect("service account");
        assert_eq!(credentials.status, expected, "{access_key}");
        let identity = iam.get_user(access_key).await.expect("identity");
        assert_eq!(identity.update_at, Some(t1), "{access_key} carries the source stamp");
    }

    clear_seeded_state().await;
}

/// A peer that missed an earlier expiration change still holds the account without that
/// expiration. A later source edit/disable arrives with `updated_at` after the expiration and must
/// converge the peer to the expired/disabled state instead of being rejected as a past expiration.
#[tokio::test]
#[serial]
async fn durable_iam_state_apply_iam_item_applies_expired_service_account_update() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let parent = "sr-svc-expiry-parent";
    iam.create_user(parent, &user_req("parent-secret-key-123", rustfs_madmin::AccountStatus::Enabled))
        .await
        .expect("parent");

    let access_key = "sr-svc-expired";
    let created_at = OffsetDateTime::now_utc() - time::Duration::hours(3);
    apply_iam_item(sr_service_account_create_item(parent, access_key, "on", created_at))
        .await
        .expect("legacy peer state without expiration");

    let expiration = OffsetDateTime::now_utc() - time::Duration::hours(2);
    let updated_at = OffsetDateTime::now_utc() - time::Duration::hours(1);
    let mut item = sr_item("service-account", updated_at);
    item.svc_acc_change = Some(SRSvcAccChange {
        update: Some(rustfs_madmin::SRSvcAccUpdate {
            access_key: access_key.to_string(),
            secret_key: "replicated-rotated-secret-456".to_string(),
            status: "off".to_string(),
            expiration: Some(expiration),
            ..Default::default()
        }),
        ..Default::default()
    });
    apply_iam_item(item)
        .await
        .expect("a later source edit/disable of an expired account converges on the peer");

    let (credentials, _) = iam.get_service_account(access_key).await.expect("service account");
    assert_eq!(credentials.expiration, Some(expiration), "the replicated expiration is stored");
    assert_eq!(credentials.status, "off", "the replicated disable is stored");
    let identity = iam.get_user(access_key).await.expect("identity");
    assert_eq!(
        identity.credentials.secret_key, "replicated-rotated-secret-456",
        "the replicated secret is stored"
    );
    assert_eq!(identity.update_at, Some(updated_at), "the account carries the source write stamp");

    clear_seeded_state().await;
}

#[tokio::test]
#[serial]
async fn durable_iam_state_apply_iam_item_create_upsert_converges_expired_service_account() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let parent = "sr-svc-expiry-create-parent";
    iam.create_user(parent, &user_req("parent-secret-key-123", rustfs_madmin::AccountStatus::Enabled))
        .await
        .expect("parent");

    let access_key = "sr-svc-expired-create";
    let created_at = OffsetDateTime::now_utc() - time::Duration::hours(3);
    apply_iam_item(sr_service_account_create_item(parent, access_key, "on", created_at))
        .await
        .expect("legacy peer state without expiration");

    let expiration = OffsetDateTime::now_utc() - time::Duration::hours(2);
    let updated_at = OffsetDateTime::now_utc() - time::Duration::hours(1);
    let mut item = sr_service_account_create_item(parent, access_key, "off", updated_at);
    let create = item
        .svc_acc_change
        .as_mut()
        .and_then(|change| change.create.as_mut())
        .expect("create change");
    create.secret_key = "replicated-rotated-secret-789".to_string();
    create.expiration = Some(expiration);
    apply_iam_item(item)
        .await
        .expect("a later create upsert for an expired account converges on the peer");

    let (credentials, _) = iam.get_service_account(access_key).await.expect("service account");
    assert_eq!(credentials.expiration, Some(expiration), "the replicated expiration is stored");
    assert_eq!(credentials.status, "off", "the replicated disable is stored");
    let identity = iam.get_user(access_key).await.expect("identity");
    assert_eq!(
        identity.credentials.secret_key, "replicated-rotated-secret-789",
        "the replicated secret is stored"
    );
    assert_eq!(identity.update_at, Some(updated_at), "the account carries the source write stamp");

    clear_seeded_state().await;
}

#[tokio::test]
#[serial]
async fn durable_iam_state_oidc_logout_blocks_late_console_grants() {
    publish_ready_iam_context().await;
    let iam = current_iam_handle().unwrap();
    let now = OffsetDateTime::now_utc();
    let subject = URL_SAFE_NO_PAD.encode_to_string(Uuid::new_v4().as_bytes().repeat(2));
    let mut logout = sr_item(rustfs_madmin::SR_IAM_ITEM_CONSOLE_LOGOUT, now);
    assert!(apply_iam_item(logout.clone()).await.is_err());
    logout.console_logout = Some(rustfs_madmin::SRConsoleLogout {
        target: subject.clone(),
        subject: Some(subject.clone()),
        id: URL_SAFE_NO_PAD.encode_to_string(Uuid::new_v4().as_bytes().repeat(2)),
        issued_at: now.unix_timestamp(),
        expires_at: now.unix_timestamp() + 3600,
    });
    apply_iam_item(logout).await.unwrap();

    for delta in [0, 1] {
        let parent = "replicated-console-parent";
        let claims = HashMap::from([
            ("iss".to_owned(), serde_json::json!("rustfs-oidc")),
            ("oidc_provider".to_owned(), serde_json::json!("default")),
            ("sub".to_owned(), serde_json::json!("alice")),
            ("parent".to_owned(), serde_json::json!(parent)),
            (OIDC_VIRTUAL_PARENT_CLAIM.to_owned(), serde_json::json!(parent)),
            ("exp".to_owned(), serde_json::json!(now.unix_timestamp() + 3600)),
            (
                "x-rustfs-internal-oidc-console".to_owned(),
                serde_json::json!({
                    "subject": subject, "sid": null, "issued_at": now.unix_timestamp() + delta,
                }),
            ),
        ]);
        let cred =
            rustfs_policy::auth::get_new_credentials_with_metadata(&claims, &current_token_signing_key().unwrap()).unwrap();
        let mut item = sr_item(SR_IAM_ITEM_STS_ACC, now);
        item.sts_credential = Some(SRSTSCredential {
            access_key: cred.access_key.clone(),
            secret_key: cred.secret_key,
            session_token: cred.session_token,
            parent_user: parent.to_owned(),
            ..Default::default()
        });
        let mut stamped = item.clone();
        stamped.sts_credential.as_mut().unwrap().parent_updated_at = Some(now);
        let err = apply_iam_item(stamped)
            .await
            .expect_err("a Console grant cannot carry a regular parent revision");
        assert_eq!(*err.code(), S3ErrorCode::InvalidRequest);
        assert!(!iam.check_key(&cred.access_key).await.unwrap().1);

        apply_iam_item(item).await.unwrap();
        assert_eq!(iam.check_key(&cred.access_key).await.unwrap().1, delta > 0);
    }
}

#[tokio::test]
#[serial]
async fn durable_iam_state_apply_iam_item_accepts_minio_sts_account_item_type() {
    publish_ready_iam_context().await;

    // MinIO madmin-go sends `SRIAMItemSTSAcc = "sts-account"`. The bogus session token
    // must reach token verification — falling into the unknown-type NotImplemented arm
    // means MinIO-originated STS replication would be rejected.
    let err = apply_iam_item(replicated_sts_item("sts-account"))
        .await
        .expect_err("bogus session token must fail verification");
    assert_ne!(
        *err.code(),
        S3ErrorCode::NotImplemented,
        "sts-account must be dispatched to the STS credential arm, got: {err:?}"
    );
    assert!(
        err.message().unwrap_or_default().contains("invalid STS session token"),
        "expected a token verification error, got: {err:?}"
    );
}

#[tokio::test]
#[serial]
async fn durable_iam_state_apply_iam_item_still_accepts_legacy_sts_credential_item_type() {
    publish_ready_iam_context().await;

    // Older RustFS peers emit `sts-credential`; the alias stays accepted permanently
    // so mixed-version RustFS sites keep replicating STS credentials.
    let err = apply_iam_item(replicated_sts_item("sts-credential"))
        .await
        .expect_err("bogus session token must fail verification");
    assert_ne!(
        *err.code(),
        S3ErrorCode::NotImplemented,
        "legacy sts-credential must stay accepted, got: {err:?}"
    );
    assert!(
        err.message().unwrap_or_default().contains("invalid STS session token"),
        "expected a token verification error, got: {err:?}"
    );
}

#[test]
fn oidc_service_account_envelope_round_trips_actual_policy() {
    let actual_policy = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::bucket/*"]}]}"#;
    let updated_at = OffsetDateTime::UNIX_EPOCH;
    let claims = HashMap::from([(OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String("openid=verified-parent".to_string()))]);
    let (wire_policy, envelope) =
        encode_service_account_replication_policy(&claims, Some(actual_policy)).expect("encode envelope");
    let create = SRSvcAccCreate {
        parent: "openid=verified-parent".to_string(),
        access_key: "OIDCREPLICATEDSERVICE".to_string(),
        secret_key: "oidcReplicatedSecret123".to_string(),
        groups: Vec::new(),
        claims,
        session_policy: wire_policy,
        status: String::new(),
        name: String::new(),
        description: String::new(),
        expiration: None,
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
    };
    let old_receiver_policy: Policy = serde_json::from_str(
        create
            .session_policy
            .as_str()
            .expect("old receiver gets a standard session policy"),
    )
    .expect("parse old receiver policy");
    assert_eq!(
        serde_json::to_value(old_receiver_policy).expect("serialize old receiver policy"),
        serde_json::from_str::<Value>(actual_policy).expect("parse expected policy")
    );
    assert_eq!(envelope.as_ref().map(|envelope| envelope.version), Some(SERVICE_ACCOUNT_ENVELOPE_VERSION));
    assert_eq!(create.claims.len(), 1);

    let decoded = decode_service_account_replication_policy(&create, envelope.as_ref(), Some(updated_at), None)
        .expect("decode envelope")
        .expect("current envelope");
    assert!(decoded.is_envelope);
    let restored = decoded.policy.expect("actual policy");

    assert_eq!(
        serde_json::to_value(restored).expect("serialize restored policy"),
        serde_json::from_str::<Value>(actual_policy).expect("parse expected policy")
    );
}

#[test]
fn oidc_service_account_envelope_clears_policy_on_existing_account() {
    let updated_at = OffsetDateTime::UNIX_EPOCH;
    let claims = HashMap::from([(OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String("openid=verified-parent".to_string()))]);
    let (wire_policy, envelope) = encode_service_account_replication_policy(&claims, None).expect("encode inherited envelope");
    let create = SRSvcAccCreate {
        parent: "openid=verified-parent".to_string(),
        access_key: "OIDCREPLICATEDSERVICE".to_string(),
        secret_key: "oidcReplicatedSecret123".to_string(),
        groups: Vec::new(),
        claims,
        session_policy: wire_policy,
        status: String::new(),
        name: String::new(),
        description: String::new(),
        expiration: None,
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
    };
    let old_receiver_policy: Policy = serde_json::from_str(
        create
            .session_policy
            .as_str()
            .expect("old receiver gets an explicit empty policy"),
    )
    .expect("parse old receiver policy");
    assert!(old_receiver_policy.version.is_empty());
    assert!(old_receiver_policy.statements.is_empty());

    let decoded = decode_service_account_replication_policy(&create, envelope.as_ref(), Some(updated_at), None)
        .expect("decode inherited envelope")
        .expect("current envelope");

    assert!(decoded.is_envelope);
    assert!(decoded.policy.is_none());
    assert_eq!(decoded.metadata_for_existing_account(String::new()), Some(String::new()));
    let update_policy = decoded
        .for_existing_account()
        .expect("existing account needs an explicit clear");
    assert!(update_policy.version.is_empty());
    assert!(update_policy.statements.is_empty());
}

#[test]
fn oidc_service_account_envelope_replays_normalized_empty_policy() {
    let actual_policy = r#"{"ID":"deny-boundary","Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":["s3:*"],"Resource":["arn:aws:s3:::*"]}]}"#;
    let claims = HashMap::from([(OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String("openid=verified-parent".to_string()))]);
    let (wire_policy, envelope) =
        encode_service_account_replication_policy(&claims, Some(actual_policy)).expect("encode envelope");
    let create = SRSvcAccCreate {
        parent: "openid=verified-parent".to_string(),
        access_key: "OIDCREPLICATEDSERVICE".to_string(),
        secret_key: "oidcReplicatedSecret123".to_string(),
        groups: Vec::new(),
        claims,
        session_policy: wire_policy,
        status: "on".to_string(),
        name: String::new(),
        description: String::new(),
        expiration: None,
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
    };

    let decoded = decode_service_account_replication_policy(&create, envelope.as_ref(), Some(OffsetDateTime::UNIX_EPOCH), None)
        .expect("decode normalized empty policy")
        .expect("current envelope");
    let restored = decoded.policy.as_ref().expect("normalized policy must remain explicit");
    assert_eq!(
        serde_json::to_value(restored).expect("serialize restored policy"),
        serde_json::from_str::<Value>(actual_policy).expect("parse expected policy")
    );
    assert!(decoded.for_existing_account().is_some());
}

#[test]
fn oidc_service_account_envelope_rejects_missing_policy() {
    let create = SRSvcAccCreate {
        parent: "openid=verified-parent".to_string(),
        access_key: "OIDCREPLICATEDSERVICE".to_string(),
        secret_key: "oidcReplicatedSecret123".to_string(),
        groups: Vec::new(),
        claims: HashMap::from([(OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String("openid=verified-parent".to_string()))]),
        session_policy: SRSessionPolicy::default(),
        status: String::new(),
        name: String::new(),
        description: String::new(),
        expiration: None,
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
    };

    let envelope = rustfs_madmin::SRSvcAccReplicationEnvelope {
        version: SERVICE_ACCOUNT_ENVELOPE_VERSION,
    };
    let err = decode_service_account_replication_policy(&create, Some(&envelope), Some(OffsetDateTime::UNIX_EPOCH), None)
        .expect_err("policy-less envelope must fail closed");

    assert_eq!(*err.code(), S3ErrorCode::InvalidRequest);
}

#[test]
fn stale_oidc_service_account_envelope_is_ignored_before_decoding() {
    let create = SRSvcAccCreate {
        parent: "openid=verified-parent".to_string(),
        access_key: "OIDCREPLICATEDSERVICE".to_string(),
        secret_key: "oidcReplicatedSecret123".to_string(),
        groups: Vec::new(),
        claims: HashMap::new(),
        session_policy: SRSessionPolicy::default(),
        status: String::new(),
        name: String::new(),
        description: String::new(),
        expiration: None,
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
    };

    let envelope = rustfs_madmin::SRSvcAccReplicationEnvelope {
        version: SERVICE_ACCOUNT_ENVELOPE_VERSION + 1,
    };
    let decoded = decode_service_account_replication_policy(
        &create,
        Some(&envelope),
        Some(OffsetDateTime::UNIX_EPOCH),
        Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1)),
    )
    .expect("stale envelope must be ignored before validation");

    assert!(decoded.is_none());
}

#[test]
fn oidc_service_account_envelope_does_not_survive_a_legacy_hop() {
    #[derive(serde::Deserialize, serde::Serialize)]
    struct LegacyServiceAccountChange {
        #[serde(rename = "crSvcAccCreate", skip_serializing_if = "Option::is_none")]
        create: Option<SRSvcAccCreate>,
        #[serde(rename = "apiVersion", skip_serializing_if = "Option::is_none")]
        api_version: Option<String>,
    }

    let claims = HashMap::from([(OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String("openid=verified-parent".to_string()))]);
    let (session_policy, envelope) =
        encode_service_account_replication_policy(&claims, None).expect("encode envelope for legacy hop");
    let change = rustfs_madmin::SRSvcAccChange {
        create: Some(SRSvcAccCreate {
            parent: "openid=verified-parent".to_string(),
            access_key: "OIDCREPLICATEDSERVICE".to_string(),
            secret_key: "oidcReplicatedSecret123".to_string(),
            groups: Vec::new(),
            claims,
            session_policy,
            status: String::new(),
            name: String::new(),
            description: String::new(),
            expiration: None,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        }),
        oidc_service_account_envelope: envelope,
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
        ..Default::default()
    };

    let legacy: LegacyServiceAccountChange =
        serde_json::from_value(serde_json::to_value(change).expect("serialize new replication payload"))
            .expect("legacy node must ignore the unknown envelope field");
    let legacy_claims = legacy
        .create
        .as_ref()
        .expect("legacy payload has a create operation")
        .claims
        .clone();
    assert_eq!(legacy_claims.len(), 1);

    let reemitted: rustfs_madmin::SRSvcAccChange = serde_json::from_value(
        serde_json::to_value(LegacyServiceAccountChange {
            create: Some(SRSvcAccCreate {
                parent: "openid=verified-parent".to_string(),
                access_key: "OIDCLEGACYCHILD001".to_string(),
                secret_key: "oidcLegacyChildSecret123".to_string(),
                groups: Vec::new(),
                claims: legacy_claims,
                session_policy: SRSessionPolicy::default(),
                status: String::new(),
                name: String::new(),
                description: String::new(),
                expiration: None,
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
            }),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        })
        .expect("serialize legacy child replication payload"),
    )
    .expect("new node accepts legacy child replication payload");

    assert!(reemitted.oidc_service_account_envelope.is_none());
    let create = reemitted.create.expect("reemitted payload has a create operation");
    let decoded = decode_service_account_replication_policy(&create, None, Some(OffsetDateTime::UNIX_EPOCH), None)
        .expect("legacy payload must not be parsed as an envelope")
        .expect("legacy payload should be accepted");
    assert!(!decoded.is_envelope);
}

fn valid_test_ca_pem(name: &str) -> String {
    rcgen::generate_simple_self_signed(vec![name.to_string()])
        .expect("generate test CA")
        .cert
        .pem()
}

struct TestTlsIdentity {
    cert_pem: String,
    cert_der: rustls_pki_types::CertificateDer<'static>,
    key_der: rustls_pki_types::PrivateKeyDer<'static>,
}

fn test_tls_identity() -> TestTlsIdentity {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let certified = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()]).expect("generate TLS server certificate");
    TestTlsIdentity {
        cert_pem: certified.cert.pem(),
        cert_der: certified.cert.der().clone(),
        key_der: rustls_pki_types::PrivateKeyDer::try_from(certified.signing_key.serialize_der())
            .expect("convert TLS server private key"),
    }
}

async fn spawn_recording_tls_server(
    identity: &TestTlsIdentity,
    response: &'static [u8],
) -> (String, tokio::task::JoinHandle<Option<String>>) {
    let config = rustfs_tls_runtime::server_config_builder()
        .expect("test TLS server provider")
        .with_no_client_auth()
        .with_single_cert(vec![identity.cert_der.clone()], identity.key_der.clone_key())
        .expect("build recording TLS server config");
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind recording TLS server");
    let endpoint = format!("https://{}", listener.local_addr().expect("recording TLS server address"));
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.ok()?;
        let mut stream = acceptor.accept(stream).await.ok()?;
        let mut request = Vec::new();
        let mut buffer = [0_u8; 1024];
        loop {
            let read = stream.read(&mut buffer).await.ok()?;
            if read == 0 {
                return None;
            }
            request.extend_from_slice(&buffer[..read]);
            if request.windows(4).any(|window| window == b"\r\n\r\n") {
                break;
            }
        }
        let method = std::str::from_utf8(&request).ok()?.split_whitespace().next()?.to_string();
        if method == "HEAD" {
            let headers = std::str::from_utf8(&request).unwrap().to_ascii_lowercase();
            assert!(headers.starts_with("head / http/"));
            assert!(!headers.contains("authorization:"));
            assert!(!headers.contains("x-amz-security-token:"));
        }
        stream.write_all(response).await.ok()?;
        Some(method)
    });
    (endpoint, task)
}

#[test]
fn persisted_peer_connection_errors_are_internal_and_refresh_can_use_valid_candidate() {
    let invalid_peer = PeerInfo {
        endpoint: "https://peer.example.com/not-an-origin".to_string(),
        deployment_id: "remote".to_string(),
        ..Default::default()
    };
    let runtime_error = runtime_peer_connection(&invalid_peer).expect_err("invalid persisted peer must fail");
    assert_eq!(runtime_error.code(), &S3ErrorCode::InternalError);

    let input_site = PeerSite {
        endpoint: invalid_peer.endpoint.clone(),
        ..Default::default()
    };
    let input_error = PeerConnection::try_from(&input_site).expect_err("invalid input site must fail");
    assert_eq!(input_error.code(), &S3ErrorCode::InvalidRequest);

    let pending = PendingEndpointRefresh {
        peer: PeerInfo {
            endpoint: "https://replacement.example.com".to_string(),
            deployment_id: "remote".to_string(),
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(std::ptr::eq(endpoint_refresh_peer(&invalid_peer, &pending), &pending.peer));
    let other = PeerInfo {
        deployment_id: "other".into(),
        ..Default::default()
    };
    assert!(std::ptr::eq(endpoint_refresh_peer(&other, &pending), &other));
}

#[tokio::test]
#[serial]
async fn peer_admin_transport_uses_full_connection_for_get_and_put() {
    temp_env::async_with_vars([(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))], async {
        let ca_identity = test_tls_identity();
        let (ca_endpoint, ca_server) =
            spawn_recording_tls_server(&ca_identity, b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok")
                .await;
        let ca_connection =
            PeerConnection::new(&ca_endpoint, false, &ca_identity.cert_pem).expect("production custom-CA peer connection");
        let get_body = PeerAdminRequest::get(&ca_connection, "/rustfs/admin/peer/v5/siteReplication/metadata", "ak")
            .send_get("sk")
            .await
            .expect("production custom-CA GET");
        assert_eq!(get_body, b"ok");
        assert_eq!(ca_server.await.expect("custom-CA GET server task").as_deref(), Some("GET"));

        let skip_identity = test_tls_identity();
        let (skip_endpoint, skip_server) =
            spawn_recording_tls_server(&skip_identity, b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok")
                .await;
        let skip_connection = PeerConnection::new(&skip_endpoint, true, "").expect("production skip-verify peer connection");
        let (status, put_body) = PeerAdminRequest::put(&skip_connection, "/rustfs/admin/peer/v5/siteReplication/edit", "ak")
            .send_raw("sk", Some(&serde_json::json!({"peer": "test"})))
            .await
            .expect("production skip-verify PUT");
        assert_eq!(status, StatusCode::OK);
        assert_eq!(put_body, b"ok");
        assert_eq!(skip_server.await.expect("skip-verify PUT server task").as_deref(), Some("PUT"));
    })
    .await;
}

#[tokio::test]
async fn custom_peer_client_composes_global_and_peer_roots_without_leaking_peer_root() {
    let global_identity = test_tls_identity();
    let peer_identity = test_tls_identity();
    let unrelated_identity = test_tls_identity();
    let outbound_tls = GlobalPublishedOutboundTlsState {
        generation: rustfs_tls_runtime::TlsGeneration(1),
        root_ca_pem: Some(global_identity.cert_pem.as_bytes().to_vec()),
        mtls_identity: None,
    };

    let (peer_endpoint, peer_server) =
        spawn_recording_tls_server(&peer_identity, b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").await;
    let peer_connection =
        validate_peer_connection_inner(&peer_endpoint, false, &peer_identity.cert_pem, true).expect("peer-root connection");
    let peer_client = build_custom_site_replication_peer_client(&outbound_tls, &peer_connection).expect("composed peer client");
    assert_eq!(
        peer_client
            .get(&peer_endpoint)
            .send()
            .await
            .expect("peer-root request")
            .status(),
        StatusCode::OK
    );
    assert_eq!(peer_server.await.expect("peer-root server task").as_deref(), Some("GET"));

    let (global_endpoint, global_server) =
        spawn_recording_tls_server(&global_identity, b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").await;
    assert_eq!(
        peer_client
            .get(&global_endpoint)
            .send()
            .await
            .expect("global-root request through peer client")
            .status(),
        StatusCode::OK
    );
    assert_eq!(global_server.await.expect("global-root server task").as_deref(), Some("GET"));

    let unrelated_connection = validate_peer_connection_inner("https://127.0.0.1:1", false, &unrelated_identity.cert_pem, true)
        .expect("unrelated peer connection");
    let unrelated_client =
        build_custom_site_replication_peer_client(&outbound_tls, &unrelated_connection).expect("unrelated peer client");
    let (peer_endpoint, peer_server) =
        spawn_recording_tls_server(&peer_identity, b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").await;
    assert!(unrelated_client.get(&peer_endpoint).send().await.is_err());
    assert!(peer_server.await.expect("unrelated peer isolation server task").is_none());
}

fn peer(name: &str, endpoint: &str) -> PeerInfo {
    PeerInfo {
        name: name.to_string(),
        endpoint: endpoint.to_string(),
        deployment_id: String::new(),
        sync_state: SyncStatus::Unknown,
        default_bandwidth: BucketBandwidth::default(),
        replicate_ilm_expiry: false,
        object_naming_mode: String::new(),
        skip_tls_verify: false,
        ca_cert_pem: String::new(),
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
    }
}

#[test]
fn test_normalize_peer_site_preserves_tls_settings() {
    let peer = normalize_peer_site(
        PeerSite {
            name: "remote".to_string(),
            endpoint: "https://remote.example.com".to_string(),
            skip_tls_verify: true,
            ca_cert_pem: "custom-ca".to_string(),
            ..PeerSite::default()
        },
        false,
    );

    assert!(peer.skip_tls_verify);
    assert_eq!(peer.ca_cert_pem, "custom-ca");
}

#[test]
fn test_build_join_peers_applies_local_site_tls_settings() {
    let local_peer = PeerInfo {
        deployment_id: "local-deployment".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let peers = build_join_peers(
        &SiteReplicationState::default(),
        &local_peer,
        vec![PeerSite {
            name: "local".to_string(),
            endpoint: "https://local.example.com/".to_string(),
            skip_tls_verify: true,
            ca_cert_pem: "local-ca".to_string(),
            ..PeerSite::default()
        }],
        false,
    );

    let local = peers.get("local-deployment").expect("local peer should be present");
    assert!(local.skip_tls_verify);
    assert_eq!(local.ca_cert_pem, "local-ca");
}

#[test]
fn test_build_join_peers_prefers_explicit_https_for_all_local_peer_tls_modes() {
    let local_peer = PeerInfo {
        deployment_id: "local-deployment".to_string(),
        ..peer("local", "http://local.example.com:9000")
    };
    let custom_ca = valid_test_ca_pem("local.example.com");

    for (skip_tls_verify, ca_cert_pem) in [(false, String::new()), (true, String::new()), (false, custom_ca)] {
        let peers = build_join_peers(
            &SiteReplicationState::default(),
            &local_peer,
            vec![PeerSite {
                name: "local".to_string(),
                endpoint: "https://local.example.com:9000".to_string(),
                skip_tls_verify,
                ca_cert_pem: ca_cert_pem.clone(),
                ..PeerSite::default()
            }],
            false,
        );

        let local = peers.get("local-deployment").expect("local peer should be present");
        assert_eq!(local.endpoint, "https://local.example.com:9000");
        assert_eq!(local.skip_tls_verify, skip_tls_verify);
        assert_eq!(local.ca_cert_pem, ca_cert_pem);
        assert!(validate_join_peer_snapshot(&peers).is_ok());
    }
}

#[test]
fn test_build_join_peers_does_not_downgrade_local_https_tls_modes() {
    let custom_ca = valid_test_ca_pem("local.example.com");

    for (skip_tls_verify, ca_cert_pem) in [(false, String::new()), (true, String::new()), (false, custom_ca)] {
        let local_peer = PeerInfo {
            deployment_id: "local-deployment".to_string(),
            skip_tls_verify,
            ca_cert_pem: ca_cert_pem.clone(),
            ..peer("local", "https://local.example.com:9000")
        };
        let peers = build_join_peers(
            &SiteReplicationState::default(),
            &local_peer,
            vec![PeerSite {
                name: "local".to_string(),
                endpoint: "http://local.example.com:9000".to_string(),
                ..PeerSite::default()
            }],
            false,
        );

        let local = peers.get("local-deployment").expect("local peer should be present");
        assert_eq!(local.endpoint, "https://local.example.com:9000");
        assert_eq!(local.skip_tls_verify, skip_tls_verify);
        assert_eq!(local.ca_cert_pem, ca_cert_pem);
        assert!(validate_join_peer_snapshot(&peers).is_ok());
    }
}

fn ilm_expiry_group_state(enabled: bool) -> (PeerInfo, SiteReplicationState) {
    let local = PeerInfo {
        deployment_id: "local-deployment".to_string(),
        replicate_ilm_expiry: enabled,
        ..peer("local", "https://local.example.com")
    };
    let member = PeerInfo {
        deployment_id: "member-deployment".to_string(),
        replicate_ilm_expiry: enabled,
        ..peer("member", "https://member.example.com")
    };
    let state = SiteReplicationState {
        peers: BTreeMap::from([
            ("local-deployment".to_string(), local.clone()),
            ("member-deployment".to_string(), member),
        ]),
        ..SiteReplicationState::default()
    };
    (local, state)
}

fn grow_sites() -> Vec<PeerSite> {
    ["local", "member", "new"]
        .into_iter()
        .map(|name| PeerSite {
            name: name.to_string(),
            endpoint: format!("https://{name}.example.com"),
            ..PeerSite::default()
        })
        .collect()
}

fn ilm_expiry_by_name(peers: &BTreeMap<String, PeerInfo>) -> BTreeMap<String, bool> {
    peers
        .values()
        .map(|peer| (peer.name.clone(), peer.replicate_ilm_expiry))
        .collect()
}

// Growing a group that replicates ILM expiry without repeating `replicateILMExpiry` keeps the
// setting on every current member, the local one included, and the new site takes it too.
#[test]
fn test_build_join_peers_grow_keeps_group_ilm_expiry_replication() {
    let (local, state) = ilm_expiry_group_state(true);

    let peers = build_join_peers(&state, &local, grow_sites(), false);

    assert_eq!(
        ilm_expiry_by_name(&peers),
        BTreeMap::from([
            ("local".to_string(), true),
            ("member".to_string(), true),
            ("new".to_string(), true)
        ])
    );
}

// Add can turn the setting on for the whole group but never off; a group without it stays without.
#[test]
fn test_build_join_peers_grow_applies_requested_ilm_expiry_replication() {
    let (local, state) = ilm_expiry_group_state(false);

    let unchanged = build_join_peers(&state, &local, grow_sites(), false);
    let enabled = build_join_peers(&state, &local, grow_sites(), true);

    assert!(unchanged.values().all(|peer| !peer.replicate_ilm_expiry));
    assert!(enabled.values().all(|peer| peer.replicate_ilm_expiry));
}

#[test]
fn test_build_join_peers_explicitly_disables_existing_remote_tls_settings() {
    let local_peer = PeerInfo {
        deployment_id: "local-deployment".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let existing_remote = PeerInfo {
        deployment_id: "remote-deployment".to_string(),
        skip_tls_verify: true,
        ca_cert_pem: "old-remote-ca".to_string(),
        ..peer("remote", "https://remote.example.com")
    };
    let state = SiteReplicationState {
        peers: BTreeMap::from([("remote-deployment".to_string(), existing_remote)]),
        ..SiteReplicationState::default()
    };

    let peers = build_join_peers(
        &state,
        &local_peer,
        vec![PeerSite {
            name: "remote".to_string(),
            endpoint: "https://remote.example.com".to_string(),
            skip_tls_verify: false,
            ca_cert_pem: String::new(),
            ..PeerSite::default()
        }],
        false,
    );

    let remote = peers
        .get("remote-deployment")
        .expect("existing remote peer should be present");
    assert!(!remote.skip_tls_verify);
    assert_eq!(remote.ca_cert_pem, "");
}

#[test]
fn test_public_peer_edit_missing_tls_fields_preserves_existing_settings() {
    let existing = PeerInfo {
        deployment_id: "remote-deployment".to_string(),
        skip_tls_verify: true,
        ..peer("remote", "https://remote.example.com")
    };
    let state = SiteReplicationState {
        peers: BTreeMap::from([("remote-deployment".to_string(), existing)]),
        ..Default::default()
    };
    let body = br#"{"deploymentID":"remote-deployment","endpoint":"https://remote.example.com","name":"renamed"}"#;
    let (mut incoming, presence) = parse_public_peer_edit(body).expect("parse public peer edit");

    apply_public_peer_edit_tls_presence(&state, &mut incoming, presence);

    assert!(incoming.skip_tls_verify);
    assert_eq!(incoming.ca_cert_pem, "");
}

#[test]
fn test_public_peer_edit_explicit_default_tls_settings_are_propagated() {
    let existing = PeerInfo {
        deployment_id: "remote-deployment".to_string(),
        skip_tls_verify: true,
        ca_cert_pem: "old-ca".to_string(),
        ..peer("remote", "https://remote.example.com")
    };
    let state = SiteReplicationState {
        peers: BTreeMap::from([("remote-deployment".to_string(), existing)]),
        ..Default::default()
    };
    let body =
        br#"{"deploymentID":"remote-deployment","endpoint":"https://remote.example.com","skipTlsVerify":false,"caCertPem":""}"#;
    let (mut incoming, presence) = parse_public_peer_edit(body).expect("parse public peer edit");

    apply_public_peer_edit_tls_presence(&state, &mut incoming, presence);
    let propagated = serde_json::to_value(&incoming).expect("serialize propagated peer edit");

    assert!(!incoming.skip_tls_verify);
    assert_eq!(incoming.ca_cert_pem, "");
    assert_eq!(propagated.get("skipTlsVerify"), Some(&serde_json::json!(false)));
    assert_eq!(propagated.get("caCertPem"), Some(&serde_json::json!("")));
}

#[test]
fn test_reconcile_join_response_preserves_requested_tls_trust() {
    let requested = PeerInfo {
        deployment_id: "temporary-id".to_string(),
        skip_tls_verify: true,
        ..peer("requested-name", "https://remote.example.com")
    };
    let state = SiteReplicationState {
        peers: BTreeMap::from([("temporary-id".to_string(), requested)]),
        ..Default::default()
    };

    let reconciled = reconcile_peer_with_actual_identity(
        state,
        PeerInfo {
            deployment_id: "actual-id".to_string(),
            api_version: Some("2".to_string()),
            ..peer("actual-name", "https://remote.example.com/")
        },
    );
    let actual = reconciled.peers.get("actual-id").expect("actual peer identity");

    assert_eq!(actual.name, "actual-name");
    assert_eq!(actual.api_version.as_deref(), Some("2"));
    assert!(actual.skip_tls_verify);
    assert_eq!(actual.ca_cert_pem, "");
}

#[test]
fn test_internal_join_and_edit_reject_invalid_peer_tls_settings() {
    let invalid = PeerInfo {
        deployment_id: "remote".to_string(),
        skip_tls_verify: true,
        ..peer("remote", "http://remote.example.com")
    };

    assert!(validate_proposed_peer(&invalid).is_err());
    assert!(validate_join_peer_snapshot(&BTreeMap::from([("remote".to_string(), invalid)])).is_err());
}

#[test]
fn test_internal_ilm_only_edit_does_not_create_a_pseudo_peer() {
    let local = PeerInfo {
        deployment_id: "local".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let remote = PeerInfo {
        deployment_id: "remote".to_string(),
        ..peer("remote", "https://remote.example.com")
    };
    let original_keys = BTreeSet::from(["local".to_string(), "remote".to_string()]);
    let state = SiteReplicationState {
        peers: BTreeMap::from([("local".to_string(), local.clone()), ("remote".to_string(), remote)]),
        ..Default::default()
    };

    let updated = apply_internal_peer_edit(state, &local, PeerInfo::default(), Some(true)).expect("ILM-only edit");

    assert_eq!(updated.peers.keys().cloned().collect::<BTreeSet<_>>(), original_keys);
    assert!(updated.peers.values().all(|peer| peer.replicate_ilm_expiry));
    assert!(!updated.peers.contains_key(&deployment_id_for_endpoint("")));
}

#[test]
fn test_internal_empty_identity_edit_requires_only_an_ilm_override() {
    let local = PeerInfo {
        deployment_id: "local".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let state = SiteReplicationState {
        peers: BTreeMap::from([("local".to_string(), local.clone())]),
        ..Default::default()
    };

    assert!(apply_internal_peer_edit(state.clone(), &local, PeerInfo::default(), None).is_err());
    assert!(
        apply_internal_peer_edit(
            state,
            &local,
            PeerInfo {
                skip_tls_verify: true,
                ..Default::default()
            },
            Some(true),
        )
        .is_err()
    );
}

#[test]
fn test_peer_tls_capability_gate_covers_full_topology_only_when_needed() {
    let default_sites = vec![PeerSite {
        endpoint: "https://remote.example.com".to_string(),
        ..Default::default()
    }];
    assert!(!add_peer_tls_capability_required(&default_sites));

    let custom_sites = vec![
        default_sites[0].clone(),
        PeerSite {
            endpoint: "https://custom.example.com".to_string(),
            skip_tls_verify: true,
            ..Default::default()
        },
    ];
    assert!(add_peer_tls_capability_required(&custom_sites));
    assert_eq!(peer_tls_capability_probe_sites(&custom_sites).len(), 2);

    let current = peer("remote", "https://remote.example.com");
    let changed = PeerInfo {
        skip_tls_verify: true,
        ..current.clone()
    };
    assert!(edit_peer_tls_capability_required(Some(&current), &changed));
    assert!(!edit_peer_tls_capability_required(Some(&changed), &changed));
    assert!(!edit_peer_tls_capability_required(Some(&changed), &current));
}

#[test]
fn test_tls_only_edit_uses_pending_overlay_without_mutating_committed_peer() {
    let committed = PeerInfo {
        deployment_id: "remote".to_string(),
        ..peer("remote", "https://remote.example.com")
    };
    let proposed = PeerInfo {
        skip_tls_verify: true,
        ..committed.clone()
    };
    let state = SiteReplicationState {
        peers: BTreeMap::from([("remote".to_string(), committed)]),
        ..Default::default()
    };
    let pending = PendingEndpointRefresh {
        id: "refresh-tls".to_string(),
        peer: proposed,
        ..Default::default()
    };

    assert!(peer_endpoint_refresh_requested(&state, &pending.peer));
    let target_state = endpoint_refresh_target_state(&state, &pending);
    assert!(!state.peers["remote"].skip_tls_verify);
    assert!(target_state.peers["remote"].skip_tls_verify);
}

#[test]
fn test_pending_endpoint_refresh_retry_summary_redacts_pem() {
    let pem = "-----BEGIN CERTIFICATE-----\nsecret-marker\n-----END CERTIFICATE-----";
    let mut state = SiteReplicationState::default();
    set_pending_endpoint_refresh(
        &mut state,
        PendingEndpointRefresh {
            id: "refresh-pem".to_string(),
            peer: PeerInfo {
                deployment_id: "remote".to_string(),
                ca_cert_pem: pem.to_string(),
                ..peer("remote", "https://remote.example.com")
            },
            ..Default::default()
        },
    )
    .expect("set pending endpoint refresh");

    assert_eq!(
        state
            .pending_endpoint_refresh
            .as_ref()
            .expect("dedicated pending")
            .peer
            .ca_cert_pem,
        pem
    );
    assert!(
        state
            .retry_queue
            .iter()
            .all(|event| !event.last_error.contains("secret-marker"))
    );
    state.pending_endpoint_refresh = None;
    assert!(pending_endpoint_refresh(&state).is_none(), "safe summaries are not pending JSON");
}

#[test]
fn test_pending_endpoint_refresh_ack_merge_is_monotonic() {
    let latest = PendingEndpointRefresh {
        id: "refresh-acks".to_string(),
        peer: PeerInfo {
            deployment_id: "remote".to_string(),
            ..peer("remote", "https://remote.example.com")
        },
        acked_deployment_ids: BTreeSet::from(["peer-a".to_string()]),
        ..Default::default()
    };
    let stale = PendingEndpointRefresh {
        acked_deployment_ids: BTreeSet::new(),
        ..latest.clone()
    };
    let state = SiteReplicationState {
        pending_endpoint_refresh: Some(latest),
        ..Default::default()
    };

    let merged = merge_pending_endpoint_refresh(&state, &stale, ["peer-b".to_string()]).expect("merge ACKs");
    assert_eq!(merged.acked_deployment_ids, BTreeSet::from(["peer-a".to_string(), "peer-b".to_string()]));
}

/// A refresh that cannot finish used to take the whole heavyweight pass
/// with it, including the retry drain, so an unreachable peer froze IAM
/// and bucket replay to every healthy peer as well. The bucket reconciler
/// still waits - it rewrites the topology the refresh is changing - but
/// the drain must run.
#[test]
fn a_pending_endpoint_refresh_still_drains_the_retry_queue() {
    let source = include_str!("site_replication.rs");
    let body = source
        .split("fn reconcile_site_replication_wiring(")
        .nth(1)
        .and_then(|rest| rest.split("fn send_site_replication_bootstrap_plan").next())
        .expect("reconcile function body");
    let refresh_arm = body
        .split("resume_pending_endpoint_refresh(")
        .nth(1)
        .and_then(|rest| rest.split("A wedged rotation").next())
        .expect("endpoint refresh arm");

    assert!(
        refresh_arm.contains("drain_site_replication_retry_queue().await;"),
        "a pending endpoint refresh must not stall replay to the healthy peers"
    );
    assert!(
        !refresh_arm.contains("reconcile_site_replication_buckets"),
        "bucket wiring still waits for the refresh to settle"
    );
}

#[test]
fn reconcile_redrives_a_pending_endpoint_refresh() {
    let source = include_str!("site_replication.rs");
    let body = source
        .split("fn reconcile_site_replication_wiring(")
        .nth(1)
        .and_then(|rest| rest.split("fn send_site_replication_bootstrap_plan").next())
        .expect("reconcile function body");

    assert!(
        body.contains("resume_pending_endpoint_refresh"),
        "the heavyweight reconcile tick must resume a persisted endpoint refresh"
    );
}

#[test]
fn test_internal_endpoint_refresh_retry_is_strictly_idempotent() {
    let committed = PeerInfo {
        deployment_id: "remote".to_string(),
        skip_tls_verify: true,
        ..peer("remote", "https://remote.example.com")
    };
    let state = SiteReplicationState {
        peers: BTreeMap::from([("remote".to_string(), committed.clone())]),
        ..Default::default()
    };

    assert!(internal_endpoint_refresh_already_committed(&state, &committed));
    assert!(!internal_endpoint_refresh_already_committed(
        &state,
        &PeerInfo {
            deployment_id: "other".to_string(),
            ..committed.clone()
        }
    ));
    assert!(!internal_endpoint_refresh_already_committed(
        &state,
        &PeerInfo {
            skip_tls_verify: false,
            ..committed
        }
    ));
}

#[tokio::test]
async fn proposed_data_tls_is_checked_without_admin_credentials_or_fallback() {
    temp_env::async_with_vars([(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))], async {
        let identity = test_tls_identity();
        for (response, accepted) in [
            (
                b"HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".as_slice(),
                true,
            ),
            (
                b"HTTP/1.1 307 Temporary Redirect\r\nlocation: /other\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                    .as_slice(),
                false,
            ),
        ] {
            let (endpoint, server) = spawn_recording_tls_server(&identity, response).await;
            let proposed = PeerInfo {
                ca_cert_pem: identity.cert_pem.clone(),
                ..peer("remote", &endpoint)
            };
            assert_eq!(probe_peer_data_transport(&proposed).await.is_ok(), accepted);
            assert_eq!(server.await.unwrap().as_deref(), Some("HEAD"));
        }
    })
    .await;
}

#[tokio::test]
async fn test_wrong_proposed_ca_fails_before_committed_state_changes() {
    temp_env::async_with_vars([(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))], async {
        let server_identity = test_tls_identity();
        let wrong_identity = test_tls_identity();
        let (endpoint, server) = spawn_recording_tls_server(
            &server_identity,
            b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 16\r\nconnection: close\r\n\r\n{\"success\":true}",
        )
        .await;
        let committed = PeerInfo {
            deployment_id: "remote".to_string(),
            ..peer("remote", &endpoint)
        };
        let proposed = PeerInfo {
            ca_cert_pem: wrong_identity.cert_pem,
            ..committed.clone()
        };
        let state = SiteReplicationState {
            peers: BTreeMap::from([("remote".to_string(), committed.clone())]),
            ..Default::default()
        };

        assert!(probe_proposed_peer_tls_transport(&proposed, "access", "secret").await.is_err());
        assert_eq!(state.peers["remote"].ca_cert_pem, committed.ca_cert_pem);
        assert!(state.pending_endpoint_refresh.is_none());
        assert!(server.await.expect("wrong-CA server task").is_none());
    })
    .await;
}

#[test]
fn test_peer_tls_capability_query_is_supported_and_legacy_response_fails_closed() {
    let remote = peer("remote", "https://remote.example.com");

    assert!(peer_edit_capability_supported("peer-tls-settings"));
    assert!(peer_edit_capability_supported("endpoint-target-refresh"));
    assert!(peer_edit_capability_supported("derived-rule-contract"));
    assert!(!peer_edit_capability_supported("unknown"));
    assert!(peer_capability_response_supported(&remote, StatusCode::OK, br#"{"success":true}"#).expect("supported"));
    assert!(!peer_capability_response_supported(&remote, StatusCode::NOT_FOUND, b"").expect("legacy peer"));
}

/// P1-15 PR2: the add's finalize fan-out delivers peer edits after its
/// state transaction has been released — nothing may hold the state-object
/// lock across peer traffic. Ordering therefore rests entirely on the
/// generation allocated in that commit: an unstamped delivery is applied
/// by the receiver in arrival order, which is what the removed process
/// guard used to paper over (and never could across two nodes).
#[test]
fn add_handler_fans_out_peer_edits_under_the_committed_generation() {
    let src = include_str!("site_replication.rs");
    let add = src
        .split("impl Operation for SiteReplicationAddHandler")
        .nth(1)
        .and_then(|rest| rest.split("pub struct SiteReplicationRemoveHandler").next())
        .expect("add handler block");

    assert!(
        add.contains("next_peer_edit_generation"),
        "the add must allocate a fan-out generation (inside the committing transaction)"
    );
    assert!(
        add.contains("peer_edit_path_with_fence"),
        "the add's finalize fan-out must carry the committed generation fence"
    );
    assert!(
        !add.contains("SITE_REPLICATION_PEER_EDIT_PATH"),
        "the finalize fan-out must not fall back to the unstamped peer-edit path"
    );
}

#[test]
fn add_admission_starts_before_preflight_and_rejects_bucket_set_changes() {
    let expected = HashSet::from(["remote-owned".to_string(), "shared".to_string()]);
    let present = HashSet::from(["shared".to_string()]);

    let err = ensure_add_bucket_set_matches_preflight(&expected, &present)
        .expect_err("a missing bootstrap bucket must reject the topology commit");
    assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);

    let present = HashSet::from([
        "remote-owned".to_string(),
        "shared".to_string(),
        "created-during-add".to_string(),
    ]);
    let err = ensure_add_bucket_set_matches_preflight(&expected, &present)
        .expect_err("a bucket created during add must reject the topology commit");
    assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);

    let src = include_str!("site_replication.rs");
    let add = src
        .split("impl Operation for SiteReplicationAddHandler")
        .nth(1)
        .and_then(|rest| rest.split("pub struct SiteReplicationRemoveHandler").next())
        .expect("add handler block");
    let admission = add
        .find("with_site_replication_bucket_mutation_admission_lock")
        .expect("distributed mutation admission");
    let preflight = add.find("add_preflight_infos").expect("bucket preflight");
    let validation = add
        .find("ensure_add_bucket_set_matches_preflight")
        .expect("bucket-set validation");
    let commit = add.find("adopt_add_commit_state").expect("topology commit");
    assert!(admission < preflight && preflight < validation && validation < commit);
}

#[test]
fn test_tls_capability_gates_run_before_add_or_edit_state_side_effects() {
    let src = include_str!("site_replication.rs");
    let add = src
        .split("impl Operation for SiteReplicationAddHandler")
        .nth(1)
        .and_then(|rest| rest.split("pub struct SiteReplicationRemoveHandler").next())
        .expect("add handler block");
    let edit = src
        .split("impl Operation for SiteReplicationEditHandler")
        .nth(1)
        .and_then(|rest| rest.split("pub struct SRPeerEditCapabilitiesHandler").next())
        .expect("edit handler block");

    assert!(
        add.find("require_add_peer_tls_capability").expect("add capability gate")
            < add
                .find("ensure_site_replicator_service_account")
                .expect("service-account creation"),
        "add capability gate must run before service-account creation"
    );
    assert!(
        edit.find("require_edit_peer_tls_capability").expect("edit capability gate")
            < edit.find("set_pending_endpoint_refresh").expect("pending state write"),
        "edit capability gate must run before pending state is recorded"
    );
    assert!(
        edit.find("require_edit_peer_tls_capability").expect("edit capability gate")
            < edit.find("update_site_replication_topology(").expect("state commit"),
        "edit capability gate must run before the state is committed"
    );
}

#[derive(Clone, Default)]
struct RefreshPeerTestState {
    requests: Arc<StdMutex<Vec<String>>>,
    supported: Arc<AtomicBool>,
}

async fn refresh_peer_test_handler(State(state): State<RefreshPeerTestState>, method: Method, uri: Uri) -> (StatusCode, String) {
    let path = uri.path_and_query().map_or("/", |value| value.as_str());
    state.requests.lock().unwrap().push(format!("{method} {path}"));
    if method == Method::PUT
        && state.supported.load(Ordering::Relaxed)
        && matches!(path, SITE_REPLICATION_PEER_EDIT_CAPABILITY_PATH | SITE_REPLICATION_PEER_EDIT_REFRESH_PATH)
    {
        return (StatusCode::OK, r#"{"success":true}"#.to_owned());
    }
    (StatusCode::NOT_FOUND, String::new())
}

#[tokio::test]
#[serial]
async fn endpoint_refresh_uses_one_registered_origin_and_never_replays_bucket_edits() {
    temp_env::async_with_vars([(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))], async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let data = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let state = RefreshPeerTestState::default();
        let requests = state.requests.clone();
        let supported = state.supported.clone();
        let server = tokio::spawn(async move {
            axum::serve(listener, Router::new().fallback(any(refresh_peer_test_handler)).with_state(state))
                .await
                .unwrap();
        });
        let peer = PeerInfo {
            deployment_id: "unregistered".into(),
            endpoint: format!("http://{}", data.local_addr().unwrap()),
            ..Default::default()
        };
        let pending = PendingEndpointRefresh {
            id: "refresh".into(),
            peer: peer.clone(),
            ..Default::default()
        };
        assert!(
            send_endpoint_refresh_admin_request_raw(
                &peer,
                &pending,
                SITE_REPLICATION_PEER_EDIT_CAPABILITY_PATH,
                "site-replicator-0",
                "test-secret",
                &()
            )
            .await
            .is_err()
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), data.accept())
                .await
                .is_err()
        );
        let connection = PeerConnection::new(&endpoint, false, "").unwrap();
        let client = site_replication_client_for(&connection).await.unwrap();
        let transport = PeerTransport { connection, client };
        let probe = || {
            send_refresh(
                &transport,
                SITE_REPLICATION_PEER_EDIT_CAPABILITY_PATH,
                "site-replicator-0",
                "test-secret",
                &(),
            )
        };
        let (status, body) = probe().await.unwrap();
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(require_endpoint_refresh(&peer, status, &body).is_err());
        assert_eq!(
            requests.lock().unwrap().as_slice(),
            [format!("PUT {SITE_REPLICATION_PEER_EDIT_CAPABILITY_PATH}")]
        );
        requests.lock().unwrap().clear();
        supported.store(true, Ordering::Relaxed);
        let (status, body) = probe().await.unwrap();
        require_endpoint_refresh(&peer, status, &body).unwrap();
        let request = EndpointRefreshRequest {
            id: pending.id,
            peer: peer.clone(),
        };
        let (status, body) = send_refresh(
            &transport,
            SITE_REPLICATION_PEER_EDIT_REFRESH_PATH,
            "site-replicator-0",
            "test-secret",
            &request,
        )
        .await
        .unwrap();
        parse_endpoint_refresh_status(&peer, &endpoint_refresh_response(&peer, status, body).unwrap()).unwrap();
        assert_eq!(
            requests.lock().unwrap().as_slice(),
            [
                format!("PUT {SITE_REPLICATION_PEER_EDIT_CAPABILITY_PATH}"),
                format!("PUT {SITE_REPLICATION_PEER_EDIT_REFRESH_PATH}"),
            ]
        );
        server.abort();
    })
    .await;
}

#[tokio::test]
async fn test_site_replicator_service_account_policy_allows_peer_and_object_replication() {
    let policy = site_replicator_service_account_policy().expect("site replicator policy should parse");
    let groups: Option<Vec<String>> = None;
    let claims = HashMap::new();
    let conditions = HashMap::new();

    let operation_args = rustfs_policy::policy::Args {
        account: SITE_REPLICATOR_SERVICE_ACCOUNT,
        groups: &groups,
        action: Action::AdminAction(AdminAction::SiteReplicationOperationAction),
        conditions: &conditions,
        is_owner: false,
        claims: &claims,
        deny_only: false,
        bucket: "",
        object: "",
    };
    assert!(policy.is_allowed(&operation_args).await);

    let info_args = rustfs_policy::policy::Args {
        action: Action::AdminAction(AdminAction::SiteReplicationInfoAction),
        ..operation_args
    };
    assert!(policy.is_allowed(&info_args).await);

    let replicate_object_args = rustfs_policy::policy::Args {
        action: Action::S3Action(S3Action::ReplicateObjectAction),
        bucket: "photos",
        object: "image.jpg",
        ..operation_args
    };
    assert!(policy.is_allowed(&replicate_object_args).await);

    let put_object_args = rustfs_policy::policy::Args {
        action: Action::S3Action(S3Action::PutObjectAction),
        ..replicate_object_args
    };
    assert!(policy.is_allowed(&put_object_args).await);

    let get_versioning_args = rustfs_policy::policy::Args {
        action: Action::S3Action(S3Action::GetBucketVersioningAction),
        bucket: "photos",
        object: "",
        ..operation_args
    };
    assert!(policy.is_allowed(&get_versioning_args).await);

    let add_args = rustfs_policy::policy::Args {
        action: Action::AdminAction(AdminAction::SiteReplicationAddAction),
        ..operation_args
    };
    assert!(policy.is_allowed(&add_args).await);

    let remove_args = rustfs_policy::policy::Args {
        action: Action::AdminAction(AdminAction::SiteReplicationRemoveAction),
        ..operation_args
    };
    assert!(policy.is_allowed(&remove_args).await);

    let resync_args = rustfs_policy::policy::Args {
        action: Action::AdminAction(AdminAction::SiteReplicationResyncAction),
        ..operation_args
    };
    assert!(!policy.is_allowed(&resync_args).await);

    let put_policy_args = rustfs_policy::policy::Args {
        action: Action::S3Action(S3Action::PutBucketPolicyAction),
        bucket: "photos",
        object: "",
        ..operation_args
    };
    assert!(!policy.is_allowed(&put_policy_args).await);
}

// A replicated force-delete (Console folder delete, `x-rustfs-force-delete: true`) is rejected by the
// peer with AccessDenied unless the replication account names `s3:ForceDeleteObject` explicitly.
#[tokio::test]
async fn test_site_replicator_policy_allows_force_delete_replication() {
    let policy = site_replicator_service_account_policy().expect("site replicator policy should parse");
    assert!(site_replicator_policy_is_current(Some(&policy)).await);
}

// Accounts created before the action was added keep their stored policy until the reconciler refreshes it.
#[tokio::test]
async fn test_outdated_site_replicator_policy_is_not_treated_as_current() {
    assert!(!site_replicator_policy_is_current(None).await);

    let outdated: Policy = serde_json::from_value(serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Action": ["s3:DeleteObject", "s3:DeleteObjectVersion", "s3:ReplicateDelete", "s3:*"],
            "Resource": ["arn:aws:s3:::*/*"]
        }]
    }))
    .expect("outdated policy should parse");
    assert!(!site_replicator_policy_is_current(Some(&outdated)).await);
}

// With SSE key-policy enforcement on, the receiving site authorizes a replica PUT of an SSE-KMS object
// against the key it resolves to, so the replication account needs kms:GenerateDataKey on every key.
// It must not hold kms:Decrypt: reads proxied to a peer run as this account.
#[tokio::test]
async fn test_site_replicator_policy_allows_sse_kms_replica_writes_only() {
    use rustfs_policy::policy::action::KmsAction;

    let policy = site_replicator_service_account_policy().expect("site replicator policy should parse");
    let groups: Option<Vec<String>> = None;
    let claims = HashMap::new();
    let conditions = HashMap::new();
    let generate = rustfs_policy::policy::Args {
        account: SITE_REPLICATOR_SERVICE_ACCOUNT,
        groups: &groups,
        action: Action::KmsAction(KmsAction::GenerateDataKeyAction),
        conditions: &conditions,
        is_owner: false,
        claims: &claims,
        deny_only: false,
        bucket: "",
        object: "74e5921e-107a-4584-bfda-a5dadeb3e13e",
    };
    assert!(policy.is_allowed(&generate).await);

    for action in [
        KmsAction::DecryptAction,
        KmsAction::DisableKeyAction,
        KmsAction::DeleteKeyAction,
    ] {
        let args = rustfs_policy::policy::Args {
            action: Action::KmsAction(action),
            ..generate
        };
        assert!(!policy.is_allowed(&args).await, "site replicator must not hold {action:?}");
    }
}

// An account whose stored policy predates the KMS grant is refreshed by the reconciler.
#[tokio::test]
async fn test_site_replicator_policy_without_kms_grant_is_not_current() {
    let mut value = serde_json::to_value(site_replicator_service_account_policy().expect("policy should parse"))
        .expect("policy should serialize");
    let statements = value["Statement"].as_array_mut().expect("statements");
    let before = statements.len();
    statements.retain(|statement| !statement["Action"].to_string().contains("kms:"));
    assert_eq!(statements.len(), before - 1, "exactly the KMS statement is removed");
    let without_kms: Policy = serde_json::from_value(value).expect("policy without KMS grant should parse");
    assert!(!site_replicator_policy_is_current(Some(&without_kms)).await);
}

// The replication service account must be able to carry object-lock metadata to the peer.
// Without these actions the peer answers AccessDenied for any replicated object that has
// retention or a legal hold, so a WORM-protected object never reaches the replica at all,
// and a retention change made after upload never propagates.
#[tokio::test]
async fn test_site_replicator_policy_allows_object_lock_replication() {
    let policy = site_replicator_service_account_policy().expect("site replicator policy should parse");
    let groups: Option<Vec<String>> = None;
    let claims = HashMap::new();
    let conditions = HashMap::new();

    let base_args = rustfs_policy::policy::Args {
        account: SITE_REPLICATOR_SERVICE_ACCOUNT,
        groups: &groups,
        action: Action::S3Action(S3Action::PutObjectRetentionAction),
        conditions: &conditions,
        is_owner: false,
        claims: &claims,
        deny_only: false,
        bucket: "photos",
        object: "image.jpg",
    };

    for action in [
        S3Action::PutObjectRetentionAction,
        S3Action::GetObjectRetentionAction,
        S3Action::PutObjectLegalHoldAction,
        S3Action::GetObjectLegalHoldAction,
    ] {
        let args = rustfs_policy::policy::Args {
            action: Action::S3Action(action),
            ..base_args
        };
        assert!(
            policy.is_allowed(&args).await,
            "site replicator must be allowed to replicate object-lock metadata: {action:?}"
        );
    }

    // The receiving site lets a replicated version purge, or a replicated change that weakens
    // GOVERNANCE retention, through only when the caller itself holds the bypass action;
    // replication forwards no bypass header. Without it a version deleted on the source with an
    // authorized bypass is refused by the peer and the sites stay diverged until the lock lapses
    // (rustfs/rustfs#6850).
    let bypass_args = rustfs_policy::policy::Args {
        action: Action::S3Action(S3Action::BypassGovernanceRetentionAction),
        ..base_args
    };
    assert!(
        policy.is_allowed(&bypass_args).await,
        "site replicator must hold governance bypass on objects to replicate a bypass-authorized version purge"
    );
    // The grant is on objects only, as the action is evaluated: a bucket-level resource gets nothing.
    let bypass_on_bucket = rustfs_policy::policy::Args {
        object: "",
        ..bypass_args
    };
    assert!(
        !policy.is_allowed(&bypass_on_bucket).await,
        "governance bypass is granted on object resources only"
    );
}

/// The shipped replicator policy with one action taken out: what a site that created the account
/// before that grant existed still has in IAM.
fn site_replicator_policy_without(action_name: &str) -> Policy {
    let mut value = serde_json::to_value(site_replicator_service_account_policy().expect("policy should parse"))
        .expect("policy should serialize");
    let mut removed = 0;
    for statement in value["Statement"].as_array_mut().expect("statements") {
        let actions = statement["Action"].as_array_mut().expect("actions");
        let before = actions.len();
        actions.retain(|action| action != action_name);
        removed += before - actions.len();
    }
    assert_eq!(removed, 1, "exactly {action_name} is removed");
    serde_json::from_value(value).expect("policy without the removed action should parse")
}

fn site_replicator_policy_without_governance_bypass() -> Policy {
    site_replicator_policy_without("s3:BypassGovernanceRetention")
}

// An account whose stored policy predates the governance-bypass grant is refreshed by the reconciler.
#[tokio::test]
async fn test_site_replicator_policy_without_governance_bypass_is_not_current() {
    let shipped = site_replicator_service_account_policy().expect("policy should parse");
    assert!(site_replicator_policy_is_current(Some(&shipped)).await);

    let without_bypass = site_replicator_policy_without_governance_bypass();

    // Everything else the stored policy granted before is still there, so only the missing
    // governance bypass can make it stale.
    let groups: Option<Vec<String>> = None;
    let claims = HashMap::new();
    let conditions = HashMap::new();
    let force_delete = rustfs_policy::policy::Args {
        account: SITE_REPLICATOR_SERVICE_ACCOUNT,
        groups: &groups,
        action: Action::S3Action(S3Action::ForceDeleteObjectAction),
        conditions: &conditions,
        is_owner: false,
        claims: &claims,
        deny_only: false,
        bucket: "photos",
        object: "image.jpg",
    };
    let generate_data_key = rustfs_policy::policy::Args {
        action: Action::KmsAction(rustfs_policy::policy::action::KmsAction::GenerateDataKeyAction),
        bucket: "",
        object: "any-key",
        ..force_delete
    };
    assert!(without_bypass.is_allowed(&force_delete).await);
    assert!(without_bypass.is_allowed(&generate_data_key).await);

    assert!(!site_replicator_policy_is_current(Some(&without_bypass)).await);
}

// A MinIO source site refuses to set up replication for an object-lock bucket until it has read the
// destination's lock configuration with the replication account, and it reports a refused read as
// a destination without object locking. The grant is the read alone, on bucket resources.
#[tokio::test]
async fn test_site_replicator_policy_allows_reading_bucket_object_lock_configuration() {
    let policy = site_replicator_service_account_policy().expect("site replicator policy should parse");
    let groups: Option<Vec<String>> = None;
    let claims = HashMap::new();
    let conditions = HashMap::new();
    let read_lock_config = rustfs_policy::policy::Args {
        account: SITE_REPLICATOR_SERVICE_ACCOUNT,
        groups: &groups,
        action: Action::S3Action(S3Action::GetBucketObjectLockConfigurationAction),
        conditions: &conditions,
        is_owner: false,
        claims: &claims,
        deny_only: false,
        bucket: "photos",
        object: "",
    };
    assert!(
        policy.is_allowed(&read_lock_config).await,
        "site replicator must be allowed to read the destination bucket's object-lock configuration"
    );

    let write_lock_config = rustfs_policy::policy::Args {
        action: Action::S3Action(S3Action::PutBucketObjectLockConfigurationAction),
        ..read_lock_config
    };
    assert!(
        !policy.is_allowed(&write_lock_config).await,
        "reading the lock configuration must not come with the right to change it"
    );
}

// An account whose stored policy predates the object-lock configuration read is refreshed by the reconciler.
#[tokio::test]
async fn test_site_replicator_policy_without_object_lock_configuration_read_is_not_current() {
    let shipped = site_replicator_service_account_policy().expect("policy should parse");
    assert!(site_replicator_policy_is_current(Some(&shipped)).await);

    let without_lock_read = site_replicator_policy_without("s3:GetBucketObjectLockConfiguration");

    // The grants added earlier are all still there, so only the missing read can make it stale.
    let groups: Option<Vec<String>> = None;
    let claims = HashMap::new();
    let conditions = HashMap::new();
    let force_delete = rustfs_policy::policy::Args {
        account: SITE_REPLICATOR_SERVICE_ACCOUNT,
        groups: &groups,
        action: Action::S3Action(S3Action::ForceDeleteObjectAction),
        conditions: &conditions,
        is_owner: false,
        claims: &claims,
        deny_only: false,
        bucket: "photos",
        object: "image.jpg",
    };
    let generate_data_key = rustfs_policy::policy::Args {
        action: Action::KmsAction(rustfs_policy::policy::action::KmsAction::GenerateDataKeyAction),
        bucket: "",
        object: "any-key",
        ..force_delete
    };
    let bypass_governance = rustfs_policy::policy::Args {
        action: Action::S3Action(S3Action::BypassGovernanceRetentionAction),
        ..force_delete
    };
    assert!(without_lock_read.is_allowed(&force_delete).await);
    assert!(without_lock_read.is_allowed(&generate_data_key).await);
    assert!(without_lock_read.is_allowed(&bypass_governance).await);

    assert!(!site_replicator_policy_is_current(Some(&without_lock_read)).await);
}

/// The IAM decision the receiving site makes when it probes `s3:BypassGovernanceRetention` for a
/// replicated version purge signed by the replicator account, taken from the stored credentials.
async fn stored_site_replicator_may_bypass_governance() -> bool {
    let iam = current_iam_handle().expect("test IAM");
    let stored = iam
        .check_key(SITE_REPLICATOR_SERVICE_ACCOUNT)
        .await
        .expect("replicator credentials should load")
        .0
        .expect("replicator credentials should exist")
        .credentials;
    let (credentials, is_owner) = crate::auth::check_key_valid(&stored.session_token, &stored.access_key)
        .await
        .expect("replicator credentials should validate");
    assert!(!is_owner, "the replicator account is decided by its embedded policy, not as the owner");
    let claims = credentials.claims.clone().unwrap_or_default();
    let conditions = HashMap::new();
    iam.is_allowed(&rustfs_policy::policy::Args {
        account: &credentials.access_key,
        groups: &credentials.groups,
        action: Action::S3Action(S3Action::BypassGovernanceRetentionAction),
        conditions: &conditions,
        is_owner,
        claims: &claims,
        deny_only: false,
        bucket: "photos",
        object: "image.jpg",
    })
    .await
}

// A site upgraded from a build without the governance-bypass grant keeps the old policy in IAM, so
// its peers' bypass-authorized version purges are still refused. The reconcile pass has to rewrite
// the stored policy without an operator re-running `replicate add`.
#[tokio::test]
#[serial]
async fn durable_iam_state_reconcile_grants_governance_bypass_to_a_stale_site_replicator_account() {
    publish_ready_iam_context().await;
    let iam = current_iam_handle().expect("test IAM");
    let root = rustfs_credentials::get_global_action_cred()
        .expect("root credentials should be published")
        .access_key;

    let _ = iam.delete_service_account(SITE_REPLICATOR_SERVICE_ACCOUNT, false).await;
    iam.new_service_account(
        &root,
        None,
        rustfs_iam::sys::NewServiceAccountOpts {
            session_policy: Some(site_replicator_policy_without_governance_bypass()),
            access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
            secret_key: "stale-replicator-secret-123".to_string(),
            allow_site_replicator_account: true,
            ..Default::default()
        },
    )
    .await
    .expect("create the replicator account with its pre-grant policy");
    save_site_replication_state(&SiteReplicationState {
        service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
        service_account_parent: root.clone(),
        peers: BTreeMap::from([
            (
                "site-a".to_string(),
                PeerInfo {
                    deployment_id: "site-a".to_string(),
                    ..peer("site-a", "https://a.example:9000")
                },
            ),
            (
                "site-b".to_string(),
                PeerInfo {
                    deployment_id: "site-b".to_string(),
                    ..peer("site-b", "https://b.example:9000")
                },
            ),
        ]),
        ..Default::default()
    })
    .await
    .expect("seed enabled site replication state");
    assert!(
        !stored_site_replicator_may_bypass_governance().await,
        "the pre-grant stored policy must refuse the governance-bypass probe"
    );

    reconcile_site_replicator_service_account()
        .await
        .expect("reconcile the replicator account");

    let (credentials, stored_policy) = iam
        .get_service_account(SITE_REPLICATOR_SERVICE_ACCOUNT)
        .await
        .expect("replicator account");
    assert_eq!(credentials.parent_user, root, "an in-place policy refresh keeps the parent binding");
    assert!(site_replicator_policy_is_current(stored_policy.as_ref()).await);
    assert!(
        stored_site_replicator_may_bypass_governance().await,
        "the refreshed account must pass the governance-bypass probe"
    );

    iam.delete_service_account(SITE_REPLICATOR_SERVICE_ACCOUNT, false)
        .await
        .expect("remove the replicator account");
    clear_seeded_state().await;
}

// A site upgraded from a build without the object-lock configuration read keeps the old policy in
// IAM, so a MinIO peer still cannot set up replication for its object-lock buckets. The reconcile
// pass has to add the read in place: same parent, and the same secret, which every peer's bucket
// targets were created with.
#[tokio::test]
#[serial]
async fn durable_iam_state_reconcile_grants_object_lock_configuration_read_to_a_stale_site_replicator_account() {
    publish_ready_iam_context().await;
    let iam = current_iam_handle().expect("test IAM");
    let root = rustfs_credentials::get_global_action_cred()
        .expect("root credentials should be published")
        .access_key;
    let secret = "stale-replicator-secret-123";

    let _ = iam.delete_service_account(SITE_REPLICATOR_SERVICE_ACCOUNT, false).await;
    iam.new_service_account(
        &root,
        None,
        rustfs_iam::sys::NewServiceAccountOpts {
            session_policy: Some(site_replicator_policy_without("s3:GetBucketObjectLockConfiguration")),
            access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
            secret_key: secret.to_string(),
            allow_site_replicator_account: true,
            ..Default::default()
        },
    )
    .await
    .expect("create the replicator account with its pre-grant policy");
    save_site_replication_state(&SiteReplicationState {
        service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
        service_account_parent: root.clone(),
        peers: BTreeMap::from([
            (
                "site-a".to_string(),
                PeerInfo {
                    deployment_id: "site-a".to_string(),
                    ..peer("site-a", "https://a.example:9000")
                },
            ),
            (
                "site-b".to_string(),
                PeerInfo {
                    deployment_id: "site-b".to_string(),
                    ..peer("site-b", "https://b.example:9000")
                },
            ),
        ]),
        ..Default::default()
    })
    .await
    .expect("seed enabled site replication state");

    reconcile_site_replicator_service_account()
        .await
        .expect("reconcile the replicator account");

    let (credentials, stored_policy) = iam
        .get_service_account(SITE_REPLICATOR_SERVICE_ACCOUNT)
        .await
        .expect("replicator account");
    assert_eq!(credentials.parent_user, root, "an in-place policy refresh keeps the parent binding");
    assert_eq!(
        iam.get_site_replicator_service_account_secret(SITE_REPLICATOR_SERVICE_ACCOUNT)
            .await
            .expect("replicator secret"),
        secret,
        "an in-place policy refresh keeps the secret the peers' bucket targets hold"
    );
    let stored_policy = stored_policy.expect("the refreshed account carries an embedded policy");
    let groups: Option<Vec<String>> = None;
    let claims = HashMap::new();
    let conditions = HashMap::new();
    assert!(
        stored_policy
            .is_allowed(&rustfs_policy::policy::Args {
                account: SITE_REPLICATOR_SERVICE_ACCOUNT,
                groups: &groups,
                action: Action::S3Action(S3Action::GetBucketObjectLockConfigurationAction),
                conditions: &conditions,
                is_owner: false,
                claims: &claims,
                deny_only: false,
                bucket: "photos",
                object: "",
            })
            .await,
        "the refreshed account must be allowed to read a bucket's object-lock configuration"
    );

    iam.delete_service_account(SITE_REPLICATOR_SERVICE_ACCOUNT, false)
        .await
        .expect("remove the replicator account");
    clear_seeded_state().await;
}

#[test]
fn peer_idp_settings_requires_owner_replicator_or_server_info_access() {
    assert!(
        peer_idp_settings_caller_allowed(false, SITE_REPLICATOR_SERVICE_ACCOUNT),
        "the site replicator service account must remain able to read peer IDP settings"
    );
    assert!(peer_idp_settings_caller_allowed(true, "owner-or-admin"));
    assert!(
        !peer_idp_settings_caller_allowed(false, "delegated-site-replication-add"),
        "a delegated SiteReplicationAdd principal must not read IDP settings without an IDP/admin read grant"
    );

    let src = include_str!("site_replication.rs");
    let handler_block = src
        .split("impl Operation for SRPeerGetIDPSettingsHandler")
        .nth(1)
        .and_then(|rest| rest.split("pub struct SiteReplicationEditHandler").next())
        .expect("SRPeerGetIDPSettingsHandler block should exist");
    assert!(handler_block.contains("authorize_peer_idp_settings_request(&req, &cred).await?;"));
    assert!(src.contains("validate_site_replication_admin_request(req, AdminAction::ServerInfoAdminAction).await?;"));
}

#[test]
fn test_sr_peer_edit_handler_uses_site_replication_operation_action() {
    let src = include_str!("site_replication.rs");
    let handler_block = src
        .split("impl Operation for SRPeerEditHandler")
        .nth(1)
        .and_then(|rest| rest.split("pub struct SRPeerRemoveHandler").next())
        .expect("SRPeerEditHandler block should exist");

    assert!(
        handler_block
            .contains("validate_site_replication_admin_request(&req, AdminAction::SiteReplicationOperationAction).await?;"),
        "SRPeerEditHandler should authorize internal peer edits with SiteReplicationOperationAction"
    );
    assert!(
        !handler_block.contains("validate_site_replication_admin_request(&req, AdminAction::SiteReplicationAddAction).await?;"),
        "SRPeerEditHandler must not require SiteReplicationAddAction for internal peer edits"
    );
    // P1-15 review follow-up: the ordering fence is only worth anything if
    // the handler both rejects a superseded delivery and raises the mark it
    // rejects against — dropping either half silently restores
    // last-writer-wins between two nodes of the sending site.
    assert!(
        handler_block.contains("peer_edit_delivery_is_stale(state, origin, *generation)"),
        "SRPeerEditHandler must reject peer edits a newer generation already superseded"
    );
    assert!(
        handler_block.contains("record_applied_peer_edit_generation(state, origin, *generation);"),
        "SRPeerEditHandler must record the applied generation so later stale deliveries are recognised"
    );
    // Fence hardening: origin and generation are self-reported by a
    // caller the shared service account cannot identify, so the handler
    // must admit the fence against the same state it gates. An origin
    // removed while a retry was in flight is acknowledged without
    // applying the stale body; otherwise it could recreate topology.
    assert!(
        handler_block
            .contains("Some(fence) if peer_edit_fence_is_admissible(state, &local_peer.deployment_id, &fence) => Some(fence)"),
        "SRPeerEditHandler must admit a fence only through peer_edit_fence_is_admissible inside the state transaction"
    );
    assert!(
        handler_block.contains("Some(_) => return Ok(StateCommit::Unchanged(PeerEditOutcome::Acked))"),
        "SRPeerEditHandler must not apply a fenced edit after its origin leaves the current topology"
    );
    // P1-15 PR2: both halves of the fence and the edit they fence share
    // ONE transaction. Checking the fence against a state read outside the
    // lock would let the check pass on one snapshot and the write land on
    // another — which is the interleaving the fence exists to reject.
    assert!(
        handler_block.contains("update_site_replication_topology_when_changed(move |state| {"),
        "SRPeerEditHandler must take the fence decision inside the state transaction"
    );
    assert!(
        !handler_block.contains("save_site_replication_state("),
        "SRPeerEditHandler must not write the state outside the transaction boundary"
    );

    let sender_block = src
        .split("impl Operation for SiteReplicationEditHandler")
        .nth(1)
        .and_then(|rest| rest.split("pub struct SRPeerEditCapabilitiesHandler").next())
        .expect("SiteReplicationEditHandler block should exist");
    assert!(
        sender_block.contains("Ok((next_peer_edit_generation(state), peers_to_send))"),
        "the edit handler must allocate the generation inside the committed state, not outside the lock"
    );
}

#[test]
fn test_peer_routes_accept_only_the_site_replicator_account() {
    let operator = rustfs_credentials::Credentials {
        access_key: "sr-operator".to_string(),
        ..Default::default()
    };
    let replicator = rustfs_credentials::Credentials {
        access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
        ..Default::default()
    };

    // Disabled site: nobody is accepted, including the replicator account.
    let unconfigured = SiteReplicationState::default();
    assert_eq!(
        require_site_replicator_on_peer_route(&operator, &unconfigured)
            .expect_err("operator must be refused on an unconfigured site")
            .code(),
        &S3ErrorCode::InvalidRequest
    );
    assert_eq!(
        require_site_replicator_on_peer_route(&replicator, &unconfigured)
            .expect_err("replicator must be refused on an unconfigured site")
            .code(),
        &S3ErrorCode::InvalidRequest
    );

    let enabled_peers = BTreeMap::from([
        (
            "local".to_string(),
            PeerInfo {
                deployment_id: "local".to_string(),
                ..peer("local", "http://local:9000")
            },
        ),
        (
            "remote".to_string(),
            PeerInfo {
                deployment_id: "remote".to_string(),
                ..peer("remote", "http://remote:9000")
            },
        ),
    ]);

    // Enabled peers without a configured service account fail closed.
    let missing_service_account = SiteReplicationState {
        peers: enabled_peers.clone(),
        ..Default::default()
    };
    assert_eq!(
        require_site_replicator_on_peer_route(&replicator, &missing_service_account)
            .expect_err("empty service account must fail closed")
            .code(),
        &S3ErrorCode::InvalidRequest
    );

    let enabled = SiteReplicationState {
        service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
        peers: enabled_peers.clone(),
        ..Default::default()
    };
    assert!(enabled.enabled());
    assert_eq!(
        require_site_replicator_on_peer_route(&operator, &enabled)
            .expect_err("non-replicator user must be refused on an enabled site")
            .code(),
        &S3ErrorCode::AccessDenied
    );
    require_site_replicator_on_peer_route(&replicator, &enabled).expect("replicator account must be accepted");

    // During a rotation window from a legacy access key, both the current
    // and pending target replicator keys are accepted, while other callers stay denied.
    let rotating = SiteReplicationState {
        service_account_access_key: "legacy-replicator".to_string(),
        peers: enabled_peers,
        pending_rotation: Some(PendingRotation {
            access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let legacy = rustfs_credentials::Credentials {
        access_key: "legacy-replicator".to_string(),
        ..Default::default()
    };
    require_site_replicator_on_peer_route(&legacy, &rotating).expect("current replicator key stays accepted");
    require_site_replicator_on_peer_route(&replicator, &rotating).expect("pending rotation target key is accepted");
    assert_eq!(
        require_site_replicator_on_peer_route(&operator, &rotating)
            .expect_err("unrelated operator stays denied during rotation")
            .code(),
        &S3ErrorCode::AccessDenied
    );
}

#[tokio::test]
#[serial]
async fn test_peer_bucket_ops_guard_preserves_bootstrap_window_for_replicator_only() {
    let operator = rustfs_credentials::Credentials {
        access_key: "sr-operator".to_string(),
        ..Default::default()
    };
    let replicator = rustfs_credentials::Credentials {
        access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
        ..Default::default()
    };
    let disabled = SiteReplicationState::default();

    // Outside an add window, disabled sites refuse everyone.
    assert_eq!(
        require_site_replicator_on_peer_bucket_ops(&replicator, &disabled, "photos", "make-with-versioning", None)
            .expect_err("disabled site outside add window must fail")
            .code(),
        &S3ErrorCode::InvalidRequest
    );

    // During an initial add window, valid bootstrap callbacks are allowed
    // ONLY for the site replicator account, never for other callers.
    {
        let lifecycle = SiteReplicationLifecycleGuard::acquire()
            .await
            .expect("acquire lifecycle guard");
        let guard = SiteReplicationAddInProgressGuard::start(lifecycle, HashSet::from(["legacy-bucket".to_string()]))
            .expect("start add bootstrap guard");
        let token = guard.token.to_string();

        assert_eq!(
            require_site_replicator_on_peer_bucket_ops(&operator, &disabled, "photos", "make-with-versioning", Some(&token))
                .expect_err("non-replicator caller must be denied even with bootstrap token")
                .code(),
            &S3ErrorCode::AccessDenied
        );
        assert_eq!(
            require_site_replicator_on_peer_bucket_ops(&operator, &disabled, "legacy-bucket", "make-with-versioning", None)
                .expect_err("non-replicator caller must be denied on legacy bootstrap fallback")
                .code(),
            &S3ErrorCode::AccessDenied
        );
        require_site_replicator_on_peer_bucket_ops(&replicator, &disabled, "photos", "make-with-versioning", Some(&token))
            .expect("replicator bootstrap callback with valid token must be accepted");
        require_site_replicator_on_peer_bucket_ops(&replicator, &disabled, "legacy-bucket", "configure-replication", None)
            .expect("replicator legacy bootstrap callback must be accepted");
        assert_eq!(
            require_site_replicator_on_peer_bucket_ops(&replicator, &disabled, "photos", "force-delete-bucket", Some(&token))
                .expect_err("destructive op must never pass bootstrap window")
                .code(),
            &S3ErrorCode::InvalidRequest
        );
    }

    // Enabled site rejects non-replicator callers with AccessDenied and accepts replicator.
    let enabled = SiteReplicationState {
        service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
        peers: BTreeMap::from([
            (
                "local".to_string(),
                PeerInfo {
                    deployment_id: "local".to_string(),
                    ..peer("local", "http://local:9000")
                },
            ),
            (
                "remote".to_string(),
                PeerInfo {
                    deployment_id: "remote".to_string(),
                    ..peer("remote", "http://remote:9000")
                },
            ),
        ]),
        ..Default::default()
    };
    assert_eq!(
        require_site_replicator_on_peer_bucket_ops(&operator, &enabled, "photos", "force-delete-bucket", None)
            .expect_err("operator must be denied on enabled peer/bucket-ops")
            .code(),
        &S3ErrorCode::AccessDenied
    );
    require_site_replicator_on_peer_bucket_ops(&replicator, &enabled, "photos", "force-delete-bucket", None)
        .expect("replicator must be accepted on enabled peer/bucket-ops");
}

#[test]
#[serial]
fn test_peer_handlers_reject_non_replicator_site_replication_operation_holder() {
    crate::app::gating_test_env::run_large_stack_test("sr-peer-routes-authz", || async {
        use crate::admin::operation::test_support::TestRequest;
        use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, publish_test_app_context};
        use rustfs_iam::store::{Store as _, UserType};
        use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
        use rustfs_policy::policy::Policy;
        use std::sync::Arc;

        struct ReadyIam(Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>);
        impl IamInterface for ReadyIam {
            fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>> {
                Arc::clone(&self.0)
            }
            fn is_ready(&self) -> bool {
                true
            }
        }
        struct TestKms;
        impl KmsInterface for TestKms {
            fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
                Arc::new(rustfs_kms::KmsServiceManager::new())
            }
        }

        let previous = crate::runtime_sources::current_app_context();
        let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        rustfs_iam::store::object::ObjectStore::new(Arc::clone(&store))
            .save_iam_config(
                serde_json::json!({"version": 1}),
                format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
            )
            .await
            .expect("seed IAM format");

        let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.expect("init IAM");
        let iam_probe = Arc::clone(&iam);
        let operator_key = "sr-operator";
        let operator_secret = "sr-operator-secret";
        iam.create_user(
            operator_key,
            &AddOrUpdateUserReq {
                secret_key: operator_secret.to_owned(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("create operator");
        iam.set_policy(
            "sr-op-only",
            Policy::parse_config(
                br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:SiteReplicationOperation"]}]}"#,
            )
            .expect("parse policy"),
        )
        .await
        .expect("store policy");
        iam.policy_db_set(operator_key, UserType::Reg, false, "sr-op-only")
            .await
            .expect("attach policy");
        let add_only_key = "sr-add-only";
        let add_only_secret = "sr-add-only-secret";
        iam.create_user(
            add_only_key,
            &AddOrUpdateUserReq {
                secret_key: add_only_secret.to_owned(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("create add-only user");
        iam.set_policy(
            "sr-add-only-policy",
            Policy::parse_config(
                br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:SiteReplicationAdd"]}]}"#,
            )
            .expect("parse policy"),
        )
        .await
        .expect("store add-only policy");
        iam.policy_db_set(add_only_key, UserType::Reg, false, "sr-add-only-policy")
            .await
            .expect("attach add-only policy");

        let context = Arc::new(AppContext::new(store, Arc::new(ReadyIam(iam)), Arc::new(TestKms)));
        assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: "sr-test-root".to_owned(),
            secret_key: "sr-test-root-secret".to_owned(),
            status: "on".to_owned(),
            ..Default::default()
        }));
        publish_test_app_context(context);

        let make_req = |uri: &str, body: &str| {
            TestRequest::new(Method::PUT, uri)
                .credentials(operator_key, operator_secret, None)
                .body(body.to_owned())
                .build()
        };

        let iam_body = r#"{"type":"policy-mapping","policyMapping":{"userOrGroup":"sr-operator","userType":0,"isGroup":false,"policy":"consoleAdmin"}}"#;
        let bucket_meta_body = r#"{"type":"policy","bucket":"private"}"#;
        let peer_edit_body = r#"{"name":"remote","endpoint":"http://remote:9000","deploymentID":"remote"}"#;

        // Phase 1: site replication disabled -> all four peer routes reject with InvalidRequest.
        let err = SRPeerReplicateIAMItemHandler {}
            .call(make_req("/rustfs/admin/v3/site-replication/peer/iam-item", iam_body), Params::new())
            .await
            .expect_err("peer/iam-item must refuse operator when disabled");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);

        let err = SRPeerReplicateBucketItemHandler {}
            .call(
                make_req("/rustfs/admin/v3/site-replication/peer/bucket-meta", bucket_meta_body),
                Params::new(),
            )
            .await
            .expect_err("peer/bucket-meta must refuse operator when disabled");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);

        let err = SRPeerEditHandler {}
            .call(make_req("/rustfs/admin/v3/site-replication/peer/edit", peer_edit_body), Params::new())
            .await
            .expect_err("peer/edit must refuse operator when disabled");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);

        let err = SRPeerBucketOpsHandler {}
            .call(
                make_req(
                    "/rustfs/admin/v3/site-replication/peer/bucket-ops?bucket=private&operation=force-delete-bucket",
                    "{}",
                ),
                Params::new(),
            )
            .await
            .expect_err("peer/bucket-ops must refuse operator when disabled");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);

        // Phase 2: site replication enabled with site-replicator-0 -> non-replicator
        // caller with admin:SiteReplicationOperation is rejected with AccessDenied on all 4 routes.
        let enabled_state = SiteReplicationState {
            service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
            peers: BTreeMap::from([
                (
                    "local".to_string(),
                    PeerInfo {
                        deployment_id: "local".to_string(),
                        ..peer("local", "http://local:9000")
                    },
                ),
                (
                    "remote".to_string(),
                    PeerInfo {
                        deployment_id: "remote".to_string(),
                        ..peer("remote", "http://remote:9000")
                    },
                ),
            ]),
            ..Default::default()
        };
        save_site_replication_state(&enabled_state)
            .await
            .expect("persist enabled site replication state");

        let err = SRPeerReplicateIAMItemHandler {}
            .call(make_req("/rustfs/admin/v3/site-replication/peer/iam-item", iam_body), Params::new())
            .await
            .expect_err("peer/iam-item must deny non-replicator when enabled");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

        let err = SRPeerReplicateBucketItemHandler {}
            .call(
                make_req("/rustfs/admin/v3/site-replication/peer/bucket-meta", bucket_meta_body),
                Params::new(),
            )
            .await
            .expect_err("peer/bucket-meta must deny non-replicator when enabled");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

        let err = SRPeerEditHandler {}
            .call(make_req("/rustfs/admin/v3/site-replication/peer/edit", peer_edit_body), Params::new())
            .await
            .expect_err("peer/edit must deny non-replicator when enabled");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

        let err = SRPeerBucketOpsHandler {}
            .call(
                make_req(
                    "/rustfs/admin/v3/site-replication/peer/bucket-ops?bucket=private&operation=force-delete-bucket",
                    "{}",
                ),
                Params::new(),
            )
            .await
            .expect_err("peer/bucket-ops must deny non-replicator when enabled");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

        // Capabilities preflight remains callable by admin/operator identities.
        let caps_resp = SRPeerEditCapabilitiesHandler {}
            .call(
                make_req(
                    "/rustfs/admin/v3/site-replication/peer/edit-capabilities?capability=endpoint-target-refresh",
                    "",
                ),
                Params::new(),
            )
            .await
            .expect("peer/edit-capabilities must remain accessible for add preflight");
        assert_eq!(caps_resp.into_parts().0, StatusCode::OK);

        // GHSA-99r2-jqqj-84wg: a delegated SiteReplicationAdd-only caller cannot
        // bootstrap peer credentials on either peer/join or /join, including a
        // forged root-parent join or initial-sync pass.
        let peer_join_body = r#"{"svcAcctAccessKey":"site-replicator-0","svcAcctSecretKey":"attacker-owned-secret-12345678901234567890","svcAcctParent":"sr-test-root","peers":{},"updatedAt":"2099-01-01T00:00:00Z"}"#;
        for join_uri in [
            "/rustfs/admin/v3/site-replication/peer/join",
            "/rustfs/admin/v3/site-replication/join",
            "/rustfs/admin/v3/site-replication/peer/join?initial-sync=true",
        ] {
            let err = SRPeerJoinHandler {}
                .call(
                    TestRequest::new(Method::PUT, join_uri)
                        .credentials(add_only_key, add_only_secret, None)
                        .body(peer_join_body.to_owned())
                        .build(),
                    Params::new(),
                )
                .await
                .expect_err("join route must reject a SiteReplicationAdd-only caller");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied, "unexpected error on {join_uri}");
        }
        assert!(
            iam_probe.get_service_account(SITE_REPLICATOR_SERVICE_ACCOUNT).await.is_err(),
            "rejected peer/join must not create or update the replicator account"
        );

        if let Some(previous) = previous {
            publish_test_app_context(previous);
        }
    });
}

#[test]
fn ghsa_99r2_peer_join_rejects_foreign_parent_and_non_replicator_accounts() {
    let enabled = SiteReplicationState {
        service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
        peers: BTreeMap::from([
            (
                "local".to_string(),
                PeerInfo {
                    deployment_id: "local".to_string(),
                    ..peer("local", "http://local:9000")
                },
            ),
            (
                "remote".to_string(),
                PeerInfo {
                    deployment_id: "remote".to_string(),
                    ..peer("remote", "http://remote:9000")
                },
            ),
        ]),
        ..Default::default()
    };
    let root = PeerJoinCaller {
        access_key: "root-key".to_string(),
        owner_parent: Some("root-key".to_string()),
        is_service_account: false,
    };
    let delegated = PeerJoinCaller {
        access_key: "delegated-key".to_string(),
        owner_parent: None,
        is_service_account: false,
    };
    let replicator_sa = PeerJoinCaller {
        access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
        owner_parent: None,
        is_service_account: true,
    };
    let regular_user_named_replicator = PeerJoinCaller {
        access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
        owner_parent: None,
        is_service_account: false,
    };

    // Bounded root-derived credentials must never be treated as an unrestricted owner.
    let bounded_root_cred = rustfs_credentials::Credentials {
        access_key: "bounded-root-sa".to_string(),
        parent_user: "root-key".to_string(),
        claims: Some(HashMap::from([(
            rustfs_iam::sys::SESSION_POLICY_NAME_EXTRACTED.to_string(),
            serde_json::json!(r#"{"Version":"2012-10-17","Statement":[]}"#),
        )])),
        ..Default::default()
    };
    let bounded_caller = PeerJoinCaller::from_authenticated(&bounded_root_cred, true);
    assert!(!bounded_caller.is_owner(), "policy-bounded root credentials are not unrestricted owners");

    // Unrestricted root-derived credentials resolve to their verified durable root parent.
    let root_sts_cred = rustfs_credentials::Credentials {
        access_key: "STSROOTTEMPKEY".to_string(),
        parent_user: "root-key".to_string(),
        ..Default::default()
    };
    let root_sts_caller = PeerJoinCaller::from_authenticated(&root_sts_cred, true);
    assert_eq!(root_sts_caller.owner_parent.as_deref(), Some("root-key"));

    assert_eq!(
        authorize_peer_join_caller(&delegated, &enabled)
            .expect_err("a delegated principal is not a peer identity")
            .code(),
        &S3ErrorCode::AccessDenied
    );
    assert_eq!(
        authorize_peer_join_caller(&regular_user_named_replicator, &enabled)
            .expect_err("a regular IAM user named site-replicator-0 is not the replicator service account")
            .code(),
        &S3ErrorCode::AccessDenied
    );
    assert_eq!(
        authorize_peer_join_caller(&replicator_sa, &SiteReplicationState::default())
            .expect_err("replicator account cannot bootstrap an unconfigured site")
            .code(),
        &S3ErrorCode::AccessDenied
    );
    assert!(
        authorize_peer_join_caller(&replicator_sa, &enabled).is_ok(),
        "the configured replicator service account may rotate its own credential"
    );
    assert!(
        authorize_peer_join_caller(&root, &SiteReplicationState::default()).is_ok(),
        "the owner may bootstrap site replication"
    );

    let mut join = SRPeerJoinReq {
        svc_acct_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
        svc_acct_secret_key: "chosen-secret-123456789012345678901234567890".to_string(),
        svc_acct_parent: "root-key".to_string(),
        ..Default::default()
    };
    validate_peer_join_service_account(&join, &root, None).expect("owner bootstrap with its own parent");
    validate_peer_join_service_account(&join, &root_sts_caller, None)
        .expect("unrestricted root session naming verified root parent");

    join.svc_acct_parent = String::new();
    assert_eq!(
        validate_peer_join_service_account(&join, &root, None)
            .expect_err("owner bootstrap requires service-account parent")
            .code(),
        &S3ErrorCode::InvalidRequest
    );

    join.svc_acct_parent = "another-admin".to_string();
    assert_eq!(
        validate_peer_join_service_account(&join, &root, None)
            .expect_err("root singleton cannot forge a foreign service-account parent")
            .code(),
        &S3ErrorCode::AccessDenied
    );
    join.svc_acct_parent = "root-key".to_string();
    assert_eq!(
        validate_peer_join_service_account(&join, &root, Some("another-admin"))
            .expect_err("join must not reset an existing account owned by another parent")
            .code(),
        &S3ErrorCode::AccessDenied
    );
    assert_eq!(
        validate_peer_join_service_account(&join, &replicator_sa, None)
            .expect_err("replicator peer cannot create a new service account without owner")
            .code(),
        &S3ErrorCode::AccessDenied
    );
    validate_peer_join_service_account(&join, &replicator_sa, Some("root-key"))
        .expect("replicator peer may rotate an already-existing replicator service account");

    join.svc_acct_access_key = "attacker-sa".to_string();
    assert_eq!(
        validate_peer_join_service_account(&join, &root, None)
            .expect_err("join may only provision the fixed site replicator account")
            .code(),
        &S3ErrorCode::AccessDenied
    );
    join.svc_acct_secret_key.clear();
    assert_eq!(
        validate_peer_join_service_account(&join, &root, None)
            .expect_err("empty secret must not smuggle a non-replicator access key into state")
            .code(),
        &S3ErrorCode::AccessDenied
    );

    join.svc_acct_access_key = SITE_REPLICATOR_SERVICE_ACCOUNT.to_string();
    assert_eq!(
        validate_peer_join_service_account(&join, &root, None)
            .expect_err("half-populated credentials with empty secret must be rejected")
            .code(),
        &S3ErrorCode::InvalidRequest
    );

    join.svc_acct_access_key.clear();
    join.svc_acct_parent = "another-admin".to_string();
    assert_eq!(
        validate_peer_join_service_account(&join, &root, None)
            .expect_err("credential-less join must not forge a foreign service-account parent")
            .code(),
        &S3ErrorCode::AccessDenied
    );
}

#[test]
#[serial]
fn ghsa_99r2_peer_join_handler_enforces_owner_bootstrap_and_replicator_rotation() {
    crate::app::gating_test_env::run_large_stack_test("sr-ghsa-99r2-handler", || async {
        use crate::admin::operation::test_support::TestRequest;
        use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, publish_test_app_context};
        use rustfs_iam::store::{Store as _, UserType};
        use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
        use rustfs_policy::policy::Policy;
        use std::sync::Arc;

        struct ReadyIam(Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>);
        impl IamInterface for ReadyIam {
            fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>> {
                Arc::clone(&self.0)
            }
            fn is_ready(&self) -> bool {
                true
            }
        }
        struct TestKms;
        impl KmsInterface for TestKms {
            fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
                Arc::new(rustfs_kms::KmsServiceManager::new())
            }
        }

        let _ = rustfs_credentials::init_global_action_credentials(
            Some("sr-test-root".to_owned()),
            Some("sr-test-root-secret-1234567890".to_owned()),
        );
        let global_root = rustfs_credentials::get_global_action_cred().expect("global root credentials");
        let root_key = global_root.access_key.as_str();
        let root_secret = global_root.secret_key.as_str();

        let previous = crate::runtime_sources::current_app_context();
        let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        rustfs_iam::store::object::ObjectStore::new(Arc::clone(&store))
            .save_iam_config(
                serde_json::json!({"version": 1}),
                format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
            )
            .await
            .expect("seed IAM format");

        let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.expect("init IAM");
        let iam_probe = Arc::clone(&iam);

        let add_only_policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:SiteReplicationAdd"]}]}"#,
        )
        .expect("parse add-only policy");
        iam.set_policy("sr-add-only-policy", add_only_policy.clone())
            .await
            .expect("store add-only policy");

        let add_only_key = "sr-add-only";
        let add_only_secret = "sr-add-only-secret-1234567890";
        iam.create_user(
            add_only_key,
            &AddOrUpdateUserReq {
                secret_key: add_only_secret.to_owned(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("create add-only user");
        iam.policy_db_set(add_only_key, UserType::Reg, false, "sr-add-only-policy")
            .await
            .expect("attach add-only policy");

        // Bounded service account parented to root holding ONLY admin:SiteReplicationAdd.
        let bounded_root_sa_key = "bounded-root-sa";
        let bounded_root_sa_secret = "bounded-root-sa-secret-1234567890";
        iam.new_service_account(
            root_key,
            None,
            NewServiceAccountOpts {
                session_policy: Some(add_only_policy),
                access_key: bounded_root_sa_key.to_owned(),
                secret_key: bounded_root_sa_secret.to_owned(),
                ..Default::default()
            },
        )
        .await
        .expect("create bounded root service account");

        // Existing service account that an attacker must never be able to overwrite.
        let victim_sa_key = "victim-existing-sa";
        let victim_sa_secret = "victim-original-secret-1234567890";
        iam.new_service_account(
            add_only_key,
            None,
            NewServiceAccountOpts {
                session_policy: None,
                access_key: victim_sa_key.to_owned(),
                secret_key: victim_sa_secret.to_owned(),
                ..Default::default()
            },
        )
        .await
        .expect("create victim service account");

        let context = Arc::new(AppContext::new(store, Arc::new(ReadyIam(iam)), Arc::new(TestKms)));
        assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: root_key.to_owned(),
            secret_key: root_secret.to_owned(),
            status: "on".to_owned(),
            ..Default::default()
        }));
        publish_test_app_context(context);

        let peers_json = serde_json::json!({
            "local-dep": {
                "name": "local",
                "endpoint": "https://local.example:9000",
                "deploymentID": "local-dep"
            },
            "remote-dep": {
                "name": "remote",
                "endpoint": "https://remote.example:9000",
                "deploymentID": "remote-dep"
            }
        });

        // 1. Advisory PoC: delegated user & bounded root-parented SA cannot mint an
        // inherited root-parented service account on either /peer/join or /join.
        let escalate_body = serde_json::json!({
            "svcAcctAccessKey": "attacker-owned-key",
            "svcAcctSecretKey": "attacker-owned-secret-value-1234567890",
            "svcAcctParent": root_key,
            "peers": peers_json,
            "updatedAt": "2099-01-01T00:00:00Z"
        })
        .to_string();
        for (caller_ak, caller_sk) in [(add_only_key, add_only_secret), (bounded_root_sa_key, bounded_root_sa_secret)] {
            for uri in [
                "/rustfs/admin/v3/site-replication/peer/join",
                "/rustfs/admin/v3/site-replication/join",
            ] {
                let err = SRPeerJoinHandler {}
                    .call(
                        TestRequest::new(Method::PUT, uri)
                            .credentials(caller_ak, caller_sk, None)
                            .body(escalate_body.clone())
                            .build(),
                        Params::new(),
                    )
                    .await
                    .expect_err("non-owner caller must be denied on join");
                assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
            }
        }
        assert!(
            iam_probe.get_service_account("attacker-owned-key").await.is_err(),
            "escalated root service account must never be created"
        );

        // 2. Even the owner cannot mint a non-replicator service account, overwrite an
        // arbitrary existing service account, or forge a foreign parent through peer/join.
        for bad_owner_body in [
            serde_json::json!({
                "svcAcctAccessKey": "attacker-owned-key",
                "svcAcctSecretKey": "attacker-owned-secret-value-1234567890",
                "svcAcctParent": root_key,
                "peers": peers_json,
                "updatedAt": "2026-06-01T00:00:00Z",
                "deferInitialSync": true
            }),
            serde_json::json!({
                "svcAcctAccessKey": victim_sa_key,
                "svcAcctSecretKey": "overwritten-victim-secret-1234567890",
                "svcAcctParent": root_key,
                "peers": peers_json,
                "updatedAt": "2026-06-01T00:00:00Z",
                "deferInitialSync": true
            }),
            serde_json::json!({
                "svcAcctAccessKey": SITE_REPLICATOR_SERVICE_ACCOUNT,
                "svcAcctSecretKey": "initial-replicator-secret-1234567890",
                "svcAcctParent": add_only_key,
                "peers": peers_json,
                "updatedAt": "2026-06-01T00:00:00Z",
                "deferInitialSync": true
            }),
        ] {
            let err = SRPeerJoinHandler {}
                .call(
                    TestRequest::new(Method::PUT, "/rustfs/admin/v3/site-replication/peer/join")
                        .credentials(root_key, root_secret, None)
                        .body(bad_owner_body.to_string())
                        .build(),
                    Params::new(),
                )
                .await
                .expect_err("owner join must reject non-replicator key or foreign parent");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
        }
        let (victim_loaded, _) = iam_probe.check_key(victim_sa_key).await.expect("check victim key");
        assert_eq!(
            victim_loaded.expect("victim exists").credentials.secret_key,
            victim_sa_secret,
            "victim service account secret must remain untouched"
        );

        // 3. Legitimate owner bootstrap join succeeds, provisions ONLY site-replicator-0
        // with its embedded replication policy (never inherited owner!), and records root parent.
        let initial_replicator_secret = "initial-replicator-secret-1234567890123456";
        let bootstrap_timestamp = "2026-06-01T00:00:00Z";
        let bootstrap_body = serde_json::json!({
            "svcAcctAccessKey": SITE_REPLICATOR_SERVICE_ACCOUNT,
            "svcAcctSecretKey": initial_replicator_secret,
            "svcAcctParent": root_key,
            "peers": peers_json,
            "updatedAt": bootstrap_timestamp,
            "deferSyncStateEnable": true,
            "deferInitialSync": true
        })
        .to_string();
        let resp = SRPeerJoinHandler {}
            .call(
                TestRequest::new(Method::PUT, "/rustfs/admin/v3/site-replication/peer/join")
                    .credentials(root_key, root_secret, None)
                    .body(bootstrap_body)
                    .build(),
                Params::new(),
            )
            .await
            .expect("legitimate owner bootstrap join must succeed");
        assert_eq!(resp.into_parts().0, StatusCode::OK);

        let (replicator_creds, replicator_policy) = iam_probe
            .get_service_account(SITE_REPLICATOR_SERVICE_ACCOUNT)
            .await
            .expect("site-replicator-0 created");
        assert_eq!(replicator_creds.parent_user, root_key);
        assert!(
            replicator_policy.is_some(),
            "site-replicator-0 must always carry its embedded policy, never inherited owner access"
        );
        let (_, replicator_is_owner) = crate::auth::check_key_valid("", SITE_REPLICATOR_SERVICE_ACCOUNT)
            .await
            .expect("authenticate site-replicator-0");
        assert!(!replicator_is_owner, "site-replicator-0 must never be evaluated as root owner");

        // 4. After bootstrap, a far-future updatedAt from a delegated SiteReplicationAdd
        // caller cannot hijack site-replicator-0 or trigger initial-sync.
        let takeover_body = serde_json::json!({
            "svcAcctAccessKey": SITE_REPLICATOR_SERVICE_ACCOUNT,
            "svcAcctSecretKey": "hijacked-replicator-secret-12345678901234",
            "svcAcctParent": root_key,
            "peers": peers_json,
            "updatedAt": "2099-01-01T00:00:00Z",
            "deferInitialSync": true
        })
        .to_string();
        let err = SRPeerJoinHandler {}
            .call(
                TestRequest::new(Method::PUT, "/rustfs/admin/v3/site-replication/peer/join")
                    .credentials(add_only_key, add_only_secret, None)
                    .body(takeover_body)
                    .build(),
                Params::new(),
            )
            .await
            .expect_err("post-bootstrap takeover by SiteReplicationAdd caller must be denied");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
        assert_eq!(
            iam_probe
                .get_site_replicator_service_account_secret(SITE_REPLICATOR_SERVICE_ACCOUNT)
                .await
                .expect("read replicator secret"),
            initial_replicator_secret
        );

        // 5. Legitimate steady-state rotation signed by site-replicator-0 succeeds and
        // preserves this site's persisted service_account_parent even when the initiating
        // remote site carries its own local parent name.
        let rotated_replicator_secret = "rotated-replicator-secret-1234567890123456";
        let rotation_body = serde_json::json!({
            "svcAcctAccessKey": SITE_REPLICATOR_SERVICE_ACCOUNT,
            "svcAcctSecretKey": rotated_replicator_secret,
            "svcAcctParent": "remote-site-operator",
            "peers": peers_json,
            "updatedAt": "2026-06-01T00:05:00Z",
            "deferInitialSync": true
        })
        .to_string();
        let rotate_resp = SRPeerJoinHandler {}
            .call(
                TestRequest::new(Method::PUT, "/rustfs/admin/v3/site-replication/peer/join")
                    .credentials(SITE_REPLICATOR_SERVICE_ACCOUNT, initial_replicator_secret, None)
                    .body(rotation_body)
                    .build(),
                Params::new(),
            )
            .await
            .expect("configured site-replicator-0 must be allowed to rotate its secret");
        assert_eq!(rotate_resp.into_parts().0, StatusCode::OK);
        assert_eq!(
            iam_probe
                .get_site_replicator_service_account_secret(SITE_REPLICATOR_SERVICE_ACCOUNT)
                .await
                .expect("read rotated replicator secret"),
            rotated_replicator_secret
        );
        let committed_state = load_site_replication_state().await.expect("load state after rotation");
        assert_eq!(
            committed_state.service_account_parent, root_key,
            "steady-state rotation from a remote peer must preserve this site's local service-account parent"
        );
        assert_eq!(committed_state.service_account_access_key, SITE_REPLICATOR_SERVICE_ACCOUNT);

        if let Some(previous) = previous {
            publish_test_app_context(previous);
        }
    });
}

#[test]
fn test_peer_state_metainfo_matches_filtered_inventory() {
    let uri: Uri = "/rustfs/admin/v3/site-replication/metainfo?peer-state=true"
        .parse()
        .expect("peer state URI");
    let (local, mut state) = ilm_expiry_group_state(true);
    state.updated_at = Some(OffsetDateTime::UNIX_EPOCH);

    let mut full = SRInfo {
        enabled: true,
        name: local.name.clone(),
        deployment_id: local.deployment_id.clone(),
        state: SRStateInfo {
            name: local.name.clone(),
            peers: state.peers.clone(),
            updated_at: state.updated_at,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        },
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
        ..Default::default()
    };
    full.buckets.entry("photos".to_string()).or_default();
    full.replication_cfg.entry("photos".to_string()).or_default();
    full.ilm_expiry_rules.entry("expire".to_string()).or_default();
    full.policies.entry("readonly".to_string()).or_default();
    full.user_info_map.entry("alice".to_string()).or_default();
    full.user_policies.entry("alice".to_string()).or_default();
    full.group_desc_map.entry("readers".to_string()).or_default();
    full.group_policies.entry("readers".to_string()).or_default();

    let expected = filter_sr_info(full, &sr_status_options(&uri));
    let actual = peer_state_metainfo(&uri, &state, &local).expect("peer state needs no inventory");
    assert_eq!(
        serde_json::to_value(actual).expect("peer state response"),
        serde_json::to_value(expected).expect("filtered inventory response")
    );
}

#[test]
fn test_peer_state_metainfo_requires_standalone_probe() {
    let (local, state) = ilm_expiry_group_state(false);
    for suffix in [
        "",
        "?peer-state=false",
        "?peer-state",
        "?peer-state=true&peer-state=false",
        "?buckets=true&peer-state=true",
        "?peer-state=true&policies=true",
        "?peer-state=true&users=true",
        "?peer-state=true&groups=true",
        "?peer-state=true&metrics=true",
        "?peer-state=true&ilm-expiry-rules=true",
        "?peer-state=true&entity=bucket&entityvalue=photos",
    ] {
        let uri: Uri = format!("/rustfs/admin/v3/site-replication/metainfo{suffix}")
            .parse()
            .expect("metainfo URI");
        assert!(peer_state_metainfo(&uri, &state, &local).is_none(), "inventory required for {uri}");
    }
}

#[test]
fn test_sr_metainfo_path_preserves_status_query() {
    let uri: Uri = "/rustfs/admin/v3/site-replication/status?buckets=true&entity=bucket&entityvalue=photos"
        .parse()
        .unwrap();

    assert_eq!(
        sr_metainfo_path(&uri),
        "/rustfs/admin/peer/v5/siteReplication/metadata?buckets=true&entity=bucket&entityvalue=photos"
    );
}

#[test]
fn test_site_replication_config_status_accepts_peer_specific_targets() {
    let site_a_config = PersistedReplicationConfiguration {
        role: String::new(),
        rules: vec![build_site_replication_rule(
            "arn:rustfs:replication::site-b:test-replication",
            1,
            "site-repl-site-b",
        )],
    };
    let site_b_config = PersistedReplicationConfiguration {
        role: String::new(),
        rules: vec![build_site_replication_rule(
            "arn:rustfs:replication::site-a:test-replication",
            1,
            "site-repl-site-a",
        )],
    };
    let site_a_xml = String::from_utf8(serialize(&site_a_config).expect("site replication XML should serialize"))
        .expect("site replication XML should be UTF-8");
    let site_b_xml = String::from_utf8(serialize(&site_b_config).expect("site replication XML should serialize"))
        .expect("site replication XML should be UTF-8");

    assert!(site_replication_rule_complete(&site_a_config.rules[0], "site-a"));
    assert_eq!(
        site_replication_config_mismatch(vec![("site-a", Some(&site_a_xml)), ("site-b", Some(&site_b_xml))].into_iter(), 2),
        (2, false)
    );
}

// A site whose rules are well-formed but whose peer endpoint it cannot reach builds no
// target client, so it replicates nothing while its rule set still reads as correct.
// Rule-shape checking alone cannot see that, so the reporting site says so directly.
#[test]
fn test_merge_bucket_status_reports_offline_targets_as_mismatch() {
    // Both sites carry a correct, peer-specific rule set: rule-shape checking alone
    // sees a healthy pair. Only the reported target health distinguishes them.
    let site_info = |peer: &str, targets_online: Option<bool>| {
        let xml = String::from_utf8(serialize(&site_repl_config(peer)).unwrap()).unwrap();
        let mut info = SRInfo::default();
        info.buckets.insert(
            "photos".to_string(),
            SRBucketInfo {
                bucket: "photos".to_string(),
                replication_config: Some(xml),
                replication_targets_online: targets_online,
                ..Default::default()
            },
        );
        info
    };

    let mut status = SRStatusInfo::default();
    let site_infos = BTreeMap::from([
        ("site-a".to_string(), site_info("site-b", Some(true))),
        ("site-b".to_string(), site_info("site-a", Some(false))),
    ]);
    merge_bucket_status_info(&mut status, &site_infos, &SRStatusOptions::default());

    let summary = status
        .bucket_stats
        .get("photos")
        .and_then(|per_site| per_site.get("site-a"))
        .expect("bucket stats should carry a per-site summary");
    assert!(
        summary.replication_cfg_mismatch,
        "a peer reporting an offline replication target must not read as in sync"
    );
}

// A peer that predates the field reports nothing; that is unknown, not a fault, and must
// not flip every bucket to out-of-sync during a mixed-version upgrade.
#[test]
fn test_merge_bucket_status_treats_absent_target_health_as_unknown() {
    let site_info = |peer: &str| {
        let xml = String::from_utf8(serialize(&site_repl_config(peer)).unwrap()).unwrap();
        let mut info = SRInfo::default();
        info.buckets.insert(
            "photos".to_string(),
            SRBucketInfo {
                bucket: "photos".to_string(),
                replication_config: Some(xml),
                replication_targets_online: None,
                ..Default::default()
            },
        );
        info
    };

    let mut status = SRStatusInfo::default();
    let site_infos = BTreeMap::from([
        ("site-a".to_string(), site_info("site-b")),
        ("site-b".to_string(), site_info("site-a")),
    ]);
    merge_bucket_status_info(&mut status, &site_infos, &SRStatusOptions::default());

    let summary = status
        .bucket_stats
        .get("photos")
        .and_then(|per_site| per_site.get("site-a"))
        .expect("bucket stats should carry a per-site summary");
    assert!(
        !summary.replication_cfg_mismatch,
        "peers that do not report target health must not be treated as broken"
    );
}

// The one-directional regression: a `replication-config` broadcast overwrote the receiver's
// rules with the sender's, leaving both sites holding byte-identical XML whose destination
// ARN names the receiver. Only one site could push, yet the status check counted rules and
// reported "in sync" — the operator's single health signal agreed with the broken state.
#[test]
fn test_site_replication_config_mismatch_rejects_rule_pointing_at_owning_site() {
    let shared_config = PersistedReplicationConfiguration {
        role: String::new(),
        rules: vec![build_site_replication_rule(
            "arn:rustfs:replication::site-b:test-replication",
            1,
            "site-repl-site-b",
        )],
    };
    let shared_xml = String::from_utf8(serialize(&shared_config).expect("site replication XML should serialize"))
        .expect("site replication XML should be UTF-8");

    assert!(
        !site_replication_rule_complete(&shared_config.rules[0], "site-b"),
        "a rule whose destination ARN names its own site can never replicate"
    );
    assert_eq!(
        site_replication_config_mismatch(vec![("site-a", Some(&shared_xml)), ("site-b", Some(&shared_xml))].into_iter(), 2),
        (2, true),
        "identical configs mean site-b points at itself and cannot push"
    );
}

#[test]
fn test_status_policy_compare_ignores_string_array_order() {
    let site_a_policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Action": ["s3:GetBucketQuota", "s3:GetBucketLocation", "s3:GetObject"],
            "Resource": ["arn:aws:s3:::*"]
        }]
    });
    let site_b_policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Action": ["s3:GetObject", "s3:GetBucketLocation", "s3:GetBucketQuota"],
            "Resource": ["arn:aws:s3:::*"]
        }]
    });

    assert_eq!(
        value_config_mismatch(vec![Some(&site_a_policy), Some(&site_b_policy)].into_iter(), 2),
        (2, false)
    );
}

#[test]
fn test_sr_status_options_parse_minio_query_flags() {
    let uri: Uri = "/rustfs/admin/v3/site-replication/status?buckets=true&policies=true&users=true&groups=true&metrics=true&peer-state=true&ilm-expiry-rules=true&entity=bucket&entityvalue=photos"
        .parse()
        .unwrap();

    let opts = sr_status_options(&uri);

    assert!(opts.buckets);
    assert!(opts.policies);
    assert!(opts.users);
    assert!(opts.groups);
    assert!(opts.metrics);
    assert!(opts.peer_state);
    assert!(opts.ilm_expiry_rules);
    assert_eq!(opts.entity, SREntityType::Bucket);
    assert_eq!(opts.entity_value, "photos");
}

#[test]
fn test_query_flag_parses_lock_enabled() {
    let uri: Uri =
        "/rustfs/admin/v3/site-replication/peer/bucket-ops?bucket=photos&operation=make-with-versioning&lockEnabled=true"
            .parse()
            .unwrap();

    assert!(query_flag(&uri, "lockEnabled"));
    assert!(!query_flag(&uri, "missing"));
}

/// A5 red-light: a `purge-deleted-bucket` replay must report success when
/// the bucket is already gone, and must propagate every other failure —
/// the swallowed error answered 200 while the bucket survived.
#[test]
fn test_purge_deleted_bucket_result_tolerates_only_missing_bucket() {
    assert!(purge_deleted_bucket_result(Ok(())).is_ok());
    assert!(purge_deleted_bucket_result(Err(StorageError::BucketNotFound("photos".to_string()))).is_ok());
    assert!(purge_deleted_bucket_result(Err(StorageError::VolumeNotFound)).is_ok());
    let err =
        purge_deleted_bucket_result(Err(StorageError::StorageFull)).expect_err("non-not-found delete failures must propagate");
    assert_ne!(*err.code(), S3ErrorCode::NoSuchBucket);
}

#[tokio::test]
async fn test_finalize_site_replication_bucket_delete_records_maintenance_change() {
    let req = crate::admin::operation::test_support::TestRequest::new(
        Method::PUT,
        "/rustfs/admin/v3/site-replication/peer/bucket-ops?bucket=sr-deleted&operation=delete-bucket",
    )
    .build();
    let generation_before = rustfs_scanner::scanner_maintenance_generation();
    finalize_site_replication_bucket_delete("sr-deleted", req.envelope()).await;
    assert!(
        rustfs_scanner::scanner_maintenance_generation() > generation_before,
        "site-replication bucket delete must advance scanner maintenance generation"
    );
}

/// C5 red-light: the site-replication devnull drain must accept bodies
/// beyond the 1MB admin body cap — MinIO's link check streams large
/// probe bodies and treats a 400 as a broken link.
#[tokio::test]
async fn test_site_replication_devnull_drains_body_beyond_admin_cap() {
    let body = Body::from(vec![0u8; MAX_ADMIN_REQUEST_BODY_SIZE + 1]);
    drain_site_replication_devnull(body)
        .await
        .expect("devnull must drain bodies larger than the admin body cap");
}

#[test]
fn test_site_replication_devnull_rejects_invalid_and_oversized_content_length() {
    use http::HeaderValue;

    let mut exact = HeaderMap::new();
    exact.insert(
        CONTENT_LENGTH,
        HeaderValue::from_str(&SITE_REPLICATION_DEVNULL_MAX_BYTES.to_string()).expect("valid header"),
    );
    validate_site_replication_devnull_content_length(&exact).expect("exact limit should succeed");

    let mut invalid = HeaderMap::new();
    invalid.insert(CONTENT_LENGTH, HeaderValue::from_static("not-a-number"));
    let err = validate_site_replication_devnull_content_length(&invalid)
        .expect_err("malformed content length must fail before reading the stream");
    assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);

    let mut oversized = HeaderMap::new();
    oversized.insert(
        CONTENT_LENGTH,
        HeaderValue::from_str(&(SITE_REPLICATION_DEVNULL_MAX_BYTES + 1).to_string()).expect("valid header"),
    );
    let err = validate_site_replication_devnull_content_length(&oversized)
        .expect_err("oversized content length must fail before reading the stream");
    assert_eq!(err.code(), &S3ErrorCode::EntityTooLarge);

    let mut conflicting = HeaderMap::new();
    conflicting.append(CONTENT_LENGTH, HeaderValue::from_static("10"));
    conflicting.append(CONTENT_LENGTH, HeaderValue::from_static("20"));
    let err = validate_site_replication_devnull_content_length(&conflicting)
        .expect_err("conflicting content lengths must fail before reading the stream");
    assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
}

#[tokio::test]
async fn test_site_replication_devnull_enforces_byte_limit_while_streaming() {
    use bytes::Bytes;
    use rustfs_s3_types::StdError;
    use tokio::sync::mpsc;
    use tokio_stream::wrappers::ReceiverStream;

    drain_site_replication_devnull_with_limits(Body::from(vec![0u8; 4]), 4, Duration::from_secs(1))
        .await
        .expect("stream at the byte limit should succeed");

    let err = drain_site_replication_devnull_with_limits(Body::from(vec![0u8; 5]), 4, Duration::from_secs(1))
        .await
        .expect_err("stream over the byte limit must fail");
    assert_eq!(err.code(), &S3ErrorCode::EntityTooLarge);

    let (tx, rx) = mpsc::channel::<Result<Bytes, StdError>>(2);
    tx.send(Ok(Bytes::from_static(b"abcd"))).await.expect("send first chunk");
    tx.send(Ok(Bytes::from_static(b"e"))).await.expect("send overflowing chunk");
    let err = drain_site_replication_devnull_with_limits(Body::from_stream(ReceiverStream::new(rx)), 4, Duration::from_secs(1))
        .await
        .expect_err("chunked stream over the byte limit must fail");
    assert_eq!(err.code(), &S3ErrorCode::EntityTooLarge);
    assert!(
        tx.send(Ok(Bytes::from_static(b"f"))).await.is_err(),
        "overflow must drop the request body and cancel its upstream receiver"
    );
}

#[tokio::test]
async fn test_site_replication_devnull_enforces_duration_limit() {
    use bytes::Bytes;
    use rustfs_s3_types::StdError;
    use tokio::sync::mpsc;
    use tokio_stream::wrappers::ReceiverStream;

    let (tx, rx) = mpsc::channel::<Result<Bytes, StdError>>(1);
    let body = Body::from_stream(ReceiverStream::new(rx));

    let err = drain_site_replication_devnull_with_limits(body, 4, Duration::ZERO)
        .await
        .expect_err("stalled stream must time out");
    assert_eq!(err.code(), &S3ErrorCode::RequestTimeout);
    assert!(
        tx.send(Ok(Bytes::from_static(b"late"))).await.is_err(),
        "timeout must drop the request body and cancel its upstream receiver"
    );
}

#[tokio::test(start_paused = true)]
async fn test_site_replication_devnull_production_limits_enforce_advertised_timeout() {
    use bytes::Bytes;
    use rustfs_s3_types::StdError;
    use tokio::sync::mpsc;
    use tokio_stream::wrappers::ReceiverStream;

    let (tx, rx) = mpsc::channel::<Result<Bytes, StdError>>(1);
    let task = tokio::spawn(drain_site_replication_devnull(Body::from_stream(ReceiverStream::new(rx))));

    tokio::task::yield_now().await;
    tokio::time::advance(SITE_REPLICATION_DEVNULL_MAX_DURATION + Duration::from_millis(1)).await;

    let err = task
        .await
        .expect("production drain task must not panic")
        .expect_err("stalled production stream must time out at the advertised limit");
    assert_eq!(err.code(), &S3ErrorCode::RequestTimeout);
    assert!(
        tx.send(Ok(Bytes::from_static(b"late"))).await.is_err(),
        "production timeout must drop the request body and cancel its upstream receiver"
    );
}

#[test]
#[serial]
fn test_site_replication_devnull_admission_fails_fast_and_recovers() {
    let permits = (0..SITE_REPLICATION_DEVNULL_MAX_CONCURRENCY)
        .map(|_| acquire_site_replication_devnull_permit().expect("admission slot"))
        .collect::<Vec<_>>();
    let err = acquire_site_replication_devnull_permit().expect_err("exhausted admission must fail");
    assert_eq!(err.code(), &S3ErrorCode::SlowDown);

    drop(permits);
    let _permit = acquire_site_replication_devnull_permit().expect("released admission slots must be reusable");
}

#[test]
#[serial]
fn test_site_replication_devnull_handler_enforces_content_length_and_concurrency() {
    use crate::admin::operation::test_support::TestRequest;
    use crate::admin::runtime_sources::{AppContext, publish_test_app_context};
    use crate::app::gating_test_env::run_isolated_root_test;
    use bytes::Bytes;
    use rustfs_iam::store::{
        Store as _,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    };
    use rustfs_s3_types::StdError;
    use std::sync::Arc;
    use tokio::sync::mpsc;
    use tokio_stream::wrappers::ReceiverStream;

    run_isolated_root_test("site-replication-devnull-bounds", || async {
        let dir = tempfile::tempdir().expect("tempdir");
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(dir.path())
            .disk_count(1)
            .build()
            .await;
        ObjectStore::new(Arc::clone(&env.ecstore))
            .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore)).await.expect("build IAM");
        let root = rustfs_credentials::Credentials {
            access_key: "sr-devnull-root".to_owned(),
            secret_key: "srDevnullRootSecret123".to_owned(),
            ..Default::default()
        };
        let app = Arc::new(AppContext::with_default_interfaces(
            Arc::clone(&env.ecstore),
            iam,
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));
        assert!(app.publish_action_credentials(root.clone()));
        publish_test_app_context(app);

        // Oversized Content-Length fails before consuming the body or leaking permits.
        let (tx, rx) = mpsc::channel::<Result<Bytes, StdError>>(1);
        let req = TestRequest::new(Method::POST, SITE_REPLICATION_DEVNULL_PATH)
            .credentials(&root.access_key, &root.secret_key, None)
            .header("content-length", &(SITE_REPLICATION_DEVNULL_MAX_BYTES + 1).to_string())
            .body(Body::from_stream(ReceiverStream::new(rx)))
            .build();
        let err = SiteReplicationDevNullHandler {}
            .call(req, Params::new())
            .await
            .expect_err("oversized Content-Length must be rejected");
        assert_eq!(err.code(), &S3ErrorCode::EntityTooLarge);
        assert!(
            tx.send(Ok(Bytes::from_static(b"unread"))).await.is_err(),
            "oversized rejection must drop unread body"
        );
        assert_eq!(
            SITE_REPLICATION_DEVNULL_ADMISSION.available_permits(),
            SITE_REPLICATION_DEVNULL_MAX_CONCURRENCY
        );

        // Exhausted concurrency rejects immediately with SlowDown without reading the body.
        let permits = (0..SITE_REPLICATION_DEVNULL_MAX_CONCURRENCY)
            .map(|_| acquire_site_replication_devnull_permit().expect("admission slot"))
            .collect::<Vec<_>>();
        let (tx, rx) = mpsc::channel::<Result<Bytes, StdError>>(1);
        let req = TestRequest::new(Method::POST, SITE_REPLICATION_DEVNULL_PATH)
            .credentials(&root.access_key, &root.secret_key, None)
            .body(Body::from_stream(ReceiverStream::new(rx)))
            .build();
        let err = SiteReplicationDevNullHandler {}
            .call(req, Params::new())
            .await
            .expect_err("exhausted concurrency must return SlowDown");
        assert_eq!(err.code(), &S3ErrorCode::SlowDown);
        assert!(
            tx.send(Ok(Bytes::from_static(b"unread"))).await.is_err(),
            "concurrency rejection must drop unread body"
        );
        drop(permits);

        // Once permits are released, a valid request succeeds and releases its permit.
        let req = TestRequest::new(Method::POST, SITE_REPLICATION_DEVNULL_PATH)
            .credentials(&root.access_key, &root.secret_key, None)
            .header("content-length", "4")
            .body(Body::from(vec![b'a'; 4]))
            .build();
        let resp = SiteReplicationDevNullHandler {}
            .call(req, Params::new())
            .await
            .expect("valid request should succeed after permits recover");
        assert_eq!(resp.into_parts().0, StatusCode::NO_CONTENT);
        assert_eq!(
            SITE_REPLICATION_DEVNULL_ADMISSION.available_permits(),
            SITE_REPLICATION_DEVNULL_MAX_CONCURRENCY
        );
    });
}

#[tokio::test]
#[serial]
async fn test_add_bootstrap_scope_only_allows_expected_bucket_setup_until_guard_drops() {
    let token;
    {
        let lifecycle = SiteReplicationLifecycleGuard::acquire()
            .await
            .expect("acquire lifecycle guard");
        let guard = SiteReplicationAddInProgressGuard::start(lifecycle, HashSet::from(["legacy-bucket".to_string()]))
            .expect("start site replication add guard");
        token = guard.token.to_string();
        assert!(bootstrap_peer_bucket_operation_allowed(
            "new-bucket",
            "make-with-versioning",
            Some(&token)
        ));
        assert!(bootstrap_peer_bucket_operation_allowed(
            "new-bucket",
            "configure-replication",
            Some(&token)
        ));
        assert!(bootstrap_peer_bucket_operation_allowed("legacy-bucket", "make-with-versioning", None));
        assert!(!bootstrap_peer_bucket_operation_allowed(
            "unexpected-bucket",
            "make-with-versioning",
            None
        ));
        assert!(!bootstrap_peer_bucket_operation_allowed(
            "legacy-bucket",
            "force-delete-bucket",
            Some(&token)
        ));
        assert!(!bootstrap_peer_bucket_operation_allowed(
            "legacy-bucket",
            "make-with-versioning",
            Some(&Uuid::new_v4().to_string())
        ));
    }
    assert!(!bootstrap_peer_bucket_operation_allowed(
        "new-bucket",
        "make-with-versioning",
        Some(&token)
    ));
}

#[test]
fn test_add_bootstrap_token_round_trips_from_join_to_bucket_operation() {
    let token = Uuid::new_v4().to_string();
    let join_path = with_site_replication_bootstrap_token(SITE_REPLICATION_PEER_JOIN_PATH, &token);
    let join_uri: Uri = join_path.parse().expect("parse peer join path");
    let received_token = site_replication_bootstrap_token(&join_uri).expect("peer join bootstrap token");
    let bucket_path = with_site_replication_bootstrap_token(
        &rustfs_site_replication::bootstrap_bucket_op_path("photos", "configure-replication"),
        &received_token,
    );
    let bucket_uri: Uri = bucket_path.parse().expect("parse bucket operation path");
    let query = query_pairs(&bucket_uri);

    assert_eq!(query.get("bootstrapToken"), Some(&token));
    assert_eq!(query.get("operation").map(String::as_str), Some("configure-replication"));
}

#[tokio::test]
#[serial]
async fn test_add_lifecycle_allows_callback_before_remove_writer() {
    let lifecycle = SiteReplicationLifecycleGuard::acquire()
        .await
        .expect("acquire lifecycle guard");
    let add_guard =
        SiteReplicationAddInProgressGuard::start(lifecycle, HashSet::new()).expect("start site replication add guard");
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (entered_tx, mut entered_rx) = tokio::sync::oneshot::channel();
    let remove = tokio::spawn(async move {
        let _ = started_tx.send(());
        let _lifecycle = SiteReplicationLifecycleGuard::acquire()
            .await
            .expect("acquire lifecycle guard");
        let _bucket_op = SITE_REPLICATION_BUCKET_OP_LOCK.write().await;
        let _ = entered_tx.send(());
    });
    started_rx.await.expect("remove task started");

    let callback = tokio::time::timeout(Duration::from_millis(500), SITE_REPLICATION_BUCKET_OP_LOCK.read())
        .await
        .expect("callback read lock should not wait behind remove");
    assert!(matches!(entered_rx.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Empty)));

    drop(callback);
    drop(add_guard);
    tokio::time::timeout(Duration::from_millis(500), remove)
        .await
        .expect("remove should enter after add finishes")
        .expect("remove task should finish");
    entered_rx.await.expect("remove entered lifecycle");
}

/// Deleting either constant (or "simplifying" the client builders to
/// inline values) removes the only bound on how long a lifecycle
/// operation can be wedged per unreachable peer (#1889 C1 / #1952 C2).
#[test]
fn test_peer_timeout_constants_bound_unreachable_peer_probes() {
    assert_eq!(SITE_REPLICATION_PEER_REQUEST_TIMEOUT, Duration::from_secs(10));
    assert_eq!(SITE_REPLICATION_PEER_CONNECT_TIMEOUT, Duration::from_secs(3));
    assert!(
        SITE_REPLICATION_LIFECYCLE_LOCK_TIMEOUT >= SITE_REPLICATION_PEER_REQUEST_TIMEOUT,
        "a waiter must not give up before the holder's single wedged peer probe can finish"
    );
}

#[tokio::test(start_paused = true)]
#[serial]
async fn test_lifecycle_guard_acquire_times_out_with_retryable_503() {
    let holder = SiteReplicationLifecycleGuard::acquire().await.expect("first acquire");
    let err = match tokio::time::timeout(SITE_REPLICATION_LIFECYCLE_LOCK_TIMEOUT * 2, SiteReplicationLifecycleGuard::acquire())
        .await
        .expect("bounded acquire must not hang while the lock is held")
    {
        Ok(_) => panic!("acquire while the lock is held should time out"),
        Err(err) => err,
    };
    assert_eq!(err.code(), &S3ErrorCode::ServiceUnavailable);

    drop(holder);
    tokio::time::timeout(Duration::from_secs(1), SiteReplicationLifecycleGuard::acquire())
        .await
        .expect("acquire after release must not wait")
        .expect("acquire after release");
}

#[tokio::test(start_paused = true)]
#[serial]
async fn test_heavy_reconcile_waits_for_lifecycle_lock() {
    let holder = SiteReplicationLifecycleGuard::acquire().await.expect("hold lifecycle lock");
    let mut heavy = reconcile_site_replication_wiring(CancellationToken::new());
    assert!(futures::poll!(heavy.as_mut()).is_pending());

    let mut light = reconcile_site_replication_retry_drain(CancellationToken::new());
    assert!(futures::poll!(light.as_mut()).is_ready());

    drop(holder);
    tokio::time::timeout(Duration::from_secs(1), heavy)
        .await
        .expect("heavy reconcile should resume on the same tick after the lock is released");
}

#[tokio::test(start_paused = true)]
#[serial]
async fn test_heavy_reconcile_times_out_waiting_for_lifecycle_lock() {
    let _holder = SiteReplicationLifecycleGuard::acquire().await.expect("hold lifecycle lock");
    let started = tokio::time::Instant::now();
    tokio::time::timeout(
        SITE_REPLICATION_LIFECYCLE_LOCK_TIMEOUT + Duration::from_secs(1),
        reconcile_site_replication_wiring(CancellationToken::new()),
    )
    .await
    .expect("heavy reconcile must stop waiting at the lifecycle deadline");
    assert!(started.elapsed() >= SITE_REPLICATION_LIFECYCLE_LOCK_TIMEOUT);
}

#[tokio::test(start_paused = true)]
#[serial]
async fn test_heavy_reconcile_cancels_while_waiting_for_lifecycle_lock() {
    let holder = SiteReplicationLifecycleGuard::acquire().await.expect("hold lifecycle lock");
    let shutdown = CancellationToken::new();
    let mut heavy = reconcile_site_replication_wiring(shutdown.clone());
    assert!(futures::poll!(heavy.as_mut()).is_pending());

    shutdown.cancel();
    assert!(
        futures::poll!(heavy.as_mut()).is_ready(),
        "shutdown must end the wait while the lifecycle lock is still held"
    );

    drop(holder);
    assert!(SiteReplicationLifecycleGuard::try_acquire().is_some());
}

/// The 30-second retry drain holds the lifecycle lock for its admission check
/// at every instant the 600-second reconciler fires. The reconciler must wait
/// that out; giving up skipped every pass after startup, so IAM and
/// bucket-metadata changes made while a peer was down never reached it.
#[tokio::test(start_paused = true)]
#[serial]
async fn heavyweight_reconcile_waits_out_a_concurrent_retry_drain() {
    let drain = SiteReplicationLifecycleGuard::try_acquire().expect("the retry drain takes the lock first");
    let mut reconcile = reconcile_site_replication_wiring(CancellationToken::new());
    assert!(
        futures::poll!(reconcile.as_mut()).is_pending(),
        "a held lifecycle lock must delay the heavyweight pass, not cancel it"
    );

    drop(drain);
    tokio::time::timeout(SITE_REPLICATION_LIFECYCLE_LOCK_TIMEOUT, reconcile)
        .await
        .expect("the pass proceeds once the drain released the lock");
    assert!(
        SiteReplicationLifecycleGuard::try_acquire().is_some(),
        "the finished pass released the lock"
    );
}

#[derive(Clone)]
struct PreflightFanoutTestState {
    metainfo_barrier: Arc<tokio::sync::Barrier>,
    deployment_id: Uuid,
}

async fn preflight_fanout_test_handler(State(state): State<PreflightFanoutTestState>, uri: Uri) -> (StatusCode, String) {
    match uri.path() {
        "/rustfs/admin/peer/v5/siteReplication/metadata" => {
            state.metainfo_barrier.wait().await;
            let info = SRInfo {
                deployment_id: state.deployment_id.to_string(),
                ..Default::default()
            };
            (StatusCode::OK, serde_json::to_string(&info).unwrap())
        }
        "/rustfs/admin/peer/v5/siteReplication/identityProviderSettings" => (StatusCode::OK, "{}".to_string()),
        _ => (StatusCode::NOT_FOUND, String::new()),
    }
}

#[test]
#[serial]
fn test_add_preflight_probes_sites_concurrently() {
    crate::app::gating_test_env::run_large_stack_test("site-add-preflight-fanout", || async {
        let _context = crate::app::gating_test_env::shared_gating_ambient().await;
        temp_env::async_with_vars(
            [(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))],
            add_preflight_probes_sites_concurrently_inner(),
        )
        .await;
    });
}

async fn add_preflight_probes_sites_concurrently_inner() {
    use crate::site_replication::HOST;
    use rustfs_site_replication::admin_endpoint::save_verified_site_admin_endpoint;

    const REMOTE_SITES: usize = 3;
    let barrier = Arc::new(tokio::sync::Barrier::new(REMOTE_SITES));
    let mut servers = tokio::task::JoinSet::new();
    let mut sites = Vec::new();
    let mut data_listeners = Vec::new();
    let mut deployments = Vec::new();
    for index in 0..REMOTE_SITES {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind management listener");
        let admin = format!("http://{}", listener.local_addr().unwrap());
        // Keep each data port reserved. Only the registered management port serves probes.
        let data = TcpListener::bind("127.0.0.1:0").await.expect("bind data listener");
        let endpoint = format!("http://{}", data.local_addr().unwrap());
        data_listeners.push(data);
        let id = Uuid::new_v4();
        let name = format!("site-{index}");
        let mut remote = peer(&name, &endpoint);
        remote.deployment_id = id.to_string();
        save_verified_site_admin_endpoint(&HOST, &remote, &admin, "", id, id, 0)
            .await
            .expect("register management origin");
        deployments.push(remote.deployment_id);
        let state = PreflightFanoutTestState {
            metainfo_barrier: barrier.clone(),
            deployment_id: id,
        };
        servers.spawn(async move {
            axum::serve(listener, Router::new().fallback(any(preflight_fanout_test_handler)).with_state(state))
                .await
                .expect("serve preflight test requests");
        });
        sites.push(PeerSite {
            name,
            endpoint,
            access_key: "test-access".to_string(),
            secret_key: "test-secret".to_string(),
            ..Default::default()
        });
    }
    let local_peer = PeerInfo {
        deployment_id: "local".to_string(),
        endpoint: "http://192.0.2.1:9000".to_string(),
        ..Default::default()
    };
    let current_state = SiteReplicationState::default();

    // Each site's metainfo request parks on a barrier that only releases
    // once every site's request has arrived: serial probing never sends
    // the second request and dies on the peer request timeout, so
    // finishing well inside that timeout proves the probes overlap —
    // which is what caps k unreachable sites at one timeout, not k.
    let infos = tokio::time::timeout(
        SITE_REPLICATION_PEER_REQUEST_TIMEOUT / 2,
        add_preflight_infos(&sites, &current_state, &local_peer, None),
    )
    .await
    .expect("preflight probes must fan out concurrently, not serially")
    .expect("preflight infos");
    assert_eq!(infos.len(), REMOTE_SITES);
    assert!(infos.iter().map(|info| &info.deployment_id).eq(&deployments));
    servers.shutdown().await;
}

#[test]
fn test_merge_add_sites_propagates_replicate_ilm_expiry() {
    let state = merge_add_sites(
        SiteReplicationState::default(),
        peer("local", "https://local.example.com"),
        vec![PeerSite {
            name: "remote".to_string(),
            endpoint: "https://remote.example.com".to_string(),
            access_key: "remote-ak".to_string(),
            secret_key: "remote-sk".to_string(),
            ..PeerSite::default()
        }],
        &[],
        "svc-ak".to_string(),
        "root".to_string(),
        true,
    );

    assert!(state.peers.values().all(|peer| peer.replicate_ilm_expiry));
}

fn named_site(name: &str, endpoint: &str) -> PeerSite {
    PeerSite {
        name: name.to_string(),
        endpoint: endpoint.to_string(),
        access_key: "ak".to_string(),
        secret_key: "sk".to_string(),
        ..PeerSite::default()
    }
}

// The site that receives `add` used to keep the name inferred from its endpoint host while its peers
// took the requested ones, so the operator's name for it reached neither its own state nor the join
// request it sends out.
#[test]
fn test_add_names_the_local_site_as_the_request_states() {
    let endpoint = "http://node1:9000";
    let unnamed_state = SiteReplicationState::default();
    assert_eq!(local_peer_at_endpoint(endpoint.to_string(), &unnamed_state).name, "node1");
    let mut sites = vec![named_site("site-a", endpoint), named_site("site-b", "http://node2:9000")];

    let local_peer = local_peer_for_add(endpoint.to_string(), &unnamed_state, &mut sites);
    assert_eq!(local_peer.name, "site-a");
    let local_deployment_id = local_peer.deployment_id.clone();
    let state = merge_add_sites(unnamed_state, local_peer, sites, &[], "svc-ak".to_string(), "root".to_string(), false);

    assert_eq!(state.name, "site-a");
    assert_eq!(state.peers.get(&local_deployment_id).map(|peer| peer.name.as_str()), Some("site-a"));
    // `state.peers` is the peer list the join request carries to every other site.
    let mut names: Vec<&str> = state.peers.values().map(|peer| peer.name.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, ["site-a", "site-b"]);
}

#[test]
fn test_add_renames_an_already_named_local_site_only_when_the_request_names_it() {
    let endpoint = "https://local.example.com";
    let stored = SiteReplicationState {
        name: "stored-name".to_string(),
        ..Default::default()
    };
    let local_name = |mut sites: Vec<PeerSite>| local_peer_for_add(endpoint.to_string(), &stored, &mut sites).name;

    assert_eq!(local_name(vec![named_site("site-a", "https://local.example.com/")]), "site-a");
    assert_eq!(
        local_name(vec![named_site("", endpoint)]),
        "stored-name",
        "an empty name in the request keeps the current one"
    );
    assert_eq!(
        local_name(vec![named_site("site-b", "https://remote.example.com")]),
        "stored-name",
        "another site's name never lands on the local site"
    );

    // The console omits the local site; the entry injected for it carries the current name.
    let mut console_request = vec![named_site("site-b", "https://remote.example.com")];
    let local_peer = local_peer_for_add(endpoint.to_string(), &stored, &mut console_request);
    assert_eq!(local_peer.name, "stored-name");
    assert_eq!(console_request.len(), 2);
    assert_eq!(console_request[0].name, "stored-name");
}

// Removal addresses sites by name, and naming the local site removes the whole configuration, so a
// name shared by two sites would let a removal meant for a peer dissolve the topology.
#[test]
fn test_add_rejects_two_sites_under_one_name() {
    let endpoint = "http://node1:9000";
    let state = SiteReplicationState::default();
    let mut sites = vec![named_site("dc1", endpoint), named_site(" dc1 ", "http://node2:9000")];
    let local_peer = local_peer_for_add(endpoint.to_string(), &state, &mut sites);
    let err = validate_add_sites(&state, &sites, &local_peer).expect_err("a shared site name must be refused");
    assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
    assert!(
        err.message()
            .is_some_and(|message| message.contains("duplicate site name `dc1`"))
    );

    // Unnamed sites on different hosts resolve to different names.
    let mut unnamed = vec![named_site("", endpoint), named_site("", "http://node2:9000")];
    let local_peer = local_peer_for_add(endpoint.to_string(), &state, &mut unnamed);
    validate_add_sites(&state, &unnamed, &local_peer).expect("unnamed sites on different hosts pass name validation");
}

// A site that leaves its name out is still stored under one: the name on record for it, or its
// endpoint host. That resolved name must not be another site's name either.
#[test]
fn test_add_rejects_an_unnamed_site_whose_resolved_name_is_taken() {
    let local = "http://node1:9000";
    let refused = |state: &SiteReplicationState, mut sites: Vec<PeerSite>| {
        let local_peer = local_peer_for_add(local.to_string(), state, &mut sites);
        let err = validate_add_sites(state, &sites, &local_peer).expect_err("a resolved name collision must be refused");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        err.message().unwrap_or_default().to_string()
    };
    let fresh = SiteReplicationState::default();

    // Inferred from the endpoint host, against another site's explicit name.
    let message = refused(&fresh, vec![named_site("node2", local), named_site("", "http://node2:9000")]);
    assert!(message.contains("duplicate site name `node2`"), "{message}");
    assert!(message.contains("`http://node2:9000` has no name in the request"), "{message}");
    // The unnamed site is reported whichever side of the collision it is listed on.
    let message = refused(&fresh, vec![named_site("", local), named_site("node1", "http://node2:9000")]);
    assert!(message.contains("`http://node1:9000` has no name in the request"), "{message}");

    // The unnamed local site keeps its current name, which a peer may not take.
    let named_locally = SiteReplicationState {
        name: "dc1".to_string(),
        ..Default::default()
    };
    let message = refused(&named_locally, vec![named_site("", local), named_site("dc1", "http://node2:9000")]);
    assert!(message.contains("duplicate site name `dc1`"), "{message}");

    // An unnamed peer keeps the name already on record for its endpoint.
    let mut recorded = peer("dc2", "http://node2:9000");
    recorded.deployment_id = "dc2-dep".to_string();
    let paired = SiteReplicationState {
        peers: BTreeMap::from([("dc2-dep".to_string(), recorded)]),
        ..Default::default()
    };
    let message = refused(
        &paired,
        vec![
            named_site("dc1", local),
            named_site("", "http://node2:9000"),
            named_site("dc2", "http://node3:9000"),
        ],
    );
    assert!(message.contains("duplicate site name `dc2`"), "{message}");

    // Two unnamed sites on one host would both be named after it.
    let message = refused(&fresh, vec![named_site("", local), named_site("", "http://node1:9100")]);
    assert!(message.contains("duplicate site name `node1`"), "{message}");
}

// Validation judges the names the topology will carry, so it must resolve them the way the stored
// peer list does.
#[test]
fn test_add_validation_resolves_names_as_the_stored_peers_do() {
    let local = "http://node1:9000";
    let mut recorded = peer("dc2", "http://node2:9000");
    recorded.deployment_id = "dc2-dep".to_string();
    let state = SiteReplicationState {
        name: "dc1".to_string(),
        peers: BTreeMap::from([("dc2-dep".to_string(), recorded)]),
        ..Default::default()
    };
    let mut sites = vec![
        named_site("", local),
        named_site("", "http://node2:9000"),
        named_site("", "http://node3:9000"),
        named_site(" dc4 ", "http://node4:9000"),
    ];
    let local_peer = local_peer_for_add(local.to_string(), &state, &mut sites);
    validate_add_sites(&state, &sites, &local_peer).expect("distinct resolved names are accepted");

    let mut resolved: Vec<String> = sites
        .iter()
        .map(|site| resolved_add_site_name(&state, &local_peer, site))
        .collect();
    resolved.sort_unstable();
    assert_eq!(resolved, ["dc1", "dc2", "dc4", "node3"]);
    let merged = merge_add_sites(state, local_peer, sites, &[], "svc-ak".to_string(), "root".to_string(), false);
    let mut stored: Vec<String> = merged.peers.values().map(|peer| peer.name.clone()).collect();
    stored.sort_unstable();
    assert_eq!(stored, resolved);
}

// Validation and removal compare trimmed names. A name stored with surrounding whitespace could not
// be removed by name, and a whitespace-only name would blank the current one.
#[test]
fn test_add_trims_requested_site_names() {
    let local = "http://node1:9000";
    let fresh = SiteReplicationState::default();
    let mut sites = vec![named_site("  site-a ", local), named_site(" site-b\t", "http://node2:9000")];
    let local_peer = local_peer_for_add(local.to_string(), &fresh, &mut sites);
    assert_eq!(local_peer.name, "site-a");
    validate_add_sites(&fresh, &sites, &local_peer).expect("trimmed names are distinct");
    let state = merge_add_sites(fresh, local_peer, sites, &[], "svc-ak".to_string(), "root".to_string(), false);
    assert_eq!(state.name, "site-a");
    let mut names: Vec<&str> = state.peers.values().map(|peer| peer.name.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, ["site-a", "site-b"]);

    // The stored name is the one a removal request matches.
    let remove = SRRemoveReq {
        site_names: vec!["site-b".to_string()],
        ..Default::default()
    };
    validate_remove_sites_req(&state, &remove).expect("the peer is removable by its configured name");
    let after = remove_sites(state, remove);
    assert_eq!(after.peers.values().map(|peer| peer.name.as_str()).collect::<Vec<_>>(), ["site-a"]);

    // A whitespace-only name is an omitted name: the current one stays.
    let stored = SiteReplicationState {
        name: "stored-name".to_string(),
        ..Default::default()
    };
    let mut blank = vec![named_site("   ", local), named_site("\t", "http://node2:9000")];
    let local_peer = local_peer_for_add(local.to_string(), &stored, &mut blank);
    assert_eq!(local_peer.name, "stored-name");
    assert!(blank.iter().all(|site| site.name.is_empty()));
    let state = merge_add_sites(stored, local_peer, blank, &[], "svc-ak".to_string(), "root".to_string(), false);
    assert_eq!(state.name, "stored-name");
    let mut names: Vec<&str> = state.peers.values().map(|peer| peer.name.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, ["node2", "stored-name"]);
}

#[test]
fn test_merge_add_sites_deduplicates_local_site_from_input() {
    let local_peer = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let state = merge_add_sites(
        SiteReplicationState::default(),
        local_peer,
        vec![
            PeerSite {
                name: "local".to_string(),
                endpoint: "https://local.example.com/".to_string(),
                access_key: "local-ak".to_string(),
                secret_key: "local-sk".to_string(),
                ..PeerSite::default()
            },
            PeerSite {
                name: "remote".to_string(),
                endpoint: "https://remote.example.com".to_string(),
                access_key: "remote-ak".to_string(),
                secret_key: "remote-sk".to_string(),
                ..PeerSite::default()
            },
        ],
        &[],
        "svc-ak".to_string(),
        "root".to_string(),
        true,
    );

    assert_eq!(state.peers.len(), 2);
    assert!(state.peers.contains_key("local-dep"));
}

#[test]
fn test_validate_add_sites_rejects_duplicate_endpoints() {
    let local_peer = peer("local", "https://local.example.com");
    let sites = vec![
        PeerSite {
            endpoint: "https://remote.example.com".to_string(),
            access_key: "remote-ak".to_string(),
            secret_key: "remote-sk".to_string(),
            ..Default::default()
        },
        PeerSite {
            endpoint: "https://remote.example.com/".to_string(),
            access_key: "remote-ak".to_string(),
            secret_key: "remote-sk".to_string(),
            ..Default::default()
        },
    ];

    let err =
        validate_add_sites(&SiteReplicationState::default(), &sites, &local_peer).expect_err("duplicate endpoint should fail");

    assert!(err.to_string().contains("duplicate site endpoint"));
}

#[test]
fn test_validate_add_sites_requires_remote_credentials() {
    let local_peer = peer("local", "https://local.example.com");
    let sites = vec![PeerSite {
        endpoint: "https://remote.example.com".to_string(),
        access_key: "remote-ak".to_string(),
        ..Default::default()
    }];

    let err =
        validate_add_sites(&SiteReplicationState::default(), &sites, &local_peer).expect_err("missing remote secret should fail");

    assert!(err.to_string().contains("secretKey is required"));
}

// Console fix: the web UI omits the local deployment from the add payload. ensure_local_site_present
// injects it so the add preflight (which requires the local deployment) succeeds.
#[test]
fn test_ensure_local_site_present_injects_when_missing() {
    let local_peer = peer("local", "https://local.example.com");
    let mut sites = vec![PeerSite {
        name: "remote".to_string(),
        endpoint: "https://remote.example.com".to_string(),
        access_key: "remote-ak".to_string(),
        secret_key: "remote-sk".to_string(),
        ..Default::default()
    }];

    ensure_local_site_present(&mut sites, &local_peer);

    assert_eq!(sites.len(), 2, "the local site must be injected when missing");
    assert!(
        sites
            .iter()
            .any(|s| same_identity_endpoint(&s.endpoint, &local_peer.endpoint)),
        "an injected site must match the local endpoint"
    );
    // The console payload (remote-only) now validates end-to-end at the add-sites stage.
    validate_add_sites(&SiteReplicationState::default(), &sites, &local_peer)
        .expect("add sites must validate after injecting the local site");
}

#[test]
fn test_ensure_local_site_present_noop_when_already_included() {
    let local_peer = peer("local", "https://local.example.com");
    let mut sites = vec![
        PeerSite {
            name: "local".to_string(),
            endpoint: "https://local.example.com".to_string(),
            ..Default::default()
        },
        PeerSite {
            name: "remote".to_string(),
            endpoint: "https://remote.example.com".to_string(),
            access_key: "remote-ak".to_string(),
            secret_key: "remote-sk".to_string(),
            ..Default::default()
        },
    ];

    ensure_local_site_present(&mut sites, &local_peer);

    assert_eq!(sites.len(), 2, "the local site must not be duplicated when already present");
    assert_eq!(
        sites
            .iter()
            .filter(|s| same_identity_endpoint(&s.endpoint, &local_peer.endpoint))
            .count(),
        1,
        "exactly one local site entry"
    );
}

fn preflight_site(name: &str, endpoint: &str, deployment_id: &str, bucket_count: usize) -> SiteReplicationAddPreflightInfo {
    // Site-prefixed names keep the generated buckets disjoint across
    // sites; tests exercising shared-bucket merges insert their own.
    let buckets = (0..bucket_count)
        .map(|i| (format!("{name}-bucket-{i}"), versioned_bucket()))
        .collect();
    SiteReplicationAddPreflightInfo {
        name: name.to_string(),
        endpoint: endpoint.to_string(),
        deployment_id: deployment_id.to_string(),
        enabled: false,
        buckets,
        peer_deployment_ids: BTreeSet::new(),
        idp_settings: serde_json::json!({"provider": "same"}),
    }
}

fn versioned_bucket() -> AddPreflightBucketCompat {
    AddPreflightBucketCompat {
        versioning_enabled: true,
        object_lock_enabled: false,
    }
}

#[test]
fn test_validate_add_preflight_topology_accepts_matching_sites() {
    let local_peer = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let infos = vec![
        preflight_site("local", "https://local.example.com", "local-dep", 1),
        preflight_site("remote", "https://remote.example.com", "remote-dep", 0),
    ];

    validate_add_preflight_topology(&infos, &local_peer).expect("matching preflight should pass");
}

#[test]
fn test_validate_add_preflight_topology_rejects_duplicate_deployment_id() {
    let local_peer = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let infos = vec![
        preflight_site("local", "https://local.example.com", "local-dep", 0),
        preflight_site("remote", "https://remote.example.com", "local-dep", 0),
    ];

    let err = validate_add_preflight_topology(&infos, &local_peer).expect_err("duplicate deploymentID should fail");

    assert!(err.to_string().contains("duplicate deploymentID"));
}

#[test]
fn test_validate_add_preflight_topology_requires_local_deployment() {
    let local_peer = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let infos = vec![preflight_site("remote", "https://remote.example.com", "remote-dep", 0)];

    let err = validate_add_preflight_topology(&infos, &local_peer).expect_err("missing local deployment should fail");

    assert!(err.to_string().contains("must include the local deployment"));
}

fn openid_provider(client_id: &str) -> OpenIDProviderSettings {
    OpenIDProviderSettings {
        claim_name: "groups".to_string(),
        claim_userinfo_enabled: false,
        role_policy: "readwrite".to_string(),
        client_id: client_id.to_string(),
        hashed_client_secret: "hashed".to_string(),
    }
}

fn oidc_snapshot_provider(id: &str, client_id: &str) -> rustfs_iam::oidc::SourcedOidcProviderConfig {
    rustfs_iam::oidc::SourcedOidcProviderConfig {
        config: rustfs_iam::oidc::OidcProviderConfig {
            id: id.to_string(),
            enabled: true,
            config_url: format!("https://idp.example.com/{id}/.well-known/openid-configuration"),
            issuer: None,
            client_id: client_id.to_string(),
            client_secret: Some("secret".to_string()),
            scopes: vec!["openid".to_string()],
            other_audiences: Vec::new(),
            redirect_uri: None,
            redirect_uri_dynamic: true,
            claim_name: "groups".to_string(),
            claim_prefix: String::new(),
            role_policy: "readwrite".to_string(),
            display_name: id.to_string(),
            groups_claim: "groups".to_string(),
            allowed_groups: Vec::new(),
            allowed_groups_claim: String::new(),
            roles_claim: String::new(),
            email_claim: "email".to_string(),
            username_claim: "username".to_string(),
            hide_from_ui: false,
        },
        source: rustfs_iam::oidc::OidcProviderConfigSource::Persisted,
    }
}

fn ldap_settings_kvs() -> rustfs_config::server_config::KVS {
    rustfs_config::server_config::KVS(vec![
        rustfs_config::server_config::KV {
            key: "enable".to_string(),
            value: "on".to_string(),
            hidden_if_empty: false,
        },
        rustfs_config::server_config::KV {
            key: "user_dn_search_base_dn".to_string(),
            value: "ou=people,dc=example,dc=com".to_string(),
            hidden_if_empty: false,
        },
        rustfs_config::server_config::KV {
            key: "user_dn_search_filter".to_string(),
            value: "(uid=%s)".to_string(),
            hidden_if_empty: false,
        },
        rustfs_config::server_config::KV {
            key: "group_search_base_dn".to_string(),
            value: "ou=groups,dc=example,dc=com".to_string(),
            hidden_if_empty: false,
        },
        rustfs_config::server_config::KV {
            key: "group_search_filter".to_string(),
            value: "(&(objectclass=groupOfNames)(member=%s))".to_string(),
            hidden_if_empty: false,
        },
    ])
}

// rustfs#7003: the site region is per-site and must not reach the peer
// IDP comparison while OpenID is unconfigured, or two sites in different
// regions can never be paired even with an identical (empty) IDP config.
#[test]
fn test_open_id_settings_omits_region_without_providers() {
    let settings = open_id_settings(Vec::new(), "eu-site-1".to_string());

    assert!(!settings.enabled);
    assert_eq!(settings.region, "");
    assert!(settings.roles.is_empty());
    assert_eq!(
        serde_json::to_value(&settings).expect("serialize OpenID settings"),
        serde_json::to_value(OpenIDSettings::default()).expect("serialize default OpenID settings"),
        "a site without OpenID providers must report the same settings in every region"
    );
}

#[test]
fn test_open_id_settings_keeps_region_with_providers() {
    let settings = open_id_settings(vec![("default".to_string(), openid_provider("client-a"))], "eu-site-1".to_string());

    assert!(settings.enabled);
    assert_eq!(settings.region, "eu-site-1");
    assert_eq!(settings.claim_provider.client_id, "client-a");
}

#[test]
fn test_open_id_settings_uses_first_named_provider_without_default() {
    let settings = open_id_settings(
        vec![
            ("alpha".to_string(), openid_provider("client-a")),
            ("corp".to_string(), openid_provider("client-b")),
        ],
        "eu-site-1".to_string(),
    );

    assert_eq!(settings.claim_provider.client_id, "client-a");
    assert_eq!(settings.roles.get("corp").map(|provider| provider.client_id.as_str()), Some("client-b"));
}

#[test]
fn idp_settings_preserve_site_replication_wire_shape() {
    let (ldap, ldap_configs) = ldap_settings_from_kvs(&ldap_settings_kvs());
    let settings = IDPSettings {
        ldap,
        ldap_configs,
        open_id: open_id_settings(
            vec![
                ("default".to_string(), openid_provider("client-a")),
                ("corp".to_string(), openid_provider("client-b")),
            ],
            "eu-site-1".to_string(),
        ),
    };

    assert_eq!(
        serde_json::to_value(settings).expect("serialize IDP settings"),
        serde_json::json!({
            "LDAP": {
                "IsLDAPEnabled": true,
                "LDAPUserDNSearchBase": "ou=people,dc=example,dc=com",
                "LDAPUserDNSearchFilter": "(uid=%s)",
                "LDAPGroupSearchBase": "ou=groups,dc=example,dc=com",
                "LDAPGroupSearchFilter": "(&(objectclass=groupOfNames)(member=%s))",
            },
            "LDAPConfigs": {
                "Enabled": true,
                "Configs": {
                    "default": {
                        "UserDNSearchBase": "ou=people,dc=example,dc=com",
                        "UserDNSearchFilter": "(uid=%s)",
                        "GroupSearchBase": "ou=groups,dc=example,dc=com",
                        "GroupSearchFilter": "(&(objectclass=groupOfNames)(member=%s))",
                    }
                }
            },
            "OpenID": {
                "Enabled": true,
                "Region": "eu-site-1",
                "Roles": {
                    "corp": {
                        "ClaimName": "groups",
                        "ClaimUserinfoEnabled": false,
                        "RolePolicy": "readwrite",
                        "ClientID": "client-b",
                        "HashedClientSecret": "hashed",
                    }
                },
                "ClaimProvider": {
                    "ClaimName": "groups",
                    "ClaimUserinfoEnabled": false,
                    "RolePolicy": "readwrite",
                    "ClientID": "client-a",
                    "HashedClientSecret": "hashed",
                }
            }
        })
    );
}

#[test]
fn oidc_config_snapshot_preserves_site_replication_settings() {
    let snapshot =
        rustfs_iam::oidc::OidcSiteReplicationSnapshot::from_config_snapshot(&rustfs_iam::oidc::OidcConfigSnapshot::new(vec![
            oidc_snapshot_provider("corp", "client-b"),
            oidc_snapshot_provider("default", "client-a"),
        ]));

    assert_eq!(
        snapshot
            .providers()
            .iter()
            .map(|provider| provider.provider_id.as_str())
            .collect::<Vec<_>>(),
        ["default", "corp"]
    );

    assert_eq!(
        serde_json::to_value(open_id_settings_from_snapshot(&snapshot, "eu-site-1".to_string()))
            .expect("serialize OpenID settings"),
        serde_json::json!({
            "Enabled": true,
            "Region": "eu-site-1",
            "Roles": {
                "corp": {
                    "ClaimName": "groups",
                    "ClaimUserinfoEnabled": false,
                    "RolePolicy": "readwrite",
                    "ClientID": "client-b",
                    "HashedClientSecret": "K7gNU3sdo-OL0wNhqoVWhr3g6s1xYv72ol_pe_Unols",
                }
            },
            "ClaimProvider": {
                "ClaimName": "groups",
                "ClaimUserinfoEnabled": false,
                "RolePolicy": "readwrite",
                "ClientID": "client-a",
                "HashedClientSecret": "K7gNU3sdo-OL0wNhqoVWhr3g6s1xYv72ol_pe_Unols",
            }
        })
    );
}

// A whole provider object present on one side only must not spill its
// credential-derived leaves into the rejection message.
#[test]
fn test_validate_add_preflight_topology_omits_nested_values_in_idp_diff() {
    let local_peer = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let mut local = preflight_site("local", "https://local.example.com", "local-dep", 0);
    local.idp_settings = serde_json::json!({
        "OpenID": {"Enabled": true, "ClaimProvider": {"ClientID": "client-a", "HashedClientSecret": "local-hash"}},
    });
    let mut remote = preflight_site("remote", "https://remote.example.com", "remote-dep", 0);
    remote.idp_settings = serde_json::json!({"OpenID": {"Enabled": true}});
    let infos = vec![local, remote];

    let err = validate_add_preflight_topology(&infos, &local_peer).expect_err("IDP mismatch should fail");
    let message = err.to_string();

    assert!(message.contains("OpenID.ClaimProvider"), "{message}");
    assert!(!message.contains("local-hash"), "{message}");
}

// rustfs#7003: a bare "IDP settings mismatch" leaves the operator with no
// way to tell which element diverged.
#[test]
fn test_validate_add_preflight_topology_reports_differing_idp_field() {
    let local_peer = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let mut local = preflight_site("local", "https://local.example.com", "local-dep", 0);
    local.idp_settings = serde_json::json!({
        "LDAP": {"IsLDAPEnabled": false},
        "OpenID": {"Enabled": false, "Region": "eu-site-1"},
    });
    let mut remote = preflight_site("remote", "https://remote.example.com", "remote-dep", 0);
    remote.idp_settings = serde_json::json!({
        "LDAP": {"IsLDAPEnabled": false},
        "OpenID": {"Enabled": false, "Region": "eu-site-2"},
    });
    let infos = vec![local, remote];

    let err = validate_add_preflight_topology(&infos, &local_peer).expect_err("IDP mismatch should fail");
    let message = err.to_string();

    assert!(message.contains("OpenID.Region"), "{message}");
    assert!(message.contains("eu-site-1"), "{message}");
    assert!(message.contains("eu-site-2"), "{message}");
}

// Hashed client secrets are still credential-derived material: name the
// field that diverged, never its value.
#[test]
fn test_validate_add_preflight_topology_redacts_secret_values_in_idp_diff() {
    let local_peer = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let mut local = preflight_site("local", "https://local.example.com", "local-dep", 0);
    local.idp_settings = serde_json::json!({
        "OpenID": {"ClaimProvider": {"HashedClientSecret": "local-hash"}},
    });
    let mut remote = preflight_site("remote", "https://remote.example.com", "remote-dep", 0);
    remote.idp_settings = serde_json::json!({
        "OpenID": {"ClaimProvider": {"HashedClientSecret": "remote-hash"}},
    });
    let infos = vec![local, remote];

    let err = validate_add_preflight_topology(&infos, &local_peer).expect_err("IDP mismatch should fail");
    let message = err.to_string();

    assert!(message.contains("OpenID.ClaimProvider.HashedClientSecret"), "{message}");
    assert!(!message.contains("local-hash"), "{message}");
    assert!(!message.contains("remote-hash"), "{message}");
}

#[test]
fn test_validate_add_preflight_topology_rejects_idp_mismatch() {
    let local_peer = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let mut remote = preflight_site("remote", "https://remote.example.com", "remote-dep", 0);
    remote.idp_settings = serde_json::json!({"provider": "different"});
    let infos = vec![preflight_site("local", "https://local.example.com", "local-dep", 0), remote];

    let err = validate_add_preflight_topology(&infos, &local_peer).expect_err("IDP mismatch should fail");

    assert!(err.to_string().contains("IDP settings mismatch"));
}

// rustfs/backlog#2070: two sites that both hold data (the DR re-pair
// case) must be admitted when their bucket sets are merge-safe, instead
// of the historical unconditional "only one site may hold data" rejection
// that made `replicate remove` a one-way door.
fn preflight_site_reporting_idp(name: &str, deployment_id: &str, idp_body: &str) -> SiteReplicationAddPreflightInfo {
    let settings: IDPSettings = serde_json::from_str(idp_body).expect("peer IDP settings should deserialize");
    let mut site = preflight_site(name, &format!("https://{name}.example.com"), deployment_id, 0);
    site.idp_settings = idp_settings_value(&settings).expect("IDP settings should convert to a comparable value");
    site
}

// A MinIO site reports its IDP settings in madmin-go's shape: every field
// present, and the nil OpenID role map as null. A RustFS site without
// providers must still be allowed to form a group with it.
#[test]
fn test_validate_add_preflight_topology_accepts_minio_peer_without_idp() {
    let local_peer = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let mut local = preflight_site("local", "https://local.example.com", "local-dep", 0);
    local.idp_settings = idp_settings_value(&IDPSettings::default()).expect("local IDP settings should convert");
    let remote = preflight_site_reporting_idp(
        "minio",
        "minio-dep",
        r#"{"LDAP":{"IsLDAPEnabled":false,"LDAPUserDNSearchBase":"","LDAPUserDNSearchFilter":"","LDAPGroupSearchBase":"","LDAPGroupSearchFilter":""},"OpenID":{"Enabled":false,"Region":"","Roles":null,"ClaimProvider":{"ClaimName":"","ClaimUserinfoEnabled":false,"RolePolicy":"","ClientID":"","HashedClientSecret":""}}}"#,
    );
    let infos = vec![local, remote];

    validate_add_preflight_topology(&infos, &local_peer).expect("a MinIO peer without an IDP matches a RustFS site without one");
}

// Tolerating the null role map must not hide a real difference: a MinIO
// peer with LDAP or OpenID configured is still rejected by a site without.
#[test]
fn test_validate_add_preflight_topology_rejects_minio_peer_with_different_idp() {
    let local_peer = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let mut local = preflight_site("local", "https://local.example.com", "local-dep", 0);
    local.idp_settings = idp_settings_value(&IDPSettings::default()).expect("local IDP settings should convert");

    let ldap_peer = preflight_site_reporting_idp(
        "minio-ldap",
        "minio-ldap-dep",
        r#"{"LDAP":{"IsLDAPEnabled":true,"LDAPUserDNSearchBase":"dc=example,dc=com","LDAPUserDNSearchFilter":"(uid=%s)","LDAPGroupSearchBase":"","LDAPGroupSearchFilter":""},"OpenID":{"Enabled":false,"Region":"","Roles":null,"ClaimProvider":{"ClaimName":"","ClaimUserinfoEnabled":false,"RolePolicy":"","ClientID":"","HashedClientSecret":""}}}"#,
    );
    let err = validate_add_preflight_topology(&[local.clone(), ldap_peer], &local_peer).expect_err("LDAP mismatch should fail");
    assert!(err.to_string().contains("IDP settings mismatch"), "{err}");
    assert!(err.to_string().contains("LDAP.IsLDAPEnabled"), "{err}");

    let openid_peer = preflight_site_reporting_idp(
        "minio-openid",
        "minio-openid-dep",
        r#"{"LDAP":{"IsLDAPEnabled":false,"LDAPUserDNSearchBase":"","LDAPUserDNSearchFilter":"","LDAPGroupSearchBase":"","LDAPGroupSearchFilter":""},"OpenID":{"Enabled":true,"Region":"us-east-1","Roles":{"arn:minio:iam:::role/corp":{"ClaimName":"","ClaimUserinfoEnabled":false,"RolePolicy":"readwrite","ClientID":"client-b","HashedClientSecret":"hash-b"}},"ClaimProvider":{"ClaimName":"","ClaimUserinfoEnabled":false,"RolePolicy":"","ClientID":"","HashedClientSecret":""}}}"#,
    );
    let err = validate_add_preflight_topology(&[local, openid_peer], &local_peer).expect_err("OpenID mismatch should fail");
    assert!(err.to_string().contains("IDP settings mismatch"), "{err}");
    assert!(err.to_string().contains("OpenID."), "{err}");
    assert!(!err.to_string().contains("hash-b"), "{err}");
}

#[test]
fn test_validate_add_preflight_topology_accepts_compatible_non_empty_sites() {
    let local_peer = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let mut local = preflight_site("local", "https://local.example.com", "local-dep", 1);
    let mut remote = preflight_site("remote", "https://remote.example.com", "remote-dep", 1);
    // The same bucket on both sites, versioning enabled on both: the
    // exact shape a formerly paired cluster is left in after a remove.
    local.buckets.insert("shared".to_string(), versioned_bucket());
    remote.buckets.insert("shared".to_string(), versioned_bucket());
    let infos = vec![local, remote];

    validate_add_preflight_topology(&infos, &local_peer).expect("compatible non-empty sites should be admitted");
}

#[test]
fn test_validate_add_preflight_topology_accepts_disjoint_non_empty_sites() {
    let local_peer = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let infos = vec![
        preflight_site("local", "https://local.example.com", "local-dep", 2),
        preflight_site("remote", "https://remote.example.com", "remote-dep", 2),
    ];

    validate_add_preflight_topology(&infos, &local_peer).expect("disjoint non-empty sites should be admitted");
}

#[test]
fn test_validate_add_preflight_topology_rejects_shared_bucket_object_lock_mismatch() {
    let local_peer = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let mut local = preflight_site("local", "https://local.example.com", "local-dep", 0);
    let mut remote = preflight_site("remote", "https://remote.example.com", "remote-dep", 0);
    local.buckets.insert(
        "shared".to_string(),
        AddPreflightBucketCompat {
            versioning_enabled: true,
            object_lock_enabled: true,
        },
    );
    remote.buckets.insert("shared".to_string(), versioned_bucket());
    let infos = vec![local, remote];

    let err = validate_add_preflight_topology(&infos, &local_peer).expect_err("object-lock mismatch should fail");

    let message = err.to_string();
    assert!(
        message.contains("bucket `shared` has object lock enabled on site `local`"),
        "got: {message}"
    );
    // The rejection must carry the operator recovery steps, not a bare no.
    assert!(message.contains("re-run `replicate add`"), "got: {message}");
    assert!(message.contains("`replicate resync`"), "got: {message}");
}

#[test]
fn test_validate_add_preflight_topology_rejects_shared_unversioned_bucket() {
    let local_peer = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let mut local = preflight_site("local", "https://local.example.com", "local-dep", 0);
    let mut remote = preflight_site("remote", "https://remote.example.com", "remote-dep", 0);
    local.buckets.insert("shared".to_string(), versioned_bucket());
    remote.buckets.insert(
        "shared".to_string(),
        AddPreflightBucketCompat {
            versioning_enabled: false,
            object_lock_enabled: false,
        },
    );
    let infos = vec![local, remote];

    let err = validate_add_preflight_topology(&infos, &local_peer).expect_err("shared unversioned bucket should fail");

    let message = err.to_string();
    assert!(
        message.contains("bucket `shared`") && message.contains("versioning enabled on site `remote`"),
        "got: {message}"
    );
    assert!(message.contains("re-run `replicate add`"), "got: {message}");
}

// A bucket held by a single site never blocks the add, whatever its
// configs: the backfill creates it on the peers exactly like the
// historical one-non-empty-site path.
#[test]
fn test_validate_add_preflight_topology_ignores_unshared_bucket_configs() {
    let local_peer = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let mut local = preflight_site("local", "https://local.example.com", "local-dep", 1);
    let remote = preflight_site("remote", "https://remote.example.com", "remote-dep", 1);
    local.buckets.insert(
        "local-only".to_string(),
        AddPreflightBucketCompat {
            versioning_enabled: false,
            object_lock_enabled: true,
        },
    );
    let infos = vec![local, remote];

    validate_add_preflight_topology(&infos, &local_peer).expect("unshared buckets should not block the add");
}

#[test]
fn test_validate_add_preflight_topology_rejects_existing_peer_set_mismatch() {
    let local_peer = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let local = preflight_site("local", "https://local.example.com", "local-dep", 0);
    let mut remote = preflight_site("remote", "https://remote.example.com", "remote-dep", 0);
    remote.enabled = true;
    remote.peer_deployment_ids = BTreeSet::from(["remote-dep".to_string(), "old-dep".to_string()]);
    let infos = vec![local, remote];

    let err = validate_add_preflight_topology(&infos, &local_peer).expect_err("peer set mismatch should fail");

    assert!(err.to_string().contains("different site replication peer set"));
}

/// A preflight answer from a site that already replicates with `peer_deployment_ids`.
fn grouped_preflight_site(name: &str, peer_deployment_ids: &[&str]) -> SiteReplicationAddPreflightInfo {
    let mut site = preflight_site(name, &format!("https://{name}.example.com"), &format!("{name}-dep"), 0);
    site.enabled = true;
    site.peer_deployment_ids = peer_deployment_ids.iter().map(|id| id.to_string()).collect();
    site
}

fn local_group_member() -> PeerInfo {
    PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    }
}

#[test]
fn test_validate_add_preflight_topology_admits_growing_the_local_group() {
    let group = ["local-dep", "member-dep"];
    let infos = vec![
        grouped_preflight_site("local", &group),
        grouped_preflight_site("member", &group),
        preflight_site("new", "https://new.example.com", "new-dep", 0),
    ];

    validate_add_preflight_topology(&infos, &local_group_member())
        .expect("a request listing every current member plus a new site grows the group");
}

// A grow that reached some sites before it failed is finished by sending the same request again.
#[test]
fn test_validate_add_preflight_topology_admits_retrying_a_partial_grow() {
    let grown = ["local-dep", "member-dep", "new-dep"];
    let infos = vec![
        grouped_preflight_site("local", &["local-dep", "member-dep"]),
        grouped_preflight_site("member", &grown),
        grouped_preflight_site("new", &grown),
    ];

    validate_add_preflight_topology(&infos, &local_group_member()).expect("the repeated request should be admitted");
}

#[test]
fn test_validate_add_preflight_topology_rejects_grow_omitting_a_current_member() {
    let group = ["local-dep", "member-dep", "left-out-dep"];
    let infos = vec![
        grouped_preflight_site("local", &group),
        grouped_preflight_site("member", &group),
        preflight_site("new", "https://new.example.com", "new-dep", 0),
    ];

    let err = validate_add_preflight_topology(&infos, &local_group_member())
        .expect_err("a request that overlaps the current group only in part should fail");

    assert!(err.to_string().contains("different site replication peer set"));
}

#[test]
fn test_validate_add_preflight_topology_rejects_grow_with_site_of_another_group() {
    let group = ["local-dep", "member-dep"];
    let infos = vec![
        grouped_preflight_site("local", &group),
        grouped_preflight_site("member", &group),
        grouped_preflight_site("new", &["new-dep", "elsewhere-dep"]),
    ];

    let err = validate_add_preflight_topology(&infos, &local_group_member())
        .expect_err("a new site that replicates with another group should fail");

    assert!(err.to_string().contains("site `https://new.example.com` is already"));
}

#[test]
fn test_validate_add_preflight_topology_rejects_grow_when_member_disagrees_on_group() {
    let infos = vec![
        grouped_preflight_site("local", &["local-dep", "member-dep"]),
        grouped_preflight_site("member", &["local-dep", "member-dep", "elsewhere-dep"]),
        preflight_site("new", "https://new.example.com", "new-dep", 0),
    ];

    let err = validate_add_preflight_topology(&infos, &local_group_member())
        .expect_err("a member holding another view of the group should fail");

    assert!(err.to_string().contains("site `https://member.example.com` is already"));
}

// A grow of {local, member} to {local, member, new} sent to `member` updated `local` (which now holds
// the grown group) and then failed, on `new` or on its own commit. Retrying at `local`, a member of the
// group being grown, must be admitted whether `new` already joined or not.
#[test]
fn test_validate_add_preflight_topology_admits_retrying_a_partial_grow_from_an_updated_member() {
    let grown = ["local-dep", "member-dep", "new-dep"];
    for new_site in [
        preflight_site("new", "https://new.example.com", "new-dep", 0),
        grouped_preflight_site("new", &grown),
    ] {
        let infos = vec![
            grouped_preflight_site("local", &grown),
            grouped_preflight_site("member", &["local-dep", "member-dep"]),
            new_site,
        ];

        validate_add_preflight_topology(&infos, &local_group_member())
            .expect("a retry at a member that already holds the grown group should be admitted");
    }
}

// A site new to the group that already took the grown group from the coordinator is not a member of
// the group being grown, so it cannot finish the grow; a current member can.
#[test]
fn test_validate_add_preflight_topology_rejects_retrying_a_partial_grow_from_a_new_site() {
    let grown = ["local-dep", "member-dep", "other-dep"];
    let infos = vec![
        grouped_preflight_site("local", &grown),
        grouped_preflight_site("member", &["member-dep", "other-dep"]),
        grouped_preflight_site("other", &grown),
    ];

    let err = validate_add_preflight_topology(&infos, &local_group_member())
        .expect_err("a site that is not a member of the group being grown should not grow it");

    assert!(err.to_string().contains("site `https://member.example.com` is already"));
    assert!(err.to_string().contains("only a site currently in that group can grow it"));
}

// Two groups that are each contained in the request are still two groups: merging them is refused.
#[test]
fn test_validate_add_preflight_topology_rejects_merging_two_groups() {
    let infos = vec![
        grouped_preflight_site("local", &["local-dep", "member-dep"]),
        grouped_preflight_site("member", &["local-dep", "member-dep"]),
        grouped_preflight_site("new", &["new-dep", "other-dep"]),
        grouped_preflight_site("other", &["new-dep", "other-dep"]),
    ];

    let err = validate_add_preflight_topology(&infos, &local_group_member()).expect_err("merging two groups should fail");

    assert!(err.to_string().contains("site `https://new.example.com` is already"));
}

// The same holds when the local site already took the grown group: an earlier group of other sites
// next to the one being grown is refused.
#[test]
fn test_validate_add_preflight_topology_rejects_partial_grow_next_to_another_group() {
    let grown = ["local-dep", "member-dep", "new-dep", "other-dep"];
    let infos = vec![
        grouped_preflight_site("local", &grown),
        grouped_preflight_site("member", &["local-dep", "member-dep"]),
        grouped_preflight_site("new", &["new-dep", "other-dep"]),
        grouped_preflight_site("other", &["new-dep", "other-dep"]),
    ];

    let err = validate_add_preflight_topology(&infos, &local_group_member()).expect_err("a second earlier group should fail");

    assert!(err.to_string().contains("site `https://new.example.com` is already"));
}

// A site whose reported group leaves itself out is not a member of anything it could grow into.
#[test]
fn test_validate_add_preflight_topology_rejects_site_missing_from_its_own_group() {
    let group = ["local-dep", "member-dep"];
    let infos = vec![
        grouped_preflight_site("local", &group),
        grouped_preflight_site("member", &group),
        grouped_preflight_site("new", &group),
    ];

    let err = validate_add_preflight_topology(&infos, &local_group_member())
        .expect_err("a site reporting a group without itself should fail");

    assert!(err.to_string().contains("site `https://new.example.com` is already"));
}

// A member that left on its own reports no group; the others still list it. The request is not sent
// to a site of the group, so it is refused there.
#[test]
fn test_validate_add_preflight_topology_rejects_grow_from_member_without_group() {
    let infos = vec![
        preflight_site("local", "https://local.example.com", "local-dep", 0),
        grouped_preflight_site("member", &["local-dep", "member-dep"]),
        preflight_site("new", "https://new.example.com", "new-dep", 0),
    ];

    let err =
        validate_add_preflight_topology(&infos, &local_group_member()).expect_err("a site holding no group should not grow one");

    assert!(err.to_string().contains("only a site currently in that group can grow it"));
}

// Only the group this site belongs to can be grown from here: a group the local site is not part
// of stays closed, even when the request lists all of its members.
#[test]
fn test_validate_add_preflight_topology_rejects_joining_a_group_from_outside() {
    let group = ["member-dep", "other-dep"];
    let infos = vec![
        preflight_site("local", "https://local.example.com", "local-dep", 0),
        grouped_preflight_site("member", &group),
        grouped_preflight_site("other", &group),
    ];

    let err = validate_add_preflight_topology(&infos, &local_group_member())
        .expect_err("a group that does not include the local site should fail");

    assert!(err.to_string().contains("different site replication peer set"));
}

// add_preflight_bucket_compat reads the build_sr_info wire form:
// base64-encoded XML for both the versioning and the object-lock config.
#[test]
fn test_add_preflight_bucket_compat_parses_wire_configs() {
    let info = SRBucketInfo {
        versioning: Some(
            BASE64_STANDARD.encode_to_string(b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"),
        ),
        object_lock_config: Some(BASE64_STANDARD.encode_to_string(
            b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>",
        )),
        ..Default::default()
    };

    let compat = add_preflight_bucket_compat("https://a.example.com", "b", &info).expect("wire configs should parse");

    assert!(compat.versioning_enabled);
    assert!(compat.object_lock_enabled);
}

#[test]
fn test_add_preflight_bucket_compat_absent_and_suspended_configs_are_disabled() {
    let absent =
        add_preflight_bucket_compat("https://a.example.com", "b", &SRBucketInfo::default()).expect("absent configs should parse");
    assert!(!absent.versioning_enabled);
    assert!(!absent.object_lock_enabled);

    let suspended = SRBucketInfo {
        versioning: Some(
            BASE64_STANDARD.encode_to_string(b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>"),
        ),
        ..Default::default()
    };
    let compat = add_preflight_bucket_compat("https://a.example.com", "b", &suspended).expect("suspended config should parse");
    assert!(!compat.versioning_enabled, "suspended versioning is not merge-safe");
}

// rustfs/backlog#2070: a committed add must supersede this site's own
// half-finished removal (mirroring the join side, rustfs/rustfs#5963) —
// otherwise the reconcile tick replays the stale removal against the
// freshly re-paired peer and dismantles the new pairing.
#[test]
fn test_adopt_add_commit_state_clears_pending_remove() {
    let mut state = SiteReplicationState {
        pending_remove: Some(PendingRemove {
            id: "remove-1".to_string(),
            ..Default::default()
        }),
        edit_generation: 7,
        ..Default::default()
    };
    let next_state = SiteReplicationState {
        name: "local".to_string(),
        peers: BTreeMap::from([
            ("local-dep".to_string(), peer("local", "https://local.example.com")),
            ("remote-dep".to_string(), peer("remote", "https://remote.example.com")),
        ]),
        updated_at: Some(OffsetDateTime::now_utc()),
        sync_state_initialized: true,
        ..Default::default()
    };

    adopt_add_commit_state(&mut state, next_state);

    assert!(state.pending_remove.is_none(), "the committed add supersedes the removal");
    assert_eq!(state.peers.len(), 2, "the add's topology is adopted");
    assert_eq!(state.edit_generation, 7, "commit-owned fields keep the loaded value");
}

// Fail closed: a config this site cannot read must fail the preflight
// instead of defaulting into an unsafe admission.
#[test]
fn test_add_preflight_bucket_compat_rejects_undecodable_config() {
    let info = SRBucketInfo {
        versioning: Some(BASE64_STANDARD.encode_to_string(b"<VersioningConfiguration")),
        ..Default::default()
    };

    let err = add_preflight_bucket_compat("https://a.example.com", "b", &info).expect_err("broken XML should fail");

    assert!(err.to_string().contains("unreadable versioning config"));
}

/// P1-15 review follow-up: the receiving side of the ordering fence. Two
/// nodes of the sending site can fan out in the opposite order to their
/// commits; the receiver decides ordering from the generation the sender
/// allocated under the distributed state lock.
#[test]
fn peer_edit_fence_rejects_a_delivery_the_newer_edit_already_passed() {
    let mut state = SiteReplicationState::default();
    let path = peer_edit_path_with_fence(Some("origin-site"), 7);
    let queries = query_pairs(&path.parse::<Uri>().expect("the fenced path must be a valid request uri"));
    let (origin, generation) = peer_edit_fence(&queries).expect("the fence must round-trip through the request path");
    assert_eq!((origin.as_str(), generation), ("origin-site", 7));

    assert!(!peer_edit_delivery_is_stale(&state, &origin, generation));
    record_applied_peer_edit_generation(&mut state, &origin, generation);

    // The delivery that lost the race carries the older generation.
    assert!(peer_edit_delivery_is_stale(&state, "origin-site", 6));
    // The generation already applied is NOT stale: one edit fans out one
    // delivery per peer record under a single generation (the ILM-expiry
    // edit), so an equal-generation delivery is the same edit's next body
    // (or an idempotent replay) and must apply.
    assert!(!peer_edit_delivery_is_stale(&state, "origin-site", 7));
    // The next edit from that origin still applies...
    assert!(!peer_edit_delivery_is_stale(&state, "origin-site", 8));
    // ...and another origin site is ordered independently.
    assert!(!peer_edit_delivery_is_stale(&state, "other-site", 1));

    // A sender with no deployment id has nothing to fence against, and a
    // peer that predates the fence sends no query: both keep the previous
    // last-writer-wins behaviour rather than being rejected.
    assert_eq!(peer_edit_path_with_fence(None, 9), SITE_REPLICATION_PEER_EDIT_PATH);
    assert_eq!(peer_edit_path_with_fence(Some(""), 9), SITE_REPLICATION_PEER_EDIT_PATH);
    assert!(peer_edit_fence(&HashMap::new()).is_none());
}

/// P1-15 PR2: an accepted join must PRESERVE the peer-edit high-water
/// marks of peers that stayed. Join fan-outs are routine (every add and
/// every service-account rotation delivers `SRPeerJoin` to existing
/// peers), so a blanket reset here would let any stalled older edit from
/// a peer that never left land after the join and roll its record back —
/// exactly the interleaving the fence exists to reject.
#[test]
fn peer_join_preserves_live_edit_generation_marks() {
    let local = PeerInfo {
        deployment_id: "site-b".to_string(),
        ..peer("site-b", "https://site-b.example.com")
    };
    let remote = PeerInfo {
        deployment_id: "site-a".to_string(),
        ..peer("site-a", "https://site-a.example.com")
    };
    // `remote` is already a peer and has delivered edits up to generation
    // 12; the incoming join (say, a rotation fan-out) keeps both sites.
    let mut state = SiteReplicationState {
        peers: BTreeMap::from([
            (local.deployment_id.clone(), local.clone()),
            (remote.deployment_id.clone(), remote.clone()),
        ]),
        applied_edit_generations: BTreeMap::from([(remote.deployment_id.clone(), 12)]),
        ..Default::default()
    };

    apply_peer_join(
        &mut state,
        &local,
        SRPeerJoinReq {
            svc_acct_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
            svc_acct_secret_key: "svc-secret".to_string(),
            svc_acct_parent: "root".to_string(),
            peers: BTreeMap::from([
                (local.deployment_id.clone(), local.clone()),
                (remote.deployment_id.clone(), remote.clone()),
            ]),
            updated_at: Some(OffsetDateTime::now_utc()),
        },
        true,
    );

    assert_eq!(
        state.applied_edit_generations.get(&remote.deployment_id),
        Some(&12),
        "the join must keep the live mark for a peer that stayed: {:?}",
        state.applied_edit_generations
    );
    assert!(
        peer_edit_delivery_is_stale(&state, &remote.deployment_id, 11),
        "a stalled pre-join delivery must still be fenced out after the join"
    );
    assert_eq!(state.peers.len(), 2, "the join snapshot replaces the local topology");
}

/// One edit fans out one delivery per peer record under a single
/// generation (the ILM-expiry edit sends every peer's record). The
/// receiver's fenced sequence — staleness check, apply, raise the
/// high-water mark — must therefore accept every body of that fan-out,
/// not just the first, while a strictly older delivery stays rejected.
#[test]
fn peer_edit_fence_admits_every_body_of_one_edits_fan_out() {
    let local = PeerInfo {
        deployment_id: "site-a".to_string(),
        ..peer("site-a", "https://site-a.example.com")
    };
    let mut state = SiteReplicationState {
        peers: BTreeMap::from([
            ("site-a".to_string(), local.clone()),
            (
                "site-b".to_string(),
                PeerInfo {
                    deployment_id: "site-b".to_string(),
                    ..peer("site-b", "https://site-b.example.com")
                },
            ),
            (
                "site-c".to_string(),
                PeerInfo {
                    deployment_id: "site-c".to_string(),
                    ..peer("site-c", "https://site-c.example.com")
                },
            ),
        ]),
        ..Default::default()
    };
    let origin = "origin-site";
    let generation = 2;

    let bodies: Vec<PeerInfo> = state
        .peers
        .values()
        .map(|peer| PeerInfo {
            replicate_ilm_expiry: true,
            ..peer.clone()
        })
        .collect();
    for body in bodies {
        assert!(
            !peer_edit_delivery_is_stale(&state, origin, generation),
            "a same-generation fan-out body must not be fenced out"
        );
        state = apply_internal_peer_edit(state, &local, body, None).expect("fan-out body applies");
        record_applied_peer_edit_generation(&mut state, origin, generation);
    }

    assert!(
        state.peers.values().all(|peer| peer.replicate_ilm_expiry),
        "every peer record from the fan-out must be applied: {:?}",
        state.peers
    );
    assert!(peer_edit_delivery_is_stale(&state, origin, generation - 1));
}

/// A fence is self-reported: every site authenticates peer traffic with
/// the same site-replicator credential, so a compromised peer can stamp
/// ANY origin with ANY generation. An origin the receiver does not
/// replicate with — or the receiver itself — is inadmissible and plants
/// no mark; the handler acknowledges such a request without applying its
/// body. A mark a compromised peer plants for a CURRENT origin cannot
/// silence that origin, because the staleness window refuses to fence on
/// a mark implausibly far above the genuine deliveries.
#[test]
fn forged_peer_edit_fences_cannot_poison_the_high_water_marks() {
    let mut state = SiteReplicationState {
        peers: BTreeMap::from([
            (
                "site-local".to_string(),
                PeerInfo {
                    deployment_id: "site-local".to_string(),
                    ..peer("local", "https://local.example:9000")
                },
            ),
            (
                "site-victim".to_string(),
                PeerInfo {
                    deployment_id: "site-victim".to_string(),
                    ..peer("victim", "https://victim.example:9000")
                },
            ),
        ]),
        ..Default::default()
    };
    // An origin outside the current membership is refused outright...
    let unknown = ("site-unknown".to_string(), 4u64);
    assert!(!peer_edit_fence_is_admissible(&state, "site-local", &unknown));

    // No site delivers edits to itself: a fence claiming the receiver as
    // its origin is forged by construction, current peer or not.
    let own = ("site-local".to_string(), 4u64);
    assert!(!peer_edit_fence_is_admissible(&state, "site-local", &own));

    // A current remote peer's fence is admitted and works end to end.
    let genuine = ("site-victim".to_string(), 1u64);
    assert!(peer_edit_fence_is_admissible(&state, "site-local", &genuine));
    assert!(!peer_edit_delivery_is_stale(&state, &genuine.0, genuine.1));
    record_applied_peer_edit_generation(&mut state, &genuine.0, genuine.1);
    assert_eq!(state.applied_edit_generations.get("site-victim"), Some(&1));

    // A forged u64::MAX-scale mark CAN be recorded — the shared service
    // account means the receiver cannot tell the stamp was forged — but
    // it is inert: the victim's genuine hybrid-clock deliveries sit far
    // more than the staleness window below it, so they keep applying
    // instead of being silently acked-and-dropped.
    record_applied_peer_edit_generation(&mut state, "site-victim", u64::MAX);
    assert!(!peer_edit_delivery_is_stale(&state, "site-victim", edit_generation_wall_clock()));
}

/// The staleness window bounds the fence by DISTANCE from the mark, not
/// by an absolute clock ceiling, so ordering must hold wherever the
/// origin's hybrid clock actually operates. The regression that matters:
/// a temporary wall-clock excursion far in the future is persisted by
/// `next_peer_edit_generation` (`max(now, prev + 1)` never comes back
/// down), and two later edits g+1 then g can arrive in reverse order —
/// g must still be fenced, even though both generations dwarf the
/// receiver's clock. Conversely a mark further above a delivery than any
/// genuine race can explain must not fence it.
#[test]
fn peer_edit_fence_orders_a_persisted_future_clock_and_defuses_distant_marks() {
    let mut state = SiteReplicationState {
        peers: BTreeMap::from([(
            "site-origin".to_string(),
            PeerInfo {
                deployment_id: "site-origin".to_string(),
                ..peer("origin", "https://origin.example:9000")
            },
        )]),
        ..Default::default()
    };

    // The origin's clock once jumped ten years ahead; the hybrid clock
    // keeps allocating from there long after the clock was corrected.
    let excursion = edit_generation_wall_clock() + 10 * 365 * 24 * 60 * 60 * 1_000_000_000;
    let fence = ("site-origin".to_string(), excursion + 1);
    assert!(peer_edit_fence_is_admissible(&state, "site-local", &fence));
    record_applied_peer_edit_generation(&mut state, &fence.0, fence.1);

    // The reverse delivery of the race: g arrives after g+1 landed.
    // Without the fence it would commit last and roll g+1 back.
    assert!(peer_edit_delivery_is_stale(&state, "site-origin", excursion));
    // Equal generation (same edit's fan-out or a replay) still applies,
    // as does the next edit.
    assert!(!peer_edit_delivery_is_stale(&state, "site-origin", excursion + 1));
    assert!(!peer_edit_delivery_is_stale(&state, "site-origin", excursion + 2));

    // The window's exact boundary: a delivery trailing the mark by the
    // full window is still fenced; one nanosecond further is not — that
    // distance is no longer explicable by a genuine race, only by a
    // forged mark or an excursion the origin has left behind.
    let mark = fence.1;
    // A straggler trailing by a concrete hour must still be fenced —
    // pins the window's real magnitude, not just its symbolic boundary.
    assert!(peer_edit_delivery_is_stale(&state, "site-origin", mark - 60 * 60 * 1_000_000_000));
    assert!(peer_edit_delivery_is_stale(
        &state,
        "site-origin",
        mark - PEER_EDIT_FENCE_STALENESS_WINDOW_NANOS
    ));
    assert!(!peer_edit_delivery_is_stale(
        &state,
        "site-origin",
        mark - PEER_EDIT_FENCE_STALENESS_WINDOW_NANOS - 1
    ));

    // A pre-hybrid plain-counter origin trails such a mark by eons: it
    // is not fenced (the rc.2-era downgrade case), it just runs
    // unfenced until its counter regime catches up.
    assert!(!peer_edit_delivery_is_stale(&state, "site-origin", 3));
}

/// P1-15 review follow-up: a site that leaves the mesh drops below two
/// peers, which clears its state object and restarts its generation
/// counter at zero. A mark left over from its previous membership would
/// make every edit it sends after rejoining look stale — i.e. the fence
/// would silently swallow that site's edits forever.
#[test]
fn peer_edit_marks_do_not_outlive_the_peer_that_earned_them() {
    let mut state = SiteReplicationState::default();
    state.peers.insert(
        "origin-site".to_string(),
        PeerInfo {
            deployment_id: "origin-site".to_string(),
            ..peer("origin", "https://origin.example:9000")
        },
    );
    record_applied_peer_edit_generation(&mut state, "origin-site", 12);
    let retained = serde_json::to_vec(&state).expect("serialize state with a live peer");
    assert_eq!(
        parse_site_replication_state(&retained)
            .expect("reload")
            .applied_edit_generations
            .get("origin-site"),
        Some(&12),
        "the mark for a current peer must survive a reload"
    );

    state.peers.remove("origin-site");
    let departed = serde_json::to_vec(&state).expect("serialize state after the peer left");
    let reloaded = parse_site_replication_state(&departed).expect("reload");
    assert!(
        reloaded.applied_edit_generations.is_empty(),
        "a departed peer's mark must not fence its edits after it rejoins: {:?}",
        reloaded.applied_edit_generations
    );
    assert!(!peer_edit_delivery_is_stale(&reloaded, "origin-site", 1));
}

/// The unilateral-removal rejoin gap the hybrid clock closes. The origin
/// was removed while unreachable, but THIS site never dropped it from
/// its peer map, so the load-time mark pruning never fired and the mark
/// from the previous membership survives. The origin's recreated state
/// object restarts its counter, and with a plain `previous + 1` counter
/// every delivery it sent — generations 1, 2, … below the stale mark —
/// would be silently acked-and-dropped until the counter caught up. The
/// wall-clock floor in `next_peer_edit_generation` lifts the restarted
/// counter over every value the deleted lifetime handed out. Reverting
/// the allocation to the plain counter (dropping the wall-clock max)
/// turns the not-stale assertion red.
#[test]
fn hybrid_generation_unfences_a_rejoined_origin_whose_counter_restarted() {
    // First lifetime of the origin's state object: two allocations, both
    // capped by the wall clock at their own allocation.
    let mut first_life = SiteReplicationState::default();
    let straggler = next_peer_edit_generation(&mut first_life);
    let last_applied = next_peer_edit_generation(&mut first_life);
    assert!(last_applied > straggler, "allocations must be strictly increasing");

    // The receiver applied up to `last_applied` and keeps the origin in
    // its peer map across the unilateral removal — reloading must keep
    // the mark, which is exactly why pruning cannot cover this case.
    let mut receiver = SiteReplicationState::default();
    receiver.peers.insert(
        "origin-site".to_string(),
        PeerInfo {
            deployment_id: "origin-site".to_string(),
            ..peer("origin", "https://origin.example:9000")
        },
    );
    record_applied_peer_edit_generation(&mut receiver, "origin-site", last_applied);
    let mut receiver = parse_site_replication_state(&serde_json::to_vec(&receiver).expect("serialize")).expect("reload");
    assert_eq!(receiver.applied_edit_generations.get("origin-site"), Some(&last_applied));

    // The origin rejoins with a RECREATED state object: counter back at
    // zero. The wall-clock floor must lift its first allocation over the
    // previous lifetime's mark…
    let mut second_life = SiteReplicationState::default();
    let restarted = next_peer_edit_generation(&mut second_life);
    assert!(
        !peer_edit_delivery_is_stale(&receiver, "origin-site", restarted),
        "the recreated lifetime's first allocation ({restarted}) must not be fenced by the previous lifetime's mark ({last_applied})"
    );
    record_applied_peer_edit_generation(&mut receiver, "origin-site", restarted);

    // …while a pre-removal delivery still in flight stays below the new
    // floor and remains correctly fenced — the rollback the fence exists
    // to reject.
    assert!(
        peer_edit_delivery_is_stale(&receiver, "origin-site", straggler),
        "a pre-removal in-flight delivery ({straggler}) must stay fenced after the rejoin"
    );
}

/// Marks recorded before the hybrid clock existed are small plain-counter
/// values, far below any wall-clock allocation: a restarted origin passes
/// them as soon as the SENDER runs the hybrid clock — nothing changes on
/// the wire or in the receiver, so pre-hybrid receivers get the fix too.
/// The other direction is unchanged: among plain-counter values the
/// generation order still fences the delivery that lost the race.
#[test]
fn hybrid_generation_passes_marks_recorded_by_plain_counter_receivers() {
    let mut receiver = SiteReplicationState::default();
    record_applied_peer_edit_generation(&mut receiver, "origin-site", 57);
    assert!(peer_edit_delivery_is_stale(&receiver, "origin-site", 56));
    assert!(!peer_edit_delivery_is_stale(&receiver, "origin-site", 57));

    let mut rejoined = SiteReplicationState::default();
    let restarted = next_peer_edit_generation(&mut rejoined);
    assert!(
        !peer_edit_delivery_is_stale(&receiver, "origin-site", restarted),
        "a wall-clock allocation ({restarted}) must clear a plain-counter mark (57)"
    );
}

#[test]
fn test_remove_sites_prunes_retry_queue_for_removed_peer() {
    let state = SiteReplicationState {
        name: "local".to_string(),
        peers: BTreeMap::from([(
            "remote-dep".to_string(),
            PeerInfo {
                deployment_id: "remote-dep".to_string(),
                name: "remote".to_string(),
                endpoint: "https://remote.example.com".to_string(),
                ..Default::default()
            },
        )]),
        retry_queue: vec![SiteReplicationRetryEvent {
            peer_deployment_id: "remote-dep".to_string(),
            peer_endpoint: "https://remote.example.com".to_string(),
            path: "/rustfs/admin/v3/site-replication/peer/iam-item".to_string(),
            ..Default::default()
        }],
        iam_deletion_replays: vec![SiteReplicationIamDeletionReplay {
            id: "record-1".to_string(),
            peer_deployment_id: "remote-dep".to_string(),
            peer_endpoint: "https://remote.example.com".to_string(),
            entity: "iam-user:alice".to_string(),
            ..Default::default()
        }],
        ..Default::default()
    };

    let state = remove_sites(
        state,
        SRRemoveReq {
            site_names: vec!["remote".to_string()],
            ..Default::default()
        },
    );

    assert!(state.retry_queue.is_empty());
    assert!(
        state.iam_deletion_replays.is_empty(),
        "a departed peer's recorded deletions can never be replayed"
    );
}

#[test]
fn remove_sites_preserves_pending_work_for_another_deployment_at_the_same_address() {
    let endpoint = "https://remote.example.com";
    let mut state = SiteReplicationState::default();
    state.peers.insert(
        "current".to_owned(),
        PeerInfo {
            deployment_id: "current".to_owned(),
            ..peer("remote", endpoint)
        },
    );
    for id in ["previous", "current"] {
        state.retry_queue.push(SiteReplicationRetryEvent {
            peer_deployment_id: id.to_owned(),
            peer_endpoint: endpoint.to_owned(),
            ..Default::default()
        });
        state.iam_deletion_replays.push(SiteReplicationIamDeletionReplay {
            peer_deployment_id: id.to_owned(),
            peer_endpoint: endpoint.to_owned(),
            ..Default::default()
        });
    }
    let state = remove_sites(
        state,
        SRRemoveReq {
            site_names: vec!["remote".to_owned()],
            ..Default::default()
        },
    );
    assert!(state.peers.is_empty());
    assert_eq!(state.retry_queue.len(), 1);
    assert_eq!(state.retry_queue[0].peer_deployment_id, "previous");
    assert_eq!(state.iam_deletion_replays.len(), 1);
    assert_eq!(state.iam_deletion_replays[0].peer_deployment_id, "previous");
}

#[test]
fn test_removed_deployment_ids_for_remove_req_uses_pre_remove_state() {
    let state = SiteReplicationState {
        name: "site-c".to_string(),
        peers: BTreeMap::from([
            (
                "site-a-dep".to_string(),
                PeerInfo {
                    deployment_id: "site-a-dep".to_string(),
                    name: "site-a".to_string(),
                    ..peer("site-a", "https://site-a.example.com")
                },
            ),
            (
                "site-b-dep".to_string(),
                PeerInfo {
                    deployment_id: "site-b-dep".to_string(),
                    name: "site-b".to_string(),
                    ..peer("site-b", "https://site-b.example.com")
                },
            ),
            (
                "site-c-dep".to_string(),
                PeerInfo {
                    deployment_id: "site-c-dep".to_string(),
                    name: "site-c".to_string(),
                    ..peer("site-c", "https://site-c.example.com")
                },
            ),
        ]),
        ..Default::default()
    };

    let removed = removed_deployment_ids_for_remove_req(
        &state,
        &SRRemoveReq {
            site_names: vec!["site-b".to_string()],
            ..Default::default()
        },
    );
    assert_eq!(removed, HashSet::from(["site-b-dep".to_string()]));

    let removed_local = removed_deployment_ids_for_remove_req(
        &state,
        &SRRemoveReq {
            site_names: vec!["site-c".to_string()],
            ..Default::default()
        },
    );
    assert_eq!(
        removed_local,
        HashSet::from(["site-a-dep".to_string(), "site-b-dep".to_string(), "site-c-dep".to_string()])
    );
}

fn endpoint_refresh_remove_fixture() -> (SiteReplicationState, PendingEndpointRefresh, PeerInfo) {
    let local = PeerInfo {
        deployment_id: "site-a-dep".to_string(),
        name: "site-a".to_string(),
        ..peer("site-a", "https://site-a.example.com")
    };
    let edited = PeerInfo {
        deployment_id: "site-b-dep".to_string(),
        name: "site-b".to_string(),
        ..peer("site-b", "https://new-site-b.example.com")
    };
    let unavailable = PeerInfo {
        deployment_id: "site-c-dep".to_string(),
        name: "site-c".to_string(),
        ..peer("site-c", "https://site-c.example.com")
    };
    let peers = BTreeMap::from([
        (local.deployment_id.clone(), local.clone()),
        (edited.deployment_id.clone(), edited.clone()),
        (unavailable.deployment_id.clone(), unavailable),
    ]);
    let pending = PendingEndpointRefresh {
        id: "refresh-1".to_string(),
        peer: edited,
        remote_peers: peers.clone(),
        acked_deployment_ids: BTreeSet::from(["site-b-dep".to_string()]),
        ..Default::default()
    };
    let state = SiteReplicationState {
        name: local.name.clone(),
        peers,
        pending_endpoint_refresh: Some(pending.clone()),
        ..Default::default()
    };
    (state, pending, local)
}

#[test]
fn pending_endpoint_refresh_allows_removing_every_unacked_peer() {
    let (state, pending, local) = endpoint_refresh_remove_fixture();
    let remove_unacked = SRRemoveReq {
        site_names: vec!["site-c".to_string()],
        ..Default::default()
    };
    let remove_acked_only = SRRemoveReq {
        site_names: vec!["site-b".to_string()],
        ..Default::default()
    };

    assert!(pending_endpoint_refresh_allows_remove(&state, &pending, &local, &remove_unacked));
    assert!(!pending_endpoint_refresh_allows_remove(&state, &pending, &local, &remove_acked_only));
    assert!(pending_endpoint_refresh_allows_remove(
        &state,
        &pending,
        &local,
        &SRRemoveReq {
            remove_all: true,
            ..Default::default()
        }
    ));
}

/// The peer-side edit handler journals a refresh with no `remote_peers`
/// and commits it inside the same request. That journal reads as complete
/// on sight, so the reconcile tick must not adopt it: committing it here
/// would use `edit_state` (no local-name sync) and would clear the journal
/// under the request that owns it, whose own commit then reports the
/// refresh as changed and denies the coordinator its acknowledgement.
/// Needs a live store to exercise, so pin the shape instead: the undo
/// must cover every bucket the pass already rewrote, not only the one
/// holding the lock when the removal was noticed.
#[test]
fn an_interrupted_endpoint_refresh_undoes_every_bucket_it_rewrote() {
    let body = include_str!("site_replication.rs")
        .split("fn refresh_bucket_targets_after_endpoint_edit")
        .nth(1)
        .and_then(|rest| rest.split("fn site_bucket_resync_manifest_entry").next())
        .expect("refresh body");

    assert!(body.contains("rewritten.push(bucket.name.clone());"));
    assert!(
        body.contains("for name in "),
        "the removal undo must walk every bucket rewritten in this pass"
    );
}

#[test]
fn a_pending_endpoint_refresh_pins_its_ilm_expiry_override() {
    let (_, pending, _) = endpoint_refresh_remove_fixture();
    let with_override = PendingEndpointRefresh {
        ilm_expiry_override: Some(true),
        ..pending.clone()
    };

    assert!(
        !endpoint_refresh_ilm_override_conflicts(&with_override, None),
        "re-running the edit without the flag redrives the pinned refresh"
    );
    assert!(!endpoint_refresh_ilm_override_conflicts(&with_override, Some(true)));
    assert!(
        endpoint_refresh_ilm_override_conflicts(&with_override, Some(false)),
        "a different requested value must be rejected, not silently ignored"
    );
    assert!(
        endpoint_refresh_ilm_override_conflicts(&pending, Some(false)),
        "the journal pins an unset override too"
    );
}

#[test]
fn a_peer_side_endpoint_refresh_journal_is_not_resumed_locally() {
    let (state, coordinator_pending, local) = endpoint_refresh_remove_fixture();
    let peer_side = PendingEndpointRefresh {
        remote_peers: BTreeMap::new(),
        acked_deployment_ids: BTreeSet::new(),
        ..coordinator_pending.clone()
    };

    assert!(pending_endpoint_refresh_is_locally_driven(&coordinator_pending));
    assert!(!pending_endpoint_refresh_is_locally_driven(&peer_side));
    assert!(
        pending_endpoint_refresh_is_complete(&state, &peer_side, &local),
        "a peer-side journal has no required peers, so only the driver guard keeps the tick off it"
    );
    assert!(
        include_str!("site_replication.rs")
            .split("fn resume_pending_endpoint_refresh")
            .nth(1)
            .and_then(|rest| rest.split("fn pending_remove_ready_to_finalize").next())
            .expect("resume body")
            .contains("pending_endpoint_refresh_is_locally_driven"),
        "the resume path must refuse a journal it does not own"
    );
}

#[test]
fn pending_endpoint_refresh_completion_ignores_a_peer_removed_from_the_topology() {
    let (mut state, pending, local) = endpoint_refresh_remove_fixture();
    assert!(!pending_endpoint_refresh_is_complete(&state, &pending, &local));

    state.peers.remove("site-c-dep");
    assert!(pending_endpoint_refresh_is_complete(&state, &pending, &local));
}

#[test]
fn removing_the_edited_peer_discards_its_pending_endpoint_refresh() {
    let (state, pending, _) = endpoint_refresh_remove_fixture();
    assert_eq!(
        endpoint_refresh_postwrite_state(&state, &pending.id, &pending.peer.deployment_id),
        EndpointRefreshPostwriteState::Current
    );
    let mut state = remove_sites(
        state,
        SRRemoveReq {
            site_names: vec!["site-b".to_string(), "site-c".to_string()],
            ..Default::default()
        },
    );

    discard_endpoint_refresh_if_target_was_removed(&mut state);

    assert!(pending_endpoint_refresh(&state).is_none());
    assert!(
        state
            .retry_queue
            .iter()
            .all(|event| event.path != SITE_REPLICATION_ENDPOINT_REFRESH_RETRY_PATH)
    );
    assert_eq!(
        endpoint_refresh_postwrite_state(&state, &pending.id, &pending.peer.deployment_id),
        EndpointRefreshPostwriteState::TargetRemoved,
        "a refresh write racing this removal must clean the stale target it may have restored"
    );

    let mut completed = endpoint_refresh_remove_fixture().0;
    completed.pending_endpoint_refresh = None;
    assert_eq!(
        endpoint_refresh_postwrite_state(&completed, &pending.id, &pending.peer.deployment_id),
        EndpointRefreshPostwriteState::Superseded
    );
}

#[test]
fn test_normalize_join_peers_rewrites_local_endpoint_to_real_deployment_id() {
    let local_peer = PeerInfo {
        deployment_id: "real-local".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let peers = BTreeMap::from([
        (
            "hash-local".to_string(),
            PeerInfo {
                deployment_id: "hash-local".to_string(),
                ..peer("local", "https://local.example.com/")
            },
        ),
        (
            "hash-remote".to_string(),
            PeerInfo {
                deployment_id: "hash-remote".to_string(),
                ..peer("remote", "https://remote.example.com")
            },
        ),
    ]);

    let normalized = normalize_join_peers_for_local(&local_peer, peers);

    assert!(normalized.contains_key("real-local"));
    assert!(!normalized.contains_key("hash-local"));
    assert!(normalized.contains_key("hash-remote"));
}

#[test]
fn test_peer_identity_join_snapshot_uses_verified_ids() {
    let actual = ["site-a", "site-b", "site-c"].map(|name| PeerInfo {
        deployment_id: format!("{name}-deployment"),
        ..peer(name, &format!("https://{name}.example.com:9000"))
    });
    let preflight = actual
        .iter()
        .map(|peer| preflight_site("reported-name", &peer.endpoint, &peer.deployment_id, 0))
        .collect::<Vec<_>>();
    let sites = actual
        .iter()
        .map(|peer| PeerSite {
            name: peer.name.clone(),
            endpoint: peer.endpoint.clone(),
            skip_tls_verify: true,
            ca_cert_pem: "requested-ca".to_string(),
            ..Default::default()
        })
        .collect();
    let state = merge_add_sites(
        SiteReplicationState::default(),
        actual[0].clone(),
        sites,
        &preflight,
        "svc-ak".to_string(),
        "root".to_string(),
        false,
    );
    assert_eq!(state.peers.len(), actual.len());
    for expected in &actual {
        let stored = state
            .peers
            .get(&expected.deployment_id)
            .expect("verified ID in initial join map");
        assert_eq!(stored.name, expected.name);
        assert_eq!(stored.endpoint, expected.endpoint);
        assert!(stored.skip_tls_verify);
        assert_eq!(stored.ca_cert_pem, "requested-ca");
    }
    for local in &actual[1..] {
        let mut joined = SiteReplicationState::default();
        apply_peer_join(
            &mut joined,
            local,
            SRPeerJoinReq {
                peers: state.peers.clone(),
                ..Default::default()
            },
            true,
        );
        assert_eq!(joined.peers.keys().collect::<Vec<_>>(), state.peers.keys().collect::<Vec<_>>());
    }
}

#[test]
fn test_peer_identity_legacy_edit_does_not_restore_placeholder() {
    let actual = PeerInfo {
        deployment_id: "actual-remote".to_string(),
        ..peer("remote", "http://remote.example.com:9000")
    };
    for name in ["remote", ""] {
        let state = SiteReplicationState {
            peers: BTreeMap::from([(actual.deployment_id.clone(), actual.clone())]),
            ..Default::default()
        };
        let mut incoming = PeerInfo {
            deployment_id: deployment_id_for_endpoint("https://REMOTE.example.com:9000/"),
            sync_state: SyncStatus::Enable,
            ..peer(name, "https://REMOTE.example.com:9000/")
        };
        align_peer_edit_deployment_id(&state, &mut incoming);
        let state = update_peer(state, incoming, None);
        assert_eq!(state.peers.len(), 1);
        assert_eq!(state.peers[&actual.deployment_id].sync_state, SyncStatus::Enable);
    }
}

#[test]
fn test_peer_identity_finalization_repairs_legacy_three_site_join() {
    let actual = ["site-a", "site-b", "site-c"].map(|name| PeerInfo {
        deployment_id: format!("{name}-deployment"),
        ..peer(name, &format!("http://{name}.example.com:9000"))
    });
    let sites = actual
        .iter()
        .map(|peer| PeerSite {
            name: peer.name.clone(),
            endpoint: peer.endpoint.clone(),
            ..Default::default()
        })
        .collect();
    let mut coordinator = merge_add_sites(
        SiteReplicationState::default(),
        actual[0].clone(),
        sites,
        &[],
        "svc-ak".to_string(),
        "root".to_string(),
        true,
    );
    let join = SRPeerJoinReq {
        peers: coordinator.peers.clone(),
        ..Default::default()
    };
    for remote in &actual[1..] {
        coordinator = reconcile_peer_with_actual_identity(coordinator, remote.clone());
    }
    mark_unknown_peer_sync_enabled(&mut coordinator.peers);

    for local in &actual[1..] {
        let mut state = SiteReplicationState::default();
        apply_peer_join(&mut state, local, join.clone(), true);
        for mut incoming in coordinator.peers.values().cloned() {
            align_peer_edit_deployment_id(&state, &mut incoming);
            state = apply_internal_peer_edit(state, local, incoming, None).expect("finalize peer identity");
        }
        assert_eq!(state.peers.len(), actual.len(), "finalization must not retain placeholder peers");
        for expected in &actual {
            let stored = existing_peer_for_endpoint(&state, &expected.endpoint).expect("peer remains configured");
            assert_eq!(stored.deployment_id, expected.deployment_id, "observer: {}", local.name);
            assert_eq!(stored.sync_state, SyncStatus::Enable);
        }
    }
}

#[test]
fn test_peer_identity_edit_replaces_placeholder_for_canonical_endpoint() {
    let local = PeerInfo {
        deployment_id: "local-deployment".to_string(),
        ..peer("local", "https://local.example.com:9000")
    };
    let endpoint = "http://remote.example.com:9000";
    let placeholder = PeerInfo {
        deployment_id: deployment_id_for_endpoint(endpoint),
        ..peer("remote", endpoint)
    };
    for deployment_id in ["00000000-0000-4000-8000-000000000001", "ffffffff-ffff-4fff-bfff-ffffffffffff"] {
        for name in ["remote", ""] {
            for already_present in [false, true] {
                let mut incoming = PeerInfo {
                    deployment_id: deployment_id.to_string(),
                    sync_state: SyncStatus::Enable,
                    ..peer(name, "https://REMOTE.example.com:9000/")
                };
                let mut state = SiteReplicationState {
                    peers: BTreeMap::from([
                        (local.deployment_id.clone(), local.clone()),
                        (placeholder.deployment_id.clone(), placeholder.clone()),
                    ]),
                    ..Default::default()
                };
                if already_present {
                    state.peers.insert(incoming.deployment_id.clone(), incoming.clone());
                }
                align_peer_edit_deployment_id(&state, &mut incoming);
                let state = apply_internal_peer_edit(state, &local, incoming, None).expect("repair peer identity");
                assert_eq!(state.peers.len(), 2, "repair must replace, not duplicate, the placeholder");
                assert!(!state.peers.contains_key(&placeholder.deployment_id));
                assert!(state.peers.contains_key(deployment_id));
                let normalized = normalize_peer_map_by_identity(state.peers);
                assert!(normalized.contains_key(deployment_id), "normalization must retain the actual ID");
            }
        }
    }
}

#[test]
fn test_reconcile_peer_with_actual_identity_replaces_endpoint_hash_key() {
    let mut state = SiteReplicationState::default();
    state.peers.insert(
        "local".to_string(),
        PeerInfo {
            deployment_id: "local".to_string(),
            ..peer("local", "https://local.example.com")
        },
    );
    state.peers.insert(
        "hash-remote".to_string(),
        PeerInfo {
            deployment_id: "hash-remote".to_string(),
            ..peer("remote", "https://remote.example.com")
        },
    );

    let reconciled = reconcile_peer_with_actual_identity(
        state,
        PeerInfo {
            deployment_id: "real-remote".to_string(),
            ..peer("remote", "https://remote.example.com/")
        },
    );

    assert!(reconciled.peers.contains_key("local"));
    assert!(reconciled.peers.contains_key("real-remote"));
    assert!(!reconciled.peers.contains_key("hash-remote"));
}

#[test]
fn test_sync_state_name_for_local_peer_updates_top_level_name() {
    let mut state = SiteReplicationState {
        name: "old-local".to_string(),
        ..Default::default()
    };
    let local_peer = PeerInfo {
        deployment_id: "local".to_string(),
        ..peer("old-local", "https://local.example.com")
    };
    let incoming = PeerInfo {
        deployment_id: "local".to_string(),
        ..peer("new-local", "https://local.example.com/")
    };

    state = sync_state_name_for_local_peer(state, &local_peer, &incoming);

    assert_eq!(state.name, "new-local");
}

#[test]
fn test_validate_remove_sites_req_rejects_empty_and_unknown_sites() {
    let mut state = SiteReplicationState {
        name: "local".to_string(),
        ..Default::default()
    };
    state.peers.insert(
        "remote".to_string(),
        PeerInfo {
            deployment_id: "remote".to_string(),
            ..peer("remote", "https://remote.example.com")
        },
    );

    assert!(validate_remove_sites_req(&state, &SRRemoveReq::default()).is_err());
    assert!(
        validate_remove_sites_req(
            &state,
            &SRRemoveReq {
                remove_all: true,
                site_names: vec!["remote".to_string()],
                ..Default::default()
            }
        )
        .is_err()
    );
    assert!(
        validate_remove_sites_req(
            &state,
            &SRRemoveReq {
                site_names: vec!["missing".to_string()],
                ..Default::default()
            }
        )
        .is_err()
    );
    assert!(
        validate_remove_sites_req(
            &state,
            &SRRemoveReq {
                site_names: vec!["remote".to_string()],
                ..Default::default()
            }
        )
        .is_ok()
    );
}

#[test]
fn test_remove_sites_keeps_local_success_with_peer_errors() {
    let mut state = SiteReplicationState::default();
    state.peers.insert(
        "local".to_string(),
        PeerInfo {
            deployment_id: "local".to_string(),
            ..peer("local", "https://local.example.com")
        },
    );
    state.peers.insert(
        "remote".to_string(),
        PeerInfo {
            deployment_id: "remote".to_string(),
            ..peer("remote", "https://remote.example.com")
        },
    );

    let state = remove_sites(
        state,
        SRRemoveReq {
            remove_all: true,
            ..Default::default()
        },
    );
    let status =
        site_replication_remove_status(&["peer request to https://remote.example.com failed with 403 Forbidden".to_string()]);

    assert!(state.peers.is_empty());
    assert_eq!(
        status.status, SITE_REPL_REMOVE_PARTIAL,
        "a removal whose peer could not be notified must not report unqualified success"
    );
    assert!(status.err_detail.contains("failed to notify 1 peer"));
    assert!(status.err_detail.contains("403 Forbidden"));

    // The fully-notified path stays byte-identical for existing clients.
    let clean = site_replication_remove_status(&[]);
    assert_eq!(clean.status, SITE_REPL_REMOVE_SUCCESS);
    assert!(clean.err_detail.is_empty());
}

#[test]
fn test_remove_sites_drops_resync_status_for_removed_peer() {
    let mut state = SiteReplicationState {
        name: "local".to_string(),
        ..Default::default()
    };
    state.peers.insert(
        "local-deployment".to_string(),
        PeerInfo {
            deployment_id: "local-deployment".to_string(),
            ..peer("local", "https://local.example.com")
        },
    );
    state.peers.insert(
        "remote-a-deployment".to_string(),
        PeerInfo {
            deployment_id: "remote-a-deployment".to_string(),
            ..peer("remote-a", "https://remote-a.example.com")
        },
    );
    state.peers.insert(
        "remote-b-deployment".to_string(),
        PeerInfo {
            deployment_id: "remote-b-deployment".to_string(),
            ..peer("remote-b", "https://remote-b.example.com")
        },
    );
    state.resync_status.insert(
        "remote-a-deployment".to_string(),
        SRResyncOpStatus {
            resync_id: "stale-a".to_string(),
            status: "success".to_string(),
            ..Default::default()
        },
    );
    state.resync_status.insert(
        "remote-a-legacy-key".to_string(),
        SRResyncOpStatus {
            resync_id: "stale-a-legacy".to_string(),
            status: "success".to_string(),
            ..Default::default()
        },
    );
    state.resync_status.insert(
        "remote-b-deployment".to_string(),
        SRResyncOpStatus {
            resync_id: "active-b".to_string(),
            status: "success".to_string(),
            ..Default::default()
        },
    );

    let state = remove_sites(
        state,
        SRRemoveReq {
            site_names: vec!["remote-a".to_string()],
            ..Default::default()
        },
    );

    assert!(state.peers.contains_key("local-deployment"));
    assert!(!state.peers.contains_key("remote-a-deployment"));
    assert!(state.peers.contains_key("remote-b-deployment"));
    assert!(!state.resync_status.contains_key("remote-a-deployment"));
    assert!(!state.resync_status.contains_key("remote-a-legacy-key"));
    assert!(state.resync_status.contains_key("remote-b-deployment"));
}

#[test]
fn test_remove_sites_prunes_orphan_resync_status_without_matching_site() {
    let mut state = SiteReplicationState {
        name: "local".to_string(),
        ..Default::default()
    };
    state.peers.insert(
        "remote-a-deployment".to_string(),
        PeerInfo {
            deployment_id: "remote-a-deployment".to_string(),
            ..peer("remote-a", "https://remote-a.example.com")
        },
    );
    state.peers.insert(
        "remote-b-deployment".to_string(),
        PeerInfo {
            deployment_id: "remote-b-deployment".to_string(),
            ..peer("remote-b", "https://remote-b.example.com")
        },
    );
    state.resync_status.insert(
        "remote-a-deployment".to_string(),
        SRResyncOpStatus {
            resync_id: "active-a".to_string(),
            status: "success".to_string(),
            ..Default::default()
        },
    );
    state.resync_status.insert(
        "removed-deployment".to_string(),
        SRResyncOpStatus {
            resync_id: "orphaned".to_string(),
            status: "success".to_string(),
            ..Default::default()
        },
    );

    let state = remove_sites(
        state,
        SRRemoveReq {
            site_names: vec!["missing-site".to_string()],
            ..Default::default()
        },
    );

    assert!(state.peers.contains_key("remote-a-deployment"));
    assert!(state.peers.contains_key("remote-b-deployment"));
    assert!(state.resync_status.contains_key("remote-a-deployment"));
    assert!(!state.resync_status.contains_key("removed-deployment"));
}

#[test]
fn test_remove_sites_clears_state_when_local_site_is_removed() {
    let mut state = SiteReplicationState {
        name: "local".to_string(),
        ..Default::default()
    };
    state.peers.insert(
        "local-deployment".to_string(),
        PeerInfo {
            deployment_id: "local-deployment".to_string(),
            ..peer("local", "https://local.example.com")
        },
    );
    state.peers.insert(
        "remote-a-deployment".to_string(),
        PeerInfo {
            deployment_id: "remote-a-deployment".to_string(),
            ..peer("remote-a", "https://remote-a.example.com")
        },
    );
    state.peers.insert(
        "remote-b-deployment".to_string(),
        PeerInfo {
            deployment_id: "remote-b-deployment".to_string(),
            ..peer("remote-b", "https://remote-b.example.com")
        },
    );
    state.resync_status.insert(
        "remote-a-deployment".to_string(),
        SRResyncOpStatus {
            resync_id: "active-a".to_string(),
            status: "success".to_string(),
            ..Default::default()
        },
    );

    let state = remove_sites(
        state,
        SRRemoveReq {
            site_names: vec!["local".to_string()],
            ..Default::default()
        },
    );

    assert!(state.peers.is_empty());
    assert!(state.resync_status.is_empty());
}

#[test]
fn test_site_replication_remove_status_truncates_peer_error_detail() {
    let long_peer_body = "peer response body ".repeat(40);
    let status = site_replication_remove_status(&[format!(
        "https://remote.example.com: peer request failed with 403 Forbidden: {long_peer_body}"
    )]);

    assert!(status.err_detail.contains("403 Forbidden"));
    assert!(status.err_detail.contains("truncated"));
    assert!(!status.err_detail.contains(&long_peer_body));
}

#[test]
fn test_site_replication_remove_status_caps_final_error_detail() {
    let peer_errors: Vec<String> = (0..8)
        .map(|idx| format!("https://remote-{idx}.example.com: {}", "peer response body ".repeat(40)))
        .collect();
    let status = site_replication_remove_status(&peer_errors);

    assert!(status.err_detail.chars().count() <= SITE_REPLICATION_PEER_ERROR_DETAIL_LIMIT);
    assert!(status.err_detail.contains("truncated"));
}

#[test]
fn test_update_peer_respects_ilm_expiry_override() {
    let peer = peer("remote", "https://remote.example.com");

    let state = update_peer(SiteReplicationState::default(), peer, Some(true));

    assert!(state.peers.values().next().unwrap().replicate_ilm_expiry);
}

#[test]
fn test_edit_state_updates_ilm_expiry_for_all_peers() {
    let mut state = SiteReplicationState::default();
    state.peers.insert(
        "local".to_string(),
        PeerInfo {
            deployment_id: "local".to_string(),
            ..peer("local", "https://local.example.com")
        },
    );
    state.peers.insert(
        "remote".to_string(),
        PeerInfo {
            deployment_id: "remote".to_string(),
            ..peer("remote", "https://remote.example.com")
        },
    );

    let edited = edit_state(state, PeerInfo::default(), Some(true));

    assert!(edited.peers.values().all(|peer| peer.replicate_ilm_expiry));
}

fn endpoint_only_edit_fixture() -> (SiteReplicationState, PeerInfo, PeerInfo) {
    let local = PeerInfo {
        deployment_id: "local".to_string(),
        ..peer("sr3-a", "https://site-a.example.com")
    };
    let edited = PeerInfo {
        deployment_id: "edited".to_string(),
        ..peer("sr3-c", "https://site-c.example.com")
    };
    let state = SiteReplicationState {
        name: "sr3-a".to_string(),
        peers: BTreeMap::from([("local".to_string(), local.clone()), ("edited".to_string(), edited)]),
        ..Default::default()
    };
    // What `mc admin replicate update --deployment-id <ID> --endpoint <URL>`
    // sends: the deployment ID and the new endpoint, no name.
    let incoming = PeerInfo {
        deployment_id: "edited".to_string(),
        ..peer("", "https://moved-c.example.com")
    };
    (state, local, incoming)
}

#[test]
fn test_endpoint_only_edit_keeps_stored_peer_name_on_editing_site() {
    let (state, _, incoming) = endpoint_only_edit_fixture();

    let edited = edit_state(state, incoming, None);

    let peer = &edited.peers["edited"];
    assert_eq!(peer.name, "sr3-c");
    assert_eq!(peer.endpoint, "https://moved-c.example.com");
    assert_eq!(edited.name, "sr3-a");
    assert_eq!(edited.peers.len(), 2);
}

#[test]
fn test_endpoint_only_edit_keeps_stored_peer_name_on_receivers() {
    let (state, local, incoming) = endpoint_only_edit_fixture();

    let updated = apply_internal_peer_edit(state, &local, incoming, None).expect("endpoint-only edit");

    assert_eq!(updated.peers["edited"].name, "sr3-c");
    assert_eq!(updated.peers["edited"].endpoint, "https://moved-c.example.com");
    assert_eq!(updated.name, "sr3-a");
}

#[test]
fn test_endpoint_only_edit_keeps_name_on_the_edited_site_itself() {
    let (mut state, _, incoming) = endpoint_only_edit_fixture();
    state.name = "sr3-c".to_string();
    let edited_local = PeerInfo {
        deployment_id: "edited".to_string(),
        ..peer("sr3-c", "https://moved-c.example.com")
    };

    let updated = apply_internal_peer_edit(state, &edited_local, incoming, None).expect("endpoint-only edit");

    assert_eq!(updated.peers["edited"].name, "sr3-c");
    assert_eq!(updated.name, "sr3-c");
}

#[test]
fn test_public_endpoint_only_edit_carries_stored_name_to_peers() {
    let (state, _, mut incoming) = endpoint_only_edit_fixture();

    fill_omitted_peer_edit_name(&state, &mut incoming);

    assert_eq!(incoming.name, "sr3-c");
    assert_eq!(normalize_peer_info(incoming).name, "sr3-c");
}

#[test]
fn test_peer_edit_name_rules_for_renames_and_unknown_peers() {
    let (state, local, mut incoming) = endpoint_only_edit_fixture();
    incoming.name = "renamed".to_string();
    let renamed = apply_internal_peer_edit(state.clone(), &local, incoming, None).expect("rename");
    assert_eq!(renamed.peers["edited"].name, "renamed");

    // A peer this site does not know yet still gets its name inferred
    // from the endpoint, as add and join have always done.
    let mut unknown = PeerInfo {
        deployment_id: "new".to_string(),
        ..peer("", "http://new-site.example.com:9000")
    };
    fill_omitted_peer_edit_name(&state, &mut unknown);
    assert!(unknown.name.is_empty());
    let added = update_peer(state, unknown, None);
    assert_eq!(added.peers["new"].name, "new-site.example.com");
}

#[test]
fn test_peer_deployment_id_for_endpoint_matches_normalized_endpoint() {
    let mut state = SiteReplicationState::default();
    let mut remote = peer("remote", "https://remote.example.com");
    remote.deployment_id = "remote-dep".to_string();
    state.peers.insert(remote.deployment_id.clone(), remote);

    let deployment_id = peer_deployment_id_for_endpoint(&state, "https://remote.example.com/");

    assert_eq!(deployment_id.as_deref(), Some("remote-dep"));
}

fn site_repl_config(peer: &str) -> PersistedReplicationConfiguration {
    PersistedReplicationConfiguration {
        role: String::new(),
        rules: vec![build_site_replication_rule(
            &format!("arn:rustfs:replication::{peer}:photos"),
            1,
            &format!("site-repl-{peer}"),
        )],
    }
}

fn replication_target(deployment_id: &str, endpoint: &str, secret: &str) -> BucketTarget {
    BucketTarget {
        source_bucket: "photos".to_string(),
        target_bucket: "photos".to_string(),
        endpoint: endpoint.to_string(),
        deployment_id: deployment_id.to_string(),
        arn: format!("arn:rustfs:replication::{deployment_id}:photos"),
        target_type: BucketTargetType::ReplicationService,
        credentials: Some(crate::admin::storage_api::bucket::target::Credentials {
            access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
            secret_key: secret.to_string(),
            session_token: None,
            expiration: None,
        }),
        ..Default::default()
    }
}

fn state_with_peer(deployment_id: &str, endpoint: &str) -> SiteReplicationState {
    let mut state = SiteReplicationState::default();
    state.peers.insert(
        deployment_id.to_string(),
        PeerInfo {
            deployment_id: deployment_id.to_string(),
            ..peer(deployment_id, endpoint)
        },
    );
    state
}

// Bucket targets are writable by anyone holding `admin:SetBucketTarget`. Recovering a
// secret from a target that merely carries the site-replicator access key would let such
// a principal choose the secret for the broadly privileged replication account.
#[test]
fn test_secret_recovery_rejects_target_outside_the_peer_topology() {
    let state = state_with_peer("remote", "http://remote.example.com:9000");

    assert!(
        bucket_target_matches_configured_peer(&replication_target("remote", "remote.example.com:9000", "shared-secret"), &state),
        "a target naming a configured peer at its recorded endpoint is ours"
    );
    assert!(
        !bucket_target_matches_configured_peer(
            &replication_target("attacker", "attacker.example.com:9000", "planted-secret"),
            &state
        ),
        "a target naming an unknown deployment must never seed the replication account"
    );
    assert!(
        !bucket_target_matches_configured_peer(
            &replication_target("remote", "attacker.example.com:9000", "planted-secret"),
            &state
        ),
        "a target reusing a peer id but pointing elsewhere must not seed the account"
    );
}

// A transient store failure must not be read as "the account is gone" and trigger a
// reseed that overwrites a live account.
#[test]
fn test_only_missing_account_errors_allow_reseeding() {
    use rustfs_iam::error::Error as IamError;

    assert!(is_missing_service_account_error(&IamError::NoSuchAccount("x".into())));
    assert!(is_missing_service_account_error(&IamError::NoSuchServiceAccount("x".into())));
    assert!(is_missing_service_account_error(&IamError::ConfigNotFound));
    assert!(
        !is_missing_service_account_error(&IamError::IAMActionNotAllowed),
        "a permission failure is not evidence that the account is absent"
    );
}

fn lc_rule(
    id: &str,
    expiry_days: Option<i32>,
    transition_days: Option<i32>,
) -> rustfs_gateway_types::persistence::PersistedLifecycleRule {
    rustfs_gateway_types::persistence::PersistedLifecycleRule {
        id: Some(id.to_string()),
        status: "Enabled".to_owned(),
        prefix: Some(String::new()),
        expiration: expiry_days.map(|days| rustfs_gateway_types::persistence::PersistedLifecycleExpiration {
            days: Some(days),
            ..Default::default()
        }),
        transitions: transition_days.map(|days| {
            vec![rustfs_gateway_types::persistence::PersistedTransition {
                days: Some(days),
                storage_class: Some("GLACIER".to_owned()),
                date: None,
            }]
        }),
        abort_incomplete_multipart_upload: None,
        del_marker_expiration: None,
        filter: None,
        noncurrent_version_expiration: None,
        noncurrent_version_transitions: None,
    }
}

fn lc_config(
    rules: Vec<rustfs_gateway_types::persistence::PersistedLifecycleRule>,
) -> rustfs_gateway_types::persistence::PersistedLifecycleConfiguration {
    rustfs_gateway_types::persistence::PersistedLifecycleConfiguration {
        rules,
        transition_default_minimum_object_size: None,
        expiry_updated_at: None,
    }
}

fn rule_ids(config: &rustfs_gateway_types::persistence::PersistedLifecycleConfiguration) -> Vec<&str> {
    config.rules.iter().filter_map(|rule| rule.id.as_deref()).collect()
}

#[test]
fn test_merge_incoming_lifecycle_keeps_only_the_local_transition_minimum() {
    use rustfs_gateway_types::persistence::{parse_lifecycle_legacy_dates, serialize_lifecycle_legacy_dates};

    let policy = |minimum| {
        let xml = format!(
            "<LifecycleConfiguration><TransitionDefaultMinimumObjectSize>{minimum}</TransitionDefaultMinimumObjectSize>\
             <Rule><Expiration><Days>3</Days></Expiration><ID>same</ID><Status>Enabled</Status>\
             <Transition><Days>1</Days><StorageClass>WARM</StorageClass></Transition></Rule></LifecycleConfiguration>"
        );
        parse_lifecycle_legacy_dates(xml.as_bytes()).expect("read policy")
    };
    for local in [None, Some("varies_by_storage_class")] {
        let merged = merge_incoming_lifecycle_config(Some(policy("all_storage_classes_128K")), local.map(policy), None)
            .expect("merge expiry")
            .expect("expiry retained");
        let xml = String::from_utf8(serialize_lifecycle_legacy_dates(&merged).expect("stored policy")).expect("UTF-8");
        assert!(!xml.contains("all_storage_classes_128K"));
        assert_eq!(xml.contains("varies_by_storage_class"), local.is_some());
    }
}

/// P1-1 red-light: an incoming expiry-only document must not erase the
/// receiver's local transition/tiering rules (today the receiver
/// overwrites the whole lifecycle config).
#[test]
fn test_merge_incoming_lifecycle_preserves_local_transition_rule() {
    let merged = merge_incoming_lifecycle_config(
        Some(lc_config(vec![lc_rule("e1", Some(7), None)])),
        Some(lc_config(vec![lc_rule("t1", None, Some(30))])),
        None,
    )
    .expect("expiry timestamp must remain encodable")
    .expect("merge should keep rules");

    let mut ids = rule_ids(&merged);
    ids.sort_unstable();
    assert_eq!(ids, vec!["e1", "t1"]);
    let t1 = merged.rules.iter().find(|rule| rule.id.as_deref() == Some("t1")).unwrap();
    assert!(t1.transitions.as_ref().is_some_and(|t| !t.is_empty()), "local transition must survive");
}

/// Same-id incoming rule updates the expiry side but the local transition
/// side is authoritative (MinIO `CloneNonTransition` + restore).
#[test]
fn test_merge_incoming_lifecycle_same_id_keeps_local_transition() {
    let merged = merge_incoming_lifecycle_config(
        Some(lc_config(vec![lc_rule("r1", Some(7), None)])),
        Some(lc_config(vec![lc_rule("r1", Some(1), Some(30))])),
        None,
    )
    .expect("expiry timestamp must remain encodable")
    .expect("merge should keep rules");

    assert_eq!(merged.rules.len(), 1);
    let r1 = &merged.rules[0];
    assert_eq!(r1.expiration.as_ref().and_then(|e| e.days), Some(7), "incoming expiry wins");
    assert!(
        r1.transitions.as_ref().is_some_and(|t| !t.is_empty()),
        "local transition is authoritative"
    );
}

/// Trust boundary: whatever the peer sends, its transition fields never
/// land here — a new incoming rule is stripped to its expiry parts.
#[test]
fn test_merge_incoming_lifecycle_strips_incoming_transitions() {
    let merged = merge_incoming_lifecycle_config(
        Some(lc_config(vec![lc_rule("r1", Some(7), Some(1))])),
        Some(lc_config(vec![lc_rule("t1", None, Some(30))])),
        None,
    )
    .expect("expiry timestamp must remain encodable")
    .expect("merge should keep rules");

    let r1 = merged.rules.iter().find(|rule| rule.id.as_deref() == Some("r1")).unwrap();
    assert!(
        r1.transitions.as_ref().is_none_or(|t| t.is_empty()),
        "incoming transition fields must be discarded"
    );
}

/// A local rule whose expiry part was dropped upstream loses only the
/// expiry fields; a pure-expiry rule disappears entirely.
#[test]
fn test_merge_incoming_lifecycle_dropped_rule_strips_expiry_keeps_transition() {
    let merged = merge_incoming_lifecycle_config(
        Some(lc_config(vec![lc_rule("other", Some(3), None)])),
        Some(lc_config(vec![
            lc_rule("mixed", Some(1), Some(30)),
            lc_rule("pure-expiry", Some(2), None),
        ])),
        None,
    )
    .expect("expiry timestamp must remain encodable")
    .expect("merge should keep rules");

    let mut ids = rule_ids(&merged);
    ids.sort_unstable();
    assert_eq!(ids, vec!["mixed", "other"], "pure-expiry rule not in the incoming set is removed");
    let mixed = merged.rules.iter().find(|rule| rule.id.as_deref() == Some("mixed")).unwrap();
    assert!(mixed.expiration.is_none(), "expiry side cleared");
    assert!(mixed.transitions.as_ref().is_some_and(|t| !t.is_empty()), "transition side kept");
}

/// Peer lifecycle delete merges with the empty set: local transition rules
/// survive with their expiry parts cleared; only when nothing remains does
/// the whole config disappear.
#[test]
fn test_merge_incoming_lifecycle_delete_merges_with_empty() {
    let merged = merge_incoming_lifecycle_config(
        None,
        Some(lc_config(vec![
            lc_rule("mixed", Some(1), Some(30)),
            lc_rule("pure-expiry", Some(2), None),
        ])),
        None,
    )
    .expect("expiry timestamp must remain encodable")
    .expect("transition rules must survive a peer lifecycle delete");
    assert_eq!(rule_ids(&merged), vec!["mixed"]);
    assert!(merged.rules[0].expiration.is_none());

    assert!(
        merge_incoming_lifecycle_config(None, Some(lc_config(vec![lc_rule("pure-expiry", Some(2), None)])), None)
            .expect("expiry timestamp must remain encodable")
            .is_none(),
        "an all-expiry config deletes cleanly"
    );
}

/// Disabled rules must survive the merge like enabled ones — the merge
/// must not reuse ENABLED-filtered helpers.
#[test]
fn test_merge_incoming_lifecycle_keeps_disabled_transition_rule() {
    let mut disabled = lc_rule("t-disabled", None, Some(30));
    disabled.status = "Disabled".to_owned();

    let merged = merge_incoming_lifecycle_config(
        Some(lc_config(vec![lc_rule("e1", Some(7), None)])),
        Some(lc_config(vec![disabled])),
        None,
    )
    .expect("expiry timestamp must remain encodable")
    .expect("merge should keep rules");

    let mut ids = rule_ids(&merged);
    ids.sort_unstable();
    assert_eq!(ids, vec!["e1", "t-disabled"]);
}

/// Abort-multipart-only rules carry no expiry semantics: local ones stay
/// untouched, incoming ones are not installed (they are site-local, like
/// MinIO's sender-side filter).
#[test]
fn test_merge_incoming_lifecycle_abort_mpu_rules_stay_local() {
    let abort_only = |id: &str| rustfs_gateway_types::persistence::PersistedLifecycleRule {
        id: Some(id.to_string()),
        status: "Enabled".to_owned(),
        prefix: Some(String::new()),
        abort_incomplete_multipart_upload: Some(rustfs_gateway_types::persistence::PersistedAbortIncompleteMultipartUpload {
            days_after_initiation: Some(3),
        }),
        del_marker_expiration: None,
        expiration: None,
        filter: None,
        noncurrent_version_expiration: None,
        noncurrent_version_transitions: None,
        transitions: None,
    };

    let merged = merge_incoming_lifecycle_config(
        Some(lc_config(vec![abort_only("incoming-abort"), lc_rule("e1", Some(7), None)])),
        Some(lc_config(vec![abort_only("local-abort")])),
        None,
    )
    .expect("expiry timestamp must remain encodable")
    .expect("merge should keep rules");

    let mut ids = rule_ids(&merged);
    ids.sort_unstable();
    assert_eq!(
        ids,
        vec!["e1", "local-abort"],
        "incoming abort-mpu rule is not installed; local one survives"
    );
}

/// Repeated delivery of the same document must be byte-stable (rule order
/// deterministic), or every broadcast rewrites bucket metadata.
#[test]
fn test_merge_incoming_lifecycle_is_idempotent() {
    let incoming = || Some(lc_config(vec![lc_rule("e1", Some(7), None), lc_rule("e2", Some(9), None)]));
    let local = Some(lc_config(vec![lc_rule("t1", None, Some(30))]));

    let once = merge_incoming_lifecycle_config(incoming(), local, None)
        .expect("expiry timestamp must remain encodable")
        .expect("first merge");
    let twice = merge_incoming_lifecycle_config(incoming(), Some(once.clone()), None)
        .expect("expiry timestamp must remain encodable")
        .expect("second merge");

    assert_eq!(
        serialize(&once).expect("serialize once"),
        serialize(&twice).expect("serialize twice"),
        "merge must be idempotent for identical input"
    );
}

/// The merged config records the expiry axis timestamp so the staleness
/// guard compares expiry updates against expiry updates (a local
/// transition-only edit must not shadow newer peer expiry updates).
#[test]
fn test_merge_incoming_lifecycle_stamps_expiry_updated_at() {
    let updated_at = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    let merged = merge_incoming_lifecycle_config(Some(lc_config(vec![lc_rule("e1", Some(7), None)])), None, Some(updated_at))
        .expect("expiry timestamp must remain encodable")
        .expect("merge should keep rules");

    let stamped = merged.expiry_updated_at.expect("expiry_updated_at must be stamped");
    assert_eq!(
        parse_lifecycle_date(&stamped)
            .expect("read stamped expiry axis")
            .unix_timestamp(),
        updated_at.unix_timestamp()
    );
}

/// MinIO's sender never emits del-marker-expiration rules
/// (CloneNonTransition drops them), so a MinIO expiry broadcast must not
/// delete this site's del-marker-only rules, and the local del-marker
/// side of a same-id rule is authoritative.
#[test]
fn test_merge_incoming_lifecycle_del_marker_rules_stay_local() {
    let del_marker_only = |id: &str| {
        let mut rule = lc_rule(id, None, None);
        rule.del_marker_expiration = Some(rustfs_gateway_types::persistence::PersistedDelMarkerExpiration { days: Some(3) });
        rule
    };

    // A local del-marker-only rule survives an incoming expiry document
    // that does not mention it.
    let merged = merge_incoming_lifecycle_config(
        Some(lc_config(vec![lc_rule("e1", Some(7), None)])),
        Some(lc_config(vec![del_marker_only("dm-local")])),
        None,
    )
    .expect("expiry timestamp must remain encodable")
    .expect("merge should keep rules");
    let mut ids = rule_ids(&merged);
    ids.sort_unstable();
    assert_eq!(ids, vec!["dm-local", "e1"]);

    // Same-id: the incoming expiry side wins, the local del-marker /
    // abort-mpu side is authoritative and an incoming del-marker field is
    // discarded at the trust boundary.
    let mut local_mixed = lc_rule("r1", Some(1), None);
    local_mixed.del_marker_expiration = Some(rustfs_gateway_types::persistence::PersistedDelMarkerExpiration { days: Some(3) });
    local_mixed.abort_incomplete_multipart_upload =
        Some(rustfs_gateway_types::persistence::PersistedAbortIncompleteMultipartUpload {
            days_after_initiation: Some(5),
        });
    let mut incoming_mixed = lc_rule("r1", Some(7), None);
    incoming_mixed.del_marker_expiration =
        Some(rustfs_gateway_types::persistence::PersistedDelMarkerExpiration { days: Some(9) });

    let merged = merge_incoming_lifecycle_config(Some(lc_config(vec![incoming_mixed])), Some(lc_config(vec![local_mixed])), None)
        .expect("expiry timestamp must remain encodable")
        .expect("merge should keep rules");
    let r1 = &merged.rules[0];
    assert_eq!(r1.expiration.as_ref().and_then(|e| e.days), Some(7));
    assert_eq!(r1.del_marker_expiration.as_ref().and_then(|d| d.days), Some(3), "local del-marker wins");
    assert_eq!(
        r1.abort_incomplete_multipart_upload
            .as_ref()
            .and_then(|a| a.days_after_initiation),
        Some(5),
        "local abort-mpu wins"
    );
}

/// Only a well-delimited zero-rule `<LifecycleConfiguration>` document is
/// the delete statement; truncated or foreign payloads must be rejected,
/// not treated as a delete that erases local expiry rules.
#[test]
fn test_zero_rule_lifecycle_tombstone_recognition() {
    assert!(is_zero_rule_lifecycle_tombstone(
        b"<LifecycleConfiguration><ExpiryUpdatedAt>2026-01-01T00:00:00Z</ExpiryUpdatedAt></LifecycleConfiguration>"
    ));
    assert!(is_zero_rule_lifecycle_tombstone(
        b"<LifecycleConfiguration><ExpiryUpdatedAt>2026-01-01T00:00:00.123456Z</ExpiryUpdatedAt></LifecycleConfiguration>"
    ));
    assert!(is_zero_rule_lifecycle_tombstone(
        b"<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"></LifecycleConfiguration>"
    ));
    assert!(is_zero_rule_lifecycle_tombstone(b"<LifecycleConfiguration/>"));

    // Documents with rules are not tombstones (they must parse strictly).
    assert!(!is_zero_rule_lifecycle_tombstone(
        b"<LifecycleConfiguration><Rule><ID>x</ID></Rule></LifecycleConfiguration>"
    ));
    // Truncated / malformed / foreign payloads are rejected.
    assert!(!is_zero_rule_lifecycle_tombstone(b"<LifecycleConfiguration><ExpiryUpdatedAt>"));
    assert!(!is_zero_rule_lifecycle_tombstone(b"<LifecycleConfiguration><Rule></Broken>"));
    assert!(!is_zero_rule_lifecycle_tombstone(b"garbage"));
    assert!(!is_zero_rule_lifecycle_tombstone(b"<SomethingElse></SomethingElse>"));
    assert!(!is_zero_rule_lifecycle_tombstone(b""));
    // Malformed children inside a well-delimited root are still rejected
    // (second review round): a dangling open tag, stray text, an
    // unclosed child, or nested markup is not a tombstone.
    assert!(!is_zero_rule_lifecycle_tombstone(
        b"<LifecycleConfiguration><ExpiryUpdatedAt></LifecycleConfiguration>"
    ));
    assert!(!is_zero_rule_lifecycle_tombstone(
        b"<LifecycleConfiguration>stray text</LifecycleConfiguration>"
    ));
    assert!(!is_zero_rule_lifecycle_tombstone(
        b"<LifecycleConfiguration><A><Rule/></A></LifecycleConfiguration>"
    ));
    assert!(!is_zero_rule_lifecycle_tombstone(
        b"<LifecycleConfiguration><Marker/></LifecycleConfiguration>"
    ));
    assert!(!is_zero_rule_lifecycle_tombstone(
        b"<LifecycleConfiguration><ExpiryUpdatedAt>&bogus;</ExpiryUpdatedAt></LifecycleConfiguration>"
    ));
    assert!(!is_zero_rule_lifecycle_tombstone(
        b"<LifecycleConfiguration><ExpiryUpdatedAt>not-a-date</ExpiryUpdatedAt></LifecycleConfiguration>"
    ));
    assert!(!is_zero_rule_lifecycle_tombstone(b"<evil:LifecycleConfiguration/>"));
    assert!(!is_zero_rule_lifecycle_tombstone(
        b"<LifecycleConfiguration><ExpiryUpdatedAt>2026-01-01T00:00:00Z</ExpiryUpdatedAt></LifecycleConfiguration><Marker/>"
    ));
    assert!(!is_zero_rule_lifecycle_tombstone(b"<LifecycleConfiguration/>&bogus;"));
}

#[test]
fn test_lifecycle_merge_holds_metadata_transaction_across_read_and_write() {
    let source = include_str!("site_replication.rs");
    let apply = source
        .split("fn apply_bucket_meta_item")
        .nth(1)
        .and_then(|rest| rest.split("fn group_info_requires_upsert").next())
        .expect("apply_bucket_meta_item source");
    let acquire = apply
        .find("acquire_bucket_metadata_transaction_lock_for_incarnation")
        .expect("lifecycle merge transaction acquisition");
    let read = apply.find("get_config_from_disk").expect("fresh lifecycle config read");
    let write = apply
        .find("update_under_transaction_lock")
        .expect("lifecycle config write under transaction");

    assert!(
        acquire < read && read < write,
        "the transaction must span the lifecycle read, merge, and write"
    );
}

/// The staleness axis an incoming lc-config item must beat: the expiry
/// axis when present; the whole-config write time only for deleted or
/// legacy-with-expiry state; epoch for a transition-only config (its
/// whole-config time moves on transition edits and must not shadow
/// independent peer expiry updates — review finding).
#[test]
fn test_local_lifecycle_staleness_axis_selection() {
    let whole = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    let axis_ts = OffsetDateTime::from_unix_timestamp(1_600_000_000).expect("timestamp");

    let mut with_axis = lc_config(vec![lc_rule("e1", Some(7), None)]);
    with_axis.expiry_updated_at = Some(format_lifecycle_date(axis_ts).expect("format expiry axis"));
    assert_eq!(
        local_lifecycle_staleness_axis(Some(&with_axis), whole).expect("expiry axis must remain readable"),
        axis_ts
    );

    let legacy_with_expiry = lc_config(vec![lc_rule("e1", Some(7), None)]);
    assert_eq!(
        local_lifecycle_staleness_axis(Some(&legacy_with_expiry), whole).expect("expiry axis must remain readable"),
        whole
    );

    let transition_only = lc_config(vec![lc_rule("t1", None, Some(30))]);
    assert_eq!(
        local_lifecycle_staleness_axis(Some(&transition_only), whole).expect("expiry axis must remain readable"),
        OffsetDateTime::UNIX_EPOCH,
        "a transition-only config has no expiry state to protect"
    );

    assert_eq!(
        local_lifecycle_staleness_axis(None, whole).expect("expiry axis must remain readable"),
        whole,
        "deletion lower bound"
    );
}

#[test]
fn test_lifecycle_staleness_preserves_legacy_submillisecond_axis() {
    let raw = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../crates/ecstore/tests/fixtures/bucket-config-goldens/lifecycle/minio.in.xml"
    ));
    // Answer of s3s 5761ddfe (`Timestamp::parse(DateTime)` on this document's
    // ExpiryUpdatedAt). The owned axis must keep that instant.
    let legacy_axis =
        parse_lifecycle_date("2026-07-07T15:58:57.337315Z").expect("the legacy expiry axis is the minio.in.xml value");
    let new = deserialize(raw).expect("read the persisted lifecycle expiry axis");
    let new_axis =
        local_lifecycle_staleness_axis(Some(&new), OffsetDateTime::UNIX_EPOCH).expect("the parsed lifecycle axis is readable");
    let incoming = parse_lifecycle_date("2026-07-07T15:58:57.337100Z").expect("the incoming expiry axis is valid");
    assert_eq!(new_axis, legacy_axis, "the parsed axis must keep the legacy submillisecond instant");
    assert_eq!(
        is_stale_update(new_axis, Some(incoming)),
        is_stale_update(legacy_axis, Some(incoming)),
        "a peer update older than the full-precision local axis must remain stale"
    );
}

#[test]
fn test_reconcile_site_replication_bucket_targets_upserts_remote_peer_targets() {
    let mut state = SiteReplicationState {
        service_account_access_key: "site-replicator-0".to_string(),
        service_account_secret_key: "stale-state-secret".to_string(),
        ..Default::default()
    };
    state.peers.insert(
        "local".to_string(),
        PeerInfo {
            deployment_id: "local".to_string(),
            ..peer("local", "https://local.example.com")
        },
    );
    state.peers.insert(
        "remote".to_string(),
        PeerInfo {
            deployment_id: "remote".to_string(),
            ..peer("remote", "http://remote.example.com:9000")
        },
    );

    let targets = reconcile_site_replication_bucket_targets(
        BucketTargets::default(),
        "photos",
        &state,
        &PeerInfo {
            deployment_id: "local".to_string(),
            ..peer("local", "https://local.example.com")
        },
        None,
        "runtime-iam-secret",
    )
    .expect("reconcile bucket targets");

    assert_eq!(targets.targets.len(), 1);
    let target = &targets.targets[0];
    assert_eq!(target.target_type, BucketTargetType::ReplicationService);
    assert_eq!(target.endpoint, "remote.example.com:9000");
    assert!(!target.secure);
    assert_eq!(target.target_bucket, "photos");
    assert_eq!(target.deployment_id, "remote");
    // Freshly minted ARNs use the `minio` partition so madmin-go tooling
    // can parse them; legacy `arn:rustfs:` targets are preserved as-is
    // (see the MinIO-era preservation test below).
    assert_eq!(target.arn, "arn:minio:replication::remote:photos");
    assert_eq!(target.region, "us-east-1");
    let credentials = target
        .credentials
        .as_ref()
        .expect("site replication target should carry credentials");
    assert_eq!(credentials.access_key, "site-replicator-0");
    assert_eq!(credentials.secret_key, "runtime-iam-secret");

    let regional_arn = "arn:rustfs:replication:eu-west-1:remote:photos";
    let config = PersistedReplicationConfiguration {
        role: String::new(),
        rules: vec![build_site_replication_rule(regional_arn, 1, "site-repl-remote")],
    };
    state.peers.get_mut("remote").expect("remote peer should exist").endpoint = "http://moved.example.com:9001".to_string();
    let targets = reconcile_site_replication_bucket_targets(
        targets,
        "photos",
        &state,
        &PeerInfo {
            deployment_id: "local".to_string(),
            ..peer("local", "https://local.example.com")
        },
        Some(&config),
        "runtime-iam-secret",
    )
    .expect("reconcile moved peer target");

    assert_eq!(targets.targets.len(), 1);
    assert_eq!(targets.targets[0].endpoint, "moved.example.com:9001");
    assert_eq!(targets.targets[0].arn, regional_arn);
    assert_eq!(
        replication_target_arn_deployment_id("arn:minio:replication:eu-west-1:remote:photos").as_deref(),
        Some("remote")
    );

    let retry = PeerInfo {
        deployment_id: "remote".to_string(),
        endpoint: "https://moved.example.com:9001".to_string(),
        ..Default::default()
    };
    assert!(peer_endpoint_edit_requested(&state, &retry));
    state.peers.get_mut("remote").expect("remote peer should exist").endpoint = retry.endpoint;
    let targets = reconcile_site_replication_bucket_targets(
        targets,
        "photos",
        &state,
        &PeerInfo {
            deployment_id: "local".to_string(),
            ..peer("local", "https://local.example.com")
        },
        Some(&config),
        "runtime-iam-secret",
    )
    .expect("reconcile secure peer target");

    assert_eq!(targets.targets.len(), 1);
    assert_eq!(targets.targets[0].endpoint, "moved.example.com:9001");
    assert_eq!(targets.targets[0].arn, regional_arn);
    assert!(targets.targets[0].secure);

    let mut mismatched = PeerInfo {
        deployment_id: "source-view-remote".to_string(),
        name: "remote".to_string(),
        endpoint: "https://moved.example.com:9001".to_string(),
        ..Default::default()
    };
    align_peer_edit_deployment_id(&state, &mut mismatched);
    assert_eq!(mismatched.deployment_id, "remote");

    let retry_peer = PeerInfo {
        deployment_id: "remote".to_string(),
        endpoint: "https://moved.example.com:9001".to_string(),
        ..Default::default()
    };
    assert!(!peer_endpoint_refresh_requested(&state, &retry_peer));

    let mut ambiguous_state = state.clone();
    ambiguous_state.peers.insert(
        "remote-duplicate".to_string(),
        PeerInfo {
            deployment_id: "remote-duplicate".to_string(),
            name: "remote".to_string(),
            endpoint: "https://duplicate.example.com:9001".to_string(),
            ..Default::default()
        },
    );
    let mut ambiguous = mismatched.clone();
    ambiguous.deployment_id = "source-view-remote".to_string();
    align_peer_edit_deployment_id(&ambiguous_state, &mut ambiguous);
    assert_eq!(ambiguous.deployment_id, "source-view-remote");

    let remote_peers = state.peers.clone();
    set_pending_endpoint_refresh(
        &mut state,
        PendingEndpointRefresh {
            id: "refresh-1".to_string(),
            peer: retry_peer.clone(),
            ilm_expiry_override: None,
            remote_peers,
            acked_deployment_ids: BTreeSet::new(),
        },
    )
    .expect("set pending endpoint refresh");
    assert!(peer_endpoint_refresh_requested(&state, &retry_peer));
    state.pending_endpoint_refresh = None;
    assert!(pending_endpoint_refresh(&state).is_none());
    clear_pending_endpoint_refresh(&mut state);
    assert!(pending_endpoint_refresh(&state).is_none());
    assert!(!peer_endpoint_refresh_requested(&state, &retry_peer));
    assert!(parse_endpoint_refresh_status(&mismatched, b"").is_err());
    assert!(parse_endpoint_refresh_status(&mismatched, br#"{"success":false,"errorDetail":"refresh failed"}"#).is_err());
    assert!(parse_endpoint_refresh_status(&mismatched, br#"{"success":true}"#).is_ok());
    require_endpoint_refresh(&mismatched, StatusCode::OK, br#"{"success":true}"#).unwrap();
    for status in [
        StatusCode::OK,
        StatusCode::BAD_REQUEST,
        StatusCode::NOT_FOUND,
        StatusCode::UNAUTHORIZED,
    ] {
        assert!(require_endpoint_refresh(&mismatched, status, b"").is_err());
    }

    let old_target = PeerInfo {
        deployment_id: "remote".to_string(),
        endpoint: "http://old.example.com:9000".to_string(),
        ..Default::default()
    };
    let pending = PendingEndpointRefresh {
        id: "refresh-2".to_string(),
        peer: PeerInfo {
            deployment_id: "remote".to_string(),
            endpoint: "https://new.example.com:9001".to_string(),
            ..Default::default()
        },
        ..Default::default()
    };
    assert_eq!(endpoint_refresh_peer(&old_target, &pending).endpoint, "https://new.example.com:9001");
    let tls_changed = PendingEndpointRefresh {
        peer: PeerInfo {
            deployment_id: "remote".to_string(),
            endpoint: "https://same.example.com".to_string(),
            skip_tls_verify: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let old_tls_target = PeerInfo {
        deployment_id: "remote".to_string(),
        endpoint: "https://same.example.com".to_string(),
        ..Default::default()
    };
    assert!(std::ptr::eq(endpoint_refresh_peer(&old_tls_target, &tls_changed), &tls_changed.peer));
    let routing_peers = BTreeMap::from([
        (
            "local".to_string(),
            PeerInfo {
                deployment_id: "local".to_string(),
                ..Default::default()
            },
        ),
        ("remote".to_string(), old_target),
    ]);
    let mut acked_pending = pending.clone();
    acked_pending.acked_deployment_ids.insert("remote".to_string());
    assert!(endpoint_refresh_remote_targets(&routing_peers, Some(&acked_pending), Some("local")).is_empty());

    let mut request = serde_json::to_value(EndpointRefreshRequest {
        id: pending.id,
        peer: pending.peer,
    })
    .expect("serialize endpoint refresh request");
    request
        .as_object_mut()
        .expect("endpoint refresh request object")
        .insert("unexpected".to_string(), Value::Bool(true));
    assert!(serde_json::from_value::<EndpointRefreshRequest>(request).is_err());
}

#[test]
fn test_prune_removed_site_replication_bucket_targets_keeps_unrelated_targets() {
    let removed_deployment_ids = HashSet::from(["removed-dep".to_string()]);
    let targets = BucketTargets {
        targets: vec![
            BucketTarget {
                arn: "arn:rustfs:replication::removed-dep:photos".to_string(),
                deployment_id: "removed-dep".to_string(),
                target_bucket: "photos".to_string(),
                target_type: BucketTargetType::ReplicationService,
                ..Default::default()
            },
            BucketTarget {
                arn: "arn:rustfs:replication::kept-dep:photos".to_string(),
                deployment_id: "kept-dep".to_string(),
                target_bucket: "photos".to_string(),
                target_type: BucketTargetType::ReplicationService,
                ..Default::default()
            },
            BucketTarget {
                arn: "arn:rustfs:ilm::removed-dep:photos".to_string(),
                deployment_id: "removed-dep".to_string(),
                target_type: BucketTargetType::IlmService,
                ..Default::default()
            },
        ],
    };

    let (updated, removed) =
        prune_removed_site_replication_bucket_targets(targets, "photos", &removed_deployment_ids, &HashSet::new());

    assert_eq!(removed, 1);
    assert_eq!(updated.targets.len(), 2);
    assert!(updated.targets.iter().any(|target| target.deployment_id == "kept-dep"));
    assert!(
        updated
            .targets
            .iter()
            .any(|target| target.target_type == BucketTargetType::IlmService)
    );
}

/// rustfs/backlog#2489: removing a peer drops the targets the site derived
/// for it — by pruned-rule ARN or same-name shape — and leaves an
/// operator's bucket-level target to that peer alone even though it
/// carries the peer's deployment id.
#[test]
fn test_prune_removed_site_replication_bucket_targets_keeps_operator_target_to_removed_peer() {
    let removed_deployment_ids = HashSet::from(["removed-dep".to_string()]);
    let config = PersistedReplicationConfiguration {
        role: String::new(),
        rules: vec![
            build_site_replication_rule("arn:rustfs:replication:eu-west-1:removed-dep:photos", 1, "site-repl-removed-dep"),
            build_site_replication_rule("arn:minio:replication::removed-dep:photos-dst", 9, "operator-rule"),
        ],
    };
    let removed_rule_arns = removed_site_replication_rule_arns(Some(&config), &removed_deployment_ids);
    assert_eq!(
        removed_rule_arns,
        HashSet::from(["arn:rustfs:replication:eu-west-1:removed-dep:photos".to_string()]),
        "only the derived rule's ARN is the site's"
    );

    let targets = BucketTargets {
        targets: vec![
            BucketTarget {
                arn: "arn:rustfs:replication:eu-west-1:removed-dep:photos".to_string(),
                deployment_id: "removed-dep".to_string(),
                target_bucket: "photos".to_string(),
                target_type: BucketTargetType::ReplicationService,
                ..Default::default()
            },
            BucketTarget {
                arn: "arn:minio:replication::removed-dep:photos-dst".to_string(),
                deployment_id: "removed-dep".to_string(),
                target_bucket: "photos-dst".to_string(),
                target_type: BucketTargetType::ReplicationService,
                ..Default::default()
            },
        ],
    };
    let (updated, removed) =
        prune_removed_site_replication_bucket_targets(targets, "photos", &removed_deployment_ids, &removed_rule_arns);

    assert_eq!(removed, 1);
    assert_eq!(updated.targets.len(), 1);
    assert_eq!(
        updated.targets[0].target_bucket, "photos-dst",
        "the operator target survives the peer removal"
    );
}

/// rustfs/backlog#2489: the resync manifest picks the derived rule's
/// target, never an operator target to the same peer; without a derived
/// rule it falls back to the same-name shape.
#[test]
fn test_site_bucket_resync_target_for_peer_ignores_operator_target() {
    let peer = PeerInfo {
        deployment_id: "remote".to_string(),
        ..peer("remote", "http://remote.example.com:9000")
    };
    let targets = BucketTargets {
        targets: vec![
            BucketTarget {
                arn: "arn:minio:replication::7c0c5a1e-operator:photos-dst".to_string(),
                deployment_id: "remote".to_string(),
                target_bucket: "photos-dst".to_string(),
                endpoint: "remote.example.com:9000".to_string(),
                target_type: BucketTargetType::ReplicationService,
                ..Default::default()
            },
            BucketTarget {
                arn: "arn:minio:replication::remote:photos".to_string(),
                deployment_id: "remote".to_string(),
                target_bucket: "photos".to_string(),
                endpoint: "remote.example.com:9000".to_string(),
                target_type: BucketTargetType::ReplicationService,
                ..Default::default()
            },
        ],
    };
    let config = PersistedReplicationConfiguration {
        role: String::new(),
        rules: vec![
            build_site_replication_rule("arn:minio:replication::7c0c5a1e-operator:photos-dst", 9, "operator-rule"),
            build_site_replication_rule("arn:minio:replication::remote:photos", 1, "site-repl-remote"),
        ],
    };
    let picked = site_bucket_resync_target_for_peer("photos", &config, &targets, &peer).expect("site target");
    assert_eq!(picked.arn, "arn:minio:replication::remote:photos");

    let without_rule = PersistedReplicationConfiguration {
        role: String::new(),
        rules: vec![build_site_replication_rule(
            "arn:minio:replication::7c0c5a1e-operator:photos-dst",
            9,
            "operator-rule",
        )],
    };
    let picked = site_bucket_resync_target_for_peer("photos", &without_rule, &targets, &peer).expect("shape fallback");
    assert_eq!(picked.arn, "arn:minio:replication::remote:photos");
}

#[test]
fn test_prune_removed_site_replication_rules_removes_site_rule_and_keeps_operator_priority() {
    let removed_deployment_ids = HashSet::from(["removed-dep".to_string()]);
    let kept_rule = build_site_replication_rule("arn:rustfs:replication::kept-dep:photos", 3, "site-repl-kept-dep");
    let removed_rule = build_site_replication_rule("arn:rustfs:replication::removed-dep:photos", 1, "site-repl-removed-dep");
    let user_rule = build_site_replication_rule("arn:rustfs:replication::removed-dep:photos", 9, "user-managed-rule");
    let config = PersistedReplicationConfiguration {
        role: "arn:rustfs:replication::removed-dep:photos".to_string(),
        rules: vec![removed_rule, user_rule, kept_rule],
    };

    let (updated, removed) = prune_removed_site_replication_rules(config, &removed_deployment_ids);
    let updated = updated.expect("config should keep non-removed rules");

    assert_eq!(removed, 2, "the removed legacy role and derived rule are both persisted changes");
    assert!(updated.role.is_empty());
    assert_eq!(updated.rules.len(), 2);
    assert_eq!(updated.rules[0].id.as_deref(), Some("user-managed-rule"));
    assert_eq!(updated.rules[0].priority, Some(9), "the operator's priority is policy and stays");
    assert_eq!(updated.rules[1].id.as_deref(), Some("site-repl-kept-dep"));
    assert_eq!(updated.rules[1].priority, Some(1), "the derived rule moves to the lowest free slot");
}

// Issue #1948 review: an owner's `site-repl-user` rule on an operator ARN
// is outside the derived shape, so neither the prune nor the reconciler
// treats it as theirs; a leftover in the derived shape still is.
#[test]
fn test_derived_shape_excludes_owner_site_repl_user_rule() {
    let owner_rule = build_site_replication_rule("arn:minio:replication:us-east-1:2f1c-remote:photos", 9, "site-repl-user");
    assert!(!is_derived_site_replication_rule(&owner_rule));
    assert!(is_derived_site_replication_rule(&build_site_replication_rule(
        "arn:rustfs:replication::gone-dep:photos",
        1,
        "site-repl-gone-dep"
    )));

    let config = PersistedReplicationConfiguration {
        role: String::new(),
        rules: vec![
            build_site_replication_rule("arn:rustfs:replication::removed-dep:photos", 1, "site-repl-removed-dep"),
            owner_rule,
            build_site_replication_rule("arn:rustfs:replication::kept-dep:photos", 2, "site-repl-kept-dep"),
        ],
    };
    let (updated, removed) = prune_removed_site_replication_rules(config, &HashSet::from(["removed-dep".to_string()]));
    let updated = updated.expect("rules remain");
    assert_eq!(removed, 1);
    let rules: Vec<_> = updated
        .rules
        .iter()
        .map(|rule| (rule.id.as_deref().unwrap(), rule.priority))
        .collect();
    assert_eq!(rules, vec![("site-repl-user", Some(9)), ("site-repl-kept-dep", Some(1))]);
}

#[test]
fn test_pending_remote_peer_ack_completion_ignores_local_peer() {
    let local = PeerInfo {
        deployment_id: "local".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let remote = PeerInfo {
        deployment_id: "remote".to_string(),
        ..peer("remote", "https://remote.example.com")
    };
    let peers = BTreeMap::from([
        (local.deployment_id.clone(), local.clone()),
        (remote.deployment_id.clone(), remote),
    ]);

    assert!(!pending_all_remote_peers_acked(&peers, &local, &BTreeSet::new()));
    assert!(pending_all_remote_peers_acked(&peers, &local, &BTreeSet::from(["remote".to_string()])));
}

#[test]
fn test_pending_operation_for_state_reports_remove_progress() {
    let local = PeerInfo {
        deployment_id: "local".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let remote_a = PeerInfo {
        deployment_id: "remote-a".to_string(),
        ..peer("remote-a", "https://remote-a.example.com")
    };
    let remote_b = PeerInfo {
        deployment_id: "remote-b".to_string(),
        ..peer("remote-b", "https://remote-b.example.com")
    };
    let state = SiteReplicationState {
        pending_remove: Some(PendingRemove {
            id: "remove-id".to_string(),
            original_peers: BTreeMap::from([
                (local.deployment_id.clone(), local.clone()),
                (remote_a.deployment_id.clone(), remote_a),
                (remote_b.deployment_id.clone(), remote_b),
            ]),
            acked_deployment_ids: BTreeSet::from(["remote-a".to_string()]),
            ..Default::default()
        }),
        ..Default::default()
    };

    let operation = pending_operation_for_state(&state, &local).expect("pending remove operation");

    assert_eq!(operation.operation, "remove");
    assert_eq!(operation.id, "remove-id");
    assert_eq!(operation.acked_peers, vec!["remote-a".to_string()]);
    assert_eq!(operation.pending_peers, vec!["remote-b".to_string()]);
}

#[test]
fn test_pending_operation_for_state_reports_endpoint_refresh_progress() {
    let local = PeerInfo {
        deployment_id: "local".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let remote_a = PeerInfo {
        deployment_id: "remote-a".to_string(),
        ..peer("remote-a", "https://remote-a.example.com")
    };
    let remote_b = PeerInfo {
        deployment_id: "remote-b".to_string(),
        ..peer("remote-b", "https://remote-b.example.com")
    };
    let state = SiteReplicationState {
        peers: BTreeMap::from([
            (local.deployment_id.clone(), local.clone()),
            (remote_a.deployment_id.clone(), remote_a.clone()),
            (remote_b.deployment_id.clone(), remote_b.clone()),
        ]),
        pending_endpoint_refresh: Some(PendingEndpointRefresh {
            id: "refresh-id".to_string(),
            peer: PeerInfo {
                endpoint: "https://remote-a-new.example.com".to_string(),
                ..remote_a.clone()
            },
            remote_peers: BTreeMap::from([
                (remote_a.deployment_id.clone(), remote_a),
                (remote_b.deployment_id.clone(), remote_b),
                (local.deployment_id.clone(), local.clone()),
            ]),
            acked_deployment_ids: BTreeSet::from(["remote-b".to_string()]),
            ..Default::default()
        }),
        ..Default::default()
    };

    let operation = pending_operation_for_state(&state, &local).expect("pending endpoint refresh operation");

    assert_eq!(operation.operation, "endpoint-refresh");
    assert_eq!(operation.id, "refresh-id");
    assert_eq!(operation.acked_peers, vec!["remote-b".to_string()]);
    assert_eq!(operation.pending_peers, vec!["remote-a".to_string()]);
}

#[test]
fn test_status_peer_error_summarizes_details() {
    let remote = PeerInfo {
        deployment_id: "remote".to_string(),
        ..peer("remote", "https://remote.example.com")
    };
    let detail = format!("HEAD{}TAIL", "x".repeat(SITE_REPLICATION_PEER_ERROR_DETAIL_LIMIT + 32));

    let error = status_peer_error(&remote, detail);

    assert_eq!(error.name, "remote");
    assert_eq!(error.endpoint, "https://remote.example.com");
    assert!(error.error.contains("(truncated)"));
    assert!(error.error.starts_with("HEAD"));
    assert!(error.error.ends_with("TAIL"));
    assert!(error.error.chars().count() <= SITE_REPLICATION_PEER_ERROR_DETAIL_LIMIT);
}

#[test]
fn peer_control_paths_use_the_management_protocol() {
    assert_eq!(SITE_REPLICATION_PEER_JOIN_PATH, "/rustfs/admin/peer/v5/siteReplication/join");
    assert_eq!(
        SITE_REPLICATION_PEER_EDIT_REFRESH_PATH,
        "/rustfs/admin/peer/v5/siteReplication/edit?refresh-targets=true"
    );
    assert_eq!(SITE_REPLICATION_DEVNULL_PATH, "/rustfs/admin/peer/v5/siteReplication/speedTest");
}

#[test]
fn test_parse_peer_join_response_tolerates_empty_minio_success_body() {
    let fallback = PeerInfo {
        deployment_id: "remote-deployment".to_string(),
        ..peer("remote", "https://remote.example.com")
    };

    for body in [&b""[..], b" \r\n\t "] {
        let response = parse_peer_join_response(body, fallback.clone()).expect("empty join body is a MinIO success");
        assert_eq!(response.peer.deployment_id, "remote-deployment");
        assert_eq!(response.peer.endpoint, "https://remote.example.com");
        assert!(response.initial_sync_error_message.is_empty());
        assert!(!response.initial_sync_deferred);
        assert_eq!(
            response.applied, None,
            "a MinIO empty-body success reports nothing; it must not read as a no-op join"
        );
    }

    let json = serde_json::to_vec(&SRPeerJoinResponse {
        peer: peer("actual", "https://actual.example.com"),
        initial_sync_error_message: "sync failed".to_string(),
        initial_sync_deferred: false,
        applied: Some(true),
    })
    .expect("serialize join response");
    let response = parse_peer_join_response(&json, fallback.clone()).expect("parse join response body");
    assert_eq!(response.peer.endpoint, "https://actual.example.com");
    assert_eq!(response.initial_sync_error_message, "sync failed");
    assert_eq!(response.applied, Some(true));

    assert!(parse_peer_join_response(b"not-json", fallback).is_err());
}

#[test]
fn test_stale_update_detects_older_incoming_timestamp() {
    let local = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(20);
    let stale = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(10);
    let fresh = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(30);

    assert!(is_stale_update(local, Some(stale)));
    assert!(!is_stale_update(local, Some(local)));
    assert!(!is_stale_update(local, Some(fresh)));
    assert!(!is_stale_update(local, None));
}

/// Minimal model of one replicated IAM record (a policy document body, a
/// user/group mapping, or a group's member set) as the apply paths treat
/// it: `None` is "absent", `Some((content, stamp))` is the local record
/// with the timestamp of the change that last wrote it. Applying an item
/// goes through `judge_iam_item_staleness` exactly like the three apply
/// functions do; a delete (`incoming == None`) on an absent record is the
/// idempotent no-op of backlog#2071.
fn apply_iam_item_to_model(
    record: &mut Option<(&'static str, OffsetDateTime)>,
    incoming: Option<&'static str>,
    incoming_updated_at: Option<OffsetDateTime>,
) -> IamItemVerdict {
    let verdict = judge_iam_item_staleness(record.map(|(_, stamp)| stamp), incoming_updated_at);
    if verdict == IamItemVerdict::Apply {
        *record = incoming.map(|content| (content, incoming_updated_at.unwrap_or(OffsetDateTime::UNIX_EPOCH)));
    }
    verdict
}

fn at(seconds: i64) -> OffsetDateTime {
    OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(seconds)
}

/// backlog#2291: a revoke (narrowed policy body, detached mapping, member
/// removed from the group) followed by the delayed delivery of the older
/// grant must leave the revoke in place.
#[test]
fn test_iam_item_stale_grant_after_revoke_is_not_applied() {
    let mut record = None;
    assert_eq!(apply_iam_item_to_model(&mut record, Some("grant"), Some(at(10))), IamItemVerdict::Apply);
    assert_eq!(apply_iam_item_to_model(&mut record, Some("revoke"), Some(at(20))), IamItemVerdict::Apply);

    // The older grant is redelivered (retry drain, slow peer) after the revoke.
    assert_eq!(
        apply_iam_item_to_model(&mut record, Some("grant"), Some(at(10))),
        IamItemVerdict::SkipStale,
        "a grant older than the local revoke must be acknowledged without being applied"
    );
    assert_eq!(record, Some(("revoke", at(20))), "the revoke must survive the stale grant");
}

/// backlog#2291: the mirror image — a grant followed by the delayed delivery
/// of an older revoke (older body, older detach, older member removal, or
/// an older delete) must leave the grant in place.
#[test]
fn test_iam_item_stale_revoke_after_grant_is_not_applied() {
    let mut record = None;
    assert_eq!(apply_iam_item_to_model(&mut record, Some("revoke"), Some(at(10))), IamItemVerdict::Apply);
    assert_eq!(apply_iam_item_to_model(&mut record, Some("grant"), Some(at(20))), IamItemVerdict::Apply);

    assert_eq!(
        apply_iam_item_to_model(&mut record, Some("revoke"), Some(at(10))),
        IamItemVerdict::SkipStale,
        "a revoke older than the local grant must not be applied"
    );
    assert_eq!(
        apply_iam_item_to_model(&mut record, None, Some(at(15))),
        IamItemVerdict::SkipStale,
        "a delete older than the local record must not remove it"
    );
    assert_eq!(record, Some(("grant", at(20))));
}

/// backlog#2291: an item at least as new as the local record is applied,
/// including a newer delete; equal timestamps are not stale (same rule as
/// `iam-user`).
#[test]
fn test_iam_item_newer_than_local_record_is_applied() {
    let mut record = Some(("grant", at(20)));
    assert_eq!(apply_iam_item_to_model(&mut record, Some("revoke"), Some(at(20))), IamItemVerdict::Apply);
    assert_eq!(record, Some(("revoke", at(20))));

    assert_eq!(apply_iam_item_to_model(&mut record, Some("grant"), Some(at(30))), IamItemVerdict::Apply);
    assert_eq!(record, Some(("grant", at(30))));

    assert_eq!(apply_iam_item_to_model(&mut record, None, Some(at(40))), IamItemVerdict::Apply);
    assert_eq!(record, None, "a newer delete removes the record");
}

/// backlog#2291: peers that predate item timestamps keep today's
/// last-writer-wins behaviour — an item without `updatedAt` is applied even
/// over a newer local record.
#[test]
fn test_iam_item_without_source_timestamp_is_applied() {
    let mut record = Some(("grant", at(20)));
    assert_eq!(apply_iam_item_to_model(&mut record, Some("revoke"), None), IamItemVerdict::Apply);
    assert_eq!(record.map(|(content, _)| content), Some("revoke"));

    assert_eq!(judge_iam_item_staleness(Some(at(20)), None), IamItemVerdict::Apply);
    assert_eq!(judge_iam_item_staleness(None, None), IamItemVerdict::Apply);
}

/// backlog#2291: nothing is stale relative to an absent record. A create
/// with any timestamp is applied, and a delete falls through to the
/// idempotent no-op paths (backlog#2071) instead of being judged.
#[test]
fn test_iam_item_targeting_absent_record_is_applied() {
    assert_eq!(judge_iam_item_staleness(None, Some(at(1))), IamItemVerdict::Apply);

    let mut record = None;
    assert_eq!(apply_iam_item_to_model(&mut record, None, Some(at(1))), IamItemVerdict::Apply);
    assert_eq!(record, None);
    assert_eq!(apply_iam_item_to_model(&mut record, Some("grant"), Some(at(1))), IamItemVerdict::Apply);
    assert_eq!(record, Some(("grant", at(1))));

    // A record that predates timestamps is reported as UNIX_EPOCH by the
    // apply paths and therefore never rejects an item.
    assert_eq!(
        judge_iam_item_staleness(Some(OffsetDateTime::UNIX_EPOCH), Some(at(1))),
        IamItemVerdict::Apply
    );
}

/// The apply paths once the record is gone: the local timestamp the gate
/// sees is the deletion mark (or `None` when no deletion was recorded),
/// and a committed deletion records its source timestamp as the mark —
/// the same sequence `apply_iam_item` runs.
fn apply_iam_item_to_deleted_record_model(
    marks: &mut SiteReplicationState,
    entity: &str,
    incoming_is_delete: bool,
    incoming_updated_at: Option<OffsetDateTime>,
) -> IamItemVerdict {
    let entities = vec![entity.to_string()];
    let deleted_at = deletion_to_beat(iam_deletion_mark(marks, &entities), incoming_is_delete);
    let verdict = judge_iam_item_staleness(deleted_at, incoming_updated_at);
    if verdict == IamItemVerdict::Apply
        && incoming_is_delete
        && let Some(deleted_at) = incoming_updated_at
    {
        // Pruning is judged from the deletion's own clock in the model.
        record_iam_deletion_marks_at(marks, &entities, deleted_at, deleted_at);
    }
    verdict
}

/// backlog#2291 (real-VM case R6.3a of backlog#2080): a detach deletes the
/// mapping outright, so the older grant that arrives afterwards finds no
/// record — the deletion mark must stand in for it and reject the grant.
/// The same holds for a deleted policy document, user or group.
#[test]
fn test_iam_item_stale_grant_after_record_deletion_is_not_applied() {
    let mut marks = SiteReplicationState::default();
    let entity = "policy-mapping:alice:0:false";

    // The revoke (detach) is applied first: the record is gone, the mark stays.
    assert_eq!(
        apply_iam_item_to_deleted_record_model(&mut marks, entity, true, Some(at(20))),
        IamItemVerdict::Apply
    );
    assert_eq!(marks.iam_deletion_marks.get(entity), Some(&at(20)));

    // The older grant is delivered after the revoke.
    assert_eq!(
        apply_iam_item_to_deleted_record_model(&mut marks, entity, false, Some(at(10))),
        IamItemVerdict::SkipStale,
        "a grant older than the recorded deletion must not re-create the record"
    );
    // A replayed copy of the same revoke stays a no-op and keeps the mark.
    assert_eq!(
        apply_iam_item_to_deleted_record_model(&mut marks, entity, true, Some(at(20))),
        IamItemVerdict::Apply
    );
    assert_eq!(marks.iam_deletion_marks.get(entity), Some(&at(20)));
    // An older replayed revoke is stale against the newer one.
    assert_eq!(
        apply_iam_item_to_deleted_record_model(&mut marks, entity, true, Some(at(5))),
        IamItemVerdict::SkipStale
    );
    assert_eq!(
        marks.iam_deletion_marks.get(entity),
        Some(&at(20)),
        "an older deletion never lowers the mark"
    );
}

/// backlog#2291: a mark only fences items that are not newer than the
/// deletion. A grant newer than the recorded deletion re-creates the record,
/// an unmarked entity and an item without a source timestamp keep today's
/// behaviour. With equal timestamps the deletion wins, as it does on a site
/// that receives it after the grant.
#[test]
fn test_iam_item_newer_than_deletion_mark_is_applied() {
    let mut marks = SiteReplicationState::default();
    let entity = "policy:readonly";
    assert_eq!(
        apply_iam_item_to_deleted_record_model(&mut marks, entity, true, Some(at(20))),
        IamItemVerdict::Apply
    );

    assert_eq!(
        apply_iam_item_to_deleted_record_model(&mut marks, entity, false, Some(at(20))),
        IamItemVerdict::SkipStale,
        "a grant as new as the deletion loses in both orders of delivery"
    );
    assert_eq!(
        apply_iam_item_to_deleted_record_model(&mut marks, entity, false, Some(at(30))),
        IamItemVerdict::Apply
    );
    assert_eq!(
        apply_iam_item_to_deleted_record_model(&mut marks, entity, false, None),
        IamItemVerdict::Apply,
        "an item from a peer without timestamps keeps last-writer-wins"
    );
    assert_eq!(
        apply_iam_item_to_deleted_record_model(&mut marks, "policy:other", false, Some(at(1))),
        IamItemVerdict::Apply,
        "no mark, no record: nothing to be stale against"
    );
    assert_eq!(
        judge_iam_item_staleness(iam_deletion_mark(&marks, &[]), Some(at(1))),
        IamItemVerdict::Apply
    );
}

/// backlog#2291: a group's removal marks are per member (plus the group
/// itself for a group delete), so with the group gone a stale add is
/// judged against the newest mark among the group and the members it
/// would add.
#[test]
fn test_iam_group_item_after_deletion_is_judged_against_member_marks() {
    let mut marks = SiteReplicationState::default();
    let bob = iam_group_member_deletion_mark_entity("devs", "bob");
    let group = iam_group_deletion_mark_entity("devs");
    record_iam_deletion_marks_at(&mut marks, std::slice::from_ref(&bob), at(20), at(20));
    record_iam_deletion_marks_at(&mut marks, std::slice::from_ref(&group), at(30), at(30));

    // The gate for an add of `bob` to the (deleted) group.
    let add_bob = [group.clone(), bob.clone()];
    assert_eq!(iam_deletion_mark(&marks, &add_bob), Some(at(30)));
    assert_eq!(
        judge_iam_item_staleness(iam_deletion_mark(&marks, &add_bob), Some(at(25))),
        IamItemVerdict::SkipStale
    );
    let judge_add = |deleted_at, added_at| judge_iam_item_staleness(deletion_to_beat(deleted_at, false), Some(added_at));
    assert_eq!(judge_add(iam_deletion_mark(&marks, &add_bob), at(30)), IamItemVerdict::SkipStale);
    assert_eq!(judge_add(iam_deletion_mark(&marks, &add_bob), at(31)), IamItemVerdict::Apply);

    // An add of `carol` to a group that was only ever partially emptied
    // (no group delete) is judged against carol's own mark only.
    marks.iam_deletion_marks.remove(&group);
    let add_carol = [group.clone(), iam_group_member_deletion_mark_entity("devs", "carol")];
    assert_eq!(iam_deletion_mark(&marks, &add_carol), None);
    assert_eq!(
        judge_iam_item_staleness(iam_deletion_mark(&marks, &add_carol), Some(at(1))),
        IamItemVerdict::Apply
    );
    let add_bob = [group, bob];
    assert_eq!(
        judge_iam_item_staleness(iam_deletion_mark(&marks, &add_bob), Some(at(10))),
        IamItemVerdict::SkipStale
    );
}

/// Cheap wiring guard for backlog#2291: every one of the `policy`,
/// `policy-mapping`, `group-info`, `iam-user` and `service-account` apply
/// paths must judge the item against the local record (falling back to
/// the deletion marks of the transaction's state when the record is
/// absent) before it writes or deletes anything, must stamp every write
/// with the item's source time, and `apply_iam_item` must run verdict,
/// write and mark commit inside one state transaction. The ordering rule
/// itself is covered by the `test_iam_item_*` model tests above and the
/// `apply_iam_item_*` receiver tests; this only pins that no path bypasses
/// it again.
#[test]
fn test_iam_policy_mapping_and_group_items_gate_on_incoming_updated_at() {
    let source = include_str!("site_replication.rs");
    let locally_stamped_writes = [
        ".set_policy(",
        ".policy_db_set(",
        ".add_users_to_group(",
        ".remove_users_from_group(",
        ".set_group_status(",
        ".create_user(",
        ".set_user_status(",
        ".new_service_account(",
        ".update_service_account(",
    ];
    for (start, end, judged_by_shared_verdict) in [
        ("fn apply_iam_policy_item<'a>(", "fn apply_iam_policy_mapping_item<'a>(", true),
        ("fn apply_iam_policy_mapping_item<'a>(", "fn apply_iam_group_info_item<'a>(", true),
        ("fn apply_iam_group_info_item<'a>(", "fn apply_iam_sts_account_item<'a>(", true),
        ("fn apply_iam_user_item<'a>(", "fn apply_iam_service_account_item<'a>(", true),
        ("fn apply_iam_service_account_item<'a>(", "fn claims_unix_timestamp(", false),
    ] {
        let body = source
            .split(start)
            .nth(1)
            .and_then(|rest| rest.split(end).next())
            .expect(start);
        if judged_by_shared_verdict {
            assert!(
                body.contains("judge_iam_item_staleness(local_updated_at, incoming_updated_at)"),
                "{start} must judge the item against the local record before applying it"
            );
        } else {
            assert!(
                body.contains("is_stale_update(local_updated_at, incoming_updated_at)"),
                "{start} must judge the item against the local record before applying it"
            );
        }
        assert!(
            body.contains("iam_deletion_mark("),
            "{start} must fall back to the deletion marks of the transaction's state when the record is absent"
        );
        assert!(
            body.contains("replicated_write_stamp(incoming_updated_at)"),
            "{start} must stamp its writes with the item's source time"
        );
        for write in locally_stamped_writes {
            assert!(
                !body.contains(write),
                "{start} must not stamp a replicated write with the local clock ({write})"
            );
        }
    }
    let dispatch = source
        .split("fn apply_iam_item(")
        .nth(1)
        .and_then(|rest| rest.split("fn replicated_write_stamp(").next())
        .expect("apply_iam_item");
    assert!(
        dispatch.contains("with_site_replication_state_transaction(move |mut state| async move {"),
        "apply_iam_item must run verdict, write and mark commit in one state transaction"
    );
    let recovery = dispatch
        .find("let recovered = !made_here && crate::site_replication::resolve_inbound_iam_removal(&mut state).await?;")
        .expect("pending removal recovery");
    for apply in ["apply_iam_user_item(", "apply_iam_policy_mapping_item("] {
        assert!(recovery < dispatch.find(apply).expect("ordered grant evaluation"));
    }
    assert!(dispatch.contains("(marked || recovered || state.early_user_policies != early_policies).then_some(state)"));
    assert!(
        dispatch.contains("record_iam_marks(&mut state, marks)"),
        "apply_iam_item must record the mark of a deletion it committed in the same transaction"
    );
    assert!(
        !dispatch.contains("record_iam_deletion_marks_for_item("),
        "the mark must not be committed in a second transaction"
    );
    // backlog#2289: a replicated service account is created with its
    // status; a second status write could fail and leave it enabled.
    let create_branch = source
        .split("Err(err) if is_err_no_such_service_account(&err) => {")
        .nth(1)
        .and_then(|rest| rest.split("Err(err) => return Err(ApiError::from(err).into()),").next())
        .expect("service account create branch");
    assert!(
        create_branch.contains("status: (!create.status.is_empty()).then_some(create.status),"),
        "the service account must be created with the source status"
    );
    assert!(
        !create_branch.contains("update_service_account"),
        "the created service account's status must not depend on a second write"
    );
}

#[test]
fn test_apply_state_edit_req_only_updates_ilm_expiry_flags() {
    let mut state = SiteReplicationState::default();
    let mut remote = peer("remote", "https://remote.example.com");
    remote.deployment_id = "remote".to_string();
    remote.object_naming_mode = "uuid".to_string();
    state.peers.insert(remote.deployment_id.clone(), remote);
    state.updated_at = Some(OffsetDateTime::UNIX_EPOCH);

    let edited = apply_state_edit_req(
        state,
        SRStateEditReq {
            peers: BTreeMap::from([(
                "remote".to_string(),
                PeerInfo {
                    deployment_id: "remote".to_string(),
                    replicate_ilm_expiry: true,
                    object_naming_mode: "should-not-overwrite".to_string(),
                    ..peer("remote", "https://remote.example.com")
                },
            )]),
            updated_at: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(10)),
        },
    );

    assert!(edited.peers["remote"].replicate_ilm_expiry);
    assert_eq!(edited.peers["remote"].object_naming_mode, "uuid");
}

#[test]
fn test_apply_state_edit_req_ignores_stale_updates() {
    let mut state = SiteReplicationState::default();
    let mut remote = peer("remote", "https://remote.example.com");
    remote.deployment_id = "remote".to_string();
    state.peers.insert(remote.deployment_id.clone(), remote);
    state.updated_at = Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(20));

    let edited = apply_state_edit_req(
        state.clone(),
        SRStateEditReq {
            peers: BTreeMap::from([(
                "remote".to_string(),
                PeerInfo {
                    deployment_id: "remote".to_string(),
                    replicate_ilm_expiry: true,
                    ..peer("remote", "https://remote.example.com")
                },
            )]),
            updated_at: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(10)),
        },
    );

    assert_eq!(edited.updated_at, state.updated_at);
    assert!(!edited.peers["remote"].replicate_ilm_expiry);
}

#[test]
fn test_apply_state_edit_req_ignores_missing_updated_at() {
    let mut state = SiteReplicationState::default();
    let mut remote = peer("remote", "https://remote.example.com");
    remote.deployment_id = "remote".to_string();
    state.peers.insert(remote.deployment_id.clone(), remote);
    state.updated_at = Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(20));

    let edited = apply_state_edit_req(
        state.clone(),
        SRStateEditReq {
            peers: BTreeMap::from([(
                "remote".to_string(),
                PeerInfo {
                    deployment_id: "remote".to_string(),
                    replicate_ilm_expiry: true,
                    ..peer("remote", "https://remote.example.com")
                },
            )]),
            updated_at: None,
        },
    );

    assert_eq!(edited.updated_at, state.updated_at);
    assert!(!edited.peers["remote"].replicate_ilm_expiry);
}

#[test]
fn test_filter_sr_info_keeps_only_requested_entity() {
    let mut info = SRInfo::default();
    info.buckets.insert("photos".to_string(), SRBucketInfo::default());
    info.buckets.insert("logs".to_string(), SRBucketInfo::default());
    info.policies.insert("readonly".to_string(), SRIAMPolicy::default());

    let filtered = filter_sr_info(
        info,
        &SRStatusOptions {
            entity: SREntityType::Bucket,
            entity_value: "photos".to_string(),
            ..Default::default()
        },
    );

    assert!(filtered.buckets.contains_key("photos"));
    assert!(!filtered.buckets.contains_key("logs"));
    assert!(filtered.policies.is_empty());
}

#[test]
fn test_ldap_settings_from_kvs_reads_minio_style_keys() {
    let kvs = ldap_settings_kvs();

    let (ldap, ldap_configs) = ldap_settings_from_kvs(&kvs);

    assert!(ldap.is_ldap_enabled);
    assert_eq!(ldap.ldap_user_dn_search_base, "ou=people,dc=example,dc=com");
    assert_eq!(ldap.ldap_user_dn_search_filter, "(uid=%s)");
    assert_eq!(ldap.ldap_group_search_base, "ou=groups,dc=example,dc=com");
    assert_eq!(ldap.ldap_group_search_filter, "(&(objectclass=groupOfNames)(member=%s))");
    assert!(ldap_configs.enabled);
    assert!(ldap_configs.configs.contains_key("default"));
}

#[test]
fn test_site_repl_netperf_reports_unsupported_without_measurements() {
    let result = unsupported_site_netperf_result("https://peer.example.com".to_string());

    assert_eq!(result.endpoint, "https://peer.example.com");
    assert_eq!(result.tx, 0);
    assert_eq!(result.rx, 0);
    assert_eq!(result.total_conn, 0);
    assert!(result.error.contains("unsupported"));
}

#[test]
fn test_gob_site_netperf_node_result_matches_go_encoding() {
    let data = encode_go_gob_site_netperf_node_result(&SiteNetPerfNodeResult {
        endpoint: "https://peer.example.com".to_string(),
        tx: 123,
        tx_total_duration_ns: 456,
        rx: 789,
        rx_total_duration_ns: 321,
        total_conn: 3,
        error: String::new(),
    });

    let expected: &[u8] = &[
        0x7d, 0x7f, 0x03, 0x01, 0x01, 0x15, 0x53, 0x69, 0x74, 0x65, 0x4e, 0x65, 0x74, 0x50, 0x65, 0x72, 0x66, 0x4e, 0x6f, 0x64,
        0x65, 0x52, 0x65, 0x73, 0x75, 0x6c, 0x74, 0x01, 0xff, 0x80, 0x00, 0x01, 0x07, 0x01, 0x08, 0x45, 0x6e, 0x64, 0x70, 0x6f,
        0x69, 0x6e, 0x74, 0x01, 0x0c, 0x00, 0x01, 0x02, 0x54, 0x58, 0x01, 0x06, 0x00, 0x01, 0x0f, 0x54, 0x58, 0x54, 0x6f, 0x74,
        0x61, 0x6c, 0x44, 0x75, 0x72, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x01, 0x04, 0x00, 0x01, 0x02, 0x52, 0x58, 0x01, 0x06, 0x00,
        0x01, 0x0f, 0x52, 0x58, 0x54, 0x6f, 0x74, 0x61, 0x6c, 0x44, 0x75, 0x72, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x01, 0x04, 0x00,
        0x01, 0x09, 0x54, 0x6f, 0x74, 0x61, 0x6c, 0x43, 0x6f, 0x6e, 0x6e, 0x01, 0x06, 0x00, 0x01, 0x05, 0x45, 0x72, 0x72, 0x6f,
        0x72, 0x01, 0x0c, 0x00, 0x00, 0x00, 0x2d, 0xff, 0x80, 0x01, 0x18, 0x68, 0x74, 0x74, 0x70, 0x73, 0x3a, 0x2f, 0x2f, 0x70,
        0x65, 0x65, 0x72, 0x2e, 0x65, 0x78, 0x61, 0x6d, 0x70, 0x6c, 0x65, 0x2e, 0x63, 0x6f, 0x6d, 0x01, 0x7b, 0x01, 0xfe, 0x03,
        0x90, 0x01, 0xfe, 0x03, 0x15, 0x01, 0xfe, 0x02, 0x82, 0x01, 0x03, 0x00,
    ];

    assert_eq!(data, expected);
}

#[test]
fn test_gob_site_netperf_unsupported_error_matches_go_encoding() {
    let data = encode_go_gob_site_netperf_node_result(&unsupported_site_netperf_result("https://peer.example.com".to_string()));

    // Generated independently with Go's encoding/gob Encoder from the
    // MinIO-compatible SiteNetPerfNodeResult shape. This specifically
    // covers the field delta from Endpoint to Error when all counters are zero.
    let expected: &[u8] = &[
        0x7d, 0x7f, 0x03, 0x01, 0x01, 0x15, 0x53, 0x69, 0x74, 0x65, 0x4e, 0x65, 0x74, 0x50, 0x65, 0x72, 0x66, 0x4e, 0x6f, 0x64,
        0x65, 0x52, 0x65, 0x73, 0x75, 0x6c, 0x74, 0x01, 0xff, 0x80, 0x00, 0x01, 0x07, 0x01, 0x08, 0x45, 0x6e, 0x64, 0x70, 0x6f,
        0x69, 0x6e, 0x74, 0x01, 0x0c, 0x00, 0x01, 0x02, 0x54, 0x58, 0x01, 0x06, 0x00, 0x01, 0x0f, 0x54, 0x58, 0x54, 0x6f, 0x74,
        0x61, 0x6c, 0x44, 0x75, 0x72, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x01, 0x04, 0x00, 0x01, 0x02, 0x52, 0x58, 0x01, 0x06, 0x00,
        0x01, 0x0f, 0x52, 0x58, 0x54, 0x6f, 0x74, 0x61, 0x6c, 0x44, 0x75, 0x72, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x01, 0x04, 0x00,
        0x01, 0x09, 0x54, 0x6f, 0x74, 0x61, 0x6c, 0x43, 0x6f, 0x6e, 0x6e, 0x01, 0x06, 0x00, 0x01, 0x05, 0x45, 0x72, 0x72, 0x6f,
        0x72, 0x01, 0x0c, 0x00, 0x00, 0x00, 0x73, 0xff, 0x80, 0x01, 0x18, 0x68, 0x74, 0x74, 0x70, 0x73, 0x3a, 0x2f, 0x2f, 0x70,
        0x65, 0x65, 0x72, 0x2e, 0x65, 0x78, 0x61, 0x6d, 0x70, 0x6c, 0x65, 0x2e, 0x63, 0x6f, 0x6d, 0x06, 0x54, 0x73, 0x69, 0x74,
        0x65, 0x2d, 0x72, 0x65, 0x70, 0x6c, 0x69, 0x63, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x20, 0x6e, 0x65, 0x74, 0x70, 0x65, 0x72,
        0x66, 0x20, 0x69, 0x73, 0x20, 0x75, 0x6e, 0x73, 0x75, 0x70, 0x70, 0x6f, 0x72, 0x74, 0x65, 0x64, 0x20, 0x62, 0x65, 0x63,
        0x61, 0x75, 0x73, 0x65, 0x20, 0x52, 0x75, 0x73, 0x74, 0x46, 0x53, 0x20, 0x64, 0x6f, 0x65, 0x73, 0x20, 0x6e, 0x6f, 0x74,
        0x20, 0x70, 0x65, 0x72, 0x66, 0x6f, 0x72, 0x6d, 0x20, 0x70, 0x65, 0x65, 0x72, 0x20, 0x74, 0x72, 0x61, 0x66, 0x66, 0x69,
        0x63, 0x00,
    ];

    assert_eq!(data, expected);
}

#[test]
fn test_group_info_with_empty_members_still_requires_group_upsert() {
    let update = rustfs_madmin::GroupAddRemove {
        group: "empty-group".to_string(),
        members: vec![],
        status: GroupStatus::Enabled,
        is_remove: false,
    };

    assert!(group_info_requires_upsert(&update));
}

// Fix 3: replication_cfg_mismatch must not be set for deployments that simply have no
// replication config. Setting it globally caused mc to count N mismatch entries for a
// single bucket (one per deployment), while max_buckets=1, producing -1/N in sync.
#[test]
fn test_replication_cfg_mismatch_only_set_for_deployments_with_config() {
    use rustfs_madmin::{SRBucketInfo, SRInfo};

    let repl_xml = {
        let config = PersistedReplicationConfiguration {
            role: String::new(),
            rules: vec![build_site_replication_rule(
                "arn:rustfs:replication::site-b:photos",
                1,
                "site-repl-site-b",
            )],
        };
        String::from_utf8(serialize(&config).unwrap()).unwrap()
    };

    let mut site_a_info = SRInfo::default();
    site_a_info.buckets.insert(
        "photos".to_string(),
        SRBucketInfo {
            bucket: "photos".to_string(),
            replication_config: Some(repl_xml),
            ..Default::default()
        },
    );

    // Site B has the bucket but NO replication config yet (partial setup)
    let mut site_b_info = SRInfo::default();
    site_b_info.buckets.insert(
        "photos".to_string(),
        SRBucketInfo {
            bucket: "photos".to_string(),
            replication_config: None,
            ..Default::default()
        },
    );

    let site_infos: BTreeMap<String, SRInfo> = [("dep-a".to_string(), site_a_info), ("dep-b".to_string(), site_b_info)]
        .into_iter()
        .collect();

    let mut status = SRStatusInfo {
        sites: site_infos
            .keys()
            .map(|k| {
                (
                    k.clone(),
                    PeerInfo {
                        deployment_id: k.clone(),
                        ..Default::default()
                    },
                )
            })
            .collect(),
        ..Default::default()
    };
    for k in site_infos.keys() {
        status.stats_summary.insert(
            k.clone(),
            SRSiteSummary {
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
                ..Default::default()
            },
        );
    }

    let opts = SRStatusOptions {
        buckets: true,
        ..Default::default()
    };
    merge_bucket_status_info(&mut status, &site_infos, &opts);

    let bucket_stats = status.bucket_stats.get("photos").expect("photos bucket stats");
    let dep_a = bucket_stats.get("dep-a").expect("dep-a stats");
    let dep_b = bucket_stats.get("dep-b").expect("dep-b stats");

    // dep-a has a config but it doesn't cover all peers → mismatch
    assert!(dep_a.replication_cfg_mismatch, "dep-a has config but it is incomplete");
    // dep-b has NO config → must NOT be flagged as mismatch (only has_replication_cfg=false)
    assert!(
        !dep_b.replication_cfg_mismatch,
        "dep-b has no config, mismatch must not be set to avoid -1 in mc output"
    );
    assert!(!dep_b.has_replication_cfg, "dep-b should show has_replication_cfg=false");
}

// Fix 4: status operation must return a well-formed SRResyncOpStatus (not an empty body)
#[test]
fn test_resync_status_returns_not_found_when_no_resync_in_progress() {
    let state = SiteReplicationState::default();
    let status = state
        .resync_status
        .get("nonexistent-peer")
        .cloned()
        .unwrap_or_else(|| SRResyncOpStatus {
            op_type: SITE_REPL_RESYNC_STATUS.to_string(),
            status: "not-found".to_string(),
            ..Default::default()
        });
    assert_eq!(status.status, "not-found");
    assert_eq!(status.op_type, SITE_REPL_RESYNC_STATUS);
}

#[test]
fn test_resync_status_returns_existing_status_for_known_peer() {
    let mut state = SiteReplicationState::default();
    state.resync_status.insert(
        "peer-dep".to_string(),
        SRResyncOpStatus {
            op_type: SITE_REPL_RESYNC_START.to_string(),
            resync_id: "abc-123".to_string(),
            status: "success".to_string(),
            ..Default::default()
        },
    );
    let status = state
        .resync_status
        .get("peer-dep")
        .cloned()
        .unwrap_or_else(|| SRResyncOpStatus {
            op_type: SITE_REPL_RESYNC_STATUS.to_string(),
            status: "not-found".to_string(),
            ..Default::default()
        });
    assert_eq!(status.op_type, SITE_REPL_RESYNC_START);
    assert_eq!(status.resync_id, "abc-123");
}

// Fix 2: sync_state must derive from real health signals, not always Unknown
#[test]
fn test_derive_sync_state_from_replication_completeness() {
    // A peer that is reachable and has complete replication rules for all other peers
    // should be Enable; one that is reachable but has an incomplete config should be Disable.
    let site_config_xml = |peer: &str| {
        let config = PersistedReplicationConfiguration {
            role: String::new(),
            rules: vec![build_site_replication_rule(
                &format!("arn:rustfs:replication::{peer}:bucket"),
                1,
                &format!("site-repl-{peer}"),
            )],
        };
        String::from_utf8(serialize(&config).unwrap()).unwrap()
    };
    let dep_a_xml = site_config_xml("dep-b");
    let dep_b_xml = site_config_xml("dep-a");

    // Peer that has complete config for 2-site setup
    assert!(site_replication_rule_complete(
        &build_site_replication_rule("arn:rustfs:replication::dep-b:bucket", 1, "site-repl-dep-b"),
        "dep-a"
    ));
    assert_eq!(
        site_replication_config_mismatch(vec![("dep-a", Some(&dep_a_xml)), ("dep-b", Some(&dep_b_xml))].into_iter(), 2),
        (2, false),
        "complete rules on both sites → no mismatch"
    );
    assert_eq!(
        site_replication_config_mismatch(vec![("dep-a", Some(&dep_a_xml)), ("dep-b", None)].into_iter(), 2),
        (1, true),
        "config only on one of two sites → mismatch"
    );
}

// Status miscount regression: build_sr_info stores replication_config as base64-encoded XML
// (the wire form). site_replication_config_mismatch must decode it before XML-parsing; before
// the fix it parsed the base64 text directly, always failed, and reported every replicated
// bucket as out-of-sync ("0/N Buckets in sync"). This test feeds the real base64 wire form.
#[test]
fn test_site_replication_config_mismatch_accepts_base64_wire_form() {
    let site_config_xml = |peer: &str| {
        let config = PersistedReplicationConfiguration {
            role: String::new(),
            rules: vec![build_site_replication_rule(
                &format!("arn:rustfs:replication::{peer}:bucket"),
                1,
                &format!("site-repl-{peer}"),
            )],
        };
        String::from_utf8(serialize(&config).unwrap()).unwrap()
    };
    let dep_a_xml = site_config_xml("dep-b");
    let dep_b_xml = site_config_xml("dep-a");
    let dep_a_b64 = BASE64_STANDARD.encode_to_string(dep_a_xml.as_bytes());
    let dep_b_b64 = BASE64_STANDARD.encode_to_string(dep_b_xml.as_bytes());

    // Both sites present the complete config in base64 wire form → NOT a mismatch.
    assert_eq!(
        site_replication_config_mismatch(vec![("dep-a", Some(&dep_a_b64)), ("dep-b", Some(&dep_b_b64))].into_iter(), 2),
        (2, false),
        "base64-encoded complete configs on both sites must not be reported as a mismatch"
    );
    // The tolerant decode keeps plain-XML callers working too.
    assert_eq!(
        site_replication_config_mismatch(vec![("dep-a", Some(&dep_a_xml)), ("dep-b", Some(&dep_b_xml))].into_iter(), 2),
        (2, false),
        "raw-XML wire form still parses via the base64 fallback"
    );
    // A base64 config present on only one of two sites is still a mismatch.
    assert_eq!(
        site_replication_config_mismatch(vec![("dep-a", Some(&dep_a_b64)), ("dep-b", None)].into_iter(), 2),
        (1, true),
        "config present on only one site is a mismatch regardless of encoding"
    );
}

// BUG1: peers persisted on add/join must carry a real sync_state (Enable), not Unknown,
// so `mc admin replicate info` and the console show the correct state for healthy peers.
#[test]
fn test_added_peers_persist_enable_sync_state() {
    let local = peer("local", "https://local.example.com");
    let sites = vec![PeerSite {
        name: "remote".to_string(),
        endpoint: "https://remote.example.com".to_string(),
        ..Default::default()
    }];
    let mut peers = build_join_peers(&SiteReplicationState::default(), &local, sites, false);
    // Construction defaults every peer to Unknown — the pre-fix behavior that made
    // `replicate info` render a blank/Unknown Sync column.
    assert!(
        peers.values().all(|p| p.sync_state == SyncStatus::Unknown),
        "freshly constructed peers default to Unknown"
    );
    mark_unknown_peer_sync_enabled(&mut peers);
    assert!(
        !peers.is_empty() && peers.values().all(|p| p.sync_state == SyncStatus::Enable),
        "add/join must persist Enable so the info endpoint reports a real sync state"
    );
}

#[test]
fn test_join_peer_sync_state_waits_for_deferred_commit() {
    let mut peers = BTreeMap::from([("a".to_string(), peer("a", "https://a.example.com"))]);

    initialize_join_peer_sync_state(&mut peers, true);
    assert_eq!(peers["a"].sync_state, SyncStatus::Unknown);

    initialize_join_peer_sync_state(&mut peers, false);
    assert_eq!(peers["a"].sync_state, SyncStatus::Enable);
}

#[test]
fn test_join_deferred_sync_state_flag_is_wire_compatible() {
    let legacy: SRPeerJoinEnvelope = serde_json::from_value(serde_json::json!({})).expect("parse legacy peer join request");
    assert!(!legacy.defer_sync_state_enable);

    let value = serde_json::to_value(SRPeerJoinEnvelope {
        defer_sync_state_enable: true,
        ..Default::default()
    })
    .expect("serialize peer join request");
    assert_eq!(value.get("deferSyncStateEnable"), Some(&Value::Bool(true)));
}

#[test]
fn test_initial_sync_join_requires_the_committed_snapshot() {
    let now = OffsetDateTime::now_utc();
    let mut state = SiteReplicationState {
        updated_at: Some(now),
        service_account_access_key: "replicator".to_string(),
        peers: BTreeMap::from([
            ("a".to_string(), peer("a", "https://a.example.com")),
            ("b".to_string(), peer("b", "https://b.example.com")),
        ]),
        ..Default::default()
    };
    let mut request = SRPeerJoinReq {
        updated_at: Some(now),
        svc_acct_access_key: "replicator".to_string(),
        ..Default::default()
    };
    ensure_initial_sync_join_current(&state, &request).expect("same committed join");
    for timestamp in [None, Some(now - time::Duration::SECOND), Some(now + time::Duration::SECOND)] {
        request.updated_at = timestamp;
        assert!(ensure_initial_sync_join_current(&state, &request).is_err());
    }
    request.updated_at = Some(now);
    request.svc_acct_access_key = "another-replicator".to_string();
    assert!(ensure_initial_sync_join_current(&state, &request).is_err());
    request.svc_acct_access_key.clone_from(&state.service_account_access_key);
    state.pending_remove = Some(PendingRemove::default());
    assert!(ensure_initial_sync_join_current(&state, &request).is_err());
    state.pending_remove = None;
    state.pending_rotation = Some(PendingRotation::default());
    assert!(ensure_initial_sync_join_current(&state, &request).is_err());
    state.pending_rotation = None;
    state.pending_endpoint_refresh = Some(PendingEndpointRefresh::default());
    assert!(ensure_initial_sync_join_current(&state, &request).is_err());
    state.pending_endpoint_refresh = None;
    state.service_account_access_key.clear();
    request.svc_acct_access_key.clear();
    assert!(ensure_initial_sync_join_current(&state, &request).is_err());
    state.service_account_access_key = "replicator".to_string();
    request.svc_acct_access_key.clone_from(&state.service_account_access_key);
    state.peers.clear();
    assert!(ensure_initial_sync_join_current(&state, &request).is_err());
}

#[test]
fn test_join_initial_sync_deferral_preserves_legacy_requests() {
    let legacy: SRPeerJoinEnvelope = serde_json::from_str("{}").expect("legacy join");
    assert!(!legacy.defer_initial_sync);
    assert!(serde_json::to_value(&legacy).unwrap().get("deferInitialSync").is_none());
    let deferred: SRPeerJoinEnvelope = serde_json::from_str(r#"{"deferInitialSync":true}"#).expect("deferred join");
    assert!(deferred.defer_initial_sync);
    assert_eq!(serde_json::to_value(deferred).unwrap()["deferInitialSync"], true);
    let mut response = applied_join_response(peer("b", "https://b.example.com"), String::new());
    assert!(serde_json::to_value(&response).unwrap().get("initialSyncDeferred").is_none());
    response.initial_sync_deferred = true;
    let wire = serde_json::to_vec(&response).unwrap();
    assert!(
        parse_peer_join_response(&wire, PeerInfo::default())
            .unwrap()
            .initial_sync_deferred
    );
}

// BUG2: pre-existing-bucket back-fill failures must be surfaced in the add response's
// initial_sync_error_message, not swallowed behind an unqualified success.
#[test]
fn test_initial_sync_error_message_surfaces_backfill_failures() {
    let bootstrap_errors = vec!["peer-x: metadata sync failed".to_string()];
    let backfill_errors = vec![
        "test78787: replication setup skipped (site replication runtime unavailable)".to_string(),
        "test78787 -> https://peer.example.com: resync kick failed: timeout".to_string(),
    ];
    let mut errors = SiteReplicationErrorSummary::default();
    for error in bootstrap_errors.into_iter().chain(backfill_errors) {
        errors.push(error);
    }
    let msg = errors.render();
    assert!(msg.contains("peer-x: metadata sync failed"), "bootstrap errors must be surfaced");
    assert!(
        msg.contains("test78787: replication setup skipped"),
        "a back-fill setup-skip must be surfaced so a dropped bucket is visible"
    );
    assert!(msg.contains("resync kick failed"), "resync kick failures must be surfaced");
}

#[test]
fn test_initial_sync_error_summary_is_bounded() {
    let mut errors = SiteReplicationErrorSummary::default();
    for index in 0..(SITE_REPLICATION_INITIAL_SYNC_ERROR_LIMIT + 5) {
        errors.push(format!("bucket-{index}: {}", "x".repeat(SITE_REPLICATION_PEER_ERROR_DETAIL_LIMIT + 32)));
    }

    let message = errors.render();

    assert_eq!(errors.reported(), SITE_REPLICATION_INITIAL_SYNC_ERROR_LIMIT);
    assert!(message.contains("5 additional error(s) omitted"));
    assert!(message.chars().count() <= SITE_REPLICATION_INITIAL_SYNC_ERROR_LIMIT * 258 + 64);
}

#[test]
fn test_peer_join_response_error_summary_is_wire_compatible() {
    let response: SRPeerJoinResponse = serde_json::from_value(serde_json::json!({
        "peer": peer("remote", "https://remote.example.com")
    }))
    .expect("parse legacy peer join response");

    assert!(response.initial_sync_error_message.is_empty());
    assert_eq!(
        response.applied, None,
        "a peer older than the field says nothing about whether it applied the join"
    );

    let value = serde_json::to_value(SRPeerJoinResponse {
        peer: peer("remote", "https://remote.example.com"),
        initial_sync_error_message: "bucket setup failed".to_string(),
        initial_sync_deferred: false,
        applied: Some(true),
    })
    .expect("serialize peer join response");
    assert_eq!(value.get("initialSyncErrorMessage").and_then(Value::as_str), Some("bucket setup failed"));
    assert_eq!(value.get("applied").and_then(Value::as_bool), Some(true));

    // An unset verdict must not appear on the wire, so a peer that never
    // learned the field keeps deserializing byte-identical payloads.
    let value = serde_json::to_value(SRPeerJoinResponse {
        peer: peer("remote", "https://remote.example.com"),
        initial_sync_error_message: String::new(),
        initial_sync_deferred: false,
        applied: None,
    })
    .expect("serialize peer join response");
    assert!(value.get("applied").is_none(), "an unset verdict must be omitted: {value}");
}

/// rustfs/rustfs#5963: a removal that could not notify its peers leaves
/// `pending_remove` set, and that field alone makes `SRPeerBucketOpsHandler`
/// reject every peer operation — before it ever consults `enabled()`. A
/// later join restored the topology but left the marker, so a "successful"
/// re-add produced a cluster that reported Enabled/2-sites on both sides
/// while replication stayed dead. The join must clear it.
#[test]
fn peer_join_clears_a_stuck_pending_remove() {
    let local = PeerInfo {
        deployment_id: "site-b".to_string(),
        ..peer("site-b", "https://site-b.example.com")
    };
    let remote = PeerInfo {
        deployment_id: "site-a".to_string(),
        ..peer("site-a", "https://site-a.example.com")
    };
    let mut state = SiteReplicationState {
        peers: BTreeMap::from([(local.deployment_id.clone(), local.clone())]),
        pending_remove: Some(PendingRemove {
            id: "stuck-remove".to_string(),
            req: SRRemoveReq {
                remove_all: true,
                ..Default::default()
            },
            service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
            secret_candidates: Vec::new(),
            original_peers: BTreeMap::from([
                (local.deployment_id.clone(), local.clone()),
                (remote.deployment_id.clone(), remote.clone()),
            ]),
            acked_deployment_ids: BTreeSet::new(),
            updated_at: Some(OffsetDateTime::now_utc()),
        }),
        ..Default::default()
    };

    apply_peer_join(
        &mut state,
        &local,
        SRPeerJoinReq {
            svc_acct_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
            svc_acct_secret_key: "svc-secret".to_string(),
            svc_acct_parent: "root".to_string(),
            peers: BTreeMap::from([
                (local.deployment_id.clone(), local.clone()),
                (remote.deployment_id.clone(), remote),
            ]),
            updated_at: Some(OffsetDateTime::now_utc()),
        },
        false,
    );

    assert!(
        state.pending_remove.is_none(),
        "an accepted join supersedes the half-finished removal it lands on"
    );
    assert!(state.enabled(), "the join restores the two-site topology");
    // The guard `SRPeerBucketOpsHandler` evaluates, asserted directly: with
    // the marker cleared and the topology back, peer bucket-ops are
    // admitted again.
    assert!(
        state.pending_remove.is_none() && state.enabled(),
        "the bucket-ops admission predicate must now pass"
    );
}

/// The fence marks are lifecycle-independent and must survive the clearing
/// above — wiping them would reopen the rollback window the fence closes.
#[test]
fn peer_join_clearing_pending_remove_keeps_edit_generation_marks() {
    let local = PeerInfo {
        deployment_id: "site-b".to_string(),
        ..peer("site-b", "https://site-b.example.com")
    };
    let remote = PeerInfo {
        deployment_id: "site-a".to_string(),
        ..peer("site-a", "https://site-a.example.com")
    };
    let mut state = SiteReplicationState {
        peers: BTreeMap::from([(local.deployment_id.clone(), local.clone())]),
        applied_edit_generations: BTreeMap::from([(remote.deployment_id.clone(), 7)]),
        pending_remove: Some(PendingRemove {
            id: "stuck-remove".to_string(),
            req: SRRemoveReq {
                remove_all: true,
                ..Default::default()
            },
            service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
            secret_candidates: Vec::new(),
            original_peers: BTreeMap::from([
                (local.deployment_id.clone(), local.clone()),
                (remote.deployment_id.clone(), remote.clone()),
            ]),
            acked_deployment_ids: BTreeSet::new(),
            updated_at: Some(OffsetDateTime::now_utc()),
        }),
        ..Default::default()
    };

    apply_peer_join(
        &mut state,
        &local,
        SRPeerJoinReq {
            svc_acct_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
            svc_acct_secret_key: "svc-secret".to_string(),
            svc_acct_parent: "root".to_string(),
            peers: BTreeMap::from([
                (local.deployment_id.clone(), local.clone()),
                (remote.deployment_id.clone(), remote.clone()),
            ]),
            updated_at: Some(OffsetDateTime::now_utc()),
        },
        false,
    );

    assert!(state.pending_remove.is_none());
    assert_eq!(
        state.applied_edit_generations.get(&remote.deployment_id),
        Some(&7),
        "clearing the lifecycle marker must not touch the ordering fence"
    );
}

/// rustfs/rustfs#5963: the two join verdicts must be distinguishable on the
/// wire. `Some(true)`/`Some(false)` is what lets the initiator tell a real
/// configuration from a 200 that wrote nothing; flipping either one back to
/// an unset verdict re-hides the no-op.
#[test]
fn join_verdicts_are_distinguishable_on_the_wire() {
    let remote = peer("remote", "https://remote.example.com");

    let superseded = superseded_join_response(remote.clone());
    assert_eq!(
        superseded.applied,
        Some(false),
        "a join this site refused to apply must say so explicitly"
    );
    assert!(superseded.initial_sync_error_message.is_empty());

    let applied = applied_join_response(remote, "bucket setup failed".to_string());
    assert_eq!(applied.applied, Some(true));
    assert_eq!(applied.initial_sync_error_message, "bucket setup failed");

    // Round-tripping through the wire keeps the two apart — the initiator
    // only ever sees the serialized form.
    let decoded: SRPeerJoinResponse =
        serde_json::from_slice(&serde_json::to_vec(&superseded_join_response(peer("r", "https://r.example.com"))).unwrap())
            .expect("round-trip superseded verdict");
    assert_eq!(decoded.applied, Some(false));
}

/// rustfs/rustfs#5963: a stuck removal must be visible on the endpoint
/// operators actually run. `replicate info` used to report only
/// `enabled: false`, which reads as "never configured" rather than "a
/// removal is wedged here and this site rejects every peer operation".
#[test]
fn site_replication_info_reports_a_wedged_removal() {
    let local = PeerInfo {
        deployment_id: "site-b".to_string(),
        ..peer("site-b", "https://site-b.example.com")
    };
    let remote = PeerInfo {
        deployment_id: "site-a".to_string(),
        ..peer("site-a", "https://site-a.example.com")
    };
    let state = SiteReplicationState {
        name: "site-b".to_string(),
        peers: BTreeMap::from([(local.deployment_id.clone(), local.clone())]),
        pending_remove: Some(PendingRemove {
            id: "stuck-remove".to_string(),
            req: SRRemoveReq {
                remove_all: true,
                ..Default::default()
            },
            service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
            secret_candidates: Vec::new(),
            original_peers: BTreeMap::from([
                (local.deployment_id.clone(), local.clone()),
                (remote.deployment_id.clone(), remote.clone()),
            ]),
            acked_deployment_ids: BTreeSet::new(),
            updated_at: Some(OffsetDateTime::now_utc()),
        }),
        ..Default::default()
    };

    let info = site_replication_info_for(&state, &local);
    assert!(!info.enabled, "the peer set is already torn down");
    let pending = info
        .pending_operation
        .as_ref()
        .expect("a wedged removal must surface as a pending operation");
    assert_eq!(pending.operation, "remove");
    assert!(
        pending.pending_peers.contains(&remote.deployment_id),
        "the peer that was never notified must be named: {pending:?}"
    );
}

/// The source side of the same failure: peer operations are being rejected,
/// the topology still looks like a healthy two-site cluster, and `info` has
/// to say the deliveries are failing.
#[test]
fn site_replication_info_reports_failing_peer_deliveries() {
    let local = PeerInfo {
        deployment_id: "site-a".to_string(),
        ..peer("site-a", "https://site-a.example.com")
    };
    let remote = PeerInfo {
        deployment_id: "site-b".to_string(),
        ..peer("site-b", "https://site-b.example.com")
    };
    let state = SiteReplicationState {
        name: "site-a".to_string(),
        peers: BTreeMap::from([
            (local.deployment_id.clone(), local.clone()),
            (remote.deployment_id.clone(), remote.clone()),
        ]),
        retry_queue: vec![SiteReplicationRetryEvent {
            id: "evt".to_string(),
            peer_deployment_id: remote.deployment_id.clone(),
            peer_endpoint: remote.endpoint,
            path: "/rustfs/admin/v3/site-replication/peer/bucket-ops?bucket=demo&operation=make-with-versioning".to_string(),
            retry_count: 9,
            failed: true,
            last_error: "site replication is not enabled".to_string(),
            updated_at: Some(OffsetDateTime::now_utc()),
            edit_generation: None,
            peer_unreachable: false,
            deletions_recorded: false,
        }],
        ..Default::default()
    };

    let info = site_replication_info_for(&state, &local);
    assert!(info.enabled, "the topology still reports two sites — that was the trap");
    let stats = info
        .retry_stats
        .as_ref()
        .expect("a peer rejecting every delivery must be visible in `info`");
    assert_eq!(stats.failed, 1);
    assert_eq!(stats.last_error, "site replication is not enabled");

    // A healthy site must stay wire-identical to before the field existed.
    let healthy = SiteReplicationState {
        retry_queue: Vec::new(),
        ..state
    };
    let info = site_replication_info_for(&healthy, &local);
    assert!(info.retry_stats.is_none());
    assert!(info.pending_operation.is_none());
}

// Fix 5: remove --all must purge local state unconditionally even when peer errors occur
#[test]
fn test_remove_all_purges_local_state_unconditionally() {
    let mut state = SiteReplicationState {
        name: "local".to_string(),
        service_account_access_key: "site-replicator-0".to_string(),
        service_account_secret_key: "some-secret".to_string(),
        ..Default::default()
    };
    state.peers.insert(
        "local-dep".to_string(),
        PeerInfo {
            deployment_id: "local-dep".to_string(),
            ..peer("local", "https://local.example.com")
        },
    );
    state.peers.insert(
        "remote-dep".to_string(),
        PeerInfo {
            deployment_id: "remote-dep".to_string(),
            ..peer("remote", "https://remote.example.com")
        },
    );
    state.resync_status.insert(
        "remote-dep".to_string(),
        SRResyncOpStatus {
            resync_id: "r1".to_string(),
            status: "success".to_string(),
            ..Default::default()
        },
    );

    // Simulate remove --all
    let state = remove_sites(
        state,
        SRRemoveReq {
            remove_all: true,
            ..Default::default()
        },
    );

    // Local state must be cleared regardless of whether peer notifications succeed
    assert!(state.peers.is_empty(), "peers must be cleared on remove --all");
    assert!(state.resync_status.is_empty(), "resync_status must be cleared on remove --all");

    // The local side is torn down either way, but a peer that returned 403
    // (desynced account) leaves the cluster diverged — the response must
    // say so instead of reporting unqualified success (rustfs/rustfs#5963).
    let status = site_replication_remove_status(&["https://remote.example.com: peer/remove returned 403 Forbidden".to_string()]);
    assert_eq!(
        status.status, SITE_REPL_REMOVE_PARTIAL,
        "local remove must report a partial result when peer notifications fail"
    );
    assert!(
        status.err_detail.contains("403 Forbidden"),
        "peer errors are included in err_detail for diagnostics"
    );
}

fn site_resync_read_fixture() -> SiteReplicationState {
    let mut state = state_with_peer("remote", "http://data.example:9000");
    state
        .peers
        .extend(state_with_peer("local", "http://local.example:9000").peers);
    state.resync_status.insert(
        "remote".into(),
        SRResyncOpStatus {
            resync_id: "run-1".into(),
            op_type: SITE_REPL_RESYNC_START.into(),
            state: "running".into(),
            generation: 7,
            updated_at: Some(OffsetDateTime::UNIX_EPOCH),
            buckets: vec![
                ResyncBucketStatus {
                    bucket: "photos".into(),
                    target_arn: "arn:minio:replication::remote:photos".into(),
                    generation: 7,
                    status: "running".into(),
                    updated_at: Some(OffsetDateTime::UNIX_EPOCH),
                    ..Default::default()
                },
                ResyncBucketStatus {
                    bucket: "pending".into(),
                    status: "pending".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
    );
    state
}

#[test]
fn site_resync_read_matches_only_the_exact_run_and_returns_the_full_manifest() {
    let state = site_resync_read_fixture();
    for id in ["", "run", "run-1 ", "RUN-1", "remote", "http://data.example:9000"] {
        let error = recorded_site_resync_status(state.clone(), "local", id).expect_err("unknown run");
        assert_eq!(error.code(), &S3ErrorCode::NoSuchKey);
    }
    let (peer_id, status) = recorded_site_resync_status(state, "local", "run-1").expect("recorded run");
    assert_eq!(peer_id, "remote");
    assert_eq!(status.generation, 7);
    assert_eq!(status.buckets.len(), 2);
    assert_eq!(status.buckets[1].status, "pending");
    assert_eq!(status.buckets[1].generation, 0);
    assert!(status.buckets[1].target_arn.is_empty());
}

#[test]
fn site_resync_read_rejects_ambiguous_local_or_reassigned_runs() {
    let rejected = |state| {
        let error = recorded_site_resync_status(state, "local", "run-1").expect_err("unsafe identity");
        assert_eq!(error.code(), &S3ErrorCode::ServiceUnavailable);
    };
    let mut duplicate = site_resync_read_fixture();
    duplicate
        .peers
        .extend(state_with_peer("other", "http://other.example:9000").peers);
    duplicate
        .resync_status
        .insert("other".into(), duplicate.resync_status["remote"].clone());
    rejected(duplicate);

    let mut orphan = site_resync_read_fixture();
    orphan.peers.remove("remote");
    orphan
        .peers
        .extend(state_with_peer("replacement", "http://data.example:9000").peers);
    rejected(orphan);

    let mut local = site_resync_read_fixture();
    let mut run = local.resync_status.remove("remote").expect("run");
    run.buckets.clear();
    local.resync_status.insert("local".into(), run);
    rejected(local);

    let mut wrong_generation = site_resync_read_fixture();
    wrong_generation.resync_status.get_mut("remote").expect("run").buckets[0].generation = 6;
    rejected(wrong_generation);
    let mut wrong_target = site_resync_read_fixture();
    wrong_target.resync_status.get_mut("remote").expect("run").buckets[0].target_arn =
        "arn:rustfs:replication::other:photos".into();
    rejected(wrong_target);
}

#[test]
fn site_resync_read_ignores_progress_for_another_target_bucket_or_run() {
    let (_, status) = recorded_site_resync_status(site_resync_read_fixture(), "local", "run-1").expect("run");
    let mut bucket = status.buckets[0].clone();
    let original = serde_json::to_value(&bucket).expect("bucket");
    for (arn, name, id) in [
        ("other", "photos", "run-1"),
        (bucket.target_arn.as_str(), "other", "run-1"),
        (bucket.target_arn.as_str(), "photos", "run-2"),
    ] {
        let mut live = replication::BucketReplicationResyncStatus::default();
        live.targets_map.insert(
            arn.into(),
            replication::TargetReplicationResyncStatus {
                resync_id: id.into(),
                bucket: name.into(),
                replicated_count: 999,
                resync_status: replication::ResyncStatusType::ResyncCompleted,
                ..Default::default()
            },
        );
        let mut observed = bucket.clone();
        assert!(!observe_site_resync_bucket(&mut observed, "run-1", &live));
        assert_eq!(serde_json::to_value(&observed).expect("bucket"), original);
    }
    assert!(!observe_site_resync_bucket(
        &mut bucket,
        "run-1",
        &replication::BucketReplicationResyncStatus::default()
    ));
}

#[test]
fn site_resync_read_uses_observed_progress_without_changing_the_snapshot_clock() {
    let (_, mut status) = recorded_site_resync_status(site_resync_read_fixture(), "local", "run-1").expect("run");
    status.buckets.pop();
    let timestamp = OffsetDateTime::from_unix_timestamp(123).expect("observation time");
    let mut live = replication::BucketReplicationResyncStatus::default();
    live.targets_map.insert(
        status.buckets[0].target_arn.clone(),
        replication::TargetReplicationResyncStatus {
            resync_id: "run-1".into(),
            bucket: "photos".into(),
            replicated_count: 9,
            replicated_size: 72,
            last_update: Some(timestamp),
            resync_status: replication::ResyncStatusType::ResyncCompleted,
            ..Default::default()
        },
    );
    let mut snapshot = None;
    for _ in 0..2 {
        assert!(observe_site_resync_bucket(&mut status.buckets[0], "run-1", &live));
        status.updated_at = status.updated_at.max(status.buckets[0].updated_at);
        summarize_site_resync_progress(&mut status);
        assert_eq!((status.completed_buckets, status.replicated_objects, status.replicated_bytes), (1, 9, 72));
        assert_eq!(status.updated_at, Some(timestamp));
        assert_eq!(status.completed_at, Some(timestamp));
        let encoded = serde_json::to_vec(&status).expect("snapshot");
        if let Some(previous) = snapshot.replace(encoded.clone()) {
            assert_eq!(previous, encoded);
        }
    }
}

#[test]
fn site_resync_summary_reports_partial_failure_and_clamps_counters() {
    let now = OffsetDateTime::now_utc();
    let mut running = ResyncBucketStatus {
        bucket: "b".to_string(),
        target_arn: "arn-b".to_string(),
        ..Default::default()
    };
    apply_site_resync_target_status(
        &mut running,
        &replication::TargetReplicationResyncStatus {
            resync_status: replication::ResyncStatusType::ResyncStarted,
            resync_id: "run-1".to_string(),
            replicated_count: 4,
            replicated_size: 16,
            failed_count: -1,
            failed_size: -2,
            ..Default::default()
        },
    );
    let failed = ResyncBucketStatus {
        bucket: "a".to_string(),
        target_arn: "arn-a".to_string(),
        status: "conflict".to_string(),
        err_detail: "durable failure".to_string(),
        ..Default::default()
    };
    let mut status = SRResyncOpStatus {
        op_type: SITE_REPL_RESYNC_START.to_string(),
        resync_id: "run-1".to_string(),
        buckets: vec![running, failed],
        ..Default::default()
    };

    summarize_site_resync_status(&mut status, now);

    assert_eq!(status.status, "failed");
    assert_eq!(status.state, "running");
    assert_eq!(status.running_buckets, 1);
    assert_eq!(status.failed_buckets, 1);
    assert_eq!(status.replicated_objects, 4);
    assert_eq!(status.replicated_bytes, 16);
    assert_eq!(status.failed_objects, 0);
    assert_eq!(status.failed_bytes, 0);
    assert_eq!(status.completed_at, None);
    assert!(site_resync_is_active(&status));
    assert!(site_resync_cancel_is_idempotent(&SRResyncOpStatus {
        state: "canceled".to_string(),
        ..Default::default()
    }));
    assert!(site_bucket_resync_is_active(replication::ResyncStatusType::ResyncPending));
    assert!(site_bucket_resync_is_active(replication::ResyncStatusType::ResyncStarted));
    assert!(!site_bucket_resync_is_active(replication::ResyncStatusType::ResyncCompleted));
}

#[test]
fn site_resync_pagination_is_sorted_and_rejects_stale_cursor() {
    let status = SRResyncOpStatus {
        resync_id: "run-1".to_string(),
        generation: 3,
        buckets: ["a", "b", "c"]
            .into_iter()
            .map(|bucket| ResyncBucketStatus {
                bucket: bucket.to_string(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let first = site_resync_page(&status, 2, 0).expect("first page should be valid");
    assert!(first.truncated);
    assert_eq!(first.buckets.iter().map(|bucket| bucket.bucket.as_str()).collect::<Vec<_>>(), ["a", "b"]);

    let query = HashMap::from([
        ("limit".to_string(), "2".to_string()),
        ("continuationToken".to_string(), first.next_continuation_token),
    ]);
    let (_, offset) = parse_site_resync_page(&query, &status).expect("cursor should match operation");
    assert_eq!(offset, 2);
    let mut newer = status;
    newer.generation += 1;
    assert!(parse_site_resync_page(&query, &newer).is_err());
}

/// P1-15 PR2: the persist-or-skip side of the transaction. A miss
/// (`StateCommit::Unchanged`) must not write at all: the shared persist
/// helper clears the whole object once a state has ≤1 peer and no pending
/// rotation/removal, so a no-op ack or clear that "harmlessly" persisted
/// would delete the retry queue and every other field along with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn durable_iam_state_test_missed_pending_clear_must_not_rewrite_the_state_object() {
    publish_ready_iam_context().await;

    // One peer, no pending records: exactly the shape the persist helper's clear
    // branch fires on. Only the test-only seeder can write it.
    let seed = SiteReplicationState {
        peers: BTreeMap::from([(
            "site-solo".to_string(),
            PeerInfo {
                deployment_id: "site-solo".to_string(),
                ..peer("site-solo", "https://solo.example:9000")
            },
        )]),
        retry_queue: vec![SiteReplicationRetryEvent {
            id: "evt-1".to_string(),
            peer_deployment_id: "site-gone".to_string(),
            peer_endpoint: "https://gone.example:9000".to_string(),
            path: "/rustfs/admin/v3/site-replication/peer/iam-item".to_string(),
            retry_count: 2,
            failed: false,
            last_error: "peer offline".to_string(),
            updated_at: Some(OffsetDateTime::now_utc()),
            edit_generation: None,
            peer_unreachable: false,
            deletions_recorded: false,
        }],
        ..Default::default()
    };
    save_site_replication_state(&seed).await.expect("seed state");

    clear_pending_remove("no-such-remove").await.expect("no-op clear");
    mark_pending_rotation_peer_acked("no-such-rotation", "site-x")
        .await
        .expect("no-op ack");
    record_pending_remove_secret_candidate("no-such-remove", "secret".to_string())
        .await
        .expect("no-op candidate");

    let reloaded = load_site_replication_state().await.expect("reload");
    assert_eq!(
        reloaded.retry_queue.len(),
        1,
        "a missed pending lookup persisted (and therefore cleared) the state object"
    );
    assert_eq!(reloaded.peers.len(), 1, "the peer record must survive the no-op calls");
}

/// Review follow-up on P1-15 PR2 (overtrue): two joins accepted by the
/// same node must not interleave their IAM writes with each other's
/// commits. Join A loads a stale snapshot and pauses before its IAM
/// write; join B (newer) applies secret B and commits; A resumes, its
/// IAM write would overwrite secret B, and its commit is then refused as
/// superseded — the persisted state advertises B's contract while IAM
/// holds A's secret. `admit_peer_join` closes this by serializing the
/// whole admission under the lifecycle guard and re-checking staleness
/// BEFORE the IAM step: with the guard, B cannot even start while A is
/// gated mid-IAM. Remove the guard (or move the IAM step ahead of the
/// fresh staleness check) and this test deadlocks or records B's IAM
/// write before A finishes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn durable_iam_state_test_peer_join_admission_serializes_iam_apply_against_a_newer_join() {
    publish_ready_iam_context().await;

    // Whole-second timestamps so the RFC3339 round trip through the state
    // object cannot lose sub-second precision under the equality asserts.
    let now = OffsetDateTime::now_utc().replace_nanosecond(0).expect("truncate nanos");
    let local = PeerInfo {
        deployment_id: "site-local".to_string(),
        ..peer("site-local", "https://local.example:9000")
    };
    let remote = PeerInfo {
        deployment_id: "site-remote".to_string(),
        ..peer("site-remote", "https://remote.example:9000")
    };
    let seed = SiteReplicationState {
        peers: BTreeMap::from([
            (local.deployment_id.clone(), local.clone()),
            (remote.deployment_id.clone(), remote.clone()),
        ]),
        updated_at: Some(now - Duration::from_secs(60)),
        ..Default::default()
    };
    save_site_replication_state(&seed).await.expect("seed state");

    let join_peers = BTreeMap::from([
        (local.deployment_id.clone(), local.clone()),
        (remote.deployment_id.clone(), remote.clone()),
    ]);
    let join_req = |updated_at: OffsetDateTime, secret: &str| SRPeerJoinReq {
        svc_acct_access_key: "svc-join".to_string(),
        svc_acct_secret_key: secret.to_string(),
        svc_acct_parent: "root".to_string(),
        peers: join_peers.clone(),
        updated_at: Some(updated_at),
    };

    let iam_log: Arc<StdMutex<Vec<&'static str>>> = Arc::new(StdMutex::new(Vec::new()));
    let (a_entered_tx, a_entered_rx) = tokio::sync::oneshot::channel();
    let (a_gate_tx, a_gate_rx) = tokio::sync::oneshot::channel::<()>();

    // Join A (older, T1): pauses inside its IAM step.
    let log_a = iam_log.clone();
    let endpoint_a = "https://local.example:9000".to_string();
    let req_a = join_req(now - Duration::from_secs(30), "secret-a");
    let join_a = tokio::spawn(async move {
        admit_peer_join(endpoint_a, req_a, true, move |_req, _state| async move {
            let _ = a_entered_tx.send(());
            let _ = a_gate_rx.await;
            log_a.lock().expect("iam log").push("iam-a");
            Ok(())
        })
        .await
    });
    a_entered_rx.await.expect("join A reached its IAM step");

    // Join B (newer, T2) arrives while A is gated mid-IAM. The lifecycle
    // guard must hold it at the door.
    let log_b = iam_log.clone();
    let endpoint_b = "https://local.example:9000".to_string();
    let req_b = join_req(now, "secret-b");
    let join_b = tokio::spawn(async move {
        admit_peer_join(endpoint_b, req_b, true, move |_req, _state| async move {
            log_b.lock().expect("iam log").push("iam-b");
            Ok(())
        })
        .await
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        iam_log.lock().expect("iam log").is_empty(),
        "join B ran its IAM step while join A was still mid-admission: {:?}",
        iam_log.lock().expect("iam log")
    );

    a_gate_tx.send(()).expect("release join A");
    let outcome_a = join_a.await.expect("join A task").expect("join A admission");
    let outcome_b = join_b.await.expect("join B task").expect("join B admission");
    assert!(matches!(outcome_a, PeerJoinOutcome::Applied(..)), "join A must commit first");
    assert!(
        matches!(outcome_b, PeerJoinOutcome::Applied(..)),
        "the newer join B must still apply after A"
    );
    assert_eq!(
        *iam_log.lock().expect("iam log"),
        vec!["iam-a", "iam-b"],
        "IAM writes must land in admission order, ending on the committed join's secret"
    );
    assert_eq!(
        load_site_replication_state().await.expect("reload").updated_at,
        Some(now),
        "the persisted state must end on join B, matching the last IAM write"
    );
}

/// Review follow-up on P1-15 PR2 (overtrue, round 2): the same
/// interleaving driven by two SEPARATE NODES, which the process-local
/// lifecycle guard cannot reach. Both admissions run
/// `admit_peer_join_across_nodes` — the production path minus the
/// process-local guard, exactly what a second node executes — so only
/// the distributed join-admission lock keeps join B out while join A is
/// gated mid-IAM. Remove that lock and B's IAM write lands during A's
/// admission: the assertion on the empty IAM log turns red.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn durable_iam_state_test_peer_join_admission_serializes_across_separate_nodes() {
    publish_ready_iam_context().await;

    let now = OffsetDateTime::now_utc().replace_nanosecond(0).expect("truncate nanos");
    let local = PeerInfo {
        deployment_id: "site-local".to_string(),
        ..peer("site-local", "https://local.example:9000")
    };
    let remote = PeerInfo {
        deployment_id: "site-remote".to_string(),
        ..peer("site-remote", "https://remote.example:9000")
    };
    let seed = SiteReplicationState {
        peers: BTreeMap::from([
            (local.deployment_id.clone(), local.clone()),
            (remote.deployment_id.clone(), remote.clone()),
        ]),
        updated_at: Some(now - Duration::from_secs(60)),
        ..Default::default()
    };
    save_site_replication_state(&seed).await.expect("seed state");

    let join_peers = BTreeMap::from([
        (local.deployment_id.clone(), local.clone()),
        (remote.deployment_id.clone(), remote.clone()),
    ]);
    let join_req = |updated_at: OffsetDateTime, secret: &str| SRPeerJoinReq {
        svc_acct_access_key: "svc-join".to_string(),
        svc_acct_secret_key: secret.to_string(),
        svc_acct_parent: "root".to_string(),
        peers: join_peers.clone(),
        updated_at: Some(updated_at),
    };

    let iam_log: Arc<StdMutex<Vec<&'static str>>> = Arc::new(StdMutex::new(Vec::new()));
    let (a_entered_tx, a_entered_rx) = tokio::sync::oneshot::channel();
    let (a_gate_tx, a_gate_rx) = tokio::sync::oneshot::channel::<()>();

    // Node A (older join, T1) pauses inside its IAM step while holding
    // only the distributed admission lock.
    let log_a = iam_log.clone();
    let req_a = join_req(now - Duration::from_secs(30), "secret-a");
    let join_a = tokio::spawn(async move {
        admit_peer_join_across_nodes("https://local.example:9000".to_string(), req_a, true, move |_req, _state| async move {
            let _ = a_entered_tx.send(());
            let _ = a_gate_rx.await;
            log_a.lock().expect("iam log").push("iam-a");
            Ok(())
        })
        .await
    });
    a_entered_rx.await.expect("node A reached its IAM step");

    // Node B (newer join, T2) arrives on "another node": no process-local
    // guard applies. The distributed admission lock must hold it.
    let log_b = iam_log.clone();
    let req_b = join_req(now, "secret-b");
    let join_b = tokio::spawn(async move {
        admit_peer_join_across_nodes("https://local.example:9000".to_string(), req_b, true, move |_req, _state| async move {
            log_b.lock().expect("iam log").push("iam-b");
            Ok(())
        })
        .await
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        iam_log.lock().expect("iam log").is_empty(),
        "node B ran its IAM step while node A was still mid-admission: {:?}",
        iam_log.lock().expect("iam log")
    );

    a_gate_tx.send(()).expect("release node A");
    let outcome_a = join_a.await.expect("node A task").expect("node A admission");
    let outcome_b = join_b.await.expect("node B task").expect("node B admission");
    assert!(matches!(outcome_a, PeerJoinOutcome::Applied(..)), "node A must commit first");
    assert!(
        matches!(outcome_b, PeerJoinOutcome::Applied(..)),
        "the newer join B must still apply after A"
    );
    assert_eq!(
        *iam_log.lock().expect("iam log"),
        vec!["iam-a", "iam-b"],
        "IAM writes must land in admission order, ending on the committed join's secret"
    );
    assert_eq!(
        load_site_replication_state().await.expect("reload").updated_at,
        Some(now),
        "the persisted state must end on join B, matching the last IAM write"
    );
}

/// P1-15 PR2: the three-way contract of `finalize_pending_rotation_if_complete`
/// — no pending means "already finalized" (true, nothing written), a
/// different or incomplete rotation is left alone (false), and a fully
/// acked rotation is cleared in the same transaction that reports true.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn durable_iam_state_test_finalize_pending_rotation_three_way_contract() {
    publish_ready_iam_context().await;

    let local_peer = PeerInfo {
        deployment_id: "site-local".to_string(),
        ..peer("site-local", "https://local.example:9000")
    };
    let remote_peer = PeerInfo {
        deployment_id: "site-remote".to_string(),
        ..peer("site-remote", "https://remote.example:9000")
    };
    let seed = SiteReplicationState {
        peers: BTreeMap::from([
            (local_peer.deployment_id.clone(), local_peer.clone()),
            (remote_peer.deployment_id.clone(), remote_peer.clone()),
        ]),
        pending_rotation: Some(PendingRotation {
            id: "rot-final".to_string(),
            access_key: "svc-account".to_string(),
            peers: BTreeMap::from([
                (local_peer.deployment_id.clone(), local_peer.clone()),
                (remote_peer.deployment_id.clone(), remote_peer.clone()),
            ]),
            ..Default::default()
        }),
        ..Default::default()
    };
    save_site_replication_state(&seed).await.expect("seed state");

    assert!(
        !finalize_pending_rotation_if_complete("other-rotation", &local_peer)
            .await
            .expect("mismatched id"),
        "a different rotation id must not finalize"
    );
    assert!(
        !finalize_pending_rotation_if_complete("rot-final", &local_peer)
            .await
            .expect("incomplete acks"),
        "an un-acked remote peer must block finalization"
    );
    assert!(
        load_site_replication_state()
            .await
            .expect("reload")
            .pending_rotation
            .is_some(),
        "the pending rotation must survive both refusals"
    );

    mark_pending_rotation_peer_acked("rot-final", &remote_peer.deployment_id)
        .await
        .expect("ack remote");
    assert!(
        finalize_pending_rotation_if_complete("rot-final", &local_peer)
            .await
            .expect("finalize"),
        "a fully acked rotation must finalize"
    );
    assert!(
        load_site_replication_state()
            .await
            .expect("reload")
            .pending_rotation
            .is_none(),
        "finalization must clear the pending rotation"
    );
    assert!(
        finalize_pending_rotation_if_complete("rot-final", &local_peer)
            .await
            .expect("idempotent"),
        "no pending rotation means already finalized"
    );
}

/// P1-15 review follow-up: isolates the DISTRIBUTED guard, which is now
/// the whole boundary. Two "nodes" run the production transaction
/// concurrently; only the state-object write lock keeps their
/// read-modify-write sequences apart — drop it and this test loses an
/// update.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn durable_iam_state_test_state_object_lock_serializes_writers_from_separate_nodes() {
    publish_ready_iam_context().await;

    let seed = SiteReplicationState {
        pending_rotation: Some(PendingRotation {
            id: "rot-nodes".to_string(),
            access_key: "svc-account".to_string(),
            ..Default::default()
        }),
        ..Default::default()
    };
    save_site_replication_state(&seed).await.expect("seed state");

    // Each "node" runs the production transaction; the distributed
    // state-object lock is the only thing keeping them apart.
    fn node_local_update(candidate: String) -> impl std::future::Future<Output = S3Result<()>> {
        update_site_replication_state(move |state| {
            if let Some(pending) = state.pending_rotation.as_mut() {
                pending.secret_candidates.push(candidate);
            }
            Ok(())
        })
    }

    const ROUNDS: usize = 8;
    for round in 0..ROUNDS {
        let node_a = tokio::spawn(node_local_update(format!("node-a-{round}")));
        let node_b = tokio::spawn(node_local_update(format!("node-b-{round}")));
        node_a.await.expect("node a task").expect("node a update");
        node_b.await.expect("node b task").expect("node b update");
    }

    let final_state = load_site_replication_state().await.expect("reload");
    let pending = final_state.pending_rotation.expect("pending rotation survives");
    for round in 0..ROUNDS {
        for node in ["node-a", "node-b"] {
            assert!(
                pending.secret_candidates.contains(&format!("{node}-{round}")),
                "{node} update {round} was lost across nodes; candidates: {:?}",
                pending.secret_candidates
            );
        }
    }
}

/// P1-15 review follow-up: the sending side of the peer-edit ordering
/// fence, driven by two separate nodes. The generation is unique only
/// because it is allocated inside the state transaction, under the
/// distributed state-object lock. Two nodes sharing a generation would
/// leave the receiver unable to tell which edit is newer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn durable_iam_state_test_peer_edit_generations_are_unique_across_nodes() {
    publish_ready_iam_context().await;
    // A configured site: `persist_site_replication_state_no_lock` clears
    // the object once a site drops below two peers, and a cleared object
    // would reset the counter between allocations.
    let seed = SiteReplicationState {
        peers: ["site-a", "site-b"]
            .into_iter()
            .map(|name| (name.to_string(), peer(name, &format!("https://{name}.example:9000"))))
            .collect(),
        ..Default::default()
    };
    save_site_replication_state(&seed).await.expect("seed state");

    fn node_local_allocate() -> impl std::future::Future<Output = S3Result<u64>> {
        update_site_replication_state(|state| Ok(next_peer_edit_generation(state)))
    }

    const ROUNDS: usize = 8;
    let mut generations = Vec::new();
    for _ in 0..ROUNDS {
        let node_a = tokio::spawn(node_local_allocate());
        let node_b = tokio::spawn(node_local_allocate());
        generations.push(node_a.await.expect("node a task").expect("node a allocation"));
        generations.push(node_b.await.expect("node b task").expect("node b allocation"));
    }

    let unique: BTreeSet<u64> = generations.iter().copied().collect();
    assert_eq!(
        unique.len(),
        generations.len(),
        "two nodes took the same edit generation, so their deliveries cannot be ordered: {generations:?}"
    );
    // The hybrid clock allocates `max(wall nanos, previous + 1)` — the
    // persisted counter is the largest allocation, and the `+ 1` half
    // keeps allocations distinct even inside one clock tick.
    assert_eq!(
        Some(&load_site_replication_state().await.expect("reload").edit_generation),
        unique.last(),
        "the persisted counter must be the largest allocation handed out"
    );
}

/// The unilateral-removal rejoin, end to end across the state object's
/// real lifecycle: dropping below two peers clears the object (the
/// counter dies with it), and the recreated object's first allocation —
/// raced by two nodes — must clear the previous lifetime's values via
/// the wall-clock floor, so a receiver still holding the old mark
/// accepts the restarted counter instead of fencing it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn durable_iam_state_test_recreated_state_object_allocates_over_the_previous_lifetimes_mark() {
    publish_ready_iam_context().await;
    let seed = || SiteReplicationState {
        peers: ["site-a", "site-b"]
            .into_iter()
            .map(|name| (name.to_string(), peer(name, &format!("https://{name}.example:9000"))))
            .collect(),
        ..Default::default()
    };

    save_site_replication_state(&seed()).await.expect("seed state");
    let straggler = update_site_replication_state(|state| Ok(next_peer_edit_generation(state)))
        .await
        .expect("first-life allocation");
    let last_applied = update_site_replication_state(|state| Ok(next_peer_edit_generation(state)))
        .await
        .expect("first-life allocation");
    // A receiver that never dropped this site from its peer map holds
    // this mark across the removal.
    let mut receiver = SiteReplicationState::default();
    record_applied_peer_edit_generation(&mut receiver, "origin-site", last_applied);

    // Unilateral removal: the site drops below two peers, which clears
    // its state object and the counter with it.
    let mut departed = seed();
    departed.peers.remove("site-b");
    save_site_replication_state(&departed).await.expect("clear state");
    assert_eq!(
        load_site_replication_state().await.expect("reload").edit_generation,
        0,
        "clearing the state object must take the counter with it"
    );

    // Rejoin recreates the state object; two nodes race the first
    // allocation of the new life.
    save_site_replication_state(&seed()).await.expect("recreate state");
    let node_a = tokio::spawn(update_site_replication_state(|state| Ok(next_peer_edit_generation(state))));
    let node_b = tokio::spawn(update_site_replication_state(|state| Ok(next_peer_edit_generation(state))));
    let generation_a = node_a.await.expect("node a task").expect("node a allocation");
    let generation_b = node_b.await.expect("node b task").expect("node b allocation");
    assert_ne!(generation_a, generation_b, "racing allocations must stay distinct");

    // The receiver's stale mark must not fence the restarted counter…
    let restarted = generation_a.min(generation_b);
    assert!(
        !peer_edit_delivery_is_stale(&receiver, "origin-site", restarted),
        "the recreated life's first allocation ({restarted}) must clear the previous life's mark ({last_applied})"
    );
    record_applied_peer_edit_generation(&mut receiver, "origin-site", restarted);
    // …while the cleared life's in-flight leftovers stay fenced.
    assert!(
        peer_edit_delivery_is_stale(&receiver, "origin-site", straggler),
        "a pre-removal in-flight delivery ({straggler}) must stay fenced after the rejoin"
    );
}

/// P1-15 (rustfs/backlog#1675 B2): every state RMW — including the
/// retry-event writers that hang off the hook broadcast paths — now runs
/// through `update_site_replication_state`, which holds the process
/// mutex plus the distributed state-object write lock for the whole
/// load -> mutate -> persist. Before the fix the retry writers took no
/// lock at all: this concurrent mix deterministically lost one side
/// (the red-light commit pinned the exact interleaving).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn durable_iam_state_test_retry_event_persist_must_not_wipe_concurrent_locked_rmw() {
    publish_ready_iam_context().await;

    const ROUNDS: usize = 8;
    let seed = SiteReplicationState {
        pending_rotation: Some(PendingRotation {
            id: "rot-1".to_string(),
            access_key: "svc-account".to_string(),
            ..Default::default()
        }),
        // Retry events are only recorded for current peers; seed them so
        // the concurrency assertion below exercises the persist path.
        peers: (0..ROUNDS)
            .map(|round| {
                let deployment_id = format!("peer-{round}-deployment");
                (
                    deployment_id.clone(),
                    PeerInfo {
                        endpoint: format!("https://peer-{round}.example:9000"),
                        deployment_id,
                        ..Default::default()
                    },
                )
            })
            .collect(),
        ..Default::default()
    };
    save_site_replication_state(&seed).await.expect("seed state");
    for round in 0..ROUNDS {
        let peer = PeerInfo {
            endpoint: format!("https://peer-{round}.example:9000"),
            deployment_id: format!("peer-{round}-deployment"),
            ..Default::default()
        };
        let enqueue = tokio::spawn(async move {
            let error = S3Error::with_message(S3ErrorCode::InternalError, "peer offline".to_string());
            enqueue_site_replication_retry_event(&peer, "bucket-meta", &error).await;
        });
        let ack_id = format!("ack-{round}-deployment");
        let ack = tokio::spawn(async move {
            mark_pending_rotation_peer_acked("rot-1", &ack_id)
                .await
                .expect("locked writer must succeed");
        });
        enqueue.await.expect("enqueue task");
        ack.await.expect("ack task");
    }

    let final_state = load_site_replication_state().await.expect("reload final state");
    assert_eq!(
        final_state.retry_queue.len(),
        ROUNDS,
        "every concurrently-enqueued retry event must survive"
    );
    let acked = &final_state
        .pending_rotation
        .as_ref()
        .expect("pending rotation must survive")
        .acked_deployment_ids;
    for round in 0..ROUNDS {
        assert!(
            acked.contains(&format!("ack-{round}-deployment")),
            "rotation ack {round} must survive the concurrent retry-event writers; acked: {acked:?}"
        );
    }
}

/// backlog#2292: the receiver persists the SOURCE `updated_at` of an
/// applied bucket config and judges the next item's source time against
/// it. Stamping the local apply time instead rejected a source edit that
/// was newer than the applied one but delivered after the local stamp
/// (two quick source edits under delivery delay; a peer clock ahead of
/// ours) and acknowledged it with 200.
#[test]
fn test_bucket_meta_staleness_is_judged_against_the_applied_source_timestamp() {
    let apply_wall_clock = OffsetDateTime::now_utc();
    let source_edit_t1 = apply_wall_clock - time::Duration::seconds(30);
    let source_edit_t2 = source_edit_t1 + time::Duration::seconds(2);
    let source_edit_t0 = source_edit_t1 - time::Duration::seconds(2);
    assert!(
        source_edit_t2 < apply_wall_clock,
        "T2 is newer at the source yet older than the local apply clock"
    );

    // Edit T1 arrives first and is applied the way apply_bucket_meta_item
    // persists a replicated config: stamped with its source time.
    let mut meta = crate::admin::storage_api::bucket::metadata::BucketMetadata::new("photos");
    meta.update_config_at(
        BUCKET_POLICY_CONFIG,
        br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec(),
        source_edit_t1,
    )
    .expect("apply edit T1");
    let local_updated_at = bucket_meta_local_updated_at(&meta, BUCKET_POLICY_CONFIG);
    assert_eq!(
        local_updated_at, source_edit_t1,
        "the stored stamp is the source time, not the apply clock"
    );

    // Edit T2 is newer at the source but delivered late: it must apply.
    assert!(
        !is_stale_update(local_updated_at, Some(source_edit_t2)),
        "edit T2 ({source_edit_t2}) is newer than applied edit T1 ({source_edit_t1}) but is rejected against local stamp {local_updated_at}"
    );
    // Edit T0 predates the applied edit: it stays rejected.
    assert!(
        is_stale_update(local_updated_at, Some(source_edit_t0)),
        "edit T0 ({source_edit_t0}) is older than applied edit T1 ({source_edit_t1}) and must be rejected"
    );
    // An item without a source time is never judged stale (unchanged).
    assert!(!is_stale_update(local_updated_at, None));
}

/// backlog#2292: the replicated-config write in `apply_bucket_meta_item`
/// must go through the source-stamped entries; a plain
/// `update_if_incarnation` there would reintroduce local stamping.
#[test]
fn test_apply_bucket_meta_item_writes_through_the_source_stamped_entries() {
    let source = include_str!("site_replication.rs");
    let apply = source
        .split("fn apply_bucket_meta_item")
        .nth(1)
        .and_then(|rest| rest.split("fn group_info_requires_upsert").next())
        .expect("apply_bucket_meta_item source");
    assert!(
        apply.contains("update_quota_if_incarnation_at("),
        "durable quota must carry the source stamp"
    );
    assert!(apply.contains("update_if_incarnation_at("), "bucket configs must carry the source stamp");
    assert!(
        apply.contains("delete_if_incarnation_at("),
        "bucket config deletes must carry the source stamp too, or a newer re-create is judged stale"
    );
    assert!(
        !apply.contains("metadata_sys::update_if_incarnation(&item.bucket"),
        "no replicated config write may bypass the source stamp"
    );
}

/// backlog#2367 A-4: `remove --all` notified "the peer" at the site's own
/// registered endpoint. The tick-driven local peer carries the node's
/// listen address, so an endpoint-only self check let the loop dial the
/// site itself and report `Partial: failed to notify 1 peer(s)`.
#[test]
fn pending_notifications_skip_the_local_site_by_deployment_id() {
    let local_registered = PeerInfo {
        deployment_id: "site-b".to_string(),
        ..peer("site-b", "http://site-b.example.com:9000")
    };
    let remote = PeerInfo {
        deployment_id: "site-a".to_string(),
        ..peer("site-a", "http://site-a.example.com:9000")
    };
    let acked = PeerInfo {
        deployment_id: "site-c".to_string(),
        ..peer("site-c", "http://site-c.example.com:9000")
    };
    let peers = BTreeMap::from([
        (local_registered.deployment_id.clone(), local_registered.clone()),
        (remote.deployment_id.clone(), remote),
        (acked.deployment_id.clone(), acked.clone()),
    ]);
    let acked_ids = BTreeSet::from([acked.deployment_id]);

    // The tick resolves the local peer from its own listen address.
    let local_from_tick = PeerInfo {
        deployment_id: "site-b".to_string(),
        ..peer("site-b", "http://127.0.0.1:9000")
    };
    let to_notify: Vec<&str> = pending_peers_awaiting_notification(&peers, &local_from_tick, &acked_ids)
        .iter()
        .map(|peer| peer.deployment_id.as_str())
        .collect();
    assert_eq!(to_notify, vec!["site-a"], "the local site and the acked peer are never dialed");

    // Identity stays consistent with what finalization waits for.
    assert_eq!(
        pending_remote_peer_ids(&peers, &local_from_tick),
        BTreeSet::from(["site-a".to_string(), "site-c".to_string()])
    );

    // A handler-resolved local peer (registered endpoint) agrees.
    let to_notify: Vec<&str> = pending_peers_awaiting_notification(&peers, &local_registered, &acked_ids)
        .iter()
        .map(|peer| peer.deployment_id.as_str())
        .collect();
    assert_eq!(to_notify, vec!["site-a"]);
}

#[tokio::test]
#[serial]
async fn ghsa_v9wq_site_replication_rejects_traversal_policy_names() {
    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let readwrite_before = iam.get_policy_doc("readwrite").await.expect("built-in readwrite");
    let updated_at = OffsetDateTime::now_utc();

    for bad_name in [
        "",
        ".",
        "..",
        "../policies/readwrite",
        "./readwrite",
        "readwrite/",
        r"..\policies\readwrite",
        "policy,name",
        "policy name",
    ] {
        let upsert = sr_policy_item(bad_name, allow_actions_policy(&["s3:GetObject"]), updated_at);
        let upsert_err = apply_iam_item(upsert)
            .await
            .expect_err("replicated policy upsert must reject traversal or invalid name");
        assert_eq!(upsert_err.code(), &S3ErrorCode::InvalidArgument, "upsert {bad_name:?}");

        let mut delete = sr_item("policy", updated_at);
        delete.name = bad_name.to_string();
        let delete_err = apply_iam_item(delete)
            .await
            .expect_err("replicated policy delete must reject traversal or invalid name");
        assert_eq!(delete_err.code(), &S3ErrorCode::InvalidArgument, "delete {bad_name:?}");
    }

    let state = load_site_replication_state().await.expect("load state");
    assert!(
        state.iam_deletion_marks.is_empty(),
        "rejected traversal policy items must not record deletion marks"
    );
    apply_iam_item(sr_policy_item(
        "v9wq-replicated-valid",
        allow_actions_policy(&["s3:GetObject"]),
        updated_at,
    ))
    .await
    .expect("valid replicated policy with the same body must succeed");

    let reloaded = iam.list_policy_docs("").await.expect("reload policy docs");
    assert!(reloaded.contains_key("v9wq-replicated-valid"));
    assert_eq!(
        serde_json::to_value(&reloaded.get("readwrite").expect("readwrite").policy).expect("reloaded"),
        serde_json::to_value(&readwrite_before.policy).expect("before")
    );
    clear_seeded_state().await;
}

#[test]
fn service_account_replication_policy_round_trips_stored_null_if_exists_and_fails_closed_on_malformed() {
    let legacy_policy = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":["s3:PutObject"],"Resource":["arn:aws:s3:::bucket/*"],"Condition":{"NullIfExists":{"aws:SourceIp":"false"}}}]}"#;
    let updated_at = OffsetDateTime::UNIX_EPOCH;

    // Non-OIDC service account with stored NullIfExists session policy must decode and preserve it.
    let non_oidc_create = SRSvcAccCreate {
        parent: "alice".to_string(),
        access_key: "NONOIDCNULLIFEXISTS1".to_string(),
        secret_key: "nonOidcNullIfExistsSecret123".to_string(),
        groups: Vec::new(),
        claims: HashMap::new(),
        session_policy: SRSessionPolicy::from_json(legacy_policy).expect("wire policy"),
        status: "on".to_string(),
        name: String::new(),
        description: String::new(),
        expiration: None,
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
    };
    let decoded = decode_service_account_replication_policy(&non_oidc_create, None, Some(updated_at), None)
        .expect("non-OIDC stored NullIfExists policy must decode")
        .expect("non-stale");
    assert!(!decoded.is_envelope);
    let restored = decoded.policy.expect("stored NullIfExists policy must not be dropped");
    assert_eq!(
        serde_json::to_value(restored).expect("serialize restored policy"),
        serde_json::from_str::<Value>(legacy_policy).expect("parse expected policy")
    );

    // Non-OIDC malformed session policy must fail closed (never Ok(Some(policy: None))).
    for bad_policy in [
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::bucket/*"],"Condition":{"NotARealOperator":{"aws:SourceIp":"1.2.3.4"}}}]}"#,
        r#"{"Version":"bad-version","Statement":[]}"#,
        r#""not-a-policy-object""#,
    ] {
        let bad_create = SRSvcAccCreate {
            session_policy: SRSessionPolicy::from_json(bad_policy).expect("raw json value"),
            ..non_oidc_create.clone()
        };
        let err = decode_service_account_replication_policy(&bad_create, None, Some(updated_at), None)
            .expect_err("malformed non-OIDC session policy must fail closed");
        assert_eq!(*err.code(), S3ErrorCode::InvalidRequest, "for {bad_policy}");
    }

    // OIDC envelope round-trips stored NullIfExists session policy cleanly.
    let oidc_claims = HashMap::from([(OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String("openid=legacy-parent".to_string()))]);
    let (wire_policy, envelope) =
        encode_service_account_replication_policy(&oidc_claims, Some(legacy_policy)).expect("encode OIDC NullIfExists envelope");
    let oidc_create = SRSvcAccCreate {
        parent: "openid=legacy-parent".to_string(),
        access_key: "OIDCNULLIFEXISTS1".to_string(),
        secret_key: "oidcNullIfExistsSecret123".to_string(),
        groups: Vec::new(),
        claims: oidc_claims,
        session_policy: wire_policy,
        status: "on".to_string(),
        name: String::new(),
        description: String::new(),
        expiration: None,
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
    };
    let decoded_oidc = decode_service_account_replication_policy(&oidc_create, envelope.as_ref(), Some(updated_at), None)
        .expect("decode OIDC NullIfExists envelope")
        .expect("non-stale OIDC envelope");
    assert!(decoded_oidc.is_envelope);
    let restored_oidc = decoded_oidc
        .policy
        .expect("OIDC stored NullIfExists policy must be preserved");
    assert_eq!(
        serde_json::to_value(restored_oidc).expect("serialize restored OIDC policy"),
        serde_json::from_str::<Value>(legacy_policy).expect("parse expected policy")
    );
}

#[tokio::test]
#[serial]
async fn durable_iam_state_apply_iam_item_replicates_stored_null_if_exists_policies_and_fails_closed_on_malformed() {
    use rustfs_credentials::{EMBEDDED_POLICY_TYPE, IAM_POLICY_CLAIM_NAME_SA};

    publish_ready_iam_context().await;
    seed_two_peer_state_for_iam_apply().await;
    let iam = current_iam_handle().expect("test IAM");
    let t1 = OffsetDateTime::now_utc() - time::Duration::hours(2);
    let t2 = t1 + time::Duration::minutes(10);
    let t3 = t2 + time::Duration::minutes(10);

    let legacy_policy_str = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::bucket/*"],"Condition":{"NullIfExists":{"aws:UserAgent":"false"}}}]}"#;
    let legacy_policy_update_str = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":["s3:PutObject"],"Resource":["arn:aws:s3:::bucket/*"],"Condition":{"ForAnyValue:NullIfExists":{"aws:SourceIp":"false"}}}]}"#;
    let malformed_policy_str = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::bucket/*"],"Condition":{"UnknownOp":{"aws:SourceIp":"1.2.3.4"}}}]}"#;

    // 1. Canned IAM policy replication preserves stored NullIfExists.
    let canned_name = "sr-legacy-null-if-exists-policy";
    let legacy_policy_val: Value = serde_json::from_str(legacy_policy_str).expect("parse legacy policy json");
    apply_iam_item(sr_policy_item(canned_name, legacy_policy_val.clone(), t1))
        .await
        .expect("replicated canned policy with stored NullIfExists must succeed");
    let stored_doc = iam.get_policy_doc(canned_name).await.expect("stored canned policy");
    assert_eq!(
        serde_json::to_value(&stored_doc.policy).expect("serialize stored canned policy"),
        legacy_policy_val
    );

    // 2. Service-account create with stored NullIfExists preserves embedded policy (never inherited-policy).
    let parent = "sr-null-if-exists-parent";
    iam.create_user(parent, &user_req("parent-secret-key-123", rustfs_madmin::AccountStatus::Enabled))
        .await
        .expect("create parent");

    let sa_key = "sr-svc-null-if-exists";
    let mut create_item = sr_service_account_create_item(parent, sa_key, "on", t1);
    create_item
        .svc_acc_change
        .as_mut()
        .and_then(|c| c.create.as_mut())
        .expect("create")
        .session_policy = SRSessionPolicy::from_json(legacy_policy_str).expect("wire policy");
    apply_iam_item(create_item)
        .await
        .expect("replicated service-account create with NullIfExists must succeed");

    let (_, stored_sa_policy) = iam.get_service_account(sa_key).await.expect("replicated service account");
    assert_eq!(
        serde_json::to_value(stored_sa_policy.expect("embedded policy must be preserved")).expect("serialize sa policy"),
        legacy_policy_val
    );
    let claims = iam.get_claims_for_svc_acc(sa_key).await.expect("service account claims");
    assert_eq!(
        claims.get(IAM_POLICY_CLAIM_NAME_SA).and_then(Value::as_str),
        Some(EMBEDDED_POLICY_TYPE),
        "replicated service account must stay embedded-policy, never escalate to inherited-policy"
    );

    // 3. Service-account create with malformed session_policy must fail closed and not mint an account.
    let bad_sa_key = "sr-svc-malformed-create";
    let mut bad_create_item = sr_service_account_create_item(parent, bad_sa_key, "on", t1);
    bad_create_item
        .svc_acc_change
        .as_mut()
        .and_then(|c| c.create.as_mut())
        .expect("create")
        .session_policy = SRSessionPolicy::from_json(malformed_policy_str).expect("raw malformed policy");
    let create_err = apply_iam_item(bad_create_item)
        .await
        .expect_err("malformed replicated service-account create policy must fail closed");
    assert_eq!(*create_err.code(), S3ErrorCode::InvalidRequest);
    assert!(
        iam.get_service_account(bad_sa_key).await.is_err(),
        "rejected create must not mint an inherited-policy service account"
    );

    // 4. Service-account update with stored NullIfExists succeeds and updates embedded policy.
    let mut update_item = sr_item("service-account", t2);
    update_item.svc_acc_change = Some(SRSvcAccChange {
        update: Some(rustfs_madmin::SRSvcAccUpdate {
            access_key: sa_key.to_string(),
            session_policy: SRSessionPolicy::from_json(legacy_policy_update_str).expect("wire update policy"),
            ..Default::default()
        }),
        ..Default::default()
    });
    apply_iam_item(update_item)
        .await
        .expect("replicated service-account update with NullIfExists must succeed");
    let (_, updated_policy) = iam.get_service_account(sa_key).await.expect("updated service account");
    let expected_updated: Value = serde_json::from_str(legacy_policy_update_str).expect("parse expected update policy");
    assert_eq!(
        serde_json::to_value(updated_policy.expect("updated embedded policy")).expect("serialize updated policy"),
        expected_updated
    );
    let updated_claims = iam.get_claims_for_svc_acc(sa_key).await.expect("updated claims");
    assert_eq!(
        updated_claims.get(IAM_POLICY_CLAIM_NAME_SA).and_then(Value::as_str),
        Some(EMBEDDED_POLICY_TYPE)
    );

    // 5. Service-account update with malformed session_policy must fail closed and leave prior state intact.
    let mut bad_update_item = sr_item("service-account", t3);
    bad_update_item.svc_acc_change = Some(SRSvcAccChange {
        update: Some(rustfs_madmin::SRSvcAccUpdate {
            access_key: sa_key.to_string(),
            secret_key: "should-not-rotate-secret-999".to_string(),
            session_policy: SRSessionPolicy::from_json(malformed_policy_str).expect("raw malformed update policy"),
            ..Default::default()
        }),
        ..Default::default()
    });
    let update_err = apply_iam_item(bad_update_item)
        .await
        .expect_err("malformed replicated service-account update policy must fail closed");
    assert_eq!(*update_err.code(), S3ErrorCode::InvalidRequest);
    let (after_bad_cred, after_bad_policy) = iam
        .get_service_account(sa_key)
        .await
        .expect("existing service account preserved");
    assert_ne!(after_bad_cred.secret_key, "should-not-rotate-secret-999");
    assert_eq!(
        serde_json::to_value(after_bad_policy.expect("prior embedded policy preserved")).expect("serialize preserved policy"),
        expected_updated
    );

    clear_seeded_state().await;
}
