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
use futures::FutureExt as _;
use rustfs_lifecycle::parse_lifecycle_date;
use rustfs_policy::policy::BucketPolicy;
use rustfs_s3_types::s3_error;

pub const SITE_REPLICATION_PEER_BUCKET_OPS_PATH: &str = "/rustfs/admin/peer/v5/siteReplication/bucketOperations";

pub const SITE_REPLICATION_BUCKET_OP_MAKE_WITH_VERSIONING: &str = "make-with-versioning";

pub const SITE_REPLICATION_BUCKET_OP_CONFIGURE_REPLICATION: &str = "configure-replication";

pub const SITE_REPLICATION_BUCKET_OP_DELETE: &str = "delete-bucket";

/// `delete-bucket` with a time that the receiver has to respect.
pub const SITE_REPLICATION_BUCKET_OP_REPLAY_DELETE: &str = "replay-delete-bucket";

/// Names the sending site on a bucket operation that can delete.
pub const SITE_REPLICATION_BUCKET_OP_ORIGIN_QUERY: &str = "origin";

pub static SITE_REPLICATION_BUCKET_OP_LOCK: LazyLock<RwLock<()>> = LazyLock::new(|| RwLock::new(()));

const SITE_REPLICATION_BUCKET_MUTATION_LOCK_PREFIX: &str = "config/site-replication/bucket-mutation";
pub const SITE_REPLICATION_BUCKET_MUTATION_ADMISSION_LOCK_PATH: &str = "config/site-replication/bucket-mutation-admission.lock";

pub fn site_replication_bucket_mutation_lock_path(bucket: &str) -> String {
    format!("{SITE_REPLICATION_BUCKET_MUTATION_LOCK_PREFIX}/{bucket}.lock")
}

#[derive(Debug, Default)]
pub struct SiteReplicationBootstrapPlan {
    pub iam_items: Vec<SRIAMItem>,
    pub bucket_make_ops: Vec<String>,
    pub bucket_items: Vec<SRBucketMeta>,
    pub bucket_configure_ops: Vec<String>,
    /// Buckets whose metadata could not be read, so their items are missing here.
    pub unreadable_buckets: BTreeSet<String>,
}

pub fn bootstrap_bucket_op_path(bucket: &str, operation: &str) -> String {
    format!(
        "/rustfs/admin/peer/v5/siteReplication/bucketOperations?{}",
        form_urlencoded::Serializer::new(String::new())
            .append_pair("bucket", bucket)
            .append_pair("operation", operation)
            .finish()
    )
}

pub fn with_site_replication_bootstrap_token(path: &str, token: &str) -> String {
    let separator = if path.contains('?') { '&' } else { '?' };
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("bootstrapToken", token)
        .finish();
    format!("{path}{separator}{query}")
}

/// Whether a peer that carries out `operation` can lose a bucket. An unknown operation counts too.
pub fn bucket_operation_is_destructive(operation: &str) -> bool {
    !matches!(
        operation,
        SITE_REPLICATION_BUCKET_OP_MAKE_WITH_VERSIONING | SITE_REPLICATION_BUCKET_OP_CONFIGURE_REPLICATION
    )
}

/// The path to request for the recorded `path`. A bucket operation that can delete names this site on
/// the wire: it can have left the group by the time the request arrives, no lock of this site covers a
/// removal that another site started, and the shared credentials stay valid. The queue matches its
/// entries by path, so the origin is not part of what is recorded.
pub(crate) fn bucket_op_wire_path(host: &dyn SiteReplicationHost, state: &SiteReplicationState, path: &str) -> String {
    let origin = current_local_runtime_peer(host, state).deployment_id;
    // The peers know this site by the id in the shared member list. Without one they could only refuse.
    if !retry_bucket_operation(path).is_some_and(|operation| bucket_operation_is_destructive(&operation))
        || !state.peers.contains_key(&origin)
    {
        return path.to_string();
    }
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair(SITE_REPLICATION_BUCKET_OP_ORIGIN_QUERY, &origin)
        .finish();
    format!("{path}&{query}")
}

/// Query for a peer `make-with-versioning` bucket op. `versioningEnabled`
/// always travels so the outbound query matches MinIO's site-replication
/// make-bucket wire contract: MinIO's own create-bucket hook sends
/// `versioningEnabled=true` on this op. RustFS's inbound handler
/// force-enables versioning either way.
pub fn make_with_versioning_bucket_op_path(bucket: &str, created_at: Option<&str>, lock_enabled: bool) -> String {
    let mut query = form_urlencoded::Serializer::new(String::new());
    query.append_pair("bucket", bucket);
    query.append_pair("operation", SITE_REPLICATION_BUCKET_OP_MAKE_WITH_VERSIONING);
    query.append_pair("versioningEnabled", "true");
    if let Some(created_at) = created_at {
        query.append_pair("createdAt", created_at);
    }
    if lock_enabled {
        query.append_pair("lockEnabled", "true");
    }
    format!("{SITE_REPLICATION_PEER_BUCKET_OPS_PATH}?{}", query.finish())
}

pub fn bootstrap_bucket_make_op_path(bucket: &SRBucketInfo) -> String {
    let created_at = bucket
        .created_at
        .and_then(|value| value.format(&time::format_description::well_known::Rfc3339).ok());
    make_with_versioning_bucket_op_path(&bucket.bucket, created_at.as_deref(), bucket.object_lock_config.is_some())
}

pub fn bootstrap_bucket_meta_item(bucket: &SRBucketInfo, item_type: &str, updated_at: Option<OffsetDateTime>) -> SRBucketMeta {
    SRBucketMeta {
        bucket: bucket.bucket.clone(),
        r#type: item_type.to_string(),
        updated_at,
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
        derived_rule_contract: true,
        ..Default::default()
    }
}

pub fn bootstrap_bucket_quota_value(bucket: &str, raw: &str) -> S3Result<Value> {
    serde_json::from_slice(&decode_bucket_meta_wire_value(raw))
        .map_err(|e| s3_error!(InvalidRequest, "invalid quota metadata for bootstrap bucket `{bucket}`: {e}"))
}

pub fn append_bootstrap_bucket_item(
    items: &mut Vec<SRBucketMeta>,
    bucket: &SRBucketInfo,
    item_type: &str,
    value: Option<String>,
    updated_at: Option<OffsetDateTime>,
    apply: impl FnOnce(&mut SRBucketMeta, String) -> S3Result<()>,
) -> S3Result<()> {
    if let Some(value) = value {
        let mut item = bootstrap_bucket_meta_item(bucket, item_type, updated_at);
        apply(&mut item, value)?;
        items.push(item);
    }
    Ok(())
}

fn compatible_bucket_policy(mut policy: Value) -> Value {
    BucketPolicy::normalize_cors_actions(&mut policy);
    policy
}

pub fn append_bootstrap_bucket_items(
    plan: &mut SiteReplicationBootstrapPlan,
    bucket: &SRBucketInfo,
    replicate_ilm_expiry: bool,
) -> S3Result<()> {
    if let Some(policy) = &bucket.policy {
        let mut item = bootstrap_bucket_meta_item(bucket, "policy", bucket.policy_updated_at);
        item.policy = Some(compatible_bucket_policy(policy.clone()));
        plan.bucket_items.push(item);
    }
    append_bootstrap_bucket_item(
        &mut plan.bucket_items,
        bucket,
        "version-config",
        bucket.versioning.clone(),
        bucket.versioning_config_updated_at,
        |item, value| {
            item.versioning = Some(value);
            Ok(())
        },
    )?;
    append_bootstrap_bucket_item(
        &mut plan.bucket_items,
        bucket,
        "tags",
        bucket.tags.clone(),
        bucket.tag_config_updated_at,
        |item, value| {
            item.tags = Some(value);
            Ok(())
        },
    )?;
    append_bootstrap_bucket_item(
        &mut plan.bucket_items,
        bucket,
        "object-lock-config",
        bucket.object_lock_config.clone(),
        bucket.object_lock_config_updated_at,
        |item, value| {
            item.object_lock_config = Some(value);
            Ok(())
        },
    )?;
    append_bootstrap_bucket_item(
        &mut plan.bucket_items,
        bucket,
        "sse-config",
        bucket.sse_config.clone(),
        bucket.sse_config_updated_at,
        |item, value| {
            item.sse_config = Some(value);
            Ok(())
        },
    )?;
    append_bootstrap_bucket_item(
        &mut plan.bucket_items,
        bucket,
        "replication-config",
        bucket.replication_config.clone(),
        bucket.replication_config_updated_at,
        |item, value| {
            item.replication_config = Some(value);
            Ok(())
        },
    )?;
    append_bootstrap_bucket_item(
        &mut plan.bucket_items,
        bucket,
        "quota-config",
        bucket.quota_config.clone(),
        bucket.quota_config_updated_at,
        |item, value| {
            item.quota = Some(bootstrap_bucket_quota_value(&item.bucket, &value)?);
            Ok(())
        },
    )?;
    if replicate_ilm_expiry {
        if bucket.expiry_lc_config.is_some() {
            append_bootstrap_bucket_item(
                &mut plan.bucket_items,
                bucket,
                "lc-config",
                bucket.expiry_lc_config.clone(),
                bucket.expiry_lc_config_updated_at,
                |item, value| {
                    item.expiry_lc_config = Some(value);
                    // `updated_at` here is the entry's expiry axis (see the
                    // SRBucketInfo construction), not the wall clock.
                    item.expiry_updated_at = item.updated_at;
                    Ok(())
                },
            )?;
        } else if bucket.expiry_lc_config_updated_at.is_some() {
            // Expiry rules were removed at this axis (lifecycle_expiry_statement):
            // an explicit timestamped delete item, so a peer that missed the
            // live delete converges on bootstrap/repair instead of keeping
            // stale expiry rules. The receiver's staleness guard protects a
            // peer whose expiry state is newer.
            let mut item = bootstrap_bucket_meta_item(bucket, "lc-config", bucket.expiry_lc_config_updated_at);
            item.expiry_updated_at = item.updated_at;
            plan.bucket_items.push(item);
        }
    }
    append_bootstrap_bucket_item(
        &mut plan.bucket_items,
        bucket,
        "cors-config",
        bucket.cors_config.clone(),
        bucket.cors_config_updated_at,
        |item, value| {
            item.cors = Some(value);
            Ok(())
        },
    )?;
    // An item without a body is a delete, judged by its time like any other item: a peer that
    // changed the config after the removal keeps its own.
    plan.bucket_items.extend(
        bucket
            .removed_configs
            .iter()
            .map(|(item_type, removed_at)| bootstrap_bucket_meta_item(bucket, item_type, Some(*removed_at))),
    );
    Ok(())
}

/// The configs `metadata` records as removed. The store keeps the time of the last write when it
/// drops a document and backfills `created` for a config that was never written, so only a later
/// time is a removal. Versioning and Object Lock cannot be removed, replication rules are merged
/// per site, and lifecycle has its own axis ([`lifecycle_expiry_statement`]).
pub(crate) fn removed_bucket_configs(metadata: &BucketMetadataSnapshot) -> Vec<(&'static str, OffsetDateTime)> {
    [
        ("policy", &metadata.policy_config_json, metadata.policy_config_updated_at),
        ("tags", &metadata.tagging_config_xml, metadata.tagging_config_updated_at),
        ("sse-config", &metadata.encryption_config_xml, metadata.encryption_config_updated_at),
        ("quota-config", &metadata.quota_config_json, metadata.quota_config_updated_at),
        ("cors-config", &metadata.cors_config_xml, metadata.cors_config_updated_at),
    ]
    .into_iter()
    .filter(|(_, document, updated_at)| document.is_empty() && *updated_at > metadata.created)
    .map(|(item_type, _, updated_at)| (item_type, updated_at))
    .collect()
}

/// Statements that `bucket` has none of the removable configs which `plan` does not list for it, as of `at`.
pub(crate) fn absent_bucket_config_items(
    plan: &SiteReplicationBootstrapPlan,
    bucket: &str,
    at: OffsetDateTime,
    replicate_ilm_expiry: bool,
) -> Vec<SRBucketMeta> {
    ["policy", "tags", "sse-config", "quota-config", "cors-config", "lc-config"]
        .into_iter()
        .filter(|item_type| *item_type != "lc-config" || replicate_ilm_expiry)
        .filter(|item_type| {
            !plan
                .bucket_items
                .iter()
                .any(|item| item.bucket == bucket && item.r#type == *item_type)
        })
        .map(|item_type| SRBucketMeta {
            r#type: item_type.to_string(),
            bucket: bucket.to_string(),
            updated_at: Some(at),
            expiry_updated_at: (item_type == "lc-config").then_some(at),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        })
        .collect()
}

pub fn group_status_from_desc(status: &str) -> GroupStatus {
    if status.eq_ignore_ascii_case("disabled") {
        GroupStatus::Disabled
    } else {
        GroupStatus::Enabled
    }
}

pub fn site_replication_info_replicates_ilm_expiry(info: &SRInfo) -> bool {
    info.state.peers.values().any(|peer| peer.replicate_ilm_expiry)
}

pub fn site_replication_state_replicates_ilm_expiry(state: &SiteReplicationState) -> bool {
    state.peers.values().any(|peer| peer.replicate_ilm_expiry)
}

/// Secret-bearing half of the IAM snapshot. `SRInfo` is served to admin
/// callers (`site-replication/info`, status, add preflight) and must stay
/// secret-free, so the bootstrap plan receives credentials through this
/// separate value, built only on the paths that deliver to peers (site add
/// bootstrap, repair, retry snapshot resend). Never persisted, never served.
#[derive(Debug, Clone, Default)]
pub struct SiteReplicationIamCredentials {
    /// Built-in users (access key -> credential); temp and service accounts
    /// are excluded, external/IdP users never appear here.
    pub users: BTreeMap<String, SiteReplicationUserCredential>,
    /// Every service account except the site replicator's own, already
    /// shaped as the `service-account` create item the live hook emits.
    pub service_accounts: Vec<SiteReplicationServiceAccountSnapshot>,
}

#[derive(Debug, Clone)]
pub struct SiteReplicationUserCredential {
    pub secret_key: String,
    pub status: AccountStatus,
    /// The user record's own update time (the axis the receiver's staleness
    /// check compares against), unlike `UserInfo::updated_at` which
    /// `list_users` overwrites with the policy mapping's time.
    pub updated_at: Option<OffsetDateTime>,
}

#[derive(Debug, Clone)]
pub struct SiteReplicationServiceAccountSnapshot {
    pub create: SRSvcAccCreate,
    pub envelope: Option<SRSvcAccReplicationEnvelope>,
    pub updated_at: Option<OffsetDateTime>,
}

pub const SERVICE_ACCOUNT_ENVELOPE_VERSION: u64 = 2;

pub fn encode_service_account_replication_policy(
    claims: &HashMap<String, Value>,
    session_policy: Option<&str>,
) -> S3Result<(SRSessionPolicy, Option<SRSvcAccReplicationEnvelope>)> {
    if !claims.contains_key(OIDC_VIRTUAL_PARENT_CLAIM) {
        return session_policy
            .map(SRSessionPolicy::from_json)
            .transpose()
            .map(|policy| policy.unwrap_or_default())
            .map(|policy| (policy, None))
            .map_err(|err| s3_error!(InvalidArgument, "marshal policy failed: {:?}", err));
    }

    let policy = match session_policy {
        Some(policy) => {
            let policy = Policy::from_stored_json(policy.as_bytes())
                .map_err(|err| s3_error!(InvalidArgument, "invalid service account replication policy: {:?}", err))?;
            policy
                .validate()
                .map_err(|err| s3_error!(InvalidArgument, "invalid service account replication policy: {:?}", err))?;
            policy
        }
        None => Policy::default(),
    };
    if policy.statements.is_empty() && (!policy.id.is_empty() || !policy.version.is_empty())
        || policy.version.is_empty() && !policy.statements.is_empty()
    {
        return Err(s3_error!(InvalidArgument, "service account replication policy is not normalized"));
    }
    let policy = serde_json::to_string(&policy)
        .map_err(|err| s3_error!(InternalError, "marshal service account replication policy failed: {:?}", err))?;
    let policy = SRSessionPolicy::from_json(&policy)
        .map_err(|err| s3_error!(InternalError, "marshal service account replication policy failed: {:?}", err))?;
    Ok((
        policy,
        Some(SRSvcAccReplicationEnvelope {
            version: SERVICE_ACCOUNT_ENVELOPE_VERSION,
        }),
    ))
}

/// Read the credentials the IAM snapshot needs straight from the IAM store:
/// `list_users` deliberately strips secret keys and skips service accounts,
/// which is right for an admin listing and wrong for a peer snapshot (the
/// plan builder used to drop every user for lack of a secret, so a status
/// change or secret rotation committed while a peer was unreachable never
/// reached it — backlog#2289).
pub fn build_sr_iam_credentials(
    host: &'static dyn SiteReplicationHost,
) -> BoxFuture<'static, S3Result<SiteReplicationIamCredentials>> {
    Box::pin(async move {
        let raw = host.load_raw_iam_credentials().await?;
        let mut credentials = SiteReplicationIamCredentials {
            users: raw.users,
            service_accounts: Vec::with_capacity(raw.service_accounts.len()),
        };
        for account in raw.service_accounts {
            if account.access_key == SITE_REPLICATOR_SERVICE_ACCOUNT {
                continue;
            }
            let (session_policy, envelope) =
                encode_service_account_replication_policy(&account.claims, account.session_policy_json.as_deref())?;
            credentials.service_accounts.push(SiteReplicationServiceAccountSnapshot {
                create: SRSvcAccCreate {
                    parent: account.parent_user,
                    access_key: account.access_key,
                    secret_key: account.secret_key,
                    groups: account.groups,
                    claims: account.claims,
                    session_policy,
                    status: account.status,
                    name: account.name,
                    description: account.description,
                    expiration: account.expiration,
                    api_version: Some(SITE_REPL_API_VERSION.to_string()),
                },
                envelope,
                updated_at: account.updated_at,
            });
        }
        Ok(credentials)
    })
}

/// The bootstrap plan for peer delivery: `info` (secret-free) plus the IAM
/// credentials read at this moment.
pub fn build_site_replication_bootstrap_plan<'a>(
    host: &'static dyn SiteReplicationHost,
    info: &'a SRInfo,
) -> BoxFuture<'a, S3Result<SiteReplicationBootstrapPlan>> {
    Box::pin(async move {
        let credentials = build_sr_iam_credentials(host).await?;
        let plan = site_replication_bootstrap_plan(info, &credentials)?;
        warn_about_unreadable_buckets(&plan);
        Ok(plan)
    })
}

pub(crate) fn warn_about_unreadable_buckets(plan: &SiteReplicationBootstrapPlan) {
    if !plan.unreadable_buckets.is_empty() {
        warn!(
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
            event = EVENT_ADMIN_SITE_REPLICATION_STATE,
            result = "bucket_metadata_unreadable",
            bucket_count = plan.unreadable_buckets.len(),
            first_bucket = plan.unreadable_buckets.first().map(String::as_str),
            "site replication plan leaves out buckets"
        );
    }
}

pub fn site_replication_bootstrap_plan(
    info: &SRInfo,
    credentials: &SiteReplicationIamCredentials,
) -> S3Result<SiteReplicationBootstrapPlan> {
    let mut plan = SiteReplicationBootstrapPlan::default();
    let replicate_ilm_expiry = site_replication_info_replicates_ilm_expiry(info);

    for (name, policy) in &info.policies {
        plan.iam_items.push(SRIAMItem {
            r#type: "policy".to_string(),
            name: name.clone(),
            policy: policy.policy.clone(),
            updated_at: policy.updated_at,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        });
    }

    for (access_key, user) in &info.user_info_map {
        // Credentials come from the store snapshot; an inline `secret_key` on
        // the SRInfo entry (older callers, tests) is accepted as a fallback.
        // Users with neither (external / IdP identities) have nothing a peer
        // could install and are skipped.
        let credential = credentials.users.get(access_key);
        let Some(secret_key) = credential
            .map(|credential| credential.secret_key.clone())
            .or_else(|| user.secret_key.clone())
            .filter(|secret_key| !secret_key.is_empty())
        else {
            continue;
        };
        let status = credential
            .map(|credential| credential.status.clone())
            .unwrap_or_else(|| user.status.clone());
        let updated_at = credential.and_then(|credential| credential.updated_at).or(user.updated_at);
        plan.iam_items.push(SRIAMItem {
            r#type: "iam-user".to_string(),
            iam_user: Some(rustfs_madmin::SRIAMUser {
                access_key: access_key.clone(),
                is_delete_req: false,
                user_req: Some(AddOrUpdateUserReq {
                    secret_key,
                    // Policy mappings follow the identities and carry their own timestamps.
                    policy: None,
                    status,
                }),
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
            }),
            updated_at,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        });
    }

    // Service accounts follow their parents: the receiver creates a missing
    // account under `parent` and updates an existing one (secret, status,
    // session policy), so a rotation or disable committed during an outage
    // converges through the same snapshot as users do.
    for account in &credentials.service_accounts {
        plan.iam_items.push(SRIAMItem {
            r#type: "service-account".to_string(),
            svc_acc_change: Some(SRSvcAccChange {
                create: Some(account.create.clone()),
                oidc_service_account_envelope: account.envelope.clone(),
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
                ..Default::default()
            }),
            updated_at: account.updated_at,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        });
    }

    for (name, desc) in &info.group_desc_map {
        plan.iam_items.push(SRIAMItem {
            r#type: "group-info".to_string(),
            group_info: Some(SRGroupInfo {
                update_req: GroupAddRemove {
                    group: if desc.name.is_empty() {
                        name.clone()
                    } else {
                        desc.name.clone()
                    },
                    members: desc.members.clone(),
                    status: group_status_from_desc(&desc.status),
                    is_remove: false,
                },
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
            }),
            updated_at: desc.updated_at,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        });
    }

    for mapping in info.user_policies.values().chain(info.group_policies.values()) {
        plan.iam_items.push(SRIAMItem {
            r#type: "policy-mapping".to_string(),
            policy_mapping: Some(mapping.clone()),
            updated_at: mapping.updated_at,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        });
    }

    for bucket in info.buckets.values() {
        if bucket.metadata_unreadable {
            // Not even its creation: whether the bucket has object lock is in the metadata.
            plan.unreadable_buckets.insert(bucket.bucket.clone());
            continue;
        }
        plan.bucket_make_ops.push(bootstrap_bucket_make_op_path(bucket));
        append_bootstrap_bucket_items(&mut plan, bucket, replicate_ilm_expiry)?;
        plan.bucket_configure_ops
            .push(bootstrap_bucket_op_path(&bucket.bucket, "configure-replication"));
    }

    Ok(plan)
}

/// Build only the two bucket operations needed by the lightweight retry
/// drain. The full bootstrap plan scans every bucket and IAM record; doing
/// that on a 30-second recovery cadence would make lifecycle admission scale
/// with the whole site instead of the one queued bucket.
pub fn site_replication_bucket_retry_plan_for(
    bucket: &SRBucketInfo,
    replicate_ilm_expiry: bool,
) -> S3Result<SiteReplicationBootstrapPlan> {
    let mut plan = SiteReplicationBootstrapPlan {
        bucket_make_ops: vec![bootstrap_bucket_make_op_path(bucket)],
        bucket_configure_ops: vec![bootstrap_bucket_op_path(
            &bucket.bucket,
            SITE_REPLICATION_BUCKET_OP_CONFIGURE_REPLICATION,
        )],
        ..Default::default()
    };
    append_bootstrap_bucket_items(&mut plan, bucket, replicate_ilm_expiry)?;
    Ok(plan)
}

pub fn site_replication_bucket_retry_plan_from_info(
    bucket: &SRBucketInfo,
    replicate_ilm_expiry: bool,
) -> S3Result<SiteReplicationBootstrapPlan> {
    let mut plan = site_replication_bucket_retry_plan_for(bucket, replicate_ilm_expiry)?;
    // Omit only metadata the make/configure operations can reproduce exactly.
    // Non-default versioning fields and operator-authored replication rules
    // remain in the plan; their extra request cost intentionally defers the
    // event to the complete drain when the lightweight budget is too small.
    plan.bucket_items.retain(|item| !retry_bucket_metadata_is_redundant(item));
    Ok(plan)
}

fn retry_bucket_metadata_is_redundant(item: &SRBucketMeta) -> bool {
    match item.r#type.as_str() {
        "version-config" => item.versioning.as_deref().is_some_and(|raw| {
            deserialize::<VersioningConfiguration>(&decode_bucket_meta_wire_value(raw)).is_ok_and(|config| {
                config
                    == VersioningConfiguration {
                        status: Some("Enabled".to_owned()),
                        ..Default::default()
                    }
            })
        }),
        "replication-config" => item.replication_config.as_deref().is_some_and(|raw| {
            deserialize::<PersistedReplicationConfiguration>(&decode_bucket_meta_wire_value(raw))
                .is_ok_and(|config| config.role.trim().is_empty() && config.rules.iter().all(is_derived_site_replication_rule))
        }),
        // `Some("")` is the in-memory sentinel used when the bucket is lock
        // enabled but has no object-lock configuration body. The make query
        // carries lockEnabled=true; sending an empty metadata body is neither
        // useful nor parseable.
        "object-lock-config" => item.object_lock_config.as_deref() == Some(""),
        _ => false,
    }
}

pub fn site_replication_bucket_retry_plan<'a>(
    host: &'static dyn SiteReplicationHost,
    bucket: &'a str,
    replicate_ilm_expiry: bool,
) -> BoxFuture<'a, S3Result<SiteReplicationBootstrapPlan>> {
    Box::pin(async move {
        let Some(bucket_info) = site_replication_bucket_info(host, bucket).await? else {
            return Ok(SiteReplicationBootstrapPlan::default());
        };
        site_replication_bucket_retry_plan_from_info(&bucket_info, replicate_ilm_expiry)
    })
}

pub(crate) async fn site_replication_bucket_info(
    host: &'static dyn SiteReplicationHost,
    bucket: &str,
) -> S3Result<Option<SRBucketInfo>> {
    let Some(bucket_info) = host.get_bucket_info(bucket).await? else {
        return Ok(None);
    };
    let lock_enabled = bucket_info.object_locking;
    let metadata = host.get_bucket_metadata(bucket).await?;
    let mut bucket_info = SRBucketInfo {
        bucket: bucket.to_string(),
        created_at: bucket_info.created,
        location: host.current_region().unwrap_or_default(),
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
        ..Default::default()
    };
    populate_sr_bucket_info_from_metadata(host, &mut bucket_info, &metadata).await;
    if lock_enabled && bucket_info.object_lock_config.is_none() {
        bucket_info.object_lock_config = Some(String::new());
    }
    Ok(Some(bucket_info))
}

pub fn site_replication_make_bucket_hook<'a>(
    host: &'static dyn SiteReplicationHost,
    bucket: &'a str,
    lock_enabled: bool,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let _bucket_op_guard = SITE_REPLICATION_BUCKET_OP_LOCK.read().await;
        let runtime = {
            // The bucket-op lock is what orders this against add/remove. The
            // state is only read here (through the runtime snapshot), and the
            // bucket setup below writes bucket metadata, never the state object —
            // holding the state transaction across it would put local metadata
            // IO inside a distributed lock for nothing.
            let Some(runtime) = runtime_site_replication_targets(host).await? else {
                return Ok(());
            };

            ensure_site_replication_bucket_versioning(host, bucket).await?;
            ensure_site_replication_bucket_setup_with_runtime(host, bucket, &runtime).await?;
            runtime
        };

        broadcast_site_replication_make_bucket(host, bucket, lock_enabled, Some(&runtime), None).await
    })
}

pub fn broadcast_site_replication_json_using_runtime<'a, T: Serialize + Sync>(
    host: &'static dyn SiteReplicationHost,
    runtime: Option<&'a SiteReplicationRuntime>,
    path: &'a str,
    body: &'a T,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        match runtime {
            Some(runtime) => broadcast_site_replication_json_with_runtime(host, runtime, path, body).await,
            None => broadcast_site_replication_json(host, path, body).await,
        }
    })
}

pub fn broadcast_site_replication_make_bucket<'a>(
    host: &'static dyn SiteReplicationHost,
    bucket: &'a str,
    lock_enabled: bool,
    runtime: Option<&'a SiteReplicationRuntime>,
    bootstrap_token: Option<&'a str>,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let bucket_info = host
            .get_bucket_info(bucket)
            .await?
            .ok_or_else(|| s3_error!(NoSuchBucket, "bucket not found: {bucket}"))?;
        let created_at = bucket_info
            .created
            .unwrap_or_else(OffsetDateTime::now_utc)
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap_or_default();

        let path = make_with_versioning_bucket_op_path(bucket, Some(&created_at), lock_enabled);
        let path = if let Some(token) = bootstrap_token {
            with_site_replication_bootstrap_token(&path, token)
        } else {
            path
        };
        // Both steps run to completion on their own: the broadcast attempts every
        // peer and reports the first failure (backlog#2293), so stopping here on
        // that error would skip `configure-replication` for the peers whose
        // `make` just succeeded — and nothing records a retry for that gap. The
        // failed peer's retry events cover both steps independently.
        let make_result = broadcast_site_replication_json_using_runtime(host, runtime, &path, &serde_json::json!({})).await;

        let configure_path = bootstrap_bucket_op_path(bucket, "configure-replication");
        let configure_path = if let Some(token) = bootstrap_token {
            with_site_replication_bootstrap_token(&configure_path, token)
        } else {
            configure_path
        };
        let configure_result =
            broadcast_site_replication_json_using_runtime(host, runtime, &configure_path, &serde_json::json!({})).await;
        make_result.and(configure_result)
    })
}

const SITE_REPLICATION_DELETE_INTENT_PENDING: &str =
    "bucket deletion reserved; local completion and peer delivery are not yet known";

#[derive(Clone)]
struct SiteReplicationDeleteBucketReservation {
    peer: PeerInfo,
    previous: Option<SiteReplicationRetryEvent>,
    observed: SiteReplicationRetryEvent,
}

pub struct SiteReplicationDeleteBucketIntent {
    path: String,
    reservations: Vec<SiteReplicationDeleteBucketReservation>,
    displaced: Vec<SiteReplicationRetryEvent>,
}

/// `deletedAt` keeps a delete that arrives late off a bucket that was created again since.
pub(crate) fn site_replication_delete_bucket_path(bucket: &str, force_delete: bool, deleted_at: OffsetDateTime) -> String {
    let operation = if force_delete {
        "force-delete-bucket"
    } else {
        SITE_REPLICATION_BUCKET_OP_DELETE
    };
    let mut query = form_urlencoded::Serializer::new(String::new());
    query.append_pair("bucket", bucket).append_pair("operation", operation);
    if let Ok(deleted_at) = deleted_at.format(&time::format_description::well_known::Rfc3339) {
        query.append_pair("deletedAt", &deleted_at);
    }
    format!("{SITE_REPLICATION_PEER_BUCKET_OPS_PATH}?{}", query.finish())
}

/// Drops what `peers` still miss of earlier deletions of the bucket at `path`, which has been deleted again now: the
/// later deletion covers them. A bucket that is made and deleted again and again would fill the queue otherwise.
pub(crate) fn drop_covered_bucket_deletions(state: &mut SiteReplicationState, path: &str, peers: &[PeerInfo]) -> bool {
    let parts = |path: &str| -> (String, Option<OffsetDateTime>) {
        let deleted_at = path.split_once('?').and_then(|(_, query)| {
            let (_, value) = form_urlencoded::parse(query.as_bytes()).find(|(name, _)| name == "deletedAt")?;
            OffsetDateTime::parse(&value, &time::format_description::well_known::Rfc3339).ok()
        });
        (path.split("&deletedAt=").next().unwrap_or(path).to_owned(), deleted_at)
    };
    let (deletion, deleted_at) = parts(path);
    let before = state.retry_queue.len();
    state.retry_queue.retain(|event| {
        let (other, earlier) = parts(&event.path);
        let owed = peers.iter().any(|peer| retry_event_matches(event, peer, &event.path));
        !(owed && other == deletion && earlier < deleted_at)
    });
    state.retry_queue.len() != before
}

/// Reserve every destructive peer delivery before the local namespace is
/// changed. The state transaction either persists the complete set or writes
/// nothing, so a full/unreadable queue fails the S3 delete closed.
pub fn prepare_site_replication_delete_bucket<'a>(
    host: &'static dyn SiteReplicationHost,
    bucket: &'a str,
    force_delete: bool,
) -> BoxFuture<'a, S3Result<Option<SiteReplicationDeleteBucketIntent>>> {
    Box::pin(async move {
        // Never earlier than the creation: that time may come from another site's clock.
        let created = host
            .get_bucket_info(bucket)
            .await
            .ok()
            .flatten()
            .and_then(|info| info.created);
        let deleted_at = OffsetDateTime::now_utc().max(created.unwrap_or(OffsetDateTime::UNIX_EPOCH));
        let path = site_replication_delete_bucket_path(bucket, force_delete, deleted_at);
        let reservation_path = path.clone();
        update_site_replication_state_when_changed(host, move |state| {
            if !state.enabled() {
                return Ok(StateCommit::Unchanged(None));
            }
            let local_peer = current_local_runtime_peer(host, state);
            let peers = state
                .peers
                .values()
                .filter(|peer| {
                    peer.deployment_id != local_peer.deployment_id
                        && !same_identity_endpoint(&peer.endpoint, &local_peer.endpoint)
                })
                .cloned()
                .collect::<Vec<_>>();
            if peers.is_empty() {
                return Ok(StateCommit::Unchanged(None));
            }

            let mut reservations = Vec::with_capacity(peers.len());
            let mut displaced = Vec::new();
            for peer in peers {
                let previous = state
                    .retry_queue
                    .iter()
                    .find(|event| retry_event_matches(event, &peer, &reservation_path))
                    .cloned();
                displaced.extend(upsert_site_replication_retry_event(
                    &mut state.retry_queue,
                    &peer,
                    &reservation_path,
                    SITE_REPLICATION_DELETE_INTENT_PENDING,
                    None,
                )?);
                let observed = state
                    .retry_queue
                    .iter()
                    .find(|event| retry_event_matches(event, &peer, &reservation_path))
                    .cloned()
                    .ok_or_else(|| {
                        S3Error::with_message(
                            S3ErrorCode::InternalError,
                            "site replication delete reservation disappeared before commit".to_string(),
                        )
                    })?;
                reservations.push(SiteReplicationDeleteBucketReservation {
                    peer,
                    previous,
                    observed,
                });
            }
            Ok(StateCommit::Changed(Some(SiteReplicationDeleteBucketIntent {
                path: reservation_path,
                reservations,
                displaced,
            })))
        })
        .await
    })
}

/// Roll back a reservation when the local storage delete definitively failed.
/// A concurrently revised reservation is preserved; it belongs to a newer
/// observation and this operation has no authority to settle it.
pub fn cancel_site_replication_delete_bucket(
    host: &'static dyn SiteReplicationHost,
    intent: SiteReplicationDeleteBucketIntent,
) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let path = intent.path.clone();
        let result = update_site_replication_state_when_changed(host, move |state| {
            let mut changed = false;
            for reservation in intent.reservations {
                let Some(index) = state.retry_queue.iter().position(|event| {
                    retry_event_matches(event, &reservation.peer, &reservation.observed.path)
                        && event.id == reservation.observed.id
                        && event.updated_at == reservation.observed.updated_at
                }) else {
                    continue;
                };
                if let Some(previous) = reservation.previous {
                    state.retry_queue[index] = previous;
                } else {
                    state.retry_queue.remove(index);
                }
                changed = true;
            }

            let mut restored_all = true;
            for displaced in intent.displaced {
                let duplicate = state.retry_queue.iter().any(|event| {
                    event.id == displaced.id
                        || (event.peer_deployment_id == displaced.peer_deployment_id && event.path == displaced.path)
                });
                if duplicate {
                    continue;
                }
                if state.retry_queue.len() >= SITE_REPLICATION_RETRY_QUEUE_LIMIT {
                    restored_all = false;
                    continue;
                }
                state.retry_queue.push(displaced);
                changed = true;
            }
            Ok(if changed {
                StateCommit::Changed(restored_all)
            } else {
                StateCommit::Unchanged(restored_all)
            })
        })
        .await;

        match result {
            Ok(true) => {}
            Ok(false) => warn!(
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                path,
                result = "delete_intent_cancel_incomplete",
                "admin site replication state"
            ),
            Err(err) => warn!(
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                path,
                result = "delete_intent_cancel_failed",
                error = ?err,
                "admin site replication state"
            ),
        }
    })
}

pub(crate) async fn broadcast_site_replication_delete_bucket(
    host: &'static dyn SiteReplicationHost,
    intent: &SiteReplicationDeleteBucketIntent,
) -> S3Result<()> {
    let sends = intent.reservations.iter().cloned().map(|reservation| {
        let request_path = intent.path.clone();
        async move {
            let fallback_peer = reservation.peer.clone();
            let observed = reservation.observed.clone();
            let recorded_path = request_path.clone();
            let delivery = with_site_replication_state_read_lock(host, move |state| async move {
                let Some(current_peer) = state.peers.get(&fallback_peer.deployment_id).cloned() else {
                    return Ok(None);
                };
                let service_account_secret_key =
                    match site_replicator_service_account_secret(host, &state.service_account_access_key).await {
                        Ok(secret) => secret,
                        Err(err) => {
                            let Some(secret) = legacy_site_replicator_state_secret(&state) else {
                                return Err(err);
                            };
                            warn!(
                                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                                component = LOG_COMPONENT_ADMIN,
                                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                                result = "legacy_state_service_account_secret_fallback",
                                error = ?err,
                                "admin site replication state"
                            );
                            secret
                        }
                    };
                let wire_path = bucket_op_wire_path(host, &state, &recorded_path);
                Ok(Some((
                    current_peer,
                    wire_path,
                    state.service_account_access_key.clone(),
                    service_account_secret_key,
                )))
            })
            .await;
            // The request runs without the state lock: a peer that does not answer would keep every
            // other failure of this site from being recorded meanwhile. This site can leave the group
            // before the request arrives; the peer refuses it then by the origin in the path.
            let delivery = match delivery {
                Ok(Some((current_peer, wire_path, access_key, secret_key))) => {
                    let result = async {
                        let transport = PeerTransport::for_runtime_peer(host, &current_peer).await?;
                        PeerAdminRequest::put(host, &transport.connection, &wire_path, &access_key)
                            .with_client(&transport.client)
                            .send(&secret_key, &serde_json::json!({}))
                            .await
                    }
                    .await;
                    Ok(Some((current_peer, result)))
                }
                Ok(None) => Ok(None),
                Err(err) => Err(err),
            };
            match delivery {
                Ok(Some((current_peer, Ok(_)))) => {
                    dequeue_observed_site_replication_retry_event(host, &current_peer, &observed).await;
                    None
                }
                Ok(Some((current_peer, Err(err)))) => {
                    // The drain replays a plain delete, which cannot remove
                    // objects. A forced one stays operator-visible: the peer
                    // may have accepted objects since.
                    enqueue_site_replication_retry_event(host, &current_peer, &request_path, &err).await;
                    Some(err)
                }
                Ok(None) => {
                    dequeue_observed_site_replication_retry_event(host, &reservation.peer, &observed).await;
                    None
                }
                Err(err) => {
                    enqueue_site_replication_retry_event(host, &reservation.peer, &request_path, &err).await;
                    Some(err)
                }
            }
        }
    });
    futures::future::join_all(sends)
        .await
        .into_iter()
        .flatten()
        .next()
        .map_or(Ok(()), Err)
}

pub async fn commit_site_replication_delete_bucket(
    host: &'static dyn SiteReplicationHost,
    intent: &SiteReplicationDeleteBucketIntent,
) -> S3Result<()> {
    let _bucket_op_guard = SITE_REPLICATION_BUCKET_OP_LOCK.read().await;
    if !host.is_storage_ready() {
        return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
    }
    let retry_peers = intent
        .reservations
        .iter()
        .map(|reservation| reservation.peer.clone())
        .collect::<Vec<_>>();
    let retry_path = intent.path.clone();
    let (path, peers) = (retry_path.clone(), retry_peers.clone());
    // They are replayed for nothing if this fails.
    let _ = update_site_replication_state_when_changed(host, move |state| {
        Ok(if drop_covered_bucket_deletions(state, &path, &peers) {
            StateCommit::Changed(())
        } else {
            StateCommit::Unchanged(())
        })
    })
    .await;
    let delivery_intent = SiteReplicationDeleteBucketIntent {
        path: intent.path.clone(),
        reservations: intent.reservations.clone(),
        displaced: Vec::new(),
    };
    // Shared: a repair or a retry pass must not create the bucket again from an older snapshot, but
    // other deletes can go on while a peer keeps this one waiting.
    let op: ConfigReadLockOp = Box::new(move |_read_tx| {
        async move {
            broadcast_site_replication_delete_bucket(host, &delivery_intent).await?;
            Ok(Box::new(()) as BoxedAny)
        }
        .boxed()
    });
    match host
        .with_config_read_lock(SITE_REPLICATION_REPAIR_EXECUTION_LOCK_PATH.to_string(), op)
        .await
    {
        Ok(result) => result.map(|_| ()),
        Err(ConfigLockError::NotInit) => Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string())),
        Err(ConfigLockError::Storage { s3_error: err, .. }) => {
            for peer in &retry_peers {
                enqueue_site_replication_retry_event(host, peer, &retry_path, &err).await;
            }
            Err(err)
        }
    }
}

pub fn site_replication_bucket_meta_hook(
    host: &'static dyn SiteReplicationHost,
    mut item: SRBucketMeta,
) -> BoxFuture<'static, S3Result<()>> {
    Box::pin(async move {
        let Some(runtime) = runtime_site_replication_targets(host).await? else {
            return Ok(());
        };
        if item.r#type == "lc-config" && !site_replication_state_replicates_ilm_expiry(&runtime.state) {
            return Ok(());
        }
        if item.r#type == "lc-config" {
            // Only the expiry subset travels (MinIO peers install incoming rules
            // verbatim, so transition rules must never leave this site). An empty
            // subset becomes a delete, which the receiver merges with the empty
            // set — local transition rules there survive.
            item.expiry_lc_config = item
                .expiry_lc_config
                .and_then(|raw| lifecycle_expiry_subset_xml(raw.as_bytes()))
                .map(|data| String::from_utf8_lossy(&data).into_owned());
        }
        broadcast_site_replication_json_with_runtime(
            host,
            &runtime,
            "/rustfs/admin/peer/v5/siteReplication/bucketMetadata",
            &encode_bucket_meta_wire_item(item),
        )
        .await
    })
}

/// Broadcast one IAM change to every peer. Unlike the generic JSON broadcast
/// this attempts ALL peers instead of failing fast, and books every failure —
/// transport construction included — through the deletion-aware recorder: a
/// deletion body that failed to reach a peer must be persisted for the retry
/// drain, or the peer keeps the deleted entity forever (backlog#2071).
pub fn site_replication_iam_change_hook(
    host: &'static dyn SiteReplicationHost,
    item: SRIAMItem,
) -> BoxFuture<'static, S3Result<()>> {
    Box::pin(async move {
        let Some(runtime) = runtime_site_replication_targets(host).await? else {
            return Ok(());
        };
        // A local revoke must out-rank a stale grant a peer delivers later, so its
        // mark is committed before the broadcast (backlog#2291). The broadcast
        // still goes out when the mark cannot be persisted: the peers' own records
        // remain the primary gate, the mark only covers the deleted case.
        if let Err(err) = record_iam_deletion_marks_for_item(host, &item).await {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                item_type = %item.r#type,
                result = "iam_deletion_mark_not_recorded",
                error = ?err,
                "failed to record local IAM deletion mark before broadcast"
            );
        }
        let mut first_error: Option<S3Error> = None;
        for peer in runtime.state.peers.values() {
            if peer.deployment_id == runtime.local_peer.deployment_id
                || same_identity_endpoint(&peer.endpoint, &runtime.local_peer.endpoint)
            {
                continue;
            }
            let sent = async {
                let transport = PeerTransport::for_runtime_peer(host, peer).await?;
                PeerAdminRequest::put(
                    host,
                    &transport.connection,
                    SITE_REPLICATION_PEER_IAM_ITEM_WIRE_PATH,
                    &runtime.state.service_account_access_key,
                )
                .with_client(&transport.client)
                .send(&runtime.service_account_secret_key, &item)
                .await
            }
            .await;
            match sent {
                Ok(_) => dequeue_site_replication_retry_event(host, peer, SITE_REPLICATION_PEER_IAM_ITEM_WIRE_PATH).await,
                Err(err) => {
                    record_failed_site_replication_iam_delivery(host, peer, &item, &err).await;
                    first_error.get_or_insert(err);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    })
}

pub fn raw_config_to_string(raw: &[u8]) -> Option<String> {
    if raw.is_empty() {
        return None;
    }
    String::from_utf8(raw.to_vec()).ok()
}

pub fn raw_config_to_base64(raw: &[u8]) -> Option<String> {
    (!raw.is_empty()).then(|| BASE64_STANDARD.encode_to_string(raw))
}

pub fn encode_bucket_meta_wire_value(value: Option<String>) -> Option<String> {
    value.map(|raw| BASE64_STANDARD.encode_to_string(raw.as_bytes()))
}

pub fn encode_bucket_meta_wire_item(mut item: SRBucketMeta) -> SRBucketMeta {
    item.policy = item.policy.map(compatible_bucket_policy);
    item.versioning = encode_bucket_meta_wire_value(item.versioning);
    item.tags = encode_bucket_meta_wire_value(item.tags);
    item.object_lock_config = encode_bucket_meta_wire_value(item.object_lock_config);
    item.sse_config = encode_bucket_meta_wire_value(item.sse_config);
    item.replication_config = encode_bucket_meta_wire_value(item.replication_config);
    item.expiry_lc_config = encode_bucket_meta_wire_value(item.expiry_lc_config);
    item.cors = encode_bucket_meta_wire_value(item.cors);
    item
}

pub fn decode_bucket_meta_wire_value(raw: &str) -> Vec<u8> {
    BASE64_STANDARD
        .decode_to_vec(raw.as_bytes())
        .ok()
        .filter(|decoded| std::str::from_utf8(decoded).is_ok())
        .unwrap_or_else(|| raw.as_bytes().to_vec())
}

pub fn decode_bucket_meta_wire_option(value: Option<String>) -> Option<Vec<u8>> {
    value.map(|raw| decode_bucket_meta_wire_value(&raw))
}

pub fn maybe_time(value: OffsetDateTime) -> Option<OffsetDateTime> {
    (value != OffsetDateTime::UNIX_EPOCH).then_some(value)
}

fn populate_sr_bucket_info_from_metadata<'a>(
    host: &'static dyn SiteReplicationHost,
    entry: &'a mut SRBucketInfo,
    metadata: &'a BucketMetadataSnapshot,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        entry.policy = raw_config_to_string(&metadata.policy_config_json)
            .and_then(|raw| serde_json::from_str(&raw).ok())
            .map(compatible_bucket_policy);
        entry.versioning = raw_config_to_base64(&metadata.versioning_config_xml);
        entry.tags = raw_config_to_base64(&metadata.tagging_config_xml);
        entry.object_lock_config = raw_config_to_base64(&metadata.object_lock_config_xml);
        entry.sse_config = raw_config_to_base64(&metadata.encryption_config_xml);
        entry.replication_config = raw_config_to_base64(&metadata.replication_config_xml);
        entry.quota_config = raw_config_to_base64(&metadata.quota_config_json);
        // Expiry subset only: this entry feeds both the bootstrap/repair plan
        // (peers must not receive transition rules) and cross-site consistency
        // views (transition rules are site-local and would read as false
        // mismatches). A deleted expiry state is a `None` value with the
        // deletion's axis so repair can converge peers that missed the live
        // delete.
        let expiry_statement = lifecycle_expiry_statement(metadata);
        entry.expiry_lc_config = expiry_statement.as_ref().and_then(|(subset, _)| subset.clone());
        entry.cors_config = raw_config_to_base64(&metadata.cors_config_xml);
        entry.policy_updated_at = maybe_time(metadata.policy_config_updated_at);
        entry.tag_config_updated_at = maybe_time(metadata.tagging_config_updated_at);
        entry.object_lock_config_updated_at = maybe_time(metadata.object_lock_config_updated_at);
        entry.sse_config_updated_at = maybe_time(metadata.encryption_config_updated_at);
        entry.versioning_config_updated_at = maybe_time(metadata.versioning_config_updated_at);
        entry.replication_config_updated_at = maybe_time(metadata.replication_config_updated_at);
        entry.quota_config_updated_at = maybe_time(metadata.quota_config_updated_at);
        // The expiry axis, not the whole-config write time: local transition-only
        // edits inflate the latter, and a repair item stamped with it could
        // out-rank a newer real expiry edit on a third site.
        entry.expiry_lc_config_updated_at = expiry_statement.map(|(_, axis)| axis);
        entry.cors_config_updated_at = maybe_time(metadata.cors_config_updated_at);
        entry.removed_configs = removed_bucket_configs(metadata);
        entry.replication_targets_online =
            Some(site_replication_targets_online(host, &entry.bucket, &metadata.replication_config_xml).await);
    })
}

/// Site identity and peer state without loading bucket or IAM inventories.
pub fn build_sr_peer_state_info(state: &SiteReplicationState, local_peer: &PeerInfo) -> SRInfo {
    SRInfo {
        enabled: state.enabled(),
        name: local_peer.name.clone(),
        deployment_id: local_peer.deployment_id.clone(),
        state: SRStateInfo {
            name: local_peer.name.clone(),
            peers: state.peers.clone(),
            updated_at: state.updated_at,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        },
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
        ..Default::default()
    }
}

pub fn build_sr_info<'a>(
    host: &'static dyn SiteReplicationHost,
    state: &'a SiteReplicationState,
    local_peer: &'a PeerInfo,
) -> BoxFuture<'a, S3Result<SRInfo>> {
    Box::pin(async move {
        let mut info = build_sr_peer_state_info(state, local_peer);
        let buckets = host.list_buckets().await?;
        for bucket in buckets {
            let metadata = host.get_bucket_metadata(&bucket.name).await.ok();
            let mut entry = SRBucketInfo {
                bucket: bucket.name.clone(),
                created_at: bucket.created,
                location: host.current_region().unwrap_or_default(),
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
                ..Default::default()
            };

            match metadata {
                Some(metadata) => populate_sr_bucket_info_from_metadata(host, &mut entry, &metadata).await,
                None => entry.metadata_unreadable = true,
            }

            info.buckets.insert(bucket.name, entry);
        }

        if let Some(iam) = host.load_iam_info_snapshot().await? {
            info.policies = iam.policies;
            info.user_info_map = iam.user_info_map;
            info.group_desc_map = iam.group_desc_map;
            info.user_policies = iam.user_policies;
            info.group_policies = iam.group_policies;
        }

        for (name, bucket_info) in &info.buckets {
            if let Some(raw) = bucket_info
                .replication_config
                .as_ref()
                .and_then(|value| serde_json::from_str::<Value>(value).ok())
            {
                info.replication_cfg.insert(name.clone(), raw);
            }
        }

        Ok(info)
    })
}

/// The canonical origin of a bucket target. An explicit `http://`/`https://`
/// prefix on `endpoint` (a target stored before endpoints were normalized to
/// `host[:port]`) decides the scheme, as it does for the target's client;
/// otherwise `secure` does.
pub fn bucket_target_endpoint_parts(secure: bool, endpoint: &str) -> String {
    let endpoint = endpoint.trim();
    if crate::identity::has_http_scheme(endpoint) {
        return canonical_endpoint(endpoint);
    }
    let scheme = if secure { "https" } else { "http" };
    canonical_endpoint(&format!("{scheme}://{endpoint}"))
}

pub fn bucket_target_endpoint(target: &SiteBucketTarget) -> String {
    bucket_target_endpoint_parts(target.secure, &target.endpoint)
}

pub fn bucket_target_matches_peer_parts(deployment_id: &str, secure: bool, endpoint: &str, peer: &PeerInfo) -> bool {
    if !deployment_id.is_empty() {
        return deployment_id == peer.deployment_id;
    }
    bucket_target_endpoint_parts(secure, endpoint) == canonical_endpoint(&peer.endpoint)
}

pub fn bucket_target_matches_peer(target: &SiteBucketTarget, peer: &PeerInfo) -> bool {
    bucket_target_matches_peer_parts(&target.deployment_id, target.secure, &target.endpoint, peer)
}

pub fn site_replication_target_arns_by_peer(
    bucket: &str,
    config: Option<&PersistedReplicationConfiguration>,
) -> HashMap<String, String> {
    let mut arns_by_peer = HashMap::new();
    let Some(config) = config else {
        return arns_by_peer;
    };

    let mut configured_arns = Vec::new();
    let role_arn = config.role.trim();
    if !role_arn.is_empty() && role_arn.parse::<SiteTargetArn>().is_ok_and(|parsed| parsed.bucket == bucket) {
        configured_arns.push(role_arn.to_string());
    }
    for rule in config.rules.iter().filter(|rule| is_derived_site_replication_rule(rule)) {
        let arn = rule.destination.bucket.trim();
        if !arn.is_empty() && arn.parse::<SiteTargetArn>().is_ok_and(|parsed| parsed.bucket == bucket) {
            configured_arns.push(arn.to_string());
        }
    }

    for arn in configured_arns {
        if let Some(deployment_id) = replication_target_arn_deployment_id(&arn) {
            arns_by_peer.entry(deployment_id).or_insert(arn);
        }
    }

    arns_by_peer
}

pub fn site_replication_bucket_target_for_peer(
    host: &dyn SiteReplicationHost,
    bucket: &str,
    state: &SiteReplicationState,
    peer: &PeerInfo,
    service_account_secret_key: &str,
    arn_override: Option<String>,
) -> S3Result<Option<SiteBucketTarget>> {
    if state.service_account_access_key.is_empty() || service_account_secret_key.is_empty() {
        return Ok(None);
    }

    let parsed = Url::parse(&peer.endpoint)
        .ok()
        .or_else(|| Url::parse(&format!("http://{}", peer.endpoint.trim())).ok())
        .ok_or_else(|| S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid peer endpoint: {}", peer.endpoint)))?;
    let host_str = parsed.host_str().ok_or_else(|| {
        S3Error::with_message(S3ErrorCode::InvalidRequest, format!("peer endpoint missing host: {}", peer.endpoint))
    })?;
    // `Url::port` is `None` for a scheme-default port; keep it implicit so the signed host
    // matches the Host/:authority the client sends.
    let endpoint = match parsed.port() {
        Some(port) => format!("{host_str}:{port}"),
        None => host_str.to_string(),
    };
    let region = host
        .current_region()
        .filter(|region| !region.is_empty())
        .unwrap_or_else(|| "us-east-1".to_string());
    let arn = arn_override.unwrap_or_else(|| {
        SiteTargetArn::new(
            SiteBucketTargetType::ReplicationService,
            peer.deployment_id.clone(),
            String::new(),
            bucket.to_string(),
        )
        .to_string()
    });

    Ok(Some(SiteBucketTarget {
        source_bucket: bucket.to_string(),
        endpoint,
        credentials: Some(SiteTargetCredentials {
            access_key: state.service_account_access_key.clone(),
            secret_key: service_account_secret_key.to_string(),
            session_token: None,
            expiration: None,
        }),
        target_bucket: bucket.to_string(),
        secure: parsed.scheme().eq_ignore_ascii_case("https"),
        arn,
        region,
        target_type: SiteBucketTargetType::ReplicationService,
        deployment_id: peer.deployment_id.clone(),
        skip_tls_verify: peer.skip_tls_verify,
        ca_cert_pem: peer.ca_cert_pem.clone(),
        ..Default::default()
    }))
}

pub fn reconcile_site_replication_bucket_targets(
    host: &dyn SiteReplicationHost,
    existing: SiteBucketTargets,
    bucket: &str,
    state: &SiteReplicationState,
    local_peer: &PeerInfo,
    config: Option<&PersistedReplicationConfiguration>,
    service_account_secret_key: &str,
) -> S3Result<SiteBucketTargets> {
    if !state.enabled() || state.service_account_access_key.is_empty() || service_account_secret_key.is_empty() {
        return Ok(existing);
    }

    let configured_arns = site_replication_target_arns_by_peer(bucket, config);
    let mut targets = existing.targets;

    for peer in state.peers.values() {
        if peer.deployment_id == local_peer.deployment_id || same_identity_endpoint(&peer.endpoint, &local_peer.endpoint) {
            continue;
        }

        let Some(mut target) = site_replication_bucket_target_for_peer(
            host,
            bucket,
            state,
            peer,
            service_account_secret_key,
            configured_arns.get(&peer.deployment_id).cloned(),
        )?
        else {
            continue;
        };

        // Only a target this pass itself derived earlier is updated in place:
        // the same ARN, or the same peer under an older ARN shape (legacy
        // `arn:rustfs:` / regional) recognisable by the site-replication
        // service account and the same-name target bucket. An operator's
        // bucket-level target that happens to point at the peer (different
        // target bucket and credentials) is left alone and the site target
        // is added next to it; replacing it silently orphaned the operator's
        // replication rule (rustfs/backlog#2489, MinIO `getRemoteARN` parity).
        if let Some(index) = targets.iter().position(|existing| {
            existing.target_type == SiteBucketTargetType::ReplicationService
                && (existing.arn == target.arn || is_site_replication_owned_target(existing, &target, peer, state))
        }) {
            let existing = targets[index].clone();
            target.path = existing.path;
            target.region = existing.region;
            target.bandwidth_limit = existing.bandwidth_limit;
            target.replication_sync = existing.replication_sync;
            target.storage_class = existing.storage_class;
            target.health_check_duration = existing.health_check_duration;
            target.disable_proxy = existing.disable_proxy;
            target.reset_before_date = existing.reset_before_date;
            target.reset_id = existing.reset_id;
            target.total_downtime = existing.total_downtime;
            target.last_online = existing.last_online;
            target.online = existing.online;
            target.latency = existing.latency;
            target.edge = existing.edge;
            target.edge_sync_before_expiry = existing.edge_sync_before_expiry;
            target.offline_count = existing.offline_count;
            targets[index] = target;
        } else {
            targets.push(target);
        }
    }

    Ok(SiteBucketTargets { targets })
}

/// A stored target that site replication derived for `peer` under an older
/// ARN shape: it names the same-name target bucket and carries the site
/// replication service account. Operator targets never match — their target
/// bucket or credentials differ — so reconciliation cannot take them over.
fn is_site_replication_owned_target(
    existing: &SiteBucketTarget,
    derived: &SiteBucketTarget,
    peer: &PeerInfo,
    state: &SiteReplicationState,
) -> bool {
    bucket_target_matches_peer(existing, peer)
        && existing.target_bucket == derived.target_bucket
        && existing
            .credentials
            .as_ref()
            .is_some_and(|credentials| credentials.access_key == state.service_account_access_key)
}

/// Whether every `site-repl-*` rule on this bucket resolves to a live remote target.
///
/// The rule set alone cannot answer this: a rule can be perfectly formed while the endpoint
/// recorded for its peer is one this site cannot reach, so `update_all_targets` never built
/// a client for it and `replicate_object` drops every object against that ARN. Reads the
/// already-resolved client map rather than rebuilding clients, so it stays cheap enough for
/// the status path.
pub fn site_replication_targets_online<'a>(
    host: &'static dyn SiteReplicationHost,
    bucket: &'a str,
    replication_config_xml: &'a [u8],
) -> BoxFuture<'a, bool> {
    Box::pin(async move {
        let Ok(config) = deserialize::<PersistedReplicationConfiguration>(replication_config_xml) else {
            return true;
        };

        for rule in config.rules.iter().filter(|rule| is_derived_site_replication_rule(rule)) {
            if !host.is_remote_target_client_online(bucket, &rule.destination.bucket).await {
                return false;
            }
        }

        true
    })
}

/// True when the rule carries the expiry semantics that `replicateILMExpiry`
/// propagates. Del-marker expiration and abort-multipart are deliberately
/// excluded: MinIO's sender never emits them (`CloneNonTransition` drops
/// both), so treating them as traveling state would let a MinIO peer's
/// broadcast delete this site's del-marker-only rules.
pub fn lifecycle_rule_has_expiry(rule: &PersistedLifecycleRule) -> bool {
    rule.expiration.is_some() || rule.noncurrent_version_expiration.is_some()
}

/// Remove the fields that never travel between sites (MinIO
/// `CloneNonTransition` parity).
pub fn strip_site_local_lifecycle_fields(rule: &mut PersistedLifecycleRule) {
    rule.transitions = None;
    rule.noncurrent_version_transitions = None;
    rule.abort_incomplete_multipart_upload = None;
    rule.del_marker_expiration = None;
}

/// Reduce a lifecycle XML document to the expiry subset that is allowed to
/// travel between sites (what MinIO's sender emits): transition fields are
/// stripped and rules left with no expiry semantics are dropped. Returns
/// `None` when nothing remains — the receiver then merges with the empty set,
/// which is exactly the "no expiry rules here" statement. A document that
/// fails to parse is forwarded unfiltered (`Some(original)`): the receiver
/// merge strips it anyway, and turning a local parse error into a `None`
/// would delete the peers' replicated expiry rules.
pub fn lifecycle_expiry_subset_xml(raw: &[u8]) -> Option<Vec<u8>> {
    if raw.is_empty() {
        return None;
    }
    let config: PersistedLifecycleConfiguration = match deserialize(raw) {
        Ok(config) => config,
        Err(err) => {
            warn!("failed to parse local lifecycle config for expiry replication; forwarding unfiltered: {err}");
            return Some(raw.to_vec());
        }
    };
    let expiry_updated_at = config.expiry_updated_at.clone();
    let rules: Vec<PersistedLifecycleRule> = config
        .rules
        .into_iter()
        .filter_map(|mut rule| {
            strip_site_local_lifecycle_fields(&mut rule);
            lifecycle_rule_has_expiry(&rule).then_some(rule)
        })
        .collect();
    if rules.is_empty() {
        return None;
    }
    let subset = PersistedLifecycleConfiguration {
        transition_default_minimum_object_size: None,
        rules,
        expiry_updated_at,
    };
    match serialize(&subset) {
        Ok(data) => Some(data),
        Err(err) => {
            warn!("failed to serialize lifecycle expiry subset; forwarding unfiltered: {err}");
            Some(raw.to_vec())
        }
    }
}

/// The expiry replication axis persisted in a lifecycle XML document, if any.
/// Used for the SRInfo bucket entry so bootstrap/repair items carry the
/// expiry axis instead of the whole-config write time (which local
/// transition-only edits inflate).
pub fn lifecycle_expiry_updated_at(raw: &[u8]) -> Option<OffsetDateTime> {
    if raw.is_empty() {
        return None;
    }
    deserialize::<PersistedLifecycleConfiguration>(raw)
        .ok()
        .and_then(|config| config.expiry_updated_at)
        .and_then(|axis| match parse_lifecycle_date(&axis) {
            Ok(axis) => Some(axis),
            Err(error) => {
                warn!("failed to parse lifecycle expiry timestamp: {error}");
                None
            }
        })
}

/// The ILM expiry statement this site contributes to its SRInfo bucket entry
/// (feeding bootstrap/repair and consistency views), if any.
/// `Some((subset_b64, axis))` — a `None` subset means "expiry rules were
/// removed at `axis`" and travels as an explicit timestamped delete item, so
/// a peer that missed the live delete still converges on repair.
pub fn lifecycle_expiry_statement(metadata: &BucketMetadataSnapshot) -> Option<(Option<String>, OffsetDateTime)> {
    if metadata.lifecycle_config_xml.is_empty() {
        // Deleted vs never configured: the whole-config write time survives
        // deletion in bucket metadata and strictly exceeds the created-time
        // backfill only after a real write.
        return (metadata.lifecycle_config_updated_at > metadata.created).then_some((None, metadata.lifecycle_config_updated_at));
    }
    let axis = lifecycle_expiry_updated_at(&metadata.lifecycle_config_xml);
    match lifecycle_expiry_subset_xml(&metadata.lifecycle_config_xml) {
        Some(subset) => {
            // Legacy documents predate the axis field; their whole-config
            // write time bounds the last expiry edit.
            let axis = axis.unwrap_or(metadata.lifecycle_config_updated_at);
            Some((raw_config_to_base64(&subset), axis))
        }
        // Transition-only config: with an expiry axis the site once had
        // expiry rules and properly removed them — the delete travels at
        // that axis. Without one there is nothing to say (a delete stamped
        // off the whole-config time would let a local transition edit erase
        // newer peer expiry state).
        None => axis.map(|axis| (None, axis)),
    }
}

/// Whether `rule` is in the shape the reconciler derives (`site-repl-<id>`
/// naming the deployment its ARN targets). The reconciler rebuilds every such
/// rule from the current peer set — current peer or not, so a leftover from a
/// removed peer or a self-pointing rule is rebuilt away — while the merges
/// keep only the current peers' rules and treat a leftover as operator state
/// the edit replaces. An operator-authored `site-repl-*` id on an operator
/// ARN is outside the shape and survives every pass.
pub fn is_derived_site_replication_rule(rule: &PersistedReplicationRule) -> bool {
    site_replication_rule_deployment_id(rule).is_some()
}

pub fn build_site_replication_rule(arn: &str, priority: i32, rule_id: &str) -> PersistedReplicationRule {
    PersistedReplicationRule {
        delete_marker_replication: Some(PersistedOptionalReplicationStatus {
            status: Some(Status::ENABLED.to_string()),
        }),
        delete_replication: Some(PersistedReplicationStatus {
            status: Status::ENABLED.to_string(),
        }),
        destination: PersistedReplicationDestination {
            bucket: arn.to_string(),
            ..Default::default()
        },
        existing_object_replication: Some(PersistedReplicationStatus {
            status: Status::ENABLED.to_string(),
        }),
        filter: None,
        id: Some(rule_id.to_string()),
        prefix: None,
        priority: Some(priority),
        source_selection_criteria: Some(PersistedSourceSelectionCriteria {
            replica_modifications: Some(PersistedReplicationStatus {
                status: Status::ENABLED.to_string(),
            }),
            sse_kms_encrypted_objects: None,
        }),
        status: Status::ENABLED.to_string(),
    }
}

pub fn build_site_replication_config(
    host: &dyn SiteReplicationHost,
    bucket: &str,
    state: &SiteReplicationState,
    local_peer: &PeerInfo,
    service_account_secret_key: &str,
    existing: Option<&PersistedReplicationConfiguration>,
) -> S3Result<Option<PersistedReplicationConfiguration>> {
    // Reuse the ARN already recorded for a peer so the rule keeps pointing at the same
    // bucket target `reconcile_site_replication_bucket_targets` keys off (a MinIO-era
    // `arn:minio:...` target would otherwise be orphaned by a freshly minted ARN).
    let configured_arns = site_replication_target_arns_by_peer(bucket, existing);
    let mut rules = Vec::new();
    for peer in state.peers.values() {
        if peer.deployment_id == local_peer.deployment_id || same_identity_endpoint(&peer.endpoint, &local_peer.endpoint) {
            continue;
        }

        let Some(target) = site_replication_bucket_target_for_peer(
            host,
            bucket,
            state,
            peer,
            service_account_secret_key,
            configured_arns.get(&peer.deployment_id).cloned(),
        )?
        else {
            continue;
        };
        rules.push(build_site_replication_rule(
            &target.arn,
            (rules.len() + 1) as i32,
            &format!("site-repl-{}", peer.deployment_id),
        ));
    }

    if rules.is_empty() {
        Ok(None)
    } else {
        Ok(Some(PersistedReplicationConfiguration {
            role: String::new(),
            rules,
        }))
    }
}

/// Reload `bucket`'s metadata on every other node of this site after a
/// site-replication write.
pub fn reload_bucket_metadata_on_peers<'a>(
    host: &'static dyn SiteReplicationHost,
    bucket: &'a str,
    operation: &'static str,
    scanner_maintenance_change: bool,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        host.reload_bucket_metadata_on_peers(bucket, operation, scanner_maintenance_change)
            .await;
    })
}

/// Returns whether the bucket targets were rewritten.
pub fn ensure_site_replication_bucket_targets_with_runtime<'a>(
    host: &'static dyn SiteReplicationHost,
    bucket: &'a str,
    state: &'a SiteReplicationState,
    local_peer: &'a PeerInfo,
    config: Option<&'a PersistedReplicationConfiguration>,
    service_account_secret_key: &'a str,
    expected_incarnation_id: Uuid,
) -> BoxFuture<'a, S3Result<bool>> {
    Box::pin(async move {
        let transaction = host.acquire_bucket_metadata_tx(bucket, expected_incarnation_id).await?;
        validate_site_replication_bucket_runtime(state, &load_site_replication_state(host).await?)?;
        ensure_site_replication_bucket_targets_under_transaction(
            host,
            bucket,
            state,
            local_peer,
            config,
            service_account_secret_key,
            transaction.as_ref(),
        )
        .await
    })
}

fn ensure_site_replication_bucket_targets_under_transaction<'a>(
    host: &'static dyn SiteReplicationHost,
    bucket: &'a str,
    state: &'a SiteReplicationState,
    local_peer: &'a PeerInfo,
    config: Option<&'a PersistedReplicationConfiguration>,
    service_account_secret_key: &'a str,
    transaction: &'a dyn BucketMetadataTx,
) -> BoxFuture<'a, S3Result<bool>> {
    Box::pin(async move {
        let existing = transaction.list_bucket_targets(bucket).await?;
        let updated = reconcile_site_replication_bucket_targets(
            host,
            existing.clone(),
            bucket,
            state,
            local_peer,
            config,
            service_account_secret_key,
        )?;
        if updated.targets.is_empty() {
            return Ok(false);
        }

        transaction.save_bucket_targets_if_changed(bucket, &existing, &updated).await
    })
}

pub fn bucket_replication_config_for_target_refresh<'a>(
    host: &'static dyn SiteReplicationHost,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<Option<PersistedReplicationConfiguration>>> {
    Box::pin(async move { host.get_bucket_replication_config(bucket).await })
}

/// Returns whether the replication configuration was rewritten.
fn ensure_site_replication_bucket_replication_config_under_transaction<'a>(
    host: &'static dyn SiteReplicationHost,
    bucket: &'a str,
    state: &'a SiteReplicationState,
    local_peer: &'a PeerInfo,
    service_account_secret_key: &'a str,
    transaction: &'a dyn BucketMetadataTx,
) -> BoxFuture<'a, S3Result<bool>> {
    Box::pin(async move {
        let existing = transaction.get_replication_config(bucket).await?;

        let Some(desired) =
            build_site_replication_config(host, bucket, state, local_peer, service_account_secret_key, existing.as_ref())?
        else {
            return Ok(false);
        };

        // Derived rules are state owned by this site: rebuild them from the current peer
        // set on every pass instead of preserving whatever is on disk. A rule left over
        // from a removed peer — or one whose destination ARN names this very deployment,
        // which no bucket target can ever satisfy — must not survive, otherwise objects
        // are queued against an ARN that resolves to nothing.
        let (existing_role, existing_rules) = existing
            .map(|config| (config.role, config.rules))
            .unwrap_or_else(|| (String::new(), Vec::new()));
        let mut rules: Vec<PersistedReplicationRule> = existing_rules
            .iter()
            .filter(|rule| !is_derived_site_replication_rule(rule))
            .cloned()
            .collect();
        rules.extend(desired.rules);
        // Operator priorities are the operator's policy; only the derived rules
        // take free slots, by the same function as the config merges so a merged
        // write and this pass agree byte for byte.
        assign_site_replication_rule_priorities(&mut rules, is_derived_site_replication_rule);

        // Only a `role` naming a current peer is ours to drop — an operator-authored role is
        // part of the bucket's S3-visible configuration, and repairing a reverse rule must not
        // quietly rewrite it. Same rule as `merge_incoming_replication_config`.
        let role = if is_site_replication_role(&existing_role, &remote_peer_deployment_ids(state, local_peer)) {
            String::new()
        } else {
            existing_role.clone()
        };

        if rules == existing_rules && role == existing_role {
            return Ok(false);
        }

        let data = serialize(&PersistedReplicationConfiguration { role, rules })
            .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("serialize replication failed: {e}")))?;
        transaction.save_replication_config(bucket, data).await?;

        Ok(true)
    })
}

pub fn ensure_site_replication_bucket_setup_with_runtime<'a>(
    host: &'static dyn SiteReplicationHost,
    bucket: &'a str,
    runtime: &'a SiteReplicationRuntime,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let expected_incarnation_id = host.capture_bucket_metadata_incarnation(bucket).await?;
        ensure_site_replication_bucket_setup_with_runtime_for_incarnation(host, bucket, runtime, expected_incarnation_id).await
    })
}

pub fn ensure_site_replication_bucket_setup_with_runtime_for_incarnation<'a>(
    host: &'static dyn SiteReplicationHost,
    bucket: &'a str,
    runtime: &'a SiteReplicationRuntime,
    expected_incarnation_id: Uuid,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        // Bucket transaction -> short state read -> metadata writes. A removal
        // commits topology first and then waits on this same transaction for cleanup.
        // An old runtime either finishes before cleanup or observes the new topology.
        let targets_guard = host.lock_bucket_targets_metadata(bucket).await;
        let transaction = host.acquire_bucket_metadata_tx(bucket, expected_incarnation_id).await?;
        let current = load_site_replication_state(host).await?;
        validate_site_replication_bucket_runtime(&runtime.state, &current)?;
        let config = bucket_replication_config_for_target_refresh(host, bucket).await?;
        let targets_written = ensure_site_replication_bucket_targets_under_transaction(
            host,
            bucket,
            &runtime.state,
            &runtime.local_peer,
            config.as_ref(),
            &runtime.service_account_secret_key,
            transaction.as_ref(),
        )
        .await?;
        let config_written = ensure_site_replication_bucket_replication_config_under_transaction(
            host,
            bucket,
            &runtime.state,
            &runtime.local_peer,
            &runtime.service_account_secret_key,
            transaction.as_ref(),
        )
        .await?;
        drop(transaction);
        drop(targets_guard);
        if targets_written || config_written {
            reload_bucket_metadata_on_peers(host, bucket, "site_replication_bucket_setup", config_written).await;
        }
        Ok(())
    })
}

fn validate_site_replication_bucket_runtime(snapshot: &SiteReplicationState, current: &SiteReplicationState) -> S3Result<()> {
    if current.pending_remove_v2.is_some()
        || current.updated_at != snapshot.updated_at
        || current.peers.keys().ne(snapshot.peers.keys())
    {
        return Err(s3_error!(PreconditionFailed, "site replication topology changed before bucket setup"));
    }
    Ok(())
}

pub fn bucket_versioning_xml() -> S3Result<Vec<u8>> {
    let config = VersioningConfiguration {
        status: Some("Enabled".to_owned()),
        ..Default::default()
    };
    serialize(&config).map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("serialize versioning failed: {e}")))
}

pub fn ensure_site_replication_bucket_versioning<'a>(
    host: &'static dyn SiteReplicationHost,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let expected_incarnation_id = host.capture_bucket_metadata_incarnation(bucket).await?;
        if host.is_bucket_versioning_enabled(bucket).await? {
            return Ok(());
        }

        host.update_bucket_versioning_if_incarnation(bucket, bucket_versioning_xml()?, expected_incarnation_id)
            .await?;
        reload_bucket_metadata_on_peers(host, bucket, "site_replication_bucket_versioning", false).await;

        Ok(())
    })
}
