// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Group creation, enumeration, conditional changes and removal for Admin v5.

use super::admin_v5::{
    etag_mismatch, read_json_body_with_validated_query, read_limited_json_body, single_node_deployment, valid_etag,
};
use super::iam_directory_v5::{DirectoryRequest, MAX_IAM_PATH_SEGMENT_BYTES, authorize, group_action_id, member, name, page};
use super::iam_error::iam_error_to_s3_error;
use super::pagination_v5::{parse_query, valid_id};
use super::policies::bindings_v5::PolicyBinding;
use super::site_replication::SiteReplicationLifecycleGuard;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope, object_store_from_envelope};
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::utils::owned_json_response;
use crate::storage::helper::spawn_detached_mutation_owner;
use futures::{StreamExt as _, stream};
use http::StatusCode;
use matchit::Params;
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_iam::error::Error as IamError;
use rustfs_iam::store::GroupChange;
use rustfs_iam::sys::{STATUS_DISABLED, STATUS_ENABLED};
use rustfs_iam::{store::object::ObjectStore, sys::IamSys};
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use uuid::Uuid;

pub(super) mod batch;
mod delete;

pub(super) struct ListGroupsV5Handler;
pub(super) struct CreateGroupV5Handler;
pub(super) struct GetGroupV5Handler;
pub(super) struct DeleteGroupV5Handler;

pub(super) enum GroupMutationV5Handler {
    AddMembers,
    RemoveMembers,
    Enable,
    Disable,
}

pub(super) fn is_group_write(method: &str) -> bool {
    matches!(
        method,
        "CreateGroup"
            | "DeleteGroup"
            | "BatchModifyGroupMembers"
            | "AddGroupMembers"
            | "RemoveGroupMembers"
            | "EnableGroup"
            | "DisableGroup"
    )
}

pub(super) fn can_delete_group(store: &ECStore) -> bool {
    single_node_deployment(store)
        && store
            .weak_instance_ctx()
            .upgrade()
            .is_some_and(|ctx| !ctx.lock_manager().is_disabled())
}

// The policy mapping stores "{id}.json" in a single 255-byte path component.
const MAX_NEW_GROUP_ID_BYTES: usize = MAX_IAM_PATH_SEGMENT_BYTES - ".json".len();

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CreateGroupQuery {
    group_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateGroupRequest {
    #[serde(default)]
    members: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GroupMembersRequest {
    etag: String,
    members: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GroupStatusRequest {
    etag: String,
}

fn group_etag(deployment: Uuid, id: &str, revision: [u8; 16]) -> String {
    let mut digest = Sha256::new();
    digest.update(b"groups/");
    digest.update(deployment.as_bytes());
    digest.update(revision);
    digest.update(id.as_bytes());
    format!("\"{}\"", faster_hex::hex_string(&digest.finalize()))
}

fn create_group_id(query: Option<&str>) -> S3Result<String> {
    let CreateGroupQuery { group_id } = parse_query(query)?;
    if !valid_id(&group_id) || group_id.len() > MAX_NEW_GROUP_ID_BYTES || group_id.chars().any(char::is_whitespace) {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(group_id)
}

fn group_members(members: Vec<String>, root: &str) -> S3Result<Vec<String>> {
    members
        .into_iter()
        .map(|resource| {
            let id = resource
                .strip_prefix("users/")
                .filter(|id| valid_id(id) && id.len() <= MAX_IAM_PATH_SEGMENT_BYTES)
                .ok_or_else(|| s3_error!(InvalidArgument))?;
            if crate::auth::constant_time_eq(root, id) {
                return Err(s3_error!(InvalidArgument));
            }
            Ok(id.to_owned())
        })
        .collect()
}

fn checked_members(req: &AdminRequest, members: Vec<String>) -> S3Result<Vec<String>> {
    let context = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let root = context
        .action_credentials()
        .get()
        .ok_or_else(|| s3_error!(ServiceUnavailable))?;
    group_members(members, &root.access_key)
}

// IAM takes ownership of the change. Removed users won't be in the committed
// group, and unaffected users must keep their sessions on a membership edit.
fn changed_members(change: &GroupChange) -> Option<Vec<String>> {
    match change {
        GroupChange::AddMembers(members) | GroupChange::RemoveMembers(members) => Some(members.clone()),
        GroupChange::ModifyMembers { add, remove } => Some(add.iter().chain(remove).cloned().collect()),
        GroupChange::SetEnabled(_) => None,
    }
}

async fn revoke_group_members(context: &AppContext, members: &[String]) -> S3Result<()> {
    crate::app::express_usecase::revoke_express_principal_cluster_wide(Some(context), members.iter().map(String::as_str)).await
}

pub(super) async fn standalone_write(
    store: Arc<ECStore>,
) -> S3Result<(SiteReplicationLifecycleGuard, tokio::sync::OwnedRwLockReadGuard<()>)> {
    // Take the site lifecycle lock, then pin the pool topology before any IAM
    // locks. A cutover can rebind the IAM store while a member lock is pending.
    if !single_node_deployment(&store) {
        return Err(s3_error!(ServiceUnavailable));
    }
    let guard = SiteReplicationLifecycleGuard::acquire().await?;
    let topology = store.try_pin_topology().ok_or_else(|| s3_error!(ServiceUnavailable))?;
    if !single_node_deployment(&store) || !crate::site_replication::site_replication_inactive_on(store).await? {
        return Err(s3_error!(ServiceUnavailable));
    }
    Ok((guard, topology))
}

fn write_error(error: IamError) -> S3Error {
    match error {
        IamError::GroupRevisionMismatch => etag_mismatch(),
        IamError::GroupRevisionUnavailable => s3_error!(ServiceUnavailable),
        IamError::GroupNotEmpty => {
            let mut error = S3Error::new(S3ErrorCode::Custom("GroupNotEmpty".into()));
            error.set_status_code(StatusCode::PRECONDITION_FAILED);
            error
        }
        IamError::GroupAlreadyExists => {
            let mut conflict = S3Error::new(S3ErrorCode::Custom("GroupAlreadyExists".into()));
            conflict.set_status_code(StatusCode::CONFLICT);
            conflict
        }
        IamError::IAMActionNotAllowed => s3_error!(InvalidArgument),
        other => iam_error_to_s3_error(other),
    }
}

#[async_trait::async_trait]
impl Operation for CreateGroupV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let iam = authorize(&req, AdminAction::AddUserToGroupAdminAction).await?;
        let context = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let id = create_group_id(req.uri().query())?;
        let request: CreateGroupRequest = read_json_body_with_validated_query(&mut req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
        let members = checked_members(&req, request.members)?;
        let guards = standalone_write(context.object_store()).await?;
        // A disconnect after the IAM commit must not cancel session revocation.
        let group = spawn_detached_mutation_owner(async move {
            let _guards = guards;
            let created = iam.create_group(&id, members).await.map_err(write_error)?;
            revoke_group_members(&context, &created.members).await?;
            // Creating a group does not grant GetGroup or access to its policy bindings.
            Group::from_status(&id, &created.status)
        })
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))??;
        owned_json_response(StatusCode::OK, &group)
    }
}

#[async_trait::async_trait]
impl Operation for GroupMutationV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (action, suffix) = match self {
            Self::AddMembers => (AdminAction::AddUserToGroupAdminAction, ":addMembers"),
            Self::RemoveMembers => (AdminAction::RemoveUserFromGroupAdminAction, ":removeMembers"),
            Self::Enable => (AdminAction::EnableGroupAdminAction, ":enable"),
            Self::Disable => (AdminAction::DisableGroupAdminAction, ":disable"),
        };
        let iam = authorize(&req, action).await?;
        let context = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let id = group_action_id(req.uri().path(), suffix)?;
        let (etag, change) = match self {
            Self::AddMembers | Self::RemoveMembers => {
                let GroupMembersRequest { etag, members } = read_limited_json_body(&mut req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
                if members.is_empty() {
                    return Err(s3_error!(InvalidArgument));
                }
                let members = checked_members(&req, members)?;
                let change = if matches!(self, Self::AddMembers) {
                    GroupChange::AddMembers(members)
                } else {
                    GroupChange::RemoveMembers(members)
                };
                (etag, change)
            }
            Self::Enable | Self::Disable => {
                let GroupStatusRequest { etag } = read_limited_json_body(&mut req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
                (etag, GroupChange::SetEnabled(matches!(self, Self::Enable)))
            }
        };
        if !valid_etag(&etag) {
            return Err(s3_error!(InvalidArgument));
        }
        let store = context.object_store();
        let deployment = store.id;
        let guards = standalone_write(store).await?;
        let group = spawn_detached_mutation_owner(async move {
            let _guards = guards;
            let affected = changed_members(&change);
            let updated = iam
                .update_group_if_revision(&id, |revision| group_etag(deployment, &id, revision) == etag, change)
                .await
                .map_err(write_error)?;
            revoke_group_members(&context, affected.as_deref().unwrap_or(&updated.members)).await?;
            Group::from_status(&id, &updated.status)
        })
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))??;
        owned_json_response(StatusCode::OK, &group)
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Group {
    name: String,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    binding_etag: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    member_count: Option<String>,
}

struct ListedGroupFields {
    member_count: bool,
    etag: bool,
    binding_etag: bool,
}

impl ListedGroupFields {
    async fn resolve(directory: &DirectoryRequest<'_>, methods: &[&str]) -> Self {
        let member_count =
            methods.contains(&"GetGroup") && directory.require(AdminAction::GetGroupAdminAction, None).await.is_ok();
        // Conditional writes need a revision, not permission to inspect the group.
        let batch = methods.contains(&"BatchModifyGroupMembers");
        let etag = member_count
            || ((batch || methods.contains(&"AddGroupMembers"))
                && directory.require(AdminAction::AddUserToGroupAdminAction, None).await.is_ok())
            || ((batch || methods.contains(&"RemoveGroupMembers") || methods.contains(&"DeleteGroup"))
                && directory
                    .require(AdminAction::RemoveUserFromGroupAdminAction, None)
                    .await
                    .is_ok());
        let binding_etag = member_count
            || ((methods.contains(&"ReplacePolicyBindings") || methods.contains(&"BatchReplacePolicyBindings"))
                && directory.require(AdminAction::AttachPolicyAdminAction, None).await.is_ok());
        Self {
            member_count,
            etag,
            binding_etag,
        }
    }
}

impl Group {
    async fn with_revision(mut self, iam: &IamSys<ObjectStore>, deployment: Uuid, fields: &ListedGroupFields) -> Self {
        let Some(id) = self.name.strip_prefix("groups/") else {
            return self;
        };
        // Stay on this page. Do not mix a cached status with a revision
        // belonging to a different incarnation of the group.
        if let Ok((description, Some(revision))) = iam.get_group_description_with_revision(id).await
            && Self::from_status(id, &description.status).is_ok_and(|current| current.status == self.status)
        {
            if fields.etag {
                self.etag = Some(group_etag(deployment, id, revision));
            }
            if fields.member_count {
                self.member_count = Some(description.members.into_iter().collect::<BTreeSet<_>>().len().to_string());
            }
            if fields.binding_etag
                && id.len() <= 250
                && let Ok(binding) = iam.policy_binding_record(id, true).await
                && binding.principal_revision == revision
            {
                self.binding_etag = Some(PolicyBinding::revision(deployment, &self.name, &binding));
            }
        }
        self
    }

    fn from_status(id: &str, status: &str) -> S3Result<Self> {
        let status = match status {
            STATUS_ENABLED => "ENABLED",
            STATUS_DISABLED => "DISABLED",
            _ => return Err(s3_error!(ServiceUnavailable)),
        };
        Ok(Self {
            name: name("groups", id),
            status,
            etag: None,
            binding_etag: None,
            member_count: None,
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ListGroupsResponse {
    groups: Vec<Group>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct GroupDetails {
    #[serde(flatten)]
    group: Group,
    members: Vec<String>,
    policies: Vec<String>,
}

#[async_trait::async_trait]
impl Operation for ListGroupsV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let directory = DirectoryRequest::resolve(&req).await?;
        directory.require(AdminAction::ListGroupsAdminAction, None).await?;
        let iam = directory.context()?.iam().handle();
        let rows = iam
            .group_statuses()
            .map_err(|_| s3_error!(ServiceUnavailable))?
            .into_iter()
            .map(|(id, status)| Group::from_status(&id, &status).map(|group| (id, group)))
            .collect::<S3Result<BTreeMap<_, _>>>()?;
        let (mut groups, next_page_token) = page(&req, "ListGroups", rows)?;
        let store = directory.context()?.object_store();
        if super::admin_v5::can_write_local_settings(&store) {
            let methods = super::admin_v5::local_methods(req.disabled_v5_methods.as_deref().unwrap_or_default());
            let fields = ListedGroupFields::resolve(&directory, &methods).await;
            if fields.member_count
                || ((fields.etag || fields.binding_etag)
                    && crate::site_replication::site_replication_inactive_on(store.clone())
                        .await
                        .unwrap_or(false))
            {
                groups = stream::iter(groups.into_iter().map(|group| group.with_revision(&iam, store.id, &fields)))
                    .buffered(8)
                    .collect()
                    .await;
            }
            directory.context()?;
        }
        owned_json_response(StatusCode::OK, &ListGroupsResponse { groups, next_page_token })
    }
}

#[async_trait::async_trait]
impl Operation for GetGroupV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let iam = authorize(&req, AdminAction::GetGroupAdminAction).await?;
        let id = member(&req, "groups")?;
        let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let (desc, revision) = iam
            .get_group_description_with_revision(&id)
            .await
            .map_err(iam_error_to_s3_error)?;
        // GetGroup allows these references, not the corresponding users or
        // policy documents. A group's update timestamp can be its binding time.
        let mut members = desc.members.iter().map(|id| name("users", id)).collect::<Vec<_>>();
        members.sort_unstable();
        members.dedup();
        let mut policies = desc
            .policy
            .split(',')
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(|id| name("policies", id))
            .collect::<Vec<_>>();
        policies.sort_unstable();
        policies.dedup();
        let mut group = Group::from_status(&id, &desc.status)?;
        group.etag = revision.map(|value| group_etag(store.id, &id, value));
        group.member_count = Some(members.len().to_string());
        if super::admin_v5::can_write_local_settings(&store)
            && id.len() <= 250
            && let Ok(binding) = iam.policy_binding_record(&id, true).await
            && Some(binding.principal_revision) == revision
            && binding
                .policies
                .iter()
                .map(|id| name("policies", id))
                .eq(policies.iter().cloned())
        {
            group.binding_etag = Some(PolicyBinding::revision(store.id, &group.name, &binding));
        }
        owned_json_response(
            StatusCode::OK,
            &GroupDetails {
                group,
                members,
                policies,
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn group_revocation_includes_removed_users_without_affecting_unrelated_members() {
        let added = vec!["added".to_owned()];
        let removed = vec!["removed".to_owned()];
        let committed = ["existing".to_owned(), "added".to_owned()];
        for (change, expected) in [
            (GroupChange::AddMembers(added.clone()), vec!["added"]),
            (GroupChange::RemoveMembers(removed.clone()), vec!["removed"]),
            (
                GroupChange::ModifyMembers {
                    add: added,
                    remove: removed,
                },
                vec!["added", "removed"],
            ),
            (GroupChange::SetEnabled(true), vec!["existing", "added"]),
            (GroupChange::SetEnabled(false), vec!["existing", "added"]),
        ] {
            assert_eq!(changed_members(&change).as_deref().unwrap_or(&committed), expected.as_slice());
        }
    }

    #[test]
    #[serial_test::serial]
    fn group_writes_surface_failed_express_revocation_and_replay_the_unconfirmed_batch() {
        use crate::admin::operation::test_support::TestRequest;
        use crate::admin::runtime_sources::ServerContextSlot;
        use crate::app::gating_test_env::{isolated_multi_pool_ecstore, run_large_stack_test};
        use crate::storage::storage_api::ecstore_config::com;
        use http::Method;
        use rustfs_iam::store::{Store as _, object::IAM_CONFIG_PREFIX};
        use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
        use serde_json::{Value, json};

        run_large_stack_test("group-express-revocation", || async {
            let (_directory, _paths, store) = isolated_multi_pool_ecstore().await;
            ObjectStore::new(store.clone())
                .save_iam_config(json!({"version":1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
                .await
                .expect("initialize group IAM store");
            let iam = rustfs_iam::build_iam_sys(store.clone()).await.expect("ready IAM");
            let slot = ServerContextSlot::new();
            let app = Arc::new(AppContext::with_default_interfaces(
                store.clone(),
                iam.clone(),
                Arc::new(rustfs_kms::KmsServiceManager::new()),
            ));
            let secret = Uuid::new_v4().to_string();
            assert!(app.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: "group-admin".into(),
                secret_key: secret.clone(),
                status: "on".into(),
                ..Default::default()
            }));
            assert!(slot.install(app));
            iam.create_user(
                "member",
                &AddOrUpdateUserReq {
                    secret_key: Uuid::new_v4().to_string(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .expect("create member");
            com::save_config(store.clone(), ECStore::EXPRESS_REVOCATION_META_KEY, b"invalid".to_vec())
                .await
                .expect("make revocation unavailable");
            let request = |path: &str, body: Value| {
                TestRequest::new(Method::POST, path)
                    .extension(slot.clone())
                    .credentials("group-admin", &secret, None)
                    .header("content-type", "application/json")
                    .body(body.to_string())
                    .build()
            };
            let revision = async || {
                let (desc, revision) = iam
                    .get_group_description_with_revision("team")
                    .await
                    .expect("committed group");
                (desc, group_etag(store.id, "team", revision.expect("group revision")))
            };
            let create = request("/rustfs/admin/v5/groups?groupId=team", json!({"members":["users/member"]}));
            let error = CreateGroupV5Handler
                .call(create, Params::new())
                .await
                .expect_err("revocation failed after creation");
            assert_eq!(error.code(), &S3ErrorCode::ServiceUnavailable);
            let (group, etag) = revision().await;
            assert_eq!(group.members, ["member"]);
            let disable = request("/rustfs/admin/v5/groups/team:disable", json!({"etag":etag}));
            let error = GroupMutationV5Handler::Disable
                .call(disable, Params::new())
                .await
                .expect_err("revocation failed after disable");
            assert_eq!(error.code(), &S3ErrorCode::ServiceUnavailable);
            let (group, etag) = revision().await;
            assert_eq!(group.status, STATUS_DISABLED);
            // The first publication failure must not hide the next item's revision conflict.
            iam.create_group("other", Vec::new()).await.expect("second group");
            let body = json!({"requestId": Uuid::new_v4(), "requests":[
                {"name":"groups/team", "etag":etag, "remove":["users/member"]},
                {"name":"groups/other", "etag":etag, "remove":["users/member"]}
            ]});
            let submit = async || {
                let request = request("/rustfs/admin/v5/groups:batchModifyMembers", body.clone());
                let response = batch::BatchModifyGroupMembersV5Handler
                    .call(request, Params::new())
                    .await
                    .expect("submit or replay");
                let (_, _, mut body) = response.into_parts();
                serde_json::from_slice::<Value>(&body.store_all_limited(4096).await.expect("operation body")).expect("operation")
            };
            let result = tokio::time::timeout(std::time::Duration::from_secs(20), async {
                loop {
                    let operation = submit().await;
                    if operation["done"] == true {
                        break operation;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("complete group operation");
            assert_eq!(result["metadata"]["succeededCount"], 0);
            assert_eq!(result["metadata"]["failedRequests"]["0"]["code"], 2);
            assert_eq!(result["metadata"]["failedRequests"]["1"]["code"], 10);
            assert!(result.get("response").is_none());
            let (group, committed) = revision().await;
            assert!(group.members.is_empty());
            assert_eq!(submit().await, result);
            assert_eq!(revision().await.1, committed);
        });
    }

    #[test]
    fn create_group_requires_one_id_and_explicit_user_references() {
        assert_eq!(create_group_id(Some("groupId=team%2B1")).unwrap(), "team+1");
        for query in [
            "",
            "groupId=",
            "groupId=a&groupId=b",
            "groupId=a&requestId=unused",
            "groupId=a%2Fb",
            "groupId=..",
            "groupId=x+y",
        ] {
            assert!(create_group_id(Some(query)).is_err(), "{query}");
        }
        for id in ["a".repeat(250), format!("{}a", "组".repeat(83))] {
            assert_eq!(create_group_id(Some(&format!("groupId={id}"))).unwrap(), id);
        }
        for id in ["a".repeat(251), "a".repeat(256), format!("{}aa", "组".repeat(83))] {
            assert!(create_group_id(Some(&format!("groupId={id}"))).is_err());
        }
        for invalid in [
            r#"{"members":null}"#,
            r#"{"members":[],"members":[]}"#,
            r#"{"status":"DISABLED"}"#,
        ] {
            assert!(serde_json::from_str::<CreateGroupRequest>(invalid).is_err());
        }
        for invalid in ["users/", "users/..", "users/a/b", "groups/a", "users/root", "plain"] {
            let input = vec!["users/test".to_owned(), invalid.to_owned()];
            assert!(group_members(input, "root").is_err());
        }
        for length in [255, 256] {
            let input = vec![format!("users/{}", "a".repeat(length))];
            assert_eq!(group_members(input, "root").is_ok(), length == 255);
        }
    }

    #[test]
    fn membership_and_status_changes_use_literal_verbs_and_distinct_revisions() {
        let prefix = "/rustfs/admin/v5/groups/";
        let id = group_action_id(&format!("{prefix}team%3Aenable+%252F:disable"), ":disable").unwrap();
        assert_eq!(id, "team:enable+%2F");
        let encoded = "%E7%BB%84".repeat(85);
        assert!(group_action_id(&format!("{prefix}{encoded}:disable"), ":disable").is_ok());
        assert!(group_action_id(&format!("{prefix}{encoded}a:disable"), ":disable").is_err());
        for raw in [
            "team%3Adisable",
            "team:enable",
            "../team:disable",
            "bad%2Fid:disable",
            ":disable",
            "%FF:disable",
        ] {
            assert!(group_action_id(&format!("{prefix}{raw}"), ":disable").is_err());
        }
        let deployment = Uuid::new_v4();
        let tag = group_etag(deployment, &id, [1; 16]);
        assert!(valid_etag(&tag));
        assert_ne!(tag, group_etag(Uuid::new_v4(), &id, [1; 16]));
        assert_ne!(tag, group_etag(deployment, "other", [1; 16]));
        assert_ne!(tag, group_etag(deployment, &id, [2; 16]));
        for body in [
            r#"{}"#,
            r#"{"etag":"one","etag":"two"}"#,
            r#"{"etag":"x","requestId":"unsupported"}"#,
        ] {
            assert!(serde_json::from_str::<GroupStatusRequest>(body).is_err());
        }
        for body in [
            r#"{"etag":"x"}"#,
            r#"{"etag":"x","members":null}"#,
            r#"{"etag":"x","members":[],"status":"ENABLED"}"#,
        ] {
            assert!(serde_json::from_str::<GroupMembersRequest>(body).is_err());
        }
    }

    proptest! {
        #[test]
        fn group_action_does_not_decode_the_verb_or_double_decode_the_id(id in ".{0,90}") {
            let encoded = percent_encoding::utf8_percent_encode(&id, percent_encoding::NON_ALPHANUMERIC);
            let path = format!("/rustfs/admin/v5/groups/{encoded}");
            let result = group_action_id(&format!("{path}:addMembers"), ":addMembers");
            if valid_id(&id) && id.len() <= MAX_IAM_PATH_SEGMENT_BYTES {
                prop_assert_eq!(result.unwrap(), id);
            } else {
                prop_assert!(result.is_err());
            }
            let escaped = format!("{path}%3AaddMembers");
            prop_assert!(group_action_id(&escaped, ":addMembers").is_err());
        }

        #[test]
        fn create_group_selectors_do_not_change_resource_identity(raw in ".{0,300}", user in ".{0,256}") {
            if let Ok(id) = create_group_id(Some(&raw)) {
                prop_assert!(valid_id(&id) && id.len() <= 250 && !id.chars().any(char::is_whitespace));
                let pairs = serde_urlencoded::from_str::<Vec<(String, String)>>(&raw).unwrap();
                prop_assert_eq!(pairs, vec![("groupId".to_owned(), id)]);
            }
            let input = vec![name("users", &user)];
            let result = group_members(input, "root");
            if valid_id(&user) && user.len() <= 255 && user != "root" {
                prop_assert_eq!(result.unwrap(), vec![user]);
            } else {
                prop_assert!(result.is_err());
            }
        }
    }
}
