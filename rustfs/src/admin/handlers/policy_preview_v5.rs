// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! All-or-nothing policy projections from a single IAM cache publication.

use super::iam_directory_v5::{DirectoryRequest, name};
use super::pagination_v5::valid_id;
use rustfs_iam::manager::UserPolicySnapshot;
use rustfs_policy::policy::{DEFAULT_VERSION, action::AdminAction};
use rustfs_s3_types::{S3ErrorCode, S3Result};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

#[derive(Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum State {
    Available,
    PermissionDenied,
    Unavailable,
    Unsupported,
}

#[derive(Serialize)]
pub(super) struct Status {
    state: State,
}

#[derive(Serialize)]
struct InheritedPolicy {
    group: String,
    policies: Vec<String>,
}

#[derive(Serialize)]
pub(super) struct PolicyPreview {
    direct: Vec<String>,
    inherited: Vec<InheritedPolicy>,
    document: Value,
    revision: String,
}

pub(super) type Preview = (Status, Option<PolicyPreview>);

fn result(preview: Result<PolicyPreview, State>) -> Preview {
    match preview {
        Ok(value) => (Status { state: State::Available }, Some(value)),
        Err(state) => (Status { state }, None),
    }
}

fn failure(error: rustfs_s3_types::S3Error) -> State {
    if error.code() == &S3ErrorCode::AccessDenied {
        State::PermissionDenied
    } else {
        State::Unavailable
    }
}

async fn require(directory: &DirectoryRequest<'_>, method: &str, action: AdminAction, user: Option<&str>) -> Result<(), State> {
    if directory.disabled(method) {
        return Err(State::Unsupported);
    }
    directory.require(action, user).await.map_err(failure)
}

pub(super) fn user_snapshot(directory: &DirectoryRequest<'_>, id: &str) -> S3Result<UserPolicySnapshot> {
    use rustfs_iam::error::Error;
    use rustfs_s3_types::s3_error;

    directory
        .context()?
        .iam()
        .handle()
        .user_policy_snapshot(id)
        .map_err(|error| match error {
            Error::NoSuchUser(_) | Error::IAMActionNotAllowed => s3_error!(NoSuchResource),
            _ => s3_error!(ServiceUnavailable),
        })
}

pub(super) async fn user_preview(directory: &DirectoryRequest<'_>, id: &str, snapshot: &UserPolicySnapshot) -> Preview {
    result(project(directory, id, snapshot).await)
}

pub(super) async fn parent_preview(directory: &DirectoryRequest<'_>, id: &str) -> Preview {
    let preview = async {
        require(directory, "GetUser", AdminAction::GetUserAdminAction, Some(id)).await?;
        let snapshot = user_snapshot(directory, id).map_err(failure)?;
        project(directory, id, &snapshot).await
    };
    result(preview.await)
}

fn identifiers(ids: impl IntoIterator<Item = String>) -> Result<BTreeSet<String>, State> {
    ids.into_iter()
        .map(|id| valid_id(&id).then_some(id).ok_or(State::Unavailable))
        .collect()
}

async fn project(directory: &DirectoryRequest<'_>, id: &str, snapshot: &UserPolicySnapshot) -> Result<PolicyPreview, State> {
    let mut inherited = Vec::new();
    let mut names = BTreeSet::new();
    if let Some(groups) = snapshot.info.member_of.as_ref().filter(|groups| !groups.is_empty()) {
        require(directory, "GetGroup", AdminAction::GetGroupAdminAction, None).await?;
        for group in identifiers(groups.iter().cloned())? {
            let policies = identifiers(snapshot.active_group_policies(&group).map_err(|_| State::Unavailable)?)?;
            if policies.is_empty() {
                continue;
            }
            inherited.push(InheritedPolicy {
                group: name("groups", &group),
                policies: policies.iter().map(|id| name("policies", id)).collect(),
            });
            names.extend(policies);
        }
    }
    let direct = identifiers(
        snapshot
            .info
            .policy_name
            .iter()
            .flat_map(|mapping| mapping.split(','))
            .filter(|id| !id.trim().is_empty())
            .map(str::to_owned),
    )?;
    names.extend(direct.iter().cloned());
    if !names.is_empty() {
        require(directory, "GetPolicy", AdminAction::GetPolicyAdminAction, None).await?;
    }

    let mut statements = Vec::new();
    for key in names {
        let policy = snapshot.policy_doc(&key).ok_or(State::Unavailable)?;
        let mut doc = policy.policy.to_export_value().map_err(|_| State::Unavailable)?;
        let list = doc
            .get_mut("Statement")
            .and_then(Value::as_array_mut)
            .ok_or(State::Unavailable)?;
        for statement in list.drain(..) {
            let Value::Object(mut statement) = statement else {
                return Err(State::Unavailable);
            };
            // Matches the legacy Console preview for statements without an explicit SID.
            statement.entry("Sid").or_insert_with(|| Value::String(key.clone()));
            statements.push(Value::Object(statement));
        }
    }
    let direct: Vec<_> = direct.iter().map(|id| name("policies", id)).collect();
    let document = json!({"ID": "", "Version": DEFAULT_VERSION, "Statement": statements});
    let bytes = serde_json::to_vec(&(id, &direct, &inherited, &document)).map_err(|_| State::Unavailable)?;
    let revision = faster_hex::hex_string(&Sha256::digest(bytes));
    Ok(PolicyPreview {
        direct,
        inherited,
        document,
        revision,
    })
}
