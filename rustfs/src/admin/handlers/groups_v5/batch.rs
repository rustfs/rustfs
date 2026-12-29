// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! One conditional commit per IAM target. Only the worker holding the original, authenticated
//! request can start a change. A receipt never contains the request or caller credentials.

use super::{changed_members, checked_members, group_etag, revoke_group_members, standalone_write};
use crate::admin::handlers::admin_v5::{read_limited_json_body, valid_etag};
use crate::admin::handlers::bucket_settings_v5::authenticate_settings_request;
use crate::admin::handlers::iam_directory_v5::{DirectoryRequest, MAX_IAM_PATH_SEGMENT_BYTES};
use crate::admin::handlers::operation_cancel_v5::{claim_error, uuid_v4};
use crate::admin::handlers::operation_claims_v5::caller_digest;
use crate::admin::handlers::pagination_v5::valid_id;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::app_context_from_envelope;
use crate::admin::utils::owned_json_response;
use crate::storage::storage_api::{ECStore, ecstore_error::Error as StorageError};
use http::StatusCode;
use matchit::Params;
use receipt::{Key, Outcome, Transition};
pub(in crate::admin::handlers) use receipt::{Receipt, Worker};
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_iam::error::Error as IamError;
use rustfs_iam::store::GroupChange;
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::sync::Arc;
use uuid::Uuid;

mod principals;
pub(in crate::admin::handlers) use principals::{Kind, PrincipalBatchV5Handler};
mod receipt;
#[cfg(test)]
mod tests;

pub(in crate::admin::handlers) struct BatchModifyGroupMembersV5Handler;

const OPERATION_PREFIX: &str = "batch-modify-group-members-";
const LIMIT: usize = 100;

pub(in crate::admin::handlers) fn operation_id(name: &str) -> Option<Uuid> {
    let raw = name.strip_prefix(OPERATION_PREFIX)?;
    let id = Uuid::try_parse(raw).ok()?;
    (uuid_v4(id) && id.hyphenated().to_string() == raw).then_some(id)
}

pub(in crate::admin::handlers) fn parse_operation(name: &str) -> Option<(Kind, Uuid)> {
    if let Some(id) = operation_id(name) {
        return Some((Kind::Groups, id));
    }
    [Kind::DeleteUsers, Kind::DeleteServiceAccounts, Kind::ReplaceBindings]
        .into_iter()
        .find_map(|kind| {
            let raw = name.strip_prefix(kind.prefix())?;
            crate::admin::handlers::upload_v5::canonical_id(raw).map(|id| (kind, id))
        })
}

enum Entry {
    Group(Delta),
    Principal(principals::Item),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Batch {
    request_id: Uuid,
    requests: Vec<Delta>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Delta {
    name: String,
    etag: String,
    #[serde(default)]
    add: Vec<String>,
    #[serde(default)]
    remove: Vec<String>,
}

impl Batch {
    /// Normalize sets within a delta, preserving group order for inputIndex and replay.
    fn normalize(&mut self, members: impl Fn(Vec<String>) -> S3Result<Vec<String>>) -> S3Result<[u8; 32]> {
        if !uuid_v4(self.request_id) || !(1..=LIMIT).contains(&self.requests.len()) {
            return Err(s3_error!(InvalidArgument));
        }
        let mut names = HashSet::new();
        for delta in &mut self.requests {
            let group = delta.name.strip_prefix("groups/").ok_or_else(|| s3_error!(InvalidArgument))?;
            if !valid_id(group)
                || group.len() > MAX_IAM_PATH_SEGMENT_BYTES
                || !names.insert(group.to_owned())
                || !valid_etag(&delta.etag)
                || !(1..=LIMIT).contains(&(delta.add.len() + delta.remove.len()))
            {
                return Err(s3_error!(InvalidArgument));
            }
            delta.name = group.to_owned();
            for direction in [&mut delta.add, &mut delta.remove] {
                *direction = members(std::mem::take(direction))?;
                direction.sort_unstable();
            }
            let mut unique = HashSet::new();
            if !delta.add.iter().chain(&delta.remove).all(|member| unique.insert(member)) {
                return Err(s3_error!(InvalidArgument));
            }
        }
        let canonical = serde_json::to_vec(&self.requests).map_err(|_| s3_error!(ServiceUnavailable))?;
        Ok(Sha256::digest(canonical).into())
    }
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Actions {
    add: bool,
    remove: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    grant: Option<principals::Grant>,
}

impl Actions {
    fn valid(self, kind: Kind) -> bool {
        match self.grant {
            Some(grant) => grant.kind() == kind && !self.add && !self.remove,
            None => kind == Kind::Groups && (self.add || self.remove),
        }
    }

    fn covers(self, delta: &Delta) -> bool {
        (delta.add.is_empty() || self.add) && (delta.remove.is_empty() || self.remove)
    }

    /// Do not queue an operation that cannot perform any of its changes. A denied
    /// direction can never become executable just because a policy changes later.
    async fn admit(req: &AdminRequest, requests: &[Delta]) -> S3Result<Self> {
        let directory = DirectoryRequest::resolve(req).await?;
        let mut allowed = Self::default();
        for (needed, granted, action) in [
            (
                requests.iter().any(|d| !d.add.is_empty()),
                &mut allowed.add,
                AdminAction::AddUserToGroupAdminAction,
            ),
            (
                requests.iter().any(|d| !d.remove.is_empty()),
                &mut allowed.remove,
                AdminAction::RemoveUserFromGroupAdminAction,
            ),
        ] {
            if needed {
                match directory.require(action, None).await {
                    Ok(()) => *granted = true,
                    Err(error) if error.code() == &S3ErrorCode::AccessDenied => {}
                    Err(error) => return Err(error),
                }
            }
        }
        if !requests.iter().any(|delta| allowed.covers(delta)) {
            return Err(s3_error!(AccessDenied));
        }
        Ok(allowed)
    }

    async fn require(self, directory: &DirectoryRequest<'_>) -> S3Result<()> {
        if let Some(grant) = self.grant {
            return grant.require(directory).await;
        }
        if self.add {
            directory.require(AdminAction::AddUserToGroupAdminAction, None).await?;
        }
        if self.remove {
            directory.require(AdminAction::RemoveUserFromGroupAdminAction, None).await?;
        }
        Ok(())
    }
}

// Keep an operation bound to the signing session and, for long-lived keys, to
// the account generation. A newly created user with the old name is a different owner.
pub(in crate::admin::handlers) async fn owner(req: &AdminRequest) -> S3Result<[u8; 32]> {
    let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
    let cred = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
    let caller = caller_digest(req)?;
    // Service accounts carry a JWT in `session_token` and root-owned service
    // accounts carry `info.is_owner = true`; bind all service accounts (like
    // regular users) to their current IAM generation/timestamp.
    if !cred.is_service_account() && (info.is_owner || !cred.session_token.is_empty()) {
        return Ok(caller);
    }
    let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let (identity, valid) = rustfs_iam::sys::with_scoped_root_credentials(
        app.action_credentials().get(),
        app.iam().handle().check_key(&cred.access_key),
    )
    .await
    .map_err(|_| s3_error!(ServiceUnavailable))?;
    let identity = identity.filter(|_| valid).ok_or_else(|| s3_error!(AccessDenied))?;
    let mut digest = Sha256::new();
    digest.update(caller);
    if let Some(generation) = identity.sts_generation {
        digest.update(generation);
    } else if let Some(updated) = identity.update_at {
        digest.update(updated.unix_timestamp_nanos().to_be_bytes());
    } else {
        return Err(s3_error!(AccessDenied));
    }
    Ok(digest.finalize().into())
}

#[async_trait::async_trait]
impl Operation for BatchModifyGroupMembersV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let mut batch: Batch = read_limited_json_body(&mut req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
        let digest = batch.normalize(|members| checked_members(&req, members))?;
        let actions = Actions::admit(&req, &batch.requests).await?;
        let key = Key::new(&store, owner(&req).await?, batch.request_id, Kind::Groups);
        submit(req, store, key, digest, actions, batch.requests.into_iter().map(Entry::Group).collect()).await
    }
}

async fn submit(
    req: AdminRequest,
    store: Arc<ECStore>,
    key: Key,
    digest: [u8; 32],
    actions: Actions,
    requests: Vec<Entry>,
) -> S3Result<AdminResponse> {
    let _guards = standalone_write(store.clone()).await?;
    if let Some(receipt) = key.read(&store).await? {
        return replay(&req, &store, receipt, digest).await;
    }
    let worker = Worker::reserve()?;
    let receipt = Receipt::new(key, digest, worker.id(), actions, requests.len());
    match receipt.create(store.clone()).await {
        Ok(()) => {
            // Moving the request into the worker preserves the original context for
            // authorization. Disconnecting the HTTP client cannot restart the job.
            let response = receipt.render()?;
            tokio::spawn(run(req, store, worker, receipt, requests));
            owned_json_response(StatusCode::OK, &response)
        }
        Err(StorageError::PreconditionFailed) => {
            let previous = key.read(&store).await?.ok_or_else(|| s3_error!(ServiceUnavailable))?;
            replay(&req, &store, previous, digest).await
        }
        Err(_) => Err(s3_error!(ServiceUnavailable)),
    }
}

async fn replay(req: &AdminRequest, store: &Arc<ECStore>, receipt: Receipt, digest: [u8; 32]) -> S3Result<AdminResponse> {
    receipt.authorize(req).await?;
    if receipt.digest != digest {
        return Err(claim_error(StorageError::PreconditionFailed));
    }
    owned_json_response(StatusCode::OK, &receipt.observe(store).await?.render()?)
}

async fn run(mut req: AdminRequest, store: Arc<ECStore>, worker: Worker, receipt: Receipt, requests: Vec<Entry>) {
    for (index, delta) in requests.into_iter().enumerate() {
        let Ok(_guards) = standalone_write(store.clone()).await else {
            return;
        };
        let Ok(current) = receipt.key.transition(&store, Transition::Start(worker.id(), index)).await else {
            return;
        };
        if current.done() {
            return;
        }
        let outcome = match apply(&mut req, &store, &receipt, delta).await {
            Ok(result) => result,
            Err(error) if error.code() == &S3ErrorCode::AccessDenied => Outcome::Denied,
            Err(_) => Outcome::Unavailable,
        };
        if receipt
            .key
            .transition(&store, Transition::Finish(worker.id(), index, outcome))
            .await
            .is_err()
        {
            // Never replay a mutation after losing its completion receipt.
            return;
        }
    }
}

async fn apply(req: &mut AdminRequest, store: &Arc<ECStore>, receipt: &Receipt, entry: Entry) -> S3Result<Outcome> {
    let current = authenticate_settings_request(req).await?;
    if !Arc::ptr_eq(&current, store) || owner(req).await? != receipt.key.caller {
        return Err(s3_error!(AccessDenied));
    }
    let delta = match entry {
        Entry::Group(delta) if receipt.actions.grant.is_none() && receipt.actions.covers(&delta) => delta,
        Entry::Group(_) => return Ok(Outcome::Denied),
        Entry::Principal(item) => return principals::apply(req, store, receipt, item).await,
    };
    let directory = DirectoryRequest::resolve(req).await?;
    Actions {
        add: !delta.add.is_empty(),
        remove: !delta.remove.is_empty(),
        grant: None,
    }
    .require(&directory)
    .await?;
    let context = directory.context()?;
    let iam = context.iam().handle();
    let change = GroupChange::ModifyMembers {
        add: delta.add,
        remove: delta.remove,
    };
    let affected = changed_members(&change);
    let group = &delta.name;
    let result = iam
        .update_group_if_revision(group, |revision| group_etag(store.id, group, revision) == delta.etag, change)
        .await;
    Ok(match result {
        Ok(updated) => match revoke_group_members(context, affected.as_deref().unwrap_or(&updated.members)).await {
            Ok(()) => Outcome::Succeeded,
            // The group is durable. A failure here must not invite a second write.
            Err(_) => Outcome::Unconfirmed,
        },
        Err(IamError::GroupRevisionMismatch) => Outcome::Conflict,
        Err(IamError::NoSuchGroup(_) | IamError::NoSuchUser(_)) => Outcome::NotFound,
        Err(IamError::IAMActionNotAllowed | IamError::InvalidArgument) => Outcome::Invalid,
        Err(IamError::GroupRevisionUnavailable) => Outcome::Unavailable,
        Err(_) => Outcome::Unconfirmed,
    })
}

pub(in crate::admin::handlers) async fn get(req: &AdminRequest, store: &Arc<ECStore>, kind: Kind, id: Uuid) -> S3Result<Receipt> {
    let key = Key::new(store, owner(req).await?, id, kind);
    let receipt = key
        .read(store)
        .await?
        .ok_or_else(|| s3_error!(NoSuchKey, "operation not found"))?;
    receipt.authorize(req).await?;
    receipt.observe(store).await
}

pub(in crate::admin::handlers) async fn list_ids(
    store: Arc<ECStore>,
    caller: &[u8; 32],
    kind: Kind,
    after: Option<Uuid>,
    continuation: Option<String>,
) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
    let prefix = receipt::prefix(store.id, caller, kind);
    crate::admin::handlers::operation_claims_v5::list_operation_ids(store, prefix, after, continuation).await
}

pub(in crate::admin::handlers) async fn cancel(req: &AdminRequest, store: &Arc<ECStore>, kind: Kind, id: Uuid) -> S3Result<()> {
    let _guards = standalone_write(store.clone()).await?;
    let receipt = get(req, store, kind, id).await?;
    if !receipt.done() {
        receipt.key.transition(store, Transition::Cancel).await?;
    }
    Ok(())
}
