// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Shared selectors and request-scoped authorization for the IAM directory.

use super::pagination_v5::{DirectoryPage, parse_query, valid_escapes, valid_id};
use super::service_account::{can_fallback_view_access_key_info, may_use_owner_self_service_fallback, request_user_name};
use super::user::should_check_deny_only;
use crate::admin::access_key_identity::guess_user_provider;
use crate::admin::auth::{AdminRequestOrigin, validate_admin_request};
use crate::admin::operation::AdminRequest;
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope};
use crate::admin::service::caller_identity::CallerIdentity;
use percent_encoding::percent_decode_str;
use rustfs_iam::store::object::ObjectStore;
use rustfs_iam::sys::{IamSys, PLUGIN_ATTEMPT_CREDENTIAL_CLAIM, claims_have_policy_boundary, with_scoped_root_credentials};
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Result, s3_error};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;

mod publication;
pub(super) use publication::IamWrite;

pub(super) async fn authorize(req: &AdminRequest, action: AdminAction) -> S3Result<Arc<IamSys<ObjectStore>>> {
    let directory = DirectoryRequest::resolve(req).await?;
    directory.require(action, None).await?;
    Ok(directory.context()?.iam().handle())
}

/// Publish after releasing the IAM edit guards, even if the committed
/// value could not be read back. Keep the original error in that case.
pub(super) async fn confirm_iam_change<T>(
    committed: S3Result<T>,
    changed: bool,
    revoke: impl Future<Output = S3Result<()>>,
) -> S3Result<T> {
    if !changed {
        return committed;
    }
    let publication = revoke.await;
    let value = committed?;
    publication?;
    Ok(value)
}

/// Resolve the signer once. Every section still requires its own IAM action.
pub(super) struct DirectoryRequest<'a> {
    req: &'a AdminRequest,
    app: Arc<AppContext>,
    caller: CallerIdentity,
}

impl<'a> DirectoryRequest<'a> {
    pub(super) async fn resolve(req: &'a AdminRequest) -> S3Result<Self> {
        let envelope = req.envelope();
        let app = app_context_from_envelope(envelope).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let caller = CallerIdentity::resolve_envelope_with_context(envelope).await?;
        let claims = caller.credentials.claims_or_empty();
        if ["rustfs:table-bucket", "rustfs:table-id", "rustfs:credential-scope-prefix"]
            .iter()
            .any(|key| claims.contains_key(*key))
        {
            return Err(s3_error!(AccessDenied));
        }
        Ok(Self { req, app, caller })
    }

    pub(super) fn context(&self) -> S3Result<&AppContext> {
        if !self.app.iam().is_ready()
            || !app_context_from_envelope(self.req.envelope()).is_some_and(|current| Arc::ptr_eq(&current, &self.app))
        {
            return Err(s3_error!(ServiceUnavailable));
        }
        Ok(&self.app)
    }

    pub(super) fn shared_context(&self) -> S3Result<Arc<AppContext>> {
        self.context()?;
        Ok(Arc::clone(&self.app))
    }

    pub(super) fn disabled(&self, method: &str) -> bool {
        self.req
            .disabled_v5_methods
            .as_deref()
            .unwrap_or_default()
            .iter()
            .any(|item| item == method)
    }

    pub(super) fn owns_access_key(&self, account: &rustfs_credentials::Credentials) -> bool {
        can_fallback_view_access_key_info(&self.caller.credentials, account)
    }

    pub(super) fn caller(&self) -> &CallerIdentity {
        &self.caller
    }

    pub(super) fn signing_key(&self) -> &str {
        &self.caller.credentials.access_key
    }

    pub(super) fn parent_key(&self) -> &str {
        request_user_name(&self.caller.credentials)
    }

    pub(super) fn is_current_user(&self, id: &str) -> bool {
        self.signing_key() == id
            || crate::admin::service::caller_identity::session_parent_identity(&self.caller.credentials) == Some(id)
    }

    pub(super) fn access_key_provider(&self) -> &'static str {
        guess_user_provider(&self.caller.credentials)
    }

    fn permits_self_service(&self) -> bool {
        let claims = self.caller.credentials.claims_or_empty();
        !self.caller.federated && !claims_have_policy_boundary(claims) && !claims.contains_key(PLUGIN_ATTEMPT_CREDENTIAL_CLAIM)
    }

    pub(super) fn service_account_self_target(&self) -> Option<&str> {
        (self.permits_self_service() && may_use_owner_self_service_fallback(&self.caller.credentials)).then(|| self.signing_key())
    }

    pub(super) async fn require(&self, action: AdminAction, self_target: Option<&str>) -> S3Result<()> {
        let cred = &self.caller.credentials;
        let deny_only = self_target.is_some_and(|id| match action {
            AdminAction::GetUserAdminAction => self.permits_self_service() && should_check_deny_only(id, cred),
            // An explicit list parent compares to the signing key before resolving the parent.
            AdminAction::ListServiceAccountsAdminAction | AdminAction::RemoveServiceAccountAdminAction => {
                self.service_account_self_target() == Some(id)
            }
            _ => false,
        });
        let owner = self.caller.is_owner && cred.session_token.is_empty() && !cred.is_service_account();
        let root = self
            .context()?
            .action_credentials()
            .get()
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        with_scoped_root_credentials(
            Some(root),
            validate_admin_request(
                self.req.headers(),
                cred,
                owner,
                deny_only,
                vec![Action::AdminAction(action)],
                AdminRequestOrigin::with_server_context(self.req.envelope()),
            ),
        )
        .await
    }
}

pub(super) fn name(collection: &str, id: &str) -> String {
    format!("{collection}/{id}")
}

#[derive(Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(super) enum UserView {
    #[default]
    Basic,
    Detail,
    Access,
    WithParentPolicy,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Detail {
    view: Option<UserView>,
}

pub(super) const MAX_IAM_PATH_SEGMENT_BYTES: usize = 255;

fn parse_member(path: &str, query: Option<&str>, collection: &str) -> S3Result<(String, UserView)> {
    let invalid = || s3_error!(InvalidArgument, "invalid directory resource");
    let detail: Detail = parse_query(query)?;
    match (collection, &detail.view) {
        (_, None)
        | ("users", Some(UserView::Basic | UserView::Detail | UserView::Access))
        | ("serviceAccounts", Some(UserView::Basic | UserView::WithParentPolicy)) => {}
        _ => return Err(invalid()),
    }
    let raw = path
        .strip_prefix("/rustfs/admin/v5/")
        .and_then(|tail| tail.strip_prefix(collection))
        .and_then(|tail| tail.strip_prefix('/'))
        .filter(|id| valid_escapes(id))
        .ok_or_else(invalid)?;
    // A path is not a form: preserve '+' and decode exactly one UTF-8 segment.
    let id = percent_decode_str(raw).decode_utf8().map_err(|_| invalid())?;
    if !valid_id(&id) || (collection == "groups" && id.len() > MAX_IAM_PATH_SEGMENT_BYTES) {
        return Err(invalid());
    }
    Ok((id.into_owned(), detail.view.unwrap_or_default()))
}

pub(super) fn member(req: &AdminRequest, collection: &str) -> S3Result<String> {
    parse_member(req.uri().path(), req.uri().query(), collection).map(|(id, _)| id)
}

pub(super) fn provider_target_id(path: &str, action: &str) -> S3Result<String> {
    let path = path.strip_suffix(action).ok_or_else(|| s3_error!(InvalidArgument))?;
    parse_member(path, None, "identityProviders").map(|(id, _)| id)
}

pub(super) fn policy_target_id(path: &str) -> S3Result<String> {
    parse_member(path, None, "policies").map(|(id, _)| id)
}

pub(super) fn user_action_id(path: &str, action: &str) -> S3Result<String> {
    let path = path.strip_suffix(action).ok_or_else(|| s3_error!(InvalidArgument))?;
    let (id, _) = parse_member(path, None, "users")?;
    if id.len() > MAX_IAM_PATH_SEGMENT_BYTES || id.ends_with(rustfs_utils::path::GLOBAL_DIR_SUFFIX) {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(id)
}

pub(super) fn group_action_id(path: &str, action: &str) -> S3Result<String> {
    // Resolve the verb before decoding the ID. An encoded colon is part of a group name.
    let path = path.strip_suffix(action).ok_or_else(|| s3_error!(InvalidArgument))?;
    parse_member(path, None, "groups").map(|(id, _)| id)
}

pub(super) fn service_action_id(path: &str, action: &str) -> S3Result<String> {
    let path = path.strip_suffix(action).ok_or_else(|| s3_error!(InvalidArgument))?;
    let (id, _) = parse_member(path, None, "serviceAccounts")?;
    if id.len() > MAX_IAM_PATH_SEGMENT_BYTES || id.ends_with(rustfs_utils::path::GLOBAL_DIR_SUFFIX) {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(id)
}

pub(super) fn service_account(req: &AdminRequest) -> S3Result<(String, bool)> {
    let (id, view) = parse_member(req.uri().path(), req.uri().query(), "serviceAccounts")?;
    Ok((id, view == UserView::WithParentPolicy))
}

pub(super) fn user(req: &AdminRequest) -> S3Result<(String, UserView)> {
    parse_member(req.uri().path(), req.uri().query(), "users")
}

fn parse_mfa_user(path: &str, query: Option<&str>) -> S3Result<String> {
    if query.is_some_and(|query| !query.is_empty()) {
        return Err(s3_error!(InvalidArgument));
    }
    let parent = path.strip_suffix("/mfa").ok_or_else(|| s3_error!(InvalidArgument))?;
    parse_member(parent, None, "users").map(|(id, _)| id)
}

pub(super) fn mfa_user(req: &AdminRequest) -> S3Result<String> {
    parse_mfa_user(req.uri().path(), req.uri().query())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Query {
    filter: Option<String>,
    order_by: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

fn selection(method: &str, raw: Option<&str>) -> S3Result<DirectoryPage> {
    let collection = match method {
        "ListUsers" => "users",
        "ListGroups" => "groups",
        "ListPolicies" => "policies",
        _ => return Err(s3_error!(InternalError)),
    };
    let query: Query = parse_query(raw)?;
    let descending = match (collection, query.order_by.as_deref()) {
        (_, None) | ("users", Some("name" | "name asc")) => false,
        ("users", Some("name desc")) => true,
        _ => return Err(s3_error!(InvalidArgument, "invalid directory order")),
    };
    DirectoryPage::new(
        collection,
        query.filter.as_deref(),
        descending,
        query.page_size.as_deref(),
        query.page_token,
    )
}

pub(super) fn page<T: Serialize>(
    req: &AdminRequest,
    method: &'static str,
    rows: BTreeMap<String, T>,
) -> S3Result<(Vec<T>, Option<String>)> {
    selection(method, req.uri().query())?.select(req, method, &(), rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[tokio::test]
    async fn iam_readback_failure_still_revokes_and_preserves_the_original_failure() {
        for error in [
            s3_error!(AccessDenied),
            s3_error!(NoSuchResource),
            s3_error!(ServiceUnavailable),
        ] {
            let status = error.status_code();
            let mut published = false;
            let failed = confirm_iam_change::<()>(Err(error), true, async {
                published = true;
                Err(s3_error!(InternalError))
            })
            .await;
            assert!(published);
            assert_eq!(failed.unwrap_err().status_code(), status);
        }
        let rejected = confirm_iam_change::<()>(Err(s3_error!(ServiceUnavailable)), false, async {
            panic!("a rejected edit cannot revoke")
        })
        .await;
        assert_eq!(rejected.unwrap_err().status_code(), Some(http::StatusCode::SERVICE_UNAVAILABLE));
    }

    #[test]
    fn directory_detail_binds_the_path_and_view() {
        let user = "/rustfs/admin/v5/users/team%20+%25%E7%BB%84";
        assert_eq!(
            parse_member(user, Some("view=BASIC"), "users").unwrap(),
            ("team +%组".into(), UserView::Basic)
        );
        assert_eq!(
            parse_member(user, Some("view=DETAIL"), "users").unwrap(),
            ("team +%组".into(), UserView::Detail)
        );
        assert_eq!(parse_mfa_user(&format!("{user}/mfa"), None).unwrap(), "team +%组");
        assert!(parse_mfa_user(&format!("{user}/mfa"), Some("view=BASIC")).is_err());
        assert!(parse_mfa_user(&format!("{user}%2Fmfa"), None).is_err());
        assert_eq!(parse_member("/rustfs/admin/v5/users/%252F", None, "users").unwrap().0, "%2F");
        assert!(parse_member(user, None, "groups").is_err());
        assert_eq!(parse_member(user, Some("view=ACCESS"), "users").unwrap().1, UserView::Access);
        let account = "/rustfs/admin/v5/serviceAccounts/key";
        assert_eq!(
            parse_member(account, Some("view=WITH_PARENT_POLICY"), "serviceAccounts")
                .unwrap()
                .1,
            UserView::WithParentPolicy
        );
        assert!(parse_member(account, Some("view=ACCESS"), "serviceAccounts").is_err());
        for query in [
            "view=WITH_PARENT_POLICY",
            "view=BASIC&view=DETAIL",
            "accessKey=bob",
            "view=BASIC&",
            "view",
        ] {
            assert!(parse_member(user, Some(query), "users").is_err());
        }
        assert!(parse_member("/rustfs/admin/v5/groups/dev", Some("view=BASIC"), "groups").is_err());
        for id in [
            "", ".", "%2E.", "%2f", "%5c", "%00", "%09", "a/b", "a/", "a%20", "%", "%z0", "%fF",
        ] {
            assert!(parse_member(&format!("/rustfs/admin/v5/users/{id}"), None, "users").is_err());
        }
    }

    #[test]
    fn directory_selectors_are_collection_specific() {
        assert!(selection("ListUsers", Some("orderBy=name+desc&filter=name%3A%22Li%22&pageSize=501")).is_ok());
        assert!(selection("ListGroups", None).is_ok());
        for query in [
            "orderBy=name",
            "view=BASIC",
            "filter=name%3D%22users%2FTeam%22",
            "filter=members%3A%22a%22",
            "filter=name%3A%22%F0%22",
            "filter=name%3A%22%xy%22",
            "pageToken=a&pageToken=b",
            "pageSize=0&pageSize=2",
        ] {
            assert!(selection("ListGroups", Some(query)).is_err(), "{query}");
        }
    }

    proptest! {
        #[test]
        fn directory_member_round_trips_one_segment(id in ".{0,256}", account in any::<bool>()) {
            let raw = percent_encoding::utf8_percent_encode(&id, percent_encoding::NON_ALPHANUMERIC);
            let collection = if account { "serviceAccounts" } else { "groups" };
            let view = account.then_some("view=BASIC");
            let parsed = parse_member(&format!("/rustfs/admin/v5/{collection}/{raw}"), view, collection);
            if valid_id(&id) {
                prop_assert_eq!(parsed.unwrap().0, id);
            } else {
                prop_assert!(parsed.is_err());
            }
        }

        #[test]
        fn directory_user_mfa_accepts_only_one_segment_and_no_query(id in ".{0,256}", query in ".{1,128}") {
            let raw = percent_encoding::utf8_percent_encode(&id, percent_encoding::NON_ALPHANUMERIC);
            let path = format!("/rustfs/admin/v5/users/{raw}/mfa");
            prop_assert!(parse_mfa_user(&path, Some(&query)).is_err());
            let parsed = parse_mfa_user(&path, None);
            if valid_id(&id) {
                prop_assert_eq!(parsed.unwrap(), id);
            } else {
                prop_assert!(parsed.is_err());
            }
        }

        #[test]
        fn directory_user_view_rejects_unknown_and_duplicate_values(value in ".{0,128}") {
            let path = "/rustfs/admin/v5/users/test";
            let raw = percent_encoding::utf8_percent_encode(&value, percent_encoding::NON_ALPHANUMERIC);
            let query = format!("view={raw}");
            prop_assert_eq!(parse_member(path, Some(&query), "users").is_ok(), matches!(value.as_str(), "BASIC" | "DETAIL" | "ACCESS"));
            let duplicate = format!("{query}&view=DETAIL");
            prop_assert!(parse_member(path, Some(&duplicate), "users").is_err());
        }

        #[test]
        fn directory_query_rejects_extra_selectors(raw in ".{0,256}") {
            let invalid = format!("unknown={raw}");
            prop_assert!(selection("ListPolicies", Some(&invalid)).is_err());
            let _ = selection("ListUsers", Some(&raw));
        }
    }
}
