// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Read direct IAM assignments. Inherited policies belong to the group row.

pub(in crate::admin::handlers) mod edit;

use super::split_policy_names;
use crate::admin::handlers::admin_v5::{can_write_local_settings, read_limited_json_body, supports_revisioned_writes};
use crate::admin::handlers::bucket_settings_v5::present_value;
use crate::admin::handlers::iam_directory_v5::{DirectoryRequest, MAX_IAM_PATH_SEGMENT_BYTES, name};
use crate::admin::handlers::pagination_v5::{DirectoryPage, valid_id};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::utils::owned_json_response;
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_iam::store::UserType;
use rustfs_iam::sys::PolicyBindingRecord;
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use time::OffsetDateTime;
use uuid::Uuid;

pub(in crate::admin::handlers) struct SearchPolicyBindingsV5Handler;

#[derive(Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Provider {
    #[default]
    Builtin,
    Ldap,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Search {
    #[serde(default)]
    provider: Provider,
    #[serde(default, deserialize_with = "present_value")]
    principals: Option<Vec<String>>,
    #[serde(default, deserialize_with = "present_value")]
    policies: Option<Vec<String>>,
    #[serde(default)]
    page_size: u32,
    #[serde(default, deserialize_with = "present_value")]
    page_token: Option<String>,
}

#[derive(Serialize)]
struct Selection {
    provider: Provider,
    principals: BTreeSet<String>,
    policies: BTreeSet<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::admin::handlers) struct PolicyBinding {
    principal: String,
    policies: Vec<String>,
    etag: String,
}

impl PolicyBinding {
    pub(in crate::admin::handlers) fn revision(deployment: Uuid, principal: &str, binding: &PolicyBindingRecord) -> String {
        let mut hash = Sha256::new();
        hash.update(b"rustfs.admin.v5.policy-binding.builtin.v2");
        hash.update(deployment.as_bytes());
        hash.update(binding.principal_revision);
        hash.update(binding.mapping_revision.unwrap_or_default());
        hash.update(principal.as_bytes());
        for policy in &binding.policies {
            hash.update([0]);
            hash.update(policy.as_bytes());
        }
        format!("\"{}\"", faster_hex::hex_string(&hash.finalize()))
    }

    fn from_record(deployment: Uuid, principal: String, record: &PolicyBindingRecord) -> S3Result<Self> {
        if record.policies.iter().any(|id| !valid_segment(id) || id.contains(',')) {
            return Err(s3_error!(ServiceUnavailable));
        }
        Ok(Self {
            etag: Self::revision(deployment, &principal, record),
            principal,
            policies: record.policies.iter().map(|id| name("policies", id)).collect(),
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SearchResponse {
    policy_bindings: Vec<PolicyBinding>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

fn valid_segment(id: &str) -> bool {
    id.len() <= MAX_IAM_PATH_SEGMENT_BYTES && valid_id(id)
}

fn selectors(values: Option<Vec<String>>, collections: &[&str]) -> S3Result<BTreeSet<String>> {
    let Some(values) = values else { return Ok(BTreeSet::new()) };
    if !(1..=100).contains(&values.len()) {
        return Err(s3_error!(InvalidArgument));
    }
    for value in &values {
        let Some((kind, id)) = value.split_once('/') else { return Err(s3_error!(InvalidArgument)) };
        if !collections.contains(&kind) || !valid_segment(id) || (kind == "policies" && id.contains(',')) {
            return Err(s3_error!(InvalidArgument));
        }
    }
    Ok(values.into_iter().collect())
}

impl Search {
    fn parse(self) -> S3Result<(Selection, DirectoryPage)> {
        let selection = Selection {
            provider: self.provider,
            principals: selectors(self.principals, &["users", "groups"])?,
            policies: selectors(self.policies, &["policies"])?,
        };
        let page = DirectoryPage::new("policyBindings", None, false, Some(&self.page_size.to_string()), self.page_token)?;
        // The legacy LDAP route aliases the built-in handler. Neither a DN-like
        // name nor a temporary credential's parent proves directory provenance.
        if selection.provider == Provider::Ldap {
            let mut error = S3Error::new(S3ErrorCode::Custom("LdapBindingSourceUnavailable".into()));
            error.set_status_code(StatusCode::PRECONDITION_FAILED);
            return Err(error);
        }
        Ok((selection, page))
    }
}

impl Selection {
    fn matches_principal(&self, principal: &str) -> bool {
        self.principals.is_empty() || self.principals.contains(principal)
    }

    fn binding(
        &self,
        deployment: Uuid,
        principal: String,
        direct: &str,
        updated: OffsetDateTime,
    ) -> S3Result<Option<PolicyBinding>> {
        let mut policies = split_policy_names(direct);
        if policies.iter().any(|id| !valid_segment(id)) {
            return Err(s3_error!(ServiceUnavailable));
        }
        policies.sort_unstable();
        policies.dedup();
        let policies: Vec<_> = policies.into_iter().map(|id| name("policies", &id)).collect();
        // Select whole bindings, never a filtered subset that a client could
        // mistake for the complete set of policies when editing the principal.
        if (policies.is_empty() && self.principals.is_empty())
            || (!self.policies.is_empty() && !policies.iter().any(|p| self.policies.contains(p)))
        {
            return Ok(None);
        }
        let revision = serde_json::to_vec(&(
            "rustfs.admin.v5.policy-binding.v1",
            deployment,
            &self.provider,
            &principal,
            updated.unix_timestamp_nanos(),
            &policies,
        ))
        .map_err(|_| s3_error!(InternalError))?;
        let etag = format!("\"{}\"", faster_hex::hex_string(&Sha256::digest(revision)));
        Ok(Some(PolicyBinding {
            principal,
            policies,
            etag,
        }))
    }

    async fn rows(&self, directory: &DirectoryRequest<'_>) -> S3Result<BTreeMap<String, PolicyBinding>> {
        let context = directory.context()?;
        let deployment = context.object_store().id;
        if deployment.is_nil() {
            return Err(s3_error!(ServiceUnavailable));
        }
        let iam = context.iam().handle();
        let mut rows = BTreeMap::new();
        // Querying an existing direct grant needs any mapping-list permission.
        // Empty results would also reveal principal existence, so require the
        // corresponding directory permission and an explicit selection.
        let empty = !self.principals.is_empty() && self.policies.is_empty();
        let empty_users = empty && supports_revisioned_writes(&context.object_store()) && may_list(directory, false).await?;
        let empty_groups = empty && can_write_local_settings(&context.object_store()) && may_list(directory, true).await?;
        // list_users reads regular users and their direct assignments from
        // the same publication. It omits temporary and service credentials.
        if self.principals.is_empty() || self.principals.iter().any(|p| p.starts_with("users/")) {
            for (id, user) in iam.list_users().await.map_err(|_| s3_error!(ServiceUnavailable))? {
                let principal = name("users", &id);
                if !valid_segment(&id) || !self.matches_principal(&principal) {
                    continue;
                }
                if let Some(direct) = user
                    .policy_name
                    .or_else(|| (empty_users && id.len() <= 250).then(String::new))
                {
                    let updated = if direct.is_empty() {
                        if !empty_users {
                            continue;
                        }
                        OffsetDateTime::UNIX_EPOCH
                    } else {
                        user.updated_at.ok_or_else(|| s3_error!(ServiceUnavailable))?
                    };
                    if let Some(binding) = self.binding(deployment, principal, &direct, updated)? {
                        rows.insert(binding.principal.clone(), binding);
                    }
                }
            }
        }
        // A mapping alone is not a group. Only look up the group partition
        // for names present in the local group index.
        if self.principals.is_empty() || self.principals.iter().any(|p| p.starts_with("groups/")) {
            for id in iam.group_statuses().map_err(|_| s3_error!(ServiceUnavailable))?.into_keys() {
                let principal = name("groups", &id);
                if !valid_segment(&id) || !self.matches_principal(&principal) {
                    continue;
                }
                let direct = iam.get_mapped_policy_record(&id, UserType::Reg, true).await;
                let (policies, updated) = match direct {
                    Some(ref direct) if !direct.policies.is_empty() => (&*direct.policies, direct.update_at),
                    _ if empty_groups && id.len() <= 250 => ("", OffsetDateTime::UNIX_EPOCH),
                    _ => continue,
                };
                if let Some(binding) = self.binding(deployment, principal, policies, updated)? {
                    rows.insert(binding.principal.clone(), binding);
                }
            }
        }
        Ok(rows)
    }
}

async fn may_list(directory: &DirectoryRequest<'_>, group: bool) -> S3Result<bool> {
    let (method, action) = if group {
        ("ListGroups", AdminAction::ListGroupsAdminAction)
    } else {
        ("ListUsers", AdminAction::ListUsersAdminAction)
    };
    if directory.disabled(method) {
        return Ok(false);
    }
    match directory.require(action, None).await {
        Ok(()) => Ok(true),
        Err(error) if error.code() == &S3ErrorCode::AccessDenied => Ok(false),
        Err(error) => Err(error),
    }
}

async fn bind_generations(directory: &DirectoryRequest<'_>, rows: &mut [PolicyBinding]) -> S3Result<()> {
    let context = directory.context()?;
    let store = context.object_store();
    if !supports_revisioned_writes(&store) {
        return Ok(());
    }
    let local_groups = can_write_local_settings(&store);
    let iam = context.iam().handle();
    // Keep directory selection and pagination in the cache. Read at most
    // one page of direct assignments and never mix a stale set with a new tag.
    for row in rows.iter_mut() {
        let (kind, id) = row.principal.split_once('/').ok_or_else(|| s3_error!(ServiceUnavailable))?;
        if id.len() > 250 || (kind == "groups" && !local_groups) {
            continue;
        }
        let record = iam
            .policy_binding_record(id, kind == "groups")
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        let current = PolicyBinding::from_record(store.id, row.principal.clone(), &record)?;
        if current.policies != row.policies {
            return Err(s3_error!(ServiceUnavailable));
        }
        row.etag = current.etag;
    }
    for group in [true, false] {
        if rows
            .iter()
            .any(|row| row.policies.is_empty() && row.principal.starts_with("groups/") == group)
            && !may_list(directory, group).await?
        {
            return Err(s3_error!(AccessDenied));
        }
    }
    Ok(())
}

async fn authorize(directory: &DirectoryRequest<'_>) -> S3Result<()> {
    for action in [
        AdminAction::ListGroupsAdminAction,
        AdminAction::ListUsersAdminAction,
        AdminAction::ListUserPoliciesAdminAction,
    ] {
        match directory.require(action, None).await {
            Ok(()) => return Ok(()),
            Err(error) if error.code() == &S3ErrorCode::AccessDenied => {}
            Err(error) => return Err(error),
        }
    }
    Err(s3_error!(AccessDenied))
}

#[async_trait::async_trait]
impl Operation for SearchPolicyBindingsV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.method() != Method::POST {
            return Err(s3_error!(MethodNotAllowed));
        }
        let search: Search = read_limited_json_body(&mut req, 64 * 1024).await?;
        let directory = DirectoryRequest::resolve(&req).await?;
        authorize(&directory).await?;
        let (selection, page) = search.parse()?;
        let rows = selection.rows(&directory).await?;
        let (mut policy_bindings, next_page_token) = page.select(&req, "SearchPolicyBindings", &selection, rows)?;
        bind_generations(&directory, &mut policy_bindings).await?;
        authorize(&directory).await?;
        owned_json_response(
            StatusCode::OK,
            &SearchResponse {
                policy_bindings,
                next_page_token,
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use proptest::prelude::*;
    use serde_json::{Value, json};

    fn selection(input: Value) -> S3Result<Selection> {
        serde_json::from_value::<Search>(input)
            .map_err(|_| s3_error!(InvalidRequest))?
            .parse()
            .map(|(selection, _)| selection)
    }

    #[test]
    fn search_policy_bindings_selectors_are_typed_and_bounded() {
        let id = format!("users/{}", "例".repeat(85));
        let selected =
            selection(json!({"principals":[id, "groups/%2F+a", id], "policies":["policies/x", "policies/x"]})).unwrap();
        assert_eq!(selected.principals.len(), 2);
        assert!(selected.matches_principal("groups/%2F+a"));
        assert!(!selected.matches_principal("groups// a"));
        assert_eq!(selected.policies.len(), 1);
        assert!(selection(json!({"principals":vec!["users/a";100]})).is_ok());
        for invalid in [
            json!({"provider":"sts"}),
            json!({"provider":null}),
            json!({"provider":"LDAP"}),
            json!({"principals":null}),
            json!({"principals":[]}),
            json!({"policies":[]}),
            json!({"principals":[format!("{id}a")]}),
            json!({"principals":vec!["groups/a";101]}),
            json!({"principals":["users/a","ldap/users/a"]}),
            json!({"principals":["groups/.."]}),
            json!({"principals":["users/"]}),
            json!({"principals":["users/a/b"]}),
            json!({"principals":["a"]}),
            json!({"principals":["policies/a"]}),
            json!({"policies":["users/a"]}),
            json!({"policies":["policies/a,b"]}),
            json!({"policies":[null]}),
            json!({"pageSize":-1}),
            json!({"pageToken":null}),
            json!({"unknown":true}),
        ] {
            assert!(selection(invalid.clone()).is_err(), "{invalid}");
        }
        let ldap = selection(json!({"provider":"ldap"})).err().unwrap();
        assert_eq!(ldap.status_code(), Some(StatusCode::PRECONDITION_FAILED));
        assert_eq!(ldap.code().as_str(), "LdapBindingSourceUnavailable");
    }

    #[test]
    fn search_policy_bindings_etag_covers_the_entire_direct_assignment() {
        let deployment = Uuid::new_v4();
        let updated = OffsetDateTime::UNIX_EPOCH;
        let all = selection(json!({})).unwrap();
        let only_a = selection(json!({"policies":["policies/a"]})).unwrap();
        let tag = |deployment, principal: &str, value, updated| {
            all.binding(deployment, principal.to_owned(), value, updated)
                .unwrap()
                .unwrap()
                .etag
        };
        let selected = only_a
            .binding(deployment, "groups/one".into(), "b,a,b", updated)
            .unwrap()
            .unwrap();
        assert_eq!(selected.policies, ["policies/a", "policies/b"]);
        assert_eq!(selected.etag, tag(deployment, "groups/one", "a,b", updated));
        assert_ne!(selected.etag, tag(deployment, "groups/one", "a,c", updated));
        assert_ne!(selected.etag, tag(deployment, "users/one", "a,b", updated));
        assert_ne!(selected.etag, tag(Uuid::new_v4(), "groups/one", "a,b", updated));
        assert_ne!(selected.etag, tag(deployment, "groups/one", "a,b", updated + time::Duration::NANOSECOND));
        assert!(
            only_a
                .binding(deployment, "groups/one".into(), "aa", updated)
                .unwrap()
                .is_none()
        );
        assert!(all.binding(deployment, "groups/one".into(), "", updated).unwrap().is_none());
        assert!(
            all.binding(deployment, "groups/one".into(), "a,malformed/b", updated)
                .is_err()
        );
    }

    #[tokio::test]
    async fn search_policy_bindings_rejects_query_duplicate_members_and_wrong_method() {
        for (method, path, body) in [
            (Method::GET, "/policyBindings:search", "{}"),
            (Method::POST, "/policyBindings:search?provider=builtin", "{}"),
            (Method::POST, "/policyBindings:search", r#"{"provider":"builtin","provider":"ldap"}"#),
            (Method::POST, "/policyBindings:search", "[]"),
        ] {
            let request = TestRequest::new(method, path)
                .header("content-type", "application/json")
                .body(body)
                .build();
            let error = SearchPolicyBindingsV5Handler.call(request, Params::new()).await.unwrap_err();
            assert!(matches!(error.code(), S3ErrorCode::MethodNotAllowed | S3ErrorCode::InvalidRequest));
        }
    }

    proptest! {
        #[test]
        fn search_policy_bindings_rejects_extra_path_segments(left in ".{0,40}", right in ".{0,40}") {
            let invalid = format!("users/{left}/{right}");
            prop_assert!(selectors(Some(vec![invalid]), &["users","groups"]).is_err());
        }
    }
}
