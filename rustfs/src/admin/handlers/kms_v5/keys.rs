// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Key inventory and detail reads preserve KMS actions and key scope.
//! The provider admits individual keys before applying its page boundary.

use super::super::{
    bucket_settings_v5::authenticate_settings_request,
    kms_keys::{ListKeyAccess, key_admin_error_status},
    pagination_v5::{PageScope, page_size, parse_query, valid_escapes},
};
use super::{
    AdminRequest, AdminResourceScope, AdminResponse, KmsAdminAudit, Operation, app_context_from_envelope,
    authorize_authenticated_admin_envelope_with_context_and_scope, owned_json_response,
};
use crate::kms_deletion_gate::collect_key_impact;
use http::StatusCode;
use matchit::Params;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use rustfs_kms::{
    KeyImpactReport, KmsAuditOperation, KmsError,
    backends::KeyListAccess,
    types::{KeyInfo, KeyState, KeyStatus, KeyUsage, ListKeysRequest},
};
use rustfs_policy::policy::action::{Action, KmsAction};
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;

pub(in crate::admin::handlers) struct ListKmsKeysV5Handler;
pub(in crate::admin::handlers) struct GetKmsKeyV5Handler;

const SEGMENT: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~');

pub(super) fn valid_id(id: &str) -> bool {
    !id.trim().is_empty() && id.len() <= 2048 && !matches!(id, "." | "..") && !id.chars().any(char::is_control)
}

pub(super) fn key_id(path: &str) -> S3Result<String> {
    let raw = path
        .strip_prefix("/rustfs/admin/v5/kmsKeys/")
        .filter(|part| !part.contains('/') && valid_escapes(part))
        .ok_or_else(|| s3_error!(InvalidArgument))?;
    let id = percent_decode_str(raw)
        .decode_utf8()
        .map_err(|_| s3_error!(InvalidArgument))?;
    if !valid_id(&id) {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(id.into_owned())
}

pub(super) fn encode_id(id: &str) -> percent_encoding::PercentEncode<'_> {
    utf8_percent_encode(id, SEGMENT)
}

fn key(id: &str, state: &str, usage: &KeyUsage) -> Value {
    json!({
        "name":format!("kmsKeys/{}", encode_id(id)),
        "state":state,
        "keyUsage":match usage {
            KeyUsage::EncryptDecrypt => "ENCRYPT_DECRYPT",
            KeyUsage::SignVerify => "SIGN_VERIFY",
        }
    })
}

pub(super) fn state_name(state: &KeyState) -> &'static str {
    match state {
        KeyState::Enabled => "ENABLED",
        KeyState::Disabled => "DISABLED",
        KeyState::PendingDeletion => "PENDING_DELETION",
        KeyState::PendingImport => "PENDING_IMPORT",
        KeyState::Unavailable => "UNAVAILABLE",
    }
}

pub(super) fn key_summary(id: &str, state: &KeyState, usage: &KeyUsage) -> Value {
    key(id, state_name(state), usage)
}

fn with_labels(mut result: Value, description: Option<String>, tags: HashMap<String, String>) -> Value {
    if let Some(text) = description {
        result["description"] = Value::String(text);
    }
    let mut tags = tags.into_iter().collect::<Vec<_>>();
    tags.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    result["tags"] = Value::Array(
        tags.into_iter()
            .map(|(key, value)| json!({"key":key,"value":value}))
            .collect(),
    );
    result
}

fn listed(info: KeyInfo) -> Value {
    let state = match info.status {
        KeyStatus::Active => "ENABLED",
        KeyStatus::Disabled => "DISABLED",
        KeyStatus::PendingDeletion => "PENDING_DELETION",
        KeyStatus::Deleted => "DELETED",
    };
    let mut item = with_labels(key(&info.key_id, state, &info.usage), info.description, info.tags);
    item["version"] = json!(info.version);
    item
}

// Error details from an unreadable bucket can contain backend diagnostics.
pub(super) fn impact_view(report: KeyImpactReport) -> Value {
    let references = report
        .references
        .into_iter()
        .map(|r| json!({"kind":r.kind,"id":r.id}))
        .collect::<Vec<_>>();
    json!({
        "completeness":report.completeness,
        "coverage":{"scanned":report.coverage.scanned, "notScanned":report.coverage.not_scanned},
        "references":references,
    })
}

fn provider_error(error: KmsError) -> S3Error {
    match &error {
        KmsError::AccessDenied { .. } => return s3_error!(AccessDenied),
        KmsError::BackendError { .. } | KmsError::OperationTimedOut { .. } | KmsError::IoError { .. } => {
            return s3_error!(ServiceUnavailable);
        }
        _ => {}
    }
    match key_admin_error_status(&error) {
        StatusCode::NOT_FOUND => s3_error!(NoSuchKey),
        StatusCode::BAD_REQUEST => s3_error!(InvalidArgument),
        StatusCode::NOT_IMPLEMENTED => s3_error!(NotImplemented),
        _ => s3_error!(InternalError),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ListQuery {
    filter: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
    delete_revision_for: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DetailQuery {
    #[serde(default)]
    include_impact: bool,
}

fn list_request(query: &ListQuery) -> S3Result<ListKeysRequest> {
    if let Some(key) = &query.delete_revision_for
        && (!valid_id(key) || query.page_size.is_some() || query.page_token.is_some() || query.filter.is_some())
    {
        return Err(s3_error!(InvalidArgument));
    }
    let mut req = ListKeysRequest {
        limit: Some(page_size(query.page_size.as_deref())? as u32),
        ..Default::default()
    };
    if let Some(filter) = &query.filter {
        for term in filter.split(" AND ") {
            let (field, value) = term.split_once('=').ok_or_else(|| s3_error!(InvalidArgument))?;
            match (field.trim(), value.trim()) {
                ("state", value) if req.status_filter.is_none() => {
                    req.status_filter = Some(match value {
                        "\"ENABLED\"" => KeyStatus::Active,
                        "\"DISABLED\"" => KeyStatus::Disabled,
                        "\"PENDING_DELETION\"" => KeyStatus::PendingDeletion,
                        "\"DELETED\"" => KeyStatus::Deleted,
                        _ => return Err(s3_error!(InvalidArgument)),
                    })
                }
                ("keyUsage", value) if req.usage_filter.is_none() => {
                    req.usage_filter = Some(match value {
                        "\"ENCRYPT_DECRYPT\"" => KeyUsage::EncryptDecrypt,
                        "\"SIGN_VERIFY\"" => KeyUsage::SignVerify,
                        _ => return Err(s3_error!(InvalidArgument)),
                    })
                }
                _ => return Err(s3_error!(InvalidArgument)),
            }
        }
    }
    Ok(req)
}

async fn authorize<'a>(req: &'a AdminRequest, id: Option<&str>) -> S3Result<(KmsAdminAudit, ListKeyAccess<'a>)> {
    let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
    let caller = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
    let audit = KmsAdminAudit::from_envelope(req.envelope(), caller);
    let owner = info.is_owner && caller.session_token.is_empty() && !caller.is_service_account();
    let (action, op) = if id.is_some() {
        (KmsAction::DescribeKeyAction, KmsAuditOperation::DescribeKey)
    } else {
        (KmsAction::ListKeysAction, KmsAuditOperation::ListKeys)
    };
    let check = authorize_authenticated_admin_envelope_with_context_and_scope(
        req.envelope(),
        caller,
        owner,
        vec![Action::KmsAction(action)],
        AdminResourceScope::kms_key(id.unwrap_or_default()),
    )
    .await;
    audit.gate(check, op, id)?;
    if !req.body_is_known_empty() {
        return Err(s3_error!(InvalidArgument));
    }
    Ok((
        audit,
        ListKeyAccess {
            envelope: req.envelope(),
            cred: caller,
            owner,
        },
    ))
}

#[async_trait::async_trait]
impl Operation for ListKmsKeysV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        authenticate_settings_request(&mut req).await?;
        let (audit, access) = authorize(&req, None).await?;
        let query: ListQuery = parse_query(req.uri().query())?;
        let mut request = list_request(&query)?;
        let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let service = app.kms().handle();
        let revision = service.admin_snapshot(false).revision;
        let scope = PageScope::new(&req, "ListKmsKeys", &(&query.filter, revision))?;
        request.marker = scope.decode(query.page_token.as_deref())?;
        let manager = service.get_manager().await.ok_or_else(|| s3_error!(ServiceUnavailable))?;
        if service.admin_snapshot(false).revision != revision {
            return Err(s3_error!(ServiceUnavailable));
        }
        // A list user may be allowed to delete a specific key without
        // DescribeKey. Return only the conditional token and list fields.
        if let Some(id) = query.delete_revision_for {
            if !access.allows(&id).await.map_err(provider_error)? {
                return Err(s3_error!(AccessDenied));
            }
            let allowed = authorize_authenticated_admin_envelope_with_context_and_scope(
                access.envelope,
                access.cred,
                access.owner,
                vec![Action::KmsAction(KmsAction::DeleteKeyAction)],
                AdminResourceScope::kms_key(&id),
            )
            .await;
            audit.gate(allowed, KmsAuditOperation::ListKeys, Some(&id))?;
            let seen = manager
                .observe_key_with_context(&id, audit.context())
                .await
                .map_err(provider_error)?;
            let meta = seen.metadata;
            if meta.key_id != id || service.admin_snapshot(false).revision != revision {
                return Err(s3_error!(ServiceUnavailable));
            }
            let mut key = key_summary(&id, &meta.key_state, &meta.key_usage);
            key["etag"] = Value::String(super::metadata::revision_etag(&seen.revision));
            return owned_json_response(StatusCode::OK, &json!({"kmsKeys":[key]}));
        }
        let result = manager
            .list_keys_with_access(request, audit.context(), Some(&access))
            .await
            .map_err(provider_error)?;
        let mut page = json!({"kmsKeys":result.keys.into_iter().map(listed).collect::<Vec<_>>()});
        if !result.unreadable_key_ids.is_empty() {
            page["unreadableKeyIds"] = json!(result.unreadable_key_ids);
        }
        if result.truncated {
            let marker = result
                .next_marker
                .filter(|m| !m.is_empty())
                .ok_or_else(|| s3_error!(ServiceUnavailable))?;
            page["nextPageToken"] = Value::String(scope.encode(&marker)?);
        }
        owned_json_response(StatusCode::OK, &page)
    }
}

#[async_trait::async_trait]
impl Operation for GetKmsKeyV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let id = key_id(req.uri().path())?;
        let (audit, _) = authorize(&req, Some(&id)).await?;
        let query: DetailQuery = parse_query(req.uri().query())?;
        let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let manager = app
            .kms()
            .handle()
            .get_manager()
            .await
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let response = manager
            .observe_key_with_context(&id, audit.context())
            .await
            .map_err(provider_error)?;
        let meta = response.metadata;
        if meta.key_id != id {
            return Err(s3_error!(ServiceUnavailable));
        }
        let etag = super::metadata::revision_etag(&response.revision);
        let mut result = with_labels(key_summary(&id, &meta.key_state, &meta.key_usage), meta.description, meta.tags);
        result["etag"] = Value::String(etag);
        result["createTime"] = Value::String(meta.creation_date.timestamp().to_string());
        result["origin"] = Value::String(meta.origin);
        result["keyManager"] = Value::String(meta.key_manager);
        if let Some(date) = meta.deletion_date {
            result["deleteTime"] = Value::String(date.timestamp().to_string());
        }
        if query.include_impact {
            result["impact"] =
                impact_view(collect_key_impact(&id, manager.get_default_key_id().map(String::as_str), Some(store)).await);
        }
        owned_json_response(StatusCode::OK, &result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use rustfs_kms::{KeyReference, KeyReferenceKind};
    use rustfs_s3_types::S3ErrorCode;

    #[test]
    fn key_read_errors_preserve_status_without_provider_diagnostics() {
        const DIAGNOSTIC: &str = "private provider details";
        for (failure, code) in [
            (KmsError::key_not_found(DIAGNOSTIC), S3ErrorCode::NoSuchKey),
            (KmsError::access_denied(DIAGNOSTIC), S3ErrorCode::AccessDenied),
            (KmsError::validation_error(DIAGNOSTIC), S3ErrorCode::InvalidArgument),
            (KmsError::material_corrupt("id", DIAGNOSTIC), S3ErrorCode::InternalError),
            (KmsError::backend_error(DIAGNOSTIC), S3ErrorCode::ServiceUnavailable),
            (KmsError::unsupported_capability("local", DIAGNOSTIC), S3ErrorCode::NotImplemented),
        ] {
            let error = provider_error(failure);
            assert_eq!(error.code(), &code);
            assert!(!error.to_string().contains(DIAGNOSTIC));
        }
    }

    #[test]
    fn page_size_and_key_filters_preserve_the_requested_subset() {
        let query = parse_query(Some("filter=state%3D%22DISABLED%22+AND+keyUsage%3D%22SIGN_VERIFY%22&pageSize=999")).unwrap();
        let data = list_request(&query).unwrap();
        assert_eq!(data.limit, Some(500));
        assert_eq!(data.status_filter, Some(KeyStatus::Disabled));
        assert_eq!(data.usage_filter, Some(KeyUsage::SignVerify));
        for value in [
            "",
            "state",
            "state=ENABLED",
            "keyUsage=\"DISABLED\"",
            "state=\"ENABLED\" AND state=\"DISABLED\"",
            "tag=\"value\"",
        ] {
            let query = ListQuery {
                filter: Some(value.into()),
                page_size: None,
                page_token: None,
                delete_revision_for: None,
            };
            assert!(list_request(&query).is_err());
        }
        for value in [
            "deleteRevisionFor=",
            "deleteRevisionFor=..",
            "deleteRevisionFor=foo&pageSize=0",
            "deleteRevisionFor=foo&pageToken=t",
            "deleteRevisionFor=foo&filter=state%3D%22ENABLED%22",
        ] {
            let query = parse_query::<ListQuery>(Some(value)).expect("well formed query");
            assert!(list_request(&query).is_err());
        }
        assert!(parse_query::<ListQuery>(Some("deleteRevisionFor=a&deleteRevisionFor=b")).is_err());
        assert!(parse_query::<ListQuery>(Some("filter=A&filter=B")).is_err());
        assert!(parse_query::<DetailQuery>(Some("includeImpact=1")).is_err());
    }

    #[test]
    fn impact_omits_provider_diagnostics_and_keeps_missing_coverage() {
        let mut report = KeyImpactReport::configuration_layer("key");
        report.push_reference(KeyReference {
            kind: KeyReferenceKind::UnreadableSource,
            id: "buckets".into(),
            detail: "internal diagnostic".into(),
        });
        let view = impact_view(report);
        assert!(!view.to_string().contains("internal diagnostic"));
        assert_eq!(view["completeness"], "unavailable");
        assert_eq!(view["references"][0]["kind"], "unreadable-source");
        assert!(!view["coverage"]["notScanned"].as_array().unwrap().is_empty());
    }

    #[test]
    fn kms_key_names_are_one_encoded_segment_and_preserve_literal_plus() {
        assert_eq!(key_id("/rustfs/admin/v5/kmsKeys/a%2Fb+c%2520").unwrap(), "a/b+c%20");
        for bad in ["", ".", "%2e%2e", "a/b", "%", "%ff", "%00", "%0A"] {
            assert!(key_id(&format!("/rustfs/admin/v5/kmsKeys/{bad}")).is_err());
        }
        assert!(key_id(&format!("/rustfs/admin/v5/kmsKeys/{}", "k".repeat(2049))).is_err());
    }

    proptest! {
        #[test]
        fn key_resource_round_trip(id in "(?s).{1,256}") {
            let item=key_summary(&id,&KeyState::Enabled,&KeyUsage::EncryptDecrypt);
            let name=item["name"].as_str().unwrap();
            let parsed=key_id(&format!("/rustfs/admin/v5/{name}"));
            prop_assert_eq!(parsed.is_ok(),valid_id(&id));
            if valid_id(&id) {
                prop_assert_eq!(parsed.unwrap(),id);
            }
        }

        #[test]
        fn kms_list_rejects_trailing_unknown_clauses(suffix in "[a-zA-Z0-9_.]{1,48}") {
            let query=ListQuery{filter:Some(format!("state=\"ENABLED\" AND {suffix}")),page_size:None,page_token:None,delete_revision_for:None};
            prop_assert!(list_request(&query).is_err());
        }
    }
}
