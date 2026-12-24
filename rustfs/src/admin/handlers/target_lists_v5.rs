// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read-only target lists. The optional module state has its own authorization.

use super::pagination_v5::{DirectoryPage, parse_query};
use super::target_directory_v5::{Target, audit_targets, notification_targets};
use crate::admin::auth::{
    AdminResourceScope, authenticate_envelope_credentials_with_context,
    authorize_authenticated_admin_envelope_with_context_and_scope,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::app_context_from_envelope;
use crate::admin::utils::owned_json_response;
use crate::server::PersistedModuleSwitches;
use http::StatusCode;
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub(super) struct ListAuditTargetsV5Handler;
pub(super) struct ListNotificationTargetsV5Handler;

#[derive(Clone, Copy)]
enum Directory {
    Audit,
    Notification,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    filter: Option<String>,
    view: Option<String>,
    #[serde(default)]
    include_module_state: bool,
    page_size: Option<String>,
    page_token: Option<String>,
}

impl Directory {
    fn method(self) -> &'static str {
        match self {
            Self::Audit => "ListAuditTargets",
            Self::Notification => "ListNotificationTargets",
        }
    }

    fn selection(self, raw: Option<&str>) -> S3Result<(DirectoryPage, bool, bool)> {
        let query: Query = parse_query(raw)?;
        let (collection, arn_only) = match (self, query.view.as_deref()) {
            (Self::Audit, None) => ("auditTargets", false),
            (Self::Notification, None | Some("FULL")) => ("notificationTargets", false),
            (Self::Notification, Some("ARN")) => ("notificationTargets", true),
            _ => return Err(s3_error!(InvalidArgument, "invalid target view")),
        };
        let page = DirectoryPage::new(collection, query.filter.as_deref(), false, query.page_size.as_deref(), query.page_token)?;
        Ok((page, arn_only, query.include_module_state))
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
enum Rows {
    AuditTargets(Vec<Target>),
    NotificationTargets(Vec<Target>),
}

#[derive(Serialize)]
struct ModuleStatus {
    state: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Response {
    #[serde(flatten)]
    rows: Rows,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    module_status: Option<ModuleStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    module_enabled: Option<bool>,
}

async fn list(req: AdminRequest, directory: Directory) -> S3Result<AdminResponse> {
    let envelope = req.envelope();
    let app = app_context_from_envelope(envelope).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let same_context = || app_context_from_envelope(envelope).is_some_and(|current| Arc::ptr_eq(&current, &app));
    let input = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
    let (caller, owner) = authenticate_envelope_credentials_with_context(input, envelope).await?;
    let authorize = |action| {
        authorize_authenticated_admin_envelope_with_context_and_scope(
            envelope,
            &caller,
            owner && caller.session_token.is_empty() && !caller.is_service_account(),
            vec![Action::AdminAction(action)],
            AdminResourceScope::bucket_object("", ""),
        )
    };
    authorize(AdminAction::GetBucketTargetAction).await?;
    let (selection, arn_only, include_module) = directory.selection(req.uri().query())?;
    if !same_context() {
        return Err(s3_error!(ServiceUnavailable));
    }
    let targets = match directory {
        Directory::Audit => audit_targets(&req, &app).await?,
        Directory::Notification => notification_targets(&req, &app, arn_only).await?,
    };
    let (rows, next_page_token) = selection.select(&req, directory.method(), &(arn_only, include_module), targets)?;
    let mut response = Response {
        rows: match directory {
            Directory::Audit => Rows::AuditTargets(rows),
            Directory::Notification => Rows::NotificationTargets(rows),
        },
        next_page_token,
        module_status: None,
        module_enabled: None,
    };
    if include_module {
        let disabled = req.disabled_v5_methods.as_deref().unwrap_or_default();
        let state = if disabled.iter().any(|method| method == "GetModuleSwitches") {
            "UNSUPPORTED"
        } else {
            match authorize(AdminAction::ServerInfoAdminAction).await {
                Err(err) if err.code() == &S3ErrorCode::AccessDenied => "PERMISSION_DENIED",
                Err(_) => "UNAVAILABLE",
                Ok(()) => match PersistedModuleSwitches::observe_from(app.object_store()).await {
                    Ok(observed) => {
                        response.module_enabled = Some(match directory {
                            Directory::Audit => observed.audit_enabled,
                            Directory::Notification => observed.notify_enabled,
                        });
                        "AVAILABLE"
                    }
                    Err(_) => "UNAVAILABLE",
                },
            }
        };
        response.module_status = Some(ModuleStatus { state });
    }
    if !same_context() {
        return Err(s3_error!(ServiceUnavailable));
    }
    owned_json_response(StatusCode::OK, &response)
}

#[async_trait::async_trait]
impl Operation for ListAuditTargetsV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        list(req, Directory::Audit).await
    }
}

#[async_trait::async_trait]
impl Operation for ListNotificationTargetsV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        list(req, Directory::Notification).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn target_queries_separate_arn_views_from_module_state() {
        assert!(Directory::Audit.selection(Some("view=FULL")).is_err());
        let (_, arn, module) = Directory::Notification
            .selection(Some("view=ARN&includeModuleState=true"))
            .unwrap();
        assert!(arn && module);
        let (_, arn, module) = Directory::Notification.selection(None).unwrap();
        assert!(!arn && !module);
        for query in [
            "includeModuleState=1",
            "includeModuleState=True",
            "view=full",
            "filter=%ff",
            "view=ARN&view=ARN",
        ] {
            assert!(Directory::Notification.selection(Some(query)).is_err(), "{query}");
        }
    }

    proptest! {
        #[test]
        fn target_queries_reject_multiple_module_selectors(input in ".{0,256}") {
            let query = format!("includeModuleState=true&includeModuleState={input}");
            prop_assert!(Directory::Audit.selection(Some(&query)).is_err());
            let _ = Directory::Notification.selection(Some(&input));
        }
    }
}
