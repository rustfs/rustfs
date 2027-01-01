// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read-only target lists. The optional module state has its own authorization.

pub(super) mod subscriptions;

use super::bucket_settings_v5::authenticate_settings_request;
use super::pagination_v5::{DirectoryPage, parse_query};
use super::plugins_instances::reads_v5::{require_action, require_target};
use super::target_descriptor::canonical_target_instance_id;
pub(super) use super::target_directory_v5::TargetChoice;
use super::target_directory_v5::{Target, audit_targets, notification_targets};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope};
use crate::admin::utils::owned_json_response;
use crate::server::PersistedModuleSwitches;
use http::StatusCode;
use matchit::Params;
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use rustfs_targets::{TargetDomain, builtin_target_marketplace_manifest};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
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

struct Selection {
    directory: Directory,
    page: DirectoryPage,
    arn_only: bool,
    online: bool,
    include_module: bool,
}

impl Selection {
    fn select(&self, req: &AdminRequest, targets: BTreeMap<String, Target>) -> S3Result<(Vec<Target>, Option<String>)> {
        if self.online {
            return self
                .page
                .select(req, self.directory.method(), &("ONLINE", self.include_module), targets);
        }
        self.page
            .select(req, self.directory.method(), &(self.arn_only, self.include_module), targets)
    }
}

impl Directory {
    fn method(self) -> &'static str {
        match self {
            Self::Audit => "ListAuditTargets",
            Self::Notification => "ListNotificationTargets",
        }
    }

    fn selection(self, raw: Option<&str>) -> S3Result<Selection> {
        let query: Query = parse_query(raw)?;
        let (collection, arn_only) = match (self, query.view.as_deref()) {
            (Self::Audit, None) => ("auditTargets", false),
            (Self::Notification, None | Some("FULL")) => ("notificationTargets", false),
            (Self::Notification, Some("ARN" | "ONLINE")) => ("notificationTargets", true),
            _ => return Err(s3_error!(InvalidArgument, "invalid target view")),
        };
        let page = DirectoryPage::new(collection, query.filter.as_deref(), false, query.page_size.as_deref(), query.page_token)?;
        Ok(Selection {
            directory: self,
            page,
            arn_only,
            online: query.view.as_deref() == Some("ONLINE"),
            include_module: query.include_module_state,
        })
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

// The plugin, target and ARN-picker views must authorize the same
// configured instance. An explicit deny must survive a change of view.
async fn visible_targets(
    req: &AdminRequest,
    domain: TargetDomain,
    targets: BTreeMap<String, Target>,
) -> S3Result<BTreeMap<String, Target>> {
    let mut visible = BTreeMap::new();
    for (key, row) in targets {
        let (_, account) = key.split_once(':').ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let manifest = builtin_target_marketplace_manifest(row.kind);
        let id = canonical_target_instance_id(manifest.plugin_id, domain, account);
        match require_target(req, &id).await {
            Ok(()) => {
                visible.insert(key, row);
            }
            Err(err) if err.code() == &S3ErrorCode::AccessDenied => {}
            Err(err) => return Err(err),
        }
    }
    Ok(visible)
}

/// The caller has checked ListNotificationTargets availability and admin:GetBucketTarget.
/// Never infer the independently authorized module switch from this directory.
pub(super) async fn notification_choices(req: &AdminRequest, app: &AppContext) -> S3Result<(Vec<TargetChoice>, Option<String>)> {
    let targets = notification_targets(req, app, true).await?;
    first_choice_page(req, visible_targets(req, TargetDomain::Notify, targets).await?)
}

fn first_choice_page(req: &AdminRequest, targets: BTreeMap<String, Target>) -> S3Result<(Vec<TargetChoice>, Option<String>)> {
    // Scope and hash the ARN directory before projecting the bucket response.
    // The resulting token resumes the ordinary list, even on a different path.
    let selection = Directory::Notification.selection(Some("view=ARN"))?;
    let (rows, next) = selection.select(req, targets)?;
    let choices = rows.into_iter().map(TargetChoice::try_from).collect::<S3Result<_>>()?;
    Ok((choices, next))
}

async fn list(mut req: AdminRequest, directory: Directory) -> S3Result<AdminResponse> {
    authenticate_settings_request(&mut req).await?;
    require_target(&req, "").await?;
    let envelope = req.envelope();
    let app = app_context_from_envelope(envelope).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let same_context = || app_context_from_envelope(envelope).is_some_and(|current| Arc::ptr_eq(&current, &app));
    let selection = directory.selection(req.uri().query())?;
    if !same_context() {
        return Err(s3_error!(ServiceUnavailable));
    }
    let (domain, targets) = match directory {
        Directory::Audit => (TargetDomain::Audit, audit_targets(&req, &app).await?),
        Directory::Notification => (TargetDomain::Notify, notification_targets(&req, &app, selection.arn_only).await?),
    };
    let mut targets = visible_targets(&req, domain, targets).await?;
    if selection.online && !targets.is_empty() {
        // A health probe can contact the destination. Scope it to registered
        // instances this caller can list, before any probe is scheduled.
        let ids = targets
            .keys()
            .map(|key| {
                let (kind, account) = key.split_once(':').ok_or_else(|| s3_error!(ServiceUnavailable))?;
                Ok(rustfs_targets::arn::TargetID::new(account.to_owned(), kind.to_owned()))
            })
            .collect::<S3Result<_>>()?;
        let online = app
            .notify()
            .online_targets(&ids)
            .await
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let names: std::collections::HashSet<_> = online.into_iter().map(|id| format!("{}:{}", id.name, id.id)).collect();
        targets.retain(|key, _| names.contains(key));
    }
    let (rows, next_page_token) = selection.select(&req, targets)?;
    let mut response = Response {
        rows: match directory {
            Directory::Audit => Rows::AuditTargets(rows),
            Directory::Notification => Rows::NotificationTargets(rows),
        },
        next_page_token,
        module_status: None,
        module_enabled: None,
    };
    if selection.include_module {
        let disabled = req.disabled_v5_methods.as_deref().unwrap_or_default();
        let state = if disabled.iter().any(|method| method == "GetModuleSwitches") {
            "UNSUPPORTED"
        } else {
            match require_action(&req, "", AdminAction::ServerInfoAdminAction).await {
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
        let selection = Directory::Notification
            .selection(Some("view=ARN&includeModuleState=true"))
            .unwrap();
        assert!(selection.arn_only && selection.include_module && !selection.online);
        let selection = Directory::Notification.selection(Some("view=ONLINE")).unwrap();
        assert!(selection.online && selection.arn_only);
        assert!(Directory::Audit.selection(Some("view=ONLINE")).is_err());
        let selection = Directory::Notification.selection(None).unwrap();
        assert!(!selection.arn_only && !selection.include_module);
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

    #[tokio::test]
    #[serial_test::serial]
    async fn synthetic_online_choices_resume_only_for_the_same_arn_directory_and_caller() {
        use super::super::target_directory_v5::synthetic_online_directory;
        use crate::admin::operation::test_support::TestRequest;
        use crate::storage::authorization::tests::fixture::server_context;
        use http::Method;

        let dir = tempfile::tempdir().unwrap();
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(dir.path())
            .disk_count(1)
            .init_bucket_metadata(false)
            .build()
            .await;
        let slot = server_context(env.ecstore);
        assert!(
            slot.installed_app_context()
                .unwrap()
                .publish_action_credentials(rustfs_credentials::Credentials {
                    access_key: "choices-root".to_owned(),
                    secret_key: "choices-fixture-secret".to_owned(),
                    ..Default::default()
                })
        );
        let request = |path: &str, caller: &str| {
            TestRequest::new(Method::GET, path)
                .header("host", "localhost")
                .extension(slot.clone())
                .console_enabled(true)
                .credentials_without_secret(caller, Some("sample-session"))
                .build()
        };

        // Only the post-authorization directory is synthetic. Exercise the real
        // cursor, using the bucket path for issuance and the list for resumption.
        let bucket = request("/rustfs/admin/v5/buckets/example/notifications", "reader");
        let (first, token) = first_choice_page(&bucket, synthetic_online_directory(51)).unwrap();
        assert_eq!(first.len(), 50);
        assert_eq!(
            serde_json::to_value(&first[49]).unwrap(),
            serde_json::json!({
                "name": "notificationTargets/webhook:target-049",
                "arn": "arn:rustfs:sqs:eu-west-2:target-049:webhook",
                "selectable": true
            })
        );
        let token = token.unwrap();
        let resume = |caller: &str, view: &str, count| {
            let path = format!("/rustfs/admin/v5/notificationTargets?view={view}&pageSize=1&pageToken={token}");
            let req = request(&path, caller);
            Directory::Notification
                .selection(req.uri().query())
                .unwrap()
                .select(&req, synthetic_online_directory(count))
        };
        let (last, next) = resume("reader", "ARN", 51).unwrap();
        assert_eq!(last.len(), 1);
        assert_eq!(last[0].name, "notificationTargets/webhook:target-050");
        assert!(next.is_none());
        for result in [
            resume("another", "ARN", 51),
            resume("reader", "FULL", 51),
            resume("reader", "ARN", 52),
        ] {
            let Err(err) = result else { panic!("a changed scope must not resume the bucket's choices") };
            assert_eq!(err.code(), &S3ErrorCode::Custom("InvalidPageToken".into()));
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
