// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Conditional, single-node changes to notification and audit runtime gates.

use super::{
    AppContext, ECStore, MODULE_SWITCHES_SIGNAL_SUBSYSTEM, ModuleSwitch, PersistedModuleSwitches, UpdateModuleSwitchesV5Handler,
    apply_audit_module_switch_for_context, authorize_switches, finish_notification_update, mark_event_notifier_unreconciled,
    module_switch_etag, observed_switches, owned_json_response, preflight_dynamic_config_reload_for_context,
    refresh_notify_module_enabled, signal_dynamic_config_reload_checked_for_context, supervise_admin_mutation,
    with_notify_runtime_reconcile_lock,
};
use crate::admin::handlers::admin_v5::{etag_mismatch, read_json_body_with_validated_query, single_node_deployment, valid_etag};
use crate::admin::handlers::bucket_settings_v5::present_request_id;
use crate::admin::handlers::mutation_receipt_v5::{Admission, Request};
use crate::admin::handlers::pagination_v5::parse_query;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::server::{is_audit_module_enabled, is_notify_module_enabled};
use crate::storage::StorageError;
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;

pub(in crate::admin::handlers) fn can_update_module_switches(store: &ECStore) -> bool {
    !store.id.is_nil()
        && single_node_deployment(store)
        && store
            .weak_instance_ctx()
            .upgrade()
            .is_some_and(|ctx| !ctx.lock_manager().is_disabled())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    update_mask: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Patch {
    name: String,
    etag: String,
    switches: Vec<SwitchInput>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SwitchInput {
    module: Module,
    enabled: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "UPPERCASE")]
enum Module {
    Notify,
    Audit,
}

#[derive(Clone, Copy, Default, Serialize)]
struct Delta {
    notify: Option<bool>,
    audit: Option<bool>,
}

impl Delta {
    fn from_inputs(switches: Vec<SwitchInput>) -> S3Result<Self> {
        if !(1..=2).contains(&switches.len()) {
            return Err(s3_error!(InvalidArgument));
        }
        let mut changes = Self::default();
        for input in switches {
            let selected = match input.module {
                Module::Notify => &mut changes.notify,
                Module::Audit => &mut changes.audit,
            };
            if selected.replace(input.enabled).is_some() {
                return Err(s3_error!(InvalidArgument));
            }
        }
        Ok(changes)
    }

    fn merge(self, current: Option<PersistedModuleSwitches>) -> S3Result<PersistedModuleSwitches> {
        for (requested, key) in [
            (self.notify, rustfs_config::ENV_NOTIFY_ENABLE),
            (self.audit, rustfs_config::ENV_AUDIT_ENABLE),
        ] {
            if requested.is_some() && std::env::var_os(key).is_some() {
                return Err(s3_error!(PreconditionFailed));
            }
        }
        let mut values = current.unwrap_or(PersistedModuleSwitches {
            notify_enabled: rustfs_config::DEFAULT_NOTIFY_ENABLE,
            audit_enabled: rustfs_config::DEFAULT_AUDIT_ENABLE,
        });
        if let Some(enabled) = self.notify {
            values.notify_enabled = enabled;
        }
        if let Some(enabled) = self.audit {
            values.audit_enabled = enabled;
        }
        Ok(values)
    }
}

async fn parse(req: &mut AdminRequest) -> S3Result<(Delta, String, Option<String>)> {
    let query: Query = parse_query(req.uri().query())?;
    if req.method() != Method::PATCH || query.update_mask != "switches" {
        return Err(s3_error!(InvalidArgument));
    }
    let body: Patch = read_json_body_with_validated_query(req, 1024).await?;
    if body.name != "moduleSwitches" || !valid_etag(&body.etag) {
        return Err(s3_error!(InvalidArgument));
    }
    Ok((Delta::from_inputs(body.switches)?, body.etag, query.request_id))
}

async fn authorize(req: &AdminRequest) -> S3Result<([u8; 32], bool)> {
    authorize_switches(req, AdminAction::ConfigUpdateAdminAction, AdminAction::ServerInfoAdminAction).await
}

async fn confirm(req: &AdminRequest, context: &Arc<AppContext>, actor: [u8; 32]) -> S3Result<bool> {
    let (current, may_read) = authorize(req).await?;
    let same_context = req
        .envelope()
        .server_context()
        .and_then(|slot| slot.installed_app_context())
        .is_some_and(|active| Arc::ptr_eq(&active, context));
    if !same_context || current != actor {
        return Err(s3_error!(ServiceUnavailable));
    }
    Ok(may_read)
}

fn reload_state(rows: &[ModuleSwitch], local_ok: bool, signalled: bool) -> &'static str {
    if !local_ok || rows.iter().any(|item| item.reason == Some("RUNTIME_MISMATCH")) {
        "INCOMPLETE"
    } else if !signalled || rows.iter().any(|item| item.source == "UNKNOWN") {
        "UNKNOWN"
    } else {
        "COMPLETE"
    }
}

fn visible(mut receipt: Value, may_read: bool) -> S3Result<Value> {
    if receipt == json!({"matched":false}) {
        return Err(etag_mismatch());
    }
    if receipt["name"] != "moduleSwitches"
        || !receipt["etag"].as_str().is_some_and(valid_etag)
        || !receipt["switches"].is_array()
        || !matches!(receipt["reloadState"].as_str(), Some("COMPLETE" | "INCOMPLETE" | "UNKNOWN"))
    {
        return Err(s3_error!(ServiceUnavailable));
    }
    if !may_read {
        receipt["switches"] = json!([]);
    }
    Ok(receipt)
}

/// The v3 setter and notifier refresh also enter the runtime lock before
/// taking the local module RMW and then the module object's namespace lock.
async fn commit(
    req: &AdminRequest,
    context: &Arc<AppContext>,
    actor: [u8; 32],
    delta: Delta,
    expected: String,
    request: Request,
) -> S3Result<Value> {
    let store = context.object_store();
    confirm(req, context, actor).await?;
    if let Some(value) = request.lookup(&store).await? {
        return Ok(value);
    }
    let current = PersistedModuleSwitches::observe_from(store.clone())
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    let generation = current.persisted.map(|(_, id)| id);
    if expected != module_switch_etag(store.id, generation) {
        return Err(etag_mismatch());
    }
    let values = delta.merge(current.persisted.map(|(values, _)| values))?;
    preflight_dynamic_config_reload_for_context(Some(context), MODULE_SWITCHES_SIGNAL_SUBSYSTEM).await?;
    let notifications = delta.notify.map(|_| rustfs_notify::ensure_live_events());
    if let Some(system) = &notifications
        && values.notify_enabled
    {
        system
            .reload_persisted_config_from_store(store.clone())
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?;
    }
    let may_read = confirm(req, context, actor).await?;
    let permit = match request.begin(&store).await? {
        Admission::Replay(value) => return Ok(value),
        Admission::Fresh(permit) => permit,
    };
    let saved = values
        .save_if_generation(store.clone(), generation, move || {
            notifications.map(|system| {
                mark_event_notifier_unreconciled();
                let transition = system.publish_targets_enabled(refresh_notify_module_enabled(), None);
                (system, transition)
            })
        })
        .await;
    let (revision, notification) = match saved {
        Ok(committed) => committed,
        Err(StorageError::PreconditionFailed) => {
            permit.finish(&json!({"matched":false})).await?;
            return Err(etag_mismatch());
        }
        Err(_) => return Err(s3_error!(ServiceUnavailable)),
    };
    // The mutation is durable now. Report partial application with the
    // committed revision instead of asking the caller to write it again.
    let mut local_ok = true;
    if let Some((system, transition)) = notification {
        let failures = finish_notification_update(store.clone(), &system, transition, values.notify_enabled).await;
        local_ok = failures.is_empty() && (!values.notify_enabled || system.runtime_lifecycle_all_targets_activated());
    }
    if delta.audit.is_some() && apply_audit_module_switch_for_context(Some(context)).await.is_err() {
        local_ok = false;
    }
    let signalled = signal_dynamic_config_reload_checked_for_context(Some(context), MODULE_SWITCHES_SIGNAL_SUBSYSTEM)
        .await
        .is_ok();
    let rows = observed_switches(is_notify_module_enabled(), is_audit_module_enabled(), Some(values), true);
    let selected: &[ModuleSwitch] = if may_read { &rows } else { &[] };
    let receipt = json!({
        "name": "moduleSwitches",
        "etag": module_switch_etag(store.id, Some(revision)),
        "switches": selected,
        "reloadState": reload_state(&rows, local_ok, signalled),
    });
    permit.finish(&receipt).await?;
    Ok(receipt)
}

#[async_trait::async_trait]
impl Operation for UpdateModuleSwitchesV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (actor, _) = authorize(&req).await?;
        let (delta, expected, id) = parse(&mut req).await?;
        let slot = req
            .envelope()
            .server_context()
            .cloned()
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let context = slot.installed_app_context().ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let request = Request::for_owner(&req, "UpdateModuleSwitches", id.as_deref(), &(&expected, delta), || Ok(actor))?;
        let response = supervise_admin_mutation("conditional module switch update", async move {
            crate::pool_reload::wait_or_fence_s3_write_during_cutover(Some(&slot))
                .await
                .map_err(|_| s3_error!(ServiceUnavailable))?;
            let store = context.object_store();
            let _topology = store.try_pin_topology().ok_or_else(|| s3_error!(ServiceUnavailable))?;
            if !can_update_module_switches(&store) {
                return Err(s3_error!(ServiceUnavailable));
            }
            let receipt = with_notify_runtime_reconcile_lock(commit(&req, &context, actor, delta, expected, request)).await?;
            visible(receipt, confirm(&req, &context, actor).await?)
        })
        .await?;
        owned_json_response(StatusCode::OK, &response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use proptest::prelude::*;

    fn request(query: &str, body: &Value) -> AdminRequest {
        let path = format!("/rustfs/admin/v5/moduleSwitches?{query}");
        TestRequest::new(Method::PATCH, path.as_str())
            .header("content-type", "application/json")
            .body(serde_json::to_vec(body).unwrap())
            .build()
    }

    #[tokio::test]
    async fn module_switch_patch_requires_one_strict_selection_per_changed_module() {
        let etag = module_switch_etag(uuid::Uuid::new_v4(), None);
        let valid = json!({"name":"moduleSwitches","etag":etag,"switches":[{"module":"AUDIT","enabled":false},{"module":"NOTIFY","enabled":true}]});
        let mask = "updateMask=switches";
        let id = uuid::Uuid::new_v4().to_string();
        let (delta, expected, received) = parse(&mut request(&format!("{mask}&requestId={id}"), &valid)).await.unwrap();
        assert_eq!((delta.notify, delta.audit), (Some(true), Some(false)));
        assert_eq!(expected, etag);
        assert_eq!(received, Some(id));
        assert!(parse(&mut request(mask, &valid)).await.unwrap().2.is_none());
        for query in [
            "",
            "updateMask=*",
            "updateMask=switches,switches",
            "updateMask=switches&updateMask=switches",
            "updateMask=enabled",
            "updateMask=switches&requestId=bad",
            "updateMask=switches&requestId=",
            "updateMask=switches&etag=bad",
        ] {
            assert!(parse(&mut request(query, &valid)).await.is_err(), "{query}");
        }
        for switches in [
            json!([]),
            json!(null),
            json!([{"module":"AUDIT","enabled":true},{"module":"AUDIT","enabled":false}]),
            json!([{"module":"audit","enabled":true}]),
            json!([{"module":"OTHER","enabled":true}]),
            json!([{"module":"NOTIFY","enabled":false,"canUpdate":true}]),
            json!([{"module":"AUDIT","enabled":"false"}]),
            json!([{"module":"AUDIT"}]),
        ] {
            let mut body = valid.clone();
            body["switches"] = switches;
            assert!(parse(&mut request(mask, &body)).await.is_err());
        }
        for (key, value) in [
            ("etag", json!("*")),
            ("name", json!("other")),
            ("reloadState", json!("COMPLETE")),
            ("requestId", json!(null)),
        ] {
            let mut body = valid.clone();
            body[key] = value;
            assert!(parse(&mut request(mask, &body)).await.is_err());
        }
        let denied = UpdateModuleSwitchesV5Handler
            .call(request(mask, &valid), Params::new())
            .await
            .unwrap_err();
        assert_eq!(denied.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied);
    }

    #[test]
    #[serial_test::serial]
    fn module_switch_patch_never_edits_an_environment_owned_module() {
        temp_env::with_vars(
            [
                (rustfs_config::ENV_NOTIFY_ENABLE, Some("true")),
                (rustfs_config::ENV_AUDIT_ENABLE, None),
            ],
            || {
                let stored = PersistedModuleSwitches {
                    notify_enabled: false,
                    audit_enabled: true,
                };
                let result = Delta {
                    audit: Some(false),
                    notify: None,
                }
                .merge(Some(stored))
                .unwrap();
                assert!(!result.notify_enabled && !result.audit_enabled);
                for enabled in [true, false] {
                    let error = Delta {
                        notify: Some(enabled),
                        audit: Some(false),
                    }
                    .merge(Some(stored))
                    .unwrap_err();
                    assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::PreconditionFailed);
                }
            },
        );
    }

    #[test]
    fn module_switch_receipts_recheck_visibility_and_separate_application_from_commit() {
        let mut rows = [ModuleSwitch {
            module: "AUDIT",
            enabled: true,
            persisted_enabled: Some(true),
            source: "CONSOLE",
            can_update: true,
            reason: None,
        }];
        assert_eq!(reload_state(&rows, true, true), "COMPLETE");
        assert_eq!(reload_state(&rows, true, false), "UNKNOWN");
        assert_eq!(reload_state(&rows, false, true), "INCOMPLETE");
        rows[0].source = "UNKNOWN";
        rows[0].reason = Some("RUNTIME_MISMATCH");
        assert_eq!(reload_state(&rows, true, true), "INCOMPLETE");
        let tag = module_switch_etag(uuid::Uuid::new_v4(), Some(uuid::Uuid::new_v4()));
        let receipt = json!({"name":"moduleSwitches","switches":rows,"etag":tag,"reloadState":"INCOMPLETE"});
        assert_eq!(visible(receipt.clone(), true).unwrap(), receipt);
        assert_eq!(
            visible(receipt, false).unwrap(),
            json!({"name":"moduleSwitches","switches":[],"etag":tag,"reloadState":"INCOMPLETE"})
        );
        assert!(visible(json!({"matched":false}), true).is_err());
        assert!(visible(json!({"name":"moduleSwitches"}), true).is_err());
    }

    proptest! {
        #[test]
        fn module_switch_wire_input_rejects_unknown_names_and_non_booleans(
            module in prop_oneof![Just("NOTIFY".to_owned()), Just("AUDIT".to_owned()), ".{0,32}"],
            enabled in prop_oneof![Just(json!(false)), Just(Value::Null), any::<u64>().prop_map(Value::from), ".{0,10}".prop_map(Value::from)],
        ) {
            let expected = matches!(module.as_str(), "NOTIFY" | "AUDIT") && enabled.is_boolean();
            let result = serde_json::from_value::<SwitchInput>(json!({"module": module, "enabled": enabled}));
            prop_assert_eq!(result.is_ok(), expected);
        }

        #[test]
        fn module_switch_delta_is_nonempty_and_has_unique_names(sequence in prop::collection::vec((any::<bool>(), any::<bool>()), 0..7)) {
            let valid = match sequence.as_slice() {
                [_] => true,
                [(first, _), (second, _)] => first != second,
                _ => false,
            };
            let switches = sequence.into_iter().map(|(notify, enabled)| SwitchInput {
                module: if notify { Module::Notify } else { Module::Audit },
                enabled,
            }).collect();
            prop_assert_eq!(Delta::from_inputs(switches).is_ok(), valid);
        }
    }
}
