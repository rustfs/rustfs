// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Local-process service control. The receiving node does not forward actions.

use super::admin_v5::{etag_mismatch, read_json_body, valid_etag};
use super::bucket_settings_v5::present_request_id;
use super::cluster_v5::{authorize_with_credentials, local_control_generation};
use super::mutation_receipt_v5::{Admission, Request};
use super::{recovery_identity, system};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::AppContext;
use crate::admin::utils::owned_json_response;
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3Result, s3_error};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;

pub(super) struct RestartNodeV5Handler;
pub(super) struct StopNodeV5Handler;
pub(super) struct FreezeNodeV5Handler;
pub(super) struct UnfreezeNodeV5Handler;

#[derive(Clone, Copy)]
enum Command {
    Restart,
    Stop,
    Freeze,
    Unfreeze,
}

impl Command {
    fn method(self) -> &'static str {
        match self {
            Self::Restart => "RestartNode",
            Self::Stop => "StopNode",
            Self::Freeze => "FreezeNode",
            Self::Unfreeze => "UnfreezeNode",
        }
    }

    fn freeze(self) -> Option<bool> {
        match self {
            Self::Restart | Self::Stop => None,
            Self::Freeze => Some(true),
            Self::Unfreeze => Some(false),
        }
    }

    fn receipt(self) -> Value {
        if let Some(frozen) = self.freeze() {
            return json!({"accepted":true, "state": if frozen { "FROZEN" } else { "UNFROZEN" }});
        }
        let mut result = json!({"accepted":true,"state":"REQUESTED"});
        if matches!(self, Self::Restart) {
            result["warnings"] = json!(["RESTART_REQUIRES_PROCESS_MANAGER"]);
        }
        result
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Control {
    etag: String,
    reason: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

impl Control {
    fn target(&self, id: &str) -> S3Result<String> {
        if id.len() != 64
            || !id.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
            || !valid_etag(&self.etag)
            || self.reason.trim().is_empty()
            || self.reason.len() > 512
            || self.reason.chars().any(char::is_control)
        {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(format!("nodes/{id}"))
    }
}

fn check_target(node: &str, etag: Option<&str>, local: &(String, String)) -> S3Result<()> {
    if node != local.0 {
        return Err(s3_error!(PreconditionFailed, "request must be sent to the selected node"));
    }
    if etag.is_some_and(|expected| expected != local.1) {
        return Err(etag_mismatch());
    }
    Ok(())
}

fn reply(receipt: &Value) -> S3Result<AdminResponse> {
    if receipt["accepted"].as_bool() == Some(false) {
        return Err(etag_mismatch());
    }
    owned_json_response(StatusCode::OK, receipt)
}

async fn control(
    mut req: AdminRequest,
    params: Params<'_, '_>,
    (app, credential): (Arc<AppContext>, rustfs_credentials::Credentials),
    command: Command,
) -> S3Result<AdminResponse> {
    if !cfg!(unix) && command.freeze().is_none() {
        return Err(s3_error!(NotImplemented));
    }
    // Local recovery must remain possible without contacting the other nodes.
    if matches!(command, Command::Freeze)
        && req.disabled_v5_methods.as_deref().is_some_and(|disabled| {
            disabled
                .iter()
                .any(|method| matches!(method.as_str(), "GetCluster" | "UnfreezeNode"))
        })
    {
        return Err(s3_error!(ServiceUnavailable));
    }
    if req.method() != Method::POST || req.uri().query().is_some() {
        return Err(s3_error!(InvalidRequest));
    }
    let body: Control = read_json_body(&mut req).await?;
    let node = body.target(params.get("node").ok_or_else(|| s3_error!(InvalidArgument))?)?;
    recovery_identity::require_active(&req, &app)?;
    let store = app.object_store();
    recovery_identity::check(req.headers(), None, store.id)?;
    let revision = app.s3_freeze_revision();
    let local = local_control_generation(&app, revision)?;
    check_target(&node, None, &local)?;

    // A restarted process may acknowledge an earlier accepted request for the
    // same node. Only fresh work requires the currently running generation.
    let replay = Request::for_owner(
        &req,
        command.method(),
        body.request_id.as_deref(),
        &(&node, &body.etag, &body.reason),
        || Ok(super::operation_claims_v5::credential_digest(&credential)),
    )?;
    if let Some(receipt) = replay.lookup(&store).await? {
        return reply(&receipt);
    }
    check_target(&node, Some(&body.etag), &local)?;
    if command.freeze().is_some_and(|frozen| frozen == (revision & 1 != 0)) {
        return Err(s3_error!(PreconditionFailed, "the requested freeze state is already active"));
    }
    let permit = match replay.begin(&store).await? {
        Admission::Replay(receipt) => return reply(&receipt),
        Admission::Fresh(permit) => permit,
    };
    // After admission, bind the local identity and the conditional transition
    // to the same revision. A late unfreeze cannot clear a second freeze.
    recovery_identity::require_active(&req, &app)?;
    let current = app.s3_freeze_revision();
    let target = local_control_generation(&app, current)?;
    if let Some(frozen) = command.freeze() {
        if target != local || current != revision || !app.set_s3_writes_frozen(revision, frozen) {
            permit.finish(&json!({"accepted":false})).await?;
            return Err(etag_mismatch());
        }
    } else {
        check_target(&node, Some(&body.etag), &target)?;
        system::request_graceful_shutdown();
    }
    let receipt = command.receipt();
    permit.finish(&receipt).await?;
    owned_json_response(StatusCode::OK, &receipt)
}

#[async_trait::async_trait]
impl Operation for RestartNodeV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let authorized = authorize_with_credentials(&req, AdminAction::ServiceRestartAdminAction).await?;
        control(req, params, authorized, Command::Restart).await
    }
}

#[async_trait::async_trait]
impl Operation for StopNodeV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let authorized = authorize_with_credentials(&req, AdminAction::ServiceStopAdminAction).await?;
        control(req, params, authorized, Command::Stop).await
    }
}

#[async_trait::async_trait]
impl Operation for FreezeNodeV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let authorized = authorize_with_credentials(&req, AdminAction::ServiceFreezeAdminAction).await?;
        control(req, params, authorized, Command::Freeze).await
    }
}

#[async_trait::async_trait]
impl Operation for UnfreezeNodeV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let authorized = authorize_with_credentials(&req, AdminAction::ServiceFreezeAdminAction).await?;
        control(req, params, authorized, Command::Unfreeze).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn input() -> Control {
        Control {
            etag: format!("\"{}\"", "b".repeat(64)),
            reason: "approved host maintenance".into(),
            request_id: None,
        }
    }

    #[test]
    fn service_receipt_replay_never_changes_the_target_or_admits_an_old_generation() {
        let body = input();
        let node = body.target(&"a".repeat(64)).unwrap();
        let local = (node.clone(), body.etag.clone());
        assert!(check_target(&node, Some(&body.etag), &local).is_ok());
        let other = (format!("nodes/{}", "c".repeat(64)), body.etag.clone());
        for generation in [None, Some(body.etag.as_str())] {
            assert_eq!(check_target(&node, generation, &other).unwrap_err().code().as_str(), "PreconditionFailed");
        }
        let replacement = (node.clone(), format!("\"{}\"", "d".repeat(64)));
        assert!(check_target(&node, None, &replacement).is_ok());
        assert_eq!(
            check_target(&node, Some(&body.etag), &replacement)
                .unwrap_err()
                .code()
                .as_str(),
            "EtagMismatch"
        );
    }

    #[test]
    fn service_receipts_describe_admission_only_and_keep_distinct_operations() {
        assert_eq!(Command::Stop.receipt(), json!({"accepted":true,"state":"REQUESTED"}));
        assert_eq!(
            Command::Restart.receipt(),
            json!({
                "accepted":true,"state":"REQUESTED","warnings":["RESTART_REQUIRES_PROCESS_MANAGER"]
            })
        );
        assert_ne!(Command::Stop.method(), Command::Restart.method());
        assert_eq!(Command::Freeze.receipt(), json!({"accepted":true,"state":"FROZEN"}));
        assert_eq!(Command::Unfreeze.receipt(), json!({"accepted":true,"state":"UNFROZEN"}));
        assert_ne!(Command::Freeze.method(), Command::Unfreeze.method());
    }

    #[test]
    fn service_controls_reject_ambiguous_actions_and_require_an_explicit_reason() {
        let mut body = input();
        let id = "1".repeat(64);
        for reason in ["", " ", "unexpected\nline", "nul\0", &"a".repeat(513)] {
            body.reason = reason.into();
            assert!(body.target(&id).is_err());
        }
        body.reason = "a".repeat(512);
        assert!(body.target(&id).is_ok());
        for extras in [
            json!({"action":"stop"}),
            json!({"requestId":null}),
            json!({"requestId":"bad"}),
            json!({"force":true}),
        ] {
            let mut value = extras;
            value["reason"] = json!("host maintenance");
            value["etag"] = json!(body.etag);
            assert!(serde_json::from_value::<Control>(value).is_err());
        }
    }

    proptest! {
        #[test]
        fn service_target_names_are_exact_lowercase_node_digests(id in ".{0,100}", length in 0..90usize) {
            let body=input();
            prop_assert_eq!(body.target(&id).is_ok(), id.len() == 64 && id.bytes().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
            prop_assert_eq!(body.target(&"f".repeat(length)).is_ok(), length==64);
            prop_assert!(body.target(&"F".repeat(length)).is_err());
        }
    }
}
