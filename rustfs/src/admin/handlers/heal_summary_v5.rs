// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! A measured MRF backlog with opaque identifiers for missing reports.

use super::heal::collect_heal_summary;
use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::utils::owned_json_response;
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Result, s3_error};
use serde::Serialize;

pub(super) struct GetHealSummaryV5Handler;

#[derive(Serialize)]
struct HealSummary {
    name: &'static str,
    pending: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    unreachable: Vec<String>,
}

impl From<(u64, Vec<String>)> for HealSummary {
    fn from((pending, unreachable): (u64, Vec<String>)) -> Self {
        Self {
            name: "healSummary",
            pending: pending.to_string(),
            unreachable,
        }
    }
}

#[async_trait::async_trait]
impl Operation for GetHealSummaryV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if super::cluster_v5::detail::requested(&req)? {
            let app = super::cluster_v5::authorize(&req, AdminAction::HealAdminAction).await?;
            super::cluster_v5::detail::require_enabled(&req, &["GetBackgroundHeal"])?;
            let status =
                super::cluster_v5::detail::running(&req, &app, super::heal::collect_background_heal_status(&app)).await?;
            let body = super::heal::encode_background_heal_status(
                &status.info,
                status.state,
                status.operations,
                status.progress,
                status.completed_healed_objects,
                status.complete,
                &status.coverage,
            )?;
            return Ok(super::heal::json_response(StatusCode::OK, body));
        }
        if req.method() != Method::GET {
            return Err(s3_error!(MethodNotAllowed));
        }
        if req.uri().query().is_some() || !req.body_is_known_empty() {
            return Err(s3_error!(InvalidArgument));
        }
        authorize_admin_envelope_with_context_and_scope(
            req.envelope(),
            vec![Action::AdminAction(AdminAction::HealAdminAction)],
            AdminResourceScope::bucket_object("", ""),
        )
        .await?;
        let summary = collect_heal_summary(&req).await?;
        owned_json_response(StatusCode::OK, &HealSummary::from(summary))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use crate::storage::rpc::node_service::mrf;
    use rustfs_s3_types::S3ErrorCode;
    use serde_json::json;

    #[test]
    fn heal_summary_serializes_measured_zero_and_full_uint64_without_node_addresses() {
        super::super::assert_v5_golden("heal_summary_empty.json", &HealSummary::from((0, vec![])));
        let id = mrf::node_id("peer.internal:9000");
        assert_eq!(
            json!(HealSummary::from((u64::MAX, vec![id.clone()]))),
            json!({"name": "healSummary", "pending": "18446744073709551615", "unreachable": [id]})
        );
    }

    #[tokio::test]
    async fn heal_summary_rejects_selectors_bodies_non_reads_and_missing_authentication() {
        let path = "/rustfs/admin/v5/healSummary";
        for (request, expected) in [
            (TestRequest::new(Method::GET, format!("{path}?cursor=next")), S3ErrorCode::InvalidArgument),
            (TestRequest::new(Method::GET, path).body(b"{}".to_vec()), S3ErrorCode::InvalidArgument),
            (TestRequest::new(Method::POST, path), S3ErrorCode::MethodNotAllowed),
            (TestRequest::new(Method::GET, path), S3ErrorCode::InvalidRequest),
        ] {
            let result = GetHealSummaryV5Handler.call(request.build(), Params::new()).await;
            assert!(matches!(result, Err(error) if error.code() == &expected));
        }
    }
}
