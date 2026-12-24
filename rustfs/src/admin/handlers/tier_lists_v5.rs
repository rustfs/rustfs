// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read-only tier selectors that never serialize provider settings.

use super::pagination_v5::{DirectoryPage, parse_query};
use crate::admin::auth::{
    AdminResourceScope, authenticate_envelope_credentials_with_context,
    authorize_authenticated_admin_envelope_with_context_and_scope,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope};
use crate::admin::storage_api::tier::TierType;
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use matchit::Params;
use rustfs_credentials::Credentials;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Result, s3_error};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(super) struct ListTiersV5Handler;

const METHOD: &str = "ListTiers";
const BASIC: &str = "BASIC";

#[derive(Clone, Serialize)]
pub(super) struct TierChoice {
    name: String,
    provider: TierType,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    filter: Option<String>,
    view: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

impl Query {
    fn page(self) -> S3Result<DirectoryPage> {
        if !matches!(self.view.as_deref(), None | Some(BASIC)) {
            return Err(s3_error!(InvalidArgument, "view must be BASIC"));
        }
        DirectoryPage::new("tiers", self.filter.as_deref(), false, self.page_size.as_deref(), self.page_token)
    }
}

pub(super) async fn authorize_list_tiers(req: &AdminRequest, caller: &Credentials, owner: bool) -> S3Result<()> {
    authorize_authenticated_admin_envelope_with_context_and_scope(
        req.envelope(),
        caller,
        owner && caller.session_token.is_empty() && !caller.is_service_account(),
        vec![Action::AdminAction(AdminAction::ListTierAction)],
        AdminResourceScope::bucket_object("", ""),
    )
    .await
}

async fn directory(app: &AppContext) -> BTreeMap<String, TierChoice> {
    let tier_config = app.tier_config().handle();
    tier_config
        .read()
        .await
        .list_tiers()
        .into_iter()
        .map(|tier| {
            (
                tier.name.clone(),
                TierChoice {
                    name: tier.name,
                    provider: tier.tier_type,
                },
            )
        })
        .collect()
}

pub(super) async fn lifecycle_tier_choices(
    req: &AdminRequest,
    app: &AppContext,
    references: &BTreeSet<&str>,
) -> S3Result<(Vec<TierChoice>, Vec<TierChoice>, Option<String>)> {
    let rows = directory(app).await;
    let linked = references.iter().filter_map(|key| rows.get(*key).cloned()).collect();
    let (page, token) = Query::default().page()?.select(req, METHOD, &BASIC, rows)?;
    Ok((page, linked, token))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Response {
    tiers: Vec<TierChoice>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

#[async_trait::async_trait]
impl Operation for ListTiersV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let input = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
        let (caller, owner) = authenticate_envelope_credentials_with_context(input, req.envelope()).await?;
        authorize_list_tiers(&req, &caller, owner).await?;

        let query: Query = parse_query(req.uri().query())?;
        let (tiers, next_page_token) = query.page()?.select(&req, METHOD, &BASIC, directory(&app).await)?;
        if !app_context_from_envelope(req.envelope()).is_some_and(|current| Arc::ptr_eq(&current, &app)) {
            return Err(s3_error!(ServiceUnavailable));
        }
        owned_json_response(StatusCode::OK, &Response { tiers, next_page_token })
    }
}
