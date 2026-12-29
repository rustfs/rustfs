// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Tier selectors and paged management summaries.

use super::pagination_v5::{DirectoryPage, parse_query};
use super::tier::{cluster_tier_daily_stats, format_rfc3339, tier_inventory};
use crate::admin::auth::{
    AdminResourceScope, authenticate_envelope_credentials_with_context,
    authorize_authenticated_admin_envelope_with_context_and_scope,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope, current_token_signing_key};
use crate::admin::storage_api::runtime_sources::TierConfigMgr;
use crate::admin::storage_api::tier::{TierConfig, TierType};
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use matchit::Params;
use rustfs_credentials::Credentials;
use rustfs_data_usage::TierStats;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Result, s3_error};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(super) struct ListTiersV5Handler;

const METHOD: &str = "ListTiers";
const BASIC: &str = "BASIC";
const WITH_STATS: &str = "WITH_STATS";

#[derive(Clone, Serialize)]
pub(super) struct TierChoice {
    name: String,
    provider: TierType,
    #[serde(skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
    #[serde(rename = "credentialEtag", skip_serializing_if = "Option::is_none")]
    credential_etag: Option<String>,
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
    fn page(self) -> S3Result<(&'static str, DirectoryPage)> {
        let view = match self.view.as_deref() {
            None | Some(BASIC) => BASIC,
            Some(WITH_STATS) => WITH_STATS,
            Some(_) => return Err(s3_error!(InvalidArgument, "view must be BASIC or WITH_STATS")),
        };
        let page = DirectoryPage::new("tiers", self.filter.as_deref(), false, self.page_size.as_deref(), self.page_token)?;
        Ok((view, page))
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

pub(super) fn tier_etag(deployment: uuid::Uuid, name: &str, revision: [u8; 32]) -> String {
    let digest = Sha256::new()
        .chain_update(b"rustfs.admin.v5.tier.v1\0")
        .chain_update(deployment.as_bytes())
        .chain_update(revision)
        .chain_update(name.as_bytes())
        .finalize();
    format!("\"{}\"", faster_hex::hex_string(&digest))
}

// Lifecycle tokens resume in ListTiers. Both pages must hash the same revisioned rows.
async fn directory(
    app: &AppContext,
    with_credentials_revision: bool,
) -> S3Result<(Vec<TierConfig>, BTreeMap<String, TierChoice>)> {
    let store = app.object_store();
    let deployment = store.id;
    let key = with_credentials_revision.then(current_token_signing_key).flatten();
    let mut snapshot = TierConfigMgr::directory_snapshot(store, key.as_deref())
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    let rows = snapshot
        .configs
        .iter()
        .map(|tier| {
            (
                tier.name.clone(),
                TierChoice {
                    name: tier.name.clone(),
                    provider: tier.tier_type.clone(),
                    etag: snapshot.revision.map(|stamp| tier_etag(deployment, &tier.name, stamp)),
                    credential_etag: snapshot.credential_etags.remove(&tier.name),
                },
            )
        })
        .collect();
    Ok((snapshot.configs, rows))
}

pub(super) async fn lifecycle_tier_choices(
    req: &AdminRequest,
    app: &AppContext,
    references: &BTreeSet<&str>,
) -> S3Result<(Vec<TierChoice>, Vec<TierChoice>, Option<String>)> {
    let (_, rows) = directory(app, false).await?;
    let linked = references.iter().filter_map(|key| rows.get(*key).cloned()).collect();
    let (_, page) = Query::default().page()?;
    let (page, token) = page.select(req, METHOD, &BASIC, rows)?;
    Ok((page, linked, token))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Response<T> {
    tiers: Vec<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stats_status: Option<StatsStatus>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StatsStatus {
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    sample_time: Option<String>,
    nodes_reporting: usize,
    nodes_expected: usize,
    activity_complete: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TierCounters {
    total_size: String,
    num_versions: String,
    num_objects: String,
}

impl From<TierStats> for TierCounters {
    fn from(stats: TierStats) -> Self {
        Self {
            total_size: stats.total_size.to_string(),
            num_versions: stats.num_versions.to_string(),
            num_objects: stats.num_objects.to_string(),
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TierSummary {
    #[serde(flatten)]
    choice: TierChoice,
    #[serde(skip_serializing_if = "String::is_empty")]
    endpoint: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    bucket: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    prefix: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    region: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    inventory: Option<TierCounters>,
    #[serde(skip_serializing_if = "Option::is_none")]
    transitions_last24h: Option<TierCounters>,
    #[serde(skip_serializing_if = "Option::is_none")]
    transitions_updated_at: Option<String>,
}

pub(super) fn public_endpoint(endpoint: String) -> String {
    let parsed = if endpoint.contains("://") {
        url::Url::parse(&endpoint)
    } else {
        url::Url::parse(&format!("https://{endpoint}"))
    };
    if parsed.is_ok_and(|url| {
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
    }) {
        endpoint
    } else {
        String::new()
    }
}

async fn tier_stats_page(
    app: &AppContext,
    configs: BTreeMap<&str, &TierConfig>,
    tiers: Vec<TierChoice>,
) -> (Vec<TierSummary>, StatsStatus) {
    let (inventory, activity) = tokio::join!(
        tier_inventory(Some(app.object_store())),
        cluster_tier_daily_stats(app.transition_state().daily_tier_stats(), app.notification_system().handle()),
    );
    let (inventory_status, inventory) = inventory;
    let stats_status = StatsStatus {
        status: inventory_status.status,
        sample_time: inventory_status.updated_at,
        nodes_reporting: activity.nodes_reporting,
        nodes_expected: activity.nodes_expected,
        activity_complete: activity.is_complete(),
    };
    let tiers = tiers
        .into_iter()
        .map(|choice| {
            let config = configs[choice.name.as_str()];
            let inventory = inventory.get(&choice.name).copied().map(TierCounters::from);
            let transitions = activity.stats.get(&choice.name);
            TierSummary {
                choice,
                endpoint: public_endpoint(config.endpoint()),
                bucket: config.bucket(),
                prefix: config.prefix(),
                region: config.region(),
                inventory,
                transitions_last24h: transitions.map(|stats| stats.total().into()),
                transitions_updated_at: transitions.and_then(|stats| format_rfc3339(stats.updated_at())),
            }
        })
        .collect();
    (tiers, stats_status)
}

#[async_trait::async_trait]
impl Operation for ListTiersV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let input = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
        let (caller, owner) = authenticate_envelope_credentials_with_context(input, req.envelope()).await?;
        authorize_list_tiers(&req, &caller, owner).await?;

        let query: Query = parse_query(req.uri().query())?;
        let (view, page) = query.page()?;
        let (configs, rows) = directory(&app, view == WITH_STATS).await?;
        let response = if view == WITH_STATS {
            let configs: BTreeMap<_, _> = configs.iter().map(|config| (config.name.as_str(), config)).collect();
            let (tiers, next_page_token) = page.select_searching(&req, METHOD, &view, rows, |row, term| {
                row.provider.as_lowercase().contains(term)
                    || configs[row.name.as_str()].bucket().to_ascii_lowercase().contains(term)
            })?;
            let (tiers, stats_status) = tier_stats_page(&app, configs, tiers).await;
            owned_json_response(
                StatusCode::OK,
                &Response {
                    tiers,
                    next_page_token,
                    stats_status: Some(stats_status),
                },
            )
        } else {
            let (tiers, next_page_token) = page.select(&req, METHOD, &BASIC, rows)?;
            owned_json_response(
                StatusCode::OK,
                &Response {
                    tiers,
                    next_page_token,
                    stats_status: None,
                },
            )
        };
        if !app_context_from_envelope(req.envelope()).is_some_and(|current| Arc::ptr_eq(&current, &app)) {
            return Err(s3_error!(ServiceUnavailable));
        }
        response
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tier_summary_omits_endpoints_with_credentials_or_query_values() {
        for endpoint in ["storage.example.test:9000", "https://storage.example.test:9000"] {
            assert_eq!(public_endpoint(endpoint.into()), endpoint);
        }
        for endpoint in [
            "https://user:secret@storage.example.test",
            "storage.example.test?token=secret",
        ] {
            assert_eq!(public_endpoint(endpoint.into()), "");
        }
    }

    #[test]
    fn tier_summary_counters_encode_the_full_uint64() {
        let counters = TierCounters::from(TierStats {
            total_size: u64::MAX,
            num_objects: 3,
            num_versions: 7,
        });
        assert_eq!(
            serde_json::to_value(counters).unwrap(),
            serde_json::json!({"totalSize":"18446744073709551615", "numObjects":"3", "numVersions":"7"}),
        );
    }
}
