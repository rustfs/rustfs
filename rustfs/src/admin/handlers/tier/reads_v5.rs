// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::pagination_v5::parse_query;
use crate::admin::runtime_sources::AppContext;
use crate::admin::utils::owned_json_response;
use rustfs_s3_types::s3_error;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

pub(in crate::admin::handlers) struct GetTierStatsV5Handler;
pub(in crate::admin::handlers) struct VerifyTierV5Handler;
pub(in crate::admin::handlers) struct GetLatestTierMutationV5Handler;
pub(in crate::admin::handlers) struct GetTierMutationV5Handler;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StatsQuery {
    tier: Option<String>,
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

async fn authorize(req: &AdminRequest) -> S3Result<Arc<AppContext>> {
    let credentials = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    let (caller, owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
    authorize_list_tiers(req, &caller, owner).await?;
    if !req.body_is_known_empty() {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(app)
}

fn reply(req: &AdminRequest, app: &Arc<AppContext>, value: Value) -> S3Result<AdminResponse> {
    if !app_context_from_envelope(req.envelope()).is_some_and(|live| Arc::ptr_eq(&live, app)) {
        return Err(unavailable());
    }
    owned_json_response(StatusCode::OK, &value)
}

pub(super) fn check_tier(tier: &str) -> S3Result<()> {
    if tier.trim().is_empty() || tier.contains('/') || tier.chars().any(char::is_control) {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(())
}

fn tier_parameter(req: &AdminRequest, params: &Params<'_, '_>) -> S3Result<String> {
    if req.uri().query().is_some_and(|q| !q.is_empty()) {
        return Err(s3_error!(InvalidArgument));
    }
    let tier = tier_mutation_name(params)?;
    check_tier(&tier)?;
    Ok(tier)
}

fn stats(inventory: HashMap<String, TierStats>, sample: Option<String>, target: Option<&str>) -> Value {
    let mut rows: Vec<_> = inventory
        .into_iter()
        .filter(|(tier, _)| target.is_none_or(|target| tier.eq_ignore_ascii_case(target)))
        .collect();
    rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    let entries: Vec<_> = rows
        .into_iter()
        .map(|(tier, v)| json!({"prefix":tier,"sizeBytes":v.total_size.to_string(),"objects":v.num_objects.to_string()}))
        .collect();
    let mut result = json!({"name":"tierStats","entries":entries});
    if let Some(time) = sample {
        result["sampleTime"] = json!(time);
    }
    result
}

#[async_trait::async_trait]
impl Operation for GetTierStatsV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = authorize(&req).await?;
        let query: StatsQuery = parse_query(req.uri().query())?;
        if let Some(tier) = &query.tier {
            check_tier(tier)?;
        }
        let (status, inventory) = tier_inventory(Some(app.object_store())).await;
        if status.status == "unavailable" {
            return Err(unavailable());
        }
        reply(&req, &app, stats(inventory, status.updated_at, query.tier.as_deref()))
    }
}

fn verification(result: std::io::Result<()>) -> S3Result<Value> {
    match result {
        Ok(()) => Ok(json!({"valid":true,"issues":[]})),
        Err(err)
            if err
                .get_ref()
                .and_then(|inner| inner.downcast_ref::<AdminError>())
                .is_some_and(|err| err.code == ERR_TIER_NOT_FOUND.code) =>
        {
            Err(s3_error!(NoSuchKey))
        }
        // The backend diagnostic may contain a host, a request URL or credentials.
        Err(_) => Ok(json!({"valid":false,"issues":[{"field":"tier","reason":"TIER_VERIFICATION_FAILED"}]})),
    }
}

#[async_trait::async_trait]
impl Operation for VerifyTierV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = authorize(&req).await?;
        let tier = tier_parameter(&req, &params)?;
        let result = TierConfigMgr::verify_without_manager_lock(&app.tier_config().handle(), &tier).await;
        reply(&req, &app, verification(result)?)
    }
}

// Only the durable decision phase participates. Elapsed time and a node's
// local scan position can change without changing the cancellable generation.
pub(super) fn mutation(deployment: Uuid, tier: &str, id: Uuid, phase: &str) -> Value {
    let name = format!("tiers/{}/mutations/{id}", urlencoding::encode(tier));
    let mut hash = Sha256::new();
    hash.update(b"rustfs.admin.v5.tier-mutation.v1\0");
    hash.update(deployment.as_bytes());
    hash.update(name.as_bytes());
    hash.update([0]);
    hash.update(phase.as_bytes());
    let etag = format!("\"{}\"", faster_hex::hex_string(&hash.finalize()));
    json!({"name":name,"progress":{"state":phase},"etag":etag})
}

fn with_scan_progress(mut value: Value, (kind, seq, idle): (&str, u64, u64)) -> Value {
    value["progress"]["kind"] = json!(kind);
    value["progress"]["progressSeq"] = json!(seq.to_string());
    value["progress"]["idleMillis"] = json!(idle.to_string());
    value
}

async fn read_mutation(req: AdminRequest, params: Params<'_, '_>, latest: bool) -> S3Result<AdminResponse> {
    let app = authorize(&req).await?;
    let detail = match req.uri().query() {
        None | Some("") => false,
        Some("view=DETAIL") => true,
        _ => return Err(s3_error!(InvalidArgument)),
    };
    let tier = tier_mutation_name(&params)?;
    check_tier(&tier)?;
    let id = if latest {
        None
    } else {
        let raw = params.get("mutation").ok_or_else(|| s3_error!(InvalidArgument))?;
        let id = parse_tier_mutation_id(raw)?;
        if id.to_string() != raw {
            return Err(s3_error!(InvalidArgument));
        }
        Some(id)
    };
    let store = app.object_store();
    let status = TierConfigMgr::proof_mutation(store.clone(), &tier, id, false)
        .await
        .map_err(|err| {
            if err.status_code == StatusCode::NOT_FOUND {
                s3_error!(NoSuchKey)
            } else {
                unavailable()
            }
        })?;
    let value = mutation(store.id, &tier, status.mutation_id(), status.phase());
    let value = if detail {
        with_scan_progress(value, status.scan_progress())
    } else {
        value
    };
    reply(&req, &app, value)
}

#[async_trait::async_trait]
impl Operation for GetLatestTierMutationV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        read_mutation(req, params, true).await
    }
}

#[async_trait::async_trait]
impl Operation for GetTierMutationV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        read_mutation(req, params, false).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn tier_inventory_distinguishes_unmeasured_from_zero_and_preserves_large_counts() {
        let sample = "2026-11-01T00:00:00Z";
        let inventory = HashMap::from([
            (
                "warm".into(),
                TierStats {
                    total_size: u64::MAX,
                    num_objects: 9_007_199_254_740_993,
                    num_versions: 0,
                },
            ),
            ("cold".into(), TierStats::default()),
        ]);
        let none = stats(inventory.clone(), None, Some("missing"));
        assert_eq!(none, json!({"name":"tierStats","entries":[]}));
        let measured = stats(inventory.clone(), Some(sample.to_string()), None);
        assert_eq!(measured["sampleTime"], sample);
        assert_eq!(measured["entries"][0], json!({"prefix":"cold","objects":"0","sizeBytes":"0"}));
        assert_eq!(measured["entries"][1]["sizeBytes"], u64::MAX.to_string());
        assert_eq!(measured["entries"][1]["objects"], "9007199254740993");
        assert_eq!(stats(inventory, None, Some("WARM"))["entries"], json!([measured["entries"][1]]));
    }

    #[test]
    fn tier_verification_never_returns_driver_diagnostics_or_config() {
        assert_eq!(verification(Ok(())).unwrap(), json!({"valid":true,"issues":[]}));
        let failed = verification(Err(std::io::Error::other("private backend diagnostic"))).unwrap();
        assert_eq!(
            failed,
            json!({"valid":false,"issues":[{"field":"tier","reason":"TIER_VERIFICATION_FAILED"}]})
        );
        assert_eq!(
            verification(Err(std::io::Error::other(ERR_TIER_NOT_FOUND.clone())))
                .unwrap_err()
                .code(),
            &S3ErrorCode::NoSuchKey
        );
    }

    #[test]
    fn tier_scan_counters_are_lossless_and_do_not_invalidate_phase_etags() {
        let base = mutation(Uuid::new_v4(), "COLD", Uuid::new_v4(), "SCANNING");
        let detail = with_scan_progress(base.clone(), ("REMOVE", u64::MAX, 900_000));
        assert_eq!(base["progress"], json!({"state":"SCANNING"}));
        assert_eq!(detail["etag"], base["etag"]);
        assert_eq!(
            detail["progress"],
            json!({"state":"SCANNING","kind":"REMOVE","progressSeq":u64::MAX.to_string(),"idleMillis":"900000"})
        );
    }

    #[test]
    fn tier_mutation_etags_bind_the_owner_phase_and_tier() {
        let deployment = Uuid::new_v4();
        let id = Uuid::new_v4();
        let value = mutation(deployment, "a+b %", id, "SCANNING");
        assert_eq!(value["name"], format!("tiers/a%2Bb%20%25/mutations/{id}"));
        let etag = &value["etag"];
        assert!(crate::admin::handlers::admin_v5::valid_etag(etag.as_str().unwrap()));
        for other in [
            mutation(Uuid::new_v4(), "a+b %", id, "SCANNING"),
            mutation(deployment, "a+b %", Uuid::new_v4(), "SCANNING"),
            mutation(deployment, "other", id, "SCANNING"),
            mutation(deployment, "a+b %", id, "CANCELLING"),
        ] {
            assert_ne!(&other["etag"], etag);
        }
    }

    proptest! {
        #[test]
        fn tier_stats_filters_are_literal_and_never_coalesce_duplicates(value in ".{0,42}"){
            let query=url::form_urlencoded::Serializer::new(String::new()).append_pair("tier",&value).finish();
            let stats:StatsQuery=parse_query(Some(&query)).unwrap();
            prop_assert_eq!(stats.tier.as_deref(),Some(value.as_str()));
            prop_assert!(parse_query::<StatsQuery>(Some(&(query+"&tier=second"))).is_err());
            if value.trim().is_empty()||value.contains('/')||value.chars().any(char::is_control){prop_assert!(check_tier(&value).is_err());}
        }
    }
}
