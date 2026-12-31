// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::{bucket_settings_v5::named_fields, pagination_v5::PageScope};
use crate::pool_reload::{CheckSeverity, PoolSpec, PoolValidation};
use serde_json::json;
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};

pub(super) const MAX_PLAN_BYTES: usize = 384 * 1024;

#[derive(Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Source {
    #[default]
    Inline,
    File,
}

#[derive(Deserialize)]
struct NamedSpec(#[serde(deserialize_with = "named_fields")] PoolSpec);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    #[serde(default)]
    source: Source,
    #[serde(default, deserialize_with = "present_value")]
    pools: Option<Vec<NamedSpec>>,
}

impl Config {
    fn resolve(self) -> S3Result<Option<Vec<PoolSpec>>> {
        match (self.source, self.pools) {
            (Source::File, None) => Ok(None),
            (Source::Inline, Some(pools)) if !pools.is_empty() && pools.iter().all(|p| !p.0.endpoints.is_empty()) => {
                Ok(Some(pools.into_iter().map(|p| p.0).collect()))
            }
            _ => Err(invalid()),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Check {
    #[serde(deserialize_with = "named_fields")]
    config: Config,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Preflight {
    #[serde(deserialize_with = "named_fields")]
    config: Config,
    etag: String,
    #[serde(default, deserialize_with = "present_value")]
    maintenance_id: Option<String>,
}

fn guidance(id: &str) -> &'static str {
    match id {
        "config_source" => "Supply an inline pool list or check the node's configured startup file.",
        "endpoint_syntax" => "Use one native volume expression per pool, unique drives and the current endpoint scheme.",
        "topology_transition" => "Append pools in order or remove only fully drained pools from a surviving node.",
        "pool_geometry" | "erasure_stripes" => "Keep each pool's stripe width and both STANDARD and RRS parity counts unchanged.",
        "maintenance_mode" => "Enter maintenance and confirm the current window before applying changes.",
        "movement_exclusion" => "Wait for decommission or rebalance to finish before applying changes.",
        "local_filesystem" | "local_config_persistence" => {
            "Check local storage paths and the startup configuration on this node."
        }
        "peer_cluster_preflight" => "Bring offline nodes back and verify their staged configuration and clocks.",
        "disk_format_probe" => "Restore offline drives and verify deployment identity before retrying.",
        "os_rlimit_nofile" => "Review the open file limit on every node.",
        _ => "Review the node's pool configuration before applying changes.",
    }
}

fn validation(report: &PoolValidation, topology: &str) -> Value {
    let mut issues = Vec::new();
    let mut warnings = Vec::new();
    for check in &report.checks {
        // Native summaries and remediation can contain configuration paths,
        // peer messages and raw parser input. Expose stable findings instead.
        let target = match check.status {
            CheckSeverity::Pass => continue,
            CheckSeverity::Fail => &mut issues,
            CheckSeverity::Warn => &mut warnings,
        };
        target.push(json!({"field":"config","reason":check.id.to_ascii_uppercase(),"message":guidance(&check.id)}));
    }
    if report.offline_disks > 0 {
        issues.push(json!({"field":"config.pools","reason":"DISKS_OFFLINE","message":format!("{} drive(s) offline. Restore them and repeat preflight.",report.offline_disks)}));
    }
    if !report.valid && issues.is_empty() {
        issues.push(json!({"field":"config","reason":"INVALID_TOPOLOGY","message":guidance("topology_transition")}));
    }
    let mut changes = Vec::new();
    if let Some(diff) = &report.config.diff {
        for (reason, rows) in [("ADD_POOL", &diff.added_pools), ("REMOVE_POOL", &diff.removed_pools)] {
            for row in rows {
                changes.push(json!({"field":format!("config.pools[{}]",row.pool_index),"reason":reason,
                    "message":format!("{} set(s), {} drives per set",row.set_count,row.drives_per_set)}));
            }
        }
    }
    let mut output = json!({"valid":report.valid,"issues":issues,"etag":topology,"warnings":warnings,"changes":changes});
    if report.config.diff.is_some() && report.fingerprint.is_some() {
        output["candidateVolumes"] = json!(report.config.candidate_volumes);
    }
    output
}

pub(super) async fn check(req: &AdminRequest, ctx: Context, input: Check) -> S3Result<AdminResponse> {
    let pools = input.config.resolve()?;
    let snapshot = ctx.inventory(req).await?;
    let report = pool_reload::validate_pool_config(req.envelope().server_context(), &ctx.store, pools, None)
        .await
        .map_err(native_error)?;
    ctx.ensure_current(req, &snapshot)?;
    owned_json_response(StatusCode::OK, &validation(&report, &snapshot.etag))
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Plan {
    pub version: u8,
    pub expires: i64,
    pub topology: String,
    pub maintenance_id: String,
    pub maintenance_etag: String,
    pub fingerprint: [u8; 32],
    pub inline_volumes: Option<Vec<String>>,
}

pub(super) async fn preflight(req: &AdminRequest, ctx: Context, input: Preflight) -> S3Result<AdminResponse> {
    if !valid_etag(&input.etag) || input.maintenance_id.as_ref().is_some_and(|id| !pool_id(id)) {
        return Err(invalid());
    }
    let pools = input.config.resolve()?;
    ctx.require_fleet(req, "PreflightPoolReload").await?;
    let inline = pools.is_some();
    let snapshot = ctx.inventory(req).await?;
    if input.etag != snapshot.etag {
        return Err(etag_mismatch());
    }
    let record = pool_reload::read_maintenance_snapshot(ctx.store.clone())
        .await
        .map_err(|_| unavailable())?;
    let window = maintenance_view(ctx.store.id, &snapshot.names, record.as_ref());
    if window["pendingCommit"] != false || input.maintenance_id.as_deref() != window["maintenanceId"].as_str() {
        return Err(etag_mismatch());
    }
    let epoch = record
        .as_ref()
        .filter(|(state, _)| state.active)
        .map(|(state, _)| state.epoch);
    let report = pool_reload::validate_pool_config(req.envelope().server_context(), &ctx.store, pools, epoch)
        .await
        .map_err(native_error)?;
    let current = pool_reload::read_maintenance_snapshot(ctx.store.clone())
        .await
        .map_err(|_| unavailable())?;
    if current.as_ref().map(|(_, id)| id) != record.as_ref().map(|(_, id)| id) {
        return Err(etag_mismatch());
    }
    ctx.ensure_current(req, &snapshot)?;
    let mut output = validation(&report, &snapshot.etag);
    output["maintenanceActive"] = window["active"].clone();
    let Some(maintenance_id) = input.maintenance_id else {
        output["valid"] = json!(false);
        output["issues"].as_array_mut().ok_or_else(unavailable)?.push(json!({
            "field":"maintenanceId","reason":"MAINTENANCE_REQUIRED","message":guidance("maintenance_mode")
        }));
        return owned_json_response(StatusCode::OK, &output);
    };
    if report.valid {
        let expires = OffsetDateTime::now_utc() + Duration::minutes(15);
        let plan = Plan {
            version: 1,
            expires: expires.unix_timestamp(),
            topology: snapshot.etag,
            maintenance_id,
            maintenance_etag: window["etag"].as_str().ok_or_else(unavailable)?.to_owned(),
            fingerprint: report.fingerprint.ok_or_else(unavailable)?,
            inline_volumes: inline.then_some(report.config.candidate_volumes),
        };
        // FILE plans contain only the digest, not the file or its secrets.
        let scope = PageScope::new(req, "PreflightPoolReload", &())?;
        output["planId"] = json!(scope.encode_with_limit(&plan, MAX_PLAN_BYTES)?);
        output["expireTime"] = json!(expires.format(&Rfc3339).map_err(|_| unavailable())?);
    }
    owned_json_response(StatusCode::OK, &output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn pool_check_requires_explicit_named_pools_or_only_the_startup_file() {
        let spec = json!({"stripeWidth":4,"standardParity":2,"rrsParity":1,"endpoints":["/pool/drive{1...4}"]});
        let inline = serde_json::from_value::<Check>(json!({"config":{"pools":[spec]}}))
            .unwrap()
            .config
            .resolve()
            .unwrap()
            .unwrap();
        assert_eq!(inline.len(), 1);
        assert_eq!(inline[0].rrs_parity, 1);
        let file = serde_json::from_value::<Check>(json!({"config":{"source":"FILE"}}))
            .unwrap()
            .config
            .resolve()
            .unwrap();
        assert!(file.is_none());
        for config in [
            json!({}),
            json!({"pools":[]}),
            json!({"source":"INLINE"}),
            json!({"source":"FILE","pools":[spec]}),
            json!({"pools":[{"endpoints":[],"stripeWidth":4,"standardParity":2,"rrsParity":1}]}),
        ] {
            assert!(
                serde_json::from_value::<Check>(json!({"config":config}))
                    .unwrap()
                    .config
                    .resolve()
                    .is_err()
            );
        }
        for config in [
            json!({"source":"FILE","pools":null}),
            json!({"source":"FILE","path":"/etc/other"}),
            json!({"source":"FILE","configFilePath":"/etc/other"}),
            json!({"source":null}),
            json!({"pools":[[["/x"],4,2,1]]}),
            json!(["INLINE", [spec]]),
        ] {
            assert!(serde_json::from_value::<Check>(json!({"config":config})).is_err());
        }
        assert!(serde_json::from_str::<Check>(r#"{"config":{"source":"FILE","source":"INLINE"}}"#).is_err());
    }

    proptest! {
        #[test]
        fn pool_json_parser_rejects_unrecognized_file_selectors(field in "[a-zA-Z_]{1,48}"){
            prop_assume!(field!="source"&&field!="pools");
            let mut value=json!({"config":{"source":"FILE"}});
            value["config"][&field]=json!("/alternate");
            prop_assert!(serde_json::from_value::<Check>(value).is_err());
        }
    }
}
