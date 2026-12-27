// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Conditional changes to the persisted display preference shared with v3.

use super::{
    AuthorizedStorageUnitsUpdate, MAX_BODY_SIZE, StorageUnitMode, UpdateStorageUnitsV5Handler, json_response, mode_from_config,
    storage_config_error, supervise_admin_mutation,
};
use crate::admin::handlers::admin_v5::{etag_mismatch, read_json_body_with_validated_query};
use crate::admin::handlers::bucket_settings_v5::present_request_id;
use crate::admin::handlers::mutation_receipt_v5::{Admission, Request};
use crate::admin::handlers::pagination_v5::parse_query;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::storage_api::config::read_admin_server_config_snapshot;
use crate::admin::storage_api::runtime::ECStore;
use crate::storage::StorageError;
use http::Method;
use matchit::Params;
use rustfs_s3_types::{S3Result, s3_error};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;
use uuid::Uuid;

pub(super) const UNCONFIGURED: &str = r#""storageUnits-unconfigured""#;

pub(super) fn etag(id: Uuid) -> String {
    format!(r#""storageUnits-{id}""#)
}

fn valid_etag(value: &str) -> bool {
    value == UNCONFIGURED
        || value
            .strip_prefix("\"storageUnits-")
            .and_then(|id| id.strip_suffix('"'))
            .and_then(|id| Uuid::parse_str(id).ok())
            .is_some_and(|id| !id.is_nil() && etag(id) == value)
}

pub(in crate::admin::handlers) fn can_update_storage_units(store: &ECStore) -> bool {
    !store.id.is_nil()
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
    mode: String,
    etag: String,
}

async fn parse(req: &mut AdminRequest) -> S3Result<(StorageUnitMode, String, Option<String>)> {
    let query: Query = parse_query(req.uri().query())?;
    if req.method() != Method::PATCH || query.update_mask != "mode" {
        return Err(s3_error!(InvalidArgument));
    }
    let patch: Patch = read_json_body_with_validated_query(req, MAX_BODY_SIZE).await?;
    if patch.name != "storageUnits" || !valid_etag(&patch.etag) {
        return Err(s3_error!(InvalidArgument));
    }
    let mode = match patch.mode.as_str() {
        "BINARY" => StorageUnitMode::Binary,
        "DECIMAL" => StorageUnitMode::Decimal,
        _ => return Err(s3_error!(InvalidArgument)),
    };
    Ok((mode, patch.etag, query.request_id))
}

fn replay_etag(value: &Value) -> S3Result<String> {
    if *value == json!({"matched":false}) {
        return Err(etag_mismatch());
    }
    value["etag"]
        .as_str()
        .filter(|value| valid_etag(value))
        .map(str::to_owned)
        .ok_or_else(|| s3_error!(ServiceUnavailable))
}

#[async_trait::async_trait]
impl Operation for UpdateStorageUnitsV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let update = AuthorizedStorageUnitsUpdate::authorize(req.envelope()).await?;
        let (mode, expected, request_id) = parse(&mut req).await?;
        let trace = req.headers().get("x-request-id").cloned();
        let replay = Request::for_owner(
            &req,
            "UpdateStorageUnits",
            request_id.as_deref(),
            &("storageUnits", "mode", mode.v5(), &expected),
            || Ok(update.caller),
        )?;
        let committed = supervise_admin_mutation("storage units update", async move {
            crate::pool_reload::wait_or_fence_s3_write_during_cutover(update.slot.as_ref())
                .await
                .map_err(|_| s3_error!(ServiceUnavailable))?;
            let store = update.active_store()?;
            if !can_update_storage_units(&store) {
                return Err(s3_error!(ServiceUnavailable));
            }
            // Pin the topology before taking the same local and distributed
            // config transaction locks as the v3 setter. Only the persisted
            // preference is confirmed; no peer runtime convergence is assumed.
            let _topology = store.try_pin_topology().ok_or_else(|| s3_error!(ServiceUnavailable))?;
            let snapshot = read_admin_server_config_snapshot(store.clone())
                .await
                .map_err(storage_config_error)?;
            let current = AuthorizedStorageUnitsUpdate::authorize(req.envelope()).await?;
            if !Arc::ptr_eq(&update.context, &current.context) || current.caller != update.caller {
                return Err(s3_error!(ServiceUnavailable));
            }
            if let Some(value) = replay.lookup(&store).await? {
                return replay_etag(&value);
            }
            let observed = if snapshot.object_exists() {
                etag(snapshot.generation().ok_or_else(|| s3_error!(ServiceUnavailable))?)
            } else {
                UNCONFIGURED.to_owned()
            };
            if observed != expected {
                return Err(etag_mismatch());
            }
            let patch = if mode_from_config(&snapshot.config)? == mode {
                None
            } else {
                Some(snapshot.prepare_storage_unit_mode(mode.persisted()).map_err(|_| {
                    if snapshot.is_lock_lost() {
                        s3_error!(ServiceUnavailable)
                    } else {
                        s3_error!(PreconditionFailed)
                    }
                })?)
            };
            snapshot.ensure_lock_held().map_err(storage_config_error)?;
            let permit = match replay.begin(&store).await? {
                Admission::Replay(value) => return replay_etag(&value),
                Admission::Fresh(permit) => permit,
            };
            update.active_store()?;
            let committed = match patch {
                None => observed,
                Some(patch) => match patch.save(store).await {
                    Ok(saved) => etag(saved.generation().ok_or_else(|| s3_error!(ServiceUnavailable))?),
                    Err(StorageError::PreconditionFailed) => {
                        permit.finish(&json!({"matched":false})).await?;
                        return Err(etag_mismatch());
                    }
                    Err(error) => return Err(storage_config_error(error)),
                },
            };
            snapshot.ensure_lock_held().map_err(storage_config_error)?;
            permit.finish(&json!({"etag":committed})).await?;
            Ok(committed)
        })
        .await?;
        json_response(
            &json!({"name":"storageUnits","mode":mode.v5(),"etag":committed,"canUpdate":true}),
            trace.as_ref(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use proptest::prelude::*;

    fn request(query: &str, body: &Value) -> AdminRequest {
        let uri = format!("/rustfs/admin/v5/storageUnits?{query}");
        TestRequest::new(Method::PATCH, uri.as_str())
            .header("content-type", "application/json")
            .body(serde_json::to_vec(body).unwrap())
            .build()
    }

    #[tokio::test]
    async fn storage_units_patch_accepts_only_mode_with_an_exact_target_and_revision() {
        let mask = "updateMask=mode";
        let mut body = json!({"name":"storageUnits","mode":"DECIMAL","etag":UNCONFIGURED});
        assert_eq!(
            parse(&mut request(mask, &body)).await.unwrap(),
            (StorageUnitMode::Decimal, UNCONFIGURED.to_owned(), None)
        );
        let id = Uuid::new_v4();
        let version = etag(Uuid::new_v4());
        body["etag"] = json!(version);
        let query = format!("{mask}&requestId={id}");
        assert_eq!(
            parse(&mut request(&query, &body)).await.unwrap(),
            (StorageUnitMode::Decimal, version, Some(id.to_string()))
        );
        for query in [
            "",
            "updateMask=*",
            "updateMask=",
            "updateMask=mode,mode",
            "updateMask=mode,canUpdate",
            "updateMask=mode&updateMask=mode",
            "updateMask=mode&other=true",
            "updateMask=mode&requestId=",
            "updateMask=mode&requestId=bad",
            &format!("{query}&requestId={id}"),
        ] {
            assert!(parse(&mut request(query, &body)).await.is_err(), "{query}");
        }
        for (key, value) in [
            ("canUpdate", json!(true)),
            ("mode", json!("decimal")),
            ("mode", json!(null)),
            ("mode", json!("MB")),
            ("name", json!("configuration")),
            ("etag", json!("*")),
            ("etag", json!(etag(Uuid::nil()))),
            ("etag", json!("x".repeat(1025))),
        ] {
            let mut bad = body.clone();
            bad[key] = value;
            assert!(parse(&mut request(mask, &bad)).await.is_err(), "{key}");
        }
        assert!(replay_etag(&json!({})).is_err());
        assert_eq!(replay_etag(&json!({"matched":false})).unwrap_err().code().as_str(), "EtagMismatch");
    }

    proptest! {
        #[test]
        fn storage_units_etags_are_not_generic_strings(id in any::<[u8;16]>(), suffix in ".{1,48}") {
            let id=Uuid::from_bytes(id);
            let tag=etag(id);
            prop_assert_eq!(valid_etag(&tag),!id.is_nil());
            let invalid=tag+&suffix;
            prop_assert!(!valid_etag(&invalid));
        }
    }
}
