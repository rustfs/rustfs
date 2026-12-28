// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! The '-' selector lists configured targets on a local deployment. It never
//! contacts a replication destination or moves per-bucket reads onto the network.

use super::*;
use crate::admin::auth::{action_credentials_from_envelope, ready_iam_handle_from_envelope};
use crate::admin::handlers::pagination_v5::{Filter, PageScope, invalid_page_token, page_size};
use crate::admin::storage_api::contract::bucket::BucketOptions;
use crate::admin::storage_api::runtime::ECStore;
use crate::auth::get_scoped_admin_condition_values;
use rustfs_policy::policy::Args;
use rustfs_s3_types::s3_error;
use serde::Serialize;
use std::sync::Arc;

const MAX_BUCKETS_PER_PAGE: usize = 50;

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn source_bucket(filter: &Option<Filter>) -> S3Result<Option<&str>> {
    let Some(Filter::Equal(name)) = filter else { return Ok(None) };
    let (bucket, _) = name
        .strip_prefix("buckets/")
        .and_then(|name| name.split_once("/replicationTargets/"))
        .filter(|(bucket, arn)| valid_bucket(bucket).is_ok() && valid_id(arn))
        .ok_or_else(|| s3_error!(InvalidArgument, "invalid replication target name"))?;
    Ok(Some(bucket))
}

// The caller already passed the global action check. Reuse its verified
// identity and conditions for the individual bucket decisions.
async fn visible_buckets(req: &AdminRequest, store: &Arc<ECStore>, selected: Option<&str>) -> S3Result<Vec<String>> {
    let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
    let cred = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
    let iam = ready_iam_handle_from_envelope(Some(req.envelope()))?;
    let root = action_credentials_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    let conditions = get_scoped_admin_condition_values(
        req.headers(),
        cred,
        req.policy_source_addr(),
        req.client_info(),
        &root.access_key,
        |user| iam.user_group_memberships(user),
    );
    let args = Args {
        account: &cred.access_key,
        groups: &cred.groups,
        action: Action::AdminAction(AdminAction::GetBucketTargetAction),
        conditions: &conditions,
        is_owner: info.is_owner && cred.session_token.is_empty() && !cred.is_service_account(),
        claims: cred.claims_or_empty(),
        deny_only: false,
        bucket: "",
        object: "",
    };
    let prepared = rustfs_iam::sys::with_scoped_root_credentials(Some(root), iam.prepare_auth(&args)).await;
    if prepared.uses_policy_plugin() {
        // An external policy evaluator cannot authorize the directory in one batch.
        return Err(unavailable());
    }
    let inventory = store
        .list_bucket_for_scanner(&BucketOptions {
            no_metadata: true,
            ..Default::default()
        })
        .await
        .map_err(|_| unavailable())?;
    if !inventory.topology_complete {
        return Err(unavailable());
    }
    let mut names = Vec::new();
    for entry in inventory.buckets {
        let bucket = entry.name;
        if selected.is_some_and(|name| name != bucket) || BucketMetadata::is_canonical_vector_storage_bucket_id(&bucket) {
            continue;
        }
        if iam
            .try_eval_prepared(
                &prepared,
                &Args {
                    bucket: &bucket,
                    ..args.clone()
                },
            )
            .await
            .map_err(|_| unavailable())?
        {
            names.push(bucket);
        }
    }
    names.sort_unstable();
    Ok(names)
}

#[derive(Default, Serialize, Deserialize)]
struct Position {
    bucket: usize,
    within: Option<(String, usize)>,
}

pub(super) async fn list(req: &AdminRequest, store: &Arc<ECStore>, query: ListQuery) -> S3Result<AdminResponse> {
    let filter = query.filter.as_deref().map(Filter::parse_name).transpose()?;
    let selected = source_bucket(&filter)?;
    let size = page_size(query.page_size.as_deref())?;
    let topology = store.topology_generation();
    let sys = store.instance_bucket_metadata_sys().await.map_err(|_| unavailable())?;
    // Only a local online store can fence this page without a per-bucket RPC.
    let generation = sys.summary_generation(store).ok_or_else(unavailable)?;
    let names = visible_buckets(req, store, selected).await?;
    let mut digest = Sha256::new();
    for name in &names {
        digest.update(name.as_bytes());
        digest.update([0]);
    }
    let scope = PageScope::new(
        req,
        LIST_METHOD,
        &("-", topology, generation, &filter, faster_hex::hex_string(&digest.finalize())),
    )?;
    let cursor = scope.decode::<Position>(query.page_token.as_deref())?;
    if cursor.as_ref().is_some_and(|p| p.bucket >= names.len()) {
        return Err(invalid_page_token());
    }
    let mut position = cursor.unwrap_or_default();
    let mut targets = Vec::with_capacity(size);
    for bucket in names.iter().skip(position.bucket).take(MAX_BUCKETS_PER_PAGE) {
        let snapshot = BucketSettingsSnapshot::read(store.clone(), bucket)
            .await
            .map_err(|_| unavailable())?
            .with_replication_configs();
        let row = snapshot.metadata().ok_or_else(unavailable)?;
        let revision = revision(row, bucket, row.bucket_targets_config_updated_at, &[]);
        let rows = target_rows(row)?
            .into_values()
            .filter(|target| {
                filter
                    .as_ref()
                    .is_none_or(|f| target["name"].as_str().is_some_and(|name| f.matches(name)))
            })
            .collect::<Vec<_>>();
        let start = match position.within.take() {
            Some((expected, offset)) if expected == revision && offset > 0 && offset < rows.len() => offset,
            Some(_) => return Err(invalid_page_token()),
            None => 0,
        };
        let count = rows.len();
        let take = (size - targets.len()).min(count - start);
        targets.extend(rows.into_iter().skip(start).take(take));
        if start + take < count {
            position.within = Some((revision, start + take));
        } else {
            position.bucket += 1;
        }
        if targets.len() == size {
            break;
        }
    }
    if store.topology_generation() != topology
        || sys.summary_generation(store) != Some(generation)
        || !app_context_from_envelope(req.envelope()).is_some_and(|app| Arc::ptr_eq(store, &app.object_store()))
    {
        return Err(unavailable());
    }
    let mut output = json!({"replicationTargets":targets});
    if position.bucket < names.len() {
        output["nextPageToken"] = json!(scope.encode(&position)?);
    }
    owned_json_response(StatusCode::OK, &output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn exact_target_names_require_a_concrete_bucket_and_one_arn_segment() {
        for invalid in [
            "buckets/-/replicationTargets/a",
            "buckets/a/b/replicationTargets/c",
            "buckets/ok-name/replicationTargets/..",
            "buckets/ok-name/objects/id",
        ] {
            assert!(source_bucket(&Some(Filter::Equal(invalid.into()))).is_err());
        }
    }

    proptest! {
        #[test]
        fn exact_filter_preserves_the_configured_target_id(id in ".{0,128}") {
            let name = format!("buckets/source/replicationTargets/{id}");
            let filter = Filter::parse_name(&format!("name = {}", json!(name))).unwrap();
            prop_assert_eq!(source_bucket(&Some(filter)).is_ok(),valid_id(&id));
        }
    }
}
