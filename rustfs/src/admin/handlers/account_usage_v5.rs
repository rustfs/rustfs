// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Self-service usage. No cluster totals, other users' buckets or policy documents.

use super::account_info::{PreparedBucketPolicyCheck, effective_account_info_owner};
use crate::admin::auth::{
    action_credentials_from_envelope, authenticate_envelope_credentials_with_context, ready_iam_handle_from_envelope,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::app_context_from_envelope;
use crate::admin::storage_api::bucket::metadata::BucketMetadata;
use crate::admin::storage_api::contract::bucket::BucketOptions;
use crate::admin::storage_api::data_usage::{AdminUsageSnapshot, load_admin_usage_snapshot};
use crate::admin::utils::owned_json_response;
use crate::auth::get_scoped_admin_condition_values;
use http::StatusCode;
use jiff::Timestamp;
use matchit::Params;
use rustfs_data_usage::{BucketUsageInfo, BucketUsageValueState};
use rustfs_policy::policy::{
    Args,
    action::{Action, S3Action},
};
use rustfs_s3_types::{S3Result, s3_error};
use serde::Serialize;
use std::{collections::HashMap, sync::Arc, time::Duration};

pub(super) struct GetAccountUsageV5Handler;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct UsageEntry {
    prefix: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    size_bytes: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    objects: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AccountUsage {
    name: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    sample_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    used_bytes: Option<String>,
    bucket_count: String,
    entries: Vec<UsageEntry>,
}

fn project(names: Vec<String>, samples: &HashMap<String, BucketUsageInfo>) -> S3Result<AccountUsage> {
    let mut entries = Vec::with_capacity(names.len());
    let mut total = 0u64;
    let mut complete = !names.is_empty();
    let mut oldest = None;
    for prefix in names {
        // A carried sample has no stale indicator in UsageEntry. Do not
        // silently promote it or partial progress to a current measurement.
        let sample = samples
            .get(&prefix)
            .filter(|row| row.usage_value_state == Some(BucketUsageValueState::Certified) && row.usage_certification.is_some());
        if let Some(sample) = sample {
            total = total.checked_add(sample.size).ok_or_else(|| s3_error!(ServiceUnavailable))?;
            if let Some(cert) = sample.usage_certification {
                oldest = Some(oldest.map_or(cert.certified_at, |time| std::cmp::min(time, cert.certified_at)));
            }
        } else {
            complete = false;
        }
        entries.push(UsageEntry {
            prefix,
            size_bytes: sample.map(|row| row.size.to_string()),
            objects: sample.map(|row| row.objects_count.to_string()),
        });
    }
    Ok(AccountUsage {
        name: "account/usage",
        sample_time: oldest
            .filter(|_| complete)
            .and_then(|time| Timestamp::try_from(time).ok())
            .map(|time| time.to_string()),
        used_bytes: complete.then(|| total.to_string()),
        bucket_count: entries.len().to_string(),
        entries,
    })
}

// Keep observations separate from certified totals and never return AccountInfo
// policy, server, access or unscoped snapshot fields through this view.
#[derive(Serialize)]
struct BucketDetail {
    name: String,
    initial_scan: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    scan_progress: Option<rustfs_madmin::BucketScanProgress>,
    #[serde(skip_serializing_if = "Option::is_none")]
    observed_usage: Option<rustfs_madmin::BucketObservedUsage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    usage_value_state: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    usage_updated_at: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    objects: Option<u64>,
}

#[derive(Serialize)]
struct AccountUsageDetail {
    buckets: Vec<BucketDetail>,
}

fn project_detail(names: Vec<String>, mut view: AdminUsageSnapshot) -> AccountUsageDetail {
    let buckets = names
        .into_iter()
        .map(|name| {
            let mut row = rustfs_madmin::BucketAccessInfo {
                name,
                ..Default::default()
            };
            super::account_info::apply_bucket_snapshot(&mut row, &mut view);
            BucketDetail {
                name: row.name,
                initial_scan: row.initial_scan.unwrap_or(false),
                scan_progress: row.scan_progress,
                observed_usage: row.observed_usage,
                usage_value_state: row.usage_value_state,
                usage_updated_at: row.usage_updated_at,
                size: row.size,
                objects: row.objects,
            }
        })
        .collect();
    AccountUsageDetail { buckets }
}

// None means the local metadata generation changed during a detail read.
// Discard the entire projection, including its authorization decisions.
async fn read_once(req: &AdminRequest, detail: bool) -> S3Result<Option<AdminResponse>> {
    let context = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let credentials = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
    let (cred, owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
    let root = action_credentials_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let iam = ready_iam_handle_from_envelope(Some(req.envelope()))?;
    let conditions = get_scoped_admin_condition_values(
        req.headers(),
        &cred,
        req.policy_source_addr(),
        req.client_info(),
        &root.access_key,
        |user| iam.user_group_memberships(user),
    );
    let owner = effective_account_info_owner(owner, &cred, &root.access_key);
    let base = Args {
        account: &cred.access_key,
        groups: &cred.groups,
        action: Action::S3Action(S3Action::ListBucketAction),
        bucket: "",
        object: "",
        conditions: &conditions,
        claims: cred.claims_or_empty(),
        is_owner: owner,
        deny_only: false,
    };
    let prepared = rustfs_iam::sys::with_scoped_root_credentials(Some(root), iam.prepare_resource_policy_auth_for_args(&base))
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    if prepared.requires_policy_plugin() {
        // An external evaluator has no equivalent batched resource decision.
        return Err(s3_error!(ServiceUnavailable));
    }
    let store = context.object_store();
    let generation = store.topology_generation();
    let sys = store
        .instance_bucket_metadata_sys()
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    let metadata_generation = sys.summary_generation(&store);
    let listing = store
        .list_bucket_for_scanner(&BucketOptions {
            no_metadata: true,
            ..Default::default()
        })
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    if !listing.topology_complete {
        return Err(s3_error!(ServiceUnavailable));
    }
    let check = PreparedBucketPolicyCheck {
        iam: &iam,
        prepared: &prepared,
        cred: &cred,
        conditions: &conditions,
        owner,
    };
    let mut names = Vec::new();
    for bucket in listing.buckets {
        if BucketMetadata::is_canonical_vector_storage_bucket_id(&bucket.name) {
            continue;
        }
        // Preserve v3 accountinfo's read-or-write visibility. ListAllMyBuckets
        // alone does not grant access to individual bucket measurements.
        if check
            .access(&store, &bucket.name)
            .await
            .is_some_and(|(read, write)| read || write)
        {
            names.push(bucket.name);
        }
    }
    names.sort_unstable();
    let current_store = || {
        store.topology_generation() == generation
            && app_context_from_envelope(req.envelope()).is_some_and(|live| Arc::ptr_eq(&live, &context))
    };
    if detail {
        let result = if names.is_empty() {
            AccountUsageDetail { buckets: Vec::new() }
        } else {
            let view = load_admin_usage_snapshot(store.clone(), &names)
                .await
                .map_err(|_| s3_error!(ServiceUnavailable))?;
            project_detail(names, view)
        };
        if !current_store() {
            return Err(s3_error!(ServiceUnavailable));
        }
        let latest = sys.summary_generation(&store);
        if latest != metadata_generation {
            if latest.is_some() && metadata_generation.is_some() {
                return Ok(None);
            }
            return Err(s3_error!(ServiceUnavailable));
        }
        return owned_json_response(StatusCode::OK, &result).map(Some);
    }
    let samples = if names.is_empty() {
        HashMap::new()
    } else {
        let current = sys
            .cached_bucket_summaries(&store, &names)
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        if metadata_generation.is_some() && current.len() == names.len() {
            let ids = current
                .into_iter()
                .map(|(name, metadata)| (name, metadata.incarnation().to_string()))
                .collect();
            AdminUsageSnapshot::load_for_page(store.clone(), &ids)
                .await
                .map_err(|_| s3_error!(ServiceUnavailable))?
        } else {
            // A distributed or cold index cannot establish the live bucket identities.
            // Verify the authorized set under one bounded snapshot read, never mixing revisions.
            load_admin_usage_snapshot(store.clone(), &names)
                .await
                .map_err(|_| s3_error!(ServiceUnavailable))?
                .usage
                .buckets_usage
        }
    };
    if !current_store() || sys.summary_generation(&store) != metadata_generation {
        return Err(s3_error!(ServiceUnavailable));
    }
    owned_json_response(StatusCode::OK, &project(names, &samples)?).map(Some)
}

async fn read_consistent<T, F>(mut read: impl FnMut() -> F) -> S3Result<T>
where
    F: Future<Output = S3Result<Option<T>>>,
{
    if let Some(response) = read().await? {
        return Ok(response);
    }
    read().await?.ok_or_else(|| s3_error!(ServiceUnavailable))
}

#[async_trait::async_trait]
impl Operation for GetAccountUsageV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let detail = match req.uri().query() {
            None | Some("" | "view=SNAPSHOT" | "view=snapshot") => false,
            Some("view=DETAIL") => true,
            _ => return Err(s3_error!(InvalidArgument)),
        };
        tokio::time::timeout(Duration::from_secs(5), read_consistent(|| read_once(&req, detail)))
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use http::Method;
    use rustfs_data_usage::BucketUsageCertification;
    use rustfs_s3_types::S3ErrorCode;
    use std::time::SystemTime;

    #[tokio::test]
    async fn account_usage_rejects_repeated_view_parameters() {
        let req = TestRequest::new(Method::GET, "/rustfs/admin/v5/account/usage?view=SNAPSHOT&view=SNAPSHOT").build();
        let result = GetAccountUsageV5Handler.call(req, Params::new()).await;
        assert!(matches!(result, Err(error) if error.code() == &S3ErrorCode::InvalidArgument));
    }

    #[tokio::test]
    async fn account_usage_restarts_one_stale_read_but_propagates_errors() {
        use std::future::ready;

        let mut attempts = 0;
        let value = read_consistent(|| {
            attempts += 1;
            ready(Ok((attempts == 2).then_some("fresh")))
        })
        .await;
        assert_eq!(value.unwrap(), "fresh");
        assert_eq!(attempts, 2);

        attempts = 0;
        let stale = read_consistent(|| {
            attempts += 1;
            ready(Ok(None::<()>))
        })
        .await;
        assert!(matches!(stale, Err(error) if error.code() == &S3ErrorCode::ServiceUnavailable));
        assert_eq!(attempts, 2);

        attempts = 0;
        let denied = read_consistent::<(), _>(|| {
            attempts += 1;
            ready(Err(s3_error!(AccessDenied)))
        })
        .await;
        assert!(matches!(denied, Err(error) if error.code() == &S3ErrorCode::AccessDenied));
        assert_eq!(attempts, 1);
    }

    fn measured(size: u64) -> BucketUsageInfo {
        let mut sample = BucketUsageInfo {
            size,
            ..Default::default()
        };
        sample.certify(BucketUsageCertification {
            epoch: 1,
            cycle: 1,
            certified_at: SystemTime::UNIX_EPOCH + Duration::from_secs(50),
        });
        sample
    }

    #[test]
    fn account_usage_skips_hidden_values_and_distinguishes_unknown_from_zero() {
        let mut carried = measured(100);
        carried.usage_value_state = Some(BucketUsageValueState::Carried);
        let samples = HashMap::from([
            ("hidden".to_owned(), measured(92)),
            ("zero".to_owned(), measured(0)),
            ("old".to_owned(), carried),
        ]);
        let current = project(vec!["zero".to_owned()], &samples).unwrap();
        assert_eq!(current.used_bytes.as_deref(), Some("0"));
        assert_eq!(current.sample_time.as_deref(), Some("1970-01-01T00:00:50Z"));
        let partial = project(vec!["empty".to_owned(), "old".to_owned(), "zero".to_owned()], &samples).unwrap();
        let body = serde_json::to_value(partial).unwrap();
        assert!(body.get("sampleTime").is_none() && body.get("usedBytes").is_none());
        assert_eq!(body["bucketCount"], "3");
        assert!(body["entries"][0].get("sizeBytes").is_none());
        assert!(body["entries"][1].get("sizeBytes").is_none());
        assert_eq!(body["entries"][2]["sizeBytes"], "0");
        assert!(!body.to_string().contains("hidden"));
    }

    #[test]
    fn account_usage_preserves_uint64_and_rejects_overflow() {
        let samples = HashMap::from([("max".to_owned(), measured(u64::MAX)), ("one".to_owned(), measured(1))]);
        let result = project(vec!["max".to_owned()], &samples).unwrap();
        assert_eq!(result.used_bytes.as_deref(), Some("18446744073709551615"));
        assert!(project(vec!["max".to_owned(), "one".to_owned()], &samples).is_err());
    }
}
