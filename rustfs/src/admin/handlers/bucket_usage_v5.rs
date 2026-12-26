// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A bounded view of one scanner prefix, using the existing bucket-scoped gate.

use super::pagination_v5::parse_query;
use super::system::data_usage_info_gate_actions;
use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::object_store_from_envelope;
use crate::admin::storage_api::bucket::utils::check_valid_bucket_name_strict;
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use jiff::Timestamp;
use matchit::Params;
use rustfs_data_usage::PrefixUsageSummary;
use rustfs_s3_types::{S3Result, s3_error};
use rustfs_scanner::{BucketPrefixUsageResponse, ScannerError, prefix_usage::bucket_prefix_usage_for_store};
use serde::{Deserialize, Serialize};

pub(super) struct GetBucketUsageV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    #[serde(default)]
    prefix: String,
    max_entries: Option<String>,
}

fn selection(query: Option<&str>) -> S3Result<(String, usize)> {
    let Query { prefix, max_entries } = parse_query(query)?;
    if prefix.len() > 1024 {
        return Err(s3_error!(InvalidArgument));
    }
    let raw = max_entries.as_deref().unwrap_or("1000");
    let limit = raw
        .parse::<usize>()
        .ok()
        .filter(|limit| (1..=10_000).contains(limit) && raw.bytes().all(|b| b.is_ascii_digit()))
        .ok_or_else(|| s3_error!(InvalidArgument))?;
    Ok((prefix, limit))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Entry {
    prefix: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    size_bytes: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    objects: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BucketUsage {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    sample_time: Option<String>,
    entries: Vec<Entry>,
    truncated: bool,
}

fn project(snapshot: BucketPrefixUsageResponse, limit: usize) -> BucketUsage {
    let measured = snapshot.sets_reporting > 0;
    let complete = measured && snapshot.sets_reporting == snapshot.sets_total;
    let entry = |prefix, usage: PrefixUsageSummary, known: bool| Entry {
        prefix,
        size_bytes: known.then(|| usage.size.to_string()),
        objects: known.then(|| usage.objects.to_string()),
    };
    let mut entries = Vec::new();
    // A compacted tree may still have an exact total. A missing set may
    // not be treated as reporting zero bytes or objects.
    let children_complete = complete && !snapshot.compacted && !snapshot.sub_prefixes_partial;
    let truncated = !children_complete || snapshot.truncated || snapshot.sub_prefixes.len() >= limit;
    if measured {
        entries.push(entry(snapshot.prefix.clone(), snapshot.usage, complete));
        for child in snapshot.sub_prefixes.into_iter().take(limit.saturating_sub(1)) {
            let path = if snapshot.prefix.is_empty() {
                child.prefix
            } else {
                format!("{}/{}", snapshot.prefix, child.prefix)
            };
            entries.push(entry(path, child.usage, children_complete));
        }
    }
    BucketUsage {
        name: format!("buckets/{}/usage", snapshot.bucket),
        sample_time: snapshot
            .last_update_unix_secs
            .and_then(|seconds| i64::try_from(seconds).ok())
            .and_then(|seconds| Timestamp::from_second(seconds).ok())
            .map(|time| time.to_string()),
        entries,
        truncated,
    }
}

#[async_trait::async_trait]
impl Operation for GetBucketUsageV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        authorize_admin_envelope_with_context_and_scope(
            req.envelope(),
            data_usage_info_gate_actions(),
            AdminResourceScope::bucket(bucket),
        )
        .await?;
        if !req.body_is_known_empty() {
            return Err(s3_error!(InvalidRequest));
        }
        let (prefix, limit) = selection(req.uri().query())?;
        let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let snapshot = bucket_prefix_usage_for_store(store, bucket, &prefix, limit)
            .await
            .map_err(|error| match error {
                ScannerError::BucketNotFound(_) => s3_error!(NoSuchBucket),
                ScannerError::Other(_) => s3_error!(InvalidBucketName),
                _ => s3_error!(ServiceUnavailable),
            })?;
        owned_json_response(StatusCode::OK, &project(snapshot, limit))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_data_usage::PrefixUsageEntry;
    use serde_json::json;

    fn sample() -> BucketPrefixUsageResponse {
        BucketPrefixUsageResponse {
            bucket: "images".to_owned(),
            prefix: "raw".to_owned(),
            usage: PrefixUsageSummary {
                size: u64::MAX,
                objects: u64::MAX,
                ..Default::default()
            },
            compacted: false,
            sub_prefixes_partial: false,
            truncated: false,
            sub_prefixes: vec![PrefixUsageEntry {
                prefix: "a+b".to_owned(),
                usage: PrefixUsageSummary::default(),
            }],
            sets_reporting: 1,
            sets_total: 1,
            last_update_unix_secs: Some(5),
        }
    }

    #[test]
    fn limit_includes_the_selected_prefix_and_counts_are_lossless() {
        assert_eq!(
            json!(project(sample(), 2)),
            json!({
                "name":"buckets/images/usage","sampleTime":"1970-01-01T00:00:05Z","truncated":false,
                "entries":[{"prefix":"raw","sizeBytes":u64::MAX.to_string(),"objects":u64::MAX.to_string()},
                           {"prefix":"raw/a+b","sizeBytes":"0","objects":"0"}]
            })
        );
        let limited = project(sample(), 1);
        assert_eq!(limited.entries.len(), 1);
        assert!(limited.truncated);
        let mut compact = sample();
        compact.compacted = true;
        compact.sub_prefixes.clear();
        let limited = project(compact, 2);
        assert!(limited.truncated);
        assert_eq!(limited.entries[0].size_bytes, Some(u64::MAX.to_string()));
    }

    #[test]
    fn missing_sets_do_not_report_a_complete_zero() {
        let mut snapshot = sample();
        snapshot.sets_total = 2;
        let partial = project(snapshot.clone(), 5);
        assert!(partial.truncated);
        assert!(
            partial
                .entries
                .iter()
                .all(|entry| entry.objects.is_none() && entry.size_bytes.is_none())
        );
        snapshot.sets_reporting = 0;
        snapshot.last_update_unix_secs = None;
        assert_eq!(
            json!(project(snapshot, 1)),
            json!({"name":"buckets/images/usage","entries":[],"truncated":true})
        );
    }

    #[tokio::test]
    async fn usage_requires_authentication_before_reading_the_snapshot() {
        let path = "/rustfs/admin/v5/buckets/images/usage";
        let mut router = matchit::Router::new();
        router.insert("/rustfs/admin/v5/buckets/{bucket}/usage", ()).expect("route");
        let req = crate::admin::operation::test_support::TestRequest::new(http::Method::GET, path).build();
        let err = GetBucketUsageV5Handler
            .call(req, router.at(path).expect("bucket").params)
            .await
            .expect_err("unsigned");
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some("get cred failed"));
    }

    #[test]
    fn usage_query_is_bounded_and_unambiguous() {
        assert_eq!(selection(None).expect("defaults"), (String::new(), 1000));
        assert_eq!(
            selection(Some("prefix=%2B%25%2F&maxEntries=10000")).expect("prefix"),
            ("+%/".to_owned(), 10_000)
        );
        for query in [
            "prefix=a&prefix=b",
            "prefix=%ff",
            "prefix=%2",
            "prefix",
            "max-entries=10",
            "maxEntries=0",
            "maxEntries=10001",
            "maxEntries=10&maxEntries=1",
            "maxEntries=%2B3",
            "maxEntries=",
        ] {
            assert!(selection(Some(query)).is_err(), "{query}");
        }
    }

    proptest::proptest! {
        #[test]
        fn arbitrary_usage_selectors_stay_bounded(query in ".{0,120}") {
            if let Ok((prefix, limit)) = selection(Some(&query)) {
                proptest::prop_assert!(prefix.len() <= 1024);
                proptest::prop_assert!((1..=10_000).contains(&limit));
            }
        }
    }
}
