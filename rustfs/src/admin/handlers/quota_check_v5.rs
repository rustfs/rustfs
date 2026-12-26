// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Advisory write preflight. Only a later S3 mutation may reserve capacity.

use super::admin_v5::read_json_body;
use super::quota::{positive_quota_limit, quota_read_actions_for_bucket, quota_read_error_v5, validate_quota_bucket_name};
use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::object_store_from_envelope;
use crate::admin::storage_api::bucket::quota::{BucketQuota, checker::BucketQuotaSnapshot};
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use matchit::Params;
use rustfs_s3_types::{S3Result, s3_error};
use serde::{Deserialize, Serialize};

pub(super) struct CheckBucketQuotaV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Check {
    operation_size: String,
}

impl Check {
    fn size(&self) -> S3Result<u64> {
        if self.operation_size == "0" {
            Ok(0)
        } else {
            positive_quota_limit(&self.operation_size)
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct QuotaCheck {
    allowed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    available_bytes: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'static str>,
}

fn project(quota: &BucketQuota, accounted: Option<u64>, bytes: u64) -> S3Result<QuotaCheck> {
    if quota.has_unsupported_reservation_protocol() || quota.get_quota_limit() == Some(0) {
        return Err(s3_error!(ServiceUnavailable));
    }
    let Some(limit) = quota.get_quota_limit() else {
        return Ok(QuotaCheck {
            allowed: true,
            available_bytes: None,
            reason: None,
        });
    };
    let Some(used) = accounted else {
        if !quota.uses_durable_reservations() {
            // Snapshot-only quotas cannot admit without a measured baseline.
            return Err(s3_error!(ServiceUnavailable));
        }
        // As in v3, an unmeasured durable quota defers admission to the
        // ledger. A request larger than the entire quota cannot fit.
        return Ok(QuotaCheck {
            allowed: bytes <= limit,
            available_bytes: None,
            reason: Some(if bytes <= limit { "USAGE_UNKNOWN" } else { "QUOTA_EXCEEDED" }),
        });
    };
    let remaining = limit.saturating_sub(used);
    let allowed = bytes <= remaining;
    Ok(QuotaCheck {
        allowed,
        available_bytes: Some(remaining.saturating_sub(bytes).to_string()),
        reason: (!allowed).then_some("QUOTA_EXCEEDED"),
    })
}

#[async_trait::async_trait]
impl Operation for CheckBucketQuotaV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidArgument))?;
        validate_quota_bucket_name(bucket)?;
        authorize_admin_envelope_with_context_and_scope(
            req.envelope(),
            quota_read_actions_for_bucket(bucket),
            AdminResourceScope::bucket(bucket),
        )
        .await?;
        let check: Check = read_json_body(&mut req).await?;
        let bytes = check.size()?;
        let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let snapshot = BucketQuotaSnapshot::read_for_check(store, bucket)
            .await
            .map_err(quota_read_error_v5)?;
        owned_json_response(StatusCode::OK, &project(&snapshot.config, snapshot.used_bytes, bytes)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_policy::policy::action::{Action, AdminAction, S3Action};
    use serde_json::json;

    #[test]
    fn reads_follow_the_original_ordinary_and_vector_bucket_gate() {
        assert_eq!(
            quota_read_actions_for_bucket("photos"),
            [Action::S3Action(S3Action::GetBucketQuotaAction)]
        );
        assert_eq!(
            quota_read_actions_for_bucket("rustfs-v-0123456789abcdef0123456789abcdef"),
            [Action::AdminAction(AdminAction::SetBucketQuotaAdminAction)]
        );
    }

    #[test]
    fn only_canonical_unsigned_sizes_are_supported() {
        for value in ["", "-1", "+1", "00", "01", "0.5", " 1", "18446744073709551616"] {
            assert!(
                Check {
                    operation_size: value.to_owned()
                }
                .size()
                .is_err(),
                "{value}"
            );
        }
        for value in [
            json!({"operationSize":0}),
            json!({"operationSize":"0","operationType":"DELETE"}),
            json!({}),
        ] {
            assert!(serde_json::from_value::<Check>(value).is_err());
        }
    }

    #[test]
    fn measurements_are_not_fabricated_for_unknown_or_unlimited_usage() {
        let mut config = BucketQuota::new(None);
        assert_eq!(json!(project(&config, None, u64::MAX).expect("unlimited")), json!({"allowed":true}));
        config = BucketQuota::new(Some(10));
        assert_eq!(
            json!(project(&config, None, 10).expect("defer to ledger")),
            json!({"allowed":true,"reason":"USAGE_UNKNOWN"})
        );
        assert_eq!(
            json!(project(&config, None, 11).expect("impossible request")),
            json!({"allowed":false,"reason":"QUOTA_EXCEEDED"})
        );
        config.reservation_protocol = None;
        assert!(project(&config, None, 1).is_err());
        assert_eq!(
            json!(project(&config, Some(9), 2).expect("measured")),
            json!({"allowed":false,"reason":"QUOTA_EXCEEDED","availableBytes":"0"})
        );
        assert!(project(&config, Some(20), 0).expect("zero growth").allowed);
        config.reservation_protocol = Some(1000);
        assert!(project(&config, Some(0), 1).is_err());
    }

    proptest::proptest! {
        #[test]
        fn preflight_never_overflows_or_rounds(limit in 1..=u64::MAX, used in 0..=u64::MAX, bytes in 0..=u64::MAX) {
            let checked = Check { operation_size: bytes.to_string() }.size().expect("size");
            let result = project(&BucketQuota::new_sharded(limit),Some(used),checked).expect("measured");
            let projected = u128::from(used) + u128::from(bytes);
            proptest::prop_assert_eq!(result.allowed, bytes == 0 || projected <= u128::from(limit));
            proptest::prop_assert_eq!(result.available_bytes,Some(u128::from(limit).saturating_sub(projected).to_string()));
        }
    }
}
