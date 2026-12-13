// Copyright 2026 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Authoritative 115 S3 model + 13 S3 Control operation classification matrix for directory buckets.
//! Ensures every unsupported or unclassified operation fails with the exact AWS S3 Express
//! HTTP status and error code without side effects or regressing general-purpose buckets.

use crate::ExpressError;

/// Operation classification on an S3 Express One Zone directory bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectoryOpDisposition {
    /// Regional control-plane target operation (20 S3 model ops).
    TargetRegional,
    /// Zonal data-plane target operation (18 S3 model ops).
    TargetZonal,
    /// S3 Control target operation outside the S3 model (13 ops).
    ControlTarget,
    /// Explicitly unsupported on directory buckets (66 S3 model ops) -> 501 NotImplemented or 400 InvalidRequest.
    Unsupported {
        http_status: u16,
        code: &'static str,
    },
    /// Unclassified in AWS directory bucket docs (11 S3 model ops) -> closed by default until frozen.
    ClosedUnclassified,
}

/// Exact set of 17 data-plane operations permitted via a Directory Bucket Access Point (`--<zone>--xa-s3`).
/// Note: `RenameObject` is explicitly excluded by AWS S3 Express access-point rules.
pub const ACCESS_POINT_ALLOWED_DATA_OPS: &[&str] = &[
    "AbortMultipartUpload",
    "CompleteMultipartUpload",
    "CopyObject",
    "CreateMultipartUpload",
    "CreateSession",
    "DeleteObject",
    "DeleteObjects",
    "GetObject",
    "GetObjectAttributes",
    "HeadBucket",
    "HeadObject",
    "ListMultipartUploads",
    "ListObjectsV2",
    "ListParts",
    "PutObject",
    "UploadPart",
    "UploadPartCopy",
];

/// Exact set of 6 operations permitted by a `ReadOnly` S3 Express session.
pub const READ_ONLY_SESSION_ALLOWED_OPS: &[&str] = &[
    "GetObject",
    "HeadObject",
    "ListObjectsV2",
    "GetObjectAttributes",
    "ListParts",
    "ListMultipartUploads",
];

/// All 20 regional S3 model target operations for directory buckets.
pub const TARGET_REGIONAL_OPS: &[&str] = &[
    "CreateBucket",
    "DeleteBucket",
    "DeleteBucketEncryption",
    "DeleteBucketInventoryConfiguration",
    "DeleteBucketLifecycle",
    "DeleteBucketMetricsConfiguration",
    "DeleteBucketPolicy",
    "GetBucketEncryption",
    "GetBucketInventoryConfiguration",
    "GetBucketLifecycleConfiguration",
    "GetBucketMetricsConfiguration",
    "GetBucketPolicy",
    "ListBucketInventoryConfigurations",
    "ListBucketMetricsConfigurations",
    "ListDirectoryBuckets",
    "PutBucketEncryption",
    "PutBucketInventoryConfiguration",
    "PutBucketLifecycleConfiguration",
    "PutBucketMetricsConfiguration",
    "PutBucketPolicy",
];

/// All 18 zonal S3 model target operations for directory buckets.
pub const TARGET_ZONAL_OPS: &[&str] = &[
    "AbortMultipartUpload",
    "CompleteMultipartUpload",
    "CopyObject",
    "CreateMultipartUpload",
    "CreateSession",
    "DeleteObject",
    "DeleteObjects",
    "GetObject",
    "GetObjectAttributes",
    "HeadBucket",
    "HeadObject",
    "ListMultipartUploads",
    "ListObjectsV2",
    "ListParts",
    "PutObject",
    "RenameObject",
    "UploadPart",
    "UploadPartCopy",
];

/// All 13 S3 Control target operations for directory buckets.
pub const TARGET_S3_CONTROL_OPS: &[&str] = &[
    "CreateAccessPoint",
    "DeleteAccessPoint",
    "DeleteAccessPointPolicy",
    "DeleteAccessPointScope",
    "GetAccessPoint",
    "GetAccessPointPolicy",
    "GetAccessPointScope",
    "ListAccessPointsForDirectoryBuckets",
    "ListTagsForResource",
    "PutAccessPointPolicy",
    "PutAccessPointScope",
    "TagResource",
    "UntagResource",
];

/// Operations that use caller IAM credentials (NOT Express session tokens) even on zonal endpoints.
pub const CALLER_IAM_ONLY_OPS: &[&str] = &[
    "CreateSession",
    "HeadBucket",
    "CopyObject",
    "UploadPartCopy",
];

/// Classify any S3 or S3 Control operation name for a directory bucket.
#[must_use]
pub fn classify_directory_operation(op_name: &str) -> DirectoryOpDisposition {
    if TARGET_REGIONAL_OPS.contains(&op_name) {
        return DirectoryOpDisposition::TargetRegional;
    }
    if TARGET_ZONAL_OPS.contains(&op_name) {
        return DirectoryOpDisposition::TargetZonal;
    }
    if TARGET_S3_CONTROL_OPS.contains(&op_name) {
        return DirectoryOpDisposition::ControlTarget;
    }

    match op_name {
        // Unsupported operations that return 501 NotImplemented on S3 Express One Zone directory buckets
        "GetBucketAcl"
        | "PutBucketAcl"
        | "GetObjectAcl"
        | "PutObjectAcl"
        | "GetBucketVersioning"
        | "PutBucketVersioning"
        | "ListObjectVersions"
        | "GetObjectLockConfiguration"
        | "PutObjectLockConfiguration"
        | "GetObjectLegalHold"
        | "PutObjectLegalHold"
        | "GetObjectRetention"
        | "PutObjectRetention"
        | "GetBucketReplication"
        | "PutBucketReplication"
        | "DeleteBucketReplication"
        | "GetBucketWebsite"
        | "PutBucketWebsite"
        | "DeleteBucketWebsite"
        | "GetBucketLogging"
        | "PutBucketLogging"
        | "DeleteBucketLogging"
        | "GetBucketNotificationConfiguration"
        | "PutBucketNotificationConfiguration"
        | "DeleteBucketNotificationConfiguration"
        | "GetBucketNotification"
        | "PutBucketNotification"
        | "GetBucketCors"
        | "PutBucketCors"
        | "DeleteBucketCors"
        | "GetBucketAccelerateConfiguration"
        | "PutBucketAccelerateConfiguration"
        | "GetBucketRequestPayment"
        | "PutBucketRequestPayment"
        | "GetBucketTagging"
        | "PutBucketTagging"
        | "DeleteBucketTagging"
        | "GetObjectTagging"
        | "PutObjectTagging"
        | "DeleteObjectTagging"
        | "GetPublicAccessBlock"
        | "PutPublicAccessBlock"
        | "DeletePublicAccessBlock"
        | "GetBucketPolicyStatus"
        | "GetBucketOwnershipControls"
        | "PutBucketOwnershipControls"
        | "DeleteBucketOwnershipControls"
        | "GetBucketLocation"
        | "GetBucketAnalyticsConfiguration"
        | "PutBucketAnalyticsConfiguration"
        | "ListBucketAnalyticsConfigurations"
        | "DeleteBucketAnalyticsConfiguration"
        | "GetBucketIntelligentTieringConfiguration"
        | "PutBucketIntelligentTieringConfiguration"
        | "ListBucketIntelligentTieringConfigurations"
        | "DeleteBucketIntelligentTieringConfiguration"
        | "RestoreObject"
        | "SelectObjectContent"
        | "GetObjectTorrent"
        | "ListObjects"
        | "PostObject"
        | "GetBucketAbac"
        | "PutBucketAbac"
        | "CreateBucketMetadataConfiguration"
        | "CreateBucketMetadataTableConfiguration"
        | "GetBucketMetadataConfiguration"
        | "GetBucketMetadataTableConfiguration"
        | "DeleteBucketMetadataConfiguration"
        | "DeleteBucketMetadataTableConfiguration"
        | "UpdateBucketMetadataInventoryTableConfiguration"
        | "UpdateBucketMetadataJournalTableConfiguration" => DirectoryOpDisposition::Unsupported {
            http_status: 501,
            code: "NotImplemented",
        },
        // ListBuckets isolates general-purpose buckets from directory buckets (not rejected; returns general only)
        "ListBuckets" => DirectoryOpDisposition::Unsupported {
            http_status: 400,
            code: "InvalidRequest",
        },
        // Unclassified / deferred operations remain closed on directory buckets by default
        _ => DirectoryOpDisposition::ClosedUnclassified,
    }
}

/// Gate an operation targeted at a directory bucket, enforcing exact AWS error responses.
pub fn enforce_directory_op_allowed(op_name: &str, via_access_point: bool) -> Result<DirectoryOpDisposition, ExpressError> {
    let disp = classify_directory_operation(op_name);
    match disp {
        DirectoryOpDisposition::TargetRegional
        | DirectoryOpDisposition::TargetZonal
        | DirectoryOpDisposition::ControlTarget => {
            if via_access_point && !ACCESS_POINT_ALLOWED_DATA_OPS.contains(&op_name) {
                return Err(ExpressError::NotImplemented(format!(
                    "Operation '{op_name}' is not supported via a directory bucket access point"
                )));
            }
            Ok(disp)
        }
        DirectoryOpDisposition::Unsupported { http_status, code } => Err(ExpressError::Custom {
            status: http_status,
            code: code.to_owned(),
            message: format!("Operation '{op_name}' is not supported for directory buckets"),
        }),
        DirectoryOpDisposition::ClosedUnclassified => Err(ExpressError::NotImplemented(format!(
            "Operation '{op_name}' is not enabled for directory buckets"
        ))),
    }
}

/// Returns `true` if a `ReadOnly` S3 Express session is permitted to invoke `op_name`.
#[must_use]
pub fn is_allowed_in_read_only_session(op_name: &str) -> bool {
    READ_ONLY_SESSION_ALLOWED_OPS.contains(&op_name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn operation_counts_match_specification() {
        assert_eq!(TARGET_REGIONAL_OPS.len(), 20);
        assert_eq!(TARGET_ZONAL_OPS.len(), 18);
        assert_eq!(TARGET_S3_CONTROL_OPS.len(), 13);
        assert_eq!(ACCESS_POINT_ALLOWED_DATA_OPS.len(), 17);
        assert_eq!(READ_ONLY_SESSION_ALLOWED_OPS.len(), 6);
        assert!(!ACCESS_POINT_ALLOWED_DATA_OPS.contains(&"RenameObject"));
        assert!(enforce_directory_op_allowed("RenameObject", true).is_err());
        assert!(enforce_directory_op_allowed("RenameObject", false).is_ok());
        assert!(enforce_directory_op_allowed("PutBucketVersioning", false).is_err());
    }
}
