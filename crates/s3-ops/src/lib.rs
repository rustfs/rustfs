// Copyright 2024 RustFS Team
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

use rustfs_s3_types::EventName;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EventMapping {
    None,
    Single(EventName),
    PutObject,
    DeleteObject,
    DeleteObjects,
}

impl EventMapping {
    #[inline]
    fn primary_event(self) -> Option<EventName> {
        match self {
            Self::None => None,
            Self::Single(event_name) => Some(event_name),
            Self::PutObject => Some(EventName::ObjectCreatedPut),
            Self::DeleteObject => Some(EventName::ObjectRemovedDelete),
            Self::DeleteObjects => Some(EventName::ObjectRemovedDeleteObjects),
        }
    }

    #[inline]
    fn matches_event(self, event_name: EventName) -> bool {
        match self {
            Self::None => false,
            Self::Single(mapped_event_name) => mapped_event_name == event_name,
            Self::PutObject => matches!(event_name, EventName::ObjectCreatedPut | EventName::ObjectCreatedPost),
            Self::DeleteObject => matches!(
                event_name,
                EventName::ObjectRemovedDelete
                    | EventName::ObjectRemovedDeleteMarkerCreated
                    | EventName::ObjectRemovedDeleteAllVersions
            ),
            Self::DeleteObjects => {
                matches!(event_name, EventName::ObjectRemovedDeleteObjects | EventName::ObjectRemovedDelete)
            }
        }
    }
}

// Declaration order fixes the metric indices. Keep new operations at the end.
macro_rules! s3_operations {
    ($($operation:ident => ($label:literal, $event:expr)),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        #[repr(usize)]
        pub enum S3Operation {
            $($operation,)+
        }

        impl S3Operation {
            pub const ALL: [Self; 88] = [$(Self::$operation,)+];

            pub fn as_str(self) -> &'static str {
                match self {
                    $(Self::$operation => $label,)+
                }
            }

            #[inline]
            fn event_mapping(self) -> EventMapping {
                match self {
                    $(Self::$operation => $event,)+
                }
            }
        }
    };
}

s3_operations! {
    AbortMultipartUpload => ("s3:AbortMultipartUpload", EventMapping::Single(EventName::ObjectRemovedAbortMultipartUpload)),
    CompleteMultipartUpload => (
        "s3:CompleteMultipartUpload",
        EventMapping::Single(EventName::ObjectCreatedCompleteMultipartUpload)
    ),
    CopyObject => ("s3:CopyObject", EventMapping::Single(EventName::ObjectCreatedCopy)),
    CreateBucket => ("s3:CreateBucket", EventMapping::Single(EventName::BucketCreated)),
    CreateMultipartUpload => ("s3:CreateMultipartUpload", EventMapping::Single(EventName::ObjectCreatedCreateMultipartUpload)),
    DeleteBucket => ("s3:DeleteBucket", EventMapping::Single(EventName::BucketRemoved)),
    DeleteBucketCors => ("s3:DeleteBucketCors", EventMapping::None),
    DeleteBucketEncryption => ("s3:DeleteBucketEncryption", EventMapping::None),
    DeleteBucketLifecycle => ("s3:DeleteBucketLifecycle", EventMapping::None),
    DeleteBucketPolicy => ("s3:DeleteBucketPolicy", EventMapping::None),
    DeleteBucketReplication => ("s3:DeleteBucketReplication", EventMapping::None),
    DeleteBucketTagging => ("s3:DeleteBucketTagging", EventMapping::None),
    DeleteObject => ("s3:DeleteObject", EventMapping::DeleteObject),
    DeleteObjectTagging => ("s3:DeleteObjectTagging", EventMapping::Single(EventName::ObjectTaggingDelete)),
    DeleteObjects => ("s3:DeleteObjects", EventMapping::DeleteObjects),
    DeletePublicAccessBlock => ("s3:DeletePublicAccessBlock", EventMapping::None),
    GetBucketAcl => ("s3:GetBucketAcl", EventMapping::None),
    GetBucketCors => ("s3:GetBucketCors", EventMapping::None),
    GetBucketEncryption => ("s3:GetBucketEncryption", EventMapping::None),
    GetBucketLifecycleConfiguration => ("s3:GetBucketLifecycleConfiguration", EventMapping::None),
    GetBucketLocation => ("s3:GetBucketLocation", EventMapping::None),
    GetBucketLogging => ("s3:GetBucketLogging", EventMapping::None),
    GetBucketNotificationConfiguration => ("s3:GetBucketNotificationConfiguration", EventMapping::None),
    GetBucketPolicy => ("s3:GetBucketPolicy", EventMapping::None),
    GetBucketPolicyStatus => ("s3:GetBucketPolicyStatus", EventMapping::None),
    GetBucketReplication => ("s3:GetBucketReplication", EventMapping::None),
    GetBucketTagging => ("s3:GetBucketTagging", EventMapping::None),
    GetBucketVersioning => ("s3:GetBucketVersioning", EventMapping::None),
    GetObject => ("s3:GetObject", EventMapping::Single(EventName::ObjectAccessedGet)),
    GetObjectAcl => ("s3:GetObjectAcl", EventMapping::None),
    GetObjectAttributes => ("s3:GetObjectAttributes", EventMapping::Single(EventName::ObjectAccessedAttributes)),
    GetObjectLegalHold => ("s3:GetObjectLegalHold", EventMapping::Single(EventName::ObjectAccessedGetLegalHold)),
    GetObjectLockConfiguration => ("s3:GetObjectLockConfiguration", EventMapping::None),
    GetObjectRetention => ("s3:GetObjectRetention", EventMapping::Single(EventName::ObjectAccessedGetRetention)),
    GetObjectTagging => ("s3:GetObjectTagging", EventMapping::None),
    GetObjectTorrent => ("s3:GetObjectTorrent", EventMapping::None),
    GetPublicAccessBlock => ("s3:GetPublicAccessBlock", EventMapping::None),
    HeadBucket => ("s3:HeadBucket", EventMapping::None),
    HeadObject => ("s3:HeadObject", EventMapping::Single(EventName::ObjectAccessedHead)),
    ListBuckets => ("s3:ListBuckets", EventMapping::None),
    ListMultipartUploads => ("s3:ListMultipartUploads", EventMapping::None),
    ListObjectVersions => ("s3:ListObjectVersions", EventMapping::None),
    ListObjects => ("s3:ListObjects", EventMapping::None),
    ListObjectsV2 => ("s3:ListObjectsV2", EventMapping::None),
    ListParts => ("s3:ListParts", EventMapping::None),
    PutBucketAcl => ("s3:PutBucketAcl", EventMapping::None),
    PutBucketCors => ("s3:PutBucketCors", EventMapping::None),
    PutBucketEncryption => ("s3:PutBucketEncryption", EventMapping::None),
    PutBucketLifecycleConfiguration => ("s3:PutBucketLifecycleConfiguration", EventMapping::None),
    PutBucketLogging => ("s3:PutBucketLogging", EventMapping::None),
    PutBucketNotificationConfiguration => ("s3:PutBucketNotificationConfiguration", EventMapping::None),
    PutBucketPolicy => ("s3:PutBucketPolicy", EventMapping::None),
    PutBucketReplication => ("s3:PutBucketReplication", EventMapping::None),
    PutBucketTagging => ("s3:PutBucketTagging", EventMapping::None),
    PutBucketVersioning => ("s3:PutBucketVersioning", EventMapping::None),
    PutObject => ("s3:PutObject", EventMapping::PutObject),
    PutObjectAcl => ("s3:PutObjectAcl", EventMapping::Single(EventName::ObjectAclPut)),
    PutObjectLegalHold => ("s3:PutObjectLegalHold", EventMapping::Single(EventName::ObjectCreatedPutLegalHold)),
    PutObjectLockConfiguration => ("s3:PutObjectLockConfiguration", EventMapping::None),
    PutObjectRetention => ("s3:PutObjectRetention", EventMapping::Single(EventName::ObjectCreatedPutRetention)),
    PutObjectTagging => ("s3:PutObjectTagging", EventMapping::Single(EventName::ObjectTaggingPut)),
    PutPublicAccessBlock => ("s3:PutPublicAccessBlock", EventMapping::None),
    RestoreObject => ("s3:RestoreObject", EventMapping::Single(EventName::ObjectRestorePost)),
    SelectObjectContent => ("s3:SelectObjectContent", EventMapping::Single(EventName::ObjectAccessedGet)),
    UploadPart => ("s3:UploadPart", EventMapping::Single(EventName::MultipartUploadPartUploaded)),
    UploadPartCopy => ("s3:UploadPartCopy", EventMapping::None),
    GetBucketAccelerateConfiguration => ("s3:GetBucketAccelerateConfiguration", EventMapping::None),
    GetBucketRequestPayment => ("s3:GetBucketRequestPayment", EventMapping::None),
    GetBucketWebsite => ("s3:GetBucketWebsite", EventMapping::None),
    PutBucketAccelerateConfiguration => ("s3:PutBucketAccelerateConfiguration", EventMapping::None),
    PutBucketRequestPayment => ("s3:PutBucketRequestPayment", EventMapping::None),
    PutBucketWebsite => ("s3:PutBucketWebsite", EventMapping::None),
    DeleteBucketWebsite => ("s3:DeleteBucketWebsite", EventMapping::None),
    PostObject => ("s3:PostObject", EventMapping::Single(EventName::ObjectCreatedPost)),
    DeleteBucketNotificationConfiguration => ("s3:DeleteBucketNotificationConfiguration", EventMapping::None),
    DeleteBucketLogging => ("s3:DeleteBucketLogging", EventMapping::None),
    GetPart => ("s3:GetPart", EventMapping::None),
    CreateSession => ("s3express:CreateSession", EventMapping::None),
    ListDirectoryBuckets => ("s3express:ListAllMyDirectoryBuckets", EventMapping::None),
    RenameObject => ("s3express:RenameObject", EventMapping::None),
    PutBucketInventoryConfiguration => ("s3:PutInventoryConfiguration", EventMapping::None),
    GetBucketInventoryConfiguration => ("s3:GetInventoryConfiguration", EventMapping::None),
    ListBucketInventoryConfigurations => ("s3:ListInventoryConfiguration", EventMapping::None),
    DeleteBucketInventoryConfiguration => ("s3:DeleteInventoryConfiguration", EventMapping::None),
    PutBucketMetricsConfiguration => ("s3:PutMetricsConfiguration", EventMapping::None),
    GetBucketMetricsConfiguration => ("s3:GetMetricsConfiguration", EventMapping::None),
    ListBucketMetricsConfigurations => ("s3:ListMetricsConfiguration", EventMapping::None),
    DeleteBucketMetricsConfiguration => ("s3:DeleteMetricsConfiguration", EventMapping::None),
}

impl S3Operation {
    #[inline]
    pub const fn metric_index(self) -> usize {
        self as usize
    }

    pub fn to_event_name(self) -> Option<EventName> {
        self.event_mapping().primary_event()
    }
}

pub fn event_name_to_s3_operation(event_name: EventName) -> Option<S3Operation> {
    match event_name {
        EventName::BucketCreated => Some(S3Operation::CreateBucket),
        EventName::BucketRemoved => Some(S3Operation::DeleteBucket),
        EventName::ObjectAccessedGet => Some(S3Operation::GetObject),
        EventName::ObjectAccessedGetRetention => Some(S3Operation::GetObjectRetention),
        EventName::ObjectAccessedGetLegalHold => Some(S3Operation::GetObjectLegalHold),
        EventName::ObjectAccessedHead => Some(S3Operation::HeadObject),
        EventName::ObjectAccessedAttributes => Some(S3Operation::GetObjectAttributes),
        EventName::ObjectCreatedCompleteMultipartUpload => Some(S3Operation::CompleteMultipartUpload),
        EventName::ObjectCreatedCopy => Some(S3Operation::CopyObject),
        EventName::ObjectCreatedPost => Some(S3Operation::PutObject),
        EventName::ObjectCreatedPut => Some(S3Operation::PutObject),
        EventName::ObjectCreatedPutRetention => Some(S3Operation::PutObjectRetention),
        EventName::ObjectCreatedPutLegalHold => Some(S3Operation::PutObjectLegalHold),
        EventName::ObjectTaggingPut => Some(S3Operation::PutObjectTagging),
        EventName::ObjectTaggingDelete => Some(S3Operation::DeleteObjectTagging),
        EventName::ObjectAclPut => Some(S3Operation::PutObjectAcl),
        EventName::ObjectRemovedDelete => Some(S3Operation::DeleteObject),
        EventName::ObjectRemovedDeleteMarkerCreated => Some(S3Operation::DeleteObject),
        EventName::ObjectRemovedDeleteAllVersions => Some(S3Operation::DeleteObject),
        EventName::ObjectRestorePost => Some(S3Operation::RestoreObject),
        EventName::ObjectRemovedAbortMultipartUpload => Some(S3Operation::AbortMultipartUpload),
        EventName::ObjectCreatedCreateMultipartUpload => Some(S3Operation::CreateMultipartUpload),
        EventName::MultipartUploadPartUploaded => Some(S3Operation::UploadPart),
        EventName::ObjectRemovedDeleteObjects => Some(S3Operation::DeleteObjects),
        _ => None,
    }
}

/// Returns whether an S3 operation is semantically compatible with an event name.
///
/// Some S3 operations intentionally map to multiple event variants:
/// - `PutObject` can emit both `ObjectCreatedPut` and `ObjectCreatedPost`.
/// - `DeleteObject` can emit delete/delete-marker/all-versions variants.
/// - `DeleteObjects` can emit per-object delete events in addition to the
///   internal batch-delete event.
pub fn operation_matches_event_name(op: S3Operation, event_name: EventName) -> bool {
    op.event_mapping().matches_event(event_name)
}

/// Resolves the object-delete notification event name from delete-marker state.
#[inline]
pub fn delete_event_name_for_marker(delete_marker: bool) -> EventName {
    if delete_marker {
        EventName::ObjectRemovedDeleteMarkerCreated
    } else {
        EventName::ObjectRemovedDelete
    }
}

/// Resolves the object-create notification event name from POST-object mode.
#[inline]
pub fn put_event_name_for_post_object(is_post_object: bool) -> EventName {
    if is_post_object {
        EventName::ObjectCreatedPost
    } else {
        EventName::ObjectCreatedPut
    }
}

/// Returns `true` when the event is one of object-remove notification variants
/// that should omit size/etag metadata.
#[inline]
pub fn is_object_removed_event(event_name: EventName) -> bool {
    event_name.is_removed()
}

/// Returns the event mask that matches both PUT and POST object-created events.
#[inline]
pub fn put_object_created_event_mask() -> u128 {
    EventName::ObjectCreatedPut.mask() | EventName::ObjectCreatedPost.mask()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_s3_operation_to_event_name() {
        assert_eq!(S3Operation::PutObject.to_event_name(), Some(EventName::ObjectCreatedPut));
        assert_eq!(S3Operation::PutObjectAcl.to_event_name(), Some(EventName::ObjectAclPut));
        assert_eq!(S3Operation::PutObjectTagging.to_event_name(), Some(EventName::ObjectTaggingPut));
        assert_eq!(S3Operation::DeleteObjectTagging.to_event_name(), Some(EventName::ObjectTaggingDelete));
        assert_eq!(S3Operation::GetObject.to_event_name(), Some(EventName::ObjectAccessedGet));
        assert_eq!(S3Operation::ListBuckets.to_event_name(), None);
        assert_eq!(S3Operation::RestoreObject.to_event_name(), Some(EventName::ObjectRestorePost));
        assert_eq!(S3Operation::SelectObjectContent.to_event_name(), Some(EventName::ObjectAccessedGet));
        assert_eq!(
            S3Operation::AbortMultipartUpload.to_event_name(),
            Some(EventName::ObjectRemovedAbortMultipartUpload)
        );
    }

    #[test]
    fn test_event_name_to_s3_operation() {
        assert_eq!(event_name_to_s3_operation(EventName::ObjectCreatedPut), Some(S3Operation::PutObject));
        assert_eq!(event_name_to_s3_operation(EventName::ObjectAclPut), Some(S3Operation::PutObjectAcl));
        assert_eq!(
            event_name_to_s3_operation(EventName::ObjectTaggingPut),
            Some(S3Operation::PutObjectTagging)
        );
        assert_eq!(
            event_name_to_s3_operation(EventName::ObjectTaggingDelete),
            Some(S3Operation::DeleteObjectTagging)
        );
        assert_eq!(event_name_to_s3_operation(EventName::ObjectAccessedGet), Some(S3Operation::GetObject));
        assert_eq!(event_name_to_s3_operation(EventName::BucketCreated), Some(S3Operation::CreateBucket));
        assert_eq!(event_name_to_s3_operation(EventName::Everything), None);
        assert_eq!(event_name_to_s3_operation(EventName::ObjectRestorePost), Some(S3Operation::RestoreObject));
        assert_eq!(event_name_to_s3_operation(EventName::ObjectCreatedPost), Some(S3Operation::PutObject));
        assert_eq!(
            event_name_to_s3_operation(EventName::ObjectRemovedAbortMultipartUpload),
            Some(S3Operation::AbortMultipartUpload)
        );
    }

    #[test]
    fn test_operation_matches_event_name() {
        assert!(operation_matches_event_name(S3Operation::PutObject, EventName::ObjectCreatedPut));
        assert!(operation_matches_event_name(S3Operation::PutObject, EventName::ObjectCreatedPost));
        assert!(operation_matches_event_name(
            S3Operation::DeleteObject,
            EventName::ObjectRemovedDeleteMarkerCreated
        ));
        assert!(operation_matches_event_name(S3Operation::DeleteObjects, EventName::ObjectRemovedDelete));

        assert!(!operation_matches_event_name(S3Operation::GetObject, EventName::ObjectCreatedPut));
    }

    #[test]
    fn test_delete_event_name_for_marker() {
        assert_eq!(delete_event_name_for_marker(true), EventName::ObjectRemovedDeleteMarkerCreated);
        assert_eq!(delete_event_name_for_marker(false), EventName::ObjectRemovedDelete);
    }

    #[test]
    fn test_put_event_name_for_post_object() {
        assert_eq!(put_event_name_for_post_object(true), EventName::ObjectCreatedPost);
        assert_eq!(put_event_name_for_post_object(false), EventName::ObjectCreatedPut);
    }

    #[test]
    fn test_is_object_removed_event() {
        // Every ObjectRemoved* variant must be recognized as a removal event.
        assert!(is_object_removed_event(EventName::ObjectRemovedDelete));
        assert!(is_object_removed_event(EventName::ObjectRemovedDeleteMarkerCreated));
        assert!(is_object_removed_event(EventName::ObjectRemovedDeleteAllVersions));
        assert!(is_object_removed_event(EventName::ObjectRemovedNoOP));
        assert!(is_object_removed_event(EventName::ObjectRemovedAbortMultipartUpload));
        assert!(is_object_removed_event(EventName::ObjectRemovedDeleteObjects));

        // Non-removal events must be rejected.
        assert!(!is_object_removed_event(EventName::ObjectCreatedPut));
        assert!(!is_object_removed_event(EventName::ObjectCreatedPost));
        assert!(!is_object_removed_event(EventName::ObjectTaggingPut));
        assert!(!is_object_removed_event(EventName::ObjectTaggingDelete));
        assert!(!is_object_removed_event(EventName::ObjectAclPut));
        assert!(!is_object_removed_event(EventName::ObjectAccessedGet));
    }

    #[test]
    fn test_put_object_created_event_mask() {
        let mask = put_object_created_event_mask();
        assert_ne!(mask & EventName::ObjectCreatedPut.mask(), 0);
        assert_ne!(mask & EventName::ObjectCreatedPost.mask(), 0);
        assert_eq!(mask & EventName::ObjectRemovedDelete.mask(), 0);
    }

    #[test]
    fn metric_indexes_and_labels_identify_each_operation() {
        let mut labels = std::collections::HashSet::new();
        for (index, op) in S3Operation::ALL.into_iter().enumerate() {
            assert_eq!(op.metric_index(), index, "metric index for {op:?}");
            assert!(labels.insert(op.as_str()), "repeated metric label for {op:?}");
        }
        assert_eq!(S3Operation::UploadPartCopy.metric_index(), 65);
    }

    #[test]
    fn test_operations_without_event_mapping_remain_unmapped() {
        let unmapped = [
            S3Operation::DeleteBucketWebsite,
            S3Operation::GetBucketAccelerateConfiguration,
            S3Operation::GetBucketAcl,
            S3Operation::GetBucketRequestPayment,
            S3Operation::GetBucketWebsite,
            S3Operation::ListObjectsV2,
            S3Operation::PutBucketAccelerateConfiguration,
            S3Operation::PutBucketNotificationConfiguration,
            S3Operation::PutBucketRequestPayment,
            S3Operation::PutBucketWebsite,
        ];
        for op in unmapped {
            assert_eq!(op.to_event_name(), None);
            assert!(!operation_matches_event_name(op, EventName::ObjectCreatedPut));
        }
    }
}
