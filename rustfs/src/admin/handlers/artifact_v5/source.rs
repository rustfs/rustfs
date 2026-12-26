// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::storage_api::bucket::{metadata::BucketMetadata, utils::check_valid_bucket_name_strict};
use rustfs_config::MAX_BUCKET_METADATA_IMPORT_SIZE;
use std::collections::HashSet;

pub(super) const MAX_BUCKETS: usize = 1000;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Purpose {
    Iam,
    BucketMetadata,
    RecoveryRecord,
}

impl Purpose {
    const ALL: [Self; 3] = [Self::BucketMetadata, Self::RecoveryRecord, Self::Iam];

    pub(super) fn artifact_prefix(self) -> &'static str {
        match self {
            Self::Iam => "",
            Self::BucketMetadata => "bucket-metadata-",
            Self::RecoveryRecord => "recovery-record-",
        }
    }

    pub(super) fn operation_prefix(self) -> &'static str {
        match self {
            Self::Iam => "create-iam-export-",
            Self::BucketMetadata => "create-bucket-metadata-export-",
            Self::RecoveryRecord => "export-recovery-record-",
        }
    }

    pub(super) fn parse_artifact(raw: &str) -> Option<(Self, Uuid)> {
        Self::ALL
            .into_iter()
            .find_map(|purpose| canonical_id(raw.strip_prefix(purpose.artifact_prefix())?).map(|id| (purpose, id)))
    }

    pub(super) fn parse_operation(raw: &str) -> S3Result<Option<(Self, Uuid)>> {
        for purpose in Self::ALL {
            if let Some(suffix) = raw.strip_prefix(purpose.operation_prefix()) {
                return Ok(Some((purpose, canonical_id(suffix).ok_or_else(not_found)?)));
            }
        }
        Ok(None)
    }

    pub(super) fn target(self) -> &'static str {
        match self {
            Self::Iam => "iamExports",
            Self::BucketMetadata => "bucketMetadataExports",
            Self::RecoveryRecord => "recoveryRecords",
        }
    }

    pub(super) fn media_type(self) -> &'static str {
        match self {
            Self::Iam | Self::BucketMetadata => "application/zip",
            Self::RecoveryRecord => "application/json",
        }
    }

    pub(super) fn disposition(self) -> &'static str {
        match self {
            Self::Iam => "attachment; filename=iam-assets.zip",
            Self::BucketMetadata => "attachment; filename=bucket-meta.zip",
            Self::RecoveryRecord => "attachment; filename=recovery-record.json",
        }
    }

    pub(super) fn metadata_key(self) -> &'static str {
        match self {
            Self::Iam => "admin-v5-iam-export",
            Self::BucketMetadata => "admin-v5-bucket-metadata-export",
            Self::RecoveryRecord => "admin-v5-recovery-record-export",
        }
    }

    pub(super) fn max_record(self) -> usize {
        if self == Self::BucketMetadata { 128 * 1024 } else { 2048 }
    }

    pub(super) fn limit(self) -> usize {
        match self {
            Self::Iam | Self::RecoveryRecord => MAX_IAM_IMPORT_SIZE,
            Self::BucketMetadata => MAX_BUCKET_METADATA_IMPORT_SIZE,
        }
    }

    pub(super) fn sealed_limit(self) -> usize {
        self.limit() + if self == Self::BucketMetadata { 128 * 1024 } else { 16 * 1024 }
    }

    pub(super) async fn authorize(self, req: &AdminRequest, bucket: &str) -> S3Result<()> {
        let action = match self {
            Self::Iam => AdminAction::ExportIAMAction,
            Self::BucketMetadata if !bucket.is_empty() => AdminAction::ExportBucketMetadataAction,
            Self::BucketMetadata => return Err(s3_error!(AccessDenied)),
            Self::RecoveryRecord => AdminAction::SetTierAction,
        };
        let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
        let cred = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
        authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            cred,
            info.is_owner && cred.session_token.is_empty() && !cred.is_service_account(),
            vec![Action::AdminAction(action)],
            AdminResourceScope::bucket(bucket),
        )
        .await
    }
}

/// The original IAM representation is a plain array under the "files" key.
/// Other purposes carry their authorization binding, never data credentials
/// or the caller's observation receipt.
#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(untagged, deny_unknown_fields)]
pub(super) enum Source {
    Iam(Vec<String>),
    BucketMetadata { buckets: Vec<(String, Uuid)> },
    RecoveryRecord { observation: [u8; 32] },
}

impl Source {
    pub(super) fn purpose(&self) -> Purpose {
        match self {
            Self::Iam(_) => Purpose::Iam,
            Self::BucketMetadata { .. } => Purpose::BucketMetadata,
            Self::RecoveryRecord { .. } => Purpose::RecoveryRecord,
        }
    }

    pub(super) fn validate(&self, purpose: Purpose) -> S3Result<()> {
        if self.purpose() != purpose {
            return Err(unavailable());
        }
        if let Self::BucketMetadata { buckets } = self {
            let mut seen = HashSet::new();
            if !(1..=MAX_BUCKETS).contains(&buckets.len())
                || buckets.iter().any(|(bucket, incarnation)| {
                    incarnation.is_nil()
                        || !seen.insert(bucket)
                        || BucketMetadata::is_canonical_vector_storage_bucket_id(bucket)
                        || check_valid_bucket_name_strict(bucket).is_err()
                })
            {
                return Err(unavailable());
            }
        }
        Ok(())
    }

    pub(super) async fn authorize_buckets(&self, req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<()> {
        if let Self::BucketMetadata { buckets } = self {
            self.validate(Purpose::BucketMetadata)?;
            for (bucket, expected) in buckets {
                Purpose::BucketMetadata.authorize(req, bucket).await?;
                let actual = store
                    .find_live_bucket_incarnation_id_from_disk(bucket)
                    .await
                    .map_err(|error| match error {
                        StorageError::BucketNotFound(_) => not_found(),
                        _ => unavailable(),
                    })?;
                if actual != Some(*expected) {
                    return Err(not_found());
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_and_evidence_never_share_a_purpose_or_resource_name() {
        let id = Uuid::new_v4();
        for (source, purpose, media) in [
            (Source::Iam(vec!["users.json".into()]), Purpose::Iam, "application/zip"),
            (
                Source::BucketMetadata {
                    buckets: vec![("photos".into(), Uuid::new_v4())],
                },
                Purpose::BucketMetadata,
                "application/zip",
            ),
            (
                Source::RecoveryRecord { observation: [7; 32] },
                Purpose::RecoveryRecord,
                "application/json",
            ),
        ] {
            let artifact = Artifact {
                source,
                size: 32,
                sha256: "0".repeat(64),
                created: OffsetDateTime::now_utc(),
            };
            let metadata = serde_json::to_string(&artifact).expect("record");
            let view = artifact.view(id).expect("view");
            assert_eq!(view["mediaType"], media);
            assert!(!view.to_string().contains("photos"));
            assert!(!view.to_string().contains("observation"));
            for other in Purpose::ALL {
                assert_eq!(Artifact::from_metadata(&metadata, other).is_ok(), other == purpose);
            }
            let name = view["name"]
                .as_str()
                .expect("name")
                .strip_prefix("artifacts/")
                .expect("resource");
            assert!(Purpose::parse_artifact(name) == Some((purpose, id)));
            let operation = format!("{}{id}", purpose.operation_prefix());
            assert!(Purpose::parse_operation(&operation).expect("operation") == Some((purpose, id)));
        }
    }

    #[test]
    fn a_binding_cannot_omit_the_incarnation_or_change_the_authorized_selection() {
        let id = Uuid::new_v4();
        let source = Source::BucketMetadata {
            buckets: (0..MAX_BUCKETS).map(|i| (format!("b{i:062}"), Uuid::new_v4())).collect(),
        };
        let artifact = Artifact {
            source,
            size: 56,
            sha256: "a".repeat(64),
            created: OffsetDateTime::now_utc(),
        };
        Artifact::from_metadata(&serde_json::to_string(&artifact).expect("record"), Purpose::BucketMetadata)
            .expect("bounded record");
        let replacement = Source::BucketMetadata {
            buckets: vec![("photos".into(), Uuid::new_v4())],
        };
        assert!(reissue(&artifact, id, &replacement).is_err());
        let missing = Source::BucketMetadata {
            buckets: vec![("photos".into(), Uuid::nil())],
        };
        assert!(missing.validate(Purpose::BucketMetadata).is_err());
        let evidence = Source::RecoveryRecord { observation: [0; 32] };
        assert!(reissue(&artifact, id, &evidence).is_err());
    }
}
