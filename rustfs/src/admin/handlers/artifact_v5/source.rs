// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::diagnostic_report_v5::Binding;
use super::*;
use crate::admin::storage_api::bucket::{metadata::BucketMetadata, utils::check_valid_bucket_name_strict};
use rustfs_config::MAX_BUCKET_METADATA_IMPORT_SIZE;
use rustfs_s3_types::s3_error;
use std::collections::HashSet;

pub(super) const MAX_BUCKETS: usize = 1000;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Purpose {
    Iam,
    DiagnosticReport,
    Profile,
    BucketMetadata,
    RecoveryRecord,
    ReplicationDiff,
    KmsBackup,
    Inspection,
}

impl Purpose {
    const ALL: [Self; 8] = [
        Self::Profile,
        Self::DiagnosticReport,
        Self::BucketMetadata,
        Self::RecoveryRecord,
        Self::ReplicationDiff,
        Self::KmsBackup,
        Self::Inspection,
        Self::Iam,
    ];

    pub(super) fn artifact_prefix(self) -> &'static str {
        match self {
            Self::DiagnosticReport => "diagnostic-report-",
            Self::Profile => "profile-",
            Self::Iam => "",
            Self::BucketMetadata => "bucket-metadata-",
            Self::RecoveryRecord => "recovery-record-",
            Self::ReplicationDiff => "replication-diff-",
            Self::KmsBackup => "kms-backup-",
            Self::Inspection => "inspection-archive-",
        }
    }

    pub(super) fn operation_prefix(self) -> &'static str {
        match self {
            Self::DiagnosticReport => "create-diagnostic-report-",
            Self::Profile => "stop-profile-",
            Self::Iam => "create-iam-export-",
            Self::BucketMetadata => "create-bucket-metadata-export-",
            Self::RecoveryRecord => "export-recovery-record-",
            Self::ReplicationDiff => "create-replication-diff-",
            Self::KmsBackup => "create-kms-backup-",
            Self::Inspection => "create-inspection-archive-",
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
            Self::DiagnosticReport => "diagnosticReports",
            Self::Profile => "profiles",
            Self::Iam => "iamExports",
            Self::BucketMetadata => "bucketMetadataExports",
            Self::RecoveryRecord => "recoveryRecords",
            Self::ReplicationDiff => "replicationDiffs",
            Self::KmsBackup => "kmsBackups",
            Self::Inspection => "inspectionArchives",
        }
    }

    pub(super) fn media_type(self) -> &'static str {
        match self {
            Self::DiagnosticReport | Self::Profile => "application/json",
            Self::Iam | Self::BucketMetadata | Self::KmsBackup => "application/zip",
            Self::Inspection => super::super::inspect_archive::INSPECT_ARCHIVE_CONTENT_TYPE,
            Self::RecoveryRecord | Self::ReplicationDiff => "application/json",
        }
    }

    pub(super) fn disposition(self) -> &'static str {
        match self {
            Self::DiagnosticReport => "attachment; filename=diagnostic-report.json",
            Self::Profile => "attachment; filename=profile.json",
            Self::Iam => "attachment; filename=iam-assets.zip",
            Self::BucketMetadata => "attachment; filename=bucket-meta.zip",
            Self::RecoveryRecord => "attachment; filename=recovery-record.json",
            Self::ReplicationDiff => "attachment; filename=replication-diff.json",
            Self::KmsBackup => "attachment; filename=kms-backup.zip",
            Self::Inspection => "attachment; filename=rustfs-inspect-v1.rfsa",
        }
    }

    pub(super) fn metadata_key(self) -> &'static str {
        match self {
            Self::DiagnosticReport => "admin-v5-diagnostic-report",
            Self::Profile => "admin-v5-profile",
            Self::Iam => "admin-v5-iam-export",
            Self::BucketMetadata => "admin-v5-bucket-metadata-export",
            Self::RecoveryRecord => "admin-v5-recovery-record-export",
            Self::ReplicationDiff => "admin-v5-replication-diff",
            Self::KmsBackup => "admin-v5-kms-backup",
            Self::Inspection => "admin-v5-inspection-archive",
        }
    }

    pub(super) fn max_record(self) -> usize {
        match self {
            Self::BucketMetadata => 128 * 1024,
            Self::Inspection => 64 * 1024,
            Self::ReplicationDiff => 8 * 1024,
            _ => 2048,
        }
    }

    pub(super) fn limit(self) -> usize {
        match self {
            Self::DiagnosticReport => 16 * 1024,
            Self::Profile => 256 * 1024,
            Self::Iam | Self::RecoveryRecord => MAX_IAM_IMPORT_SIZE,
            Self::BucketMetadata => MAX_BUCKET_METADATA_IMPORT_SIZE,
            Self::ReplicationDiff => 64 * 1024 * 1024,
            Self::KmsBackup => super::super::kms_backup::v5::MAX_ARCHIVE_BYTES,
            Self::Inspection => super::super::inspect_archive::INSPECT_ARCHIVE_MAX_BYTES,
        }
    }

    pub(super) fn sealed_limit(self) -> usize {
        self.limit()
            + if matches!(self, Self::BucketMetadata | Self::ReplicationDiff | Self::KmsBackup | Self::Inspection) {
                128 * 1024
            } else {
                16 * 1024
            }
    }

    pub(super) async fn authorize(self, req: &AdminRequest, bucket: &str) -> S3Result<()> {
        self.authorize_key(req, bucket, "").await
    }

    pub(super) async fn authorize_key(self, req: &AdminRequest, bucket: &str, key: &str) -> S3Result<()> {
        let action = match self {
            Self::DiagnosticReport => Action::AdminAction(AdminAction::HealthInfoAdminAction),
            Self::Profile => Action::AdminAction(AdminAction::ProfilingAdminAction),
            Self::Iam => Action::AdminAction(AdminAction::ExportIAMAction),
            Self::ReplicationDiff if !bucket.is_empty() => Action::AdminAction(AdminAction::ReplicationDiff),
            Self::BucketMetadata if !bucket.is_empty() => Action::AdminAction(AdminAction::ExportBucketMetadataAction),
            Self::BucketMetadata | Self::ReplicationDiff => return Err(s3_error!(AccessDenied)),
            Self::RecoveryRecord => Action::AdminAction(AdminAction::SetTierAction),
            Self::KmsBackup => Action::KmsAction(rustfs_policy::policy::action::KmsAction::BackupAction),
            Self::Inspection => Action::AdminAction(AdminAction::InspectDataAction),
        };
        let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
        let cred = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
        authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            cred,
            info.is_owner && cred.session_token.is_empty() && !cred.is_service_account(),
            vec![action],
            AdminResourceScope::bucket_object(bucket, key),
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
    DiagnosticReport {
        report: Binding,
    },
    Profile {
        deployment: Uuid,
        profile: Uuid,
    },
    BucketMetadata {
        buckets: Vec<(String, Uuid)>,
    },
    RecoveryRecord {
        observation: [u8; 32],
    },
    Inspection {
        inspection: super::inspection::Binding,
    },
    KmsBackup {
        backup: super::super::kms_backup::v5::Backup,
    },
    ReplicationDiff {
        bucket: String,
        prefix: String,
        incarnation: Uuid,
    },
}

impl Source {
    pub(super) fn deployment(&self) -> Option<Uuid> {
        match self {
            Self::DiagnosticReport { report } => Some(report.deployment),
            Self::Profile { deployment, .. } => Some(*deployment),
            Self::KmsBackup { backup } => Some(backup.deployment),
            Self::Inspection { inspection } => Some(inspection.deployment()),
            Self::Iam(_) | Self::BucketMetadata { .. } | Self::RecoveryRecord { .. } | Self::ReplicationDiff { .. } => None,
        }
    }

    pub(super) fn same_request(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::DiagnosticReport { report: a }, Self::DiagnosticReport { report: b }) => a.same_request(b),
            _ => self == other,
        }
    }

    pub(super) fn purpose(&self) -> Purpose {
        match self {
            Self::Iam(_) => Purpose::Iam,
            Self::DiagnosticReport { .. } => Purpose::DiagnosticReport,
            Self::Profile { .. } => Purpose::Profile,
            Self::BucketMetadata { .. } => Purpose::BucketMetadata,
            Self::RecoveryRecord { .. } => Purpose::RecoveryRecord,
            Self::ReplicationDiff { .. } => Purpose::ReplicationDiff,
            Self::KmsBackup { .. } => Purpose::KmsBackup,
            Self::Inspection { .. } => Purpose::Inspection,
        }
    }

    pub(super) fn validate(&self, purpose: Purpose) -> S3Result<()> {
        if self.purpose() != purpose || matches!(self,Self::DiagnosticReport{report} if !report.valid()) {
            return Err(unavailable());
        }
        if let Self::Inspection { inspection } = self
            && !inspection.valid()
        {
            return Err(unavailable());
        }
        if let Self::KmsBackup { backup } = self
            && !backup.valid()
        {
            return Err(unavailable());
        }
        if let Self::Profile { deployment, profile } = self
            && (deployment.is_nil() || canonical_id(&profile.to_string()).is_none())
        {
            return Err(unavailable());
        }
        if let Self::ReplicationDiff {
            bucket,
            prefix,
            incarnation,
        } = self
            && (incarnation.is_nil()
                || check_valid_bucket_name_strict(bucket).is_err()
                || BucketMetadata::is_canonical_vector_storage_bucket_id(bucket)
                || prefix.len() > 1024
                || prefix.contains('\0'))
        {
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

    pub(super) async fn authorize_payload(&self, req: &AdminRequest, bytes: &[u8]) -> S3Result<()> {
        let Self::ReplicationDiff { bucket, prefix, .. } = self else {
            return Ok(());
        };
        #[derive(Deserialize)]
        struct Contents {
            entries: Vec<Entry>,
        }
        #[derive(Deserialize)]
        struct Entry {
            object: String,
        }
        let report: Contents = serde_json::from_slice(bytes).map_err(|_| unavailable())?;
        for entry in report.entries {
            if !entry.object.starts_with(prefix) {
                return Err(unavailable());
            }
            Purpose::ReplicationDiff.authorize_key(req, bucket, &entry.object).await?;
        }
        Ok(())
    }

    pub(super) async fn authorize_buckets(&self, req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<()> {
        if let Self::Inspection { inspection } = self {
            return inspection.authorize(req, store).await;
        }
        if let Self::KmsBackup { backup } = self
            && backup.deployment != store.id
        {
            return Err(not_found());
        }
        if let Self::Profile { deployment, .. } = self
            && *deployment != store.id
        {
            return Err(not_found());
        }
        if let Self::DiagnosticReport { report } = self
            && report.deployment != store.id
        {
            return Err(not_found());
        }
        if let Self::ReplicationDiff {
            bucket,
            prefix,
            incarnation,
        } = self
        {
            self.validate(Purpose::ReplicationDiff)?;
            Purpose::ReplicationDiff.authorize_key(req, bucket, prefix).await?;
            if store
                .find_live_bucket_incarnation_id_from_disk(bucket)
                .await
                .map_err(|_| not_found())?
                != Some(*incarnation)
            {
                return Err(not_found());
            }
        }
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
                Source::ReplicationDiff {
                    bucket: "photos".to_string(),
                    prefix: "a +%2F/".to_string(),
                    incarnation: Uuid::new_v4(),
                },
                Purpose::ReplicationDiff,
                "application/json",
            ),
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
                retired: false,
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
            retired: false,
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
