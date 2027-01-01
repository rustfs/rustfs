// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::app::object_meta::ObjectMetaUsecase;
use crate::storage::access_owned::object_meta::{authorize_put_object_legal_hold, authorize_put_object_retention};
use crate::storage::authorization::authorize_object_request;
use crate::storage::request_markers::{RequestedObjectLegalHold, RequestedObjectLockRetention};
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::s3_error;
use rustfs_utils::http::{SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Protection {
    pub(super) object: String,
    #[serde(default, deserialize_with = "present_value")]
    pub(super) version_id: Option<String>,
    pub(super) request_id: String,
    #[serde(default, deserialize_with = "present_value")]
    revision: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    bind_current: Option<bool>,
    #[serde(default, deserialize_with = "present_value")]
    bypass_governance_retention: Option<bool>,
    change: LockChange,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
enum LockChange {
    LegalHoldEnabled(bool),
    Retention(#[serde(deserialize_with = "named_fields")] Retention),
    ClearRetention(bool),
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Retention {
    mode: String,
    retain_until_time: String,
}

impl LockChange {
    fn retention(&self) -> S3Result<RequestedObjectLockRetention> {
        match self {
            Self::ClearRetention(true) => Ok(RequestedObjectLockRetention::default()),
            Self::Retention(value) if matches!(value.mode.as_str(), "COMPLIANCE" | "GOVERNANCE") => {
                let until = OffsetDateTime::parse(&value.retain_until_time, &Rfc3339).map_err(|_| s3_error!(InvalidArgument))?;
                Ok(RequestedObjectLockRetention {
                    mode: Some(value.mode.clone()),
                    retain_until: Some(until),
                })
            }
            _ => Err(s3_error!(InvalidArgument)),
        }
    }

    fn legal_hold(&self) -> Option<RequestedObjectLegalHold> {
        match self {
            Self::LegalHoldEnabled(enabled) => {
                Some(RequestedObjectLegalHold(Some(if *enabled { "ON" } else { "OFF" }.to_owned())))
            }
            _ => None,
        }
    }
}

impl Protection {
    pub(super) fn validate(&self) -> S3Result<()> {
        match (self.revision.as_deref(), self.bind_current) {
            (None, Some(true)) => {}
            (Some(value), None) if valid_condition(value) => {}
            _ => return Err(s3_error!(InvalidArgument)),
        }
        if self.change.legal_hold().is_some() {
            if self.bypass_governance_retention.is_some() {
                return Err(s3_error!(InvalidArgument));
            }
        } else {
            self.change.retention()?;
        }
        Ok(())
    }

    fn selector(&self) -> Option<String> {
        self.version_id.as_deref().map(|id| {
            if id == "null" {
                Uuid::nil().to_string()
            } else {
                id.to_owned()
            }
        })
    }

    pub(super) async fn authorize(&self, req: &AdminRequest, target: &ObjectRef) -> S3Result<RequestEnvelope> {
        let mut headers = HeaderMap::new();
        if self.bypass_governance_retention == Some(true) {
            headers.insert("x-amz-bypass-governance-retention", HeaderValue::from_static("true"));
        }
        let server = req.envelope().server_context().ok_or_else(unavailable)?;
        let mut write = target.request(req, Method::PUT, "", headers)?;
        let selector = self.selector();
        if let Some(hold) = self.change.legal_hold() {
            authorize_put_object_legal_hold(&mut write, server, &target.bucket, &self.object, selector.as_deref(), hold).await?;
        } else {
            authorize_put_object_retention(
                &mut write,
                server,
                &target.bucket,
                &self.object,
                selector.as_deref(),
                self.change.retention()?,
            )
            .await?;
        }
        Ok(write)
    }

    /// A writer receives a token for only the changed section. No protected
    /// values or authorization tags are encoded in the public condition.
    pub(super) fn token(&self, incarnation: Uuid, info: &StorageObjectInfo) -> S3Result<String> {
        let suffix = if self.change.legal_hold().is_some() {
            SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP
        } else {
            SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP
        };
        let mut hash = Sha256::new();
        hash.update(b"rustfs.admin.object-lock.v1\0");
        hash.update(revision(incarnation, &self.object, info)?);
        hash.update(suffix);
        hash.update(
            try_get_consistent_str(&info.user_defined, suffix)
                .map_err(|_| unavailable())?
                .unwrap_or_default(),
        );
        Ok(faster_hex::hex_string(&hash.finalize()))
    }

    pub(super) async fn prepare(&self, context: &Context, write: &mut RequestEnvelope) -> S3Result<()> {
        let info = context
            .target
            .observe(&context.store, context.incarnation)
            .await?
            .ok_or_else(precondition)?;
        bind_tag_conditions(write, &context.target.bucket, &self.object, self.selector().as_deref(), &info)?;
        if let Some(expected) = &self.revision
            && *expected != revision(context.incarnation, &self.object, &info)?
            && *expected != self.token(context.incarnation, &info)?
        {
            return Err(precondition());
        }
        write.admin_protection_revision = Some(info.protection_revision(context.incarnation).ok_or_else(unavailable)?);
        Ok(())
    }

    pub(super) async fn publish(&self, context: &Context, write: RequestEnvelope) -> S3Result<StorageObjectInfo> {
        let service = ObjectMetaUsecase::with_context(app_context_from_envelope(context.req.envelope()));
        let bucket = &context.target.bucket;
        let attempt = write.admin_publication_id.ok_or_else(unavailable)?;
        let info = if let Some(hold) = self.change.legal_hold() {
            service
                .commit_object_legal_hold(write, bucket, &self.object, self.version_id.clone(), Some(hold))
                .await?
                .1
        } else {
            service
                .commit_object_retention(write, bucket, &self.object, self.version_id.clone(), Some(self.change.retention()?))
                .await?
                .1
        };
        verify_attempt(&info, "admin-protection-id", attempt)?;
        context.confirm(s3_response_version_id(info.version_id), attempt, true).await
    }

    pub(super) async fn render(
        &self,
        context: &Context,
        mut result: Value,
        committed: Option<&StorageObjectInfo>,
    ) -> S3Result<Value> {
        let current;
        let info = match committed {
            Some(info) => Some(info),
            None => {
                current = context
                    .target
                    .observe(&context.store, context.incarnation)
                    .await
                    .ok()
                    .flatten();
                current.as_ref().filter(|info| {
                    self.token(context.incarnation, info)
                        .is_ok_and(|token| result["revision"] == token)
                })
            }
        };
        let selector = self.selector();
        for (field, action) in [
            ("retention", S3Action::GetObjectRetentionAction),
            ("legalHold", S3Action::GetObjectLegalHoldAction),
        ] {
            let mut read = context.target.request(&context.req, Method::GET, "", HeaderMap::new())?;
            if let Some(req) = read.req_info_mut() {
                req.suppress_denial_audit = true;
                req.suppress_denial_log = true;
            }
            if let Some(info) = info {
                bind_tag_conditions(&mut read, &context.target.bucket, &self.object, selector.as_deref(), info)?;
            }
            let permission = authorize_object_request(
                &mut read,
                &context.target.bucket,
                &self.object,
                selector.as_deref(),
                Action::S3Action(action),
            )
            .await;
            match (permission, info) {
                (Ok(()), Some(info)) => project_lock(&mut result, field, info, Some(true)),
                (Err(error), _) if error.code() == &S3ErrorCode::AccessDenied => {
                    result[field] = json!({"state":"PERMISSION_DENIED"})
                }
                _ => result[field] = json!({"state":"UNAVAILABLE"}),
            }
            if (field == "legalHold") == self.change.legal_hold().is_some() {
                result[field]["canEdit"] = json!(true);
            }
        }
        Ok(result)
    }
}
