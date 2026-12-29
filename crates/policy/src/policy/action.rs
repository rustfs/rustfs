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

use crate::error::{Error, Result};
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{self, Error as DeError, Visitor},
};
use std::{fmt, ops::Deref};
use strum::{EnumString, IntoStaticStr};

use super::{Error as IamError, Validator, utils::wildcard};

/// A set of policy actions that always serializes as an array of strings,
/// conforming to the S3 policy specification for consistency and compatibility.
#[derive(Clone, Default, Debug)]
pub struct ActionSet(pub Vec<Action>);

impl Serialize for ActionSet {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeSeq;

        // Always serialize as array, even for single action, to match S3 specification
        // and ensure compatibility with AWS SDK clients that expect array format
        let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
        for action in &self.0 {
            let action_str: &str = action.into();
            seq.serialize_element(action_str)?;
        }
        seq.end()
    }
}

impl ActionSet {
    /// Returns true if the action set is empty.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn push_unique(&mut self, action: Action) {
        if !self.0.contains(&action) {
            self.0.push(action);
        }
    }

    pub fn is_match(&self, action: &Action) -> bool {
        self.is_match_for_effect(action, false)
    }

    /// `deny` lets a blanket `s3:*` cover force-delete actions so an explicit
    /// Deny still wins. Allow matching stays name-only for those actions.
    /// `s3:GetObjectVersion` does not match a current-object `s3:GetObject`
    /// request (GHSA-cfg2-xgc3-f74c).
    pub fn is_match_for_effect(&self, action: &Action, deny: bool) -> bool {
        self.0.iter().any(|act| act.is_match_for_effect(action, deny))
    }

    /// Whether a statement with this `Action` list and `not_actions` as its
    /// `NotAction` list covers `action`.
    ///
    /// `NotAction` always uses plain wildcard matching, so `NotAction: "s3:*"`
    /// still excludes force-delete. An Allow grants force-delete only when its
    /// `Action` list names it: an Allow built from `NotAction` alone never does.
    ///
    /// An Allow built from `NotAction` stays within the action families named in
    /// `not_actions`: excluding S3 actions never implies `admin:*`, `sts:*`, or
    /// `kms:*` grants even when the statement carries a wildcard resource, while
    /// an explicit admin `NotAction` keeps covering sibling admin actions. A Deny
    /// keeps its full reach across every action family.
    pub fn statement_covers(&self, not_actions: &ActionSet, action: &Action, deny: bool) -> bool {
        if not_actions.is_match_for_effect(action, true) {
            return false;
        }
        if self.is_empty() {
            if not_actions.is_empty() {
                return false;
            }
            if deny {
                return true;
            }
            return !action_requires_explicit_grant(action)
                && not_actions.iter().any(|excluded| same_action_family(excluded, action));
        }
        self.is_match_for_effect(action, deny)
    }
}

impl Deref for ActionSet {
    type Target = [Action];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Validator for ActionSet {
    type Error = Error;
    fn is_valid(&self) -> Result<()> {
        Ok(())
    }
}

impl PartialEq for ActionSet {
    fn eq(&self, other: &Self) -> bool {
        self.0.iter().all(|x| other.0.contains(x)) && other.0.iter().all(|x| self.0.contains(x))
    }
}

impl<'de> Deserialize<'de> for ActionSet {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ActionOrVecVisitor;

        impl<'de> Visitor<'de> for ActionOrVecVisitor {
            type Value = ActionSet;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a string or an array of strings")
            }

            fn visit_str<E>(self, value: &str) -> std::result::Result<Self::Value, E>
            where
                E: de::Error,
            {
                let action = Action::try_from(value).map_err(|e| E::custom(format!("invalid action: {}", e)))?;
                let mut actions = ActionSet::default();
                actions.push_unique(action);
                Ok(actions)
            }

            fn visit_seq<A>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: de::SeqAccess<'de>,
                A::Error: DeError,
            {
                let mut actions = ActionSet(Vec::with_capacity(seq.size_hint().unwrap_or(0)));
                while let Some(value) = seq.next_element::<String>()? {
                    match Action::try_from(value.as_str()) {
                        Ok(action) => {
                            actions.push_unique(action);
                        }
                        Err(e) => {
                            return Err(A::Error::custom(format!("invalid action: {}", e)));
                        }
                    }
                }
                Ok(actions)
            }
        }

        deserializer.deserialize_any(ActionOrVecVisitor)
    }
}

#[derive(Deserialize, Hash, PartialEq, Eq, Clone, Debug, Copy)]
#[serde(try_from = "&str", untagged)]
pub enum Action {
    All,
    S3Action(S3Action),
    S3ExpressAction(S3ExpressAction),
    S3VectorsAction(S3VectorsAction),
    AdminAction(AdminAction),
    StsAction(StsAction),
    KmsAction(KmsAction),
    None,
}

impl Serialize for Action {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::None => serializer.serialize_unit(),
            _ => serializer.serialize_str(self.into()),
        }
    }
}

impl Action {
    pub fn is_match(&self, action: &Action) -> bool {
        self.is_match_for_effect(action, false)
    }

    pub fn is_match_for_effect(&self, action: &Action, deny: bool) -> bool {
        if matches!(self, Self::All) {
            // Preserve the historical S3-only Allow while allowing deny-all and
            // NotAction exclusions to cover every action family.
            return deny || Self::S3Action(S3Action::AllActions).is_match_for_effect(action, false);
        }
        // Force-delete bypasses emptiness and version checks. A blanket `s3:*`
        // / `*` Allow (including canned consoleAdmin) must not confer it; the
        // statement has to name `s3:ForceDeleteBucket` or `s3:ForceDeleteObject`.
        // The same wildcard on a Deny still matches, so explicit deny wins.
        if !deny && matches!(self, Action::S3Action(S3Action::AllActions)) && action_requires_explicit_grant(action) {
            return false;
        }
        wildcard::is_match::<&str, &str>(self.into(), action.into())
    }
}

fn action_requires_explicit_grant(action: &Action) -> bool {
    matches!(
        action,
        Action::S3Action(S3Action::ForceDeleteBucketAction | S3Action::ForceDeleteObjectAction)
    )
}

fn same_action_family(left: &Action, right: &Action) -> bool {
    matches!(
        (left, right),
        (Action::S3Action(_), Action::S3Action(_))
            | (Action::S3ExpressAction(_), Action::S3ExpressAction(_))
            | (Action::S3VectorsAction(_), Action::S3VectorsAction(_))
            | (Action::AdminAction(_), Action::AdminAction(_))
            | (Action::StsAction(_), Action::StsAction(_))
            | (Action::KmsAction(_), Action::KmsAction(_))
    )
}

impl From<&Action> for &str {
    fn from(value: &Action) -> &'static str {
        match value {
            Action::All => "*",
            Action::S3Action(s) => s.into(),
            Action::S3ExpressAction(s) => s.into(),
            Action::S3VectorsAction(s) => s.into(),
            Action::AdminAction(s) => s.into(),
            Action::StsAction(s) => s.into(),
            Action::KmsAction(s) => s.into(),
            Action::None => "",
        }
    }
}

impl Action {
    const S3_PREFIX: &'static str = "s3:";
    const S3_EXPRESS_PREFIX: &'static str = "s3express:";
    const S3_VECTORS_PREFIX: &'static str = "s3vectors:";
    const ADMIN_PREFIX: &'static str = "admin:";
    const STS_PREFIX: &'static str = "sts:";
    const KMS_PREFIX: &'static str = "kms:";
}

impl TryFrom<&str> for Action {
    type Error = Error;
    fn try_from(value: &str) -> std::result::Result<Self, Self::Error> {
        if value == "*" {
            return Ok(Self::All);
        }
        if value.starts_with(Self::S3_PREFIX) || value.starts_with("S3:") {
            Ok(Self::S3Action(
                S3Action::try_from(value).map_err(|_| IamError::InvalidAction(value.into()))?,
            ))
        } else if value.starts_with(Self::S3_EXPRESS_PREFIX) {
            Ok(Self::S3ExpressAction(
                S3ExpressAction::try_from(value).map_err(|_| IamError::InvalidAction(value.into()))?,
            ))
        } else if value.starts_with(Self::S3_VECTORS_PREFIX) {
            Ok(Self::S3VectorsAction(
                S3VectorsAction::try_from(value).map_err(|_| IamError::InvalidAction(value.into()))?,
            ))
        } else if value.starts_with(Self::ADMIN_PREFIX) {
            Ok(Self::AdminAction(
                AdminAction::try_from(value).map_err(|_| IamError::InvalidAction(value.into()))?,
            ))
        } else if value.starts_with(Self::STS_PREFIX) {
            Ok(Self::StsAction(
                StsAction::try_from(value).map_err(|_| IamError::InvalidAction(value.into()))?,
            ))
        } else if value.starts_with(Self::KMS_PREFIX) {
            Ok(Self::KmsAction(
                KmsAction::try_from(value).map_err(|_| IamError::InvalidAction(value.into()))?,
            ))
        } else {
            Err(IamError::InvalidAction(value.into()).into())
        }
    }
}

impl std::str::FromStr for Action {
    type Err = Error;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        Self::try_from(value)
    }
}

/// AWS S3 Express One Zone (`s3express:*`) authorization actions.
#[derive(Serialize, Deserialize, Hash, PartialEq, Eq, Clone, IntoStaticStr, Debug, Copy, EnumString)]
#[serde(try_from = "&str", into = "&str")]
pub enum S3ExpressAction {
    #[strum(serialize = "s3express:*")]
    AllActions,
    #[strum(serialize = "s3express:CreateBucket")]
    CreateBucketAction,
    #[strum(serialize = "s3express:DeleteBucket")]
    DeleteBucketAction,
    #[strum(serialize = "s3express:ListAllMyDirectoryBuckets")]
    ListAllMyDirectoryBucketsAction,
    #[strum(serialize = "s3express:CreateSession")]
    CreateSessionAction,
    #[strum(serialize = "s3express:GetBucketPolicy")]
    GetBucketPolicyAction,
    #[strum(serialize = "s3express:PutBucketPolicy")]
    PutBucketPolicyAction,
    #[strum(serialize = "s3express:DeleteBucketPolicy")]
    DeleteBucketPolicyAction,
    #[strum(serialize = "s3express:GetEncryptionConfiguration")]
    GetEncryptionConfigurationAction,
    #[strum(serialize = "s3express:PutEncryptionConfiguration")]
    PutEncryptionConfigurationAction,
    #[strum(serialize = "s3express:GetLifecycleConfiguration")]
    GetLifecycleConfigurationAction,
    #[strum(serialize = "s3express:PutLifecycleConfiguration")]
    PutLifecycleConfigurationAction,
    #[strum(
        to_string = "s3express:GetBucketInventoryConfiguration",
        serialize = "s3express:GetInventoryConfiguration"
    )]
    GetBucketInventoryConfigurationAction,
    #[strum(
        to_string = "s3express:PutBucketInventoryConfiguration",
        serialize = "s3express:PutInventoryConfiguration"
    )]
    PutBucketInventoryConfigurationAction,
    #[strum(
        to_string = "s3express:GetBucketMetricsConfiguration",
        serialize = "s3express:GetMetricsConfiguration"
    )]
    GetBucketMetricsConfigurationAction,
    #[strum(
        to_string = "s3express:PutBucketMetricsConfiguration",
        serialize = "s3express:PutMetricsConfiguration"
    )]
    PutBucketMetricsConfigurationAction,
    #[strum(serialize = "s3express:CreateAccessPoint")]
    CreateAccessPointAction,
    #[strum(serialize = "s3express:GetAccessPoint")]
    GetAccessPointAction,
    #[strum(serialize = "s3express:DeleteAccessPoint")]
    DeleteAccessPointAction,
    #[strum(serialize = "s3express:ListAccessPointsForDirectoryBuckets")]
    ListAccessPointsForDirectoryBucketsAction,
    #[strum(serialize = "s3express:GetAccessPointPolicy")]
    GetAccessPointPolicyAction,
    #[strum(serialize = "s3express:PutAccessPointPolicy")]
    PutAccessPointPolicyAction,
    #[strum(serialize = "s3express:DeleteAccessPointPolicy")]
    DeleteAccessPointPolicyAction,
    #[strum(serialize = "s3express:GetAccessPointScope")]
    GetAccessPointScopeAction,
    #[strum(serialize = "s3express:PutAccessPointScope")]
    PutAccessPointScopeAction,
    #[strum(serialize = "s3express:DeleteAccessPointScope")]
    DeleteAccessPointScopeAction,
    #[strum(serialize = "s3express:TagResource")]
    TagResourceAction,
    #[strum(serialize = "s3express:UntagResource")]
    UntagResourceAction,
    #[strum(serialize = "s3express:ListTagsForResource")]
    ListTagsForResourceAction,
}

/// S3 Vectors actions from the fixed 2025-07-15 service model.
#[derive(Serialize, Deserialize, Hash, PartialEq, Eq, Clone, IntoStaticStr, Debug, Copy, EnumString)]
#[serde(try_from = "&str", into = "&str")]
pub enum S3VectorsAction {
    #[strum(serialize = "s3vectors:*")]
    AllActions,
    #[strum(serialize = "s3vectors:CreateIndex")]
    CreateIndexAction,
    #[strum(serialize = "s3vectors:CreateVectorBucket")]
    CreateVectorBucketAction,
    #[strum(serialize = "s3vectors:DeleteIndex")]
    DeleteIndexAction,
    #[strum(serialize = "s3vectors:DeleteVectorBucket")]
    DeleteVectorBucketAction,
    #[strum(serialize = "s3vectors:DeleteVectorBucketPolicy")]
    DeleteVectorBucketPolicyAction,
    #[strum(serialize = "s3vectors:DeleteVectors")]
    DeleteVectorsAction,
    #[strum(serialize = "s3vectors:GetIndex")]
    GetIndexAction,
    #[strum(serialize = "s3vectors:GetVectorBucket")]
    GetVectorBucketAction,
    #[strum(serialize = "s3vectors:GetVectorBucketPolicy")]
    GetVectorBucketPolicyAction,
    #[strum(serialize = "s3vectors:GetVectors")]
    GetVectorsAction,
    #[strum(serialize = "s3vectors:ListIndexes")]
    ListIndexesAction,
    #[strum(serialize = "s3vectors:ListTagsForResource")]
    ListTagsForResourceAction,
    #[strum(serialize = "s3vectors:ListVectorBuckets")]
    ListVectorBucketsAction,
    #[strum(serialize = "s3vectors:ListVectors")]
    ListVectorsAction,
    #[strum(serialize = "s3vectors:PutVectorBucketDefaultIndexMode")]
    PutVectorBucketDefaultIndexModeAction,
    #[strum(serialize = "s3vectors:PutVectorBucketPolicy")]
    PutVectorBucketPolicyAction,
    #[strum(serialize = "s3vectors:PutVectors")]
    PutVectorsAction,
    #[strum(serialize = "s3vectors:QueryVectors")]
    QueryVectorsAction,
    #[strum(serialize = "s3vectors:TagResource")]
    TagResourceAction,
    #[strum(serialize = "s3vectors:UntagResource")]
    UntagResourceAction,
    #[strum(serialize = "s3vectors:UpdateIndexMode")]
    UpdateIndexModeAction,
    #[strum(serialize = "s3vectors:UpdateMetadataConfiguration")]
    UpdateMetadataConfigurationAction,
}

#[derive(Serialize, Deserialize, Hash, PartialEq, Eq, Clone, IntoStaticStr, Debug, Copy, EnumString)]
#[cfg_attr(test, derive(Default))]
#[serde(try_from = "&str", into = "&str")]
pub enum S3Action {
    #[cfg_attr(test, default)]
    #[strum(serialize = "s3:*")]
    AllActions,
    #[strum(serialize = "s3:AbortMultipartUpload")]
    AbortMultipartUploadAction,
    #[strum(serialize = "s3:CreateBucket")]
    CreateBucketAction,
    #[strum(serialize = "s3:DeleteBucket")]
    DeleteBucketAction,
    /// DeleteBucket when `x-minio-force-delete` / `x-rustfs-force-delete` is set.
    /// Not implied by `s3:*`; the action must be named on the statement.
    #[strum(serialize = "s3:ForceDeleteBucket")]
    ForceDeleteBucketAction,
    /// Recursive DeleteObject selected by the same force-delete header.
    /// Not implied by `s3:*`; the action must be named on the statement.
    #[strum(serialize = "s3:ForceDeleteObject")]
    ForceDeleteObjectAction,
    #[strum(serialize = "s3:DeleteBucketPolicy")]
    DeleteBucketPolicyAction,
    #[strum(serialize = "s3:DeleteBucketPublicAccessBlock")]
    DeleteBucketPublicAccessBlockAction,
    #[strum(serialize = "s3:DeleteBucketCors", ascii_case_insensitive)]
    DeleteBucketCorsAction,
    #[strum(serialize = "s3:DeleteObject")]
    DeleteObjectAction,
    #[strum(serialize = "s3:GetBucketLocation")]
    GetBucketLocationAction,
    #[strum(
        to_string = "s3:GetBucketAccelerateConfiguration",
        serialize = "s3:GetAccelerateConfiguration"
    )]
    GetBucketAccelerateConfigurationAction,
    #[strum(
        to_string = "s3:PutBucketAccelerateConfiguration",
        serialize = "s3:PutAccelerateConfiguration"
    )]
    PutBucketAccelerateConfigurationAction,
    #[strum(serialize = "s3:GetBucketRequestPayment")]
    GetBucketRequestPaymentAction,
    #[strum(serialize = "s3:PutBucketRequestPayment")]
    PutBucketRequestPaymentAction,
    #[strum(serialize = "s3:GetBucketWebsite")]
    GetBucketWebsiteAction,
    #[strum(serialize = "s3:PutBucketWebsite")]
    PutBucketWebsiteAction,
    #[strum(serialize = "s3:DeleteBucketWebsite")]
    DeleteBucketWebsiteAction,
    #[strum(serialize = "s3:GetBucketNotification")]
    GetBucketNotificationAction,
    #[strum(serialize = "s3:GetBucketPolicy")]
    GetBucketPolicyAction,
    #[strum(serialize = "s3:GetBucketPublicAccessBlock")]
    GetBucketPublicAccessBlockAction,
    #[strum(serialize = "s3:GetBucketCors", ascii_case_insensitive)]
    GetBucketCorsAction,
    #[strum(serialize = "s3:GetBucketAcl")]
    GetBucketAclAction,
    #[strum(serialize = "s3:PutBucketAcl")]
    PutBucketAclAction,
    #[strum(serialize = "s3:GetObject")]
    GetObjectAction,
    #[strum(serialize = "s3:GetIncompleteUpload")]
    GetIncompleteUploadAction,
    #[strum(serialize = "s3:GetObjectAcl")]
    GetObjectAclAction,
    #[strum(serialize = "s3:GetObjectVersionAcl")]
    GetObjectVersionAclAction,
    #[strum(serialize = "s3:GetObjectAttributes")]
    GetObjectAttributesAction,
    #[strum(serialize = "s3:HeadBucket")]
    HeadBucketAction,
    #[strum(serialize = "s3:ListAllMyBuckets")]
    ListAllMyBucketsAction,
    #[strum(serialize = "s3:ListBucket")]
    ListBucketAction,
    #[strum(serialize = "s3:GetBucketPolicyStatus")]
    GetBucketPolicyStatusAction,
    #[strum(serialize = "s3:ListBucketVersions")]
    ListBucketVersionsAction,
    #[strum(serialize = "s3:ListBucketMultipartUploads")]
    ListBucketMultipartUploadsAction,
    #[strum(serialize = "s3:ListenNotification")]
    ListenNotificationAction,
    #[strum(serialize = "s3:ListenBucketNotification")]
    ListenBucketNotificationAction,
    #[strum(serialize = "s3:ListMultipartUploadParts")]
    ListMultipartUploadPartsAction,
    #[strum(to_string = "s3:PutBucketLifecycle", serialize = "s3:PutLifecycleConfiguration")]
    PutBucketLifecycleAction,
    #[strum(to_string = "s3:GetBucketLifecycle", serialize = "s3:GetLifecycleConfiguration")]
    GetBucketLifecycleAction,
    #[strum(serialize = "s3:PutBucketLogging")]
    PutBucketLoggingAction,
    #[strum(serialize = "s3:GetBucketLogging")]
    GetBucketLoggingAction,
    #[strum(serialize = "s3:PutBucketNotification")]
    PutBucketNotificationAction,
    #[strum(serialize = "s3:PutBucketPolicy")]
    PutBucketPolicyAction,
    #[strum(serialize = "s3:PutBucketPublicAccessBlock")]
    PutBucketPublicAccessBlockAction,
    #[strum(serialize = "s3:PutBucketCors", ascii_case_insensitive)]
    PutBucketCorsAction,
    #[strum(serialize = "s3:PutObject")]
    PutObjectAction,
    #[strum(serialize = "s3:PutObjectAcl")]
    PutObjectAclAction,
    #[strum(serialize = "s3:DeleteObjectVersion")]
    DeleteObjectVersionAction,
    #[strum(serialize = "s3:DeleteObjectVersionTagging")]
    DeleteObjectVersionTaggingAction,
    #[strum(serialize = "s3:GetObjectVersion")]
    GetObjectVersionAction,
    #[strum(serialize = "s3:GetObjectVersionAttributes")]
    GetObjectVersionAttributesAction,
    #[strum(serialize = "s3:GetObjectVersionTagging")]
    GetObjectVersionTaggingAction,
    #[strum(serialize = "s3:PutObjectVersionTagging")]
    PutObjectVersionTaggingAction,
    #[strum(serialize = "s3:BypassGovernanceRetention")]
    BypassGovernanceRetentionAction,
    #[strum(serialize = "s3:PutObjectRetention")]
    PutObjectRetentionAction,
    #[strum(serialize = "s3:GetObjectRetention")]
    GetObjectRetentionAction,
    #[strum(serialize = "s3:GetObjectLegalHold")]
    GetObjectLegalHoldAction,
    #[strum(serialize = "s3:PutObjectLegalHold")]
    PutObjectLegalHoldAction,
    #[strum(serialize = "s3:GetBucketObjectLockConfiguration")]
    GetBucketObjectLockConfigurationAction,
    #[strum(serialize = "s3:PutBucketObjectLockConfiguration")]
    PutBucketObjectLockConfigurationAction,
    #[strum(serialize = "s3:GetBucketTagging")]
    GetBucketTaggingAction,
    #[strum(serialize = "s3:PutBucketTagging")]
    PutBucketTaggingAction,
    #[strum(serialize = "s3:GetObjectTagging")]
    GetObjectTaggingAction,
    #[strum(serialize = "s3:PutObjectTagging")]
    PutObjectTaggingAction,
    #[strum(serialize = "s3:DeleteObjectTagging")]
    DeleteObjectTaggingAction,
    #[strum(to_string = "s3:PutBucketEncryption", serialize = "s3:PutEncryptionConfiguration")]
    PutBucketEncryptionAction,
    #[strum(to_string = "s3:GetBucketEncryption", serialize = "s3:GetEncryptionConfiguration")]
    GetBucketEncryptionAction,
    #[strum(serialize = "s3:PutBucketVersioning")]
    PutBucketVersioningAction,
    #[strum(serialize = "s3:GetBucketVersioning")]
    GetBucketVersioningAction,
    #[strum(serialize = "s3:GetReplicationConfiguration")]
    GetReplicationConfigurationAction,
    #[strum(serialize = "s3:PutReplicationConfiguration")]
    PutReplicationConfigurationAction,
    #[strum(serialize = "s3:ReplicateObject")]
    ReplicateObjectAction,
    #[strum(serialize = "s3:ReplicateDelete")]
    ReplicateDeleteAction,
    #[strum(serialize = "s3:ReplicateTags")]
    ReplicateTagsAction,
    #[strum(serialize = "s3:GetObjectVersionForReplication")]
    GetObjectVersionForReplicationAction,
    #[strum(serialize = "s3:RestoreObject")]
    RestoreObjectAction,
    #[strum(serialize = "s3:ResetBucketReplicationState")]
    ResetBucketReplicationStateAction,
    #[strum(serialize = "s3:PutObjectFanOut")]
    PutObjectFanOutAction,
    /// Allow non-admin users to read bucket quota configuration.
    #[strum(serialize = "s3:GetBucketQuota")]
    GetBucketQuotaAction,
}

// AdminAction - admin policy action.
#[derive(Serialize, Deserialize, Hash, PartialEq, Eq, Clone, IntoStaticStr, Debug, Copy, EnumString)]
#[serde(try_from = "&str", into = "&str")]
pub enum AdminAction {
    #[strum(serialize = "admin:Heal")]
    HealAdminAction,
    #[strum(serialize = "admin:Decommission")]
    DecommissionAdminAction,
    #[strum(serialize = "admin:Rebalance")]
    RebalanceAdminAction,
    #[strum(serialize = "admin:StorageInfo")]
    StorageInfoAdminAction,
    #[strum(serialize = "admin:Prometheus")]
    PrometheusAdminAction,
    #[strum(serialize = "admin:DataUsageInfo")]
    DataUsageInfoAdminAction,
    #[strum(serialize = "admin:ForceUnlock")]
    ForceUnlockAdminAction,
    #[strum(serialize = "admin:TopLocksInfo")]
    TopLocksAdminAction,
    #[strum(serialize = "admin:Profiling")]
    ProfilingAdminAction,
    #[strum(serialize = "admin:ServerTrace")]
    TraceAdminAction,
    #[strum(serialize = "admin:ConsoleLog")]
    ConsoleLogAdminAction,
    #[strum(serialize = "admin:ServerInfo")]
    ServerInfoAdminAction,
    #[strum(serialize = "admin:OBDInfo")]
    HealthInfoAdminAction,
    #[strum(serialize = "admin:LicenseInfo")]
    LicenseInfoAdminAction,
    #[strum(serialize = "admin:BandwidthMonitor")]
    BandwidthMonitorAction,
    #[strum(serialize = "admin:InspectData")]
    InspectDataAction,
    #[strum(serialize = "admin:ServerUpdate")]
    ServerUpdateAdminAction,
    #[strum(serialize = "admin:ServiceRestart")]
    ServiceRestartAdminAction,
    #[strum(serialize = "admin:ServiceStop")]
    ServiceStopAdminAction,
    #[strum(serialize = "admin:ServiceFreeze")]
    ServiceFreezeAdminAction,
    #[strum(serialize = "admin:ConfigUpdate")]
    ConfigUpdateAdminAction,
    #[strum(serialize = "admin:ManageOpenIDConfig")]
    ManageOpenIDConfigAdminAction,
    #[strum(serialize = "admin:TLSCertificatePublish")]
    TLSCertificatePublishAdminAction,
    #[strum(serialize = "admin:TLSCertificateStatus")]
    TLSCertificateStatusAdminAction,
    #[strum(serialize = "admin:CreateUser")]
    CreateUserAdminAction,
    #[strum(serialize = "admin:ChangeOwnPassword")]
    ChangeOwnPasswordAdminAction,
    #[strum(serialize = "admin:ManageOwnMFA")]
    ManageOwnMFAAdminAction,
    #[strum(serialize = "admin:DeleteUser")]
    DeleteUserAdminAction,
    #[strum(serialize = "admin:ListUsers")]
    ListUsersAdminAction,
    #[strum(serialize = "admin:EnableUser")]
    EnableUserAdminAction,
    #[strum(serialize = "admin:DisableUser")]
    DisableUserAdminAction,
    #[strum(serialize = "admin:GetUser")]
    GetUserAdminAction,
    #[strum(serialize = "admin:SiteReplicationAdd")]
    SiteReplicationAddAction,
    #[strum(serialize = "admin:SiteReplicationDisable")]
    SiteReplicationDisableAction,
    #[strum(serialize = "admin:SiteReplicationRemove")]
    SiteReplicationRemoveAction,
    #[strum(serialize = "admin:SiteReplicationResync")]
    SiteReplicationResyncAction,
    #[strum(serialize = "admin:SiteReplicationInfo")]
    SiteReplicationInfoAction,
    #[strum(serialize = "admin:SiteReplicationOperation")]
    SiteReplicationOperationAction,
    #[strum(serialize = "admin:CreateServiceAccount")]
    CreateServiceAccountAdminAction,
    #[strum(serialize = "admin:CreateServiceAccountForUser")]
    CreateServiceAccountForUserAdminAction,
    #[strum(serialize = "admin:UpdateServiceAccount")]
    UpdateServiceAccountAdminAction,
    #[strum(serialize = "admin:RemoveServiceAccount")]
    RemoveServiceAccountAdminAction,
    #[strum(serialize = "admin:ListServiceAccounts")]
    ListServiceAccountsAdminAction,
    #[strum(serialize = "admin:ListTemporaryAccounts")]
    ListTemporaryAccountsAdminAction,
    #[strum(serialize = "admin:AddUserToGroup")]
    AddUserToGroupAdminAction,
    #[strum(serialize = "admin:RemoveUserFromGroup")]
    RemoveUserFromGroupAdminAction,
    #[strum(serialize = "admin:GetGroup")]
    GetGroupAdminAction,
    #[strum(serialize = "admin:ListGroups")]
    ListGroupsAdminAction,
    #[strum(serialize = "admin:EnableGroup")]
    EnableGroupAdminAction,
    #[strum(serialize = "admin:DisableGroup")]
    DisableGroupAdminAction,
    #[strum(serialize = "admin:CreatePolicy")]
    CreatePolicyAdminAction,
    #[strum(serialize = "admin:DeletePolicy")]
    DeletePolicyAdminAction,
    #[strum(serialize = "admin:GetPolicy")]
    GetPolicyAdminAction,
    #[strum(serialize = "admin:AttachUserOrGroupPolicy")]
    AttachPolicyAdminAction,
    #[strum(serialize = "admin:UpdatePolicyAssociation")]
    UpdatePolicyAssociationAction,
    #[strum(serialize = "admin:ListUserPolicies")]
    ListUserPoliciesAdminAction,
    #[strum(serialize = "admin:SetBucketQuota")]
    SetBucketQuotaAdminAction,
    #[strum(serialize = "admin:SetBucketTarget")]
    SetBucketTargetAction,
    #[strum(serialize = "admin:GetBucketTarget")]
    GetBucketTargetAction,
    /// Configure, validate or clear a bucket's on-demand migration source.
    #[strum(serialize = "admin:SetBucketOnDemandMigration")]
    SetBucketOnDemandMigrationAction,
    /// Read a bucket's on-demand migration configuration and status.
    #[strum(serialize = "admin:GetBucketOnDemandMigration")]
    GetBucketOnDemandMigrationAction,
    #[strum(serialize = "admin:GetMetrics")]
    GetMetricsAction,
    #[strum(serialize = "admin:ReplicationDiff")]
    ReplicationDiff,
    #[strum(serialize = "admin:RepairReplicationMetadata")]
    RepairReplicationMetadata,
    #[strum(serialize = "admin:GetReplicationMetrics")]
    GetReplicationMetricsAction,
    #[strum(serialize = "admin:ImportBucketMetadata")]
    ImportBucketMetadataAction,
    #[strum(serialize = "admin:ExportBucketMetadata")]
    ExportBucketMetadataAction,
    /// Reconcile metadata left after an operator removed all physical bucket volumes.
    #[strum(serialize = "admin:RecoverOrphanedBucket")]
    RecoverOrphanedBucketAction,
    #[strum(serialize = "admin:GetTableCatalog")]
    GetTableCatalogAction,
    #[strum(serialize = "admin:MigrateTableCatalog")]
    MigrateTableCatalogAction,
    #[strum(serialize = "admin:GetTableBucket")]
    GetTableBucketAction,
    #[strum(serialize = "admin:SetTableBucket")]
    SetTableBucketAction,
    #[strum(serialize = "admin:GetTableNamespace")]
    GetTableNamespaceAction,
    #[strum(serialize = "admin:SetTableNamespace")]
    SetTableNamespaceAction,
    #[strum(serialize = "admin:UpdateTableNamespaceProperties")]
    UpdateTableNamespacePropertiesAction,
    #[strum(serialize = "admin:DeleteTableNamespace")]
    DeleteTableNamespaceAction,
    #[strum(serialize = "admin:GetTable")]
    GetTableAction,
    #[strum(serialize = "admin:SetTable")]
    SetTableAction,
    #[strum(serialize = "admin:CreateTable")]
    CreateTableAction,
    #[strum(serialize = "admin:ClaimTableLocation")]
    ClaimTableLocationAction,
    #[strum(serialize = "admin:RegisterTable")]
    RegisterTableAction,
    #[strum(serialize = "admin:CommitTable")]
    CommitTableAction,
    #[strum(serialize = "admin:DeleteTable")]
    DeleteTableAction,
    #[strum(serialize = "admin:GetTableLifecycle")]
    GetTableLifecycleAction,
    #[strum(serialize = "admin:SetTableLifecycle")]
    SetTableLifecycleAction,
    #[strum(serialize = "admin:CreatePluginDelegation")]
    CreatePluginDelegationAction,
    #[strum(serialize = "admin:IssuePluginAttempt")]
    IssuePluginAttemptAction,
    #[strum(serialize = "admin:SubmitPluginJob")]
    SubmitPluginJobAction,
    #[strum(serialize = "admin:GetPluginRun")]
    GetPluginRunAction,
    #[strum(serialize = "admin:CancelPluginRun")]
    CancelPluginRunAction,
    #[strum(serialize = "admin:ListPluginRuns")]
    ListPluginRunsAction,
    #[strum(serialize = "admin:ReplayPluginRun")]
    ReplayPluginRunAction,
    #[strum(serialize = "admin:GetPluginDelegation")]
    GetPluginDelegationAction,
    #[strum(serialize = "admin:RevokePluginDelegation")]
    RevokePluginDelegationAction,
    #[strum(serialize = "admin:GetTableCredentials")]
    GetTableCredentialsAction,
    #[strum(serialize = "admin:RunTableMaintenance")]
    RunTableMaintenanceAction,
    #[strum(serialize = "admin:GetTableMetadataLocation")]
    GetTableMetadataLocationAction,
    #[strum(serialize = "admin:SetTableMetadataLocation")]
    SetTableMetadataLocationAction,
    #[strum(serialize = "admin:GetTableMetadata")]
    GetTableMetadataAction,
    #[strum(serialize = "admin:SetTableMetadata")]
    SetTableMetadataAction,
    #[strum(serialize = "admin:SetTier")]
    SetTierAction,
    #[strum(serialize = "admin:ListTier")]
    ListTierAction,
    #[strum(serialize = "admin:ExportIAM")]
    ExportIAMAction,
    #[strum(serialize = "admin:ImportIAM")]
    ImportIAMAction,
    #[strum(serialize = "admin:ListBatchJobs")]
    ListBatchJobsAction,
    #[strum(serialize = "admin:DescribeBatchJob")]
    DescribeBatchJobAction,
    #[strum(serialize = "admin:StartBatchJob")]
    StartBatchJobAction,
    #[strum(serialize = "admin:CancelBatchJob")]
    CancelBatchJobAction,
    #[strum(serialize = "admin:*")]
    AllAdminActions,
}

impl AdminAction {
    pub(crate) fn is_resource_scoped(&self) -> bool {
        self.is_table_resource_scoped()
            || matches!(
                self,
                AdminAction::SetBucketQuotaAdminAction
                    | AdminAction::SetBucketTargetAction
                    | AdminAction::GetBucketTargetAction
                    | AdminAction::InspectDataAction
                    | AdminAction::SetBucketOnDemandMigrationAction
                    | AdminAction::GetBucketOnDemandMigrationAction
                    | AdminAction::ReplicationDiff
                    | AdminAction::RepairReplicationMetadata
                    | AdminAction::GetReplicationMetricsAction
                    | AdminAction::ImportBucketMetadataAction
                    | AdminAction::ExportBucketMetadataAction
                    | AdminAction::RecoverOrphanedBucketAction
                    | AdminAction::ConfigUpdateAdminAction
                    | AdminAction::DescribeBatchJobAction
                    | AdminAction::StartBatchJobAction
                    | AdminAction::CancelBatchJobAction
                    | AdminAction::ListBatchJobsAction
                    | AdminAction::ForceUnlockAdminAction
                    | AdminAction::HealAdminAction
                    | AdminAction::SetTierAction
                    | AdminAction::ListTierAction
            )
    }

    pub(crate) fn is_table_resource_scoped(&self) -> bool {
        matches!(
            self,
            AdminAction::GetTableCatalogAction
                | AdminAction::GetTableBucketAction
                | AdminAction::SetTableBucketAction
                | AdminAction::MigrateTableCatalogAction
                | AdminAction::GetTableNamespaceAction
                | AdminAction::SetTableNamespaceAction
                | AdminAction::UpdateTableNamespacePropertiesAction
                | AdminAction::DeleteTableNamespaceAction
                | AdminAction::GetTableAction
                | AdminAction::SetTableAction
                | AdminAction::CreateTableAction
                | AdminAction::ClaimTableLocationAction
                | AdminAction::RegisterTableAction
                | AdminAction::CommitTableAction
                | AdminAction::DeleteTableAction
                | AdminAction::GetTableLifecycleAction
                | AdminAction::SetTableLifecycleAction
                | AdminAction::GetTableCredentialsAction
                | AdminAction::RunTableMaintenanceAction
                | AdminAction::GetTableMetadataLocationAction
                | AdminAction::SetTableMetadataLocationAction
                | AdminAction::GetTableMetadataAction
                | AdminAction::SetTableMetadataAction
        )
    }

    /// Whether the admin action is admitted for use in policy.
    pub fn is_valid(&self) -> bool {
        // Require an explicit admission decision when adding an action.
        match self {
            AdminAction::HealAdminAction
            | AdminAction::DecommissionAdminAction
            | AdminAction::RebalanceAdminAction
            | AdminAction::StorageInfoAdminAction
            | AdminAction::PrometheusAdminAction
            | AdminAction::DataUsageInfoAdminAction
            | AdminAction::ForceUnlockAdminAction
            | AdminAction::TopLocksAdminAction
            | AdminAction::ProfilingAdminAction
            | AdminAction::TraceAdminAction
            | AdminAction::ConsoleLogAdminAction
            | AdminAction::ServerInfoAdminAction
            | AdminAction::HealthInfoAdminAction
            | AdminAction::LicenseInfoAdminAction
            | AdminAction::BandwidthMonitorAction
            | AdminAction::InspectDataAction
            | AdminAction::ServerUpdateAdminAction
            | AdminAction::ServiceRestartAdminAction
            | AdminAction::ServiceStopAdminAction
            | AdminAction::ServiceFreezeAdminAction
            | AdminAction::ConfigUpdateAdminAction
            | AdminAction::ManageOpenIDConfigAdminAction
            | AdminAction::TLSCertificatePublishAdminAction
            | AdminAction::TLSCertificateStatusAdminAction
            | AdminAction::CreateUserAdminAction
            | AdminAction::ChangeOwnPasswordAdminAction
            | AdminAction::ManageOwnMFAAdminAction
            | AdminAction::DeleteUserAdminAction
            | AdminAction::ListUsersAdminAction
            | AdminAction::EnableUserAdminAction
            | AdminAction::DisableUserAdminAction
            | AdminAction::GetUserAdminAction
            | AdminAction::SiteReplicationAddAction
            | AdminAction::SiteReplicationDisableAction
            | AdminAction::SiteReplicationRemoveAction
            | AdminAction::SiteReplicationResyncAction
            | AdminAction::SiteReplicationInfoAction
            | AdminAction::SiteReplicationOperationAction
            | AdminAction::CreateServiceAccountAdminAction
            | AdminAction::CreateServiceAccountForUserAdminAction
            | AdminAction::UpdateServiceAccountAdminAction
            | AdminAction::RemoveServiceAccountAdminAction
            | AdminAction::ListServiceAccountsAdminAction
            | AdminAction::ListTemporaryAccountsAdminAction
            | AdminAction::AddUserToGroupAdminAction
            | AdminAction::RemoveUserFromGroupAdminAction
            | AdminAction::GetGroupAdminAction
            | AdminAction::ListGroupsAdminAction
            | AdminAction::EnableGroupAdminAction
            | AdminAction::DisableGroupAdminAction
            | AdminAction::CreatePolicyAdminAction
            | AdminAction::DeletePolicyAdminAction
            | AdminAction::GetPolicyAdminAction
            | AdminAction::AttachPolicyAdminAction
            | AdminAction::UpdatePolicyAssociationAction
            | AdminAction::ListUserPoliciesAdminAction
            | AdminAction::SetBucketQuotaAdminAction
            | AdminAction::SetBucketTargetAction
            | AdminAction::GetBucketTargetAction
            | AdminAction::SetBucketOnDemandMigrationAction
            | AdminAction::GetBucketOnDemandMigrationAction
            | AdminAction::GetMetricsAction
            | AdminAction::ReplicationDiff
            | AdminAction::RepairReplicationMetadata
            | AdminAction::GetReplicationMetricsAction
            | AdminAction::ImportBucketMetadataAction
            | AdminAction::ExportBucketMetadataAction
            | AdminAction::RecoverOrphanedBucketAction
            | AdminAction::GetTableCatalogAction
            | AdminAction::MigrateTableCatalogAction
            | AdminAction::GetTableBucketAction
            | AdminAction::SetTableBucketAction
            | AdminAction::GetTableNamespaceAction
            | AdminAction::SetTableNamespaceAction
            | AdminAction::UpdateTableNamespacePropertiesAction
            | AdminAction::DeleteTableNamespaceAction
            | AdminAction::GetTableAction
            | AdminAction::SetTableAction
            | AdminAction::CreateTableAction
            | AdminAction::ClaimTableLocationAction
            | AdminAction::RegisterTableAction
            | AdminAction::CommitTableAction
            | AdminAction::DeleteTableAction
            | AdminAction::GetTableLifecycleAction
            | AdminAction::SetTableLifecycleAction
            | AdminAction::GetTableCredentialsAction
            | AdminAction::IssuePluginAttemptAction
            | AdminAction::SubmitPluginJobAction
            | AdminAction::GetPluginRunAction
            | AdminAction::CancelPluginRunAction
            | AdminAction::ListPluginRunsAction
            | AdminAction::ReplayPluginRunAction
            | AdminAction::GetPluginDelegationAction
            | AdminAction::CreatePluginDelegationAction
            | AdminAction::RevokePluginDelegationAction
            | AdminAction::RunTableMaintenanceAction
            | AdminAction::GetTableMetadataLocationAction
            | AdminAction::SetTableMetadataLocationAction
            | AdminAction::GetTableMetadataAction
            | AdminAction::SetTableMetadataAction
            | AdminAction::SetTierAction
            | AdminAction::ListTierAction
            | AdminAction::ExportIAMAction
            | AdminAction::ImportIAMAction
            | AdminAction::ListBatchJobsAction
            | AdminAction::DescribeBatchJobAction
            | AdminAction::StartBatchJobAction
            | AdminAction::CancelBatchJobAction
            | AdminAction::AllAdminActions => true,
        }
    }
}

#[derive(Serialize, Deserialize, Hash, PartialEq, Eq, Clone, IntoStaticStr, Debug, Copy, EnumString)]
#[serde(try_from = "&str", into = "&str")]
pub enum StsAction {
    #[strum(serialize = "sts:*")]
    AllActions,
    #[strum(serialize = "sts:AssumeRole")]
    AssumeRoleAction,
}

#[derive(Serialize, Deserialize, Hash, PartialEq, Eq, Clone, IntoStaticStr, Debug, Copy, EnumString)]
#[serde(try_from = "&str", into = "&str")]
pub enum KmsAction {
    #[strum(serialize = "kms:*")]
    AllActions,
    #[strum(serialize = "kms:Configure")]
    ConfigureAction,
    #[strum(serialize = "kms:ServiceControl")]
    ServiceControlAction,
    #[strum(serialize = "kms:ClearCache")]
    ClearCacheAction,
    #[strum(serialize = "kms:GenerateDataKey")]
    GenerateDataKeyAction,
    #[strum(serialize = "kms:DeleteKey")]
    DeleteKeyAction,
    #[strum(serialize = "kms:EnableKey")]
    EnableKeyAction,
    #[strum(serialize = "kms:DisableKey")]
    DisableKeyAction,
    #[strum(serialize = "kms:RotateKey")]
    RotateKeyAction,
    #[strum(serialize = "kms:UpdateKeyDescription")]
    UpdateKeyDescriptionAction,
    #[strum(serialize = "kms:TagResource")]
    TagResourceAction,
    #[strum(serialize = "kms:UntagResource")]
    UntagResourceAction,
    #[strum(serialize = "kms:ListKeys")]
    ListKeysAction,
    #[strum(serialize = "kms:DescribeKey")]
    DescribeKeyAction,
    #[strum(serialize = "kms:Decrypt")]
    DecryptAction,
    /// Export a KMS backup bundle. Separate from every key action because a
    /// bundle carries the material of every key at once.
    #[strum(serialize = "kms:Backup")]
    BackupAction,
    /// Preflight or execute a KMS restore.
    #[strum(serialize = "kms:Restore")]
    RestoreAction,
    /// Run the bulk rekey sweep that rewraps stored object DEK envelopes onto
    /// current master key versions. Cluster-scoped: it walks and rewrites
    /// object metadata across buckets, so it is never conferred by a per-key
    /// role template.
    #[strum(serialize = "kms:Rekey")]
    RekeyAction,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn express_inventory_and_metrics_accept_aws_action_names_and_preserve_existing_policies() {
        for op in ["Get", "Put"] {
            for feature in ["Inventory", "Metrics"] {
                let aws = format!("s3express:{op}{feature}Configuration");
                let original = format!("s3express:{op}Bucket{feature}Configuration");
                let parsed = Action::try_from(aws.as_str()).expect("AWS action");
                assert_eq!(parsed, Action::try_from(original.as_str()).expect("original action"));
                assert_eq!(serde_json::to_value(parsed).expect("serialize action"), original);
            }
        }
    }

    #[test]
    fn bucket_cors_actions_accept_mixed_case_and_serialize_for_older_readers() {
        for (canonical, expected) in [
            ("s3:GetBucketCors", S3Action::GetBucketCorsAction),
            ("s3:PutBucketCors", S3Action::PutBucketCorsAction),
            ("s3:DeleteBucketCors", S3Action::DeleteBucketCorsAction),
        ] {
            let mut input = canonical.as_bytes().to_vec();
            let letters = input.iter().filter(|byte| byte.is_ascii_alphabetic()).count();
            // One bit per letter, including the service prefix.
            for mask in 0..(1usize << letters) {
                for (bit, byte) in input.iter_mut().filter(|byte| byte.is_ascii_alphabetic()).enumerate() {
                    if mask & (1 << bit) == 0 {
                        byte.make_ascii_lowercase();
                    } else {
                        byte.make_ascii_uppercase();
                    }
                }
                let spelling = std::str::from_utf8(&input).expect("ASCII action name");
                let action = Action::try_from(spelling).unwrap_or_else(|err| panic!("invalid CORS spelling {spelling}: {err}"));
                assert_eq!(action, Action::S3Action(expected), "{spelling}");
                assert_eq!(serde_json::to_value(action).expect("serialize action"), canonical);
            }
        }
    }

    #[test]
    fn ghsa_67gh_bucket_website_accelerate_and_request_payment_actions_round_trip() {
        let canonical = [
            ("s3:GetBucketAccelerateConfiguration", S3Action::GetBucketAccelerateConfigurationAction),
            ("s3:PutBucketAccelerateConfiguration", S3Action::PutBucketAccelerateConfigurationAction),
            ("s3:GetBucketRequestPayment", S3Action::GetBucketRequestPaymentAction),
            ("s3:PutBucketRequestPayment", S3Action::PutBucketRequestPaymentAction),
            ("s3:GetBucketWebsite", S3Action::GetBucketWebsiteAction),
            ("s3:PutBucketWebsite", S3Action::PutBucketWebsiteAction),
            ("s3:DeleteBucketWebsite", S3Action::DeleteBucketWebsiteAction),
        ];
        for (name, expected) in canonical {
            let action = Action::try_from(name).unwrap_or_else(|err| panic!("parse {name}: {err}"));
            assert_eq!(action, Action::S3Action(expected), "{name}");
            assert_eq!(serde_json::to_value(action).expect("serialize action"), name);
        }

        for (aws_alias, expected, canonical_name) in [
            (
                "s3:GetAccelerateConfiguration",
                S3Action::GetBucketAccelerateConfigurationAction,
                "s3:GetBucketAccelerateConfiguration",
            ),
            (
                "s3:PutAccelerateConfiguration",
                S3Action::PutBucketAccelerateConfigurationAction,
                "s3:PutBucketAccelerateConfiguration",
            ),
        ] {
            let action = Action::try_from(aws_alias).unwrap_or_else(|err| panic!("parse {aws_alias}: {err}"));
            assert_eq!(action, Action::S3Action(expected), "{aws_alias}");
            assert_eq!(serde_json::to_value(action).expect("serialize alias"), canonical_name);
        }

        let s3_wildcard = Action::S3Action(S3Action::AllActions);
        let star = Action::All;
        let policy_actions = [
            Action::S3Action(S3Action::GetBucketPolicyAction),
            Action::S3Action(S3Action::PutBucketPolicyAction),
            Action::S3Action(S3Action::DeleteBucketPolicyAction),
        ];
        for (_, subresource) in canonical {
            let target = Action::S3Action(subresource);
            assert!(s3_wildcard.is_match(&target));
            assert!(s3_wildcard.is_match_for_effect(&target, true));
            assert!(star.is_match(&target));
            assert!(star.is_match_for_effect(&target, true));
            for policy_action in policy_actions {
                assert!(!policy_action.is_match(&target));
                assert!(!policy_action.is_match_for_effect(&target, true));
                assert!(!target.is_match(&policy_action));
            }
            for (_, other) in canonical {
                assert_eq!(Action::S3Action(other).is_match(&target), other == subresource);
            }
        }
    }

    #[test]
    fn bucket_cors_aliases_keep_unrelated_actions_strict() {
        for invalid in [
            "s3:putbucketcorsRules",
            "s3:DeleteBucketCORSRules",
            "s3:GetBucketCors ",
            "iam:PutBucketCors",
            "S3:PUTOBJECT",
        ] {
            assert!(Action::try_from(invalid).is_err(), "unexpected action {invalid}");
        }
    }

    #[test]
    fn blanket_s3_wildcard_does_not_grant_force_delete() {
        let wildcard = Action::try_from("s3:*").expect("s3:* parses");
        let star = Action::try_from("*").expect("* parses");
        let force_bucket = Action::try_from("s3:ForceDeleteBucket").expect("force bucket action parses");
        let force_object = Action::try_from("s3:ForceDeleteObject").expect("force object action parses");
        let delete_object = Action::try_from("s3:DeleteObject").expect("delete object parses");

        assert!(!wildcard.is_match(&force_bucket));
        assert!(!wildcard.is_match(&force_object));
        assert!(!star.is_match(&force_bucket));
        assert!(!star.is_match(&force_object));
        assert!(wildcard.is_match(&delete_object));
        assert!(wildcard.is_match_for_effect(&force_bucket, true));
        assert!(wildcard.is_match_for_effect(&force_object, true));
        assert!(force_bucket.is_match(&force_bucket));
        assert!(force_object.is_match(&force_object));
        assert!(!force_bucket.is_match(&force_object));
    }

    #[test]
    fn test_action_wildcard_parsing() {
        // Preserve the bare wildcard through serialization.
        let action = Action::try_from("*").expect("Should parse wildcard");
        assert!(matches!(action, Action::All));
        assert_eq!(serde_json::to_string(&action).expect("serialize wildcard"), r#""*""#);
    }

    #[test]
    fn test_sts_action_parsing() {
        let action = Action::try_from("sts:AssumeRole").expect("Should parse STS AssumeRole action");
        assert!(matches!(action, Action::StsAction(StsAction::AssumeRoleAction)));

        let wildcard = Action::try_from("sts:*").expect("Should parse STS wildcard action");
        assert!(matches!(wildcard, Action::StsAction(StsAction::AllActions)));
        assert!(wildcard.is_match(&action));
    }

    #[test]
    fn test_kms_action_taxonomy_parses_and_serializes() {
        for (raw, expected) in [
            ("kms:Configure", KmsAction::ConfigureAction),
            ("kms:ServiceControl", KmsAction::ServiceControlAction),
            ("kms:ClearCache", KmsAction::ClearCacheAction),
            ("kms:GenerateDataKey", KmsAction::GenerateDataKeyAction),
            ("kms:DeleteKey", KmsAction::DeleteKeyAction),
            ("kms:EnableKey", KmsAction::EnableKeyAction),
            ("kms:DisableKey", KmsAction::DisableKeyAction),
            ("kms:RotateKey", KmsAction::RotateKeyAction),
            ("kms:UpdateKeyDescription", KmsAction::UpdateKeyDescriptionAction),
            ("kms:TagResource", KmsAction::TagResourceAction),
            ("kms:UntagResource", KmsAction::UntagResourceAction),
            ("kms:ListKeys", KmsAction::ListKeysAction),
            ("kms:DescribeKey", KmsAction::DescribeKeyAction),
            ("kms:Decrypt", KmsAction::DecryptAction),
            ("kms:Backup", KmsAction::BackupAction),
            ("kms:Restore", KmsAction::RestoreAction),
            ("kms:Rekey", KmsAction::RekeyAction),
        ] {
            let action = Action::try_from(raw).expect("Should parse KMS action");
            assert_eq!(action, Action::KmsAction(expected));
            assert_eq!(<&str>::from(&action), raw);
        }
    }

    #[test]
    fn test_legacy_kms_admin_actions_are_rejected() {
        for raw in ["admin:KMSCreateKey", "admin:KMSKeyStatus"] {
            assert!(Action::try_from(raw).is_err(), "{raw} should not parse as a policy action");
        }
    }

    #[test]
    fn test_kms_wildcard_matches_dedicated_actions() {
        let wildcard = Action::try_from("kms:*").expect("Should parse KMS wildcard action");
        let action = Action::try_from("kms:GenerateDataKey").expect("Should parse GenerateDataKey action");

        assert!(matches!(wildcard, Action::KmsAction(KmsAction::AllActions)));
        assert!(wildcard.is_match(&action));
    }

    #[test]
    fn test_actionset_serialize_single_element() {
        // Single element should serialize as array for S3 specification compliance
        let actionset = ActionSet(vec![Action::S3Action(S3Action::GetObjectAction)]);

        let json = serde_json::to_string(&actionset).expect("Should serialize");
        let parsed: serde_json::Value = serde_json::from_str(&json).expect("Should parse");
        assert!(parsed.is_array(), "Should serialize as array");
        let arr = parsed.as_array().expect("Should be array");
        assert_eq!(arr.len(), 1);
        assert_eq!(arr[0].as_str().unwrap(), "s3:GetObject");
    }

    #[test]
    fn test_actionset_serialize_multiple_elements() {
        // Multiple elements should serialize as array
        let actionset = ActionSet(vec![
            Action::S3Action(S3Action::GetObjectAction),
            Action::S3Action(S3Action::PutObjectAction),
        ]);

        let json = serde_json::to_string(&actionset).expect("Should serialize");
        let parsed: serde_json::Value = serde_json::from_str(&json).expect("Should parse");
        assert!(parsed.is_array());
        let arr = parsed.as_array().expect("Should be array");
        assert_eq!(arr.len(), 2);
    }

    #[test]
    fn test_actionset_wildcard_serialization() {
        for wildcard in ["*", "s3:*"] {
            let actionset = ActionSet(vec![Action::try_from(wildcard).expect("parse wildcard")]);
            let json = serde_json::to_string(&actionset).expect("serialize action set");
            assert_eq!(json, format!(r#"["{wildcard}"]"#));
            let round_trip: ActionSet = serde_json::from_str(&json).expect("deserialize action set");
            assert_eq!(round_trip, actionset);
        }
    }

    #[test]
    fn ghsa_cfg2_get_object_version_does_not_match_get_object() {
        let get_object = Action::S3Action(S3Action::GetObjectAction);
        let get_object_version = Action::S3Action(S3Action::GetObjectVersionAction);
        let version_only = ActionSet(vec![get_object_version]);

        assert!(
            !version_only.is_match_for_effect(&get_object, false),
            "s3:GetObjectVersion must not authorize a current-object read"
        );
        assert!(
            !version_only.is_match_for_effect(&get_object, true),
            "s3:GetObjectVersion must not deny a current-object read"
        );
        assert!(
            version_only.is_match_for_effect(&get_object_version, false),
            "s3:GetObjectVersion must still authorize an explicit version read"
        );
        assert!(
            version_only.is_match_for_effect(&get_object_version, true),
            "s3:GetObjectVersion must still deny an explicit version read"
        );

        let both = ActionSet(vec![get_object_version, get_object]);
        assert!(both.is_match_for_effect(&get_object, false));
        assert!(both.is_match_for_effect(&get_object_version, false));
    }

    #[test]
    fn get_object_version_acl_is_distinct_from_get_object_acl() {
        let current = Action::S3Action(S3Action::GetObjectAclAction);
        let version = Action::S3Action(S3Action::GetObjectVersionAclAction);
        let name: &str = (&version).into();
        assert_eq!(name, "s3:GetObjectVersionAcl");
        assert_eq!(Action::try_from("s3:GetObjectVersionAcl").expect("parse versioned ACL action"), version);

        let version_only = ActionSet(vec![version]);
        assert!(
            !version_only.is_match_for_effect(&current, false),
            "GetObjectVersionAcl must not allow GetObjectAcl"
        );
        assert!(
            !version_only.is_match_for_effect(&current, true),
            "GetObjectVersionAcl must not deny GetObjectAcl"
        );
        assert!(version_only.is_match_for_effect(&version, false));
        assert!(version_only.is_match_for_effect(&version, true));

        let current_only = ActionSet(vec![current]);
        assert!(
            !current_only.is_match_for_effect(&version, false),
            "GetObjectAcl must not allow GetObjectVersionAcl"
        );
        assert!(
            !current_only.is_match_for_effect(&version, true),
            "GetObjectAcl must not deny GetObjectVersionAcl"
        );
        assert!(current_only.is_match_for_effect(&current, false));
    }

    #[test]
    fn plugin_delegation_actions_are_explicit_and_unscoped() {
        for (name, expected) in [
            ("admin:GetPluginDelegation", AdminAction::GetPluginDelegationAction),
            ("admin:CreatePluginDelegation", AdminAction::CreatePluginDelegationAction),
            ("admin:RevokePluginDelegation", AdminAction::RevokePluginDelegationAction),
            ("admin:SubmitPluginJob", AdminAction::SubmitPluginJobAction),
            ("admin:GetPluginRun", AdminAction::GetPluginRunAction),
            ("admin:CancelPluginRun", AdminAction::CancelPluginRunAction),
            ("admin:ListPluginRuns", AdminAction::ListPluginRunsAction),
            ("admin:ReplayPluginRun", AdminAction::ReplayPluginRunAction),
        ] {
            assert_eq!(AdminAction::try_from(name).unwrap(), expected);
            assert!(expected.is_valid());
            assert!(!expected.is_table_resource_scoped());
        }
        assert_eq!(
            AdminAction::try_from("admin:IssuePluginAttempt").unwrap(),
            AdminAction::IssuePluginAttemptAction
        );
        assert!(AdminAction::IssuePluginAttemptAction.is_valid());
        assert!(AdminAction::SubmitPluginJobAction.is_valid());
        assert!(AdminAction::GetPluginRunAction.is_valid());
        assert!(AdminAction::CancelPluginRunAction.is_valid());
        assert!(AdminAction::ListPluginRunsAction.is_valid());
        assert!(AdminAction::ReplayPluginRunAction.is_valid());
        assert!(AdminAction::try_from("admin:IssuePluginCredentials").is_err());
    }

    #[test]
    fn test_get_replication_metrics_admin_action_is_valid() {
        assert!(AdminAction::GetReplicationMetricsAction.is_valid());
    }

    #[test]
    fn repair_replication_metadata_is_a_valid_admin_action() {
        let name = "admin:RepairReplicationMetadata";
        let repair = Action::try_from(name).expect("parse replica repair action");
        assert!(matches!(
            repair,
            Action::AdminAction(action @ AdminAction::RepairReplicationMetadata) if action.is_valid()
        ));
        assert_eq!(serde_json::to_string(&repair).expect("serialize repair action"), format!("\"{name}\""));
        assert!(!Action::AdminAction(AdminAction::ReplicationDiff).is_match(&repair));
    }

    #[test]
    fn test_get_metrics_admin_action_is_valid() {
        assert!(AdminAction::GetMetricsAction.is_valid());
    }

    #[test]
    fn orphaned_bucket_recovery_admin_action_is_valid() {
        let action = AdminAction::try_from("admin:RecoverOrphanedBucket").expect("parse recovery action");
        assert_eq!(action, AdminAction::RecoverOrphanedBucketAction);
        assert!(action.is_valid());
        assert_eq!(<&str>::from(action), "admin:RecoverOrphanedBucket");
    }

    #[test]
    fn test_bucket_on_demand_migration_admin_actions_are_valid() {
        let set_action = AdminAction::try_from("admin:SetBucketOnDemandMigration").expect("parse set action");
        let get_action = AdminAction::try_from("admin:GetBucketOnDemandMigration").expect("parse get action");

        assert_eq!(set_action, AdminAction::SetBucketOnDemandMigrationAction);
        assert_eq!(get_action, AdminAction::GetBucketOnDemandMigrationAction);
        assert!(set_action.is_valid());
        assert!(get_action.is_valid());
        assert_eq!(<&str>::from(set_action), "admin:SetBucketOnDemandMigration");
        assert_eq!(<&str>::from(get_action), "admin:GetBucketOnDemandMigration");

        // `admin:*` must cover the new actions without a per-action listing,
        // while a read-only grant must not confer the write action.
        let all_admin = Action::AdminAction(AdminAction::AllAdminActions);
        assert!(all_admin.is_match(&Action::AdminAction(set_action)));
        assert!(all_admin.is_match(&Action::AdminAction(get_action)));
        assert!(!Action::AdminAction(get_action).is_match(&Action::AdminAction(set_action)));
    }

    #[test]
    fn oidc_config_action_is_separate_from_general_config_writes() {
        let oidc = Action::try_from("admin:ManageOpenIDConfig").expect("parse OIDC management permission");
        assert!(!Action::AdminAction(AdminAction::ConfigUpdateAdminAction).is_match(&oidc));
        assert!(Action::AdminAction(AdminAction::AllAdminActions).is_match(&oidc));
        assert!(AdminAction::ManageOpenIDConfigAdminAction.is_valid());
    }

    #[test]
    fn tls_certificate_actions_preserve_least_privilege() {
        let publish = Action::try_from("admin:TLSCertificatePublish").expect("parse certificate publish action");
        let status = Action::try_from("admin:TLSCertificateStatus").expect("parse certificate status action");
        for (action, name) in [
            (&publish, "admin:TLSCertificatePublish"),
            (&status, "admin:TLSCertificateStatus"),
        ] {
            let Action::AdminAction(admin_action) = action else {
                panic!("certificate policy must use an admin action");
            };
            assert!(admin_action.is_valid());
            assert_eq!(serde_json::to_string(action).expect("serialize action"), format!("\"{name}\""));
        }
        assert!(!status.is_match(&publish));
        assert!(!publish.is_match(&status));
        let config = Action::AdminAction(AdminAction::ConfigUpdateAdminAction);
        let server_info = Action::AdminAction(AdminAction::ServerInfoAdminAction);
        assert!(!config.is_match(&publish));
        assert!(!server_info.is_match(&publish));
        let admin = Action::AdminAction(AdminAction::AllAdminActions);
        assert!(admin.is_match(&publish));
        assert!(admin.is_match(&status));
        let s3 = Action::try_from("s3:*").expect("parse S3 wildcard");
        assert!(!s3.is_match(&publish));
        assert!(!s3.is_match(&status));
    }

    #[test]
    fn test_table_catalog_admin_action_is_valid() {
        let get_action = AdminAction::try_from("admin:GetTableCatalog").expect("Should parse GetTableCatalog action");
        let migrate_action = AdminAction::try_from("admin:MigrateTableCatalog").expect("Should parse MigrateTableCatalog action");

        assert_eq!(get_action, AdminAction::GetTableCatalogAction);
        assert_eq!(migrate_action, AdminAction::MigrateTableCatalogAction);
        assert!(get_action.is_valid());
        assert!(migrate_action.is_valid());
        assert!(get_action.is_table_resource_scoped());
        assert!(get_action.is_resource_scoped());
        assert!(migrate_action.is_table_resource_scoped());
    }

    #[test]
    fn test_table_bucket_admin_actions_are_valid() {
        let get_action = AdminAction::try_from("admin:GetTableBucket").expect("Should parse GetTableBucket action");
        let set_action = AdminAction::try_from("admin:SetTableBucket").expect("Should parse SetTableBucket action");

        assert_eq!(get_action, AdminAction::GetTableBucketAction);
        assert_eq!(set_action, AdminAction::SetTableBucketAction);
        assert!(get_action.is_valid());
        assert!(set_action.is_valid());
    }

    #[test]
    fn test_table_namespace_admin_actions_are_valid() {
        let get_action = AdminAction::try_from("admin:GetTableNamespace").expect("Should parse GetTableNamespace action");
        let set_action = AdminAction::try_from("admin:SetTableNamespace").expect("Should parse SetTableNamespace action");
        let update_properties_action = AdminAction::try_from("admin:UpdateTableNamespaceProperties")
            .expect("Should parse UpdateTableNamespaceProperties action");
        let delete_action =
            AdminAction::try_from("admin:DeleteTableNamespace").expect("Should parse DeleteTableNamespace action");

        assert_eq!(get_action, AdminAction::GetTableNamespaceAction);
        assert_eq!(set_action, AdminAction::SetTableNamespaceAction);
        assert_eq!(update_properties_action, AdminAction::UpdateTableNamespacePropertiesAction);
        assert_eq!(delete_action, AdminAction::DeleteTableNamespaceAction);
        assert!(get_action.is_valid());
        assert!(set_action.is_valid());
        assert!(update_properties_action.is_valid());
        assert!(delete_action.is_valid());
    }

    #[test]
    fn test_table_admin_actions_are_valid() {
        let get_action = AdminAction::try_from("admin:GetTable").expect("Should parse GetTable action");
        let set_action = AdminAction::try_from("admin:SetTable").expect("Should parse SetTable action");
        let create_action = AdminAction::try_from("admin:CreateTable").expect("Should parse CreateTable action");
        let register_action = AdminAction::try_from("admin:RegisterTable").expect("Should parse RegisterTable action");
        let commit_action = AdminAction::try_from("admin:CommitTable").expect("Should parse CommitTable action");
        let delete_action = AdminAction::try_from("admin:DeleteTable").expect("Should parse DeleteTable action");
        let get_lifecycle_action =
            AdminAction::try_from("admin:GetTableLifecycle").expect("Should parse GetTableLifecycle action");
        let set_lifecycle_action =
            AdminAction::try_from("admin:SetTableLifecycle").expect("Should parse SetTableLifecycle action");
        let run_maintenance_action =
            AdminAction::try_from("admin:RunTableMaintenance").expect("Should parse RunTableMaintenance action");
        let get_credentials_action =
            AdminAction::try_from("admin:GetTableCredentials").expect("Should parse GetTableCredentials action");

        assert_eq!(get_action, AdminAction::GetTableAction);
        assert_eq!(set_action, AdminAction::SetTableAction);
        assert_eq!(create_action, AdminAction::CreateTableAction);
        assert_eq!(register_action, AdminAction::RegisterTableAction);
        assert_eq!(commit_action, AdminAction::CommitTableAction);
        assert_eq!(delete_action, AdminAction::DeleteTableAction);
        assert_eq!(get_lifecycle_action, AdminAction::GetTableLifecycleAction);
        assert_eq!(set_lifecycle_action, AdminAction::SetTableLifecycleAction);
        assert_eq!(run_maintenance_action, AdminAction::RunTableMaintenanceAction);
        assert_eq!(get_credentials_action, AdminAction::GetTableCredentialsAction);
        assert!(get_action.is_valid());
        assert!(set_action.is_valid());
        assert!(create_action.is_valid());
        assert!(register_action.is_valid());
        assert!(commit_action.is_valid());
        assert!(delete_action.is_valid());
        assert!(get_lifecycle_action.is_valid());
        assert!(set_lifecycle_action.is_valid());
        assert!(run_maintenance_action.is_valid());
        assert!(get_credentials_action.is_valid());
    }

    #[test]
    fn test_table_metadata_location_admin_actions_are_valid() {
        let get_action =
            AdminAction::try_from("admin:GetTableMetadataLocation").expect("Should parse GetTableMetadataLocation action");
        let set_action =
            AdminAction::try_from("admin:SetTableMetadataLocation").expect("Should parse SetTableMetadataLocation action");

        assert_eq!(get_action, AdminAction::GetTableMetadataLocationAction);
        assert_eq!(set_action, AdminAction::SetTableMetadataLocationAction);
        assert!(get_action.is_valid());
        assert!(set_action.is_valid());
    }

    #[test]
    fn test_table_metadata_admin_actions_are_valid() {
        let get_action = AdminAction::try_from("admin:GetTableMetadata").expect("Should parse GetTableMetadata action");
        let set_action = AdminAction::try_from("admin:SetTableMetadata").expect("Should parse SetTableMetadata action");

        assert_eq!(get_action, AdminAction::GetTableMetadataAction);
        assert_eq!(set_action, AdminAction::SetTableMetadataAction);
        assert!(get_action.is_valid());
        assert!(set_action.is_valid());
    }
}
