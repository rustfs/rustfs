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

use super::{
    ClaimLookup, Effect, Error as IamError, Functions, ID, Statement, action::Action, get_claim_case_insensitive,
    statement::BPStatement, statement::s3vectors_request_is_valid, statement::variable_resolver_for_policy_args,
};
use crate::error::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
/// DEFAULT_VERSION is the default version.
/// https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_elements_version.html
pub const DEFAULT_VERSION: &str = "2012-10-17";

/// check the data is Validator
pub trait Validator {
    type Error;
    fn is_valid(&self) -> Result<()> {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Args<'a> {
    pub account: &'a str,
    pub groups: &'a Option<Vec<String>>,
    pub action: Action,
    pub bucket: &'a str,
    pub conditions: &'a HashMap<String, Vec<String>>,
    pub is_owner: bool,
    pub object: &'a str,
    pub claims: &'a HashMap<String, Value>,
    pub deny_only: bool,
}

impl Args<'_> {
    pub fn get_role_arn(&self) -> Option<&str> {
        self.claims.get("roleArn").and_then(|x| x.as_str())
    }
    pub fn get_policies(&self, policy_claim_name: &str) -> (HashSet<String>, bool) {
        get_policies_from_claims(self.claims, policy_claim_name)
    }
}

#[derive(Serialize, Deserialize, Clone, Default, Debug)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    #[serde(default, rename = "ID", skip_serializing_if = "ID::is_empty")]
    pub id: ID,
    #[serde(default, rename = "Version")]
    pub version: String,
    #[serde(default, rename = "Statement")]
    pub statements: Vec<Statement>,
}

impl Policy {
    pub async fn is_allowed(&self, args: &Args<'_>) -> bool {
        if !s3vectors_request_is_valid(&args.action, args.bucket, args.object, args.conditions) {
            return false;
        }
        // First, check all Deny statements - if any Deny matches, deny the request
        for statement in self.statements.iter().filter(|s| matches!(s.effect, Effect::Deny)) {
            if !statement.is_allowed(args).await {
                return false;
            }
        }

        // DenyOnly mode: only validate explicit Deny statements.
        // If no Deny matched above, allow the request.
        if args.deny_only {
            return true;
        }

        // Owner has all permissions
        if args.is_owner {
            return true;
        }

        // Check Allow statements
        for statement in self.statements.iter().filter(|s| matches!(s.effect, Effect::Allow)) {
            if statement.is_allowed(args).await {
                return true;
            }
        }

        false
    }

    pub async fn match_resource(&self, resource: &str) -> bool {
        for statement in self.statements.iter() {
            if statement.resources.match_resource(resource).await {
                return true;
            }
        }
        false
    }

    fn drop_duplicate_statements(&mut self) {
        let mut dups = HashSet::new();
        for i in 0..self.statements.len() {
            if dups.contains(&i) {
                // i is already a duplicate of some statement, so we do not need to
                // compare with it.
                continue;
            }
            for j in (i + 1)..self.statements.len() {
                if !self.statements[i].eq(&self.statements[j]) {
                    continue;
                }

                // save duplicate statement index for removal.
                dups.insert(j);
            }
        }

        // remove duplicate items from the slice.
        let mut c = 0;
        for i in 0..self.statements.len() {
            if dups.contains(&i) {
                continue;
            }
            self.statements[c] = self.statements[i].clone();
            c += 1;
        }
        self.statements.truncate(c);
    }
    pub fn merge_policies(inputs: Vec<Policy>) -> Policy {
        let mut merged = Policy::default();

        for p in inputs {
            if merged.version.is_empty() {
                merged.version = p.version.clone();
            }
            for st in p.statements {
                merged.statements.push(st);
            }
        }
        merged.drop_duplicate_statements();
        merged
    }

    pub fn is_empty(&self) -> bool {
        self.statements.is_empty()
    }

    pub fn validate(&self) -> Result<()> {
        self.is_valid()
    }

    pub fn parse_config(data: &[u8]) -> Result<Policy> {
        let policy: Policy = serde_json::from_slice(data)?;
        policy.validate()?;
        Ok(policy)
    }

    /// Encode an IAM policy for public export with AWS lifecycle action names.
    /// The ordinary serializer retains the RustFS spellings for storage and older peers.
    ///
    /// # Errors
    ///
    /// Returns an error if the policy cannot be serialized.
    pub fn to_export_value(&self) -> serde_json::Result<Value> {
        let mut document = serde_json::to_value(self)?;
        if let Some(statements) = document["Statement"].as_array_mut() {
            for statement in statements {
                for field in ["Action", "NotAction"] {
                    let Some(actions) = statement.get_mut(field).and_then(Value::as_array_mut) else {
                        continue;
                    };
                    for action in actions {
                        let name = match action.as_str() {
                            Some("s3:GetBucketLifecycle") => "s3:GetLifecycleConfiguration",
                            Some("s3:PutBucketLifecycle") => "s3:PutLifecycleConfiguration",
                            _ => continue,
                        };
                        *action = Value::from(name);
                    }
                }
            }
        }
        Ok(document)
    }
}

impl Validator for Policy {
    type Error = Error;

    fn is_valid(&self) -> Result<()> {
        if !self.version.is_empty() && !self.version.eq(DEFAULT_VERSION) {
            return Err(IamError::InvalidVersion(self.version.clone()).into());
        }

        for statement in self.statements.iter() {
            statement.is_valid()?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketPolicyArgs<'a> {
    pub account: &'a str,
    pub groups: &'a Option<Vec<String>>,
    pub action: Action,
    pub bucket: &'a str,
    pub conditions: &'a HashMap<String, Vec<String>>,
    pub is_owner: bool,
    pub object: &'a str,
}

/// Bucket Policy with AWS S3-compatible JSON serialization.
/// Empty optional fields are omitted from output to match AWS format.
#[derive(Serialize, Deserialize, Clone, Default, Debug)]
#[serde(deny_unknown_fields)]
pub struct BucketPolicy {
    // RUSTFS_COMPAT_TODO(rustfs-6339): accept bucket policies persisted with the legacy "ID" key. Remove after migration tooling rewrites every retained legacy bucket policy.
    #[serde(default, rename = "Id", alias = "ID", skip_serializing_if = "ID::is_empty")]
    pub id: ID,
    #[serde(rename = "Version")]
    pub version: String,
    #[serde(rename = "Statement")]
    pub statements: Vec<BPStatement>,
}

impl BucketPolicy {
    /// Use the action names understood by older RustFS readers in a bucket policy document.
    /// Returns true only if storage and replication need the rewritten JSON.
    pub fn normalize_cors_actions(document: &mut Value) -> bool {
        use super::action::S3Action::{self, DeleteBucketCorsAction, GetBucketCorsAction, PutBucketCorsAction};

        let Some(statements) = document.get_mut("Statement").and_then(Value::as_array_mut) else {
            return false;
        };
        let mut changed = false;
        for statement in statements {
            for field in ["Action", "NotAction"] {
                let Some(value) = statement.get_mut(field) else {
                    continue;
                };
                let actions = match value {
                    Value::Array(actions) => actions.as_mut_slice(),
                    single => std::slice::from_mut(single),
                };
                for action in actions {
                    let Value::String(name) = action else {
                        continue;
                    };
                    if let Ok(cors @ (GetBucketCorsAction | PutBucketCorsAction | DeleteBucketCorsAction)) =
                        S3Action::try_from(name.as_str())
                    {
                        let canonical: &str = cors.into();
                        if name != canonical {
                            canonical.clone_into(name);
                            changed = true;
                        }
                    }
                }
            }
        }
        changed
    }

    pub async fn is_allowed(&self, args: &BucketPolicyArgs<'_>) -> bool {
        if !s3vectors_request_is_valid(&args.action, args.bucket, args.object, args.conditions) {
            return false;
        }
        for statement in self.statements.iter().filter(|s| matches!(s.effect, Effect::Deny)) {
            if !statement.is_allowed(args).await {
                return false;
            }
        }

        if args.is_owner {
            return true;
        }

        for statement in self.statements.iter().filter(|s| matches!(s.effect, Effect::Allow)) {
            if statement.is_allowed(args).await {
                return true;
            }
        }

        false
    }
}

impl Validator for BucketPolicy {
    type Error = Error;

    fn is_valid(&self) -> Result<()> {
        if !self.version.is_empty() && !self.version.eq(DEFAULT_VERSION) {
            return Err(IamError::InvalidVersion(self.version.clone()).into());
        }

        for statement in self.statements.iter() {
            statement.is_valid()?;
        }

        Ok(())
    }
}

fn get_values_from_claims(claims: &HashMap<String, Value>, claim_name: &str) -> (HashSet<String>, bool) {
    let mut s = HashSet::new();
    match get_claim_case_insensitive(claims, claim_name) {
        ClaimLookup::Found(pname) => {
            if let Some(pnames) = pname.as_array() {
                for pname in pnames {
                    if let Some(pname_str) = pname.as_str() {
                        for pname in pname_str.split(',') {
                            let pname = pname.trim();
                            if !pname.is_empty() {
                                s.insert(pname.to_string());
                            }
                        }
                    }
                }
                return (s, true);
            }

            if let Some(pname_str) = pname.as_str() {
                for pname in pname_str.split(',') {
                    let pname = pname.trim();
                    if !pname.is_empty() {
                        s.insert(pname.to_string());
                    }
                }
                return (s, true);
            }
        }
        ClaimLookup::Missing | ClaimLookup::Ambiguous => {}
    }

    (s, false)
}

pub fn get_policies_from_claims(claims: &HashMap<String, Value>, policy_claim_name: &str) -> (HashSet<String>, bool) {
    get_values_from_claims(claims, policy_claim_name)
}

pub fn iam_policy_claim_name_sa() -> String {
    rustfs_credentials::IAM_POLICY_CLAIM_NAME_SA.to_string()
}

#[inline]
pub fn is_existing_object_tag_condition_key(key: &str) -> bool {
    matches!(key, "ExistingObjectTag" | "s3:ExistingObjectTag")
        || key.starts_with("ExistingObjectTag/")
        || key.starts_with("s3:ExistingObjectTag/")
}

pub fn value_uses_existing_object_tag_condition_key(value: &Value) -> bool {
    match value {
        Value::Object(obj) => obj
            .iter()
            .any(|(key, value)| is_existing_object_tag_condition_key(key) || value_uses_existing_object_tag_condition_key(value)),
        Value::Array(items) => items.iter().any(value_uses_existing_object_tag_condition_key),
        _ => false,
    }
}

/// True if `conditions` JSON references `s3:ExistingObjectTag` / `ExistingObjectTag/...` keys.
pub fn functions_use_existing_object_tag(conditions: &Functions) -> bool {
    serde_json::to_value(conditions)
        .map(|v| value_uses_existing_object_tag_condition_key(&v))
        .unwrap_or(false)
}

pub fn policy_uses_existing_object_tag_conditions(policy: &Policy) -> bool {
    policy
        .statements
        .iter()
        .any(|statement| functions_use_existing_object_tag(&statement.conditions))
}

pub fn bucket_policy_uses_existing_object_tag_conditions(policy: &BucketPolicy) -> bool {
    policy
        .statements
        .iter()
        .any(|statement| functions_use_existing_object_tag(&statement.conditions))
}

/// True when at least one statement that applies to `args` may evaluate ExistingObjectTag conditions.
pub async fn policy_needs_existing_object_tag_for_args(policy: &Policy, args: &Args<'_>) -> bool {
    if !policy_uses_existing_object_tag_conditions(policy) {
        return false;
    }
    let resolver = variable_resolver_for_policy_args(args);
    for statement in &policy.statements {
        if !functions_use_existing_object_tag(&statement.conditions) {
            continue;
        }
        if statement.request_reaches_condition_eval(args, &resolver).await {
            return true;
        }
    }
    false
}

/// True when at least one bucket-policy statement that applies to `args` may evaluate ExistingObjectTag conditions.
pub async fn bucket_policy_needs_existing_object_tag_for_args(policy: &BucketPolicy, args: &BucketPolicyArgs<'_>) -> bool {
    if !bucket_policy_uses_existing_object_tag_conditions(policy) {
        return false;
    }
    for statement in &policy.statements {
        if !functions_use_existing_object_tag(&statement.conditions) {
            continue;
        }
        if statement.request_reaches_condition_eval(args).await {
            return true;
        }
    }
    false
}

/// Managed SSE headers whose values `UploadPart`, `UploadPartCopy` and
/// `CompleteMultipartUpload` evaluate from the stored multipart upload rather
/// than the request headers.
const MULTIPART_SSE_CONDITION_KEYS: [&str; 3] = [
    "x-amz-server-side-encryption",
    "x-amz-server-side-encryption-aws-kms-key-id",
    "x-amz-server-side-encryption-bucket-key-enabled",
];

/// True if `conditions` references a managed SSE condition key whose value a later
/// multipart request reads from the stored upload.
pub fn functions_use_multipart_sse_conditions(conditions: &Functions) -> bool {
    conditions
        .key_names()
        .any(|name| MULTIPART_SSE_CONDITION_KEYS.iter().any(|key| name.eq_ignore_ascii_case(key)))
}

pub fn policy_uses_multipart_sse_conditions(policy: &Policy) -> bool {
    policy
        .statements
        .iter()
        .any(|statement| functions_use_multipart_sse_conditions(&statement.conditions))
}

pub fn bucket_policy_uses_multipart_sse_conditions(policy: &BucketPolicy) -> bool {
    policy
        .statements
        .iter()
        .any(|statement| functions_use_multipart_sse_conditions(&statement.conditions))
}

/// True when at least one statement that applies to `args` may evaluate a managed SSE condition.
pub async fn policy_needs_multipart_sse_conditions_for_args(policy: &Policy, args: &Args<'_>) -> bool {
    if !policy_uses_multipart_sse_conditions(policy) {
        return false;
    }
    let resolver = variable_resolver_for_policy_args(args);
    for statement in &policy.statements {
        if !functions_use_multipart_sse_conditions(&statement.conditions) {
            continue;
        }
        if statement.request_reaches_condition_eval(args, &resolver).await {
            return true;
        }
    }
    false
}

/// True when at least one bucket-policy statement that applies to `args` may evaluate a managed SSE condition.
pub async fn bucket_policy_needs_multipart_sse_conditions_for_args(policy: &BucketPolicy, args: &BucketPolicyArgs<'_>) -> bool {
    if !bucket_policy_uses_multipart_sse_conditions(policy) {
        return false;
    }
    for statement in &policy.statements {
        if !functions_use_multipart_sse_conditions(&statement.conditions) {
            continue;
        }
        if statement.request_reaches_condition_eval(args).await {
            return true;
        }
    }
    false
}

pub mod default {
    use std::sync::LazyLock;

    use crate::policy::{
        ActionSet, DEFAULT_VERSION, Effect, Functions, ResourceSet, Statement,
        action::{Action, AdminAction, KmsAction, S3Action, StsAction},
        resource::Resource,
    };

    use super::Policy;

    /// Name of the built-in policy granting KMS key lifecycle management.
    pub const KMS_KEY_ADMINISTRATOR: &str = "KMSKeyAdministrator";
    /// Name of the built-in policy granting cryptographic use of KMS keys.
    pub const KMS_KEY_USER: &str = "KMSKeyUser";
    /// Name of the built-in policy granting read-only visibility into KMS keys.
    pub const KMS_AUDITOR: &str = "KMSAuditor";

    /// Every KMS key, in the resource grammar identity policies use.
    ///
    /// The built-in KMS policies ship unscoped so they behave like the other canned
    /// policies; an operator narrows a copy to `arn:aws:kms:::key/<key_id>` per workload.
    const ALL_KMS_KEYS: &str = "*";

    /// A KMS statement allowing `actions` on every key.
    fn kms_allow(actions: Vec<Action>) -> Statement {
        Statement {
            sid: "".into(),
            effect: Effect::Allow,
            actions: ActionSet(actions),
            not_actions: ActionSet(Default::default()),
            resources: ResourceSet(vec![Resource::Kms(ALL_KMS_KEYS.into())]),
            conditions: Functions::default(),
            ..Default::default()
        }
    }

    /// The `sts:AssumeRole` grant every canned policy carries so an STS session may
    /// assume it.
    fn assume_role_allow() -> Statement {
        Statement {
            sid: "".into(),
            effect: Effect::Allow,
            actions: ActionSet(vec![Action::StsAction(StsAction::AssumeRoleAction)]),
            not_actions: ActionSet(Default::default()),
            resources: ResourceSet(Default::default()),
            conditions: Functions::default(),
            ..Default::default()
        }
    }

    #[allow(clippy::incompatible_msrv)]
    pub static DEFAULT_POLICIES: LazyLock<[(&'static str, Policy); 8]> = LazyLock::new(|| {
        [
            (
                "readwrite",
                Policy {
                    id: "".into(),
                    version: DEFAULT_VERSION.into(),
                    statements: vec![
                        Statement {
                            sid: "".into(),
                            effect: Effect::Allow,
                            actions: ActionSet(vec![Action::S3Action(S3Action::AllActions)]),
                            not_actions: ActionSet(Default::default()),
                            resources: ResourceSet(vec![Resource::S3("*".into())]),
                            conditions: Functions::default(),
                            ..Default::default()
                        },
                        Statement {
                            sid: "".into(),
                            effect: Effect::Allow,
                            actions: ActionSet(vec![Action::StsAction(StsAction::AssumeRoleAction)]),
                            not_actions: ActionSet(Default::default()),
                            resources: ResourceSet(Default::default()),
                            conditions: Functions::default(),
                            ..Default::default()
                        },
                    ],
                },
            ),
            (
                "readonly",
                Policy {
                    id: "".into(),
                    version: DEFAULT_VERSION.into(),
                    statements: vec![
                        Statement {
                            sid: "".into(),
                            effect: Effect::Allow,
                            actions: ActionSet(vec![
                                Action::S3Action(S3Action::GetBucketLocationAction),
                                Action::S3Action(S3Action::GetObjectAction),
                                Action::S3Action(S3Action::GetBucketQuotaAction),
                                Action::S3Action(S3Action::ListBucketAction),
                                Action::S3Action(S3Action::ListAllMyBucketsAction),
                            ]),
                            not_actions: ActionSet(Default::default()),
                            resources: ResourceSet(vec![Resource::S3("*".into())]),
                            conditions: Functions::default(),
                            ..Default::default()
                        },
                        Statement {
                            sid: "".into(),
                            effect: Effect::Allow,
                            actions: ActionSet(vec![Action::StsAction(StsAction::AssumeRoleAction)]),
                            not_actions: ActionSet(Default::default()),
                            resources: ResourceSet(Default::default()),
                            conditions: Functions::default(),
                            ..Default::default()
                        },
                    ],
                },
            ),
            (
                "writeonly",
                Policy {
                    id: "".into(),
                    version: DEFAULT_VERSION.into(),
                    statements: vec![
                        Statement {
                            sid: "".into(),
                            effect: Effect::Allow,
                            actions: ActionSet(vec![Action::S3Action(S3Action::PutObjectAction)]),
                            not_actions: ActionSet(Default::default()),
                            resources: ResourceSet(vec![Resource::S3("*".into())]),
                            conditions: Functions::default(),
                            ..Default::default()
                        },
                        Statement {
                            sid: "".into(),
                            effect: Effect::Allow,
                            actions: ActionSet(vec![Action::StsAction(StsAction::AssumeRoleAction)]),
                            not_actions: ActionSet(Default::default()),
                            resources: ResourceSet(Default::default()),
                            conditions: Functions::default(),
                            ..Default::default()
                        },
                    ],
                },
            ),
            (
                "diagnostics",
                Policy {
                    id: "".into(),
                    version: DEFAULT_VERSION.into(),
                    statements: vec![
                        Statement {
                            sid: "".into(),
                            effect: Effect::Allow,
                            actions: ActionSet(vec![
                                Action::AdminAction(AdminAction::ProfilingAdminAction),
                                Action::AdminAction(AdminAction::TraceAdminAction),
                                Action::AdminAction(AdminAction::ConsoleLogAdminAction),
                                Action::AdminAction(AdminAction::ServerInfoAdminAction),
                                Action::AdminAction(AdminAction::TopLocksAdminAction),
                                Action::AdminAction(AdminAction::HealthInfoAdminAction),
                                Action::AdminAction(AdminAction::PrometheusAdminAction),
                                Action::AdminAction(AdminAction::BandwidthMonitorAction),
                            ]),
                            not_actions: ActionSet(Default::default()),
                            resources: ResourceSet(vec![Resource::S3("*".into())]),
                            conditions: Functions::default(),
                            ..Default::default()
                        },
                        Statement {
                            sid: "".into(),
                            effect: Effect::Allow,
                            actions: ActionSet(vec![Action::StsAction(StsAction::AssumeRoleAction)]),
                            not_actions: ActionSet(Default::default()),
                            resources: ResourceSet(Default::default()),
                            conditions: Functions::default(),
                            ..Default::default()
                        },
                    ],
                },
            ),
            (
                "consoleAdmin",
                Policy {
                    id: "".into(),
                    version: DEFAULT_VERSION.into(),
                    statements: vec![
                        Statement {
                            sid: "".into(),
                            effect: Effect::Allow,
                            actions: ActionSet(vec![Action::AdminAction(AdminAction::AllAdminActions)]),
                            not_actions: ActionSet(Default::default()),
                            resources: ResourceSet(Vec::new()),
                            conditions: Functions::default(),
                            ..Default::default()
                        },
                        Statement {
                            sid: "".into(),
                            effect: Effect::Allow,
                            actions: ActionSet(vec![Action::KmsAction(KmsAction::AllActions)]),
                            not_actions: ActionSet(Default::default()),
                            resources: ResourceSet(Vec::new()),
                            conditions: Functions::default(),
                            ..Default::default()
                        },
                        Statement {
                            sid: "".into(),
                            effect: Effect::Allow,
                            actions: ActionSet(vec![Action::S3Action(S3Action::AllActions)]),
                            not_actions: ActionSet(Default::default()),
                            resources: ResourceSet(vec![Resource::S3("*".into())]),
                            conditions: Functions::default(),
                            ..Default::default()
                        },
                        Statement {
                            sid: "".into(),
                            effect: Effect::Allow,
                            actions: ActionSet(vec![Action::S3ExpressAction(crate::policy::action::S3ExpressAction::AllActions)]),
                            not_actions: ActionSet(Default::default()),
                            resources: ResourceSet(vec![Resource::All]),
                            conditions: Functions::default(),
                            ..Default::default()
                        },
                        Statement {
                            sid: "".into(),
                            effect: Effect::Allow,
                            actions: ActionSet(vec![Action::StsAction(StsAction::AssumeRoleAction)]),
                            not_actions: ActionSet(Default::default()),
                            resources: ResourceSet(Vec::new()),
                            conditions: Functions::default(),
                            ..Default::default()
                        },
                    ],
                },
            ),
            // KMS role templates. They deliberately carry no S3 or admin grants, so an
            // operator combines one with a data-plane policy ("readwrite,KMSKeyUser").
            //
            // None of them grants kms:Configure, kms:ServiceControl, kms:ClearCache,
            // kms:Backup or kms:Restore: those act on the KMS service or on the material
            // of every key at once, which is a cluster-administration power rather than a
            // key-management one, and they stay with consoleAdmin. Key creation currently
            // shares kms:Configure with backend configuration, so it stays there too.
            (
                KMS_KEY_ADMINISTRATOR,
                Policy {
                    id: "".into(),
                    version: DEFAULT_VERSION.into(),
                    statements: vec![
                        // Separation of duties: a key administrator governs a key's
                        // lifecycle but is never able to encrypt or decrypt with it.
                        kms_allow(vec![
                            Action::KmsAction(KmsAction::DescribeKeyAction),
                            Action::KmsAction(KmsAction::ListKeysAction),
                            Action::KmsAction(KmsAction::EnableKeyAction),
                            Action::KmsAction(KmsAction::DisableKeyAction),
                            Action::KmsAction(KmsAction::RotateKeyAction),
                            Action::KmsAction(KmsAction::DeleteKeyAction),
                        ]),
                        assume_role_allow(),
                    ],
                },
            ),
            (
                KMS_KEY_USER,
                Policy {
                    id: "".into(),
                    version: DEFAULT_VERSION.into(),
                    statements: vec![
                        // The two actions the SSE-KMS data path evaluates, plus the
                        // metadata read a client needs to tell which key it is using.
                        kms_allow(vec![
                            Action::KmsAction(KmsAction::GenerateDataKeyAction),
                            Action::KmsAction(KmsAction::DecryptAction),
                            Action::KmsAction(KmsAction::DescribeKeyAction),
                        ]),
                        assume_role_allow(),
                    ],
                },
            ),
            (
                KMS_AUDITOR,
                Policy {
                    id: "".into(),
                    version: DEFAULT_VERSION.into(),
                    statements: vec![
                        kms_allow(vec![
                            Action::KmsAction(KmsAction::DescribeKeyAction),
                            Action::KmsAction(KmsAction::ListKeysAction),
                        ]),
                        assume_role_allow(),
                    ],
                },
            ),
        ]
    });
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::error::Result;
    use crate::policy::action::{AdminAction, KmsAction, S3Action};

    #[tokio::test]
    async fn delegated_service_account_obeys_admin_wildcards_and_target_conditions() -> Result<()> {
        let conditions = HashMap::from([("TargetUser".into(), vec!["backup".into()])]);
        let args = Args {
            account: "operator",
            groups: &None,
            action: Action::AdminAction(AdminAction::CreateServiceAccountForUserAdminAction),
            bucket: "",
            object: "",
            conditions: &conditions,
            claims: &HashMap::new(),
            is_owner: false,
            deny_only: false,
        };
        for (statement, allowed) in [
            (serde_json::json!({"Effect":"Allow","Action":"admin:*"}), true),
            (serde_json::json!({"Effect":"Allow","Action":"admin:CreateServiceAccount"}), false),
            (serde_json::json!({"Effect":"Allow","NotAction":"admin:DeleteUser","Resource":"*"}), true),
            (
                serde_json::json!({"Effect":"Allow","NotAction":"admin:CreateServiceAccountForUser","Resource":"*"}),
                false,
            ),
            (
                serde_json::json!({"Effect":"Allow","Action":"admin:CreateServiceAccountForUser","Condition":{"StringEquals":{"svc:TargetUser":"backup"}}}),
                true,
            ),
            (
                serde_json::json!({"Effect":"Allow","Action":"admin:CreateServiceAccountForUser","Condition":{"StringEquals":{"svc:TargetUser":"archive"}}}),
                false,
            ),
        ] {
            let policy = Policy::parse_config(
                &serde_json::to_vec(&serde_json::json!({"Version":DEFAULT_VERSION,"Statement":[statement]}))
                    .expect("encode policy"),
            )?;
            assert_eq!(policy.is_allowed(&args).await, allowed, "{statement}");
        }
        let admin = default::DEFAULT_POLICIES
            .iter()
            .find(|(name, _)| *name == "consoleAdmin")
            .expect("built-in admin policy");
        assert!(admin.1.is_allowed(&args).await);
        for denied_action in ["admin:*", "admin:CreateServiceAccountForUser"] {
            let deny = Policy::parse_config(&serde_json::to_vec(&serde_json::json!({
                "Version": DEFAULT_VERSION,
                "Statement": [{"Effect": "Deny", "Action": denied_action}]
            }))?)?;
            assert!(!Policy::merge_policies(vec![admin.1.clone(), deny]).is_allowed(&args).await);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_parse_policy() -> Result<()> {
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": ["arn:aws:s3:::dada/*"],
      "Condition": {
        "StringEquals": {
          "s3:ExistingObjectTag/security": "public"
        }
      }
    },
    {
      "Effect": "Allow",
      "Action": ["s3:DeleteObjectTagging"],
      "Resource": ["arn:aws:s3:::dada/*"],
      "Condition": {
        "StringEquals": {
          "s3:ExistingObjectTag/security": "public"
        }
      }
    },
    {
      "Effect": "Allow",
      "Action": ["s3:DeleteObject"],
      "Resource": ["arn:aws:s3:::dada/*"]
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:PutObject"
      ],
      "Resource": [
        "arn:aws:s3:::dada/*"
      ],
      "Condition": {
        "ForAllValues:StringLike": {
          "s3:RequestObjectTagKeys": [
            "security",
            "virus"
          ]
        }
      }
    }
  ]
}
"#;

        let p = Policy::parse_config(data.as_bytes())?;

        let str = serde_json::to_string(&p)?;

        let _p2 = Policy::parse_config(str.as_bytes())?;

        // assert_eq!(p, p2);
        Ok(())
    }

    #[tokio::test]
    async fn test_parse_policy_with_single_string_action_and_resource() -> Result<()> {
        // Test policy with single string Action and Resource (AWS IAM allows both formats)
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::test/analytics/customers/*"
    }
  ]
}
"#;

        let p = Policy::parse_config(data.as_bytes())?;
        assert!(!p.statements.is_empty());
        assert!(!p.statements[0].actions.is_empty());
        assert!(!p.statements[0].resources.is_empty());

        // Test with array format (should still work)
        let data_array = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": ["arn:aws:s3:::test/analytics/customers/*"]
    }
  ]
}
"#;

        let p2 = Policy::parse_config(data_array.as_bytes())?;
        assert!(!p2.statements.is_empty());
        assert!(!p2.statements[0].actions.is_empty());
        assert!(!p2.statements[0].resources.is_empty());

        // Verify that both formats produce equivalent results
        assert_eq!(
            p.statements.len(),
            p2.statements.len(),
            "Both policies should have the same number of statements"
        );
        assert_eq!(
            p.statements[0].actions, p2.statements[0].actions,
            "ActionSet from string format should equal ActionSet from array format"
        );
        assert_eq!(
            p.statements[0].resources, p2.statements[0].resources,
            "ResourceSet from string format should equal ResourceSet from array format"
        );
        assert_eq!(
            p.statements[0].effect, p2.statements[0].effect,
            "Effect should be the same in both formats"
        );

        // Verify specific content
        assert_eq!(p.statements[0].actions.len(), 1, "ActionSet should contain exactly one action");
        assert_eq!(p.statements[0].resources.len(), 1, "ResourceSet should contain exactly one resource");

        Ok(())
    }

    #[tokio::test]
    async fn test_default_policies_allow_sts_assume_role() {
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let args = Args {
            account: "testuser",
            groups: &None,
            action: Action::StsAction(crate::policy::action::StsAction::AssumeRoleAction),
            bucket: "",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };

        for (name, policy) in default::DEFAULT_POLICIES.iter() {
            assert!(policy.is_allowed(&args).await, "default policy {name} should allow sts:AssumeRole");
        }
    }

    #[test]
    fn test_default_policy_names_are_unique() {
        let mut names = HashSet::new();
        for (name, _) in default::DEFAULT_POLICIES.iter() {
            assert!(names.insert(*name), "duplicate default policy name: {name}");
        }
    }

    #[test]
    fn test_default_policies_validate() {
        for (name, policy) in default::DEFAULT_POLICIES.iter() {
            policy
                .validate()
                .unwrap_or_else(|err| panic!("default policy {name} should validate: {err}"));
        }
    }

    // ------------------------------------------------------------------------
    // Built-in KMS role templates
    // ------------------------------------------------------------------------

    fn default_policy(name: &str) -> &'static Policy {
        default::DEFAULT_POLICIES
            .iter()
            .find_map(|(candidate, policy)| (*candidate == name).then_some(policy))
            .unwrap_or_else(|| panic!("built-in policy {name} should exist"))
    }

    /// Evaluate `policy` for `account` against `action` on `key_id`.
    ///
    /// Mirrors the admin and SSE call sites: the requested key identifier travels in
    /// `object` with `bucket` left empty. An empty `key_id` is the unscoped call.
    async fn kms_allows(policy: &Policy, account: &str, action: KmsAction, key_id: &str) -> bool {
        let conditions = HashMap::new();
        let claims = HashMap::new();
        policy
            .is_allowed(&Args {
                account,
                groups: &None,
                action: Action::KmsAction(action),
                bucket: "",
                conditions: &conditions,
                is_owner: false,
                object: key_id,
                claims: &claims,
                deny_only: false,
            })
            .await
    }

    #[tokio::test]
    async fn kms_list_preflight_defers_partial_denies_only_to_the_per_key_gate() {
        let list = KmsAction::ListKeysAction;
        for (scope, preflight, a, b) in [
            (r#""Resource":"arn:aws:kms:::key/b""#, true, true, false),
            (r#""NotResource":"arn:aws:kms:::key/a""#, true, true, false),
            (r#""Resource":"arn:aws:kms:::key/*""#, false, false, false),
            (r#""Resource":"*""#, false, false, false),
            (r#""Resource":"arn:aws:s3:::legacy""#, false, false, false),
        ] {
            let policy = Policy::parse_config(
                format!(
                    r#"{{
                "Version":"2012-10-17","Statement":[
                    {{"Effect":"Allow","Action":"kms:*","Resource":"*"}},
                    {{"Effect":"Deny","Action":"kms:*",{scope}}}
                ]}}"#
                )
                .as_bytes(),
            )
            .expect("valid KMS policy");
            for (key, expected) in [("", preflight), ("a", a), ("b", b)] {
                assert_eq!(kms_allows(&policy, "reader", list, key).await, expected, "{scope}, {key}");
            }
            for action in [
                KmsAction::BackupAction,
                KmsAction::RestoreAction,
                KmsAction::DescribeKeyAction,
            ] {
                assert!(!kms_allows(&policy, "reader", action, "").await, "{scope}, {action:?}");
            }
        }
    }

    const KMS_LIFECYCLE_ACTIONS: [KmsAction; 4] = [
        KmsAction::EnableKeyAction,
        KmsAction::DisableKeyAction,
        KmsAction::RotateKeyAction,
        KmsAction::DeleteKeyAction,
    ];

    const KMS_CRYPTO_ACTIONS: [KmsAction; 2] = [KmsAction::GenerateDataKeyAction, KmsAction::DecryptAction];

    /// Actions that act on the service or on every key's material at once. No role
    /// template may confer them.
    const KMS_CLUSTER_ADMIN_ACTIONS: [KmsAction; 7] = [
        KmsAction::AllActions,
        KmsAction::ConfigureAction,
        KmsAction::ServiceControlAction,
        KmsAction::ClearCacheAction,
        KmsAction::BackupAction,
        KmsAction::RestoreAction,
        KmsAction::RekeyAction,
    ];

    const KMS_ROLE_TEMPLATES: [&str; 3] = [default::KMS_KEY_ADMINISTRATOR, default::KMS_KEY_USER, default::KMS_AUDITOR];

    #[tokio::test]
    async fn kms_key_administrator_manages_keys_but_cannot_use_them() {
        let policy = default_policy(default::KMS_KEY_ADMINISTRATOR);

        for action in KMS_LIFECYCLE_ACTIONS {
            assert!(
                kms_allows(policy, "keyadmin", action, "app-key").await,
                "KMSKeyAdministrator should allow {action:?}"
            );
        }
        assert!(kms_allows(policy, "keyadmin", KmsAction::DescribeKeyAction, "app-key").await);
        assert!(kms_allows(policy, "keyadmin", KmsAction::ListKeysAction, "").await);

        for action in KMS_CRYPTO_ACTIONS {
            assert!(
                !kms_allows(policy, "keyadmin", action, "app-key").await,
                "KMSKeyAdministrator must not allow {action:?}"
            );
        }
    }

    #[tokio::test]
    async fn kms_key_user_uses_keys_but_cannot_manage_them() {
        let policy = default_policy(default::KMS_KEY_USER);

        for action in KMS_CRYPTO_ACTIONS {
            assert!(
                kms_allows(policy, "appuser", action, "app-key").await,
                "KMSKeyUser should allow {action:?}"
            );
        }
        assert!(kms_allows(policy, "appuser", KmsAction::DescribeKeyAction, "app-key").await);

        for action in KMS_LIFECYCLE_ACTIONS {
            assert!(
                !kms_allows(policy, "appuser", action, "app-key").await,
                "KMSKeyUser must not allow {action:?}"
            );
        }
        assert!(!kms_allows(policy, "appuser", KmsAction::ListKeysAction, "").await);
    }

    #[tokio::test]
    async fn kms_auditor_only_reads_key_metadata() {
        let policy = default_policy(default::KMS_AUDITOR);

        assert!(kms_allows(policy, "auditor", KmsAction::DescribeKeyAction, "app-key").await);
        assert!(kms_allows(policy, "auditor", KmsAction::ListKeysAction, "").await);

        for action in KMS_LIFECYCLE_ACTIONS.iter().chain(KMS_CRYPTO_ACTIONS.iter()) {
            assert!(
                !kms_allows(policy, "auditor", *action, "app-key").await,
                "KMSAuditor must not allow {action:?}"
            );
        }
    }

    #[tokio::test]
    async fn kms_role_templates_withhold_service_and_bundle_actions() {
        for name in KMS_ROLE_TEMPLATES {
            let policy = default_policy(name);
            for action in KMS_CLUSTER_ADMIN_ACTIONS {
                assert!(
                    !kms_allows(policy, "someone", action, "app-key").await,
                    "{name} must not allow {action:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn kms_role_templates_grant_nothing_outside_kms() {
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let foreign_actions = [
            Action::S3Action(S3Action::GetObjectAction),
            Action::S3Action(S3Action::PutObjectAction),
            Action::AdminAction(AdminAction::ServerInfoAdminAction),
        ];

        for name in KMS_ROLE_TEMPLATES {
            let policy = default_policy(name);
            for action in &foreign_actions {
                let allowed = policy
                    .is_allowed(&Args {
                        account: "someone",
                        groups: &None,
                        action: *action,
                        bucket: "any-bucket",
                        conditions: &conditions,
                        is_owner: false,
                        object: "any-object",
                        claims: &claims,
                        deny_only: false,
                    })
                    .await;
                assert!(!allowed, "{name} must not allow {action:?}");
            }
        }
    }

    /// The narrowing an operator is told to apply must actually deny the other keys.
    #[tokio::test]
    async fn narrowed_kms_role_template_denies_other_keys() -> Result<()> {
        let narrowed = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["kms:GenerateDataKey", "kms:Decrypt", "kms:DescribeKey"],
      "Resource": ["arn:aws:kms:::key/reports-*"]
    }
  ]
}"#,
        )?;

        assert!(kms_allows(&narrowed, "appuser", KmsAction::GenerateDataKeyAction, "reports-2026").await);
        assert!(kms_allows(&narrowed, "appuser", KmsAction::DecryptAction, "reports-2026").await);
        assert!(!kms_allows(&narrowed, "appuser", KmsAction::DecryptAction, "payroll-2026").await);
        assert!(!kms_allows(&narrowed, "appuser", KmsAction::DisableKeyAction, "reports-2026").await);

        Ok(())
    }

    #[tokio::test]
    async fn test_deny_only_checks_only_deny_statements() -> Result<()> {
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": ["arn:aws:s3:::bucket1/*"]
    }
  ]
}
"#;

        let policy = Policy::parse_config(data.as_bytes())?;
        let conditions = HashMap::new();
        let claims = HashMap::new();

        // deny_only=true should allow if no Deny statement matches,
        // even when no Allow statement matches.
        let args_deny_only = Args {
            account: "testuser",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::PutObjectAction),
            bucket: "bucket2",
            conditions: &conditions,
            is_owner: false,
            object: "test.txt",
            claims: &claims,
            deny_only: true,
        };

        assert!(
            policy.is_allowed(&args_deny_only).await,
            "deny_only should allow when no Deny statement matches"
        );

        // deny_only=true should also allow when action matches Allow statement.
        let args_deny_only_allowed = Args {
            account: "testuser",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::GetObjectAction),
            bucket: "bucket1",
            conditions: &conditions,
            is_owner: false,
            object: "test.txt",
            claims: &claims,
            deny_only: true,
        };

        assert!(
            policy.is_allowed(&args_deny_only_allowed).await,
            "deny_only should allow when no Deny statement matches, even if Allow exists"
        );

        // Normal policy evaluation remains unchanged when deny_only=false.
        let args_normal = Args {
            account: "testuser",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::GetObjectAction),
            bucket: "bucket1",
            conditions: &conditions,
            is_owner: false,
            object: "test.txt",
            claims: &claims,
            deny_only: false,
        };

        // Should return true because there's an Allow statement
        assert!(
            policy.is_allowed(&args_normal).await,
            "normal policy evaluation should allow with matching Allow statement"
        );

        // Explicit Deny must still block request in deny_only mode.
        let deny_policy_data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Deny",
      "Action": ["s3:PutObject"],
      "Resource": ["arn:aws:s3:::bucket2/*"]
    }
  ]
}
"#;
        let deny_policy = Policy::parse_config(deny_policy_data.as_bytes())?;
        assert!(
            !deny_policy.is_allowed(&args_deny_only).await,
            "deny_only should reject request when an explicit Deny matches"
        );

        let args_owner_deny_only = Args {
            account: "testuser",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::PutObjectAction),
            bucket: "bucket2",
            conditions: &conditions,
            is_owner: true,
            object: "test.txt",
            claims: &claims,
            deny_only: true,
        };

        assert!(
            policy.is_allowed(&args_owner_deny_only).await,
            "deny_only should allow when no Deny statement matches, including owner requests"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_list_bucket_prefix_condition_uses_bucket_resource() -> Result<()> {
        let policy = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": ["arn:aws:s3:::polaris-test-bucket"],
      "Condition": {
        "StringLike": {
          "s3:prefix": [
            "polaris_test/snowflake_catalog/db1/schema/iceberg_table/*"
          ]
        }
      }
    }
  ]
}"#,
        )?;

        let mut conditions = HashMap::new();
        conditions.insert(
            "prefix".to_string(),
            vec!["polaris_test/snowflake_catalog/db1/schema/iceberg_table/metadata/".to_string()],
        );
        let claims = HashMap::new();
        let args = Args {
            account: "polaris-session",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::ListBucketAction),
            bucket: "polaris-test-bucket",
            conditions: &conditions,
            is_owner: false,
            object: "polaris_test/snowflake_catalog/db1/schema/iceberg_table/metadata/",
            claims: &claims,
            deny_only: false,
        };

        assert!(
            policy.is_allowed(&args).await,
            "ListBucket should match the bucket resource and apply the prefix through the condition, not by converting the prefix into an object resource"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_list_bucket_versions_prefix_condition_uses_bucket_resource() -> Result<()> {
        let policy = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucketVersions"],
      "Resource": ["arn:aws:s3:::polaris-test-bucket"],
      "Condition": {
        "StringLike": {
          "s3:prefix": [
            "polaris_test/snowflake_catalog/db1/schema/iceberg_table/*"
          ]
        }
      }
    }
  ]
}"#,
        )?;

        let mut conditions = HashMap::new();
        conditions.insert(
            "prefix".to_string(),
            vec!["polaris_test/snowflake_catalog/db1/schema/iceberg_table/metadata/".to_string()],
        );
        let claims = HashMap::new();
        let args = Args {
            account: "polaris-session",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::ListBucketVersionsAction),
            bucket: "polaris-test-bucket",
            conditions: &conditions,
            is_owner: false,
            object: "polaris_test/snowflake_catalog/db1/schema/iceberg_table/metadata/",
            claims: &claims,
            deny_only: false,
        };

        assert!(
            policy.is_allowed(&args).await,
            "ListBucketVersions should match the bucket resource and apply the prefix through the condition"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_list_bucket_gateway_prefix_uses_object_resource_when_condition_missing() -> Result<()> {
        let policy = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": ["arn:aws:s3:::polaris-test-bucket/home/alice/*"]
    }
  ]
}"#,
        )?;

        let mut conditions = HashMap::new();
        conditions.insert("prefix".to_string(), vec!["home/alice/projects/".to_string()]);
        let claims = HashMap::new();
        let args = Args {
            account: "polaris-session",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::ListBucketAction),
            bucket: "polaris-test-bucket",
            conditions: &conditions,
            is_owner: false,
            object: "home/alice/projects/",
            claims: &claims,
            deny_only: false,
        };

        assert!(
            policy.is_allowed(&args).await,
            "Gateway ListBucket auth without an s3:prefix condition should continue matching prefix-scoped resources via args.object"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_bucket_policy_gateway_prefix_uses_object_resource_when_condition_missing() -> Result<()> {
        let bucket_policy: BucketPolicy = serde_json::from_str(
            r#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {"AWS": "*"},
      "Action": ["s3:ListBucket"],
      "Resource": ["arn:aws:s3:::polaris-test-bucket/home/alice/*"]
    }
  ]
}"#,
        )?;

        let mut conditions = HashMap::new();
        conditions.insert("prefix".to_string(), vec!["home/alice/projects/".to_string()]);
        let args = BucketPolicyArgs {
            account: "polaris-session",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::ListBucketAction),
            bucket: "polaris-test-bucket",
            conditions: &conditions,
            is_owner: false,
            object: "home/alice/projects/",
        };

        assert!(
            bucket_policy.is_allowed(&args).await,
            "Bucket policy ListBucket without an s3:prefix condition should continue matching prefix-scoped resources via args.object"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_aws_username_policy_variable() -> Result<()> {
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": ["arn:aws:s3:::${aws:username}-*"]
    }
  ]
}
"#;

        let policy = Policy::parse_config(data.as_bytes())?;

        let conditions = HashMap::new();

        // Test allowed case - user testuser accessing testuser-bucket
        let mut claims1 = HashMap::new();
        claims1.insert("username".to_string(), Value::String("testuser".to_string()));

        let args1 = Args {
            account: "testuser",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::ListBucketAction),
            bucket: "testuser-bucket",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims1,
            deny_only: false,
        };

        // Test denied case - user otheruser accessing testuser-bucket
        let mut claims2 = HashMap::new();
        claims2.insert("username".to_string(), Value::String("otheruser".to_string()));

        let args2 = Args {
            account: "otheruser",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::ListBucketAction),
            bucket: "testuser-bucket",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims2,
            deny_only: false,
        };

        assert!(pollster::block_on(policy.is_allowed(&args1)));
        assert!(!pollster::block_on(policy.is_allowed(&args2)));

        Ok(())
    }

    #[tokio::test]
    async fn test_aws_userid_policy_variable() -> Result<()> {
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": ["arn:aws:s3:::${aws:userid}-bucket"]
    }
  ]
}
"#;

        let policy = Policy::parse_config(data.as_bytes())?;

        let mut claims = HashMap::new();
        claims.insert("sub".to_string(), Value::String("AIDACKCEVSQ6C2EXAMPLE".to_string()));

        let conditions = HashMap::new();

        // Test allowed case
        let args1 = Args {
            account: "testuser",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::ListBucketAction),
            bucket: "AIDACKCEVSQ6C2EXAMPLE-bucket",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };

        // Test denied case
        let args2 = Args {
            account: "testuser",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::ListBucketAction),
            bucket: "OTHERUSER-bucket",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };

        assert!(pollster::block_on(policy.is_allowed(&args1)));
        assert!(!pollster::block_on(policy.is_allowed(&args2)));

        Ok(())
    }

    #[tokio::test]
    async fn test_aws_userid_policy_variable_is_issuer_scoped_for_federated_sessions() -> Result<()> {
        let resource_policy = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": ["arn:aws:s3:::homes/${aws:userid}/*"]
    }
  ]
}"#,
        )?;
        let condition_policy = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": ["arn:aws:s3:::homes"],
      "Condition": {
        "StringLike": {
          "s3:prefix": ["${aws:userid}/*"]
        }
      }
    }
  ]
}"#,
        )?;
        let empty_conditions = HashMap::new();

        // Two federated issuers can emit the same (or wildcard) `sub`; `parent` separates them.
        for sub in ["1001", "*"] {
            let mut claims = HashMap::new();
            claims.insert("sub".to_string(), Value::String(sub.to_string()));
            claims.insert("parent".to_string(), Value::String("partner-parent".to_string()));

            let get_args = |object| Args {
                account: "sts-access-key",
                groups: &None,
                action: Action::S3Action(crate::policy::action::S3Action::GetObjectAction),
                bucket: "homes",
                conditions: &empty_conditions,
                is_owner: false,
                object,
                claims: &claims,
                deny_only: false,
            };

            assert!(resource_policy.is_allowed(&get_args("partner-parent/file")).await);
            assert!(!resource_policy.is_allowed(&get_args("corporate-parent/file")).await);
            assert!(!resource_policy.is_allowed(&get_args("1001/file")).await);

            for (prefix, expected) in [
                ("partner-parent/file", true),
                ("corporate-parent/file", false),
                ("1001/file", false),
            ] {
                let conditions = HashMap::from([("prefix".to_string(), vec![prefix.to_string()])]);
                let list_args = Args {
                    account: "sts-access-key",
                    groups: &None,
                    action: Action::S3Action(crate::policy::action::S3Action::ListBucketAction),
                    bucket: "homes",
                    conditions: &conditions,
                    is_owner: false,
                    object: "",
                    claims: &claims,
                    deny_only: false,
                };
                assert_eq!(condition_policy.is_allowed(&list_args).await, expected, "sub={sub} prefix={prefix}");
            }
        }

        // When `parent` is absent, `${aws:userid}` still falls back to `sub`.
        let sub_only_claims = HashMap::from([("sub".to_string(), Value::String("legacy-sub".to_string()))]);
        let fallback_args = Args {
            account: "sts-access-key",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::GetObjectAction),
            bucket: "homes",
            conditions: &empty_conditions,
            is_owner: false,
            object: "legacy-sub/file",
            claims: &sub_only_claims,
            deny_only: false,
        };
        assert!(resource_policy.is_allowed(&fallback_args).await);

        Ok(())
    }

    #[tokio::test]
    async fn ghsa_x93v_condition_variable_wildcards_are_literal() -> Result<()> {
        let account_policy = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": ["s3:ListBucket"],
    "Resource": ["arn:aws:s3:::homes"],
    "Condition": {"StringLike": {"s3:prefix": ["${aws:username}/*"]}}
  }]
}"#,
        )?;
        let claims = HashMap::new();
        fn list_args<'a>(
            account: &'a str,
            claims: &'a HashMap<String, Value>,
            conditions: &'a HashMap<String, Vec<String>>,
        ) -> Args<'a> {
            Args {
                account,
                groups: &None,
                action: Action::S3Action(crate::policy::action::S3Action::ListBucketAction),
                bucket: "homes",
                conditions,
                is_owner: false,
                object: "",
                claims,
                deny_only: false,
            }
        }
        let prefix_conditions = |prefix: &str| HashMap::from([("prefix".to_string(), vec![prefix.to_string()])]);

        let star_denied = prefix_conditions("tenant-b/secret");
        let star_account = list_args("*", &claims, &star_denied);
        assert!(
            !account_policy.is_allowed(&star_account).await,
            "a wildcard access key must not widen the StringLike condition"
        );
        let star_literal = prefix_conditions("*/*");
        let literal_star = list_args("*", &claims, &star_literal);
        assert!(account_policy.is_allowed(&literal_star).await);
        let question_conditions = prefix_conditions("tenant-b/secret");
        let question_account = list_args("?", &claims, &question_conditions);
        assert!(
            !account_policy.is_allowed(&question_account).await,
            "a question mark access key must not widen the StringLike condition"
        );
        let backslash_denied = prefix_conditions("tenantb/secret");
        assert!(
            !account_policy
                .is_allowed(&list_args("tenant\\b", &claims, &backslash_denied))
                .await
        );
        let backslash_literal = prefix_conditions("tenant\\b/secret");
        assert!(
            account_policy
                .is_allowed(&list_args("tenant\\b", &claims, &backslash_literal))
                .await
        );

        let claim_policy = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": ["s3:ListBucket"],
    "Resource": ["arn:aws:s3:::homes"],
    "Condition": {"StringLike": {"s3:prefix": ["${aws:userid}/*"]}}
  }]
}"#,
        )?;
        let question_claims = HashMap::from([("sub".to_string(), Value::String("?".to_string()))]);
        let claim_denied = prefix_conditions("tenant-b/secret");
        let denied = list_args("sts-access-key", &question_claims, &claim_denied);
        assert!(
            !claim_policy.is_allowed(&denied).await,
            "a wildcard claim must not widen the StringLike condition"
        );
        let claim_literal = prefix_conditions("?/secret");
        let literal = list_args("sts-access-key", &question_claims, &claim_literal);
        assert!(claim_policy.is_allowed(&literal).await);

        // ArnLike and ArnNotLike must also keep variable wildcards literal.
        let arn_like_policy = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": ["s3:GetObject"],
    "Resource": ["arn:aws:s3:::homes/*"],
    "Condition": {"ArnLike": {"aws:SourceArn": ["arn:aws:s3:::${aws:username}-bucket/*"]}}
  }]
}"#,
        )?;
        let arn_cond = |arn: &str| HashMap::from([("SourceArn".to_string(), vec![arn.to_string()])]);
        fn arn_get_args<'a>(
            account: &'a str,
            claims: &'a HashMap<String, Value>,
            conditions: &'a HashMap<String, Vec<String>>,
        ) -> Args<'a> {
            Args {
                account,
                groups: &None,
                action: Action::S3Action(crate::policy::action::S3Action::GetObjectAction),
                bucket: "homes",
                conditions,
                is_owner: false,
                object: "doc.txt",
                claims,
                deny_only: false,
            }
        }
        let other_arn = arn_cond("arn:aws:s3:::tenant-b-bucket/secret");
        assert!(
            !arn_like_policy.is_allowed(&arn_get_args("*", &claims, &other_arn)).await,
            "wildcard username must not widen ArnLike condition"
        );
        let literal_star_arn = arn_cond("arn:aws:s3:::*-bucket/secret");
        assert!(
            arn_like_policy
                .is_allowed(&arn_get_args("*", &claims, &literal_star_arn))
                .await
        );
        let other_single_char_arn = arn_cond("arn:aws:s3:::a-bucket/secret");
        assert!(
            !arn_like_policy
                .is_allowed(&arn_get_args("?", &claims, &other_single_char_arn))
                .await,
            "question-mark username must not widen ArnLike condition"
        );
        let literal_q_arn = arn_cond("arn:aws:s3:::?-bucket/secret");
        assert!(arn_like_policy.is_allowed(&arn_get_args("?", &claims, &literal_q_arn)).await);

        let arn_not_like_deny = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": ["arn:aws:s3:::homes/*"]
    },
    {
      "Effect": "Deny",
      "Action": ["s3:GetObject"],
      "Resource": ["arn:aws:s3:::homes/*"],
      "Condition": {"ArnNotLike": {"aws:SourceArn": ["arn:aws:s3:::${aws:username}-bucket/*"]}}
    }
  ]
}"#,
        )?;
        assert!(
            !arn_not_like_deny.is_allowed(&arn_get_args("*", &claims, &other_arn)).await,
            "wildcard username must not widen ArnNotLike exception on Deny"
        );
        assert!(
            arn_not_like_deny
                .is_allowed(&arn_get_args("*", &claims, &literal_star_arn))
                .await
        );

        Ok(())
    }

    #[tokio::test]
    async fn ghsa_x93v_unresolved_like_variables_fail_closed() -> Result<()> {
        let claims = HashMap::new();
        fn list_args<'a>(
            account: &'a str,
            claims: &'a HashMap<String, Value>,
            conditions: &'a HashMap<String, Vec<String>>,
        ) -> Args<'a> {
            Args {
                account,
                groups: &None,
                action: Action::S3Action(crate::policy::action::S3Action::ListBucketAction),
                bucket: "homes",
                conditions,
                is_owner: false,
                object: "",
                claims,
                deny_only: false,
            }
        }

        // 1. Allow + StringLike/ArnLike with unresolved variable, unclosed placeholder, or
        //    excessive nesting depth must never match literal `${...}` or empty anonymous `${aws:username}*`.
        let allow_like = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": ["s3:ListBucket"],
    "Resource": ["arn:aws:s3:::homes"],
    "Condition": {"StringLike": {"s3:prefix": ["${aws:userid}/*", "${aws:userid/*"]}}
  }]
}"#,
        )?;
        for raw_prefix in ["${aws:userid}/secret", "${aws:userid/secret"] {
            let cond = HashMap::from([("prefix".to_string(), vec![raw_prefix.to_string()])]);
            assert!(
                !allow_like.is_allowed(&list_args("alice", &claims, &cond)).await,
                "unresolved or malformed variable must never match as literal {raw_prefix} to grant access"
            );
            assert_eq!(
                crate::policy::probe::policy_probe_decision(&allow_like, &list_args("alice", &claims, &cond)).await,
                Some(false)
            );
        }

        let mut deep_var = "${aws:username}".to_owned();
        for _ in 0..10 {
            deep_var = format!("${{{deep_var}}}");
        }
        let deep_policy = Policy::parse_config(
            format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":["s3:ListBucket"],"Resource":["arn:aws:s3:::homes"],"Condition":{{"StringLike":{{"s3:prefix":["{deep_var}/*"]}}}}}}]}}"#
            )
            .as_bytes(),
        )?;
        for candidate in ["alice/secret", &format!("{deep_var}/secret")] {
            let cond = HashMap::from([("prefix".to_string(), vec![candidate.to_string()])]);
            assert!(
                !deep_policy.is_allowed(&list_args("alice", &claims, &cond)).await,
                "variables exceeding recursion limit must fail closed rather than matching {candidate}"
            );
        }

        let allow_empty_username = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": ["s3:ListBucket"],
    "Resource": ["arn:aws:s3:::homes"],
    "Condition": {"StringLike": {"s3:prefix": ["${aws:username}*"]}}
  }]
}"#,
        )?;
        let any_prefix = HashMap::from([("prefix".to_string(), vec!["tenant-b/secret".to_string()])]);
        assert!(
            !allow_empty_username.is_allowed(&list_args("", &claims, &any_prefix)).await,
            "empty anonymous username must not turn ${{aws:username}}* into *"
        );

        // A sibling resolved pattern in the same StringLike list still grants its own scope.
        let allow_mixed = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": ["s3:ListBucket"],
    "Resource": ["arn:aws:s3:::homes"],
    "Condition": {"StringLike": {"s3:prefix": ["${aws:userid}/*", "public/*"]}}
  }]
}"#,
        )?;
        let public_prefix = HashMap::from([("prefix".to_string(), vec!["public/readme".to_string()])]);
        assert!(allow_mixed.is_allowed(&list_args("alice", &claims, &public_prefix)).await);
        assert!(!allow_mixed.is_allowed(&list_args("alice", &claims, &any_prefix)).await);

        // 2. Allow + StringNotLike/ArnNotLike with unresolved variable must fail closed (never grant).
        let allow_not_like = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": ["s3:ListBucket"],
    "Resource": ["arn:aws:s3:::homes"],
    "Condition": {"StringNotLike": {"s3:prefix": ["${aws:userid}/*"]}}
  }]
}"#,
        )?;
        assert!(
            !allow_not_like.is_allowed(&list_args("alice", &claims, &any_prefix)).await,
            "unresolved StringNotLike on Allow must not broaden access"
        );

        // 3. Deny + StringLike and Deny + StringNotLike with unresolved variable must fail closed
        //    (never suppress Deny or match literal `${...}` on Deny to fail open).
        let deny_like = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": ["arn:aws:s3:::homes"]},
    {
      "Effect": "Deny",
      "Action": ["s3:ListBucket"],
      "Resource": ["arn:aws:s3:::homes"],
      "Condition": {"StringLike": {"s3:prefix": ["${aws:userid}/*"]}}
    }
  ]
}"#,
        )?;
        assert!(
            !deny_like.is_allowed(&list_args("alice", &claims, &any_prefix)).await,
            "unresolved StringLike on Deny must fail closed"
        );

        let deny_not_like = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": ["arn:aws:s3:::homes"]},
    {
      "Effect": "Deny",
      "Action": ["s3:ListBucket"],
      "Resource": ["arn:aws:s3:::homes"],
      "Condition": {"StringNotLike": {"s3:prefix": ["${aws:userid}/*"]}}
    }
  ]
}"#,
        )?;
        let literal_placeholder_prefix = HashMap::from([("prefix".to_string(), vec!["${aws:userid}/secret".to_string()])]);
        assert!(
            !deny_not_like
                .is_allowed(&list_args("alice", &claims, &literal_placeholder_prefix))
                .await,
            "unresolved StringNotLike on Deny must not match literal ${{...}} and fail open"
        );
        assert!(!deny_not_like.is_allowed(&list_args("alice", &claims, &any_prefix)).await);

        // 4. BucketPolicy Allow/Deny parity when common-key variables are unresolved.
        let bp_deny: BucketPolicy = serde_json::from_str(
            r#"{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Principal": {"AWS": "*"}, "Action": "s3:ListBucket", "Resource": "arn:aws:s3:::homes"},
    {
      "Effect": "Deny",
      "Principal": {"AWS": "*"},
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::homes",
      "Condition": {"StringNotLike": {"s3:prefix": ["${aws:username}/*"]}}
    }
  ]
}"#,
        )?;
        let bp_literal_cond = HashMap::from([("prefix".to_string(), vec!["${aws:username}/secret".to_string()])]);
        let bp_args = BucketPolicyArgs {
            account: "",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::ListBucketAction),
            bucket: "homes",
            conditions: &bp_literal_cond,
            is_owner: false,
            object: "",
        };
        assert!(!bp_deny.is_allowed(&bp_args).await);
        assert_eq!(crate::policy::probe::bucket_policy_probe_decision(&bp_deny, &bp_args).await, Some(false));

        Ok(())
    }

    #[tokio::test]
    async fn test_aws_policy_variables_concatenation() -> Result<()> {
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": ["arn:aws:s3:::${aws:username}-${aws:userid}-bucket"]
    }
  ]
}
"#;

        let policy = Policy::parse_config(data.as_bytes())?;

        let mut claims = HashMap::new();
        claims.insert("username".to_string(), Value::String("testuser".to_string()));
        claims.insert("sub".to_string(), Value::String("AIDACKCEVSQ6C2EXAMPLE".to_string()));

        let conditions = HashMap::new();

        // Test allowed case
        let args1 = Args {
            account: "testuser",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::ListBucketAction),
            bucket: "testuser-AIDACKCEVSQ6C2EXAMPLE-bucket",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };

        // Test denied case
        let args2 = Args {
            account: "testuser",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::ListBucketAction),
            bucket: "otheruser-AIDACKCEVSQ6C2EXAMPLE-bucket",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };

        assert!(pollster::block_on(policy.is_allowed(&args1)));
        assert!(!pollster::block_on(policy.is_allowed(&args2)));

        Ok(())
    }

    #[tokio::test]
    async fn test_aws_policy_variables_nested() -> Result<()> {
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": ["arn:aws:s3:::${${aws:PrincipalType}-${aws:userid}}"]
    }
  ]
}
"#;

        let policy = Policy::parse_config(data.as_bytes())?;

        let mut claims = HashMap::new();
        claims.insert("sub".to_string(), Value::String("AIDACKCEVSQ6C2EXAMPLE".to_string()));
        // For PrincipalType, it will default to "User" when not explicitly set

        let conditions = HashMap::new();

        // Test allowed case
        let args1 = Args {
            account: "testuser",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::ListBucketAction),
            bucket: "User-AIDACKCEVSQ6C2EXAMPLE",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };

        // Test denied case
        let args2 = Args {
            account: "testuser",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::ListBucketAction),
            bucket: "User-OTHERUSER",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };

        assert!(pollster::block_on(policy.is_allowed(&args1)));
        assert!(!pollster::block_on(policy.is_allowed(&args2)));

        Ok(())
    }

    #[tokio::test]
    async fn test_aws_policy_variables_multi_value() -> Result<()> {
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": ["arn:aws:s3:::${aws:username}-bucket"]
    }
  ]
}
"#;

        let policy = Policy::parse_config(data.as_bytes())?;

        let mut claims = HashMap::new();
        // Test with array value for username
        claims.insert(
            "username".to_string(),
            Value::Array(vec![Value::String("user1".to_string()), Value::String("user2".to_string())]),
        );

        let conditions = HashMap::new();

        let args1 = Args {
            account: "user1",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::ListBucketAction),
            bucket: "user1-bucket",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };

        let args2 = Args {
            account: "user2",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::ListBucketAction),
            bucket: "user2-bucket",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };

        // Either user1 or user2 should be allowed
        assert!(pollster::block_on(policy.is_allowed(&args1)) || pollster::block_on(policy.is_allowed(&args2)));

        Ok(())
    }

    #[test]
    fn test_statement_with_only_notresource_is_valid() {
        // Test: A statement with only NotResource (and no Resource) is valid
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "NotResource": ["arn:aws:s3:::mybucket/private/*"]
    }
  ]
}
"#;

        let result = Policy::parse_config(data.as_bytes());
        assert!(result.is_ok(), "Statement with only NotResource should be valid");
    }

    #[test]
    fn test_statement_with_both_resource_and_notresource_is_invalid() {
        // Test: A statement with both Resource and NotResource returns BothResourceAndNotResource error
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": ["arn:aws:s3:::mybucket/public/*"],
      "NotResource": ["arn:aws:s3:::mybucket/private/*"]
    }
  ]
}
"#;

        let result = Policy::parse_config(data.as_bytes());
        assert!(result.is_err(), "Statement with both Resource and NotResource should be invalid");

        assert!(
            matches!(result.as_ref().unwrap_err(), Error::PolicyError(IamError::BothResourceAndNotResource)),
            "Error should be BothResourceAndNotResource, got: {:?}",
            result.unwrap_err()
        );
    }

    #[test]
    fn test_statement_with_only_notaction_is_valid() {
        // IAM allows a statement with only NotAction (no Action). Deserialization should accept
        // missing "Action" (default to empty) and validate when exactly one of Action/NotAction is set.
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "NotAction": ["s3:DeleteBucket", "s3:DeleteObject"],
      "Resource": ["arn:aws:s3:::mybucket/*"]
    }
  ]
}
"#;

        let result = Policy::parse_config(data.as_bytes());
        assert!(result.is_ok(), "Statement with only NotAction should be valid, got: {:?}", result.err());
        let policy = result.unwrap();
        assert_eq!(policy.statements.len(), 1);
        assert!(policy.statements[0].actions.is_empty());
        assert!(!policy.statements[0].not_actions.is_empty());

        // Round-trip: serialization must omit empty Action so re-parse does not violate both-Action-and-NotAction
        let json = serde_json::to_string(&policy).expect("Should serialize");
        let round_tripped = Policy::parse_config(json.as_bytes());
        assert!(
            round_tripped.is_ok(),
            "NotAction-only statement must round-trip without gaining Action: {}",
            round_tripped.unwrap_err()
        );
        let parsed: serde_json::Value = serde_json::from_str(&json).expect("JSON valid");
        let stmt = &parsed["Statement"][0];
        assert!(
            !stmt
                .get("Action")
                .is_some_and(|v| v.as_array().map(|a| a.is_empty()).unwrap_or(false)),
            "Serialized JSON must not contain empty Action for NotAction-only statement"
        );
    }

    #[test]
    fn test_parse_empty_policy_object_as_implied_policy() {
        let policy = Policy::parse_config(b"{}").expect("empty JSON object should parse");

        assert!(policy.version.is_empty());
        assert!(policy.statements.is_empty());
    }

    #[test]
    fn test_statement_with_both_action_and_notaction_is_invalid() {
        // Test: A statement with both Action and NotAction returns BothActionAndNotAction error
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "NotAction": ["s3:DeleteObject"],
      "Resource": ["arn:aws:s3:::mybucket/*"]
    }
  ]
}
"#;

        let result = Policy::parse_config(data.as_bytes());
        assert!(result.is_err(), "Statement with both Action and NotAction should be invalid");

        assert!(
            matches!(result.as_ref().unwrap_err(), Error::PolicyError(IamError::BothActionAndNotAction)),
            "Error should be BothActionAndNotAction, got: {:?}",
            result.unwrap_err()
        );
    }

    #[test]
    fn test_statement_with_neither_action_nor_notaction_is_invalid() {
        // Statement with both Action and NotAction omitted (both default to empty) fails validation.
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Resource": ["arn:aws:s3:::mybucket/*"]
    }
  ]
}
"#;

        let result = Policy::parse_config(data.as_bytes());
        assert!(result.is_err(), "Statement with neither Action nor NotAction should be invalid");

        assert!(
            matches!(result.as_ref().unwrap_err(), Error::PolicyError(IamError::NonAction)),
            "Error should be NonAction, got: {:?}",
            result.unwrap_err()
        );
    }

    #[test]
    fn test_statement_with_neither_resource_nor_notresource_is_invalid() {
        // Test: A statement with neither Resource nor NotResource returns NonResource error
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"]
    }
  ]
}
"#;

        let result = Policy::parse_config(data.as_bytes());
        assert!(result.is_err(), "Statement with neither Resource nor NotResource should be invalid");

        assert!(
            matches!(result.as_ref().unwrap_err(), Error::PolicyError(IamError::NonResource)),
            "Error should be NonResource, got: {:?}",
            result.unwrap_err()
        );
    }

    #[test]
    fn test_admin_statement_without_resource_is_valid() {
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["admin:ServerInfo"]
    }
  ]
}
"#;

        let result = Policy::parse_config(data.as_bytes());
        assert!(
            result.is_ok(),
            "Admin-only Action statement without Resource should be valid, got: {:?}",
            result.err()
        );
    }

    #[tokio::test]
    async fn test_table_location_claim_is_limited_to_the_physical_prefix() -> Result<()> {
        use crate::policy::action::{Action, AdminAction};

        let policy = Policy::parse_config(
            br#"{
                "Version": "2012-10-17",
                "Statement": [
                    {"Effect": "Allow", "Action": "admin:CreateTable", "Resource": "arn:aws:s3:::warehouse/namespaces/lab"},
                    {"Effect": "Allow", "Action": "admin:ClaimTableLocation", "Resource": [
                        "arn:aws:s3:::warehouse/owned", "arn:aws:s3:::warehouse/owned/*"
                    ]},
                    {"Effect": "Deny", "Action": "admin:ClaimTableLocation", "Resource": [
                        "arn:aws:s3:::warehouse/owned/private", "arn:aws:s3:::warehouse/owned/private/*"
                    ]}
                ]
            }"#,
        )?;
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let groups = None;
        for (bucket, object, allowed) in [
            ("warehouse", "owned", true),
            ("warehouse", "owned/", true),
            ("warehouse", "owned/child/", true),
            ("warehouse", "owned/private/", false),
            ("warehouse", "owned2/", false),
            ("warehouse", "shared/", false),
            ("warehouse", "namespaces/lab", false),
            ("another-warehouse", "owned/", false),
        ] {
            let args = Args {
                account: "creator",
                groups: &groups,
                action: Action::AdminAction(AdminAction::ClaimTableLocationAction),
                bucket,
                conditions: &conditions,
                is_owner: false,
                object,
                claims: &claims,
                deny_only: false,
            };
            assert_eq!(policy.is_allowed(&args).await, allowed, "{bucket}/{object}");
        }
        Ok(())
    }

    async fn assert_catalog_migration_policy_matrix(data: &[u8], cases: &[(&str, AdminAction, bool)]) -> Result<()> {
        let policy = Policy::parse_config(data)?;
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let groups = None;
        for (bucket, action, expected) in cases {
            let args = Args {
                account: "catalog-migration-operator",
                groups: &groups,
                action: Action::AdminAction(*action),
                bucket,
                conditions: &conditions,
                is_owner: false,
                object: "",
                claims: &claims,
                deny_only: false,
            };
            assert_eq!(policy.is_allowed(&args).await, *expected, "{action:?} on warehouse {bucket:?}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn catalog_migration_allow_resource_is_limited_to_the_requested_warehouse() -> Result<()> {
        assert_catalog_migration_policy_matrix(
            br#"{
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Action": "admin:MigrateTableCatalog",
                    "Resource": "arn:aws:s3:::warehouse-a"
                }]
            }"#,
            &[
                ("warehouse-a", AdminAction::MigrateTableCatalogAction, true),
                ("warehouse-b", AdminAction::MigrateTableCatalogAction, false),
                ("", AdminAction::MigrateTableCatalogAction, false),
            ],
        )
        .await
    }

    #[tokio::test]
    async fn catalog_migration_allow_not_resource_excludes_only_the_named_warehouse() -> Result<()> {
        assert_catalog_migration_policy_matrix(
            br#"{
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Action": "admin:MigrateTableCatalog",
                    "NotResource": "arn:aws:s3:::warehouse-b"
                }]
            }"#,
            &[
                ("warehouse-a", AdminAction::MigrateTableCatalogAction, true),
                ("warehouse-b", AdminAction::MigrateTableCatalogAction, false),
                ("warehouse-c", AdminAction::MigrateTableCatalogAction, true),
            ],
        )
        .await
    }

    #[tokio::test]
    async fn catalog_migration_explicit_deny_resource_does_not_spread_to_other_warehouses() -> Result<()> {
        assert_catalog_migration_policy_matrix(
            br#"{
                "Version": "2012-10-17",
                "Statement": [
                    {"Effect": "Allow", "Action": "admin:*", "Resource": "*"},
                    {"Effect": "Deny", "Action": "admin:MigrateTableCatalog", "Resource": "arn:aws:s3:::warehouse-b"}
                ]
            }"#,
            &[
                ("warehouse-a", AdminAction::MigrateTableCatalogAction, true),
                ("warehouse-b", AdminAction::MigrateTableCatalogAction, false),
                ("warehouse-c", AdminAction::MigrateTableCatalogAction, true),
                ("warehouse-b", AdminAction::ServerInfoAdminAction, true),
            ],
        )
        .await
    }

    #[tokio::test]
    async fn catalog_migration_explicit_deny_not_resource_preserves_its_exception() -> Result<()> {
        assert_catalog_migration_policy_matrix(
            br#"{
                "Version": "2012-10-17",
                "Statement": [
                    {"Effect": "Allow", "Action": "admin:*", "Resource": "*"},
                    {"Effect": "Deny", "Action": "admin:MigrateTableCatalog", "NotResource": "arn:aws:s3:::warehouse-a"}
                ]
            }"#,
            &[
                ("warehouse-a", AdminAction::MigrateTableCatalogAction, true),
                ("warehouse-b", AdminAction::MigrateTableCatalogAction, false),
                ("warehouse-c", AdminAction::MigrateTableCatalogAction, false),
                ("warehouse-b", AdminAction::ServerInfoAdminAction, true),
            ],
        )
        .await
    }

    #[tokio::test]
    async fn catalog_migration_admin_wildcard_still_honors_the_requested_action_scope() -> Result<()> {
        assert_catalog_migration_policy_matrix(
            br#"{
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Action": "admin:*",
                    "Resource": "arn:aws:s3:::warehouse-a"
                }]
            }"#,
            &[
                ("warehouse-a", AdminAction::MigrateTableCatalogAction, true),
                ("warehouse-b", AdminAction::MigrateTableCatalogAction, false),
                ("", AdminAction::MigrateTableCatalogAction, false),
                ("warehouse-b", AdminAction::ServerInfoAdminAction, true),
                ("", AdminAction::GetTableCatalogAction, false),
            ],
        )
        .await
    }

    #[tokio::test]
    async fn get_table_catalog_allow_resource_is_limited_to_the_requested_warehouse() -> Result<()> {
        assert_catalog_migration_policy_matrix(
            br#"{
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Action": "admin:GetTableCatalog",
                    "Resource": "arn:aws:s3:::warehouse-a"
                }]
            }"#,
            &[
                ("warehouse-a", AdminAction::GetTableCatalogAction, true),
                ("warehouse-b", AdminAction::GetTableCatalogAction, false),
                ("", AdminAction::GetTableCatalogAction, false),
            ],
        )
        .await
    }

    #[tokio::test]
    async fn get_table_catalog_explicit_deny_resource_blocks_only_that_warehouse() -> Result<()> {
        assert_catalog_migration_policy_matrix(
            br#"{
                "Version": "2012-10-17",
                "Statement": [
                    {"Effect": "Allow", "Action": "admin:GetTableCatalog", "Resource": "*"},
                    {"Effect": "Deny", "Action": "admin:GetTableCatalog", "Resource": "arn:aws:s3:::warehouse-b"}
                ]
            }"#,
            &[
                ("warehouse-a", AdminAction::GetTableCatalogAction, true),
                ("warehouse-b", AdminAction::GetTableCatalogAction, false),
                ("warehouse-c", AdminAction::GetTableCatalogAction, true),
            ],
        )
        .await
    }

    #[tokio::test]
    async fn catalog_migration_resource_free_admin_grants_keep_their_global_behavior() -> Result<()> {
        assert_catalog_migration_policy_matrix(
            br#"{
                "Version": "2012-10-17",
                "Statement": [{"Effect": "Allow", "Action": "admin:MigrateTableCatalog"}]
            }"#,
            &[
                ("warehouse-a", AdminAction::MigrateTableCatalogAction, true),
                ("warehouse-b", AdminAction::MigrateTableCatalogAction, true),
                ("", AdminAction::MigrateTableCatalogAction, true),
            ],
        )
        .await
    }

    #[tokio::test]
    async fn test_table_admin_action_with_resource_is_limited_to_bucket() -> Result<()> {
        use crate::policy::action::{Action, AdminAction};

        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["admin:GetTableMetadata"],
      "Resource": ["arn:aws:s3:::warehouse-a"]
    }
  ]
}
"#;

        let policy = Policy::parse_config(data.as_bytes())?;
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let groups = None;

        let matching_args = Args {
            account: "testuser",
            groups: &groups,
            action: Action::AdminAction(AdminAction::GetTableMetadataAction),
            bucket: "warehouse-a",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };
        assert!(
            policy.is_allowed(&matching_args).await,
            "table admin action should allow the explicitly granted warehouse bucket"
        );

        let mismatched_args = Args {
            account: "testuser",
            groups: &groups,
            action: Action::AdminAction(AdminAction::GetTableMetadataAction),
            bucket: "warehouse-b",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };
        assert!(
            !policy.is_allowed(&mismatched_args).await,
            "table admin action must not ignore Resource when the request targets a different warehouse bucket"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_table_admin_action_with_resource_is_limited_to_table_object_scope() -> Result<()> {
        use crate::policy::action::{Action, AdminAction};

        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["admin:GetTableMetadata"],
      "Resource": ["arn:aws:s3:::warehouse-a/namespaces/analytics/tables/events"]
    }
  ]
}
"#;

        let policy = Policy::parse_config(data.as_bytes())?;
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let groups = None;

        let matching_args = Args {
            account: "testuser",
            groups: &groups,
            action: Action::AdminAction(AdminAction::GetTableMetadataAction),
            bucket: "warehouse-a",
            conditions: &conditions,
            is_owner: false,
            object: "namespaces/analytics/tables/events",
            claims: &claims,
            deny_only: false,
        };
        assert!(
            policy.is_allowed(&matching_args).await,
            "table admin action should allow the explicitly granted table resource"
        );

        let namespace_only_args = Args {
            account: "testuser",
            groups: &groups,
            action: Action::AdminAction(AdminAction::GetTableMetadataAction),
            bucket: "warehouse-a",
            conditions: &conditions,
            is_owner: false,
            object: "namespaces/analytics",
            claims: &claims,
            deny_only: false,
        };
        assert!(
            !policy.is_allowed(&namespace_only_args).await,
            "table admin action must not match a namespace-only resource when a table resource is required"
        );

        let other_table_args = Args {
            account: "testuser",
            groups: &groups,
            action: Action::AdminAction(AdminAction::GetTableMetadataAction),
            bucket: "warehouse-a",
            conditions: &conditions,
            is_owner: false,
            object: "namespaces/analytics/tables/orders",
            claims: &claims,
            deny_only: false,
        };
        assert!(
            !policy.is_allowed(&other_table_args).await,
            "table admin action must not match a different table resource"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_table_admin_action_with_not_resource_excludes_bucket() -> Result<()> {
        use crate::policy::action::{Action, AdminAction};

        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["admin:GetTableMetadata"],
      "NotResource": ["arn:aws:s3:::warehouse-b"]
    }
  ]
}
"#;

        let policy = Policy::parse_config(data.as_bytes())?;
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let groups = None;

        let allowed_args = Args {
            account: "testuser",
            groups: &groups,
            action: Action::AdminAction(AdminAction::GetTableMetadataAction),
            bucket: "warehouse-a",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };
        assert!(
            policy.is_allowed(&allowed_args).await,
            "table admin NotResource should allow a warehouse outside the excluded bucket"
        );

        let excluded_args = Args {
            account: "testuser",
            groups: &groups,
            action: Action::AdminAction(AdminAction::GetTableMetadataAction),
            bucket: "warehouse-b",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };
        assert!(
            !policy.is_allowed(&excluded_args).await,
            "table admin NotResource should deny the excluded warehouse bucket"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_non_table_admin_action_keeps_unscoped_resource_behavior() -> Result<()> {
        use crate::policy::action::{Action, AdminAction};

        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["admin:ServerInfo"],
      "Resource": ["arn:aws:s3:::warehouse-a"]
    }
  ]
}
"#;

        let policy = Policy::parse_config(data.as_bytes())?;
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let groups = None;

        let args = Args {
            account: "testuser",
            groups: &groups,
            action: Action::AdminAction(AdminAction::ServerInfoAdminAction),
            bucket: "warehouse-b",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };
        assert!(
            policy.is_allowed(&args).await,
            "existing non-table admin actions should preserve resource-independent evaluation"
        );

        Ok(())
    }

    #[tokio::test]
    async fn bucket_metadata_actions_distinguish_global_and_bucket_grants() -> Result<()> {
        use crate::policy::action::{Action, AdminAction};

        let conditions = HashMap::new();
        let claims = HashMap::new();
        let groups = None;
        for action in [
            AdminAction::ImportBucketMetadataAction,
            AdminAction::ExportBucketMetadataAction,
            AdminAction::RecoverOrphanedBucketAction,
        ] {
            let action_name = <&str>::from(action);
            let parse = |statements: serde_json::Value| {
                Policy::parse_config(
                    serde_json::json!({"Version":"2012-10-17","Statement": statements})
                        .to_string()
                        .as_bytes(),
                )
            };
            let scoped = parse(serde_json::json!([{
                "Effect":"Allow","Action":[action_name],"Resource":["arn:aws:s3:::allowed-bucket"]
            }]))?;
            let global = parse(serde_json::json!([{"Effect":"Allow","Action":[action_name]}]))?;
            let denied = parse(serde_json::json!([
                {"Effect":"Allow","Action":[action_name],"Resource":["*"]},
                {"Effect":"Deny","Action":[action_name],"Resource":["arn:aws:s3:::other-bucket"]}
            ]))?;
            for bucket in ["allowed-bucket", "other-bucket", ""] {
                let args = Args {
                    account: "testuser",
                    groups: &groups,
                    action: Action::AdminAction(action),
                    bucket,
                    conditions: &conditions,
                    is_owner: false,
                    object: "",
                    claims: &claims,
                    deny_only: false,
                };
                assert!(global.is_allowed(&args).await);
                assert_eq!(scoped.is_allowed(&args).await, bucket == "allowed-bucket", "{action_name} allow {bucket}");
                assert_eq!(denied.is_allowed(&args).await, bucket != "other-bucket", "{action_name} deny {bucket}");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn ghsa_cq6h_bucket_scoped_admin_actions_enforce_resource_bounds() -> Result<()> {
        use crate::policy::action::{Action, AdminAction};

        let conditions = HashMap::new();
        let claims = HashMap::new();
        let groups = None;

        for (action_name, action) in [
            ("admin:SetBucketQuota", AdminAction::SetBucketQuotaAdminAction),
            ("admin:GetBucketTarget", AdminAction::GetBucketTargetAction),
            ("admin:SetBucketTarget", AdminAction::SetBucketTargetAction),
            ("admin:SetBucketOnDemandMigration", AdminAction::SetBucketOnDemandMigrationAction),
            ("admin:GetBucketOnDemandMigration", AdminAction::GetBucketOnDemandMigrationAction),
            ("admin:ReplicationDiff", AdminAction::ReplicationDiff),
            ("admin:RepairReplicationMetadata", AdminAction::RepairReplicationMetadata),
            ("admin:GetReplicationMetrics", AdminAction::GetReplicationMetricsAction),
            ("admin:ImportBucketMetadata", AdminAction::ImportBucketMetadataAction),
            ("admin:ExportBucketMetadata", AdminAction::ExportBucketMetadataAction),
            ("admin:RecoverOrphanedBucket", AdminAction::RecoverOrphanedBucketAction),
            ("admin:ConfigUpdate", AdminAction::ConfigUpdateAdminAction),
            ("admin:DescribeBatchJob", AdminAction::DescribeBatchJobAction),
            ("admin:StartBatchJob", AdminAction::StartBatchJobAction),
            ("admin:CancelBatchJob", AdminAction::CancelBatchJobAction),
            ("admin:ListBatchJobs", AdminAction::ListBatchJobsAction),
            ("admin:ForceUnlock", AdminAction::ForceUnlockAdminAction),
            ("admin:Heal", AdminAction::HealAdminAction),
            ("admin:SetTier", AdminAction::SetTierAction),
            ("admin:ListTier", AdminAction::ListTierAction),
        ] {
            let scoped_doc = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":["{action_name}"],"Resource":["arn:aws:s3:::allowed-bucket"]}}]}}"#
            );
            let scoped = Policy::parse_config(scoped_doc.as_bytes())?;
            let allowed_args = Args {
                account: "testuser",
                groups: &groups,
                action: Action::AdminAction(action),
                bucket: "allowed-bucket",
                conditions: &conditions,
                is_owner: false,
                object: "",
                claims: &claims,
                deny_only: false,
            };
            assert!(
                scoped.is_allowed(&allowed_args).await,
                "{action_name} must allow the bucket named in Resource"
            );

            for denied_bucket in ["other-bucket", ""] {
                let denied_args = Args {
                    bucket: denied_bucket,
                    ..allowed_args
                };
                assert!(
                    !scoped.is_allowed(&denied_args).await,
                    "{action_name} scoped to allowed-bucket must deny bucket `{denied_bucket}`"
                );
            }

            let denied_doc = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":["{action_name}"],"Resource":["*"]}},{{"Effect":"Deny","Action":["{action_name}"],"Resource":["arn:aws:s3:::victim-bucket/*"]}}]}}"#
            );
            let denied_policy = Policy::parse_config(denied_doc.as_bytes())?;
            assert!(
                denied_policy.is_allowed(&allowed_args).await,
                "{action_name} broad allow must keep allowed-bucket"
            );
            let victim = Args {
                bucket: "victim-bucket",
                object: "secret",
                ..allowed_args
            };
            assert!(
                !denied_policy.is_allowed(&victim).await,
                "{action_name} must honor a Deny on the victim bucket ARN"
            );
            let victim_bucket = Args {
                bucket: "victim-bucket",
                object: "",
                ..allowed_args
            };
            assert!(
                !denied_policy.is_allowed(&victim_bucket).await,
                "{action_name} must honor a bucket wildcard Deny for a bucket-scoped request"
            );

            let scoped_wildcard_doc = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":["{action_name}"],"Resource":["arn:aws:s3:::allowed-bucket/*"]}}]}}"#
            );
            let scoped_wildcard = Policy::parse_config(scoped_wildcard_doc.as_bytes())?;
            assert!(
                scoped_wildcard.is_allowed(&allowed_args).await,
                "{action_name} bucket wildcard Resource must allow the bucket-scoped request"
            );
            let other = Args {
                bucket: "other-bucket",
                ..allowed_args
            };
            assert!(
                !scoped_wildcard.is_allowed(&other).await,
                "{action_name} bucket wildcard Resource must deny another bucket"
            );

            let not_resource_doc = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":["{action_name}"],"NotResource":["arn:aws:s3:::victim-bucket/*"]}}]}}"#
            );
            let not_resource = Policy::parse_config(not_resource_doc.as_bytes())?;
            assert!(
                not_resource.is_allowed(&allowed_args).await,
                "{action_name} NotResource grant must keep allowed-bucket"
            );
            assert!(
                !not_resource.is_allowed(&victim).await,
                "{action_name} must exclude a victim bucket named in NotResource"
            );
            assert!(
                !not_resource.is_allowed(&victim_bucket).await,
                "{action_name} bucket wildcard NotResource must exclude the victim bucket"
            );

            // Bare-bucket Deny (`arn:aws:s3:::victim-bucket`) and bare-bucket
            // NotResource must also block/exclude both bucket-only and
            // object/prefix-scoped admin requests on `victim-bucket`.
            let bare_denied_doc = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":["{action_name}"],"Resource":["*"]}},{{"Effect":"Deny","Action":["{action_name}"],"Resource":["arn:aws:s3:::victim-bucket"]}}]}}"#
            );
            let bare_denied = Policy::parse_config(bare_denied_doc.as_bytes())?;
            assert!(
                bare_denied.is_allowed(&allowed_args).await,
                "{action_name} bare-bucket Deny must keep allowed-bucket"
            );
            assert!(
                !bare_denied.is_allowed(&victim_bucket).await,
                "{action_name} bare-bucket Deny must block bucket-scoped request"
            );
            assert!(
                !bare_denied.is_allowed(&victim).await,
                "{action_name} bare-bucket Deny must block object/prefix-scoped request"
            );

            let bare_not_resource_doc = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":["{action_name}"],"NotResource":["arn:aws:s3:::victim-bucket"]}}]}}"#
            );
            let bare_not_resource = Policy::parse_config(bare_not_resource_doc.as_bytes())?;
            assert!(
                bare_not_resource.is_allowed(&allowed_args).await,
                "{action_name} bare-bucket NotResource must keep allowed-bucket"
            );
            assert!(
                !bare_not_resource.is_allowed(&victim_bucket).await,
                "{action_name} bare-bucket NotResource must exclude victim-bucket"
            );
            assert!(
                !bare_not_resource.is_allowed(&victim).await,
                "{action_name} bare-bucket NotResource must exclude objects/prefixes in victim-bucket"
            );

            // Red-Team path-cleaning escape attempts (`../allowed-bucket/secret`, `a/..`, `.`)
            // must never cross into `allowed-bucket` or evade a `victim-bucket` Deny / NotResource.
            let deny_except_allowed_doc = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":["{action_name}"],"Resource":["*"]}},{{"Effect":"Deny","Action":["{action_name}"],"NotResource":["arn:aws:s3:::allowed-bucket/*"]}}]}}"#
            );
            let deny_except_allowed = Policy::parse_config(deny_except_allowed_doc.as_bytes())?;
            for traversal_object in ["../allowed-bucket/secret", "sub/../../allowed-bucket/secret", "a/..", "."] {
                let escaped = Args {
                    bucket: "victim-bucket",
                    object: traversal_object,
                    ..allowed_args
                };
                assert!(
                    !scoped_wildcard.is_allowed(&escaped).await,
                    "{action_name} traversal `{traversal_object}` must not match allowed-bucket/*"
                );
                assert!(
                    !denied_policy.is_allowed(&escaped).await,
                    "{action_name} traversal `{traversal_object}` must not evade victim-bucket/* Deny"
                );
                assert!(
                    !bare_denied.is_allowed(&escaped).await,
                    "{action_name} traversal `{traversal_object}` must not evade victim-bucket Deny"
                );
                assert!(
                    !not_resource.is_allowed(&escaped).await,
                    "{action_name} traversal `{traversal_object}` must not evade victim-bucket/* NotResource"
                );
                assert!(
                    !deny_except_allowed.is_allowed(&escaped).await,
                    "{action_name} traversal `{traversal_object}` must not jump into NotResource exemption"
                );
            }

            // Built-in `consoleAdmin` plus `Resource: ["arn:aws:s3:::*"]` and `Resource: ["*"]`
            // must keep authorizing global (`bucket == ""`) and scoped admin calls.
            let console_admin = &crate::policy::default::DEFAULT_POLICIES
                .iter()
                .find(|(name, _)| *name == "consoleAdmin")
                .expect("built-in consoleAdmin policy")
                .1;
            let s3_wildcard_doc = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":["{action_name}"],"Resource":["arn:aws:s3:::*"]}}]}}"#
            );
            let s3_wildcard = Policy::parse_config(s3_wildcard_doc.as_bytes())?;
            let star_doc = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":["{action_name}"],"Resource":["*"]}}]}}"#
            );
            let star = Policy::parse_config(star_doc.as_bytes())?;
            let unscoped_doc =
                format!(r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":["{action_name}"]}}]}}"#);
            let unscoped = Policy::parse_config(unscoped_doc.as_bytes())?;
            for (bucket, object) in [
                ("allowed-bucket", ""),
                ("allowed-bucket", "key"),
                ("other-bucket", ""),
                ("", ""),
            ] {
                let args = Args {
                    bucket,
                    object,
                    ..allowed_args
                };
                for (label, policy) in [
                    ("consoleAdmin", console_admin),
                    ("arn:aws:s3:::*", &s3_wildcard),
                    ("*", &star),
                    ("resource-less", &unscoped),
                ] {
                    assert!(
                        policy.is_allowed(&args).await,
                        "{label} {action_name} must keep authorizing `{bucket}/{object}`"
                    );
                }
            }
        }

        let inspect_doc = r#"{
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": ["admin:InspectData"],
                    "Resource": ["arn:aws:s3:::allowed-bucket/public/*"]
                }
            ]
        }"#;
        let inspect_policy = Policy::parse_config(inspect_doc.as_bytes())?;
        let base_inspect = Args {
            account: "testuser",
            groups: &groups,
            action: Action::AdminAction(AdminAction::InspectDataAction),
            bucket: "allowed-bucket",
            conditions: &conditions,
            is_owner: false,
            object: "public/report.txt",
            claims: &claims,
            deny_only: false,
        };
        assert!(
            inspect_policy.is_allowed(&base_inspect).await,
            "InspectData must allow objects under the granted prefix"
        );
        for (bucket, object) in [
            ("allowed-bucket", "private/secret.txt"),
            ("other-bucket", "public/report.txt"),
            ("", ""),
        ] {
            let denied = Args {
                bucket,
                object,
                ..base_inspect
            };
            assert!(
                !inspect_policy.is_allowed(&denied).await,
                "InspectData must deny `{bucket}/{object}` outside the granted resource"
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn ghsa_6277_bucket_scoped_inspect_data_honors_bucket_wildcard_resources() -> Result<()> {
        use crate::policy::action::{Action, AdminAction};

        let conditions = HashMap::new();
        let claims = HashMap::new();
        let groups = None;
        let bucket_scope = Args {
            account: "testuser",
            groups: &groups,
            action: Action::AdminAction(AdminAction::InspectDataAction),
            bucket: "allowed-bucket",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };

        let wildcard_allow_doc = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:InspectData"],"Resource":["arn:aws:s3:::allowed-bucket/*"]}]}"#;
        let wildcard_allow = Policy::parse_config(wildcard_allow_doc.as_bytes())?;
        assert!(
            wildcard_allow.is_allowed(&bucket_scope).await,
            "InspectData bucket scope must match a bucket wildcard Allow"
        );
        let other = Args {
            bucket: "other-bucket",
            ..bucket_scope
        };
        assert!(
            !wildcard_allow.is_allowed(&other).await,
            "InspectData bucket wildcard Allow must not match another bucket"
        );

        let deny_doc = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:InspectData"],"Resource":["*"]},{"Effect":"Deny","Action":["admin:InspectData"],"Resource":["arn:aws:s3:::restricted/*"]}]}"#;
        let deny = Policy::parse_config(deny_doc.as_bytes())?;
        let restricted_bucket = Args {
            bucket: "restricted",
            ..bucket_scope
        };
        assert!(
            !deny.is_allowed(&restricted_bucket).await,
            "InspectData bucket scope must honor a bucket wildcard Deny"
        );
        let restricted_object = Args {
            object: "secret.bin",
            ..restricted_bucket
        };
        assert!(
            !deny.is_allowed(&restricted_object).await,
            "InspectData object scope must honor a bucket wildcard Deny"
        );
        assert!(
            deny.is_allowed(&bucket_scope).await,
            "InspectData broad Allow must keep the non-denied bucket"
        );

        for narrow_pattern in ["arn:aws:s3:::allowed-bucket/?", "arn:aws:s3:::allowed-bucket/prefix/*"] {
            let narrow_doc = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":["admin:InspectData"],"Resource":["{narrow_pattern}"]}}]}}"#
            );
            let narrow = Policy::parse_config(narrow_doc.as_bytes())?;
            assert!(
                !narrow.is_allowed(&bucket_scope).await,
                "narrow object pattern `{narrow_pattern}` must not widen to bucket-wide InspectData"
            );
        }

        let not_resource_allow = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:InspectData"],"NotResource":["arn:aws:s3:::restricted/*"]}]}"#,
        )?;
        assert!(
            !not_resource_allow.is_allowed(&restricted_bucket).await,
            "NotResource bucket wildcard on Allow must exclude the restricted bucket"
        );
        assert!(
            not_resource_allow.is_allowed(&bucket_scope).await,
            "NotResource bucket wildcard on Allow must allow other buckets"
        );

        let not_resource_deny = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:InspectData"],"Resource":["*"]},{"Effect":"Deny","Action":["admin:InspectData"],"NotResource":["arn:aws:s3:::restricted/?"]}]}"#,
        )?;
        assert!(
            !not_resource_deny.is_allowed(&restricted_bucket).await,
            "narrow NotResource exception on Deny must not suppress bucket-wide denial"
        );

        Ok(())
    }

    #[test]
    fn test_sts_statement_without_resource_is_valid() {
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["sts:AssumeRole"]
    }
  ]
}
"#;

        let result = Policy::parse_config(data.as_bytes());
        assert!(
            result.is_ok(),
            "STS-only Action statement without Resource should be valid, got: {:?}",
            result.err()
        );
    }

    #[test]
    fn test_kms_statement_without_resource_is_valid() {
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["kms:*"]
    }
  ]
}
"#;

        let result = Policy::parse_config(data.as_bytes());
        assert!(
            result.is_ok(),
            "KMS-only Action statement without Resource should be valid, got: {:?}",
            result.err()
        );
    }

    #[test]
    fn test_dedicated_kms_statement_without_resource_is_valid() {
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["kms:GenerateDataKey"]
    }
  ]
}
"#;

        let result = Policy::parse_config(data.as_bytes());
        assert!(
            result.is_ok(),
            "KMS-only dedicated Action statement without Resource should be valid, got: {:?}",
            result.err()
        );
    }

    fn kms_args<'a>(
        action: Action,
        key_id: &'a str,
        conditions: &'a HashMap<String, Vec<String>>,
        claims: &'a HashMap<String, Value>,
    ) -> Args<'a> {
        Args {
            account: "testuser",
            groups: &None,
            action,
            bucket: "",
            conditions,
            is_owner: false,
            object: key_id,
            claims,
            deny_only: false,
        }
    }

    #[tokio::test]
    async fn test_kms_statement_with_key_resource_scopes_by_key() -> Result<()> {
        use crate::policy::action::{Action, KmsAction};

        let policy = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["kms:DisableKey"],
      "Resource": ["arn:aws:kms:::key/key-a"]
    }
  ]
}"#,
        )?;
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let action = Action::KmsAction(KmsAction::DisableKeyAction);

        assert!(
            policy.is_allowed(&kms_args(action, "key-a", &conditions, &claims)).await,
            "the granted key must be allowed"
        );
        assert!(
            !policy.is_allowed(&kms_args(action, "key-b", &conditions, &claims)).await,
            "a key outside the granted resource must be denied"
        );
        assert!(
            !policy
                .is_allowed(&kms_args(Action::KmsAction(KmsAction::EnableKeyAction), "key-a", &conditions, &claims))
                .await,
            "an action outside the grant must stay denied even for the granted key"
        );
        assert!(
            policy.is_allowed(&kms_args(action, "", &conditions, &claims)).await,
            "call sites that do not pass a key resource keep the legacy match-every-key behaviour"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_kms_statement_with_wildcard_key_resource() -> Result<()> {
        use crate::policy::action::{Action, KmsAction};

        let policy = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["kms:GenerateDataKey"],
      "Resource": ["arn:aws:kms:::key/app-*"]
    }
  ]
}"#,
        )?;
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let action = Action::KmsAction(KmsAction::GenerateDataKeyAction);

        assert!(
            policy
                .is_allowed(&kms_args(action, "app-primary", &conditions, &claims))
                .await
        );
        assert!(
            !policy
                .is_allowed(&kms_args(action, "backup-primary", &conditions, &claims))
                .await
        );

        Ok(())
    }

    #[tokio::test]
    async fn kms_cache_clear_distinguishes_global_single_key_and_legacy_requests() -> Result<()> {
        use crate::policy::{
            action::{Action, KmsAction},
            statement::KMS_ALL_KEYS_SCOPE,
        };

        let scoped = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["kms:ClearCache"],"Resource":["arn:aws:kms:::key/key-a"]}]}"#,
        )?;
        let global = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["kms:ClearCache"],"Resource":["*"]}]}"#,
        )?;
        let except = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["kms:ClearCache"],"NotResource":["arn:aws:kms:::key/key-b"]}]}"#,
        )?;
        let denied = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["kms:ClearCache"]},{"Effect":"Deny","Action":["kms:ClearCache"],"Resource":["arn:aws:kms:::key/key-b"]}]}"#,
        )?;
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let args = |key| kms_args(Action::KmsAction(KmsAction::ClearCacheAction), key, &conditions, &claims);
        assert!(global.is_allowed(&args(KMS_ALL_KEYS_SCOPE)).await);
        assert!(scoped.is_allowed(&args("")).await, "legacy unscoped request");
        for policy in [scoped, except, denied] {
            assert!(policy.is_allowed(&args("key-a")).await);
            assert!(!policy.is_allowed(&args("key-b")).await);
            assert!(!policy.is_allowed(&args(KMS_ALL_KEYS_SCOPE)).await);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_kms_cluster_actions_require_an_unscoped_statement() -> Result<()> {
        use crate::policy::action::{Action, KmsAction};

        let scoped = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["kms:*"],
      "Resource": ["arn:aws:kms:::key/key-a"]
    }
  ]
}"#,
        )?;
        let unscoped = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["kms:Backup", "kms:Restore", "kms:Rekey"]
    }
  ]
}"#,
        )?;
        let partially_scoped = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["kms:Backup", "kms:Restore", "kms:Rekey"],
      "NotResource": ["arn:aws:kms:::key/protected"]
    }
  ]
}"#,
        )?;
        let scoped_deny = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["kms:Backup", "kms:Restore", "kms:Rekey"]
    },
    {
      "Effect": "Deny",
      "Action": ["kms:Backup", "kms:Restore", "kms:Rekey"],
      "Resource": ["arn:aws:kms:::key/protected"]
    }
  ]
}"#,
        )?;
        let conditions = HashMap::new();
        let claims = HashMap::new();

        for action in [KmsAction::BackupAction, KmsAction::RestoreAction, KmsAction::RekeyAction] {
            let args = kms_args(Action::KmsAction(action), "", &conditions, &claims);
            assert!(
                !scoped.is_allowed(&args).await,
                "a single-key grant must not authorize the all-key {action:?} operation"
            );
            assert!(
                !partially_scoped.is_allowed(&args).await,
                "a grant excluding one key must not authorize the all-key {action:?} operation"
            );
            assert!(
                unscoped.is_allowed(&args).await,
                "an action-only grant must continue authorizing {action:?}"
            );
            assert!(
                !scoped_deny.is_allowed(&args).await,
                "a deny for included key material must block the all-key {action:?} operation"
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_kms_statement_without_resource_matches_every_key() -> Result<()> {
        use crate::policy::action::{Action, KmsAction};

        let policy = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["kms:*"]
    }
  ]
}"#,
        )?;
        let conditions = HashMap::new();
        let claims = HashMap::new();

        for key_id in ["", "key-a", "any-other-key"] {
            assert!(
                policy
                    .is_allowed(&kms_args(Action::KmsAction(KmsAction::DisableKeyAction), key_id, &conditions, &claims))
                    .await,
                "resource-less KMS statement must keep matching every key (key_id: {key_id:?})"
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_kms_deny_with_wildcard_resource_overrides_allow() -> Result<()> {
        use crate::policy::action::{Action, KmsAction};

        let policy = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["kms:*"],
      "Resource": ["arn:aws:kms:::key/key-a"]
    },
    {
      "Effect": "Deny",
      "Action": ["kms:DisableKey"],
      "Resource": ["arn:aws:kms:::key/*"]
    }
  ]
}"#,
        )?;
        let conditions = HashMap::new();
        let claims = HashMap::new();

        assert!(
            !policy
                .is_allowed(&kms_args(Action::KmsAction(KmsAction::DisableKeyAction), "key-a", &conditions, &claims))
                .await,
            "a wildcard Deny must override the narrower Allow"
        );
        assert!(
            policy
                .is_allowed(&kms_args(Action::KmsAction(KmsAction::RotateKeyAction), "key-a", &conditions, &claims))
                .await,
            "actions outside the Deny keep the Allow"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_kms_statement_with_not_resource_excludes_keys() -> Result<()> {
        use crate::policy::action::{Action, KmsAction};

        let policy = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["kms:DescribeKey"],
      "NotResource": ["arn:aws:kms:::key/prod-*"]
    }
  ]
}"#,
        )?;
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let action = Action::KmsAction(KmsAction::DescribeKeyAction);

        assert!(policy.is_allowed(&kms_args(action, "dev-key", &conditions, &claims)).await);
        assert!(!policy.is_allowed(&kms_args(action, "prod-key", &conditions, &claims)).await);

        Ok(())
    }

    #[tokio::test]
    async fn test_kms_statement_with_s3_resource_is_treated_as_unscoped() -> Result<()> {
        use crate::policy::action::{Action, KmsAction};

        // Statements combining KMS actions with S3 resources predate KMS resource
        // support and were always evaluated as if unscoped. Pin that they still
        // match every key (a warning is logged during evaluation).
        let policy = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["kms:DisableKey"],
      "Resource": ["arn:aws:s3:::somebucket/*"]
    }
  ]
}"#,
        )?;
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let action = Action::KmsAction(KmsAction::DisableKeyAction);

        for key_id in ["", "key-a"] {
            assert!(
                policy.is_allowed(&kms_args(action, key_id, &conditions, &claims)).await,
                "malformed KMS statement with S3 resources must keep matching every key (key_id: {key_id:?})"
            );
        }

        Ok(())
    }

    const AWS_KEY_ID: &str = "74e5921e-107a-4584-bfda-a5dadeb3e13e";
    const AWS_KEY_ARN: &str = "arn:aws:kms:eu-north-1:111122223333:key/74e5921e-107a-4584-bfda-a5dadeb3e13e";
    const OTHER_AWS_KEY_ARN: &str = "arn:aws:kms:eu-north-1:111122223333:key/00000000-0000-4000-8000-000000000000";

    /// A key-scoped statement has to hold however the request spells the key.
    /// Matched literally, a `Deny` written on the key id let the same key
    /// through when the request named it by its ARN — on the write and on the
    /// read of an SSE-KMS object alike.
    #[tokio::test]
    async fn test_kms_key_statement_covers_the_aws_arn_spelling_of_the_key() -> Result<()> {
        use crate::policy::action::{Action, KmsAction};

        let deny = Policy::parse_config(
            format!(
                r#"{{
  "Version": "2012-10-17",
  "Statement": [
    {{ "Effect": "Allow", "Action": ["kms:*"], "Resource": ["arn:aws:kms:::*"] }},
    {{ "Effect": "Deny", "Action": ["kms:Decrypt", "kms:GenerateDataKey"], "Resource": ["arn:aws:kms:::key/{AWS_KEY_ID}"] }}
  ]
}}"#
            )
            .as_bytes(),
        )?;
        let allow = Policy::parse_config(
            format!(
                r#"{{
  "Version": "2012-10-17",
  "Statement": [
    {{ "Effect": "Allow", "Action": ["kms:Decrypt"], "Resource": ["arn:aws:kms:::key/{AWS_KEY_ID}"] }}
  ]
}}"#
            )
            .as_bytes(),
        )?;
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let decrypt = Action::KmsAction(KmsAction::DecryptAction);

        for spelling in [AWS_KEY_ID, AWS_KEY_ARN] {
            assert!(
                !deny.is_allowed(&kms_args(decrypt, spelling, &conditions, &claims)).await,
                "a Deny on the key id must cover the key named as {spelling}"
            );
            assert!(
                allow.is_allowed(&kms_args(decrypt, spelling, &conditions, &claims)).await,
                "an Allow on the key id must cover the key named as {spelling}"
            );
        }
        assert!(
            deny.is_allowed(&kms_args(decrypt, OTHER_AWS_KEY_ARN, &conditions, &claims))
                .await,
            "a Deny on one key must not spread to another key's ARN"
        );
        assert!(
            !allow
                .is_allowed(&kms_args(decrypt, OTHER_AWS_KEY_ARN, &conditions, &claims))
                .await,
            "an Allow on one key must not spread to another key's ARN"
        );

        // Policies authored with standard six-part AWS KMS ARNs enforce the same key scope.
        let standard_allow = Policy::parse_config(
            format!(
                r#"{{
  "Version": "2012-10-17",
  "Statement": [
    {{ "Effect": "Allow", "Action": ["kms:Decrypt"], "Resource": ["{AWS_KEY_ARN}"] }}
  ]
}}"#
            )
            .as_bytes(),
        )?;
        let standard_deny = Policy::parse_config(
            format!(
                r#"{{
  "Version": "2012-10-17",
  "Statement": [
    {{ "Effect": "Allow", "Action": ["kms:*"], "Resource": ["arn:aws:kms:eu-north-1:111122223333:key/*"] }},
    {{ "Effect": "Deny", "Action": ["kms:Decrypt"], "Resource": ["{AWS_KEY_ARN}"] }}
  ]
}}"#
            )
            .as_bytes(),
        )?;
        for spelling in [AWS_KEY_ID, AWS_KEY_ARN] {
            assert!(
                standard_allow
                    .is_allowed(&kms_args(decrypt, spelling, &conditions, &claims))
                    .await,
                "standard KMS ARN Allow must cover {spelling}"
            );
            assert!(
                !standard_deny
                    .is_allowed(&kms_args(decrypt, spelling, &conditions, &claims))
                    .await,
                "standard KMS ARN Deny must cover {spelling}"
            );
        }
        assert!(
            !standard_allow
                .is_allowed(&kms_args(decrypt, OTHER_AWS_KEY_ARN, &conditions, &claims))
                .await,
            "standard KMS ARN Allow must not leak to another key"
        );
        assert!(
            standard_deny
                .is_allowed(&kms_args(decrypt, OTHER_AWS_KEY_ARN, &conditions, &claims))
                .await,
            "standard KMS ARN Deny must not block another key covered by key/*"
        );

        // Shapes the AWS KMS API would not accept as a key are not reinterpreted.
        for not_a_key_arn in [
            format!("arn:aws:s3:::key/{AWS_KEY_ID}"),
            format!("arn:aws:kms:eu-north-1:111122223333:key/nested/{AWS_KEY_ID}"),
            format!("prefix-{AWS_KEY_ARN}"),
        ] {
            assert!(
                !allow
                    .is_allowed(&kms_args(decrypt, &not_a_key_arn, &conditions, &claims))
                    .await,
                "{not_a_key_arn} must not be taken for the key"
            );
        }

        Ok(())
    }

    /// An alias names a key only the backend can resolve, so it must not be a
    /// way around a statement scoped to particular keys.
    #[tokio::test]
    async fn test_kms_alias_request_fails_closed_against_key_scoped_statements() -> Result<()> {
        use crate::policy::action::{Action, KmsAction};

        let conditions = HashMap::new();
        let claims = HashMap::new();
        let decrypt = Action::KmsAction(KmsAction::DecryptAction);
        let aliases = ["alias/payroll", "arn:aws:kms:eu-north-1:111122223333:alias/payroll"];
        let policy = |statements: &str| {
            Policy::parse_config(format!(r#"{{ "Version": "2012-10-17", "Statement": [{statements}] }}"#).as_bytes())
        };

        let all_keys = policy(r#"{ "Effect": "Allow", "Action": ["kms:*"], "Resource": ["arn:aws:kms:::*"] }"#)?;
        let unscoped = policy(r#"{ "Effect": "Allow", "Action": ["kms:*"] }"#)?;
        let one_key = policy(&format!(
            r#"{{ "Effect": "Allow", "Action": ["kms:*"], "Resource": ["arn:aws:kms:::key/{AWS_KEY_ID}"] }}"#
        ))?;
        let all_but_one = policy(&format!(
            r#"{{ "Effect": "Allow", "Action": ["kms:*"], "NotResource": ["arn:aws:kms:::key/{AWS_KEY_ID}"] }}"#
        ))?;
        let all_with_key_deny = policy(&format!(
            r#"{{ "Effect": "Allow", "Action": ["kms:*"], "Resource": ["arn:aws:kms:::*"] }},
               {{ "Effect": "Deny", "Action": ["kms:Decrypt"], "Resource": ["arn:aws:kms:::key/{AWS_KEY_ID}"] }}"#
        ))?;

        for alias in aliases {
            assert!(
                all_keys.is_allowed(&kms_args(decrypt, alias, &conditions, &claims)).await,
                "an Allow on every key covers whatever key {alias} names"
            );
            assert!(
                unscoped.is_allowed(&kms_args(decrypt, alias, &conditions, &claims)).await,
                "an unscoped Allow covers whatever key {alias} names"
            );
            assert!(
                !one_key.is_allowed(&kms_args(decrypt, alias, &conditions, &claims)).await,
                "an Allow on one key cannot be shown to cover {alias}"
            );
            assert!(
                !all_but_one.is_allowed(&kms_args(decrypt, alias, &conditions, &claims)).await,
                "an Allow excluding one key cannot be shown to exclude {alias}"
            );
            assert!(
                !all_with_key_deny
                    .is_allowed(&kms_args(decrypt, alias, &conditions, &claims))
                    .await,
                "a Deny on one key must apply to {alias}, which may name it"
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_kms_alias_resource_parses_but_matches_no_key() -> Result<()> {
        use crate::policy::action::{Action, KmsAction};

        let policy = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["kms:DescribeKey"],
      "Resource": ["arn:aws:kms:::alias/app-alias"]
    }
  ]
}"#,
        )?;
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let action = Action::KmsAction(KmsAction::DescribeKeyAction);

        assert!(
            !policy.is_allowed(&kms_args(action, "app-alias", &conditions, &claims)).await,
            "alias patterns are parse-only until alias resolution lands and must not match key requests"
        );
        assert!(
            policy.is_allowed(&kms_args(action, "", &conditions, &claims)).await,
            "call sites without a key resource keep the legacy match-every-key behaviour"
        );

        Ok(())
    }

    #[test]
    fn test_kms_resource_policy_round_trips() {
        let policy = Policy::parse_config(
            br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["kms:GenerateDataKey", "kms:Decrypt"],
      "Resource": ["arn:aws:kms:::key/app-*", "arn:aws:kms:::alias/app-alias"]
    }
  ]
}"#,
        )
        .expect("KMS resource policy should parse");

        let json = serde_json::to_string(&policy).expect("policy should serialize");
        let round_trip = Policy::parse_config(json.as_bytes()).expect("serialized KMS resource policy should re-parse");
        assert_eq!(round_trip.statements[0].resources, policy.statements[0].resources);
        assert_eq!(round_trip.statements[0].actions, policy.statements[0].actions);

        let value: serde_json::Value = serde_json::from_str(&json).expect("JSON valid");
        let resources: Vec<_> = value["Statement"][0]["Resource"]
            .as_array()
            .expect("Resource should serialize as an array")
            .iter()
            .map(|resource| resource.as_str().expect("Resource entries should be strings"))
            .collect();
        assert_eq!(resources, vec!["arn:aws:kms:::key/app-*", "arn:aws:kms:::alias/app-alias"]);
    }

    #[test]
    fn test_kms_resource_with_non_kms_action_is_invalid() {
        for action in ["s3:GetObject", "admin:ServerInfo", "sts:AssumeRole"] {
            let data = format!(
                r#"{{
  "Version": "2012-10-17",
  "Statement": [
    {{
      "Effect": "Allow",
      "Action": ["{action}"],
      "Resource": ["arn:aws:kms:::key/key-a"]
    }}
  ]
}}"#
            );

            let result = Policy::parse_config(data.as_bytes());
            assert!(
                matches!(result.as_ref().unwrap_err(), Error::PolicyError(IamError::KmsResourceWithNonKmsAction)),
                "{action} with a KMS resource should fail with KmsResourceWithNonKmsAction, got: {result:?}"
            );
        }
    }

    #[test]
    fn test_bucket_policy_with_kms_statement_is_invalid() {
        for statement in [
            r#"{"Effect":"Allow","Principal":{"AWS":"*"},"Action":["kms:GenerateDataKey"],"Resource":["arn:aws:s3:::bucket/*"]}"#,
            r#"{"Effect":"Allow","Principal":{"AWS":"*"},"Action":["s3:GetObject"],"Resource":["arn:aws:kms:::key/key-a"]}"#,
            r#"{"Effect":"Allow","Principal":{"AWS":"*"},"NotAction":["kms:*"],"Resource":["arn:aws:s3:::bucket/*"]}"#,
        ] {
            let data = format!(r#"{{"Version":"2012-10-17","Statement":[{statement}]}}"#);
            let policy: BucketPolicy =
                serde_json::from_str(&data).expect("bucket policy with KMS content should still deserialize");
            let result = policy.is_valid();
            assert!(
                matches!(result.as_ref().unwrap_err(), Error::PolicyError(IamError::KmsUnsupportedInBucketPolicy)),
                "bucket policy statement {statement} should fail with KmsUnsupportedInBucketPolicy, got: {result:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_stored_bucket_policy_with_kms_statement_loads_and_is_ignored() -> Result<()> {
        // Policies stored before KMS statements were rejected at validation must keep
        // deserializing, and their KMS statements must not affect bucket traffic.
        let bucket_policy: BucketPolicy = serde_json::from_str(
            r#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {"AWS": "*"},
      "Action": ["kms:GenerateDataKey"],
      "Resource": ["arn:aws:s3:::bucket/*"]
    },
    {
      "Effect": "Allow",
      "Principal": {"AWS": "*"},
      "Action": ["s3:GetObject"],
      "Resource": ["arn:aws:s3:::bucket/*"]
    }
  ]
}"#,
        )?;

        let conditions = HashMap::new();
        let args = BucketPolicyArgs {
            account: "testuser",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::GetObjectAction),
            bucket: "bucket",
            conditions: &conditions,
            is_owner: false,
            object: "a.txt",
        };
        assert!(
            bucket_policy.is_allowed(&args).await,
            "the S3 statement must keep working alongside an ignored KMS statement"
        );

        let put_args = BucketPolicyArgs {
            account: "testuser",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::PutObjectAction),
            bucket: "bucket",
            conditions: &conditions,
            is_owner: false,
            object: "a.txt",
        };
        assert!(
            !bucket_policy.is_allowed(&put_args).await,
            "the ignored KMS statement must not grant anything"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_stored_bucket_policy_kms_resource_never_grants_s3_access() -> Result<()> {
        // Stored bucket policies are deserialized without validation. A KMS resource
        // suffix such as `*` must not be matched as an S3 pattern and turn into a grant.
        let conditions = HashMap::new();
        let get_object = |is_owner: bool| BucketPolicyArgs {
            account: "testuser",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::GetObjectAction),
            bucket: "bucket",
            conditions: &conditions,
            is_owner,
            object: "a.txt",
        };

        for kms_arn in [
            "arn:aws:kms:::*",
            "arn:aws:kms:us-east-1:123456789012:*",
            "arn:aws-cn:kms:cn-north-1:123456789012:*",
            "arn:aws-us-gov:kms:us-gov-west-1:123456789012:*",
        ] {
            for scope in [
                format!(r#""Resource":["{kms_arn}"]"#),
                format!(r#""Resource":["arn:aws:s3:::other/*","{kms_arn}"]"#),
            ] {
                let allow: BucketPolicy = serde_json::from_str(&format!(
                    r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:GetObject"],{scope}}}]}}"#
                ))?;
                assert!(!allow.is_allowed(&get_object(false)).await, "Allow with {scope} must not grant S3 access");
            }

            // An otherwise valid statement in the same policy keeps working.
            let mixed: BucketPolicy = serde_json::from_str(&format!(
                r#"{{"Version":"2012-10-17","Statement":[
                    {{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:PutObject"],"Resource":["{kms_arn}"]}},
                    {{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:GetObject"],"Resource":["arn:aws:s3:::bucket/*"]}}
                ]}}"#
            ))?;
            assert!(
                mixed.is_allowed(&get_object(false)).await,
                "the S3 statement must keep working alongside an Allow on {kms_arn}"
            );

            // Deny stays fail-closed, including for the bucket owner.
            let deny: BucketPolicy = serde_json::from_str(&format!(
                r#"{{"Version":"2012-10-17","Statement":[
                    {{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:GetObject"],"Resource":["arn:aws:s3:::bucket/*"]}},
                    {{"Effect":"Deny","Principal":{{"AWS":"*"}},"Action":["s3:GetObject"],"Resource":["{kms_arn}"]}}
                ]}}"#
            ))?;
            assert!(!deny.is_allowed(&get_object(false)).await, "Deny on {kms_arn} must keep denying");
            assert!(!deny.is_allowed(&get_object(true)).await, "Deny on {kms_arn} must keep denying the owner");
        }

        // Excluding only a KMS key must not become an Allow on every S3 object.
        for kms_arn in ["arn:aws:kms:::key/app", "arn:aws:kms:us-east-1:123456789012:key/app"] {
            let allow: BucketPolicy = serde_json::from_str(&format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:GetObject"],"NotResource":["{kms_arn}"]}}]}}"#
            ))?;
            assert!(
                !allow.is_allowed(&get_object(false)).await,
                "Allow with NotResource {kms_arn} must not grant S3 access"
            );
        }

        Ok(())
    }

    #[test]
    fn test_mixed_action_families_are_invalid_even_with_resource() {
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["admin:*", "sts:AssumeRole"],
      "Resource": ["arn:aws:s3:::*"]
    }
  ]
}
"#;

        let result = Policy::parse_config(data.as_bytes());
        assert!(result.is_err(), "Mixed action families should be rejected");
        assert!(
            matches!(result.as_ref().unwrap_err(), Error::PolicyError(IamError::MixedActionFamilies)),
            "Error should be MixedActionFamilies, got: {:?}",
            result.unwrap_err()
        );
    }

    #[test]
    fn test_mixed_action_families_are_invalid_even_without_resource() {
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["admin:*", "s3:GetObject"]
    }
  ]
}
"#;

        let result = Policy::parse_config(data.as_bytes());
        assert!(result.is_err(), "Mixed action families should be rejected even when Resource is missing");
        assert!(
            matches!(result.as_ref().unwrap_err(), Error::PolicyError(IamError::MixedActionFamilies)),
            "Error should be MixedActionFamilies, got: {:?}",
            result.unwrap_err()
        );
    }

    #[test]
    fn test_mixed_action_families_with_wildcard_variants_are_invalid() {
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:*", "admin:*", "sts:AssumeRole"],
      "Resource": ["arn:aws:s3:::*"]
    }
  ]
}
"#;

        let result = Policy::parse_config(data.as_bytes());
        assert!(result.is_err(), "Mixed action families with wildcard variants should be rejected");
        assert!(
            matches!(result.as_ref().unwrap_err(), Error::PolicyError(IamError::MixedActionFamilies)),
            "Error should be MixedActionFamilies, got: {:?}",
            result.unwrap_err()
        );
    }

    #[test]
    fn test_notaction_without_resource_remains_invalid() {
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "NotAction": ["s3:DeleteObject"]
    }
  ]
}
"#;

        let result = Policy::parse_config(data.as_bytes());
        assert!(result.is_err(), "NotAction statement without Resource should remain invalid");
        assert!(
            matches!(result.as_ref().unwrap_err(), Error::PolicyError(IamError::NonResource)),
            "Error should be NonResource, got: {:?}",
            result.unwrap_err()
        );
    }

    #[test]
    fn test_iam_policy_serialize_omits_empty_fields() {
        let policy = Policy::parse_config(
            br#"{
  "Version":"2012-10-17",
  "Statement":[{
    "Effect":"Allow",
    "Action":["s3:GetObject","s3:PutObject"],
    "Resource":["arn:aws:s3:::example-bucket/*"]
  }]
}"#,
        )
        .expect("policy without optional fields should parse");

        let value = serde_json::to_value(&policy).expect("policy should serialize");
        let policy_object = value.as_object().expect("policy should serialize as an object");
        assert!(!policy_object.contains_key("ID"), "empty ID should be omitted");

        let statements = value["Statement"].as_array().expect("Statement should serialize as an array");
        let statement = statements
            .first()
            .expect("serialized policy should include the statement")
            .as_object()
            .expect("statement should serialize as an object");
        assert!(!statement.contains_key("Sid"), "empty Sid should be omitted");
        assert!(!statement.contains_key("Condition"), "empty Condition should be omitted");
    }

    #[test]
    fn test_policy_action_and_resource_serialization_preserves_input_order() {
        let policy = Policy::parse_config(
            br#"{
  "Version":"2012-10-17",
  "Statement":[{
    "Effect":"Allow",
    "Action":["s3:PutObject","s3:DeleteObject","s3:ListBucket","s3:GetObject"],
    "Resource":["arn:aws:s3:::example-bucket/*","arn:aws:s3:::example-bucket"]
  }]
}"#,
        )
        .expect("policy with multiple actions and resources should parse");

        let first = serde_json::to_value(&policy).expect("policy should serialize");
        let second = serde_json::to_value(&policy).expect("policy should serialize consistently");
        assert_eq!(first, second, "policy serialization should be deterministic");

        let statement = first["Statement"][0]
            .as_object()
            .expect("statement should serialize as an object");
        let actions: Vec<_> = statement["Action"]
            .as_array()
            .expect("Action should serialize as an array")
            .iter()
            .map(|action| action.as_str().expect("Action entries should be strings"))
            .collect();
        assert_eq!(
            actions,
            vec!["s3:PutObject", "s3:DeleteObject", "s3:ListBucket", "s3:GetObject"],
            "Action serialization should preserve input order"
        );

        let resources: Vec<_> = statement["Resource"]
            .as_array()
            .expect("Resource should serialize as an array")
            .iter()
            .map(|resource| resource.as_str().expect("Resource entries should be strings"))
            .collect();
        assert_eq!(
            resources,
            vec!["arn:aws:s3:::example-bucket/*", "arn:aws:s3:::example-bucket"],
            "Resource serialization should preserve input order"
        );
    }

    #[test]
    fn test_iam_policy_serialize_preserves_non_empty_optional_fields() {
        let policy = Policy::parse_config(
            br#"{
  "Version":"2012-10-17",
  "Statement":[{
    "Sid":"keep-me",
    "Effect":"Allow",
    "NotAction":["s3:DeleteObject","s3:PutObject"],
    "NotResource":["arn:aws:s3:::example-bucket/private/*","arn:aws:s3:::example-bucket/tmp/*"],
    "Condition":{"StringEquals":{"s3:prefix":"home/"}}
  }]
}"#,
        )
        .expect("policy with non-empty optional fields should parse");

        let value = serde_json::to_value(&policy).expect("policy should serialize");
        let statement = value["Statement"][0]
            .as_object()
            .expect("statement should serialize as an object");
        assert_eq!(statement.get("Sid").and_then(|sid| sid.as_str()), Some("keep-me"));
        assert!(statement.contains_key("Condition"), "non-empty Condition should be preserved");
        assert!(!statement.contains_key("Action"), "empty Action should be omitted for NotAction policy");
        assert!(
            !statement.contains_key("Resource"),
            "empty Resource should be omitted for NotResource policy"
        );

        let not_actions: Vec<_> = statement["NotAction"]
            .as_array()
            .expect("NotAction should serialize as an array")
            .iter()
            .map(|action| action.as_str().expect("NotAction entries should be strings"))
            .collect();
        assert_eq!(not_actions, vec!["s3:DeleteObject", "s3:PutObject"]);

        let not_resources: Vec<_> = statement["NotResource"]
            .as_array()
            .expect("NotResource should serialize as an array")
            .iter()
            .map(|resource| resource.as_str().expect("NotResource entries should be strings"))
            .collect();
        assert_eq!(
            not_resources,
            vec!["arn:aws:s3:::example-bucket/private/*", "arn:aws:s3:::example-bucket/tmp/*"]
        );
    }

    #[test]
    fn test_iam_policy_serialize_keeps_empty_resource_omitted_for_action_families() {
        let policy = Policy::parse_config(
            br#"{
  "Version":"2012-10-17",
  "Statement":[
    {"Effect":"Allow","Action":["sts:AssumeRole"]},
    {"Effect":"Allow","Action":["admin:*"]},
    {"Effect":"Allow","Action":["kms:*"]}
  ]
}"#,
        )
        .expect("STS/Admin/KMS statements without resources should parse");

        let value = serde_json::to_value(&policy).expect("policy should serialize");
        let statements = value["Statement"].as_array().expect("Statement should serialize as an array");
        assert_eq!(statements.len(), 3);

        for statement in statements {
            let statement = statement.as_object().expect("statement should serialize as an object");
            assert!(!statement.contains_key("Resource"), "empty Resource should be omitted");
            assert!(!statement.contains_key("NotResource"), "empty NotResource should be omitted");
        }
    }

    #[test]
    fn test_bucket_policy_serialize_omits_empty_fields() {
        use crate::policy::action::{Action, ActionSet, S3Action};
        use crate::policy::resource::{Resource, ResourceSet};
        use crate::policy::{Effect, Functions, Principal};

        // Create a BucketPolicy with empty optional fields
        // Use JSON deserialization to create Principal (since aws field is private)
        let principal: Principal = serde_json::from_str(r#"{"AWS": "*"}"#).expect("Should parse principal");

        let mut policy = BucketPolicy {
            id: ID::default(), // Empty ID
            version: "2012-10-17".to_string(),
            statements: vec![BPStatement {
                sid: ID::default(), // Empty Sid
                effect: Effect::Allow,
                principal,
                actions: ActionSet::default(),
                not_actions: ActionSet::default(), // Empty NotAction
                resources: ResourceSet::default(),
                not_resources: ResourceSet::default(), // Empty NotResource
                conditions: Functions::default(),      // Empty Condition
            }],
        };

        // Set actions and resources (required fields)
        policy.statements[0]
            .actions
            .0
            .push(Action::S3Action(S3Action::ListBucketAction));
        policy.statements[0]
            .resources
            .0
            .push(Resource::try_from("arn:aws:s3:::test/*").expect("test resource should parse"));

        let json = serde_json::to_string(&policy).expect("Should serialize");
        let parsed: serde_json::Value = serde_json::from_str(&json).expect("Should parse");

        // Verify empty fields are omitted
        assert!(parsed.get("Id").is_none(), "Empty ID should be omitted");

        let statement = &parsed["Statement"][0];
        assert!(!statement.as_object().unwrap().contains_key("Sid"), "Empty Sid should be omitted");
        assert!(
            !statement.as_object().unwrap().contains_key("NotAction"),
            "Empty NotAction should be omitted"
        );
        assert!(
            !statement.as_object().unwrap().contains_key("NotResource"),
            "Empty NotResource should be omitted"
        );
        assert!(
            !statement.as_object().unwrap().contains_key("Condition"),
            "Empty Condition should be omitted"
        );

        // Verify required fields are present
        assert_eq!(parsed["Version"], "2012-10-17");
        assert_eq!(statement["Effect"], "Allow");
        assert_eq!(statement["Principal"]["AWS"], "*");
    }

    #[test]
    fn test_bucket_policy_deserializes_legacy_id() {
        let legacy_policy = br#"{"ID":"","Version":"2012-10-17","Statement":[{"Sid":"","Effect":"Allow","Principal":{"AWS":["*"]},"Action":["s3:GetObject"],"NotAction":[],"Resource":["arn:aws:s3:::bucket/*"],"NotResource":[],"Condition":{}}]}"#;

        let policy: BucketPolicy =
            serde_json::from_slice(legacy_policy).expect("bucket policy with legacy ID should deserialize");
        assert!(policy.id.is_empty());
        policy.is_valid().expect("legacy bucket policy should remain valid");

        let policy: BucketPolicy = serde_json::from_str(r#"{"ID":"legacy-policy","Version":"2012-10-17","Statement":[]}"#)
            .expect("non-empty legacy ID should deserialize");
        assert_eq!(policy.id.0, "legacy-policy");

        let serialized = serde_json::to_value(&policy).expect("bucket policy should serialize");
        assert_eq!(serialized["Id"], "legacy-policy");
        assert!(serialized.get("ID").is_none(), "legacy ID spelling should not be serialized");
    }

    #[test]
    fn test_bucket_policy_legacy_id_alias_remains_strict() {
        let unknown_field = r#"{"Version":"2012-10-17","Statement":[],"Unexpected":true}"#;
        let error =
            serde_json::from_str::<BucketPolicy>(unknown_field).expect_err("unrelated unknown fields should remain rejected");
        assert!(
            error.to_string().contains("unknown field `Unexpected`"),
            "unexpected deserialization error: {error}"
        );

        let duplicate_id = r#"{"Id":"current-policy","ID":"legacy-policy","Version":"2012-10-17","Statement":[]}"#;
        let error = serde_json::from_str::<BucketPolicy>(duplicate_id)
            .expect_err("canonical and legacy ID fields should not be accepted together");
        assert!(
            error.to_string().contains("duplicate field `Id`"),
            "unexpected deserialization error: {error}"
        );
    }

    #[test]
    fn test_existing_object_tag_condition_helpers() {
        let identity_policy = Policy::parse_config(
            br#"{
  "Version":"2012-10-17",
  "Statement":[{
    "Effect":"Allow",
    "Action":["s3:GetObject"],
    "Resource":["arn:aws:s3:::bucket/*"],
    "Condition":{"StringEquals":{"s3:ExistingObjectTag/security":"public"}}
  }]
}"#,
        )
        .expect("identity policy with ExistingObjectTag key should parse");
        assert!(
            policy_uses_existing_object_tag_conditions(&identity_policy),
            "identity policy ExistingObjectTag key should be detected"
        );

        let identity_value_only = Policy::parse_config(
            br#"{
  "Version":"2012-10-17",
  "Statement":[{
    "Effect":"Allow",
    "Action":["s3:GetObject"],
    "Resource":["arn:aws:s3:::bucket/*"],
    "Condition":{"StringEquals":{"s3:prefix":"ExistingObjectTag/security"}}
  }]
}"#,
        )
        .expect("identity policy with value-only marker should parse");
        assert!(
            !policy_uses_existing_object_tag_conditions(&identity_value_only),
            "value-only marker must not be treated as ExistingObjectTag condition key"
        );

        let bucket_policy: BucketPolicy = serde_json::from_str(
            r#"{
  "Version":"2012-10-17",
  "Statement":[{
    "Effect":"Allow",
    "Principal":"*",
    "Action":["s3:GetObject"],
    "Resource":["arn:aws:s3:::bucket/*"],
    "Condition":{"StringEquals":{"s3:ExistingObjectTag/security":"public"}}
  }]
}"#,
        )
        .expect("bucket policy with ExistingObjectTag key should parse");
        assert!(
            bucket_policy_uses_existing_object_tag_conditions(&bucket_policy),
            "bucket policy ExistingObjectTag key should be detected"
        );
    }

    #[test]
    fn test_multipart_sse_condition_helpers() {
        let identity_policy = Policy::parse_config(
            br#"{
  "Version":"2012-10-17",
  "Statement":[{
    "Effect":"Deny",
    "Action":["s3:PutObject"],
    "Resource":["arn:aws:s3:::bucket/*"],
    "Condition":{"StringNotEquals":{"s3:x-amz-server-side-encryption":"AES256"}}
  }]
}"#,
        )
        .expect("identity policy with multipart SSE condition should parse");
        assert!(
            policy_uses_multipart_sse_conditions(&identity_policy),
            "identity policy x-amz-server-side-encryption condition should be detected"
        );

        let unrelated_policy = Policy::parse_config(
            br#"{
  "Version":"2012-10-17",
  "Statement":[{
    "Effect":"Deny",
    "Action":["s3:PutObject"],
    "Resource":["arn:aws:s3:::bucket/*"],
    "Condition":{"StringEquals":{"s3:x-amz-storage-class":"STANDARD"}}
  }]
}"#,
        )
        .expect("identity policy with unrelated header condition should parse");
        assert!(
            !policy_uses_multipart_sse_conditions(&unrelated_policy),
            "unrelated header condition must not request multipart SSE lookup"
        );

        let value_only_policy = Policy::parse_config(
            br#"{
  "Version":"2012-10-17",
  "Statement":[{
    "Effect":"Deny",
    "Action":["s3:PutObject"],
    "Resource":["arn:aws:s3:::bucket/*"],
    "Condition":{"StringEquals":{"s3:prefix":"x-amz-server-side-encryption"}}
  }]
}"#,
        )
        .expect("identity policy with value-only marker should parse");
        assert!(
            !policy_uses_multipart_sse_conditions(&value_only_policy),
            "marker text in a condition value must not request multipart SSE lookup"
        );

        let bucket_policy: BucketPolicy = serde_json::from_str(
            r#"{
  "Version":"2012-10-17",
  "Statement":[{
    "Effect":"Deny",
    "Principal":"*",
    "Action":["s3:PutObject"],
    "Resource":["arn:aws:s3:::bucket/*"],
    "Condition":{"StringNotEquals":{"s3:x-amz-server-side-encryption":"AES256"}}
  }]
}"#,
        )
        .expect("bucket policy with multipart SSE condition should parse");
        assert!(
            bucket_policy_uses_multipart_sse_conditions(&bucket_policy),
            "bucket policy x-amz-server-side-encryption condition should be detected"
        );
    }

    #[test]
    fn test_bucket_policy_serialize_single_action_as_array() {
        use crate::policy::action::{Action, ActionSet, S3Action};
        use crate::policy::resource::{Resource, ResourceSet};
        use crate::policy::{Effect, Principal};

        // Use JSON deserialization to create Principal (since aws field is private)
        let principal: Principal = serde_json::from_str(r#"{"AWS": "*"}"#).expect("Should parse principal");

        let mut policy = BucketPolicy {
            version: "2012-10-17".to_string(),
            statements: vec![BPStatement {
                effect: Effect::Allow,
                principal,
                actions: ActionSet::default(),
                resources: ResourceSet::default(),
                ..Default::default()
            }],
            ..Default::default()
        };

        // Single action
        policy.statements[0]
            .actions
            .0
            .push(Action::S3Action(S3Action::ListBucketAction));
        policy.statements[0]
            .resources
            .0
            .push(Resource::try_from("arn:aws:s3:::test/*").expect("test resource should parse"));

        let json = serde_json::to_string(&policy).expect("Should serialize");
        let parsed: serde_json::Value = serde_json::from_str(&json).expect("Should parse");
        let action = &parsed["Statement"][0]["Action"];

        // Single action should be serialized as array for S3 specification compliance
        assert!(action.is_array(), "Single action should serialize as array");
        let arr = action.as_array().expect("Should be array");
        assert_eq!(arr.len(), 1);
        assert_eq!(arr[0].as_str().unwrap(), "s3:ListBucket");
    }

    #[tokio::test]
    async fn test_bucket_policy_list_bucket_prefix_condition_uses_bucket_resource() -> Result<()> {
        let bucket_policy: BucketPolicy = serde_json::from_str(
            r#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {"AWS": "*"},
      "Action": ["s3:ListBucket"],
      "Resource": ["arn:aws:s3:::polaris-test-bucket"],
      "Condition": {
        "StringLike": {
          "s3:prefix": [
            "polaris_test/snowflake_catalog/db1/schema/iceberg_table/*"
          ]
        }
      }
    }
  ]
}"#,
        )?;

        let mut conditions = HashMap::new();
        conditions.insert(
            "prefix".to_string(),
            vec!["polaris_test/snowflake_catalog/db1/schema/iceberg_table/metadata/".to_string()],
        );
        let args = BucketPolicyArgs {
            account: "polaris-session",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::ListBucketAction),
            bucket: "polaris-test-bucket",
            conditions: &conditions,
            is_owner: false,
            object: "polaris_test/snowflake_catalog/db1/schema/iceberg_table/metadata/",
        };

        assert!(
            bucket_policy.is_allowed(&args).await,
            "Bucket policy ListBucket should match the bucket resource and apply the prefix through the condition"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_bucket_policy_deny_with_string_not_equals() -> Result<()> {
        let data = r#"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Deny",
      "Action": "s3:PutObject",
      "Principal": {"AWS": "*"},
      "Resource": "arn:aws:s3:::mybucket/*",
      "Condition": {
        "StringNotEquals": {
          "s3:x-amz-server-side-encryption": "aws:kms"
        }
      }
    },
    {
      "Effect": "Deny",
      "Action": "s3:PutObject",
      "Principal": {"AWS": "*"},
      "Resource": "arn:aws:s3:::mybucket/*",
      "Condition": {
        "Null": {
          "s3:x-amz-server-side-encryption": "true"
        }
      }
    }
  ]
}
"#;

        let bp: BucketPolicy = serde_json::from_slice(data.as_bytes())?;

        // Request with wrong encryption → should be DENIED (StringNotEquals matches)
        let mut cond_wrong_enc = HashMap::new();
        cond_wrong_enc.insert("x-amz-server-side-encryption".to_string(), vec!["AES256".to_string()]);

        let args_wrong = BucketPolicyArgs {
            account: "testowner",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::PutObjectAction),
            bucket: "mybucket",
            conditions: &cond_wrong_enc,
            is_owner: true,
            object: "testobj",
        };
        assert!(
            !bp.is_allowed(&args_wrong).await,
            "Should deny PutObject with AES256 when policy requires aws:kms"
        );

        // Request with correct encryption → should be ALLOWED
        let mut cond_correct_enc = HashMap::new();
        cond_correct_enc.insert("x-amz-server-side-encryption".to_string(), vec!["aws:kms".to_string()]);

        let args_correct = BucketPolicyArgs {
            account: "testowner",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::PutObjectAction),
            bucket: "mybucket",
            conditions: &cond_correct_enc,
            is_owner: true,
            object: "testobj",
        };
        assert!(
            bp.is_allowed(&args_correct).await,
            "Should allow PutObject with aws:kms matching the policy"
        );

        // Request with no encryption header → should be DENIED (Null condition matches)
        let cond_no_enc = HashMap::new();

        let args_no_enc = BucketPolicyArgs {
            account: "testowner",
            groups: &None,
            action: Action::S3Action(crate::policy::action::S3Action::PutObjectAction),
            bucket: "mybucket",
            conditions: &cond_no_enc,
            is_owner: true,
            object: "testobj",
        };
        assert!(!bp.is_allowed(&args_no_enc).await, "Should deny PutObject with no encryption header");

        Ok(())
    }

    #[tokio::test]
    async fn test_policy_needs_existing_object_tag_narrows_by_action() {
        use crate::policy::Args;
        use crate::policy::action::{Action, S3Action};
        use std::collections::HashMap;

        let split_policy = Policy::parse_config(
            br#"{
  "Version":"2012-10-17",
  "Statement":[
    {
      "Effect":"Allow",
      "Action":["s3:DeleteObject"],
      "Resource":["arn:aws:s3:::bucket/*"]
    },
    {
      "Effect":"Allow",
      "Action":["s3:DeleteObjectVersion"],
      "Resource":["arn:aws:s3:::bucket/*"],
      "Condition":{"StringEquals":{"s3:ExistingObjectTag/security":"public"}}
    }
  ]
}"#,
        )
        .expect("split-action policy should parse");

        let groups: Option<Vec<String>> = None;
        let cond = HashMap::new();
        let claims = HashMap::new();

        let args_get = Args {
            account: "user",
            groups: &groups,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: "bucket",
            conditions: &cond,
            is_owner: false,
            object: "k",
            claims: &claims,
            deny_only: false,
        };
        assert!(
            !policy_needs_existing_object_tag_for_args(&split_policy, &args_get).await,
            "GetObject should not match statements with DeleteObject/DeleteObjectVersion"
        );

        let args_del = Args {
            account: "user",
            groups: &groups,
            action: Action::S3Action(S3Action::DeleteObjectAction),
            bucket: "bucket",
            conditions: &cond,
            is_owner: false,
            object: "k",
            claims: &claims,
            deny_only: false,
        };
        assert!(
            !policy_needs_existing_object_tag_for_args(&split_policy, &args_del).await,
            "DeleteObject matches only the statement without ExistingObjectTag"
        );

        let args_delv = Args {
            account: "user",
            groups: &groups,
            action: Action::S3Action(S3Action::DeleteObjectVersionAction),
            bucket: "bucket",
            conditions: &cond,
            is_owner: false,
            object: "k",
            claims: &claims,
            deny_only: false,
        };
        assert!(
            policy_needs_existing_object_tag_for_args(&split_policy, &args_delv).await,
            "DeleteObjectVersion matches the statement with ExistingObjectTag"
        );
    }

    #[tokio::test]
    async fn test_policy_needs_existing_object_tag_narrows_by_resource() {
        use crate::policy::Args;
        use crate::policy::action::{Action, S3Action};
        use std::collections::HashMap;

        let policy = Policy::parse_config(
            br#"{
  "Version":"2012-10-17",
  "Statement":[
    {
      "Effect":"Allow",
      "Action":["s3:GetObject"],
      "Resource":["arn:aws:s3:::bucket/private/*"],
      "Condition":{"StringEquals":{"s3:ExistingObjectTag/security":"public"}}
    }
  ]
}"#,
        )
        .expect("policy should parse");

        let groups: Option<Vec<String>> = None;
        let cond = HashMap::new();
        let claims = HashMap::new();

        let args_public = Args {
            account: "user",
            groups: &groups,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: "bucket",
            conditions: &cond,
            is_owner: false,
            object: "public/a.txt",
            claims: &claims,
            deny_only: false,
        };
        assert!(
            !policy_needs_existing_object_tag_for_args(&policy, &args_public).await,
            "resource mismatch should skip ExistingObjectTag fetch hint"
        );

        let args_private = Args {
            account: "user",
            groups: &groups,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: "bucket",
            conditions: &cond,
            is_owner: false,
            object: "private/a.txt",
            claims: &claims,
            deny_only: false,
        };
        assert!(
            policy_needs_existing_object_tag_for_args(&policy, &args_private).await,
            "resource match should keep ExistingObjectTag fetch hint"
        );
    }

    #[tokio::test]
    async fn bucket_policy_many_variable_values_do_not_suppress_explicit_deny() {
        use crate::policy::action::{Action, S3Action};
        use crate::policy::function::key_name::KeyName;

        let policy: BucketPolicy = serde_json::from_str(r#"{
          "Version":"2012-10-17",
          "Statement":[
            {"Effect":"Allow","Principal":{"AWS":"*"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"},
            {"Effect":"Deny","Principal":{"AWS":"*"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/${aws:username}/${aws:username}/*"}
          ]
        }"#).expect("parse bucket policy");
        let key = KeyName::COMMON_KEYS
            .iter()
            .find(|key| key.var_name() == "${aws:username}")
            .expect("username key")
            .name()
            .to_owned();
        let conditions = HashMap::from([(key, (0..33).map(|index| format!("user-{index}")).collect())]);
        let groups = None;
        let mut args = BucketPolicyArgs {
            account: "requester",
            groups: &groups,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: "bucket",
            conditions: &conditions,
            is_owner: false,
            object: "user-32/user-31/object",
        };
        assert!(!policy.is_allowed(&args).await, "matching explicit Deny must survive a large expansion");
        args.object = "user-32/not-listed/object";
        assert!(policy.is_allowed(&args).await, "unmatched resources still follow the Allow statement");
    }

    #[tokio::test]
    async fn unresolved_bucket_resource_never_broadens_allow_or_suppresses_deny() {
        use crate::policy::action::{Action, S3Action};
        let not_resource_allow: BucketPolicy = serde_json::from_str(r#"{
          "Version":"2012-10-17", "Statement":[
            {"Effect":"Allow","Principal":{"AWS":"*"},"Action":"s3:GetObject","NotResource":"arn:aws:s3:::bucket/${aws:username}/*"}
          ]
        }"#).expect("parse NotResource policy");
        let resource_deny: BucketPolicy = serde_json::from_str(
            r#"{
          "Version":"2012-10-17", "Statement":[
            {"Effect":"Allow","Principal":{"AWS":"*"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"},
            {"Effect":"Deny","Principal":{"AWS":"*"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/${aws:username}/*"}
          ]
        }"#,
        )
        .expect("parse Deny policy");
        let groups = None;
        let conditions = HashMap::new();
        let args = BucketPolicyArgs {
            account: "anonymous",
            groups: &groups,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: "bucket",
            conditions: &conditions,
            is_owner: false,
            object: "private/file",
        };
        assert!(
            !not_resource_allow.is_allowed(&args).await,
            "unresolved NotResource must not grant access"
        );
        assert!(!resource_deny.is_allowed(&args).await, "unresolved Resource must not suppress a Deny");
    }

    #[tokio::test]
    async fn unresolved_identity_and_kms_resources_fail_closed() -> Result<()> {
        use crate::policy::action::{Action, KmsAction, S3Action};
        let conditions = HashMap::new();
        let claims = HashMap::new();
        for (action, not_resource, broad, resource) in [
            (
                "s3:GetObject",
                "arn:aws:s3:::bucket/${aws:userid}/*",
                "arn:aws:s3:::bucket/*",
                "arn:aws:s3:::bucket/${aws:userid}/*",
            ),
            (
                "kms:DescribeKey",
                "arn:aws:kms:::key/${aws:userid}",
                "arn:aws:kms:::key/*",
                "arn:aws:kms:::key/${aws:userid}",
            ),
        ] {
            let allow = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":"{action}","NotResource":"{not_resource}"}}]}}"#
            );
            let deny = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":"{action}","Resource":"{broad}"}},{{"Effect":"Deny","Action":"{action}","Resource":"{resource}"}}]}}"#
            );
            let allow = Policy::parse_config(allow.as_bytes())?;
            let deny = Policy::parse_config(deny.as_bytes())?;
            let args = if action.starts_with("kms:") {
                kms_args(Action::KmsAction(KmsAction::DescribeKeyAction), "private", &conditions, &claims)
            } else {
                Args {
                    account: "alice",
                    groups: &None,
                    action: Action::S3Action(S3Action::GetObjectAction),
                    bucket: "bucket",
                    conditions: &conditions,
                    is_owner: false,
                    object: "private/file",
                    claims: &claims,
                    deny_only: false,
                }
            };
            assert!(!allow.is_allowed(&args).await, "unresolved {action} NotResource must not grant access");
            assert!(!deny.is_allowed(&args).await, "unresolved {action} Resource must not suppress a Deny");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_bucket_policy_needs_existing_object_tag_narrows_by_principal() {
        use crate::policy::BucketPolicyArgs;
        use crate::policy::action::{Action, S3Action};
        use std::collections::HashMap;

        let bucket_policy: BucketPolicy = serde_json::from_str(
            r#"{
  "Version":"2012-10-17",
  "Statement":[
    {
      "Effect":"Allow",
      "Principal":{"AWS":["alice"]},
      "Action":["s3:GetObject"],
      "Resource":["arn:aws:s3:::bucket/private/*"],
      "Condition":{"StringEquals":{"s3:ExistingObjectTag/security":"public"}}
    }
  ]
}"#,
        )
        .expect("bucket policy should parse");

        let groups: Option<Vec<String>> = None;
        let cond = HashMap::new();

        let args_bob = BucketPolicyArgs {
            bucket: "bucket",
            action: Action::S3Action(S3Action::GetObjectAction),
            is_owner: false,
            account: "bob",
            groups: &groups,
            conditions: &cond,
            object: "private/a.txt",
        };
        assert!(
            !bucket_policy_needs_existing_object_tag_for_args(&bucket_policy, &args_bob).await,
            "principal mismatch should skip ExistingObjectTag fetch hint"
        );

        let args_alice_public = BucketPolicyArgs {
            bucket: "bucket",
            action: Action::S3Action(S3Action::GetObjectAction),
            is_owner: false,
            account: "alice",
            groups: &groups,
            conditions: &cond,
            object: "public/a.txt",
        };
        assert!(
            !bucket_policy_needs_existing_object_tag_for_args(&bucket_policy, &args_alice_public).await,
            "resource mismatch should skip ExistingObjectTag fetch hint"
        );

        let args_alice_private = BucketPolicyArgs {
            bucket: "bucket",
            action: Action::S3Action(S3Action::GetObjectAction),
            is_owner: false,
            account: "alice",
            groups: &groups,
            conditions: &cond,
            object: "private/a.txt",
        };
        assert!(
            bucket_policy_needs_existing_object_tag_for_args(&bucket_policy, &args_alice_private).await,
            "principal and resource match should keep ExistingObjectTag fetch hint"
        );
    }

    #[test]
    fn test_get_values_from_claims_case_insensitive() {
        let mut claims = HashMap::new();
        claims.insert("policyminio".to_string(), Value::Array(vec![Value::String("consoleAdmin".to_string())]));

        let (policies, found) = get_values_from_claims(&claims, "policyMinio");
        assert!(found);
        assert!(policies.contains("consoleAdmin"));

        let (policies, found) = get_values_from_claims(&claims, "POLICYMINIO");
        assert!(found);
        assert!(policies.contains("consoleAdmin"));

        let (policies, found) = get_values_from_claims(&claims, "policyminio");
        assert!(found);
        assert!(policies.contains("consoleAdmin"));
    }

    #[test]
    fn test_get_values_from_claims_exact_match_preferred() {
        let mut claims = HashMap::new();
        claims.insert("Policy".to_string(), Value::Array(vec![Value::String("exact_match".to_string())]));
        claims.insert("policy".to_string(), Value::Array(vec![Value::String("lowercase".to_string())]));

        let (policies, _) = get_values_from_claims(&claims, "Policy");
        assert!(policies.contains("exact_match"));
        assert!(!policies.contains("lowercase"));
    }

    #[test]
    fn test_get_policies_from_claims_case_insensitive_string() {
        let mut claims = HashMap::new();
        claims.insert("policyminio".to_string(), Value::String("consoleAdmin,readwrite".to_string()));

        let (policies, found) = get_policies_from_claims(&claims, "policyMinio");
        assert!(found);
        assert!(policies.contains("consoleAdmin"));
        assert!(policies.contains("readwrite"));
    }

    #[test]
    fn test_get_values_from_claims_ambiguous_case_insensitive_match_returns_missing() {
        let mut claims = HashMap::new();
        claims.insert("Policy".to_string(), Value::Array(vec![Value::String("exact_match".to_string())]));
        claims.insert("policy".to_string(), Value::Array(vec![Value::String("lowercase".to_string())]));

        let (policies, found) = get_values_from_claims(&claims, "POLICY");
        assert!(!found);
        assert!(policies.is_empty());
    }

    #[test]
    fn test_get_policies_from_claims_ambiguous_case_insensitive_match_returns_missing() {
        let mut claims = HashMap::new();
        claims.insert("Policy".to_string(), Value::String("consoleAdmin".to_string()));
        claims.insert("policy".to_string(), Value::String("readwrite".to_string()));

        let (policies, found) = get_policies_from_claims(&claims, "POLICY");
        assert!(!found);
        assert!(policies.is_empty());
    }

    #[test]
    fn test_policy_round_trips_through_json_value() {
        let policy = Policy::parse_config(
            br#"{
  "Version":"2012-10-17",
  "Statement":[
    {
      "Effect":"Allow",
      "Action":["s3:GetObject"],
      "Resource":["arn:aws:s3:::bucket/*"]
    }
  ]
}"#,
        )
        .expect("policy should parse");

        let value = serde_json::to_value(&policy).expect("policy should serialize");
        let round_trip: Policy = serde_json::from_value(value).expect("policy should deserialize from serde_json::Value");

        assert_eq!(round_trip.version, policy.version);
        assert_eq!(round_trip.statements.len(), policy.statements.len());
        assert_eq!(round_trip.statements[0].effect, policy.statements[0].effect);
    }

    #[tokio::test]
    async fn global_wildcard_deny_covers_all_families_without_broadening_allow() {
        for action in [
            "s3:GetObject",
            "s3:ForceDeleteObject",
            "admin:CreateUser",
            "sts:AssumeRole",
            "kms:Configure",
            "kms:Decrypt",
        ] {
            let parsed_action = Action::try_from(action).expect("action parses");
            let conditions = HashMap::new();
            let claims = HashMap::new();
            let args = Args {
                account: "user",
                groups: &None,
                action: parsed_action,
                bucket: if action.starts_with("s3:") { "bucket" } else { "" },
                object: if action.starts_with("s3:") { "object" } else { "" },
                conditions: &conditions,
                claims: &claims,
                is_owner: false,
                deny_only: false,
            };
            for (effect, selector, wildcard, expected) in [
                ("Deny", "Action", "*", false),
                ("Deny", "Action", "s3:*", !action.starts_with("s3:")),
                ("Deny", "NotAction", "*", true),
            ] {
                let document = serde_json::json!({
                    "Version": "2012-10-17", "Statement": [
                        {"Effect": "Allow", "Action": action, "Resource": "*"},
                        {"Effect": effect, selector: wildcard, "Resource": "*"}
                    ]
                });
                let policy = Policy::parse_config(&serde_json::to_vec(&document).expect("serialize policy"))
                    .expect("parse wildcard policy");
                assert_eq!(policy.is_allowed(&args).await, expected, "{effect} {selector} {wildcard} for {action}");
                let serialized = serde_json::to_value(&policy).expect("serialize policy");
                assert_eq!(serialized["Statement"][1][selector][0], wildcard);
            }
            for selector in ["Action", "NotAction"] {
                let document = serde_json::json!({
                    "Version": "2012-10-17", "Statement": [{"Effect": "Allow", selector: "*", "Resource": "*"}]
                });
                let policy = Policy::parse_config(&serde_json::to_vec(&document).expect("serialize policy"))
                    .expect("parse wildcard Allow");
                assert_eq!(policy.is_allowed(&args).await, selector == "Action" && action == "s3:GetObject");
            }
        }
    }

    #[tokio::test]
    async fn global_wildcard_deny_still_obeys_resource_and_condition_scope() {
        let document = serde_json::json!({
            "Version": "2012-10-17", "Statement": [
                {"Effect": "Allow", "Action": "admin:CreateUser", "Resource": "*"},
                {"Effect": "Deny", "Action": "*", "Resource": "arn:aws:s3:::bucket/*"}
            ]
        });
        let policy = Policy::parse_config(&serde_json::to_vec(&document).expect("serialize policy")).expect("parse scoped Deny");
        let claims = HashMap::new();
        let conditions = HashMap::new();
        let mut args = Args {
            account: "user",
            groups: &None,
            action: Action::try_from("admin:CreateUser").expect("admin action"),
            bucket: "",
            object: "",
            conditions: &conditions,
            claims: &claims,
            is_owner: false,
            deny_only: false,
        };
        assert!(policy.is_allowed(&args).await, "bucket-scoped Deny must not become a global admin Deny");
        let mut document = document;
        document["Statement"][1]["Resource"] = serde_json::json!("*");
        document["Statement"][1]["Condition"] = serde_json::json!({"StringEquals": {"aws:username": "blocked"}});
        let conditional =
            Policy::parse_config(&serde_json::to_vec(&document).expect("serialize policy")).expect("parse conditional Deny");
        assert!(conditional.is_allowed(&args).await);
        let conditions = HashMap::from([("username".to_string(), vec!["blocked".to_string()])]);
        args.conditions = &conditions;
        assert!(!conditional.is_allowed(&args).await);
    }

    #[tokio::test]
    async fn security_conditions_enforce_identity_and_bucket_denies() {
        for (operator, key, policy_value, request_value, denied) in [
            ("NumericNotEquals", "s3:object-lock-remaining-retention-days", "30", None, true),
            ("NumericNotEquals", "s3:object-lock-remaining-retention-days", "30", Some("30"), false),
            ("NumericNotEquals", "s3:object-lock-remaining-retention-days", "30", Some("10"), true),
            ("DateNotEquals", "s3:object-lock-retain-until-date", "2030-01-01T00:00:00Z", None, true),
            (
                "DateNotEquals",
                "s3:object-lock-retain-until-date",
                "2030-01-01T00:00:00Z",
                Some("2030-01-01T00:00:00Z"),
                false,
            ),
            ("DateGreaterThan", "aws:EpochTime", "2020-01-01T00:00:00Z", Some("1577836801"), true),
            ("DateGreaterThan", "aws:EpochTime", "2020-01-01T00:00:00Z", Some("1577836799"), false),
            (
                "NotIpAddress",
                "aws:SourceIp",
                "2001:db8:85a3::8a2e:370:7334",
                Some("2001:db8:ffff::1"),
                true,
            ),
            (
                "NotIpAddress",
                "aws:SourceIp",
                "2001:db8:85a3::8a2e:370:7334",
                Some("2001:db8:85a3::8a2e:370:7334"),
                false,
            ),
            (
                "IpAddress",
                "aws:SourceIp",
                "2001:db8:85a3::8a2e:370:7334",
                Some("2001:db8:ffff::1"),
                false,
            ),
            ("IpAddress", "aws:SourceIp", "2001:db8::/32", Some("2001:db8:ffff::1"), true),
        ] {
            let mut document = serde_json::json!({
                "Version": "2012-10-17", "Statement": [
                    {"Effect": "Allow", "Action": "s3:PutObject", "Resource": "arn:aws:s3:::bucket/*"},
                    {"Effect": "Deny", "Action": "s3:PutObject", "Resource": "arn:aws:s3:::bucket/*",
                     "Condition": {operator: {key: policy_value}}}
                ]
            });
            let policy =
                Policy::parse_config(&serde_json::to_vec(&document).expect("serialize policy")).expect("parse identity policy");
            let conditions = request_value
                .map(|value| {
                    HashMap::from([(key.split_once(':').expect("condition prefix").1.to_string(), vec![value.to_string()])])
                })
                .unwrap_or_default();
            let claims = HashMap::new();
            let args = Args {
                account: "user",
                groups: &None,
                action: Action::S3Action(S3Action::PutObjectAction),
                bucket: "bucket",
                object: "object",
                conditions: &conditions,
                claims: &claims,
                is_owner: false,
                deny_only: false,
            };
            assert_eq!(policy.is_allowed(&args).await, !denied, "identity {operator} {key} {request_value:?}");
            for statement in document["Statement"].as_array_mut().expect("statements array") {
                statement["Principal"] = serde_json::json!("*");
            }
            let policy: BucketPolicy = serde_json::from_slice(&serde_json::to_vec(&document).expect("serialize bucket policy"))
                .expect("parse bucket policy");
            assert_eq!(
                policy
                    .is_allowed(&BucketPolicyArgs {
                        account: "user",
                        groups: &None,
                        action: args.action,
                        bucket: "bucket",
                        object: "object",
                        conditions: &conditions,
                        is_owner: false,
                    })
                    .await,
                !denied,
                "bucket {operator} {key} {request_value:?}"
            );
        }
    }

    #[tokio::test]
    async fn service_principal_never_grants_access_to_a_named_access_key() {
        for principal in [
            serde_json::json!({"Service": "logging.s3.amazonaws.com"}),
            serde_json::json!({"Service": "*"}),
            serde_json::json!({"Service": "logging.s3.amazonaws.com", "AWS": "authorized-user"}),
        ] {
            let document = serde_json::json!({
                "Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": principal,
                "Action": ["s3:GetObject", "s3:PutObject"], "Resource": "arn:aws:s3:::bucket/*"}]
            });
            let policy: BucketPolicy = serde_json::from_slice(&serde_json::to_vec(&document).unwrap()).unwrap();
            for action in [S3Action::GetObjectAction, S3Action::PutObjectAction] {
                for account in ["logging.s3.amazonaws.com", "authorized-user"] {
                    let allowed = policy
                        .is_allowed(&BucketPolicyArgs {
                            account,
                            groups: &None,
                            action: Action::S3Action(action),
                            bucket: "bucket",
                            object: "log",
                            conditions: &HashMap::new(),
                            is_owner: false,
                        })
                        .await;
                    assert_eq!(allowed, account == "authorized-user" && principal.get("AWS").is_some());
                }
            }
            assert_eq!(serde_json::to_value(&policy).unwrap()["Statement"][0]["Principal"], principal);
        }
    }

    #[tokio::test]
    async fn directory_objects_obey_prefix_denies_in_identity_and_bucket_policies() {
        let mut document = serde_json::json!({
            "Version": "2012-10-17", "Statement": [
                {"Effect": "Allow", "Action": "s3:*", "Resource": "arn:aws:s3:::bucket/*"},
                {"Effect": "Deny", "Action": "s3:*", "Resource": "arn:aws:s3:::bucket/private/*"}
            ]
        });
        let identity = Policy::parse_config(&serde_json::to_vec(&document).unwrap()).unwrap();
        for statement in document["Statement"].as_array_mut().unwrap() {
            statement["Principal"] = serde_json::json!("*");
        }
        let bucket: BucketPolicy = serde_json::from_slice(&serde_json::to_vec(&document).unwrap()).unwrap();
        for action in [
            S3Action::GetObjectAction,
            S3Action::PutObjectAction,
            S3Action::DeleteObjectAction,
            S3Action::DeleteObjectVersionAction,
        ] {
            for (object, allowed) in [
                ("private/", false),
                ("private/child", false),
                ("public/", true),
                ("private", true),
            ] {
                let conditions = HashMap::new();
                assert_eq!(
                    identity
                        .is_allowed(&Args {
                            account: "user",
                            groups: &None,
                            action: Action::S3Action(action),
                            bucket: "bucket",
                            object,
                            conditions: &conditions,
                            claims: &HashMap::new(),
                            is_owner: false,
                            deny_only: false,
                        })
                        .await,
                    allowed,
                    "identity {action:?} {object}"
                );
                for account in ["user", ""] {
                    assert_eq!(
                        bucket
                            .is_allowed(&BucketPolicyArgs {
                                account,
                                groups: &None,
                                action: Action::S3Action(action),
                                bucket: "bucket",
                                object,
                                conditions: &conditions,
                                is_owner: false,
                            })
                            .await,
                        allowed,
                        "bucket {account} {action:?} {object}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn lifecycle_action_aliases_preserve_policy_semantics() {
        let policy_aws = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":["s3:GetLifecycleConfiguration","s3:PutLifecycleConfiguration"],"Resource":"arn:aws:s3:::bucket"}
            ]}"#,
        )
        .expect("policy with AWS lifecycle action names parses");
        let serialized_aws = policy_aws.to_export_value().expect("export lifecycle policy (AWS input)");
        assert_eq!(
            serialized_aws["Statement"][0]["Action"],
            serde_json::json!(["s3:GetLifecycleConfiguration", "s3:PutLifecycleConfiguration"])
        );

        let policy_legacy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":["s3:GetBucketLifecycle","s3:PutBucketLifecycle"],"Resource":"arn:aws:s3:::bucket"}
            ]}"#,
        )
        .expect("policy with legacy lifecycle action names parses");
        let serialized_legacy = policy_legacy
            .to_export_value()
            .expect("export lifecycle policy (legacy input)");
        assert_eq!(
            serialized_legacy["Statement"][0]["Action"],
            serde_json::json!(["s3:GetLifecycleConfiguration", "s3:PutLifecycleConfiguration"])
        );

        let stored =
            serde_json::to_value(crate::policy::PolicyDoc::new(policy_aws.clone())).expect("serialize stored IAM policy");
        assert_eq!(
            stored["Policy"]["Statement"][0]["Action"],
            serde_json::json!(["s3:GetBucketLifecycle", "s3:PutBucketLifecycle"])
        );

        let get = Args {
            account: "user",
            groups: &None,
            action: Action::S3Action(S3Action::GetBucketLifecycleAction),
            bucket: "bucket",
            conditions: &HashMap::new(),
            is_owner: false,
            object: "",
            claims: &HashMap::new(),
            deny_only: false,
        };
        let put = Args {
            action: Action::S3Action(S3Action::PutBucketLifecycleAction),
            ..get.clone()
        };
        assert!(policy_aws.is_allowed(&get).await);
        assert!(policy_aws.is_allowed(&put).await);
        assert!(policy_legacy.is_allowed(&get).await);
        assert!(policy_legacy.is_allowed(&put).await);

        let denied_legacy_allow_aws_deny = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":["s3:GetBucketLifecycle","s3:PutBucketLifecycle"],"Resource":"arn:aws:s3:::bucket"},
                {"Effect":"Deny","Action":"s3:PutLifecycleConfiguration","Resource":"arn:aws:s3:::bucket"}
            ]}"#,
        )
        .expect("policy mixing legacy allow and AWS deny parses");
        assert!(denied_legacy_allow_aws_deny.is_allowed(&get).await);
        assert!(!denied_legacy_allow_aws_deny.is_allowed(&put).await);

        let denied_aws_allow_legacy_deny = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":["s3:GetLifecycleConfiguration","s3:PutLifecycleConfiguration"],"Resource":"arn:aws:s3:::bucket"},
                {"Effect":"Deny","Action":"s3:PutBucketLifecycle","Resource":"arn:aws:s3:::bucket"}
            ]}"#,
        )
        .expect("policy mixing AWS allow and legacy deny parses");
        assert!(denied_aws_allow_legacy_deny.is_allowed(&get).await);
        assert!(!denied_aws_allow_legacy_deny.is_allowed(&put).await);
    }

    #[test]
    fn lifecycle_policy_export_rewrites_not_action_only() {
        let policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Sid":"s3:GetBucketLifecycle","Effect":"Deny","NotAction":["s3:GetBucketLifecycle","s3:ListBucket"],"Resource":"arn:aws:s3:::bucket"}
            ]}"#,
        )
        .expect("NotAction policy parses");

        let exported = policy.to_export_value().expect("export NotAction policy");
        let statement = &exported["Statement"][0];
        assert_eq!(
            statement["NotAction"],
            serde_json::json!(["s3:GetLifecycleConfiguration", "s3:ListBucket"])
        );
        assert_eq!(statement["Sid"], "s3:GetBucketLifecycle");
        assert!(statement.get("Action").is_none());
    }

    #[test]
    fn minio_documented_replication_policies_parse() {
        let source = br#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":["admin:SetBucketTarget","admin:GetBucketTarget"],"Sid":"EnableRemoteBucketConfiguration"},
            {"Effect":"Allow","Action":["s3:GetReplicationConfiguration","s3:ListBucket","s3:ListBucketMultipartUploads",
                "s3:GetBucketLocation","s3:GetBucketVersioning","s3:GetObjectRetention","s3:GetObjectLegalHold",
                "s3:PutReplicationConfiguration"],
             "Resource":["arn:aws:s3:::*"],"Sid":"EnableReplicationRuleConfiguration"}
        ]}"#;
        let target = br#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":["s3:GetReplicationConfiguration","s3:ListBucket","s3:ListBucketMultipartUploads",
                "s3:GetBucketLocation","s3:GetBucketVersioning","s3:GetBucketObjectLockConfiguration",
                "s3:GetEncryptionConfiguration"],
             "Resource":["arn:aws:s3:::*"],"Sid":"EnableReplicationOnBucket"},
            {"Effect":"Allow","Action":["s3:GetReplicationConfiguration","s3:ReplicateTags","s3:AbortMultipartUpload",
                "s3:GetObject","s3:GetObjectVersion","s3:GetObjectVersionTagging","s3:PutObject","s3:PutObjectRetention",
                "s3:PutBucketObjectLockConfiguration","s3:PutObjectLegalHold","s3:DeleteObject","s3:ReplicateObject",
                "s3:ReplicateDelete"],
             "Resource":["arn:aws:s3:::*"],"Sid":"EnableReplicatingDataIntoBucket"}
        ]}"#;

        Policy::parse_config(source).expect("MinIO documented source-side replication policy parses");
        Policy::parse_config(target).expect("MinIO documented target-side replication policy parses");

        let misspelled = String::from_utf8_lossy(target).replace("s3:GetEncryptionConfiguration", "s3:GetEncryptionConfig");
        assert!(Policy::parse_config(misspelled.as_bytes()).is_err(), "unknown actions stay rejected");
    }

    #[tokio::test]
    async fn encryption_configuration_action_aliases_preserve_policy_semantics() {
        let get = Args {
            account: "user",
            groups: &None,
            action: Action::S3Action(S3Action::GetBucketEncryptionAction),
            bucket: "bucket",
            conditions: &HashMap::new(),
            is_owner: false,
            object: "",
            claims: &HashMap::new(),
            deny_only: false,
        };
        let put = Args {
            action: Action::S3Action(S3Action::PutBucketEncryptionAction),
            ..get.clone()
        };
        let list = Args {
            action: Action::S3Action(S3Action::ListBucketAction),
            ..get.clone()
        };

        let read_only = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:GetEncryptionConfiguration","Resource":"arn:aws:s3:::bucket"}
            ]}"#,
        )
        .expect("policy naming s3:GetEncryptionConfiguration parses");
        assert!(read_only.is_allowed(&get).await);
        assert!(!read_only.is_allowed(&put).await);
        assert!(!read_only.is_allowed(&list).await);

        let write_only = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:PutEncryptionConfiguration","Resource":"arn:aws:s3:::bucket"}
            ]}"#,
        )
        .expect("policy naming s3:PutEncryptionConfiguration parses");
        assert!(write_only.is_allowed(&put).await);
        assert!(!write_only.is_allowed(&get).await);

        let stored = serde_json::to_value(crate::policy::PolicyDoc::new(read_only)).expect("serialize stored IAM policy");
        assert_eq!(stored["Policy"]["Statement"][0]["Action"], serde_json::json!(["s3:GetBucketEncryption"]));

        let existing_allow_alias_deny = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":["s3:GetBucketEncryption","s3:PutBucketEncryption"],"Resource":"arn:aws:s3:::bucket"},
                {"Effect":"Deny","Action":"s3:PutEncryptionConfiguration","Resource":"arn:aws:s3:::bucket"}
            ]}"#,
        )
        .expect("policy mixing both spellings parses");
        assert!(existing_allow_alias_deny.is_allowed(&get).await);
        assert!(!existing_allow_alias_deny.is_allowed(&put).await);
    }

    #[tokio::test]
    async fn ghsa_67gh_builtin_and_bucket_policy_grants_isolate_website_accelerate_and_payment() {
        let subresource_actions = [
            S3Action::GetBucketAccelerateConfigurationAction,
            S3Action::PutBucketAccelerateConfigurationAction,
            S3Action::GetBucketRequestPaymentAction,
            S3Action::PutBucketRequestPaymentAction,
            S3Action::GetBucketWebsiteAction,
            S3Action::PutBucketWebsiteAction,
            S3Action::DeleteBucketWebsiteAction,
        ];
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let args_for = |action: S3Action| Args {
            account: "user",
            groups: &None,
            action: Action::S3Action(action),
            bucket: "bucket",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };

        let policy_admin_only = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":["s3:GetBucketPolicy","s3:PutBucketPolicy","s3:DeleteBucketPolicy"],"Resource":"arn:aws:s3:::bucket"}
            ]}"#,
        )
        .expect("bucket-policy-only policy parses");
        for action in subresource_actions {
            assert!(
                !policy_admin_only.is_allowed(&args_for(action)).await,
                "bucket-policy grant must not authorize {action:?}"
            );
        }

        for (builtin, expected) in [
            ("readwrite", true),
            ("consoleAdmin", true),
            ("readonly", false),
            ("writeonly", false),
            ("diagnostics", false),
        ] {
            let (_, policy) = crate::policy::default::DEFAULT_POLICIES
                .iter()
                .find(|(name, _)| *name == builtin)
                .unwrap_or_else(|| panic!("builtin policy {builtin}"));
            for action in subresource_actions {
                assert_eq!(policy.is_allowed(&args_for(action)).await, expected, "builtin {builtin} for {action:?}");
            }
        }

        let aws_accelerate = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":["s3:GetAccelerateConfiguration","s3:PutAccelerateConfiguration"],"Resource":"arn:aws:s3:::bucket"},
                {"Effect":"Deny","Action":"s3:PutBucketAccelerateConfiguration","Resource":"arn:aws:s3:::bucket"}
            ]}"#,
        )
        .expect("AWS accelerate policy parses");
        assert!(
            aws_accelerate
                .is_allowed(&args_for(S3Action::GetBucketAccelerateConfigurationAction))
                .await
        );
        assert!(
            !aws_accelerate
                .is_allowed(&args_for(S3Action::PutBucketAccelerateConfigurationAction))
                .await,
            "explicit Deny under either accelerate spelling must win"
        );
        assert!(
            !aws_accelerate
                .is_allowed(&args_for(S3Action::GetBucketRequestPaymentAction))
                .await
        );
    }

    #[test]
    fn cors_normalization_only_changes_action_values_and_is_idempotent() {
        let mut policy = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [
                {"Action": "S3:gEtBucketCORS", "Resource": "arn:aws:s3:::bucket/s3:GetBucketCORS"},
                {
                    "NotAction": ["s3:putbucketcors", "s3:GetObject", "s3:DeleteBucketCORS"],
                    "Condition": {"StringEquals": {"s3:prefix": "s3:PutBucketCORS"}}
                },
                {"Action": ["s3:GetBucketCORS", "s3:PutBucketCors", "s3:PutBucketCORSRules", "S3:deletebucketcors"]},
                {"NotAction": "S3:PUTBUCKETCORS"},
                {"Action": "s3:DeleteBucketCORS"},
                {"NotAction": "S3:dEleteBucketCOrS"}
            ]
        });
        let mut expected = policy.clone();
        expected["Statement"][0]["Action"] = "s3:GetBucketCors".into();
        expected["Statement"][1]["NotAction"][0] = "s3:PutBucketCors".into();
        expected["Statement"][1]["NotAction"][2] = "s3:DeleteBucketCors".into();
        expected["Statement"][2]["Action"][0] = "s3:GetBucketCors".into();
        expected["Statement"][2]["Action"][3] = "s3:DeleteBucketCors".into();
        expected["Statement"][3]["NotAction"] = "s3:PutBucketCors".into();
        expected["Statement"][4]["Action"] = "s3:DeleteBucketCors".into();
        expected["Statement"][5]["NotAction"] = "s3:DeleteBucketCors".into();
        assert!(BucketPolicy::normalize_cors_actions(&mut policy));
        assert_eq!(policy, expected);
        assert!(!BucketPolicy::normalize_cors_actions(&mut policy));
        assert_eq!(policy, expected);
    }

    #[tokio::test]
    async fn cors_action_aliases_preserve_policy_semantics() {
        let get = Args {
            account: "user",
            groups: &None,
            action: Action::S3Action(S3Action::GetBucketCorsAction),
            bucket: "bucket",
            conditions: &HashMap::new(),
            is_owner: false,
            object: "",
            claims: &HashMap::new(),
            deny_only: false,
        };
        let put = Args {
            action: Action::S3Action(S3Action::PutBucketCorsAction),
            ..get.clone()
        };
        let delete = Args {
            action: Action::S3Action(S3Action::DeleteBucketCorsAction),
            ..get.clone()
        };
        let list = Args {
            action: Action::S3Action(S3Action::ListBucketAction),
            ..get.clone()
        };

        let aws_spelling = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":["s3:GetBucketCORS","s3:PutBucketCORS","s3:DeleteBucketCORS"],"Resource":"arn:aws:s3:::bucket"}
            ]}"#,
        )
        .expect("policy naming AWS uppercase CORS actions parses");
        assert!(aws_spelling.is_allowed(&get).await);
        assert!(aws_spelling.is_allowed(&put).await);
        assert!(aws_spelling.is_allowed(&delete).await);
        assert!(!aws_spelling.is_allowed(&list).await);

        let stored = serde_json::to_value(crate::policy::PolicyDoc::new(aws_spelling)).expect("serialize stored IAM policy");
        assert_eq!(
            stored["Policy"]["Statement"][0]["Action"],
            serde_json::json!(["s3:GetBucketCors", "s3:PutBucketCors", "s3:DeleteBucketCors"])
        );

        let mixed_deny = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":["s3:GetBucketCors","s3:PutBucketCors","s3:DeleteBucketCors"],"Resource":"arn:aws:s3:::bucket"},
                {"Effect":"Deny","Action":"S3:putbucketcors","Resource":"arn:aws:s3:::bucket"}
            ]}"#,
        )
        .expect("policy mixing RustFS and AWS CORS spellings parses");
        assert!(mixed_deny.is_allowed(&get).await);
        assert!(!mixed_deny.is_allowed(&put).await);
        assert!(mixed_deny.is_allowed(&delete).await);

        let delete_deny = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:DeleteBucketCors","Resource":"arn:aws:s3:::bucket"},
                {"Effect":"Deny","Action":"S3:deletebucketcors","Resource":"arn:aws:s3:::bucket"}
            ]}"#,
        )
        .expect("mixed-case CORS delete policy");
        assert!(!delete_deny.is_allowed(&delete).await);

        let bucket_policy: BucketPolicy = serde_json::from_slice(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Principal":"*","Action":"s3:PutBucketCORS","Resource":"arn:aws:s3:::bucket"}
            ]}"#,
        )
        .expect("bucket policy naming s3:PutBucketCORS parses");
        assert!(
            bucket_policy
                .is_allowed(&BucketPolicyArgs {
                    account: "user",
                    groups: &None,
                    action: Action::S3Action(S3Action::PutBucketCorsAction),
                    bucket: "bucket",
                    conditions: &HashMap::new(),
                    is_owner: false,
                    object: "",
                })
                .await
        );

        assert!(
            Policy::parse_config(
                br#"{"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutBucketCORSRules","Resource":"arn:aws:s3:::bucket"}
                ]}"#
            )
            .is_err(),
            "unknown CORS action names stay rejected"
        );
    }

    #[tokio::test]
    async fn force_delete_actions_require_an_explicit_grant() {
        let wildcard = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:*"],"Resource":["arn:aws:s3:::*"]}]}"#,
        )
        .expect("wildcard policy parses");
        let explicit = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:ForceDeleteObject","s3:ForceDeleteBucket","s3:DeleteObject"],"Resource":["arn:aws:s3:::*"]}]}"#,
        )
        .expect("explicit policy parses");
        let denied = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":["s3:ForceDeleteObject"],"Resource":["arn:aws:s3:::*"]},
                {"Effect":"Deny","Action":["s3:ForceDeleteObject"],"Resource":["arn:aws:s3:::*"]}
            ]}"#,
        )
        .expect("deny policy parses");

        let wildcard_deny = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":["s3:ForceDeleteObject","s3:DeleteObject"],"Resource":["arn:aws:s3:::*"]},
                {"Effect":"Deny","Action":["s3:*"],"Resource":["arn:aws:s3:::*"]}
            ]}"#,
        )
        .expect("wildcard deny policy parses");

        assert!(allows(&wildcard, "s3:DeleteObject").await);
        assert!(!allows(&wildcard, "s3:ForceDeleteObject").await);
        assert!(!allows(&wildcard, "s3:ForceDeleteBucket").await);
        assert!(allows(&explicit, "s3:ForceDeleteObject").await);
        assert!(allows(&explicit, "s3:ForceDeleteBucket").await);
        assert!(!allows(&denied, "s3:ForceDeleteObject").await);
        assert!(!allows(&wildcard_deny, "s3:ForceDeleteObject").await);
        assert!(!allows(&wildcard_deny, "s3:DeleteObject").await);
    }

    #[tokio::test]
    async fn not_action_allow_does_not_grant_force_delete() {
        for not_action in ["s3:*", "s3:GetObject"] {
            let iam = Policy::parse_config(
                format!(
                    r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","NotAction":["{not_action}"],"Resource":["arn:aws:s3:::*"]}}]}}"#
                )
                .as_bytes(),
            )
            .expect("NotAction policy parses");
            let bucket: BucketPolicy = serde_json::from_str(&format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":["*"]}},"NotAction":["{not_action}"],"Resource":["arn:aws:s3:::bucket","arn:aws:s3:::bucket/*"]}}]}}"#
            ))
            .expect("NotAction bucket policy parses");

            for action in ["s3:ForceDeleteObject", "s3:ForceDeleteBucket"] {
                assert!(!allows(&iam, action).await, "IAM NotAction {not_action} must not grant {action}");
                assert!(
                    !bucket_allows(&bucket, action).await,
                    "bucket NotAction {not_action} must not grant {action}"
                );
            }
        }

        // NotAction still grants ordinary actions it does not exclude.
        let iam = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","NotAction":["s3:GetObject"],"Resource":["arn:aws:s3:::*"]}]}"#,
        )
        .expect("NotAction policy parses");
        assert!(allows(&iam, "s3:DeleteObject").await);

        // Deny + NotAction keeps plain wildcard semantics: s3:* excludes
        // force-delete, a narrower exclusion still denies it.
        let deny_all_but = |not_action: &str| {
            Policy::parse_config(
                format!(
                    r#"{{"Version":"2012-10-17","Statement":[
                        {{"Effect":"Allow","Action":["s3:ForceDeleteObject"],"Resource":["arn:aws:s3:::*"]}},
                        {{"Effect":"Deny","NotAction":["{not_action}"],"Resource":["arn:aws:s3:::*"]}}
                    ]}}"#
                )
                .as_bytes(),
            )
            .expect("deny NotAction policy parses")
        };
        assert!(allows(&deny_all_but("s3:*"), "s3:ForceDeleteObject").await);
        assert!(!allows(&deny_all_but("s3:GetObject"), "s3:ForceDeleteObject").await);
    }

    #[tokio::test]
    async fn not_action_allow_does_not_grant_cross_family_actions() {
        async fn eval(policy: &Policy, action: &str, bucket: &str, object: &str) -> bool {
            let conditions = HashMap::new();
            let claims = HashMap::new();
            let groups = None;
            let args = Args {
                account: "user",
                groups: &groups,
                action: Action::try_from(action).expect("action parses"),
                bucket,
                conditions: &conditions,
                is_owner: false,
                object,
                claims: &claims,
                deny_only: false,
            };
            policy.is_allowed(&args).await
        }

        // Admin/STS/KMS requests often pass an empty bucket/object (which resolves to
        // "/") or a warehouse bucket; an S3 NotAction Allow must never cross into them.
        for (resource_clause, bucket, object) in [
            (r#""Resource":["arn:aws:s3:::*"]"#, "", ""),
            (r#""Resource":["arn:aws:s3:::*/*"]"#, "", ""),
            (r#""Resource":["*"]"#, "", ""),
            (r#""NotResource":["arn:aws:s3:::secret/*"]"#, "", ""),
            (r#""Resource":["arn:aws:s3:::warehouse","arn:aws:s3:::warehouse/*"]"#, "warehouse", ""),
        ] {
            for not_action in ["s3:DeleteObject", "s3:*"] {
                let iam = Policy::parse_config(
                    format!(
                        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","NotAction":["{not_action}"],{resource_clause}}}]}}"#
                    )
                    .as_bytes(),
                )
                .expect("NotAction policy parses");

                for action in [
                    "admin:CreateUser",
                    "admin:AttachUserOrGroupPolicy",
                    "admin:ListUsers",
                    "admin:GetTableBucket",
                    "sts:AssumeRole",
                    "kms:ListKeys",
                    "kms:Decrypt",
                ] {
                    assert!(
                        !eval(&iam, action, bucket, object).await,
                        "IAM NotAction {not_action} with {resource_clause} must not grant {action}"
                    );
                }
            }
        }

        // The same statement still grants non-excluded S3 actions (except force-delete).
        let s3_not_delete = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","NotAction":["s3:DeleteObject"],"Resource":["arn:aws:s3:::*"]}]}"#,
        )
        .expect("S3 NotAction policy parses");
        assert!(allows(&s3_not_delete, "s3:GetObject").await);
        assert!(!allows(&s3_not_delete, "s3:DeleteObject").await);
        assert!(!allows(&s3_not_delete, "s3:ForceDeleteObject").await);

        // An explicit admin NotAction stays confined to admin actions.
        let admin_not_delete = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","NotAction":["admin:DeleteUser"],"Resource":["*"]}]}"#,
        )
        .expect("admin NotAction policy parses");
        assert!(eval(&admin_not_delete, "admin:CreateUser", "", "").await);
        assert!(!eval(&admin_not_delete, "admin:DeleteUser", "", "").await);
        assert!(!allows(&admin_not_delete, "s3:GetObject").await);
        assert!(!eval(&admin_not_delete, "kms:ListKeys", "", "").await);
        assert!(!eval(&admin_not_delete, "sts:AssumeRole", "", "").await);

        // Deny + NotAction keeps covering every non-excluded action family.
        let deny = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":["admin:*"]},
                {"Effect":"Allow","Action":["kms:*"]},
                {"Effect":"Allow","Action":["sts:*"]},
                {"Effect":"Deny","NotAction":["s3:GetObject"],"Resource":["arn:aws:s3:::*"]}
            ]}"#,
        )
        .expect("deny NotAction policy parses");
        assert!(!eval(&deny, "admin:CreateUser", "", "").await);
        assert!(!eval(&deny, "kms:ListKeys", "", "").await);
        assert!(!eval(&deny, "sts:AssumeRole", "", "").await);

        // An empty ActionSet paired with an empty NotAction fails closed.
        let empty = crate::policy::ActionSet::default();
        assert!(!empty.statement_covers(&empty, &Action::S3Action(S3Action::GetObjectAction), false));
        assert!(!empty.statement_covers(&empty, &Action::S3Action(S3Action::GetObjectAction), true));
    }

    #[tokio::test]
    async fn s3vectors_not_action_allow_grants_only_unexcluded_vector_actions() {
        let policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","NotAction":["s3vectors:DeleteVectors"],"Resource":["arn:aws:s3vectors:us-east-1::bucket/media/index/embeddings.v1"]}]}"#,
        )
        .expect("Vector NotAction policy parses");
        assert!(allows_with_vector_context(&policy, "s3vectors:GetVectors").await);
        assert!(!allows_with_vector_context(&policy, "s3vectors:DeleteVectors").await);
    }

    #[tokio::test]
    async fn s3vectors_not_action_allow_rejects_cross_family_grants() {
        let vector_allow = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3vectors:GetVectors"],"Resource":["*"]}]}"#,
        )
        .expect("explicit Vector Allow parses");
        assert!(allows_with_vector_context(&vector_allow, "s3vectors:GetVectors").await);
        for excluded in ["s3:DeleteObject", "admin:DeleteUser", "sts:AssumeRole", "kms:Decrypt"] {
            let policy = Policy::parse_config(
                format!(
                    r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","NotAction":["{excluded}"],"Resource":["*"]}}]}}"#
                )
                .as_bytes(),
            )
            .expect("foreign-family NotAction policy parses");
            assert!(
                !allows_with_vector_context(&policy, "s3vectors:GetVectors").await,
                "NotAction {excluded} must not grant Vector access"
            );
        }

        let vector_not_delete = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","NotAction":["s3vectors:DeleteVectors"],"Resource":["*"]}]}"#,
        )
        .expect("Vector NotAction policy parses");
        for action in ["s3:GetObject", "admin:CreateUser", "sts:AssumeRole", "kms:Decrypt"] {
            let explicit_allow = Policy::parse_config(
                format!(
                    r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":["{action}"],"Resource":["*"]}}]}}"#
                )
                .as_bytes(),
            )
            .expect("explicit foreign-family Allow parses");
            assert!(
                allows_with_vector_context(&explicit_allow, action).await,
                "the same request for {action} must be valid under its explicit Allow"
            );
            assert!(
                !allows_with_vector_context(&vector_not_delete, action).await,
                "Vector NotAction must not grant {action}"
            );
        }
    }

    #[tokio::test]
    async fn s3vectors_not_action_deny_preserves_exclusion_and_cross_family_scope() {
        let mut policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":["s3vectors:*"],"Resource":["*"]},
                {"Effect":"Allow","Action":["s3:GetObject"],"Resource":["*"]},
                {"Effect":"Allow","Action":["admin:CreateUser"],"Resource":["*"]},
                {"Effect":"Allow","Action":["sts:AssumeRole"],"Resource":["*"]},
                {"Effect":"Allow","Action":["kms:Decrypt"],"Resource":["*"]}
            ]}"#,
        )
        .expect("explicit Allow statements parse");
        let denied_actions = [
            "s3vectors:GetVectors",
            "s3:GetObject",
            "admin:CreateUser",
            "sts:AssumeRole",
            "kms:Decrypt",
        ];
        for action in denied_actions {
            assert!(allows_with_vector_context(&policy, action).await, "explicit Allow covers {action}");
        }
        assert!(allows_with_vector_context(&policy, "s3vectors:DeleteVectors").await);
        let deny = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","NotAction":["s3vectors:DeleteVectors"],"Resource":["*"]}]}"#,
        )
        .expect("Vector Deny NotAction parses");
        policy.statements.extend(deny.statements);
        policy.is_valid().expect("combined policy validates");
        assert!(allows_with_vector_context(&policy, "s3vectors:DeleteVectors").await);
        for action in denied_actions {
            assert!(
                !allows_with_vector_context(&policy, action).await,
                "Vector Deny NotAction must retain its cross-family denial of {action}"
            );
        }
    }

    #[tokio::test]
    async fn s3vectors_not_action_allow_respects_explicit_deny() {
        let policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","NotAction":["s3vectors:DeleteVectors"],"Resource":["arn:aws:s3vectors:us-east-1::bucket/media/index/embeddings.v1"]},
                {"Effect":"Deny","Action":["s3vectors:GetVectors"],"Resource":["arn:aws:s3vectors:us-east-1::bucket/media/index/embeddings.v1"]}
            ]}"#,
        )
        .expect("Vector NotAction Allow with explicit Deny parses");
        assert!(!allows_with_vector_context(&policy, "s3vectors:GetVectors").await);
        assert!(!allows_with_vector_context(&policy, "s3vectors:DeleteVectors").await);
        assert!(allows_with_vector_context(&policy, "s3vectors:QueryVectors").await);
    }

    async fn allows_with_vector_context(policy: &Policy, action: &str) -> bool {
        let conditions = HashMap::from([("RequestedRegion".to_owned(), vec!["us-east-1".to_owned()])]);
        policy
            .is_allowed(&Args {
                account: "user",
                groups: &None,
                action: Action::try_from(action).expect("action parses"),
                bucket: "media",
                conditions: &conditions,
                is_owner: false,
                object: "embeddings.v1",
                claims: &HashMap::new(),
                deny_only: false,
            })
            .await
    }

    async fn bucket_allows(policy: &BucketPolicy, action: &str) -> bool {
        let conditions = HashMap::new();
        policy
            .is_allowed(&BucketPolicyArgs {
                account: "user",
                groups: &None,
                action: Action::try_from(action).expect("action parses"),
                bucket: "bucket",
                conditions: &conditions,
                is_owner: false,
                object: "folder/a",
            })
            .await
    }

    #[tokio::test]
    async fn multi_factor_auth_present_condition_enforces_bool_and_bool_if_exists() -> Result<()> {
        use crate::policy::variables::multi_factor_auth_present;
        use serde_json::json;

        let conditions_for = |claims: &HashMap<String, Value>| {
            HashMap::from([("MultiFactorAuthPresent".to_string(), vec![multi_factor_auth_present(claims).to_string()])])
        };
        let verified = HashMap::from([
            ("parent".to_string(), json!("alice")),
            ("exp".to_string(), json!(4_102_444_800u64)),
            ("x-rustfs-mfa-verified".to_string(), json!(true)),
        ]);
        let service_account = HashMap::from([
            ("parent".to_string(), json!("alice")),
            ("exp".to_string(), json!(4_102_444_800u64)),
            ("x-rustfs-mfa-verified".to_string(), json!(true)),
            ("sa-policy".to_string(), json!("inherited-policy")),
        ]);
        let long_term = HashMap::from([("x-rustfs-mfa-verified".to_string(), json!(true))]);
        let expired = HashMap::from([
            ("parent".to_string(), json!("alice")),
            ("exp".to_string(), json!(1u64)),
            ("x-rustfs-mfa-verified".to_string(), json!(true)),
        ]);
        let malformed_exp = HashMap::from([
            ("parent".to_string(), json!("alice")),
            ("exp".to_string(), json!("4102444800")),
            ("x-rustfs-mfa-verified".to_string(), json!(true)),
        ]);
        let malformed_parent = HashMap::from([
            ("parent".to_string(), json!("")),
            ("exp".to_string(), json!(4_102_444_800u64)),
            ("x-rustfs-mfa-verified".to_string(), json!(true)),
        ]);

        let mfa_policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*","Condition":{"Bool":{"aws:MultiFactorAuthPresent":"true"}}}]}"#,
        )?;
        for (claims, expected) in [
            (&verified, true),
            (&service_account, false),
            (&long_term, false),
            (&expired, false),
            (&malformed_exp, false),
            (&malformed_parent, false),
        ] {
            let conditions = conditions_for(claims);
            let args = Args {
                account: "alice",
                groups: &None,
                action: Action::S3Action(S3Action::GetObjectAction),
                bucket: "bucket",
                conditions: &conditions,
                is_owner: false,
                object: "object",
                claims,
                deny_only: false,
            };
            assert_eq!(
                mfa_policy.is_allowed(&args).await,
                expected,
                "Bool aws:MultiFactorAuthPresent == true must only allow verified temporary sessions"
            );
        }

        let bucket_policy: BucketPolicy = serde_json::from_str(
            r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"*"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*","Condition":{"BoolIfExists":{"aws:MultiFactorAuthPresent":"false"}}}]}"#,
        )?;
        for (claims, expected) in [
            (&long_term, true),
            (&service_account, true),
            (&expired, true),
            (&malformed_exp, true),
            (&malformed_parent, true),
            (&verified, false),
        ] {
            let conditions = conditions_for(claims);
            let args = BucketPolicyArgs {
                account: "alice",
                groups: &None,
                action: Action::S3Action(S3Action::GetObjectAction),
                bucket: "bucket",
                conditions: &conditions,
                is_owner: false,
                object: "object",
            };
            assert_eq!(
                bucket_policy.is_allowed(&args).await,
                expected,
                "BoolIfExists aws:MultiFactorAuthPresent == false matches non-MFA and service-account callers"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn multi_factor_auth_present_condition_matches_normalized_variable_resolution() -> Result<()> {
        use crate::policy::variables::{PolicyVariableResolver, VariableContext, VariableResolver};

        let mfa_policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*","Condition":{"Bool":{"aws:MultiFactorAuthPresent":"true"}}}]}"#,
        )?;
        let claims = HashMap::from([
            ("parent".to_string(), serde_json::json!("alice")),
            ("exp".to_string(), serde_json::json!(4_102_444_800u64)),
            ("x-rustfs-mfa-verified".to_string(), serde_json::json!(true)),
        ]);

        for (values, expected) in [
            (vec![], false),
            (vec!["true"], true),
            (vec!["false"], false),
            (vec!["TRUE"], false),
            (vec![""], false),
            (vec!["invalid"], false),
        ] {
            let conditions: HashMap<String, Vec<String>> = HashMap::from([(
                "MultiFactorAuthPresent".to_string(),
                values.iter().map(|value| (*value).to_string()).collect(),
            )]);
            let resolver = VariableResolver::new(VariableContext {
                claims: Some(claims.clone()),
                conditions: conditions.clone(),
                ..Default::default()
            });
            let resolved = resolver
                .resolve("aws:MultiFactorAuthPresent")
                .await
                .expect("aws:MultiFactorAuthPresent always resolves");
            assert_eq!(resolved, expected.to_string(), "condition values {values:?} must resolve canonically");

            let args = Args {
                account: "alice",
                groups: &None,
                action: Action::S3Action(S3Action::GetObjectAction),
                bucket: "bucket",
                conditions: &conditions,
                is_owner: false,
                object: "object",
                claims: &claims,
                deny_only: false,
            };
            assert_eq!(
                mfa_policy.is_allowed(&args).await,
                expected,
                "Bool aws:MultiFactorAuthPresent == true must agree with variable resolution for {values:?}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn ghsa_mrjp_engine_operation_object_denies_override_bucket_allow() -> Result<()> {
        let policy = Policy::parse_config(
            br#"{
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Action": ["s3:GetObject", "s3:PutObject"],
                        "Resource": ["arn:aws:s3:::kv/*"]
                    },
                    {
                        "Effect": "Deny",
                        "Action": ["s3:GetObject", "s3:PutObject"],
                        "Resource": ["arn:aws:s3:::kv/secret/*"]
                    }
                ]
            }"#,
        )?;
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let groups = None;
        for (action, key, expected) in [
            (S3Action::GetObjectAction, "page", true),
            (S3Action::PutObjectAction, "page", true),
            (S3Action::GetObjectAction, "secret/page", false),
            (S3Action::PutObjectAction, "secret/page", false),
        ] {
            let args = Args {
                account: "user",
                groups: &groups,
                action: Action::S3Action(action),
                bucket: "kv",
                conditions: &conditions,
                is_owner: false,
                object: key,
                claims: &claims,
                deny_only: false,
            };
            assert_eq!(
                policy.is_allowed(&args).await,
                expected,
                "{action:?} on kv/{key} must honor the object deny over the bucket allow"
            );
        }
        Ok(())
    }

    async fn allows(policy: &Policy, action: &str) -> bool {
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let groups = None;
        policy
            .is_allowed(&Args {
                account: "user",
                groups: &groups,
                action: Action::try_from(action).expect("action parses"),
                bucket: "bucket",
                conditions: &conditions,
                is_owner: false,
                object: "folder/a",
                claims: &claims,
                deny_only: false,
            })
            .await
    }
}
