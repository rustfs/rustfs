// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Both legacy import endpoints use the same seven ZIP members. The stored
//! group and mapping versions, not the endpoint spelling, identify the data.

use super::super::{
    ALL_GROUPS_FILE, ALL_POLICIES_FILE, ALL_SVC_ACCTS_FILE, ALL_USERS_FILE, GROUP_POLICY_MAPPING_USER_TYPE,
    GROUP_POLICY_MAPPINGS_FILE, IAM_ASSETS_DIR, IAM_EXPORT_FILES, STS_USER_POLICY_MAPPINGS_FILE, USER_POLICY_MAPPINGS_FILE,
    imported_service_account_access_key_failure, imported_service_account_parent_allowed,
    imported_service_account_reserved_failure, imported_service_account_status, open_iam_import_archive, read_import_member,
    should_restore_group_as_disabled,
};
use super::{AdminAction, AdminRequest, Category, LIMIT, Outcome, S3Error, S3Result, unavailable, valid_id};
use crate::admin::handlers::iam_directory_v5::DirectoryRequest;
use rustfs_config::MAX_IAM_IMPORT_EXPANDED_SIZE;
use rustfs_credentials::Credentials;
use rustfs_iam::{
    error::Error as IamError,
    store::{GroupInfo, MappedPolicy, UserType, object::ObjectStore},
    sys::{IamSys, ImportedServiceAccount, NewServiceAccountOpts, SITE_REPLICATOR_SERVICE_ACCOUNT, STATUS_ENABLED},
};
use rustfs_madmin::{AddOrUpdateUserReq, SITE_REPL_API_VERSION, user::SRSvcAccCreate};
use rustfs_policy::{
    auth::{contains_reserved_chars, is_access_key_valid, is_secret_key_valid},
    policy::{Policy, default::DEFAULT_POLICIES, variables::MFA_VERIFIED_CLAIM},
};
use rustfs_s3_types::s3_error;
use serde::de::{DeserializeOwned, Deserializer as _, Error as _, MapAccess, Visitor};
use std::collections::{BTreeMap, BTreeSet};
use zeroize::Zeroizing;

type Iam = IamSys<ObjectStore>;

enum Asset {
    Policy(Box<Policy>),
    User(AddOrUpdateUserReq),
    Group(GroupInfo),
    Service(Box<SRSvcAccCreate>),
    Prepared(Box<ImportedServiceAccount>),
    Binding(MappedPolicy),
}

pub(super) struct Change {
    category: Category,
    name: String,
    asset: Asset,
}

fn invalid() -> S3Error {
    s3_error!(InvalidArgument, "invalid or unsupported IAM archive")
}

// Reject duplicate keys before a map implementation can overwrite an entry.
// Stop decoding at the operation budget, even for very small JSON objects.
struct Rows<T>(std::marker::PhantomData<T>, usize);
impl<'de, T: DeserializeOwned> Visitor<'de> for Rows<T> {
    type Value = BTreeMap<String, T>;
    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("an IAM object")
    }
    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
        let mut rows = BTreeMap::new();
        while let Some(key) = map.next_key::<String>()? {
            if rows.len() >= self.1 || rows.contains_key(&key) {
                return Err(M::Error::custom("invalid IAM import entry"));
            }
            rows.insert(key, map.next_value::<T>()?);
        }
        Ok(rows)
    }
}

fn decode<T: DeserializeOwned>(
    data: &[u8],
    rows: &mut Vec<Change>,
    category: Category,
    convert: impl Fn(T) -> Asset,
) -> S3Result<()> {
    let mut json = serde_json::Deserializer::from_slice(data);
    let items = json
        .deserialize_map(Rows::<T>(std::marker::PhantomData, LIMIT - rows.len()))
        .map_err(|_| invalid())?;
    json.end().map_err(|_| invalid())?;
    rows.extend(items.into_iter().map(|(name, value)| Change {
        category,
        name,
        asset: convert(value),
    }));
    Ok(())
}

pub(super) fn parse(data: &[u8]) -> S3Result<Vec<Change>> {
    let mut zip = open_iam_import_archive(data).map_err(|_| invalid())?;
    let mut members = BTreeMap::new();
    for index in 0..zip.len() {
        let member = zip.by_index(index).map_err(|_| invalid())?;
        let name = member.name().map_err(|_| invalid())?;
        let file = name
            .strip_prefix(IAM_ASSETS_DIR)
            .and_then(|p| p.strip_prefix('/'))
            .ok_or_else(invalid)?;
        if file.is_empty() && member.is_dir() {
            continue;
        }
        if !IAM_EXPORT_FILES.contains(&file) || members.insert(file.to_owned(), index).is_some() {
            return Err(invalid());
        }
    }
    if members.is_empty() {
        return Err(invalid());
    }
    let mut budget = MAX_IAM_IMPORT_EXPANDED_SIZE;
    let mut rows = Vec::new();
    for &file in IAM_EXPORT_FILES {
        let Some(&index) = members.get(file) else { continue };
        let mut member = zip.by_index(index).map_err(|_| invalid())?;
        if member.size() > budget {
            return Err(s3_error!(EntityTooLarge));
        }
        let bytes = Zeroizing::new(read_import_member(&mut member, &mut budget).map_err(|_| invalid())?);
        match file {
            ALL_POLICIES_FILE => decode(&bytes, &mut rows, Category::Policies, Asset::Policy)?,
            ALL_USERS_FILE => decode(&bytes, &mut rows, Category::Users, Asset::User)?,
            ALL_GROUPS_FILE => decode(&bytes, &mut rows, Category::Groups, Asset::Group)?,
            ALL_SVC_ACCTS_FILE => decode(&bytes, &mut rows, Category::ServiceAccounts, Asset::Service)?,
            USER_POLICY_MAPPINGS_FILE => decode(&bytes, &mut rows, Category::UserPolicyBindings, Asset::Binding)?,
            GROUP_POLICY_MAPPINGS_FILE => decode(&bytes, &mut rows, Category::GroupPolicyBindings, Asset::Binding)?,
            STS_USER_POLICY_MAPPINGS_FILE => decode(&bytes, &mut rows, Category::StsPolicyBindings, Asset::Binding)?,
            _ => return Err(invalid()),
        }
    }
    Ok(rows)
}

fn valid_name(name: &str) -> bool {
    name.len() <= 250 && valid_id(name) && !name.ends_with(rustfs_utils::path::GLOBAL_DIR_SUFFIX)
}

// Full IAM exports include built-ins. Only accept an unchanged definition that
// is already effective on this deployment. A custom name follows the normal write path.
async fn builtin_policy_matches(iam: &Iam, name: &str, policy: &Policy) -> Option<bool> {
    let (_, builtin) = DEFAULT_POLICIES.iter().find(|(reserved, _)| *reserved == name)?;
    let Ok(expected) = builtin.to_export_value() else {
        return Some(false);
    };
    let matches = |doc: &Policy| doc.to_export_value().is_ok_and(|value| value == expected);
    Some(!policy.is_empty() && matches(policy) && iam.get_policy_doc(name).await.is_ok_and(|current| matches(&current.policy)))
}

fn regular_name(name: &str, root: &str) -> bool {
    valid_name(name)
        && name != root
        && name != SITE_REPLICATOR_SERVICE_ACCOUNT
        && is_access_key_valid(name)
        && !contains_reserved_chars(name)
}

async fn regular(iam: &Iam, name: &str) -> Option<bool> {
    match iam.is_temp_user(name).await {
        Err(IamError::NoSuchUser(_)) => None,
        Ok((false, _)) => Some(matches!(iam.is_service_account(name).await, Ok((false, _)))),
        _ => Some(false),
    }
}

fn prepare_service(
    name: &str,
    request: &SRSvcAccCreate,
    root: &str,
    caller: &Credentials,
    owner: bool,
) -> Option<ImportedServiceAccount> {
    if imported_service_account_reserved_failure(name).is_some()
        || imported_service_account_access_key_failure(name, &request.access_key).is_some()
        || !imported_service_account_parent_allowed(root, &request.parent, caller, owner)
        || !regular_name(name, root)
        || name == request.parent
        || name == caller.access_key
        || !is_secret_key_valid(&request.secret_key)
        || request
            .api_version
            .as_deref()
            .is_some_and(|version| version != SITE_REPL_API_VERSION)
    {
        return None;
    }
    let session_policy = request
        .session_policy
        .as_str()
        .map(|text| Policy::parse_config(text.as_bytes()))
        .transpose()
        .ok()?;
    rustfs_iam::sys::validate_strict_policy_claims(&request.claims).ok()?;
    let mut claims = request.claims.clone();
    if !owner {
        rustfs_iam::sys::remove_verified_federated_policy(&mut claims);
    }
    claims.remove(MFA_VERIFIED_CLAIM);
    let opts = NewServiceAccountOpts {
        session_policy,
        access_key: name.to_owned(),
        secret_key: request.secret_key.clone(),
        name: Some(request.name.clone()),
        description: Some(request.description.clone()),
        expiration: request.expiration,
        allow_site_replicator_account: false,
        claims: Some(claims),
        status: Some(imported_service_account_status(&request.status)?),
    };
    let groups = (!request.groups.is_empty()).then(|| request.groups.clone());
    ImportedServiceAccount::prepare(&request.parent, groups, opts).ok()
}

#[derive(Default)]
struct Catalog {
    users: BTreeSet<String>,
    groups: BTreeSet<String>,
    policies: BTreeMap<String, bool>,
}

impl Catalog {
    async fn has_user(&self, iam: &Iam, name: &str) -> bool {
        self.users.contains(name) || regular(iam, name).await == Some(true)
    }

    async fn check(&mut self, change: &mut Change, iam: &Iam, root: &str, caller: &Credentials, owner: bool) -> bool {
        let name = &change.name;
        if !valid_name(name) {
            return false;
        }
        match &change.asset {
            Asset::Policy(doc) => {
                if name.contains(',')
                    || (!doc.is_empty() && doc.validate().is_err())
                    || builtin_policy_matches(iam, name, doc).await == Some(false)
                {
                    return false;
                }
                self.policies.insert(name.clone(), !doc.is_empty());
                true
            }
            Asset::User(user) => {
                regular_name(name, root)
                    && is_secret_key_valid(&user.secret_key)
                    && user.policy.as_deref().is_none_or(str::is_empty)
                    && regular(iam, name).await != Some(false)
                    && self.users.insert(name.clone())
            }
            Asset::Group(group) => {
                if !matches!(group.version, 0 | 1)
                    || contains_reserved_chars(name)
                    || !(group.status.eq_ignore_ascii_case(STATUS_ENABLED) || should_restore_group_as_disabled(&group.status))
                {
                    return false;
                }
                for user in &group.members {
                    if !regular_name(user, root) || !self.has_user(iam, user).await {
                        return false;
                    }
                }
                self.groups.insert(name.clone())
            }
            Asset::Service(request) => {
                let Some(service) = prepare_service(name, request, root, caller, owner) else { return false };
                if self.users.contains(name)
                    || request.parent != root
                        && request.parent != caller.parent_user
                        && !self.has_user(iam, &request.parent).await
                {
                    return false;
                }
                match iam.is_service_account(name).await {
                    Ok((true, parent)) if parent == request.parent => {}
                    Err(IamError::NoSuchUser(_)) => {}
                    _ => return false,
                }
                change.asset = Asset::Prepared(Box::new(service));
                true
            }
            Asset::Binding(mapping) => {
                if !matches!(mapping.version, 0 | 1) {
                    return false;
                }
                let valid = match change.category {
                    Category::GroupPolicyBindings => self.groups.contains(name) || iam.get_group_description(name).await.is_ok(),
                    Category::UserPolicyBindings => self.has_user(iam, name).await,
                    Category::StsPolicyBindings => regular(iam, name).await != Some(false) && name != root,
                    _ => false,
                };
                if !valid {
                    return false;
                }
                if !mapping.policies.is_empty() {
                    for policy in mapping.policies.split(',') {
                        if !valid_name(policy) {
                            return false;
                        }
                        let exists = match self.policies.get(policy) {
                            Some(present) => *present,
                            None => iam.get_policy_doc(policy).await.is_ok(),
                        };
                        if !exists {
                            return false;
                        }
                    }
                }
                true
            }
            Asset::Prepared(_) => false,
        }
    }
}

pub(super) async fn inspect(req: &AdminRequest, changes: &mut [Change]) -> S3Result<Vec<(Category, Outcome)>> {
    let directory = DirectoryRequest::resolve(req).await?;
    directory.require(AdminAction::ImportIAMAction, None).await?;
    let context = directory.context()?;
    let iam = context.iam().handle();
    let root = context.action_credentials().get().ok_or_else(unavailable)?;
    let caller = &directory.caller().credentials;
    let owner = directory.caller().is_owner && caller.session_token.is_empty() && !caller.is_service_account();
    let mut catalog = Catalog::default();
    let mut entries = Vec::with_capacity(changes.len());
    for change in changes {
        let valid = catalog.check(change, &iam, &root.access_key, caller, owner).await;
        entries.push((change.category, if valid { Outcome::Skipped } else { Outcome::Failed }));
    }
    Ok(entries)
}

impl Change {
    pub(super) async fn apply(self, iam: &Iam, caller: &Credentials) -> (Outcome, bool) {
        // Service imports can identify pre-write failures even when the
        // archive keeps the conservative Unconfirmed receipt for that row.
        let mut restored = None;
        let name = self.name.as_str();
        let result = match self.asset {
            Asset::Policy(policy) => {
                if let Some(unchanged) = builtin_policy_matches(iam, name, &policy).await {
                    return (if unchanged { Outcome::Applied } else { Outcome::Failed }, false);
                }
                if policy.is_empty() {
                    iam.delete_policy(name, true).await.map(|_| ())
                } else {
                    iam.set_policy(name, *policy).await.map(|_| ())
                }
            }
            Asset::User(user) => iam.create_user(name, &user).await.map(|_| ()),
            Asset::Group(group) => {
                let added = iam.add_users_to_group(name, group.members).await;
                if added.is_ok()
                    && should_restore_group_as_disabled(&group.status)
                    && iam.set_group_status(name, false).await.is_err()
                {
                    return (Outcome::Unconfirmed, true);
                }
                added.map(|_| ())
            }
            Asset::Prepared(service) => service.commit_tracked(iam, caller, restored.insert(false)).await,
            Asset::Binding(mapping) => {
                let (kind, group) = match self.category {
                    Category::UserPolicyBindings => (UserType::Reg, false),
                    Category::GroupPolicyBindings => (GROUP_POLICY_MAPPING_USER_TYPE, true),
                    Category::StsPolicyBindings => (UserType::Sts, false),
                    _ => return (Outcome::Failed, false),
                };
                iam.policy_db_set(name, kind, group, &mapping.policies).await.map(|_| ())
            }
            Asset::Service(_) => return (Outcome::Failed, false),
        };
        match result {
            Ok(()) => (Outcome::Applied, true),
            Err(_) if restored == Some(true) => (Outcome::Unconfirmed, true),
            Err(
                IamError::InvalidArgument
                | IamError::AccessKeyAlreadyExists
                | IamError::PolicyInUse
                | IamError::UserRevisionMismatch
                | IamError::NoSuchGroup(_)
                | IamError::NoSuchPolicy
                | IamError::NoSuchUser(_),
            ) => (Outcome::Failed, false),
            // A user update can fail after committing credentials, for example
            // during session revocation. Never describe such I/O as reversible.
            Err(_) => (Outcome::Unconfirmed, restored.is_none()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    async fn import_fixture() -> (tempfile::TempDir, Arc<Iam>, Credentials) {
        use rustfs_iam::store::{Store as _, object::IAM_CONFIG_PREFIX, object::ObjectStore};

        let (dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        ObjectStore::new(Arc::clone(&store))
            .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .unwrap();
        let iam = rustfs_iam::build_iam_sys(store).await.unwrap();
        let caller = Credentials {
            access_key: "import-root".to_owned(),
            secret_key: "import-root-secret".to_owned(),
            ..Default::default()
        };
        (dir, iam, caller)
    }

    #[tokio::test]
    async fn iam_import_v5_round_trips_exported_builtin_policies_without_rewriting_them() {
        let (_dir, iam, caller) = import_fixture().await;
        let user = "exported-reader";
        iam.create_user(
            user,
            &AddOrUpdateUserReq {
                secret_key: caller.secret_key.clone(),
                policy: None,
                status: rustfs_madmin::AccountStatus::Enabled,
            },
        )
        .await
        .unwrap();
        iam.policy_db_set(user, UserType::Reg, false, "readonly").await.unwrap();
        let zip = crate::admin::handlers::user::build_iam_export_archive(&iam, IAM_EXPORT_FILES)
            .await
            .unwrap();
        let mut changes = parse(&zip).unwrap();
        assert!(
            changes
                .iter()
                .any(|row| row.name == user && row.category == Category::UserPolicyBindings)
        );
        let mut catalog = Catalog::default();
        for change in &mut changes {
            assert!(
                catalog.check(change, &iam, &caller.access_key, &caller, true).await,
                "preview rejected an exported row for {}",
                change.name
            );
        }
        for (name, _) in DEFAULT_POLICIES.iter() {
            assert_eq!(catalog.policies.get(*name), Some(&true));
        }
        for change in changes {
            let builtin = change.category == Category::Policies;
            assert!(change.apply(&iam, &caller).await == (Outcome::Applied, !builtin));
        }
    }

    #[tokio::test]
    async fn iam_import_v5_rejects_builtin_policy_mutations_and_deletions() {
        let (_dir, iam, caller) = import_fixture().await;
        let replacement = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:*"],"Resource":["arn:aws:s3:::*"]}]}"#,
        )
        .unwrap();

        let mut catalog = Catalog::default();
        for (reserved, _) in DEFAULT_POLICIES.iter() {
            let before = iam.get_policy_doc(reserved).await.expect("built-in policy present");

            let mut overwrite = Change {
                category: Category::Policies,
                name: (*reserved).to_owned(),
                asset: Asset::Policy(Box::new(replacement.clone())),
            };
            assert!(
                !catalog.check(&mut overwrite, &iam, &caller.access_key, &caller, true).await,
                "preview must reject overwriting built-in policy {reserved}"
            );
            assert!(overwrite.apply(&iam, &caller).await == (Outcome::Failed, false));

            let mut delete = Change {
                category: Category::Policies,
                name: (*reserved).to_owned(),
                asset: Asset::Policy(Box::default()),
            };
            assert!(
                !catalog.check(&mut delete, &iam, &caller.access_key, &caller, true).await,
                "preview must reject deleting built-in policy {reserved}"
            );
            assert!(delete.apply(&iam, &caller).await == (Outcome::Failed, false));

            let after = iam.get_policy_doc(reserved).await.expect("built-in policy preserved");
            assert_eq!(
                serde_json::to_value(&after.policy).unwrap(),
                serde_json::to_value(&before.policy).unwrap(),
                "built-in policy {reserved} must remain unchanged"
            );
        }

        // Custom policies remain importable and users can still bind to built-in policies.
        let mut custom = Change {
            category: Category::Policies,
            name: "custom-imported-policy".to_owned(),
            asset: Asset::Policy(Box::new(replacement)),
        };
        assert!(catalog.check(&mut custom, &iam, &caller.access_key, &caller, true).await);
        assert!(custom.apply(&iam, &caller).await == (Outcome::Applied, true));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn iam_import_v5_rejects_null_if_exists_in_service_account_claims() {
        use rustfs_credentials::{EMBEDDED_POLICY_TYPE, IAM_POLICY_CLAIM_NAME_SA};
        use rustfs_iam::sys::{FEDERATED_POLICY_BOUNDARY_CLAIM, SESSION_POLICY_NAME, SESSION_POLICY_NAME_EXTRACTED};
        use rustfs_madmin::SRSessionPolicy;
        use serde_json::Value;
        use std::collections::HashMap;

        let (_dir, iam, root_caller) = import_fixture().await;
        // The store reads back the saved account using the process credentials, even when the request has a scoped root.
        let _ = rustfs_credentials::init_global_action_credentials(
            Some(root_caller.access_key.clone()),
            Some(root_caller.secret_key.clone()),
        );
        let parent = "v5-claims-parent";
        iam.create_user(
            parent,
            &AddOrUpdateUserReq {
                secret_key: "v5-claims-parent-secret".to_owned(),
                policy: None,
                status: rustfs_madmin::AccountStatus::Enabled,
            },
        )
        .await
        .unwrap();
        let non_owner_caller = Credentials {
            access_key: parent.to_owned(),
            secret_key: "v5-claims-parent-secret".to_owned(),
            ..Default::default()
        };

        let legacy_raw = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::bucket/*"],"Condition":{"NullIfExists":{"aws:UserAgent":"false"}}}]}"#;
        let legacy_b64 = base64_simd::URL_SAFE_NO_PAD.encode_to_string(legacy_raw.as_bytes());
        let valid_raw = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::bucket/*"],"Condition":{"Null":{"aws:UserAgent":"false"}}}]}"#;
        let valid_b64 = base64_simd::URL_SAFE_NO_PAD.encode_to_string(valid_raw.as_bytes());

        let make_req = |access_key: &str, claims: HashMap<String, Value>, session_policy: SRSessionPolicy| SRSvcAccCreate {
            parent: parent.to_owned(),
            access_key: access_key.to_owned(),
            secret_key: "v5ImportSvcSecret123".to_owned(),
            groups: Vec::new(),
            claims,
            session_policy,
            status: "on".to_owned(),
            name: "svc".to_owned(),
            description: "svc".to_owned(),
            expiration: None,
            api_version: None,
        };

        for (label, bad_claims) in [
            (
                "sessionPolicy",
                HashMap::from([(SESSION_POLICY_NAME.to_owned(), Value::String(legacy_b64.clone()))]),
            ),
            (
                "sessionPolicy-extracted",
                HashMap::from([(SESSION_POLICY_NAME_EXTRACTED.to_owned(), Value::String(legacy_raw.to_owned()))]),
            ),
            (
                "federated-boundary",
                HashMap::from([(FEDERATED_POLICY_BOUNDARY_CLAIM.to_owned(), Value::String(legacy_b64.clone()))]),
            ),
        ] {
            for (owner, caller) in [(true, &root_caller), (false, &non_owner_caller)] {
                let mut catalog = Catalog::default();
                let mut change = Change {
                    category: Category::ServiceAccounts,
                    name: format!("v5-bad-{label}-{owner}"),
                    asset: Asset::Service(Box::new(make_req(
                        &format!("v5-bad-{label}-{owner}"),
                        bad_claims.clone(),
                        SRSessionPolicy::default(),
                    ))),
                };
                assert!(
                    !catalog.check(&mut change, &iam, &root_caller.access_key, caller, owner).await,
                    "v5 preview must reject NullIfExists in {label} (owner={owner})"
                );
            }

            // Direct defense-in-depth check on ImportedServiceAccount::prepare.
            let direct = ImportedServiceAccount::prepare(
                parent,
                None,
                NewServiceAccountOpts {
                    access_key: format!("v5-direct-{label}"),
                    secret_key: "v5DirectSecret123".to_owned(),
                    claims: Some(bad_claims),
                    ..Default::default()
                },
            );
            assert!(direct.is_err(), "ImportedServiceAccount::prepare must reject NullIfExists in {label}");
        }

        // Valid non-NullIfExists policy claims pass preview and preserve embedded restriction on commit.
        let mut catalog = Catalog::default();
        let valid_ak = "v5-valid-claim-sa";
        let mut valid_change = Change {
            category: Category::ServiceAccounts,
            name: valid_ak.to_owned(),
            asset: Asset::Service(Box::new(make_req(
                valid_ak,
                HashMap::from([
                    (SESSION_POLICY_NAME.to_owned(), Value::String(valid_b64.clone())),
                    (FEDERATED_POLICY_BOUNDARY_CLAIM.to_owned(), Value::String(valid_b64)),
                ]),
                SRSessionPolicy::default(),
            ))),
        };
        assert!(
            catalog
                .check(&mut valid_change, &iam, &root_caller.access_key, &root_caller, true)
                .await
        );
        assert!(
            rustfs_iam::sys::with_scoped_root_credentials(Some(root_caller.clone()), valid_change.apply(&iam, &root_caller))
                .await
                == (Outcome::Applied, true)
        );
        let (_, imported_policy) = iam.get_service_account(valid_ak).await.expect("v5 service account stored");
        assert!(imported_policy.is_some());
        let stored_claims = iam.get_claims_for_svc_acc(valid_ak).await.expect("v5 service account claims");
        assert_eq!(
            stored_claims.get(IAM_POLICY_CLAIM_NAME_SA).and_then(Value::as_str),
            Some(EMBEDDED_POLICY_TYPE)
        );
    }
}
