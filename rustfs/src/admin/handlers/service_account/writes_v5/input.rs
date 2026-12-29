// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::super::{
    ResolvedUpdateExpiration, bounded_service_account_expiration, parse_new_service_account_policy,
    parse_update_service_account_policy, resolve_update_service_account_expiration,
};
use super::{OffsetDateTime, S3Result, ServiceAccountSummary, StoredCredentials, invalid, unavailable};
use crate::admin::handlers::{admin_v5::valid_etag, bucket_settings_v5::present_value, pagination_v5::valid_id};
use rustfs_iam::sys::{NewServiceAccountOpts, UpdateServiceAccountOpts};
use rustfs_madmin::{AddServiceAccountReq, UpdateServiceAccountReq};
use rustfs_policy::auth::{contains_reserved_chars, generate_credentials, is_access_key_valid, is_secret_key_valid};
use rustfs_utils::crypto::{HmacSha256, Mac};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeSet;
use time::format_description::well_known::Rfc3339;
use zeroize::Zeroizing;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Create {
    parent: String,
    #[serde(default, deserialize_with = "present_value")]
    access_key: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    secret_key: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    policy: Option<Map<String, Value>>,
    #[serde(default, deserialize_with = "present_value")]
    expire_time: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    display_name: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    description: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Update {
    name: String,
    etag: String,
    #[serde(default, deserialize_with = "present_value")]
    policy: Option<Map<String, Value>>,
    #[serde(default, deserialize_with = "present_value")]
    expire_time: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    display_name: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    description: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    enabled: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Rotate {
    pub(super) etag: String,
    pub(super) new_secret_key: String,
}

impl Update {
    pub(super) fn validate(&self, id: &str, mask: &str) -> S3Result<()> {
        let mut fields = BTreeSet::new();
        for field in mask.split(',') {
            if !fields.insert(field) {
                return Err(invalid());
            }
        }
        for (field, present) in [
            ("policy", self.policy.is_some()),
            ("expireTime", self.expire_time.is_some()),
            ("displayName", self.display_name.is_some()),
            ("description", self.description.is_some()),
            ("enabled", self.enabled.is_some()),
        ] {
            if fields.remove(field) != present {
                return Err(invalid());
            }
        }
        if !fields.is_empty() || self.name.strip_prefix("serviceAccounts/") != Some(id) || !valid_etag(&self.etag) {
            return Err(invalid());
        }
        Ok(())
    }
}

fn time(value: Option<String>) -> S3Result<Option<OffsetDateTime>> {
    value
        .map(|text| OffsetDateTime::parse(&text, &Rfc3339).map_err(|_| invalid()))
        .transpose()
}

pub(super) enum Change {
    Create {
        parent: String,
        opts: NewServiceAccountOpts,
        issue: bool,
    },
    Update(UpdateServiceAccountReq),
    Delete,
}

pub(super) struct Input {
    pub id: String,
    pub etag: Option<String>,
    pub request_id: Option<String>,
    pub binding: Option<[u8; 32]>,
    pub change: Change,
}

impl Input {
    pub fn project(&self, summary: &mut ServiceAccountSummary) {
        if let Change::Update(update) = &self.change {
            if update.new_name.is_none() {
                summary.name = None;
            }
            if update.new_description.is_none() {
                summary.description = None;
            }
            if update.new_expiration.is_none() {
                summary.expiration = None;
            }
        }
    }
}

pub(super) struct Parsed {
    pub(super) request_id: Option<String>,
    pub(super) body: Body,
}

pub(super) enum Body {
    Create(Create, bool),
    Update(Update),
    Rotate(String, Rotate),
    Delete(String, String),
}

// Bind the supplied credential before the receipt layer ever sees the input.
// Generated identifiers are deliberately excluded, so an omitted accessKey
// can be recovered by replaying the same client-secret create request.
fn bind(key: &str, value: &impl Serialize) -> S3Result<[u8; 32]> {
    if key.is_empty() {
        return Err(unavailable());
    }
    let bytes = Zeroizing::new(serde_json::to_vec(value).map_err(|_| unavailable())?);
    let mut mac = <HmacSha256 as rustfs_utils::crypto::KeyInit>::new_from_slice(key.as_bytes()).map_err(|_| unavailable())?;
    mac.update(b"rustfs.admin.v5.serviceAccounts.receipt.v1\0");
    mac.update(bytes.as_slice());
    Ok(mac.finalize().into_bytes().into())
}

impl Parsed {
    pub fn resolve(self, root: &StoredCredentials, caller: &StoredCredentials) -> S3Result<Input> {
        let binding = if self.request_id.is_some() {
            Some(match &self.body {
                Body::Create(body, false) => bind(&root.secret_key, body)?,
                Body::Update(body) => bind(&root.secret_key, body)?,
                Body::Delete(id, etag) => bind(&root.secret_key, &(id, etag))?,
                _ => return Err(invalid()),
            })
        } else {
            None
        };
        let (id, etag, change) = match self.body {
            Body::Create(body, issue) => {
                let requested = body
                    .parent
                    .strip_prefix("users/")
                    .filter(|id| valid_id(id))
                    .ok_or_else(invalid)?;
                let parent = if requested == caller.access_key && !caller.parent_user.is_empty() {
                    caller.parent_user.clone()
                } else {
                    requested.to_owned()
                };
                let (id, secret) = match (issue, body.access_key, body.secret_key) {
                    (true, None, None) => generate_credentials().map_err(|_| unavailable())?,
                    (false, id, Some(secret)) if is_secret_key_valid(&secret) => (
                        match id {
                            Some(id) => id,
                            None => rustfs_credentials::gen_access_key(20).map_err(|_| unavailable())?,
                        },
                        secret,
                    ),
                    _ => return Err(invalid()),
                };
                if !valid_id(&id)
                    || !is_access_key_valid(&id)
                    || contains_reserved_chars(&id)
                    || id.len() > 128
                    || id.ends_with(rustfs_utils::path::GLOBAL_DIR_SUFFIX)
                    || id == root.access_key
                    || !valid_id(&parent)
                {
                    return Err(invalid());
                }
                let request = AddServiceAccountReq {
                    target_user: Some(parent.clone()),
                    access_key: id.clone(),
                    secret_key: secret,
                    policy: body.policy.map(Value::Object),
                    expiration: time(body.expire_time)?,
                    name: body.display_name,
                    description: body.description,
                    comment: None,
                };
                request.validate().map_err(|_| invalid())?;
                let opts = NewServiceAccountOpts {
                    access_key: request.access_key,
                    secret_key: request.secret_key,
                    session_policy: parse_new_service_account_policy(request.policy.as_ref()).map_err(|_| invalid())?,
                    name: request.name,
                    description: request.description,
                    expiration: bounded_service_account_expiration(caller, request.expiration),
                    ..Default::default()
                };
                (id, None, Change::Create { parent, opts, issue })
            }
            Body::Update(body) => {
                let id = body.name.strip_prefix("serviceAccounts/").ok_or_else(invalid)?.to_owned();
                let expiration = match resolve_update_service_account_expiration(caller, time(body.expire_time)?) {
                    ResolvedUpdateExpiration::Omitted => None,
                    ResolvedUpdateExpiration::Clear => Some(OffsetDateTime::UNIX_EPOCH),
                    ResolvedUpdateExpiration::Set(value) => Some(value),
                };
                let update = UpdateServiceAccountReq {
                    new_secret_key: None,
                    new_status: body
                        .enabled
                        .map(|enabled| if enabled { "enabled".into() } else { "disabled".into() }),
                    new_policy: body.policy.map(Value::Object),
                    new_name: body.display_name,
                    new_description: body.description,
                    new_expiration: expiration,
                };
                update.validate().map_err(|_| invalid())?;
                (id, Some(body.etag), Change::Update(update))
            }
            Body::Rotate(id, body) => (
                id,
                Some(body.etag),
                Change::Update(UpdateServiceAccountReq {
                    new_secret_key: Some(body.new_secret_key),
                    new_status: None,
                    new_policy: None,
                    new_name: None,
                    new_description: None,
                    new_expiration: None,
                }),
            ),
            Body::Delete(id, etag) => (id, Some(etag), Change::Delete),
        };
        Ok(Input {
            id,
            etag,
            request_id: self.request_id,
            binding,
            change,
        })
    }
}

pub(super) fn options(update: &UpdateServiceAccountReq) -> S3Result<UpdateServiceAccountOpts> {
    Ok(UpdateServiceAccountOpts {
        secret_key: update.new_secret_key.clone(),
        status: update.new_status.clone(),
        name: update.new_name.clone(),
        description: update.new_description.clone(),
        expiration: update.new_expiration,
        session_policy: parse_update_service_account_policy(update.new_policy.clone()).map_err(|_| invalid())?,
        parent_user: None,
        allow_site_replicator_account: false,
    })
}
