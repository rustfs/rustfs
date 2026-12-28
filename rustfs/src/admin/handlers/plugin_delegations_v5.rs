// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! The original IAM user owns a delegation. A broker can request an attempt,
//! but never register a delegation on behalf of the user.

use super::{
    admin_v5::{etag_mismatch, read_json_body, read_json_body_with_validated_query},
    mutation_receipt_v5::{Admission, Request},
    operation_claims_v5::credential_digest,
    pagination_v5::parse_query,
    plugin_delegation::{authorized_owner, owner, response, storage_error},
};
use crate::admin::{
    operation::{AdminRequest, AdminResponse, Operation},
    runtime_sources::object_store_from_envelope,
};
use http::Method;
use matchit::Params;
use rustfs_iam::delegation::{Delegation, Restrictions};
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3Result, s3_error};
use serde::{Deserialize, Serialize, de::MapAccess};
use serde_json::{Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

const COLLECTION: &str = "/rustfs/admin/v5/pluginDelegations";

pub(super) enum PluginDelegationV5Handler {
    Create,
    Get,
    Revoke,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct CreateQuery {
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    #[serde(deserialize_with = "named_fields")]
    restrictions: RestrictionInput,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct RestrictionInput {
    deployment: String,
    bucket: String,
    input_prefix: String,
    #[serde(default, deserialize_with = "present_string")]
    output_bucket: Option<String>,
    output_prefix: String,
    expire_time: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Revoke {
    revision: String,
    #[serde(default, deserialize_with = "present_string")]
    request_id: Option<String>,
}

pub(super) fn present_string<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Option<String>, D::Error> {
    String::deserialize(de).map(Some)
}

// Serde also accepts positional arrays for structs. Nested objects must use
// field names, and duplicate fields must reach the typed decoder unchanged.
pub(super) fn named_fields<'de, D, T>(de: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct Object<T>(std::marker::PhantomData<T>);
    impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for Object<T> {
        type Value = T;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a JSON object with named fields")
        }
        fn visit_map<M: MapAccess<'de>>(self, map: M) -> Result<T, M::Error> {
            T::deserialize(serde::de::value::MapAccessDeserializer::new(map))
        }
    }
    de.deserialize_map(Object(std::marker::PhantomData))
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct VersionedObject {
    pub(super) bucket: String,
    pub(super) object: String,
    pub(super) version_id: String,
}

pub(super) fn valid_delegation_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}

pub(super) fn delegation_id<'a>(path: &'a str, suffix: &str) -> S3Result<&'a str> {
    path.strip_prefix(COLLECTION)
        .and_then(|rest| rest.strip_prefix('/'))
        .and_then(|rest| rest.strip_suffix(suffix))
        .filter(|id| valid_delegation_id(id))
        .ok_or_else(|| s3_error!(InvalidArgument))
}

pub(super) fn now() -> S3Result<u64> {
    OffsetDateTime::now_utc()
        .unix_timestamp()
        .try_into()
        .map_err(|_| s3_error!(ServiceUnavailable))
}

pub(super) fn timestamp(secs: i64) -> S3Result<String> {
    OffsetDateTime::from_unix_timestamp(secs)
        .map_err(|_| s3_error!(ServiceUnavailable))?
        .format(&Rfc3339)
        .map_err(|_| s3_error!(ServiceUnavailable))
}

impl RestrictionInput {
    fn into_restrictions(self) -> S3Result<Restrictions> {
        let expiry = OffsetDateTime::parse(&self.expire_time, &Rfc3339).map_err(|_| s3_error!(InvalidArgument))?;
        if expiry.nanosecond() != 0 {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(Restrictions {
            version: self.output_bucket.as_ref().map(|_| 2),
            deployment: self.deployment,
            bucket: self.bucket,
            input_prefix: self.input_prefix,
            output_bucket: self.output_bucket,
            output_prefix: self.output_prefix,
            expires_at_unix_seconds: expiry.unix_timestamp().try_into().map_err(|_| s3_error!(InvalidArgument))?,
        })
    }
}

fn delegation_view(record: &Delegation) -> S3Result<Value> {
    let scope = &record.restrictions;
    let expires = i64::try_from(scope.expires_at_unix_seconds).map_err(|_| s3_error!(ServiceUnavailable))?;
    let mut restrictions = json!({
        "deployment":scope.deployment, "bucket":scope.bucket, "inputPrefix":scope.input_prefix,
        "outputPrefix":scope.output_prefix, "expireTime":timestamp(expires)?,
    });
    if let Some(bucket) = &scope.output_bucket {
        restrictions["outputBucket"] = json!(bucket);
    }
    Ok(json!({
        "name":format!("pluginDelegations/{}",record.id),
        "owner":format!("users/{}",urlencoding::encode(&record.owner_access_key)),
        "revision":record.revision, "restrictions":restrictions,
    }))
}

async fn create(req: &mut AdminRequest) -> S3Result<AdminResponse> {
    let (iam, credentials) = authorized_owner(req, AdminAction::CreatePluginDelegationAction).await?;
    // Original-user authorization resolves IAM directly, without populating ReqInfo.
    let caller = credential_digest(&credentials);
    let user = credentials.access_key;
    let query: CreateQuery = parse_query(req.uri().query())?;
    let signed = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
    // Take the same durable signing snapshot as the compatible endpoint before
    // reading the request. A concurrent replacement must not inherit the grant.
    let signer = iam
        .prepare_plugin_delegation_owner(&user, signed.require_secret_key().map_err(|_| s3_error!(AccessDenied))?)
        .await
        .map_err(storage_error)?;
    let body: Create = read_json_body_with_validated_query(req, 16 * 1024).await?;
    let scope = body.restrictions.into_restrictions()?;
    let created = now()?;
    scope.validate(created).map_err(storage_error)?;
    let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let receipt = Request::for_owner(req, "CreatePluginDelegation", query.request_id.as_deref(), &scope, || Ok(caller))?;
    let record = match receipt.begin(&store).await? {
        Admission::Replay(reference) => {
            let id = reference["id"].as_str().ok_or_else(|| s3_error!(ServiceUnavailable))?;
            iam.read_active_plugin_delegation(&user, id, created)
                .await
                .map_err(storage_error)?
        }
        Admission::Fresh(permit) => {
            let record = iam
                .create_plugin_delegation(signer, scope, created)
                .await
                .map_err(storage_error)?;
            permit.finish(&json!({"id":record.id})).await?;
            record
        }
    };
    response(&delegation_view(&record)?)
}

#[async_trait::async_trait]
impl Operation for PluginDelegationV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        match self {
            Self::Create => {
                if req.method() != Method::POST || req.uri().path() != COLLECTION {
                    return Err(s3_error!(MethodNotAllowed));
                }
                create(&mut req).await
            }
            Self::Get => {
                if req.method() != Method::GET {
                    return Err(s3_error!(MethodNotAllowed));
                }
                let (iam, user) = owner(&req, AdminAction::GetPluginDelegationAction).await?;
                if req.uri().query().is_some() || !req.body_is_known_empty() {
                    return Err(s3_error!(InvalidArgument));
                }
                let id = delegation_id(req.uri().path(), "")?;
                let record = iam
                    .read_active_plugin_delegation(&user, id, now()?)
                    .await
                    .map_err(storage_error)?;
                response(&delegation_view(&record)?)
            }
            Self::Revoke => {
                if req.method() != Method::POST {
                    return Err(s3_error!(MethodNotAllowed));
                }
                let (iam, credentials) = authorized_owner(&req, AdminAction::RevokePluginDelegationAction).await?;
                let caller = credential_digest(&credentials);
                let user = credentials.access_key;
                let body: Revoke = read_json_body(&mut req).await?;
                let id = delegation_id(req.uri().path(), ":revoke")?;
                let record = iam.read_owned_plugin_delegation(&user, id).await.map_err(storage_error)?;
                if record.revision != body.revision {
                    return Err(etag_mismatch());
                }
                let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
                let receipt = Request::for_owner(
                    &req,
                    "RevokePluginDelegation",
                    body.request_id.as_deref(),
                    &(id, &body.revision),
                    || Ok(caller),
                )?;
                let empty = json!({});
                if let Admission::Fresh(permit) = receipt.begin(&store).await? {
                    iam.revoke_plugin_delegation(&user, id).await.map_err(storage_error)?;
                    permit.finish(&empty).await?;
                }
                response(&empty)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn registration(expiry: &str) -> Value {
        json!({"restrictions":{"deployment":"runner","bucket":"photos","inputPrefix":"in/","outputPrefix":"out/","expireTime":expiry}})
    }

    #[test]
    fn plugin_delegations_v5_reject_ambiguous_restrictions_and_time_boundaries() {
        const VALID: &str = "2026-01-01T00:00:01Z";
        let input = registration(VALID);
        let valid = serde_json::from_value::<Create>(input.clone()).expect("named restrictions");
        let scope = valid.restrictions.into_restrictions().expect("timestamp");
        assert!(scope.validate(scope.expires_at_unix_seconds - 1).is_ok());
        assert!(scope.validate(scope.expires_at_unix_seconds - 86_400).is_ok());
        assert!(scope.validate(scope.expires_at_unix_seconds - 86_401).is_err());
        assert!(scope.validate(scope.expires_at_unix_seconds).is_err());
        for invalid in ["2026-01-01T00:00:01.123Z", "1969-12-31T23:59:59Z", "2026-01-01", "invalid"] {
            let parsed = serde_json::from_value::<Create>(registration(invalid)).expect("string");
            assert!(parsed.restrictions.into_restrictions().is_err());
        }
        for invalid in [
            json!({"restrictions":["runner","photos","in/","artifacts","out/",VALID]}),
            json!({"restrictions":null}),
            json!({"restrictions":input["restrictions"],"owner":"other"}),
        ] {
            assert!(serde_json::from_value::<Create>(invalid).is_err());
        }
        let mut explicit_null = input.clone();
        explicit_null["restrictions"]["outputBucket"] = Value::Null;
        assert!(serde_json::from_value::<Create>(explicit_null).is_err());
        let duplicate = input.to_string().replace(r#""photos""#, r#""photos","bucket":"other""#);
        assert!(serde_json::from_str::<Create>(&duplicate).is_err());
        assert!(serde_json::from_str::<Revoke>(r#"{"revision":"old","revision":"new"}"#).is_err());
        assert!(serde_json::from_str::<Revoke>(r#"{"revision":"old","requestId":null}"#).is_err());
    }

    proptest! {
        #[test]
        fn plugin_delegations_v5_bind_only_literal_ids(
            id in prop_oneof!["[0-9a-f]{32}", "[A-Za-z0-9%/._:-]{0,70}"],
            suffix in prop_oneof![Just(""),Just(":revoke"),Just(":issueAttempt")],
        ) {
            let path = format!("{COLLECTION}/{id}{suffix}");
            let expected = id.len()==32 && id.bytes().all(|b|b.is_ascii_hexdigit() && !b.is_ascii_uppercase());
            prop_assert_eq!(delegation_id(&path,suffix).ok(),expected.then_some(id.as_str()));
            prop_assert!(delegation_id(&(path + "/"),suffix).is_err());
        }

        #[test]
        fn plugin_delegations_v5_restrictions_never_accept_positional_arrays(
            items in prop::collection::vec("[a-z0-9/]{0,16}",0..9),
        ) {
            let wire = json!({"restrictions":items});
            prop_assert!(serde_json::from_value::<Create>(wire).is_err());
        }
    }
}
