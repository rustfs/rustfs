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
    ADMIN_PREFIX, AdminOperation, AdminRequest, AdminResponse, ApiError, Method, Operation, Params, S3ErrorCode, S3Result,
    S3Router, StatusCode, Uri, admin_error, is_reserved_or_invalid_bucket, is_valid_object_prefix, json_response,
    validate_heal_admin_request_with_scope,
};
use crate::admin::auth::AdminResourceScope;
use crate::admin::runtime_sources::object_store_from_envelope;
use crate::admin::storage_api::runtime::ECStore;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::sync::Arc;
use uuid::Uuid;

const ROOT: &str = "/v4/heal/delete-residue";
const DEFAULT_LIMIT: u32 = 32;

pub(super) fn register(router: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    router.insert(Method::GET, &format!("{ADMIN_PREFIX}{ROOT}"), AdminOperation(&ListDeleteResidueHandler))?;
    router.insert(
        Method::GET,
        &format!("{ADMIN_PREFIX}{ROOT}/inspect"),
        AdminOperation(&InspectDeleteResidueHandler),
    )?;
    router.insert(
        Method::POST,
        &format!("{ADMIN_PREFIX}{ROOT}/discard"),
        AdminOperation(&DiscardDeleteResidueHandler),
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListQuery {
    bucket: String,
    cursor: Option<Uuid>,
    limit: Option<u32>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Target {
    bucket: String,
    object: String,
    pool: usize,
    set: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct DiscardRequest {
    bucket: String,
    object: String,
    pool: usize,
    set: usize,
    expected_fingerprint: String,
}

fn query<T: DeserializeOwned>(uri: &Uri) -> S3Result<T> {
    let query = uri.query().unwrap_or_default();
    if query.split('%').skip(1).any(|part| {
        !part
            .as_bytes()
            .get(..2)
            .is_some_and(|hex| hex.iter().all(u8::is_ascii_hexdigit))
    }) {
        return Err(admin_error(S3ErrorCode::InvalidArgument, "invalid percent escape"));
    }
    // Reject invalid UTF-8 before form decoding, which otherwise replaces it and can select a different key.
    percent_encoding::percent_decode_str(query)
        .decode_utf8()
        .map_err(|_| admin_error(S3ErrorCode::InvalidArgument, "invalid query encoding"))?;
    serde_urlencoded::from_str(query).map_err(|_| admin_error(S3ErrorCode::InvalidArgument, "invalid delete residue query"))
}

fn validate_bucket(bucket: &str) -> S3Result<()> {
    if bucket.contains('/') || is_reserved_or_invalid_bucket(bucket, false) {
        return Err(admin_error(S3ErrorCode::InvalidArgument, "invalid bucket name"));
    }
    Ok(())
}

fn validate_target(bucket: &str, object: &str) -> S3Result<()> {
    validate_bucket(bucket)?;
    if object.is_empty() || object.len() > 1024 || object.starts_with('/') || !is_valid_object_prefix(object) {
        return Err(admin_error(S3ErrorCode::InvalidArgument, "invalid exact object key"));
    }
    Ok(())
}

fn parse_discard(body: &[u8]) -> S3Result<DiscardRequest> {
    let q: DiscardRequest = serde_json::from_slice(body)
        .map_err(|_| admin_error(S3ErrorCode::InvalidRequest, "invalid delete residue discard request"))?;
    validate_target(&q.bucket, &q.object)?;
    if q.expected_fingerprint.len() != 64
        || !q
            .expected_fingerprint
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    {
        return Err(admin_error(S3ErrorCode::InvalidArgument, "invalid inspection fingerprint"));
    }
    Ok(q)
}

fn response(result: &impl Serialize) -> S3Result<AdminResponse> {
    let bytes = serde_json::to_vec(result)
        .map_err(|_| admin_error(S3ErrorCode::InternalError, "failed to encode delete residue response"))?;
    Ok(json_response(StatusCode::OK, bytes))
}

async fn authorized_store_with_scope(req: &AdminRequest, scope: AdminResourceScope<'_>) -> S3Result<Arc<ECStore>> {
    validate_heal_admin_request_with_scope(req, scope).await?;
    object_store_from_envelope(req.envelope())
        .ok_or_else(|| admin_error(S3ErrorCode::ServiceUnavailable, "object store is not ready"))
}

struct ListDeleteResidueHandler;

#[async_trait::async_trait]
impl Operation for ListDeleteResidueHandler {
    async fn call(&self, req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let parsed = query::<ListQuery>(req.uri());
        let bucket_scope = parsed.as_ref().map_or("", |q| q.bucket.as_str());
        let store = authorized_store_with_scope(&req, AdminResourceScope::bucket(bucket_scope)).await?;
        let q = parsed?;
        validate_bucket(&q.bucket)?;
        let page = store
            .list_delete_residue_candidates(&q.bucket, q.cursor, q.limit.unwrap_or(DEFAULT_LIMIT))
            .await
            .map_err(ApiError::from)?;
        response(&page)
    }
}

struct InspectDeleteResidueHandler;

#[async_trait::async_trait]
impl Operation for InspectDeleteResidueHandler {
    async fn call(&self, req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let parsed = query::<Target>(req.uri());
        let scope = match parsed.as_ref() {
            Ok(q) => AdminResourceScope::bucket_object(&q.bucket, &q.object),
            Err(_) => AdminResourceScope::bucket_object("", ""),
        };
        let store = authorized_store_with_scope(&req, scope).await?;
        let q = parsed?;
        validate_target(&q.bucket, &q.object)?;
        let preview = store
            .inspect_delete_residue(&q.bucket, &q.object, q.pool, q.set)
            .await
            .map_err(ApiError::from)?;
        response(&preview)
    }
}

struct DiscardDeleteResidueHandler;

#[async_trait::async_trait]
impl Operation for DiscardDeleteResidueHandler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            return Err(admin_error(S3ErrorCode::InvalidRequest, "authentication required"));
        }
        if req.uri().query().is_some() {
            validate_heal_admin_request_with_scope(&req, AdminResourceScope::bucket_object("", "")).await?;
            return Err(admin_error(S3ErrorCode::InvalidArgument, "discard accepts only a JSON body"));
        }
        let body = req
            .take_body()
            .store_all_limited(16 * 1024)
            .await
            .map_err(|_| admin_error(S3ErrorCode::InvalidRequest, "delete residue request too large or unreadable"))?;
        let parsed = parse_discard(&body);
        let scope = match parsed.as_ref() {
            Ok(q) => AdminResourceScope::bucket_object(&q.bucket, &q.object),
            Err(_) => AdminResourceScope::bucket_object("", ""),
        };
        let store = authorized_store_with_scope(&req, scope).await?;
        let q = parsed?;
        let result = store
            .discard_delete_residue(&q.bucket, &q.object, q.pool, q.set, &q.expected_fingerprint)
            .await
            .map_err(ApiError::from)?;
        response(&result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ghsa_cq6h_delete_residue_handlers_scope_heal_to_target() {
        let production = include_str!("delete_residue.rs")
            .split("\n#[cfg(test)]\n")
            .next()
            .expect("production source must precede tests");
        assert!(production.contains("validate_heal_admin_request_with_scope("));
        assert!(production.contains("AdminResourceScope::bucket(bucket_scope)"));
        assert!(production.contains("AdminResourceScope::bucket_object(&q.bucket, &q.object)"));
        assert!(!production.contains("validate_heal_admin_request(req)"));
    }

    #[test]
    fn delete_residue_requires_an_exact_unambiguous_target() {
        let uri = "/?bucket=bucket&object=a%2Fb%252Fc%2Bd&pool=0&set=3".parse().unwrap();
        let q: Target = query(&uri).unwrap();
        assert_eq!((q.object.as_str(), q.pool, q.set), ("a/b%2Fc+d", 0, 3));
        for bad in ["%ff", "%", "%4", "%yz"] {
            assert!(query::<Target>(&format!("/?bucket=bucket&object={bad}&pool=0&set=0").parse().unwrap()).is_err());
        }
        assert!(query::<ListQuery>(&"/?bucket=one&bucket=two".parse().unwrap()).is_err());
        assert!(query::<ListQuery>(&"/?bucket=one&remove=true".parse().unwrap()).is_err());
        assert!(validate_target("bucket", "../elsewhere").is_err());
        assert!(validate_target("bucket/", "a").is_err());
        assert!(validate_target(".rustfs.sys", "a").is_err());
        assert!(validate_target("bucket", "").is_err());
        assert!(serde_json::from_str::<DiscardRequest>(r#"{"bucket":"bucket","object":"a","pool":0,"set":0}"#).is_err());
    }

    proptest::proptest! {
        #[test]
        fn delete_residue_discard_requires_an_exact_fingerprint(
            len in 60usize..69, key_len in 1022usize..1027, invalid in "[G-Z]{1,4}"
        ) {
            let mut body = serde_json::json!({
                "bucket": "bucket", "object": "a".repeat(key_len), "pool": 0, "set": 0,
                "expectedFingerprint": "f".repeat(len),
            });
            let parse = |body: &serde_json::Value| parse_discard(&serde_json::to_vec(body).unwrap());
            proptest::prop_assert_eq!(parse(&body).is_ok(), key_len <= 1024 && len == 64);
            body["object"] = "key".into();
            body["expectedFingerprint"] = ("f".repeat(64 - invalid.len()) + &invalid).into();
            proptest::prop_assert!(parse(&body).is_err());
            body["expectedFingerprint"] = "0".repeat(64).into();
            proptest::prop_assert!(parse(&body).is_ok());
            let duplicate = body.to_string().replacen('{', r#"{"set":1,"#, 1);
            proptest::prop_assert!(parse_discard(duplicate.as_bytes()).is_err());
            body["force"] = true.into();
            proptest::prop_assert!(parse(&body).is_err());
        }

        #[test]
        fn delete_residue_decodes_exactly_one_key(key in ".{0,128}", index in 0usize..1024) {
            let encoded = percent_encoding::utf8_percent_encode(&key, percent_encoding::NON_ALPHANUMERIC);
            let target = format!("/?bucket=bucket&object={encoded}&pool={index}&set=0");
            let parsed: Target = query(&target.parse().unwrap()).unwrap();
            proptest::prop_assert_eq!(parsed.object, key);
            proptest::prop_assert_eq!(parsed.pool, index);
            for invalid in ["&object=other", "&pool=0", "&prefix=oops", "&set=%ff"] {
                let uri = format!("{target}{invalid}").parse().unwrap();
                proptest::prop_assert!(query::<Target>(&uri).is_err());
            }
        }
    }
}
