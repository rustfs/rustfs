// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Query a vector index without sending a source vector to the browser.

use super::admin_v5::read_limited_json_body;
use super::pagination_v5::{PageScope, invalid_page_token, page_size};
use crate::admin::auth::authenticate_envelope_credentials_with_context;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::utils::owned_json_response;
use crate::app::vector_usecase::{QueryByKey, QueryByKeyError, QueryByKeyPage, QueryCursor, TextClause, query_vectors_by_key};
use http::StatusCode;
use matchit::Params;
use rustfs_s3_types::{S3Result, s3_error};
use rustfs_utils::http::{SUFFIX_SOURCE_PROXY_REQUEST, get_header};
use serde::de::{self, DeserializeSeed, Error as _, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt;

pub(super) struct QueryVectorsByKeyV5Handler;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Input {
    key: String,
    top_k: i32,
    #[serde(default, deserialize_with = "filter")]
    filter: Option<Value>,
    #[serde(default, deserialize_with = "text_clause")]
    text: Option<TextClause>,
    #[serde(default)]
    return_metadata: bool,
    #[serde(default)]
    page_size: u32,
    #[serde(default, deserialize_with = "token")]
    page_token: Option<String>,
}

fn token<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    String::deserialize(d).map(Some)
}

// Use map-shaped parameters even inside the JSON body. A struct deserializer
// would also accept positional arrays, and Value alone discards duplicate keys.
fn text_clause<'de, D: Deserializer<'de>>(d: D) -> Result<Option<TextClause>, D::Error> {
    let fields = d.deserialize_map(Document(0))?;
    let field = |name: &str| {
        fields
            .get(name)
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| D::Error::custom("invalid text clause"))
    };
    let text = TextClause {
        metadata_key: field("metadataKey")?,
        text: field("text")?,
    };
    if fields.as_object().is_none_or(|map| map.len() != 2) {
        return Err(D::Error::custom("unknown text field"));
    }
    Ok(Some(text))
}

fn filter<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    let value = d.deserialize_map(Document(0))?;
    if value.as_object().is_none_or(|map| map.is_empty()) {
        return Err(D::Error::custom("empty vector filter"));
    }
    Ok(Some(value))
}

// Decode filters once in deterministic field order, including filters nested
// under $and and $or. Native filter validation still owns operator semantics.
#[derive(Copy, Clone)]
struct Document(u8);

impl<'de> DeserializeSeed<'de> for Document {
    type Value = Value;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Value, D::Error> {
        if self.0 > 32 {
            return Err(D::Error::custom("filter nesting limit exceeded"));
        }
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Document {
    type Value = Value;

    fn expecting(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("vector filter or text clause")
    }

    fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_str<E>(self, v: &str) -> Result<Value, E> {
        Ok(v.into())
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<Value, E> {
        serde_json::Number::from_f64(v)
            .map(Value::Number)
            .ok_or_else(|| E::custom("non-finite filter value"))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut fields = BTreeMap::new();
        while let Some(name) = map.next_key::<String>()? {
            if fields.contains_key(&name) {
                return Err(A::Error::custom("duplicate field"));
            }
            fields.insert(name, map.next_value_seed(Document(self.0 + 1))?);
        }
        Ok(Value::Object(fields.into_iter().collect()))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut items = Vec::new();
        while let Some(item) = seq.next_element_seed(Document(self.0 + 1))? {
            items.push(item);
        }
        Ok(Value::Array(items))
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct VectorMatches {
    #[serde(flatten)]
    page: QueryByKeyPage,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

#[async_trait::async_trait]
impl Operation for QueryVectorsByKeyV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("vector_bucket").ok_or_else(|| s3_error!(InvalidArgument))?;
        let index = params.get("index").ok_or_else(|| s3_error!(InvalidArgument))?;
        if req.uri().query().is_some() || get_header(req.headers(), SUFFIX_SOURCE_PROXY_REQUEST).is_some() {
            return Err(s3_error!(InvalidArgument));
        }
        let input: Input = read_limited_json_body(&mut req, 1024 * 1024).await?;
        let credentials = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
        authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
        let query = QueryByKey {
            key: input.key,
            top_k: input.top_k,
            filter: input.filter,
            text: input.text,
            return_metadata: input.return_metadata,
        };
        let limit = page_size(Some(&input.page_size.to_string()))?;
        let scope = PageScope::new(&req, "QueryVectorsByKey", &(bucket, index, &query))?;
        let cursor = scope.decode::<QueryCursor>(input.page_token.as_deref())?;
        let page = query_vectors_by_key(req.envelope(), bucket, index, query, limit, cursor)
            .await
            .map_err(|error| match error {
                QueryByKeyError::InvalidPageToken => invalid_page_token(),
                QueryByKeyError::Request(error) => error,
            })?;
        let next_page_token = page.next.as_ref().map(|next| scope.encode(next)).transpose()?;
        owned_json_response(StatusCode::OK, &VectorMatches { page, next_page_token })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn parse(field: &str) -> serde_json::Result<Input> {
        serde_json::from_str(&format!(r#"{{"key":"source","topK":12,{field}}}"#))
    }

    #[test]
    fn vector_query_binds_literal_filters_and_rejects_ambiguous_inputs() {
        let a = parse(r#""filter":{"z":true,"a":{"$in":[1,2.5,"abc"]}}"#).unwrap();
        let b = parse(r#""filter":{"a":{"$in":[1,2.5,"abc"]},"z":true},"pageSize":0"#).unwrap();
        assert_eq!(serde_json::to_vec(&a.filter).unwrap(), serde_json::to_vec(&b.filter).unwrap());
        let c = parse(r#""text":{"text":"book","metadataKey":"title"}"#).unwrap();
        assert_eq!(c.text.unwrap().text, "book");
        for invalid in [
            r#""topK":1"#,
            r#""returnMetadata":null"#,
            r#""filter":null"#,
            r#""filter":{}"#,
            r#""filter":{"$and":[{"x":{"$eq":"a","\u0024eq":"b"}}]}"#,
            r#""text":["title","book"]"#,
            r#""text":{"text":"one","text":"two","metadataKey":"title"}"#,
            r#""text":{"text":"one","metadataKey":"title","extra":true}"#,
            r#""pageToken":null"#,
            r#""pageSize":-1"#,
            r#""pageSize":4294967296"#,
            r#""queryVector":{"float32":[1]}"#,
            r#""vectorBucketName":"other""#,
            r#""indexArn":"other""#,
        ] {
            assert!(parse(invalid).is_err(), "{invalid}");
        }
    }

    proptest! {
        #[test]
        fn vector_query_rejects_duplicate_filter_members(key in ".{0,64}", n in any::<i32>()) {
            let key = serde_json::to_string(&key).unwrap();
            let field = format!(r#""filter":{{"$or":[{{{key}:{n},{key}:false}}]}}"#);
            prop_assert!(parse(&field).is_err());
        }

        #[test]
        fn vector_query_bounds_nested_filters(depth in 1..90usize) {
            let field = format!(r#""filter":{{"value":{}1{}}}"#, "[".repeat(depth), "]".repeat(depth));
            prop_assert_eq!(parse(&field).is_ok(), depth < 32);
        }
    }
}
