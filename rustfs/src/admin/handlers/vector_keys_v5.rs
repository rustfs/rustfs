// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Single-index import previews. The native vector use case owns the lookup and its authorization.

use super::admin_v5::read_limited_json_body;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::utils::owned_json_response;
use crate::app::vector_usecase::check_vector_keys;
use http::StatusCode;
use matchit::Params;
use rustfs_s3_types::{S3Result, s3_error};
use rustfs_utils::http::{SUFFIX_SOURCE_PROXY_REQUEST, get_header};
use serde::de::{Error as _, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use std::fmt;

// 500 keys of 1,024 Unicode scalar values can exceed 6 MB in escaped JSON.
const MAX_BODY_SIZE: usize = 8 * 1024 * 1024;

pub(super) struct CheckVectorKeysV5Handler;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyCheck {
    #[serde(deserialize_with = "bounded_keys")]
    keys: Vec<String>,
}

// Do not materialize millions of short strings before enforcing the batch limit.
fn bounded_keys<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<String>, D::Error> {
    struct Keys;

    impl<'de> Visitor<'de> for Keys {
        type Value = Vec<String>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an array of 1 to 500 vector keys")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut keys = Vec::new();
            while let Some(key) = seq.next_element::<String>()? {
                if keys.len() == 500 {
                    return Err(A::Error::invalid_length(keys.len() + 1, &self));
                }
                keys.push(key);
            }
            if keys.is_empty() {
                return Err(A::Error::invalid_length(0, &self));
            }
            Ok(keys)
        }
    }
    deserializer.deserialize_seq(Keys)
}

#[derive(Serialize)]
struct VectorKeyCheck {
    present: Vec<bool>,
}

#[async_trait::async_trait]
impl Operation for CheckVectorKeysV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("vector_bucket").ok_or_else(|| s3_error!(InvalidArgument))?;
        let index = params.get("index").ok_or_else(|| s3_error!(InvalidArgument))?;
        if req.uri().query().is_some() || get_header(req.headers(), SUFFIX_SOURCE_PROXY_REQUEST).is_some() {
            return Err(s3_error!(InvalidArgument));
        }
        let input: KeyCheck = read_limited_json_body(&mut req, MAX_BODY_SIZE).await?;
        let credentials = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
        crate::admin::auth::authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
        let present = check_vector_keys(req.envelope(), bucket, index, input.keys).await?;
        owned_json_response(StatusCode::OK, &VectorKeyCheck { present })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn vector_key_batch_decoder_is_bounded_and_preserves_literal_text(len in 0..=510usize, key in ".{0,40}") {
            let keys = vec![key; len];
            let raw = serde_json::to_vec(&serde_json::json!({"keys": &keys})).unwrap();
            let batch = serde_json::from_slice::<KeyCheck>(&raw);
            prop_assert_eq!(batch.is_ok(), (1..=500).contains(&len));
            if let Ok(batch) = batch {
                prop_assert_eq!(batch.keys, keys);
            }
        }

        #[test]
        fn vector_key_batch_decoder_rejects_non_strings(at in 0..500usize, invalid in any::<u64>()) {
            let mut keys = vec![serde_json::json!("key"); at];
            keys.push(invalid.into());
            let raw = serde_json::to_vec(&serde_json::json!({"keys": keys})).unwrap();
            prop_assert!(serde_json::from_slice::<KeyCheck>(&raw).is_err());
        }
    }
}
