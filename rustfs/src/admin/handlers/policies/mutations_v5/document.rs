// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Preserve AWS names and reject repeated members before either the IAM
//! parser or the request binding can collapse a map, including in Condition.

use rustfs_policy::policy::Policy;
use rustfs_s3_types::{S3Result, s3_error};
use serde::{
    Deserialize, Deserializer,
    de::{Error, MapAccess, SeqAccess, Visitor},
};
use serde_json::{Map, Value};
use std::fmt;

pub(super) struct Document(pub(super) Value);

impl Document {
    pub(super) fn parse(&self) -> S3Result<Policy> {
        let statements = self
            .0
            .get("Statement")
            .and_then(Value::as_array)
            .ok_or_else(|| s3_error!(InvalidArgument))?;
        if statements.is_empty() || !statements.iter().all(Value::is_object) {
            return Err(s3_error!(InvalidArgument));
        }
        let bytes = serde_json::to_vec(&self.0).map_err(|_| s3_error!(InvalidArgument))?;
        let policy = Policy::parse_config(&bytes).map_err(|_| s3_error!(InvalidArgument))?;
        if policy.version.is_empty() {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(policy)
    }
}

impl<'de> Deserialize<'de> for Document {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(DocumentVisitor)
    }
}

struct DocumentVisitor;
impl<'de> Visitor<'de> for DocumentVisitor {
    type Value = Document;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a policy value with unique field names")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Document, A::Error> {
        let mut result = Map::new();
        while let Some((key, Document(value))) = map.next_entry::<String, Document>()? {
            if result.insert(key, value).is_some() {
                return Err(A::Error::custom("duplicate policy member"));
            }
        }
        result.sort_keys();
        Ok(Document(Value::Object(result)))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Document, A::Error> {
        let mut result = Vec::new();
        while let Some(Document(value)) = seq.next_element()? {
            result.push(value);
        }
        Ok(Document(Value::Array(result)))
    }

    fn visit_str<E: Error>(self, v: &str) -> Result<Document, E> {
        Ok(Document(v.into()))
    }
    fn visit_bool<E: Error>(self, v: bool) -> Result<Document, E> {
        Ok(Document(v.into()))
    }
    fn visit_u64<E: Error>(self, v: u64) -> Result<Document, E> {
        Ok(Document(v.into()))
    }
    fn visit_i64<E: Error>(self, v: i64) -> Result<Document, E> {
        Ok(Document(v.into()))
    }
    fn visit_f64<E: Error>(self, v: f64) -> Result<Document, E> {
        Ok(Document(v.into()))
    }
}
