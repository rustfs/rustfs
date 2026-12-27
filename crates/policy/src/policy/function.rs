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

use crate::policy::function::{condition::Condition, key_name::KeyName};
use crate::policy::variables::PolicyVariableResolver;
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer, de};
use std::collections::HashMap;
use std::collections::HashSet;

pub mod addr;
pub mod binary;
pub mod bool_null;
pub mod condition;
pub mod date;
pub mod func;
pub mod key;
pub mod key_name;
pub mod number;
pub mod string;

/// Set qualifier applied to a condition key that carries multiple request values.
///
/// The distinction matters for negated operators (`StringNotEquals`, `StringNotLike`,
/// `ArnNotEquals`, `ArnNotLike`, ...). For those, negation must be applied to each
/// request value *before* the quantifier aggregates them; negating the aggregate
/// instead turns `ForAllValues` into `ForAnyValue` and vice versa.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub enum Quantifier {
    /// No `ForAllValues:`/`ForAnyValue:` prefix. The operator is applied to the value
    /// set as a whole, matching AWS single-valued-key semantics.
    #[default]
    None,
    /// `ForAnyValue:` — satisfied when at least one request value satisfies the operator.
    /// Unsatisfiable when the key is absent from the request.
    ForAnyValue,
    /// `ForAllValues:` — satisfied when every request value satisfies the operator.
    /// Vacuously satisfied when the key is absent from the request.
    ForAllValues,
}

/// Whether `name` — a condition key with its namespace prefix already stripped, as it
/// appears in the condition-value map — is one of the well-known keys whose value must
/// come from server-verified state rather than from request input.
///
/// Code that assembles the condition map uses this to refuse request-supplied values
/// for identity and connection keys. See [`KeyName::is_server_derived`].
pub fn is_server_derived_condition_key(name: &str) -> bool {
    let namespace = name.split('/').next().unwrap_or(name);
    [
        "RequestTag",
        "ResourceTag",
        "VectorBucketTag",
        "TagKeys",
        "RequestedRegion",
        "kmsKeyArn",
        "sseType",
    ]
    .iter()
    .any(|reserved| reserved.eq_ignore_ascii_case(namespace))
        || KeyName::server_derived_key_names().any(|reserved| reserved.eq_ignore_ascii_case(name))
}

#[derive(Clone, Default, Debug)]
pub struct Functions {
    for_any_value: Vec<Condition>,
    for_all_values: Vec<Condition>,
    for_normal: Vec<Condition>,
}

impl Functions {
    pub(crate) fn keys(&self) -> impl Iterator<Item = &key::Key> {
        self.for_any_value
            .iter()
            .chain(self.for_all_values.iter())
            .chain(self.for_normal.iter())
            .flat_map(Condition::keys)
    }

    pub async fn evaluate(&self, values: &HashMap<String, Vec<String>>) -> bool {
        self.evaluate_with_resolver(values, None).await
    }

    pub async fn evaluate_with_resolver(
        &self,
        values: &HashMap<String, Vec<String>>,
        resolver: Option<&dyn PolicyVariableResolver>,
    ) -> bool {
        self.evaluate_for_effect(values, resolver, false).await
    }

    pub(crate) async fn evaluate_for_effect(
        &self,
        values: &HashMap<String, Vec<String>>,
        resolver: Option<&dyn PolicyVariableResolver>,
        deny: bool,
    ) -> bool {
        for c in self.for_any_value.iter() {
            if !c.evaluate_for_effect(Quantifier::ForAnyValue, values, resolver, deny).await {
                return false;
            }
        }

        for c in self.for_all_values.iter() {
            if !c.evaluate_for_effect(Quantifier::ForAllValues, values, resolver, deny).await {
                return false;
            }
        }

        for c in self.for_normal.iter() {
            if !c.evaluate_for_effect(Quantifier::None, values, resolver, deny).await {
                return false;
            }
        }

        true
    }

    pub fn is_empty(&self) -> bool {
        self.for_all_values.is_empty() && self.for_any_value.is_empty() && self.for_normal.is_empty()
    }

    /// Condition keys, with their namespace prefixes removed as in the evaluation map.
    pub fn key_names(&self) -> impl Iterator<Item = String> + '_ {
        self.for_any_value
            .iter()
            .chain(self.for_all_values.iter())
            .chain(self.for_normal.iter())
            .flat_map(Condition::key_names)
    }

    pub fn references_key_name(&self, key_name: &KeyName) -> bool {
        self.for_any_value
            .iter()
            .chain(self.for_all_values.iter())
            .chain(self.for_normal.iter())
            .any(|condition| condition.references_key_name(key_name))
    }
}

impl Serialize for Functions {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut se =
            serializer.serialize_map(Some(self.for_any_value.len() + self.for_all_values.len() + self.for_normal.len()))?;

        for conditions in self.for_all_values.iter() {
            se.serialize_key(&format!("ForAllValues:{}", conditions.to_key_with_suffix()))?;
            conditions.serialize_map(&mut se)?;
        }

        for conditions in self.for_any_value.iter() {
            se.serialize_key(&format!("ForAnyValue:{}", conditions.to_key_with_suffix()))?;
            conditions.serialize_map(&mut se)?;
        }

        for conditions in self.for_normal.iter() {
            se.serialize_key(&conditions.to_key_with_suffix())?;
            conditions.serialize_map(&mut se)?;
        }

        se.end()
    }
}

impl<'de> Deserialize<'de> for Functions {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct FuncVisitor;
        use serde::de::Visitor;

        impl<'de> Visitor<'de> for FuncVisitor {
            type Value = Functions;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("Functions")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: de::MapAccess<'de>,
            {
                use serde::de::Error;

                let mut hash = HashSet::with_capacity(map.size_hint().unwrap_or_default());

                let mut inner_data = Functions::default();
                while let Some(key) = map.next_key::<&str>()? {
                    if hash.contains(&key) {
                        return Err(Error::custom(format!("duplicate condition operator `{key}`")));
                    }

                    hash.insert(key);

                    let mut tokens = key.split(":");
                    let mut qualifier = tokens.next();
                    let mut name = tokens.next();
                    if name.is_none() {
                        name = qualifier;
                        qualifier = None;
                    }

                    if tokens.next().is_some() {
                        return Err(Error::custom("invalid condition operator"));
                    }

                    let Some(name) = name else { return Err(Error::custom("has no condition operator")) };

                    let condition = Condition::from_deserializer(name, &mut map)?;
                    match qualifier {
                        Some("ForAnyValue") => inner_data.for_any_value.push(condition),
                        Some("ForAllValues") => inner_data.for_all_values.push(condition),
                        Some(q) => return Err(Error::custom(format!("invalid qualifier `{q}`"))),
                        None => inner_data.for_normal.push(condition),
                    }
                }

                /* if inner_data.is_empty() {
                    return Err(Error::custom("has no condition element"));
                } */

                Ok(inner_data)
            }
        }

        deserializer.deserialize_map(FuncVisitor)
    }
}

impl PartialEq for Functions {
    fn eq(&self, other: &Self) -> bool {
        if !(self.for_all_values.len() == other.for_all_values.len()
            && self.for_any_value.len() == other.for_any_value.len()
            && self.for_normal.len() == other.for_normal.len())
        {
            return false;
        }

        self.for_any_value.iter().all(|x| other.for_any_value.contains(x))
            && self.for_all_values.iter().all(|x| other.for_all_values.contains(x))
            && self.for_normal.iter().all(|x| other.for_normal.contains(x))
    }
}

#[cfg(test)]
mod tests {
    use crate::policy::Functions;
    use crate::policy::function::condition::Condition::*;
    use crate::policy::function::func::FuncKeyValue;
    use crate::policy::function::key::Key;
    use crate::policy::function::string::StringFunc;
    use crate::policy::function::string::StringFuncValue;
    use test_case::test_case;

    #[test_case(
        r#"{
            "Null": {
                "s3:x-amz-server-side-encryption-customer-algorithm": true
            },
            "Null": {
                "s3:x-amz-server-side-encryption-customer-algorithm": "true"
            }
        }"# => false; "1")]
    #[test_case(r#"{}"# => true; "2")]
    #[test_case(
        r#"{
            "StringLike": {
                "s3:x-amz-metadata-directive": "REPL*"
            },
            "StringEquals": {
                "s3:x-amz-copy-source": "mybucket/myobject"
            },
            "StringNotEquals": {
                "s3:x-amz-server-side-encryption": "AES256"
            },
            "NotIpAddress": {
                "aws:SourceIp": [
                    "10.1.10.0/24",
                    "10.10.1.0/24"
                ]
            },
            "StringNotLike": {
                "s3:x-amz-storage-class": "STANDARD",
                "s3:x-amz-server-side-encryption": "AES256"
            },
            "Null": {
                "s3:x-amz-server-side-encryption-customer-algorithm": true
            },
            "IpAddress": {
                "aws:SourceIp": [
                    "192.168.1.0/24",
                    "192.168.2.0/24"
                ]
            }
        }"# => true; "3"
    )]
    #[test_case(
        r#"{
            "StringLike": {
                "s3:x-amz-metadata-directive": "REPL*"
            },
            "StringEquals": {
                "s3:x-amz-copy-source": "mybucket/myobject",
                "s3:prefix": [
                   "",
                   "home/"
                ],
                "s3:delimiter": [
                   "/"
                ]
            },
            "StringNotEquals": {
                "s3:x-amz-server-side-encryption": "AES256"
            },
            "NotIpAddress": {
                "aws:SourceIp": [
                    "10.1.10.0/24",
                    "10.10.1.0/24"
                ]
            },
            "StringNotLike": {
                "s3:x-amz-storage-class": "STANDARD"
            },
            "Null": {
                "s3:x-amz-server-side-encryption-customer-algorithm": true
            },
            "IpAddress": {
                "aws:SourceIp": [
                    "192.168.1.0/24",
                    "192.168.2.0/24"
                ]
            }
        }"# => true; "4"
    )]
    #[test_case(
        r#"{
            "IpAddress": {
                "aws:SourceIp": [
                    "192.168.1.0/24"
                ]
            },
            "NotIpAddress": {
                "aws:SourceIp": [
                    "10.1.10.0/24"
                ]
            },
            "Null": {
                "s3:x-amz-server-side-encryption-customer-algorithm": [
                    true
                ]
            },
            "StringEquals": {
                "s3:x-amz-copy-source": [
                    "mybucket/myobject"
                ]
            },
            "StringLike": {
                "s3:x-amz-metadata-directive": [
                    "REPL*"
                ]
            },
            "StringNotEquals": {
                "s3:x-amz-server-side-encryption": [
                    "AES256"
                ]
            },
            "StringNotLike": {
                "s3:x-amz-storage-class": [
                    "STANDARD"
                ]
            }
        }"# => true;
        "5"
    )]
    #[test_case(
        r#"{
            "IpAddress": {
                "aws:SourceIp": [
                    "192.168.1.0/24"
                ]
            },
            "NotIpAddress": {
                "aws:SourceIp": [
                    "10.1.10.0/24"
                ]
            },
            "Null": {
                "s3:x-amz-server-side-encryption-customer-algorithm": [
                    true
                ]
            },
            "StringEquals": {
                "s3:x-amz-copy-source": [
                    "mybucket/myobject"
                ]
            },
            "StringLike": {
                "s3:x-amz-metadata-directive": [
                    "REPL*"
                ]
            },
            "StringNotEquals": {
                "s3:x-amz-server-side-encryption": [
                    "aws:kms"
                ]
            },
            "StringNotLike": {
                "s3:x-amz-storage-class": [
                    "STANDARD"
                ]
            }
        }"# => true;
        "6"
    )]
    #[test_case(
        r#"{
            "NumericLessThanEquals": {
                "s3:max-keys": "10"
            }
        }"# => true; "numeric_less_than_equals"
    )]
    #[test_case(
        r#"{
            "DateLessThan": {
                "aws:CurrentTime": "2026-01-01T00:00:00Z"
            }
        }"# => true; "date_less_than"
    )]
    #[test_case(
        r#"{
            "StringLikeIfExists": {
                "aws:Referer": "http://www.example.com/*"
            }
        }"# => true; "string_like_if_exists"
    )]
    #[test_case(
        r#"{
            "ArnLike": {
                "aws:SourceArn": "arn:aws:s3:::my-bucket"
            }
        }"# => true; "arn_like"
    )]
    fn test_de(input: &str) -> bool {
        serde_json::from_str::<Functions>(input)
            .map_err(|e| eprintln!("{e:?}"))
            .is_ok()
    }

    #[test]
    fn condition_keys_accept_sse_kms_key_id_and_bucket_key_enabled() {
        let conditions: Functions = serde_json::from_str(
            r#"{
                "StringEquals": {
                    "s3:x-amz-server-side-encryption": "aws:kms",
                    "s3:x-amz-server-side-encryption-aws-kms-key-id": "arn:aws:kms:us-east-1:111122223333:key/abc",
                    "s3:x-amz-server-side-encryption-bucket-key-enabled": "true"
                }
            }"#,
        )
        .expect("SSE-KMS condition keys must parse");
        let names: Vec<_> = conditions.key_names().collect();
        assert!(
            names.iter().any(|name| name == "x-amz-server-side-encryption-aws-kms-key-id"),
            "{names:?}"
        );
        assert!(
            names
                .iter()
                .any(|name| name == "x-amz-server-side-encryption-bucket-key-enabled"),
            "{names:?}"
        );
        assert!(crate::policy::functions_use_multipart_sse_conditions(&conditions));

        let policy = crate::policy::Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:PutObject"],"Resource":["arn:aws:s3:::bucket/*"],"Condition":{"StringEquals":{"s3:x-amz-server-side-encryption-aws-kms-key-id":"key-1","s3:x-amz-server-side-encryption-bucket-key-enabled":"true"}}}]}"#,
        )
        .expect("policy with SSE-KMS condition keys must parse");
        assert!(crate::policy::policy_uses_multipart_sse_conditions(&policy));

        let bucket_key_only: Functions =
            serde_json::from_str(r#"{ "StringEquals": { "s3:x-amz-server-side-encryption-bucket-key-enabled": "true" } }"#)
                .expect("bucket-key-enabled condition must parse");
        assert!(crate::policy::functions_use_multipart_sse_conditions(&bucket_key_only));

        let bucket_key_policy = crate::policy::Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:PutObject"],"Resource":["arn:aws:s3:::bucket/*"],"Condition":{"StringEquals":{"s3:x-amz-server-side-encryption-bucket-key-enabled":"true"}}}]}"#,
        )
        .expect("policy with bucket-key-enabled condition must parse");
        assert!(crate::policy::policy_uses_multipart_sse_conditions(&bucket_key_policy));
    }

    #[test_case(
        Functions {
            for_normal: vec![StringNotLike(StringFunc {
                0: vec![FuncKeyValue {
                    key: Key::try_from("s3:LocationConstraint").unwrap(),
                    values: StringFuncValue(vec!["us-east-1"].into_iter().map(ToOwned::to_owned).collect()),
                }],
            })],
            ..Default::default()
        },
        r#"{"StringNotLike":{"s3:LocationConstraint":"us-east-1"}}"#;
        "1"
    )]
    #[test_case(
        Functions {
            for_all_values: vec![StringNotLike(StringFunc {
                0: vec![FuncKeyValue {
                    key: Key::try_from("s3:LocationConstraint").unwrap(),
                    values: StringFuncValue(vec!["us-east-1"].into_iter().map(ToOwned::to_owned).collect()),
                }],
            })],
            ..Default::default()
        },
        r#"{"ForAllValues:StringNotLike":{"s3:LocationConstraint":"us-east-1"}}"#;
        "2"
    )]
    #[test_case(
        Functions {
            for_any_value: vec![StringNotLike(StringFunc {
                0: vec![FuncKeyValue {
                    key: Key::try_from("s3:LocationConstraint").unwrap(),
                    values: StringFuncValue(vec!["us-east-1", "us-east-2"].into_iter().map(ToOwned::to_owned).collect()),
                }],
            })],
            for_all_values: vec![StringNotLike(StringFunc {
                0: vec![FuncKeyValue {
                    key: Key::try_from("s3:LocationConstraint").unwrap(),
                    values: StringFuncValue(vec!["us-east-1"].into_iter().map(ToOwned::to_owned).collect()),
                }],
            })],
            for_normal: vec![StringNotLike(StringFunc {
                0: vec![FuncKeyValue {
                    key: Key::try_from("s3:LocationConstraint").unwrap(),
                    values: StringFuncValue(vec!["us-east-1"].into_iter().map(ToOwned::to_owned).collect()),
                }],
            })],
        },
        r#"{"ForAllValues:StringNotLike":{"s3:LocationConstraint":"us-east-1"},"ForAnyValue:StringNotLike":{"s3:LocationConstraint":["us-east-1","us-east-2"]},"StringNotLike":{"s3:LocationConstraint":"us-east-1"}}"#;
        "3"
    )]
    fn test_ser(input: Functions, expect: &str) {
        assert_eq!(serde_json::to_string(&input).unwrap(), expect);
    }
}
