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

use super::Quantifier;
use super::func::InnerFunc;
use super::key::Key;
use super::key_name::{AwsKeyName, KeyName};
use serde::de::{Error, IgnoredAny, SeqAccess};
use serde::{Deserialize, Deserializer, Serialize, de};
use std::{collections::HashMap, fmt};

pub type BoolFunc = InnerFunc<BoolFuncValue>;

pub(super) fn key_empty_string_is_absent(key: &Key) -> bool {
    key.variable.is_none() && matches!(key.name, KeyName::Aws(AwsKeyName::AWSSourceIP))
}

/// Whether `key` is present in the request condition map for `Null` and `IfExists`.
///
/// An empty value slice always counts as absent. An empty string (`""`) is the
/// condition map's representation of an unknown client address, so only
/// `aws:SourceIp` counts all-empty values as absent; other keys keep `[""]` as
/// present.
pub(super) fn key_is_present(key: &Key, values: &HashMap<String, Vec<String>>) -> bool {
    values.get(key.name().as_str()).is_some_and(|present| {
        !present.is_empty() && (!key_empty_string_is_absent(key) || present.iter().any(|value| !value.is_empty()))
    })
}

impl BoolFunc {
    pub(crate) fn evaluate_bool_with_quantifier(
        &self,
        quantifier: Quantifier,
        if_exists: bool,
        values: &HashMap<String, Vec<String>>,
    ) -> bool {
        for inner in self.0.iter() {
            if if_exists && !key_is_present(&inner.key, values) {
                continue;
            }
            let Some(rvalues) = values.get(inner.key.name().as_str()).filter(|v| !v.is_empty()) else {
                if quantifier == Quantifier::ForAllValues {
                    continue;
                }
                return false;
            };

            let expected = if inner.values.0 { "true" } else { "false" };
            let predicate = |value: &String| value == expected;
            let holds = match quantifier {
                Quantifier::None | Quantifier::ForAnyValue => rvalues.iter().any(predicate),
                Quantifier::ForAllValues => rvalues.iter().all(predicate),
            };
            if !holds {
                return false;
            }
        }

        true
    }

    // Historical NullIfExists skipped the entire block only if no key was
    // supplied. A supplied empty list counted for this guard, but not for Null.
    pub(super) fn evaluate_stored_null_if_exists(&self, values: &HashMap<String, Vec<String>>) -> bool {
        let supplied = self.0.iter().any(|inner| {
            values
                .get(&inner.key.name())
                .is_some_and(|present| !key_empty_string_is_absent(&inner.key) || present.iter().any(|value| !value.is_empty()))
        });
        !supplied || self.evaluate_null(values)
    }

    /// `Null` explicitly tests key presence/absence in the request context rather
    /// than quantifying over element values: `ForAllValues:Null` with `"false"` must
    /// not vacuously pass when the key is missing, and `ForAnyValue:Null` with `"true"`
    /// must still match when the key is absent.
    pub(crate) fn evaluate_null(&self, values: &HashMap<String, Vec<String>>) -> bool {
        for inner in self.0.iter() {
            if (!key_is_present(&inner.key, values)) != inner.values.0 {
                return false;
            }
        }

        true
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct BoolFuncValue(bool);

impl Serialize for BoolFuncValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&self.0.to_string())
    }
}

impl<'de> Deserialize<'de> for BoolFuncValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct BoolOrStringVisitor;

        impl<'de> de::Visitor<'de> for BoolOrStringVisitor {
            type Value = BoolFuncValue;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a boolean or a string representing 'true' or 'false'")
            }

            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E>
            where
                E: Error,
            {
                Ok(BoolFuncValue(value))
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: Error,
            {
                Ok(BoolFuncValue(value.parse::<bool>().map_err(|e| E::custom(format!("{e:?}")))?))
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let Some(v) = seq.next_element::<BoolFuncValue>()? else {
                    return Err(Error::custom("no value for boolean"));
                };

                if seq.next_element::<IgnoredAny>()?.is_some() {
                    return Err(Error::custom("only allow one boolean value"));
                }

                Ok(v)
            }
        }

        deserializer.deserialize_any(BoolOrStringVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::{BoolFunc, BoolFuncValue};
    use crate::policy::function::func::FuncKeyValue;
    use crate::policy::function::{
        key::Key,
        key_name::AwsKeyName::*,
        key_name::KeyName::{self, *},
    };
    use std::collections::HashMap;
    use test_case::test_case;

    fn new_func(name: KeyName, variable: Option<String>, value: bool) -> BoolFunc {
        BoolFunc {
            0: vec![FuncKeyValue {
                key: Key { name, variable },
                values: BoolFuncValue(value),
            }],
        }
    }

    #[test]
    fn evaluate_null_treats_empty_string_values_as_absent() {
        let null_true = new_func(Aws(AWSSourceIP), None, true);
        let null_false = new_func(Aws(AWSSourceIP), None, false);
        for values in [HashMap::new(), HashMap::from([("SourceIp".to_string(), vec![String::new()])])] {
            assert!(null_true.evaluate_null(&values));
            assert!(!null_false.evaluate_null(&values));
        }
        for values in [
            HashMap::from([("SourceIp".to_string(), vec!["203.0.113.7".to_string()])]),
            HashMap::from([("SourceIp".to_string(), vec![String::new(), "203.0.113.7".to_string()])]),
        ] {
            assert!(!null_true.evaluate_null(&values));
            assert!(null_false.evaluate_null(&values));
        }
    }

    #[test]
    fn evaluate_null_keeps_empty_string_values_present_for_other_keys() {
        let user_agent_null_true = new_func(Aws(AWSUserAgent), None, true);
        let user_agent_null_false = new_func(Aws(AWSUserAgent), None, false);
        let values = HashMap::from([("UserAgent".to_string(), vec![String::new()])]);
        assert!(!user_agent_null_true.evaluate_null(&values));
        assert!(user_agent_null_false.evaluate_null(&values));
    }

    #[test_case(r#"{"aws:SecureTransport": "true"}"#, new_func(Aws(AWSSecureTransport), None, true); "1")]
    #[test_case(r#"{"aws:SecureTransport": "false"}"#, new_func(Aws(AWSSecureTransport), None, false); "2")]
    #[test_case(r#"{"aws:SecureTransport": true}"#, new_func(Aws(AWSSecureTransport), None, true); "3")]
    #[test_case(r#"{"aws:SecureTransport": false}"#, new_func(Aws(AWSSecureTransport), None, false); "4")]
    #[test_case(r#"{"aws:SecureTransport/a": "true"}"#, new_func(Aws(AWSSecureTransport), Some("a".into()), true); "9")]
    #[test_case(r#"{"aws:SecureTransport/a": "false"}"#, new_func(Aws(AWSSecureTransport), Some("a".into()), false); "10")]
    #[test_case(r#"{"aws:SecureTransport/a": true}"#, new_func(Aws(AWSSecureTransport), Some("a".into()), true); "11")]
    #[test_case(r#"{"aws:SecureTransport/a": false}"#, new_func(Aws(AWSSecureTransport), Some("a".into()), false); "12")]
    #[test_case(r#"{"aws:SecureTransport/a": [true]}"#, new_func(Aws(AWSSecureTransport), Some("a".into()), true); "13")]
    #[test_case(r#"{"aws:SecureTransport/a": ["false"]}"#, new_func(Aws(AWSSecureTransport), Some("a".into()), false); "14")]
    fn test_deser(input: &str, expect: BoolFunc) -> Result<(), serde_json::Error> {
        let v: BoolFunc = serde_json::from_str(input)?;
        assert_eq!(v, expect);
        Ok(())
    }

    #[test_case(r#"{"aws:usernamea":"johndoe"}"#)]
    #[test_case(r#"{"aws:username":[]}"#)] // Empty
    #[test_case(r#"{"aws:usernamea/value":"johndoe"}"#)]
    #[test_case(r#"{"aws:usernamea/value":["johndoe", "aaa"]}"#)]
    #[test_case(r#""aaa""#)]
    #[test_case(r#"{"aws:SecureTransport/a": ["false", "true"]}"#)]
    #[test_case(r#"{"aws:SecureTransport/a": [true, false]}"#)]
    #[test_case(r#"{"aws:SecureTransport/a": ["aa"]}"#)]
    fn test_deser_failed(input: &str) {
        assert!(serde_json::from_str::<BoolFunc>(input).is_err());
    }

    #[test_case(r#"{"aws:SecureTransport":"true"}"#, new_func(Aws(AWSSecureTransport), None, true); "1")]
    #[test_case(r#"{"aws:SecureTransport":"false"}"#, new_func(Aws(AWSSecureTransport), None, false);"2")]
    #[test_case(r#"{"aws:SecureTransport/aa":"true"}"#, new_func(Aws(AWSSecureTransport),Some("aa".into()), true);"3")]
    #[test_case(r#"{"aws:SecureTransport/aa":"false"}"#, new_func(Aws(AWSSecureTransport), Some("aa".into()), false);"4")]
    # [test_case(r#"{"aws:SecureTransport/aa":"false"}"#, new_func(Aws(AWSSecureTransport), Some("aa".into()), false); "5")]
    fn test_ser(expect: &str, input: BoolFunc) -> Result<(), serde_json::Error> {
        let v = serde_json::to_string(&input)?;
        assert_eq!(v.as_str(), expect);
        Ok(())
    }
}
