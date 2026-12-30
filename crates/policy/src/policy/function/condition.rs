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

use crate::policy::variables::PolicyVariableResolver;
use serde::Deserialize;
use serde::de::{Error, MapAccess};
use serde::ser::SerializeMap;
use std::collections::HashMap;
use time::OffsetDateTime;

use super::key_name::KeyName;
use super::{addr::AddrFunc, binary::BinaryFunc, bool_null::BoolFunc, date::DateFunc, number::NumberFunc, string::StringFunc};
use crate::policy::function::Quantifier;

#[derive(Clone, Deserialize, Debug)]
pub enum Condition {
    StringEquals(StringFunc),
    StringNotEquals(StringFunc),
    StringEqualsIgnoreCase(StringFunc),
    StringNotEqualsIgnoreCase(StringFunc),
    StringLike(StringFunc),
    StringNotLike(StringFunc),
    ArnLike(StringFunc),
    ArnNotLike(StringFunc),
    ArnEquals(StringFunc),
    ArnNotEquals(StringFunc),
    BinaryEquals(BinaryFunc),
    IpAddress(AddrFunc),
    NotIpAddress(AddrFunc),
    Null(BoolFunc),
    Bool(BoolFunc),
    NumericEquals(NumberFunc),
    NumericNotEquals(NumberFunc),
    NumericLessThan(NumberFunc),
    NumericLessThanEquals(NumberFunc),
    NumericGreaterThan(NumberFunc),
    NumericGreaterThanIfExists(NumberFunc),
    NumericGreaterThanEquals(NumberFunc),
    DateEquals(DateFunc),
    DateNotEquals(DateFunc),
    DateLessThan(DateFunc),
    DateLessThanEquals(DateFunc),
    DateGreaterThan(DateFunc),
    DateGreaterThanEquals(DateFunc),
    /// Wraps any non-`Null` condition with per-key IfExists semantics: each key
    /// absent from the request context evaluates to true, while every present key
    /// is evaluated normally by the inner operator.
    IfExists(Box<Condition>),
}

impl Condition {
    pub(crate) fn keys(&self) -> Vec<&super::key::Key> {
        use Condition::*;
        match self {
            StringEquals(s)
            | StringNotEquals(s)
            | StringEqualsIgnoreCase(s)
            | StringNotEqualsIgnoreCase(s)
            | StringLike(s)
            | StringNotLike(s)
            | ArnLike(s)
            | ArnNotLike(s)
            | ArnEquals(s)
            | ArnNotEquals(s) => s.0.iter().map(|entry| &entry.key).collect(),
            BinaryEquals(s) => s.0.iter().map(|entry| &entry.key).collect(),
            IpAddress(s) | NotIpAddress(s) => s.0.iter().map(|entry| &entry.key).collect(),
            Null(s) | Bool(s) => s.0.iter().map(|entry| &entry.key).collect(),
            NumericEquals(s)
            | NumericNotEquals(s)
            | NumericLessThan(s)
            | NumericLessThanEquals(s)
            | NumericGreaterThan(s)
            | NumericGreaterThanIfExists(s)
            | NumericGreaterThanEquals(s) => s.0.iter().map(|entry| &entry.key).collect(),
            DateEquals(s)
            | DateNotEquals(s)
            | DateLessThan(s)
            | DateLessThanEquals(s)
            | DateGreaterThan(s)
            | DateGreaterThanEquals(s) => s.0.iter().map(|entry| &entry.key).collect(),
            IfExists(inner) => inner.keys(),
        }
    }

    pub fn from_deserializer<'a, D: MapAccess<'a>>(key: &str, d: &mut D) -> Result<Self, D::Error> {
        // Two suffixes are retained for existing serialized policies. Bound the
        // chain before parsing so Clone, evaluation and Drop stay bounded too.
        if key.ends_with("IfExistsIfExistsIfExists") {
            return Err(Error::custom("condition operator has too many IfExists suffixes"));
        }
        Ok(match key {
            "StringEquals" => Self::StringEquals(d.next_value()?),
            "StringNotEquals" => Self::StringNotEquals(d.next_value()?),
            "StringEqualsIgnoreCase" => Self::StringEqualsIgnoreCase(d.next_value()?),
            "StringNotEqualsIgnoreCase" => Self::StringNotEqualsIgnoreCase(d.next_value()?),
            "StringLike" => Self::StringLike(d.next_value()?),
            "StringNotLike" => Self::StringNotLike(d.next_value()?),
            "ArnLike" => Self::ArnLike(d.next_value()?),
            "ArnNotLike" => Self::ArnNotLike(d.next_value()?),
            "ArnEquals" => Self::ArnEquals(d.next_value()?),
            "ArnNotEquals" => Self::ArnNotEquals(d.next_value()?),
            "BinaryEquals" => Self::BinaryEquals(d.next_value()?),
            "IpAddress" => Self::IpAddress(d.next_value()?),
            "NotIpAddress" => Self::NotIpAddress(d.next_value()?),
            "Null" => Self::Null(d.next_value()?),
            "Bool" => Self::Bool(d.next_value()?),
            "NumericEquals" => Self::NumericEquals(d.next_value()?),
            "NumericNotEquals" => Self::NumericNotEquals(d.next_value()?),
            "NumericLessThan" => Self::NumericLessThan(d.next_value()?),
            "NumericLessThanEquals" => Self::NumericLessThanEquals(d.next_value()?),
            "NumericGreaterThan" => Self::NumericGreaterThan(d.next_value()?),
            "NumericGreaterThanIfExists" => Self::NumericGreaterThanIfExists(d.next_value()?),
            "NumericGreaterThanEquals" => Self::NumericGreaterThanEquals(d.next_value()?),
            "DateEquals" => Self::DateEquals(d.next_value()?),
            "DateNotEquals" => Self::DateNotEquals(d.next_value()?),
            "DateLessThan" => Self::DateLessThan(d.next_value()?),
            "DateLessThanEquals" => Self::DateLessThanEquals(d.next_value()?),
            "DateGreaterThan" => Self::DateGreaterThan(d.next_value()?),
            "DateGreaterThanEquals" => Self::DateGreaterThanEquals(d.next_value()?),
            _ if key.ends_with("IfExists") => {
                let base = key.strip_suffix("IfExists").unwrap_or(key);
                // AWS IAM forbids appending `IfExists` to the `Null` condition operator.
                if base.trim_end_matches("IfExists") == "Null" && !crate::policy::doc::reading_stored_policy() {
                    return Err(Error::custom(format!("unknown key: {key}")));
                }
                let inner = Self::from_deserializer(base, d)?;
                Self::IfExists(Box::new(inner))
            }
            _ => Err(Error::custom(format!("unknown key: {key}")))?,
        })
    }

    pub fn to_key(&self) -> &'static str {
        match self {
            Condition::StringEquals(_) => "StringEquals",
            Condition::StringNotEquals(_) => "StringNotEquals",
            Condition::StringEqualsIgnoreCase(_) => "StringEqualsIgnoreCase",
            Condition::StringNotEqualsIgnoreCase(_) => "StringNotEqualsIgnoreCase",
            Condition::StringLike(_) => "StringLike",
            Condition::StringNotLike(_) => "StringNotLike",
            Condition::ArnLike(_) => "ArnLike",
            Condition::ArnNotLike(_) => "ArnNotLike",
            Condition::ArnEquals(_) => "ArnEquals",
            Condition::ArnNotEquals(_) => "ArnNotEquals",
            Condition::BinaryEquals(_) => "BinaryEquals",
            Condition::IpAddress(_) => "IpAddress",
            Condition::NotIpAddress(_) => "NotIpAddress",
            Condition::Null(_) => "Null",
            Condition::Bool(_) => "Bool",
            Condition::NumericEquals(_) => "NumericEquals",
            Condition::NumericNotEquals(_) => "NumericNotEquals",
            Condition::NumericLessThan(_) => "NumericLessThan",
            Condition::NumericLessThanEquals(_) => "NumericLessThanEquals",
            Condition::NumericGreaterThan(_) => "NumericGreaterThan",
            Condition::NumericGreaterThanIfExists(_) => "NumericGreaterThanIfExists",
            Condition::NumericGreaterThanEquals(_) => "NumericGreaterThanEquals",
            Condition::DateEquals(_) => "DateEquals",
            Condition::DateNotEquals(_) => "DateNotEquals",
            Condition::DateLessThan(_) => "DateLessThan",
            Condition::DateLessThanEquals(_) => "DateLessThanEquals",
            Condition::DateGreaterThan(_) => "DateGreaterThan",
            Condition::DateGreaterThanEquals(_) => "DateGreaterThanEquals",
            Condition::IfExists(_) => "IfExists",
        }
    }

    pub fn to_key_with_suffix(&self) -> String {
        match self {
            Condition::IfExists(inner) => format!("{}IfExists", inner.to_key_with_suffix()),
            _ => self.to_key().to_owned(),
        }
    }

    pub fn key_names(&self) -> Vec<String> {
        use Condition::*;
        match self {
            StringEquals(s)
            | StringNotEquals(s)
            | StringEqualsIgnoreCase(s)
            | StringNotEqualsIgnoreCase(s)
            | StringLike(s)
            | StringNotLike(s)
            | ArnLike(s)
            | ArnNotLike(s)
            | ArnEquals(s)
            | ArnNotEquals(s) => s.key_names().collect(),
            BinaryEquals(s) => s.key_names().collect(),
            IpAddress(s) | NotIpAddress(s) => s.key_names().collect(),
            Null(s) | Bool(s) => s.key_names().collect(),
            NumericEquals(s)
            | NumericNotEquals(s)
            | NumericLessThan(s)
            | NumericLessThanEquals(s)
            | NumericGreaterThan(s)
            | NumericGreaterThanIfExists(s)
            | NumericGreaterThanEquals(s) => s.key_names().collect(),
            DateEquals(s)
            | DateNotEquals(s)
            | DateLessThan(s)
            | DateLessThanEquals(s)
            | DateGreaterThan(s)
            | DateGreaterThanEquals(s) => s.key_names().collect(),
            IfExists(inner) => inner.key_names(),
        }
    }

    pub fn references_key_name(&self, key_name: &KeyName) -> bool {
        use Condition::*;
        match self {
            StringEquals(s)
            | StringNotEquals(s)
            | StringEqualsIgnoreCase(s)
            | StringNotEqualsIgnoreCase(s)
            | StringLike(s)
            | StringNotLike(s)
            | ArnLike(s)
            | ArnNotLike(s)
            | ArnEquals(s)
            | ArnNotEquals(s) => s.contains_key_name(key_name),
            BinaryEquals(s) => s.contains_key_name(key_name),
            IpAddress(s) | NotIpAddress(s) => s.contains_key_name(key_name),
            Null(s) | Bool(s) => s.contains_key_name(key_name),
            NumericEquals(s)
            | NumericNotEquals(s)
            | NumericLessThan(s)
            | NumericLessThanEquals(s)
            | NumericGreaterThan(s)
            | NumericGreaterThanIfExists(s)
            | NumericGreaterThanEquals(s) => s.contains_key_name(key_name),
            DateEquals(s)
            | DateNotEquals(s)
            | DateLessThan(s)
            | DateLessThanEquals(s)
            | DateGreaterThan(s)
            | DateGreaterThanEquals(s) => s.contains_key_name(key_name),
            IfExists(inner) => inner.references_key_name(key_name),
        }
    }

    pub(crate) async fn evaluate_for_effect(
        &self,
        quantifier: Quantifier,
        values: &HashMap<String, Vec<String>>,
        resolver: Option<&dyn PolicyVariableResolver>,
        deny: bool,
    ) -> bool {
        use Condition::*;

        let mut if_exists = false;
        let mut cond = self;
        while let IfExists(inner) = cond {
            if_exists = true;
            cond = inner;
        }

        match cond {
            StringEquals(s) => {
                s.evaluate_with_resolver(quantifier, false, if_exists, false, values, resolver)
                    .await
            }
            StringNotEquals(s) => {
                s.evaluate_with_resolver(quantifier, false, if_exists, true, values, resolver)
                    .await
            }
            StringEqualsIgnoreCase(s) => {
                s.evaluate_with_resolver(quantifier, true, if_exists, false, values, resolver)
                    .await
            }
            StringNotEqualsIgnoreCase(s) => {
                s.evaluate_with_resolver(quantifier, true, if_exists, true, values, resolver)
                    .await
            }
            StringLike(s) | ArnLike(s) => {
                s.evaluate_like_for_effect(quantifier, if_exists, false, deny, values, resolver)
                    .await
            }
            StringNotLike(s) | ArnNotLike(s) => {
                s.evaluate_like_for_effect(quantifier, if_exists, true, deny, values, resolver)
                    .await
            }
            ArnEquals(s) => {
                s.evaluate_with_resolver(quantifier, false, if_exists, false, values, resolver)
                    .await
            }
            ArnNotEquals(s) => {
                s.evaluate_with_resolver(quantifier, false, if_exists, true, values, resolver)
                    .await
            }
            BinaryEquals(s) => s.evaluate_with_quantifier(quantifier, if_exists, values),
            IpAddress(s) => s.evaluate_for_effect(quantifier, if_exists, false, deny, values),
            NotIpAddress(s) => s.evaluate_for_effect(quantifier, if_exists, true, deny, values),
            Null(s) if if_exists => s.evaluate_stored_null_if_exists(values),
            Null(s) => s.evaluate_null(values),
            Bool(s) => s.evaluate_bool_with_quantifier(quantifier, if_exists, values),
            NumericEquals(s) => s.evaluate_with_quantifier(quantifier, i64::eq, if_exists, false, values),
            NumericNotEquals(s) => s.evaluate_with_quantifier(quantifier, i64::ne, if_exists, true, values),
            NumericLessThan(s) => s.evaluate_with_quantifier(quantifier, i64::lt, if_exists, false, values),
            NumericLessThanEquals(s) => s.evaluate_with_quantifier(quantifier, i64::le, if_exists, false, values),
            NumericGreaterThan(s) => s.evaluate_with_quantifier(quantifier, i64::gt, if_exists, false, values),
            NumericGreaterThanIfExists(s) => s.evaluate_with_quantifier(quantifier, i64::gt, true, false, values),
            NumericGreaterThanEquals(s) => s.evaluate_with_quantifier(quantifier, i64::ge, if_exists, false, values),
            DateEquals(s) => s.evaluate_with_quantifier(quantifier, OffsetDateTime::eq, if_exists, false, values),
            DateNotEquals(s) => s.evaluate_with_quantifier(quantifier, OffsetDateTime::ne, if_exists, true, values),
            DateLessThan(s) => s.evaluate_with_quantifier(quantifier, OffsetDateTime::lt, if_exists, false, values),
            DateLessThanEquals(s) => s.evaluate_with_quantifier(quantifier, OffsetDateTime::le, if_exists, false, values),
            DateGreaterThan(s) => s.evaluate_with_quantifier(quantifier, OffsetDateTime::gt, if_exists, false, values),
            DateGreaterThanEquals(s) => s.evaluate_with_quantifier(quantifier, OffsetDateTime::ge, if_exists, false, values),
            IfExists(_) => unreachable!("IfExists wrapper already unwrapped above"),
        }
    }

    #[cfg(test)]
    pub async fn evaluate_with_resolver(
        &self,
        quantifier: Quantifier,
        values: &HashMap<String, Vec<String>>,
        resolver: Option<&dyn PolicyVariableResolver>,
    ) -> bool {
        self.evaluate_for_effect(quantifier, values, resolver, false).await
    }

    pub fn serialize_map<T: SerializeMap>(&self, se: &mut T) -> Result<(), T::Error> {
        match self {
            Condition::StringEquals(s) => se.serialize_value(s),
            Condition::StringNotEquals(s) => se.serialize_value(s),
            Condition::StringEqualsIgnoreCase(s) => se.serialize_value(s),
            Condition::StringNotEqualsIgnoreCase(s) => se.serialize_value(s),
            Condition::StringLike(s) => se.serialize_value(s),
            Condition::StringNotLike(s) => se.serialize_value(s),
            Condition::ArnLike(s) => se.serialize_value(s),
            Condition::ArnNotLike(s) => se.serialize_value(s),
            Condition::ArnEquals(s) => se.serialize_value(s),
            Condition::ArnNotEquals(s) => se.serialize_value(s),
            Condition::BinaryEquals(s) => se.serialize_value(s),
            Condition::IpAddress(s) => se.serialize_value(s),
            Condition::NotIpAddress(s) => se.serialize_value(s),
            Condition::Null(s) => se.serialize_value(s),
            Condition::Bool(s) => se.serialize_value(s),
            Condition::NumericEquals(s) => se.serialize_value(s),
            Condition::NumericNotEquals(s) => se.serialize_value(s),
            Condition::NumericLessThan(s) => se.serialize_value(s),
            Condition::NumericLessThanEquals(s) => se.serialize_value(s),
            Condition::NumericGreaterThan(s) => se.serialize_value(s),
            Condition::NumericGreaterThanIfExists(s) => se.serialize_value(s),
            Condition::NumericGreaterThanEquals(s) => se.serialize_value(s),
            Condition::DateEquals(s) => se.serialize_value(s),
            Condition::DateNotEquals(s) => se.serialize_value(s),
            Condition::DateLessThan(s) => se.serialize_value(s),
            Condition::DateLessThanEquals(s) => se.serialize_value(s),
            Condition::DateGreaterThan(s) => se.serialize_value(s),
            Condition::DateGreaterThanEquals(s) => se.serialize_value(s),
            Condition::IfExists(inner) => inner.serialize_map(se),
        }
    }
}

impl PartialEq for Condition {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::StringEquals(l0), Self::StringEquals(r0)) => l0 == r0,
            (Self::StringNotEquals(l0), Self::StringNotEquals(r0)) => l0 == r0,
            (Self::StringEqualsIgnoreCase(l0), Self::StringEqualsIgnoreCase(r0)) => l0 == r0,
            (Self::StringNotEqualsIgnoreCase(l0), Self::StringNotEqualsIgnoreCase(r0)) => l0 == r0,
            (Self::StringLike(l0), Self::StringLike(r0)) => l0 == r0,
            (Self::StringNotLike(l0), Self::StringNotLike(r0)) => l0 == r0,
            (Self::BinaryEquals(l0), Self::BinaryEquals(r0)) => l0 == r0,
            (Self::IpAddress(l0), Self::IpAddress(r0)) => l0 == r0,
            (Self::NotIpAddress(l0), Self::NotIpAddress(r0)) => l0 == r0,
            (Self::Null(l0), Self::Null(r0)) => l0 == r0,
            (Self::Bool(l0), Self::Bool(r0)) => l0 == r0,
            (Self::NumericEquals(l0), Self::NumericEquals(r0)) => l0 == r0,
            (Self::NumericNotEquals(l0), Self::NumericNotEquals(r0)) => l0 == r0,
            (Self::NumericLessThan(l0), Self::NumericLessThan(r0)) => l0 == r0,
            (Self::NumericLessThanEquals(l0), Self::NumericLessThanEquals(r0)) => l0 == r0,
            (Self::NumericGreaterThan(l0), Self::NumericGreaterThan(r0)) => l0 == r0,
            (Self::NumericGreaterThanIfExists(l0), Self::NumericGreaterThanIfExists(r0)) => l0 == r0,
            (Self::NumericGreaterThanEquals(l0), Self::NumericGreaterThanEquals(r0)) => l0 == r0,
            (Self::DateEquals(l0), Self::DateEquals(r0)) => l0 == r0,
            (Self::DateNotEquals(l0), Self::DateNotEquals(r0)) => l0 == r0,
            (Self::DateLessThan(l0), Self::DateLessThan(r0)) => l0 == r0,
            (Self::DateLessThanEquals(l0), Self::DateLessThanEquals(r0)) => l0 == r0,
            (Self::DateGreaterThan(l0), Self::DateGreaterThan(r0)) => l0 == r0,
            (Self::DateGreaterThanEquals(l0), Self::DateGreaterThanEquals(r0)) => l0 == r0,
            (Self::ArnLike(l0), Self::ArnLike(r0)) => l0 == r0,
            (Self::ArnNotLike(l0), Self::ArnNotLike(r0)) => l0 == r0,
            (Self::ArnEquals(l0), Self::ArnEquals(r0)) => l0 == r0,
            (Self::ArnNotEquals(l0), Self::ArnNotEquals(r0)) => l0 == r0,
            (Self::IfExists(l0), Self::IfExists(r0)) => l0 == r0,
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::policy::function::{
        Functions,
        func::{FuncKeyValue, InnerFunc},
        key::Key,
        string::StringFuncValue,
    };
    use std::collections::{BTreeSet, HashMap};

    fn make_string_condition(condition_type: &str, key: &str, value: &str) -> Condition {
        let func: StringFunc = InnerFunc(vec![FuncKeyValue {
            key: Key {
                name: key.try_into().unwrap(),
                variable: None,
            },
            values: StringFuncValue({
                let mut s = BTreeSet::new();
                s.insert(value.to_string());
                s
            }),
        }]);
        match condition_type {
            "StringEquals" => Condition::StringEquals(func),
            "StringNotEquals" => Condition::StringNotEquals(func),
            "StringNotEqualsIgnoreCase" => Condition::StringNotEqualsIgnoreCase(func),
            _ => unreachable!(),
        }
    }

    #[tokio::test]
    async fn test_string_not_equals_no_double_negation() {
        let cond = make_string_condition("StringNotEquals", "s3:x-amz-server-side-encryption", "aws:kms");

        let mut values = HashMap::new();
        values.insert("x-amz-server-side-encryption".to_string(), vec!["AES256".to_string()]);

        // "AES256" != "aws:kms" is true, so StringNotEquals should evaluate to true
        assert!(
            cond.evaluate_with_resolver(Quantifier::None, &values, None).await,
            "StringNotEquals should be true when values differ"
        );

        values.insert("x-amz-server-side-encryption".to_string(), vec!["aws:kms".to_string()]);

        // "aws:kms" != "aws:kms" is false, so StringNotEquals should evaluate to false
        assert!(
            !cond.evaluate_with_resolver(Quantifier::None, &values, None).await,
            "StringNotEquals should be false when values match"
        );
    }

    #[tokio::test]
    async fn test_string_equals_condition() {
        let cond = make_string_condition("StringEquals", "s3:x-amz-server-side-encryption", "aws:kms");

        let mut values = HashMap::new();
        values.insert("x-amz-server-side-encryption".to_string(), vec!["aws:kms".to_string()]);

        assert!(
            cond.evaluate_with_resolver(Quantifier::None, &values, None).await,
            "StringEquals should be true when values match"
        );

        values.insert("x-amz-server-side-encryption".to_string(), vec!["AES256".to_string()]);

        assert!(
            !cond.evaluate_with_resolver(Quantifier::None, &values, None).await,
            "StringEquals should be false when values differ"
        );
    }

    #[tokio::test]
    async fn test_string_not_equals_absent_key() {
        let cond = make_string_condition("StringNotEquals", "s3:x-amz-server-side-encryption", "aws:kms");

        let values = HashMap::new();

        // Key absent: rvalues is empty, intersection is empty.
        // for_all=false: ivalues.count() > 0 → false. Negated → true.
        assert!(
            cond.evaluate_with_resolver(Quantifier::None, &values, None).await,
            "StringNotEquals should be true when key is absent"
        );
    }

    #[test]
    fn test_to_key_with_suffix_if_exists() {
        let inner = make_string_condition("StringEquals", "s3:x-amz-server-side-encryption", "aws:kms");
        let cond = Condition::IfExists(Box::new(inner));
        assert_eq!(cond.to_key_with_suffix(), "StringEqualsIfExists");
    }

    #[test]
    fn test_to_key_with_suffix_nested_if_exists() {
        // IfExists(IfExists(StringEquals)) must produce a stable, predictable key
        let inner = make_string_condition("StringEquals", "s3:x-amz-server-side-encryption", "aws:kms");
        let once = Condition::IfExists(Box::new(inner));
        let twice = Condition::IfExists(Box::new(once));
        assert_eq!(twice.to_key_with_suffix(), "StringEqualsIfExistsIfExists");
    }

    #[test]
    fn test_if_exists_serde_round_trip() {
        let inner = make_string_condition("StringEquals", "s3:x-amz-server-side-encryption", "aws:kms");
        let cond = Condition::IfExists(Box::new(inner));

        let functions = Functions {
            for_normal: vec![cond],
            ..Default::default()
        };

        let json = serde_json::to_string(&functions).unwrap();
        assert_eq!(json, r#"{"StringEqualsIfExists":{"s3:x-amz-server-side-encryption":"aws:kms"}}"#);

        let deserialized: Functions = serde_json::from_str(&json).unwrap();
        assert_eq!(functions, deserialized);
    }

    #[test]
    fn repeated_if_exists_suffixes_are_rejected_before_recursion() {
        for count in [3, 10_000] {
            let key = format!("StringEquals{}", "IfExists".repeat(count));
            let document = serde_json::json!({key: {"s3:x-amz-server-side-encryption": "aws:kms"}});
            let result = serde_json::from_slice::<Functions>(&serde_json::to_vec(&document).expect("serialize condition"));
            assert!(result.is_err(), "{count} suffixes must be rejected without constructing a deep chain");
        }
    }

    #[tokio::test]
    async fn numeric_and_date_not_equals_match_absent_keys() {
        for (operator, key, value, absent) in [
            ("NumericNotEquals", "s3:max-keys", "30", true),
            ("NumericEquals", "s3:max-keys", "30", false),
            ("DateNotEquals", "s3:object-lock-retain-until-date", "2030-01-01T00:00:00Z", true),
            ("DateEquals", "s3:object-lock-retain-until-date", "2030-01-01T00:00:00Z", false),
        ] {
            let document = serde_json::json!({operator: {key: value}});
            let functions: Functions =
                serde_json::from_slice(&serde_json::to_vec(&document).expect("serialize condition")).expect("parse condition");
            assert_eq!(functions.evaluate(&HashMap::new()).await, absent, "{operator}");
        }
    }

    #[tokio::test]
    async fn numeric_greater_than_if_exists_keeps_strict_comparison() {
        // `NumericGreaterThanIfExists` is `NumericGreaterThan` with IfExists semantics:
        // the comparison stays strict (`> 30`, not `>= 30`) and only key absence matches.
        for (operator, value, expected) in [
            ("NumericGreaterThanIfExists", "31", true),
            ("NumericGreaterThanIfExists", "30", false),
            ("NumericGreaterThanIfExists", "29", false),
            ("NumericGreaterThan", "31", true),
            ("NumericGreaterThan", "30", false),
            ("NumericGreaterThanEquals", "30", true),
        ] {
            let document = serde_json::json!({operator: {"s3:max-keys": "30"}});
            let functions: Functions =
                serde_json::from_slice(&serde_json::to_vec(&document).expect("serialize condition")).expect("parse condition");
            let values = HashMap::from([("max-keys".to_string(), vec![value.to_string()])]);
            assert_eq!(functions.evaluate(&values).await, expected, "{operator} with max-keys={value}");
        }

        let document = serde_json::json!({"NumericGreaterThanIfExists": {"s3:max-keys": "30"}});
        let functions: Functions =
            serde_json::from_slice(&serde_json::to_vec(&document).expect("serialize condition")).expect("parse condition");
        assert!(
            functions.evaluate(&HashMap::new()).await,
            "NumericGreaterThanIfExists must match when the key is absent"
        );
    }

    #[test]
    fn test_nested_if_exists_serde_round_trip() {
        // Verifies that nested IfExists(IfExists(StringEquals)) serializes with the
        // correct key and round-trips through serde without data loss.
        let inner = make_string_condition("StringEquals", "s3:x-amz-server-side-encryption", "aws:kms");
        let once = Condition::IfExists(Box::new(inner));
        let twice = Condition::IfExists(Box::new(once));

        let functions = Functions {
            for_normal: vec![twice],
            ..Default::default()
        };

        let json = serde_json::to_string(&functions).unwrap();
        assert_eq!(json, r#"{"StringEqualsIfExistsIfExists":{"s3:x-amz-server-side-encryption":"aws:kms"}}"#);

        let deserialized: Functions = serde_json::from_str(&json).unwrap();
        assert_eq!(functions, deserialized);
    }

    #[tokio::test]
    async fn test_if_exists_key_absent_returns_true() {
        let inner = make_string_condition("StringEquals", "s3:x-amz-server-side-encryption", "aws:kms");
        let cond = Condition::IfExists(Box::new(inner));

        let values = HashMap::new();
        assert!(
            cond.evaluate_with_resolver(Quantifier::None, &values, None).await,
            "IfExists should return true when the key is absent"
        );
    }

    #[tokio::test]
    async fn test_if_exists_key_present_delegates() {
        let inner = make_string_condition("StringEquals", "s3:x-amz-server-side-encryption", "aws:kms");
        let cond = Condition::IfExists(Box::new(inner));

        let mut values = HashMap::new();
        values.insert("x-amz-server-side-encryption".to_string(), vec!["aws:kms".to_string()]);

        assert!(
            cond.evaluate_with_resolver(Quantifier::None, &values, None).await,
            "IfExists should delegate to inner and return true when values match"
        );

        values.insert("x-amz-server-side-encryption".to_string(), vec!["AES256".to_string()]);

        assert!(
            !cond.evaluate_with_resolver(Quantifier::None, &values, None).await,
            "IfExists should delegate to inner and return false when values differ"
        );
    }

    #[tokio::test]
    async fn test_if_exists_treats_only_empty_source_ip_as_absent() {
        let source_ip: Functions = serde_json::from_slice(br#"{"IpAddressIfExists":{"aws:SourceIp":"203.0.113.0/24"}}"#)
            .expect("IpAddressIfExists with aws:SourceIp parses");
        let source_ip_null: Functions =
            serde_json::from_slice(br#"{"Null":{"aws:SourceIp":"true"}}"#).expect("Null with aws:SourceIp parses");
        let values = HashMap::from([("SourceIp".to_string(), vec![String::new()])]);
        assert!(
            source_ip.evaluate(&values).await && source_ip_null.evaluate(&values).await,
            "empty aws:SourceIp must be absent for IfExists and Null consistently"
        );

        let user_agent: Functions = serde_json::from_slice(br#"{"StringEqualsIfExists":{"aws:UserAgent":"rustfs"}}"#)
            .expect("StringEqualsIfExists with aws:UserAgent parses");
        let user_agent_null: Functions =
            serde_json::from_slice(br#"{"Null":{"aws:UserAgent":"true"}}"#).expect("Null with aws:UserAgent parses");
        let values = HashMap::from([("UserAgent".to_string(), vec![String::new()])]);
        assert!(
            !user_agent.evaluate(&values).await && !user_agent_null.evaluate(&values).await,
            "empty values for other keys remain present for IfExists and Null"
        );
    }

    #[test]
    fn test_null_if_exists_is_rejected() {
        for op in [
            "NullIfExists",
            "ForAnyValue:NullIfExists",
            "ForAllValues:NullIfExists",
            "NullIfExistsIfExists",
            "ForAnyValue:NullIfExistsIfExists",
            "ForAllValues:NullIfExistsIfExists",
        ] {
            let cond_json = format!(r#"{{"{op}":{{"s3:x-amz-server-side-encryption":"false"}}}}"#);
            assert!(
                serde_json::from_str::<Functions>(&cond_json).is_err(),
                "{op} must be rejected when deserializing Functions"
            );

            let iam_json = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::corp-bucket/*"],"Condition":{cond_json}}}]}}"#
            );
            assert!(
                serde_json::from_str::<crate::policy::Policy>(&iam_json).is_err(),
                "{op} must be rejected when deserializing IAM Policy"
            );

            let bucket_json = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":["*"]}},"Action":["s3:GetObject"],"Resource":["arn:aws:s3:::corp-bucket/*"],"Condition":{cond_json}}}]}}"#
            );
            assert!(
                serde_json::from_str::<crate::policy::BucketPolicy>(&bucket_json).is_err(),
                "{op} must be rejected when deserializing BucketPolicy"
            );
        }

        // Plain Null (including quantified forms) remains valid.
        for op in ["Null", "ForAnyValue:Null", "ForAllValues:Null"] {
            let cond_json = format!(r#"{{"{op}":{{"s3:x-amz-server-side-encryption":"false"}}}}"#);
            assert!(serde_json::from_str::<Functions>(&cond_json).is_ok(), "{op} must continue to deserialize");
        }
    }

    #[tokio::test]
    async fn test_if_exists_treats_empty_vec_as_absent() {
        let cond = Condition::IfExists(Box::new(make_string_condition("StringEquals", "s3:x-amz-acl", "private")));
        let empty_vec = HashMap::from([("x-amz-acl".to_string(), Vec::new())]);
        assert!(
            cond.evaluate_with_resolver(Quantifier::None, &empty_vec, None).await,
            "IfExists must evaluate to true when the key has an empty Vec"
        );

        let user_agent = Condition::IfExists(Box::new(make_string_condition("StringEquals", "aws:UserAgent", "curl")));
        let empty_ua_vec = HashMap::from([("UserAgent".to_string(), Vec::new())]);
        let empty_ua_str = HashMap::from([("UserAgent".to_string(), vec![String::new()])]);
        assert!(user_agent.evaluate_with_resolver(Quantifier::None, &empty_ua_vec, None).await);
        assert!(!user_agent.evaluate_with_resolver(Quantifier::None, &empty_ua_str, None).await);
    }

    #[tokio::test]
    async fn test_if_exists_evaluates_each_key_independently_across_operators() {
        struct IfExistsCase {
            operator: &'static str,
            entries: serde_json::Value,
            matching_ctx: HashMap<String, Vec<String>>,
            mismatching_ctx: HashMap<String, Vec<String>>,
        }

        let cases = [
            IfExistsCase {
                operator: "StringEqualsIfExists",
                entries: serde_json::json!({"s3:x-amz-acl": "public-read", "s3:x-amz-storage-class": "GLACIER"}),
                matching_ctx: HashMap::from([("x-amz-acl".to_string(), vec!["public-read".to_string()])]),
                mismatching_ctx: HashMap::from([("x-amz-acl".to_string(), vec!["private".to_string()])]),
            },
            IfExistsCase {
                operator: "StringNotEqualsIfExists",
                entries: serde_json::json!({"s3:x-amz-acl": "public-read", "s3:x-amz-storage-class": "GLACIER"}),
                matching_ctx: HashMap::from([("x-amz-acl".to_string(), vec!["private".to_string()])]),
                mismatching_ctx: HashMap::from([("x-amz-acl".to_string(), vec!["public-read".to_string()])]),
            },
            IfExistsCase {
                operator: "StringEqualsIgnoreCaseIfExists",
                entries: serde_json::json!({"s3:x-amz-acl": "Public-Read", "s3:x-amz-storage-class": "GLACIER"}),
                matching_ctx: HashMap::from([("x-amz-acl".to_string(), vec!["public-read".to_string()])]),
                mismatching_ctx: HashMap::from([("x-amz-acl".to_string(), vec!["private".to_string()])]),
            },
            IfExistsCase {
                operator: "StringNotEqualsIgnoreCaseIfExists",
                entries: serde_json::json!({"s3:x-amz-acl": "Public-Read", "s3:x-amz-storage-class": "GLACIER"}),
                matching_ctx: HashMap::from([("x-amz-acl".to_string(), vec!["private".to_string()])]),
                mismatching_ctx: HashMap::from([("x-amz-acl".to_string(), vec!["public-read".to_string()])]),
            },
            IfExistsCase {
                operator: "StringLikeIfExists",
                entries: serde_json::json!({"s3:prefix": "logs/*", "s3:x-amz-acl": "public-*"}),
                matching_ctx: HashMap::from([("prefix".to_string(), vec!["logs/2026".to_string()])]),
                mismatching_ctx: HashMap::from([("prefix".to_string(), vec!["data/2026".to_string()])]),
            },
            IfExistsCase {
                operator: "StringNotLikeIfExists",
                entries: serde_json::json!({"s3:prefix": "logs/*", "s3:x-amz-acl": "public-*"}),
                matching_ctx: HashMap::from([("prefix".to_string(), vec!["data/2026".to_string()])]),
                mismatching_ctx: HashMap::from([("prefix".to_string(), vec!["logs/2026".to_string()])]),
            },
            IfExistsCase {
                operator: "ArnEqualsIfExists",
                entries: serde_json::json!({
                    "s3express:AccessPointArn": "arn:aws:s3express:us-east-1:123456789012:accesspoint/ap-1",
                    "s3vectors:kmsKeyArn": "arn:aws:kms:us-east-1:123456789012:key/k1"
                }),
                matching_ctx: HashMap::from([(
                    "AccessPointArn".to_string(),
                    vec!["arn:aws:s3express:us-east-1:123456789012:accesspoint/ap-1".to_string()],
                )]),
                mismatching_ctx: HashMap::from([(
                    "AccessPointArn".to_string(),
                    vec!["arn:aws:s3express:us-east-1:123456789012:accesspoint/ap-2".to_string()],
                )]),
            },
            IfExistsCase {
                operator: "ArnNotEqualsIfExists",
                entries: serde_json::json!({
                    "s3express:AccessPointArn": "arn:aws:s3express:us-east-1:123456789012:accesspoint/ap-1",
                    "s3vectors:kmsKeyArn": "arn:aws:kms:us-east-1:123456789012:key/k1"
                }),
                matching_ctx: HashMap::from([(
                    "AccessPointArn".to_string(),
                    vec!["arn:aws:s3express:us-east-1:123456789012:accesspoint/ap-2".to_string()],
                )]),
                mismatching_ctx: HashMap::from([(
                    "AccessPointArn".to_string(),
                    vec!["arn:aws:s3express:us-east-1:123456789012:accesspoint/ap-1".to_string()],
                )]),
            },
            IfExistsCase {
                operator: "ArnLikeIfExists",
                entries: serde_json::json!({
                    "s3express:AccessPointArn": "arn:aws:s3express:us-east-1:123456789012:accesspoint/ap-*",
                    "s3vectors:kmsKeyArn": "arn:aws:kms:us-east-1:123456789012:key/*"
                }),
                matching_ctx: HashMap::from([(
                    "AccessPointArn".to_string(),
                    vec!["arn:aws:s3express:us-east-1:123456789012:accesspoint/ap-1".to_string()],
                )]),
                mismatching_ctx: HashMap::from([(
                    "AccessPointArn".to_string(),
                    vec!["arn:aws:s3express:us-east-1:123456789012:accesspoint/other-1".to_string()],
                )]),
            },
            IfExistsCase {
                operator: "ArnNotLikeIfExists",
                entries: serde_json::json!({
                    "s3express:AccessPointArn": "arn:aws:s3express:us-east-1:123456789012:accesspoint/ap-*",
                    "s3vectors:kmsKeyArn": "arn:aws:kms:us-east-1:123456789012:key/*"
                }),
                matching_ctx: HashMap::from([(
                    "AccessPointArn".to_string(),
                    vec!["arn:aws:s3express:us-east-1:123456789012:accesspoint/other-1".to_string()],
                )]),
                mismatching_ctx: HashMap::from([(
                    "AccessPointArn".to_string(),
                    vec!["arn:aws:s3express:us-east-1:123456789012:accesspoint/ap-1".to_string()],
                )]),
            },
            IfExistsCase {
                operator: "BinaryEqualsIfExists",
                entries: serde_json::json!({"aws:username": "aGVsbG8=", "aws:UserAgent": "d29ybGQ="}),
                matching_ctx: HashMap::from([("username".to_string(), vec!["aGVsbG8=".to_string()])]),
                mismatching_ctx: HashMap::from([("username".to_string(), vec!["d29ybGQ=".to_string()])]),
            },
            IfExistsCase {
                operator: "IpAddressIfExists",
                entries: serde_json::json!({"aws:SourceIp": "203.0.113.0/24", "aws:SourceIp/a": "198.51.100.0/24"}),
                matching_ctx: HashMap::from([("SourceIp".to_string(), vec!["203.0.113.7".to_string()])]),
                mismatching_ctx: HashMap::from([("SourceIp".to_string(), vec!["198.51.100.7".to_string()])]),
            },
            IfExistsCase {
                operator: "NotIpAddressIfExists",
                entries: serde_json::json!({"aws:SourceIp": "203.0.113.0/24", "aws:SourceIp/a": "198.51.100.0/24"}),
                matching_ctx: HashMap::from([("SourceIp".to_string(), vec!["198.51.100.7".to_string()])]),
                mismatching_ctx: HashMap::from([("SourceIp".to_string(), vec!["203.0.113.7".to_string()])]),
            },
            IfExistsCase {
                operator: "BoolIfExists",
                entries: serde_json::json!({"aws:SecureTransport": "true", "aws:MultiFactorAuthPresent": "true"}),
                matching_ctx: HashMap::from([("SecureTransport".to_string(), vec!["true".to_string()])]),
                mismatching_ctx: HashMap::from([("SecureTransport".to_string(), vec!["false".to_string()])]),
            },
            IfExistsCase {
                operator: "NumericEqualsIfExists",
                entries: serde_json::json!({"s3:max-keys": "10", "s3:object-lock-remaining-retention-days": "30"}),
                matching_ctx: HashMap::from([("max-keys".to_string(), vec!["10".to_string()])]),
                mismatching_ctx: HashMap::from([("max-keys".to_string(), vec!["11".to_string()])]),
            },
            IfExistsCase {
                operator: "NumericNotEqualsIfExists",
                entries: serde_json::json!({"s3:max-keys": "10", "s3:object-lock-remaining-retention-days": "30"}),
                matching_ctx: HashMap::from([("max-keys".to_string(), vec!["11".to_string()])]),
                mismatching_ctx: HashMap::from([("max-keys".to_string(), vec!["10".to_string()])]),
            },
            IfExistsCase {
                operator: "NumericLessThanIfExists",
                entries: serde_json::json!({"s3:max-keys": "10", "s3:object-lock-remaining-retention-days": "30"}),
                matching_ctx: HashMap::from([("max-keys".to_string(), vec!["9".to_string()])]),
                mismatching_ctx: HashMap::from([("max-keys".to_string(), vec!["10".to_string()])]),
            },
            IfExistsCase {
                operator: "NumericGreaterThanIfExists",
                entries: serde_json::json!({"s3:max-keys": "10", "s3:object-lock-remaining-retention-days": "30"}),
                matching_ctx: HashMap::from([("max-keys".to_string(), vec!["11".to_string()])]),
                mismatching_ctx: HashMap::from([("max-keys".to_string(), vec!["10".to_string()])]),
            },
            IfExistsCase {
                operator: "DateEqualsIfExists",
                entries: serde_json::json!({"s3:object-lock-retain-until-date": "2030-01-01T00:00:00Z", "aws:CurrentTime": "2030-01-01T00:00:00Z"}),
                matching_ctx: HashMap::from([("CurrentTime".to_string(), vec!["2030-01-01T00:00:00Z".to_string()])]),
                mismatching_ctx: HashMap::from([("CurrentTime".to_string(), vec!["2029-01-01T00:00:00Z".to_string()])]),
            },
            IfExistsCase {
                operator: "DateNotEqualsIfExists",
                entries: serde_json::json!({"s3:object-lock-retain-until-date": "2030-01-01T00:00:00Z", "aws:CurrentTime": "2030-01-01T00:00:00Z"}),
                matching_ctx: HashMap::from([("CurrentTime".to_string(), vec!["2029-01-01T00:00:00Z".to_string()])]),
                mismatching_ctx: HashMap::from([("CurrentTime".to_string(), vec!["2030-01-01T00:00:00Z".to_string()])]),
            },
            IfExistsCase {
                operator: "DateLessThanIfExists",
                entries: serde_json::json!({"s3:object-lock-retain-until-date": "2030-01-01T00:00:00Z", "aws:CurrentTime": "2030-01-01T00:00:00Z"}),
                matching_ctx: HashMap::from([("CurrentTime".to_string(), vec!["2029-01-01T00:00:00Z".to_string()])]),
                mismatching_ctx: HashMap::from([("CurrentTime".to_string(), vec!["2030-01-01T00:00:00Z".to_string()])]),
            },
            IfExistsCase {
                operator: "StringEqualsIfExistsIfExists",
                entries: serde_json::json!({"s3:x-amz-acl": "public-read", "s3:x-amz-storage-class": "GLACIER"}),
                matching_ctx: HashMap::from([("x-amz-acl".to_string(), vec!["public-read".to_string()])]),
                mismatching_ctx: HashMap::from([("x-amz-acl".to_string(), vec!["private".to_string()])]),
            },
        ];

        for case in &cases {
            let doc = serde_json::json!({ case.operator: &case.entries });
            let functions: Functions = serde_json::from_slice(&serde_json::to_vec(&doc).expect("serialize")).expect("parse");
            assert!(
                functions.evaluate(&case.matching_ctx).await,
                "{} must pass when one key matches and the other is absent",
                case.operator
            );
            assert!(
                !functions.evaluate(&case.mismatching_ctx).await,
                "{} must fail when the present key does not match even if the other is absent",
                case.operator
            );
        }
    }
}
