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

#[cfg(test)]
use std::collections::BTreeSet as Set;
#[cfg(not(test))]
use std::collections::HashSet as Set;
use std::fmt;
use std::{borrow::Cow, collections::HashMap};

use crate::policy::function::func::FuncKeyValue;
use crate::policy::utils::wildcard;
use futures::future;
use serde::{Deserialize, Deserializer, Serialize, de, ser::SerializeSeq};

use super::{bool_null::key_is_present, func::InnerFunc, key_name::KeyName};
use crate::policy::function::Quantifier;
use crate::policy::variables::PolicyVariableResolver;

pub type StringFunc = InnerFunc<StringFuncValue>;

impl StringFunc {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn evaluate_with_resolver(
        &self,
        quantifier: Quantifier,
        ignore_case: bool,
        if_exists: bool,
        negate: bool,
        values: &HashMap<String, Vec<String>>,
        resolver: Option<&dyn PolicyVariableResolver>,
    ) -> bool {
        for inner in self.0.iter() {
            if if_exists && !key_is_present(&inner.key, values) {
                continue;
            }

            // For `ForAllValues:`/`ForAnyValue:` the negation belongs to the per-value
            // predicate, so it is pushed down into eval/eval_like. Without a qualifier
            // the operator applies to the value set as a whole and the aggregate is
            // negated here, which preserves AWS single-valued-key semantics.
            let result = match quantifier {
                Quantifier::None => {
                    let matched = inner.eval(quantifier, ignore_case, false, values, resolver).await;
                    matched ^ negate
                }
                Quantifier::ForAnyValue | Quantifier::ForAllValues => {
                    inner.eval(quantifier, ignore_case, negate, values, resolver).await
                }
            };

            if !result {
                return false;
            }
        }

        true
    }

    pub(crate) async fn evaluate_like_for_effect(
        &self,
        quantifier: Quantifier,
        if_exists: bool,
        negate: bool,
        deny: bool,
        values: &HashMap<String, Vec<String>>,
        resolver: Option<&dyn PolicyVariableResolver>,
    ) -> bool {
        let unresolved_matches = deny ^ negate;
        for inner in self.0.iter() {
            if if_exists && !key_is_present(&inner.key, values) {
                continue;
            }

            let result = match quantifier {
                Quantifier::None => {
                    let matched = inner.eval_like(quantifier, false, unresolved_matches, values, resolver).await;
                    matched ^ negate
                }
                Quantifier::ForAnyValue | Quantifier::ForAllValues => {
                    inner
                        .eval_like(quantifier, negate, unresolved_matches, values, resolver)
                        .await
                }
            };

            if !result {
                return false;
            }
        }

        true
    }
}

/// Replaces every `${...}` reference to a common condition key that has a
/// non-empty value in the request, not only the first such key.
fn substitute_common_keys(mut c: String, values: &HashMap<String, Vec<String>>) -> String {
    for key in KeyName::COMMON_KEYS {
        if let Some(v) = values.get(key.name()).and_then(|x| x.first())
            && !v.is_empty()
        {
            c = c.replace(&key.var_name(), v);
        }
    }

    c
}

const MAX_LIKE_VARIABLE_DEPTH: usize = 10;

#[derive(Clone, Debug, PartialEq, Eq)]
enum LikeToken {
    Literal(Vec<u8>),
    Star,
    Any,
    Values(Vec<String>),
}

fn push_literal(tokens: &mut Vec<LikeToken>, literal: &[u8]) {
    if literal.is_empty() {
        return;
    }
    if let Some(LikeToken::Literal(existing)) = tokens.last_mut() {
        existing.extend_from_slice(literal);
    } else {
        tokens.push(LikeToken::Literal(literal.to_vec()));
    }
}

/// Compile a `StringLike`/`ArnLike` policy pattern before substituting variables.
/// Only `*` and `?` written at the top level of the policy pattern are wildcards;
/// characters inside resolved variable values stay literal data, and unresolved or
/// malformed placeholders return `None` so callers fail closed for the statement effect.
async fn compile_like_pattern(
    pattern: &str,
    values: &HashMap<String, Vec<String>>,
    resolver: Option<&dyn PolicyVariableResolver>,
    depth: usize,
) -> Option<Vec<LikeToken>> {
    if depth >= MAX_LIKE_VARIABLE_DEPTH {
        return None;
    }
    let bytes = pattern.as_bytes();
    let mut tokens = Vec::new();
    let mut pos = 0;
    while pos < bytes.len() {
        if bytes[pos..].starts_with(b"${") {
            let start = pos + 2;
            let mut end = start;
            let mut brace_depth = 1usize;
            while end < bytes.len() {
                match bytes[end] {
                    b'{' => brace_depth += 1,
                    b'}' => brace_depth -= 1,
                    _ => {}
                }
                if brace_depth == 0 {
                    break;
                }
                end += 1;
            }
            if brace_depth != 0 {
                return None;
            }
            let variable = pattern.get(start..end)?;
            if variable.contains("${") {
                let nested = Box::pin(compile_like_pattern(variable, values, resolver, depth + 1)).await?;
                for token in nested {
                    match token {
                        LikeToken::Literal(literal) => push_literal(&mut tokens, &literal),
                        LikeToken::Star => push_literal(&mut tokens, b"*"),
                        LikeToken::Any => push_literal(&mut tokens, b"?"),
                        LikeToken::Values(resolved) => tokens.push(LikeToken::Values(resolved)),
                    }
                }
            } else {
                let mut resolved = match resolver {
                    Some(resolver) => resolver.resolve_multiple(variable).await.unwrap_or_default(),
                    None => Vec::new(),
                };
                resolved.retain(|value| !value.is_empty());
                if resolved.is_empty()
                    && let Some(key) = KeyName::COMMON_KEYS.iter().find(|&key| <&str>::from(key) == variable)
                    && let Some(common_values) = values.get(key.name())
                {
                    resolved.extend(common_values.iter().filter(|value| !value.is_empty()).cloned());
                }
                if resolved.is_empty() {
                    return None;
                }
                tokens.push(LikeToken::Values(resolved));
            }
            pos = end + 1;
        } else if depth > 0 {
            push_literal(&mut tokens, &bytes[pos..=pos]);
            pos += 1;
        } else {
            match bytes[pos] {
                b'*' => {
                    if !matches!(tokens.last(), Some(LikeToken::Star)) {
                        tokens.push(LikeToken::Star);
                    }
                }
                b'?' => tokens.push(LikeToken::Any),
                byte => push_literal(&mut tokens, &[byte]),
            }
            pos += 1;
        }
    }
    Some(tokens)
}

fn like_tokens_match(tokens: &[LikeToken], name: &str) -> bool {
    let name = name.as_bytes();
    let mut reachable = vec![false; name.len() + 1];
    reachable[0] = true;
    let mut next = vec![false; name.len() + 1];
    for token in tokens {
        next.fill(false);
        let mut any_matched = false;
        match token {
            LikeToken::Literal(bytes) => {
                if bytes.len() > name.len() {
                    return false;
                }
                for pos in 0..=name.len() - bytes.len() {
                    if reachable[pos] && name[pos..].starts_with(bytes) {
                        next[pos + bytes.len()] = true;
                        any_matched = true;
                    }
                }
            }
            LikeToken::Any => {
                if name.is_empty() {
                    return false;
                }
                next[1..=name.len()].copy_from_slice(&reachable[..name.len()]);
                any_matched = next[1..=name.len()].iter().any(|&matched| matched);
            }
            LikeToken::Star => {
                let Some(first) = reachable.iter().position(|&matched| matched) else {
                    return false;
                };
                next[first..].fill(true);
                any_matched = true;
            }
            LikeToken::Values(values) => {
                for (pos, &is_reachable) in reachable.iter().enumerate() {
                    if !is_reachable {
                        continue;
                    }
                    for value in values {
                        let bytes = value.as_bytes();
                        if name[pos..].starts_with(bytes) {
                            next[pos + bytes.len()] = true;
                            any_matched = true;
                        }
                    }
                }
            }
        }
        if !any_matched {
            return false;
        }
        std::mem::swap(&mut reachable, &mut next);
    }
    reachable[name.len()]
}

impl FuncKeyValue<StringFuncValue> {
    async fn eval(
        &self,
        quantifier: Quantifier,
        ignore_case: bool,
        negate: bool,
        values: &HashMap<String, Vec<String>>,
        resolver: Option<&dyn PolicyVariableResolver>,
    ) -> bool {
        let rvalues = values
            // http.CanonicalHeaderKey ?
            .get(self.key.name().as_str())
            .map(|t| {
                t.iter()
                    .map(|x| {
                        if ignore_case {
                            Cow::Owned(x.to_lowercase())
                        } else {
                            Cow::from(x)
                        }
                    })
                    .collect::<Set<_>>()
            })
            .unwrap_or_default();

        let resolved_values: Vec<Vec<String>> = futures::future::join_all(self.values.0.iter().map(|c| async {
            if let Some(res) = resolver {
                super::super::variables::resolve_aws_variables(c, res).await
            } else {
                vec![c.to_string()]
            }
        }))
        .await;

        let fvalues = resolved_values
            .into_iter()
            .flatten()
            .map(|resolved_c| Cow::from(substitute_common_keys(resolved_c, values)))
            .map(|x| if ignore_case { Cow::Owned(x.to_lowercase()) } else { x })
            .collect::<Set<_>>();

        match quantifier {
            // Unqualified: the operator applies to the value set as a whole. The caller
            // negates the aggregate, so report the plain "some value matched" result.
            Quantifier::None => rvalues.intersection(&fvalues).count() > 0,
            // Qualified: quantify over the per-value predicate, negation included.
            Quantifier::ForAllValues => rvalues.iter().all(|v| fvalues.contains(v) ^ negate),
            Quantifier::ForAnyValue => rvalues.iter().any(|v| fvalues.contains(v) ^ negate),
        }
    }

    async fn eval_like(
        &self,
        quantifier: Quantifier,
        negate: bool,
        unresolved_matches: bool,
        values: &HashMap<String, Vec<String>>,
        resolver: Option<&dyn PolicyVariableResolver>,
    ) -> bool {
        let Some(rvalues) = values.get(self.key.name().as_str()) else {
            return quantifier == Quantifier::ForAllValues;
        };
        if rvalues.is_empty() {
            return quantifier == Quantifier::ForAllValues;
        }

        if !self.values.0.iter().any(|pattern| pattern.contains("${")) {
            for v in rvalues.iter() {
                let matched = self.values.0.iter().any(|pattern| wildcard::is_match(pattern, v));
                let holds = match quantifier {
                    Quantifier::None => matched,
                    Quantifier::ForAllValues | Quantifier::ForAnyValue => matched ^ negate,
                };
                match quantifier {
                    Quantifier::ForAllValues => {
                        if !holds {
                            return false;
                        }
                    }
                    Quantifier::None | Quantifier::ForAnyValue => {
                        if holds {
                            return true;
                        }
                    }
                }
            }
            return quantifier == Quantifier::ForAllValues;
        }

        let patterns = future::join_all(
            self.values
                .0
                .iter()
                .map(|pattern| compile_like_pattern(pattern, values, resolver, 0)),
        )
        .await;

        for v in rvalues.iter() {
            let matched = patterns.iter().any(|pattern| match pattern {
                Some(tokens) => like_tokens_match(tokens, v),
                None => unresolved_matches,
            });

            // Unqualified evaluation reports the plain aggregate match and lets the
            // caller negate it; the qualifiers fold negation into the per-value
            // predicate so that ForAllValues/ForAnyValue keep their own meaning.
            let holds = match quantifier {
                Quantifier::None => matched,
                Quantifier::ForAllValues | Quantifier::ForAnyValue => matched ^ negate,
            };

            match quantifier {
                Quantifier::ForAllValues => {
                    if !holds {
                        return false;
                    }
                }
                Quantifier::None | Quantifier::ForAnyValue => {
                    if holds {
                        return true;
                    }
                }
            }
        }

        // No request value settled it: ForAllValues is vacuously satisfied, the other
        // two are not.
        quantifier == Quantifier::ForAllValues
    }
}

/// Parse values field
#[derive(Clone, PartialEq, Eq, Debug)]

pub struct StringFuncValue(pub Set<String>);

impl Serialize for StringFuncValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        if self.0.len() == 1 {
            serializer.serialize_some(&self.0.iter().next())
        } else {
            let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
            for element in &self.0 {
                seq.serialize_element(element)?;
            }
            seq.end()
        }
    }
}

impl<'d> Deserialize<'d> for StringFuncValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'d>,
    {
        struct StringOrVecVisitor;

        impl<'de> de::Visitor<'de> for StringOrVecVisitor {
            type Value = StringFuncValue;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a string or an array of strings")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok({
                    let mut hash = Set::new();
                    hash.insert(value.to_string());
                    StringFuncValue(hash)
                })
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: de::SeqAccess<'de>,
            {
                #[cfg(test)]
                let mut values = Set::new();
                #[cfg(not(test))]
                let mut values = Set::with_capacity(seq.size_hint().unwrap_or(0));

                while let Some(value) = seq.next_element::<String>()? {
                    values.insert(value);
                }
                Ok(StringFuncValue(values))
            }
        }

        let result = deserializer.deserialize_any(StringOrVecVisitor)?;
        if result.0.is_empty() {
            use serde::de::Error;

            return Err(Error::custom("empty"));
        }

        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::{StringFunc, StringFuncValue};
    use crate::policy::function::Quantifier;
    use crate::policy::function::func::FuncKeyValue;
    use crate::policy::function::{
        key::Key,
        key_name::AwsKeyName::*,
        key_name::KeyName::{self, *},
    };
    use std::collections::HashMap;

    use crate::policy::function::key_name::S3KeyName::{S3LocationConstraint, S3ObjectLockLegalHold, S3ObjectLockMode};
    use test_case::test_case;

    fn new_func(name: KeyName, variable: Option<String>, values: Vec<&str>) -> StringFunc {
        StringFunc {
            0: vec![FuncKeyValue {
                key: Key { name, variable },
                values: StringFuncValue(values.into_iter().map(|x| x.to_owned()).collect()),
            }],
        }
    }

    #[test_case(r#"{"aws:username": "johndoe"}"#,
        new_func(Aws(AWSUsername), None, vec!["johndoe"])
    )]
    #[test_case(r#"{"aws:username": ["johndoe", "aaa"]}"#, new_func(Aws(AWSUsername), None, vec!["johndoe", "aaa"]
    ))]
    #[test_case(r#"{"aws:username/value": "johndoe"}"#, new_func(Aws(AWSUsername), Some("value".into()), vec!["johndoe"]
    ))]
    #[test_case(r#"{"aws:username/value": ["johndoe", "aaa"]}"#, new_func(Aws(AWSUsername), Some("value".into()), vec!["johndoe", "aaa"]
    ))]
    #[test_case(r#"{"s3:object-lock-mode": "COMPLIANCE"}"#, new_func(S3(S3ObjectLockMode), None, vec!["COMPLIANCE"]))]
    #[test_case(r#"{"s3:object-lock-legal-hold": "ON"}"#, new_func(S3(S3ObjectLockLegalHold), None, vec!["ON"]))]
    fn test_deser(input: &str, expect: StringFunc) -> Result<(), serde_json::Error> {
        let v: StringFunc = serde_json::from_str(input)?;
        assert_eq!(v, expect);
        Ok(())
    }

    #[test_case(r#"{"aws:usernamea":"johndoe"}"#)]
    #[test_case(r#"{"aws:username":[]}"#)] // Empty
    #[test_case(r#"{"aws:usernamea/value":"johndoe"}"#)]
    #[test_case(r#"{"aws:usernamea/value":["johndoe", "aaa"]}"#)]
    #[test_case(r#""aaa""#)]
    fn test_deser_failed(input: &str) {
        assert!(serde_json::from_str::<StringFunc>(input).is_err());
    }

    #[test_case(r#"{"aws:username":"johndoe"}"#, new_func(Aws(AWSUsername), None, vec!["johndoe"]))]
    #[test_case(r#"{"aws:username":["aaa","johndoe"]}"#, new_func(Aws(AWSUsername), None, vec!["johndoe", "aaa"]))]
    #[test_case(r#"{"aws:username/value":"johndoe"}"#, new_func(Aws(AWSUsername), Some("value".into()), vec!["johndoe"]))]
    #[test_case(r#"{"aws:username/value":["aaa","johndoe"]}"#, new_func(Aws(AWSUsername), Some("value".into()), vec!["johndoe", "aaa"]))]
    fn test_ser(expect: &str, input: StringFunc) -> Result<(), serde_json::Error> {
        let v = serde_json::to_string(&input)?;
        assert_eq!(v.as_str(), expect);
        Ok(())
    }

    fn new_fkv(name: &str, values: Vec<&str>) -> FuncKeyValue<StringFuncValue> {
        FuncKeyValue {
            key: name.try_into().unwrap(),
            values: StringFuncValue(values.into_iter().map(ToOwned::to_owned).collect()),
        }
    }

    /// `for_all` selects `ForAllValues:`; otherwise the operator is unqualified.
    /// Mirrors the dispatch in `StringFunc::evaluate_with_resolver` so the tests
    /// exercise the same negation placement as production.
    fn test_eval(
        s: FuncKeyValue<StringFuncValue>,
        for_all: bool,
        ignore_case: bool,
        negate: bool,
        values: Vec<(&str, Vec<&str>)>,
    ) -> bool {
        let map: HashMap<String, Vec<String>> = values
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v.into_iter().map(ToOwned::to_owned).collect::<Vec<String>>()))
            .collect();

        if for_all {
            pollster::block_on(s.eval(Quantifier::ForAllValues, ignore_case, negate, &map, None))
        } else {
            pollster::block_on(s.eval(Quantifier::None, ignore_case, false, &map, None)) ^ negate
        }
    }

    #[test]
    fn test_jwt_roles_condition_uses_roles_values() {
        assert!(test_eval(
            new_fkv("jwt:roles", vec!["RustFS.ConsoleAdmin"]),
            false,
            false,
            false,
            vec![("roles", vec!["RustFS.ConsoleAdmin"])]
        ));
        assert!(!test_eval(
            new_fkv("jwt:roles", vec!["RustFS.ConsoleAdmin"]),
            false,
            false,
            false,
            vec![("roles", vec!["readonly"])]
        ));
        assert!(!test_eval(
            new_fkv("jwt:roles", vec!["RustFS.ConsoleAdmin"]),
            false,
            false,
            false,
            vec![("groups", vec!["RustFS.ConsoleAdmin"])]
        ));
    }

    // Real requests always carry earlier common keys such as `signatureversion`
    // and `SourceIp`; substitution must still reach later keys like `jwt:*`.
    #[test]
    fn test_condition_values_substitute_variables_after_other_common_keys() {
        let request = || {
            vec![
                ("signatureversion", vec!["AWS4-HMAC-SHA256"]),
                ("SourceIp", vec!["192.0.2.10"]),
                ("preferred_username", vec!["alice"]),
                ("prefix", vec!["alice/photos/"]),
            ]
        };

        assert!(test_eval_like(
            new_fkv("s3:prefix", vec!["${jwt:preferred_username}/*"]),
            false,
            false,
            request()
        ));
        assert!(test_eval(
            new_fkv("s3:prefix", vec!["${jwt:preferred_username}/photos/"]),
            false,
            false,
            false,
            request()
        ));
        assert!(!test_eval_like(
            new_fkv("s3:prefix", vec!["${jwt:preferred_username}/*"]),
            false,
            false,
            vec![
                ("signatureversion", vec!["AWS4-HMAC-SHA256"]),
                ("preferred_username", vec!["bob"]),
                ("prefix", vec!["alice/photos/"]),
            ]
        ));
    }

    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/myobject"]), false, vec![("x-amz-copy-source", vec!["mybucket/myobject"])] => true ; "1")]
    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/myobject"]), false, vec![("x-amz-copy-source", vec!["yourbucket/myobject"])] => false ; "2")]
    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/myobject"]), false, vec![] => false ; "3")]
    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/myobject"]), false, vec![("delimiter", vec!["/"])] => false ; "4")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-1", "ap-southeast-1"]), false, vec![("LocationConstraint", vec!["eu-west-1"])] => true ; "5")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-1", "ap-southeast-1"]), false, vec![("LocationConstraint", vec!["ap-southeast-1"])] => true ; "6")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-1", "ap-southeast-1"]), false, vec![("LocationConstraint", vec!["us-east-1"])] => false ; "7")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-1", "ap-southeast-1"]), false, vec![] => false ; "8")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-1", "ap-southeast-1"]), false, vec![("delimiter", vec!["/"])] => false ; "9")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art"]), true, vec![("groups", vec!["prod", "art"])] => true ; "10")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art"]), true, vec![("groups", vec!["art"])] => true ; "11")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art"]), true, vec![] => true ; "12")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art"]), true, vec![("delimiter", vec!["/"])] => true ; "13")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art"]), false, vec![("groups", vec!["prod", "art"])] => true ; "14")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art"]), false, vec![("groups", vec!["art"])] => true ; "15")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art"]), false, vec![] => false ; "16")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art"]), false, vec![("delimiter", vec!["/"])] => false ; "17")]
    #[test_case(new_fkv("s3:LocationConstraint", vec![KeyName::S3(S3LocationConstraint).var_name().as_str()]), false, vec![("LocationConstraint", vec!["us-west-1"])] => true ; "18")]
    #[test_case(new_fkv("s3:ExistingObjectTag/security", vec!["public"]), false, vec![("ExistingObjectTag/security", vec!["public"])] => true ; "19")]
    #[test_case(new_fkv("s3:ExistingObjectTag/security", vec!["public"]), false, vec![("ExistingObjectTag/security", vec!["private"])] => false ; "20")]
    #[test_case(new_fkv("s3:ExistingObjectTag/security", vec!["public"]), false, vec![("ExistingObjectTag/project", vec!["webapp"])] => false ; "21")]
    #[test_case(new_fkv("s3:VersionId", vec!["version-1"]), false, vec![("versionid", vec!["version-1"])] => true ; "aws_version_id")]
    #[test_case(new_fkv("s3:versionid", vec!["version-1"]), false, vec![("versionid", vec!["version-1"])] => true ; "minio_version_id")]
    #[test_case(new_fkv("s3:object-lock-mode", vec!["COMPLIANCE"]), false, vec![("object-lock-mode", vec!["COMPLIANCE"])] => true ; "object_lock_mode")]
    fn test_string_equals(s: FuncKeyValue<StringFuncValue>, for_all: bool, values: Vec<(&str, Vec<&str>)>) -> bool {
        test_eval(s, for_all, false, false, values)
    }

    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/myobject"]), false, vec![("x-amz-copy-source", vec!["mybucket/myobject"])] => false ; "1")]
    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/myobject"]), false, vec![("x-amz-copy-source", vec!["yourbucket/myobject"])] => true ; "2")]
    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/myobject"]), false, vec![] => true ; "3")]
    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/myobject"]), false, vec![("delimiter", vec!["/"])] => true ; "4")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-1", "ap-southeast-1"]), false, vec![("LocationConstraint", vec!["eu-west-1"])] => false ; "5")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-1", "ap-southeast-1"]), false, vec![("LocationConstraint", vec!["ap-southeast-1"])] => false ; "6")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-1", "ap-southeast-1"]), false, vec![("LocationConstraint", vec!["us-east-1"])] => true ; "7")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-1", "ap-southeast-1"]), false, vec![] => true ; "8")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-1", "ap-southeast-1"]), false, vec![("delimiter", vec!["/"])] => true ; "9")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art"]), true, vec![("groups", vec!["prod", "art"])] => false ; "10")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art"]), true, vec![("groups", vec!["art"])] => false ; "11")]
    // ForAllValues is vacuously satisfied when the key is absent from the request.
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art"]), true, vec![] => true ; "12")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art"]), true, vec![("delimiter", vec!["/"])] => true ; "13")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art"]), false, vec![("groups", vec!["prod", "art"])] => false ; "14")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art"]), false, vec![("groups", vec!["art"])] => false ; "15")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art"]), false, vec![] => true ; "16")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art"]), false, vec![("delimiter", vec!["/"])] => true ; "17")]
    fn test_string_not_equals(s: FuncKeyValue<StringFuncValue>, for_all: bool, values: Vec<(&str, Vec<&str>)>) -> bool {
        test_eval(s, for_all, false, true, values)
    }

    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/MYOBJECT"]), false, vec![("x-amz-copy-source", vec!["mybucket/myobject"])] => true ; "1")]
    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/MYOBJECT"]), false, vec![("x-amz-copy-source", vec!["yourbucket/myobject"])] => false ; "2")]
    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/MYOBJECT"]), false, vec![] => false ; "3")]
    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/MYOBJECT"]), false, vec![("delimiter", vec!["/"])] => false ; "4")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["EU-WEST-1", "AP-southeast-1"]), false, vec![("LocationConstraint", vec!["eu-west-1"])] => true ; "5")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["EU-WEST-1", "AP-southeast-1"]), false, vec![("LocationConstraint", vec!["ap-southeast-1"])] => true ; "6")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["EU-WEST-1", "AP-southeast-1"]), false, vec![("LocationConstraint", vec!["us-east-1"])] => false ; "7")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["EU-WEST-1", "AP-southeast-1"]), false, vec![] => false ; "8")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["EU-WEST-1", "AP-southeast-1"]), false, vec![("delimiter", vec!["/"])] => false ; "9")]
    #[test_case(new_fkv("jwt:groups", vec!["Prod", "Art"]), true, vec![("groups", vec!["prod", "art"])] => true ; "10")]
    #[test_case(new_fkv("jwt:groups", vec!["Prod", "Art"]), true, vec![("groups", vec!["art"])] => true ; "11")]
    #[test_case(new_fkv("jwt:groups", vec!["Prod", "Art"]), true, vec![] => true ; "12")]
    #[test_case(new_fkv("jwt:groups", vec!["Prod", "Art"]), true, vec![("delimiter", vec!["/"])] => true ; "13")]
    #[test_case(new_fkv("jwt:groups", vec!["Prod", "Art"]), false, vec![("groups", vec!["prod", "art"])] => true ; "14")]
    #[test_case(new_fkv("jwt:groups", vec!["Prod", "Art"]), false, vec![("groups", vec!["art"])] => true ; "15")]
    #[test_case(new_fkv("jwt:groups", vec!["Prod", "Art"]), false, vec![] => false ; "16")]
    #[test_case(new_fkv("jwt:groups", vec!["Prod", "Art"]), false, vec![("delimiter", vec!["/"])] => false ; "17")]
    fn test_string_equals_ignore_case(s: FuncKeyValue<StringFuncValue>, for_all: bool, values: Vec<(&str, Vec<&str>)>) -> bool {
        test_eval(s, for_all, true, false, values)
    }

    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/MYOBJECT"]), false, vec![("x-amz-copy-source", vec!["mybucket/myobject"])] => false ; "1")]
    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/MYOBJECT"]), false, vec![("x-amz-copy-source", vec!["yourbucket/myobject"])] => true ; "2")]
    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/MYOBJECT"]), false, vec![] => true ; "3")]
    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/MYOBJECT"]), false, vec![("delimiter", vec!["/"])] => true ; "4")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["EU-WEST-1", "AP-southeast-1"]), false, vec![("LocationConstraint", vec!["eu-west-1"])] => false ; "5")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["EU-WEST-1", "AP-southeast-1"]), false, vec![("LocationConstraint", vec!["ap-southeast-1"])] => false ; "6")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["EU-WEST-1", "AP-southeast-1"]), false, vec![("LocationConstraint", vec!["us-east-1"])] => true ; "7")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["EU-WEST-1", "AP-southeast-1"]), false, vec![] => true ; "8")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["EU-WEST-1", "AP-southeast-1"]), false, vec![("delimiter", vec!["/"])] => true ; "9")]
    #[test_case(new_fkv("jwt:groups", vec!["Prod", "Art"]), true, vec![("groups", vec!["prod", "art"])] => false ; "10")]
    #[test_case(new_fkv("jwt:groups", vec!["Prod", "Art"]), true, vec![("groups", vec!["art"])] => false ; "11")]
    // ForAllValues is vacuously satisfied when the key is absent from the request.
    #[test_case(new_fkv("jwt:groups", vec!["Prod", "Art"]), true, vec![] => true ; "12")]
    #[test_case(new_fkv("jwt:groups", vec!["Prod", "Art"]), true, vec![("delimiter", vec!["/"])] => true ; "13")]
    #[test_case(new_fkv("jwt:groups", vec!["Prod", "Art"]), false, vec![("groups", vec!["prod", "art"])] => false ; "14")]
    #[test_case(new_fkv("jwt:groups", vec!["Prod", "Art"]), false, vec![("groups", vec!["art"])] => false ; "15")]
    #[test_case(new_fkv("jwt:groups", vec!["Prod", "Art"]), false, vec![] => true ; "16")]
    #[test_case(new_fkv("jwt:groups", vec!["Prod", "Art"]), false, vec![("delimiter", vec!["/"])] => true ; "17")]
    fn test_string_not_equals_ignore_case(
        s: FuncKeyValue<StringFuncValue>,
        for_all: bool,
        values: Vec<(&str, Vec<&str>)>,
    ) -> bool {
        test_eval(s, for_all, true, true, values)
    }

    fn test_eval_like(s: FuncKeyValue<StringFuncValue>, for_all: bool, negate: bool, values: Vec<(&str, Vec<&str>)>) -> bool {
        let map: HashMap<String, Vec<String>> = values
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v.into_iter().map(ToOwned::to_owned).collect::<Vec<String>>()))
            .collect();

        if for_all {
            pollster::block_on(s.eval_like(Quantifier::ForAllValues, negate, negate, &map, None))
        } else {
            pollster::block_on(s.eval_like(Quantifier::None, false, negate, &map, None)) ^ negate
        }
    }

    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/myobject"]), false, vec![("x-amz-copy-source", vec!["mybucket/myobject"])] => true ; "1")]
    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/myobject"]), false, vec![("x-amz-copy-source", vec!["yourbucket/myobject"])] => false ; "2")]
    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/myobject"]), false, vec![] => false ; "3")]
    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/myobject"]), false, vec![("delimiter", vec!["/"])] => false ; "4")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-*", "ap-southeast-1"]), false, vec![("LocationConstraint", vec!["eu-west-1"])] => true ; "5")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-*", "ap-southeast-1"]), false, vec![("LocationConstraint", vec!["ap-southeast-1"])] => true ; "6")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-*", "ap-southeast-1"]), false, vec![("LocationConstraint", vec!["us-east-1"])] => false ; "7")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-*", "ap-southeast-1"]), false, vec![] => false ; "8")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-*", "ap-southeast-1"]), false, vec![("delimiter", vec!["/"])] => false ; "9")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-*", "ap-southeast-1"]), false, vec![("LocationConstraint", vec!["eu-west-2"])] => true ; "10")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art*"]), true, vec![("groups", vec!["prod", "art"])] => true ; "11")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art*"]), true, vec![("groups", vec!["art"])] => true ; "12")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art*"]), true, vec![] => true ; "13")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art*"]), true, vec![("delimiter", vec!["/"])] => true ; "14")]
    #[test_case(new_fkv("jwt:groups", vec!["prod*", "art"]), false, vec![("groups", vec!["prod", "art"])] => true ; "15")]
    #[test_case(new_fkv("jwt:groups", vec!["prod*", "art"]), false, vec![("groups", vec!["art"])] => true ; "16")]
    #[test_case(new_fkv("jwt:groups", vec!["prod*", "art"]), false, vec![] => false ; "17")]
    #[test_case(new_fkv("jwt:groups", vec!["prod*", "art"]), false, vec![("delimiter", vec!["/"])] => false ; "18")]
    fn test_string_like(s: FuncKeyValue<StringFuncValue>, for_all: bool, values: Vec<(&str, Vec<&str>)>) -> bool {
        test_eval_like(s, for_all, false, values)
    }

    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/myobject"]), false, vec![("x-amz-copy-source", vec!["mybucket/myobject"])] => false ; "1")]
    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/myobject"]), false, vec![("x-amz-copy-source", vec!["yourbucket/myobject"])] => true ; "2")]
    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/myobject"]), false, vec![] => true ; "3")]
    #[test_case(new_fkv("s3:x-amz-copy-source", vec!["mybucket/myobject"]), false, vec![("delimiter", vec!["/"])] => true ; "4")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-*", "ap-southeast-1"]), false, vec![("LocationConstraint", vec!["eu-west-1"])] => false ; "5")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-*", "ap-southeast-1"]), false, vec![("LocationConstraint", vec!["ap-southeast-1"])] => false ; "6")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-*", "ap-southeast-1"]), false, vec![("LocationConstraint", vec!["us-east-1"])] => true ; "7")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-*", "ap-southeast-1"]), false, vec![] => true ; "8")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-*", "ap-southeast-1"]), false, vec![("delimiter", vec!["/"])] => true ; "9")]
    #[test_case(new_fkv("s3:LocationConstraint", vec!["eu-west-*", "ap-southeast-1"]), false, vec![("LocationConstraint", vec!["eu-west-2"])] => false ; "10")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art*"]), true, vec![("groups", vec!["prod", "art"])] => false ; "11")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art*"]), true, vec![("groups", vec!["art"])] => false ; "12")]
    // ForAllValues is vacuously satisfied when the key is absent from the request.
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art*"]), true, vec![] => true ; "13")]
    #[test_case(new_fkv("jwt:groups", vec!["prod", "art*"]), true, vec![("delimiter", vec!["/"])] => true ; "14")]
    #[test_case(new_fkv("jwt:groups", vec!["prod*", "art"]), false, vec![("groups", vec!["prod", "art"])] => false ; "15")]
    #[test_case(new_fkv("jwt:groups", vec!["prod*", "art"]), false, vec![("groups", vec!["art"])] => false ; "16")]
    #[test_case(new_fkv("jwt:groups", vec!["prod*", "art"]), false, vec![] => true ; "17")]
    #[test_case(new_fkv("jwt:groups", vec!["prod*", "art"]), false, vec![("delimiter", vec!["/"])] => true ; "18")]
    fn test_string_not_like(s: FuncKeyValue<StringFuncValue>, for_all: bool, values: Vec<(&str, Vec<&str>)>) -> bool {
        test_eval_like(s, for_all, true, values)
    }

    #[test]
    fn ghsa_x93v_common_key_values_are_literal_in_like_conditions() {
        let evaluate = |username: &str, prefix: &str| {
            test_eval_like(
                new_fkv("s3:prefix", vec!["${aws:username}/*"]),
                false,
                false,
                vec![("username", vec![username]), ("prefix", vec![prefix])],
            )
        };

        assert!(!evaluate("*", "tenant-b/secret"), "star in a username must not become a wildcard");
        assert!(evaluate("*", "*/*"), "literal star directories remain matchable");
        assert!(
            !evaluate("?", "tenant-b/secret"),
            "question mark in a username must not become a wildcard"
        );
        assert!(evaluate("?", "?/secret"), "literal question mark directories remain matchable");
        assert!(!evaluate("tenant\\b", "tenantb/secret"), "backslash in a username must stay literal");
        assert!(evaluate("tenant\\b", "tenant\\b/secret"), "literal backslash remains matchable");
        assert!(
            !evaluate("tenant\\*", "tenant\\anything/secret"),
            "backslash-star in a username must not escape or become a wildcard"
        );
        assert!(evaluate("tenant\\*", "tenant\\*/secret"));
        assert!(
            !evaluate("${jwt:preferred_username}", "alice/secret"),
            "placeholder syntax inside a resolved variable value must not re-expand"
        );
        assert!(
            test_eval_like(
                new_fkv("s3:prefix", vec!["${aws:username}/*"]),
                false,
                false,
                vec![
                    ("username", vec!["${jwt:preferred_username}"]),
                    ("preferred_username", vec!["alice"]),
                    ("prefix", vec!["${jwt:preferred_username}/secret"]),
                ],
            ),
            "placeholder syntax inside a resolved variable value remains matchable literally"
        );
        assert!(evaluate("alice", "alice/photos/a.jpg"), "ordinary usernames keep working");
        assert!(!evaluate("alice", "bob/photos/a.jpg"), "ordinary usernames stay scoped");
    }

    #[test]
    fn ghsa_x93v_resolver_claim_values_are_literal_in_like_conditions() {
        use crate::policy::variables::{VariableContext, VariableResolver};

        for (subject, matching, non_matching) in [
            ("*", "*/*", "tenant-b/secret"),
            ("?", "?/secret", "tenant-b/secret"),
            ("tenant\\b", "tenant\\b/secret", "tenantb/secret"),
            ("用户*?", "用户*?/secret", "用户ab/secret"),
        ] {
            let resolver = VariableResolver::new(VariableContext {
                claims: Some(HashMap::from([("sub".to_owned(), serde_json::json!(subject))])),
                ..Default::default()
            });
            let func = new_fkv("s3:prefix", vec!["${aws:userid}/*"]);
            let request = |prefix: &str| HashMap::from([("prefix".to_owned(), vec![prefix.to_owned()])]);
            assert!(
                pollster::block_on(func.eval_like(Quantifier::None, false, false, &request(matching), Some(&resolver))),
                "resolved value {subject:?} must match its literal prefix"
            );
            assert!(
                !pollster::block_on(func.eval_like(Quantifier::None, false, false, &request(non_matching), Some(&resolver))),
                "resolved value {subject:?} must not become a wildcard"
            );
        }

        // Nested historical variable syntax preserves literal wildcard handling and depth bounds.
        let nested_resolver = VariableResolver::new(VariableContext {
            claims: Some(HashMap::from([("sub".to_owned(), serde_json::json!("user*"))])),
            ..Default::default()
        });
        let nested_func = new_fkv("s3:prefix", vec!["${${aws:PrincipalType}**${aws:userid}}/*"]);
        assert!(pollster::block_on(nested_func.eval_like(
            Quantifier::None,
            false,
            false,
            &HashMap::from([("prefix".to_owned(), vec!["User**user*/file".to_owned()])]),
            Some(&nested_resolver),
        )));
        assert!(!pollster::block_on(nested_func.eval_like(
            Quantifier::None,
            false,
            false,
            &HashMap::from([("prefix".to_owned(), vec!["User-other-user-a/file".to_owned()])]),
            Some(&nested_resolver),
        )));
    }

    #[test]
    fn ghsa_x93v_like_matcher_is_linear_and_preserves_quantified_negation() {
        use super::{compile_like_pattern, like_tokens_match};
        use crate::policy::Functions;
        use crate::policy::utils::wildcard;

        // Guard 1 (GHSA-c2xp): many `*` wildcards combined with variables and attacker-controlled
        // request strings must run in linear/polynomial DP without stack overflow or backtracking.
        let values = HashMap::from([("username".to_owned(), vec!["*".repeat(64)])]);
        let adversarial_pattern = format!("{}${{aws:username}}/{}*b", "*".repeat(100_000), "*a".repeat(80));
        let compiled = pollster::block_on(compile_like_pattern(&adversarial_pattern, &values, None, 0))
            .expect("adversarial pattern with resolved variable compiles");
        let non_matching_input = format!("{}/{}", "*".repeat(64), "a".repeat(800));
        assert!(!like_tokens_match(&compiled, &non_matching_input));
        assert!(like_tokens_match(&compiled, &format!("{non_matching_input}b")));

        // Exhaustive small-alphabet check that compiled token matching agrees with wildcard::is_match.
        fn strings(alphabet: &[u8], max_len: usize) -> Vec<String> {
            let mut all = vec![String::new()];
            let mut current = all.clone();
            for _ in 0..max_len {
                current = current
                    .iter()
                    .flat_map(|prefix| alphabet.iter().map(move |&b| format!("{prefix}{}", char::from(b))))
                    .collect();
                all.extend_from_slice(&current);
            }
            all
        }
        let empty_map = HashMap::new();
        let names = strings(b"ab*?\\", 4);
        for pattern in strings(b"ab*?\\", 4) {
            let tokens =
                pollster::block_on(compile_like_pattern(&pattern, &empty_map, None, 0)).expect("non-variable pattern compiles");
            for name in &names {
                assert_eq!(
                    like_tokens_match(&tokens, name),
                    wildcard::is_match(&pattern, name),
                    "pattern={pattern:?} name={name:?}"
                );
            }
        }

        // Guard 2 (GHSA-v9cp): quantified StringNotLike/ArnNotLike with partially overlapping sets
        // and wildcard characters inside substituted variable values.
        let partial_ctx = HashMap::from([
            ("username".to_owned(), vec!["*".to_owned()]),
            ("groups".to_owned(), vec!["*-team".to_owned(), "hr-team".to_owned()]),
            (
                "SourceArn".to_owned(),
                vec!["arn:aws:s3:::*-bucket/a".to_owned(), "arn:aws:s3:::hr-bucket/a".to_owned()],
            ),
        ]);
        for (cond_json, expected) in [
            (r#"{"ForAllValues:StringNotLike":{"jwt:groups":["${aws:username}-*"]}}"#, false),
            (r#"{"ForAnyValue:StringNotLike":{"jwt:groups":["${aws:username}-*"]}}"#, true),
            (
                r#"{"ForAllValues:ArnNotLike":{"aws:SourceArn":["arn:aws:s3:::${aws:username}-bucket/*"]}}"#,
                false,
            ),
            (
                r#"{"ForAnyValue:ArnNotLike":{"aws:SourceArn":["arn:aws:s3:::${aws:username}-bucket/*"]}}"#,
                true,
            ),
        ] {
            let f: Functions = serde_json::from_str(cond_json).expect("parse quantified condition");
            assert_eq!(pollster::block_on(f.evaluate(&partial_ctx)), expected, "{cond_json}");
        }

        // Disjoint from literal `*`, even though `*` as a glob would have matched both values!
        let non_star_ctx = HashMap::from([
            ("username".to_owned(), vec!["*".to_owned()]),
            ("groups".to_owned(), vec!["eng-team".to_owned(), "hr-team".to_owned()]),
        ]);
        let all_not_like: Functions =
            serde_json::from_str(r#"{"ForAllValues:StringNotLike":{"jwt:groups":["${aws:username}-*"]}}"#)
                .expect("parse ForAllValues:StringNotLike");
        assert!(
            pollster::block_on(all_not_like.evaluate(&non_star_ctx)),
            "literal star variable must not match eng-team or hr-team under ForAllValues:StringNotLike"
        );
    }
}
