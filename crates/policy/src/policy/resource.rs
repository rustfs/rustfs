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

use crate::error::{Error, Result};
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{self, Error as DeError, Visitor},
};
use std::{
    collections::{HashMap, HashSet},
    fmt,
    ops::Deref,
};

use super::{
    Error as IamError, Validator,
    function::key_name::KeyName,
    utils::{path, wildcard},
    variables::PolicyVariableResolver,
};

#[derive(Clone, Default, Debug)]
pub struct ResourceSet(pub Vec<Resource>);

impl Serialize for ResourceSet {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeSeq;

        let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
        for resource in &self.0 {
            seq.serialize_element(resource)?;
        }
        seq.end()
    }
}

impl ResourceSet {
    /// Returns true if the resource set is empty.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub async fn is_match(&self, resource: &str, conditions: &HashMap<String, Vec<String>>) -> bool {
        self.is_match_with_resolver(resource, conditions, None).await
    }

    pub async fn is_match_with_resolver(
        &self,
        resource: &str,
        conditions: &HashMap<String, Vec<String>>,
        resolver: Option<&dyn PolicyVariableResolver>,
    ) -> bool {
        self.is_match_with_unresolved(resource, conditions, resolver, false).await
    }

    pub(crate) async fn is_match_with_unresolved(
        &self,
        resource: &str,
        conditions: &HashMap<String, Vec<String>>,
        resolver: Option<&dyn PolicyVariableResolver>,
        unresolved_matches: bool,
    ) -> bool {
        for re in self.0.iter() {
            if re
                .is_match_with_unresolved(resource, conditions, resolver, unresolved_matches)
                .await
            {
                return true;
            }
        }

        false
    }

    pub(crate) async fn is_match_s3_bucket_wildcard_with_unresolved(
        &self,
        bucket: &str,
        conditions: &HashMap<String, Vec<String>>,
        resolver: Option<&dyn PolicyVariableResolver>,
        unresolved_matches: bool,
    ) -> bool {
        for re in self.0.iter() {
            if re
                .is_match_s3_bucket_wildcard_with_unresolved(bucket, conditions, resolver, unresolved_matches)
                .await
            {
                return true;
            }
        }

        false
    }

    pub async fn match_resource(&self, resource: &str) -> bool {
        for re in self.0.iter() {
            if re.match_resource(resource).await {
                return true;
            }
        }

        false
    }
}

impl Deref for ResourceSet {
    type Target = [Resource];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Validator for ResourceSet {
    type Error = Error;
    fn is_valid(&self) -> Result<()> {
        for resource in self.0.iter() {
            resource.is_valid()?;
        }

        Ok(())
    }
}

impl PartialEq for ResourceSet {
    fn eq(&self, other: &Self) -> bool {
        self.0.iter().all(|x| other.0.contains(x)) && other.0.iter().all(|x| self.0.contains(x))
    }
}

impl<'de> Deserialize<'de> for ResourceSet {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ResourceOrVecVisitor;

        impl<'de> Visitor<'de> for ResourceOrVecVisitor {
            type Value = ResourceSet;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a string or an array of strings")
            }

            fn visit_str<E>(self, value: &str) -> std::result::Result<Self::Value, E>
            where
                E: de::Error,
            {
                let resource = Resource::try_from(value).map_err(|e| E::custom(format!("invalid resource: {}", e)))?;
                Ok(ResourceSet(vec![resource]))
            }

            fn visit_seq<A>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: de::SeqAccess<'de>,
                A::Error: DeError,
            {
                let mut resources = ResourceSet::default();
                let mut seen = HashSet::new();
                while let Some(value) = seq.next_element::<String>()? {
                    match Resource::try_from(value.as_str()) {
                        Ok(resource) => {
                            if seen.insert(resource.clone()) {
                                resources.0.push(resource);
                            }
                        }
                        Err(e) => {
                            return Err(A::Error::custom(format!("invalid resource: {}", e)));
                        }
                    }
                }
                Ok(resources)
            }
        }

        deserializer.deserialize_any(ResourceOrVecVisitor)
    }
}

#[derive(Hash, Eq, PartialEq, Clone, Debug)]
pub enum Resource {
    All,
    S3(String),
    Kms(String),
    /// A complete S3 Vectors ARN pattern, including region and the empty account.
    S3Vectors(String),
    /// A complete S3 Express One Zone ARN pattern (`arn:aws:s3express:<region>:<account>:bucket/<name>` or `accesspoint/<name>`).
    S3Express(String),
}

const S3_VECTORS_PREFIX: &str = "arn:aws:s3vectors:";
const S3_EXPRESS_PREFIX: &str = "arn:aws:s3express:";

fn parse_express_arn(arn: &str) -> Option<(&str, &str, &str)> {
    let suffix = arn.strip_prefix(S3_EXPRESS_PREFIX)?;
    let (region, rest) = suffix.split_once(':')?;
    let (account, resource) = rest.split_once(':')?;
    if region.is_empty() || resource.is_empty() {
        return None;
    }
    if resource != "*" && !resource.starts_with("bucket/") && !resource.starts_with("accesspoint/") {
        return None;
    }
    Some((region, account, resource))
}

/// Builds the canonical S3 Express request resource ARN (or `"*"` for service-level listing actions).
pub(crate) fn s3express_request_resource(bucket: &str, conditions: &HashMap<String, Vec<String>>) -> Option<String> {
    if bucket == "*" || bucket.is_empty() {
        return Some("*".to_owned());
    }
    if bucket.starts_with(S3_EXPRESS_PREFIX) {
        parse_express_arn(bucket)?;
        return Some(bucket.to_owned());
    }
    let region = conditions
        .get("RequestedRegion")
        .and_then(|v| v.first())
        .map(String::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or("us-east-1");
    let account = conditions
        .get("RequestedAccountId")
        .and_then(|v| v.first())
        .map(String::as_str)
        .unwrap_or("");
    let arn = format!("{S3_EXPRESS_PREFIX}{region}:{account}:bucket/{bucket}");
    parse_express_arn(&arn)?;
    Some(arn)
}

async fn match_express_segment(
    pattern: &str,
    value: &str,
    conditions: &HashMap<String, Vec<String>>,
    resolver: Option<&dyn PolicyVariableResolver>,
    unresolved_matches: bool,
) -> bool {
    if !pattern.contains("${") {
        return wildcard::is_match(pattern, value);
    }
    if let Some(tokens) = resolve_resource_tokens(pattern, conditions, resolver, 0).await {
        resource_tokens_match(&tokens, value, true)
    } else {
        unresolved_matches
    }
}

fn vector_region_is_valid(region: &str, pattern: bool) -> bool {
    !region.is_empty()
        && region.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-' || (pattern && matches!(byte, b'*' | b'?'))
        })
}

fn vector_name_is_valid(name: &str, index: bool) -> bool {
    (3..=63).contains(&name.len())
        && name
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        && name
            .bytes()
            .last()
            .is_some_and(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-' || (index && byte == b'.'))
}

fn parse_vector_arn(arn: &str, pattern: bool) -> Option<(&str, &str)> {
    let suffix = arn.strip_prefix(S3_VECTORS_PREFIX)?;
    let (region, resource) = suffix.split_once("::")?;
    if !vector_region_is_valid(region, pattern) {
        return None;
    }
    let names = resource.strip_prefix("bucket/")?;
    if pattern && names.contains(['*', '?']) {
        if names.split('/').any(|part| part.is_empty() || matches!(part, "." | ".."))
            || !names.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'.' | b'/' | b'*' | b'?')
            })
        {
            return None;
        }
    } else if let Some((bucket, index)) = names.split_once("/index/") {
        if !vector_name_is_valid(bucket, false) || !vector_name_is_valid(index, true) {
            return None;
        }
    } else if !vector_name_is_valid(names, false) {
        return None;
    }
    Some((region, resource))
}

/// Builds the request resource after the application has verified the selector
/// against its deployment. Empty names represent ListVectorBuckets.
pub(crate) fn s3vectors_request_resource(region: &str, bucket: &str, index: &str) -> Option<String> {
    if !vector_region_is_valid(region, false) {
        return None;
    }
    if bucket.is_empty() && index.is_empty() {
        return Some("*".to_owned());
    }
    let arn = if index.is_empty() {
        format!("{S3_VECTORS_PREFIX}{region}::bucket/{bucket}")
    } else {
        format!("{S3_VECTORS_PREFIX}{region}::bucket/{bucket}/index/{index}")
    };
    parse_vector_arn(&arn, false)?;
    Some(arn)
}

#[derive(Clone, Debug)]
pub(crate) enum ResourceToken {
    Literal(u8),
    Star,
    Any,
    Values(Vec<String>),
}

fn resource_bytes_match(pattern: &[u8], name: &str, wildcard: bool) -> bool {
    if !wildcard {
        return pattern == name.as_bytes();
    }
    let name = name.as_bytes();
    let (mut p, mut n) = (0, 0);
    let mut star = None;
    while n < name.len() {
        match pattern.get(p).copied() {
            Some(b'*') => {
                star = Some((p, n));
                p += 1;
            }
            Some(b'?') => {
                p += 1;
                n += 1;
            }
            Some(byte) if byte == name[n] => {
                p += 1;
                n += 1;
            }
            _ => {
                let Some((star_pattern, star_name)) = star else { return false };
                n = star_name + 1;
                p = star_pattern + 1;
                star = Some((star_pattern, n));
            }
        }
    }
    pattern[p..].iter().all(|&byte| byte == b'*') || p == pattern.len()
}

fn resource_tokens_match(pattern: &[ResourceToken], name: &str, wildcard: bool) -> bool {
    let name = name.as_bytes();
    if pattern.iter().all(|token| !matches!(token, ResourceToken::Values(_))) {
        let (mut p, mut n) = (0, 0);
        let mut star = None;
        while n < name.len() {
            match pattern.get(p) {
                Some(ResourceToken::Literal(byte)) if *byte == name[n] => {
                    p += 1;
                    n += 1;
                }
                Some(ResourceToken::Any) if wildcard => {
                    p += 1;
                    n += 1;
                }
                Some(ResourceToken::Star) if wildcard => {
                    star = Some((p, n));
                    p += 1;
                }
                Some(ResourceToken::Star) if name[n] == b'*' => {
                    p += 1;
                    n += 1;
                }
                Some(ResourceToken::Any) if name[n] == b'?' => {
                    p += 1;
                    n += 1;
                }
                _ => {
                    let Some((star_pattern, star_name)) = star else { return false };
                    n = star_name + 1;
                    p = star_pattern + 1;
                    star = Some((star_pattern, n));
                }
            }
        }
        return wildcard && pattern[p..].iter().all(|token| matches!(token, ResourceToken::Star)) || p == pattern.len();
    }
    let mut reachable = vec![false; name.len() + 1];
    let mut next = vec![false; name.len() + 1];
    reachable[0] = true;
    for token in pattern {
        next.fill(false);
        match token {
            ResourceToken::Star if wildcard => {
                if let Some(first) = reachable.iter().position(|&matched| matched) {
                    next[first..].fill(true);
                }
            }
            ResourceToken::Any if wildcard => {
                next[1..].copy_from_slice(&reachable[..name.len()]);
            }
            ResourceToken::Literal(byte) => {
                for (pos, &matched) in reachable[..name.len()].iter().enumerate() {
                    next[pos + 1] = matched && name[pos] == *byte;
                }
            }
            ResourceToken::Values(values) => {
                for (pos, &matched) in reachable.iter().enumerate() {
                    if matched {
                        for value in values {
                            if name[pos..].starts_with(value.as_bytes()) {
                                next[pos + value.len()] = true;
                            }
                        }
                    }
                }
            }
            ResourceToken::Star | ResourceToken::Any => {
                let byte = if matches!(token, ResourceToken::Star) { b'*' } else { b'?' };
                for (pos, &matched) in reachable[..name.len()].iter().enumerate() {
                    next[pos + 1] = matched && name[pos] == byte;
                }
            }
        }
        if !next.iter().any(|&matched| matched) {
            return false;
        }
        std::mem::swap(&mut reachable, &mut next);
    }
    reachable[name.len()]
}

/// Compile policy operators before interpolation so identity values remain literal data.
pub(crate) async fn resolve_resource_tokens(
    pattern: &str,
    conditions: &HashMap<String, Vec<String>>,
    resolver: Option<&dyn PolicyVariableResolver>,
    depth: usize,
) -> Option<Vec<ResourceToken>> {
    if depth >= 10 {
        return None;
    }
    let mut tokens = Vec::new();
    let bytes = pattern.as_bytes();
    let mut pos = 0;
    while pos < bytes.len() {
        if bytes[pos..].starts_with(b"${") {
            let start = pos + 2;
            let mut end = start;
            let mut brace_depth = 1;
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
            let variable = &pattern[start..end];
            let mut values = Vec::new();
            if variable.contains("${") {
                // Historical nested syntax substitutes the inner expression as
                // the value itself, rather than looking it up again. Compile it
                // recursively without expanding its Cartesian product or treating
                // resulting wildcard characters as policy operators.
                let nested = Box::pin(resolve_resource_tokens(variable, conditions, resolver, depth + 1)).await?;
                tokens.extend(nested.into_iter().map(|token| match token {
                    ResourceToken::Star => ResourceToken::Literal(b'*'),
                    ResourceToken::Any => ResourceToken::Literal(b'?'),
                    other => other,
                }));
                pos = end + 1;
                continue;
            } else {
                let name = variable;
                let resolved = if let Some(resolver) = resolver {
                    resolver.resolve_multiple(name).await
                } else {
                    None
                };
                if let Some(resolved) = resolved {
                    values.extend(resolved);
                } else if let Some(key) = KeyName::COMMON_KEYS
                    .iter()
                    .find(|key| key.var_name() == format!("${{{name}}}"))
                    && let Some(resolved) = conditions.get(key.name())
                {
                    values.extend(resolved.iter().cloned());
                }
            }
            // Missing variables invalidate this resource rather than matching the
            // placeholder's literal spelling, including for anonymous callers.
            values.retain(|value| !value.is_empty());
            if values.is_empty() {
                return None;
            }
            // Keep alternatives separate; expanding their Cartesian product can
            // exhaust memory or silently suppress an explicit Deny.
            tokens.push(ResourceToken::Values(values));
            pos = end + 1;
        } else {
            let token = match bytes[pos] {
                b'*' => ResourceToken::Star,
                b'?' => ResourceToken::Any,
                byte => ResourceToken::Literal(byte),
            };
            tokens.push(token);
            pos += 1;
        }
    }
    Some(tokens)
}

impl Resource {
    pub const S3_PREFIX: &'static str = "arn:aws:s3:::";
    /// Canonical prefix used when serializing KMS ARNs (the empty-region, empty-account
    /// form matching [`Self::S3_PREFIX`]). [`Resource::try_from`] also accepts standard
    /// six-part AWS KMS ARNs (`arn:<partition>:kms:<region>:<account>:<resource>` for
    /// partitions `aws`, `aws-cn`, and `aws-us-gov`) and normalizes them to this suffix
    /// (`key/<key_id>`, `alias/<name>`, or `*`), matching RustFS's flat KMS key namespace.
    pub const KMS_PREFIX: &'static str = "arn:aws:kms:::";
    /// Resource-type segment for key ids; request-side KMS resource strings are
    /// `key/<key_id>` so they line up with these patterns.
    pub const KMS_KEY_SEGMENT: &'static str = "key/";
    /// Resource-type segment reserved for key aliases. Alias patterns parse and
    /// validate, but requests are always evaluated against `key/<key_id>` strings,
    /// so an alias pattern matches nothing until alias resolution lands.
    pub const KMS_ALIAS_SEGMENT: &'static str = "alias/";

    pub fn is_kms(&self) -> bool {
        matches!(self, Resource::Kms(_))
    }

    #[inline]
    pub(crate) fn contains_variables(&self) -> bool {
        match self {
            Resource::All | Resource::S3Vectors(_) => false,
            Resource::S3(s) | Resource::Kms(s) | Resource::S3Express(s) => s.contains("${"),
        }
    }

    pub async fn is_match(&self, resource: &str, conditions: &HashMap<String, Vec<String>>) -> bool {
        self.is_match_with_resolver(resource, conditions, None).await
    }

    pub async fn is_match_with_resolver(
        &self,
        resource: &str,
        conditions: &HashMap<String, Vec<String>>,
        resolver: Option<&dyn PolicyVariableResolver>,
    ) -> bool {
        self.is_match_with_unresolved(resource, conditions, resolver, false).await
    }

    pub(crate) async fn is_match_with_unresolved(
        &self,
        resource: &str,
        conditions: &HashMap<String, Vec<String>>,
        resolver: Option<&dyn PolicyVariableResolver>,
        unresolved_matches: bool,
    ) -> bool {
        let pattern = match self {
            Resource::All => return true,
            Resource::S3(s) => s.as_str(),
            Resource::Kms(s) => s.as_str(),
            Resource::S3Vectors(pattern) => {
                let Some((region_pattern, resource_pattern)) = parse_vector_arn(pattern, true) else {
                    return false;
                };
                let Some((region, resource)) = parse_vector_arn(resource, false) else {
                    return false;
                };
                return wildcard::is_match(region_pattern, region) && wildcard::is_match(resource_pattern, resource);
            }
            Resource::S3Express(pattern) => {
                let Some((reg_pat, acct_pat, res_pat)) = parse_express_arn(pattern) else {
                    return false;
                };
                let Some((reg, acct, res)) = parse_express_arn(resource) else {
                    return false;
                };
                let reg_ok = match_express_segment(reg_pat, reg, conditions, resolver, unresolved_matches).await;
                let acct_ok = (acct_pat.is_empty() && acct.is_empty())
                    || match_express_segment(acct_pat, acct, conditions, resolver, unresolved_matches).await;
                let res_ok = match_express_segment(res_pat, res, conditions, resolver, unresolved_matches).await;
                return reg_ok && acct_ok && res_ok;
            }
        };

        if !pattern.contains("${") {
            let cp = path::clean(resource);
            if cp == "." {
                return false;
            }
            let pat_bytes = pattern.as_bytes();
            if resource_bytes_match(pat_bytes, &cp, false) {
                return true;
            }
            if matches!(self, Resource::S3(_)) && resource.ends_with('/') && cp.contains('/') {
                let mut wildcard_resource = String::with_capacity(cp.len() + 1);
                wildcard_resource.push_str(&cp);
                wildcard_resource.push('/');
                return resource_bytes_match(pat_bytes, &wildcard_resource, true);
            }
            return resource_bytes_match(pat_bytes, &cp, true);
        }

        if let Some(pattern) = resolve_resource_tokens(pattern, conditions, resolver, 0).await {
            let cp = path::clean(resource);
            if cp != "." && resource_tokens_match(&pattern, &cp, false) {
                return true;
            }

            // Keep directory objects distinct from their bare key for prefix
            // matching, while retaining path cleaning and exact-match compatibility.
            if matches!(self, Resource::S3(_)) && resource.ends_with('/') && cp.contains('/') {
                let mut wildcard_resource = String::with_capacity(cp.len() + 1);
                wildcard_resource.push_str(&cp);
                wildcard_resource.push('/');
                if cp != "." && resource_tokens_match(&pattern, &wildcard_resource, true) {
                    return true;
                }
            } else if cp != "." && resource_tokens_match(&pattern, &cp, true) {
                return true;
            }
        } else {
            return unresolved_matches;
        }

        false
    }

    pub(crate) async fn is_match_s3_bucket_wildcard_with_unresolved(
        &self,
        bucket: &str,
        conditions: &HashMap<String, Vec<String>>,
        resolver: Option<&dyn PolicyVariableResolver>,
        unresolved_matches: bool,
    ) -> bool {
        let pattern = match self {
            Resource::All => return true,
            Resource::S3(s) => s.as_str(),
            Resource::Kms(_) | Resource::S3Vectors(_) | Resource::S3Express(_) => return false,
        };

        let cp = path::clean(bucket);
        if cp == "." || cp.contains('/') {
            return false;
        }
        let mut bucket_wildcard = String::with_capacity(cp.len() + 1);
        bucket_wildcard.push_str(&cp);
        bucket_wildcard.push('/');

        if !pattern.contains("${") {
            return resource_bytes_match(pattern.as_bytes(), &bucket_wildcard, true);
        }

        if let Some(tokens) = resolve_resource_tokens(pattern, conditions, resolver, 0).await {
            resource_tokens_match(&tokens, &bucket_wildcard, true)
        } else {
            unresolved_matches
        }
    }

    pub async fn match_resource(&self, resource: &str) -> bool {
        self.is_match(resource, &HashMap::new()).await
    }
}

fn kms_region_is_valid(region: &str) -> bool {
    region.is_empty()
        || (!region.starts_with('-')
            && !region.ends_with('-')
            && !region.contains("--")
            && region
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'*' | b'?')))
}

fn kms_account_is_valid(account: &str) -> bool {
    account.is_empty()
        || account
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'*' | b'?'))
}

/// Parses a KMS ARN (`arn:<partition>:kms:<region>:<account>:<resource>`) and
/// returns its resource suffix (`*`, `key/<id>`, or `alias/<name>`).
///
/// Returns `None` when `value` is not a KMS ARN in a supported AWS partition
/// (`aws`, `aws-cn`, `aws-us-gov`). Returns `Some(Err(_))` when the ARN targets
/// `kms` in a supported partition but has a malformed structure, region, or
/// account segment.
fn parse_kms_arn_suffix(value: &str) -> Option<Result<&str>> {
    let rest = value.strip_prefix("arn:")?;
    let (partition, rest) = rest.split_once(':')?;
    if !matches!(partition, "aws" | "aws-cn" | "aws-us-gov") {
        return None;
    }
    let rest = rest.strip_prefix("kms:")?;
    let Some((region, rest)) = rest.split_once(':') else {
        return Some(Err(IamError::InvalidResource("kms".into(), value.into()).into()));
    };
    let Some((account, suffix)) = rest.split_once(':') else {
        return Some(Err(IamError::InvalidResource("kms".into(), value.into()).into()));
    };
    if !kms_region_is_valid(region) || !kms_account_is_valid(account) {
        return Some(Err(IamError::InvalidResource("kms".into(), value.into()).into()));
    }
    Some(Ok(suffix))
}

impl TryFrom<&str> for Resource {
    type Error = Error;
    fn try_from(value: &str) -> std::result::Result<Self, Self::Error> {
        let resource = if value == "*" {
            Resource::All
        } else if let Some(suffix) = value.strip_prefix(Self::S3_PREFIX) {
            Resource::S3(suffix.into())
        } else if let Some(suffix) = parse_kms_arn_suffix(value).transpose()? {
            Resource::Kms(suffix.into())
        } else if value.starts_with(S3_VECTORS_PREFIX) {
            Resource::S3Vectors(value.into())
        } else if value.starts_with(S3_EXPRESS_PREFIX) {
            Resource::S3Express(value.into())
        } else {
            return Err(IamError::InvalidResource("unknown".into(), value.into()).into());
        };

        resource.is_valid()?;
        Ok(resource)
    }
}

impl std::str::FromStr for Resource {
    type Err = Error;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        Self::try_from(value)
    }
}

impl Validator for Resource {
    type Error = Error;
    fn is_valid(&self) -> std::result::Result<(), Error> {
        match self {
            Self::All => {}
            Self::S3(pattern) => {
                if pattern.is_empty() || pattern.starts_with('/') {
                    return Err(IamError::InvalidResource("s3".into(), pattern.into()).into());
                }
            }
            Self::Kms(pattern) => {
                // A bare `*` matches every key resource; anything else must carry a
                // resource-type segment. Key ids never contain separators (the KMS
                // backends reject them), while alias names may nest ("alias/aws/s3").
                let well_formed = pattern == "*"
                    || pattern
                        .strip_prefix(Self::KMS_KEY_SEGMENT)
                        .is_some_and(|id| !id.is_empty() && !id.contains('/') && !id.contains('\\'))
                    || pattern
                        .strip_prefix(Self::KMS_ALIAS_SEGMENT)
                        .is_some_and(|name| !name.is_empty() && !name.contains('\\'));
                if !well_formed {
                    return Err(IamError::InvalidResource("kms".into(), pattern.into()).into());
                }
            }
            Self::S3Vectors(pattern) => {
                if parse_vector_arn(pattern, true).is_none() {
                    return Err(IamError::InvalidResource("s3vectors".into(), pattern.into()).into());
                }
            }
            Self::S3Express(pattern) => {
                if parse_express_arn(pattern).is_none() {
                    return Err(IamError::InvalidResource("s3express".into(), pattern.into()).into());
                }
            }
        }
        Ok(())
    }
}

impl Serialize for Resource {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Resource::All => serializer.serialize_str("*"),
            Resource::S3(s) => serializer.serialize_str(&format!("{}{}", Self::S3_PREFIX, s)),
            Resource::Kms(s) => serializer.serialize_str(&format!("{}{}", Self::KMS_PREFIX, s)),
            Resource::S3Vectors(arn) => serializer.serialize_str(arn),
            Resource::S3Express(arn) => serializer.serialize_str(arn),
        }
    }
}

impl<'de> Deserialize<'de> for Resource {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Resource::try_from(value.as_str()).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use crate::policy::resource::Resource;
    use std::collections::HashMap;
    use test_case::test_case;

    #[test]
    fn large_resource_sets_deduplicate_without_changing_first_seen_order() {
        let unique = (0..40_000)
            .map(|index| format!("arn:aws:s3:::bucket/key-{index}"))
            .collect::<Vec<_>>();
        let mut repeated = unique.clone();
        repeated.extend(unique.iter().rev().cloned());
        let resources: super::ResourceSet = serde_json::from_slice(&serde_json::to_vec(&repeated).expect("encode resources"))
            .expect("large valid resource list parses");
        assert_eq!(resources.len(), unique.len());
        assert_eq!(serde_json::to_value(resources).expect("serialize resources"), serde_json::json!(unique));
        assert!(serde_json::from_str::<super::ResourceSet>(r#"["arn:aws:s3:::bucket/key","invalid"]"#).is_err());
    }

    #[tokio::test]
    async fn resource_variables_are_literal_and_missing_values_do_not_match() {
        use super::KeyName;
        use crate::policy::variables::{VariableContext, VariableResolver};
        let resource = Resource::S3("bucket/${aws:username}/*".to_owned());
        let conditions = HashMap::from([(
            KeyName::COMMON_KEYS
                .iter()
                .find(|key| key.var_name() == "${aws:username}")
                .expect("username common key")
                .name()
                .to_owned(),
            vec!["team*?".to_owned()],
        )]);
        assert!(resource.is_match("bucket/team*?/file", &conditions).await);
        assert!(!resource.is_match("bucket/team-other/file", &conditions).await);
        assert!(!resource.is_match("bucket/${aws:username}/file", &HashMap::new()).await);
        let prefix_resource = Resource::S3("bucket/${aws:username}*".to_owned());
        let empty_conditions = HashMap::from([(
            KeyName::COMMON_KEYS
                .iter()
                .find(|key| key.var_name() == "${aws:username}")
                .expect("username common key")
                .name()
                .to_owned(),
            vec![String::new()],
        )]);
        assert!(!prefix_resource.is_match("bucket/private", &empty_conditions).await);
        let empty_resolver = VariableResolver::new(VariableContext {
            username: Some(String::new()),
            ..Default::default()
        });
        assert!(
            !prefix_resource
                .is_match_with_resolver("bucket/private", &HashMap::new(), Some(&empty_resolver))
                .await
        );
        let resolver = VariableResolver::new(VariableContext {
            username: Some("team*?".to_owned()),
            ..Default::default()
        });
        assert!(
            resource
                .is_match_with_resolver("bucket/team*?/file", &HashMap::new(), Some(&resolver))
                .await
        );
        assert!(
            !resource
                .is_match_with_resolver("bucket/team-other/file", &HashMap::new(), Some(&resolver))
                .await
        );
    }

    #[tokio::test]
    async fn resource_variable_alternatives_do_not_disappear_when_product_exceeds_limit() {
        use super::KeyName;
        let key = KeyName::COMMON_KEYS
            .iter()
            .find(|key| key.var_name() == "${aws:username}")
            .expect("username common key")
            .name()
            .to_owned();
        let values = (0..33).map(|index| format!("user-{index}")).collect();
        let conditions = HashMap::from([(key, values)]);
        let resource = Resource::S3("bucket/${aws:username}/${aws:username}/*".to_owned());
        assert!(resource.is_match("bucket/user-32/user-31/object", &conditions).await);
        assert!(!resource.is_match("bucket/user-32/not-listed/object", &conditions).await);
    }

    #[tokio::test]
    async fn nested_resource_variables_preserve_compatibility_without_glob_injection() {
        use crate::policy::variables::{VariableContext, VariableResolver};
        let resolver = VariableResolver::new(VariableContext {
            claims: Some(HashMap::from([("sub".to_owned(), serde_json::json!("user*"))])),
            ..Default::default()
        });
        let resource = Resource::S3("bucket/${${aws:PrincipalType}-${aws:userid}}/*".to_owned());
        assert!(
            resource
                .is_match_with_resolver("bucket/User-user*/file", &HashMap::new(), Some(&resolver))
                .await
        );
        assert!(
            !resource
                .is_match_with_resolver("bucket/User-user-other/file", &HashMap::new(), Some(&resolver))
                .await
        );
    }

    #[tokio::test]
    async fn nested_resource_variables_enforce_recursion_limit() {
        use crate::policy::variables::{VariableContext, VariableResolver};
        let resolver = VariableResolver::new(VariableContext {
            username: Some("alice".to_owned()),
            ..Default::default()
        });
        let mut variable = "${aws:username}".to_owned();
        for _ in 0..9 {
            variable = format!("${{{variable}}}");
        }
        let within_limit = Resource::S3(format!("bucket/{variable}"));
        assert!(
            within_limit
                .is_match_with_resolver("bucket/alice", &HashMap::new(), Some(&resolver))
                .await
        );
        let beyond_limit = Resource::S3(format!("bucket/${{{variable}}}"));
        assert!(
            !beyond_limit
                .is_match_with_resolver("bucket/alice", &HashMap::new(), Some(&resolver))
                .await
        );
    }

    #[tokio::test]
    async fn express_arns_do_not_match_ordinary_s3_bucket_wildcards() {
        let resource = Resource::S3Express("arn:aws:s3express:us-east-1:123456789012:bucket/*".to_owned());
        for unresolved in [false, true] {
            assert!(
                !resource
                    .is_match_s3_bucket_wildcard_with_unresolved("bucket", &HashMap::new(), None, unresolved)
                    .await
            );
        }
    }

    #[tokio::test]
    async fn directory_exact_match_preserves_literal_wildcard_compatibility() {
        let resource = Resource::S3("bucket/name?".to_owned());
        assert!(resource.is_match("bucket/name?/", &HashMap::new()).await);
    }

    #[test]
    fn authored_wildcard_matcher_agrees_with_existing_matcher() {
        use super::{ResourceToken, resource_tokens_match};
        fn strings(alphabet: &[u8], max_len: usize) -> Vec<String> {
            let mut results = vec![String::new()];
            for _ in 0..max_len {
                let current = results.clone();
                for prefix in current {
                    for &byte in alphabet {
                        results.push(format!("{prefix}{}", char::from(byte)));
                    }
                }
            }
            results.sort();
            results.dedup();
            results
        }
        for pattern in strings(b"ab*?", 4) {
            let tokens: Vec<_> = pattern
                .bytes()
                .map(|byte| match byte {
                    b'*' => ResourceToken::Star,
                    b'?' => ResourceToken::Any,
                    literal => ResourceToken::Literal(literal),
                })
                .collect();
            for name in strings(b"ab", 4) {
                assert_eq!(
                    resource_tokens_match(&tokens, &name, true),
                    crate::policy::utils::wildcard::is_match(&pattern, &name),
                    "pattern={pattern:?} name={name:?}"
                );
            }
        }
    }

    #[test_case("*", "mybucket" => true; "all buckets")]
    #[test_case("*", "mybucket/myobject" => true; "all objects")]
    #[test_case("*", "key/mykey" => true; "all keys")]
    #[test_case("*", "" => true; "unscoped action")]
    #[test_case("arn:aws:s3:::*","/" => true; "account-level list resource")]
    #[test_case("arn:aws:s3:::*","mybucket" => true; "1")]
    #[test_case("arn:aws:s3:::*","mybucket/myobject" => true; "2")]
    #[test_case("arn:aws:s3:::mybucket*","mybucket" => true; "3")]
    #[test_case("arn:aws:s3:::mybucket*","mybucket/myobject" => true; "4")]
    #[test_case("arn:aws:s3:::*/*","mybucket/myobject"=> true; "5")]
    #[test_case("arn:aws:s3:::mybucket/*","mybucket/myobject" => true; "6")]
    #[test_case("arn:aws:s3:::mybucket*/myobject","mybucket/myobject" => true; "7")]
    #[test_case("arn:aws:s3:::mybucket*/myobject","mybucket100/myobject" => true; "8")]
    #[test_case("arn:aws:s3:::mybucket?0/2010/photos/*","mybucket20/2010/photos/1.jpg" => true; "9")]
    #[test_case("arn:aws:s3:::mybucket","mybucket" => true; "10")]
    #[test_case("arn:aws:s3:::mybucket?0","mybucket30" => true; "11")]
    #[test_case("arn:aws:s3:::*/*","mybucket" => false; "12")]
    #[test_case("arn:aws:s3:::mybucket/*","mybucket10/myobject" => false; "13")]
    #[test_case("arn:aws:s3:::mybucket?0/2010/photos/*","mybucket0/2010/photos/1.jpg" => false; "14")]
    #[test_case("arn:aws:s3:::mybucket","mybucket/myobject" => false; "15")]
    #[test_case("arn:aws:s3:::attacker-bucket/*","attacker-bucket/../victim-bucket/evil.txt" => false; "16")]
    #[test_case("arn:aws:s3:::attacker-bucket/*","attacker-bucket/safe/../../victim-bucket/evil.txt" => false; "17")]
    #[test_case("arn:aws:s3:::bucket/secret/*","bucket/secret/" => true; "directory prefix")]
    #[test_case("arn:aws:s3:::bucket/secret","bucket/secret/" => true; "directory exact compatibility")]
    #[test_case("arn:aws:s3:::bucket/*","bucket/" => false; "bucket is not a directory object")]
    #[test_case("arn:aws:s3:::attacker-bucket/*","attacker-bucket/../victim-bucket/" => false; "directory traversal")]
    #[test_case("arn:aws:kms:::key/mykey","key/mykey" => true; "kms exact key")]
    #[test_case("arn:aws:kms:::key/mykey","key/otherkey" => false; "kms wrong key")]
    #[test_case("arn:aws:kms:::key/*","key/mykey" => true; "kms key wildcard")]
    #[test_case("arn:aws:kms:::key/app-*","key/app-primary" => true; "kms key prefix wildcard")]
    #[test_case("arn:aws:kms:::key/app-*","key/backup-primary" => false; "kms key prefix mismatch")]
    #[test_case("arn:aws:kms:::key/mykey?","key/mykey1" => true; "kms key question mark")]
    #[test_case("arn:aws:kms:::*","key/mykey" => true; "kms bare star")]
    #[test_case("arn:aws:kms:::key/mykey","key/mykey/../otherkey" => false; "kms traversal cleaned")]
    #[test_case("arn:aws:kms:::alias/myalias","key/myalias" => false; "kms alias never matches key")]
    #[test_case("arn:aws:kms:::alias/*","key/mykey" => false; "kms alias wildcard never matches key")]
    #[test_case("arn:aws:kms:::key/mykey","mykey" => false; "kms bare id lacks key segment")]
    fn test_resource_is_match(resource: &str, object: &str) -> bool {
        let resource: Resource = resource.try_into().unwrap();

        pollster::block_on(resource.is_match(object, &HashMap::new()))
    }

    #[test_case("arn:aws:s3:::mybucket/${jwt:preferred_username}/*", "mybucket/alice/photo.jpg" => true; "jwt variable")]
    #[test_case("arn:aws:s3:::mybucket/${jwt:preferred_username}/*", "mybucket/bob/photo.jpg" => false; "jwt variable other user")]
    #[test_case("arn:aws:s3:::mybucket/${ldap:username}/*", "mybucket/alice-ldap/photo.jpg" => true; "ldap variable")]
    fn test_resource_is_match_substitutes_condition_variables(resource: &str, object: &str) -> bool {
        let resource: Resource = resource.try_into().unwrap();
        let conditions = HashMap::from([
            ("preferred_username".to_string(), vec!["alice".to_string()]),
            ("username".to_string(), vec!["alice-ldap".to_string()]),
        ]);

        pollster::block_on(resource.is_match(object, &conditions))
    }

    #[test]
    fn test_wildcard_resource_serialization_round_trip() {
        use crate::policy::resource::ResourceSet;

        let resource: Resource = serde_json::from_str(r#""*""#).expect("wildcard resource should parse");
        assert_eq!(serde_json::to_string(&resource).expect("resource should serialize"), r#""*""#);

        for json in [r#""*""#, r#"["*"]"#, r#"["*","*"]"#] {
            let set: ResourceSet = serde_json::from_str(json).expect("wildcard resource set should parse");
            assert_eq!(set.len(), 1, "duplicate wildcard resources should be removed");
            let serialized = serde_json::to_string(&set).expect("resource set should serialize");
            assert_eq!(serialized, r#"["*"]"#);
            let round_trip: ResourceSet = serde_json::from_str(&serialized).expect("resource set should parse again");
            assert_eq!(round_trip, set);
        }
    }

    #[test_case(""; "empty resource")]
    #[test_case("**"; "multiple wildcards")]
    #[test_case("*/*"; "unqualified path")]
    #[test_case(" *"; "leading whitespace")]
    #[test_case("arn:aws:unknown:::*"; "unknown service")]
    fn test_invalid_resource_is_rejected(resource: &str) {
        assert!(Resource::try_from(resource).is_err(), "invalid resource must not become a wildcard");
    }

    #[test_case("arn:aws:kms:::key/mykey" => true; "key id parses")]
    #[test_case("arn:aws:kms:::key/*" => true; "key wildcard parses")]
    #[test_case("arn:aws:kms:::key/app-key.v2" => true; "key id with dot parses")]
    #[test_case("arn:aws:kms:::alias/myalias" => true; "alias parses")]
    #[test_case("arn:aws:kms:::alias/aws/s3" => true; "nested alias parses")]
    #[test_case("arn:aws:kms:::*" => true; "bare star parses")]
    #[test_case("arn:aws:kms:::" => false; "empty suffix rejected")]
    #[test_case("arn:aws:kms:::key/" => false; "empty key id rejected")]
    #[test_case("arn:aws:kms:::alias/" => false; "empty alias name rejected")]
    #[test_case("arn:aws:kms:::mykey" => false; "missing resource type segment rejected")]
    #[test_case("arn:aws:kms:::key/a/b" => false; "separator in key id rejected")]
    #[test_case("arn:aws:kms:::key/a\\b" => false; "backslash in key id rejected")]
    #[test_case("arn:aws:kms:us-east-1:123456789012:key/mykey" => true; "standard aws key arn parses")]
    #[test_case("arn:aws:kms:us-east-1:123456789012:key/*" => true; "standard aws key wildcard arn parses")]
    #[test_case("arn:aws:kms:us-east-1:123456789012:alias/myalias" => true; "standard aws alias arn parses")]
    #[test_case("arn:aws:kms:us-east-1:123456789012:alias/aws/s3" => true; "standard aws nested alias arn parses")]
    #[test_case("arn:aws:kms:us-east-1:123456789012:*" => true; "standard aws bare star arn parses")]
    #[test_case("arn:aws:kms:us-east-1:123456789012:key/${aws:username}" => true; "standard aws key arn with policy variable parses")]
    #[test_case("arn:aws:kms:*:*:key/*" => true; "wildcard region and account parses")]
    #[test_case("arn:aws:kms:us-*:123456*:key/app-*" => true; "partial wildcard region and account parses")]
    #[test_case("arn:aws:kms:us-east-?:12345678901?:key/mykey" => true; "single char wildcard region and account parses")]
    #[test_case("arn:aws:kms::123456789012:key/mykey" => true; "empty region with account parses")]
    #[test_case("arn:aws:kms:us-east-1::key/mykey" => true; "region with empty account parses")]
    #[test_case("arn:aws-cn:kms:cn-north-1:123456789012:key/*" => true; "aws-cn partition parses")]
    #[test_case("arn:aws-cn:kms:::key/mykey" => true; "aws-cn shorthand parses")]
    #[test_case("arn:aws-us-gov:kms:us-gov-west-1:123456789012:key/*" => true; "aws-us-gov partition parses")]
    #[test_case("arn:aws-us-gov:kms:::alias/myalias" => true; "aws-us-gov shorthand parses")]
    #[test_case("arn:aws-iso:kms:us-iso-east-1:123456789012:key/*" => false; "unsupported partition rejected")]
    #[test_case("arn:custom:kms:us-east-1:123456789012:key/*" => false; "unknown partition rejected")]
    #[test_case("arn:*:kms:us-east-1:123456789012:key/*" => false; "wildcard partition rejected")]
    #[test_case("arn::kms:us-east-1:123456789012:key/*" => false; "empty partition rejected")]
    #[test_case("arn:aws:kms:us-east-1:key/mykey" => false; "missing account segment rejected")]
    #[test_case("arn:aws:kms:key/mykey" => false; "missing region and account segments rejected")]
    #[test_case("arn:aws:kms:us-east-1:123456789012:extra:key/mykey" => false; "extra segment before resource rejected")]
    #[test_case("arn:aws:kms:US-EAST-1:123456789012:key/mykey" => false; "uppercase region rejected")]
    #[test_case("arn:aws:kms:us_east_1:123456789012:key/mykey" => false; "underscore in region rejected")]
    #[test_case("arn:aws:kms:-us-east-1:123456789012:key/mykey" => false; "leading hyphen in region rejected")]
    #[test_case("arn:aws:kms:us-east-1-:123456789012:key/mykey" => false; "trailing hyphen in region rejected")]
    #[test_case("arn:aws:kms:us--east-1:123456789012:key/mykey" => false; "consecutive hyphens in region rejected")]
    #[test_case("arn:aws:kms:us/east:123456789012:key/mykey" => false; "slash in region rejected")]
    #[test_case("arn:aws:kms:us-east-1:notanaccount:key/mykey" => false; "alphabetic account rejected")]
    #[test_case("arn:aws:kms:us-east-1:123-456:key/mykey" => false; "hyphen in account rejected")]
    #[test_case("arn:aws:kms:us-east-1:123/456:key/mykey" => false; "slash in account rejected")]
    #[test_case("arn:aws:kms:us-east-1:${aws:PrincipalAccount}:key/mykey" => false; "variable in account rejected")]
    #[test_case("arn:aws:kms:us-east-1:123456789012:" => false; "standard arn empty suffix rejected")]
    #[test_case("arn:aws:kms:us-east-1:123456789012:key/" => false; "standard arn empty key id rejected")]
    #[test_case("arn:aws:kms:us-east-1:123456789012:alias/" => false; "standard arn empty alias rejected")]
    #[test_case("arn:aws:kms:us-east-1:123456789012:mykey" => false; "standard arn missing resource type rejected")]
    #[test_case("arn:aws:kms:us-east-1:123456789012:key/a/b" => false; "standard arn separator in key id rejected")]
    #[test_case("arn:aws:kms:us-east-1:123456789012:key/a\\b" => false; "standard arn backslash in key id rejected")]
    fn test_kms_resource_parse(resource: &str) -> bool {
        Resource::try_from(resource).is_ok()
    }

    #[test]
    fn test_kms_resource_serialization_round_trip() {
        for (raw, canonical) in [
            ("arn:aws:kms:::key/mykey", "arn:aws:kms:::key/mykey"),
            ("arn:aws:kms:::key/*", "arn:aws:kms:::key/*"),
            ("arn:aws:kms:::alias/myalias", "arn:aws:kms:::alias/myalias"),
            ("arn:aws:kms:::*", "arn:aws:kms:::*"),
            ("arn:aws:kms:us-east-1:123456789012:key/mykey", "arn:aws:kms:::key/mykey"),
            ("arn:aws:kms:us-east-1:123456789012:key/*", "arn:aws:kms:::key/*"),
            ("arn:aws:kms:*:*:key/*", "arn:aws:kms:::key/*"),
            ("arn:aws-cn:kms:cn-north-1:123456789012:alias/myalias", "arn:aws:kms:::alias/myalias"),
            ("arn:aws-us-gov:kms:us-gov-west-1:123456789012:*", "arn:aws:kms:::*"),
        ] {
            let resource = Resource::try_from(raw).expect("KMS resource should parse");
            assert!(resource.is_kms());

            let json = serde_json::to_string(&resource).expect("KMS resource should serialize");
            assert_eq!(
                json,
                format!("\"{canonical}\""),
                "serialization must emit the canonical KMS ARN for {raw}"
            );

            let round_trip: Resource = serde_json::from_str(&json).expect("serialized KMS resource should deserialize");
            assert_eq!(round_trip, resource);
        }
    }

    #[test]
    fn test_kms_resource_set_serialization_round_trip() {
        use crate::policy::resource::ResourceSet;

        let set: ResourceSet = serde_json::from_str(
            r#"["arn:aws:kms:::key/app-*","arn:aws:kms:us-east-1:123456789012:key/app-*","arn:aws-cn:kms:cn-north-1:123456789012:alias/myalias"]"#,
        )
        .expect("set should parse");
        assert_eq!(set.len(), 2, "equivalent shorthand and standard KMS ARNs should deduplicate");

        let json = serde_json::to_string(&set).expect("set should serialize");
        assert_eq!(json, r#"["arn:aws:kms:::key/app-*","arn:aws:kms:::alias/myalias"]"#);

        let round_trip: ResourceSet = serde_json::from_str(&json).expect("serialized set should deserialize");
        assert_eq!(round_trip, set);
    }
}
