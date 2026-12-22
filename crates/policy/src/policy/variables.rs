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

use async_trait::async_trait;
use moka::future::Cache;
use serde_json::Value;
use std::collections::HashMap;
use std::future::Future;
use std::time::Duration;
use time::OffsetDateTime;

/// Session claim marking a session that presented a verified second factor.
pub const MFA_VERIFIED_CLAIM: &str = "x-rustfs-mfa-verified";

/// Whether `claims` mark a RustFS session that presented a verified second factor.
///
/// OIDC and Keystone sessions carry provider-issued claims rather than a RustFS
/// enrollment, so a claim of the same name on one of those sessions does not count.
pub fn multi_factor_auth_present(claims: &HashMap<String, Value>) -> bool {
    if claims.get(MFA_VERIFIED_CLAIM) != Some(&Value::Bool(true)) {
        return false;
    }
    // Static service-account claims persist a copy of the creating session and are never a
    // live second-factor session, even when they carry the verified claim.
    if claims.contains_key("sa-policy") {
        return false;
    }
    // Only a temporary STS session (non-empty string parent plus an unexpired RFC 7519
    // NumericDate expiry) can carry a verified factor; long-term credentials, expired
    // sessions, or a bare spoofed claim evaluate to false.
    let has_parent = claims
        .get("parent")
        .and_then(Value::as_str)
        .is_some_and(|parent| !parent.is_empty());
    if !has_parent || !claims.get("exp").is_some_and(is_unexpired_numeric_date) {
        return false;
    }
    let is_oidc = claims.get("iss").and_then(Value::as_str) == Some("rustfs-oidc")
        && claims
            .get("oidc_provider")
            .and_then(Value::as_str)
            .is_some_and(|provider| !provider.is_empty())
        && claims
            .get("sub")
            .and_then(Value::as_str)
            .is_some_and(|subject| !subject.is_empty());
    let is_keystone = claims.get("auth_source").and_then(Value::as_str) == Some("keystone");
    !is_oidc && !is_keystone
}

/// Whether `value` is an RFC 7519 NumericDate (seconds since the Unix epoch, optionally
/// fractional) that has not yet expired. Booleans and numeric strings are not dates.
fn is_unexpired_numeric_date(value: &Value) -> bool {
    let Value::Number(number) = value else {
        return false;
    };
    let Some(expires_in) = number
        .as_f64()
        .filter(|seconds| seconds.is_finite())
        .and_then(time::Duration::checked_seconds_f64)
    else {
        return false;
    };
    expires_in > OffsetDateTime::now_utc() - OffsetDateTime::UNIX_EPOCH
}

/// Context information for variable resolution
#[derive(Debug, Clone, Default)]
pub struct VariableContext {
    pub is_https: bool,
    pub source_ip: Option<String>,
    pub account_id: Option<String>,
    pub region: Option<String>,
    pub username: Option<String>,
    pub claims: Option<HashMap<String, Value>>,
    pub conditions: HashMap<String, Vec<String>>,
    pub custom_variables: HashMap<String, String>,
}

impl VariableContext {
    pub fn new() -> Self {
        Self::default()
    }
}

pub struct VariableResolverCache {
    /// Moka cache storing resolved results
    cache: Cache<String, String>,
}

impl VariableResolverCache {
    pub fn new(capacity: usize, ttl_seconds: u64) -> Self {
        let cache = Cache::builder()
            .max_capacity(capacity as u64)
            .time_to_live(Duration::from_secs(ttl_seconds))
            .build();

        Self { cache }
    }

    pub async fn get(&self, key: &str) -> Option<String> {
        self.cache.get(key).await
    }

    pub async fn put(&self, key: String, value: String) {
        self.cache.insert(key, value).await;
    }

    pub async fn clear(&self) {
        self.cache.invalidate_all();
    }
}

/// Cached dynamic AWS variable resolver
pub struct CachedAwsVariableResolver {
    inner: VariableResolver,
    cache: VariableResolverCache,
}

impl CachedAwsVariableResolver {
    pub fn new(context: VariableContext) -> Self {
        Self {
            inner: VariableResolver::new(context),
            cache: VariableResolverCache::new(100, 300), // 100 entries, 5 minutes expiration
        }
    }

    pub fn is_dynamic(&self, variable_name: &str) -> bool {
        self.inner.is_dynamic(variable_name)
    }
}

#[async_trait]
impl PolicyVariableResolver for CachedAwsVariableResolver {
    async fn resolve(&self, variable_name: &str) -> Option<String> {
        if self.is_dynamic(variable_name) {
            return self.inner.resolve(variable_name).await;
        }

        if let Some(cached) = self.cache.get(variable_name).await {
            return Some(cached);
        }

        let value = self.inner.resolve(variable_name).await?;
        self.cache.put(variable_name.to_string(), value.clone()).await;
        Some(value)
    }

    async fn resolve_multiple(&self, variable_name: &str) -> Option<Vec<String>> {
        self.inner.resolve_multiple(variable_name).await
    }

    fn is_dynamic(&self, variable_name: &str) -> bool {
        self.inner.is_dynamic(variable_name)
    }
}

/// Policy variable resolver trait
#[async_trait]
pub trait PolicyVariableResolver: Sync {
    async fn resolve(&self, variable_name: &str) -> Option<String>;
    async fn resolve_multiple(&self, variable_name: &str) -> Option<Vec<String>> {
        self.resolve(variable_name).await.map(|s| vec![s])
    }
    fn is_dynamic(&self, variable_name: &str) -> bool;
}

/// AWS variable resolver
pub struct VariableResolver {
    context: VariableContext,
}

impl VariableResolver {
    pub fn new(context: VariableContext) -> Self {
        Self { context }
    }

    fn get_claim_as_strings(&self, claim_name: &str) -> Option<Vec<String>> {
        self.context
            .claims
            .as_ref()
            .and_then(|claims| claims.get(claim_name))
            .and_then(|value| match value {
                Value::String(s) => Some(vec![s.clone()]),
                Value::Array(arr) => Some(
                    arr.iter()
                        .filter_map(|item| match item {
                            Value::String(s) => Some(s.clone()),
                            Value::Number(n) => Some(n.to_string()),
                            Value::Bool(b) => Some(b.to_string()),
                            _ => None,
                        })
                        .collect(),
                ),
                Value::Number(n) => Some(vec![n.to_string()]),
                Value::Bool(b) => Some(vec![b.to_string()]),
                _ => None,
            })
    }

    fn resolve_username(&self) -> Option<String> {
        self.context.username.clone()
    }

    /// `parent` is the issuer-scoped identity RustFS authorizes and exposes through the
    /// `aws:userid` condition key. A raw federated `sub` is unique only within its issuer,
    /// so it must never shadow `parent`.
    fn resolve_userid_values(&self) -> Option<Vec<String>> {
        self.get_claim_as_strings("parent")
            .or_else(|| self.get_claim_as_strings("sub"))
    }

    fn resolve_userid(&self) -> Option<String> {
        self.resolve_userid_values().and_then(|mut vec| vec.pop())
    }

    fn resolve_principal_type(&self) -> String {
        if let Some(claims) = &self.context.claims {
            if claims.contains_key("roleArn") {
                return "AssumedRole".to_string();
            }

            if claims.contains_key("parent") && claims.contains_key("sa-policy") {
                return "ServiceAccount".to_string();
            }
        }

        "User".to_string()
    }

    fn resolve_secure_transport(&self) -> String {
        if self.context.is_https { "true" } else { "false" }.to_string()
    }

    fn resolve_multi_factor_auth_present(&self) -> String {
        if let Some(values) = self.context.conditions.get("MultiFactorAuthPresent") {
            return (values.first().map(String::as_str) == Some("true")).to_string();
        }
        self.context
            .claims
            .as_ref()
            .is_some_and(multi_factor_auth_present)
            .to_string()
    }

    fn resolve_current_time(&self) -> String {
        let now = OffsetDateTime::now_utc();
        now.format(&time::format_description::well_known::Rfc3339)
            .unwrap_or_else(|_| now.to_string())
    }

    fn resolve_epoch_time(&self) -> String {
        OffsetDateTime::now_utc().unix_timestamp().to_string()
    }

    fn resolve_account_id(&self) -> Option<String> {
        self.context.account_id.clone()
    }

    fn resolve_region(&self) -> Option<String> {
        self.context.region.clone()
    }

    fn resolve_source_ip(&self) -> Option<String> {
        self.context.source_ip.clone()
    }

    fn resolve_custom_variable(&self, variable_name: &str) -> Option<String> {
        let custom_key = variable_name.strip_prefix("custom:")?;
        self.context.custom_variables.get(custom_key).cloned()
    }
}

#[async_trait]
impl PolicyVariableResolver for VariableResolver {
    async fn resolve(&self, variable_name: &str) -> Option<String> {
        match variable_name {
            "aws:username" => self.resolve_username(),
            "aws:userid" => self.resolve_userid(),
            "aws:PrincipalType" => Some(self.resolve_principal_type()),
            "aws:SecureTransport" => Some(self.resolve_secure_transport()),
            "aws:MultiFactorAuthPresent" => Some(self.resolve_multi_factor_auth_present()),
            "aws:CurrentTime" => Some(self.resolve_current_time()),
            "aws:EpochTime" => Some(self.resolve_epoch_time()),
            "aws:AccountId" => self.resolve_account_id(),
            "aws:Region" => self.resolve_region(),
            "aws:SourceIp" => self.resolve_source_ip(),
            _ => {
                // Handle custom:* variables
                if variable_name.starts_with("custom:") {
                    self.resolve_custom_variable(variable_name)
                } else {
                    None
                }
            }
        }
    }

    async fn resolve_multiple(&self, variable_name: &str) -> Option<Vec<String>> {
        match variable_name {
            "aws:username" => self.resolve_username().map(|s| vec![s]),

            "aws:userid" => self.resolve_userid_values(),

            _ => self.resolve(variable_name).await.map(|s| vec![s]),
        }
    }

    fn is_dynamic(&self, variable_name: &str) -> bool {
        matches!(variable_name, "aws:CurrentTime" | "aws:EpochTime")
    }
}

pub async fn resolve_aws_variables(pattern: &str, resolver: &dyn PolicyVariableResolver) -> Vec<String> {
    resolve_aws_variables_with_depth(pattern, resolver, 0).await
}

async fn resolve_aws_variables_with_depth(pattern: &str, resolver: &dyn PolicyVariableResolver, depth: usize) -> Vec<String> {
    if depth >= 10 {
        return vec![pattern.to_string()];
    }
    // Values from credentials and claims are data, not policy source. Expanding
    // substituted placeholders again allows attacker-controlled exponential growth.
    let mut results = resolve_single_pass(pattern, resolver, depth).await;
    let mut seen = std::collections::HashSet::new();
    results.retain(|result| seen.insert(result.clone()));
    results
}

// Need to box the future to avoid infinite size due to recursion
fn resolve_aws_variables_boxed<'a>(
    pattern: &'a str,
    resolver: &'a dyn PolicyVariableResolver,
    depth: usize,
) -> std::pin::Pin<Box<dyn Future<Output = Vec<String>> + Send + 'a>> {
    Box::pin(resolve_aws_variables_with_depth(pattern, resolver, depth))
}

/// Single pass resolution of variables in a string
async fn resolve_single_pass(pattern: &str, resolver: &dyn PolicyVariableResolver, depth: usize) -> Vec<String> {
    // Find all ${...} format variables
    let mut results = vec![(pattern.to_string(), 0)];

    // Process each result string
    let mut i = 0;
    while i < results.len() {
        let mut start = results[i].1;
        let mut modified = false;

        // Find variables in current string
        while let Some(pos) = results[i].0[start..].find("${") {
            let actual_pos = start + pos;

            // Find the matching closing brace, taking into account nested braces
            let mut brace_count = 1;
            let mut end_pos = actual_pos + 2; // Start after "${"

            let bytes = results[i].0.as_bytes();
            while end_pos < bytes.len() && brace_count > 0 {
                match bytes[end_pos] {
                    b'{' => brace_count += 1,
                    b'}' => brace_count -= 1,
                    _ => {}
                }
                if brace_count > 0 {
                    end_pos += 1;
                }
            }

            if brace_count == 0 {
                let var_name = &results[i].0[actual_pos + 2..end_pos];

                // Check if this is a nested variable (contains ${...} inside)
                if var_name.contains("${") {
                    // For nested variables like ${${a}-${b}}, we need to resolve the inner variables first
                    // Then use the resolved result as a new variable to resolve
                    let resolved_inner = resolve_aws_variables_boxed(var_name, resolver, depth + 1).await;
                    if resolved_inner.len() == 1 && resolved_inner[0] == var_name {
                        start = end_pos + 1;
                        continue;
                    }
                    let mut new_results = Vec::new();

                    for resolved_var_name in resolved_inner {
                        let prefix = &results[i].0[..actual_pos];
                        let suffix = &results[i].0[end_pos + 1..];
                        new_results.push((format!("{prefix}{resolved_var_name}{suffix}"), actual_pos + resolved_var_name.len()));
                    }

                    if !new_results.is_empty() {
                        // Update result set
                        results.splice(i..i + 1, new_results);
                        modified = true;
                        break;
                    } else {
                        // If we couldn't resolve the nested variable, keep the original
                        start = end_pos + 1;
                    }
                } else {
                    // Regular variable resolution
                    if let Some(values) = resolver.resolve_multiple(var_name).await {
                        if !values.is_empty() {
                            // If there are multiple values, create a new result for each value
                            let mut new_results = Vec::new();
                            let prefix = &results[i].0[..actual_pos];
                            let suffix = &results[i].0[end_pos + 1..];

                            for value in values {
                                // Resume after the substitution; generated placeholders
                                // are literal data and must never be expanded.
                                new_results.push((format!("{prefix}{value}{suffix}"), actual_pos + value.len()));
                            }

                            results.splice(i..i + 1, new_results);
                            modified = true;
                            break;
                        } else {
                            // Variable resolved to empty, just remove the variable placeholder
                            let mut new_results = Vec::new();
                            let prefix = &results[i].0[..actual_pos];
                            let suffix = &results[i].0[end_pos + 1..];
                            new_results.push((format!("{prefix}{suffix}"), actual_pos));

                            results.splice(i..i + 1, new_results);
                            modified = true;
                            break;
                        }
                    } else {
                        // Variable not found, skip
                        start = end_pos + 1;
                    }
                }
            } else {
                // No matching closing brace found, break loop
                break;
            }
        }

        if !modified {
            i += 1;
        }
    }

    results.into_iter().map(|(value, _)| value).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::{MFA_VERIFIED_CLAIM, multi_factor_auth_present};

    struct CycleResolver {
        calls: AtomicUsize,
    }

    #[async_trait]
    impl PolicyVariableResolver for CycleResolver {
        async fn resolve(&self, name: &str) -> Option<String> {
            // Make the vulnerable implementation terminate so a regression
            // reports an assertion failure instead of hanging the test runner.
            if self.calls.fetch_add(1, Ordering::Relaxed) >= 100 {
                return None;
            }
            match name {
                "aws:AccountId" => Some("$$".to_string()),
                "aws:username" => Some("{aws:AccountId}{aws:username}".to_string()),
                _ => None,
            }
        }

        fn is_dynamic(&self, _: &str) -> bool {
            false
        }
    }

    #[tokio::test]
    async fn generated_policy_variable_cycles_are_bounded() {
        let resolver = CycleResolver {
            calls: AtomicUsize::new(0),
        };
        let result = resolve_aws_variables("${aws:AccountId}{aws:username}", &resolver).await;
        assert_eq!(resolver.calls.load(Ordering::Relaxed), 1);
        assert_eq!(result, vec!["$${aws:username}".to_string()]);
    }

    #[tokio::test]
    async fn substituted_account_id_placeholders_are_literal() {
        let account = "${aws:AccountId}".repeat(2);
        let resolver = VariableResolver::new(VariableContext {
            account_id: Some(account.clone()),
            username: Some("alice".to_string()),
            ..Default::default()
        });
        let result = resolve_aws_variables("prefix/${aws:AccountId}/${aws:username}", &resolver).await;
        assert_eq!(result, vec![format!("prefix/{account}/alice")]);
    }

    #[tokio::test]
    async fn a_single_pass_resolves_all_original_variables() {
        let mut context = VariableContext::new();
        context.username = Some("alice".to_string());
        let resolver = VariableResolver::new(context);
        let pattern = "${aws:username}".repeat(20);
        assert_eq!(resolve_single_pass(&pattern, &resolver, 0).await, vec!["alice".repeat(20)]);
    }

    #[tokio::test]
    async fn nested_policy_variables_have_a_depth_limit() {
        let resolver = CycleResolver {
            calls: AtomicUsize::new(0),
        };
        let pattern = format!("{}aws:username{}", "${".repeat(100), "}".repeat(100));
        let result = resolve_aws_variables(&pattern, &resolver).await;
        assert_eq!(result.len(), 1);
        assert!(result[0].contains("${"));
        assert!(resolver.calls.load(Ordering::Relaxed) <= 10);
    }

    #[tokio::test]
    async fn test_resolve_aws_variables_with_username() {
        let mut context = VariableContext::new();
        context.username = Some("testuser".to_string());

        let resolver = VariableResolver::new(context);
        let result = resolve_aws_variables("${aws:username}-bucket", &resolver).await;
        assert_eq!(result, vec!["testuser-bucket".to_string()]);
    }

    #[tokio::test]
    async fn test_resolve_aws_variables_with_userid() {
        let mut claims = HashMap::new();
        claims.insert("sub".to_string(), Value::String("AIDACKCEVSQ6C2EXAMPLE".to_string()));

        let mut context = VariableContext::new();
        context.claims = Some(claims);

        let resolver = VariableResolver::new(context);
        let result = resolve_aws_variables("${aws:userid}-bucket", &resolver).await;
        assert_eq!(result, vec!["AIDACKCEVSQ6C2EXAMPLE-bucket".to_string()]);
    }

    #[tokio::test]
    async fn test_resolve_aws_variables_userid_prefers_parent_over_sub() {
        let mut claims = HashMap::new();
        claims.insert("sub".to_string(), Value::String("1001".to_string()));
        claims.insert("parent".to_string(), Value::String("issuer-scoped-parent".to_string()));

        let mut context = VariableContext::new();
        context.claims = Some(claims);

        let resolver = VariableResolver::new(context.clone());
        assert_eq!(resolver.resolve("aws:userid").await, Some("issuer-scoped-parent".to_string()));
        assert_eq!(
            resolver.resolve_multiple("aws:userid").await,
            Some(vec!["issuer-scoped-parent".to_string()])
        );
        let result = resolve_aws_variables("homes/${aws:userid}/*", &resolver).await;
        assert_eq!(result, vec!["homes/issuer-scoped-parent/*".to_string()]);

        let cached = CachedAwsVariableResolver::new(context);
        assert_eq!(cached.resolve("aws:userid").await, Some("issuer-scoped-parent".to_string()));
        assert_eq!(
            resolve_aws_variables("homes/${aws:userid}/*", &cached).await,
            vec!["homes/issuer-scoped-parent/*".to_string()]
        );
    }

    #[test]
    fn multi_factor_auth_present_requires_verified_claim_on_rustfs_session() {
        let claims_of = |pairs: &[(&str, Value)]| {
            pairs
                .iter()
                .map(|(name, value)| ((*name).to_owned(), value.clone()))
                .collect::<HashMap<String, Value>>()
        };
        let verified_session = |extra: &[(&str, Value)]| {
            let mut claims = claims_of(&[
                ("parent", Value::String("parent-user".into())),
                ("exp", Value::Number(4_102_444_800u64.into())),
                (MFA_VERIFIED_CLAIM, Value::Bool(true)),
            ]);
            for (name, value) in extra {
                claims.insert((*name).to_owned(), value.clone());
            }
            claims
        };

        assert!(multi_factor_auth_present(&verified_session(&[])));
        assert!(!multi_factor_auth_present(&claims_of(&[])));
        assert!(!multi_factor_auth_present(&claims_of(&[(
            MFA_VERIFIED_CLAIM,
            Value::String("true".into())
        )])));
        assert!(
            !multi_factor_auth_present(&claims_of(&[(MFA_VERIFIED_CLAIM, Value::Bool(true))])),
            "a bare verified claim without temporary session claims must not count"
        );
        assert!(
            !multi_factor_auth_present(&verified_session(&[("sa-policy", Value::String("inherited-policy".into()))])),
            "a static service account copied from an MFA session never evaluates as MFA"
        );
        assert!(!multi_factor_auth_present(&verified_session(&[
            ("iss", Value::String("rustfs-oidc".into())),
            ("oidc_provider", Value::String("provider".into())),
            ("sub", Value::String("subject".into())),
        ])));
        assert!(!multi_factor_auth_present(&verified_session(&[(
            "auth_source",
            Value::String("keystone".into())
        )])));
    }

    #[test]
    fn multi_factor_auth_present_rejects_expired_and_malformed_session_claims() {
        let claims_of = |pairs: &[(&str, Value)]| {
            pairs
                .iter()
                .map(|(name, value)| ((*name).to_owned(), value.clone()))
                .collect::<HashMap<String, Value>>()
        };
        let verified_session = |extra: &[(&str, Value)]| {
            let mut claims = claims_of(&[
                ("parent", Value::String("parent-user".into())),
                ("exp", Value::Number(4_102_444_800u64.into())),
                (MFA_VERIFIED_CLAIM, Value::Bool(true)),
            ]);
            for (name, value) in extra {
                claims.insert((*name).to_owned(), value.clone());
            }
            claims
        };
        let numeric = |seconds: f64| Value::Number(serde_json::Number::from_f64(seconds).expect("finite numeric date"));

        assert!(
            !multi_factor_auth_present(&verified_session(&[("parent", Value::String(String::new()))])),
            "an empty parent claim is not a temporary session"
        );
        for parent in [
            Value::Null,
            Value::Bool(true),
            Value::Number(42.into()),
            Value::Array(vec![Value::String("parent-user".into())]),
        ] {
            assert!(
                !multi_factor_auth_present(&verified_session(&[("parent", parent.clone())])),
                "non-string parent claim {parent:?} must not qualify"
            );
        }
        assert!(
            !multi_factor_auth_present(&verified_session(&[("exp", Value::Number(1u64.into()))])),
            "an expired integer NumericDate must not qualify"
        );
        assert!(
            !multi_factor_auth_present(&verified_session(&[("exp", numeric(1.5))])),
            "an expired fractional NumericDate must not qualify"
        );
        assert!(
            !multi_factor_auth_present(&verified_session(&[("exp", Value::Bool(true))])),
            "a boolean exp is not a NumericDate, even though true is sometimes treated as 1"
        );
        for exp in [
            Value::String("4102444800".into()),
            Value::Null,
            Value::Array(vec![Value::Number(4_102_444_800u64.into())]),
        ] {
            assert!(
                !multi_factor_auth_present(&verified_session(&[("exp", exp.clone())])),
                "malformed exp claim {exp:?} must not qualify"
            );
        }
        assert!(
            multi_factor_auth_present(&verified_session(&[("exp", numeric(4_102_444_800.5))])),
            "a future fractional RFC 7519 NumericDate exp must qualify"
        );
    }

    #[tokio::test]
    async fn resolve_multi_factor_auth_present_normalizes_condition_values() {
        let claims = HashMap::from([
            ("parent".to_string(), Value::String("parent-user".to_string())),
            ("exp".to_string(), Value::Number(4_102_444_800u64.into())),
            (MFA_VERIFIED_CLAIM.to_string(), Value::Bool(true)),
        ]);
        let resolver_with = |conditions: Option<Vec<&str>>, claims: Option<HashMap<String, Value>>| {
            let mut context = VariableContext {
                claims,
                ..Default::default()
            };
            if let Some(values) = conditions {
                context
                    .conditions
                    .insert("MultiFactorAuthPresent".to_string(), values.into_iter().map(str::to_owned).collect());
            }
            VariableResolver::new(context)
        };

        for (values, expected) in [
            (vec![], "false"),
            (vec!["true"], "true"),
            (vec!["false"], "false"),
            (vec!["TRUE"], "false"),
            (vec![""], "false"),
            (vec!["invalid"], "false"),
            (vec!["true", "false"], "true"),
            (vec!["false", "true"], "false"),
        ] {
            let resolver = resolver_with(Some(values.clone()), Some(claims.clone()));
            assert_eq!(
                resolver.resolve("aws:MultiFactorAuthPresent").await,
                Some(expected.to_string()),
                "condition values {values:?} must normalize canonically"
            );
        }

        let resolver = resolver_with(Some(vec![]), Some(claims.clone()));
        assert_eq!(
            resolver.resolve("aws:MultiFactorAuthPresent").await,
            Some("false".to_string()),
            "an explicit empty condition slice must not fall back to verified claims"
        );

        let resolver = resolver_with(None, Some(claims.clone()));
        assert_eq!(
            resolver.resolve("aws:MultiFactorAuthPresent").await,
            Some("true".to_string()),
            "an absent condition key falls back to validated session claims"
        );

        let mut expired = claims.clone();
        expired.insert("exp".to_string(), Value::Number(1u64.into()));
        let resolver = resolver_with(None, Some(expired));
        assert_eq!(
            resolver.resolve("aws:MultiFactorAuthPresent").await,
            Some("false".to_string()),
            "fallback must reject an expired session claim"
        );

        let mut malformed_parent = claims;
        malformed_parent.insert("parent".to_string(), Value::Number(42.into()));
        let resolver = resolver_with(None, Some(malformed_parent));
        assert_eq!(
            resolver.resolve("aws:MultiFactorAuthPresent").await,
            Some("false".to_string()),
            "fallback must reject a non-string parent claim"
        );
    }

    #[tokio::test]
    async fn test_resolve_aws_variables_with_multi_factor_auth_present() {
        let mut claims = HashMap::new();
        claims.insert("parent".to_string(), Value::String("parent-user".to_string()));
        claims.insert("exp".to_string(), Value::Number(4_102_444_800u64.into()));
        claims.insert(MFA_VERIFIED_CLAIM.to_string(), Value::Bool(true));
        let resolver = VariableResolver::new(VariableContext {
            claims: Some(claims.clone()),
            ..Default::default()
        });
        assert_eq!(resolver.resolve("aws:MultiFactorAuthPresent").await, Some("true".to_string()));

        let mut context = VariableContext {
            claims: Some(claims),
            ..Default::default()
        };
        context
            .conditions
            .insert("MultiFactorAuthPresent".to_string(), vec!["false".to_string()]);
        let resolver = VariableResolver::new(context);
        assert_eq!(resolver.resolve("aws:MultiFactorAuthPresent").await, Some("false".to_string()));
    }

    #[tokio::test]
    async fn test_resolve_aws_variables_with_multiple_variables() {
        let mut claims = HashMap::new();
        claims.insert("sub".to_string(), Value::String("AIDACKCEVSQ6C2EXAMPLE".to_string()));

        let mut context = VariableContext::new();
        context.claims = Some(claims);
        context.username = Some("testuser".to_string());

        let resolver = VariableResolver::new(context);
        let result = resolve_aws_variables("${aws:username}-${aws:userid}-bucket", &resolver).await;
        assert_eq!(result, vec!["testuser-AIDACKCEVSQ6C2EXAMPLE-bucket".to_string()]);
    }

    #[tokio::test]
    async fn test_resolve_aws_variables_no_variables() {
        let context = VariableContext::new();
        let resolver = VariableResolver::new(context);

        let result = resolve_aws_variables("test-bucket", &resolver).await;
        assert_eq!(result, vec!["test-bucket".to_string()]);
    }

    #[tokio::test]
    async fn test_resolve_aws_variables_with_unicode_prefix() {
        let mut context = VariableContext::new();
        context.username = Some("alice".to_string());
        let resolver = VariableResolver::new(context);

        let result = resolve_aws_variables("中文${aws:username}", &resolver).await;
        assert_eq!(result, vec!["中文alice".to_string()]);
    }

    #[tokio::test]
    async fn test_cached_aws_variable_resolver_dynamic_variables() {
        let context = VariableContext::new();

        let cached_resolver = CachedAwsVariableResolver::new(context);

        // Dynamic variables should not be cached
        let result1 = resolve_aws_variables("${aws:EpochTime}-bucket", &cached_resolver).await;

        // Add a delay of 1 second to ensure different timestamps
        tokio::time::sleep(Duration::from_secs(1)).await;

        let result2 = resolve_aws_variables("${aws:EpochTime}-bucket", &cached_resolver).await;

        // Both results should be different (different timestamps)
        assert_ne!(result1, result2);
    }
}
