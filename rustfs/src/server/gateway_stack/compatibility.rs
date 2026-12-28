// Copyright 2026 RustFS Team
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

//! Independently retire legacy S3 wire behavior after the affected clients have migrated.

use super::GatewayAssemblyError;
use rustfs_config::ENV_RUSTFS_S3_STRICT_CHECKS;
use rustfs_gateway::sig::{PayloadMode, RawQuery, SigLocation, TrailerSet, VerifiedScope};
use rustfs_gateway::{
    AuthSchemeRef, HostResolver, LegacyRustfsVirtualHosts, RequestContext, RequestContextView, RustfsStrictCheck,
};
use rustfs_gateway_http::HeaderView;
use std::sync::Arc;

pub(in crate::server) fn checks() -> Result<Vec<RustfsStrictCheck>, GatewayAssemblyError> {
    match std::env::var(ENV_RUSTFS_S3_STRICT_CHECKS) {
        Ok(value) => parse(&value),
        Err(std::env::VarError::NotPresent) => Ok(Vec::new()),
        Err(std::env::VarError::NotUnicode(_)) => Err(GatewayAssemblyError::StrictChecks),
    }
}

fn parse(value: &str) -> Result<Vec<RustfsStrictCheck>, GatewayAssemblyError> {
    if value.trim().is_empty() {
        return Ok(Vec::new());
    }
    let mut checks = Vec::new();
    for name in value.split(',').map(str::trim) {
        let check = match name {
            "payload-sha256" => RustfsStrictCheck::PayloadSha256,
            "catalog-service" => RustfsStrictCheck::CatalogService,
            "region" => RustfsStrictCheck::Region,
            "paths" => RustfsStrictCheck::Paths,
            _ => return Err(GatewayAssemblyError::StrictChecks),
        };
        if !checks.contains(&check) {
            checks.push(check);
        }
    }
    Ok(checks)
}

pub(in crate::server) fn hosts(
    domains: &[String],
    checks: &[RustfsStrictCheck],
) -> Result<Arc<dyn HostResolver>, GatewayAssemblyError> {
    let resolver = LegacyRustfsVirtualHosts::new(domains).map_err(GatewayAssemblyError::ServerDomains)?;
    Ok(Arc::new(if checks.contains(&RustfsStrictCheck::Paths) {
        resolver.configured_domains_only()
    } else {
        resolver
    }))
}

const METRIC: &str = "rustfs_s3_legacy_signing_total";

pub(super) fn init_metrics() {
    metrics::describe_counter!(METRIC, "Verified requests using a legacy S3 signing exception");
}

/// Count only verified requests reaching authorization. Keep credentials, resource names and
/// client-provided strings out of the label set. One request can depend on several exceptions.
pub(in crate::server) fn observe(context: &RequestContext<'_>, catalog_path: Option<&str>) {
    let (Some(scope), Some(headers)) = (context.verified_scope(), context.headers()) else {
        return;
    };
    let location = match context.auth_scheme() {
        AuthSchemeRef::SigV4Header => SigLocation::Header,
        AuthSchemeRef::SigV4Presigned => SigLocation::Query,
        AuthSchemeRef::PostPolicy => SigLocation::FormField,
        _ => return,
    };
    record(scope, location, headers, context.raw_query().unwrap_or_default(), catalog_path);
}

/// Native admin reads, including Iceberg config, bypass the control-plane authorizer.
pub(super) fn observe_native(context: &RequestContextView) {
    if let (Some(scope), Some(principal)) = (context.verified_scope(), context.principal()) {
        record(
            scope,
            principal.scheme().location(),
            context.headers(),
            context.raw_query(),
            Some(context.raw_path()),
        );
    }
}

fn record(scope: &VerifiedScope, location: SigLocation, headers: HeaderView<'_>, query: &str, catalog_path: Option<&str>) {
    if scope.region().is_empty() {
        let kind = match location {
            SigLocation::Header => "empty_region_header",
            SigLocation::Query => "empty_region_query",
            SigLocation::FormField => "empty_region_form",
            _ => return,
        };
        metrics::counter!(METRIC, "kind" => kind).increment(1);
    }
    if let Some(path) = catalog_path
        && scope.service() == "s3"
        && let Some(&prefix) = rustfs_gateway_dialect_rustfs_admin::TABLE_CATALOG_PREFIXES
            .iter()
            .find(|prefix| {
                path.strip_prefix(**prefix)
                    .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
            })
    {
        metrics::counter!(METRIC, "kind" => "catalog_s3", "prefix" => prefix).increment(1);
    }
    if uses_base64(headers, query, location) {
        metrics::counter!(METRIC, "kind" => "base64_payload").increment(1);
    }
}

fn uses_base64(headers: HeaderView<'_>, query: &str, location: SigLocation) -> bool {
    const NAME: &str = "x-amz-content-sha256";
    let base64 = |value: &str| {
        value.len() == 44 && matches!(PayloadMode::parse(value, TrailerSet::None), Ok(PayloadMode::Base64Sha256(_)))
    };
    if let Some(hash) = headers.get_str(&http::HeaderName::from_static(NAME)) {
        return base64(hash);
    }
    // Match the Gateway query decoder. A literal plus is encoded as %2B.
    location == SigLocation::Query
        && query
            .split('&')
            .map(|field| field.split_once('=').map_or(field, |(name, _)| name))
            .filter(|name| name.len() >= NAME.len())
            .filter_map(|name| percent_encoding::percent_decode_str(name).decode_utf8().ok())
            .find(|name| name.eq_ignore_ascii_case(NAME))
            .and_then(|name| RawQuery::new(query).decoded_value(&name).ok().flatten())
            .is_some_and(|value| base64(&value))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_checks_default_to_compatibility_and_retire_independently() {
        assert!(parse("").unwrap().is_empty());
        for (name, expected) in [
            ("region", RustfsStrictCheck::Region),
            ("payload-sha256", RustfsStrictCheck::PayloadSha256),
            ("catalog-service", RustfsStrictCheck::CatalogService),
            ("paths", RustfsStrictCheck::Paths),
        ] {
            assert_eq!(parse(name).unwrap(), [expected]);
        }
        assert_eq!(
            parse("paths, region,paths").unwrap(),
            [RustfsStrictCheck::Paths, RustfsStrictCheck::Region]
        );
        for typo in ["region,", "all", "paths,,region", "regions"] {
            assert!(matches!(parse(typo), Err(GatewayAssemblyError::StrictChecks)));
        }
    }

    #[test]
    fn payload_metric_decodes_only_the_selected_query_field() {
        let mut headers = http::HeaderMap::new();
        let value = "+AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
        let name = "X-Amz-Content-Sha256";
        let escaped = value.replace('+', "%2B");
        let encoded = format!("other=a%2Bb&%58-Amz-Content-Sha256={escaped}");
        let query = |raw: &str| uses_base64(HeaderView::new(&headers), raw, SigLocation::Query);
        assert!(query(&encoded));
        assert!(!query(&format!("{name}={value}")));
        assert!(!query(&format!("{name}={}", value.replace('+', "%20"))));
        assert!(!query(&format!("other={name}={escaped}")));
        assert!(!query(&format!("%2558-Amz-Content-Sha256={escaped}")));
        assert!(!query(&format!("{encoded}&{name}={escaped}")));
        assert!(!query(&format!("{name}&{encoded}")));
        headers.insert("x-amz-content-sha256", "UNSIGNED-PAYLOAD".parse().unwrap());
        assert!(!uses_base64(HeaderView::new(&headers), &encoded, SigLocation::Query));
    }

    #[test]
    fn only_concrete_legacy_payloads_are_counted() {
        let mut headers = http::HeaderMap::new();
        let value = "+AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
        let query = format!("X-Amz-Content-Sha256={}", value.replace('+', "%2B"));
        assert!(uses_base64(HeaderView::new(&headers), &query, SigLocation::Query));
        assert!(!uses_base64(HeaderView::new(&headers), &query, SigLocation::Header));
        headers.insert("x-amz-checksum-sha256", value.parse().unwrap());
        assert!(!uses_base64(HeaderView::new(&headers), "", SigLocation::Header));
        headers.insert("x-amz-content-sha256", value.parse().unwrap());
        assert!(uses_base64(HeaderView::new(&headers), "", SigLocation::Header));
    }
}
