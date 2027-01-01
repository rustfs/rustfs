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

//! Cloud provider metadata fetching
//!
//! This module contains implementations for fetching metadata
//! from various cloud providers.

// Expand at the provider so tracing keeps its module filter and call site.
macro_rules! read_metadata {
    ($request:expr, path = $path:ident, provider = $provider:literal, label = $label:literal $(,)?) => {{
        tracing::debug!(
            event = "trusted_proxies.cloud_metadata",
            component = "trusted_proxies",
            subsystem = concat!($provider, "_metadata"),
            provider = $provider,
            operation = "metadata_request",
            path = %$path,
            "trusted proxy cloud metadata request started"
        );

        match $request.send().await {
            Ok(response) => {
                if response.status().is_success() {
                    let text = response
                        .text()
                        .await
                        .map_err(|e| crate::AppError::cloud(format!(concat!("Failed to read ", $label, " metadata response: {}"), e)))?;
                    Ok(text)
                } else {
                    tracing::debug!(
                        event = "trusted_proxies.cloud_metadata",
                        component = "trusted_proxies",
                        subsystem = concat!($provider, "_metadata"),
                        provider = $provider,
                        operation = "metadata_request",
                        path = %$path,
                        result = "http_error",
                        status = %response.status(),
                        "trusted proxy cloud metadata request failed"
                    );
                    Err(crate::AppError::cloud(format!(concat!($label, " metadata API returned status: {}"), response.status())))
                }
            }
            Err(e) => {
                tracing::debug!(
                    event = "trusted_proxies.cloud_metadata",
                    component = "trusted_proxies",
                    subsystem = concat!($provider, "_metadata"),
                    provider = $provider,
                    operation = "metadata_request",
                    path = %$path,
                    result = "request_failed",
                    error = %e,
                    "trusted proxy cloud metadata request failed"
                );
                Err(crate::AppError::cloud(format!(concat!($label, " metadata request failed: {}"), e)))
            }
        }
    }};
}

// The providers agree on the HTTP lifecycle but handle bad statuses and transport errors separately.
macro_rules! download_public_ranges {
    (
        $client:expr, $url:ident, provider = $provider:literal, label = $label:literal,
        http_error = $http_error:expr, request_error = $request_error:expr,
        |$ranges:ident: $schema:ty| $decode:block $(,)?
    ) => {{
        tracing::debug!(
            event = "trusted_proxies.cloud_metadata",
            component = "trusted_proxies",
            subsystem = concat!($provider, "_metadata"),
            provider = $provider,
            operation = "public_ip_ranges",
            source = %$url,
            "trusted proxy cloud metadata request started"
        );

        match $client.get($url).timeout(std::time::Duration::from_secs(10)).send().await {
            Ok(response) => {
                if response.status().is_success() {
                    let $ranges: $schema = response
                        .json()
                        .await
                        .map_err(|e| crate::AppError::cloud(format!(concat!("Failed to parse ", $label, " IP ranges JSON: {}"), e)))?;

                    let networks = $decode;

                    tracing::info!(
                        event = "trusted_proxies.cloud_metadata",
                        component = "trusted_proxies",
                        subsystem = concat!($provider, "_metadata"),
                        provider = $provider,
                        operation = "public_ip_ranges",
                        source = "api",
                        result = "loaded",
                        range_count = networks.len(),
                        "trusted proxy cloud metadata loaded"
                    );
                    Ok(networks)
                } else {
                    tracing::debug!(
                        event = "trusted_proxies.cloud_metadata",
                        component = "trusted_proxies",
                        subsystem = concat!($provider, "_metadata"),
                        provider = $provider,
                        operation = "public_ip_ranges",
                        source = %$url,
                        result = "http_error",
                        status = %response.status(),
                        "trusted proxy cloud metadata request failed"
                    );
                    $http_error
                }
            }
            Err(e) => {
                tracing::debug!(
                    event = "trusted_proxies.cloud_metadata",
                    component = "trusted_proxies",
                    subsystem = concat!($provider, "_metadata"),
                    provider = $provider,
                    operation = "public_ip_ranges",
                    source = %$url,
                    result = "request_failed",
                    error = %e,
                    "trusted proxy cloud metadata request failed"
                );
                $request_error
            }
        }
    }};
}

// Each provider owns the exact ranges, their order and its error label.
macro_rules! parse_default_ranges {
    ($ranges:expr, provider = $provider:literal, operation = $operation:literal, label = $label:literal) => {{
        let networks: Result<Vec<_>, _> = $ranges.into_iter().map(ipnetwork::IpNetwork::from_str).collect();

        match networks {
            Ok(networks) => {
                tracing::debug!(
                    event = "trusted_proxies.cloud_metadata",
                    component = "trusted_proxies",
                    subsystem = concat!($provider, "_metadata"),
                    provider = $provider,
                    operation = $operation,
                    result = "fallback",
                    source = "default_ranges",
                    range_count = networks.len(),
                    "trusted proxy cloud metadata fallback applied"
                );
                Ok(networks)
            }
            Err(e) => Err(crate::AppError::cloud(format!(
                concat!("Failed to parse default ", $label, " ranges: {}"),
                e
            ))),
        }
    }};
}

mod aws;
mod azure;
mod gcp;

pub use aws::*;
pub use azure::*;
pub use gcp::*;

/// Build the metadata HTTP client without panicking when the host has no
/// system CA bundle (issue #6734).
///
/// `reqwest::Client::new()` panics when the TLS backend cannot load any
/// system trust root, which is exactly the state of a minimal container
/// image. Cloud metadata endpoints are plain HTTP link-local addresses, so a
/// client with an explicit empty trust store is fully functional here; TLS
/// requests through it fail closed at the handshake.
pub(crate) fn metadata_http_client(timeout: std::time::Duration) -> reqwest::Client {
    reqwest::Client::builder().timeout(timeout).build().unwrap_or_else(|error| {
        tracing::warn!(
            "cloud metadata HTTP client could not load system TLS roots ({error}); continuing with an empty trust store"
        );
        reqwest::Client::builder()
            .timeout(timeout)
            .tls_certs_only(std::iter::empty::<reqwest::Certificate>())
            .build()
            .expect("HTTP client construction must succeed with an explicit empty trust store")
    })
}

#[cfg(test)]
mod tests {
    // The startup panic fix for hosts without a CA bundle (issue #6734) rests
    // on the constructor never panicking and its degraded fallback — an
    // explicit empty trust store — always building.
    #[test]
    fn metadata_http_client_construction_never_panics() {
        let _ = super::metadata_http_client(std::time::Duration::from_secs(1));
        reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(1))
            .tls_certs_only(std::iter::empty::<reqwest::Certificate>())
            .build()
            .expect("empty-trust-store client build must succeed without touching system roots");
    }
}
