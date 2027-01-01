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

// The performance tools share one result schema but expose distinct Rust
// types and Serde names. Each tool supplies its own coverage unit and count.
macro_rules! define_result {
    (
        $result:ident($request:ident: &$request_type:ident) {
            schema_version: $schema:ident,
            tool_id: $tool:ident,
            capability: $capability:ident,
            outcome: $outcome:ident,
            reason_code: $reason:ident,
            provenance: $provenance:ident,
            coverage: $vis:vis $coverage:ident { requested_units: $requested:expr, unit: $unit:literal },
            data: $data:ident,
        }
    ) => {
        #[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
        #[serde(rename_all = "camelCase")]
        $vis struct $coverage {
            requested_units: u32,
            completed_units: u32,
            unit: &'static str,
        }

        #[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
        #[serde(rename_all = "camelCase")]
        pub struct $result {
            schema_version: u16,
            run_uid: String,
            tool_id: &'static str,
            capability: &'static str,
            outcome: $outcome,
            reason_code: $reason,
            duration_millis: u64,
            provenance: $provenance,
            coverage: $coverage,
            data: Option<$data>,
        }

        impl $result {
            pub fn outcome(&self) -> $outcome {
                self.outcome
            }

            pub fn reason_code(&self) -> $reason {
                self.reason_code
            }

            pub fn data(&self) -> Option<&$data> {
                self.data.as_ref()
            }
        }

        fn result(
            $request: &$request_type,
            outcome: $outcome,
            reason_code: $reason,
            duration_millis: u64,
            completed_units: u32,
            data: Option<$data>,
        ) -> $result {
            $result {
                schema_version: $schema,
                run_uid: $request.run_uid.clone(),
                tool_id: $tool,
                capability: $capability,
                outcome,
                reason_code,
                duration_millis: duration_millis.min(30_000),
                provenance: $request.provenance.clone(),
                coverage: $coverage {
                    requested_units: $requested,
                    completed_units,
                    unit: $unit,
                },
                data,
            }
        }
    };
}

pub(super) use define_result;

// Only the client and object probes measure one transfer against one target.
// Keep their Rust types and Serde names distinct, including the unit schema.
macro_rules! define_transfer_measurement {
    (
        $measurement:ident($request:ident, $sample:ident) {
            result: $result:ident,
            data: $data:ident,
            operation: $operation:ident,
            outcome: $outcome:ident,
            reason_code: $reason:ident,
            target: $target:ident {
                reason_code: $target_reason:ident,
                parameters: $parameters:ident,
                units: $units:ident,
            },
        }
    ) => {
        #[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
        #[serde(rename_all = "camelCase")]
        pub struct $parameters {
            pub operation: $operation,
            pub requested_bytes: u64,
            pub duration_millis: u64,
            pub concurrency: u8,
        }

        #[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
        #[serde(rename_all = "camelCase")]
        pub struct $units {
            pub bytes: &'static str,
            pub duration: &'static str,
            pub latency: &'static str,
            pub operation_count: &'static str,
        }

        #[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
        #[serde(rename_all = "camelCase")]
        pub struct $data {
            pub operation: $operation,
            pub transferred_bytes: u64,
            pub completed_operations: u64,
            pub duration_millis: u64,
            pub error_count: u64,
        }

        #[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
        #[serde(rename_all = "camelCase")]
        pub struct $target {
            pub target_alias: String,
            pub outcome: $outcome,
            pub reason_code: $target_reason,
            pub parameters: $parameters,
            pub units: $units,
            pub transferred_bytes: u64,
            pub completed_operations: u64,
            pub latency_micros: Option<u64>,
            pub duration_millis: u64,
        }

        #[derive(Clone, Debug, PartialEq, Eq)]
        pub struct $measurement {
            pub result: $result,
            pub target: $target,
        }

        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub struct $sample {
            pub transferred_bytes: u64,
            pub duration: Duration,
            pub latency: Duration,
        }

        fn success_measurement(request: &$request, sample: $sample) -> $measurement {
            let duration_millis = super::performance::transfer_time(sample.duration.as_millis()).max(1);
            let data = $data {
                operation: request.operation,
                transferred_bytes: sample.transferred_bytes,
                completed_operations: 1,
                duration_millis,
                error_count: 0,
            };
            $measurement {
                result: result(request, $outcome::Succeeded, $reason::Complete, duration_millis, 1, Some(data)),
                target: $target {
                    target_alias: request.target_alias.clone(),
                    outcome: $outcome::Succeeded,
                    reason_code: $target_reason::Complete,
                    parameters: target_parameters(request),
                    units: target_units(),
                    transferred_bytes: sample.transferred_bytes,
                    completed_operations: 1,
                    latency_micros: Some(super::performance::transfer_time(sample.latency.as_micros())),
                    duration_millis,
                },
            }
        }

        fn failed_measurement(request: &$request, elapsed: Duration, target_reason: $target_reason) -> $measurement {
            let reason = match target_reason {
                $target_reason::EndpointUnavailable => $reason::SourceUnavailable,
                $target_reason::PermissionDenied => $reason::PermissionDenied,
                _ => $reason::CollectionFailed,
            };
            terminal_measurement(request, $outcome::Failed, reason, target_reason, elapsed)
        }

        fn terminal_measurement(
            request: &$request,
            outcome: $outcome,
            reason_code: $reason,
            target_reason: $target_reason,
            elapsed: Duration,
        ) -> $measurement {
            let duration_millis = super::performance::transfer_time(elapsed.as_millis());
            $measurement {
                result: result(request, outcome, reason_code, duration_millis, 0, None),
                target: $target {
                    target_alias: request.target_alias.clone(),
                    outcome,
                    reason_code: target_reason,
                    parameters: target_parameters(request),
                    units: target_units(),
                    transferred_bytes: 0,
                    completed_operations: 0,
                    latency_micros: None,
                    duration_millis,
                },
            }
        }

        fn target_parameters(request: &$request) -> $parameters {
            $parameters {
                operation: request.operation,
                requested_bytes: request.traffic_bytes,
                duration_millis: super::performance::transfer_time(request.duration.as_millis()),
                concurrency: 1,
            }
        }

        fn target_units() -> $units {
            $units {
                bytes: "BYTE",
                duration: "MILLISECOND",
                latency: "MICROSECOND",
                operation_count: "OPERATION",
            }
        }
    };
}

pub(super) use define_transfer_measurement;

pub(super) fn transfer_time(value: u128) -> u64 {
    const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
    u64::try_from(value).unwrap_or(u64::MAX).min(MAX_SAFE_INTEGER)
}

pub(super) fn http_url(value: &str) -> Option<reqwest::Url> {
    let url = reqwest::Url::parse(value).ok()?;
    if !matches!(url.scheme(), "http" | "https")
        || url.cannot_be_a_base()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    Some(url)
}

pub(super) fn deployment_endpoint(value: &str) -> Option<reqwest::Url> {
    let url = http_url(value)?;
    let local_http = url.scheme() == "http"
        && url
            .host_str()
            .is_some_and(|host| host == "localhost" || host.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback()));
    (url.scheme() == "https" || local_http).then_some(url)
}

pub(super) fn deployment_root(value: &str) -> Option<reqwest::Url> {
    deployment_endpoint(value).filter(|url| url.path() == "/")
}
