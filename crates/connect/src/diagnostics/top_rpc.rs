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

//! Bounded `top.rpc` aggregation over pre-classified internode HTTP RPC completions.

use rustfs_common::trace_bus::{TelemetryTraceOperation, subscribe_telemetry_trace_events};
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use super::top_api::{TopCaptureError, TopCaptureRequest, TopResult, capture_trace_window};

const TOOL_ID: &str = "top.rpc";
pub const TOP_RPC_CAPABILITY: &str = "top.rpc@1";

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TopRpcData {
    pub request_count: u64,
    pub error_count: u64,
    pub window_millis: u64,
    pub total_duration_micros: u64,
}

pub fn capture_top_rpc<'a>(
    request: &'a TopCaptureRequest,
    cancel: &'a CancellationToken,
) -> futures::future::BoxFuture<'a, Result<TopResult<TopRpcData>, TopCaptureError>> {
    capture_trace_window(
        request,
        cancel,
        TOOL_ID,
        // The typed source is emitted only after an internode HTTP response has a
        // final status. Tonic streams need a separate body-completion boundary.
        || (subscribe_telemetry_trace_events(), TelemetryTraceOperation::InternalRpc),
        |window| TopRpcData {
            request_count: window.request_count,
            error_count: window.error_count,
            window_millis: window.window_millis,
            total_duration_micros: window.total_duration_micros,
        },
    )
}
