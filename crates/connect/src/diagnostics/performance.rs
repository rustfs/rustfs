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
