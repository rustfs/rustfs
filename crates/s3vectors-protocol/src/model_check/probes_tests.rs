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

use super::*;
use crate::model_check::ModelBundle;

fn fixture(operation: Operation) -> OperationFixture {
    active_fixtures()
        .into_iter()
        .find(|f| f.operation == operation)
        .expect("operation has a wire fixture")
}

const PAGINATED: [Operation; 4] = [
    Operation::ListVectorBuckets,
    Operation::ListIndexes,
    Operation::ListVectors,
    Operation::QueryVectors,
];

#[test]
fn parsed_request_must_preserve_supplied_tokens_limits_and_query_flags() {
    for op in PAGINATED {
        let sample = fixture(op);
        let body = sample.valid_body.as_ref().expect("populated request");
        let route = Route::recognize(&sample.method, sample.raw_path).expect("active route");
        let members: &[&str] = if op == Operation::QueryVectors {
            &["nextToken", "returnMetadata", "returnScores"]
        } else {
            &["nextToken", "maxResults"]
        };
        for &key in members {
            let mut changed = body.clone();
            let previous = changed
                .as_object_mut()
                .expect("body object")
                .remove(key)
                .expect("populated field");
            let request = route
                .parse(sample.raw_query, &serde_json::to_vec(&changed).expect("request JSON"), PROBE_REGION)
                .expect("dropping the optional field still produces a valid DTO");
            let mut diffs = Vec::new();
            verify_parsed_request(&sample, &request, &mut diffs);
            assert_eq!(
                diffs,
                [ModelDiff::new(
                    op.name(),
                    format!("runtime.input.{key}"),
                    previous.to_string(),
                    "null"
                )]
            );
        }
    }
}

#[test]
fn populated_pages_must_emit_the_exact_token_and_terminal_pages_must_omit_it() {
    for op in PAGINATED {
        let response = fixture(op).maximal_response;
        let last = terminal_page(&response).expect("paginated response");
        let mut value: Value = serde_json::from_slice(&response.body_bytes().expect("page bytes")).expect("page JSON");
        let mut end: Value = serde_json::from_slice(&last.body_bytes().expect("last page bytes")).expect("last page JSON");
        assert_eq!(value["nextToken"], "tok-next");
        value.as_object_mut().expect("page object").remove("nextToken");
        assert_eq!(end, value, "only the continuation token changes on the terminal fixture");
        let mut diffs = Vec::new();
        verify_page_token(op.name(), &value, Some("tok-next"), &mut diffs);
        value["nextToken"] = json!("different");
        verify_page_token(op.name(), &value, Some("tok-next"), &mut diffs);
        end["nextToken"] = Value::Null;
        verify_page_token(op.name(), &end, None, &mut diffs);
        assert_eq!(
            diffs,
            [
                ModelDiff::new(op.name(), "wire.output.nextToken", r#""tok-next""#, "<omitted>"),
                ModelDiff::new(op.name(), "wire.output.nextToken", r#""tok-next""#, r#""different""#),
                ModelDiff::new(op.name(), "wire.terminal.nextToken", "<omitted>", "null"),
            ]
        );
    }
}

#[test]
fn populated_nested_output_must_use_its_modeled_wire_name() {
    let mut bundle = ModelBundle::bundled().expect("pinned model");
    bundle.service["shapes"]["QueryScores"]["members"]["fused"]["locationName"] = json!("fusion");
    let model = bundle.canonicalize().expect("wire name alias");
    let fields = &model.operations["QueryVectors"].output_fields;
    let scores = json!({"bm25Scores": [], "vectorDistance": 0.5, "fusion": 0.25});
    let mut diffs = Vec::new();
    verify_wire_value_against_model("QueryVectors", "output.vectors[].scores", &scores, fields, &mut diffs);
    assert!(diffs.is_empty(), "{diffs:?}");
    let mut missing = scores;
    missing.as_object_mut().expect("score object").remove("fusion");
    verify_wire_value_against_model("QueryVectors", "output.vectors[].scores", &missing, fields, &mut diffs);
    assert_eq!(
        diffs,
        [ModelDiff::new(
            "QueryVectors",
            "wire.output.vectors[].scores.fused",
            "present on wire",
            "<omitted>"
        )]
    );
}

#[test]
fn vector_data_must_serialize_exactly_one_union_member() {
    let mut bundle = ModelBundle::bundled().expect("pinned model");
    let members = &mut bundle.service["shapes"]["VectorData"]["members"];
    members["other"] = members["float32"].clone();
    let model = bundle.canonicalize().expect("union with two alternatives");
    let fields = &model.operations["GetVectors"].output_fields;
    let mut diffs = Vec::new();
    for data in [json!({"float32":[0.5]}), json!({"other":[0.5]})] {
        verify_wire_value_against_model("GetVectors", "output.vectors[].data", &data, fields, &mut diffs);
    }
    assert!(diffs.is_empty(), "{diffs:?}");
    for data in [json!({}), json!({"float32":[0.5],"other":[0.5]})] {
        verify_wire_value_against_model("GetVectors", "output.vectors[].data", &data, fields, &mut diffs);
    }
    assert_eq!(
        diffs,
        [
            ModelDiff::new("GetVectors", "wire.output.vectors[].data.union", "1", "0"),
            ModelDiff::new("GetVectors", "wire.output.vectors[].data.union", "1", "2"),
        ]
    );
}
