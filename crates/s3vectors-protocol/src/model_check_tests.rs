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
use crate::Operation;
use serde_json::json;
use std::collections::BTreeSet;
use std::path::Path;

fn fixture_dir() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("testdata/botocore/2025-07-15")
}

#[test]
fn pinned_offline_bundle_matches_on_disk_fixtures_and_rejects_checksum_tampering() {
    let dir = fixture_dir();
    let service_bytes = std::fs::read(dir.join("service-2.json")).expect("on-disk service-2.json");
    let paginators_bytes = std::fs::read(dir.join("paginators-1.json")).expect("on-disk paginators-1.json");
    let extras_bytes = std::fs::read(dir.join("paginators-1.sdk-extras.json")).expect("on-disk paginators-1.sdk-extras.json");
    let manifest = std::fs::read_to_string(dir.join("SHA256SUMS")).expect("on-disk SHA256SUMS");

    assert_eq!(sha256_hex(&service_bytes), PINNED_SERVICE_MODEL_SHA256);
    assert_eq!(sha256_hex(&paginators_bytes), PINNED_PAGINATORS_SHA256);
    assert_eq!(sha256_hex(&extras_bytes), PINNED_PAGINATORS_EXTRAS_SHA256);

    let verified = ModelBundle::from_verified_bytes(&service_bytes, &paginators_bytes, Some(&extras_bytes), &manifest)
        .expect("pinned SHA-256 verification succeeds offline");
    assert_eq!(verified.commit, PINNED_BOTOCORE_COMMIT);
    assert_eq!(verified.service["metadata"]["apiVersion"], PINNED_API_VERSION);

    let bundled = ModelBundle::bundled().expect("embedded bundle verifies");
    assert_eq!(bundled.commit, PINNED_BOTOCORE_COMMIT);
    assert_eq!(bundled.service, verified.service);
    assert_eq!(bundled.paginators, verified.paginators);
    assert_eq!(bundled.paginators_extras, verified.paginators_extras);

    // Single-byte tampering in service-2.json must fail checksum verification
    let mut tampered_service = service_bytes.clone();
    tampered_service[0] ^= 0x01;
    assert!(matches!(
        ModelBundle::from_verified_bytes(&tampered_service, &paginators_bytes, Some(&extras_bytes), &manifest),
        Err(ModelCheckError::ChecksumMismatch { artifact, .. }) if artifact == "service-2.json"
    ));

    // Single-byte tampering in paginators-1.json must fail checksum verification
    let mut tampered_paginators = paginators_bytes.clone();
    tampered_paginators[0] ^= 0x01;
    assert!(matches!(
        ModelBundle::from_verified_bytes(&service_bytes, &tampered_paginators, Some(&extras_bytes), &manifest),
        Err(ModelCheckError::ChecksumMismatch { artifact, .. }) if artifact == "paginators-1.json"
    ));

    // Single-byte tampering in paginators-1.sdk-extras.json must fail checksum verification
    let mut tampered_extras = extras_bytes.clone();
    tampered_extras[0] ^= 0x01;
    assert!(matches!(
        ModelBundle::from_verified_bytes(&service_bytes, &paginators_bytes, Some(&tampered_extras), &manifest),
        Err(ModelCheckError::ChecksumMismatch { artifact, .. }) if artifact == "paginators-1.sdk-extras.json"
    ));

    // Commit drift in SHA256SUMS header must fail verification
    let tampered_manifest = manifest.replace(PINNED_BOTOCORE_COMMIT, "0000000000000000000000000000000000000000");
    assert!(matches!(
        ModelBundle::from_verified_bytes(&service_bytes, &paginators_bytes, Some(&extras_bytes), &tampered_manifest),
        Err(ModelCheckError::InvalidManifest(_))
    ));
}

#[test]
fn all_22_active_and_2_deferred_operations_pass_offline_model_check() {
    let bundle = ModelBundle::bundled().expect("offline bundle");
    let iam = IamActionSet::from_gateway();
    let report = verify_protocol_model(&bundle, &iam).expect("model verification");

    assert!(
        report.is_clean(),
        "expected zero protocol diffs on pinned botocore {PINNED_BOTOCORE_COMMIT}, found:\n{}",
        report.format_diffs()
    );
    assert_eq!(report.active_operations.len(), 22);
    for op in Operation::ALL {
        assert!(
            report.active_operations.iter().any(|name| name == op.name()),
            "missing active operation {}",
            op.name()
        );
    }
    assert_eq!(
        report.deferred_operations,
        vec!["GetVectorBucketLogging".to_owned(), "PutVectorBucketLogging".to_owned()]
    );
    assert_eq!(
        report.paginated_operations,
        vec![
            "ListIndexes".to_owned(),
            "ListVectorBuckets".to_owned(),
            "ListVectors".to_owned(),
            "QueryVectors".to_owned(),
        ]
    );

    let kinds: BTreeSet<ScopedDifferenceKind> = report.scoped_differences.iter().map(|d| d.kind).collect();
    assert!(kinds.contains(&ScopedDifferenceKind::DeferredLoggingOperation));
    assert!(kinds.contains(&ScopedDifferenceKind::EnhancedOnlyIndexMode));
    assert!(kinds.contains(&ScopedDifferenceKind::PublicArnFormat));
    assert!(kinds.contains(&ScopedDifferenceKind::DefaultUnencryptedAndInheritance));
    assert!(kinds.contains(&ScopedDifferenceKind::ServerValidationRefinement));
}

#[test]
fn mutation_a_adding_new_operation_in_service_model_is_reported() {
    let baseline = ModelBundle::bundled().expect("offline bundle");
    let mut mutated = baseline.clone();
    mutated.service["shapes"]["DescribeVectorBucketReplicationInput"] = json!({
        "type": "structure",
        "required": ["vectorBucketName"],
        "members": {
            "vectorBucketName": {"shape": "VectorBucketName"}
        }
    });
    mutated.service["shapes"]["DescribeVectorBucketReplicationOutput"] = json!({
        "type": "structure",
        "members": {}
    });
    mutated.service["operations"]["DescribeVectorBucketReplication"] = json!({
        "name": "DescribeVectorBucketReplication",
        "http": {
            "method": "POST",
            "requestUri": "/DescribeVectorBucketReplication",
            "responseCode": 200
        },
        "input": {"shape": "DescribeVectorBucketReplicationInput"},
        "output": {"shape": "DescribeVectorBucketReplicationOutput"},
        "errors": [
            {"shape": "ValidationException"},
            {"shape": "AccessDeniedException"},
            {"shape": "NotFoundException"}
        ]
    });

    let report = verify_protocol_model(&mutated, &IamActionSet::from_gateway()).expect("mutated check");
    assert!(!report.is_clean());
    let expected = ModelDiff::new(
        "DescribeVectorBucketReplication",
        "operation",
        "<absent>",
        "POST /DescribeVectorBucketReplication -> 200",
    );
    assert!(
        report.diffs.contains(&expected),
        "expected new operation diff, got:\n{}",
        report.format_diffs()
    );
    assert!(report.format_diffs().contains(
        "[DescribeVectorBucketReplication] operation: old=<absent> -> new=POST /DescribeVectorBucketReplication -> 200"
    ));

    // Direct model-to-model diffing emits the exact same record
    let model_diffs = diff_botocore_models(&baseline, &mutated).expect("model diff");
    assert_eq!(model_diffs, vec![expected]);
}

#[test]
fn mutation_b_adding_optional_fields_never_masked_by_scoped_differences() {
    let mut mutated = ModelBundle::bundled().expect("offline bundle");

    // 1. Sibling field next to `queryMode` (EnhancedOnlyIndexMode scoped difference)
    mutated.service["shapes"]["QueryVectorsInput"]["members"]["fallbackMode"] = json!({"shape": "IndexMode"});

    // 2. Sibling field inside `EncryptionConfiguration` (DefaultUnencryptedAndInheritance scoped difference)
    mutated.service["shapes"]["EncryptionConfiguration"]["members"]["encryptionContext"] = json!({"shape": "TagsMap"});

    // 3. Sibling field inside `VectorBucket` next to `vectorBucketArn` (PublicArnFormat scoped difference)
    mutated.service["shapes"]["VectorBucket"]["members"]["ownerAccountId"] = json!({"shape": "String"});

    // 4. Deeply nested optional field in `QueryScores`
    mutated.service["shapes"]["QueryScores"]["members"]["rerankScore"] = json!({"shape": "Float"});

    // 5. Sibling field inside deferred operation `PutVectorBucketLoggingInput`
    mutated.service["shapes"]["PutVectorBucketLoggingInput"]["members"]["expectedBucketOwner"] = json!({"shape": "String"});

    let report = verify_protocol_model(&mutated, &IamActionSet::from_gateway()).expect("mutated check");
    assert!(!report.is_clean());

    for (expected_op, expected_path) in [
        ("QueryVectors", "input.fallbackMode"),
        ("CreateVectorBucket", "input.encryptionConfiguration.encryptionContext"),
        ("CreateIndex", "input.encryptionConfiguration.encryptionContext"),
        ("GetVectorBucket", "output.vectorBucket.encryptionConfiguration.encryptionContext"),
        ("GetIndex", "output.index.encryptionConfiguration.encryptionContext"),
        ("GetVectorBucket", "output.vectorBucket.ownerAccountId"),
        ("QueryVectors", "output.vectors[].scores.rerankScore"),
        ("PutVectorBucketLogging", "input.expectedBucketOwner"),
    ] {
        assert!(
            report
                .diffs
                .iter()
                .any(|d| d.operation == expected_op && d.field_path == expected_path && d.old_definition == "<absent>"),
            "missing expected added-field diff ({expected_op}, {expected_path}) in:\n{}",
            report.format_diffs()
        );
    }
}

#[test]
fn mutation_c_dropping_required_constraint_is_caught_including_on_known_diff_fields() {
    let mut mutated = ModelBundle::bundled().expect("offline bundle");

    // 1. Standard required input field (`CreateIndexInput.dimension`)
    mutated.service["shapes"]["CreateIndexInput"]["required"] = json!(["indexName", "dataType", "distanceMetric"]);

    // 2. Nested required input field (`QueryText.text`)
    mutated.service["shapes"]["QueryText"]["required"] = json!(["metadataKey"]);

    // 3. Required field that itself carries an EnhancedOnlyIndexMode scoped difference
    mutated.service["shapes"]["PutVectorBucketDefaultIndexModeInput"]["required"] = json!([]);

    // 4. Required output field that itself carries a PublicArnFormat scoped difference
    mutated.service["shapes"]["CreateIndexOutput"]["required"] = json!([]);

    let report = verify_protocol_model(&mutated, &IamActionSet::from_gateway()).expect("mutated check");
    assert!(!report.is_clean());

    for (expected_op, expected_path) in [
        ("CreateIndex", "input.dimension.required"),
        ("QueryVectors", "input.queryTexts[].text.required"),
        ("PutVectorBucketDefaultIndexMode", "input.defaultIndexMode.required"),
        ("CreateIndex", "output.indexArn.required"),
    ] {
        let expected = ModelDiff::new(expected_op, expected_path, "true", "false");
        assert!(
            report.diffs.contains(&expected),
            "missing required-constraint drop diff {expected} in:\n{}",
            report.format_diffs()
        );
    }
}

#[test]
fn mutation_d_modifying_paginators_is_caught_with_exact_paginator_paths() {
    let mut mutated = ModelBundle::bundled().expect("offline bundle");
    mutated.paginators["pagination"]["ListVectors"]["limit_key"] = json!("maxKeys");
    mutated.paginators["pagination"]["ListVectorBuckets"]["result_key"] = json!("buckets");
    mutated.paginators["pagination"]["ListIndexes"]["input_token"] = json!("startingToken");
    mutated.paginators["pagination"]["QueryVectors"]["limit_key"] = json!("topK");
    if let Some(extras) = mutated.paginators_extras.as_mut() {
        extras["merge"]["pagination"]["QueryVectors"]["non_aggregate_keys"] = json!([]);
    }

    let report = verify_protocol_model(&mutated, &IamActionSet::from_gateway()).expect("mutated check");
    assert!(!report.is_clean());

    for expected in [
        ModelDiff::new("ListVectors", "paginator.limit_key", "\"maxResults\"", "\"maxKeys\""),
        ModelDiff::new("ListVectorBuckets", "paginator.result_key", "\"vectorBuckets\"", "\"buckets\""),
        ModelDiff::new("ListIndexes", "paginator.input_token", "\"nextToken\"", "\"startingToken\""),
        ModelDiff::new("QueryVectors", "paginator.limit_key", "<none>", "\"topK\""),
        ModelDiff::new("QueryVectors", "paginator.non_aggregate_keys", "[\"distanceMetric\"]", "[]"),
    ] {
        assert!(
            report.diffs.contains(&expected),
            "missing paginator diff {expected} in:\n{}",
            report.format_diffs()
        );
    }

    // Also verify paginator-to-shape cross-check flagged that `maxKeys` does not exist on ListVectorsInput
    assert!(
        report
            .diffs
            .iter()
            .any(|d| d.operation == "ListVectors" && d.field_path == "paginator.limit_key_shape"),
        "expected paginator shape cross-check diff on ListVectors, got:\n{}",
        report.format_diffs()
    );
}

#[test]
fn mutation_e_omitting_or_adding_iam_actions_reports_exact_action_diffs() {
    let bundle = ModelBundle::bundled().expect("offline bundle");
    let baseline_iam = IamActionSet::from_gateway();

    // Every single one of the 22 active operations must fail when its IAM action is omitted
    for op in Operation::ALL {
        let action = format!("s3vectors:{}", op.name());
        let missing_one = baseline_iam.without_action(&action);
        let report = verify_protocol_model(&bundle, &missing_one).expect("check with missing IAM action");
        assert_eq!(
            report.diffs,
            vec![ModelDiff::new(op.name(), "iam.action", &action, "<absent>")],
            "omitting {action} must produce exact single IAM diff"
        );
    }

    // Exposing a deferred or unmodeled IAM action must also be reported
    let with_deferred = baseline_iam.with_action("s3vectors:PutVectorBucketLogging");
    let report = verify_protocol_model(&bundle, &with_deferred).expect("check with extra IAM action");
    assert_eq!(
        report.diffs,
        vec![ModelDiff::new(
            "PutVectorBucketLogging",
            "iam.action",
            "<absent>",
            "s3vectors:PutVectorBucketLogging"
        )]
    );
}

#[test]
fn mutations_on_enums_ranges_patterns_http_bindings_and_errors_are_caught() {
    let mut mutated = ModelBundle::bundled().expect("offline bundle");

    // 1. Mutate IndexMode enum (even though IndexMode carries EnhancedOnlyIndexMode scoped differences!)
    mutated.service["shapes"]["IndexMode"]["enum"] = json!(["CLASSIC", "ENHANCED", "HYBRID"]);

    // 2. Mutate VectorBucketArn pattern (even though ARN paths carry PublicArnFormat scoped differences!)
    mutated.service["shapes"]["VectorBucketArn"]["pattern"] =
        json!("arn:aws:s3vectors:[a-z0-9-]+:[0-9]{12}:vector-bucket/[a-z0-9-]+");

    // 3. Mutate Dimension max range from 4096 to 8192
    mutated.service["shapes"]["Dimension"]["max"] = json!(8192);

    // 4. Mutate UntagResource HTTP method and tagKeys location
    mutated.service["operations"]["UntagResource"]["http"]["method"] = json!("POST");
    mutated.service["shapes"]["UntagResourceInput"]["members"]["tagKeys"] = json!({"shape": "TagKeyList"});

    // 5. Mutate exception HTTP status code and per-operation error list
    mutated.service["shapes"]["ServiceQuotaExceededException"]["error"]["httpStatusCode"] = json!(429);
    mutated.service["operations"]["CreateVectorBucket"]["errors"] = json!([{"shape": "ValidationException"}]);

    let report = verify_protocol_model(&mutated, &IamActionSet::from_gateway()).expect("mutated check");
    assert!(!report.is_clean());

    for (expected_op, expected_path) in [
        ("PutVectorBucketDefaultIndexMode", "input.defaultIndexMode.enum"),
        ("UpdateIndexMode", "input.indexMode.enum"),
        ("QueryVectors", "input.queryMode.enum"),
        ("GetVectorBucket", "input.vectorBucketArn.pattern"),
        ("CreateIndex", "input.dimension.max"),
        ("CreateIndex", "runtime.constraint.input.dimension.max_accept"),
        ("UntagResource", "http.method"),
        ("UntagResource", "input.tagKeys.location"),
        ("<error:ServiceQuotaExceededException>", "httpStatusCode"),
        ("<error:ServiceQuotaExceededException>", "runtime.httpStatusCode"),
        ("CreateVectorBucket", "errors.ConflictException"),
    ] {
        assert!(
            report
                .diffs
                .iter()
                .any(|d| d.operation == expected_op && d.field_path == expected_path),
            "missing expected diff ({expected_op}, {expected_path}) in:\n{}",
            report.format_diffs()
        );
    }
}

fn assert_model_changes(bundle: &ModelBundle, expected: &[ModelDiff]) -> ModelCheckReport {
    let pinned = ModelBundle::bundled().expect("pinned service model");
    let standalone = diff_botocore_models(&pinned, bundle).expect("model diff");
    let checked = verify_protocol_model(bundle, &IamActionSet::from_gateway()).expect("protocol verification");
    for change in expected {
        assert!(standalone.contains(change), "missing {change} in {standalone:?}");
        assert!(checked.diffs.contains(change), "missing {change} in {}", checked.format_diffs());
    }
    checked
}

#[test]
fn paginator_overrides_apply_before_comparing_tokens_limits_and_result_keys() {
    let mut bundle = ModelBundle::bundled().expect("pinned model");
    bundle.paginators["pagination"]["ListVectors"]["non_aggregate_keys"] = json!(["nextToken"]);
    let extras = &mut bundle.paginators_extras.as_mut().expect("SDK extras")["merge"]["pagination"];
    extras["QueryVectors"]["output_token"] = json!("vectors[0].key");
    extras["ListIndexes"] = json!({"input_token": "startingToken", "limit_key": "maxKeys"});
    extras["ListVectorBuckets"] = json!({"result_key":"buckets", "more_results":"hasMore"});
    assert_model_changes(
        &bundle,
        &[
            ModelDiff::new("QueryVectors", "paginator.output_token", r#""nextToken""#, r#""vectors[0].key""#),
            ModelDiff::new("ListIndexes", "paginator.input_token", r#""nextToken""#, r#""startingToken""#),
            ModelDiff::new("ListIndexes", "paginator.limit_key", r#""maxResults""#, r#""maxKeys""#),
            ModelDiff::new("ListVectorBuckets", "paginator.result_key", r#""vectorBuckets""#, r#""buckets""#),
            ModelDiff::new("ListVectorBuckets", "paginator.more_results", "<none>", r#""hasMore""#),
            ModelDiff::new("ListVectors", "paginator.non_aggregate_keys", "[]", r#"["nextToken"]"#),
        ],
    );
}

#[test]
fn equivalent_paginator_overrides_preserve_base_fields_and_replace_arrays() {
    let mut bundle = ModelBundle::bundled().expect("pinned model");
    let base = &mut bundle.paginators["pagination"]["QueryVectors"];
    base["output_token"] = json!("previous");
    base["non_aggregate_keys"] = json!(["obsolete"]);
    let extras = &mut bundle.paginators_extras.as_mut().expect("SDK extras")["merge"]["pagination"]["QueryVectors"];
    extras["output_token"] = json!("nextToken");
    let report = verify_protocol_model(&bundle, &IamActionSet::from_gateway()).expect("merged paginator");
    assert!(report.is_clean(), "{}", report.format_diffs());
}

#[test]
fn body_member_names_use_effective_json_keys_at_each_depth() {
    let mut bundle = ModelBundle::bundled().expect("pinned model");
    let shapes = &mut bundle.service["shapes"];
    shapes["QueryVectorsInput"]["members"]["returnScores"]["locationName"] = json!("includeScores");
    shapes["QueryScores"]["members"]["fused"]["locationName"] = json!("fusion");
    assert_model_changes(
        &bundle,
        &[
            ModelDiff::new("QueryVectors", "input.returnScores.locationName", "returnScores", "includeScores"),
            ModelDiff::new("QueryVectors", "output.vectors[].scores.fused.locationName", "fused", "fusion"),
        ],
    );
}

#[test]
fn numeric_widths_and_fractional_bounds_are_preserved() {
    let mut bundle = ModelBundle::bundled().expect("pinned model");
    let shapes = &mut bundle.service["shapes"];
    shapes["TopK"]["type"] = json!("long");
    shapes["Float"]["type"] = json!("double");
    shapes["Float"]["min"] = json!(-0.25);
    shapes["Float"]["max"] = json!(1.5);
    assert_model_changes(
        &bundle,
        &[
            ModelDiff::new("QueryVectors", "input.topK.type", "integer", "long"),
            ModelDiff::new("QueryVectors", "input.queryVector.float32[].type", "float", "double"),
            ModelDiff::new("QueryVectors", "output.vectors[].scores.fused.min", "<none>", "-0.25"),
            ModelDiff::new("QueryVectors", "output.vectors[].scores.fused.max", "<none>", "1.5"),
        ],
    );
}

#[test]
fn exception_codes_default_to_the_shape_name_and_honor_explicit_codes() {
    let mut bundle = ModelBundle::bundled().expect("pinned model");
    bundle.service["shapes"]["AccessDeniedException"]["error"]["code"] = json!("PermissionException");
    let checked = assert_model_changes(
        &bundle,
        &[ModelDiff::new(
            "<error:AccessDeniedException>",
            "code",
            "AccessDeniedException",
            "PermissionException",
        )],
    );
    for path in ["runtime.x-amzn-errortype", "runtime.__type"] {
        assert!(
            checked.diffs.contains(&ModelDiff::new(
                "<error:AccessDeniedException>",
                path,
                "PermissionException",
                "AccessDeniedException",
            )),
            "{}",
            checked.format_diffs()
        );
    }
    bundle.service["shapes"]["AccessDeniedException"]["error"]["code"] = json!("AccessDeniedException");
    let report = verify_protocol_model(&bundle, &IamActionSet::from_gateway()).expect("explicit default code");
    assert!(report.is_clean(), "{}", report.format_diffs());
}

#[test]
fn paginator_key_lists_compare_each_expression_in_order() {
    let mut bundle = ModelBundle::bundled().expect("pinned model");
    let config = &mut bundle.paginators["pagination"]["ListIndexes"];
    config["input_token"] = json!(["nextToken"]);
    config["output_token"] = json!(["nextToken"]);
    config["result_key"] = json!(["indexes"]);
    let report = verify_protocol_model(&bundle, &IamActionSet::from_gateway()).expect("single key arrays");
    assert!(report.is_clean(), "{}", report.format_diffs());
    let extras = bundle.paginators_extras.as_mut().expect("SDK extras");
    extras["merge"]["pagination"]["ListIndexes"] = json!({"result_key":["indexes","aliases"]});
    assert_model_changes(
        &bundle,
        &[ModelDiff::new(
            "ListIndexes",
            "paginator.result_key",
            r#""indexes""#,
            r#"["indexes", "aliases"]"#,
        )],
    );
    let extras = bundle.paginators_extras.as_mut().expect("SDK extras");
    extras["merge"]["pagination"]["ListIndexes"]["result_key"] = json!(["indexes", 1]);
    assert!(
        matches!(bundle.canonicalize(), Err(ModelCheckError::InvalidModel(message)) if message.contains("ListIndexes.result_key"))
    );
}

#[test]
fn explicit_default_body_name_is_equivalent_and_malformed_attributes_fail() {
    let mut bundle = ModelBundle::bundled().expect("pinned model");
    bundle.service["shapes"]["QueryVectorsInput"]["members"]["returnScores"]["locationName"] = json!("returnScores");
    let report = verify_protocol_model(&bundle, &IamActionSet::from_gateway()).expect("explicit default body name");
    assert!(report.is_clean(), "{}", report.format_diffs());
    for (pointer, value, expected) in [
        (
            "/shapes/QueryVectorsInput/members/returnScores/locationName",
            json!(false),
            "locationName",
        ),
        ("/shapes/TopK/min", json!(0.5), "TopK"),
        ("/shapes/AccessDeniedException/error", json!({"code":42}), "AccessDeniedException"),
    ] {
        let mut invalid = bundle.clone();
        *invalid.service.pointer_mut(pointer).expect("known model attribute") = value;
        assert!(
            matches!(invalid.canonicalize(), Err(ModelCheckError::InvalidModel(message)) if message.contains(expected)),
            "{pointer}"
        );
    }
}

#[test]
fn shape_references_stop_at_cycles_and_reject_excessive_nesting() {
    let mut bundle = ModelBundle::bundled().expect("pinned model");
    bundle.service["shapes"]["QueryVectorsInput"]["members"]["recursive"] = json!({"shape":"QueryVectorsInput"});
    let model = bundle.canonicalize().expect("cycle represented as a reference");
    assert_eq!(
        model.operations["QueryVectors"].input_fields["input.recursive"].kind,
        canonical::FieldKind::RecursiveRef("QueryVectorsInput".into())
    );
    let shapes = &mut bundle.service["shapes"];
    shapes["QueryVectorsInput"]["members"]["recursive"] = json!({"shape":"Level0"});
    for level in 0..64 {
        shapes[format!("Level{level}")] = json!({"type":"list", "member":{"shape":format!("Level{}", level+1)}});
    }
    shapes["Level64"] = json!({"type":"string"});
    assert!(matches!(bundle.canonicalize(), Err(ModelCheckError::InvalidModel(message)) if message.contains("shape nesting")));
}
