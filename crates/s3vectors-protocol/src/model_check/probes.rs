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

//! Live runtime, route, DTO, pagination, IAM, and scoped-difference probes against `s3vectors-protocol`.

use super::canonical::{CanonicalField, CanonicalOperation, CanonicalServiceModel, FieldKind, FieldLocation};
use super::{DEFERRED_OPERATIONS, IamActionSet, ModelDiff, ScopedDifference, ScopedDifferenceKind};
use crate::dto::*;
use crate::{ErrorCode, Operation, ProtocolError, Request, Response, Route, gateway};
use http::{Method, StatusCode};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

const PROBE_REGION: &str = "us-east-1";
const NEXT_PAGE_TOKEN: &str = "tok-next";
const PROBE_BUCKET: &str = "test-bucket";
const PROBE_INDEX: &str = "index.one";
const PROBE_BUCKET_ARN: &str = "arn:aws:s3vectors:us-east-1::bucket/test-bucket";
const PROBE_INDEX_ARN: &str = "arn:aws:s3vectors:us-east-1::bucket/test-bucket/index/index.one";
const PROBE_ENCODED_RESOURCE_ARN: &str = "arn%3Aaws%3As3vectors%3Aus-east-1%3A%3Abucket%2Ftest-bucket%2Findex%2Findex.one";
const PROBE_KMS_ARN: &str = "arn:aws:kms:us-east-1:123456789012:key/1234abcd-12ab-34cd-56ef-1234567890ab";

static SCOPED_DIFFERENCES: &[ScopedDifference] = &[
    // 1. Deferred access-logging operations (rustfs/backlog#3557)
    ScopedDifference {
        operation: "GetVectorBucketLogging",
        field_path: "operation",
        kind: ScopedDifferenceKind::DeferredLoggingOperation,
        botocore_definition: "POST /GetVectorBucketLogging -> 200",
        rustfs_definition: "deferred in #3557 (not registered in Operation::ALL, Route, gateway, or IAM)",
    },
    ScopedDifference {
        operation: "PutVectorBucketLogging",
        field_path: "operation",
        kind: ScopedDifferenceKind::DeferredLoggingOperation,
        botocore_definition: "POST /PutVectorBucketLogging -> 200",
        rustfs_definition: "deferred in #3557 (not registered in Operation::ALL, Route, gateway, or IAM)",
    },
    // 2. ENHANCED-only index mode (#3557): explicit CLASSIC returns 400 ValidationException
    ScopedDifference {
        operation: "PutVectorBucketDefaultIndexMode",
        field_path: "input.defaultIndexMode",
        kind: ScopedDifferenceKind::EnhancedOnlyIndexMode,
        botocore_definition: "enum=[\"CLASSIC\", \"ENHANCED\"]",
        rustfs_definition: "only \"ENHANCED\" accepted; \"CLASSIC\" returns 400 ValidationException",
    },
    ScopedDifference {
        operation: "UpdateIndexMode",
        field_path: "input.indexMode",
        kind: ScopedDifferenceKind::EnhancedOnlyIndexMode,
        botocore_definition: "enum=[\"CLASSIC\", \"ENHANCED\"]",
        rustfs_definition: "only \"ENHANCED\" accepted; \"CLASSIC\" returns 400 ValidationException",
    },
    ScopedDifference {
        operation: "QueryVectors",
        field_path: "input.queryMode",
        kind: ScopedDifferenceKind::EnhancedOnlyIndexMode,
        botocore_definition: "enum=[\"CLASSIC\", \"ENHANCED\"]",
        rustfs_definition: "omitted or \"ENHANCED\" accepted; \"CLASSIC\" returns 400 ValidationException",
    },
    // 3. Public ARN format (#3557): arn:aws:s3vectors:<region>::bucket/<bucket>[/index/<index>]
    ScopedDifference {
        operation: "CreateVectorBucket",
        field_path: "output.vectorBucketArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/[a-z0-9][a-z0-9-.]{1,61}[a-z0-9]",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket> (empty account, [a-z0-9-] bucket, no physical ID)",
    },
    ScopedDifference {
        operation: "GetVectorBucket",
        field_path: "input.vectorBucketArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/[a-z0-9][a-z0-9-.]{1,61}[a-z0-9]",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>",
    },
    ScopedDifference {
        operation: "GetVectorBucket",
        field_path: "output.vectorBucket.vectorBucketArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/[a-z0-9][a-z0-9-.]{1,61}[a-z0-9]",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>",
    },
    ScopedDifference {
        operation: "DeleteVectorBucket",
        field_path: "input.vectorBucketArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/[a-z0-9][a-z0-9-.]{1,61}[a-z0-9]",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>",
    },
    ScopedDifference {
        operation: "ListVectorBuckets",
        field_path: "output.vectorBuckets[].vectorBucketArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/[a-z0-9][a-z0-9-.]{1,61}[a-z0-9]",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>",
    },
    ScopedDifference {
        operation: "PutVectorBucketPolicy",
        field_path: "input.vectorBucketArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/[a-z0-9][a-z0-9-.]{1,61}[a-z0-9]",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>",
    },
    ScopedDifference {
        operation: "GetVectorBucketPolicy",
        field_path: "input.vectorBucketArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/[a-z0-9][a-z0-9-.]{1,61}[a-z0-9]",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>",
    },
    ScopedDifference {
        operation: "DeleteVectorBucketPolicy",
        field_path: "input.vectorBucketArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/[a-z0-9][a-z0-9-.]{1,61}[a-z0-9]",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>",
    },
    ScopedDifference {
        operation: "PutVectorBucketDefaultIndexMode",
        field_path: "input.vectorBucketArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/[a-z0-9][a-z0-9-.]{1,61}[a-z0-9]",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>",
    },
    ScopedDifference {
        operation: "CreateIndex",
        field_path: "input.vectorBucketArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/[a-z0-9][a-z0-9-.]{1,61}[a-z0-9]",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>",
    },
    ScopedDifference {
        operation: "CreateIndex",
        field_path: "output.indexArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/.../index/...",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>/index/<index>",
    },
    ScopedDifference {
        operation: "GetIndex",
        field_path: "input.indexArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/.../index/...",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>/index/<index>",
    },
    ScopedDifference {
        operation: "GetIndex",
        field_path: "output.index.indexArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/.../index/...",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>/index/<index>",
    },
    ScopedDifference {
        operation: "DeleteIndex",
        field_path: "input.indexArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/.../index/...",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>/index/<index>",
    },
    ScopedDifference {
        operation: "ListIndexes",
        field_path: "input.vectorBucketArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/[a-z0-9][a-z0-9-.]{1,61}[a-z0-9]",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>",
    },
    ScopedDifference {
        operation: "ListIndexes",
        field_path: "output.indexes[].indexArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/.../index/...",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>/index/<index>",
    },
    ScopedDifference {
        operation: "PutVectors",
        field_path: "input.indexArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/.../index/...",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>/index/<index>",
    },
    ScopedDifference {
        operation: "GetVectors",
        field_path: "input.indexArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/.../index/...",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>/index/<index>",
    },
    ScopedDifference {
        operation: "DeleteVectors",
        field_path: "input.indexArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/.../index/...",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>/index/<index>",
    },
    ScopedDifference {
        operation: "ListVectors",
        field_path: "input.indexArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/.../index/...",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>/index/<index>",
    },
    ScopedDifference {
        operation: "QueryVectors",
        field_path: "input.indexArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/.../index/...",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>/index/<index>",
    },
    ScopedDifference {
        operation: "UpdateIndexMode",
        field_path: "input.indexArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/.../index/...",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>/index/<index>",
    },
    ScopedDifference {
        operation: "UpdateMetadataConfiguration",
        field_path: "input.indexArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/.../index/...",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>/index/<index>",
    },
    ScopedDifference {
        operation: "UpdateMetadataConfiguration",
        field_path: "output.indexArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/.../index/...",
        rustfs_definition: "arn:aws:s3vectors:<region>::bucket/<bucket>/index/<index>",
    },
    ScopedDifference {
        operation: "ListTagsForResource",
        field_path: "input.resourceArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "string min=0, max=1011",
        rustfs_definition: "0..=1011 chars matching arn:aws:s3vectors:<region>::bucket/<bucket>[/index/<index>]",
    },
    ScopedDifference {
        operation: "TagResource",
        field_path: "input.resourceArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "string min=0, max=1011",
        rustfs_definition: "0..=1011 chars matching arn:aws:s3vectors:<region>::bucket/<bucket>[/index/<index>]",
    },
    ScopedDifference {
        operation: "UntagResource",
        field_path: "input.resourceArn",
        kind: ScopedDifferenceKind::PublicArnFormat,
        botocore_definition: "string min=0, max=1011",
        rustfs_definition: "0..=1011 chars matching arn:aws:s3vectors:<region>::bucket/<bucket>[/index/<index>]",
    },
    // 4. Default unencrypted bucket & index inheritance (#3557)
    ScopedDifference {
        operation: "CreateVectorBucket",
        field_path: "input.encryptionConfiguration",
        kind: ScopedDifferenceKind::DefaultUnencryptedAndInheritance,
        botocore_definition: "optional EncryptionConfiguration (AWS defaults omitted bucket encryption to AES256)",
        rustfs_definition: "optional EncryptionConfiguration (omitted leaves bucket unencrypted; explicit {} defaults sseType to AES256)",
    },
    ScopedDifference {
        operation: "GetVectorBucket",
        field_path: "output.vectorBucket.encryptionConfiguration",
        kind: ScopedDifferenceKind::DefaultUnencryptedAndInheritance,
        botocore_definition: "optional EncryptionConfiguration",
        rustfs_definition: "omitted on wire when bucket is unencrypted; populated for AES256 and aws:kms",
    },
    ScopedDifference {
        operation: "CreateIndex",
        field_path: "input.encryptionConfiguration",
        kind: ScopedDifferenceKind::DefaultUnencryptedAndInheritance,
        botocore_definition: "optional EncryptionConfiguration (inherits vector bucket encryption when omitted)",
        rustfs_definition: "optional EncryptionConfiguration (inherits parent bucket unencrypted/AES256/aws:kms state when omitted)",
    },
    ScopedDifference {
        operation: "GetIndex",
        field_path: "output.index.encryptionConfiguration",
        kind: ScopedDifferenceKind::DefaultUnencryptedAndInheritance,
        botocore_definition: "optional EncryptionConfiguration",
        rustfs_definition: "omitted on wire when effective encryption is unencrypted; populated for AES256 and aws:kms",
    },
    // 5. Server-side validation refinements stricter than client JSON traits
    ScopedDifference {
        operation: "UpdateMetadataConfiguration",
        field_path: "input.add.textSearchConfigurations",
        kind: ScopedDifferenceKind::ServerValidationRefinement,
        botocore_definition: "list min=0, max=10",
        rustfs_definition: "list min=1, max=10 (requires non-empty metadata configuration change)",
    },
    ScopedDifference {
        operation: "QueryVectors",
        field_path: "input.topK",
        kind: ScopedDifferenceKind::ServerValidationRefinement,
        botocore_definition: "integer min=1 (no max trait in client schema)",
        rustfs_definition: "integer min=1, max=10000",
    },
    ScopedDifference {
        operation: "PutVectorBucketPolicy",
        field_path: "input.policy",
        kind: ScopedDifferenceKind::ServerValidationRefinement,
        botocore_definition: "string (no min/max trait in client schema)",
        rustfs_definition: "1..=20480 UTF-8 bytes",
    },
    ScopedDifference {
        operation: "CreateVectorBucket",
        field_path: "input.tags",
        kind: ScopedDifferenceKind::ServerValidationRefinement,
        botocore_definition: "map<TagKey, TagValue> (no max trait in client schema)",
        rustfs_definition: "0..=50 tag entries",
    },
    ScopedDifference {
        operation: "CreateIndex",
        field_path: "input.tags",
        kind: ScopedDifferenceKind::ServerValidationRefinement,
        botocore_definition: "map<TagKey, TagValue> (no max trait in client schema)",
        rustfs_definition: "0..=50 tag entries",
    },
    ScopedDifference {
        operation: "TagResource",
        field_path: "input.tags",
        kind: ScopedDifferenceKind::ServerValidationRefinement,
        botocore_definition: "map<TagKey, TagValue> (no max trait in client schema)",
        rustfs_definition: "0..=50 tag entries",
    },
    ScopedDifference {
        operation: "UntagResource",
        field_path: "input.tagKeys",
        kind: ScopedDifferenceKind::ServerValidationRefinement,
        botocore_definition: "list<TagKey> in querystring (required on UntagResourceInput, no list min trait)",
        rustfs_definition: "at least 1 tagKeys query parameter required",
    },
    ScopedDifference {
        operation: "PutVectors",
        field_path: "input.vectors[].data.float32",
        kind: ScopedDifferenceKind::ServerValidationRefinement,
        botocore_definition: "list<Float> (no min/max trait in client schema)",
        rustfs_definition: "1..=4096 finite float32 values",
    },
    ScopedDifference {
        operation: "QueryVectors",
        field_path: "input.queryVector.float32",
        kind: ScopedDifferenceKind::ServerValidationRefinement,
        botocore_definition: "list<Float> (no min/max trait in client schema)",
        rustfs_definition: "1..=4096 finite float32 values",
    },
    ScopedDifference {
        operation: "CreateIndex",
        field_path: "input.metadataConfiguration.textSearchConfigurations[].status",
        kind: ScopedDifferenceKind::ServerValidationRefinement,
        botocore_definition: "optional AnalyzerStatus (documented as returned by GetIndex)",
        rustfs_definition: "rejected with 400 ValidationException when supplied on input",
    },
    ScopedDifference {
        operation: "UpdateMetadataConfiguration",
        field_path: "input.add.textSearchConfigurations[].status",
        kind: ScopedDifferenceKind::ServerValidationRefinement,
        botocore_definition: "optional AnalyzerStatus (documented as returned by GetIndex)",
        rustfs_definition: "rejected with 400 ValidationException when supplied on input",
    },
];

pub(super) fn scoped_differences() -> &'static [ScopedDifference] {
    SCOPED_DIFFERENCES
}

pub(super) fn run_all_probes(candidate: &CanonicalServiceModel, iam_actions: &IamActionSet, diffs: &mut Vec<ModelDiff>) {
    probe_routes_and_gateway(candidate, diffs);
    probe_iam_actions(iam_actions, diffs);
    probe_error_catalog(candidate, diffs);
    probe_paginators_against_shapes(candidate, diffs);
    probe_wire_io_and_validation(candidate, diffs);
    probe_validation_constraints(candidate, diffs);
    probe_scoped_differences(candidate, diffs);
}

fn probe_routes_and_gateway(candidate: &CanonicalServiceModel, diffs: &mut Vec<ModelDiff>) {
    if let Err(errors) = gateway::dialect() {
        diffs.push(ModelDiff::new("<service>", "gateway.dialect", "Ok(Dialect)", format!("Err({errors:?})")));
    }

    for deferred in DEFERRED_OPERATIONS {
        let path = format!("/{deferred}");
        if Route::recognize(&Method::POST, &path).is_some() {
            diffs.push(ModelDiff::new(
                deferred,
                "route.status",
                "deferred (unrecognized)",
                "recognized by Route::recognize",
            ));
        }
        let action = format!("s3vectors:{deferred}");
        if gateway::serves(&action) {
            diffs.push(ModelDiff::new(deferred, "gateway.serves", "false (deferred)", "true"));
        }
    }

    for op in Operation::ALL {
        let op_name = op.name();
        let Some(model_op) = candidate.operations.get(op_name) else {
            continue;
        };
        let Ok(method) = Method::from_bytes(model_op.http_method.as_bytes()) else {
            diffs.push(ModelDiff::new(op_name, "route.http_method", "valid HTTP method", &model_op.http_method));
            continue;
        };
        let sample_path = model_op.request_uri.replace("{resourceArn}", PROBE_ENCODED_RESOURCE_ARN);
        match Route::recognize(&method, &sample_path) {
            Some(route) if route.operation() == op => {}
            Some(other) => {
                diffs.push(ModelDiff::new(op_name, "route.recognize", op_name, other.operation().name()));
            }
            None => {
                diffs.push(ModelDiff::new(
                    op_name,
                    "route.recognize",
                    format!("{} {}", model_op.http_method, model_op.request_uri),
                    "<unrecognized>",
                ));
            }
        }

        // Verify URI parameter binding consistency between requestUri template and input fields
        let mut modeled_uri_params = Vec::new();
        let mut modeled_query_params = BTreeMap::new();
        for (path, field) in &model_op.input_fields {
            if let Some(member) = top_level_member(path, "input") {
                match &field.location {
                    FieldLocation::Uri(loc_name) => {
                        modeled_uri_params.push(loc_name.clone());
                        if !field.required {
                            diffs.push(ModelDiff::new(
                                op_name,
                                format!("{path}.required"),
                                "true (URI template parameter)",
                                "false",
                            ));
                        }
                    }
                    FieldLocation::QueryString(loc_name) => {
                        modeled_query_params.insert(member.to_owned(), loc_name.clone());
                    }
                    FieldLocation::Header(loc_name) => {
                        diffs.push(ModelDiff::new(
                            op_name,
                            format!("{path}.location"),
                            "body|uri|querystring",
                            format!("header:{loc_name}"),
                        ));
                    }
                    FieldLocation::Body(_) => {}
                }
            }
        }
        let mut expected_uri_sorted = model_op.uri_parameters.clone();
        expected_uri_sorted.sort();
        modeled_uri_params.sort();
        if expected_uri_sorted != modeled_uri_params {
            diffs.push(ModelDiff::new(
                op_name,
                "http.uriParameterBindings",
                format!("{expected_uri_sorted:?}"),
                format!("{modeled_uri_params:?}"),
            ));
        }
        if model_op.query_parameters != modeled_query_params {
            diffs.push(ModelDiff::new(
                op_name,
                "http.queryParameterBindings",
                format!("{:?}", model_op.query_parameters),
                format!("{modeled_query_params:?}"),
            ));
        }
    }
}

fn probe_iam_actions(iam_actions: &IamActionSet, diffs: &mut Vec<ModelDiff>) {
    let mut expected_actions = BTreeSet::new();
    for op in Operation::ALL {
        let action = format!("s3vectors:{}", op.name());
        expected_actions.insert(action.clone());
        if !iam_actions.contains(&action) {
            diffs.push(ModelDiff::new(op.name(), "iam.action", &action, "<absent>"));
        }
        if !gateway::serves(&action) {
            diffs.push(ModelDiff::new(op.name(), "gateway.serves", "true", "false"));
        }
    }

    for registered in iam_actions.actions() {
        if registered == "s3vectors:*" {
            continue;
        }
        if !expected_actions.contains(registered) {
            let op_label = registered.strip_prefix("s3vectors:").unwrap_or(registered.as_str());
            diffs.push(ModelDiff::new(op_label, "iam.action", "<absent>", registered.as_str()));
        }
    }
}

fn probe_error_catalog(candidate: &CanonicalServiceModel, diffs: &mut Vec<ModelDiff>) {
    let all_codes = [
        ErrorCode::AccessDenied,
        ErrorCode::Conflict,
        ErrorCode::InternalServer,
        ErrorCode::KmsDisabled,
        ErrorCode::KmsInvalidKeyUsage,
        ErrorCode::KmsInvalidState,
        ErrorCode::KmsNotFound,
        ErrorCode::NotFound,
        ErrorCode::RequestTimeout,
        ErrorCode::ServiceQuotaExceeded,
        ErrorCode::ServiceUnavailable,
        ErrorCode::TooManyRequests,
        ErrorCode::Validation,
    ];

    for code in all_codes {
        let scope = format!("<error:{}>", code.name());
        let Some(model_err) = candidate.error_shapes.get(code.name()) else {
            diffs.push(ModelDiff::new(&scope, "runtime.error_code", code.name(), "<absent in model>"));
            continue;
        };
        if code.status_code().as_u16() != model_err.http_status_code {
            diffs.push(ModelDiff::new(
                &scope,
                "runtime.httpStatusCode",
                code.status_code().as_u16().to_string(),
                model_err.http_status_code.to_string(),
            ));
        }
        let response = ProtocolError::new(code, "probe").into_response();
        let body = serde_json::from_slice::<Value>(response.body());
        let header = response.headers().get("x-amzn-errortype").and_then(|v| v.to_str().ok());
        let body_code = body.as_ref().ok().and_then(|v| v["__type"].as_str());
        for (path, actual) in [("runtime.x-amzn-errortype", header), ("runtime.__type", body_code)] {
            if actual != Some(model_err.code.as_str()) {
                diffs.push(ModelDiff::new(&scope, path, &model_err.code, actual.unwrap_or("<absent>")));
            }
        }
        if response.status() != code.status_code() {
            diffs.push(ModelDiff::new(
                &scope,
                "runtime.response_status",
                code.status_code().as_u16().to_string(),
                response.status().as_u16().to_string(),
            ));
        }
    }
}

fn probe_paginators_against_shapes(candidate: &CanonicalServiceModel, diffs: &mut Vec<ModelDiff>) {
    for (op_name, pag) in &candidate.paginators {
        let Some(op) = candidate.operations.get(op_name) else {
            diffs.push(ModelDiff::new(
                op_name.as_str(),
                "paginator.operation",
                op_name.as_str(),
                "<unknown operation>",
            ));
            continue;
        };
        for in_tok in &pag.input_tokens {
            let path = format!("input.{in_tok}");
            check_paginator_member(
                op_name,
                "paginator.input_token_shape",
                &op.input_fields,
                &path,
                FieldKind::String,
                false,
                diffs,
            );
        }
        for out_tok in &pag.output_tokens {
            let path = format!("output.{out_tok}");
            check_paginator_member(
                op_name,
                "paginator.output_token_shape",
                &op.output_fields,
                &path,
                FieldKind::String,
                false,
                diffs,
            );
        }
        if let Some(limit) = &pag.limit_key {
            let path = format!("input.{limit}");
            check_paginator_member(
                op_name,
                "paginator.limit_key_shape",
                &op.input_fields,
                &path,
                FieldKind::Integer,
                false,
                diffs,
            );
        }
        for result in &pag.result_keys {
            let path = format!("output.{result}");
            check_paginator_member(
                op_name,
                "paginator.result_key_shape",
                &op.output_fields,
                &path,
                FieldKind::List,
                true,
                diffs,
            );
        }
        for non_agg in &pag.non_aggregate_keys {
            let path = format!("output.{non_agg}");
            if !op.output_fields.contains_key(&path) {
                diffs.push(ModelDiff::new(
                    op_name.as_str(),
                    format!("paginator.non_aggregate_keys.{non_agg}"),
                    &path,
                    "<missing on output shape>",
                ));
            }
        }
    }
}

fn check_paginator_member(
    op_name: &str,
    diff_path: &str,
    fields: &BTreeMap<String, CanonicalField>,
    member_path: &str,
    expected_kind: FieldKind,
    expected_required: bool,
    diffs: &mut Vec<ModelDiff>,
) {
    match fields.get(member_path) {
        None => {
            diffs.push(ModelDiff::new(
                op_name,
                diff_path,
                format!("{member_path} ({expected_kind}, required={expected_required})"),
                "<missing on operation shape>",
            ));
        }
        Some(field) if field.kind != expected_kind || field.required != expected_required => {
            diffs.push(ModelDiff::new(
                op_name,
                diff_path,
                format!("{member_path} ({expected_kind}, required={expected_required})"),
                format!("{member_path} ({}, required={})", field.kind, field.required),
            ));
        }
        Some(_) => {}
    }
}

struct OperationFixture {
    operation: Operation,
    method: Method,
    raw_path: &'static str,
    raw_query: Option<&'static str>,
    valid_body: Option<Value>,
    maximal_response: Response,
}

fn active_fixtures() -> Vec<OperationFixture> {
    let tags = BTreeMap::from([("env".to_owned(), "ci".to_owned())]);
    let encryption = EncryptionConfiguration {
        sse_type: Some(SseType::AwsKms),
        kms_key_arn: Some(PROBE_KMS_ARN.to_owned()),
    };
    let metadata_cfg = MetadataConfiguration {
        non_filterable_metadata_keys: vec!["raw_blob".to_owned()],
        text_search_configurations: vec![TextSearchConfiguration {
            metadata_key: "body".to_owned(),
            language: Some("en".to_owned()),
            status: Some("ACTIVE".to_owned()),
        }],
    };

    vec![
        OperationFixture {
            operation: Operation::CreateIndex,
            method: Method::POST,
            raw_path: "/CreateIndex",
            raw_query: None,
            valid_body: Some(json!({
                "vectorBucketName": PROBE_BUCKET,
                "indexName": PROBE_INDEX,
                "dataType": "float32",
                "dimension": 3,
                "distanceMetric": "cosine",
                "metadataConfiguration": {
                    "nonFilterableMetadataKeys": ["raw_blob"],
                    "textSearchConfigurations": [{"metadataKey": "body", "language": "en"}]
                },
                "encryptionConfiguration": {"sseType": "aws:kms", "kmsKeyArn": PROBE_KMS_ARN},
                "tags": {"env": "ci"}
            })),
            maximal_response: Response::CreateIndex(CreateIndexOutput {
                index_arn: PROBE_INDEX_ARN.to_owned(),
            }),
        },
        OperationFixture {
            operation: Operation::CreateVectorBucket,
            method: Method::POST,
            raw_path: "/CreateVectorBucket",
            raw_query: None,
            valid_body: Some(json!({
                "vectorBucketName": PROBE_BUCKET,
                "encryptionConfiguration": {"sseType": "AES256"},
                "tags": {"env": "ci"}
            })),
            maximal_response: Response::CreateVectorBucket(CreateVectorBucketOutput {
                vector_bucket_arn: PROBE_BUCKET_ARN.to_owned(),
            }),
        },
        OperationFixture {
            operation: Operation::DeleteIndex,
            method: Method::POST,
            raw_path: "/DeleteIndex",
            raw_query: None,
            valid_body: Some(json!({"indexArn": PROBE_INDEX_ARN})),
            maximal_response: Response::DeleteIndex(DeleteIndexOutput {}),
        },
        OperationFixture {
            operation: Operation::DeleteVectorBucket,
            method: Method::POST,
            raw_path: "/DeleteVectorBucket",
            raw_query: None,
            valid_body: Some(json!({"vectorBucketArn": PROBE_BUCKET_ARN})),
            maximal_response: Response::DeleteVectorBucket(DeleteVectorBucketOutput {}),
        },
        OperationFixture {
            operation: Operation::DeleteVectorBucketPolicy,
            method: Method::POST,
            raw_path: "/DeleteVectorBucketPolicy",
            raw_query: None,
            valid_body: Some(json!({"vectorBucketName": PROBE_BUCKET})),
            maximal_response: Response::DeleteVectorBucketPolicy(DeleteVectorBucketPolicyOutput {}),
        },
        OperationFixture {
            operation: Operation::DeleteVectors,
            method: Method::POST,
            raw_path: "/DeleteVectors",
            raw_query: None,
            valid_body: Some(json!({"indexArn": PROBE_INDEX_ARN, "keys": ["k1"]})),
            maximal_response: Response::DeleteVectors(DeleteVectorsOutput {}),
        },
        OperationFixture {
            operation: Operation::GetIndex,
            method: Method::POST,
            raw_path: "/GetIndex",
            raw_query: None,
            valid_body: Some(json!({"indexArn": PROBE_INDEX_ARN})),
            maximal_response: Response::GetIndex(GetIndexOutput {
                index: Index {
                    vector_bucket_name: PROBE_BUCKET.to_owned(),
                    index_name: PROBE_INDEX.to_owned(),
                    index_arn: PROBE_INDEX_ARN.to_owned(),
                    creation_time: 1_700_000_000.5,
                    data_type: DataType::Float32,
                    dimension: 3,
                    distance_metric: DistanceMetric::Cosine,
                    metadata_configuration: Some(metadata_cfg),
                    encryption_configuration: Some(encryption.clone()),
                    index_mode: Some(IndexMode::Enhanced),
                },
            }),
        },
        OperationFixture {
            operation: Operation::GetVectorBucket,
            method: Method::POST,
            raw_path: "/GetVectorBucket",
            raw_query: None,
            valid_body: Some(json!({"vectorBucketName": PROBE_BUCKET})),
            maximal_response: Response::GetVectorBucket(GetVectorBucketOutput {
                vector_bucket: VectorBucket {
                    vector_bucket_name: PROBE_BUCKET.to_owned(),
                    vector_bucket_arn: PROBE_BUCKET_ARN.to_owned(),
                    creation_time: 1_700_000_000.5,
                    encryption_configuration: Some(encryption),
                    default_index_mode: Some(IndexMode::Enhanced),
                },
            }),
        },
        OperationFixture {
            operation: Operation::GetVectorBucketPolicy,
            method: Method::POST,
            raw_path: "/GetVectorBucketPolicy",
            raw_query: None,
            valid_body: Some(json!({"vectorBucketArn": PROBE_BUCKET_ARN})),
            maximal_response: Response::GetVectorBucketPolicy(GetVectorBucketPolicyOutput {
                policy: Some("{\"Version\":\"2012-10-17\",\"Statement\":[]}".to_owned()),
            }),
        },
        OperationFixture {
            operation: Operation::GetVectors,
            method: Method::POST,
            raw_path: "/GetVectors",
            raw_query: None,
            valid_body: Some(json!({
                "indexArn": PROBE_INDEX_ARN,
                "keys": ["k1"],
                "returnData": true,
                "returnMetadata": true
            })),
            maximal_response: Response::GetVectors(GetVectorsOutput {
                vectors: vec![GetOutputVector {
                    key: "k1".to_owned(),
                    data: Some(VectorData {
                        float32: vec![0.1, 0.2, 0.3],
                    }),
                    metadata: Some(json!({"tag": "a"})),
                }],
            }),
        },
        OperationFixture {
            operation: Operation::ListIndexes,
            method: Method::POST,
            raw_path: "/ListIndexes",
            raw_query: None,
            valid_body: Some(json!({
                "vectorBucketName": PROBE_BUCKET,
                "maxResults": 10,
                "nextToken": "tok",
                "prefix": "ind"
            })),
            maximal_response: Response::ListIndexes(ListIndexesOutput {
                next_token: Some(NEXT_PAGE_TOKEN.to_owned()),
                indexes: vec![IndexSummary {
                    vector_bucket_name: PROBE_BUCKET.to_owned(),
                    index_name: PROBE_INDEX.to_owned(),
                    index_arn: PROBE_INDEX_ARN.to_owned(),
                    creation_time: 1_700_000_000.0,
                }],
            }),
        },
        OperationFixture {
            operation: Operation::ListTagsForResource,
            method: Method::GET,
            raw_path: "/tags/arn%3Aaws%3As3vectors%3Aus-east-1%3A%3Abucket%2Ftest-bucket%2Findex%2Findex.one",
            raw_query: None,
            valid_body: None,
            maximal_response: Response::ListTagsForResource(ListTagsForResourceOutput { tags }),
        },
        OperationFixture {
            operation: Operation::ListVectorBuckets,
            method: Method::POST,
            raw_path: "/ListVectorBuckets",
            raw_query: None,
            valid_body: Some(json!({
                "maxResults": 10,
                "nextToken": "tok",
                "prefix": "test"
            })),
            maximal_response: Response::ListVectorBuckets(ListVectorBucketsOutput {
                next_token: Some(NEXT_PAGE_TOKEN.to_owned()),
                vector_buckets: vec![VectorBucketSummary {
                    vector_bucket_name: PROBE_BUCKET.to_owned(),
                    vector_bucket_arn: PROBE_BUCKET_ARN.to_owned(),
                    creation_time: 1_700_000_000.0,
                }],
            }),
        },
        OperationFixture {
            operation: Operation::ListVectors,
            method: Method::POST,
            raw_path: "/ListVectors",
            raw_query: None,
            valid_body: Some(json!({
                "indexArn": PROBE_INDEX_ARN,
                "maxResults": 25,
                "nextToken": "tok",
                "segmentCount": 2,
                "segmentIndex": 1,
                "returnData": true,
                "returnMetadata": true
            })),
            maximal_response: Response::ListVectors(ListVectorsOutput {
                next_token: Some(NEXT_PAGE_TOKEN.to_owned()),
                vectors: vec![ListOutputVector {
                    key: "k1".to_owned(),
                    data: Some(VectorData {
                        float32: vec![0.5, 0.25, 0.75],
                    }),
                    metadata: Some(json!({"category": "doc"})),
                }],
            }),
        },
        OperationFixture {
            operation: Operation::PutVectorBucketDefaultIndexMode,
            method: Method::POST,
            raw_path: "/PutVectorBucketDefaultIndexMode",
            raw_query: None,
            valid_body: Some(json!({
                "vectorBucketName": PROBE_BUCKET,
                "defaultIndexMode": "ENHANCED"
            })),
            maximal_response: Response::PutVectorBucketDefaultIndexMode(PutVectorBucketDefaultIndexModeOutput {}),
        },
        OperationFixture {
            operation: Operation::PutVectorBucketPolicy,
            method: Method::POST,
            raw_path: "/PutVectorBucketPolicy",
            raw_query: None,
            valid_body: Some(json!({
                "vectorBucketName": PROBE_BUCKET,
                "policy": "{\"Version\":\"2012-10-17\",\"Statement\":[]}"
            })),
            maximal_response: Response::PutVectorBucketPolicy(PutVectorBucketPolicyOutput {}),
        },
        OperationFixture {
            operation: Operation::PutVectors,
            method: Method::POST,
            raw_path: "/PutVectors",
            raw_query: None,
            valid_body: Some(json!({
                "indexArn": PROBE_INDEX_ARN,
                "vectors": [{
                    "key": "k1",
                    "data": {"float32": [1.0, 2.0, 3.0]},
                    "metadata": {"body": "hello"}
                }]
            })),
            maximal_response: Response::PutVectors(PutVectorsOutput {}),
        },
        OperationFixture {
            operation: Operation::QueryVectors,
            method: Method::POST,
            raw_path: "/QueryVectors",
            raw_query: None,
            valid_body: Some(json!({
                "indexArn": PROBE_INDEX_ARN,
                "topK": 5,
                "queryVector": {"float32": [0.125, 0.25, 0.5]},
                "queryTexts": [{"metadataKey": "body", "text": "hello world"}],
                "returnScores": true,
                "filter": {"tag": {"$eq": "news"}},
                "queryMode": "ENHANCED",
                "returnMetadata": true,
                "returnDistance": true,
                "nextToken": "tok"
            })),
            maximal_response: Response::QueryVectors(QueryVectorsOutput {
                vectors: vec![QueryOutputVector {
                    scores: Some(QueryScores {
                        bm25_scores: vec![Bm25Score {
                            metadata_key: "body".to_owned(),
                            score: 2.5,
                        }],
                        fused: Some(0.032),
                        vector_distance: Some(0.125),
                    }),
                    distance: Some(0.125),
                    key: "k1".to_owned(),
                    metadata: Some(json!({"tag": "news"})),
                }],
                distance_metric: DistanceMetric::Cosine,
                next_token: Some(NEXT_PAGE_TOKEN.to_owned()),
            }),
        },
        OperationFixture {
            operation: Operation::TagResource,
            method: Method::POST,
            raw_path: "/tags/arn%3Aaws%3As3vectors%3Aus-east-1%3A%3Abucket%2Ftest-bucket%2Findex%2Findex.one",
            raw_query: None,
            valid_body: Some(json!({"tags": {"env": "ci"}})),
            maximal_response: Response::TagResource(TagResourceOutput {}),
        },
        OperationFixture {
            operation: Operation::UntagResource,
            method: Method::DELETE,
            raw_path: "/tags/arn%3Aaws%3As3vectors%3Aus-east-1%3A%3Abucket%2Ftest-bucket%2Findex%2Findex.one",
            raw_query: Some("tagKeys=env&tagKeys=team"),
            valid_body: None,
            maximal_response: Response::UntagResource(UntagResourceOutput {}),
        },
        OperationFixture {
            operation: Operation::UpdateIndexMode,
            method: Method::POST,
            raw_path: "/UpdateIndexMode",
            raw_query: None,
            valid_body: Some(json!({
                "indexArn": PROBE_INDEX_ARN,
                "indexMode": "ENHANCED"
            })),
            maximal_response: Response::UpdateIndexMode(UpdateIndexModeOutput {}),
        },
        OperationFixture {
            operation: Operation::UpdateMetadataConfiguration,
            method: Method::POST,
            raw_path: "/UpdateMetadataConfiguration",
            raw_query: None,
            valid_body: Some(json!({
                "indexArn": PROBE_INDEX_ARN,
                "add": {
                    "textSearchConfigurations": [{"metadataKey": "body", "language": "zh"}]
                }
            })),
            maximal_response: Response::UpdateMetadataConfiguration(UpdateMetadataConfigurationOutput {
                index_arn: PROBE_INDEX_ARN.to_owned(),
            }),
        },
    ]
}

// Read DTO fields directly. A serializer sharing a renamed or swapped Serde
// binding with the parser could otherwise reproduce the original wire bytes.
fn verify_parsed_request(fixture: &OperationFixture, request: &Request, diffs: &mut Vec<ModelDiff>) {
    let mut expected = fixture.valid_body.clone().unwrap_or_else(|| json!({}));
    if matches!(
        fixture.operation,
        Operation::TagResource | Operation::ListTagsForResource | Operation::UntagResource
    ) {
        expected["resourceArn"] = json!(PROBE_INDEX_ARN);
    }
    if fixture.operation == Operation::UntagResource {
        expected["tagKeys"] = json!(["env", "team"]);
    }
    let actual = match request {
        Request::CreateIndex(v) => json!({
            "vectorBucketName": v.vector_bucket_name, "indexName": v.index_name, "dataType": v.data_type,
            "dimension": v.dimension, "distanceMetric": v.distance_metric, "metadataConfiguration": v.metadata_configuration,
            "encryptionConfiguration": v.encryption_configuration, "tags": v.tags
        }),
        Request::CreateVectorBucket(v) => json!({
            "vectorBucketName": v.vector_bucket_name, "encryptionConfiguration": v.encryption_configuration, "tags": v.tags
        }),
        Request::DeleteIndex(v) => json!({"indexArn": v.index_arn}),
        Request::DeleteVectorBucket(v) => json!({"vectorBucketArn": v.vector_bucket_arn}),
        Request::DeleteVectorBucketPolicy(v) => json!({"vectorBucketName": v.vector_bucket_name}),
        Request::DeleteVectors(v) => json!({"indexArn": v.index_arn, "keys": v.keys}),
        Request::GetIndex(v) => json!({"indexArn": v.index_arn}),
        Request::GetVectorBucket(v) => json!({"vectorBucketName": v.vector_bucket_name}),
        Request::GetVectorBucketPolicy(v) => json!({"vectorBucketArn": v.vector_bucket_arn}),
        Request::GetVectors(v) => json!({
            "indexArn": v.index_arn, "keys": v.keys, "returnData": v.return_data, "returnMetadata": v.return_metadata
        }),
        Request::ListIndexes(v) => json!({
            "vectorBucketName": v.vector_bucket_name, "maxResults": v.max_results, "nextToken": v.next_token, "prefix": v.prefix
        }),
        Request::ListTagsForResource(v) => json!({"resourceArn": v.resource_arn}),
        Request::ListVectorBuckets(v) => json!({"maxResults": v.max_results, "nextToken": v.next_token, "prefix": v.prefix}),
        Request::ListVectors(v) => json!({
            "indexArn": v.index_arn, "maxResults": v.max_results, "nextToken": v.next_token,
            "segmentCount": v.segment_count, "segmentIndex": v.segment_index,
            "returnData": v.return_data, "returnMetadata": v.return_metadata
        }),
        Request::PutVectorBucketDefaultIndexMode(v) => json!({
            "vectorBucketName": v.vector_bucket_name, "defaultIndexMode": v.default_index_mode
        }),
        Request::PutVectorBucketPolicy(v) => json!({"vectorBucketName": v.vector_bucket_name, "policy": v.policy}),
        Request::PutVectors(v) => json!({"indexArn": v.index_arn, "vectors": v.vectors}),
        Request::QueryVectors(v) => json!({
            "indexArn": v.index_arn, "topK": v.top_k, "queryVector": v.query_vector, "queryTexts": v.query_texts,
            "returnScores": v.return_scores, "filter": v.filter, "queryMode": v.query_mode,
            "returnMetadata": v.return_metadata, "returnDistance": v.return_distance, "nextToken": v.next_token
        }),
        Request::TagResource(v) => json!({"resourceArn": v.resource_arn, "tags": v.tags}),
        Request::UntagResource(v) => json!({"resourceArn": v.resource_arn, "tagKeys": v.tag_keys}),
        Request::UpdateIndexMode(v) => json!({"indexArn": v.index_arn, "indexMode": v.index_mode}),
        Request::UpdateMetadataConfiguration(v) => json!({"indexArn": v.index_arn, "add": v.add}),
    };
    if let Value::Object(members) = expected {
        for (key, expected_value) in members {
            if actual.get(&key) != Some(&expected_value) {
                diffs.push(ModelDiff::new(
                    fixture.operation.name(),
                    format!("runtime.input.{key}"),
                    expected_value.to_string(),
                    actual.get(&key).map_or_else(|| "<absent>".to_owned(), Value::to_string),
                ));
            }
        }
    }
}

fn terminal_page(response: &Response) -> Option<Response> {
    Some(match response {
        Response::ListIndexes(page) => Response::ListIndexes(ListIndexesOutput {
            next_token: None,
            ..page.clone()
        }),
        Response::ListVectorBuckets(page) => Response::ListVectorBuckets(ListVectorBucketsOutput {
            next_token: None,
            ..page.clone()
        }),
        Response::ListVectors(page) => Response::ListVectors(ListVectorsOutput {
            next_token: None,
            ..page.clone()
        }),
        Response::QueryVectors(page) => Response::QueryVectors(QueryVectorsOutput {
            next_token: None,
            ..page.clone()
        }),
        _ => return None,
    })
}

fn verify_page_token(op: &str, output: &Value, expected: Option<&str>, diffs: &mut Vec<ModelDiff>) {
    let actual = output.get("nextToken");
    let expected = expected.map(Value::from);
    if actual != expected.as_ref() {
        let describe = |v: Option<&Value>| v.map_or_else(|| "<omitted>".to_owned(), Value::to_string);
        let path = if expected.is_some() {
            "wire.output.nextToken"
        } else {
            "wire.terminal.nextToken"
        };
        diffs.push(ModelDiff::new(op, path, describe(expected.as_ref()), describe(actual)));
    }
}

fn probe_wire_io_and_validation(candidate: &CanonicalServiceModel, diffs: &mut Vec<ModelDiff>) {
    for fixture in active_fixtures() {
        let op_name = fixture.operation.name();
        let Some(model_op) = candidate.operations.get(op_name) else {
            continue;
        };
        let Some(route) = Route::recognize(&fixture.method, fixture.raw_path) else {
            continue;
        };
        let body_bytes = match &fixture.valid_body {
            Some(val) => serde_json::to_vec(val).unwrap_or_default(),
            None => Vec::new(),
        };
        match route.parse(fixture.raw_query, &body_bytes, PROBE_REGION) {
            Ok(req) if req.operation() == fixture.operation => verify_parsed_request(&fixture, &req, diffs),
            Ok(other) => {
                diffs.push(ModelDiff::new(op_name, "runtime.parse_operation", op_name, other.operation().name()));
            }
            Err(err) => {
                diffs.push(ModelDiff::new(
                    op_name,
                    "runtime.parse_valid_fixture",
                    "Ok(Request)",
                    format!("Err({err})"),
                ));
            }
        }

        // Verify omitting each required body member triggers 400 ValidationException
        if let Some(Value::Object(valid_map)) = &fixture.valid_body {
            for (path, field) in &model_op.input_fields {
                if let Some(member) = top_level_member(path, "input")
                    && let FieldLocation::Body(Some(wire_name)) = &field.location
                    && field.required
                {
                    let mut mutated = valid_map.clone();
                    mutated.remove(wire_name);
                    let mutated_bytes = serde_json::to_vec(&Value::Object(mutated)).unwrap_or_default();
                    match route.parse(fixture.raw_query, &mutated_bytes, PROBE_REGION) {
                        Err(err) if err.code() == ErrorCode::Validation && err.status_code() == StatusCode::BAD_REQUEST => {}
                        other => {
                            diffs.push(ModelDiff::new(
                                op_name,
                                format!("runtime.required_check.{member}"),
                                "Err(400 ValidationException)",
                                format!("{other:?}"),
                            ));
                        }
                    }
                }
            }
        }

        let terminal = terminal_page(&fixture.maximal_response);
        let output = probe_response(op_name, model_op, fixture.maximal_response, diffs);
        if let Some(page) = terminal {
            if let Some(value) = output {
                verify_page_token(op_name, &value, Some(NEXT_PAGE_TOKEN), diffs);
            }
            if let Some(value) = probe_response(op_name, model_op, page, diffs) {
                verify_page_token(op_name, &value, None, diffs);
            }
        }
    }
}

fn probe_response(op_name: &str, model: &CanonicalOperation, response: Response, diffs: &mut Vec<ModelDiff>) -> Option<Value> {
    let http = match response.into_response() {
        Ok(http) => http,
        Err(err) => {
            diffs.push(ModelDiff::new(
                op_name,
                "runtime.serialize_response",
                "Ok(200 Response)",
                format!("Err({err})"),
            ));
            return None;
        }
    };
    if http.status().as_u16() != model.response_code {
        diffs.push(ModelDiff::new(
            op_name,
            "runtime.responseCode",
            model.response_code.to_string(),
            http.status().as_u16().to_string(),
        ));
    }
    if !model.output_fields.keys().any(|k| k != "output") {
        if !http.body().is_empty() {
            diffs.push(ModelDiff::new(
                op_name,
                "runtime.empty_output_body",
                "empty body",
                format!("{} bytes", http.body().len()),
            ));
        }
        return None;
    }
    match serde_json::from_slice::<Value>(http.body()) {
        Ok(value) => {
            verify_wire_value_against_model(op_name, "output", &value, &model.output_fields, diffs);
            Some(value)
        }
        Err(err) => {
            diffs.push(ModelDiff::new(op_name, "runtime.output_json", "valid JSON object", format!("Err({err})")));
            None
        }
    }
}

fn verify_wire_value_against_model(
    op_name: &str,
    current_path: &str,
    value: &Value,
    fields: &BTreeMap<String, CanonicalField>,
    diffs: &mut Vec<ModelDiff>,
) {
    let Some(field) = fields.get(current_path) else {
        diffs.push(ModelDiff::new(
            op_name,
            format!("wire.{current_path}"),
            "<absent in botocore output shape>",
            "present in RustFS serialized response",
        ));
        return;
    };

    match (&field.kind, value) {
        (FieldKind::Document, _) => {}
        (FieldKind::Structure | FieldKind::Union, Value::Object(obj)) => {
            if field.kind == FieldKind::Union && obj.len() != 1 {
                diffs.push(ModelDiff::new(op_name, format!("wire.{current_path}.union"), "1", obj.len().to_string()));
            }
            let mut members = BTreeMap::new();
            for (path, child) in fields {
                if top_level_member(path, current_path).is_some()
                    && let FieldLocation::Body(Some(wire_name)) = &child.location
                {
                    members.insert(wire_name, path);
                    // Every structure member is populated in the maximal fixtures.
                    // Union arms are alternatives and page tokens have their own value checks.
                    if (child.required || (field.kind == FieldKind::Structure && path != "output.nextToken"))
                        && !obj.contains_key(wire_name)
                    {
                        let suffix = if child.required { ".required" } else { "" };
                        diffs.push(ModelDiff::new(op_name, format!("wire.{path}{suffix}"), "present on wire", "<omitted>"));
                    }
                }
            }
            for (key, value) in obj {
                if let Some(path) = members.get(key) {
                    verify_wire_value_against_model(op_name, path, value, fields, diffs);
                } else {
                    diffs.push(ModelDiff::new(
                        op_name,
                        format!("wire.{current_path}.{key}"),
                        "<absent in botocore output shape>",
                        "present in RustFS serialized response",
                    ));
                }
            }
        }
        (FieldKind::List, Value::Array(items)) => {
            let item_path = format!("{current_path}[]");
            for item in items {
                verify_wire_value_against_model(op_name, &item_path, item, fields, diffs);
            }
        }
        (FieldKind::Map, Value::Object(map)) => {
            let val_path = format!("{current_path}.<value>");
            for v in map.values() {
                verify_wire_value_against_model(op_name, &val_path, v, fields, diffs);
            }
        }
        (FieldKind::String, Value::String(s)) => {
            if !field.enum_values.is_empty() && !field.enum_values.iter().any(|e| e == s) {
                diffs.push(ModelDiff::new(
                    op_name,
                    format!("wire.{current_path}.enum"),
                    format!("{:?}", field.enum_values),
                    format!("{s:?}"),
                ));
            }
        }
        (FieldKind::Integer, Value::Number(n)) if n.as_i64().is_some_and(|v| i32::try_from(v).is_ok()) => {}
        (FieldKind::Long, Value::Number(n)) if n.is_i64() => {}
        (FieldKind::Float | FieldKind::Double | FieldKind::Timestamp, Value::Number(_)) => {}
        (FieldKind::Boolean, Value::Bool(_)) => {}
        _ => {
            diffs.push(ModelDiff::new(
                op_name,
                format!("wire.{current_path}.type"),
                field.kind.to_string(),
                format!("{value}"),
            ));
        }
    }
}

fn probe_scoped_differences(candidate: &CanonicalServiceModel, diffs: &mut Vec<ModelDiff>) {
    // 1. Verify every ScopedDifference targets an existing operation and exact field path in the model
    // so stale or misspelled allowlist entries are immediately caught.
    for diff_decl in SCOPED_DIFFERENCES {
        let Some(op) = candidate.operations.get(diff_decl.operation) else {
            diffs.push(ModelDiff::new(
                diff_decl.operation,
                format!("scoped_difference.{}", diff_decl.field_path),
                "operation present in model",
                "<missing operation>",
            ));
            continue;
        };
        if diff_decl.field_path == "operation" {
            continue;
        }
        let exists = if diff_decl.field_path.starts_with("input.") {
            op.input_fields.contains_key(diff_decl.field_path)
        } else if diff_decl.field_path.starts_with("output.") {
            op.output_fields.contains_key(diff_decl.field_path)
        } else {
            false
        };
        if !exists {
            diffs.push(ModelDiff::new(
                diff_decl.operation,
                format!("scoped_difference.{}", diff_decl.field_path),
                "target field present in model",
                "<missing field>",
            ));
        }
    }

    // 2. Actively verify ENHANCED-only mode rejects CLASSIC with 400 ValidationException on all 3 ops
    for (op_name, body, expected_path) in [
        (
            "PutVectorBucketDefaultIndexMode",
            json!({"vectorBucketName": PROBE_BUCKET, "defaultIndexMode": "CLASSIC"}),
            "defaultIndexMode",
        ),
        (
            "UpdateIndexMode",
            json!({"indexArn": PROBE_INDEX_ARN, "indexMode": "CLASSIC"}),
            "indexMode",
        ),
        (
            "QueryVectors",
            json!({"indexArn": PROBE_INDEX_ARN, "topK": 1, "queryVector": {"float32": [1.0]}, "queryMode": "CLASSIC"}),
            "queryMode",
        ),
    ] {
        assert_post_validation_path(op_name, &body, expected_path, diffs);
    }

    // 3. Actively verify public ARN format: 12-digit AWS account ARN is rejected while empty-account ARN succeeds
    assert_post_validation_path(
        "GetVectorBucket",
        &json!({"vectorBucketArn": "arn:aws:s3vectors:us-east-1:123456789012:bucket/test-bucket"}),
        "vectorBucketArn",
        diffs,
    );
    assert_post_validation_path(
        "GetIndex",
        &json!({"indexArn": "arn:aws:s3vectors:us-east-1:123456789012:bucket/test-bucket/index/index.one"}),
        "indexArn",
        diffs,
    );

    // 4. Actively verify default unencrypted bucket & index inheritance wire representation
    if let Some(route) = Route::recognize(&Method::POST, "/CreateVectorBucket") {
        match route.parse(None, br#"{"vectorBucketName":"test-bucket"}"#, PROBE_REGION) {
            Ok(Request::CreateVectorBucket(input)) if input.encryption_configuration.is_none() => {}
            other => {
                diffs.push(ModelDiff::new(
                    "CreateVectorBucket",
                    "scoped_difference.input.encryptionConfiguration",
                    "omitted -> None",
                    format!("{other:?}"),
                ));
            }
        }
    }
    let unencrypted_bucket_bytes = Response::GetVectorBucket(GetVectorBucketOutput {
        vector_bucket: VectorBucket {
            vector_bucket_name: PROBE_BUCKET.to_owned(),
            vector_bucket_arn: PROBE_BUCKET_ARN.to_owned(),
            creation_time: 1.0,
            encryption_configuration: None,
            default_index_mode: Some(IndexMode::Enhanced),
        },
    })
    .body_bytes()
    .unwrap_or_default();
    if let Ok(val) = serde_json::from_slice::<Value>(&unencrypted_bucket_bytes)
        && val["vectorBucket"].get("encryptionConfiguration").is_some()
    {
        diffs.push(ModelDiff::new(
            "GetVectorBucket",
            "scoped_difference.output.vectorBucket.encryptionConfiguration",
            "omitted when unencrypted",
            "serialized on wire",
        ));
    }
}

fn assert_post_validation_path(op_name: &str, body: &Value, expected_field_path: &str, diffs: &mut Vec<ModelDiff>) {
    let raw_path = format!("/{op_name}");
    let Some(route) = Route::recognize(&Method::POST, &raw_path) else {
        return;
    };
    let bytes = serde_json::to_vec(body).unwrap_or_default();
    match route.parse(None, &bytes, PROBE_REGION) {
        Err(err) if err.code() == ErrorCode::Validation && err.status_code() == StatusCode::BAD_REQUEST => {
            if let Ok(err_json) = serde_json::from_slice::<Value>(&err.body_bytes())
                && err_json["fieldList"][0]["path"].as_str() != Some(expected_field_path)
            {
                diffs.push(ModelDiff::new(
                    op_name,
                    format!("scoped_difference.{expected_field_path}.error_path"),
                    expected_field_path,
                    err_json["fieldList"][0]["path"].to_string(),
                ));
            }
        }
        other => {
            diffs.push(ModelDiff::new(
                op_name,
                format!("scoped_difference.{expected_field_path}"),
                "Err(400 ValidationException)",
                format!("{other:?}"),
            ));
        }
    }
}

fn top_level_member<'a>(path: &'a str, root: &str) -> Option<&'a str> {
    let rest = path.strip_prefix(root)?.strip_prefix('.')?;
    if rest.contains('.') || rest.contains('[') {
        return None;
    }
    Some(rest)
}

type IntProbe<'a> = (&'a str, &'a str, fn(i64) -> Value);
type LenProbe<'a> = (&'a str, &'a str, fn(usize) -> Value);
type EnumProbe<'a> = (&'a str, &'a str, fn(&str) -> Value);

fn probe_validation_constraints(candidate: &CanonicalServiceModel, diffs: &mut Vec<ModelDiff>) {
    // Integer range boundaries read directly from candidate model and probed against Route::parse
    let int_probes: &[IntProbe<'_>] = &[
        ("CreateIndex", "input.dimension", |v| {
            json!({
                "vectorBucketName": PROBE_BUCKET,
                "indexName": PROBE_INDEX,
                "dataType": "float32",
                "dimension": v,
                "distanceMetric": "cosine"
            })
        }),
        (
            "ListIndexes",
            "input.maxResults",
            |v| json!({"vectorBucketName": PROBE_BUCKET, "maxResults": v}),
        ),
        ("ListVectorBuckets", "input.maxResults", |v| json!({"maxResults": v})),
        (
            "ListVectors",
            "input.maxResults",
            |v| json!({"indexArn": PROBE_INDEX_ARN, "maxResults": v}),
        ),
        (
            "ListVectors",
            "input.segmentCount",
            |v| json!({"indexArn": PROBE_INDEX_ARN, "segmentCount": v, "segmentIndex": 0}),
        ),
        (
            "ListVectors",
            "input.segmentIndex",
            |v| json!({"indexArn": PROBE_INDEX_ARN, "segmentCount": 16, "segmentIndex": v}),
        ),
        (
            "QueryVectors",
            "input.topK",
            |v| json!({"indexArn": PROBE_INDEX_ARN, "topK": v, "queryVector": {"float32": [1.0]}}),
        ),
    ];

    for (op_name, field_path, build_body) in int_probes {
        let Some(field) = candidate
            .operations
            .get(*op_name)
            .and_then(|op| op.input_fields.get(*field_path))
        else {
            continue;
        };
        if let Some(min) = field.min.as_ref().and_then(serde_json::Number::as_i64) {
            check_post_accepts(op_name, field_path, "min_accept", &build_body(min), true, diffs);
            if let Some(below) = min.checked_sub(1) {
                check_post_accepts(op_name, field_path, "below_min_reject", &build_body(below), false, diffs);
            }
        }
        if let Some(max) = field.max.as_ref().and_then(serde_json::Number::as_i64) {
            check_post_accepts(op_name, field_path, "max_accept", &build_body(max), true, diffs);
            if let Some(above) = max.checked_add(1) {
                check_post_accepts(op_name, field_path, "above_max_reject", &build_body(above), false, diffs);
            }
        }
    }

    // String length & enum boundaries read directly from candidate model and probed against Route::parse
    let str_len_probes: &[LenProbe<'_>] = &[
        (
            "CreateVectorBucket",
            "input.vectorBucketName",
            |len| json!({"vectorBucketName": "b".repeat(len)}),
        ),
        ("CreateIndex", "input.indexName", |len| {
            json!({
                "vectorBucketName": PROBE_BUCKET,
                "indexName": "i".repeat(len),
                "dataType": "float32",
                "dimension": 1,
                "distanceMetric": "cosine"
            })
        }),
        (
            "GetVectors",
            "input.keys[]",
            |len| json!({"indexArn": PROBE_INDEX_ARN, "keys": ["k".repeat(len)]}),
        ),
        (
            "ListIndexes",
            "input.nextToken",
            |len| json!({"vectorBucketName": PROBE_BUCKET, "nextToken": "t".repeat(len)}),
        ),
        (
            "ListIndexes",
            "input.prefix",
            |len| json!({"vectorBucketName": PROBE_BUCKET, "prefix": "p".repeat(len)}),
        ),
        ("ListVectorBuckets", "input.nextToken", |len| json!({"nextToken": "t".repeat(len)})),
        ("ListVectorBuckets", "input.prefix", |len| json!({"prefix": "p".repeat(len)})),
        (
            "ListVectors",
            "input.nextToken",
            |len| json!({"indexArn": PROBE_INDEX_ARN, "nextToken": "t".repeat(len)}),
        ),
        ("QueryVectors", "input.nextToken", |len| {
            json!({
                "indexArn": PROBE_INDEX_ARN,
                "topK": 1,
                "queryVector": {"float32": [1.0]},
                "nextToken": "t".repeat(len)
            })
        }),
        ("QueryVectors", "input.queryTexts[].metadataKey", |len| {
            json!({
                "indexArn": PROBE_INDEX_ARN,
                "topK": 1,
                "queryTexts": [{"metadataKey": "m".repeat(len), "text": "hello"}]
            })
        }),
        ("QueryVectors", "input.queryTexts[].text", |len| {
            json!({
                "indexArn": PROBE_INDEX_ARN,
                "topK": 1,
                "queryTexts": [{"metadataKey": "body", "text": "x".repeat(len)}]
            })
        }),
    ];

    for (op_name, field_path, build_body) in str_len_probes {
        let Some(field) = candidate
            .operations
            .get(*op_name)
            .and_then(|op| op.input_fields.get(*field_path))
        else {
            continue;
        };
        if let Some(min) = field.min.as_ref().and_then(serde_json::Number::as_i64)
            && let Ok(min_usize) = usize::try_from(min)
        {
            check_post_accepts(op_name, field_path, "min_len_accept", &build_body(min_usize), true, diffs);
            if min_usize > 0 {
                check_post_accepts(op_name, field_path, "below_min_len_reject", &build_body(min_usize - 1), false, diffs);
            }
        }
        if let Some(max) = field.max.as_ref().and_then(serde_json::Number::as_i64)
            && let Ok(max_usize) = usize::try_from(max)
        {
            check_post_accepts(op_name, field_path, "max_len_accept", &build_body(max_usize), true, diffs);
            check_post_accepts(op_name, field_path, "above_max_len_reject", &build_body(max_usize + 1), false, diffs);
        }
    }

    // List length boundaries read directly from candidate model and probed against Route::parse
    let list_len_probes: &[LenProbe<'_>] = &[
        ("GetVectors", "input.keys", |len| {
            let keys: Vec<String> = (0..len).map(|i| format!("k{i}")).collect();
            json!({"indexArn": PROBE_INDEX_ARN, "keys": keys})
        }),
        ("DeleteVectors", "input.keys", |len| {
            let keys: Vec<String> = (0..len).map(|i| format!("k{i}")).collect();
            json!({"indexArn": PROBE_INDEX_ARN, "keys": keys})
        }),
        ("PutVectors", "input.vectors", |len| {
            let vecs: Vec<Value> = (0..len)
                .map(|i| json!({"key": format!("k{i}"), "data": {"float32": [1.0]}}))
                .collect();
            json!({"indexArn": PROBE_INDEX_ARN, "vectors": vecs})
        }),
        ("CreateIndex", "input.metadataConfiguration.nonFilterableMetadataKeys", |len| {
            let keys: Vec<String> = (0..len).map(|i| format!("nf{i}")).collect();
            json!({
                "vectorBucketName": PROBE_BUCKET,
                "indexName": PROBE_INDEX,
                "dataType": "float32",
                "dimension": 1,
                "distanceMetric": "cosine",
                "metadataConfiguration": {"nonFilterableMetadataKeys": keys}
            })
        }),
        ("QueryVectors", "input.queryTexts", |len| {
            let qts: Vec<Value> = (0..len)
                .map(|i| json!({"metadataKey": format!("m{i}"), "text": "q"}))
                .collect();
            json!({"indexArn": PROBE_INDEX_ARN, "topK": 1, "queryTexts": qts})
        }),
    ];

    for (op_name, field_path, build_body) in list_len_probes {
        let Some(field) = candidate
            .operations
            .get(*op_name)
            .and_then(|op| op.input_fields.get(*field_path))
        else {
            continue;
        };
        if let Some(min) = field.min.as_ref().and_then(serde_json::Number::as_i64)
            && let Ok(min_usize) = usize::try_from(min)
        {
            check_post_accepts(op_name, field_path, "min_items_accept", &build_body(min_usize), true, diffs);
            if min_usize > 0 {
                check_post_accepts(op_name, field_path, "below_min_items_reject", &build_body(min_usize - 1), false, diffs);
            }
        }
        if let Some(max) = field.max.as_ref().and_then(serde_json::Number::as_i64)
            && let Ok(max_usize) = usize::try_from(max)
        {
            check_post_accepts(op_name, field_path, "max_items_accept", &build_body(max_usize), true, diffs);
            check_post_accepts(op_name, field_path, "above_max_items_reject", &build_body(max_usize + 1), false, diffs);
        }
    }

    // Enum acceptance/rejection probes read directly from candidate model (for unrestricted input enums)
    let enum_probes: &[EnumProbe<'_>] = &[
        ("CreateIndex", "input.dataType", |variant| {
            json!({
                "vectorBucketName": PROBE_BUCKET,
                "indexName": PROBE_INDEX,
                "dataType": variant,
                "dimension": 1,
                "distanceMetric": "cosine"
            })
        }),
        ("CreateIndex", "input.distanceMetric", |variant| {
            json!({
                "vectorBucketName": PROBE_BUCKET,
                "indexName": PROBE_INDEX,
                "dataType": "float32",
                "dimension": 1,
                "distanceMetric": variant
            })
        }),
        ("CreateVectorBucket", "input.encryptionConfiguration.sseType", |variant| {
            if variant == "aws:kms" {
                json!({
                    "vectorBucketName": PROBE_BUCKET,
                    "encryptionConfiguration": {"sseType": variant, "kmsKeyArn": PROBE_KMS_ARN}
                })
            } else {
                json!({
                    "vectorBucketName": PROBE_BUCKET,
                    "encryptionConfiguration": {"sseType": variant}
                })
            }
        }),
        (
            "CreateIndex",
            "input.metadataConfiguration.textSearchConfigurations[].language",
            |variant| {
                json!({
                    "vectorBucketName": PROBE_BUCKET,
                    "indexName": PROBE_INDEX,
                    "dataType": "float32",
                    "dimension": 1,
                    "distanceMetric": "cosine",
                    "metadataConfiguration": {
                        "textSearchConfigurations": [{"metadataKey": "body", "language": variant}]
                    }
                })
            },
        ),
    ];

    for (op_name, field_path, build_body) in enum_probes {
        let Some(field) = candidate
            .operations
            .get(*op_name)
            .and_then(|op| op.input_fields.get(*field_path))
        else {
            continue;
        };
        for variant in &field.enum_values {
            check_post_accepts(op_name, field_path, variant, &build_body(variant), true, diffs);
        }
        check_post_accepts(
            op_name,
            field_path,
            "__UNMODELED_VARIANT__",
            &build_body("__UNMODELED_VARIANT__"),
            false,
            diffs,
        );
    }
}

fn check_post_accepts(
    op_name: &str,
    field_path: &str,
    case_label: &str,
    body: &Value,
    expect_ok: bool,
    diffs: &mut Vec<ModelDiff>,
) {
    let raw_path = format!("/{op_name}");
    let Some(route) = Route::recognize(&Method::POST, &raw_path) else {
        return;
    };
    let bytes = serde_json::to_vec(body).unwrap_or_default();
    let result = route.parse(None, &bytes, PROBE_REGION);
    match (expect_ok, result) {
        (true, Ok(_)) => {}
        (false, Err(err)) if err.code() == ErrorCode::Validation => {}
        (true, Err(err)) => {
            diffs.push(ModelDiff::new(
                op_name,
                format!("runtime.constraint.{field_path}.{case_label}"),
                "Ok(Request)",
                format!("Err({err})"),
            ));
        }
        (false, Ok(_)) => {
            diffs.push(ModelDiff::new(
                op_name,
                format!("runtime.constraint.{field_path}.{case_label}"),
                "Err(400 ValidationException)",
                "Ok(Request)",
            ));
        }
        (false, Err(err)) => {
            diffs.push(ModelDiff::new(
                op_name,
                format!("runtime.constraint.{field_path}.{case_label}"),
                "Err(400 ValidationException)",
                format!("Err({err})"),
            ));
        }
    }
}

#[cfg(test)]
#[path = "probes_tests.rs"]
mod tests;
