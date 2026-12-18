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

//! Independent Rust baseline specification of the AWS S3 Vectors `2025-07-15` protocol model
//! (`botocore` `d35cf0069c50e5234db964ba441221409cfa79f9`).
//!
//! Kept in pure Rust (independent of `service-2.json` / `paginators-1.json`) so updating or
//! mutating the JSON model artifacts surfaces exact `(operation, field_path, old, new)` diffs,
//! while `probes.rs` verifies live RustFS routes, DTOs, validators, errors, and IAM actions
//! against this baseline.

use super::canonical::{
    CanonicalPaginator, CanonicalServiceModel, FieldKind, FieldLocation, RawMember, RawOperation, RawShape, RawShapeBody,
};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy)]
enum LocSpec {
    Body,
    Uri(&'static str),
    Query(&'static str),
}

impl LocSpec {
    fn into_location(self, name: &str) -> FieldLocation {
        match self {
            Self::Body => FieldLocation::Body(Some(name.to_owned())),
            Self::Uri(name) => FieldLocation::Uri(name.to_owned()),
            Self::Query(name) => FieldLocation::QueryString(name.to_owned()),
        }
    }
}

#[derive(Clone, Copy)]
struct MemberSpec {
    name: &'static str,
    shape: &'static str,
    loc: LocSpec,
}

#[derive(Clone, Copy)]
enum BodySpec {
    Struct {
        union: bool,
        document: bool,
        required: &'static [&'static str],
        members: &'static [MemberSpec],
    },
    List {
        member: &'static str,
        min: Option<i64>,
        max: Option<i64>,
    },
    Map {
        key: &'static str,
        value: &'static str,
    },
    Str {
        enums: &'static [&'static str],
        min: Option<i64>,
        max: Option<i64>,
        pattern: Option<&'static str>,
    },
    Int {
        min: Option<i64>,
        max: Option<i64>,
    },
    Float,
    Bool,
    Timestamp,
}

#[derive(Clone, Copy)]
struct ShapeSpec {
    name: &'static str,
    sensitive: bool,
    exception: Option<(u16, bool)>,
    body: BodySpec,
}

#[derive(Clone, Copy)]
struct OpSpec {
    name: &'static str,
    method: &'static str,
    uri: &'static str,
    response_code: u16,
    input: &'static str,
    output: &'static str,
    errors: &'static [&'static str],
}

#[derive(Clone, Copy)]
struct PaginatorSpec {
    operation: &'static str,
    input_token: Option<&'static str>,
    output_token: Option<&'static str>,
    limit_key: Option<&'static str>,
    result_key: Option<&'static str>,
    non_aggregate_keys: &'static [&'static str],
}

const SHAPES: &[ShapeSpec] = &[
    ShapeSpec {
        name: "AccessDeniedException",
        sensitive: false,
        exception: Some((403, true)),
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["message"],
            members: &[MemberSpec {
                name: "message",
                shape: "ExceptionMessage",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "AnalyzerStatus",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &["ACTIVE", "BUILDING"],
            min: None,
            max: None,
            pattern: None,
        },
    },
    ShapeSpec {
        name: "Bm25Score",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["metadataKey", "score"],
            members: &[
                MemberSpec {
                    name: "metadataKey",
                    shape: "MetadataKey",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "score",
                    shape: "Float",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "Bm25ScoreList",
        sensitive: false,
        exception: None,
        body: BodySpec::List {
            member: "Bm25Score",
            min: None,
            max: None,
        },
    },
    ShapeSpec {
        name: "Boolean",
        sensitive: false,
        exception: None,
        body: BodySpec::Bool,
    },
    ShapeSpec {
        name: "ConflictException",
        sensitive: false,
        exception: Some((409, true)),
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["message"],
            members: &[MemberSpec {
                name: "message",
                shape: "ExceptionMessage",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "CreateIndexInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["indexName", "dataType", "dimension", "distanceMetric"],
            members: &[
                MemberSpec {
                    name: "dataType",
                    shape: "DataType",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "dimension",
                    shape: "Dimension",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "distanceMetric",
                    shape: "DistanceMetric",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "encryptionConfiguration",
                    shape: "EncryptionConfiguration",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "indexName",
                    shape: "IndexName",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "metadataConfiguration",
                    shape: "MetadataConfiguration",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "tags",
                    shape: "TagsMap",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketArn",
                    shape: "VectorBucketArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "CreateIndexOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["indexArn"],
            members: &[MemberSpec {
                name: "indexArn",
                shape: "IndexArn",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "CreateVectorBucketInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["vectorBucketName"],
            members: &[
                MemberSpec {
                    name: "encryptionConfiguration",
                    shape: "EncryptionConfiguration",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "tags",
                    shape: "TagsMap",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "CreateVectorBucketOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["vectorBucketArn"],
            members: &[MemberSpec {
                name: "vectorBucketArn",
                shape: "VectorBucketArn",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "DataType",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &["float32"],
            min: None,
            max: None,
            pattern: None,
        },
    },
    ShapeSpec {
        name: "DeleteIndexInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[
                MemberSpec {
                    name: "indexArn",
                    shape: "IndexArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "indexName",
                    shape: "IndexName",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "DeleteIndexOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[],
        },
    },
    ShapeSpec {
        name: "DeleteVectorBucketInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[
                MemberSpec {
                    name: "vectorBucketArn",
                    shape: "VectorBucketArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "DeleteVectorBucketOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[],
        },
    },
    ShapeSpec {
        name: "DeleteVectorBucketPolicyInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[
                MemberSpec {
                    name: "vectorBucketArn",
                    shape: "VectorBucketArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "DeleteVectorBucketPolicyOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[],
        },
    },
    ShapeSpec {
        name: "DeleteVectorsInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["keys"],
            members: &[
                MemberSpec {
                    name: "indexArn",
                    shape: "IndexArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "indexName",
                    shape: "IndexName",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "keys",
                    shape: "DeleteVectorsInputList",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "DeleteVectorsInputList",
        sensitive: false,
        exception: None,
        body: BodySpec::List {
            member: "VectorKey",
            min: Some(1),
            max: Some(500),
        },
    },
    ShapeSpec {
        name: "DeleteVectorsOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[],
        },
    },
    ShapeSpec {
        name: "Dimension",
        sensitive: false,
        exception: None,
        body: BodySpec::Int {
            min: Some(1),
            max: Some(4096),
        },
    },
    ShapeSpec {
        name: "DistanceMetric",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &["euclidean", "cosine"],
            min: None,
            max: None,
            pattern: None,
        },
    },
    ShapeSpec {
        name: "Document",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: true,
            required: &[],
            members: &[],
        },
    },
    ShapeSpec {
        name: "EncryptionConfiguration",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[
                MemberSpec {
                    name: "kmsKeyArn",
                    shape: "KmsKeyArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "sseType",
                    shape: "SseType",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "ExceptionMessage",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: None,
            max: None,
            pattern: None,
        },
    },
    ShapeSpec {
        name: "Float",
        sensitive: false,
        exception: None,
        body: BodySpec::Float,
    },
    ShapeSpec {
        name: "Float32VectorData",
        sensitive: false,
        exception: None,
        body: BodySpec::List {
            member: "Float",
            min: None,
            max: None,
        },
    },
    ShapeSpec {
        name: "GetIndexInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[
                MemberSpec {
                    name: "indexArn",
                    shape: "IndexArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "indexName",
                    shape: "IndexName",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "GetIndexOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["index"],
            members: &[MemberSpec {
                name: "index",
                shape: "Index",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "GetOutputVector",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["key"],
            members: &[
                MemberSpec {
                    name: "data",
                    shape: "VectorData",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "key",
                    shape: "VectorKey",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "metadata",
                    shape: "VectorMetadata",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "GetVectorBucketInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[
                MemberSpec {
                    name: "vectorBucketArn",
                    shape: "VectorBucketArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "GetVectorBucketLoggingInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[
                MemberSpec {
                    name: "vectorBucketArn",
                    shape: "VectorBucketArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "GetVectorBucketLoggingOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["vectorBucketLoggingStatus"],
            members: &[MemberSpec {
                name: "vectorBucketLoggingStatus",
                shape: "VectorBucketLoggingStatus",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "GetVectorBucketOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["vectorBucket"],
            members: &[MemberSpec {
                name: "vectorBucket",
                shape: "VectorBucket",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "GetVectorBucketPolicyInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[
                MemberSpec {
                    name: "vectorBucketArn",
                    shape: "VectorBucketArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "GetVectorBucketPolicyOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[MemberSpec {
                name: "policy",
                shape: "VectorBucketPolicy",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "GetVectorsInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["keys"],
            members: &[
                MemberSpec {
                    name: "indexArn",
                    shape: "IndexArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "indexName",
                    shape: "IndexName",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "keys",
                    shape: "GetVectorsInputList",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "returnData",
                    shape: "Boolean",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "returnMetadata",
                    shape: "Boolean",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "GetVectorsInputList",
        sensitive: false,
        exception: None,
        body: BodySpec::List {
            member: "VectorKey",
            min: Some(1),
            max: Some(100),
        },
    },
    ShapeSpec {
        name: "GetVectorsOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["vectors"],
            members: &[MemberSpec {
                name: "vectors",
                shape: "GetVectorsOutputList",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "GetVectorsOutputList",
        sensitive: false,
        exception: None,
        body: BodySpec::List {
            member: "GetOutputVector",
            min: None,
            max: None,
        },
    },
    ShapeSpec {
        name: "Index",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[
                "vectorBucketName",
                "indexName",
                "indexArn",
                "creationTime",
                "dataType",
                "dimension",
                "distanceMetric",
            ],
            members: &[
                MemberSpec {
                    name: "creationTime",
                    shape: "Timestamp",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "dataType",
                    shape: "DataType",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "dimension",
                    shape: "Dimension",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "distanceMetric",
                    shape: "DistanceMetric",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "encryptionConfiguration",
                    shape: "EncryptionConfiguration",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "indexArn",
                    shape: "IndexArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "indexMode",
                    shape: "IndexMode",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "indexName",
                    shape: "IndexName",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "metadataConfiguration",
                    shape: "MetadataConfiguration",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "IndexArn",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: None,
            max: None,
            pattern: Some(
                "arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/[a-z0-9][a-z0-9-.]{1,61}[a-z0-9]/index/[a-z0-9][a-z0-9-.]{1,61}[a-z0-9]",
            ),
        },
    },
    ShapeSpec {
        name: "IndexMode",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &["CLASSIC", "ENHANCED"],
            min: None,
            max: None,
            pattern: None,
        },
    },
    ShapeSpec {
        name: "IndexName",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: Some(3),
            max: Some(63),
            pattern: None,
        },
    },
    ShapeSpec {
        name: "IndexSummary",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["vectorBucketName", "indexName", "indexArn", "creationTime"],
            members: &[
                MemberSpec {
                    name: "creationTime",
                    shape: "Timestamp",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "indexArn",
                    shape: "IndexArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "indexName",
                    shape: "IndexName",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "InternalServerException",
        sensitive: false,
        exception: Some((500, false)),
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["message"],
            members: &[MemberSpec {
                name: "message",
                shape: "ExceptionMessage",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "KmsDisabledException",
        sensitive: false,
        exception: Some((400, true)),
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["message"],
            members: &[MemberSpec {
                name: "message",
                shape: "ExceptionMessage",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "KmsInvalidKeyUsageException",
        sensitive: false,
        exception: Some((400, true)),
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["message"],
            members: &[MemberSpec {
                name: "message",
                shape: "ExceptionMessage",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "KmsInvalidStateException",
        sensitive: false,
        exception: Some((400, true)),
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["message"],
            members: &[MemberSpec {
                name: "message",
                shape: "ExceptionMessage",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "KmsKeyArn",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: Some(1),
            max: Some(2048),
            pattern: Some("(arn:aws[-a-z0-9]*:kms:[-a-z0-9]*:[0-9]{12}:key/.+)"),
        },
    },
    ShapeSpec {
        name: "KmsNotFoundException",
        sensitive: false,
        exception: Some((400, true)),
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["message"],
            members: &[MemberSpec {
                name: "message",
                shape: "ExceptionMessage",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "LanguageCode",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &["en", "fr", "es", "pt", "it", "de", "nl", "zh", "ja", "ko"],
            min: None,
            max: None,
            pattern: None,
        },
    },
    ShapeSpec {
        name: "ListIndexesInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[
                MemberSpec {
                    name: "maxResults",
                    shape: "ListIndexesMaxResults",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "nextToken",
                    shape: "ListIndexesNextToken",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "prefix",
                    shape: "ListIndexesPrefix",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketArn",
                    shape: "VectorBucketArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "ListIndexesMaxResults",
        sensitive: false,
        exception: None,
        body: BodySpec::Int {
            min: Some(1),
            max: Some(500),
        },
    },
    ShapeSpec {
        name: "ListIndexesNextToken",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: Some(1),
            max: Some(512),
            pattern: None,
        },
    },
    ShapeSpec {
        name: "ListIndexesOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["indexes"],
            members: &[
                MemberSpec {
                    name: "indexes",
                    shape: "ListIndexesOutputList",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "nextToken",
                    shape: "ListIndexesNextToken",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "ListIndexesOutputList",
        sensitive: false,
        exception: None,
        body: BodySpec::List {
            member: "IndexSummary",
            min: None,
            max: None,
        },
    },
    ShapeSpec {
        name: "ListIndexesPrefix",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: Some(1),
            max: Some(63),
            pattern: None,
        },
    },
    ShapeSpec {
        name: "ListOutputVector",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["key"],
            members: &[
                MemberSpec {
                    name: "data",
                    shape: "VectorData",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "key",
                    shape: "VectorKey",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "metadata",
                    shape: "VectorMetadata",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "ListTagsForResourceInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["resourceArn"],
            members: &[MemberSpec {
                name: "resourceArn",
                shape: "ResourceARN",
                loc: LocSpec::Uri("resourceArn"),
            }],
        },
    },
    ShapeSpec {
        name: "ListTagsForResourceOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["tags"],
            members: &[MemberSpec {
                name: "tags",
                shape: "TagsMap",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "ListVectorBucketsInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[
                MemberSpec {
                    name: "maxResults",
                    shape: "ListVectorBucketsMaxResults",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "nextToken",
                    shape: "ListVectorBucketsNextToken",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "prefix",
                    shape: "ListVectorBucketsPrefix",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "ListVectorBucketsMaxResults",
        sensitive: false,
        exception: None,
        body: BodySpec::Int {
            min: Some(1),
            max: Some(500),
        },
    },
    ShapeSpec {
        name: "ListVectorBucketsNextToken",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: Some(1),
            max: Some(512),
            pattern: None,
        },
    },
    ShapeSpec {
        name: "ListVectorBucketsOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["vectorBuckets"],
            members: &[
                MemberSpec {
                    name: "nextToken",
                    shape: "ListVectorBucketsNextToken",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBuckets",
                    shape: "ListVectorBucketsOutputList",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "ListVectorBucketsOutputList",
        sensitive: false,
        exception: None,
        body: BodySpec::List {
            member: "VectorBucketSummary",
            min: None,
            max: None,
        },
    },
    ShapeSpec {
        name: "ListVectorBucketsPrefix",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: Some(1),
            max: Some(63),
            pattern: None,
        },
    },
    ShapeSpec {
        name: "ListVectorsInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[
                MemberSpec {
                    name: "indexArn",
                    shape: "IndexArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "indexName",
                    shape: "IndexName",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "maxResults",
                    shape: "ListVectorsMaxResults",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "nextToken",
                    shape: "ListVectorsNextToken",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "returnData",
                    shape: "Boolean",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "returnMetadata",
                    shape: "Boolean",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "segmentCount",
                    shape: "ListVectorsSegmentCount",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "segmentIndex",
                    shape: "ListVectorsSegmentIndex",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "ListVectorsMaxResults",
        sensitive: false,
        exception: None,
        body: BodySpec::Int {
            min: Some(1),
            max: Some(1000),
        },
    },
    ShapeSpec {
        name: "ListVectorsNextToken",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: Some(1),
            max: Some(2048),
            pattern: None,
        },
    },
    ShapeSpec {
        name: "ListVectorsOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["vectors"],
            members: &[
                MemberSpec {
                    name: "nextToken",
                    shape: "ListVectorsNextToken",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectors",
                    shape: "ListVectorsOutputList",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "ListVectorsOutputList",
        sensitive: false,
        exception: None,
        body: BodySpec::List {
            member: "ListOutputVector",
            min: None,
            max: None,
        },
    },
    ShapeSpec {
        name: "ListVectorsSegmentCount",
        sensitive: false,
        exception: None,
        body: BodySpec::Int {
            min: Some(1),
            max: Some(16),
        },
    },
    ShapeSpec {
        name: "ListVectorsSegmentIndex",
        sensitive: false,
        exception: None,
        body: BodySpec::Int {
            min: Some(0),
            max: Some(15),
        },
    },
    ShapeSpec {
        name: "LoggingEnabled",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["targetBucket", "targetPrefix", "targetObjectKeyFormat"],
            members: &[
                MemberSpec {
                    name: "targetBucket",
                    shape: "LoggingTargetBucket",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "targetObjectKeyFormat",
                    shape: "TargetObjectKeyFormat",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "targetPrefix",
                    shape: "LoggingTargetPrefix",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "LoggingTargetBucket",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: Some(3),
            max: Some(63),
            pattern: None,
        },
    },
    ShapeSpec {
        name: "LoggingTargetPrefix",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: None,
            max: None,
            pattern: None,
        },
    },
    ShapeSpec {
        name: "MetadataConfiguration",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[
                MemberSpec {
                    name: "nonFilterableMetadataKeys",
                    shape: "NonFilterableMetadataKeys",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "textSearchConfigurations",
                    shape: "MetadataConfigurationTextSearchConfigurationsList",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "MetadataConfigurationAdd",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[MemberSpec {
                name: "textSearchConfigurations",
                shape: "MetadataConfigurationAddTextSearchConfigurationsList",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "MetadataConfigurationAddTextSearchConfigurationsList",
        sensitive: false,
        exception: None,
        body: BodySpec::List {
            member: "TextSearchConfiguration",
            min: Some(0),
            max: Some(10),
        },
    },
    ShapeSpec {
        name: "MetadataConfigurationDelete",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[MemberSpec {
                name: "textSearchConfigurations",
                shape: "TextSearchConfigurationKeys",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "MetadataConfigurationTextSearchConfigurationsList",
        sensitive: false,
        exception: None,
        body: BodySpec::List {
            member: "TextSearchConfiguration",
            min: Some(0),
            max: Some(10),
        },
    },
    ShapeSpec {
        name: "MetadataKey",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: Some(1),
            max: Some(63),
            pattern: None,
        },
    },
    ShapeSpec {
        name: "NonFilterableMetadataKeys",
        sensitive: false,
        exception: None,
        body: BodySpec::List {
            member: "MetadataKey",
            min: Some(0),
            max: Some(10),
        },
    },
    ShapeSpec {
        name: "NotFoundException",
        sensitive: false,
        exception: Some((404, true)),
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["message"],
            members: &[MemberSpec {
                name: "message",
                shape: "ExceptionMessage",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "PartitionDateSource",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &["EventTime", "DeliveryTime"],
            min: None,
            max: None,
            pattern: None,
        },
    },
    ShapeSpec {
        name: "PartitionedPrefix",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["partitionDateSource"],
            members: &[MemberSpec {
                name: "partitionDateSource",
                shape: "PartitionDateSource",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "PutInputVector",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["key", "data"],
            members: &[
                MemberSpec {
                    name: "data",
                    shape: "VectorData",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "key",
                    shape: "VectorKey",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "metadata",
                    shape: "VectorMetadata",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "PutVectorBucketDefaultIndexModeInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["defaultIndexMode"],
            members: &[
                MemberSpec {
                    name: "defaultIndexMode",
                    shape: "IndexMode",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketArn",
                    shape: "VectorBucketArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "PutVectorBucketDefaultIndexModeOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[],
        },
    },
    ShapeSpec {
        name: "PutVectorBucketLoggingInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["vectorBucketLoggingStatus"],
            members: &[
                MemberSpec {
                    name: "vectorBucketArn",
                    shape: "VectorBucketArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketLoggingStatus",
                    shape: "VectorBucketLoggingStatus",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "PutVectorBucketLoggingOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[],
        },
    },
    ShapeSpec {
        name: "PutVectorBucketPolicyInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["policy"],
            members: &[
                MemberSpec {
                    name: "policy",
                    shape: "VectorBucketPolicy",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketArn",
                    shape: "VectorBucketArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "PutVectorBucketPolicyOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[],
        },
    },
    ShapeSpec {
        name: "PutVectorsInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["vectors"],
            members: &[
                MemberSpec {
                    name: "indexArn",
                    shape: "IndexArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "indexName",
                    shape: "IndexName",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectors",
                    shape: "PutVectorsInputList",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "PutVectorsInputList",
        sensitive: false,
        exception: None,
        body: BodySpec::List {
            member: "PutInputVector",
            min: Some(1),
            max: Some(500),
        },
    },
    ShapeSpec {
        name: "PutVectorsOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[],
        },
    },
    ShapeSpec {
        name: "QueryOutputVector",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["key"],
            members: &[
                MemberSpec {
                    name: "distance",
                    shape: "Float",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "key",
                    shape: "VectorKey",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "metadata",
                    shape: "VectorMetadata",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "scores",
                    shape: "QueryScores",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "QueryScores",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[
                MemberSpec {
                    name: "bm25Scores",
                    shape: "Bm25ScoreList",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "fused",
                    shape: "Float",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorDistance",
                    shape: "Float",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "QueryText",
        sensitive: true,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["text", "metadataKey"],
            members: &[
                MemberSpec {
                    name: "metadataKey",
                    shape: "MetadataKey",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "text",
                    shape: "QueryTextString",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "QueryTextList",
        sensitive: false,
        exception: None,
        body: BodySpec::List {
            member: "QueryText",
            min: Some(1),
            max: Some(10),
        },
    },
    ShapeSpec {
        name: "QueryTextString",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: Some(1),
            max: Some(1024),
            pattern: None,
        },
    },
    ShapeSpec {
        name: "QueryVectorsInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["topK"],
            members: &[
                MemberSpec {
                    name: "filter",
                    shape: "Document",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "indexArn",
                    shape: "IndexArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "indexName",
                    shape: "IndexName",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "nextToken",
                    shape: "QueryVectorsNextToken",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "queryMode",
                    shape: "IndexMode",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "queryTexts",
                    shape: "QueryTextList",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "queryVector",
                    shape: "VectorData",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "returnDistance",
                    shape: "Boolean",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "returnMetadata",
                    shape: "Boolean",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "returnScores",
                    shape: "Boolean",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "topK",
                    shape: "TopK",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "QueryVectorsNextToken",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: Some(1),
            max: Some(4096),
            pattern: None,
        },
    },
    ShapeSpec {
        name: "QueryVectorsOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["vectors", "distanceMetric"],
            members: &[
                MemberSpec {
                    name: "distanceMetric",
                    shape: "DistanceMetric",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "nextToken",
                    shape: "QueryVectorsNextToken",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectors",
                    shape: "QueryVectorsOutputList",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "QueryVectorsOutputList",
        sensitive: false,
        exception: None,
        body: BodySpec::List {
            member: "QueryOutputVector",
            min: None,
            max: None,
        },
    },
    ShapeSpec {
        name: "RequestTimeoutException",
        sensitive: false,
        exception: Some((408, true)),
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["message"],
            members: &[MemberSpec {
                name: "message",
                shape: "ExceptionMessage",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "ResourceARN",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: Some(0),
            max: Some(1011),
            pattern: None,
        },
    },
    ShapeSpec {
        name: "ServiceQuotaExceededException",
        sensitive: false,
        exception: Some((402, true)),
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["message"],
            members: &[MemberSpec {
                name: "message",
                shape: "ExceptionMessage",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "ServiceUnavailableException",
        sensitive: false,
        exception: Some((503, false)),
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["message"],
            members: &[MemberSpec {
                name: "message",
                shape: "ExceptionMessage",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "SseType",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &["AES256", "aws:kms"],
            min: None,
            max: None,
            pattern: None,
        },
    },
    ShapeSpec {
        name: "String",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: None,
            max: None,
            pattern: None,
        },
    },
    ShapeSpec {
        name: "TagKey",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: Some(1),
            max: Some(128),
            pattern: Some("([\\p{L}\\p{Z}\\p{N}_.:/=+\\-@]*)"),
        },
    },
    ShapeSpec {
        name: "TagKeyList",
        sensitive: false,
        exception: None,
        body: BodySpec::List {
            member: "TagKey",
            min: None,
            max: None,
        },
    },
    ShapeSpec {
        name: "TagResourceInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["resourceArn", "tags"],
            members: &[
                MemberSpec {
                    name: "resourceArn",
                    shape: "ResourceARN",
                    loc: LocSpec::Uri("resourceArn"),
                },
                MemberSpec {
                    name: "tags",
                    shape: "TagsMap",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "TagResourceOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[],
        },
    },
    ShapeSpec {
        name: "TagValue",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: Some(0),
            max: Some(256),
            pattern: Some("([\\p{L}\\p{Z}\\p{N}_.:/=+\\-@]*)"),
        },
    },
    ShapeSpec {
        name: "TagsMap",
        sensitive: false,
        exception: None,
        body: BodySpec::Map {
            key: "TagKey",
            value: "TagValue",
        },
    },
    ShapeSpec {
        name: "TargetObjectKeyFormat",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["partitionedPrefix"],
            members: &[MemberSpec {
                name: "partitionedPrefix",
                shape: "PartitionedPrefix",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "TextSearchConfiguration",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["metadataKey"],
            members: &[
                MemberSpec {
                    name: "language",
                    shape: "LanguageCode",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "metadataKey",
                    shape: "MetadataKey",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "status",
                    shape: "AnalyzerStatus",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "TextSearchConfigurationKey",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["metadataKey"],
            members: &[MemberSpec {
                name: "metadataKey",
                shape: "MetadataKey",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "TextSearchConfigurationKeys",
        sensitive: false,
        exception: None,
        body: BodySpec::List {
            member: "TextSearchConfigurationKey",
            min: Some(1),
            max: Some(10),
        },
    },
    ShapeSpec {
        name: "Timestamp",
        sensitive: false,
        exception: None,
        body: BodySpec::Timestamp,
    },
    ShapeSpec {
        name: "TooManyRequestsException",
        sensitive: false,
        exception: Some((429, true)),
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["message"],
            members: &[MemberSpec {
                name: "message",
                shape: "ExceptionMessage",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "TopK",
        sensitive: false,
        exception: None,
        body: BodySpec::Int { min: Some(1), max: None },
    },
    ShapeSpec {
        name: "UntagResourceInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["resourceArn", "tagKeys"],
            members: &[
                MemberSpec {
                    name: "resourceArn",
                    shape: "ResourceARN",
                    loc: LocSpec::Uri("resourceArn"),
                },
                MemberSpec {
                    name: "tagKeys",
                    shape: "TagKeyList",
                    loc: LocSpec::Query("tagKeys"),
                },
            ],
        },
    },
    ShapeSpec {
        name: "UntagResourceOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[],
        },
    },
    ShapeSpec {
        name: "UpdateIndexModeInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["indexMode"],
            members: &[
                MemberSpec {
                    name: "indexArn",
                    shape: "IndexArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "indexMode",
                    shape: "IndexMode",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "indexName",
                    shape: "IndexName",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "UpdateIndexModeOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[],
        },
    },
    ShapeSpec {
        name: "UpdateMetadataConfigurationInput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[
                MemberSpec {
                    name: "add",
                    shape: "MetadataConfigurationAdd",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "delete",
                    shape: "MetadataConfigurationDelete",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "indexArn",
                    shape: "IndexArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "indexName",
                    shape: "IndexName",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "UpdateMetadataConfigurationOutput",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["indexArn"],
            members: &[MemberSpec {
                name: "indexArn",
                shape: "IndexArn",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "ValidationException",
        sensitive: false,
        exception: Some((400, true)),
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["message"],
            members: &[
                MemberSpec {
                    name: "fieldList",
                    shape: "ValidationExceptionFieldList",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "message",
                    shape: "String",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "ValidationExceptionField",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["path", "message"],
            members: &[
                MemberSpec {
                    name: "message",
                    shape: "String",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "path",
                    shape: "String",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "ValidationExceptionFieldList",
        sensitive: false,
        exception: None,
        body: BodySpec::List {
            member: "ValidationExceptionField",
            min: None,
            max: None,
        },
    },
    ShapeSpec {
        name: "VectorBucket",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["vectorBucketName", "vectorBucketArn", "creationTime"],
            members: &[
                MemberSpec {
                    name: "creationTime",
                    shape: "Timestamp",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "defaultIndexMode",
                    shape: "IndexMode",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "encryptionConfiguration",
                    shape: "EncryptionConfiguration",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketArn",
                    shape: "VectorBucketArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "VectorBucketArn",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: None,
            max: None,
            pattern: Some("arn:aws[-a-z0-9]*:s3vectors:[a-z0-9-]+:[0-9]{12}:bucket/[a-z0-9][a-z0-9-.]{1,61}[a-z0-9]"),
        },
    },
    ShapeSpec {
        name: "VectorBucketLoggingStatus",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &[],
            members: &[MemberSpec {
                name: "loggingEnabled",
                shape: "LoggingEnabled",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "VectorBucketName",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: Some(3),
            max: Some(63),
            pattern: None,
        },
    },
    ShapeSpec {
        name: "VectorBucketPolicy",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: None,
            max: None,
            pattern: None,
        },
    },
    ShapeSpec {
        name: "VectorBucketSummary",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: false,
            required: &["vectorBucketName", "vectorBucketArn", "creationTime"],
            members: &[
                MemberSpec {
                    name: "creationTime",
                    shape: "Timestamp",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketArn",
                    shape: "VectorBucketArn",
                    loc: LocSpec::Body,
                },
                MemberSpec {
                    name: "vectorBucketName",
                    shape: "VectorBucketName",
                    loc: LocSpec::Body,
                },
            ],
        },
    },
    ShapeSpec {
        name: "VectorData",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: true,
            document: false,
            required: &[],
            members: &[MemberSpec {
                name: "float32",
                shape: "Float32VectorData",
                loc: LocSpec::Body,
            }],
        },
    },
    ShapeSpec {
        name: "VectorKey",
        sensitive: false,
        exception: None,
        body: BodySpec::Str {
            enums: &[],
            min: Some(1),
            max: Some(1024),
            pattern: None,
        },
    },
    ShapeSpec {
        name: "VectorMetadata",
        sensitive: false,
        exception: None,
        body: BodySpec::Struct {
            union: false,
            document: true,
            required: &[],
            members: &[],
        },
    },
];

const OPERATIONS: &[OpSpec] = &[
    OpSpec {
        name: "CreateIndex",
        method: "POST",
        uri: "/CreateIndex",
        response_code: 200,
        input: "CreateIndexInput",
        output: "CreateIndexOutput",
        errors: &[
            "AccessDeniedException",
            "ConflictException",
            "InternalServerException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceQuotaExceededException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "CreateVectorBucket",
        method: "POST",
        uri: "/CreateVectorBucket",
        response_code: 200,
        input: "CreateVectorBucketInput",
        output: "CreateVectorBucketOutput",
        errors: &[
            "AccessDeniedException",
            "ConflictException",
            "InternalServerException",
            "RequestTimeoutException",
            "ServiceQuotaExceededException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "DeleteIndex",
        method: "POST",
        uri: "/DeleteIndex",
        response_code: 200,
        input: "DeleteIndexInput",
        output: "DeleteIndexOutput",
        errors: &[
            "AccessDeniedException",
            "InternalServerException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "DeleteVectorBucket",
        method: "POST",
        uri: "/DeleteVectorBucket",
        response_code: 200,
        input: "DeleteVectorBucketInput",
        output: "DeleteVectorBucketOutput",
        errors: &[
            "AccessDeniedException",
            "ConflictException",
            "InternalServerException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "DeleteVectorBucketPolicy",
        method: "POST",
        uri: "/DeleteVectorBucketPolicy",
        response_code: 200,
        input: "DeleteVectorBucketPolicyInput",
        output: "DeleteVectorBucketPolicyOutput",
        errors: &[
            "AccessDeniedException",
            "InternalServerException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "DeleteVectors",
        method: "POST",
        uri: "/DeleteVectors",
        response_code: 200,
        input: "DeleteVectorsInput",
        output: "DeleteVectorsOutput",
        errors: &[
            "AccessDeniedException",
            "InternalServerException",
            "KmsDisabledException",
            "KmsInvalidKeyUsageException",
            "KmsInvalidStateException",
            "KmsNotFoundException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "GetIndex",
        method: "POST",
        uri: "/GetIndex",
        response_code: 200,
        input: "GetIndexInput",
        output: "GetIndexOutput",
        errors: &[
            "AccessDeniedException",
            "InternalServerException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "GetVectorBucket",
        method: "POST",
        uri: "/GetVectorBucket",
        response_code: 200,
        input: "GetVectorBucketInput",
        output: "GetVectorBucketOutput",
        errors: &[
            "AccessDeniedException",
            "InternalServerException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "GetVectorBucketLogging",
        method: "POST",
        uri: "/GetVectorBucketLogging",
        response_code: 200,
        input: "GetVectorBucketLoggingInput",
        output: "GetVectorBucketLoggingOutput",
        errors: &[
            "AccessDeniedException",
            "InternalServerException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "GetVectorBucketPolicy",
        method: "POST",
        uri: "/GetVectorBucketPolicy",
        response_code: 200,
        input: "GetVectorBucketPolicyInput",
        output: "GetVectorBucketPolicyOutput",
        errors: &[
            "AccessDeniedException",
            "InternalServerException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "GetVectors",
        method: "POST",
        uri: "/GetVectors",
        response_code: 200,
        input: "GetVectorsInput",
        output: "GetVectorsOutput",
        errors: &[
            "AccessDeniedException",
            "InternalServerException",
            "KmsDisabledException",
            "KmsInvalidKeyUsageException",
            "KmsInvalidStateException",
            "KmsNotFoundException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "ListIndexes",
        method: "POST",
        uri: "/ListIndexes",
        response_code: 200,
        input: "ListIndexesInput",
        output: "ListIndexesOutput",
        errors: &[
            "AccessDeniedException",
            "InternalServerException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "ListTagsForResource",
        method: "GET",
        uri: "/tags/{resourceArn}",
        response_code: 200,
        input: "ListTagsForResourceInput",
        output: "ListTagsForResourceOutput",
        errors: &[
            "AccessDeniedException",
            "InternalServerException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "ListVectorBuckets",
        method: "POST",
        uri: "/ListVectorBuckets",
        response_code: 200,
        input: "ListVectorBucketsInput",
        output: "ListVectorBucketsOutput",
        errors: &[
            "AccessDeniedException",
            "InternalServerException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "ListVectors",
        method: "POST",
        uri: "/ListVectors",
        response_code: 200,
        input: "ListVectorsInput",
        output: "ListVectorsOutput",
        errors: &[
            "AccessDeniedException",
            "InternalServerException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "PutVectorBucketDefaultIndexMode",
        method: "POST",
        uri: "/PutVectorBucketDefaultIndexMode",
        response_code: 200,
        input: "PutVectorBucketDefaultIndexModeInput",
        output: "PutVectorBucketDefaultIndexModeOutput",
        errors: &[
            "AccessDeniedException",
            "InternalServerException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "PutVectorBucketLogging",
        method: "POST",
        uri: "/PutVectorBucketLogging",
        response_code: 200,
        input: "PutVectorBucketLoggingInput",
        output: "PutVectorBucketLoggingOutput",
        errors: &[
            "AccessDeniedException",
            "ConflictException",
            "InternalServerException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "PutVectorBucketPolicy",
        method: "POST",
        uri: "/PutVectorBucketPolicy",
        response_code: 200,
        input: "PutVectorBucketPolicyInput",
        output: "PutVectorBucketPolicyOutput",
        errors: &[
            "AccessDeniedException",
            "InternalServerException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "PutVectors",
        method: "POST",
        uri: "/PutVectors",
        response_code: 200,
        input: "PutVectorsInput",
        output: "PutVectorsOutput",
        errors: &[
            "AccessDeniedException",
            "InternalServerException",
            "KmsDisabledException",
            "KmsInvalidKeyUsageException",
            "KmsInvalidStateException",
            "KmsNotFoundException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceQuotaExceededException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "QueryVectors",
        method: "POST",
        uri: "/QueryVectors",
        response_code: 200,
        input: "QueryVectorsInput",
        output: "QueryVectorsOutput",
        errors: &[
            "AccessDeniedException",
            "InternalServerException",
            "KmsDisabledException",
            "KmsInvalidKeyUsageException",
            "KmsInvalidStateException",
            "KmsNotFoundException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "TagResource",
        method: "POST",
        uri: "/tags/{resourceArn}",
        response_code: 200,
        input: "TagResourceInput",
        output: "TagResourceOutput",
        errors: &[
            "AccessDeniedException",
            "ConflictException",
            "InternalServerException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "UntagResource",
        method: "DELETE",
        uri: "/tags/{resourceArn}",
        response_code: 200,
        input: "UntagResourceInput",
        output: "UntagResourceOutput",
        errors: &[
            "AccessDeniedException",
            "ConflictException",
            "InternalServerException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "UpdateIndexMode",
        method: "POST",
        uri: "/UpdateIndexMode",
        response_code: 200,
        input: "UpdateIndexModeInput",
        output: "UpdateIndexModeOutput",
        errors: &[
            "AccessDeniedException",
            "InternalServerException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
    OpSpec {
        name: "UpdateMetadataConfiguration",
        method: "POST",
        uri: "/UpdateMetadataConfiguration",
        response_code: 200,
        input: "UpdateMetadataConfigurationInput",
        output: "UpdateMetadataConfigurationOutput",
        errors: &[
            "AccessDeniedException",
            "ConflictException",
            "InternalServerException",
            "NotFoundException",
            "RequestTimeoutException",
            "ServiceUnavailableException",
            "TooManyRequestsException",
            "ValidationException",
        ],
    },
];

const PAGINATORS: &[PaginatorSpec] = &[
    PaginatorSpec {
        operation: "ListIndexes",
        input_token: Some("nextToken"),
        output_token: Some("nextToken"),
        limit_key: Some("maxResults"),
        result_key: Some("indexes"),
        non_aggregate_keys: &[],
    },
    PaginatorSpec {
        operation: "ListVectorBuckets",
        input_token: Some("nextToken"),
        output_token: Some("nextToken"),
        limit_key: Some("maxResults"),
        result_key: Some("vectorBuckets"),
        non_aggregate_keys: &[],
    },
    PaginatorSpec {
        operation: "ListVectors",
        input_token: Some("nextToken"),
        output_token: Some("nextToken"),
        limit_key: Some("maxResults"),
        result_key: Some("vectors"),
        non_aggregate_keys: &[],
    },
    PaginatorSpec {
        operation: "QueryVectors",
        input_token: Some("nextToken"),
        output_token: Some("nextToken"),
        limit_key: None,
        result_key: Some("vectors"),
        non_aggregate_keys: &["distanceMetric"],
    },
];

pub(super) fn rustfs_baseline_model() -> CanonicalServiceModel {
    let metadata = BTreeMap::from([
        ("apiVersion".to_owned(), "2025-07-15".to_owned()),
        ("protocol".to_owned(), "rest-json".to_owned()),
        ("serviceId".to_owned(), "S3Vectors".to_owned()),
        ("signatureVersion".to_owned(), "v4".to_owned()),
        ("signingName".to_owned(), "s3vectors".to_owned()),
        ("uid".to_owned(), "s3vectors-2025-07-15".to_owned()),
    ]);

    let mut raw_shapes = BTreeMap::new();
    for spec in SHAPES {
        let body = match spec.body {
            BodySpec::Struct {
                union,
                document,
                required,
                members,
            } => RawShapeBody::Structure {
                union,
                document,
                required: required.iter().map(|s| (*s).to_owned()).collect(),
                members: members
                    .iter()
                    .map(|m| {
                        (
                            m.name.to_owned(),
                            RawMember {
                                shape: m.shape.to_owned(),
                                location: m.loc.into_location(m.name),
                                sensitive: false,
                            },
                        )
                    })
                    .collect(),
            },
            BodySpec::List { member, min, max } => RawShapeBody::List {
                member: member.to_owned(),
                min,
                max,
            },
            BodySpec::Map { key, value } => RawShapeBody::Map {
                key: key.to_owned(),
                value: value.to_owned(),
                min: None,
                max: None,
            },
            BodySpec::Str {
                enums,
                min,
                max,
                pattern,
            } => RawShapeBody::String {
                enum_values: enums.iter().map(|s| (*s).to_owned()).collect(),
                min,
                max,
                pattern: pattern.map(ToOwned::to_owned),
            },
            BodySpec::Int { min, max } => RawShapeBody::Number {
                kind: FieldKind::Integer,
                min: min.map(Into::into),
                max: max.map(Into::into),
            },
            BodySpec::Float => RawShapeBody::Number {
                kind: FieldKind::Float,
                min: None,
                max: None,
            },
            BodySpec::Bool => RawShapeBody::Boolean,
            BodySpec::Timestamp => RawShapeBody::Timestamp,
        };
        raw_shapes.insert(
            spec.name.to_owned(),
            RawShape {
                sensitive: spec.sensitive,
                exception: spec.exception.map(|(status, sender)| (spec.name.to_owned(), status, sender)),
                body,
            },
        );
    }

    let mut raw_ops = BTreeMap::new();
    for op in OPERATIONS {
        raw_ops.insert(
            op.name.to_owned(),
            RawOperation {
                http_method: op.method.to_owned(),
                request_uri: op.uri.to_owned(),
                response_code: op.response_code,
                input_shape: Some(op.input.to_owned()),
                output_shape: Some(op.output.to_owned()),
                errors: op.errors.iter().map(|s| (*s).to_owned()).collect::<BTreeSet<_>>(),
            },
        );
    }

    let mut paginators = BTreeMap::new();
    for pag in PAGINATORS {
        paginators.insert(
            pag.operation.to_owned(),
            CanonicalPaginator {
                input_tokens: pag.input_token.into_iter().map(ToOwned::to_owned).collect(),
                output_tokens: pag.output_token.into_iter().map(ToOwned::to_owned).collect(),
                limit_key: pag.limit_key.map(ToOwned::to_owned),
                result_keys: pag.result_key.into_iter().map(ToOwned::to_owned).collect(),
                more_results: None,
                non_aggregate_keys: pag.non_aggregate_keys.iter().map(|s| (*s).to_owned()).collect(),
            },
        );
    }

    CanonicalServiceModel::build(metadata, &raw_shapes, &raw_ops, paginators)
        .expect("static RustFS S3 Vectors 2025-07-15 baseline specification is self-consistent")
}
