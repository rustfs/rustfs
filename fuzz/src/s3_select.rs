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

use std::sync::Arc;

use arbitrary::{Arbitrary, Unstructured};
use rustfs_s3select_api::{
    csv_input_requires_normalization,
    query::{Context as SelectContext, Query as SelectQuery, parser::Parser as SelectParserTrait},
    request::{
        CsvInput, CsvOutput, ExpressionType, FileHeaderInfo, InputSerialization, JsonInput, JsonOutput, JsonType,
        OutputSerialization, SelectObjectContentInput, SelectObjectContentRequest,
    },
};
use rustfs_s3select_query::{
    get_global_db,
    sql::{
        dialect::BoundedRustFsDialect,
        parser::{DefaultParser, ExtParser},
    },
};

use super::{clamp_utf8, shared_runtime};

// ============================================================================
// Target 6: `fuzz_s3_select_sql`
//   - Differential SQL parser equivalence (`DefaultParser` vs `ExtParser`)
//   - Hard DoS bounds: >256 KiB SQL rejection & >1024 projection columns rejection
//   - CSV delimiter/quote normalization classifier (`csv_input_requires_normalization`)
//   - Real DataFusion S3 Select query planner & evaluator over CSV and JSON
// ============================================================================

#[derive(Arbitrary, Debug)]
struct FuzzSelectSpec {
    format_mode: u8,
    query_shape: u8,
    limit_rows: u8,
    min_age: u8,
    field_delim: Option<String>,
    record_delim: Option<String>,
    quote_char: Option<String>,
}

pub fn fuzz_s3_select_sql(data: &[u8]) {
    let parser = DefaultParser::default();
    let dialect = BoundedRustFsDialect::default();

    // 1. Raw SQL expression fuzzing + differential equivalence + DoS boundary enforcement
    if let Ok(raw_sql) = std::str::from_utf8(data) {
        let r_default = parser.parse(raw_sql);
        let r_ext = ExtParser::parse_sql_with_dialect(raw_sql, &dialect);
        assert_eq!(r_default.is_ok(), r_ext.is_ok(), "DefaultParser and ExtParser disagreed on SQL validity");
        if raw_sql.len() > 256 * 1024 {
            assert!(r_default.is_err(), "SQL > 256 KiB must be rejected before AST construction");
        }
        if let Err(err) = r_default {
            // Exercise bounded error-chain traversal (`MAX_ERROR_SOURCE_DEPTH`)
            let _ = err.select_error();
        }
    }

    // 2. Structured CSV normalization + projection width guard + real DataFusion execution
    let Ok(spec) = FuzzSelectSpec::arbitrary(&mut Unstructured::new(data)) else {
        return;
    };

    let csv_cfg = CsvInput {
        file_header_info: Some(FileHeaderInfo::USE),
        field_delimiter: spec.field_delim.as_deref().map(|s| clamp_utf8(s, 4).to_string()),
        record_delimiter: spec.record_delim.as_deref().map(|s| clamp_utf8(s, 4).to_string()),
        quote_character: spec.quote_char.as_deref().map(|s| clamp_utf8(s, 4).to_string()),
        ..Default::default()
    };
    let _ = csv_input_requires_normalization(csv_cfg.quote_character.as_deref(), csv_cfg.quote_escape_character.as_deref());

    let limit = usize::from(spec.limit_rows % 10) + 1;
    let min_age = usize::from(spec.min_age % 50) + 18;
    let is_csv = spec.format_mode % 3 == 0;

    let sql = match spec.query_shape % 5 {
        0 => format!("SELECT * FROM S3Object LIMIT {limit}"),
        1 => "SELECT COUNT(*) FROM S3Object".to_string(),
        2 if is_csv => format!("SELECT name, department FROM S3Object WHERE CAST(age AS INT) >= {min_age} LIMIT {limit}"),
        2 => format!("SELECT s.name FROM S3Object s LIMIT {limit}"),
        3 => "SELECT LOWER('RustFS'), 1 + 2 * 3 FROM S3Object LIMIT 1".to_string(),
        _ => "SELECT _1 FROM S3Object LIMIT 2".to_string(),
    };

    assert!(parser.parse(&sql).is_ok(), "synthesized valid S3 Select SQL must parse: {sql}");

    shared_runtime().block_on(async {
        let input = match spec.format_mode % 3 {
            0 => SelectObjectContentInput {
                bucket: "test-bucket".to_string(),
                expected_bucket_owner: None,
                key: "test.csv".to_string(),
                sse_customer_algorithm: None,
                sse_customer_key: None,
                sse_customer_key_md5: None,
                request: SelectObjectContentRequest {
                    expression: sql.clone(),
                    expression_type: ExpressionType::from("SQL"),
                    input_serialization: InputSerialization {
                        csv: Some(CsvInput {
                            file_header_info: Some(FileHeaderInfo::USE),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    output_serialization: OutputSerialization {
                        csv: Some(CsvOutput::default()),
                        ..Default::default()
                    },
                    request_progress: None,
                    scan_range: None,
                },
            },
            1 => SelectObjectContentInput {
                bucket: "test-bucket".to_string(),
                expected_bucket_owner: None,
                key: "test.json".to_string(),
                sse_customer_algorithm: None,
                sse_customer_key: None,
                sse_customer_key_md5: None,
                request: SelectObjectContentRequest {
                    expression: sql.clone(),
                    expression_type: ExpressionType::from("SQL"),
                    input_serialization: InputSerialization {
                        json: Some(JsonInput {
                            r#type: Some(JsonType::DOCUMENT),
                        }),
                        ..Default::default()
                    },
                    output_serialization: OutputSerialization {
                        json: Some(JsonOutput::default()),
                        ..Default::default()
                    },
                    request_progress: None,
                    scan_range: None,
                },
            },
            _ => SelectObjectContentInput {
                bucket: "test-bucket".to_string(),
                expected_bucket_owner: None,
                key: "test.json".to_string(),
                sse_customer_algorithm: None,
                sse_customer_key: None,
                sse_customer_key_md5: None,
                request: SelectObjectContentRequest {
                    expression: sql.clone(),
                    expression_type: ExpressionType::from("SQL"),
                    input_serialization: InputSerialization {
                        json: Some(JsonInput {
                            r#type: Some(JsonType::LINES),
                        }),
                        ..Default::default()
                    },
                    output_serialization: OutputSerialization {
                        json: Some(JsonOutput::default()),
                        ..Default::default()
                    },
                    request_progress: None,
                    scan_range: None,
                },
            },
        };

        if let Ok(db) = get_global_db(input.clone(), true).await {
            let query = SelectQuery::new(SelectContext { input: Arc::new(input) }, sql);
            if let Ok(state_machine) = db.execute(&query).await {
                let _ = state_machine.result().chunk_result().await;
            }
        }
    });
}

/// Deterministic helper verifying the >1024 projection-column & >256 KiB SQL DoS guards.
pub fn verify_s3_select_dos_guards() {
    let parser = DefaultParser::default();

    let huge_sql = format!("SELECT {} FROM S3Object", "a, ".repeat(90_000) + "z");
    assert!(huge_sql.len() > 256 * 1024);
    assert!(parser.parse(&huge_sql).is_err(), ">256 KiB S3 Select SQL must be rejected");

    let wide_cols: String = (0..1030).map(|i| format!("c{i}")).collect::<Vec<_>>().join(", ");
    let wide_sql = format!("SELECT {wide_cols} FROM S3Object");
    assert!(
        parser.parse(&wide_sql).is_err(),
        ">1024 projection columns in S3 Select SQL must be rejected"
    );
}
