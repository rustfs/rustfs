// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! What the S3 Tables dispatcher and route reader accept before any store is touched.

use super::*;
use crate::runtime_sources::ServerContextSlot;
use proptest::prelude::*;
use std::time::Duration;

#[test]
fn gateway_assembly_builds() {
    let dialect = dialect();
    assert!(dialect.is_ok(), "dialect assembly failed: {:?}", dialect.err());
    let assembly = assemble(TablesAssembly {
        server_ctx: ServerContextSlot::new(),
        root_access_key: "prodhttptablesroot".to_owned(),
        root_secret_key: "prod-http-tables-root-secret".to_owned(),
        region: Some("us-east-1".to_owned()),
        body_read_timeout: Duration::from_secs(1),
    });
    if let Err(error) = assembly {
        panic!("gateway assembly failed: {error:?}");
    }
}

#[test]
fn table_bucket_paths_decode_the_arn_segment() {
    let arn = "arn:aws:s3tables:us-east-1:123456789012:bucket/tables-01";
    let encoded = "arn%3Aaws%3As3tables%3Aus-east-1%3A123456789012%3Abucket%2Ftables-01";
    assert_eq!(
        table_bucket_name(&format!("/buckets/{encoded}"), "us-east-1").as_deref(),
        Some("tables-01")
    );
    assert_eq!(
        table_bucket_name(&format!("/buckets/{arn}"), "us-east-1").as_deref(),
        Some("tables-01"),
        "the decoded segment is accepted whether the caller percent-encodes the ARN or not"
    );
    assert_eq!(table_bucket_name("/buckets/", "us-east-1"), None);
    assert_eq!(
        table_bucket_name("/tags/arn%3Aaws%3As3tables%3Aus-east-1%3A1%3Abucket%2Ft", "us-east-1"),
        None
    );
}

#[test]
fn table_bucket_paths_reject_another_region() {
    let encoded = "arn%3Aaws%3As3tables%3Aeu-west-1%3A123456789012%3Abucket%2Ftables-01";
    assert_eq!(table_bucket_name(&format!("/buckets/{encoded}"), "us-east-1"), None);
}

#[test]
fn only_the_four_control_plane_operations_are_admitted() {
    for name in NAMES {
        assert!(serves(name), "{name}");
    }
    assert!(!serves("s3tables:CreateNamespace"));
    assert!(!serves("s3tables:GetTable"));
    assert!(!serves("s3:ListBuckets"));
}

#[test]
fn the_dispatcher_recognises_the_s3tables_credential_scope() {
    let header = http::Request::builder()
        .header(
            http::header::AUTHORIZATION,
            "AWS4-HMAC-SHA256 Credential=AKID/20150830/us-east-1/s3tables/aws4_request, SignedHeaders=host, Signature=00",
        )
        .body(())
        .expect("request");
    assert!(super::super::vector::claims_scope_service(&header, "s3tables"));
    assert!(!super::super::vector::claims_scope_service(&header, "s3vectors"));

    let vector = http::Request::builder()
        .header(
            http::header::AUTHORIZATION,
            "AWS4-HMAC-SHA256 Credential=AKID/20150830/us-east-1/s3vectors/aws4_request, SignedHeaders=host, Signature=00",
        )
        .body(())
        .expect("request");
    assert!(!super::super::vector::claims_scope_service(&vector, "s3tables"));
    assert!(super::super::vector::claims_scope_service(&vector, "s3vectors"));
}

#[test]
fn only_the_control_plane_paths_with_the_s3tables_scope_are_claimed() {
    let request = |path: &str, service: &str| {
        http::Request::builder()
            .uri(path)
            .header(
                http::header::AUTHORIZATION,
                format!(
                    "AWS4-HMAC-SHA256 Credential=AKID/20150830/us-east-1/{service}/aws4_request, SignedHeaders=host, Signature=00"
                ),
            )
            .body(())
            .expect("request")
    };
    for path in [
        "/buckets",
        "/buckets/arn%3Aaws%3As3tables%3Aus-east-1%3A1%3Abucket%2Ftables-01",
    ] {
        assert!(claims_tables_control_plane(&request(path, "s3tables")), "{path}");
    }
    // Iceberg catalog clients sign with `s3tables` on their own paths; those stay on the S3 stack.
    assert!(!claims_tables_control_plane(&request("/iceberg/v1/config", "s3tables")));
    assert!(!claims_tables_control_plane(&request("/buckets", "s3")));
    assert!(!claims_tables_control_plane(&request("/buckets/tables-01", "s3vectors")));
}

#[test]
fn s3_shaped_requests_on_a_buckets_bucket_stay_on_the_s3_stack() {
    let scope = |method: http::Method, uri: &str| {
        http::Request::builder()
            .method(method)
            .uri(uri)
            .header(
                http::header::AUTHORIZATION,
                "AWS4-HMAC-SHA256 Credential=AKID/20150830/us-east-1/s3tables/aws4_request, SignedHeaders=host, Signature=00",
            )
            .body(())
            .expect("request")
    };
    // S3 ListObjects/ListObjectsV2 on a bucket literally named `buckets`.
    assert!(!claims_tables_control_plane(&scope(http::Method::GET, "/buckets?list-type=2")));
    assert!(!claims_tables_control_plane(&scope(http::Method::GET, "/buckets?max-keys=10")));
    // S3 CreateBucket has no body; CreateTableBucket sends a JSON body.
    assert!(!claims_tables_control_plane(&scope(http::Method::PUT, "/buckets")));
    let with_body = {
        let mut request = scope(http::Method::PUT, "/buckets");
        request
            .headers_mut()
            .insert(http::header::CONTENT_LENGTH, http::HeaderValue::from_static("27"));
        request
    };
    assert!(claims_tables_control_plane(&with_body));
    // Object paths under `buckets` are claimed only when they name a table ARN.
    assert!(!claims_tables_control_plane(&scope(http::Method::GET, "/buckets/photo.jpg")));
    assert!(claims_tables_control_plane(&scope(
        http::Method::GET,
        "/buckets/arn%3Aaws%3As3tables%3Aus-east-1%3A123456789012%3Abucket%2Ftables-01"
    )));
}

#[test]
fn list_type_filter_selects_customer_table_buckets() {
    for (query, expected) in [("", true), ("type=customer", true), ("type=aws", false)] {
        assert_eq!(
            list_type_includes_customer(&QueryParameters::parse(query)).expect("valid type"),
            expected,
            "{query}"
        );
    }
    assert!(list_type_includes_customer(&QueryParameters::parse("type=other")).is_err());
}

#[test]
fn create_table_bucket_rejects_unknown_request_fields() {
    let error = serde_json::from_str::<CreateTableBucketRequest>(
        r#"{"name":"tables","encryptionConfiguration":{"sseAlgorithm":"AES256"}}"#,
    )
    .expect_err("unsupported request fields must be rejected");
    assert!(error.to_string().contains("unknown field"), "{error}");
}

proptest! {
    #[test]
    fn table_bucket_paths_handle_malformed_and_boundary_input(
        data in proptest::collection::vec(any::<u8>(), 0..256)
    ) {
        let path = format!("/buckets/{}", String::from_utf8_lossy(&data));
        if let Some(name) = table_bucket_name(&path, "us-east-1") {
            prop_assert!(!name.is_empty());
        }
    }
}
