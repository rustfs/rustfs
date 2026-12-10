// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Host gateway assembly and identity-error sanitization tests for S3 Tables.
//! Pure protocol, route-claiming, and ARN tests live in `rustfs_s3tables_protocol::s3tables`.

use super::*;
use crate::runtime_sources::ServerContextSlot;
use rustfs_s3_types::{S3Error, S3ErrorCode};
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
fn request_identity_errors_do_not_echo_internal_s3_messages() {
    let mut bad = S3Error::with_message(S3ErrorCode::InvalidArgument, "internal key slot /secret/ak");
    bad.set_status_code(http::StatusCode::BAD_REQUEST);
    let mapped = request_identity_error(bad);
    assert_eq!(mapped.message(), "the request identity is invalid");
    assert!(!mapped.message().contains("/secret/ak"));

    let mut denied = S3Error::with_message(S3ErrorCode::AccessDenied, "secret iam trace");
    denied.set_status_code(http::StatusCode::FORBIDDEN);
    assert_eq!(request_identity_error(denied).message(), "Access denied");
}
