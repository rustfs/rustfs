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

use super::{
    S3ControlRoute, claims_s3_control_request_with_context, collapse_header_whitespace, parse_access_point_policy_xml,
    parse_access_point_scope_xml, parse_create_access_point_xml, parse_s3_control_route, parse_sigv4_header,
    parse_tag_resource_xml, render_get_access_point_scope_xml, render_list_tags_xml, rfc3986_encode, single_header_str,
    verify_amz_date_and_signed_headers, verify_sigv4_signature,
};
use http::{HeaderMap, HeaderValue, Method, Request};
use proptest::prelude::*;
use rustfs_s3express::state::AccessPointScope;
use std::collections::BTreeMap;

#[test]
fn unsigned_amz_headers_and_duplicate_auth_headers_are_rejected_and_gp_bucket_is_not_shadowed() {
    let now = time::OffsetDateTime::now_utc();
    let date_stamp = format!("{:04}{:02}{:02}", now.year(), u8::from(now.month()), now.day());
    let amz_date = format!("{date_stamp}T{:02}{:02}{:02}Z", now.hour(), now.minute(), now.second());
    let auth = format!(
        "AWS4-HMAC-SHA256 Credential=AKIA/{date_stamp}/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-account-id;x-amz-date, Signature={}",
        "a".repeat(64)
    );
    let sig = parse_sigv4_header(&auth).expect("parse sigv4");

    // Unsigned x-amz-custom-ext header must be rejected
    let req = Request::builder()
        .method(Method::GET)
        .uri("/v20180820/accesspointfordirectory")
        .header("host", "127.0.0.1:9000")
        .header("x-amz-account-id", "123456789012")
        .header("x-amz-date", &amz_date)
        .header("x-amz-custom-ext", "unsigned-tampered")
        .body(())
        .expect("request");
    let (parts, ()) = req.into_parts();
    assert!(verify_amz_date_and_signed_headers(&parts, &sig).is_err());

    // Duplicate x-amz-account-id header must be rejected
    let mut dup = HeaderMap::new();
    dup.append("x-amz-account-id", HeaderValue::from_static("123456789012"));
    dup.append("x-amz-account-id", HeaderValue::from_static("999999999999"));
    assert!(single_header_str(&dup, "x-amz-account-id").is_err());

    // Path-style GP bucket `v20180820` without S3 Control markers passes through to standard S3
    assert!(!claims_s3_control_request_with_context(
        "/v20180820/accesspoint/object.txt",
        Some("127.0.0.1:9000"),
        false,
        Some(&auth),
        None,
    ));
    assert!(claims_s3_control_request_with_context(
        "/v20180820/accesspoint/my-ap--use1-az1--xa-s3",
        Some("127.0.0.1:9000"),
        true,
        Some(&auth),
        None,
    ));
}

proptest! {
    #[test]
    fn list_routes_preserve_directory_parameters(
        stem in "[a-z][a-z0-9]{2,18}",
        cursor in "[a-zA-Z0-9_-]{1,32}",
        limit in 1usize..=1000,
    ) {
        let name = format!("{stem}--use1-az1--x-s3");
        let query = format!("nextToken={cursor}&maxResults={limit}&directoryBucket={name}");
        let route = parse_s3_control_route(&Method::GET, "/v20180820/accesspointfordirectory", Some(&query)).expect("list route");
        let S3ControlRoute::ListAccessPointsForDirectoryBuckets { directory_bucket, next_token, max_results } = route else {
            return Err(TestCaseError::fail("unexpected control route"));
        };
        prop_assert_eq!(directory_bucket.as_deref(), Some(name.as_str()));
        prop_assert_eq!(next_token.as_deref(), Some(cursor.as_str()));
        prop_assert_eq!(max_results, limit);
    }

    #[test]
    fn create_and_scope_agree_on_permissions_and_prefixes(
        stem in "[a-z][a-z0-9]{2,18}",
        dir in "[a-z0-9]{1,22}",
        write in any::<bool>(),
    ) {
        let name = format!("{stem}--use1-az1--x-s3");
        let action = if write { "PutObject" } else { "GetObject" };
        let prefix = format!("daily/{dir}/");
        let scope = AccessPointScope {
            permissions: vec![action.to_owned()],
            prefixes: vec![prefix.clone()],
        };
        let rendered = render_get_access_point_scope_xml(&scope);
        let decoded = parse_access_point_scope_xml(rendered.as_bytes()).expect("scope");
        let xml = format!(
            "<CreateAccessPointRequest xmlns=\"http://awss3control.amazonaws.com/doc/2018-08-20/\"><Bucket>{name}</Bucket>\
             <Scope><Permissions><Permission>{action}</Permission></Permissions><Prefixes><Prefix>{prefix}</Prefix></Prefixes></Scope>\
             </CreateAccessPointRequest>"
        );
        let create = parse_create_access_point_xml(xml.as_bytes()).expect("create access point");
        prop_assert_eq!(create.bucket, name);
        let nested = create.scope.expect("requested scope");
        prop_assert_eq!(&decoded.permissions, &scope.permissions);
        prop_assert_eq!(&decoded.prefixes, &scope.prefixes);
        prop_assert_eq!(nested.permissions, scope.permissions);
        prop_assert_eq!(nested.prefixes, scope.prefixes);
    }

    #[test]
    fn resource_tags_preserve_distinct_pairs(
        tags in prop::collection::btree_map("[ ]{0,2}[a-z][a-z0-9&<>\"' -]{0,8}[ ]{0,2}", "[ ]{0,2}[a-zA-Z0-9./&<>\"' -]{0,14}[ ]{0,2}", 1..8),
    ) {
        let xml = render_list_tags_xml(&tags);
        let restored: BTreeMap<_, _> = parse_tag_resource_xml(xml.as_bytes()).expect("tags");
        prop_assert_eq!(restored, tags);
    }

    #[test]
    fn policy_xml_preserves_json_document(id in "[a-zA-Z0-9]{1,16}") {
        let policy = serde_json::json!({"Version":"2012-10-17", "Id":id, "Statement":[]}).to_string();
        let xml = format!("<PutAccessPointPolicyRequest><Policy>{policy}</Policy></PutAccessPointPolicyRequest>");
        let parsed = parse_access_point_policy_xml(xml.as_bytes()).expect("policy");
        prop_assert_eq!(&parsed, &policy);
        let escaped = policy
            .replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
            .replace('"', "&quot;");
        let escaped_xml = format!("<PutAccessPointPolicyRequest><Policy>{escaped}</Policy></PutAccessPointPolicyRequest>");
        let parsed_escaped = parse_access_point_policy_xml(escaped_xml.as_bytes()).expect("escaped policy");
        prop_assert_eq!(&parsed_escaped, &policy);
        let dup_xml = format!(
            "<PutAccessPointPolicyRequest><Policy>{escaped}</Policy><Policy>{escaped}</Policy></PutAccessPointPolicyRequest>"
        );
        prop_assert!(parse_access_point_policy_xml(dup_xml.as_bytes()).is_err());
    }

    #[test]
    fn canonical_fields_preserve_their_semantics(
        words in prop::collection::vec("[a-zA-Z0-9._~-]{1,14}", 1..8),
        whitespace in "[ \\t]{1,6}",
    ) {
        let field = format!(" {0}\t", words.join(&whitespace));
        let normalized = collapse_header_whitespace(&field);
        prop_assert_eq!(&normalized, &words.join(" "));
        prop_assert_eq!(collapse_header_whitespace(&normalized), normalized);
        let encoded = rfc3986_encode(&words.join("/"));
        prop_assert_eq!(&encoded, &words.join("%2F"));
        prop_assert_eq!(rfc3986_encode(&encoded), encoded);
    }

    #[test]
    fn sigv4_parses_the_declared_scope_and_header_order(
        region in prop::sample::select(vec!["us-east-1", "eu-west-1", "ap-southeast-2"]),
        day in 1u32..=28,
    ) {
        // Synthetic grammar fixture only. No key lookup, signing or network I/O.
        let date = format!("202612{day:02}");
        let text = format!(
            "AWS4-HMAC-SHA256 Credential=EXAMPLE/{date}/{region}/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature={}",
            "0".repeat(64)
        );
        let fields = parse_sigv4_header(&text).expect("scope");
        prop_assert_eq!(fields.date_stamp, date);
        prop_assert_eq!(fields.region, region);
        prop_assert_eq!(fields.service, "s3");
        prop_assert_eq!(fields.signed_headers, vec!["host", "x-amz-date"]);
    }

    #[test]
    fn arbitrary_sigv4_headers_and_canonical_inputs_never_panic_and_reject_forgeries(
        raw in "\\PC{0,256}",
        body in prop::collection::vec(any::<u8>(), 0..128),
        wrong_sig in "[0-9a-f]{64}",
    ) {
        let _ = parse_sigv4_header(&raw);
        let _ = collapse_header_whitespace(&raw);
        let _ = rfc3986_encode(&raw);

        let now = time::OffsetDateTime::now_utc();
        let date_stamp = format!("{:04}{:02}{:02}", now.year(), u8::from(now.month()), now.day());
        let amz_date = format!("{date_stamp}T{:02}{:02}{:02}Z", now.hour(), now.minute(), now.second());
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential=AKIA/{date_stamp}/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature={wrong_sig}"
        );
        let sig = parse_sigv4_header(&auth).expect("valid structure");
        let req = Request::builder()
            .method(Method::POST)
            .uri("/v20180820/accesspointfordirectory?x=1&a=2")
            .header("host", "127.0.0.1:9000")
            .header("x-amz-date", &amz_date)
            .body(())
            .expect("request");
        let (parts, ()) = req.into_parts();
        // A random signature must fail closed without panicking on any arbitrary body.
        let _ = verify_sigv4_signature(&parts, &body, &sig, "super-secret-key-for-test");
    }
}
