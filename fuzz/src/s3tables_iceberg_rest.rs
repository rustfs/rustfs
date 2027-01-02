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

//! Fuzzing for S3 Tables gateway contracts, Apache Iceberg REST catalog protocol, and admin extensions.

use std::collections::BTreeMap;

use arbitrary::Unstructured;
use http::{HeaderMap, HeaderName, HeaderValue, Request, Uri};
use rustfs_s3tables_protocol::admin_ext::{
    CatalogBackupExportRequest, CatalogBackupObjectPrepareRequest, CatalogBackupRequest, CatalogImportRequest,
    CatalogRestoreRequest, DeleteTableRefRequest, ExternalCatalogBridgeRequest, ExternalCatalogBridgeSyncRequest,
    PutTableRefRequest, RollbackTableRequest, TableMaintenanceHeartbeatRequest, TableMaintenanceSchedulerRunRequest,
    TableMaintenanceWorkerRunRequest, UpdateTableMetadataLocationRequest, parse_cleanup_requested_query,
};
use rustfs_s3tables_protocol::iceberg_rest::{
    CreateNamespaceRequest, CreateTableRequest, CreateViewRequest, RegisterTableRequest, RenameTableRequest,
    RestCommitTableRequest, RestCommitViewRequest, RestPageContext, RestStorageCredential, UpdateNamespacePropertiesRequest,
    apply_rest_table_snapshot_selection, decode_namespace_path_segments, decode_rest_page_token, encode_rest_page_token,
    parse_boolean_query, parse_parent_namespace_query, parse_purge_requested_query, parse_snapshot_selection_query,
    payload_contains_sensitive_storage_credentials, reconcile_header_and_body_idempotency_key, requests_vended_credentials,
    rest_page_context_fingerprint, rest_pagination_from_query, validate_rest_commit_request_shape,
};
use rustfs_s3tables_protocol::s3tables::{
    CreateTableBucketRequest, ListTableBucketsQuery, QueryParameters, TableBucketError, claims_scope_service,
    claims_tables_control_plane, is_valid_table_bucket_name, list_type_includes_customer, serves, table_bucket_arn,
    table_bucket_error_to_handler, table_bucket_name_from_arn, table_bucket_name_from_path, validate_table_bucket_name,
};
use serde_json::json;

const MAX_BYTES: usize = 32 * 1024;

pub fn fuzz_s3tables_and_iceberg_rest(data: &[u8]) {
    let capped = if data.len() > MAX_BYTES { &data[..MAX_BYTES] } else { data };

    if let [size, head, tail @ ..] = capped {
        check_snapshot_selection(*size, *head, tail);
        check_table_pages(tail);
    }

    // 1. Raw JSON deserialization across strict S3 Tables, Iceberg REST, and admin_ext DTOs.
    let _ = serde_json::from_slice::<CreateTableBucketRequest>(capped);
    let _ = serde_json::from_slice::<CreateNamespaceRequest>(capped);
    let _ = serde_json::from_slice::<UpdateNamespacePropertiesRequest>(capped);
    let _ = serde_json::from_slice::<RenameTableRequest>(capped);
    let _ = serde_json::from_slice::<RegisterTableRequest>(capped);
    let _ = serde_json::from_slice::<CreateTableRequest>(capped);
    let _ = serde_json::from_slice::<CreateViewRequest>(capped);
    let _ = serde_json::from_slice::<RestCommitTableRequest>(capped);
    let _ = serde_json::from_slice::<RestCommitViewRequest>(capped);
    let _ = serde_json::from_slice::<PutTableRefRequest>(capped);
    let _ = serde_json::from_slice::<DeleteTableRefRequest>(capped);
    let _ = serde_json::from_slice::<TableMaintenanceSchedulerRunRequest>(capped);
    if let Ok(worker_req) = serde_json::from_slice::<TableMaintenanceWorkerRunRequest>(capped) {
        let _ = worker_req.raw_condition();
    }
    let _ = serde_json::from_slice::<TableMaintenanceHeartbeatRequest>(capped);
    let _ = serde_json::from_slice::<UpdateTableMetadataLocationRequest>(capped);
    let _ = serde_json::from_slice::<CatalogImportRequest>(capped);
    let _ = serde_json::from_slice::<CatalogBackupRequest>(capped);
    let _ = serde_json::from_slice::<CatalogBackupExportRequest>(capped);
    let _ = serde_json::from_slice::<CatalogBackupObjectPrepareRequest>(capped);
    let _ = serde_json::from_slice::<CatalogRestoreRequest>(capped);
    let _ = serde_json::from_slice::<ExternalCatalogBridgeRequest>(capped);
    let _ = serde_json::from_slice::<ExternalCatalogBridgeSyncRequest>(capped);
    let _ = serde_json::from_slice::<RollbackTableRequest>(capped);

    if let Ok(mut json_val) = serde_json::from_slice::<serde_json::Value>(capped) {
        let _ = payload_contains_sensitive_storage_credentials(&json_val);
        let _ = validate_rest_commit_request_shape(&json_val, true, true);
        let _ = validate_rest_commit_request_shape(&json_val, false, false);
        let mut body_key = json_val
            .get("idempotency-key")
            .and_then(serde_json::Value::as_str)
            .map(ToOwned::to_owned);
        let _ = reconcile_header_and_body_idempotency_key(Some("hdr-key"), &mut body_key, Some(&mut json_val));
    }

    // 2. String / URI / ARN / Page-Token invariants.
    let lossy = String::from_utf8_lossy(capped);
    let text = crate::clamp_utf8(&lossy, 2048);

    let valid_flag = is_valid_table_bucket_name(text);
    let valid_res = validate_table_bucket_name(text);
    assert_eq!(
        valid_flag,
        valid_res.is_ok(),
        "is_valid_table_bucket_name and validate_table_bucket_name disagreed on {text:?}"
    );
    if valid_flag {
        let arn = table_bucket_arn("us-east-1", text);
        assert_eq!(table_bucket_name_from_arn("us-east-1", &arn), Some(text));
        assert_eq!(table_bucket_name_from_arn("eu-west-1", &arn), None);
    }

    let _ = serves(text);
    let _ = table_bucket_name_from_arn("us-east-1", text);
    let _ = table_bucket_name_from_path(text, "us-east-1");
    let qp = QueryParameters::parse(text);
    let _ = list_type_includes_customer(&qp);
    let _ = ListTableBucketsQuery::parse(text);
    let _ = decode_namespace_path_segments(text);
    let _ = decode_rest_page_token(text, "ctx-expected");

    if let Ok(uri) = text.parse::<Uri>() {
        let _ = parse_parent_namespace_query(&uri);
        let _ = parse_boolean_query(&uri, "returnUuids");
        let _ = parse_purge_requested_query(&uri);
        let _ = parse_cleanup_requested_query(&uri);
        if let Ok(sel) = parse_snapshot_selection_query(&uri) {
            let mut meta = serde_json::json!({
                "snapshots": [{"snapshot-id": 1}, {"snapshot-id": 2}],
                "refs": {"main": {"snapshot-id": 1, "type": "branch"}}
            });
            apply_rest_table_snapshot_selection(&mut meta, sel);
        }
        let ctx = RestPageContext {
            resource: "namespaces",
            warehouse: "warehouse",
            namespace: None,
        };
        let _ = rest_page_context_fingerprint(ctx);
        let _ = rest_pagination_from_query(&uri, ctx);
    }

    // 3. Structured property & security redaction invariants.
    let mut u = Unstructured::new(capped);
    let cursor = u.arbitrary::<String>().unwrap_or_default();
    let cursor = crate::clamp_utf8(&cursor, 256);
    let context = u.arbitrary::<String>().unwrap_or_else(|_| "list-tables:ns1".to_string());
    let context = crate::clamp_utf8(&context, 128);
    if !cursor.is_empty()
        && !context.is_empty()
        && let Ok(token) = encode_rest_page_token(cursor, context)
    {
        let decoded = decode_rest_page_token(&token, context).expect("encoded REST page token must round-trip");
        assert_eq!(decoded, cursor);
        let wrong_ctx = format!("{context}:mismatch");
        assert!(
            decode_rest_page_token(&token, &wrong_ctx).is_err(),
            "page token bound to {context:?} must fail under {wrong_ctx:?}"
        );
    }

    // Storage secret redaction invariants on Internal/Unavailable errors and RestStorageCredential Debug.
    let canary_secret = "CANARY_SUPER_SECRET_STORAGE_DETAIL_9941";
    let internal_err = table_bucket_error_to_handler(TableBucketError::Internal(canary_secret.to_string()));
    let unavail_err = table_bucket_error_to_handler(TableBucketError::Unavailable(canary_secret.to_string()));
    assert!(
        !format!("{internal_err:?}").contains(canary_secret) && !internal_err.to_string().contains(canary_secret),
        "Internal TableBucketError leaked storage secret into HandlerError"
    );
    assert!(
        !format!("{unavail_err:?}").contains(canary_secret) && !unavail_err.to_string().contains(canary_secret),
        "Unavailable TableBucketError leaked storage secret into HandlerError"
    );

    let cred = RestStorageCredential {
        prefix: "s3://tbl-bkt/ns/tbl".to_string(),
        config: BTreeMap::from([
            ("s3.access-key-id".to_string(), "AKIAIOSFODNN7EXAMPLE".to_string()),
            ("s3.secret-access-key".to_string(), canary_secret.to_string()),
            ("s3.session-token".to_string(), canary_secret.to_string()),
        ]),
    };
    let dbg = format!("{cred:?}");
    assert!(!dbg.contains(canary_secret), "RestStorageCredential Debug leaked secret: {dbg}");

    // SigV4 service scope & X-Iceberg-Access-Delegation header checks.
    let auth_hdr = u.arbitrary::<String>().unwrap_or_default();
    let mut req = Request::builder().uri("/tables").body(()).expect("request");
    if let Ok(hv) = HeaderValue::from_str(crate::clamp_utf8(&auth_hdr, 256)) {
        req.headers_mut().insert(HeaderName::from_static("authorization"), hv);
    }
    let _ = claims_scope_service(&req, "s3tables");
    let _ = claims_tables_control_plane(&req);

    let mut hdrs = HeaderMap::new();
    if let Ok(hv) = HeaderValue::from_str(text) {
        hdrs.insert(HeaderName::from_static("x-iceberg-access-delegation"), hv);
    }
    let _ = requests_vended_credentials(&hdrs);
}

fn check_snapshot_selection(size: u8, head: u8, targets: &[u8]) {
    let count = usize::from(size % 12) + 1;
    let current = usize::from(head) % count;
    // Use positions for the reference model so it is independent of the wire IDs.
    let mut keep = vec![false; count];
    keep[current] = true;
    let id = |i: usize| (1_u64 << 54) + 257 * i as u64 + u64::from(size);
    let mut refs = json!({});
    if size & 0x80 == 0 {
        refs["main"] = json!({"type": "branch", "snapshot-id": id(current)});
    }
    for (i, &target) in targets.iter().take(6).enumerate() {
        let position = usize::from(target) % count;
        keep[position] = true;
        let kind = if target & 0x80 == 0 { "tag" } else { "branch" };
        refs[format!("ref-{i}")] = json!({"type": kind, "snapshot-id": id(position)});
    }

    let mut history = Vec::with_capacity(count);
    let mut selected = Vec::new();
    for (i, &referenced) in keep.iter().enumerate() {
        let mut snapshot = json!({"snapshot-id": id(i), "sequence-number": i + 1});
        if i > 0 {
            snapshot["parent-snapshot-id"] = json!(id(i - 1));
        }
        if referenced {
            selected.push(snapshot.clone());
        }
        history.push(snapshot);
    }
    let mut metadata = json!({"current-snapshot-id": id(current), "refs": refs, "snapshots": history});
    let mut expected = metadata.clone();
    for path in ["/table", "/table?snapshots=all"] {
        let selection = parse_snapshot_selection_query(&Uri::from_static(path)).expect("valid snapshot selector");
        apply_rest_table_snapshot_selection(&mut metadata, selection);
        assert_eq!(metadata, expected, "snapshot selection {path}");
    }
    expected["snapshots"] = selected.into();
    let refs = parse_snapshot_selection_query(&Uri::from_static("/table?snapshots=refs")).expect("refs selector");
    apply_rest_table_snapshot_selection(&mut metadata, refs);
    assert_eq!(metadata, expected, "retain exactly the referenced snapshots in order");
    apply_rest_table_snapshot_selection(&mut metadata, refs);
    assert_eq!(metadata, expected, "refs projection must be idempotent");
}

fn check_table_pages(sizes: &[u8]) {
    let context = RestPageContext {
        resource: "tables",
        warehouse: "warehouse",
        namespace: Some("analytics"),
    };
    let mut token = String::new();
    let mut cursor = None;
    let sizes = &sizes[..sizes.len().min(5)];
    // Consume the final continuation at the maximum supported page size.
    for i in 0..=sizes.len() {
        let limit = sizes.get(i).map_or(1000, |&size| usize::from(size) + 1);
        let uri = format!("/tables?pageSize={limit}{token}").parse().expect("page URI");
        let page = rest_pagination_from_query(&uri, context).expect("valid page request");
        let (resume, actual_limit) = page.page_request().expect("paginated");
        assert_eq!(resume, cursor.as_deref());
        assert_eq!(actual_limit.get(), limit);
        if i == sizes.len() {
            assert_eq!(page.next_page_token(None).expect("last page"), None);
            break;
        }
        cursor = Some(format!("table-{i}-{limit}"));
        let next = page
            .next_page_token(cursor.clone())
            .expect("encode continuation")
            .expect("next page");
        token = format!("&pageToken={next}");
    }
}

#[test]
fn randomized_snapshot_selection() {
    check_snapshot_selection(0, 0, &[]);
    check_snapshot_selection(0x83, 2, &[0, 0x80, 0]);
    for [size, head, targets @ ..] in crate::protocol_cases() {
        check_snapshot_selection(size, head, &targets);
    }
}

#[test]
fn randomized_table_pagination() {
    check_table_pages(&[0, 255, 0]);
    for sizes in crate::protocol_cases() {
        check_table_pages(&sizes);
    }
}
