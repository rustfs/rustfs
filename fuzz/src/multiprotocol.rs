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

//! High-density multiprotocol wire & parser fuzzing covering FTPS, SFTP, WebDAV, and OpenStack Swift.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr};

use arbitrary::Unstructured;
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Uri};
use rustfs_protocols::common::is_operation_supported;
use rustfs_protocols::ftps::config::FtpsConfig;
use rustfs_protocols::sftp::SftpConfig;
use rustfs_protocols::swift::acl::ContainerAcl;
use rustfs_protocols::swift::bulk::ArchiveFormat;
use rustfs_protocols::swift::container::{ContainerMapper, ContainerMapperConfig};
use rustfs_protocols::swift::expiration::{extract_expiration, parse_delete_after, parse_delete_at};
use rustfs_protocols::swift::formpost::{
    FormPostRequest, build_redirect_url, generate_signature, parse_boundary, parse_multipart_form, validate_formpost,
};
use rustfs_protocols::swift::object::{
    ObjectKeyMapper, format_content_range, parse_copy_from_header, parse_destination_header, parse_range_header,
};
use rustfs_protocols::swift::quota::QuotaConfig;
use rustfs_protocols::swift::router::SwiftRouter;
use rustfs_protocols::swift::slo::SLOManifest;
use rustfs_protocols::swift::staticweb::{
    StaticWebConfig, detect_content_type, generate_directory_listing, is_directory_path, normalize_path, resolve_path,
};
use rustfs_protocols::swift::symlink::{SymlinkPath, SymlinkTarget, check_circular_reference, validate_symlink_depth};
use rustfs_protocols::swift::sync::{SyncConfig, SyncQueueEntry, generate_sync_signature, verify_sync_signature};
use rustfs_protocols::swift::tempurl::{TempURL, TempURLParams, generate_tempurl};
use rustfs_protocols::webdav::config::WebDavConfig;
use rustfs_protocols::{Protocol, S3Action};

const MAX_WIRE_BYTES: usize = 32 * 1024;

pub fn fuzz_multiprotocol_wire(data: &[u8]) {
    let capped = if data.len() > MAX_WIRE_BYTES {
        &data[..MAX_WIRE_BYTES]
    } else {
        data
    };

    // 1. Raw SFTP binary packet decoder (`Packet::try_from(&mut Bytes)`).
    let mut sftp_bytes = Bytes::copy_from_slice(capped);
    let _ = russh_sftp::protocol::Packet::try_from(&mut sftp_bytes);

    // 2. Raw Swift SLO JSON manifest parser + checked/saturating total_size & ETag calculation.
    if let Ok(manifest) = SLOManifest::from_json(capped) {
        let checked = manifest
            .checked_total_size()
            .expect("SLOManifest::from_json must reject overflowing segment sums");
        let total = manifest.total_size();
        assert_eq!(checked, total);
        for seg in &manifest.segments {
            assert!(total >= seg.size_bytes, "SLO total_size must never wrap below segment size");
        }
        let etag = manifest.calculate_etag();
        assert!(etag.starts_with('"') && etag.ends_with('"'));
    }

    // 3. Raw text/header/query parsers when UTF-8 (or lossy clamped slice).
    let lossy = String::from_utf8_lossy(capped);
    let text = crate::clamp_utf8(&lossy, 4096);

    exercise_swift_text_parsers(text, capped);

    let mut u = Unstructured::new(capped);
    exercise_structured_multiprotocol(&mut u);
}

fn exercise_swift_text_parsers(text: &str, raw: &[u8]) {
    // Swift router matching & routing across HTTP methods.
    if let Ok(uri) = text.parse::<Uri>() {
        let router = SwiftRouter::new(true, None);
        if router.matches(&uri) {
            for method in [Method::GET, Method::PUT, Method::POST, Method::DELETE, Method::HEAD] {
                if let Some(route) = router.route(&uri, method) {
                    let _ = route.account();
                    let _ = route.project_id();
                }
            }
        }
    }

    // Swift Container ACL read/write parse + round-trip.
    if let Ok(grants) = ContainerAcl::parse_read(text) {
        let acl = ContainerAcl {
            read: grants,
            write: Vec::new(),
        };
        let _ = acl.is_public_read();
        let _ = acl.check_read_access(Some("AUTH_alice"), Some("alice"), Some("https://example.com/page"));
        if let Some(serialized) = acl.read_to_header() {
            let _ = ContainerAcl::parse_read(&serialized);
        }
    }
    if let Ok(grants) = ContainerAcl::parse_write(text) {
        let acl = ContainerAcl {
            read: Vec::new(),
            write: grants,
        };
        let _ = acl.check_write_access("AUTH_alice", Some("alice"));
        if let Some(serialized) = acl.write_to_header() {
            let _ = ContainerAcl::parse_write(&serialized);
        }
    }

    // Swift Object path, URL encoding, Destination, Copy-From, Range, and Expiration headers.
    let _ = ObjectKeyMapper::validate_object_name(text);
    if let Ok(s3_key) = ObjectKeyMapper::swift_to_s3_key(text) {
        let swift_name = ObjectKeyMapper::s3_to_swift_name(&s3_key);
        assert_eq!(swift_name, s3_key);
    }
    let encoded = ObjectKeyMapper::encode_object_for_url(text);
    if let Ok(decoded) = ObjectKeyMapper::decode_object_from_url(&encoded) {
        assert_eq!(decoded, text);
    }
    let _ = ObjectKeyMapper::decode_object_from_url(text);
    let _ = ObjectKeyMapper::normalize_path(text);
    let _ = ObjectKeyMapper::is_directory_marker(text);
    let _ = parse_destination_header(text);
    let _ = parse_copy_from_header(text);
    let _ = parse_range_header(text);
    let _ = parse_delete_at(text);
    let _ = parse_delete_after(text);
    let _ = ArchiveFormat::from_query(text);
    let _ = SymlinkTarget::parse(text);

    let mut headers = HeaderMap::new();
    if let Ok(val) = HeaderValue::from_str(text) {
        headers.insert(HeaderName::from_static("x-delete-after"), val.clone());
        let _ = extract_expiration(&headers);
        headers.remove("x-delete-after");
        headers.insert(HeaderName::from_static("x-delete-at"), val);
        let _ = extract_expiration(&headers);
    }

    // Swift TempURL query parsing & validation.
    if let Some(params) = TempURLParams::from_query(text) {
        let validator = TempURL::new("fuzz-tempurl-secret-key".to_string());
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 42));
        let _ = validator.validate_request("GET", "/v1/AUTH_test/c/obj", &params, Some(ip));
    }

    // Swift FormPost multipart boundary & form decoding.
    let boundary = parse_boundary(text).unwrap_or_else(|| "fuzzboundary".to_string());
    if !boundary.is_empty()
        && boundary.len() <= 128
        && let Ok((fields, _files)) = parse_multipart_form(raw, &boundary)
        && let Ok(req) = FormPostRequest::from_form_fields(&fields)
    {
        let err_redir = req.error_redirect_url();
        // Open-redirect sanitization invariant: error_redirect_url returns either the HMAC-signed `redirect`
        // or a same-origin `redirect_error`, never a third target; cross-origin `redirect_error` must fall back.
        assert!(
            err_redir == req.redirect || Some(err_redir) == req.redirect_error.as_deref(),
            "error_redirect_url returned unexpected target: {err_redir}"
        );
        let mut cross_origin_probe = req.clone();
        cross_origin_probe.redirect = "https://trusted.example.com/upload/done".to_string();
        cross_origin_probe.redirect_error = Some("https://evil.attacker.invalid/phish".to_string());
        assert_eq!(
            cross_origin_probe.error_redirect_url(),
            "https://trusted.example.com/upload/done",
            "FormPost error_redirect_url allowed cross-origin redirect_error"
        );
        let _ = validate_formpost("/v1/AUTH_test/c/", &req, "fuzz-formpost-secret");
    }
}

fn exercise_structured_multiprotocol(u: &mut Unstructured<'_>) {
    // 1. FTPS passive port parser & config validation.
    let passive_ports = u.arbitrary::<String>().unwrap_or_default();
    let ftps_cfg = FtpsConfig {
        passive_ports: Some(crate::clamp_utf8(&passive_ports, 64).to_string()),
        tls_enabled: false,
        cert_dir: None,
        ca_file: None,
        ..FtpsConfig::default()
    };
    if let Ok(range) = ftps_cfg.parse_passive_ports() {
        assert!(range.start() <= range.end());
    }
    let _ = crate::shared_runtime().block_on(ftps_cfg.validate());

    // 2. SFTP config bounds & resolvers.
    let raw_handles: Option<usize> = u.arbitrary().ok();
    if let Some(resolved) = SftpConfig::resolve_handles_per_session(raw_handles) {
        assert!((8..=1024).contains(&resolved));
    }
    let raw_timeout: Option<u64> = u.arbitrary().ok();
    if let Some(resolved) = SftpConfig::resolve_backend_op_timeout_secs(raw_timeout) {
        assert!((5..=600).contains(&resolved));
    }
    let raw_window: Option<u64> = u.arbitrary().ok();
    if let Some(resolved) = SftpConfig::resolve_read_cache_window_bytes(raw_window) {
        assert!(resolved == 0 || (256 * 1024..=64 * 1024 * 1024).contains(&resolved));
    }
    let raw_total_mem: Option<u64> = u.arbitrary().ok();
    if let Some(resolved) = SftpConfig::resolve_read_cache_total_mem_bytes(raw_total_mem) {
        assert!(resolved >= 16 * 1024 * 1024);
    }

    // 3. WebDAV config validation & protocol capability matrix.
    let mut webdav_cfg = WebDavConfig {
        tls_enabled: false,
        cert_dir: None,
        ca_file: None,
        ..WebDavConfig::default()
    };
    if let Ok(addr) = u.arbitrary::<String>()
        && let Ok(sock) = crate::clamp_utf8(&addr, 64).parse()
    {
        webdav_cfg.bind_addr = sock;
    }
    let _ = crate::shared_runtime().block_on(webdav_cfg.validate());

    for proto in [Protocol::Ftps, Protocol::Sftp, Protocol::WebDav, Protocol::Swift] {
        for action in [
            S3Action::GetObject,
            S3Action::PutObject,
            S3Action::DeleteObject,
            S3Action::ListBucket,
            S3Action::CreateBucket,
            S3Action::DeleteBucket,
        ] {
            let _ = is_operation_supported(proto, &action);
            let _ = rustfs_policy::policy::action::S3Action::from(action);
        }
    }

    // 4. Swift TempURL & FormPost signature round-trips.
    let key = "0123456789abcdef0123456789abcdef";
    let path = "/v1/AUTH_proj/my-container/sub/obj.bin";
    let future_exp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs().saturating_add(3600))
        .unwrap_or(2_000_000_000);
    let tempurl = TempURL::new(key.to_string());
    if let Ok(sig) = tempurl.generate_signature("GET", future_exp, path) {
        let query = format!("temp_url_sig={sig}&temp_url_expires={future_exp}");
        let params = TempURLParams::from_query(&query).expect("generated TempURL query must parse");
        assert!(tempurl.validate_request("GET", path, &params, None).is_ok());
        assert!(tempurl.validate_request("DELETE", path, &params, None).is_err());
    }
    let _ = generate_tempurl(key, "PUT", 600, path);

    if let Ok(fp_sig) = generate_signature(path, "https://app.example.com/done", 1024, 2, future_exp, key) {
        let msg = text_or(u, "ok<script>");
        let _ = build_redirect_url("https://app.example.com/done", 201, &msg);
        assert!(!fp_sig.is_empty());
    }

    // 5. Swift SyncQueueEntry exponential backoff shift & overflow regression check.
    let retries: u8 = u.int_in_range(0..=100).unwrap_or(65);
    let now_ts: u64 = u.arbitrary().unwrap_or(u64::MAX - 10);
    let mut entry = SyncQueueEntry::new("obj".to_string(), "etag".to_string(), 100);
    for _ in 0..retries {
        entry.schedule_retry(now_ts);
        assert!(entry.next_retry >= now_ts);
    }
    let mut meta = HashMap::new();
    meta.insert("x-container-sync-to".to_string(), text_or(u, "https://peer/v1/AUTH_a/c"));
    meta.insert("x-container-sync-key".to_string(), text_or(u, "0123456789abcdef"));
    if let Ok(Some(sync_cfg)) = SyncConfig::from_metadata(&meta) {
        let round = sync_cfg.to_metadata();
        assert_eq!(SyncConfig::from_metadata(&round).ok().flatten(), Some(sync_cfg.clone()));
        let _ = sync_cfg.validate();
    }
    if let Ok(sig) = generate_sync_signature("/v1/AUTH_a/c/o", "secret-key") {
        assert!(verify_sync_signature("/v1/AUTH_a/c/o", "secret-key", &sig));
        assert!(!verify_sync_signature("/v1/AUTH_a/c/o", "wrong-key", &sig));
    }

    // 6. Swift ContainerMapper, QuotaConfig, Symlink cycle detector, Content-Range, StaticWeb XSS check.
    let mapper = ContainerMapper::new(ContainerMapperConfig::default());
    let container = sanitize_token(text_or(u, "photos"));
    let project = sanitize_token(text_or(u, "proj1"));
    if !container.is_empty() && !project.is_empty() {
        let bucket = mapper.swift_to_s3_bucket(&container, &project);
        assert!(mapper.bucket_belongs_to_project(&bucket, &project));
        assert_eq!(mapper.s3_to_swift_container(&bucket, &project).as_deref(), Some(container.as_str()));
    }

    let mut qmeta = HashMap::new();
    qmeta.insert(
        "x-container-meta-quota-bytes".to_string(),
        u.arbitrary::<u64>().unwrap_or(1024).to_string(),
    );
    qmeta.insert("x-container-meta-quota-count".to_string(), u.arbitrary::<u64>().unwrap_or(10).to_string());
    let qcfg = QuotaConfig::from_custom_metadata(&qmeta);
    let _ = qcfg.check_quota_for_objects(
        u.arbitrary().unwrap_or(0),
        u.arbitrary().unwrap_or(0),
        u.arbitrary().ok(),
        u.arbitrary().unwrap_or(0),
    );

    let depth: u8 = u.arbitrary().unwrap_or(0);
    let _ = validate_symlink_depth(depth);
    let mut visited = HashSet::new();
    visited.insert(SymlinkPath {
        account: "AUTH_a".to_string(),
        container: "c".to_string(),
        object: "link1".to_string(),
    });
    assert!(check_circular_reference(&visited, "AUTH_a", "c", "link1").is_err());

    let _ = format_content_range(u.arbitrary().unwrap_or(0), u.arbitrary().unwrap_or(10), u.arbitrary().unwrap_or(100));

    let raw_web_path = text_or(u, "/dir/<img src=x onerror=alert(1)>\"test\"");
    let _ = detect_content_type(&raw_web_path);
    let _ = normalize_path(&raw_web_path);
    let _ = is_directory_path(&raw_web_path);
    let sw_cfg = StaticWebConfig {
        index: Some("index.html".to_string()),
        error: Some("error.html".to_string()),
        listings: true,
        listings_css: Some("style.css".to_string()),
    };
    let _ = resolve_path(&raw_web_path, &sw_cfg);
    let html = generate_directory_listing("bkt<script>", &raw_web_path, &[], Some("style\".css"));
    assert!(
        !html.contains("<script>") && !html.contains("<img src=x"),
        "StaticWeb directory listing failed to HTML-escape untrusted name: {html}"
    );
}

fn text_or(u: &mut Unstructured<'_>, fallback: &str) -> String {
    match u.arbitrary::<String>() {
        Ok(s) if !s.is_empty() => crate::clamp_utf8(&s, 256).to_string(),
        _ => fallback.to_string(),
    }
}

fn sanitize_token(input: String) -> String {
    input
        .chars()
        .filter(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        .take(24)
        .collect()
}
