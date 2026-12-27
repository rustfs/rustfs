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

//! Fuzzing for `rustfs-sse` HTTP header validation / metadata codecs / sealed config decryption
//! and `rustfs-tls-runtime` X.509 certificate / DER / PEM / fingerprint validation.

use std::collections::HashMap;

use arbitrary::Unstructured;
use http::{HeaderMap, HeaderName, HeaderValue};
use rustfs_sse::{
    LocalSseDekProvider, build_ssec_read_headers, classify_unrecorded_sse_response, contains_managed_encryption_metadata,
    decrypt_kms_sealed_config, extract_server_side_encryption_from_headers, extract_ssec_params_from_headers,
    extract_ssekms_context_from_headers, mark_encrypted_multipart_metadata, normalize_encryption_metadata_case,
    project_sse_read_response_headers, requested_sse_kms_key_id, stored_bucket_key_enabled, stored_etag_may_be_sealed,
    stored_ssec_metadata, strip_managed_encryption_metadata, validate_sse_headers_for_read, validate_sse_headers_for_write,
    validate_ssec_for_read,
};
use rustfs_tls_runtime::certs::validate_certified_key;
use rustfs_tls_runtime::fingerprint::TlsFingerprint;
use rustfs_tls_runtime::material::ServerTlsMaterial;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

const MAX_BYTES: usize = 32 * 1024;

pub fn fuzz_sse_and_tls_material(data: &[u8]) {
    let capped = if data.len() > MAX_BYTES { &data[..MAX_BYTES] } else { data };
    let lossy = String::from_utf8_lossy(capped);
    let text = crate::clamp_utf8(&lossy, 2048);

    // 1. Raw MinIO-compatible KMS sealed config blob & DEK envelope parsing.
    let _ = decrypt_kms_sealed_config(capped, "config.json");
    let _ = LocalSseDekProvider::decrypt_dek(text, [0x33; 32]);
    let _ = stored_etag_may_be_sealed(text);

    // 2. ARN stripping invariant on `requested_sse_kms_key_id`.
    let reduced = requested_sse_kms_key_id(text.to_string());
    if let Some(suffix) = text.strip_prefix("arn:aws:kms:") {
        if !suffix.is_empty() && !suffix.contains(':') && !suffix.contains('/') {
            assert_eq!(reduced, suffix);
        } else {
            assert_eq!(reduced, text);
        }
    } else {
        assert_eq!(reduced, text);
    }

    // 3. Raw DER / PEM X.509 certificate & private key parsing (`x509-parser` + `rustls`).
    let cert_der = CertificateDer::from(capped.to_vec());
    let dummy_key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(capped.to_vec()));
    let _ = validate_certified_key(std::slice::from_ref(&cert_der), &dummy_key, "fuzz.local", true);
    let _ = validate_certified_key(std::slice::from_ref(&cert_der), &dummy_key, "fuzz.local", false);

    let pem_certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(capped)
        .take(8)
        .filter_map(Result::ok)
        .collect();
    if let Ok(pem_key) = PrivateKeyDer::from_pem_slice(capped) {
        let material = ServerTlsMaterial::SingleCert {
            certs: pem_certs,
            key: pem_key,
        };
        let _ = material.validate();
    }

    // 4. Structured SSE header mutual-exclusion, metadata sanitization, and TLS fingerprint invariants.
    let mut u = Unstructured::new(capped);
    exercise_sse_and_tls_invariants(&mut u, capped);
}

fn exercise_sse_and_tls_invariants(u: &mut Unstructured<'_>, raw: &[u8]) {
    let mut headers = HeaderMap::new();
    for hdr_name in [
        "x-amz-server-side-encryption",
        "x-amz-server-side-encryption-aws-kms-key-id",
        "x-amz-server-side-encryption-context",
        "x-amz-server-side-encryption-customer-algorithm",
        "x-amz-server-side-encryption-customer-key",
        "x-amz-server-side-encryption-customer-key-md5",
    ] {
        if u.arbitrary::<bool>().unwrap_or(false)
            && let Ok(val) = u.arbitrary::<String>()
            && let Ok(hv) = HeaderValue::from_str(crate::clamp_utf8(&val, 256))
        {
            headers.insert(HeaderName::from_static(hdr_name), hv);
        }
    }

    let sse_alg = extract_server_side_encryption_from_headers(&headers);
    let ssec = extract_ssec_params_from_headers(&headers);
    let kms_ctx = extract_ssekms_context_from_headers(&headers);

    if let (Ok(alg), Ok((ssec_alg, ssec_key, ssec_md5)), Ok(ctx)) = (&sse_alg, &ssec, &kms_ctx) {
        let kms_key_id = headers
            .get("x-amz-server-side-encryption-aws-kms-key-id")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        let bucket_key_enabled: Option<bool> = u.arbitrary().unwrap_or(None);
        let write_ok = validate_sse_headers_for_write(
            alg.as_deref(),
            kms_key_id.as_ref(),
            ctx.as_ref(),
            ssec_alg.as_ref(),
            ssec_key.as_ref(),
            ssec_md5.as_ref(),
            u.arbitrary().unwrap_or(false),
            bucket_key_enabled,
        );

        // Mutual-exclusion security invariant: SSE-C headers must NEVER co-exist with managed SSE headers!
        let has_any_ssec = ssec_alg.is_some() || ssec_key.is_some() || ssec_md5.is_some();
        let has_any_managed = alg.is_some() || kms_key_id.is_some() || ctx.is_some() || bucket_key_enabled.is_some();
        if has_any_ssec && has_any_managed {
            assert!(
                write_ok.is_err(),
                "validate_sse_headers_for_write accepted mixed SSE-C and managed SSE headers"
            );
        }
        // KMS key ID or context without `aws:kms` must always fail!
        if (kms_key_id.is_some() || ctx.is_some()) && alg.as_deref() != Some("aws:kms") {
            assert!(
                write_ok.is_err(),
                "validate_sse_headers_for_write accepted KMS parameters without aws:kms"
            );
        }

        let built_read = build_ssec_read_headers(ssec_alg.as_ref(), ssec_key.as_ref(), ssec_md5.as_ref());
        let _ = extract_ssec_params_from_headers(&built_read);
    }

    // Metadata case-normalization & strip_managed_encryption_metadata completeness invariant.
    let mut meta = HashMap::new();
    let entry_count: usize = u.int_in_range(0..=8).unwrap_or(3);
    for _ in 0..entry_count {
        let k = u
            .arbitrary::<String>()
            .map(|s| crate::clamp_utf8(&s, 96).to_string())
            .unwrap_or_else(|_| "X-Amz-Server-Side-Encryption".to_string());
        let v = u
            .arbitrary::<String>()
            .map(|s| crate::clamp_utf8(&s, 96).to_string())
            .unwrap_or_else(|_| "AES256".to_string());
        meta.insert(k, v);
    }
    let _ = normalize_encryption_metadata_case(&meta);
    let _ = stored_ssec_metadata(&meta);
    let _ = stored_bucket_key_enabled(&meta);
    let _ = contains_managed_encryption_metadata(&meta);
    let _ = validate_sse_headers_for_read(&meta, &headers);
    let _ = validate_ssec_for_read(&meta, None, None);
    let _ = project_sse_read_response_headers(&meta, None, None);
    let _ = classify_unrecorded_sse_response(&meta, None);

    mark_encrypted_multipart_metadata(&mut meta);
    strip_managed_encryption_metadata(&mut meta);
    assert!(
        !contains_managed_encryption_metadata(&meta) && !stored_ssec_metadata(&meta),
        "strip_managed_encryption_metadata left residual SSE metadata keys: {meta:?}"
    );

    // TLS fingerprint `None` vs `Some(&[])` separation & single-bit sensitivity.
    let fp_none = TlsFingerprint::from_optional_bytes(None, None, None, None, None);
    let fp_empty = TlsFingerprint::from_optional_bytes(Some(b""), None, None, None, None);
    assert_ne!(fp_none, fp_empty, "TlsFingerprint conflated None with Some(&[])");

    if !raw.is_empty() {
        let fp1 = TlsFingerprint::from_optional_bytes(Some(raw), Some(raw), None, None, None);
        let fp1_dup = TlsFingerprint::from_optional_bytes(Some(raw), Some(raw), None, None, None);
        assert_eq!(fp1, fp1_dup);
        let mut flipped = raw.to_vec();
        flipped[0] ^= 0x80;
        let fp2 = TlsFingerprint::from_optional_bytes(Some(&flipped), Some(raw), None, None, None);
        assert_ne!(fp1, fp2);
    }
}
