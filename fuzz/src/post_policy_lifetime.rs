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

//! Cross-layer fuzz invariant coupling `rustfs_gateway_sig::SecurityFloor::admit`
//! and `rustfs_gateway_sig::PostPolicy::parse` across arbitrary signing times,
//! submission clocks, policy expirations, and skew windows (`rustfs/rustfs#10856`).

use core::time::Duration;
use http::HeaderMap;
use rustfs_gateway_sig::{
    Admission, AuthError, MAX_PRESIGNED_EXPIRY_SECONDS, OperationFloor, PostPolicy, PostPolicyError, PostPolicyLimits, RawQuery,
    RequestNow, SecurityFloor, SigService, SkewWindow, WireView,
};
use time::OffsetDateTime;

const BASE_SIGNED_AT_UNIX: i64 = 1_767_323_045; // 2026-01-02T03:04:05Z
const DUMMY_SIG: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

fn base64_encode(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = if chunk.len() > 1 { u32::from(chunk[1]) } else { 0 };
        let b2 = if chunk.len() > 2 { u32::from(chunk[2]) } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((triple >> 6) & 0x3f) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(triple & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn format_amz_date(unix_secs: i64) -> (String, String) {
    let dt = OffsetDateTime::from_unix_timestamp(unix_secs).expect("valid bounded timestamp");
    let day = format!("{:04}{:02}{:02}", dt.year(), u8::from(dt.month()), dt.day());
    let full = format!("{day}T{:02}{:02}{:02}Z", dt.hour(), dt.minute(), dt.second());
    (day, full)
}

fn format_iso_expiry(unix_secs: i64) -> String {
    let dt = OffsetDateTime::from_unix_timestamp(unix_secs).expect("valid bounded expiry");
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        dt.year(),
        u8::from(dt.month()),
        dt.day(),
        dt.hour(),
        dt.minute(),
        dt.second()
    )
}

fn check_case(signed_at: i64, now_offset: i64, ttl_secs: i64, skew_past_secs: u64, skew_future_secs: u64) {
    let now_unix = signed_at + now_offset;
    let expiry_unix = signed_at + ttl_secs;
    let (day, amz_date) = format_amz_date(signed_at);
    let credential = format!("AKIAIOSFODNN7EXAMPLE/{day}/us-east-1/s3/aws4_request");
    let expiry_iso = format_iso_expiry(expiry_unix);
    let policy_json = format!(
        r#"{{"expiration":"{expiry_iso}","conditions":[{{"bucket":"fuzz-bkt"}},{{"key":"k.bin"}},{{"x-amz-algorithm":"AWS4-HMAC-SHA256"}},{{"x-amz-credential":"{credential}"}},{{"x-amz-date":"{amz_date}"}}]}}"#
    );
    let policy_b64 = base64_encode(policy_json.as_bytes());
    let owned_fields = [
        ("bucket", "fuzz-bkt"),
        ("key", "k.bin"),
        ("x-amz-algorithm", "AWS4-HMAC-SHA256"),
        ("x-amz-credential", credential.as_str()),
        ("x-amz-date", amz_date.as_str()),
        ("policy", policy_b64.as_str()),
        ("x-amz-signature", DUMMY_SIG),
    ];

    let headers = HeaderMap::new();
    let view = WireView::new(&headers, RawQuery::new("")).with_form_fields(&owned_fields);
    let op = OperationFloor::builtin("PostObject", SigService::S3).allow_post_policy();
    let skew = SkewWindow::new(Duration::from_secs(skew_past_secs), Duration::from_secs(skew_future_secs));
    let floor = SecurityFloor::default().with_skew_window(skew);
    let now = RequestNow::from_unix_seconds(now_unix);

    let floor_res = floor.admit(view, &op, now);
    let future_limit = i64::try_from(skew.future().as_secs()).expect("skew fits i64");
    let seven_days = i64::try_from(MAX_PRESIGNED_EXPIRY_SECONDS).expect("seven days fits i64");

    if signed_at - now_unix > future_limit {
        assert_eq!(
            floor_res.err(),
            Some(AuthError::RequestTimeTooSkewed),
            "future-dated POST form must be rejected by SecurityFloor: signed_at={signed_at} now={now_unix} future_limit={future_limit}"
        );
        return;
    }

    if now_unix - signed_at > seven_days {
        assert_eq!(
            floor_res.err(),
            Some(AuthError::RequestTimeTooSkewed),
            "POST form older than 7 days must be rejected by SecurityFloor: signed_at={signed_at} now={now_unix}"
        );
        let parsed = PostPolicy::parse(&owned_fields, "k.bin", PostPolicyLimits::default(), now);
        assert_eq!(
            parsed.err(),
            Some(PostPolicyError::Expired),
            "POST policy older than 7 days must also fail PostPolicy::parse: signed_at={signed_at} now={now_unix}"
        );
        return;
    }

    assert!(
        matches!(floor_res, Ok(Admission::Sealed(_))),
        "POST form within 7-day ceiling and future skew must be admitted by SecurityFloor (#10856): signed_at={signed_at} now={now_unix} skew_past={skew_past_secs} res={floor_res:?}"
    );

    let parsed = PostPolicy::parse(&owned_fields, "k.bin", PostPolicyLimits::default(), now);
    if now_unix >= expiry_unix || ttl_secs <= 0 {
        assert_eq!(
            parsed.err(),
            Some(PostPolicyError::Expired),
            "expired or non-positive-TTL POST policy must fail PostPolicy::parse: signed_at={signed_at} now={now_unix} expiry={expiry_unix}"
        );
    } else {
        assert!(
            parsed.is_ok(),
            "unexpired POST policy within 7-day ceiling must succeed PostPolicy::parse: now={now_unix} expiry={expiry_unix} err={:?}",
            parsed.err()
        );
    }
}

/// Deterministic boundary checks run from `corpus_smoke` (kept out of the per-iteration fuzz loop).
pub fn verify_post_policy_lifetime_boundaries() {
    let seven_days = i64::try_from(MAX_PRESIGNED_EXPIRY_SECONDS).expect("seven days fits i64");
    // Past 15m skew, unexpired (+1h)
    check_case(BASE_SIGNED_AT_UNIX, 901, 3_600, 900, 900);
    // 1s before expiration under a narrowed 60s skew window
    check_case(BASE_SIGNED_AT_UNIX, 3_599, 3_600, 60, 900);
    // Exact expiration instant
    check_case(BASE_SIGNED_AT_UNIX, 3_600, 3_600, 900, 900);
    // Exact future skew boundary and 1s past future skew
    check_case(BASE_SIGNED_AT_UNIX, -900, 3_600, 900, 900);
    check_case(BASE_SIGNED_AT_UNIX, -901, 3_600, 900, 900);
    // Exact 7-day signing-key ceiling and 1s past it (with far-future +30d expiration)
    check_case(BASE_SIGNED_AT_UNIX, seven_days, 30 * 86_400, 900, 900);
    check_case(BASE_SIGNED_AT_UNIX, seven_days + 1, 30 * 86_400, 900, 900);
    // Non-positive TTL (ttl == 0 and ttl < 0) even when client clock is slightly ahead of server
    check_case(BASE_SIGNED_AT_UNIX, -10, 0, 900, 900);
    check_case(BASE_SIGNED_AT_UNIX, -30, -10, 900, 900);
}

/// Fuzz driver verifying `SecurityFloor::admit` + `PostPolicy::parse` temporal invariants (#10856).
pub fn fuzz_post_policy_lifetime(data: &[u8]) {
    if data.len() < 14 {
        return;
    }
    let signed_shift = i64::from(u32::from_le_bytes([data[0], data[1], data[2], data[3]]) % 2_000_000);
    let raw_now = i32::from_le_bytes([data[4], data[5], data[6], data[7]]);
    // Span [-5_000s, +900_000s] to cover future skew, 15m skew, <= 7 days, and > 7 days.
    let now_offset = i64::from(raw_now.rem_euclid(905_000) - 5_000);
    let raw_ttl = i32::from_le_bytes([data[8], data[9], data[10], data[11]]);
    // Span [-3_600s, +1_200_000s] to cover ttl <= 0, short TTLs, and > 7-day expirations.
    let ttl_secs = i64::from(raw_ttl.rem_euclid(1_203_600) - 3_600);
    let skew_past = u64::from(data[12]) * 4 + 1;
    let skew_future = u64::from(data[13]) * 4 + 1;

    check_case(BASE_SIGNED_AT_UNIX + signed_shift, now_offset, ttl_secs, skew_past, skew_future);
}
