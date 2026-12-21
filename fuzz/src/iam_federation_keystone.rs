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

//! Fuzzing for `rustfs-iam` (MFA TOTP/recovery/challenge/lockout, Delegation tokens, OIDC/FederatedProfile),
//! `rustfs-credentials` (dual timestamp serde & Unicode-safe secret masking), and `rustfs-keystone`.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use arbitrary::Unstructured;
use rustfs_credentials::{Credentials, Masked, gen_access_key, gen_secret_key};
use rustfs_iam::delegation::{Delegation, Restrictions};
use rustfs_iam::federation::FederatedProfile;
use rustfs_iam::mfa::challenge::{CHALLENGE_TTL_SECONDS, issue as issue_challenge, validate as validate_challenge};
use rustfs_iam::mfa::qr;
use rustfs_iam::mfa::record::{MfaRecord, MfaVerifyError};
use rustfs_iam::mfa::recovery::{
    ConsumeOutcome, StoredRecoveryCode, consume as consume_recovery, hash_code, looks_like_recovery_code,
};
use rustfs_iam::mfa::totp::{TotpSecret, looks_like_totp_code, provisioning_uri};
use rustfs_iam::store::{UserType, sr_wire_user_type, user_type_from_sr_wire};
use rustfs_iam::sys::{get_claims_from_token_with_secret, is_safe_claim_policy_name, remove_verified_federated_policy};
use rustfs_iam::try_decrypt_iam_blob;
use rustfs_keystone::{EC2Credential, KeystoneClient, KeystoneConfig, KeystoneIdentityMapper, KeystoneToken, KeystoneVersion};
use rustfs_policy::auth::{UserIdentity, is_access_key_valid, is_secret_key_valid};
use time::OffsetDateTime;

const MAX_BYTES: usize = 32 * 1024;

fn offline_keystone_client() -> Arc<KeystoneClient> {
    static CLIENT: OnceLock<Arc<KeystoneClient>> = OnceLock::new();
    CLIENT
        .get_or_init(|| {
            Arc::new(
                KeystoneClient::try_new(
                    "https://8.8.8.8:5000".to_string(),
                    KeystoneVersion::V3,
                    None,
                    None,
                    None,
                    "Default".to_string(),
                    true,
                    Duration::from_secs(1),
                )
                .expect("offline KeystoneClient"),
            )
        })
        .clone()
}

pub fn fuzz_iam_federation_and_keystone(data: &[u8]) {
    let capped = if data.len() > MAX_BYTES { &data[..MAX_BYTES] } else { data };
    let lossy = String::from_utf8_lossy(capped);
    let text = crate::clamp_utf8(&lossy, 2048);

    // 1. Raw JSON / blob decoders: Credentials, UserIdentity, Delegation, FederatedProfile, KeystoneToken, IAM blob.
    if let Ok(cred) = serde_json::from_slice::<Credentials>(capped) {
        exercise_credentials_invariants(&cred);
    }
    let _ = serde_json::from_slice::<UserIdentity>(capped);
    if let Ok(delegation) = serde_json::from_slice::<Delegation>(capped) {
        let _ = delegation.restrictions.validate(1_750_000_000);
        let _ = delegation.restrictions.output_bucket();
    }
    if let Ok(restrictions) = serde_json::from_slice::<Restrictions>(capped) {
        verify_restrictions_invariants(&restrictions, 1_750_000_000);
    }
    if let Ok(val) = serde_json::from_slice::<serde_json::Value>(capped) {
        let profile = FederatedProfile::from_claim_value(&val);
        // Security invariant: FederatedProfile::to_claim_value must NEVER emit a bare Value::String
        // (which would enable `${jwt:...}` IAM policy variable expansion) and picture must be `https://` without userinfo.
        if let Some(pic) = profile.picture() {
            let rest = pic.strip_prefix("https://").expect("non-HTTPS picture URL admitted");
            let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
            assert!(!authority.is_empty(), "empty host picture URL admitted: {pic}");
            assert!(!authority.contains('@'), "userinfo picture URL admitted: {pic}");
        }
        if let Some(claim_val) = profile.to_claim_value() {
            assert!(!claim_val.is_string(), "FederatedProfile::to_claim_value emitted bare String");
        }
    }
    if let Ok(kt) = serde_json::from_slice::<KeystoneToken>(capped) {
        let _ = kt.is_expired();
        let _ = kt.is_admin();
        let _ = kt.has_role("admin");
    }
    let _ = serde_json::from_slice::<EC2Credential>(capped);
    if let Ok(kcfg) = serde_json::from_slice::<KeystoneConfig>(capped) {
        let _ = kcfg.get_version();
        let _ = kcfg.validate();
    }
    if capped.len() <= 1024 {
        // Avoid triggering expensive Argon2id KDF on large random inputs; keep raw blob probes tiny.
        let mut quick_blob = capped.to_vec();
        if quick_blob.len() > 32 && matches!(quick_blob[32], 0 | 1) {
            quick_blob[32] = 2;
        }
        let _ = try_decrypt_iam_blob(&quick_blob);
    }

    // 2. Unicode-safe `Masked` formatting & string validators.
    let masked_str = format!("{}", Masked(Some(text)));
    let masked_dbg = format!("{:?}", Masked(Some(text)));
    if !text.is_empty() {
        assert!(!masked_str.is_empty());
        assert!(!masked_dbg.is_empty());
    }
    let _ = is_access_key_valid(text);
    let _ = is_secret_key_valid(text);
    let _ = is_safe_claim_policy_name(text);
    let _ = get_claims_from_token_with_secret(text, "fuzz-jwt-secret");

    // TOTP vs Recovery code lexical classifier disjointness invariant.
    assert!(
        !(looks_like_totp_code(text) && looks_like_recovery_code(text)),
        "token {text:?} matched both TOTP and recovery code classifiers"
    );
    let _ = TotpSecret::from_base32(text);
    let _ = hash_code(text);
    if text.len() <= 128 {
        let _ = qr::render(text);
    }

    // 3. Structured MFA anti-replay/lockout, site-replication UserType bijection, and Keystone tenant mapping.
    let mut u = Unstructured::new(capped);
    exercise_mfa_and_keystone_state_machines(&mut u);
}

fn exercise_credentials_invariants(cred: &Credentials) {
    let _ = format!("{cred:?}");

    // Deterministic Debug redaction check using an injected high-entropy canary secret_key
    // so non-secret fields (e.g. `name`, `description`, `status`, struct/field identifiers) never false-positive.
    const SECRET_CANARY: &str = "CANARY_CRED_SECRET_9941_DO_NOT_LEAK";
    let mut canary_cred = cred.clone();
    canary_cred.secret_key.clear();
    if !format!("{canary_cred:?}").contains(SECRET_CANARY) {
        canary_cred.secret_key = SECRET_CANARY.to_string();
        assert!(!format!("{canary_cred:?}").contains(SECRET_CANARY), "Credentials Debug leaked secret_key");
    }
    if (cred.status == "off" || cred.is_expired() || cred.access_key.len() < 3 || cred.secret_key.len() < 8) && cred.is_valid() {
        panic!("invalid/expired/off Credentials reported is_valid() == true");
    }
    if cred.is_expired() {
        assert!(!cred.is_temp(), "expired Credentials reported is_temp() == true");
    }
    if let Ok(encoded) = serde_json::to_vec(cred) {
        let redecoded: Credentials = serde_json::from_slice(&encoded).expect("Credentials round-trip");
        assert_eq!(redecoded.access_key, cred.access_key);
        assert_eq!(redecoded.secret_key, cred.secret_key);
    }
}

fn verify_restrictions_invariants(r: &Restrictions, now: u64) {
    if r.validate(now).is_ok() {
        assert!(!r.bucket.contains("${") && !r.bucket.contains('*') && !r.bucket.contains('?') && !r.bucket.contains('/'));
        assert!(r.expires_at_unix_seconds > now && r.expires_at_unix_seconds.saturating_sub(now) <= 86_400);
        if let Ok(out_bkt) = r.output_bucket() {
            assert!(!out_bkt.contains("${") && !out_bkt.contains('*') && !out_bkt.contains('/'));
        }
    }
}

fn exercise_mfa_and_keystone_state_machines(u: &mut Unstructured<'_>) {
    let _ = gen_access_key(u.int_in_range(0..=32).unwrap_or(20));
    let _ = gen_secret_key(u.int_in_range(0..=48).unwrap_or(40));

    // Site-replication UserType wire mapping invariants.
    for ut in [UserType::Reg, UserType::Sts, UserType::Svc] {
        let wire = sr_wire_user_type(ut, false);
        assert_eq!(user_type_from_sr_wire(wire), Some(ut));
    }
    assert_eq!(user_type_from_sr_wire(sr_wire_user_type(UserType::None, false)), Some(UserType::Reg));
    assert_eq!(user_type_from_sr_wire(-1), Some(UserType::None));
    assert_eq!(user_type_from_sr_wire(3), Some(UserType::Reg));
    let raw_wire: i64 = u.arbitrary().unwrap_or(99);
    if !(-1..=3).contains(&raw_wire) {
        assert_eq!(user_type_from_sr_wire(raw_wire), None);
    }

    // Verified federated policy removal.
    let mut claims = std::collections::HashMap::new();
    claims.insert("rustfs_verified_policy".to_string(), serde_json::json!("readwrite"));
    let _ = remove_verified_federated_policy(&mut claims);

    // MFA Challenge HMAC binding (including colons inside access_key!).
    let ak = u
        .arbitrary::<String>()
        .map(|s| crate::clamp_utf8(&s, 48).to_string())
        .unwrap_or_else(|_| "svc:team:alice".to_string());
    let ak = if ak.trim().is_empty() { "svc:alice" } else { ak.as_str() };
    let issued_at: u64 = u.int_in_range(1_700_000_000..=1_900_000_000).unwrap_or(1_750_000_000);
    let signing_key: [u8; 32] = u.arbitrary().unwrap_or([0x77; 32]);
    let challenge = issue_challenge(ak, issued_at, &signing_key);
    assert!(validate_challenge(&challenge, ak, issued_at + 10, &signing_key).is_ok());
    assert!(validate_challenge(&challenge, ak, issued_at + CHALLENGE_TTL_SECONDS + 1, &signing_key).is_err());
    let wrong_user = format!("{ak}#other");
    assert!(validate_challenge(&challenge, &wrong_user, issued_at + 10, &signing_key).is_err());
    let mut wrong_key = signing_key;
    wrong_key[0] ^= 0x01;
    assert!(validate_challenge(&challenge, ak, issued_at + 10, &wrong_key).is_err());

    // MFA TOTP + Recovery anti-replay + 5-attempt lockout invariant.
    let secret = TotpSecret::from_base32("JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP").expect("valid base32 TOTP secret");
    assert_eq!(
        TotpSecret::from_base32(&secret.to_base32()).expect("re-parse").to_base32(),
        secret.to_base32()
    );
    let _ = provisioning_uri("RustFS", ak, &secret);

    let base_ts: i64 = 1_750_000_200;
    let now = OffsetDateTime::from_unix_timestamp(base_ts).expect("timestamp");
    let mut record = MfaRecord::new(ak, now);
    record.validate_version().expect("MFA record version");
    record.begin_enrollment(&secret, now);
    let code_t0 = secret.code_at(base_ts as u64);
    record.activate_enrollment(&code_t0, now).expect("activate MFA enrollment");

    // Replaying the exact same TOTP step MUST fail!
    assert_eq!(record.verify(&code_t0, now), Err(MfaVerifyError::ReplayedTotpCode));

    // Recovery code single-use across Crockford Base32 case/hyphen aliases.
    let canonical_rc = "ABCD-EFGH-JKLM";
    let hashed = hash_code(canonical_rc);
    if !hashed.is_empty() {
        let mut stored = vec![StoredRecoveryCode {
            hash: hashed,
            used_at: None,
        }];
        assert!(matches!(
            consume_recovery(&mut stored, "abcd efgh jklm", now),
            ConsumeOutcome::Consumed { .. }
        ));
        assert!(matches!(consume_recovery(&mut stored, canonical_rc, now), ConsumeOutcome::AlreadyUsed));
    }

    // 5 consecutive invalid attempts MUST trigger lockout even against a fresh valid future TOTP code!
    let later = OffsetDateTime::from_unix_timestamp(base_ts + 60).expect("later");
    for _ in 0..5 {
        let _ = record.verify("000000", later);
    }
    assert!(record.lock_remaining_seconds(later).is_some());
    let valid_future_code = secret.code_at((base_ts + 120) as u64);
    let locked_now = OffsetDateTime::from_unix_timestamp(base_ts + 61).expect("locked");
    assert!(matches!(
        record.verify(&valid_future_code, locked_now),
        Err(MfaVerifyError::Locked { .. })
    ));

    // Keystone multi-tenant prefix bijection & RBAC mapper.
    let mut mapper = KeystoneIdentityMapper::new(offline_keystone_client(), true);
    mapper.add_role_mapping("member".to_string(), "readwrite".to_string());
    let _ = mapper.create_default_policies();
    let _ = mapper.map_roles_to_policies(&["member".to_string(), "unknown".to_string()]);
    let _ = mapper.has_permission(&["admin".to_string()], "s3:GetObject", "arn:aws:s3:::bkt/*");

    let raw_bkt: String = u
        .arbitrary::<String>()
        .unwrap_or_default()
        .chars()
        .filter(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        .take(20)
        .collect();
    let raw_proj: String = u
        .arbitrary::<String>()
        .unwrap_or_default()
        .chars()
        .filter(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        .take(16)
        .collect();
    if !raw_bkt.is_empty() && !raw_proj.is_empty() {
        let prefixed = mapper.apply_tenant_prefix(&raw_bkt, Some(&raw_proj));
        assert!(mapper.is_project_bucket(&prefixed, Some(&raw_proj)));
        assert_eq!(mapper.extract_project_id(&prefixed).as_deref(), Some(raw_proj.as_str()));
        assert_eq!(mapper.remove_tenant_prefix(&prefixed, Some(&raw_proj)), raw_bkt);
    }
}
