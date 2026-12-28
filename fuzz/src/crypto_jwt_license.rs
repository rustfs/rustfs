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

//! Fuzzing for `rustfs-crypto`: `encdec` envelope & DARE fragmented `stream_io` encryption,
//! HS512 JWT algorithm-confusion / expiry guards, and RSASSA-PSS signed license tokens.

use std::sync::OnceLock;

use arbitrary::Unstructured;
use rsa::{
    PrivateKey, PublicKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey, LineEnding},
};
use rustfs_crypto::license_token::Token;
use rustfs_crypto::{
    decrypt_data, decrypt_stream_io, encrypt_data, encrypt_stream_io, jwt_decode, jwt_encode, parse_license_with_public_key,
    parse_signed_license_token, sign_license_token,
};

const MAX_BYTES: usize = 36 * 1024;

struct FuzzRsaFixtures {
    private_pem: String,
    public_pem: String,
    presigned_token: String,
    presigned_expected: Token,
}

// Generate an ephemeral 2048-bit RSA keypair and pre-signed license token once at runtime so:
// 1. No private-key PEM literal is ever committed (`scripts/check_embedded_secrets.sh`), and
// 2. Fast public-key (`e = 65537`) verification runs on every input without paying 2048-bit RSA
//    private-key (`d`) exponentiation on every fuzz iteration.
fn fuzz_rsa_fixtures() -> &'static FuzzRsaFixtures {
    static FIXTURES: OnceLock<FuzzRsaFixtures> = OnceLock::new();
    FIXTURES.get_or_init(|| {
        let mut rng = rand::rng();
        let private_key = PrivateKey::new(&mut rng, 2048).expect("generate ephemeral fuzz RSA key");
        let public_key = PublicKey::from(&private_key);
        let private_pem = private_key
            .to_pkcs8_pem(LineEnding::LF)
            .expect("encode ephemeral fuzz RSA private key")
            .to_string();
        let public_pem = public_key
            .to_public_key_pem(LineEnding::LF)
            .expect("encode ephemeral fuzz RSA public key");
        let presigned_expected = Token {
            name: "rustfs-enterprise-canary".to_string(),
            expired: 4_102_444_800,
        };
        let presigned_token = sign_license_token(&presigned_expected, &private_pem).expect("pre-sign fuzz license token");
        FuzzRsaFixtures {
            private_pem,
            public_pem,
            presigned_token,
            presigned_expected,
        }
    })
}

pub fn fuzz_crypto_jwt_encdec_license(data: &[u8]) {
    let capped = if data.len() > MAX_BYTES { &data[..MAX_BYTES] } else { data };
    let fixtures = fuzz_rsa_fixtures();

    // 1. Raw untrusted decrypt_data & decrypt_stream_io framing probes.
    // Remap byte 32 away from 0x00/0x01 (64 MiB Argon2id KDF) so raw parser fuzzing stays fast,
    // and only invoke PBKDF2 decryption on non-trivial lengths or sparse inputs to avoid KDF slow-units.
    let run_heavy_kdf_and_rsa = capped.first().copied().unwrap_or(0) & 0x3F == 0;
    if capped.len() < 45 || run_heavy_kdf_and_rsa || capped.get(32).is_some_and(|b| *b > 0x02) {
        // Short (<45B) or invalid-alg-ID (>0x02) inputs exercise header/framing rejection before any KDF!
        let _ = decrypt_data(b"fuzz-master-secret", capped);
        let _ = decrypt_stream_io(b"fuzz-master-secret", capped);
    } else if capped.len() <= 256 {
        let mut fast_cipher = capped.to_vec();
        if matches!(fast_cipher[32], 0x00 | 0x01) {
            fast_cipher[32] = 0x02;
        }
        let _ = decrypt_data(b"fuzz-master-secret", &fast_cipher);
        let _ = decrypt_stream_io(b"fuzz-master-secret", &fast_cipher);
    }

    // 2. Raw untrusted JWT & signed license token / PEM decoders (fast on every input).
    let lossy = String::from_utf8_lossy(capped);
    let text = crate::clamp_utf8(&lossy, 2048);
    let _ = jwt_decode(text, b"fuzz-jwt-secret-key-32bytes-minimum");
    let _ = parse_signed_license_token(text, &fixtures.public_pem);
    let _ = parse_license_with_public_key(text, text);

    // 3. Structured round-trip & tamper-detection invariants.
    let mut u = Unstructured::new(capped);
    exercise_fast_jwt_and_license_verify(&mut u, fixtures);
    if run_heavy_kdf_and_rsa {
        exercise_heavy_kdf_and_rsa_roundtrips(&mut u, fixtures);
    }
}

fn exercise_fast_jwt_and_license_verify(u: &mut Unstructured<'_>, fixtures: &FuzzRsaFixtures) {
    let password = u.bytes(u.len().min(24)).unwrap_or(b"pw-default").to_vec();
    let password = if password.is_empty() {
        b"pw-non-empty".to_vec()
    } else {
        password
    };
    let mut wrong_pw = password.clone();
    wrong_pw[0] ^= 0xFF;

    // JWT HS512 round-trip + algorithm-confusion (`alg: "none"`) & wrong-secret rejection (microseconds).
    let future_exp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs().saturating_add(3600))
        .unwrap_or(2_100_000_000);
    let sub = u
        .arbitrary::<String>()
        .map(|s| crate::clamp_utf8(&s, 64).to_string())
        .unwrap_or_else(|_| "alice".to_string());
    let claims = serde_json::json!({
        "sub": sub,
        "exp": future_exp,
        "role": "console-admin"
    });
    let jwt_tok = jwt_encode(&password, &claims).expect("jwt_encode HS512");
    let decoded = jwt_decode(&jwt_tok, &password).expect("jwt_decode valid HS512");
    assert_eq!(decoded.claims["sub"], claims["sub"]);
    assert!(jwt_decode(&jwt_tok, &wrong_pw).is_err());
    let alg_none_jwt = "eyJhbGciOiJub25lIiwidHlwIjoiSldUIn0.eyJzdWIiOiJhZG1pbiIsImV4cCI6NDEwMjQ0NDgwMH0.";
    assert!(jwt_decode(alg_none_jwt, &password).is_err());
    assert!(jwt_decode(alg_none_jwt, b"").is_err());

    // Fast public-key (`e = 65537`) verification of cached pre-signed RSA-PSS token + arbitrary mutation rejection.
    let verified = parse_signed_license_token(&fixtures.presigned_token, &fixtures.public_pem).expect("verify presigned token");
    assert_eq!(verified.name, fixtures.presigned_expected.name);
    assert_eq!(verified.expired, fixtures.presigned_expected.expired);
    let mut mutated_bytes = fixtures.presigned_token.clone().into_bytes();
    if !mutated_bytes.is_empty() {
        let pos = u.arbitrary::<usize>().unwrap_or(0) % mutated_bytes.len();
        mutated_bytes[pos] = if mutated_bytes[pos] == b'A' { b'B' } else { b'A' };
        if let Ok(mutated_str) = std::str::from_utf8(&mutated_bytes) {
            let _ = parse_signed_license_token(mutated_str, &fixtures.public_pem);
        }
    }
}

fn exercise_heavy_kdf_and_rsa_roundtrips(u: &mut Unstructured<'_>, fixtures: &FuzzRsaFixtures) {
    let password = u.bytes(u.len().min(24)).unwrap_or(b"pw-default").to_vec();
    let password = if password.is_empty() {
        b"pw-non-empty".to_vec()
    } else {
        password
    };
    let mut wrong_pw = password.clone();
    wrong_pw[0] ^= 0xFF;

    // Exercise single-envelope `encrypt_data`/`decrypt_data` AND multi-chunk DARE `encrypt_stream_io` (> 16 KiB boundary!).
    let plain_len: usize = if u.arbitrary::<bool>().unwrap_or(false) {
        u.int_in_range(16_380..=16_500).unwrap_or(16_385)
    } else {
        u.int_in_range(0..=512).unwrap_or(64)
    };
    let seed = u.bytes(u.len().min(256)).unwrap_or(b"crypto-seed");
    let mut plaintext = Vec::with_capacity(plain_len);
    if seed.is_empty() {
        plaintext.resize(plain_len, 0x6B);
    } else {
        while plaintext.len() < plain_len {
            let take = (plain_len - plaintext.len()).min(seed.len());
            plaintext.extend_from_slice(&seed[..take]);
        }
    }

    let ct = encrypt_data(&password, &plaintext).expect("encrypt_data");
    let pt = decrypt_data(&password, &ct).expect("decrypt_data valid");
    assert_eq!(pt, plaintext);
    assert!(decrypt_data(&wrong_pw, &ct).is_err());

    if !ct.is_empty() {
        let mut tampered_ct = ct;
        let idx = u.arbitrary::<usize>().unwrap_or(0) % tampered_ct.len();
        if idx == 32 {
            tampered_ct[idx] = 0x07;
        } else {
            tampered_ct[idx] ^= 0x01;
        }
        assert!(decrypt_data(&password, &tampered_ct).is_err());
    }

    let stream_ct = encrypt_stream_io(&password, &plaintext).expect("encrypt_stream_io");
    let stream_pt = decrypt_stream_io(&password, &stream_ct).expect("decrypt_stream_io valid");
    assert_eq!(stream_pt, plaintext);

    if plaintext.len() > 16_384 && stream_ct.len() > 41 + 16_384 + 16 {
        let truncated_first_chunk = &stream_ct[..41 + 16_384 + 16];
        assert!(
            decrypt_stream_io(&password, truncated_first_chunk).is_err(),
            "decrypt_stream_io failed to reject multi-chunk truncation missing final-chunk AAD flag"
        );
    }

    let future_exp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs().saturating_add(3600))
        .unwrap_or(2_100_000_000);
    let sub = u
        .arbitrary::<String>()
        .map(|s| crate::clamp_utf8(&s, 64).to_string())
        .unwrap_or_else(|_| "rustfs-enterprise".to_string());
    let lic_tok = Token {
        name: if sub.is_empty() {
            "rustfs-enterprise".to_string()
        } else {
            sub
        },
        expired: future_exp,
    };
    let signed = sign_license_token(&lic_tok, &fixtures.private_pem).expect("sign_license_token");
    let verified = parse_signed_license_token(&signed, &fixtures.public_pem).expect("verify license token");
    assert_eq!(verified.name, lic_tok.name);
    assert_eq!(verified.expired, lic_tok.expired);
}
