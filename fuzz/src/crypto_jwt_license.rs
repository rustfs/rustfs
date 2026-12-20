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

use arbitrary::Unstructured;
use rustfs_crypto::license_token::Token;
use rustfs_crypto::{
    decrypt_data, decrypt_stream_io, encrypt_data, encrypt_stream_io, jwt_decode, jwt_encode, parse_license_with_public_key,
    parse_signed_license_token, sign_license_token,
};

const MAX_BYTES: usize = 36 * 1024;

// Test-only ephemeral 2048-bit RSA fixture used solely to fuzz RSASSA-PSS license signing & verification.
const FUZZ_RSA_PRIVATE_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----\n\
MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQCxrj1yjw0sGGW8\n\
9FbHc4qI6HRhYfAw+gqR1yyNm/1Hd3AMbofelmIz+580U76qp2erd2mcVtzM6L43\n\
NPNUn9cIARmaGxOnDl4WNs4m/euJjvFPDAcibCx4Ca/THLXSw+HkX9k5jksHaVlN\n\
THKjLWv1ka+vNiXn9BJwFm3hxphNiBGuJzqCNF4F+9lYckfc2WmHHSLhENg6utG7\n\
/XofuFGWQZ/ZfgR0bhofzD132qDPt3WsrtG3vZHqjCCoHzrdaAEHkQbb+HGPNBzG\n\
SOPbfLhHQgDNiKFUdq/Ji0B+m18VzdoP0Mtvu5XtOUHpd36jeDFQt6IdA/edw9Ru\n\
4iQQxq/pAgMBAAECggEAHkfknv50LzylMhOuKmWtiXGcS/Bl/+LNJFe4dxXLj39y\n\
cBvyOeQFLnjGhCN1jh3jlBxQul0vWhicOkpi4dwvyGRvmYzdx42ySTTj409I8fOT\n\
enZBTQOEfJyiA2eUMSxC9inDmoR+ku/IUV0i+F5IVNyURVcEFMjKz6Fy7pRq5mNu\n\
FpXd3eIvmjKeg/l50Mp8PngITaqrQjAJL0lK8LijlQ/B92K4zoVFFIsPK1pGMfZd\n\
RmPo1v0TY10TJQj4qCGZj5NqAF02AVqkWxmor3hPThfxRJpDYDM9yu/OcgvzU4CW\n\
uz+gwybxcQD42TQFoufQKBpoCmo4iKv11gpopHJiBQKBgQDr/yDdWR3Wtlu5v8sT\n\
MYhU5iLSlVQR9MuH9HQ5crFHP3vPYcMlJQTXoew9e/nxOO6T7nNJF58FcjNCsoRA\n\
Jcn9nie/6mguGw4anJZ+ltT0EhrWpHOXbE26DPTwh7xboA3ot4oioSxxnoZeguBj\n\
BNe594XZOGaE79JOVJbVLD2+iwKBgQDAvbfOARci4x1GwQQ450UjXihvYhAL9H27\n\
KQGmNriZZKeglVPc4APv3gYOAHl8IHqOhiohtuGj3KjwnT5u4F05USOP+UKN4wX+\n\
uw8Rg29XU1tM/L3Za1ICxj70CILLo1FeVf+mtAYb5ZNUfKSQ4gyDLWc7dEZ3LKMZ\n\
02sJm2rt2wKBgGjGFCkxb3Xr8D0/UUFsNEK9CajEc1alf9cUSKVYriwbmzQvCxxq\n\
mwPA98k0SXs283Tp4HUK76bTVL6/0sdH/62BkdQ6lZYinNhjvMzm2hSiFRhGWqtX\n\
ggqfxf8jxBRJsuMm2UUWmUy4PJ+pK0XK2JvPsLUHvTw33P65v11VDvSRAoGBAIgY\n\
bmUkF/YmcFG5kQWtKAClR9/+Wl5WsUEq32NCWG7XyBV329OmyqDhIV1ZsG6ZcHCb\n\
A7zyqblO4mukXKVl/+2tAXN0Ci6uE1mfNDClokUDMwDVpiiTw0D6QxGFwPWRyK7Y\n\
AsDvdTDVloadzIYRV8x4juBIZklYV4Kw6m/KMmLpAoGALnytWCv5rhkN6G0B+m61\n\
Jtr3AlB9xr0wQtmDrbMzgCSPG8CpT4Qf/KJRuHYA1TVLTDTd/XbiV/88CZWlDgsT\n\
ENoVtP89c+UIh2Qq4hUVCSVWKPM2QOaRmnnbgphmCMmgWZ03b5Tk59afN4mD50Z2\n\
JRk07OW18m5IOqULZm6pi/g=\n\
-----END PRIVATE KEY-----";

const FUZZ_RSA_PUBLIC_KEY_PEM: &str = "-----BEGIN PUBLIC KEY-----\n\
MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAsa49co8NLBhlvPRWx3OK\n\
iOh0YWHwMPoKkdcsjZv9R3dwDG6H3pZiM/ufNFO+qqdnq3dpnFbczOi+NzTzVJ/X\n\
CAEZmhsTpw5eFjbOJv3riY7xTwwHImwseAmv0xy10sPh5F/ZOY5LB2lZTUxyoy1r\n\
9ZGvrzYl5/QScBZt4caYTYgRric6gjReBfvZWHJH3Nlphx0i4RDYOrrRu/16H7hR\n\
lkGf2X4EdG4aH8w9d9qgz7d1rK7Rt72R6owgqB863WgBB5EG2/hxjzQcxkjj23y4\n\
R0IAzYihVHavyYtAfptfFc3aD9DLb7uV7TlB6Xd+o3gxULeiHQP3ncPUbuIkEMav\n\
6QIDAQAB\n\
-----END PUBLIC KEY-----";

pub fn fuzz_crypto_jwt_encdec_license(data: &[u8]) {
    let capped = if data.len() > MAX_BYTES { &data[..MAX_BYTES] } else { data };

    // 1. Raw untrusted decrypt_data & decrypt_stream_io probes.
    // Remap byte 32 away from 0x00/0x01 (64 MiB Argon2id KDF) so raw parser fuzzing runs at high throughput.
    let mut fast_cipher = capped.to_vec();
    if fast_cipher.len() > 32 && matches!(fast_cipher[32], 0x00 | 0x01) {
        fast_cipher[32] = 0x02;
    }
    let _ = decrypt_data(b"fuzz-master-secret", &fast_cipher);
    let _ = decrypt_stream_io(b"fuzz-master-secret", &fast_cipher);

    // 2. Raw untrusted JWT & signed license token / PEM decoders.
    let lossy = String::from_utf8_lossy(capped);
    let text = crate::clamp_utf8(&lossy, 2048);
    let _ = jwt_decode(text, b"fuzz-jwt-secret-key-32bytes-minimum");
    let _ = parse_signed_license_token(text, FUZZ_RSA_PUBLIC_KEY_PEM);
    let _ = parse_license_with_public_key(text, text);

    // 3. Structured round-trip & tamper-detection invariants.
    let mut u = Unstructured::new(capped);
    exercise_crypto_invariants(&mut u);
}

fn exercise_crypto_invariants(u: &mut Unstructured<'_>) {
    let password = u.bytes(u.len().min(24)).unwrap_or(b"pw-default").to_vec();
    let password = if password.is_empty() {
        b"pw-non-empty".to_vec()
    } else {
        password
    };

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

    let mut wrong_pw = password.clone();
    wrong_pw[0] ^= 0xFF;
    assert!(decrypt_data(&wrong_pw, &ct).is_err());

    if !ct.is_empty() {
        let mut tampered_ct = ct;
        let idx = u.arbitrary::<usize>().unwrap_or(0) % tampered_ct.len();
        // Keep algorithm byte out of Argon2id 0x00/0x01 when flipping byte 32.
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

    // Multi-chunk truncation attack check (41B header + 16384B payload + 16B tag = 16441B for chunk 0).
    if plaintext.len() > 16_384 && stream_ct.len() > 41 + 16_384 + 16 {
        let truncated_first_chunk = &stream_ct[..41 + 16_384 + 16];
        assert!(
            decrypt_stream_io(&password, truncated_first_chunk).is_err(),
            "decrypt_stream_io failed to reject multi-chunk truncation missing final-chunk AAD flag"
        );
    }

    // JWT HS512 round-trip + algorithm-confusion (`alg: "none"`) & wrong-secret rejection.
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
    // Reject forged `alg: "none"` JWT (`{"alg":"none","typ":"JWT"}`).
    let alg_none_jwt = "eyJhbGciOiJub25lIiwidHlwIjoiSldUIn0.eyJzdWIiOiJhZG1pbiIsImV4cCI6NDEwMjQ0NDgwMH0.";
    assert!(jwt_decode(alg_none_jwt, &password).is_err());
    assert!(jwt_decode(alg_none_jwt, b"").is_err());

    // RSASSA-PSS license token sign/verify round-trip + tamper rejection.
    let lic_tok = Token {
        name: if sub.is_empty() {
            "rustfs-enterprise".to_string()
        } else {
            sub
        },
        expired: future_exp,
    };
    let signed = sign_license_token(&lic_tok, FUZZ_RSA_PRIVATE_KEY_PEM).expect("sign_license_token");
    let verified = parse_signed_license_token(&signed, FUZZ_RSA_PUBLIC_KEY_PEM).expect("verify license token");
    assert_eq!(verified.name, lic_tok.name);
    assert_eq!(verified.expired, lic_tok.expired);
}
