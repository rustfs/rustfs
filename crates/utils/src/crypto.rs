// Copyright 2024 RustFS Team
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

use hex_simd::{AsOut, AsciiCase};
use hmac::Hmac;
// Miri cannot execute AWS-LC FFI. Keep FIPS builds on the native provider.
#[cfg(all(miri, not(feature = "fips")))]
use hmac::{KeyInit as _, Mac as _};
use hyper::body::Bytes;
use sha2::Sha256;
use std::mem::MaybeUninit;

pub struct HmacSha256Output([u8; 32]);

impl HmacSha256Output {
    #[must_use]
    pub fn into_bytes(self) -> hmac::digest::Output<Hmac<Sha256>> {
        self.0.into()
    }
}

pub trait KeyInit: Sized {
    fn new_from_slice(key: &[u8]) -> Result<Self, hmac::digest::InvalidLength>;
}

pub trait Mac: Sized {
    fn update(&mut self, data: &[u8]);
    fn finalize(self) -> HmacSha256Output;
    fn verify_slice(self, tag: &[u8]) -> Result<(), hmac::digest::MacError>;
}

#[derive(Clone)]
pub struct HmacSha256(aws_lc_rs::hmac::Context);

impl HmacSha256 {
    pub fn new_from_slice(key: &[u8]) -> Result<Self, hmac::digest::InvalidLength> {
        let signing_key = aws_lc_rs::hmac::Key::new(aws_lc_rs::hmac::HMAC_SHA256, key);
        Ok(Self(aws_lc_rs::hmac::Context::with_key(&signing_key)))
    }
}

impl KeyInit for HmacSha256 {
    fn new_from_slice(key: &[u8]) -> Result<Self, hmac::digest::InvalidLength> {
        Self::new_from_slice(key)
    }
}

impl Mac for HmacSha256 {
    fn update(&mut self, data: &[u8]) {
        self.0.update(data);
    }

    fn finalize(self) -> HmacSha256Output {
        let tag = self.0.sign();
        HmacSha256Output(tag.as_ref().try_into().expect("HMAC-SHA256 tag is 32 bytes"))
    }

    fn verify_slice(self, tag: &[u8]) -> Result<(), hmac::digest::MacError> {
        let computed = self.0.sign();
        aws_lc_rs::constant_time::verify_slices_are_equal(computed.as_ref(), tag).map_err(|_| hmac::digest::MacError)
    }
}

/// Streaming SHA-256 digest backed by AWS-LC (`aws-lc-sys` by default; `aws-lc-fips-sys` when
/// built with `--features fips`).
#[derive(Clone)]
pub struct Sha256Hasher(aws_lc_rs::digest::Context);

impl Default for Sha256Hasher {
    fn default() -> Self {
        Self::new()
    }
}

impl Sha256Hasher {
    #[must_use]
    pub fn new() -> Self {
        Self(aws_lc_rs::digest::Context::new(&aws_lc_rs::digest::SHA256))
    }

    #[inline]
    pub fn update(&mut self, data: &[u8]) {
        self.0.update(data);
    }

    #[must_use]
    pub fn finalize(self) -> [u8; 32] {
        crate::sha256::digest_bytes(self.0.finish())
    }
}

/// Compute a one-shot SHA-256 digest using AWS-LC.
#[must_use]
pub fn sha256(data: &[u8]) -> [u8; 32] {
    crate::sha256::hash(data)
}

/// Hardware-accelerated, FIPS-approved AES-256-GMAC sealer backed by `aws-lc-rs`.
///
/// Uses TLS 1.3 AES-256-GCM record sealing with empty plaintext and caller payload as AAD,
/// enforcing strictly increasing 64-bit sequence numbers in the trailing 8 bytes of the nonce.
pub struct Aes256GmacSealer(aws_lc_rs::aead::TlsRecordSealingKey);

impl Aes256GmacSealer {
    pub fn new(key: &[u8; 32]) -> Result<Self, &'static str> {
        let sealing_key =
            aws_lc_rs::aead::TlsRecordSealingKey::new(&aws_lc_rs::aead::AES_256_GCM, aws_lc_rs::aead::TlsProtocolId::TLS13, key)
                .map_err(|_| "failed to initialize AES-256-GMAC sealing key")?;
        Ok(Self(sealing_key))
    }

    pub fn tag(&mut self, nonce: [u8; 12], aad: &[u8]) -> Result<[u8; 16], &'static str> {
        let tag = self
            .0
            .seal_in_place_separate_tag(
                aws_lc_rs::aead::Nonce::assume_unique_for_key(nonce),
                aws_lc_rs::aead::Aad::from(aad),
                &mut [],
            )
            .map_err(|_| "failed to compute AES-256-GMAC tag")?;
        let mut bytes = [0u8; 16];
        bytes.copy_from_slice(tag.as_ref());
        Ok(bytes)
    }
}

/// Hardware-accelerated, FIPS-approved AES-256-GMAC verifier backed by `aws-lc-rs`.
pub struct Aes256GmacOpener(aws_lc_rs::aead::TlsRecordOpeningKey);

impl Aes256GmacOpener {
    pub fn new(key: &[u8; 32]) -> Result<Self, &'static str> {
        let opening_key =
            aws_lc_rs::aead::TlsRecordOpeningKey::new(&aws_lc_rs::aead::AES_256_GCM, aws_lc_rs::aead::TlsProtocolId::TLS13, key)
                .map_err(|_| "failed to initialize AES-256-GMAC opening key")?;
        Ok(Self(opening_key))
    }

    pub fn verify(&self, nonce: [u8; 12], aad: &[u8], tag: &[u8; 16]) -> Result<(), &'static str> {
        let mut tag_buf = *tag;
        self.0
            .open_in_place(
                aws_lc_rs::aead::Nonce::assume_unique_for_key(nonce),
                aws_lc_rs::aead::Aad::from(aad),
                &mut tag_buf,
            )
            .map(|_| ())
            .map_err(|_| "invalid AES-256-GMAC tag")
    }
}

/// Base64 URL safe encoding without padding
/// `base64_encode_url_safe_no_pad(input)`
///
/// # Arguments
/// * `input` - A byte slice to be encoded
///
/// # Returns
/// A `String` containing the Base64 URL safe encoded representation of the input data
pub fn base64_encode_url_safe_no_pad(input: &[u8]) -> String {
    base64_simd::URL_SAFE_NO_PAD.encode_to_string(input)
}

/// Base64 URL safe decoding without padding
/// `base64_decode_url_safe_no_pad(input)`
///
/// # Arguments
/// * `input` - A byte slice containing the Base64 URL safe encoded data
///
/// # Returns
/// A `Result` containing a `Vec<u8>` with the decoded data or a `base64_simd::Error` if decoding fails
///
/// # Errors
/// This function will return an error if the input data is not valid Base64 URL safe encoded data
///
pub fn base64_decode_url_safe_no_pad(input: &[u8]) -> Result<Vec<u8>, base64_simd::Error> {
    base64_simd::URL_SAFE_NO_PAD.decode_to_vec(input)
}

/// encode to hex string (lowercase)
/// `hex(data)`
///
/// # Arguments
/// * `data` - A byte slice to be encoded
///
/// # Returns
/// A `String` containing the hexadecimal representation of the input data in lowercase
///
pub fn hex(data: impl AsRef<[u8]>) -> String {
    hex_simd::encode_to_string(data, hex_simd::AsciiCase::Lower)
}

/// verify sha256 checksum string
///
/// # Arguments
/// * `s` - A string slice to be verified
///
/// # Returns
/// A `bool` indicating whether the input string is exactly 64 lowercase hexadecimal characters.
/// Uppercase hexadecimal characters are not accepted.
pub fn is_sha256_checksum(s: &str) -> bool {
    let is_lowercase_hex = |c: u8| matches!(c, b'0'..=b'9' | b'a'..=b'f');
    s.len() == 64 && s.as_bytes().iter().copied().all(is_lowercase_hex)
}

/// HMAC-SHA1 hashing
/// `hmac_sha1(key, data)`
///
/// # Arguments
/// * `key` - A byte slice representing the HMAC key
/// * `data` - A byte slice representing the data to be hashed
///
/// # Returns
/// A 20-byte array containing the HMAC-SHA1 hash of the input data using the provided key
///
pub fn hmac_sha1(key: impl AsRef<[u8]>, data: impl AsRef<[u8]>) -> [u8; 20] {
    #[cfg(all(miri, not(feature = "fips")))]
    {
        let mut mac = Hmac::<sha1::Sha1>::new_from_slice(key.as_ref()).expect("HMAC accepts any key length");
        mac.update(data.as_ref());
        mac.finalize().into_bytes().into()
    }
    #[cfg(any(not(miri), feature = "fips"))]
    {
        let signing_key = aws_lc_rs::hmac::Key::new(aws_lc_rs::hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY, key.as_ref());
        let tag = aws_lc_rs::hmac::sign(&signing_key, data.as_ref());
        tag.as_ref().try_into().expect("HMAC-SHA1 tag is 20 bytes")
    }
}

/// HMAC-SHA256 hashing
/// `hmac_sha256(key, data)`
///
/// # Arguments
/// * `key` - A byte slice representing the HMAC key
/// * `data` - A byte slice representing the data to be hashed
///
/// # Returns
/// A 32-byte array containing the HMAC-SHA256 hash of the input data using the provided key
///
pub fn hmac_sha256(key: impl AsRef<[u8]>, data: impl AsRef<[u8]>) -> [u8; 32] {
    #[cfg(all(miri, not(feature = "fips")))]
    let mut m = Hmac::<Sha256>::new_from_slice(key.as_ref()).expect("HMAC accepts any key length");
    #[cfg(any(not(miri), feature = "fips"))]
    let mut m = HmacSha256::new_from_slice(key.as_ref()).expect("operation should succeed");
    m.update(data.as_ref());
    m.finalize().into_bytes().into()
}

/// `f(hex(src))`
fn hex_bytes32<R>(src: impl AsRef<[u8]>, f: impl FnOnce(&str) -> R) -> R {
    let buf: &mut [_] = &mut [MaybeUninit::uninit(); 64];
    let ans = hex_simd::encode_as_str(src.as_ref(), buf.as_out(), AsciiCase::Lower);
    f(ans)
}

/// hex of sha256 `f(hex(sha256(data)))`
///
/// # Arguments
/// * `data` - A byte slice representing the data to be hashed
/// * `f` - A closure that takes a string slice and returns a value of type `R`
///
/// # Returns
/// A value of type `R` returned by the closure `f` after processing the hexadecimal
/// representation of the SHA-256 hash of the input data
///
pub fn hex_sha256<R>(data: &[u8], f: impl FnOnce(&str) -> R) -> R {
    hex_bytes32(crate::sha256::hash(data), f)
}

/// `f(hex(sha256(chunk)))`
pub fn hex_sha256_chunk<R>(chunk: &[Bytes], f: impl FnOnce(&str) -> R) -> R {
    hex_bytes32(crate::sha256::hash_slices(chunk.iter().map(Bytes::as_ref)), f)
}

#[test]
fn test_base64_encoding_decoding() {
    let original_uuid_timestamp = "c0194290-d911-45cb-8e12-79ec563f46a8x1735460504394878000";

    let encoded_string = base64_encode_url_safe_no_pad(original_uuid_timestamp.as_bytes());

    println!("Encoded: {}", encoded_string);

    let decoded_bytes = base64_decode_url_safe_no_pad(encoded_string.as_bytes()).expect("operation should succeed");
    let decoded_string = String::from_utf8(decoded_bytes).expect("operation should succeed");

    assert_eq!(decoded_string, original_uuid_timestamp)
}

#[test]
fn sha256_checksum_accepts_exact_lowercase_hex() {
    assert!(is_sha256_checksum("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"));
}

#[test]
fn sha256_checksum_rejects_wrong_length_or_non_lowercase_hex() {
    assert!(!is_sha256_checksum("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcde"));
    assert!(!is_sha256_checksum("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0"));
    assert!(!is_sha256_checksum("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdeg"));
    assert!(!is_sha256_checksum("0123456789ABCDEF0123456789abcdef0123456789abcdef0123456789abcdef"));
}

#[test]
fn sha256_matches_known_digests_for_contiguous_and_chunked_input() {
    #[cfg(feature = "fips")]
    aws_lc_rs::try_fips_mode().expect("AWS-LC FIPS mode must be active for SHA-256");

    for (input, expected) in [
        (&b""[..], "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"),
        (
            &b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"[..],
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1",
        ),
    ] {
        let chunks: Vec<_> = input.chunks(7).map(Bytes::from_static).collect();
        assert_eq!(hex_sha256(input, str::to_owned), expected);
        assert_eq!(hex_sha256_chunk(&chunks, str::to_owned), expected);
        assert_eq!(hex(sha256(input)), expected);

        let mut streaming = Sha256Hasher::new();
        for chunk in input.chunks(7) {
            streaming.update(chunk);
        }
        assert_eq!(hex(streaming.clone().finalize()), expected);
        assert_eq!(hex(streaming.finalize()), expected);
    }
}

#[test]
fn test_hmac_sha256_rfc4231() {
    #[cfg(feature = "fips")]
    aws_lc_rs::try_fips_mode().expect("aws-lc-rs FIPS mode must be active when `rustfs-utils/fips` is enabled");

    let key = [0x0b_u8; 20];
    let data = b"Hi There";
    assert_eq!(hex(hmac_sha1(key, data)), "b617318655057264e28bc0b6fb378c8ef146be00");
    let mac = hmac_sha256(key, data);
    assert_eq!(hex(mac), "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7");

    let mut verifier = <HmacSha256 as KeyInit>::new_from_slice(&key).expect("valid key");
    verifier.update(data);
    assert!(verifier.clone().verify_slice(&mac).is_ok());
    assert!(verifier.verify_slice(&[0_u8; 32]).is_err());
}
