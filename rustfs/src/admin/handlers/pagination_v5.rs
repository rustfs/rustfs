// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Opaque Admin read positions. Every page is authorized again before opening its cursor.

use crate::admin::operation::AdminRequest;
use crate::admin::runtime_sources::app_context_from_envelope;
use aes_gcm::{
    Aes256Gcm, Nonce,
    aead::{Aead, KeyInit},
};
use http::{StatusCode, header};
use rand::RngExt;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::crypto::{HmacSha256, Mac};
use rustfs_utils::{base64_decode_url_safe_no_pad, base64_encode_url_safe_no_pad};
use serde::{Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use uuid::Uuid;
use zeroize::Zeroizing;

const MAX_TOKEN_LEN: usize = 16 * 1024;
const NONCE_LEN: usize = 12;

pub(super) fn page_size(raw: Option<&str>) -> S3Result<usize> {
    let Some(raw) = raw else { return Ok(50) };
    if !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(s3_error!(InvalidArgument, "invalid page size"));
    }
    let value = raw
        .parse::<u32>()
        .map_err(|_| s3_error!(InvalidArgument, "invalid page size"))?;
    Ok(if value == 0 { 50 } else { value.min(500) as usize })
}

pub(super) fn invalid_page_token() -> S3Error {
    let mut error = S3Error::new(S3ErrorCode::Custom("InvalidPageToken".into()));
    error.set_status_code(StatusCode::BAD_REQUEST);
    error
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable, "page cursor unavailable")
}

pub(super) struct PageScope(Aes256Gcm);

impl PageScope {
    /// Include normalized filters, parent identity, view and order in 'selection'.
    /// Page length and continuation position must not affect the scope.
    pub(super) fn new(req: &AdminRequest, method: &'static str, selection: &impl Serialize) -> S3Result<Self> {
        let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
        let caller = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
        let root = app.action_credentials().get().ok_or_else(unavailable)?;
        let secret = Zeroizing::new(root.secret_key.into_bytes());
        let authority = req
            .uri()
            .authority()
            .map(|a| a.as_str())
            .or_else(|| req.headers().get(header::HOST).and_then(|value| value.to_str().ok()))
            .filter(|value| !value.is_empty())
            .ok_or_else(|| s3_error!(InvalidRequest))?;
        let session = caller
            .session_token()
            .map(|token| <[u8; 32]>::from(Sha256::digest(token.as_bytes())));
        Self::for_identity(
            &secret,
            app.object_store().id,
            &(
                authority,
                req.console_api_prefix(),
                req.management_listener(),
                method,
                caller.access_key(),
                session,
                selection,
            ),
        )
    }

    fn for_identity(secret: &[u8], deployment: Uuid, scope: &impl Serialize) -> S3Result<Self> {
        if secret.is_empty() || deployment.is_nil() {
            return Err(unavailable());
        }
        let mut mac = <HmacSha256 as rustfs_utils::crypto::KeyInit>::new_from_slice(secret).map_err(|_| unavailable())?;
        mac.update(b"rustfs.admin.v5.page.v1\0");
        mac.update(deployment.as_bytes());
        mac.update(&serde_json::to_vec(scope).map_err(|_| unavailable())?);
        let key = Zeroizing::new(<[u8; 32]>::from(mac.finalize().into_bytes()));
        Ok(Self(Aes256Gcm::new_from_slice(key.as_slice()).map_err(|_| unavailable())?))
    }

    pub(super) fn encode(&self, position: &impl Serialize) -> S3Result<String> {
        let plain = serde_json::to_vec(position).map_err(|_| unavailable())?;
        let mut nonce = [0u8; NONCE_LEN];
        rand::rng().fill(&mut nonce);
        let ciphertext = self
            .0
            .encrypt(&Nonce::from(nonce), plain.as_slice())
            .map_err(|_| unavailable())?;
        let encoded = base64_encode_url_safe_no_pad(&[nonce.as_slice(), ciphertext.as_slice()].concat());
        if encoded.len() > MAX_TOKEN_LEN {
            return Err(unavailable());
        }
        Ok(encoded)
    }

    pub(super) fn decode<T: DeserializeOwned>(&self, token: Option<&str>) -> S3Result<Option<T>> {
        let Some(token) = token else { return Ok(None) };
        if token.is_empty() || token.len() > MAX_TOKEN_LEN {
            return Err(invalid_page_token());
        }
        let sealed = base64_decode_url_safe_no_pad(token.as_bytes()).map_err(|_| invalid_page_token())?;
        let (nonce, ciphertext) = sealed.split_first_chunk::<NONCE_LEN>().ok_or_else(invalid_page_token)?;
        let plain = self
            .0
            .decrypt(&Nonce::from(*nonce), ciphertext)
            .map_err(|_| invalid_page_token())?;
        serde_json::from_slice(&plain).map(Some).map_err(|_| invalid_page_token())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn page_size_has_one_default_and_a_hard_limit() {
        for raw in [None, Some("0"), Some("50")] {
            assert_eq!(page_size(raw).unwrap(), 50);
        }
        assert_eq!(page_size(Some("1")).unwrap(), 1);
        assert_eq!(page_size(Some("501")).unwrap(), 500);
        for raw in ["", "-1", " 3", "+3", "1.0", "4294967296"] {
            assert_eq!(page_size(Some(raw)).unwrap_err().status_code(), Some(StatusCode::BAD_REQUEST));
        }
    }

    #[test]
    fn positions_are_bound_to_the_request_and_deployment_and_hide_raw_keys() {
        let secret = b"page-codec-test";
        let deployment = Uuid::new_v4();
        let original = ["host", "reader", "list", "parent", "basic", "filter", "asc", "generation"];
        let first = PageScope::for_identity(secret, deployment, &original).unwrap();
        let position = ("folder/a /+%猫", "version-1");
        let token = first.encode(&position).unwrap();
        assert!(!token.contains("folder"));
        assert_ne!(first.encode(&position).unwrap(), token);
        let resumed = PageScope::for_identity(secret, deployment, &original).unwrap();
        assert_eq!(
            resumed.decode::<(String, String)>(Some(&token)).unwrap(),
            Some((position.0.into(), position.1.into()))
        );
        assert_eq!(resumed.decode::<String>(None).unwrap(), None);
        for index in 0..original.len() {
            let mut changed = original;
            changed[index] = "other";
            let page = PageScope::for_identity(secret, deployment, &changed).unwrap();
            assert!(page.decode::<(String, String)>(Some(&token)).is_err());
        }
        let other = PageScope::for_identity(secret, Uuid::new_v4(), &original).unwrap();
        assert!(other.decode::<(String, String)>(Some(&token)).is_err());
        let mut raw = base64_decode_url_safe_no_pad(token.as_bytes()).unwrap();
        raw[NONCE_LEN] ^= 1;
        assert!(
            first
                .decode::<(String, String)>(Some(&base64_encode_url_safe_no_pad(&raw)))
                .is_err()
        );
        assert!(PageScope::for_identity(secret, Uuid::nil(), &original).is_err());
        assert!(PageScope::for_identity(b"", deployment, &original).is_err());
        assert!(first.decode::<String>(Some(&"a".repeat(MAX_TOKEN_LEN + 1))).is_err());
    }

    proptest! {
        #[test]
        fn page_token_rejects_unissued_markers(input in prop::collection::vec(any::<u8>(),0..512)) {
            let scope = PageScope::for_identity(b"fixture",Uuid::from_u128(7),&"list").unwrap();
            let token = base64_encode_url_safe_no_pad(&input);
            let error = scope.decode::<String>(Some(&token)).unwrap_err();
            prop_assert_eq!(error.status_code(),Some(StatusCode::BAD_REQUEST));
            prop_assert_eq!(error.code().as_str(),"InvalidPageToken");
        }
    }
}
