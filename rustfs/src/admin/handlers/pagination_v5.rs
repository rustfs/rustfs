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
use percent_encoding::percent_decode_str;
use rand::RngExt;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::crypto::{HmacSha256, Mac};
use rustfs_utils::{base64_decode_url_safe_no_pad, base64_encode_url_safe_no_pad};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use uuid::Uuid;
use zeroize::Zeroizing;

const MAX_TOKEN_LEN: usize = 16 * 1024;
const NONCE_LEN: usize = 12;

// Keep the wire shapes separate. Unfiltered lists must reject a supplied filter.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PageQuery {
    pub(super) page_size: Option<String>,
    pub(super) page_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct FilteredPageQuery {
    pub(super) filter: Option<String>,
    pub(super) page_size: Option<String>,
    pub(super) page_token: Option<String>,
}

pub(super) fn valid_escapes(raw: &str) -> bool {
    raw.split('%').skip(1).all(|part| {
        part.as_bytes()
            .get(..2)
            .is_some_and(|pair| pair.iter().all(u8::is_ascii_hexdigit))
    })
}

pub(super) fn parse_query<T: DeserializeOwned>(query: Option<&str>) -> S3Result<T> {
    let raw = query.unwrap_or_default();
    // Lossy form decoding must not turn an authorized selector into another resource.
    if (!raw.is_empty() && raw.split('&').any(|pair| !pair.contains('=')))
        || !valid_escapes(raw)
        || percent_decode_str(raw).decode_utf8().is_err()
    {
        return Err(s3_error!(InvalidArgument, "invalid query"));
    }
    serde_urlencoded::from_str(raw).map_err(|_| s3_error!(InvalidArgument, "invalid query"))
}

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

    /// Session-bound records can be redeemed on another node in this deployment.
    pub(super) fn for_media(req: &AdminRequest, owner: &[u8; 32], id: uuid::Uuid, purpose: &'static str) -> S3Result<Self> {
        let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
        let root = app.action_credentials().get().ok_or_else(unavailable)?;
        let secret = Zeroizing::new(root.secret_key.into_bytes());
        Self::for_identity(&secret, app.object_store().id, &("admin-media", purpose, owner, id))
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
        self.encode_with_limit(position, MAX_TOKEN_LEN)
    }

    pub(super) fn encode_with_limit(&self, position: &impl Serialize, limit: usize) -> S3Result<String> {
        let plain = serde_json::to_vec(position).map_err(|_| unavailable())?;
        let mut nonce = [0u8; NONCE_LEN];
        rand::rng().fill(&mut nonce);
        let ciphertext = self
            .0
            .encrypt(&Nonce::from(nonce), plain.as_slice())
            .map_err(|_| unavailable())?;
        let encoded = base64_encode_url_safe_no_pad(&[nonce.as_slice(), ciphertext.as_slice()].concat());
        if encoded.len() > limit {
            return Err(unavailable());
        }
        Ok(encoded)
    }

    pub(super) fn decode<T: DeserializeOwned>(&self, token: Option<&str>) -> S3Result<Option<T>> {
        token.map(|token| self.decode_with_limit(token, MAX_TOKEN_LEN)).transpose()
    }

    pub(super) fn decode_with_limit<T: DeserializeOwned>(&self, token: &str, limit: usize) -> S3Result<T> {
        if token.is_empty() || token.len() > limit {
            return Err(invalid_page_token());
        }
        let sealed = base64_decode_url_safe_no_pad(token.as_bytes()).map_err(|_| invalid_page_token())?;
        let (nonce, ciphertext) = sealed.split_first_chunk::<NONCE_LEN>().ok_or_else(invalid_page_token)?;
        let plain = self
            .0
            .decrypt(&Nonce::from(*nonce), ciphertext)
            .map_err(|_| invalid_page_token())?;
        serde_json::from_slice(&plain).map_err(|_| invalid_page_token())
    }
}

pub(super) fn valid_id(id: &str) -> bool {
    !matches!(id, "" | "." | "..") && id.trim() == id && !id.contains(['/', '\\']) && !id.chars().any(char::is_control)
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub(super) enum Filter {
    Equal(String),
    Contains(String),
}

impl Filter {
    fn parse(expression: &str, collection: &str) -> S3Result<Self> {
        let filter = Self::parse_name(expression)?;
        let Self::Equal(name) = filter else {
            return Ok(filter);
        };
        let id = name
            .strip_prefix(collection)
            .and_then(|name| name.strip_prefix('/'))
            .filter(|id| valid_id(id))
            .ok_or_else(|| s3_error!(InvalidArgument, "invalid directory filter"))?;
        Ok(Self::Equal(id.to_owned()))
    }

    pub(super) fn parse_name(expression: &str) -> S3Result<Self> {
        let invalid = || s3_error!(InvalidArgument, "invalid directory filter");
        let predicate = expression.trim().strip_prefix("name").ok_or_else(invalid)?.trim_start();
        let (operator, value) = predicate.split_at_checked(1).ok_or_else(invalid)?;
        let literal: String = serde_json::from_str(value.trim()).map_err(|_| invalid())?;
        match operator {
            "=" => Ok(Self::Equal(literal)),
            ":" => Ok(Self::Contains(literal.to_ascii_lowercase())),
            _ => Err(invalid()),
        }
    }

    pub(super) fn matches(&self, id: &str) -> bool {
        match self {
            Self::Equal(value) => id == value,
            Self::Contains(value) => id.to_ascii_lowercase().contains(value),
        }
    }
}

pub(super) struct DirectoryPage {
    filter: Option<Filter>,
    descending: bool,
    size: usize,
    token: Option<String>,
}

impl DirectoryPage {
    pub(super) fn new(
        collection: &str,
        filter: Option<&str>,
        descending: bool,
        size: Option<&str>,
        token: Option<String>,
    ) -> S3Result<Self> {
        Ok(Self {
            filter: filter.map(|f| Filter::parse(f, collection)).transpose()?,
            descending,
            size: page_size(size)?,
            token,
        })
    }

    pub(super) fn select<T: Serialize>(
        &self,
        req: &AdminRequest,
        method: &'static str,
        projection: &impl Serialize,
        rows: BTreeMap<String, T>,
    ) -> S3Result<(Vec<T>, Option<String>)> {
        self.select_searching(req, method, projection, rows, |_, _| false)
    }

    pub(super) fn select_searching<T: Serialize>(
        &self,
        req: &AdminRequest,
        method: &'static str,
        projection: &impl Serialize,
        mut rows: BTreeMap<String, T>,
        matches_text: impl Fn(&T, &str) -> bool,
    ) -> S3Result<(Vec<T>, Option<String>)> {
        if let Some(filter) = &self.filter {
            rows.retain(|key, row| filter.matches(key) || matches!(filter, Filter::Contains(term) if matches_text(row, term)));
        }
        // Bind a position to the visible projection. A change to the matching
        // directory invalidates it, but changing page size remains safe.
        let (start, next) = if self.token.is_none() && rows.len() <= self.size {
            (0, None)
        } else {
            let mut hash = Sha256::new();
            for row in &rows {
                hash.update(serde_json::to_vec(&row).map_err(|_| s3_error!(InternalError))?);
            }
            let snapshot = faster_hex::hex_string(&hash.finalize());
            let scope = PageScope::new(req, method, &(&self.filter, self.descending, projection, snapshot))?;
            let cursor = scope.decode::<usize>(self.token.as_deref())?;
            if cursor.is_some_and(|start| start == 0 || start >= rows.len()) {
                return Err(invalid_page_token());
            }
            let start = cursor.unwrap_or(0);
            let end = start.saturating_add(self.size);
            let next = (end < rows.len()).then(|| scope.encode(&end)).transpose()?;
            (start, next)
        };
        let entries = rows.into_values();
        let values = if self.descending {
            entries.rev().skip(start).take(self.size).collect()
        } else {
            entries.skip(start).take(self.size).collect()
        };
        Ok((values, next))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn larger_pool_preflight_plans_do_not_expand_page_token_limits() {
        let scope = PageScope::for_identity(b"fixture", Uuid::new_v4(), &"pool-preflight").unwrap();
        let volumes = "x".repeat(256 * 1024);
        assert!(scope.encode(&volumes).is_err());
        let sealed = scope.encode_with_limit(&volumes, 384 * 1024).unwrap();
        assert!(sealed.len() > MAX_TOKEN_LEN);
        assert!(scope.decode::<String>(Some(&sealed)).is_err());
        assert_eq!(scope.decode_with_limit::<String>(&sealed, 384 * 1024).unwrap(), volumes);
        assert!(scope.decode_with_limit::<String>(&sealed, sealed.len() - 1).is_err());
        assert!(scope.encode_with_limit(&volumes, sealed.len() - 1).is_err());
    }

    #[test]
    fn directory_filter_is_scoped_to_its_collection() {
        assert!(Filter::parse("name : \"Li\"", "users").unwrap().matches("ALICE"));
        assert!(Filter::parse("name = \"groups/Team\"", "groups").unwrap().matches("Team"));
        assert!(Filter::parse("name = \"groups/team\"", "users").is_err());
        assert!(Filter::parse("name = \"groups/../team\"", "groups").is_err());
    }

    proptest! {
        #[test]
        fn directory_filters_require_a_string_literal(raw in ".{0,128}") {
            let _ = Filter::parse(&raw, "users");
            let literal = serde_json::to_string(&raw).unwrap();
            let parsed = Filter::parse(&format!("name : {literal}"), "users").unwrap();
            prop_assert!(parsed.matches(&raw));
        }
    }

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
