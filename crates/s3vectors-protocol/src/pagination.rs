// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Stateless `RFSVPG01` pagination token and binary session record codec.

use base64_simd::URL_SAFE_NO_PAD;
use rand::{TryRng as _, rngs::SysRng};
use rustfs_utils::crypto::{HmacSha256, KeyInit, Mac};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use crate::ProtocolError;

pub const SESSION_TTL_SECONDS: i64 = 900;
pub const SESSION_CLOCK_ALLOWANCE_SECONDS: i64 = 60;
pub const QUERY_PAGE_SIZE: usize = 100;
pub const MAX_SESSION_BYTES: usize = 64 * 1024 * 1024;
pub const SESSION_MAGIC: &[u8; 8] = b"RFSVPG01";
pub const TOKEN_DOMAIN: &[u8] = b"rustfs.s3vectors.pagination.session.v1\0";

#[derive(Debug, thiserror::Error)]
pub enum PaginationError {
    #[error("invalid or expired pagination token")]
    InvalidToken,
    #[error("invalid persisted pagination session")]
    CorruptSession,
    #[error("pagination session exceeds its size budget")]
    CapacityExceeded,
    #[error("pagination session encoding failed")]
    Encoding(#[source] serde_json::Error),
    #[error("pagination session entropy is unavailable")]
    Entropy(#[source] std::io::Error),
}

impl PaginationError {
    pub fn invalid_token() -> ProtocolError {
        ProtocolError::validation("nextToken", "invalid or expired pagination token")
    }
}

/// Hashes bind canonical server-resolved identity and request facts without disclosing credentials.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionBinding {
    pub resource: [u8; 32],
    pub principal: [u8; 32],
    pub request: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StoredMatch<L> {
    // Keep fields in lexical wire-name order for the streaming canonical digest.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bm25_bits: Vec<(usize, u32)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub distance_bits: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fused_bits: Option<u64>,
    pub key: String,
    #[serde(rename = "row_id")]
    pub locator: L,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "operation")]
pub enum SessionResults<L> {
    Query { matches: Vec<StoredMatch<L>> },
    List,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SessionState<L> {
    pub binding: SessionBinding,
    pub snapshot_version: u64,
    pub snapshot_digest: [u8; 32],
    pub issued_at: i64,
    pub expires_at: i64,
    pub results: SessionResults<L>,
}

/// The signing key is deliberately absent from Debug and every client-visible representation.
pub struct PaginationSession<L> {
    session_signing_key: Zeroizing<[u8; 32]>,
    pub state: SessionState<L>,
    state_digest: std::sync::OnceLock<[u8; 32]>,
}

#[derive(Debug, Serialize, Deserialize)]
struct TokenClaims {
    version: u8,
    session_id: String,
    state_digest: [u8; 32],
    binding: SessionBinding,
    snapshot_version: u64,
    snapshot_digest: [u8; 32],
    position: u64,
    issued_at: i64,
    expires_at: i64,
}

/// Parsing permits only a bounded, canonical identifier; no claim is trusted until verification.
pub struct ParsedToken {
    claims: TokenClaims,
    payload: Vec<u8>,
    tag: Vec<u8>,
}

impl ParsedToken {
    pub fn parse(value: &str) -> Result<Self, PaginationError> {
        if value.len() > 4096 {
            return Err(PaginationError::InvalidToken);
        }
        let (payload, tag) = value.split_once('.').ok_or(PaginationError::InvalidToken)?;
        let payload = URL_SAFE_NO_PAD
            .decode_to_vec(payload.as_bytes())
            .map_err(|_| PaginationError::InvalidToken)?;
        let tag = URL_SAFE_NO_PAD
            .decode_to_vec(tag.as_bytes())
            .map_err(|_| PaginationError::InvalidToken)?;
        let claims: TokenClaims = serde_json::from_slice(&payload).map_err(|_| PaginationError::InvalidToken)?;
        if claims.version != 1 || !valid_session_id(&claims.session_id) || tag.len() != 32 {
            return Err(PaginationError::InvalidToken);
        }
        Ok(Self { claims, payload, tag })
    }

    pub fn session_id(&self) -> &str {
        &self.claims.session_id
    }
}

fn valid_session_id(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

pub fn digest(value: &impl Serialize) -> Result<[u8; 32], PaginationError> {
    let mut value = serde_json::to_value(value).map_err(PaginationError::Encoding)?;
    value.sort_all_objects();
    Ok(Sha256::digest(serde_json::to_vec(&value).map_err(PaginationError::Encoding)?).into())
}

/// Stream canonical sorted-key JSON for [`SessionState`] directly into SHA-256
/// without allocating a `serde_json::Value` DOM or intermediate `Vec<u8>`.
pub fn digest_session_state<L: Serialize>(state: &SessionState<L>) -> Result<[u8; 32], PaginationError> {
    #[derive(Serialize)]
    struct CanonicalSessionBindingRef<'a> {
        principal: &'a [u8; 32],
        request: &'a [u8; 32],
        resource: &'a [u8; 32],
    }

    #[derive(Serialize)]
    #[serde(untagged)]
    enum CanonicalSessionResultsRef<'a, L: Serialize> {
        Query {
            matches: &'a [StoredMatch<L>],
            operation: &'static str,
        },
        List {
            operation: &'static str,
        },
    }

    #[derive(Serialize)]
    struct CanonicalSessionStateRef<'a, L: Serialize> {
        binding: CanonicalSessionBindingRef<'a>,
        expires_at: i64,
        issued_at: i64,
        results: CanonicalSessionResultsRef<'a, L>,
        snapshot_digest: &'a [u8; 32],
        snapshot_version: u64,
    }

    struct Sha256Writer(Sha256);

    impl std::io::Write for Sha256Writer {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.update(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let results = match &state.results {
        SessionResults::Query { matches } => CanonicalSessionResultsRef::Query {
            matches,
            operation: "Query",
        },
        SessionResults::List => CanonicalSessionResultsRef::List { operation: "List" },
    };
    let canonical = CanonicalSessionStateRef {
        binding: CanonicalSessionBindingRef {
            principal: &state.binding.principal,
            request: &state.binding.request,
            resource: &state.binding.resource,
        },
        expires_at: state.expires_at,
        issued_at: state.issued_at,
        results,
        snapshot_digest: &state.snapshot_digest,
        snapshot_version: state.snapshot_version,
    };
    let mut writer = Sha256Writer(Sha256::new());
    serde_json::to_writer(&mut writer, &canonical).map_err(PaginationError::Encoding)?;
    Ok(writer.0.finalize().into())
}

impl<L> PaginationSession<L> {
    pub fn new(state: SessionState<L>) -> Result<Self, PaginationError> {
        let mut session_signing_key = Zeroizing::new([0_u8; 32]);
        SysRng
            .try_fill_bytes(session_signing_key.as_mut())
            .map_err(|error| PaginationError::Entropy(std::io::Error::other(error)))?;
        let session = Self {
            session_signing_key,
            state,
            state_digest: std::sync::OnceLock::new(),
        };
        session.validate()?;
        Ok(session)
    }

    pub fn id(&self) -> String {
        hex_simd::encode_to_string(Sha256::digest(self.session_signing_key.as_ref()), hex_simd::AsciiCase::Lower)
    }

    fn validate(&self) -> Result<(), PaginationError> {
        if self.state.snapshot_version == 0
            || self.state.issued_at < 0
            || self.state.issued_at.checked_add(SESSION_TTL_SECONDS) != Some(self.state.expires_at)
        {
            return Err(PaginationError::CorruptSession);
        }
        if let SessionResults::Query { matches } = &self.state.results
            && (matches.len() <= QUERY_PAGE_SIZE
                || matches.len() > 10_000
                || matches.iter().any(|item| {
                    item.key.is_empty()
                        || (item.distance_bits.is_none() && item.bm25_bits.is_empty())
                        || item
                            .distance_bits
                            .map(f64::from_bits)
                            .is_some_and(|n| !n.is_finite() || n < 0.0)
                        || item
                            .fused_bits
                            .map(f64::from_bits)
                            .is_some_and(|n| !n.is_finite() || n <= 0.0)
                        || !item.bm25_bits.iter().map(|(position, _)| position).is_sorted_by(|a, b| a < b)
                        || item.bm25_bits.iter().any(|(position, bits)| {
                            let score = f32::from_bits(*bits);
                            *position >= 10 || !score.is_finite() || score <= 0.0
                        })
                }))
        {
            return Err(PaginationError::CorruptSession);
        }
        Ok(())
    }
}

impl<L: Serialize> PaginationSession<L> {
    pub fn encode(&self) -> Result<Zeroizing<Vec<u8>>, PaginationError> {
        self.validate()?;
        let mut bytes = Zeroizing::new(Vec::new());
        bytes.extend_from_slice(SESSION_MAGIC);
        bytes.extend_from_slice(self.session_signing_key.as_ref());
        serde_json::to_writer(&mut *bytes, &self.state).map_err(PaginationError::Encoding)?;
        if bytes.len() > MAX_SESSION_BYTES {
            return Err(PaginationError::CapacityExceeded);
        }
        Ok(bytes)
    }

    fn cached_state_digest(&self) -> Result<[u8; 32], PaginationError> {
        if let Some(cached) = self.state_digest.get() {
            return Ok(*cached);
        }
        let computed = digest_session_state(&self.state)?;
        let _ = self.state_digest.set(computed);
        Ok(computed)
    }

    pub fn token(&self, position: u64) -> Result<String, PaginationError> {
        let claims = TokenClaims {
            version: 1,
            session_id: self.id(),
            state_digest: self.cached_state_digest()?,
            binding: self.state.binding.clone(),
            snapshot_version: self.state.snapshot_version,
            snapshot_digest: self.state.snapshot_digest,
            position,
            issued_at: self.state.issued_at,
            expires_at: self.state.expires_at,
        };
        let payload = serde_json::to_vec(&claims).map_err(PaginationError::Encoding)?;
        let mut mac = <HmacSha256 as KeyInit>::new_from_slice(self.session_signing_key.as_ref())
            .map_err(|_| PaginationError::CorruptSession)?;
        mac.update(TOKEN_DOMAIN);
        mac.update(&payload);
        let tag = mac.finalize().into_bytes();
        Ok(format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode_to_string(payload),
            URL_SAFE_NO_PAD.encode_to_string(tag)
        ))
    }

    pub fn verify(&self, token: &ParsedToken, binding: &SessionBinding, now: i64) -> Result<u64, PaginationError> {
        let mut mac = <HmacSha256 as KeyInit>::new_from_slice(self.session_signing_key.as_ref())
            .map_err(|_| PaginationError::CorruptSession)?;
        mac.update(TOKEN_DOMAIN);
        mac.update(&token.payload);
        mac.verify_slice(&token.tag).map_err(|_| PaginationError::InvalidToken)?;
        let claims = &token.claims;
        if claims.session_id != self.id()
            || claims.state_digest != self.cached_state_digest()?
            || &claims.binding != binding
            || claims.binding != self.state.binding
            || claims.snapshot_version != self.state.snapshot_version
            || claims.snapshot_digest != self.state.snapshot_digest
            || claims.issued_at != self.state.issued_at
            || claims.expires_at != self.state.expires_at
            || now >= claims.expires_at
            || now.saturating_add(SESSION_CLOCK_ALLOWANCE_SECONDS) < claims.issued_at
        {
            return Err(PaginationError::InvalidToken);
        }
        Ok(claims.position)
    }
}

impl<L: DeserializeOwned> PaginationSession<L> {
    pub fn decode(bytes: &[u8], expected_id: &str) -> Result<Self, PaginationError> {
        if bytes.len() > MAX_SESSION_BYTES || bytes.len() <= 40 || &bytes[..8] != SESSION_MAGIC {
            return Err(PaginationError::CorruptSession);
        }
        let mut session_signing_key = Zeroizing::new([0_u8; 32]);
        session_signing_key.copy_from_slice(&bytes[8..40]);
        let state = serde_json::from_slice(&bytes[40..]).map_err(|_| PaginationError::CorruptSession)?;
        let session = Self {
            session_signing_key,
            state,
            state_digest: std::sync::OnceLock::new(),
        };
        if session.id() != expected_id {
            return Err(PaginationError::CorruptSession);
        }
        session.validate()?;
        Ok(session)
    }
}

#[cfg(test)]
mod tests;
