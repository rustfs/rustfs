// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Host pagination bindings coupling the stateless `rustfs-s3vectors-protocol::pagination`
//! `RFSVPG01` codec to [`EngineRowLocator`] and Catalog query-results retention invariants.

use super::engine::EngineRowLocator;

#[allow(unused_imports)]
pub(crate) use rustfs_s3vectors_protocol::pagination::{
    MAX_SESSION_BYTES, PaginationError, ParsedToken, QUERY_PAGE_SIZE, SESSION_CLOCK_ALLOWANCE_SECONDS, SESSION_MAGIC,
    SESSION_TTL_SECONDS, SessionBinding, TOKEN_DOMAIN, digest, digest_session_state,
};

const _: () = assert!(
    crate::table_catalog::VECTOR_QUERY_RESULTS_RETENTION_SECONDS > SESSION_TTL_SECONDS + 2 * SESSION_CLOCK_ALLOWANCE_SECONDS
);

pub(crate) type StoredMatch = rustfs_s3vectors_protocol::pagination::StoredMatch<EngineRowLocator>;
pub(crate) type SessionResults = rustfs_s3vectors_protocol::pagination::SessionResults<EngineRowLocator>;
pub(crate) type SessionState = rustfs_s3vectors_protocol::pagination::SessionState<EngineRowLocator>;
pub(crate) type PaginationSession = rustfs_s3vectors_protocol::pagination::PaginationSession<EngineRowLocator>;

#[cfg(test)]
mod tests;
