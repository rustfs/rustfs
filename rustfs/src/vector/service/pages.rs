// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::table_catalog::CatalogObjectKey;
use futures::future::BoxFuture;
use std::num::NonZeroU64;
use zeroize::Zeroizing;

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct SessionReadStats {
    pub bytes_read: u64,
    pub io_read_ops: u64,
}

type ResumedPageSession<B> = (PaginationSession, VectorSnapshot<B>, u64, SessionReadStats);

impl<B: TableCatalogObjectBackend> VectorService<B> {
    pub(super) fn page_binding(
        &self,
        context: &dyn VectorRequestAccess,
        bound: &BoundIndex<B>,
    ) -> Result<SessionBinding, VectorServiceError> {
        let bucket = context.bucket();
        let resource = pagination::digest(&(
            "rustfs-vector-resource-v1",
            bucket.account_namespace_id().as_str(),
            bucket.region(),
            bucket.public_name().as_str(),
            bucket.storage_bucket_id().as_str(),
            bucket.incarnation().as_uuid(),
            bound.guard.resource_identity().table_id().as_str(),
            context.index_name().as_str(),
            &bound.entry.definition().effective_encryption,
        ))?;
        let request = match context.request() {
            Request::QueryVectors(input) => query_request_digest(input)?,
            Request::ListVectors(input) => pagination::digest(&(
                "ListVectors",
                input.segment_count.unwrap_or(1),
                input.segment_index.unwrap_or(0),
                input.return_data.unwrap_or(false),
                input.return_metadata.unwrap_or(false),
            ))?,
            _ => return Err(VectorServiceError::InvalidContext("operation has no Dataset pagination")),
        };
        Ok(SessionBinding {
            resource,
            principal: context.pagination_principal()?,
            request,
        })
    }

    pub(super) fn new_page_session(
        &self,
        binding: SessionBinding,
        snapshot: &VectorSnapshot<B>,
        issued_at: i64,
        results: SessionResults,
    ) -> Result<PaginationSession, VectorServiceError> {
        Ok(PaginationSession::new(SessionState {
            binding,
            snapshot_version: snapshot.snapshot_version(),
            snapshot_digest: snapshot.snapshot_digest(),
            issued_at,
            expires_at: issued_at
                .checked_add(pagination::SESSION_TTL_SECONDS)
                .ok_or(VectorServiceError::InvalidContext("pagination expiry overflow"))?,
            results,
        })?)
    }

    pub(super) fn persist_page_session<'a>(
        &'a self,
        context: &'a dyn VectorRequestAccess,
        bound: &'a BoundIndex<B>,
        session: &'a PaginationSession,
    ) -> BoxFuture<'a, Result<(), VectorServiceError>> {
        Box::pin(async move {
            let managed = context
                .managed_query_results(bound.guard.clone(), bound.entry.definition())
                .await?;
            let key = session_key(&managed.access, &session.id())?;
            let bytes = session.encode()?;
            managed
                .objects
                .create_only(&managed.access, &key, bytes::Bytes::from_owner(bytes))
                .await?;
            bound.guard.check_held()?;
            if context.pagination_now() >= session.state.expires_at {
                return Err(PaginationError::invalid_token().into());
            }
            Ok(())
        })
    }

    pub(super) fn resume_page_session<'a>(
        &'a self,
        context: &'a dyn VectorRequestAccess,
        bound: &'a BoundIndex<B>,
        value: &'a str,
        binding: &'a SessionBinding,
    ) -> BoxFuture<'a, Result<ResumedPageSession<B>, VectorServiceError>> {
        Box::pin(async move {
            let token = ParsedToken::parse(value).map_err(|_| PaginationError::invalid_token())?;
            let managed = context
                .managed_query_results(bound.guard.clone(), bound.entry.definition())
                .await?;
            let key = session_key(&managed.access, token.session_id())?;
            let metadata = managed
                .objects
                .head(&managed.access, &key)
                .await
                .map_err(session_read_error)?;
            if metadata.size > pagination::MAX_SESSION_BYTES as u64 || metadata.body_revision.is_none() {
                return Err(PaginationError::CorruptSession.into());
            }
            let record = managed
                .objects
                .get(&managed.access, &key, None, metadata.body_revision)
                .await
                .map_err(session_read_error)?;
            let bytes = Zeroizing::new(record.data);
            let session_bytes = bytes.len() as u64;
            let session = PaginationSession::decode(&bytes, token.session_id())?;
            let position = session
                .verify(&token, binding, context.pagination_now())
                .map_err(|_| PaginationError::invalid_token())?;
            let version = NonZeroU64::new(session.state.snapshot_version).ok_or(PaginationError::CorruptSession)?;
            let snapshot = bound
                .engine
                .open_committed_version(&bound.access, bound.guard.resource_identity(), version)
                .await
                .map_err(snapshot_reopen_error)?;
            if snapshot.snapshot_digest() != session.state.snapshot_digest {
                return Err(PaginationError::CorruptSession.into());
            }
            bound.guard.check_held()?;
            Ok((
                session,
                snapshot,
                position,
                SessionReadStats {
                    bytes_read: session_bytes,
                    io_read_ops: 2,
                },
            ))
        })
    }
}

fn query_request_digest(input: &dto::QueryVectorsInput) -> Result<[u8; 32], PaginationError> {
    // Preserve the vector-only tuple used for outstanding sessions, including the default projections.
    let vector = (
        "QueryVectors",
        input.top_k,
        &input.query_vector,
        &input.filter,
        input.query_mode.unwrap_or(dto::IndexMode::Enhanced),
        input.return_metadata.unwrap_or(false),
        input.query_vector.is_some() && input.return_distance.unwrap_or(false),
    );
    if let Some(fields) = &input.query_texts {
        let fields: std::collections::BTreeMap<_, _> = fields.iter().map(|q| (&q.metadata_key, &q.text)).collect();
        pagination::digest(&(vector, fields, input.return_scores.unwrap_or(false)))
    } else {
        pagination::digest(&vector)
    }
}

fn session_key(access: &ManagedObjectAccess, session_id: &str) -> Result<CatalogObjectKey, VectorServiceError> {
    let prefix = format!(".rustfs-table/{}/query-results/", access.table_id().as_str());
    if access.allowed_prefix() != prefix {
        return Err(VectorServiceError::InvalidContext("pagination requires query-results access"));
    }
    Ok(CatalogObjectKey::try_new(format!("{prefix}{session_id}.session"))?)
}

fn session_read_error(error: VectorManifestError) -> VectorServiceError {
    match error {
        VectorManifestError::ObjectNotFound { .. } => PaginationError::invalid_token().into(),
        other => other.into(),
    }
}

fn snapshot_reopen_error(error: VectorManifestError) -> VectorServiceError {
    match error {
        VectorManifestError::VersionNotCommitted { .. } | VectorManifestError::ObjectNotFound { .. } => {
            PaginationError::invalid_token().into()
        }
        other => other.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vector_only_request_digest_accepts_legacy_tokens_with_either_scores_projection() {
        let mut input: dto::QueryVectorsInput = serde_json::from_value(serde_json::json!({
            "indexName":"vectors","vectorBucketName":"bucket","topK":101,"queryVector":{"float32":[1.0]},
            "returnDistance":true,
        }))
        .unwrap();
        let legacy = pagination::digest(&(
            "QueryVectors",
            101,
            dto::VectorData { float32: vec![1.0] },
            Option::<Value>::None,
            dto::IndexMode::Enhanced,
            false,
            true,
        ))
        .unwrap();
        for scores in [None, Some(false), Some(true)] {
            input.return_scores = scores;
            assert_eq!(query_request_digest(&input).unwrap(), legacy);
        }
    }

    #[test]
    fn retired_snapshot_version_maps_to_invalid_pagination_token() {
        let mapped = snapshot_reopen_error(VectorManifestError::VersionNotCommitted { version: 7 });
        let VectorServiceError::Protocol(error) = mapped else {
            panic!("expected 400 protocol validation error");
        };
        assert_eq!(error, PaginationError::invalid_token());
    }
}
