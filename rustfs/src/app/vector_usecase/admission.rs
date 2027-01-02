// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::auth::facts::{AuthzFacts, AuthzPrincipal, AuthzTarget, base_conditions};
use crate::storage_api::server::http::access::{VerifiedSignature, admit_operation, resolve_req_info};
use crate::vector::access_core::{VectorTarget, authorize_with_iam, primary_action};
use futures::{FutureExt as _, future::BoxFuture};
use rustfs_gateway::{
    RequestContextView,
    sig::{SigFamily, SigLocation},
};
use rustfs_policy::policy::action::Action;
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use sha2::{Digest as _, Sha256};
use std::sync::OnceLock;
use time::OffsetDateTime;

pub(super) struct VerifiedVectorRequest {
    server: Arc<ServerContextSlot>,
    envelope: RequestEnvelope,
    request: Request,
    region: String,
    pagination_principal: OnceLock<[u8; 32]>,
}

struct AdminVectorContext {
    app: Arc<crate::runtime_sources::AppContext>,
    service: DefaultVectorUsecase,
}

impl AdminVectorContext {
    fn ready(&self) -> bool {
        self.app.iam().is_ready()
            && self
                .service
                .server
                .installed_app_context()
                .is_some_and(|app| Arc::ptr_eq(&self.app, &app))
    }

    async fn admit(&self, verified: VerifiedVectorRequest) -> Result<AuthorizedVectorRequest, ProtocolError> {
        let admission = self.service.admit(verified).await;
        if self.ready() {
            return admission;
        }
        let error = unavailable();
        if let Some(audit) = admission.ok().and_then(|mut authorization| authorization.audit.take()) {
            complete_audit(audit, Some(&error));
        }
        Err(error)
    }

    fn resolve(envelope: &RequestEnvelope, bucket: &str, index: &str, method: &'static str) -> S3Result<Self> {
        if envelope.method() != http::Method::POST
            || envelope.uri().query().is_some()
            || envelope.uri().path() != format!("/rustfs/admin/v5/vectorBuckets/{bucket}/indexes/{index}/vectors:{method}")
        {
            return Err(s3_error!(AccessDenied));
        }
        Self::from_signed_admin(envelope)
    }

    fn from_signed_admin(envelope: &RequestEnvelope) -> S3Result<Self> {
        if envelope.verified_sigv4().is_none()
            || envelope.verified_presigned().is_some()
            || envelope.credentials().is_none()
            || envelope.service() != Some("s3")
            || rustfs_keystone::KEYSTONE_CREDENTIALS
                .try_with(Option::is_some)
                .unwrap_or(false)
        {
            return Err(s3_error!(AccessDenied));
        }
        let server = envelope.server_context().ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let app = server.installed_app_context().ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let service =
            DefaultVectorUsecase::new(server.clone(), VECTOR_MANIFEST_LIMITS, VECTOR_WRITE_ATTEMPTS).map_err(admin_read_error)?;
        let context = Self { app, service };
        if !s3vectors_enabled_from_env() || !context.ready() {
            return Err(s3_error!(ServiceUnavailable));
        }
        if envelope.region() != Some(context.service.region.as_str()) {
            return Err(s3_error!(AccessDenied));
        }
        Ok(context)
    }
}

/// Resolve only typed vector operations on the management listener. Pass the
/// original verified envelope to the same admission, audit and execution path
/// used by native vectors, including cancellation ownership for mutations.
pub(crate) async fn execute_console_vector(envelope: &RequestEnvelope, body: &[u8]) -> S3Result<http::Response<Vec<u8>>> {
    let path = envelope
        .uri()
        .path()
        .strip_prefix("/rustfs/admin/consoleVectors")
        .ok_or_else(|| s3_error!(AccessDenied))?;
    use crate::vector::protocol::Route;
    let context = AdminVectorContext::from_signed_admin(envelope)?;
    let service = &context.service;
    let request = match path {
        "/TagResource" | "/ListTagsForResource" | "/UntagResource" => Route::parse_tag_action(&path[1..], body, &service.region),
        _ => Route::recognize(envelope.method(), path)
            .ok_or_else(|| s3_error!(InvalidRequest))?
            .parse(None, body, &service.region),
    }
    .map_err(admin_read_error)?;
    let verified = VerifiedVectorRequest {
        server: service.server.clone(),
        envelope: envelope.fork_for_authorization(),
        request: request.clone(),
        region: service.region.clone(),
        pagination_principal: OnceLock::new(),
    };
    let result = rustfs_iam::sys::with_scoped_root_credentials(context.app.action_credentials().get(), async {
        let authorization = context.admit(verified).await?;
        service.execute_authorized_http(authorization, request).await
    })
    .await;
    Ok(result.unwrap_or_else(ProtocolError::into_response))
}

/// Run a single key-only lookup in the signing server's IAM and catalog.
/// The result is a point-in-time preview, not a reservation for PutVectors.
pub(crate) async fn check_vector_keys(
    envelope: &RequestEnvelope,
    bucket: &str,
    index: &str,
    keys: Vec<String>,
) -> S3Result<Vec<bool>> {
    let context = AdminVectorContext::resolve(envelope, bucket, index, "checkKeys")?;
    let input = dto::GetVectorsInput::for_key_check(bucket, index, keys).map_err(admin_read_error)?;
    execute_admin_read(context, envelope, Request::GetVectors(input), |request, response| {
        let (Request::GetVectors(input), Response::GetVectors(output)) = (request, response) else {
            return Err(unavailable());
        };
        key_presence(input.keys, output)
    })
    .await
}

/// Use native service authorization, directory pagination and public bucket names.
pub(crate) async fn list_vector_buckets_for_admin(
    envelope: &RequestEnvelope,
    prefix: Option<String>,
    next_token: Option<String>,
    size: usize,
) -> S3Result<dto::ListVectorBucketsOutput> {
    if envelope.method() != http::Method::GET || envelope.uri().path() != "/rustfs/admin/v5/bucketSummaries" {
        return Err(s3_error!(AccessDenied));
    }
    let context = AdminVectorContext::from_signed_admin(envelope)?;
    let request = Request::ListVectorBuckets(dto::ListVectorBucketsInput {
        prefix,
        next_token,
        max_results: Some(i32::try_from(size).map_err(|_| s3_error!(InvalidArgument))?),
    });
    execute_admin_read(context, envelope, request, |_, response| match response {
        Response::ListVectorBuckets(page) => Ok(page),
        _ => Err(unavailable()),
    })
    .await
}

async fn execute_admin_read<T>(
    context: AdminVectorContext,
    envelope: &RequestEnvelope,
    request: Request,
    project: impl FnOnce(Request, Response) -> Result<T, ProtocolError>,
) -> S3Result<T> {
    let service = &context.service;
    let verified = VerifiedVectorRequest {
        server: service.server.clone(),
        envelope: envelope.fork_for_authorization(),
        request: request.clone(),
        region: service.region.clone(),
        pagination_principal: OnceLock::new(),
    };
    // Keep the read inline so every authorization, including Managed access
    // after guard reacquisition, uses this instance's task-local root.
    rustfs_iam::sys::with_scoped_root_credentials(context.app.action_credentials().get(), async {
        let mut authorization = context.admit(verified).await?;
        let audit = authorization.audit.take().ok_or_else(unavailable)?;
        let result = async {
            let execution = service.execute_owned_with_permit(authorization, &request).await;
            if !context.ready() {
                return Err(unavailable());
            }
            let (response, _) = execution?;
            project(request, response)
        }
        .await;
        complete_audit(audit, result.as_ref().err());
        result
    })
    .await
    .map_err(admin_read_error)
}

fn key_presence(keys: Vec<String>, output: dto::GetVectorsOutput) -> Result<Vec<bool>, ProtocolError> {
    let mut present = vec![false; keys.len()];
    let mut positions: std::collections::HashMap<_, _> = keys.into_iter().enumerate().map(|(i, key)| (key, i)).collect();
    for row in output.vectors {
        if row.data.is_some() || row.metadata.is_some() {
            return Err(unavailable());
        }
        // A repeated or unrelated row means this is not a trustworthy preview.
        let position = positions.remove(&row.key).ok_or_else(unavailable)?;
        present[position] = true;
    }
    Ok(present)
}

fn admin_read_error(error: ProtocolError) -> S3Error {
    match error.code() {
        ErrorCode::Validation => s3_error!(InvalidRequest),
        ErrorCode::AccessDenied => s3_error!(AccessDenied),
        ErrorCode::NotFound => s3_error!(NoSuchKey),
        _ => s3_error!(ServiceUnavailable),
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum QueryByKeyError {
    #[error("invalid query continuation")]
    InvalidPageToken,
    #[error(transparent)]
    Request(#[from] S3Error),
}

/// Authorize both reads on the current index before the source key can be resolved.
pub(crate) async fn query_vectors_by_key(
    envelope: &RequestEnvelope,
    bucket: &str,
    index: &str,
    query: QueryByKey,
    page_size: usize,
    cursor: Option<QueryCursor>,
) -> Result<QueryByKeyPage, QueryByKeyError> {
    let context = AdminVectorContext::resolve(envelope, bucket, index, "queryByKey")?;
    let service = &context.service;
    if !(1..=500).contains(&page_size) {
        return Err(s3_error!(InvalidRequest).into());
    }
    let input = dto::QueryVectorsInput {
        vector_bucket_name: Some(bucket.to_owned()),
        index_name: Some(index.to_owned()),
        index_arn: None,
        top_k: query.top_k,
        query_vector: None,
        query_texts: query.text.map(|clause| {
            vec![dto::QueryText {
                metadata_key: clause.metadata_key,
                text: clause.text,
            }]
        }),
        filter: query.filter,
        query_mode: None,
        return_metadata: Some(query.return_metadata),
        return_distance: Some(true),
        return_scores: Some(true),
        next_token: None,
    };
    input
        .validate_key_query(&query.key, &service.region)
        .map_err(admin_read_error)?;
    let verified = VerifiedVectorRequest {
        server: service.server.clone(),
        envelope: envelope.fork_for_authorization(),
        request: Request::QueryVectors(input),
        region: service.region.clone(),
        pagination_principal: OnceLock::new(),
    };
    let continuation = cursor.is_some();
    let map_error = |error: ProtocolError| {
        if continuation && matches!(error.code(), ErrorCode::NotFound | ErrorCode::Conflict) {
            QueryByKeyError::InvalidPageToken
        } else {
            QueryByKeyError::Request(admin_read_error(error))
        }
    };
    rustfs_iam::sys::with_scoped_root_credentials(context.app.action_credentials().get(), async {
        let mut authorization = context.admit(verified).await.map_err(map_error)?;
        let audit = authorization.audit.take().ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let execution = async {
            let RequestTarget::Index { index, .. } = &authorization.target else {
                return Err(VectorServiceError::InvalidContext("query requires an index"));
            };
            let access = dataset::IndexRequest {
                owner: service,
                authorization: &authorization,
                index,
            };
            let result = service
                .index_service(&authorization)?
                .query_by_key(&access, query.key, page_size, cursor)
                .await;
            if !context.ready() {
                return Err(unavailable().into());
            }
            result
        }
        .await;
        let invalid = matches!(
            &execution,
            Err(VectorServiceError::Pagination(crate::vector::pagination::PaginationError::InvalidToken))
        );
        let result = execution.map_err(|error| service_error_for_operation(Operation::QueryVectors, error));
        complete_audit(audit, result.as_ref().err());
        if invalid {
            return Err(QueryByKeyError::InvalidPageToken);
        }
        result.map_err(map_error)
    })
    .await
}

fn compute_pagination_principal(
    cred: &rustfs_credentials::Credentials,
    request_session_token: Option<&str>,
    sts_generation: Option<[u8; 16]>,
) -> Result<[u8; 32], ProtocolError> {
    let secret_key_digest: [u8; 32] = Sha256::digest(cred.secret_key.as_bytes()).into();
    let session_token = request_session_token
        .filter(|token| !token.is_empty())
        .unwrap_or(cred.session_token.as_str());
    crate::vector::pagination::digest(&(
        "vector-pagination-principal-v2",
        cred.access_key.as_str(),
        cred.parent_user.as_str(),
        secret_key_digest,
        session_token,
        sts_generation,
        &cred.claims,
    ))
    .map_err(|_| unavailable())
}

impl VerifiedVectorRequest {
    pub(super) fn from_gateway<'a>(
        server: Arc<ServerContextSlot>,
        context: &'a RequestContextView,
        request: &'a Request,
        region: &'a str,
    ) -> BoxFuture<'a, Result<Self, ProtocolError>> {
        async move {
            let principal = context.principal().ok_or_else(denied)?;
            let scope = context.verified_scope().ok_or_else(denied)?;
            let scheme = principal.scheme();
            if scheme.family() != SigFamily::V4
                || !matches!(scheme.location(), SigLocation::Header | SigLocation::Query)
                || scope.service() != "s3vectors"
                || scope.region() != region
                || context.operation() != format!("s3vectors:{}", request.operation().name())
            {
                return Err(denied());
            }
            let signature = VerifiedSignature {
                sigv4: true,
                presigned: scheme.location() == SigLocation::Query,
            };
            let envelope = RequestEnvelope::from_gateway(context, &server, signature).map_err(s3_error)?;
            admit_operation(
                envelope.method(),
                envelope.headers(),
                envelope.uri().query(),
                context.operation(),
                signature,
            )
            .map_err(s3_error)?;
            Ok(Self {
                server,
                envelope,
                request: request.clone(),
                region: region.to_owned(),
                pagination_principal: OnceLock::new(),
            })
        }
        .boxed()
    }

    pub(super) fn request(&self) -> &Request {
        &self.request
    }

    pub(super) fn pagination_principal(&self) -> Result<[u8; 32], ProtocolError> {
        self.pagination_principal.get().copied().ok_or_else(unavailable)
    }

    #[cfg(test)]
    pub(super) fn fault_http_request_id(&self) -> Option<&str> {
        self.envelope.request_context().map(|context| context.request_id.as_str())
    }

    #[cfg(test)]
    pub(super) fn fault_account(&self) -> Option<&str> {
        self.envelope.credentials().map(|credentials| credentials.access_key())
    }

    pub(super) fn revoked_identity_audit_envelope(&self) -> Result<RequestEnvelope, ProtocolError> {
        // This envelope is used only to audit a rejected request. Its access key came from Gateway verification.
        let verified = self.envelope.credentials().ok_or_else(denied)?;
        let mut info = crate::app::storage_api::vector_usecase::ReqInfo {
            cred: Some(rustfs_credentials::Credentials {
                access_key: verified.access_key().to_owned(),
                ..Default::default()
            }),
            request_context: self.envelope.request_context().cloned(),
            ..Default::default()
        };
        match RequestTarget::resolve(&self.request, &self.region)? {
            RequestTarget::Service => {}
            RequestTarget::NewBucket(bucket) | RequestTarget::Bucket(bucket) => info.bucket = Some(bucket),
            RequestTarget::NewIndex { bucket, index } | RequestTarget::Index { bucket, index } => {
                info.bucket = Some(bucket);
                info.object = Some(index.as_str().to_owned());
            }
        }
        let mut envelope = self.envelope.fork_for_authorization();
        envelope.install_req_info(info);
        Ok(envelope)
    }

    pub(super) fn current_envelope(&self) -> BoxFuture<'_, Result<RequestEnvelope, ProtocolError>> {
        async move {
            let credential = self.envelope.credentials().ok_or_else(denied)?;
            let mut info = resolve_req_info(
                &self.server,
                Some(credential.access_key()),
                credential.session_token().unwrap_or_default(),
                self.envelope.request_context().cloned(),
            )
            .await
            .map_err(s3_error)?;
            if matches!(
                self.request.operation(),
                Operation::ListVectorBuckets | Operation::ListIndexes | Operation::ListVectors | Operation::QueryVectors
            ) {
                let cred = info.cred.as_ref().ok_or_else(denied)?;
                let account = if cred.is_temp() || cred.is_service_account() {
                    &cred.parent_user
                } else {
                    &cred.access_key
                };
                let generation = if account.is_empty() {
                    None
                } else {
                    let app = self.server.installed_app_context().ok_or_else(unavailable)?;
                    let (user, _) = app.iam().handle().check_key(account).await.map_err(|_| unavailable())?;
                    user.and_then(|identity| identity.sts_generation)
                };
                let principal = compute_pagination_principal(cred, credential.session_token(), generation)?;
                if self.pagination_principal.get_or_init(|| principal) != &principal {
                    return Err(denied());
                }
            }
            match RequestTarget::resolve(&self.request, &self.region)? {
                RequestTarget::Service => {}
                RequestTarget::NewBucket(bucket) | RequestTarget::Bucket(bucket) => info.bucket = Some(bucket),
                RequestTarget::NewIndex { bucket, index } | RequestTarget::Index { bucket, index } => {
                    info.bucket = Some(bucket);
                    info.object = Some(index.as_str().to_owned());
                }
            }
            let mut envelope = self.envelope.fork_for_authorization();
            envelope.install_req_info(info);
            Ok(envelope)
        }
        .boxed()
    }

    pub(super) fn authorize_with_envelope<'a>(
        &'a self,
        envelope: &'a RequestEnvelope,
        request: &'a Request,
        target: &'a VectorTarget<'a>,
    ) -> BoxFuture<'a, Result<(), ProtocolError>> {
        async move {
            if request != &self.request {
                return Err(denied());
            }
            let app = self.server.installed_app_context().ok_or_else(unavailable)?;
            if !app.iam().is_ready() {
                return Err(unavailable());
            }
            let info = envelope.req_info().ok_or_else(denied)?;
            let credentials = info.cred.as_ref().ok_or_else(denied)?;
            let (conditions, root_or_parent) =
                authorization_conditions(&app, envelope, Action::S3VectorsAction(primary_action(request.operation())))?;
            let iam = app.iam().handle();
            authorize_with_iam(iam.as_ref(), credentials, root_or_parent, request, target, &self.region, conditions)
                .await
                .map_err(access_error)
        }
        .boxed()
    }

    pub(super) fn authorize<'a>(
        &'a self,
        request: &'a Request,
        target: &'a VectorTarget<'a>,
    ) -> BoxFuture<'a, Result<RequestEnvelope, ProtocolError>> {
        async move {
            let envelope = self.current_envelope().await?;
            self.authorize_with_envelope(&envelope, request, target).await?;
            Ok(envelope)
        }
        .boxed()
    }

    #[cfg(test)]
    pub(super) fn for_test(server: Arc<ServerContextSlot>, envelope: RequestEnvelope, request: Request, region: String) -> Self {
        Self {
            server,
            envelope,
            request,
            region,
            pagination_principal: OnceLock::new(),
        }
    }
}

pub(super) fn authorization_conditions(
    app: &crate::runtime_sources::AppContext,
    envelope: &RequestEnvelope,
    action: Action,
) -> Result<(std::collections::HashMap<String, Vec<String>>, bool), ProtocolError> {
    let info = envelope.req_info().ok_or_else(denied)?;
    let credentials = info.cred.as_ref().ok_or_else(denied)?;
    let root = app.action_credentials().get().ok_or_else(unavailable)?;
    let principal = AuthzPrincipal::new(credentials, &root.access_key).with_owner(info.is_owner);
    let facts = AuthzFacts::from_request_parts(
        envelope.headers(),
        envelope.uri().query(),
        envelope.remote_addr(),
        envelope.client_info(),
        AuthzTarget {
            action,
            bucket: "",
            object: "",
            version_id: None,
            location_constraint: None,
        },
        OffsetDateTime::now_utc(),
    );
    let mut conditions = base_conditions(&principal, &facts);
    conditions.remove("groups");
    let mut groups = credentials
        .claims
        .as_ref()
        .map(|claims| crate::auth::extract_string_list_claim(claims, "groups"))
        .unwrap_or_default();
    let effective_user = if credentials.is_temp() || credentials.is_service_account() {
        &credentials.parent_user
    } else {
        &credentials.access_key
    };
    let iam = app.iam().handle();
    let live_groups = iam.user_group_memberships(effective_user);
    for group in credentials.groups.iter().flatten().chain(live_groups.iter()) {
        if !groups.contains(group) {
            groups.push(group.clone());
        }
    }
    if !groups.is_empty() {
        conditions.insert("groups".into(), groups);
    }
    let secure = envelope
        .client_info()
        .and_then(|client| client.forwarded_proto.as_deref())
        .map(|protocol| protocol.eq_ignore_ascii_case("https"))
        .unwrap_or_else(|| envelope.native_tls_transport().unwrap_or(false));
    conditions.insert("SecureTransport".into(), vec![secure.to_string()]);
    let root_or_parent = (credentials.access_key == root.access_key || credentials.parent_user == root.access_key)
        && !credentials.claims.as_ref().is_some_and(|claims| {
            rustfs_iam::sys::is_rustfs_oidc_claims(claims) || claims.contains_key("x-rustfs-internal-federated-policy")
        });
    Ok((conditions, root_or_parent))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::HashMap;

    #[test]
    fn admin_key_check_refuses_inconsistent_or_overprojected_rows() {
        for vectors in [
            json!([{"key":"a"},{"key":"a"}]),
            json!([{"key":"outside"}]),
            json!([{"key":"a","metadata":{"private":"hidden"}}]),
            json!([{"key":"a","data":{"float32":[1.0]}}]),
        ] {
            let output = dto::GetVectorsOutput {
                vectors: serde_json::from_value(vectors).unwrap(),
            };
            assert_eq!(key_presence(vec!["a".into()], output).unwrap_err().code(), ErrorCode::ServiceUnavailable);
        }
    }

    #[test]
    fn pagination_principal_binds_secret_parent_session_generation_and_canonical_claims() {
        let base = rustfs_credentials::Credentials {
            access_key: "alice".into(),
            secret_key: "secret-v1".into(),
            parent_user: "parent-a".into(),
            session_token: "token-1".into(),
            claims: Some(HashMap::from([("a".into(), json!(1)), ("b".into(), json!("two"))])),
            ..Default::default()
        };
        let baseline = compute_pagination_principal(&base, None, Some([7; 16])).unwrap();

        let mut reordered_claims = base.clone();
        reordered_claims.claims = Some(HashMap::from([("b".into(), json!("two")), ("a".into(), json!(1))]));
        assert_eq!(baseline, compute_pagination_principal(&reordered_claims, None, Some([7; 16])).unwrap());

        let mut rotated_secret = base.clone();
        rotated_secret.secret_key = "secret-v2".into();
        assert_ne!(baseline, compute_pagination_principal(&rotated_secret, None, Some([7; 16])).unwrap());

        let mut changed_parent = base.clone();
        changed_parent.parent_user = "parent-b".into();
        assert_ne!(baseline, compute_pagination_principal(&changed_parent, None, Some([7; 16])).unwrap());

        assert_ne!(baseline, compute_pagination_principal(&base, Some("token-2"), Some([7; 16])).unwrap());
        assert_ne!(baseline, compute_pagination_principal(&base, None, Some([8; 16])).unwrap());
        assert_ne!(baseline, compute_pagination_principal(&base, None, None).unwrap());

        let mut changed_claims = base;
        changed_claims.claims = Some(HashMap::from([("a".into(), json!(2)), ("b".into(), json!("two"))]));
        assert_ne!(baseline, compute_pagination_principal(&changed_claims, None, Some([7; 16])).unwrap());
    }
}
