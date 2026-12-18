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
