// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Authenticate one cache projection against this server's installed deployment.

use super::{
    Arc, Bytes, CanonicalMutationBody, EndpointServerPools, NodeService, RefreshIamCacheRequest, RefreshIamCacheResponse,
    Request, Response, Status, heal::heal_topology_fingerprint, runtime_sources, sign_tonic_rpc_response_proof,
    verify_tonic_canonical_body_digest,
};
use rustfs_protos::{IamCacheRevision, canonical_iam_cache_response_body};

fn local_target(endpoints: &EndpointServerPools, request: &RefreshIamCacheRequest) -> bool {
    let nodes = endpoints.get_nodes();
    let mut local = nodes.iter().filter(|node| node.is_local);
    let slots = endpoints.peer_grid_host_slots_sorted();
    let mut members = slots.iter().filter(|(_, _, is_local)| *is_local);
    nodes.len() > 1
        && nodes.len() == slots.len()
        && local.next().is_some_and(|node| node.grid_host == request.grid_host)
        && local.next().is_none()
        && members.next().is_some_and(|(member, _, _)| *member == request.member)
        && members.next().is_none()
        && heal_topology_fingerprint(endpoints).is_ok_and(|fingerprint| fingerprint == request.topology_fingerprint)
}

impl NodeService {
    fn iam_refresh_context(&self) -> Result<Arc<runtime_sources::AppContext>, Status> {
        // An empty server slot must never fall through to another instance.
        match &self.server_ctx {
            Some(slot) => slot.installed_app_context(),
            None => self.context.clone(),
        }
        .filter(|context| context.iam().is_ready())
        .ok_or_else(|| Status::unavailable("IAM cache not ready"))
    }

    fn check_iam_target(
        &self,
        context: &Arc<runtime_sources::AppContext>,
        request: &RefreshIamCacheRequest,
    ) -> Result<(), Status> {
        let store = context.object_store();
        if store.id.is_nil()
            || request.deployment_id.as_ref() != store.id.as_bytes()
            || !store
                .weak_instance_ctx()
                .upgrade()
                .is_some_and(|instance| !instance.lock_manager().is_disabled())
            || !store
                .instance_endpoint_snapshot()
                .is_some_and(|endpoints| local_target(&endpoints, request))
        {
            return Err(Status::failed_precondition("IAM cache deployment or target changed"));
        }
        // The coordinator holds the site state write lock through every
        // acknowledgement. This read-only projection must not reacquire it.
        if !Arc::ptr_eq(context, &self.iam_refresh_context()?) {
            return Err(Status::failed_precondition("IAM cache deployment not eligible"));
        }
        Ok(())
    }

    pub(super) async fn apply_iam_cache_refresh(
        &self,
        request: Request<RefreshIamCacheRequest>,
    ) -> Result<Response<RefreshIamCacheResponse>, Status> {
        let revision = request
            .get_ref()
            .revision()
            .ok_or_else(|| Status::invalid_argument("invalid IAM cache revision"))?;
        let body = request
            .get_ref()
            .canonical_body()
            .map_err(|_| Status::invalid_argument("invalid IAM cache request"))?;
        verify_tonic_canonical_body_digest(&request, &body)
            .map_err(|_| Status::permission_denied("IAM cache authentication failed"))?;
        let request = request.into_inner();
        let context = self.iam_refresh_context()?;
        let _topology = context
            .object_store()
            .try_pin_topology()
            .ok_or_else(|| Status::unavailable("IAM topology cutover"))?;
        self.check_iam_target(&context, &request)?;
        let iam = context.iam().handle();
        let name = &request.name;
        if !matches!(revision, IamCacheRevision::Policy(_) | IamCacheRevision::PolicyAbsent)
            && context
                .action_credentials_ref()
                .get_shared()
                .is_none_or(|root| root.access_key == *name)
        {
            return Err(Status::failed_precondition("IAM cache identity not eligible"));
        }
        match revision {
            IamCacheRevision::PolicyAbsent => iam.refresh_policy_absence(name).await,
            IamCacheRevision::Policy(expected) => iam.refresh_policy_revision(name, expected).await,
            IamCacheRevision::User(expected) => iam.refresh_user_revision(name, expected).await,
            IamCacheRevision::UserAccess { principal, mapping } => {
                iam.refresh_user_access_revision(name, principal, mapping).await
            }
        }
        .map_err(|_| Status::failed_precondition("IAM cache revision not confirmed"))?;
        self.check_iam_target(&context, &request)?;
        let mut response = RefreshIamCacheResponse {
            protocol_version: request.protocol_version,
            applied: true,
            response_proof: Bytes::new(),
        };
        let canonical = canonical_iam_cache_response_body(&request, &response)
            .map_err(|_| Status::internal("invalid IAM cache acknowledgement"))?;
        response.response_proof = sign_tonic_rpc_response_proof(&canonical)
            .map_err(|_| Status::unavailable("IAM cache acknowledgement authentication unavailable"))?
            .into();
        Ok(Response::new(response))
    }
}
