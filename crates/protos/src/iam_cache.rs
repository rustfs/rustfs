// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! One durable IAM projection per challenged, authenticated peer acknowledgement.

use super::proto_gen::node_service::{RefreshIamCacheRequest, RefreshIamCacheResponse, refresh_iam_cache_request::Target};
use super::{CanonicalBodyBuilder, CanonicalMutationBody};
use serde::{Deserialize, Serialize};
use std::num::TryFromIntError;
use uuid::Uuid;

/// The revision read after a conditional write. Absence is distinct from a nil generation.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub enum IamCacheRevision {
    Policy([u8; 16]),
    PolicyAbsent,
    User(Option<[u8; 16]>),
    UserAccess { principal: [u8; 16], mapping: Option<[u8; 16]> },
}

impl RefreshIamCacheRequest {
    pub const VERSION: u32 = 1;

    pub fn for_member(
        deployment: Uuid,
        fingerprint: &str,
        member: &str,
        grid_host: &str,
        name: &str,
        revision: IamCacheRevision,
    ) -> Self {
        let (target, generation, mapping) = match revision {
            IamCacheRevision::PolicyAbsent => (Target::PolicyAbsent, None, None),
            IamCacheRevision::Policy(id) => (Target::Policy, Some(id), None),
            IamCacheRevision::User(Some(id)) => (Target::User, Some(id), None),
            IamCacheRevision::User(None) => (Target::UserAbsent, None, None),
            IamCacheRevision::UserAccess {
                principal,
                mapping: Some(id),
            } => (Target::UserAccess, Some(principal), Some(id)),
            IamCacheRevision::UserAccess {
                principal,
                mapping: None,
            } => (Target::UserAccessAbsent, Some(principal), None),
        };
        Self {
            protocol_version: Self::VERSION,
            deployment_id: deployment.as_bytes().to_vec().into(),
            topology_fingerprint: fingerprint.into(),
            member: member.into(),
            grid_host: grid_host.into(),
            name: name.into(),
            target: target.into(),
            generation: generation.map(|id| id.to_vec().into()).unwrap_or_default(),
            mapping_generation: mapping.map(|id| id.to_vec().into()).unwrap_or_default(),
            challenge: Uuid::new_v4().as_bytes().to_vec().into(),
        }
    }

    /// Validate all variable-length fields before constructing a canonical body.
    pub fn revision(&self) -> Option<IamCacheRevision> {
        fn generation(bytes: &[u8]) -> Option<[u8; 16]> {
            let id: [u8; 16] = bytes.try_into().ok()?;
            (id != [0; 16]).then_some(id)
        }
        if self.protocol_version != Self::VERSION
            || self.topology_fingerprint.len() != 64
            || !self
                .topology_fingerprint
                .bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
            || [&self.member, &self.grid_host, &self.name]
                .iter()
                .any(|s| s.is_empty() || s.len() > 1024)
            || matches!(self.name.as_str(), "." | "..")
            || self.name.contains(['/', '\\', '\0'])
        {
            return None;
        }
        generation(&self.deployment_id)?;
        generation(&self.challenge)?;
        let target = Target::try_from(self.target).ok()?;
        if target != Target::UserAccess && !self.mapping_generation.is_empty() {
            return None;
        }
        Some(match target {
            Target::UserAbsent if self.generation.is_empty() => IamCacheRevision::User(None),
            Target::User => IamCacheRevision::User(Some(generation(&self.generation)?)),
            Target::PolicyAbsent if self.generation.is_empty() => IamCacheRevision::PolicyAbsent,
            Target::Policy => IamCacheRevision::Policy(generation(&self.generation)?),
            Target::UserAccess | Target::UserAccessAbsent => IamCacheRevision::UserAccess {
                principal: generation(&self.generation)?,
                mapping: if target == Target::UserAccess {
                    Some(generation(&self.mapping_generation)?)
                } else {
                    None
                },
            },
            _ => return None,
        })
    }
}

impl CanonicalMutationBody for RefreshIamCacheRequest {
    fn canonical_body(&self) -> Result<Vec<u8>, TryFromIntError> {
        let mut body = CanonicalBodyBuilder::new(b"rustfs-refresh-iam-cache-request-v1\0");
        body.push_u32(self.protocol_version);
        body.push_bytes(&self.deployment_id)?;
        body.push_str(&self.topology_fingerprint)?;
        body.push_str(&self.member)?;
        body.push_str(&self.grid_host)?;
        body.push_str(&self.name)?;
        body.push_bytes(&self.target.to_be_bytes())?;
        body.push_bytes(&self.generation)?;
        body.push_bytes(&self.mapping_generation)?;
        body.push_bytes(&self.challenge)?;
        Ok(body.finish())
    }
}

/// Bind the acknowledgement to the exact request including its one-use challenge.
pub fn canonical_iam_cache_response_body(
    request: &RefreshIamCacheRequest,
    response: &RefreshIamCacheResponse,
) -> Result<Vec<u8>, TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-refresh-iam-cache-response-v1\0");
    body.push_bytes(&request.canonical_body()?)?;
    body.push_u32(response.protocol_version);
    body.push_bool(response.applied);
    Ok(body.finish())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn request(revision: IamCacheRevision) -> RefreshIamCacheRequest {
        RefreshIamCacheRequest::for_member(Uuid::new_v4(), &"a".repeat(64), "node-1", "http://node-1:9000", "member", revision)
    }

    proptest! {
        #[test]
        fn refresh_requires_exact_non_nil_generations(
            bytes in prop_oneof![Just(vec![0u8; 16]), prop::collection::vec(any::<u8>(), 0..=32), any::<[u8; 16]>().prop_map(Vec::from)],
        ) {
            let valid = bytes.len() == 16 && bytes.iter().any(|byte| *byte != 0);
            let edit = request(IamCacheRevision::UserAccess { principal: [1; 16], mapping: Some([2; 16]) });
            for altered in [
                RefreshIamCacheRequest { deployment_id: bytes.clone().into(), ..edit.clone() },
                RefreshIamCacheRequest { challenge: bytes.clone().into(), ..edit.clone() },
                RefreshIamCacheRequest { generation: bytes.clone().into(), ..edit.clone() },
                RefreshIamCacheRequest { mapping_generation: bytes.clone().into(), ..edit },
            ] {
                prop_assert_eq!(altered.revision().is_some(), valid);
            }
            let mut absent = request(IamCacheRevision::UserAccess { principal: [1; 16], mapping: None });
            absent.mapping_generation = bytes.clone().into();
            prop_assert_eq!(absent.revision().is_some(), bytes.is_empty());
            for revision in [IamCacheRevision::User(None), IamCacheRevision::PolicyAbsent] {
                let mut deleted = request(revision);
                deleted.generation = bytes.clone().into();
                prop_assert_eq!(deleted.revision().is_some(), bytes.is_empty());
                deleted.generation = Default::default();
                deleted.mapping_generation = bytes.clone().into();
                prop_assert_eq!(deleted.revision().is_some(), bytes.is_empty());
            }
        }

        #[test]
        fn refresh_rejects_unknown_target_version_and_ambiguous_resource(
            target in any::<i32>(),
            version in any::<u32>(),
            width in prop_oneof![Just(0usize), Just(1024), Just(1025), 1..2048usize],
            separator in prop::sample::select(vec!['/', '\\', '\0']),
        ) {
            let mut edit = request(IamCacheRevision::User(Some([1; 16])));
            edit.target = target;
            edit.protocol_version = version;
            let eligible = target == Target::Policy as i32 || target == Target::User as i32 || target == Target::UserAccessAbsent as i32;
            prop_assert_eq!(edit.revision().is_some(), version == RefreshIamCacheRequest::VERSION && eligible);
            let mut bound = request(IamCacheRevision::Policy([2; 16]));
            bound.name = "n".repeat(width);
            prop_assert_eq!(bound.revision().is_some(), (1..=1024).contains(&width));
            bound.name.push(separator);
            prop_assert!(bound.revision().is_none());
            bound.name = "ok".to_owned();
            bound.topology_fingerprint = "a".repeat(width);
            prop_assert_eq!(bound.revision().is_some(), width == 64);
        }
    }

    #[test]
    fn iam_acknowledgements_bind_the_exact_projection_and_challenge() {
        let reply = RefreshIamCacheResponse {
            protocol_version: 1,
            applied: true,
            ..Default::default()
        };
        for revision in [
            IamCacheRevision::Policy([1; 16]),
            IamCacheRevision::PolicyAbsent,
            IamCacheRevision::User(Some([2; 16])),
            IamCacheRevision::User(None),
            IamCacheRevision::UserAccess {
                principal: [3; 16],
                mapping: None,
            },
            IamCacheRevision::UserAccess {
                principal: [3; 16],
                mapping: Some([4; 16]),
            },
        ] {
            let original = request(revision);
            assert_eq!(original.revision(), Some(revision));
            let canonical = canonical_iam_cache_response_body(&original, &reply).unwrap();
            for variant in [
                RefreshIamCacheRequest {
                    name: "other".into(),
                    ..original.clone()
                },
                RefreshIamCacheRequest {
                    challenge: vec![5; 16].into(),
                    ..original.clone()
                },
                RefreshIamCacheRequest {
                    deployment_id: vec![6; 16].into(),
                    ..original.clone()
                },
                RefreshIamCacheRequest {
                    member: "node-2".into(),
                    ..original.clone()
                },
                RefreshIamCacheRequest {
                    grid_host: "http://node-2:9000".into(),
                    ..original.clone()
                },
                RefreshIamCacheRequest {
                    topology_fingerprint: "b".repeat(64),
                    ..original.clone()
                },
                RefreshIamCacheRequest {
                    generation: vec![7; 16].into(),
                    ..original.clone()
                },
                RefreshIamCacheRequest {
                    mapping_generation: vec![8; 16].into(),
                    ..original.clone()
                },
                RefreshIamCacheRequest {
                    target: 99,
                    ..original.clone()
                },
            ] {
                assert_ne!(canonical_iam_cache_response_body(&variant, &reply).unwrap(), canonical);
            }
            let refused = RefreshIamCacheResponse {
                applied: false,
                ..reply.clone()
            };
            assert_ne!(canonical_iam_cache_response_body(&original, &refused).unwrap(), canonical);
        }
    }
}
