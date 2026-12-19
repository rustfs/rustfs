// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Independent source closure evidence (v1 all-participant and v2 write-quorum). It is never an EC vote.
use super::*;

pub const NATIVE_SOURCE_PROTOCOL_SUFFIX: &str = "multipart-source-protocol";
const NATIVE_SOURCE_PROTOCOL_VALUE: &str = "native-v1";
const NATIVE_SOURCE_INITIAL_VALUE: &str = "native-initial-v1";
const ABORT_PROOF_DOMAIN: &[u8] = b"rustfs-mpu-source-abort-proof-v1\0";
const ABORT_PROOF_V2_DOMAIN: &[u8] = b"rustfs-mpu-source-abort-proof-v2\0";

pub fn native_source_protocol(fi: &FileInfo) -> Result<bool> {
    use rustfs_utils::http::metadata_compat::{contains_key_str, get_consistent_str};
    match get_consistent_str(&fi.metadata, NATIVE_SOURCE_PROTOCOL_SUFFIX) {
        Some(NATIVE_SOURCE_PROTOCOL_VALUE | NATIVE_SOURCE_INITIAL_VALUE) => Ok(true),
        Some(_) => Err(DiskError::FileCorrupt),
        None if contains_key_str(&fi.metadata, NATIVE_SOURCE_PROTOCOL_SUFFIX) => Err(DiskError::FileCorrupt),
        None => Ok(false),
    }
}
pub fn mark_native_source(fi: &mut FileInfo) {
    rustfs_utils::http::metadata_compat::insert_str(
        &mut fi.metadata,
        NATIVE_SOURCE_PROTOCOL_SUFFIX,
        NATIVE_SOURCE_PROTOCOL_VALUE.to_owned(),
    );
}
/// Only the unique current NewMultipartUpload writes this origin. Legacy
/// upgrades keep native-v1, which cannot distinguish a retained completed head.
pub fn mark_initial_native_source(fi: &mut FileInfo) {
    rustfs_utils::http::metadata_compat::insert_str(
        &mut fi.metadata,
        NATIVE_SOURCE_PROTOCOL_SUFFIX,
        NATIVE_SOURCE_INITIAL_VALUE.to_owned(),
    );
}

/// A strict source-only fast-path hint. It never grants publication rights;
/// native publication still validates the actual current SourceStore CAS.
pub fn is_initial_native_source(fi: &FileInfo) -> Result<bool> {
    use rustfs_utils::http::metadata_compat::{
        MINIO_INTERNAL_PREFIX, RUSTFS_INTERNAL_PREFIX, get_consistent_str, has_internal_suffix, starts_with_ignore_ascii_case,
    };
    native_source_protocol(fi)?;
    if get_consistent_str(&fi.metadata, NATIVE_SOURCE_PROTOCOL_SUFFIX) != Some(NATIVE_SOURCE_INITIAL_VALUE) {
        return Ok(false);
    }
    let mut rustfs = false;
    let mut minio = false;
    for key in fi
        .metadata
        .keys()
        .filter(|key| has_internal_suffix(key, NATIVE_SOURCE_PROTOCOL_SUFFIX))
    {
        rustfs |= starts_with_ignore_ascii_case(key, RUSTFS_INTERNAL_PREFIX);
        minio |= starts_with_ignore_ascii_case(key, MINIO_INTERNAL_PREFIX);
    }
    Ok(rustfs && minio && !fi.deleted && !has_nonbirth_native_controls(fi)?)
}

pub fn recognized_native_source_controls(fi: &FileInfo) -> Result<bool> {
    let marker = native_source_protocol(fi)?;
    let state = has_nonbirth_native_controls(fi)?;
    Ok(marker || state)
}
pub(in crate::disk) fn has_nonbirth_native_controls(fi: &FileInfo) -> Result<bool> {
    native_source_protocol(fi)?;
    let condition: Option<SourceConditionV1> = decode_metadata(&fi.metadata, MULTIPART_SOURCE_CONDITION_SUFFIX)?;
    if let Some(condition) = &condition {
        condition.validate()?;
    }
    let publication: Option<PublicationIdentity> = decode_metadata(&fi.metadata, PUBLICATION_SUFFIX)?;
    if let Some(publication) = &publication {
        publication.lineage.validate()?;
    }
    let status = source_status(fi)?;
    Ok(condition.is_some() || publication.is_some() || status.is_some())
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MultipartAbortRound {
    pub lineage: SourceLineage,
    pub generation: SourceGeneration,
    pub round: Uuid,
}
impl MultipartAbortRound {
    pub fn validate(&self) -> Result<()> {
        self.lineage.validate()?;
        if self.round.is_nil()
            || self.generation.epoch == 0
            || self.generation.nonce.is_nil()
            || self.generation.nonce == self.lineage.original_data_dir
        {
            return Err(DiskError::FileCorrupt);
        }
        Ok(())
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MultipartAbortProofKind {
    Prepared,
    Committed,
    Deleted,
    CleanupTarget,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MultipartAbortProof {
    pub kind: MultipartAbortProofKind,
    pub challenge: Uuid,
    pub round: MultipartAbortRound,
    pub snapshot: MultipartSourceSnapshot,
    pub certificate_sha256: Option<[u8; 32]>,
    pub publication: Option<PublicationIdentity>,
    authentication: ProofAuthentication,
    #[serde(skip)]
    native_origin: Option<Arc<NativeOriginWitness>>,
}
impl PartialEq for MultipartAbortProof {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.challenge == other.challenge
            && self.round == other.round
            && self.snapshot == other.snapshot
            && self.certificate_sha256 == other.certificate_sha256
            && self.publication == other.publication
            && self.authentication == other.authentication
    }
}
impl Eq for MultipartAbortProof {}
impl MultipartAbortProof {
    fn body(&self) -> Result<Vec<u8>> {
        let mut body = ABORT_PROOF_DOMAIN.to_vec();
        body.extend_from_slice(
            &rmp_serde::to_vec_named(&(
                MULTIPART_SOURCE_PROTOCOL_VERSION,
                self.kind,
                self.challenge,
                &self.round,
                &self.snapshot,
                self.certificate_sha256,
                &self.publication,
            ))
            .map_err(super::super::Error::other)?,
        );
        Ok(body)
    }
    fn validate(&self) -> Result<()> {
        self.round.validate()?;
        let snapshot = &self.snapshot;
        if snapshot.disk_id.is_nil()
            || snapshot.lineage != self.round.lineage
            || snapshot.physical_slot >= snapshot.lineage.geometry.disks()
            || self.challenge.is_nil()
            || snapshot.phase != MultipartSourcePhase::Aborting
            || snapshot.head_sha256.is_some()
            || snapshot.capability_sha256.is_some()
            || snapshot.generation.epoch < self.round.generation.epoch
            || (snapshot.generation.epoch == self.round.generation.epoch && snapshot.generation != self.round.generation)
            || (self.kind == MultipartAbortProofKind::Prepared
                && (self.challenge != self.round.round
                    || snapshot.generation != self.round.generation
                    || self.certificate_sha256.is_some()
                    || self.publication.is_some()))
            || (matches!(self.kind, MultipartAbortProofKind::Committed | MultipartAbortProofKind::Deleted)
                && (self.challenge != self.round.round || self.certificate_sha256.is_none() || self.publication.is_some()))
            || (self.kind == MultipartAbortProofKind::CleanupTarget
                && (self.certificate_sha256.is_none()
                    || self
                        .publication
                        .as_ref()
                        .is_none_or(|publication| publication.lineage != self.round.lineage)))
        {
            return Err(DiskError::FileCorrupt);
        }
        Ok(())
    }
    pub fn verify(&self) -> Result<()> {
        self.verify_with_authority(&ProofVerificationContext::RpcOnly)
    }
    pub fn verify_with_authority(&self, authority: &ProofVerificationContext) -> Result<()> {
        self.validate()?;
        let body = self.body()?;
        match &self.authentication {
            ProofAuthentication::ClusterHmac(mac) => {
                crate::cluster::rpc::verify_tonic_rpc_response_proof(&body, mac).map_err(DiskError::from)
            }
            ProofAuthentication::NativeLocal => {
                let ProofVerificationContext::Local(expected) = authority else {
                    return Err(DiskError::FileCorrupt);
                };
                let origin = self.native_origin.as_ref().ok_or(DiskError::FileCorrupt)?;
                if !Arc::ptr_eq(expected, &origin.authority) || origin.body_sha256 != <[u8; 32]>::from(Sha256::digest(body)) {
                    return Err(DiskError::FileCorrupt);
                }
                Ok(())
            }
        }
    }
    pub(in crate::disk) fn issue(
        authority: &ProofVerificationContext,
        kind: MultipartAbortProofKind,
        challenge: Uuid,
        round: MultipartAbortRound,
        snapshot: MultipartSourceSnapshot,
        certificate_sha256: Option<[u8; 32]>,
        publication: Option<PublicationIdentity>,
    ) -> Result<Self> {
        let mut proof = Self {
            kind,
            challenge,
            round,
            snapshot,
            certificate_sha256,
            publication,
            authentication: ProofAuthentication::NativeLocal,
            native_origin: None,
        };
        proof.validate()?;
        match authority {
            ProofVerificationContext::Local(local) => proof.attach_origin(local)?,
            ProofVerificationContext::RpcOnly => {
                proof.authentication = ProofAuthentication::ClusterHmac(
                    crate::cluster::rpc::sign_tonic_rpc_response_proof(&proof.body()?)
                        .map_err(DiskError::from)?
                        .try_into()
                        .map_err(|_| DiskError::FileCorrupt)?,
                )
            }
        }
        Ok(proof)
    }
    fn attach_origin(&mut self, authority: &Arc<LocalMultipartProofAuthority>) -> Result<()> {
        self.validate()?;
        self.native_origin = Some(Arc::new(NativeOriginWitness {
            authority: authority.clone(),
            body_sha256: Sha256::digest(self.body()?).into(),
        }));
        Ok(())
    }
    pub(super) fn prepare_wire(&mut self) -> Result<()> {
        self.validate()?;
        if let ProofAuthentication::NativeLocal = self.authentication {
            let origin = self.native_origin.as_ref().ok_or(DiskError::FileCorrupt)?;
            self.verify_with_authority(&ProofVerificationContext::Local(origin.authority.clone()))?;
            self.authentication = ProofAuthentication::ClusterHmac(
                crate::cluster::rpc::sign_tonic_rpc_response_proof(&self.body()?)
                    .map_err(DiskError::from)?
                    .try_into()
                    .map_err(|_| DiskError::FileCorrupt)?,
            );
            self.native_origin = None;
        }
        self.verify()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MultipartAbortCertificate {
    pub round: MultipartAbortRound,
    pub disk_ids: Vec<Uuid>,
    pub proofs: Vec<MultipartAbortProof>,
}
impl MultipartAbortCertificate {
    pub fn digest(&self) -> Result<[u8; 32]> {
        Ok(Sha256::digest(rmp_serde::to_vec_named(self).map_err(super::super::Error::other)?).into())
    }
    pub fn verify(&self) -> Result<()> {
        self.verify_with_authority(&ProofVerificationContext::RpcOnly)
    }
    pub fn verify_with_authority(&self, authority: &ProofVerificationContext) -> Result<()> {
        self.validate_shape()?;
        for proof in &self.proofs {
            proof.verify_with_authority(authority)?;
        }
        Ok(())
    }
    pub fn has_prepared_participant(&self, slot: usize, disk_id: Uuid) -> bool {
        self.proofs.iter().any(|proof| {
            proof.snapshot.physical_slot == slot
                && proof.snapshot.disk_id == disk_id
                && proof.kind == MultipartAbortProofKind::Prepared
        })
    }
    pub(super) fn validate_shape(&self) -> Result<()> {
        self.round.validate()?;
        let n = self.round.lineage.geometry.disks();
        if self.disk_ids.len() != n || self.proofs.len() != n || self.disk_ids.iter().any(Uuid::is_nil) {
            return Err(DiskError::FileCorrupt);
        }
        let mut ids = self.disk_ids.clone();
        ids.sort_unstable();
        if ids.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(DiskError::FileCorrupt);
        }
        let mut slots = [false; 16];
        for (expected_slot, proof) in self.proofs.iter().enumerate() {
            proof.validate()?;
            let slot = proof.snapshot.physical_slot;
            if slot != expected_slot
                || proof.kind != MultipartAbortProofKind::Prepared
                || proof.round != self.round
                || self.disk_ids.get(slot) != Some(&proof.snapshot.disk_id)
                || std::mem::replace(&mut slots[slot], true)
            {
                return Err(DiskError::FileCorrupt);
            }
        }
        Ok(())
    }
    pub(super) fn prepare_wire(&mut self) -> Result<()> {
        if self.proofs.len() > 16 {
            return Err(DiskError::FileCorrupt);
        }
        for proof in &mut self.proofs {
            proof.prepare_wire()?;
        }
        self.verify()
    }
    pub(super) fn validate_wire(&self) -> Result<()> {
        self.verify()
    }
    pub(in crate::disk) fn hydrate_owned(
        &mut self,
        authority: &ProofVerificationContext,
        validated: &super::super::local::multipart_source_abort::ValidatedAbortCertificate,
    ) -> Result<()> {
        validated.validate_certificate(self)?;
        if let ProofVerificationContext::Local(local) = authority {
            for proof in &mut self.proofs {
                match proof.authentication {
                    ProofAuthentication::NativeLocal => proof.attach_origin(local)?,
                    ProofAuthentication::ClusterHmac(_) => proof.verify()?,
                }
            }
        }
        self.verify_with_authority(authority)
    }
}

/// Non-exhaustive v2 proof kinds supporting write-quorum closure and verified missing roots.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MultipartAbortV2ProofKind {
    Prepared,
    RootMissing,
    Committed,
    Deleted,
    CleanupTarget,
}

#[non_exhaustive]
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MultipartAbortV2Proof {
    pub kind: MultipartAbortV2ProofKind,
    pub challenge: Uuid,
    pub round: MultipartAbortRound,
    pub snapshot: MultipartSourceSnapshot,
    pub certificate_sha256: Option<[u8; 32]>,
    pub publication: Option<PublicationIdentity>,
    authentication: ProofAuthentication,
    #[serde(skip)]
    native_origin: Option<Arc<NativeOriginWitness>>,
}
impl PartialEq for MultipartAbortV2Proof {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.challenge == other.challenge
            && self.round == other.round
            && self.snapshot == other.snapshot
            && self.certificate_sha256 == other.certificate_sha256
            && self.publication == other.publication
            && self.authentication == other.authentication
    }
}
impl Eq for MultipartAbortV2Proof {}
impl MultipartAbortV2Proof {
    fn body(&self) -> Result<Vec<u8>> {
        let mut body = ABORT_PROOF_V2_DOMAIN.to_vec();
        body.extend_from_slice(
            &rmp_serde::to_vec_named(&(
                MULTIPART_SOURCE_ABORT_V2_PROTOCOL_VERSION,
                self.kind,
                self.challenge,
                &self.round,
                &self.snapshot,
                self.certificate_sha256,
                &self.publication,
            ))
            .map_err(super::super::Error::other)?,
        );
        Ok(body)
    }
    fn validate(&self) -> Result<()> {
        self.round.validate()?;
        let snapshot = &self.snapshot;
        if snapshot.disk_id.is_nil()
            || snapshot.lineage != self.round.lineage
            || snapshot.physical_slot >= snapshot.lineage.geometry.disks()
            || self.challenge.is_nil()
            || snapshot.head_sha256.is_some()
            || snapshot.capability_sha256.is_some()
            || snapshot.generation.epoch < self.round.generation.epoch
            || (snapshot.generation.epoch == self.round.generation.epoch && snapshot.generation != self.round.generation)
        {
            return Err(DiskError::FileCorrupt);
        }
        if self.kind == MultipartAbortV2ProofKind::RootMissing {
            if snapshot.phase != MultipartSourcePhase::RootMissing
                || snapshot.revision != 0
                || snapshot.state_sha256 != [0; 32]
                || snapshot.inventory_sha256 != [0; 32]
                || snapshot.publication.is_some()
                || self.challenge != self.round.round
                || snapshot.generation != self.round.generation
                || self.certificate_sha256.is_some()
                || self.publication.is_some()
            {
                return Err(DiskError::FileCorrupt);
            }
            return Ok(());
        }
        if snapshot.phase != MultipartSourcePhase::Aborting
            || (self.kind == MultipartAbortV2ProofKind::Prepared
                && (self.challenge != self.round.round
                    || snapshot.generation != self.round.generation
                    || self.certificate_sha256.is_some()
                    || self.publication.is_some()))
            || (matches!(self.kind, MultipartAbortV2ProofKind::Committed | MultipartAbortV2ProofKind::Deleted)
                && (self.challenge != self.round.round || self.certificate_sha256.is_none() || self.publication.is_some()))
            || (self.kind == MultipartAbortV2ProofKind::CleanupTarget
                && (self.certificate_sha256.is_none()
                    || self
                        .publication
                        .as_ref()
                        .is_none_or(|publication| publication.lineage != self.round.lineage)))
        {
            return Err(DiskError::FileCorrupt);
        }
        Ok(())
    }
    pub fn verify(&self) -> Result<()> {
        self.verify_with_authority(&ProofVerificationContext::RpcOnly)
    }
    pub fn verify_with_authority(&self, authority: &ProofVerificationContext) -> Result<()> {
        self.validate()?;
        let body = self.body()?;
        match &self.authentication {
            ProofAuthentication::ClusterHmac(mac) => {
                crate::cluster::rpc::verify_tonic_rpc_response_proof(&body, mac).map_err(DiskError::from)
            }
            ProofAuthentication::NativeLocal => {
                let ProofVerificationContext::Local(expected) = authority else {
                    return Err(DiskError::FileCorrupt);
                };
                let origin = self.native_origin.as_ref().ok_or(DiskError::FileCorrupt)?;
                if !Arc::ptr_eq(expected, &origin.authority) || origin.body_sha256 != <[u8; 32]>::from(Sha256::digest(body)) {
                    return Err(DiskError::FileCorrupt);
                }
                Ok(())
            }
        }
    }
    pub(in crate::disk) fn issue(
        authority: &ProofVerificationContext,
        kind: MultipartAbortV2ProofKind,
        challenge: Uuid,
        round: MultipartAbortRound,
        snapshot: MultipartSourceSnapshot,
        certificate_sha256: Option<[u8; 32]>,
        publication: Option<PublicationIdentity>,
    ) -> Result<Self> {
        let mut proof = Self {
            kind,
            challenge,
            round,
            snapshot,
            certificate_sha256,
            publication,
            authentication: ProofAuthentication::NativeLocal,
            native_origin: None,
        };
        proof.validate()?;
        match authority {
            ProofVerificationContext::Local(local) => proof.attach_origin(local)?,
            ProofVerificationContext::RpcOnly => {
                proof.authentication = ProofAuthentication::ClusterHmac(
                    crate::cluster::rpc::sign_tonic_rpc_response_proof(&proof.body()?)
                        .map_err(DiskError::from)?
                        .try_into()
                        .map_err(|_| DiskError::FileCorrupt)?,
                )
            }
        }
        Ok(proof)
    }
    fn attach_origin(&mut self, authority: &Arc<LocalMultipartProofAuthority>) -> Result<()> {
        self.validate()?;
        self.native_origin = Some(Arc::new(NativeOriginWitness {
            authority: authority.clone(),
            body_sha256: Sha256::digest(self.body()?).into(),
        }));
        Ok(())
    }
    pub(super) fn prepare_wire(&mut self) -> Result<()> {
        self.validate()?;
        if let ProofAuthentication::NativeLocal = self.authentication {
            let origin = self.native_origin.as_ref().ok_or(DiskError::FileCorrupt)?;
            self.verify_with_authority(&ProofVerificationContext::Local(origin.authority.clone()))?;
            self.authentication = ProofAuthentication::ClusterHmac(
                crate::cluster::rpc::sign_tonic_rpc_response_proof(&self.body()?)
                    .map_err(DiskError::from)?
                    .try_into()
                    .map_err(|_| DiskError::FileCorrupt)?,
            );
            self.native_origin = None;
        }
        self.verify()
    }
}

#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MultipartAbortV2Certificate {
    pub round: MultipartAbortRound,
    pub disk_ids: Vec<Uuid>,
    pub proofs: Vec<MultipartAbortV2Proof>,
}
impl MultipartAbortV2Certificate {
    pub fn new(round: MultipartAbortRound, disk_ids: Vec<Uuid>, proofs: Vec<MultipartAbortV2Proof>) -> Self {
        Self { round, disk_ids, proofs }
    }
    pub fn digest(&self) -> Result<[u8; 32]> {
        Ok(Sha256::digest(rmp_serde::to_vec_named(self).map_err(super::super::Error::other)?).into())
    }
    pub fn verify(&self) -> Result<()> {
        self.verify_with_authority(&ProofVerificationContext::RpcOnly)
    }
    pub fn verify_with_authority(&self, authority: &ProofVerificationContext) -> Result<()> {
        self.validate_shape()?;
        for proof in &self.proofs {
            proof.verify_with_authority(authority)?;
        }
        Ok(())
    }
    pub fn has_prepared_participant(&self, slot: usize, disk_id: Uuid) -> bool {
        self.proofs.iter().any(|proof| {
            proof.snapshot.physical_slot == slot
                && proof.snapshot.disk_id == disk_id
                && proof.kind == MultipartAbortV2ProofKind::Prepared
        })
    }
    pub(super) fn validate_shape(&self) -> Result<()> {
        self.round.validate()?;
        let n = self.round.lineage.geometry.disks();
        let q = self.round.lineage.geometry.write_quorum();
        if self.disk_ids.len() != n || self.proofs.len() < q || self.proofs.len() > n || self.disk_ids.iter().any(Uuid::is_nil) {
            return Err(DiskError::FileCorrupt);
        }
        let mut ids = self.disk_ids.clone();
        ids.sort_unstable();
        if ids.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(DiskError::FileCorrupt);
        }
        let mut prev_slot = None;
        let mut has_prepared = false;
        for proof in &self.proofs {
            proof.validate()?;
            let slot = proof.snapshot.physical_slot;
            if slot >= n
                || prev_slot.is_some_and(|prev| prev >= slot)
                || !matches!(proof.kind, MultipartAbortV2ProofKind::Prepared | MultipartAbortV2ProofKind::RootMissing)
                || proof.round != self.round
                || self.disk_ids.get(slot) != Some(&proof.snapshot.disk_id)
            {
                return Err(DiskError::FileCorrupt);
            }
            has_prepared |= proof.kind == MultipartAbortV2ProofKind::Prepared;
            prev_slot = Some(slot);
        }
        if !has_prepared {
            return Err(DiskError::FileCorrupt);
        }
        Ok(())
    }
    pub(super) fn prepare_wire(&mut self) -> Result<()> {
        if self.proofs.len() > 16 {
            return Err(DiskError::FileCorrupt);
        }
        for proof in &mut self.proofs {
            proof.prepare_wire()?;
        }
        self.verify()
    }
    pub(super) fn validate_wire(&self) -> Result<()> {
        self.verify()
    }
    pub(in crate::disk) fn hydrate_owned(
        &mut self,
        authority: &ProofVerificationContext,
        validated: &super::super::local::multipart_source_abort::ValidatedAbortV2Certificate,
    ) -> Result<()> {
        validated.validate_certificate(self)?;
        if let ProofVerificationContext::Local(local) = authority {
            for proof in &mut self.proofs {
                match proof.authentication {
                    ProofAuthentication::NativeLocal => proof.attach_origin(local)?,
                    ProofAuthentication::ClusterHmac(_) => proof.verify()?,
                }
            }
        }
        self.verify_with_authority(authority)
    }
}

#[cfg(test)]
mod tests {
    use super::super::multipart_proof_authority_tests::{fixture, local_authority};
    use super::*;
    fn certificate() -> (ProofVerificationContext, MultipartAbortCertificate) {
        let authority = local_authority();
        let (recovery, mut snapshot) = fixture();
        let round = MultipartAbortRound {
            lineage: recovery.lineage,
            generation: SourceGeneration {
                epoch: 10,
                nonce: Uuid::new_v4(),
            },
            round: Uuid::new_v4(),
        };
        snapshot.phase = MultipartSourcePhase::Aborting;
        snapshot.generation = round.generation;
        snapshot.head_sha256 = None;
        snapshot.capability_sha256 = None;
        snapshot.publication = None;
        let disk_ids = (0..4).map(|_| Uuid::new_v4()).collect::<Vec<_>>();
        let proofs = disk_ids
            .iter()
            .enumerate()
            .map(|(slot, id)| {
                let mut snapshot = snapshot.clone();
                snapshot.disk_id = *id;
                snapshot.physical_slot = slot;
                MultipartAbortProof::issue(
                    &authority,
                    MultipartAbortProofKind::Prepared,
                    round.round,
                    round.clone(),
                    snapshot,
                    None,
                    None,
                )
                .unwrap()
            })
            .collect();
        (authority, MultipartAbortCertificate { round, disk_ids, proofs })
    }
    #[test]
    fn abort_certificate_v1_requires_all_participants_and_v2_requires_write_quorum_ordered_participants() {
        let (authority, certificate) = certificate();
        certificate
            .verify_with_authority(&authority)
            .expect("full-cohort v1 certificate must verify");
        let mut partial_v1 = certificate.clone();
        partial_v1.proofs.pop();
        assert!(
            partial_v1.verify_with_authority(&authority).is_err(),
            "v1 certificate must continue to require all N participants"
        );

        let v2_proofs = certificate
            .disk_ids
            .iter()
            .enumerate()
            .map(|(slot, id)| {
                let mut snapshot = certificate.proofs[0].snapshot.clone();
                snapshot.disk_id = *id;
                snapshot.physical_slot = slot;
                MultipartAbortV2Proof::issue(
                    &authority,
                    MultipartAbortV2ProofKind::Prepared,
                    certificate.round.round,
                    certificate.round.clone(),
                    snapshot,
                    None,
                    None,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let v2_full = MultipartAbortV2Certificate::new(certificate.round.clone(), certificate.disk_ids.clone(), v2_proofs);
        v2_full
            .verify_with_authority(&authority)
            .expect("full-cohort v2 certificate must verify");
        let mut quorum_partial = v2_full.clone();
        quorum_partial.proofs.pop();
        quorum_partial
            .verify_with_authority(&authority)
            .expect("write-quorum v2 certificate must verify");
        let mut sub_quorum = quorum_partial.clone();
        sub_quorum.proofs.pop();
        assert!(sub_quorum.verify_with_authority(&authority).is_err());

        let mut only_missing = MultipartAbortV2Certificate::new(
            certificate.round.clone(),
            certificate.disk_ids.clone(),
            (0..3)
                .map(|slot| {
                    MultipartAbortV2Proof::issue(
                        &authority,
                        MultipartAbortV2ProofKind::RootMissing,
                        certificate.round.round,
                        certificate.round.clone(),
                        MultipartSourceSnapshot {
                            disk_id: certificate.disk_ids[slot],
                            physical_slot: slot,
                            lineage: certificate.round.lineage.clone(),
                            generation: certificate.round.generation,
                            revision: 0,
                            phase: MultipartSourcePhase::RootMissing,
                            state_sha256: [0; 32],
                            head_sha256: None,
                            inventory_sha256: [0; 32],
                            capability_sha256: None,
                            publication: None,
                        },
                        None,
                        None,
                    )
                    .expect("issue RootMissing proof")
                })
                .collect(),
        );
        assert!(only_missing.verify_with_authority(&authority).is_err());
        only_missing.proofs[0] = v2_full.proofs[0].clone();
        only_missing
            .verify_with_authority(&authority)
            .expect("v2 certificate with Prepared + RootMissing at write quorum must verify");
        assert!(only_missing.has_prepared_participant(0, certificate.disk_ids[0]));
        assert!(!only_missing.has_prepared_participant(1, certificate.disk_ids[1]));

        let mut reordered = v2_full.clone();
        reordered.proofs.swap(0, 1);
        assert!(reordered.verify_with_authority(&authority).is_err());
        let mut duplicate = v2_full.clone();
        duplicate.disk_ids[1] = duplicate.disk_ids[0];
        assert!(duplicate.verify_with_authority(&authority).is_err());
        let raw = rmp_serde::to_vec_named(&v2_full).unwrap();
        let decoded: MultipartAbortV2Certificate = rmp_serde::from_slice(&raw).unwrap();
        assert_eq!(v2_full.digest().unwrap(), decoded.digest().unwrap());
        assert!(
            decoded.verify_with_authority(&authority).is_err(),
            "bare local bytes cannot issue closure authority"
        );
        let mut forged = v2_full.clone();
        forged.round.generation.epoch += 1;
        assert!(forged.verify_with_authority(&authority).is_err());
        assert!(v2_full.verify_with_authority(&local_authority()).is_err());
    }
    #[test]
    fn abort_cluster_certificate_accepts_proofs_signed_with_either_accepted_rpc_secret() {
        use crate::cluster::rpc::http_auth::with_test_rpc_secrets;
        const SIGNING: &str = "rotation-signing-secret";
        const ACCEPT_ONLY: &str = "rotation-accept-only-secret";

        let (_, local) = certificate();
        let issue = |slot: usize, rpc_secret: &str| {
            let native = &local.proofs[slot];
            with_test_rpc_secrets(&[rpc_secret], || {
                MultipartAbortProof::issue(
                    &ProofVerificationContext::RpcOnly,
                    native.kind,
                    native.challenge,
                    native.round.clone(),
                    native.snapshot.clone(),
                    None,
                    None,
                )
            })
            .expect("cluster abort proof should issue")
        };
        let verify = |rpc_secrets: &[&str], proof: &MultipartAbortProof| with_test_rpc_secrets(rpc_secrets, || proof.verify());
        let signed_with_accept_only = issue(0, ACCEPT_ONLY);
        assert!(matches!(signed_with_accept_only.authentication, ProofAuthentication::ClusterHmac(_)));

        verify(&[SIGNING, ACCEPT_ONLY], &issue(0, SIGNING)).expect("signing secret must be accepted");
        verify(&[SIGNING, ACCEPT_ONLY], &signed_with_accept_only).expect("accept-only secret must be accepted");
        assert!(verify(&[SIGNING, ACCEPT_ONLY], &issue(0, "rotation-unrelated-secret")).is_err());
        assert!(
            verify(&[SIGNING], &signed_with_accept_only).is_err(),
            "a proof signed with a secret that is no longer accepted must be rejected"
        );

        // During a rolling rotation some nodes already sign with the new secret.
        let mixed = MultipartAbortCertificate {
            round: local.round.clone(),
            disk_ids: local.disk_ids.clone(),
            proofs: (0..local.proofs.len())
                .map(|slot| issue(slot, if slot % 2 == 0 { SIGNING } else { ACCEPT_ONLY }))
                .collect(),
        };
        with_test_rpc_secrets(&[SIGNING, ACCEPT_ONLY], || mixed.verify()).expect("a node that already rotated must accept both");
        with_test_rpc_secrets(&[ACCEPT_ONLY, SIGNING], || mixed.verify())
            .expect("a node that has not rotated yet must accept both");
        assert!(
            with_test_rpc_secrets(&[SIGNING], || mixed.verify()).is_err(),
            "a persisted certificate stops verifying once one of its signing secrets is no longer accepted"
        );
    }

    #[test]
    fn abort_target_proof_requires_committed_certificate_and_binds_historical_target() {
        let (authority, certificate) = certificate();
        let mut snapshot = certificate.proofs[0].snapshot.clone();
        snapshot.generation.epoch += 1;
        snapshot.generation.nonce = Uuid::new_v4();
        let publication = PublicationIdentity {
            lineage: certificate.round.lineage.clone(),
            source_generation: SourceGeneration {
                epoch: 0,
                nonce: certificate.round.lineage.original_data_dir,
            },
            attempt: Uuid::new_v4(),
            version_id: Some(Uuid::new_v4()),
            final_data_dir: Uuid::new_v4(),
            modified_unix_nanos: 1,
            completion_identity: [7; 32],
        };
        let challenge = Uuid::new_v4();
        assert!(
            MultipartAbortProof::issue(
                &authority,
                MultipartAbortProofKind::CleanupTarget,
                challenge,
                certificate.round.clone(),
                snapshot.clone(),
                None,
                Some(publication.clone())
            )
            .is_err()
        );
        let proof = MultipartAbortProof::issue(
            &authority,
            MultipartAbortProofKind::CleanupTarget,
            challenge,
            certificate.round.clone(),
            snapshot,
            Some(certificate.digest().unwrap()),
            Some(publication),
        )
        .unwrap();
        proof.verify_with_authority(&authority).unwrap();
        let mut rebound = proof.clone();
        rebound.publication.as_mut().unwrap().final_data_dir = Uuid::new_v4();
        assert!(rebound.verify_with_authority(&authority).is_err());
        let mut replay = proof;
        replay.challenge = Uuid::new_v4();
        assert!(replay.verify_with_authority(&authority).is_err());
    }
    #[test]
    fn birth_marker_is_strict_dual_family_source_only_and_does_not_change_lineage() {
        use rustfs_utils::http::metadata_compat::{get_consistent_str, insert_str};
        let mut source = FileInfo::default();
        assert!(!native_source_protocol(&source).unwrap());
        let before = digest_value(&normalized_info(&source, false)).unwrap();
        mark_native_source(&mut source);
        assert!(native_source_protocol(&source).unwrap());
        assert_eq!(
            get_consistent_str(&source.metadata, NATIVE_SOURCE_PROTOCOL_SUFFIX),
            Some(NATIVE_SOURCE_PROTOCOL_VALUE)
        );
        assert_eq!(before, digest_value(&normalized_info(&source, false)).unwrap());
        insert_str(&mut source.metadata, "user-visible-identity", "changed".into());
        assert_ne!(
            before,
            digest_value(&normalized_info(&source, false)).unwrap(),
            "only the source protocol control is projected"
        );
        source.metadata.insert(
            format!("{}{}", rustfs_utils::http::MINIO_INTERNAL_PREFIX, NATIVE_SOURCE_PROTOCOL_SUFFIX),
            "native-v2".into(),
        );
        assert!(native_source_protocol(&source).is_err());
        assert!(recognized_native_source_controls(&source).is_err());
        mark_native_source(&mut source);
        strip_native_controls(&mut source.metadata);
        assert!(!native_source_protocol(&source).unwrap());
    }
    #[test]
    fn only_explicit_dual_family_initial_origins_without_status_can_skip_replay() {
        use rustfs_utils::http::metadata_compat::{MINIO_INTERNAL_PREFIX, RUSTFS_INTERNAL_PREFIX};
        let mut source = FileInfo::default();
        mark_native_source(&mut source);
        assert!(native_source_protocol(&source).unwrap());
        assert!(
            !is_initial_native_source(&source).unwrap(),
            "existing and upgraded v1 heads remain ambiguous"
        );
        mark_initial_native_source(&mut source);
        assert!(is_initial_native_source(&source).unwrap());
        source
            .metadata
            .remove(&format!("{MINIO_INTERNAL_PREFIX}{NATIVE_SOURCE_PROTOCOL_SUFFIX}"));
        assert!(
            !is_initial_native_source(&source).unwrap(),
            "a single compatibility alias is not a fresh-origin proof"
        );
        mark_initial_native_source(&mut source);
        source.metadata.insert(
            format!("{RUSTFS_INTERNAL_PREFIX}{NATIVE_SOURCE_PROTOCOL_SUFFIX}"),
            NATIVE_SOURCE_PROTOCOL_VALUE.into(),
        );
        assert!(
            is_initial_native_source(&source).is_err(),
            "conflicting origins never authorize the fast path"
        );
        mark_initial_native_source(&mut source);
        let generation = SourceGeneration {
            epoch: 1,
            nonce: Uuid::new_v4(),
        };
        set_source_status(
            &mut source,
            &SourceStatus {
                generation,
                recovering: false,
                round: Some(Uuid::new_v4()),
                ready_sha256: Some([3; 32]),
            },
        )
        .unwrap();
        assert!(is_active_source(&source).unwrap(), "the restored fixture is an ordinary ACTIVE source");
        assert!(
            !is_initial_native_source(&source).unwrap(),
            "an atomically restored ACTIVE head must still probe prior targets"
        );
    }

    #[test]
    fn omitted_abort_fields_preserve_existing_inspection_encoding() {
        let inspection = MultipartSourceInspection {
            disk_id: Uuid::new_v4(),
            snapshot: None,
            original: None,
            recovery: None,
            negative_certificate: None,
            ready_certificate: None,
            terminal_certificate: Vec::new(),
            root_missing: false,
            abort_round: None,
            abort_certificate: None,
        };
        let json = serde_json::to_value(&inspection).unwrap();
        assert!(json.get("root_missing").is_none());
        assert!(json.get("abort_round").is_none());
        assert!(json.get("abort_certificate").is_none());
        let decoded: MultipartSourceInspection = serde_json::from_value(json).unwrap();
        assert!(!decoded.root_missing);
        assert!(decoded.abort_certificate.is_none());
    }
}
