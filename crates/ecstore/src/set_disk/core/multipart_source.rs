// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Exceptional MPU source recovery. Ordinary completion does not enter this
//! protocol: only an indeterminate source or a failed publication needs its
//! negative certificate and all-participant activation barrier.

use crate::disk::error::{DiskError, Result};
use crate::disk::multipart_source::bind_multipart_proof_snapshot;
use crate::disk::multipart_source::{
    MULTIPART_SOURCE_PROTOCOL_VERSION, MultipartAbortCertificate, MultipartAbortProof, MultipartAbortProofKind,
    MultipartAbortRound, MultipartAbortV2Certificate, MultipartAbortV2Proof, MultipartAbortV2ProofKind, MultipartCertificate,
    MultipartProofKind, MultipartPublicationResult, MultipartRecoveryRound, MultipartSourceInspection, MultipartSourceOperation,
    MultipartSourcePhase, MultipartSourceProof, MultipartSourceRequest, MultipartSourceResponse, MultipartSourceSnapshot,
    MultipartSourceV2Inspection, MultipartSourceV2Operation, MultipartSourceV2Request, MultipartSourceV2Response,
    ProofVerificationContext, PublicationIdentity, SourceGeneration, SourceGeometry, SourceLineage,
    multipart_metadata_read_quorum, native_source_protocol, recognized_native_source_controls,
};
use crate::disk::{DiskAPI, DiskStore};
use futures::future::join_all;
use std::sync::Arc;
use uuid::Uuid;

pub(in crate::set_disk) enum SourceRecovery {
    Missing,
    Active,
    Activated,
    Terminal,
}

#[derive(Clone, Debug)]
struct InspectedSlot {
    peer_supports_v2: bool,
    disk_id: Uuid,
    snapshot: Option<MultipartSourceSnapshot>,
    original: Option<bytes::Bytes>,
    recovery: Option<MultipartRecoveryRound>,
    negative_certificate: Option<MultipartCertificate>,
    ready_certificate: Option<MultipartCertificate>,
    terminal_certificate: Vec<MultipartSourceProof>,
    root_missing: bool,
    abort_round: Option<MultipartAbortRound>,
    abort_v1_certificate: Option<MultipartAbortCertificate>,
    abort_v2_certificate: Option<MultipartAbortV2Certificate>,
}
impl InspectedSlot {
    fn from_v1(inspection: MultipartSourceInspection) -> Self {
        Self {
            peer_supports_v2: false,
            disk_id: inspection.disk_id,
            snapshot: inspection.snapshot,
            original: inspection.original,
            recovery: inspection.recovery,
            negative_certificate: inspection.negative_certificate,
            ready_certificate: inspection.ready_certificate,
            terminal_certificate: inspection.terminal_certificate,
            root_missing: inspection.root_missing,
            abort_round: inspection.abort_round,
            abort_v1_certificate: inspection.abort_certificate,
            abort_v2_certificate: None,
        }
    }
    fn from_v2(inspection: MultipartSourceV2Inspection) -> Self {
        Self {
            peer_supports_v2: true,
            disk_id: inspection.disk_id,
            snapshot: inspection.snapshot,
            original: inspection.original,
            recovery: inspection.recovery,
            negative_certificate: inspection.negative_certificate,
            ready_certificate: inspection.ready_certificate,
            terminal_certificate: inspection.terminal_certificate,
            root_missing: inspection.root_missing,
            abort_round: inspection.abort_round,
            abort_v1_certificate: inspection.abort_v1_certificate,
            abort_v2_certificate: inspection.abort_v2_certificate,
        }
    }
    fn has_any_abort_certificate(&self) -> bool {
        self.abort_v1_certificate.is_some() || self.abort_v2_certificate.is_some()
    }
}

fn request(path: &str, operation: MultipartSourceOperation) -> MultipartSourceRequest {
    MultipartSourceRequest {
        protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
        path: path.to_owned(),
        operation,
    }
}

async fn recover_on_disk(
    disk: &DiskStore,
    request: MultipartSourceRequest,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> Result<MultipartSourceResponse> {
    match disk.as_ref() {
        crate::disk::Disk::Local(local) => {
            local
                .recover_multipart_source_with_namespace_owner(request, namespace_owner)
                .await
        }
        crate::disk::Disk::Remote(remote) => {
            let _namespace_owner = namespace_owner;
            remote.recover_multipart_source(request).await
        }
        #[cfg(feature = "dst")]
        crate::disk::Disk::Sim(sim) => {
            let _namespace_owner = namespace_owner;
            sim.recover_multipart_source(request).await
        }
    }
}

async fn recover_v2_on_disk(
    disk: &DiskStore,
    request: MultipartSourceV2Request,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> Result<MultipartSourceV2Response> {
    match disk.as_ref() {
        crate::disk::Disk::Local(local) => {
            local
                .recover_multipart_source_v2_with_namespace_owner(request, namespace_owner)
                .await
        }
        crate::disk::Disk::Remote(remote) => {
            let _namespace_owner = namespace_owner;
            remote.recover_multipart_source_v2(request).await
        }
        #[cfg(feature = "dst")]
        crate::disk::Disk::Sim(sim) => {
            let _namespace_owner = namespace_owner;
            sim.recover_multipart_source_v2(request).await
        }
    }
}

async fn inspect_slot_on_disk(
    disk: &DiskStore,
    path: &str,
    lineage: Option<SourceLineage>,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> Result<InspectedSlot> {
    let v2_request = MultipartSourceV2Request::new(
        path,
        MultipartSourceV2Operation::Inspect {
            lineage: lineage.clone(),
        },
    );
    // Fall back to the v1 `Inspect` only when the peer itself does not speak protocol v2.
    // An in-process disk always runs this binary's v2 engine, and a remote v2 peer answers
    // with `protocol_version = 2`; an `UnsupportedDisk` returned by either engine is a real
    // local refusal and must propagate rather than trigger a second (v1) inspection.
    let v2_outcome = match disk.as_ref() {
        crate::disk::Disk::Local(local) => {
            #[cfg(test)]
            let v1_only_peer = local.forces_v1_multipart_source_only();
            #[cfg(not(test))]
            let v1_only_peer = false;
            if v1_only_peer {
                None
            } else {
                Some(
                    local
                        .recover_multipart_source_v2_with_namespace_owner(v2_request, namespace_owner.clone())
                        .await?,
                )
            }
        }
        crate::disk::Disk::Remote(remote) => remote.recover_multipart_source_v2_negotiated(v2_request).await?,
        // The simulator implements only the v1 surface and models a v1-only peer.
        #[cfg(feature = "dst")]
        crate::disk::Disk::Sim(sim) => match sim.recover_multipart_source_v2(v2_request).await {
            Ok(response) => Some(response),
            Err(DiskError::UnsupportedDisk) => None,
            Err(err) => return Err(err),
        },
    };
    match v2_outcome {
        Some(MultipartSourceV2Response::Inspected(inspection)) => Ok(InspectedSlot::from_v2(*inspection)),
        Some(_) => Err(DiskError::FileCorrupt),
        None => {
            match recover_on_disk(disk, request(path, MultipartSourceOperation::Inspect { lineage }), namespace_owner).await? {
                MultipartSourceResponse::Inspected(inspection) => Ok(InspectedSlot::from_v1(inspection)),
                _ => Err(DiskError::FileCorrupt),
            }
        }
    }
}

async fn inspect_slots(
    disks: &[Option<DiskStore>],
    path: &str,
    namespace_owner: Option<&Arc<dyn Send + Sync>>,
) -> Vec<Result<InspectedSlot>> {
    join_all(disks.iter().map(|disk| async {
        let disk = disk.as_ref().ok_or(DiskError::DiskNotFound)?;
        inspect_slot_on_disk(disk, path, None, namespace_owner.cloned()).await
    }))
    .await
}

pub(in crate::set_disk) fn is_offline_or_unreachable_disk_error(err: &DiskError) -> bool {
    matches!(
        err,
        DiskError::DiskNotFound | DiskError::FaultyDisk | DiskError::FaultyRemoteDisk | DiskError::RemoteClientUnavailable(_)
    ) || crate::cluster::rpc::client::is_network_like_disk_error(err)
}

/// Called after a committed abort marker and the target read establish the outcome.
/// A disk that prepared the abort can still await physical cleanup after rejoin.
pub(in crate::set_disk) async fn verify_aborted_replay_sources(
    disks: &[Option<DiskStore>],
    scope: (&str, &str, &str),
    authority: &ProofVerificationContext,
    all_targets_readable: bool,
) -> Result<()> {
    let (bucket, object, path) = scope;
    bind_multipart_proof_snapshot(disks, authority)?;
    let inspections = inspect_slots(disks, path, None).await;
    let mut cohort_ids = None;
    for (index, (disk, inspected)) in disks.iter().zip(&inspections).enumerate() {
        if disk.is_none() {
            continue;
        }
        let slot = match inspected {
            Ok(slot) => slot,
            Err(DiskError::UnsupportedDisk) if all_targets_readable => continue,
            Err(DiskError::FileCorrupt) => return Err(DiskError::FileCorrupt),
            Err(err) if is_offline_or_unreachable_disk_error(err) => continue,
            Err(_) => return Err(DiskError::ErasureWriteQuorum),
        };
        let Some(snapshot) = slot.snapshot.as_ref() else {
            if slot.original.is_some() || slot.recovery.is_some() {
                return Err(DiskError::ErasureWriteQuorum);
            }
            continue;
        };
        if snapshot.lineage.bucket != bucket || snapshot.lineage.object != object || snapshot.lineage.path != path {
            return Err(DiskError::ErasureWriteQuorum);
        }
        if snapshot.phase == MultipartSourcePhase::Active {
            continue;
        }
        if snapshot.phase != MultipartSourcePhase::Aborting {
            return Err(DiskError::ErasureWriteQuorum);
        }
        let ids = match &cohort_ids {
            Some(ids) => ids,
            None => cohort_ids.insert(disk_ids(disks).await),
        };
        if !slot.has_any_abort_certificate() {
            let round = slot.abort_round.as_ref().ok_or(DiskError::ErasureWriteQuorum)?;
            round.validate()?;
            if ids[index] != Some(slot.disk_id)
                || snapshot.disk_id != slot.disk_id
                || snapshot.physical_slot != index
                || round.lineage != snapshot.lineage
                || round.generation != snapshot.generation
                || snapshot.head_sha256.is_some()
                || snapshot.capability_sha256.is_some()
            {
                return Err(DiskError::ErasureWriteQuorum);
            }
            // PrepareAbort fenced this source. The committed marker proves
            // that the abort succeeded on the set.
            continue;
        }
        let certificate =
            existing_abort_certificate(std::slice::from_ref(inspected), ids, authority)?.ok_or(DiskError::ErasureWriteQuorum)?;
        if certificate.round().lineage != snapshot.lineage
            || !matches!(
                classify_slot_for_abort_certificate(&certificate, index, slot, snapshot),
                SlotAbortClosureStatus::ClosedInRound
            )
        {
            return Err(DiskError::ErasureWriteQuorum);
        }
    }
    Ok(())
}

async fn disk_ids(disks: &[Option<DiskStore>]) -> Vec<Option<Uuid>> {
    join_all(disks.iter().map(|disk| async {
        match disk {
            Some(disk) => disk.get_disk_id().await.ok().flatten().filter(|id| !id.is_nil()),
            None => None,
        }
    }))
    .await
}

fn verify_slot(
    proof: &MultipartSourceProof,
    slot: usize,
    id: Option<Uuid>,
    lineage: &SourceLineage,
    authority: &ProofVerificationContext,
) -> Result<()> {
    proof.verify_with_authority(authority)?;
    if id != Some(proof.snapshot.disk_id) || proof.snapshot.physical_slot != slot || &proof.snapshot.lineage != lineage {
        return Err(DiskError::FileCorrupt);
    }
    Ok(())
}

fn verify_recovery_shape(proof: &MultipartSourceProof, kind: MultipartProofKind, round: &MultipartRecoveryRound) -> Result<()> {
    let phase = if kind == MultipartProofKind::Activated {
        MultipartSourcePhase::Active
    } else {
        MultipartSourcePhase::Recovering
    };
    if proof.kind != kind
        || proof.challenge != round.round
        || proof.recovery.as_ref() != Some(round)
        || proof.snapshot.generation != round.generation
        || proof.snapshot.phase != phase
        || proof.snapshot.head_sha256.is_none()
        || proof.snapshot.capability_sha256.is_some()
    {
        return Err(DiskError::FileCorrupt);
    }
    Ok(())
}

async fn inspect(
    disks: &[Option<DiskStore>],
    path: &str,
    namespace_owner: Option<&Arc<dyn Send + Sync>>,
) -> Vec<Option<InspectedSlot>> {
    inspect_slots(disks, path, namespace_owner)
        .await
        .into_iter()
        .map(Result::ok)
        .collect()
}

/// Fresh native seals revoke any old failed owner's authority before a replay
/// can acknowledge a target. A read-quorum or an earlier proof is insufficient.
pub(in crate::set_disk) async fn confirm_target(
    disks: &[Option<DiskStore>],
    publication: &PublicationIdentity,
    authority: &ProofVerificationContext,
) -> Result<()> {
    bind_multipart_proof_snapshot(disks, authority)?;
    let lineage = &publication.lineage;
    lineage.validate()?;
    if disks.len() != lineage.geometry.disks() {
        return Err(DiskError::FileCorrupt);
    }
    let ids = disk_ids(disks).await;
    let challenge = Uuid::new_v4();
    let proofs = join_all(disks.iter().enumerate().map(|(slot, disk)| {
        let expected_id = ids[slot];
        async move {
            let disk = disk.as_ref()?;
            let operation = MultipartSourceOperation::ConfirmTerminal {
                expected: None,
                publication: publication.clone(),
                challenge,
            };
            if let Ok(MultipartSourceResponse::TerminalConfirmed(proof)) =
                disk.recover_multipart_source(request(&lineage.path, operation)).await
            {
                // Verify complete evidence before reducing it to a slot identity.
                // Corrupt replies remain errors; only unavailable replies abstain.
                return Some((|| {
                    verify_slot(&proof, slot, expected_id, lineage, authority)?;
                    if proof.challenge != challenge
                        || proof.snapshot.publication.as_ref() != Some(publication)
                        || !matches!(proof.kind, MultipartProofKind::TerminalTarget | MultipartProofKind::RootMissingTerminal)
                    {
                        return Err(DiskError::FileCorrupt);
                    }
                    Ok(proof.snapshot.disk_id)
                })());
            }
            // A partial source delete can leave a real producer Aborting. Its
            // independent own anchor may still confirm this exact historical
            // target, without changing the source phase or restoring any rights.
            let inspected = match inspect_slot_on_disk(disk, &lineage.path, Some(lineage.clone()), None).await {
                Ok(inspected) => inspected,
                Err(_) => return None,
            };
            let expected = inspected.snapshot?;
            if expected.phase != MultipartSourcePhase::Aborting {
                return None;
            }
            if inspected.peer_supports_v2 {
                match disk
                    .recover_multipart_source_v2(MultipartSourceV2Request::new(
                        &lineage.path,
                        MultipartSourceV2Operation::ConfirmCleanupTarget {
                            expected,
                            publication: publication.clone(),
                            challenge,
                        },
                    ))
                    .await
                {
                    Ok(MultipartSourceV2Response::CleanupTargetConfirmed(proof)) => Some((|| {
                        abort_v2_slot(&proof, slot, expected_id, lineage, authority)?;
                        if proof.kind != MultipartAbortV2ProofKind::CleanupTarget
                            || proof.challenge != challenge
                            || proof.publication.as_ref() != Some(publication)
                        {
                            return Err(DiskError::FileCorrupt);
                        }
                        Ok(proof.snapshot.disk_id)
                    })()),
                    _ => None,
                }
            } else {
                match disk
                    .recover_multipart_source(request(
                        &lineage.path,
                        MultipartSourceOperation::ConfirmCleanupTarget {
                            expected,
                            publication: publication.clone(),
                            challenge,
                        },
                    ))
                    .await
                {
                    Ok(MultipartSourceResponse::CleanupTargetConfirmed(proof)) => Some((|| {
                        abort_slot(&proof, slot, expected_id, lineage, authority)?;
                        if proof.kind != MultipartAbortProofKind::CleanupTarget
                            || proof.challenge != challenge
                            || proof.publication.as_ref() != Some(publication)
                        {
                            return Err(DiskError::FileCorrupt);
                        }
                        Ok(proof.snapshot.disk_id)
                    })()),
                    _ => None,
                }
            }
        }
    }))
    .await;
    let mut confirmed = Vec::new();
    for proof in proofs.into_iter().flatten() {
        let disk_id = proof?;
        if confirmed.contains(&disk_id) {
            return Err(DiskError::FileCorrupt);
        }
        confirmed.push(disk_id);
    }
    if confirmed.len() < lineage.geometry.write_quorum() {
        return Err(DiskError::ErasureWriteQuorum);
    }
    Ok(())
}

/// Prove that a quorum-consumed upload remains terminal even after a later PUT
/// or DELETE removed the old target identity. This never acknowledges a body.
async fn seal_consumed(
    disks: &[Option<DiskStore>],
    ids: &[Option<Uuid>],
    inspections: &[Option<InspectedSlot>],
    publication: &PublicationIdentity,
    authority: &ProofVerificationContext,
) -> Result<bool> {
    let challenge = Uuid::new_v4();
    let proofs = join_all(disks.iter().zip(inspections).map(|(disk, inspection)| async {
        let disk = disk.as_ref()?;
        let snapshot = inspection.as_ref()?.snapshot.as_ref()?;
        if snapshot.publication.as_ref() != Some(publication)
            || !matches!(
                snapshot.phase,
                MultipartSourcePhase::ConsumedUnsealed
                    | MultipartSourcePhase::LocalTerminalSeal
                    | MultipartSourcePhase::GlobalTerminalCertified
            )
        {
            return None;
        }
        let operation = MultipartSourceOperation::SealConsumedTerminal {
            expected: snapshot.clone(),
            publication: publication.clone(),
            challenge,
        };
        match disk
            .recover_multipart_source(request(&publication.lineage.path, operation))
            .await
        {
            Ok(MultipartSourceResponse::TerminalConfirmed(proof)) => Some(proof),
            _ => None,
        }
    }))
    .await;
    let mut confirmed = Vec::new();
    for (slot, proof) in proofs.into_iter().enumerate() {
        let Some(proof) = proof else { continue };
        verify_slot(&proof, slot, ids[slot], &publication.lineage, authority)?;
        if proof.kind != MultipartProofKind::TerminalConsumed
            || proof.challenge != challenge
            || proof.snapshot.publication.as_ref() != Some(publication)
        {
            return Err(DiskError::FileCorrupt);
        }
        if confirmed.contains(&proof.snapshot.disk_id) {
            return Err(DiskError::FileCorrupt);
        }
        confirmed.push(proof.snapshot.disk_id);
    }
    Ok(confirmed.len() >= publication.lineage.geometry.write_quorum())
}

fn compatible_inspections(inspections: &[Option<InspectedSlot>], ids: &[Option<Uuid>], lineage: &SourceLineage) -> Result<()> {
    for (slot, inspection) in inspections.iter().enumerate() {
        if let Some(inspection) = inspection {
            if ids[slot] != Some(inspection.disk_id) {
                return Err(DiskError::FileCorrupt);
            }
            if let Some(snapshot) = &inspection.snapshot
                && (snapshot.physical_slot != slot || &snapshot.lineage != lineage)
            {
                return Err(DiskError::FileCorrupt);
            }
        }
    }
    Ok(())
}

/// Readonly cleanup metadata never grants publication or source-deletion rights.
pub(in crate::set_disk) struct CleanupSourceMetadata {
    pub metadata: Vec<rustfs_filemeta::FileInfo>,
    pub errors: Vec<Option<DiskError>>,
    pub certified_original: Option<rustfs_filemeta::FileInfo>,
    pub quorum_retired_original: Option<rustfs_filemeta::FileInfo>,
    pub inspection_error: Option<DiskError>,
}

/// Version-negotiated native abort certificate (v1 all-participant or v2 write-quorum).
#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::set_disk) enum NativeAbortCertificate {
    V1(MultipartAbortCertificate),
    V2(MultipartAbortV2Certificate),
}
impl NativeAbortCertificate {
    pub(in crate::set_disk) fn round(&self) -> &MultipartAbortRound {
        match self {
            Self::V1(cert) => &cert.round,
            Self::V2(cert) => &cert.round,
        }
    }
    pub(in crate::set_disk) fn disk_ids(&self) -> &[Uuid] {
        match self {
            Self::V1(cert) => &cert.disk_ids,
            Self::V2(cert) => &cert.disk_ids,
        }
    }
    #[cfg_attr(not(test), allow(dead_code))]
    pub(in crate::set_disk) fn proof_len(&self) -> usize {
        match self {
            Self::V1(cert) => cert.proofs.len(),
            Self::V2(cert) => cert.proofs.len(),
        }
    }
    pub(in crate::set_disk) fn digest(&self) -> Result<[u8; 32]> {
        match self {
            Self::V1(cert) => cert.digest(),
            Self::V2(cert) => cert.digest(),
        }
    }
    pub(in crate::set_disk) fn verify_with_authority(&self, authority: &ProofVerificationContext) -> Result<()> {
        match self {
            Self::V1(cert) => cert.verify_with_authority(authority),
            Self::V2(cert) => cert.verify_with_authority(authority),
        }
    }
    pub(in crate::set_disk) fn has_prepared_participant(&self, slot: usize, disk_id: Uuid) -> bool {
        match self {
            Self::V1(cert) => cert.has_prepared_participant(slot, disk_id),
            Self::V2(cert) => cert.has_prepared_participant(slot, disk_id),
        }
    }
    pub(in crate::set_disk) fn as_v1(&self) -> Option<&MultipartAbortCertificate> {
        match self {
            Self::V1(cert) => Some(cert),
            Self::V2(_) => None,
        }
    }
    pub(in crate::set_disk) fn as_v2(&self) -> Option<&MultipartAbortV2Certificate> {
        match self {
            Self::V1(_) => None,
            Self::V2(cert) => Some(cert),
        }
    }
}

/// A successful close is useful only to the guarded cleanup caller. Its owned
/// certificate must also be checked inside each actual delete executor.
pub(in crate::set_disk) enum SourceCleanupAuthority {
    Legacy,
    Native {
        certificate: Box<NativeAbortCertificate>,
        snapshots: Vec<Option<crate::disk::multipart_source::MultipartSourceSnapshot>>,
        confirmed_missing_slots: Vec<bool>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::set_disk) struct DeleteMultipartSourceOutcome {
    pub all_disks_clean: bool,
}

fn abort_slot(
    proof: &MultipartAbortProof,
    slot: usize,
    id: Option<Uuid>,
    lineage: &SourceLineage,
    authority: &ProofVerificationContext,
) -> Result<()> {
    proof.verify_with_authority(authority)?;
    if id != Some(proof.snapshot.disk_id)
        || proof.snapshot.physical_slot != slot
        || &proof.snapshot.lineage != lineage
        || proof.snapshot.phase != MultipartSourcePhase::Aborting
        || proof.snapshot.head_sha256.is_some()
        || proof.snapshot.capability_sha256.is_some()
    {
        return Err(DiskError::FileCorrupt);
    }
    Ok(())
}

fn abort_v2_slot(
    proof: &MultipartAbortV2Proof,
    slot: usize,
    id: Option<Uuid>,
    lineage: &SourceLineage,
    authority: &ProofVerificationContext,
) -> Result<()> {
    proof.verify_with_authority(authority)?;
    if id != Some(proof.snapshot.disk_id)
        || proof.snapshot.physical_slot != slot
        || &proof.snapshot.lineage != lineage
        || proof.snapshot.phase != MultipartSourcePhase::Aborting
        || proof.snapshot.head_sha256.is_some()
        || proof.snapshot.capability_sha256.is_some()
    {
        return Err(DiskError::FileCorrupt);
    }
    Ok(())
}

fn abort_v2_missing_slot(
    proof: &MultipartAbortV2Proof,
    slot: usize,
    id: Option<Uuid>,
    lineage: &SourceLineage,
    authority: &ProofVerificationContext,
) -> Result<()> {
    proof.verify_with_authority(authority)?;
    if id != Some(proof.snapshot.disk_id)
        || proof.snapshot.physical_slot != slot
        || &proof.snapshot.lineage != lineage
        || proof.snapshot.phase != MultipartSourcePhase::RootMissing
        || proof.snapshot.head_sha256.is_some()
        || proof.snapshot.capability_sha256.is_some()
        || proof.snapshot.publication.is_some()
    {
        return Err(DiskError::FileCorrupt);
    }
    Ok(())
}

pub(in crate::set_disk) fn abort_certificate_cohort(
    certificate: &NativeAbortCertificate,
    ids: &[Option<Uuid>],
    authority: &ProofVerificationContext,
) -> Result<()> {
    certificate.verify_with_authority(authority)?;
    let expected_ids = certificate.disk_ids();
    if ids.len() != expected_ids.len() {
        return Err(DiskError::FileCorrupt);
    }
    let mut matched = 0;
    for (actual, expected) in ids.iter().zip(expected_ids) {
        match actual {
            Some(actual) if actual != expected => return Err(DiskError::FileCorrupt),
            Some(_) => matched += 1,
            None => {}
        }
    }
    if matched < certificate.round().lineage.geometry.write_quorum() {
        return Err(DiskError::ErasureWriteQuorum);
    }
    Ok(())
}

fn cleanup_original(
    inspection: &InspectedSlot,
    slot: usize,
    id: Option<Uuid>,
    bucket: &str,
    object: &str,
    path: &str,
) -> Result<Option<rustfs_filemeta::FileInfo>> {
    if id != Some(inspection.disk_id) {
        return Err(DiskError::FileCorrupt);
    }
    let Some(snapshot) = inspection.snapshot.as_ref() else {
        if inspection.original.is_some()
            || inspection.recovery.is_some()
            || inspection.negative_certificate.is_some()
            || inspection.ready_certificate.is_some()
            || !inspection.terminal_certificate.is_empty()
            || inspection.has_any_abort_certificate()
            || inspection.abort_round.is_some()
        {
            return Err(DiskError::FileCorrupt);
        }
        return Ok(None);
    };
    if inspection.root_missing {
        return Err(DiskError::FileCorrupt);
    }
    snapshot.lineage.validate()?;
    if snapshot.disk_id != inspection.disk_id
        || snapshot.physical_slot != slot
        || snapshot.lineage.path != path
        || (!bucket.is_empty() && snapshot.lineage.bucket != bucket)
        || (!object.is_empty() && snapshot.lineage.object != object)
    {
        return Err(DiskError::FileCorrupt);
    }
    let raw = inspection.original.as_ref().ok_or(DiskError::FileCorrupt)?;
    let original = rustfs_filemeta::get_file_info(
        raw,
        crate::disk::RUSTFS_META_MULTIPART_BUCKET,
        path,
        "",
        rustfs_filemeta::FileInfoOpts {
            data: false,
            include_free_versions: false,
            include_part_checksums: true,
        },
    )
    .map_err(crate::disk::error::Error::other)?;
    let condition = crate::disk::multipart_source::capture_source_condition(
        &snapshot.lineage.bucket,
        &snapshot.lineage.object,
        path,
        &original,
        Uuid::new_v4(),
    )?;
    if rustfs_utils::http::get_consistent_str(&original.metadata, "multipart-bucket") != Some(snapshot.lineage.bucket.as_str())
        || rustfs_utils::http::get_consistent_str(&original.metadata, "multipart-object")
            != Some(snapshot.lineage.object.as_str())
        || condition.lineage != snapshot.lineage
        || original.erasure.distribution.get(slot) != Some(&original.erasure.index)
    {
        return Err(DiskError::FileCorrupt);
    }
    Ok(Some(original))
}

enum SlotAbortClosureStatus {
    ClosedInRound,
    ParticipantAdvancedEpoch,
    UnclosedStraggler,
    InvalidParticipant,
}

fn classify_slot_for_abort_certificate(
    certificate: &NativeAbortCertificate,
    slot: usize,
    inspection: &InspectedSlot,
    snapshot: &MultipartSourceSnapshot,
) -> SlotAbortClosureStatus {
    let round = certificate.round();
    if certificate.has_prepared_participant(slot, inspection.disk_id) {
        if snapshot.phase != MultipartSourcePhase::Aborting
            || snapshot.head_sha256.is_some()
            || snapshot.capability_sha256.is_some()
            || snapshot.generation.epoch < round.generation.epoch
            || (snapshot.generation.epoch == round.generation.epoch
                && (snapshot.generation != round.generation || inspection.abort_round.as_ref() != Some(round)))
        {
            SlotAbortClosureStatus::InvalidParticipant
        } else if snapshot.generation == round.generation {
            SlotAbortClosureStatus::ClosedInRound
        } else {
            SlotAbortClosureStatus::ParticipantAdvancedEpoch
        }
    } else {
        SlotAbortClosureStatus::UnclosedStraggler
    }
}

/// Single set-wide predicate determining whether an upload's surviving roots are
/// strictly below `data_blocks` and verified missing cohort roots reach `write_quorum`.
fn evaluate_quorum_retirement(
    inspections: &[Result<InspectedSlot>],
    ids: &[Option<Uuid>],
    expected_lineage: Option<&SourceLineage>,
    geometry: &SourceGeometry,
    require_all_slots_inspected: bool,
) -> Result<bool> {
    if inspections.len() != geometry.disks() || ids.len() != geometry.disks() {
        return Err(DiskError::FileCorrupt);
    }
    let mut surviving_snapshots = 0;
    let mut verified_missing = 0;
    let mut blocked = false;
    for (slot, inspected) in inspections.iter().enumerate() {
        match inspected {
            Ok(inspection) => {
                if ids[slot] != Some(inspection.disk_id) {
                    return Err(DiskError::FileCorrupt);
                }
                if inspection.root_missing && inspection.snapshot.is_none() {
                    verified_missing += 1;
                } else if let Some(snapshot) = inspection.snapshot.as_ref() {
                    if inspection.root_missing {
                        return Err(DiskError::FileCorrupt);
                    }
                    if snapshot.physical_slot != slot
                        || expected_lineage.is_some_and(|lineage| &snapshot.lineage != lineage)
                        || &snapshot.lineage.geometry != geometry
                    {
                        blocked = true;
                    } else {
                        surviving_snapshots += 1;
                    }
                } else {
                    blocked = true;
                }
            }
            Err(DiskError::FileCorrupt) => return Err(DiskError::FileCorrupt),
            Err(_) if require_all_slots_inspected => blocked = true,
            Err(DiskError::ConditionalDeleteConflict) => blocked = true,
            Err(_) => {}
        }
    }
    Ok(!blocked && geometry.is_quorum_retired(surviving_snapshots, verified_missing))
}

fn select_newer_abort_certificate(
    selected: &mut Option<NativeAbortCertificate>,
    candidate: NativeAbortCertificate,
    ids: &[Option<Uuid>],
    authority: &ProofVerificationContext,
) -> Result<()> {
    abort_certificate_cohort(&candidate, ids, authority)?;
    if let Some(current) = selected.as_ref() {
        if current.round().lineage != candidate.round().lineage {
            return Err(DiskError::FileCorrupt);
        }
        let current_key = (
            current.round().generation.epoch,
            current.round().round,
            u8::from(current.as_v1().is_some()),
        );
        let candidate_key = (
            candidate.round().generation.epoch,
            candidate.round().round,
            u8::from(candidate.as_v1().is_some()),
        );
        if current_key >= candidate_key {
            return Ok(());
        }
    }
    *selected = Some(candidate);
    Ok(())
}

fn existing_abort_certificate(
    inspections: &[Result<InspectedSlot>],
    ids: &[Option<Uuid>],
    authority: &ProofVerificationContext,
) -> Result<Option<NativeAbortCertificate>> {
    let mut selected: Option<NativeAbortCertificate> = None;
    for inspection in inspections {
        let Ok(inspection) = inspection else { continue };
        if let Some(v1) = inspection.abort_v1_certificate.as_ref() {
            select_newer_abort_certificate(&mut selected, NativeAbortCertificate::V1(v1.clone()), ids, authority)?;
        }
        if let Some(v2) = inspection.abort_v2_certificate.as_ref() {
            select_newer_abort_certificate(&mut selected, NativeAbortCertificate::V2(v2.clone()), ids, authority)?;
        }
    }
    Ok(selected)
}

/// Augment each physical slot with its independently validated native original.
/// A committed closure certificate or verified write-quorum absence can identify
/// a cold residual below read quorum; it is never returned as an ACTIVE source or an extra vote.
pub(in crate::set_disk) async fn cleanup_source_metadata(
    disks: &[Option<DiskStore>],
    scope: (&str, &str, &str),
    mut metadata: Vec<rustfs_filemeta::FileInfo>,
    mut errors: Vec<Option<DiskError>>,
    authority: &ProofVerificationContext,
) -> Result<CleanupSourceMetadata> {
    let (bucket, object, path) = scope;
    bind_multipart_proof_snapshot(disks, authority)?;
    let ids = disk_ids(disks).await;
    let inspections = inspect_slots(disks, path, None).await;
    let inspection_error = inspections.iter().find_map(|inspection| match inspection {
        Err(DiskError::UnsupportedDisk) | Ok(_) => None,
        Err(error) => Some(error.clone()),
    });
    if metadata.len() != disks.len() || errors.len() != disks.len() {
        return Err(DiskError::FileCorrupt);
    }
    let mut native = false;
    for (slot, info) in metadata.iter().enumerate() {
        if errors[slot].is_none() && recognized_native_source_controls(info)? {
            native = true;
        }
    }
    let mut originals = vec![None; disks.len()];
    for (slot, inspected) in inspections.iter().enumerate() {
        match inspected {
            Ok(inspection) => {
                if inspection
                    .snapshot
                    .as_ref()
                    .is_some_and(|snapshot| snapshot.state_sha256 != [0; 32])
                    || inspection.abort_round.is_some()
                    || inspection.has_any_abort_certificate()
                {
                    native = true;
                }
                if let Some(original) = cleanup_original(inspection, slot, ids[slot], bucket, object, path)? {
                    native |= recognized_native_source_controls(&original)?;
                    originals[slot] = Some(original);
                }
            }
            Err(DiskError::UnsupportedDisk) => {}
            Err(DiskError::FileCorrupt | DiskError::ConditionalDeleteConflict) => {
                // A recognized corrupt native source cannot be downgraded to a
                // copied legacy recovery marker in the same physical slot.
                native = true;
            }
            Err(_) => {}
        }
    }
    if !native {
        return Ok(CleanupSourceMetadata {
            metadata,
            errors,
            certified_original: None,
            quorum_retired_original: None,
            inspection_error,
        });
    }
    for (slot, original) in originals.iter_mut().enumerate() {
        if let Some(original) = original.take() {
            metadata[slot] = original;
            errors[slot] = None;
        } else {
            errors[slot] = Some(match &inspections[slot] {
                Err(error) => error.clone(),
                Ok(inspection) if inspection.root_missing && inspection.snapshot.is_none() => DiskError::FileNotFound,
                Ok(_) => DiskError::ErasureWriteQuorum,
            });
        }
    }
    let certificate = existing_abort_certificate(&inspections, &ids, authority)?;
    let certified_original = if let Some(certificate) = certificate {
        let mut original = None;
        let mut verified_slots = 0;
        let expected_ids = certificate.disk_ids();
        let expected_lineage = &certificate.round().lineage;
        for (slot, inspected) in inspections.iter().enumerate() {
            let inspection = match inspected {
                Ok(inspection) => inspection,
                Err(DiskError::FileCorrupt) => return Err(DiskError::FileCorrupt),
                Err(DiskError::ConditionalDeleteConflict) => return Err(DiskError::ErasureWriteQuorum),
                Err(_) => continue,
            };
            if ids[slot] != Some(inspection.disk_id) || expected_ids.get(slot) != Some(&inspection.disk_id) {
                return Err(DiskError::FileCorrupt);
            }
            if inspection.root_missing && inspection.snapshot.is_none() {
                verified_slots += 1;
                continue;
            }
            let snapshot = inspection.snapshot.as_ref().ok_or(DiskError::ErasureWriteQuorum)?;
            if &snapshot.lineage != expected_lineage {
                return Err(DiskError::FileCorrupt);
            }
            if matches!(
                classify_slot_for_abort_certificate(&certificate, slot, inspection, snapshot),
                SlotAbortClosureStatus::InvalidParticipant
            ) {
                return Err(DiskError::ErasureWriteQuorum);
            }
            verified_slots += 1;
            if original.is_none() && errors[slot].is_none() {
                original = Some(metadata[slot].clone());
            }
        }
        if verified_slots < expected_lineage.geometry.write_quorum() {
            return Err(DiskError::ErasureWriteQuorum);
        }
        original
    } else {
        None
    };
    let quorum_retired_original = if certified_original.is_none() {
        let first_slot = errors.iter().position(Option::is_none);
        if let Some(first_slot) = first_slot
            && let Some(first_lineage) = inspections[first_slot]
                .as_ref()
                .ok()
                .and_then(|inspection| inspection.snapshot.as_ref().map(|snapshot| &snapshot.lineage))
            && evaluate_quorum_retirement(&inspections, &ids, Some(first_lineage), &first_lineage.geometry, false)?
        {
            Some(metadata[first_slot].clone())
        } else {
            None
        }
    } else {
        None
    };
    Ok(CleanupSourceMetadata {
        metadata,
        errors,
        certified_original,
        quorum_retired_original,
        inspection_error,
    })
}

/// Disposition of a candidate upload directory during set-wide `ListMultipartUploads`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::set_disk) enum MultipartListingCandidateDisposition {
    ReadQuorumCandidate,
    QuorumRetiredNative,
    AbsentOrPostCompletion,
    CorruptBelowQuorum,
    InsufficientReadQuorum,
}

/// True when every healthy head is a native source of one valid `N`-disk geometry and the
/// replies satisfy `SourceGeometry::is_quorum_retired(healthy_heads, missing_metadata)`.
fn listing_heads_quorum_retired(
    drives_per_set: usize,
    metadata: &[rustfs_filemeta::FileInfo],
    errors: &[Option<DiskError>],
    healthy_heads: usize,
    missing_metadata: usize,
) -> bool {
    let mut geometry: Option<SourceGeometry> = None;
    for (fi, err) in metadata.iter().zip(errors) {
        if err.is_some() {
            continue;
        }
        if !recognized_native_source_controls(fi).unwrap_or(false) {
            return false;
        }
        let candidate = SourceGeometry::from_erasure(&fi.erasure);
        if candidate.validate().is_err()
            || candidate.disks() != drives_per_set
            || geometry.as_ref().is_some_and(|existing| existing != &candidate)
        {
            return false;
        }
        geometry = Some(candidate);
    }
    geometry.is_some_and(|geometry| geometry.is_quorum_retired(healthy_heads, missing_metadata))
}

/// Classify a candidate directory's metadata replies for `ListMultipartUploads`.
///
/// Read and absence decisions use the zero-size upload metadata quorum (`ceil(N / 2)`
/// when parity is enabled). A native upload with retirement proof from its own geometry
/// is omitted without synthesizing an upload ID. When replies prove neither readability
/// nor omission, the listing fails with a retryable read-quorum error. Stale cleanup,
/// Abort/Complete `NoSuchUpload`, and `DeleteBucket` require write-quorum retirement proof.
pub(in crate::set_disk) fn classify_multipart_listing_candidate(
    drives_per_set: usize,
    default_parity_count: usize,
    metadata: &[rustfs_filemeta::FileInfo],
    errors: &[Option<DiskError>],
    is_corrupt: impl Fn(&DiskError) -> bool,
) -> MultipartListingCandidateDisposition {
    let read_quorum = multipart_metadata_read_quorum(drives_per_set, default_parity_count);
    let healthy_heads = errors.iter().filter(|err| err.is_none()).count();
    if healthy_heads >= read_quorum {
        return MultipartListingCandidateDisposition::ReadQuorumCandidate;
    }
    let missing_metadata = errors
        .iter()
        .filter(|err| matches!(err, Some(DiskError::FileNotFound | DiskError::VolumeNotFound)))
        .count();
    if healthy_heads > 0 && listing_heads_quorum_retired(drives_per_set, metadata, errors, healthy_heads, missing_metadata) {
        return MultipartListingCandidateDisposition::QuorumRetiredNative;
    }
    if missing_metadata >= read_quorum {
        return MultipartListingCandidateDisposition::AbsentOrPostCompletion;
    }
    let corrupt_metadata = errors.iter().filter(|err| err.as_ref().is_some_and(&is_corrupt)).count();
    if corrupt_metadata > 0 && missing_metadata + corrupt_metadata >= read_quorum {
        return MultipartListingCandidateDisposition::CorruptBelowQuorum;
    }
    MultipartListingCandidateDisposition::InsufficientReadQuorum
}

/// A certified Abort residual is retired for `DeleteBucket` only under the shared write-quorum
/// predicate: its own valid geometry must span the `cohort_disks` cohort and the per-slot
/// metadata replies must satisfy `SourceGeometry::is_quorum_retired(surviving, verified_missing)`.
/// High-parity layouts (`parity_blocks > data_blocks`, e.g. `2+4`) therefore keep a residual
/// with `>= data_blocks` surviving roots even when `verified_missing >= write_quorum`.
pub(in crate::set_disk) fn certified_residual_quorum_retired(
    erasure: &rustfs_filemeta::ErasureInfo,
    cohort_disks: usize,
    errors: &[Option<DiskError>],
) -> bool {
    let surviving_snapshots = errors.iter().filter(|err| err.is_none()).count();
    let verified_missing = errors
        .iter()
        .filter(|err| matches!(err, Some(DiskError::FileNotFound)))
        .count();
    let geometry = SourceGeometry::from_erasure(erasure);
    geometry.validate().is_ok()
        && geometry.disks() == cohort_disks
        && geometry.is_quorum_retired(surviving_snapshots, verified_missing)
}

/// Determine whether a sub-read-quorum candidate directory observed during
/// `ensure_no_multipart_uploads` (`DeleteBucket`) is provably quorum-retired across all `N`
/// online cohort disks (or certified-aborted in another bucket).
pub(in crate::set_disk) async fn is_bucket_absence_candidate_retired(
    disks: &[Option<DiskStore>],
    bucket: &str,
    expected_sha_dir: &str,
    upload_path: &str,
    metadata: Vec<rustfs_filemeta::FileInfo>,
    errors: Vec<Option<DiskError>>,
    authority: &ProofVerificationContext,
) -> Result<bool> {
    if disks.is_empty() || disks.iter().any(Option::is_none) {
        return Ok(false);
    }
    let observed = cleanup_source_metadata(disks, ("", "", upload_path), metadata, errors, authority).await?;
    if observed.inspection_error.is_some() {
        return Ok(false);
    }
    let (original, is_quorum_deleted) = if let Some(original) = observed.quorum_retired_original {
        (original, true)
    } else if let Some(original) = observed.certified_original {
        let retired = certified_residual_quorum_retired(&original.erasure, disks.len(), &observed.errors);
        (original, retired)
    } else {
        return Ok(false);
    };
    let (Some(owner_bucket), Some(owner_object)) = (
        rustfs_utils::http::get_consistent_str(&original.metadata, "multipart-bucket"),
        rustfs_utils::http::get_consistent_str(&original.metadata, "multipart-object"),
    ) else {
        return Err(DiskError::FileCorrupt);
    };
    if owner_bucket.is_empty()
        || owner_object.is_empty()
        || crate::set_disk::SetDisks::get_multipart_sha_dir(owner_bucket, owner_object) != expected_sha_dir
    {
        return Err(DiskError::FileCorrupt);
    }
    if owner_bucket != bucket {
        return Ok(true);
    }
    Ok(is_quorum_deleted)
}

/// Genuine untagged legacy heads are upgraded under physical SourceRW CAS
/// before the new native publisher dispatches. Marked ordinary completion does
/// not enter this exceptional fanout.
pub(in crate::set_disk) async fn upgrade_legacy_source(
    disks: &[Option<DiskStore>],
    bucket: &str,
    object: &str,
    path: &str,
    authority: &ProofVerificationContext,
) -> Result<()> {
    bind_multipart_proof_snapshot(disks, authority)?;
    let ids = disk_ids(disks).await;
    let inspections = inspect_slots(disks, path, None).await;
    let mut lineage = None;
    for (slot, inspected) in inspections.iter().enumerate() {
        let inspection = inspected.as_ref().map_err(|_| DiskError::ErasureWriteQuorum)?;
        let original =
            cleanup_original(inspection, slot, ids[slot], bucket, object, path)?.ok_or(DiskError::ErasureWriteQuorum)?;
        let snapshot = inspection.snapshot.as_ref().ok_or(DiskError::ErasureWriteQuorum)?;
        if snapshot.phase != MultipartSourcePhase::Active
            || snapshot.generation.epoch != 0
            || snapshot.state_sha256 != [0; 32]
            || snapshot.head_sha256.is_none()
        {
            return Err(DiskError::ErasureWriteQuorum);
        }
        native_source_protocol(&original)?;
        if lineage.as_ref().is_some_and(|lineage| lineage != &snapshot.lineage) {
            return Err(DiskError::FileCorrupt);
        }
        lineage = Some(snapshot.lineage.clone());
    }
    let results = join_all(disks.iter().zip(&inspections).enumerate().map(|(slot, (disk, inspected))| {
        let id = ids[slot];
        async move {
            let disk = disk.as_ref().ok_or(DiskError::DiskNotFound)?;
            let expected = inspected
                .as_ref()
                .map_err(|_| DiskError::ErasureWriteQuorum)?
                .snapshot
                .clone()
                .ok_or(DiskError::ErasureWriteQuorum)?;
            match recover_on_disk(disk, request(path, MultipartSourceOperation::UpgradeLegacy { expected }), None).await? {
                MultipartSourceResponse::LegacyUpgraded(inspection) => {
                    let upgraded = InspectedSlot::from_v1(inspection);
                    let original =
                        cleanup_original(&upgraded, slot, id, bucket, object, path)?.ok_or(DiskError::ErasureWriteQuorum)?;
                    if !native_source_protocol(&original)? {
                        return Err(DiskError::FileCorrupt);
                    }
                    Ok(())
                }
                _ => Err(DiskError::FileCorrupt),
            }
        }
    }))
    .await;
    for result in results {
        result?;
    }
    Ok(())
}

async fn run_v1_abort_prepare_round(
    disks: &[Option<DiskStore>],
    inspections: &[Result<InspectedSlot>],
    ids: &[Option<Uuid>],
    cohort_disk_ids: &[Uuid],
    path: &str,
    round: MultipartAbortRound,
    authority: &ProofVerificationContext,
) -> Result<NativeAbortCertificate> {
    let prepared = join_all(disks.iter().zip(inspections).map(|(disk, inspected)| {
        let round = round.clone();
        async move {
            let inspection = inspected.as_ref().map_err(|_| DiskError::ErasureWriteQuorum)?;
            let disk = disk.as_ref().ok_or(DiskError::DiskNotFound)?;
            let expected = inspection.snapshot.clone().ok_or(DiskError::ErasureWriteQuorum)?;
            match recover_on_disk(disk, request(path, MultipartSourceOperation::PrepareAbort { expected, round }), None).await? {
                MultipartSourceResponse::AbortPrepared(proof) => Ok(proof),
                _ => Err(DiskError::FileCorrupt),
            }
        }
    }))
    .await;
    let mut proofs = Vec::with_capacity(disks.len());
    for (slot, result) in prepared.into_iter().enumerate() {
        let proof = match result {
            Ok(proof) => proof,
            Err(DiskError::FileCorrupt) => return Err(DiskError::FileCorrupt),
            Err(_) => return Err(DiskError::ErasureWriteQuorum),
        };
        abort_slot(&proof, slot, ids[slot], &round.lineage, authority)?;
        if proof.kind != MultipartAbortProofKind::Prepared
            || proof.round != round
            || proof.challenge != round.round
            || proof.snapshot.generation != round.generation
            || proof.certificate_sha256.is_some()
        {
            return Err(DiskError::FileCorrupt);
        }
        proofs.push(proof);
    }
    let complete = NativeAbortCertificate::V1(MultipartAbortCertificate {
        round,
        disk_ids: cohort_disk_ids.to_vec(),
        proofs,
    });
    abort_certificate_cohort(&complete, ids, authority)?;
    Ok(complete)
}

async fn run_v2_abort_prepare_round(
    disks: &[Option<DiskStore>],
    inspections: &[Result<InspectedSlot>],
    ids: &[Option<Uuid>],
    cohort_disk_ids: &[Uuid],
    path: &str,
    round: MultipartAbortRound,
    authority: &ProofVerificationContext,
) -> Result<NativeAbortCertificate> {
    let q = round.lineage.geometry.write_quorum();
    let prepared = join_all(disks.iter().zip(inspections).map(|(disk, inspected)| {
        let round = round.clone();
        async move {
            let Ok(inspection) = inspected else {
                return Ok(None);
            };
            if !inspection.peer_supports_v2 {
                return Ok(None);
            }
            let Some(disk) = disk.as_ref() else {
                return Ok(None);
            };
            let operation = if let Some(expected) = inspection.snapshot.clone() {
                MultipartSourceV2Operation::PrepareAbort { expected, round }
            } else if inspection.root_missing {
                MultipartSourceV2Operation::PrepareMissingAbort { round }
            } else {
                return Ok(None);
            };
            match recover_v2_on_disk(disk, MultipartSourceV2Request::new(path, operation), None).await {
                Ok(MultipartSourceV2Response::AbortPrepared(proof)) => Ok(Some(proof)),
                Ok(_) | Err(DiskError::FileCorrupt) => Err(DiskError::FileCorrupt),
                Err(_) => Ok(None),
            }
        }
    }))
    .await;
    let mut proofs = Vec::with_capacity(disks.len());
    let mut prepared_count = 0;
    for (slot, result) in prepared.into_iter().enumerate() {
        let Some(proof) = result? else { continue };
        match proof.kind {
            MultipartAbortV2ProofKind::Prepared => {
                abort_v2_slot(&proof, slot, ids[slot], &round.lineage, authority)?;
                prepared_count += 1;
            }
            MultipartAbortV2ProofKind::RootMissing => {
                abort_v2_missing_slot(&proof, slot, ids[slot], &round.lineage, authority)?;
            }
            _ => return Err(DiskError::FileCorrupt),
        }
        if proof.round != round
            || proof.challenge != round.round
            || proof.snapshot.generation != round.generation
            || proof.certificate_sha256.is_some()
        {
            return Err(DiskError::FileCorrupt);
        }
        proofs.push(proof);
    }
    if prepared_count == 0 || proofs.len() < q {
        return Err(DiskError::ErasureWriteQuorum);
    }
    let complete = NativeAbortCertificate::V2(MultipartAbortV2Certificate::new(round, cohort_disk_ids.to_vec(), proofs));
    abort_certificate_cohort(&complete, ids, authority)?;
    Ok(complete)
}

/// Close native participants at write quorum without touching target metadata or bytes.
/// Healthy all-participant rounds use `protocol_version = 1` (`abort-{0|1}.msgpack`) for
/// rolling-upgrade compatibility; degraded / missing-root rounds negotiate `protocol_version = 2`
/// (`abort-v2-{0|1}.msgpack`) without mutating v1 peers when write quorum cannot be met.
pub(in crate::set_disk) async fn prepare_source_cleanup(
    disks: &[Option<DiskStore>],
    cohort_disk_ids: &[Uuid],
    bucket: &str,
    object: &str,
    path: &str,
    require_native: bool,
    authority: &ProofVerificationContext,
) -> Result<SourceCleanupAuthority> {
    bind_multipart_proof_snapshot(disks, authority)?;
    if cohort_disk_ids.is_empty() || cohort_disk_ids.len() != disks.len() || cohort_disk_ids.iter().any(Uuid::is_nil) {
        return Err(DiskError::FileCorrupt);
    }
    let ids = disk_ids(disks).await;
    for (slot, actual) in ids.iter().enumerate() {
        if let Some(actual) = actual
            && *actual != cohort_disk_ids[slot]
        {
            return Err(DiskError::FileCorrupt);
        }
    }
    let mut inspections = inspect_slots(disks, path, None).await;
    let mut native = require_native;
    let mut conflict_seen = false;
    let mut unowned_dir_seen = false;
    let mut any_v2_cert_seen = false;
    for (slot, inspected) in inspections.iter().enumerate() {
        match inspected {
            Ok(inspection) => {
                if ids[slot] != Some(inspection.disk_id) || inspection.disk_id != cohort_disk_ids[slot] {
                    return Err(DiskError::FileCorrupt);
                }
                let original = cleanup_original(inspection, slot, ids[slot], bucket, object, path)?;
                any_v2_cert_seen |= inspection.abort_v2_certificate.is_some();
                native |= inspection
                    .snapshot
                    .as_ref()
                    .is_some_and(|snapshot| snapshot.state_sha256 != [0; 32])
                    || inspection.abort_round.is_some()
                    || inspection.has_any_abort_certificate();
                if let Some(original) = original {
                    native |= recognized_native_source_controls(&original)?;
                }
                if !inspection.root_missing && inspection.snapshot.is_none() {
                    unowned_dir_seen = true;
                }
            }
            Err(DiskError::FileCorrupt) => return Err(DiskError::FileCorrupt),
            Err(DiskError::ConditionalDeleteConflict) => {
                native = true;
                conflict_seen = true;
            }
            Err(_) => {}
        }
    }
    if !native {
        return Ok(SourceCleanupAuthority::Legacy);
    }
    if conflict_seen || unowned_dir_seen {
        return Err(DiskError::ErasureWriteQuorum);
    }
    let mut certificate = existing_abort_certificate(&inspections, &ids, authority)?;
    if let Some(existing) = &certificate {
        if existing.disk_ids() != cohort_disk_ids {
            return Err(DiskError::FileCorrupt);
        }
        let mut needs_new_round = false;
        for (slot, inspected) in inspections.iter().enumerate() {
            let Ok(inspection) = inspected else { continue };
            let Some(snapshot) = inspection.snapshot.as_ref() else { continue };
            if snapshot.lineage != existing.round().lineage {
                return Err(DiskError::FileCorrupt);
            }
            match classify_slot_for_abort_certificate(existing, slot, inspection, snapshot) {
                SlotAbortClosureStatus::ClosedInRound => {
                    if existing.as_v2().is_some() && !inspection.peer_supports_v2 {
                        needs_new_round = true;
                    }
                }
                SlotAbortClosureStatus::ParticipantAdvancedEpoch | SlotAbortClosureStatus::UnclosedStraggler => {
                    needs_new_round = true;
                }
                SlotAbortClosureStatus::InvalidParticipant => {
                    return Err(DiskError::ErasureWriteQuorum);
                }
            }
        }
        if needs_new_round {
            certificate = None;
        }
    }
    if certificate.is_none() {
        let mut lineage: Option<SourceLineage> = None;
        let mut epoch = 0;
        let mut snapshot_slots = 0;
        let mut v2_snapshot_slots = 0;
        let mut v2_eligible_slots = 0;
        let mut all_missing = true;
        for inspected in &inspections {
            let Ok(inspection) = inspected else {
                all_missing = false;
                continue;
            };
            if let Some(snapshot) = &inspection.snapshot {
                all_missing = false;
                if lineage.as_ref().is_some_and(|current| current != &snapshot.lineage) {
                    return Err(DiskError::FileCorrupt);
                }
                epoch = epoch.max(snapshot.generation.epoch);
                lineage = Some(snapshot.lineage.clone());
                snapshot_slots += 1;
                if inspection.peer_supports_v2 {
                    v2_snapshot_slots += 1;
                    v2_eligible_slots += 1;
                }
            } else if inspection.root_missing {
                if inspection.peer_supports_v2 {
                    v2_eligible_slots += 1;
                }
            } else {
                all_missing = false;
            }
        }
        if snapshot_slots == 0 {
            return if all_missing {
                Err(DiskError::FileNotFound)
            } else {
                Err(DiskError::ErasureWriteQuorum)
            };
        }
        let lineage = lineage.ok_or(DiskError::ErasureWriteQuorum)?;
        if lineage.geometry.disks() != disks.len() {
            return Err(DiskError::FileCorrupt);
        }
        let q = lineage.geometry.write_quorum();
        let use_v1_all_participants = snapshot_slots == disks.len() && !any_v2_cert_seen;
        if !use_v1_all_participants && (v2_snapshot_slots == 0 || v2_eligible_slots < q) {
            // Fail closed before dispatching PrepareAbort so v1 peers in a mixed
            // sub-quorum cluster never retire `xl.meta` or create `.mpu-source-state`.
            return Err(DiskError::ErasureWriteQuorum);
        }
        let round = MultipartAbortRound {
            lineage,
            generation: SourceGeneration {
                epoch: epoch.checked_add(1).ok_or(DiskError::FileCorrupt)?,
                nonce: Uuid::new_v4(),
            },
            round: Uuid::new_v4(),
        };
        round.validate()?;
        let complete = if use_v1_all_participants {
            run_v1_abort_prepare_round(disks, &inspections, &ids, cohort_disk_ids, path, round, authority).await?
        } else {
            run_v2_abort_prepare_round(disks, &inspections, &ids, cohort_disk_ids, path, round, authority).await?
        };
        certificate = Some(complete);
        inspections = inspect_slots(disks, path, None).await;
    }
    let certificate = certificate.ok_or(DiskError::ErasureWriteQuorum)?;
    let q = certificate.round().lineage.geometry.write_quorum();
    let digest = certificate.digest()?;
    let mut present = 0;
    let mut missing_roots = 0;
    let mut confirmed_missing_slots = vec![false; disks.len()];
    for (slot, inspected) in inspections.iter().enumerate() {
        let inspection = match inspected {
            Ok(inspection) => inspection,
            Err(DiskError::FileCorrupt) => return Err(DiskError::FileCorrupt),
            Err(DiskError::ConditionalDeleteConflict) => return Err(DiskError::ErasureWriteQuorum),
            Err(_) => continue,
        };
        if ids[slot] != Some(inspection.disk_id) || inspection.disk_id != cohort_disk_ids[slot] {
            return Err(DiskError::FileCorrupt);
        }
        if inspection.root_missing && inspection.snapshot.is_none() {
            missing_roots += 1;
            confirmed_missing_slots[slot] = true;
            continue;
        }
        let snapshot = inspection.snapshot.as_ref().ok_or(DiskError::ErasureWriteQuorum)?;
        if snapshot.lineage != certificate.round().lineage {
            return Err(DiskError::FileCorrupt);
        }
        match classify_slot_for_abort_certificate(&certificate, slot, inspection, snapshot) {
            SlotAbortClosureStatus::ClosedInRound => present += 1,
            SlotAbortClosureStatus::InvalidParticipant | SlotAbortClosureStatus::ParticipantAdvancedEpoch => {
                return Err(DiskError::ErasureWriteQuorum);
            }
            SlotAbortClosureStatus::UnclosedStraggler => {}
        }
    }
    if present == 0 {
        return if missing_roots >= q {
            Err(DiskError::FileNotFound)
        } else {
            Err(DiskError::ErasureWriteQuorum)
        };
    }
    if present + missing_roots < q {
        return Err(DiskError::ErasureWriteQuorum);
    }
    let committed = join_all(disks.iter().zip(&inspections).enumerate().map(|(slot, (disk, inspected))| {
        let certificate = certificate.clone();
        let expected_id = ids[slot];
        async move {
            let Ok(inspection) = inspected else {
                return Ok(None);
            };
            if inspection.root_missing && inspection.snapshot.is_none() {
                return Ok(None);
            }
            if !certificate.has_prepared_participant(slot, inspection.disk_id) {
                return Ok(None);
            }
            let Some(disk) = disk.as_ref() else {
                return Ok(None);
            };
            let peer_supports_v2 = inspection.peer_supports_v2;
            let expected = inspection.snapshot.clone().ok_or(DiskError::ErasureWriteQuorum)?;
            match certificate {
                NativeAbortCertificate::V1(v1) => {
                    match recover_on_disk(
                        disk,
                        request(
                            path,
                            MultipartSourceOperation::CommitAbort {
                                expected,
                                certificate: v1,
                            },
                        ),
                        None,
                    )
                    .await
                    {
                        Ok(MultipartSourceResponse::AbortCommitted(proof)) => {
                            abort_slot(&proof, slot, expected_id, &proof.round.lineage, authority)?;
                            if proof.kind != MultipartAbortProofKind::Committed || proof.certificate_sha256 != Some(digest) {
                                return Err(DiskError::FileCorrupt);
                            }
                            Ok(Some((proof.round, proof.challenge, proof.snapshot, peer_supports_v2)))
                        }
                        Ok(_) | Err(DiskError::FileCorrupt) => Err(DiskError::FileCorrupt),
                        Err(_) => Ok(None),
                    }
                }
                NativeAbortCertificate::V2(v2) => {
                    match recover_v2_on_disk(
                        disk,
                        MultipartSourceV2Request::new(
                            path,
                            MultipartSourceV2Operation::CommitAbort {
                                expected,
                                certificate: v2,
                            },
                        ),
                        None,
                    )
                    .await
                    {
                        Ok(MultipartSourceV2Response::AbortCommitted(proof)) => {
                            abort_v2_slot(&proof, slot, expected_id, &proof.round.lineage, authority)?;
                            if proof.kind != MultipartAbortV2ProofKind::Committed || proof.certificate_sha256 != Some(digest) {
                                return Err(DiskError::FileCorrupt);
                            }
                            Ok(Some((proof.round, proof.challenge, proof.snapshot, peer_supports_v2)))
                        }
                        Ok(_) | Err(DiskError::FileCorrupt) => Err(DiskError::FileCorrupt),
                        Err(_) => Ok(None),
                    }
                }
            }
        }
    }))
    .await;
    let mut snapshots = Vec::with_capacity(disks.len());
    let mut committed_count = 0;
    let mut v2_committed_count = 0;
    for result in committed {
        let Some((proof_round, proof_challenge, snapshot, peer_supports_v2)) = result? else {
            snapshots.push(None);
            continue;
        };
        if &proof_round != certificate.round() || proof_challenge != certificate.round().round {
            return Err(DiskError::FileCorrupt);
        }
        committed_count += 1;
        if peer_supports_v2 {
            v2_committed_count += 1;
        }
        snapshots.push(Some(snapshot));
    }
    // A healthy all-participant v1 round may lose a peer between `PrepareAbort` and
    // `CommitAbort`. Its uncommitted `Aborting` straggler is later closed by a v2 epoch+1
    // round (`Prepared` + `RootMissing` proofs), so write-quorum commits suffice whenever at
    // least `write_quorum` v2-capable cohort slots committed. Mixed sets with fewer v2 peers
    // cannot run that recovery round and still require every participant to commit.
    let required_commits = if certificate.as_v1().is_some() && missing_roots == 0 && v2_committed_count < q {
        disks.len()
    } else {
        q.saturating_sub(missing_roots)
    };
    if committed_count == 0 || committed_count < required_commits {
        return Err(DiskError::ErasureWriteQuorum);
    }
    Ok(SourceCleanupAuthority::Native {
        certificate: Box::new(certificate),
        snapshots,
        confirmed_missing_slots,
    })
}

pub(in crate::set_disk) async fn delete_closed_source(
    disks: &[Option<DiskStore>],
    path: &str,
    certificate: &NativeAbortCertificate,
    snapshots: Vec<Option<crate::disk::multipart_source::MultipartSourceSnapshot>>,
    confirmed_missing_slots: &[bool],
    authority: &ProofVerificationContext,
    quorum: usize,
) -> Result<DeleteMultipartSourceOutcome> {
    let q = certificate.round().lineage.geometry.write_quorum().max(quorum);
    let ids = disk_ids(disks).await;
    abort_certificate_cohort(certificate, &ids, authority)?;
    if snapshots.len() != disks.len() || confirmed_missing_slots.len() != disks.len() {
        return Err(DiskError::FileCorrupt);
    }
    let digest = certificate.digest()?;
    let deleted = join_all(disks.iter().zip(snapshots).enumerate().map(|(slot, (disk, expected))| {
        let certificate = certificate.clone();
        let expected_id = ids[slot];
        async move {
            let Some(expected) = expected else {
                return Ok(None);
            };
            let disk = disk.as_ref().ok_or(DiskError::DiskNotFound)?;
            match certificate {
                NativeAbortCertificate::V1(v1) => {
                    match recover_on_disk(
                        disk,
                        request(
                            path,
                            MultipartSourceOperation::DeleteAborted {
                                expected,
                                certificate: v1,
                            },
                        ),
                        None,
                    )
                    .await?
                    {
                        MultipartSourceResponse::AbortDeleted(proof) => {
                            abort_slot(&proof, slot, expected_id, &proof.round.lineage, authority)?;
                            if proof.kind != MultipartAbortProofKind::Deleted || proof.certificate_sha256 != Some(digest) {
                                return Err(DiskError::FileCorrupt);
                            }
                            Ok(Some((proof.round, proof.challenge)))
                        }
                        _ => Err(DiskError::FileCorrupt),
                    }
                }
                NativeAbortCertificate::V2(v2) => {
                    match recover_v2_on_disk(
                        disk,
                        MultipartSourceV2Request::new(
                            path,
                            MultipartSourceV2Operation::DeleteAborted {
                                expected,
                                certificate: v2,
                            },
                        ),
                        None,
                    )
                    .await?
                    {
                        MultipartSourceV2Response::AbortDeleted(proof) => {
                            abort_v2_slot(&proof, slot, expected_id, &proof.round.lineage, authority)?;
                            if proof.kind != MultipartAbortV2ProofKind::Deleted || proof.certificate_sha256 != Some(digest) {
                                return Err(DiskError::FileCorrupt);
                            }
                            Ok(Some((proof.round, proof.challenge)))
                        }
                        _ => Err(DiskError::FileCorrupt),
                    }
                }
            }
        }
    }))
    .await;
    let mut count = 0;
    let mut failed = false;
    let mut deleted_slots = vec![false; disks.len()];
    for (slot, result) in deleted.into_iter().enumerate() {
        match result {
            Ok(Some((proof_round, proof_challenge))) => {
                if &proof_round != certificate.round() || proof_challenge != certificate.round().round {
                    return Err(DiskError::FileCorrupt);
                }
                deleted_slots[slot] = true;
                count += 1;
            }
            Ok(None) => {}
            Err(DiskError::FileCorrupt) => return Err(DiskError::FileCorrupt),
            Err(_) => failed = true,
        }
    }
    if count >= q {
        let all_disks_clean =
            !disks.is_empty() && (0..disks.len()).all(|slot| deleted_slots[slot] || confirmed_missing_slots[slot]);
        return Ok(DeleteMultipartSourceOutcome { all_disks_clean });
    }
    if !failed || count > 0 {
        let after = inspect_slots(disks, path, None).await;
        let expected_ids = certificate.disk_ids();
        let mut absent = 0;
        let mut absent_slots = vec![false; disks.len()];
        for (slot, inspected) in after.iter().enumerate() {
            match inspected {
                Ok(inspection) => {
                    if ids[slot] != Some(inspection.disk_id) || expected_ids.get(slot) != Some(&inspection.disk_id) {
                        return Err(DiskError::FileCorrupt);
                    }
                    if inspection.root_missing && inspection.snapshot.is_none() {
                        absent += 1;
                        absent_slots[slot] = true;
                    }
                }
                Err(DiskError::FileCorrupt) => return Err(DiskError::FileCorrupt),
                Err(_) => {}
            }
        }
        if absent >= q {
            let all_disks_clean = !disks.is_empty() && (0..disks.len()).all(|slot| deleted_slots[slot] || absent_slots[slot]);
            return Ok(DeleteMultipartSourceOutcome { all_disks_clean });
        }
    }
    Err(DiskError::ErasureWriteQuorum)
}

/// Capabilities enter only from the original failed publication owner. Cold
/// recovery passes `None`; inspection can never recreate an Undo capability.
pub(in crate::set_disk) async fn recover_source(
    disks: &[Option<DiskStore>],
    fallback_geometry: &SourceGeometry,
    scope: (&str, &str, &str),
    owned: Option<Vec<Option<MultipartPublicationResult>>>,
    authority: &ProofVerificationContext,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> Result<SourceRecovery> {
    recover_source_bound(disks, fallback_geometry, scope, owned, authority, namespace_owner, None).await
}

/// Only the original authenticated Admin receipt can supply this binding.
/// A ready certificate is sufficient to identify temporarily offline members,
/// never to fabricate a restoration or an activation vote.
pub(in crate::set_disk) struct AdminSourceBinding<'a> {
    pub ids: &'a [Uuid],
    pub attempt: Uuid,
    pub digest: [u8; 32],
}

pub(in crate::set_disk) async fn recover_admin_source(
    disks: &[Option<DiskStore>],
    geometry: &SourceGeometry,
    scope: (&str, &str, &str),
    authority: &ProofVerificationContext,
    binding: AdminSourceBinding<'_>,
) -> Result<SourceRecovery> {
    recover_source_bound(disks, geometry, scope, None, authority, None, Some(binding)).await
}

async fn recover_source_bound(
    disks: &[Option<DiskStore>],
    fallback_geometry: &SourceGeometry,
    scope: (&str, &str, &str),
    mut owned: Option<Vec<Option<MultipartPublicationResult>>>,
    authority: &ProofVerificationContext,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
    binding: Option<AdminSourceBinding<'_>>,
) -> Result<SourceRecovery> {
    let (bucket, object, path) = scope;
    bind_multipart_proof_snapshot(disks, authority)?;
    fallback_geometry.validate()?;
    if fallback_geometry.disks() != disks.len() {
        return Err(DiskError::FileCorrupt);
    }
    let ids = disk_ids(disks).await;
    let raw_inspections = inspect_slots(disks, path, namespace_owner.as_ref()).await;
    for inspected in &raw_inspections {
        if let Err(DiskError::FileCorrupt) = inspected {
            return Err(DiskError::FileCorrupt);
        }
    }
    if raw_inspections.iter().any(|inspected| {
        inspected.as_ref().is_ok_and(|inspection| {
            inspection
                .snapshot
                .as_ref()
                .is_some_and(|snapshot| snapshot.phase == MultipartSourcePhase::Aborting)
                || inspection.abort_round.is_some()
                || inspection.has_any_abort_certificate()
        })
    }) {
        return Err(DiskError::ErasureWriteQuorum);
    }
    let lineage = raw_inspections
        .iter()
        .filter_map(|inspected| inspected.as_ref().ok())
        .filter_map(|inspection| inspection.snapshot.as_ref())
        .map(|snapshot| &snapshot.lineage)
        .next()
        .or_else(|| {
            owned
                .as_ref()
                .and_then(|owned| owned.iter().flatten().next().map(|result| &result.publication.lineage))
        })
        .cloned();
    let Some(lineage) = lineage else {
        if owned.is_none() && evaluate_quorum_retirement(&raw_inspections, &ids, None, fallback_geometry, true)? {
            return Ok(SourceRecovery::Missing);
        }
        return Err(DiskError::ErasureWriteQuorum);
    };
    lineage.validate()?;
    if lineage.bucket != bucket || lineage.object != object || lineage.path != path || lineage.geometry.disks() != disks.len() {
        return Err(DiskError::FileCorrupt);
    }
    let mut inspections: Vec<Option<InspectedSlot>> = raw_inspections.iter().map(|res| res.as_ref().ok().cloned()).collect();
    compatible_inspections(&inspections, &ids, &lineage)?;
    if let Some(expected) = &binding
        && (expected.attempt.is_nil()
            || expected.digest != lineage.digest()?
            || &lineage.geometry != fallback_geometry
            || expected.ids.len() != ids.len()
            || ids
                .iter()
                .zip(expected.ids)
                .any(|(actual, expected)| actual.is_some_and(|id| id != *expected))
            || inspections.iter().flatten().any(|item| {
                item.snapshot
                    .as_ref()
                    .and_then(|s| s.publication.as_ref())
                    .is_some_and(|p| p.attempt != expected.attempt)
                    || item
                        .recovery
                        .as_ref()
                        .is_some_and(|round| round.old_attempt != expected.attempt)
            }))
    {
        return Err(DiskError::ConditionalDeleteConflict);
    }
    let q = lineage.geometry.write_quorum();
    let h = lineage.geometry.negative_quorum();
    if owned.is_none() {
        let mut publications = Vec::new();
        for publication in inspections
            .iter()
            .flatten()
            .filter_map(|inspection| inspection.snapshot.as_ref())
            .filter_map(|snapshot| snapshot.publication.as_ref())
        {
            if !publications.contains(publication) {
                publications.push(publication.clone());
            }
        }
        for publication in publications {
            let copies = inspections
                .iter()
                .flatten()
                .filter_map(|inspection| inspection.snapshot.as_ref())
                .filter(|snapshot| {
                    snapshot.publication.as_ref() == Some(&publication)
                        && matches!(
                            snapshot.phase,
                            MultipartSourcePhase::ConsumedUnsealed
                                | MultipartSourcePhase::LocalTerminalSeal
                                | MultipartSourcePhase::GlobalTerminalCertified
                        )
                })
                .count();
            if copies >= q && seal_consumed(disks, &ids, &inspections, &publication, authority).await? {
                return Ok(SourceRecovery::Terminal);
            }
        }
        if evaluate_quorum_retirement(&raw_inspections, &ids, Some(&lineage), &lineage.geometry, true)? {
            return Ok(SourceRecovery::Missing);
        }
    }
    let active = inspections
        .iter()
        .flatten()
        .filter_map(|inspection| inspection.snapshot.as_ref())
        .filter(|snapshot| snapshot.phase == MultipartSourcePhase::Active)
        .collect::<Vec<_>>();
    if owned.is_none() && active.len() >= q && active.iter().all(|snapshot| snapshot.generation == active[0].generation) {
        return Ok(SourceRecovery::Active);
    }
    let snapshots = inspections
        .iter()
        .flatten()
        .filter_map(|inspection| inspection.snapshot.as_ref())
        .collect::<Vec<_>>();
    let generations = snapshots.iter().map(|snapshot| snapshot.generation).chain(
        owned
            .iter()
            .flat_map(|results| results.iter().flatten())
            .map(|result| result.publication.source_generation),
    );
    let generation = generations
        .clone()
        .max_by_key(|generation| generation.epoch)
        .ok_or(DiskError::ErasureWriteQuorum)?;
    if generations
        .filter(|candidate| candidate.epoch == generation.epoch)
        .any(|candidate| candidate != generation)
    {
        return Err(DiskError::ErasureWriteQuorum);
    }
    // A ready round is reusable only until its activated generation publishes
    // again. Its immutable certificate can remain on an unactivated participant
    // after another participant has consumed the new head. Resuming that stale
    // round would never recover a second crash: claim the current generation
    // into a fresh round instead, without combining historical publications.
    let generation_published = snapshots
        .iter()
        .filter_map(|snapshot| snapshot.publication.as_ref())
        .any(|publication| publication.source_generation == generation)
        || owned
            .iter()
            .flat_map(|results| results.iter().flatten())
            .any(|result| result.publication.source_generation == generation);
    let mut rounds = inspections
        .iter()
        .flatten()
        .filter_map(|inspection| inspection.recovery.as_ref())
        .filter(|round| round.generation == generation && !generation_published);
    let existing_round = rounds.next().cloned();
    if rounds.any(|round| Some(round) != existing_round.as_ref()) {
        return Err(DiskError::ErasureWriteQuorum);
    }
    let round = if let Some(round) = existing_round {
        round
    } else {
        let old_attempt = snapshots
            .iter()
            .filter_map(|snapshot| snapshot.publication.as_ref())
            .filter(|publication| publication.source_generation == generation)
            .map(|publication| publication.attempt)
            .next()
            .or_else(|| {
                owned
                    .iter()
                    .flat_map(|results| results.iter().flatten())
                    .find(|result| result.publication.source_generation == generation)
                    .map(|result| result.publication.attempt)
            })
            .ok_or(DiskError::ErasureWriteQuorum)?;
        MultipartRecoveryRound {
            lineage: lineage.clone(),
            from_generation: generation,
            old_attempt,
            generation: SourceGeneration {
                epoch: generation.epoch.checked_add(1).ok_or(DiskError::FileCorrupt)?,
                nonce: Uuid::new_v4(),
            },
            round: Uuid::new_v4(),
        }
    };
    if round.lineage != lineage {
        return Err(DiskError::FileCorrupt);
    }
    if inspections
        .iter()
        .flatten()
        .filter_map(|inspection| inspection.snapshot.as_ref())
        .filter_map(|snapshot| snapshot.publication.as_ref())
        .any(|publication| publication.source_generation == round.from_generation && publication.attempt != round.old_attempt)
    {
        // Disjoint old attempts are not one negative certificate.
        return Err(DiskError::ErasureWriteQuorum);
    }
    if let Some(expected) = &binding
        && let Some(ready) = inspections
            .iter()
            .flatten()
            .filter_map(|inspection| inspection.ready_certificate.as_ref())
            .find(|certificate| certificate.round == round)
    {
        // The full original membership signed this exact round. Require
        // a fresh Q of Activated responses, without requiring all N online.
        if ready.disk_ids.as_slice() != expected.ids || round.old_attempt != expected.attempt {
            return Err(DiskError::ConditionalDeleteConflict);
        }
        ready.verify_with_authority(authority, MultipartProofKind::Restored, disks.len())?;
        return activate_ready_source(disks, &ids, ready, authority, namespace_owner.as_ref()).await;
    }
    let fixed_ids = ids.iter().copied().collect::<Option<Vec<_>>>();
    let mut claims = Vec::new();
    for inspection in inspections.iter().flatten() {
        if let Some(certificate) = &inspection.negative_certificate
            && certificate.round == round
            && Some(&certificate.disk_ids) == fixed_ids.as_ref()
        {
            certificate.verify_with_authority(authority, MultipartProofKind::Claimed, h)?;
            claims = certificate.proofs.clone();
            break;
        }
    }
    if claims.len() < h {
        let mut capabilities = owned.take().unwrap_or_else(|| (0..disks.len()).map(|_| None).collect());
        if capabilities.len() != disks.len() {
            return Err(DiskError::FileCorrupt);
        }
        let results = join_all(disks.iter().zip(&inspections).enumerate().map(|(slot, (disk, inspection))| {
            let capability = capabilities[slot].take();
            let round = &round;
            let namespace_owner = namespace_owner.as_ref();
            async move {
                let disk = disk.as_ref()?;
                let operation = if let Some(result) = capability {
                    if result.verify_with_authority(authority).is_err() || result.publication.attempt != round.old_attempt {
                        return None;
                    }
                    // The original ACK supplies the exact expected snapshot.
                    // A failed Inspect is not grounds to discard a live
                    // owner's one-use authority before attempting native CAS.
                    MultipartSourceOperation::UndoAndClaim {
                        expected: Box::new(result.proof.snapshot),
                        publication: result.publication,
                        capability: result.undo_capability,
                        round: round.clone(),
                    }
                } else {
                    let snapshot = inspection.as_ref()?.snapshot.as_ref()?;
                    if !matches!(
                        snapshot.phase,
                        MultipartSourcePhase::Active | MultipartSourcePhase::Prepared | MultipartSourcePhase::Recovering
                    ) {
                        return None;
                    }
                    MultipartSourceOperation::Claim {
                        expected: snapshot.clone(),
                        round: round.clone(),
                    }
                };
                match recover_on_disk(disk, request(path, operation), namespace_owner.cloned()).await {
                    Ok(MultipartSourceResponse::Claimed(proof)) => Some(proof),
                    _ => None,
                }
            }
        }))
        .await;
        for (slot, proof) in results.into_iter().enumerate() {
            let Some(proof) = proof else { continue };
            verify_slot(&proof, slot, ids[slot], &lineage, authority)?;
            verify_recovery_shape(&proof, MultipartProofKind::Claimed, &round)?;
            claims.push(proof);
        }
    }
    if claims.len() < h {
        // Missing or unknown outcomes are availability failures, not proof
        // that the immutable records themselves are corrupt.
        return Err(DiskError::ErasureWriteQuorum);
    }
    // Make H claims durable before waiting for an offline participant's
    // identity/restoration. Losing the live owner's caps first could strand a
    // third unknown publication permanently; the blocked round is resumable.
    let fixed_ids = fixed_ids.ok_or(DiskError::ErasureWriteQuorum)?;
    let negative = MultipartCertificate {
        round: round.clone(),
        disk_ids: fixed_ids.clone(),
        proofs: claims,
    };
    negative.verify_with_authority(authority, MultipartProofKind::Claimed, h)?;
    for proof in &negative.proofs {
        verify_recovery_shape(proof, MultipartProofKind::Claimed, &negative.round)?;
    }
    inspections = inspect(disks, path, namespace_owner.as_ref()).await;
    compatible_inspections(&inspections, &ids, &lineage)?;
    let mut ready = None;
    for inspection in inspections.iter().flatten() {
        if let Some(certificate) = &inspection.ready_certificate
            && certificate.round == round
            && certificate.disk_ids == fixed_ids
        {
            certificate.verify_with_authority(authority, MultipartProofKind::Restored, disks.len())?;
            ready = Some(certificate.clone());
            break;
        }
    }
    let ready = if let Some(ready) = ready {
        ready
    } else {
        let restored = join_all(disks.iter().zip(&inspections).map(|(disk, inspection)| {
            let certificate = negative.clone();
            let namespace_owner = namespace_owner.as_ref();
            async move {
                let disk = disk.as_ref()?;
                let expected = inspection.as_ref()?.snapshot.clone()?;
                match recover_on_disk(
                    disk,
                    request(path, MultipartSourceOperation::Restore { expected, certificate }),
                    namespace_owner.cloned(),
                )
                .await
                {
                    Ok(MultipartSourceResponse::Restored(proof)) => Some(proof),
                    _ => None,
                }
            }
        }))
        .await;
        let mut restore_proofs = Vec::with_capacity(disks.len());
        for (slot, proof) in restored.into_iter().enumerate() {
            let proof = proof.ok_or(DiskError::ErasureWriteQuorum)?;
            verify_slot(&proof, slot, ids[slot], &lineage, authority)?;
            verify_recovery_shape(&proof, MultipartProofKind::Restored, &round)?;
            restore_proofs.push(proof);
        }
        let ready = MultipartCertificate {
            round,
            disk_ids: fixed_ids,
            proofs: restore_proofs,
        };
        ready.verify_with_authority(authority, MultipartProofKind::Restored, disks.len())?;
        ready
    };
    activate_ready_source(disks, &ids, &ready, authority, namespace_owner.as_ref()).await
}

async fn activate_ready_source(
    disks: &[Option<DiskStore>],
    ids: &[Option<Uuid>],
    ready: &MultipartCertificate,
    authority: &ProofVerificationContext,
    namespace_owner: Option<&Arc<dyn Send + Sync>>,
) -> Result<SourceRecovery> {
    let lineage = &ready.round.lineage;
    let path = lineage.path.as_str();
    let q = lineage.geometry.write_quorum();
    for proof in &ready.proofs {
        verify_recovery_shape(proof, MultipartProofKind::Restored, &ready.round)?;
    }
    // A crash after partial activation resumes the persisted common cert.
    // Reinspect current revisions; do not restore an already active head or
    // replay an obsolete per-slot expected state from the certificate.
    let inspections = inspect(disks, path, namespace_owner).await;
    compatible_inspections(&inspections, ids, lineage)?;
    let activated = join_all(disks.iter().zip(&inspections).map(|(disk, inspection)| {
        let certificate = ready.clone();
        async move {
            let disk = disk.as_ref()?;
            let expected = inspection.as_ref()?.snapshot.clone()?;
            match recover_on_disk(
                disk,
                request(path, MultipartSourceOperation::Activate { expected, certificate }),
                namespace_owner.cloned(),
            )
            .await
            {
                Ok(MultipartSourceResponse::Activated(proof)) => Some(proof),
                _ => None,
            }
        }
    }))
    .await;
    let mut active_count = 0;
    for (slot, proof) in activated.into_iter().enumerate() {
        let Some(proof) = proof else { continue };
        verify_slot(&proof, slot, ids[slot], lineage, authority)?;
        verify_recovery_shape(&proof, MultipartProofKind::Activated, &ready.round)?;
        active_count += 1;
    }
    if active_count < q {
        return Err(DiskError::ErasureWriteQuorum);
    }
    Ok(SourceRecovery::Activated)
}
