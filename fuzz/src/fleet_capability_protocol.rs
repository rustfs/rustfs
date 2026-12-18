// Copyright 2026 RustFS Team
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

//! Differential and security fuzzing for the Fleet Capability Protocol (PR #9973):
//! persistent `ClusterCapabilityManifest` schema/CAS invariants, tri-state override
//! precedence, and versioned `x-rustfs-rpc-capability-bitset` HMAC-SHA256 proofs.

use arbitrary::{Arbitrary, Unstructured};
use http::{HeaderMap, HeaderValue};
use rustfs_ecstore::fuzz_exports::{
    AuthenticatedPeerCapabilityBitset, BootstrapOrigin, CLUSTER_CAPABILITIES_SCHEMA_VERSION, CapabilityActivationTrigger,
    CapabilityBits, CapabilityBitsetAdvertisement, CapabilityHistoryEntry, ClusterCapabilityManifest, FleetCapabilityRuntime,
    PeerCapabilityBitsetObservation, RPC_CAPABILITY_BITSET_HEADER, RPC_CAPABILITY_BITSET_PROOF_HEADER,
    RPC_CAPABILITY_BITSET_VERSION_V1, TriStateOverride, fuzz_generate_capability_bitset_headers,
    fuzz_parse_capability_bitset_header, fuzz_verify_capability_bitset_headers, required_reader_floor_for_format_bits,
    resolve_effective,
};
use uuid::Uuid;

const FUZZ_RPC_SECRET: &str = "fuzz-fleet-capability-protocol-secret-v1";

#[derive(Arbitrary, Debug)]
struct StructuredInput {
    use_fresh_origin: bool,
    gen1_raw_bits: u64,
    gen2_raw_bits: u64,
    extra_floor_raw: u64,
    mutate_mode: u8,
    reader_bits_raw: u64,
    writer_bits_raw: u64,
    challenge_bytes: [u8; 16],
    boot_epoch_bytes: [u8; 16],
    tamper_mode: u8,
    override_runtime_bit: bool,
    override_legacy_default: bool,
}

fn non_nil_uuid_from_bytes(mut bytes: [u8; 16], fallback: u8) -> Uuid {
    if bytes.iter().all(|&b| b == 0) {
        bytes[0] = fallback.max(1);
    }
    Uuid::from_bytes(bytes)
}

fn check_valid_manifest_invariants(manifest: &ClusterCapabilityManifest) {
    assert_eq!(manifest.schema_version, CLUSTER_CAPABILITIES_SCHEMA_VERSION);
    assert!(!manifest.cluster_id.trim().is_empty());
    assert!(!manifest.converged_topology_fingerprint.trim().is_empty());
    assert!(manifest.generation >= 1);
    assert_eq!(u64::try_from(manifest.history.len()).ok(), Some(manifest.generation));
    assert!(manifest.activated_bits.is_subset_of(CapabilityBits::ACTIVATABLE_V1_MASK));
    assert!(
        manifest
            .ever_activated_format_bits
            .is_subset_of(CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK)
    );
    let required_floor = required_reader_floor_for_format_bits(manifest.ever_activated_format_bits);
    assert!(manifest.min_reader_floor_bits.contains(required_floor));

    let mut historical_added = CapabilityBits::EMPTY;
    for (idx, entry) in manifest.history.iter().enumerate() {
        assert_eq!(entry.generation, (idx as u64) + 1);
        assert!(
            manifest
                .ever_activated_format_bits
                .contains(entry.added_bits.intersection(CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK))
        );
        historical_added |= entry.added_bits;
    }
    assert_eq!(
        manifest.ever_activated_format_bits,
        historical_added.intersection(CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK)
    );
    assert!(manifest.activated_bits.is_subset_of(historical_added));

    let encoded = manifest.to_json_bytes().expect("valid manifest must serialize");
    let roundtripped = ClusterCapabilityManifest::from_json_bytes(&encoded).expect("valid manifest must roundtrip");
    assert_eq!(roundtripped, *manifest);
}

fn fuzz_structured_transitions_and_proofs(input: StructuredInput) {
    let gen1 = if input.use_fresh_origin {
        ClusterCapabilityManifest::new_fresh("cluster-fuzz-1", "topo-fuzz-v1", 1_764_920_000)
            .expect("fresh manifest must construct")
    } else {
        let activated = CapabilityBits::from_raw(input.gen1_raw_bits).intersection(CapabilityBits::ACTIVATABLE_V1_MASK);
        let ever = activated.intersection(CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK);
        let extra_floor =
            CapabilityBits::from_raw(input.extra_floor_raw).intersection(CapabilityBits::LOCAL_SUPPORTED_READER_MASK);
        let floor = required_reader_floor_for_format_bits(ever).union(extra_floor);
        ClusterCapabilityManifest {
            schema_version: CLUSTER_CAPABILITIES_SCHEMA_VERSION,
            cluster_id: "cluster-fuzz-1".to_string(),
            generation: 1,
            bootstrap_origin: BootstrapOrigin::Upgraded,
            activated_bits: activated,
            ever_activated_format_bits: ever,
            min_reader_floor_bits: floor,
            converged_topology_fingerprint: "topo-fuzz-v1".to_string(),
            activated_at_unix: 1_764_920_000,
            history: vec![CapabilityHistoryEntry {
                generation: 1,
                trigger: CapabilityActivationTrigger::FleetConverged,
                added_bits: activated,
                topology_fingerprint: "topo-fuzz-v1".to_string(),
                timestamp_unix: 1_764_920_000,
            }],
        }
    };
    check_valid_manifest_invariants(&gen1);

    let next_activated = CapabilityBits::from_raw(input.gen2_raw_bits).intersection(CapabilityBits::ACTIVATABLE_V1_MASK);
    let added = next_activated.difference(gen1.activated_bits);
    let next_ever = gen1
        .ever_activated_format_bits
        .union(next_activated.intersection(CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK));
    let next_floor = gen1
        .min_reader_floor_bits
        .union(required_reader_floor_for_format_bits(next_ever));
    let mut next_history = gen1.history.clone();
    next_history.push(CapabilityHistoryEntry {
        generation: 2,
        trigger: if added.is_empty() {
            CapabilityActivationTrigger::KillSwitch
        } else {
            CapabilityActivationTrigger::FleetConverged
        },
        added_bits: added,
        topology_fingerprint: "topo-fuzz-v2".to_string(),
        timestamp_unix: 1_764_920_600,
    });
    let gen2_valid = ClusterCapabilityManifest {
        generation: 2,
        activated_bits: next_activated,
        ever_activated_format_bits: next_ever,
        min_reader_floor_bits: next_floor,
        converged_topology_fingerprint: "topo-fuzz-v2".to_string(),
        activated_at_unix: 1_764_920_600,
        history: next_history,
        ..gen1.clone()
    };
    ClusterCapabilityManifest::validate_transition(&gen1, &gen2_valid)
        .expect("properly constructed monotonic transition must succeed");
    check_valid_manifest_invariants(&gen2_valid);

    // Runtime monotonicity: reload gen2 then verify gen1 is rejected as stale.
    let runtime = FleetCapabilityRuntime::new();
    runtime.reload_from_manifest(&gen2_valid).expect("gen2 reload succeeds");
    assert_eq!(runtime.load(), gen2_valid.activated_bits);
    assert_eq!(runtime.generation(), 2);
    assert!(runtime.reload_from_manifest(&gen1).is_err());
    assert_eq!(runtime.load(), gen2_valid.activated_bits);

    // Mutation checks targeting Copilot #discussion_r4812502933 and #discussion_r4812502980.
    let mut mutated = gen2_valid.clone();
    match input.mutate_mode % 6 {
        0 => {
            // Clear history completely => must reject.
            mutated.history.clear();
            assert!(ClusterCapabilityManifest::validate_transition(&gen1, &mutated).is_err());
        }
        1 => {
            // Rewrite prior history provenance => must reject.
            mutated.history[0].topology_fingerprint = "rewritten-topo".to_string();
            assert!(ClusterCapabilityManifest::validate_transition(&gen1, &mutated).is_err());
        }
        2 => {
            // Drop appended gen-2 entry => must reject.
            mutated.history.pop();
            assert!(ClusterCapabilityManifest::validate_transition(&gen1, &mutated).is_err());
        }
        3 => {
            // Flip an activatable bit in new_entry.added_bits so it disagrees with delta => must reject.
            mutated.history[1].added_bits =
                CapabilityBits::from_raw(mutated.history[1].added_bits.bits() ^ CapabilityBits::RPC_BODY_DIGEST_STRICT_V1.bits());
            assert!(ClusterCapabilityManifest::validate_transition(&gen1, &mutated).is_err());
        }
        4 => {
            // Clear activated/ever/floor while keeping persistent format history => must reject if any format bit existed.
            if !gen1.ever_activated_format_bits.is_empty() {
                mutated.activated_bits = CapabilityBits::EMPTY;
                mutated.ever_activated_format_bits = CapabilityBits::EMPTY;
                mutated.min_reader_floor_bits = CapabilityBits::EMPTY;
                assert!(mutated.validate().is_err());
                assert!(ClusterCapabilityManifest::validate_transition(&gen1, &mutated).is_err());
            }
        }
        _ => {
            // FreshBootstrap trigger on generation 2 => must reject.
            mutated.history[1].trigger = CapabilityActivationTrigger::FreshBootstrap;
            assert!(ClusterCapabilityManifest::validate_transition(&gen1, &mutated).is_err());
        }
    }

    // Exercise RPC capability bitset HMAC-SHA256 generation, verification, and negative security cases.
    let audience = "peer-fuzz.local:9000";
    let topology = "topo-fuzz-sha256";
    let challenge = non_nil_uuid_from_bytes(input.challenge_bytes, 1);
    let boot_epoch = non_nil_uuid_from_bytes(input.boot_epoch_bytes, 2);
    let reader_bits = CapabilityBits::from_raw(input.reader_bits_raw);
    let writer_bits = CapabilityBits::from_raw(input.writer_bits_raw);

    // 1.0.x compatibility: empty headers return Unsupported without error.
    let empty_headers = HeaderMap::new();
    assert_eq!(
        fuzz_verify_capability_bitset_headers(FUZZ_RPC_SECRET, audience, challenge, boot_epoch, topology, &empty_headers)
            .expect("empty headers must return Unsupported"),
        PeerCapabilityBitsetObservation::Unsupported { boot_epoch }
    );

    let headers = fuzz_generate_capability_bitset_headers(
        FUZZ_RPC_SECRET,
        audience,
        challenge,
        boot_epoch,
        CapabilityBitsetAdvertisement {
            bitset_version: RPC_CAPABILITY_BITSET_VERSION_V1,
            supported_reader_bits: reader_bits,
            active_writer_bits: writer_bits,
            topology_fingerprint: topology,
        },
    )
    .expect("valid v1 advertisement must generate headers");

    assert_eq!(
        fuzz_verify_capability_bitset_headers(FUZZ_RPC_SECRET, audience, challenge, boot_epoch, topology, &headers)
            .expect("valid headers must verify"),
        PeerCapabilityBitsetObservation::Supported(AuthenticatedPeerCapabilityBitset {
            boot_epoch,
            bitset_version: RPC_CAPABILITY_BITSET_VERSION_V1,
            supported_reader_bits: reader_bits,
            active_writer_bits: writer_bits,
        })
    );

    // Negative security checks must fail closed.
    let mut bad_headers = headers.clone();
    match input.tamper_mode % 6 {
        0 => {
            assert!(
                fuzz_verify_capability_bitset_headers(
                    FUZZ_RPC_SECRET,
                    audience,
                    challenge,
                    boot_epoch,
                    "wrong-topology",
                    &headers,
                )
                .is_err()
            );
        }
        1 => {
            assert!(
                fuzz_verify_capability_bitset_headers(
                    FUZZ_RPC_SECRET,
                    "other-peer.local:9000",
                    challenge,
                    boot_epoch,
                    topology,
                    &headers,
                )
                .is_err()
            );
        }
        2 => {
            bad_headers.remove(RPC_CAPABILITY_BITSET_PROOF_HEADER);
            assert!(
                fuzz_verify_capability_bitset_headers(FUZZ_RPC_SECRET, audience, challenge, boot_epoch, topology, &bad_headers)
                    .is_err()
            );
        }
        3 => {
            bad_headers.remove(RPC_CAPABILITY_BITSET_HEADER);
            assert!(
                fuzz_verify_capability_bitset_headers(FUZZ_RPC_SECRET, audience, challenge, boot_epoch, topology, &bad_headers)
                    .is_err()
            );
        }
        4 => {
            if let Some(orig) = headers.get(RPC_CAPABILITY_BITSET_HEADER).cloned() {
                bad_headers.append(RPC_CAPABILITY_BITSET_HEADER, orig);
            }
            assert!(
                fuzz_verify_capability_bitset_headers(FUZZ_RPC_SECRET, audience, challenge, boot_epoch, topology, &bad_headers)
                    .is_err()
            );
        }
        _ => {
            bad_headers.insert(
                RPC_CAPABILITY_BITSET_HEADER,
                HeaderValue::from_str(&format!("v1:{:016x}:{:016x}", reader_bits.bits() ^ 1, writer_bits.bits()))
                    .expect("header value"),
            );
            assert!(
                fuzz_verify_capability_bitset_headers(FUZZ_RPC_SECRET, audience, challenge, boot_epoch, topology, &bad_headers)
                    .is_err()
            );
        }
    }

    // TriStateOverride precedence invariants.
    assert!(!resolve_effective(
        TriStateOverride::ForceFalse,
        input.override_runtime_bit,
        input.override_legacy_default,
    ));
    assert!(resolve_effective(
        TriStateOverride::ForceTrue,
        input.override_runtime_bit,
        input.override_legacy_default,
    ));
    assert_eq!(
        resolve_effective(TriStateOverride::Auto, input.override_runtime_bit, input.override_legacy_default,),
        input.override_runtime_bit || input.override_legacy_default
    );
}

/// Fuzz entry point for Fleet Capability Protocol manifest decoding, monotonic CAS
/// transitions, tri-state override parsing, and authenticated RPC capability proofs.
pub fn fuzz_fleet_capability_protocol(data: &[u8]) {
    if data.len() > 64 * 1024 {
        return;
    }

    // 1. Raw untrusted manifest JSON decoding must never panic and must satisfy invariants on Ok.
    if let Ok(manifest) = ClusterCapabilityManifest::from_json_bytes(data) {
        check_valid_manifest_invariants(&manifest);
    }

    // 2. Raw UTF-8 header & override parsing must never panic.
    if let Ok(text) = std::str::from_utf8(data) {
        let clamped = crate::clamp_utf8(text, 256);
        let _ = fuzz_parse_capability_bitset_header(clamped);
        let _ = TriStateOverride::parse_str(Some(clamped));
        let _ = TriStateOverride::parse_named_str(Some(clamped), "strict", "permissive");
    }

    // 3. Structured CAS transition & HMAC-SHA256 proof fuzzing.
    let mut unstructured = Unstructured::new(data);
    if let Ok(structured) = StructuredInput::arbitrary(&mut unstructured) {
        fuzz_structured_transitions_and_proofs(structured);
    }
}
