// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! V5 uses the native endpoint parser and preflight. Never trust the declared
//! pool boundaries or parity in place of the resolved membership and EC lock.

use super::*;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct PoolSpec {
    pub endpoints: Vec<String>,
    pub stripe_width: usize,
    pub standard_parity: usize,
    pub rrs_parity: usize,
}

pub(crate) struct PoolValidation {
    pub config: PoolConfigCheckReport,
    pub checks: Vec<ValidationCheckItem>,
    pub valid: bool,
    pub offline_disks: usize,
    pub fingerprint: Option<[u8; 32]>,
}

fn matches_policy(specs: Option<&[PoolSpec]>, candidate: &[PeerPoolTopologyFingerprint], policy: (usize, usize, usize)) -> bool {
    !candidate.is_empty()
        && specs.is_none_or(|pools| pools.len() == candidate.len())
        && candidate.iter().enumerate().all(|(index, pool)| {
            let (width, _, _) = policy;
            width > 0
                && pool.pool_index == index
                && pool.set_count > 0
                && pool.set_count == pool.sets.len()
                && pool.sets.iter().all(|set| set.len() == width)
                && (pool.drives_per_set, pool.standard_parity, pool.rrs_parity) == policy
                && specs.is_none_or(|pools| {
                    let spec = &pools[index];
                    (spec.stripe_width, spec.standard_parity, spec.rrs_parity) == policy
                        && spec.endpoints.join(" ") == pool.cmd_line
                })
        })
}

fn safe_volume(value: &str) -> bool {
    if value.is_empty() || value.chars().any(char::is_control) {
        return false;
    }
    value
        .split_once("://")
        .is_none_or(|(_, rest)| !rest.contains(['?', '#']) && !rest.split('/').next().unwrap_or_default().contains('@'))
}

pub(super) fn lock_candidate(store: &ECStore, evaluation: &EvaluatedConfigCheck, specs: Option<&[PoolSpec]>) -> Option<[u8; 32]> {
    let (target, _) = evaluation.parsed_endpoints.as_ref()?;
    let candidate = evaluation.candidate.as_ref()?;
    let policy = store.locked_erasure_policy()?;
    let geometry = (policy.stripe_width, policy.standard_parity, policy.rrs_parity);
    let resolved = build_pool_topology_fingerprints(
        target,
        candidate.storage_class_standard.as_deref(),
        candidate.storage_class_rrs.as_deref(),
    )
    .ok()?;
    if !candidate.volumes.iter().all(|volume| safe_volume(volume)) || !matches_policy(specs, &resolved, geometry) {
        return None;
    }
    // Include the exact staging file digest and the actual expanded sets, not
    // just shell expressions or the user-supplied geometry.
    let file = candidate.source.starts_with("config_file");
    let bytes = serde_json::to_vec(&(file, candidate.config_sha256.as_ref()?, &candidate.volumes, resolved)).ok()?;
    Some(Sha256::digest(bytes).into())
}

// Include startup revisions of all participants, even for an inline plan
// that will replace only RUSTFS_VOLUMES. RPC response order is immaterial.
pub(super) fn bound_candidate(digest: Option<[u8; 32]>, report: &PoolPreflightReport) -> Option<[u8; 32]> {
    let mut revisions: Vec<_> = report
        .nodes
        .iter()
        .map(|node| (&node.endpoint, &node.config_sha256))
        .collect();
    revisions.sort_unstable();
    let bytes = serde_json::to_vec(&(digest?, revisions)).ok()?;
    Some(Sha256::digest(bytes).into())
}

pub(super) fn count_offline(report: &PoolPreflightReport) -> usize {
    report.disk_probe.as_ref().map_or(0, |probe| {
        probe
            .disks
            .iter()
            .filter(|disk| !disk.reachable || disk.format_state == CandidateDiskFormatState::Offline)
            .count()
    })
}

pub(crate) async fn validate_pool_config(
    slot: Option<&Arc<ServerContextSlot>>,
    store: &Arc<ECStore>,
    specs: Option<Vec<PoolSpec>>,
    maintenance_epoch: Option<u64>,
) -> Result<PoolValidation, PoolReloadError> {
    let runtime = resolve_runtime(slot)?;
    if !Arc::ptr_eq(&resolve_store(&runtime)?, store) {
        return Err(PoolReloadError::Conflict("storage topology changed".into()));
    }
    let volumes = specs.as_ref().map(|pools| {
        pools
            .iter()
            .flat_map(|pool| pool.endpoints.iter().cloned())
            .collect::<Vec<_>>()
    });
    // The native API accepts shell-like strings and falls back to FILE for an
    // empty override. Here each string is one volume, and only FILE may read it.
    if specs
        .as_ref()
        .is_some_and(|pools| pools.is_empty() || pools.iter().any(|pool| pool.endpoints.is_empty()))
        || volumes.as_ref().is_some_and(|entries| {
            entries.iter().any(|entry| {
                !safe_volume(entry)
                    || !split_volumes_spec(entry).is_ok_and(|parts| parts.as_slice() == std::slice::from_ref(entry))
            })
        })
    {
        return Err(PoolReloadError::InvalidArgument("invalid inline pool endpoints".into()));
    }
    let preflight = maintenance_epoch.is_some();
    if let Some(epoch) = maintenance_epoch {
        reconcile_maintenance_state_from_store(&runtime, store).await;
        let current = runtime.maintenance.read();
        if !current.active || current.epoch != epoch || current.pending_commit.is_some() {
            return Err(PoolReloadError::Conflict("maintenance window changed".into()));
        }
    }
    let req = PoolConfigCheckRequest {
        volumes,
        ..Default::default()
    };
    let mut evaluated = evaluate_pool_config_internal(&runtime, store, &req, preflight).await;
    let fingerprint = lock_candidate(store, &evaluated, specs.as_deref());
    if fingerprint.is_none() && evaluated.parsed_endpoints.is_some() {
        let message = "Declared pool boundaries, stripe width and both parity counts must match the resolved cluster policy.";
        evaluated.report.valid = false;
        evaluated.report.errors.push(message.into());
        evaluated.report.checks.push(ValidationCheckItem {
            id: "pool_geometry".into(),
            category: "stripe".into(),
            title: "Pool geometry".into(),
            status: CheckSeverity::Fail,
            summary: message.into(),
            remediation: None,
            details: Vec::new(),
        });
    }
    if !preflight {
        let mut config = evaluated.report;
        let mut checks = std::mem::take(&mut config.checks);
        // This is a format and EC check. Whether a removal is complete or an
        // expansion can go live belongs to the separately authorized preflight.
        checks.retain(|item| item.id != "topology_transition" || item.status != CheckSeverity::Fail);
        let valid = fingerprint.is_some() && checks.iter().all(|item| item.status != CheckSeverity::Fail);
        return Ok(PoolValidation {
            valid,
            config,
            checks,
            fingerprint,
            offline_disks: 0,
        });
    }
    let report = run_preflight(
        &runtime,
        store,
        PoolPreflightRequest {
            volumes: req.volumes,
            ..Default::default()
        },
        true,
        evaluated,
    )
    .await?;
    let offline_disks = count_offline(&report);
    let fingerprint = bound_candidate(fingerprint, &report);
    Ok(PoolValidation {
        valid: report.ready_for_hot_reload && fingerprint.is_some() && offline_disks == 0,
        config: report.config_check,
        checks: report.checks,
        fingerprint,
        offline_disks,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resolved(index: usize) -> PeerPoolTopologyFingerprint {
        PeerPoolTopologyFingerprint {
            pool_index: index,
            cmd_line: format!("/p{index}/d{{1...4}}"),
            set_count: 1,
            drives_per_set: 4,
            sets: vec![(1..=4).map(|i| format!("/p{index}/d{i}")).collect()],
            standard_parity: 2,
            rrs_parity: 1,
        }
    }

    #[test]
    fn pool_validation_rejects_all_pool_drift_even_when_the_declarations_agree() {
        let mut actual = [resolved(0), resolved(1)];
        let mut specs = actual.each_ref().map(|row| PoolSpec {
            endpoints: vec![row.cmd_line.clone()],
            stripe_width: 4,
            standard_parity: 2,
            rrs_parity: 1,
        });
        let policy = (4, 2, 1);
        assert!(matches_policy(Some(&specs), &actual, policy));
        assert!(matches_policy(None, &actual, policy));
        specs[1].stripe_width = 8;
        assert!(!matches_policy(Some(&specs), &actual, policy));
        specs[1].stripe_width = 4;
        specs.swap(0, 1);
        assert!(!matches_policy(Some(&specs), &actual, policy));
        specs.swap(0, 1);
        actual[1].sets[0].pop();
        assert!(!matches_policy(None, &actual, policy));
        actual[1] = resolved(1);
        for (spec, row) in specs.iter_mut().zip(&mut actual) {
            spec.standard_parity = 1;
            row.standard_parity = 1;
        }
        assert!(!matches_policy(Some(&specs), &actual, policy));
        assert!(!matches_policy(None, &actual, policy));
        for (spec, row) in specs.iter_mut().zip(&mut actual) {
            spec.standard_parity = 2;
            row.standard_parity = 2;
            spec.rrs_parity = 2;
            row.rrs_parity = 2;
        }
        assert!(!matches_policy(Some(&specs), &actual, policy));
        assert!(!matches_policy(None, &actual, policy));
    }

    #[test]
    fn pool_validation_never_exposes_userinfo_or_query_credentials() {
        for raw in [
            "",
            "https://user:pass@storage/data",
            "http://local/data?key=value",
            "https://local/volume#notes",
            "/data\n",
        ] {
            assert!(!safe_volume(raw));
        }
        assert!(safe_volume("https://node{1...4}:9000/drive{1...8}"));
    }
}
