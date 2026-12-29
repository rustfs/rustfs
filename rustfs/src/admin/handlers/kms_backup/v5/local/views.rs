// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;

pub(super) fn status(value: KmsBackupStatusResponse) -> Value {
    // The legacy diagnostic string may contain a provider failure.
    let state = match value.service_status.as_str() {
        "Running" => "Running",
        "Configured" => "Configured",
        "NotConfigured" => "NotConfigured",
        _ => "Error",
    };
    let mut result = json!({
        "serviceStatus":state, "backend":value.backend, "responsibility":value.responsibility,
        "exportSupported":value.export_supported, "deploymentIdentity":value.deployment_identity,
        "backupRoot":value.backup_root, "backupKekConfigured":value.backup_kek_configured,
        "backupKekId":value.backup_kek_id, "backupKekVersion":value.backup_kek_version,
        "targetKeyDir":value.target_key_dir
    });
    if value.unavailable_reason.is_some() {
        let reason = if value.backend.is_none() {
            "KMS is not configured"
        } else {
            "Local backup configuration is unavailable"
        };
        result["unavailableReason"] = Value::String(reason.to_owned());
    }
    result
}

pub(super) fn backup(value: KmsBackupResponse) -> Value {
    json!({
        "backupId":value.backup_id, "snapshotGeneration":value.snapshot_generation.to_string(),
        "deploymentIdentity":value.deployment_identity, "artifactCount":value.artifact_count,
        "manifestDigest":value.manifest_digest, "backupKekId":value.backup_kek_id,
        "backupKekVersion":value.backup_kek_version, "sanitizedConfigIncluded":value.sanitized_config_included
    })
}

fn summary(value: SanitizedKmsConfig) -> Option<Value> {
    let SanitizedBackendReference::Local {
        key_dir,
        file_permissions,
        master_key_configured,
    } = value.backend_reference
    else {
        return None;
    };
    Some(json!({
        "formatVersion":value.format_version, "backend":value.backend, "defaultKeyId":value.default_key_id,
        "allowInsecureDevDefaults":value.allow_insecure_dev_defaults, "timeoutSecs":value.timeout_secs,
        "retryAttempts":value.retry_attempts, "enableCache":value.enable_cache,
        "backendReference":{"kind":"local", "keyDir":key_dir, "filePermissions":file_permissions, "masterKeyConfigured":master_key_configured}
    }))
}

pub(super) fn preview(value: KmsRestoreDryRunResponse, plan: Option<Plan>) -> Value {
    let report = value.report;
    let conflicts: Vec<_> = report
        .conflicts
        .into_iter()
        .map(|c| json!({"keyId":c.key_id,"kind":c.kind,"detail":c.detail}))
        .collect();
    // These fields can contain master key verifiers. Report the mismatch
    // without moving either verifier out of the recovery layer.
    let mismatches: Vec<_> = report
        .external_mismatches
        .into_iter()
        .map(|m| json!({"dependency":m.dependency, "expected":"matches bundle", "observed":"does not match"}))
        .collect();
    let mut result = json!({"report":{
        "backupId":report.backup_id, "targetDeploymentIdentity":report.target_deployment_identity,
        "blockers":report.blockers, "conflicts":conflicts, "externalMismatches":mismatches
    }});
    if let Some(comparison) = value.config_comparison
        && let (Some(bundle), Some(current)) = (summary(comparison.bundle), summary(comparison.current))
    {
        result["configComparison"] = json!({"bundle":bundle,"current":current,"identical":comparison.identical});
    }
    if let Some(plan) = plan {
        result["planId"] = Value::String(plan.id);
    }
    result
}

pub(super) fn restored(value: LocalRestoreReport) -> Value {
    json!({
        "backupId":value.backup_id, "snapshotGeneration":value.snapshot_generation.to_string(),
        "restoredKeyIds":value.restored_key_ids, "saltRestored":value.salt_restored, "resumed":value.resumed
    })
}
