// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Bounded, node-local management diagnostics. Public probes are independent.

use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::object_store_from_envelope;
use crate::admin::storage_api::contract::admin::StorageAdminApi;
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Result, s3_error};
use serde::Serialize;
use std::time::Duration;
use url::form_urlencoded;

pub(super) struct GetHealthReportV5Handler;

enum Scope {
    Node,
    Storage,
}

impl Scope {
    fn parse(query: Option<&str>) -> S3Result<Self> {
        let Some(query) = query.filter(|query| !query.is_empty()) else {
            return Ok(Self::Node);
        };
        if !query.contains('&')
            && let Some((key, value)) = form_urlencoded::parse(query.as_bytes()).next()
            && key == "scope"
        {
            match value.as_ref() {
                "NODE" => return Ok(Self::Node),
                "STORAGE" => return Ok(Self::Storage),
                _ => {}
            }
        }
        Err(s3_error!(InvalidArgument, "expected a single NODE or STORAGE scope"))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Reason {
    Ok,
    DriveDegraded,
    MemoryExhausted,
    Unknown,
}

#[derive(Serialize)]
struct Finding {
    field: &'static str,
    reason: Reason,
}

#[derive(Serialize)]
pub(super) struct HealthReport {
    name: &'static str,
    state: &'static str,
    checks: Vec<Finding>,
}

fn storage_check(expected: Option<usize>, disks: &[rustfs_madmin::Disk]) -> Reason {
    if disks.iter().any(|disk| {
        disk.healing
            || disk.runtime_state.as_deref().is_some_and(|state| state != "online")
            || !matches!(disk.state.as_str(), "" | "unknown" | "ok" | "online")
    }) {
        return Reason::DriveDegraded;
    }
    if disks.is_empty()
        || expected != Some(disks.len())
        || disks
            .iter()
            .any(|disk| !disk.local || !matches!(disk.state.as_str(), "ok" | "online"))
    {
        return Reason::Unknown;
    }
    Reason::Ok
}

fn memory_check() -> Reason {
    let Ok(mut system) = sysinfo::System::new() else {
        return Reason::Unknown;
    };
    system.refresh_memory();
    match (system.total_memory(), system.available_memory()) {
        (0, _) => Reason::Unknown,
        (_, 0) => Reason::MemoryExhausted,
        _ => Reason::Ok,
    }
}

#[async_trait::async_trait]
impl Operation for GetHealthReportV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if super::cluster_v5::detail::requested(&req)? {
            let app = super::cluster_v5::authorize(&req, AdminAction::HealthInfoAdminAction).await?;
            return super::cluster_v5::detail::running(&req, &app, super::diagnostics::health_detail()).await;
        }
        let scope = Scope::parse(req.uri().query())?;
        authorize_admin_envelope_with_context_and_scope(
            req.envelope(),
            vec![Action::AdminAction(AdminAction::HealthInfoAdminAction)],
            AdminResourceScope::bucket_object("", ""),
        )
        .await?;
        let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let report = sample(&store, true, matches!(scope, Scope::Node)).await?;
        owned_json_response(StatusCode::OK, &report)
    }
}

/// Only these bounded findings are safe for the downloadable report. Never
/// forward the legacy collector's host, disk or process details.
pub(super) async fn sample(store: &crate::storage::storage_api::ECStore, storage: bool, memory: bool) -> S3Result<HealthReport> {
    let generation = store.topology_generation();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let mut checks = Vec::new();
    if storage {
        let expected = store.instance_endpoint_snapshot().map(|pools| {
            pools
                .0
                .iter()
                .flat_map(|pool| pool.endpoints.as_ref().iter())
                .filter(|endpoint| endpoint.is_local)
                .count()
        });
        let storage = tokio::time::timeout_at(deadline, StorageAdminApi::local_storage_info_with_metrics(store, false))
            .await
            .map_or(Reason::Unknown, |info| storage_check(expected, &info.disks));
        checks.push(Finding {
            field: "storage",
            reason: storage,
        });
    }
    if memory {
        let memory = tokio::time::timeout_at(deadline, tokio::task::spawn_blocking(memory_check))
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or(Reason::Unknown);
        checks.push(Finding {
            field: "memory",
            reason: memory,
        });
    }
    if generation != store.topology_generation() {
        return Err(s3_error!(ServiceUnavailable, "Storage inventory changed"));
    }
    let state = if checks
        .iter()
        .any(|check| matches!(check.reason, Reason::DriveDegraded | Reason::MemoryExhausted))
    {
        "DEGRADED"
    } else if checks.iter().any(|check| check.reason == Reason::Unknown) {
        "UNKNOWN"
    } else {
        "HEALTHY"
    };
    Ok(HealthReport {
        name: "healthReport",
        state,
        checks,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_health_requires_complete_local_inventory() {
        let mut disk = rustfs_madmin::Disk {
            state: "ok".into(),
            runtime_state: Some("online".into()),
            local: true,
            ..Default::default()
        };
        assert_eq!(storage_check(Some(0), &[]), Reason::Unknown);
        assert_eq!(storage_check(None, std::slice::from_ref(&disk)), Reason::Unknown);
        assert_eq!(storage_check(Some(2), std::slice::from_ref(&disk)), Reason::Unknown);
        assert_eq!(storage_check(Some(1), std::slice::from_ref(&disk)), Reason::Ok);
        disk.runtime_state = Some("suspect".into());
        assert_eq!(storage_check(Some(1), std::slice::from_ref(&disk)), Reason::DriveDegraded);
        disk.state = "failure at /private/disk".into();
        assert_eq!(storage_check(Some(1), &[disk]), Reason::DriveDegraded);
    }

    proptest::proptest! {
        #[test]
        fn health_scope_rejects_extra_parameters(extra in ".{0,128}") {
            for query in [format!("scope=NODE&{extra}"), format!("{extra}&scope=STORAGE")] {
                proptest::prop_assert!(Scope::parse(Some(&query)).is_err());
            }
        }
    }
}
