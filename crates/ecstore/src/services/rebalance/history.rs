// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Preserve the last operation before replacing rebalance.bin. The run ID is
//! itself the admission key. History therefore also fences an expired retry.
use super::{RebalanceMeta, RebalanceStats, decode_rebalance_stop_propagation_record, encode_rebalance_stop_propagation_record};
use crate::config::com::{read_config_limited_preserve_empty_with_metadata_opts, save_config_with_opts_quiet};
use crate::error::{Error, Result};
use crate::object_api::ObjectOptions;
use crate::storage_api_contracts::object::EcstoreObjectIO;
use crate::store::ECStore;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use time::OffsetDateTime;
use uuid::Uuid;

const MAX_HISTORY_BYTES: usize = 16 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct History {
    version: u8,
    deployment: Uuid,
    id: Uuid,
    archived: Option<Archived>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Archived {
    retired: OffsetDateTime,
    run: RebalanceMeta,
}

fn run_id(value: &str) -> Option<Uuid> {
    let id = Uuid::try_parse(value).ok()?;
    (id.get_version_num() == 4 && id.get_variant() == uuid::Variant::RFC4122 && id.to_string() == value).then_some(id)
}

fn path(deployment: Uuid, id: Uuid) -> String {
    format!("{}{id}.json", RebalanceMeta::admin_history_prefix(deployment))
}

fn summarize_pool(source: &RebalanceStats) -> RebalanceStats {
    let mut pool = RebalanceStats {
        participating: source.participating,
        bytes: source.bytes,
        ..Default::default()
    };
    pool.info.status = source.info.status;
    pool.info.start_time = source.info.start_time;
    pool.info.end_time = source.info.end_time;
    pool.info.stopping = source.info.stopping;
    pool.cleanup_warnings.count = source.cleanup_warnings.count;
    pool.info.last_error = source.info.last_error.as_deref().map(|error| {
        if let Some(mut record) = decode_rebalance_stop_propagation_record(error) {
            for message in record.stop_failures.iter_mut().chain(&mut record.terminal_reload_failures) {
                message.clear();
            }
            encode_rebalance_stop_propagation_record(&record)
        } else {
            "rebalance error".to_owned()
        }
    });
    pool
}

fn summarize(source: &RebalanceMeta) -> Result<RebalanceMeta> {
    source.stop_propagation_snapshot()?;
    Ok(RebalanceMeta {
        id: source.id.clone(),
        stopped_at: source.stopped_at,
        pool_stats: source.pool_stats.iter().map(summarize_pool).collect(),
        ..Default::default()
    })
}

/// Recheck under the shared activation fence. The HTTP preflight can have
/// raced a complete run and a rollover on another node.
pub(super) async fn ensure_unused<S: EcstoreObjectIO>(
    pool: Arc<S>,
    deployment: Uuid,
    id: Uuid,
    options: &ObjectOptions,
) -> Result<()> {
    match read_config_limited_preserve_empty_with_metadata_opts(pool, &path(deployment, id), options, MAX_HISTORY_BYTES).await {
        Err(Error::ConfigNotFound) => Ok(()),
        Err(error) => Err(error),
        Ok(_) => Err(Error::RebalanceAlreadyRunning),
    }
}

/// A claim alone is never reported as an operation. If the process stops
/// before rebalance.bin is committed, no retry may repurpose that generation.
/// It also survives a downgrade to a writer that replaces rebalance.bin
/// without archiving it. The next upgraded writer fills the same slot.
pub(super) async fn reserve<S: EcstoreObjectIO>(pool: Arc<S>, deployment: Uuid, id: Uuid, options: ObjectOptions) -> Result<()> {
    write(
        pool,
        History {
            version: 1,
            deployment,
            id,
            archived: None,
        },
        options,
    )
    .await
}

pub(super) async fn archive<S: EcstoreObjectIO>(
    pool: Arc<S>,
    deployment: Uuid,
    source: &RebalanceMeta,
    options: ObjectOptions,
) -> Result<()> {
    let Some(id) = run_id(&source.id) else { return Ok(()) };
    let archived = Archived {
        retired: OffsetDateTime::now_utc(),
        run: summarize(source)?,
    };
    write(
        pool,
        History {
            version: 1,
            deployment,
            id,
            archived: Some(archived),
        },
        options,
    )
    .await
}

async fn write<S: EcstoreObjectIO>(pool: Arc<S>, row: History, mut options: ObjectOptions) -> Result<()> {
    let bytes = serde_json::to_vec(&row).map_err(Error::other)?;
    if bytes.len() > MAX_HISTORY_BYTES {
        return Err(Error::CorruptedFormat);
    }
    // Preserve the outer lease-loss signals, but take the history object's
    // own namespace lock. The activation locks cover only pool.bin and rebalance.bin.
    options.no_lock = false;
    save_config_with_opts_quiet(pool, &path(row.deployment, row.id), bytes, &options).await
}

impl RebalanceMeta {
    /// The deployment-scoped collection of replaced rebalance generations.
    #[must_use]
    pub fn admin_history_prefix(deployment: Uuid) -> String {
        format!("admin-v5/operations/rebalance/{deployment}/")
    }

    /// Look up a specific replaced generation without loading it as a live run.
    /// Callers must prefer the live metadata while its ID still matches.
    ///
    /// # Errors
    /// Fails on corruption or unavailable storage, never converting a failed
    /// read into permission to start the same generation again.
    pub async fn read_admin_history(store: &ECStore, id: Uuid) -> Result<Option<(Self, OffsetDateTime)>> {
        let pool = store.pools.first().ok_or(Error::CorruptedFormat)?;
        let options = ObjectOptions {
            suppress_read_repair: true,
            ..Default::default()
        };
        let (bytes, info) = match read_config_limited_preserve_empty_with_metadata_opts(
            pool.clone(),
            &path(store.id, id),
            &options,
            MAX_HISTORY_BYTES,
        )
        .await
        {
            Ok(data) => data,
            Err(Error::ConfigNotFound) => return Ok(None),
            Err(error) => return Err(error),
        };
        let row: History = serde_json::from_slice(&bytes).map_err(|_| Error::CorruptedFormat)?;
        if row.version != 1 || row.deployment != store.id || row.id != id || usize::try_from(info.size).ok() != Some(bytes.len())
        {
            return Err(Error::CorruptedFormat);
        }
        let Some(archived) = row.archived else { return Ok(None) };
        if run_id(&archived.run.id) != Some(id) || archived.run.pool_stats.is_empty() {
            return Err(Error::CorruptedFormat);
        }
        Ok(Some((archived.run, archived.retired)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::rebalance::{RebalStatus, RebalanceStopPropagationRecord};

    #[test]
    fn history_omits_object_names_errors_and_queues_preserving_generation_and_failure_counts() {
        let mut run = RebalanceMeta {
            id: Uuid::new_v4().to_string(),
            stopped_at: Some(OffsetDateTime::now_utc()),
            pool_stats: vec![RebalanceStats::default(), RebalanceStats::default()],
            ..Default::default()
        };
        let private = "private/bucket/key";
        let source = &mut run.pool_stats[0];
        source.bucket = private.into();
        source.object = private.into();
        source.buckets.push(private.into());
        source.rebalanced_buckets.push(private.into());
        source.cleanup_warnings.last_object = Some(private.into());
        source.cleanup_warnings.count = 2;
        source.participating = true;
        source.bytes = 1234;
        source.info.status = RebalStatus::Stopped;
        source.info.last_error = Some(encode_rebalance_stop_propagation_record(&RebalanceStopPropagationRecord {
            stop_failures: vec![private.into(), private.into()],
            terminal_reload_failures: vec![private.into()],
            ..Default::default()
        }));
        run.pool_stats[1].info.last_error = Some(private.into());
        let archived = summarize(&run).unwrap();
        assert_eq!(archived.id, run.id);
        assert!(!serde_json::to_string(&archived).unwrap().contains(private));
        let row = &archived.pool_stats[0];
        assert_eq!(row.info.status, RebalStatus::Stopped);
        assert_eq!(row.cleanup_warnings.count, 2);
        assert_eq!(row.bytes, 1234);
        let propagation = archived.stop_propagation_snapshot().unwrap().unwrap();
        assert_eq!(propagation.stop_failures.len(), 2);
        assert_eq!(propagation.terminal_reload_failures.len(), 1);
    }
}
