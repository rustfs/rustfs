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

#[cfg(test)]
use super::format_bootstrap::write_format_bootstrap_intents;
#[cfg(test)]
use super::format_bootstrap::{FORMAT_BOOTSTRAP_FILE, retire_format_bootstrap_authority};
use super::format_bootstrap::{resume_format_bootstrap, write_format_bootstrap_intents_from_reference};
use crate::cluster::rpc::client::is_network_like_disk_error;
use crate::config::storageclass;
use crate::core::pools::PoolMetaBootstrapAuthority;
use crate::disk::error_reduce::{count_errs, reduce_write_quorum_errs};
use crate::disk::{self, DiskAPI};
use crate::error::{Error, Result};
use crate::runtime::instance::InstanceContext;
use crate::runtime::sources::{
    quarantine_local_disks, quarantine_local_disks_preserving_bootstrap_routes, reconcile_local_disk_ids,
};
use crate::{
    disk::{
        DiskInfoOptions, DiskOption, DiskStore, FORMAT_CONFIG_FILE, MIGRATING_META_BUCKET, RUSTFS_META_BUCKET,
        error::DiskError,
        format::{FormatBackend, FormatErasureVersion, FormatMetaVersion, FormatV3},
    },
    layout::endpoints::Endpoints,
};
use futures::{stream, stream::StreamExt};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use tokio::io::AsyncReadExt;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

const LEGACY_FORMAT_READ_CONCURRENCY: usize = 64;
const FORMAT_DISK_IO_CONCURRENCY: usize = 64;
const LARGE_CLUSTER_FOLLOWER_PROBE_MIN_DISKS: usize = 256;
const STARTUP_FORMAT_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);
const LEGACY_FORMAT_BASE_MAX_BYTES: usize = 16 * 1024;
const LEGACY_FORMAT_MAX_BYTES_PER_DISK: usize = 64;

/// Pre-serialized `FormatV3` JSON template splitting around the 36-byte
/// `erasure.this` UUID so 4,096-drive clusters can both serialize and validate
/// byte-identical peer `format.json` payloads in O(1) without 16.8M redundant
/// JSON/UUID parses per node.
pub(super) struct FormatJsonTemplate {
    prefix: Vec<u8>,
    suffix: Vec<u8>,
}

impl FormatJsonTemplate {
    pub(super) fn from_reference(reference: &FormatV3) -> disk::error::Result<Self> {
        let mut sentinel = reference.clone();
        sentinel.erasure.this = Uuid::nil();
        let template = sentinel.to_json()?;
        let needle = "\"this\":\"00000000-0000-0000-0000-000000000000\"";
        let Some(pos) = template.find(needle) else {
            return Err(DiskError::CorruptedFormat);
        };
        let uuid_start = pos + "\"this\":\"".len();
        let uuid_end = uuid_start + 36;
        if template[uuid_end..].contains(needle) {
            return Err(DiskError::CorruptedFormat);
        }
        Ok(Self {
            prefix: template.as_bytes()[..uuid_start].to_vec(),
            suffix: template.as_bytes()[uuid_end..].to_vec(),
        })
    }

    pub(super) fn render_for_slot(&self, slot_id: Uuid) -> bytes::Bytes {
        let mut uuid_buf = Uuid::encode_buffer();
        let uuid_str = slot_id.as_hyphenated().encode_lower(&mut uuid_buf);
        let mut out = Vec::with_capacity(self.prefix.len() + uuid_str.len() + self.suffix.len());
        out.extend_from_slice(&self.prefix);
        out.extend_from_slice(uuid_str.as_bytes());
        out.extend_from_slice(&self.suffix);
        out.into()
    }

    fn try_parse_matching_slot(&self, raw: &[u8]) -> Option<Uuid> {
        let expected_len = self.prefix.len() + 36 + self.suffix.len();
        if raw.len() != expected_len {
            return None;
        }
        if &raw[..self.prefix.len()] != self.prefix.as_slice() {
            return None;
        }
        let uuid_end = self.prefix.len() + 36;
        if &raw[uuid_end..] != self.suffix.as_slice() {
            return None;
        }
        let uuid_str = std::str::from_utf8(&raw[self.prefix.len()..uuid_end]).ok()?;
        Uuid::parse_str(uuid_str).ok()
    }
}

#[allow(clippy::type_complexity)]
pub fn init_disks<'a>(
    instance_ctx: &'a InstanceContext,
    eps: &'a Endpoints,
    opt: &'a DiskOption,
) -> futures::future::BoxFuture<'a, (Vec<Option<DiskStore>>, Vec<Option<DiskError>>)> {
    Box::pin(async move {
        let count = eps.as_ref().len();
        let local_disk_map = instance_ctx.local_disk_map();
        let local_disks = local_disk_map.read().await;

        let mut tasks = Vec::with_capacity(count);
        for (index, ep) in eps.as_ref().iter().enumerate() {
            // Foundation disks may already serve RPC writes. Opening them again
            // with startup cleanup can move live staging out from under a writer.
            let registered = if ep.is_local {
                local_disks.get(&ep.to_string()).cloned().flatten()
            } else {
                None
            };
            tasks.push((index, ep.clone(), registered));
        }
        drop(local_disks);

        let mut res = vec![None; count];
        let mut errors = vec![None; count];

        let mut results = stream::iter(tasks.into_iter().map(|(index, ep, registered)| async move {
            let outcome = match registered {
                Some(disk) if disk.endpoint() == ep => Ok(disk),
                Some(_) => Err(DiskError::InconsistentDisk),
                None => crate::disk::new_disk_for_instance(instance_ctx, &ep, opt).await,
            };
            (index, outcome)
        }))
        .buffer_unordered(FORMAT_DISK_IO_CONCURRENCY);
        while let Some((index, result)) = results.next().await {
            match result {
                Ok(s) => {
                    res[index] = Some(s);
                }
                Err(e) => {
                    errors[index] = Some(e);
                }
            }
        }

        (res, errors)
    })
}

/// Initialize pool disk handles during staged topology reload without reading
/// or mutating live `instance_ctx.local_disk_map`.
pub(crate) async fn init_disks_with_staged_locals(
    instance_ctx: &InstanceContext,
    eps: &Endpoints,
    opt: &DiskOption,
    staged_locals: &std::collections::HashMap<String, Option<DiskStore>>,
) -> (Vec<Option<DiskStore>>, Vec<Option<DiskError>>) {
    let count = eps.as_ref().len();
    let mut res = vec![None; count];
    let mut errors = vec![None; count];

    #[allow(clippy::needless_collect)]
    let staged_tasks: Vec<(usize, crate::layout::endpoint::Endpoint, Option<Option<DiskStore>>)> = eps
        .as_ref()
        .iter()
        .enumerate()
        .map(|(index, ep)| {
            let staged = if ep.is_local {
                staged_locals.get(&ep.to_string()).cloned()
            } else {
                None
            };
            (index, ep.clone(), staged)
        })
        .collect();
    let mut results = stream::iter(staged_tasks.into_iter().map(|(index, ep, staged)| async move {
        let outcome = if ep.is_local {
            match staged {
                Some(Some(disk)) => Ok(disk),
                Some(None) => Err(DiskError::VolumeNotFound),
                None => Err(DiskError::DiskNotFound),
            }
        } else {
            crate::disk::new_disk_for_instance(instance_ctx, &ep, opt).await
        };
        (index, outcome)
    }))
    .buffer_unordered(FORMAT_DISK_IO_CONCURRENCY);
    while let Some((index, result)) = results.next().await {
        match result {
            Ok(s) => {
                res[index] = Some(s);
            }
            Err(e) => {
                errors[index] = Some(e);
            }
        }
    }

    (res, errors)
}

#[cfg(test)]
pub async fn connect_load_init_formats(
    first_disk: bool,
    disks: &mut [Option<DiskStore>],
    set_count: usize,
    set_drive_count: usize,
    deployment_id: Option<Uuid>,
) -> Result<FormatV3> {
    let instance_ctx = crate::runtime::global::current_ctx();
    connect_load_init_formats_with_instance_ctx(&instance_ctx, first_disk, disks, set_count, set_drive_count, deployment_id)
        .await
        .map(|loaded| loaded.format)
}

pub(crate) struct LoadedFormat {
    pub(crate) format: FormatV3,
    pub(crate) pool_meta_bootstrap_authority: PoolMetaBootstrapAuthority,
}

pub(crate) async fn connect_load_init_formats_with_instance_ctx(
    instance_ctx: &Arc<InstanceContext>,
    first_disk: bool,
    disks: &mut [Option<DiskStore>],
    set_count: usize,
    set_drive_count: usize,
    deployment_id: Option<Uuid>,
) -> Result<LoadedFormat> {
    connect_load_init_formats_inner(instance_ctx, first_disk, disks, set_count, set_drive_count, deployment_id, false).await
}

pub(crate) async fn connect_load_init_formats_staged(
    instance_ctx: &Arc<InstanceContext>,
    first_disk: bool,
    disks: &mut [Option<DiskStore>],
    set_count: usize,
    set_drive_count: usize,
    deployment_id: Option<Uuid>,
) -> Result<LoadedFormat> {
    connect_load_init_formats_inner(instance_ctx, first_disk, disks, set_count, set_drive_count, deployment_id, true).await
}

async fn connect_load_init_formats_inner(
    instance_ctx: &Arc<InstanceContext>,
    first_disk: bool,
    disks: &mut [Option<DiskStore>],
    set_count: usize,
    set_drive_count: usize,
    deployment_id: Option<Uuid>,
    staged_mode: bool,
) -> Result<LoadedFormat> {
    // Large-cluster cold-boot fast-path (BUG-NEW-12 / BUG-NEW-28):
    // When a non-first node (`!first_disk`) in a >=256-drive cluster sees either
    // its local drives unformatted or the elected creator still formatting the
    // pool (`disks[0]` or `disks.last()` is `UnformattedDisk`), avoid issuing an
    // O(N*D) 1M-RPC / 169 GiB storm while the elected creator is mid-format.
    if !first_disk && disks.len() >= LARGE_CLUSTER_FOLLOWER_PROBE_MIN_DISKS {
        let local_disks: Vec<&DiskStore> = disks.iter().flatten().filter(|d| d.is_local()).collect();
        let mut any_local_unformatted = false;
        let mut all_local_unformatted = !local_disks.is_empty();
        for local in &local_disks {
            let mut route = false;
            if matches!(
                load_format_erasure_observing_bootstrap_route(local, false, &mut route).await,
                Err(DiskError::UnformattedDisk)
            ) {
                any_local_unformatted = true;
            } else {
                all_local_unformatted = false;
            }
        }
        if any_local_unformatted {
            let first_unformatted = match disks.first().and_then(Option::as_ref) {
                Some(first_slot) => {
                    let mut route = false;
                    matches!(
                        load_format_erasure_observing_bootstrap_route(first_slot, false, &mut route).await,
                        Err(DiskError::UnformattedDisk)
                    )
                }
                None => false,
            };
            let last_unformatted = match disks.last().and_then(Option::as_ref) {
                Some(last_slot) => {
                    let mut route = false;
                    matches!(
                        load_format_erasure_observing_bootstrap_route(last_slot, false, &mut route).await,
                        Err(DiskError::UnformattedDisk)
                    )
                }
                None => false,
            };
            if (all_local_unformatted && first_unformatted) || last_unformatted {
                return Err(Error::NotFirstDisk);
            }
        } else if let Some(last_slot) = disks.last().and_then(Option::as_ref) {
            let mut route = false;
            if matches!(
                load_format_erasure_observing_bootstrap_route(last_slot, false, &mut route).await,
                Err(DiskError::UnformattedDisk)
            ) {
                return Err(Error::NotFirstDisk);
            }
        }
        // Spread the initial full-quorum format load across followers on wide
        // clusters so hundreds of nodes do not pull 661 MiB of `format.json`
        // in lockstep on the exact same millisecond after `first_disk` finishes
        // or during a simultaneous 256-node warm restart.
        let stagger_window_ms = if any_local_unformatted { 8_000 } else { 15_000 };
        let stagger_ms = (Uuid::new_v4().as_u128() as u64) % stagger_window_ms;
        tokio::time::sleep(std::time::Duration::from_millis(stagger_ms)).await;
    } else if first_disk && disks.len() >= LARGE_CLUSTER_FOLLOWER_PROBE_MIN_DISKS {
        // On a simultaneous large-cluster warm restart (first local disk already
        // formatted), apply a short stagger so `first_disk` does not collide with
        // peers still completing shutdown. Fresh cold boot remains immediate.
        if let Some(first_slot) = disks.first().and_then(Option::as_ref) {
            let mut route = false;
            if load_format_erasure_observing_bootstrap_route(first_slot, false, &mut route)
                .await
                .is_ok()
            {
                let stagger_ms = (Uuid::new_v4().as_u128() as u64) % 5_000;
                tokio::time::sleep(std::time::Duration::from_millis(stagger_ms)).await;
            }
        }
    }

    let (formats, errs, unformatted_bootstrap_routes) = load_format_erasure_all_observing_bootstrap_routes(disks, false).await;

    check_disk_fatal_errs(&errs)?;
    // Only the elected pool creator may replay a complete durable format plan.
    // Absence of pool metadata or an orphaned format temp file grants no authority.
    if first_disk
        && let Some(format) = resume_format_bootstrap(
            instance_ctx,
            disks,
            &formats,
            &errs,
            set_count,
            set_drive_count,
            deployment_id,
            staged_mode,
        )
        .await?
    {
        return Ok(LoadedFormat {
            format,
            pool_meta_bootstrap_authority: PoolMetaBootstrapAuthority::Fresh,
        });
    }

    // Transient network errors still follow the first-node wait path so peers
    // can come online, but they are never fresh-cluster authority below.
    let all_unformatted = errs.iter().all(is_unformatted_or_transient_network);
    // Fresh-cluster authority requires a response from every configured disk.
    // A transiently unreachable peer may belong to an existing cluster and
    // must never be treated as proof that the topology is new.
    let fresh_bootstrap_proven = should_init_erasure_disks(&errs);
    let formats_present = formats.iter().flatten().count();
    let mut format_quorum = (formats_present > 0).then(|| select_format_erasure_in_quorum(&formats, 0));
    // A resized pool may never reach quorum under its new endpoint count.
    // Diagnose a valid, unambiguous stored layout before migration or waiting.
    // A healthy quorum still takes precedence over foreign minority formats;
    // conflicting or malformed observations retain their existing error path.
    if format_quorum.as_ref().is_some_and(Result::is_err)
        && let Some(reference) = formats.iter().flatten().next()
        && formats.iter().flatten().all(|format| {
            format.shared_identity() == reference.shared_identity()
                && reference.erasure.sets.iter().flatten().any(|id| *id == format.erasure.this)
        })
        && let Err(err @ (Error::UnsupportedSnsdExpansion { .. } | Error::PoolTopologyMismatch { .. })) =
            check_format_erasure_value_for_topology(reference, formats.len(), set_drive_count)
    {
        return Err(err);
    }
    if format_quorum.as_ref().is_none_or(Result::is_err)
        && errs.iter().any(|error| {
            matches!(
                error,
                Some(DiskError::InconsistentDisk | DiskError::CorruptedFormat | DiskError::CorruptedBackend)
            )
        })
    {
        return Err(Error::CorruptedFormat);
    }
    let native_read_candidate = if matches!(format_quorum, Some(Err(Error::ErasureReadQuorum))) {
        select_existing_format_read_quorum(&formats, &errs, set_drive_count)
    } else {
        None
    };
    let partial_native_with_blanks = formats_present > 0
        && errs.iter().any(|error| matches!(error, Some(DiskError::UnformattedDisk)))
        && format_quorum.as_ref().is_some_and(Result::is_err);
    let resumable_partial_migration = partial_native_with_blanks
        && formats.iter().zip(&errs).all(|(format, error)| {
            format.is_some() || matches!(error, Some(DiskError::UnformattedDisk | DiskError::DiskNotFound))
        });

    let allow_migration = first_disk && (all_unformatted || resumable_partial_migration);
    if partial_native_with_blanks && !allow_migration && native_read_candidate.is_none() {
        return Err(Error::ErasureReadQuorum);
    }
    if allow_migration || (partial_native_with_blanks && native_read_candidate.is_some()) {
        info!(all_unformatted, resumable_partial_migration, "checking for a legacy storage format");
        let mode = match native_read_candidate.as_ref() {
            Some((reference, _)) => LegacyFormatMode::NativeRead {
                reference,
                native_errors: &errs,
                allow_migration,
            },
            None => LegacyFormatMode::Migration,
        };
        match try_migrate_format(disks, &formats, set_count, set_drive_count, mode).await {
            Ok(LegacyFormatOutcome::Migrated { format, quorum_members }) => {
                info!("Migrated format from MinIO config");
                retain_format_quorum_members_with_mode(
                    instance_ctx,
                    disks,
                    &format,
                    &quorum_members,
                    None,
                    set_drive_count,
                    staged_mode,
                )
                .await?;
                return Ok(LoadedFormat {
                    format: *format,
                    pool_meta_bootstrap_authority: PoolMetaBootstrapAuthority::LegacyAdoption,
                });
            }
            Ok(LegacyFormatOutcome::Incompatible) => {
                error!(
                    event = "legacy_format_migration_rejected",
                    component = "ecstore",
                    subsystem = "store_init",
                    state = "incompatible",
                    "detected MinIO format.json but could not migrate it safely"
                );
                return Err(Error::CorruptedFormat);
            }
            Ok(LegacyFormatOutcome::None | LegacyFormatOutcome::ReadCompatible) => {}
            Err(e) => return Err(e),
        }
        if first_disk && fresh_bootstrap_proven {
            let fm = init_format_erasure_with_mode(instance_ctx, disks, set_count, set_drive_count, deployment_id, staged_mode)
                .await?;
            return Ok(LoadedFormat {
                format: fm,
                pool_meta_bootstrap_authority: PoolMetaBootstrapAuthority::Fresh,
            });
        }
    }

    // Resolve legacy migration before admitting native reads. Blank replacement
    // slots contribute no votes and receive no formatting/bootstrap authority.
    if let Some((format, members)) = native_read_candidate {
        retain_format_quorum_members_with_mode(
            instance_ctx,
            disks,
            &format,
            &members,
            Some(&unformatted_bootstrap_routes),
            set_drive_count,
            staged_mode,
        )
        .await?;
        // Loading an existing format grants no authority to initialize pool
        // metadata or migrate formats. The persisted storage classes and each
        // object's EC metadata still determine service and operation quorums.
        return Ok(LoadedFormat {
            format,
            pool_meta_bootstrap_authority: PoolMetaBootstrapAuthority::None,
        });
    }
    info!(
        "first_disk: {}, should_init_erasure_disks: {}",
        first_disk,
        should_init_erasure_disks(&errs)
    );

    let unformatted = errs.iter().filter(|e| is_unformatted_or_transient_network(e)).count() > (errs.len() / 2);
    if unformatted && !first_disk {
        return Err(Error::NotFirstDisk);
    }

    if unformatted && first_disk {
        return Err(Error::FirstDiskWait);
    }

    let (fm, quorum_members) = match format_quorum.take() {
        Some(result) => result?,
        None => select_format_erasure_in_quorum(&formats, 0)?,
    };
    check_format_erasure_value_for_topology(&fm, formats.len(), set_drive_count)?;
    retain_format_quorum_members_with_mode(
        instance_ctx,
        disks,
        &fm,
        &quorum_members,
        Some(&unformatted_bootstrap_routes),
        set_drive_count,
        staged_mode,
    )
    .await?;

    // Only the elected pool creator (`first_disk`) can exercise legacy MinIO
    // pool-metadata adoption authority. Skipping this probe on non-first nodes
    // eliminates >1M redundant `.minio.sys/format.json` RPCs during 4,096-drive
    // startup (BUG-NEW-27).
    let pool_meta_bootstrap_authority = if first_disk {
        verified_legacy_adoption_source(disks, &formats, set_count, set_drive_count).await?
    } else {
        PoolMetaBootstrapAuthority::None
    };

    Ok(LoadedFormat {
        format: fm,
        pool_meta_bootstrap_authority,
    })
}

async fn verified_legacy_adoption_source(
    disks: &[Option<DiskStore>],
    rustfs_formats: &[Option<FormatV3>],
    set_count: usize,
    set_drive_count: usize,
) -> Result<PoolMetaBootstrapAuthority> {
    match try_migrate_format(disks, rustfs_formats, set_count, set_drive_count, LegacyFormatMode::Migration).await {
        Ok(LegacyFormatOutcome::Migrated { .. }) => Ok(PoolMetaBootstrapAuthority::LegacyAdoption),
        Ok(LegacyFormatOutcome::None | LegacyFormatOutcome::ReadCompatible | LegacyFormatOutcome::Incompatible) => {
            Ok(PoolMetaBootstrapAuthority::None)
        }
        Err(err) => {
            debug!(
                error = %err,
                "legacy adoption proof skipped because legacy format verification failed"
            );
            Ok(PoolMetaBootstrapAuthority::None)
        }
    }
}

#[allow(dead_code)]
pub(super) async fn retain_format_quorum_members(
    instance_ctx: &Arc<InstanceContext>,
    disks: &mut [Option<DiskStore>],
    format: &FormatV3,
    quorum_members: &[bool],
    unformatted_bootstrap_routes: Option<&[bool]>,
    set_drive_count: usize,
) -> Result<()> {
    retain_format_quorum_members_with_mode(
        instance_ctx,
        disks,
        format,
        quorum_members,
        unformatted_bootstrap_routes,
        set_drive_count,
        false,
    )
    .await
}

pub(super) async fn retain_format_quorum_members_with_mode(
    instance_ctx: &Arc<InstanceContext>,
    disks: &mut [Option<DiskStore>],
    format: &FormatV3,
    quorum_members: &[bool],
    unformatted_bootstrap_routes: Option<&[bool]>,
    set_drive_count: usize,
    staged_mode: bool,
) -> Result<()> {
    if set_drive_count == 0
        || quorum_members.len() != disks.len()
        || unformatted_bootstrap_routes.is_some_and(|routes| routes.len() != disks.len())
    {
        return Err(Error::CorruptedFormat);
    }

    let pool_idx = if staged_mode {
        None
    } else {
        disks
            .iter()
            .flatten()
            .map(|disk| disk.endpoint().pool_idx)
            .find_map(|pool_idx| usize::try_from(pool_idx).ok())
    };
    let registered_endpoints = if let Some(pool_idx) = pool_idx {
        instance_ctx
            .local_disk_set_drives()
            .read()
            .await
            .get(pool_idx)
            .map(|sets| {
                sets.iter()
                    .flat_map(|set| set.iter())
                    .map(|disk| disk.as_ref().map(|disk| disk.endpoint()))
                    .collect::<Vec<_>>()
            })
            .filter(|endpoints| endpoints.len() == disks.len())
    } else {
        None
    };
    let endpoints = disks
        .iter()
        .enumerate()
        .map(|(index, disk)| {
            disk.as_ref()
                .map(|disk| disk.endpoint())
                .or_else(|| registered_endpoints.as_ref()?.get(index)?.clone())
        })
        .collect::<Vec<_>>();

    let mut member_disk_ids = vec![None; disks.len()];
    let mut local_pool_endpoints = Vec::new();
    let mut selected_local_disk_ids = Vec::new();
    let mut quarantined_endpoints = Vec::new();
    let mut bootstrap_routes = Vec::new();
    for (index, ((disk, endpoint), belongs_to_quorum)) in disks.iter().zip(&endpoints).zip(quorum_members).enumerate() {
        if let Some(endpoint) = endpoint.as_ref().filter(|endpoint| endpoint.is_local) {
            local_pool_endpoints.push(endpoint.to_string());
            if !belongs_to_quorum {
                quarantined_endpoints.push(endpoint.clone());
                // An elected formatter may still be publishing this disk.
                // Preserve only its explicitly unformatted bootstrap path;
                // every service and voting slot remains quarantined.
                if unformatted_bootstrap_routes.is_some_and(|routes| routes[index]) {
                    bootstrap_routes.push(endpoint.clone());
                }
            }
        }
        if !belongs_to_quorum {
            continue;
        }
        let disk = disk.as_ref().ok_or(Error::CorruptedFormat)?;
        let disk_id = format
            .erasure
            .sets
            .get(index / set_drive_count)
            .and_then(|set| set.get(index % set_drive_count))
            .copied()
            .ok_or(Error::CorruptedFormat)?;
        member_disk_ids[index] = Some(disk_id);
        if disk.is_local() {
            selected_local_disk_ids.push((disk_id, disk.endpoint().to_string()));
        }
    }
    if !staged_mode {
        if bootstrap_routes.is_empty() {
            quarantine_local_disks(instance_ctx, &quarantined_endpoints).await?;
        } else {
            quarantine_local_disks_preserving_bootstrap_routes(instance_ctx, &quarantined_endpoints, &bootstrap_routes).await?;
        }
    }

    for (disk, disk_id) in disks.iter().zip(member_disk_ids) {
        if let Some(disk) = disk {
            if staged_mode {
                // During staged reload, update only the wrapper's in-memory ID
                // without mutating `instance_ctx.local_disk_id_map` before cutover.
                disk.set_disk_id(disk_id).await?;
            } else {
                disk.set_disk_id_state(disk_id).await?;
            }
        }
    }
    if !staged_mode {
        reconcile_local_disk_ids(instance_ctx, &local_pool_endpoints, &selected_local_disk_ids).await;
    }
    for (disk, belongs_to_quorum) in disks.iter_mut().zip(quorum_members) {
        if !belongs_to_quorum {
            *disk = None;
        }
    }
    Ok(())
}

pub fn should_init_erasure_disks(errs: &[Option<DiskError>]) -> bool {
    count_errs(errs, &DiskError::UnformattedDisk) == errs.len()
}

/// Returns `true` for errors that stay on the first-node wait path. This is not
/// fresh-cluster proof; only [`should_init_erasure_disks`] grants that.
fn is_unformatted_or_transient_network(err: &Option<DiskError>) -> bool {
    matches!(err, Some(DiskError::UnformattedDisk)) || err.as_ref().is_some_and(is_network_like_disk_error)
}

pub fn check_disk_fatal_errs(errs: &[Option<DiskError>]) -> disk::error::Result<()> {
    if count_errs(errs, &DiskError::UnsupportedDisk) == errs.len() {
        return Err(DiskError::UnsupportedDisk);
    }

    if count_errs(errs, &DiskError::FileAccessDenied) == errs.len() {
        return Err(DiskError::FileAccessDenied);
    }

    if count_errs(errs, &DiskError::DiskNotDir) == errs.len() {
        return Err(DiskError::DiskNotDir);
    }

    Ok(())
}

#[allow(dead_code)]
async fn init_format_erasure(
    instance_ctx: &Arc<InstanceContext>,
    disks: &mut [Option<DiskStore>],
    set_count: usize,
    set_drive_count: usize,
    deployment_id: Option<Uuid>,
) -> Result<FormatV3> {
    init_format_erasure_with_mode(instance_ctx, disks, set_count, set_drive_count, deployment_id, false).await
}

async fn init_format_erasure_with_mode(
    instance_ctx: &Arc<InstanceContext>,
    disks: &mut [Option<DiskStore>],
    set_count: usize,
    set_drive_count: usize,
    deployment_id: Option<Uuid>,
    staged_mode: bool,
) -> Result<FormatV3> {
    let mut fm = FormatV3::new(set_count, set_drive_count);
    if let Some(id) = deployment_id {
        fm.id = id;
    }

    let is_large_cluster = disks.len() >= LARGE_CLUSTER_FOLLOWER_PROBE_MIN_DISKS;
    if let Err(err) = write_format_bootstrap_intents_from_reference(disks, &fm).await {
        if is_large_cluster && is_transient_format_bootstrap_error(&err) {
            warn!(error = %err, disks = disks.len(), "transient network error writing format bootstrap intents; retrying");
            return Err(Error::FirstDiskWait);
        }
        return Err(err);
    }
    if let Err(err) = write_format_file_all_from_reference(disks, &fm).await {
        if is_large_cluster && is_network_like_disk_error(&err) {
            warn!(error = %err, disks = disks.len(), "transient network error writing format.json; retrying");
            return Err(Error::FirstDiskWait);
        }
        return Err(err.into());
    }
    let mut format = fm;
    format.erasure.this = Uuid::nil();
    format.disk_info = None;
    let quorum_members = vec![true; disks.len()];
    retain_format_quorum_members_with_mode(instance_ctx, disks, &format, &quorum_members, None, set_drive_count, staged_mode)
        .await?;
    Ok(format)
}

fn is_transient_format_bootstrap_error(err: &Error) -> bool {
    matches!(
        err,
        Error::Io(_) | Error::FaultyRemoteDisk | Error::FaultyDisk | Error::Timeout | Error::DiskNotFound
    )
}

/// Outcome of attempting to migrate an on-disk MinIO `format.json`.
enum LegacyFormatOutcome {
    /// A compatible MinIO format was found and migrated into RustFS format files.
    /// Boxed to keep the enum small (`FormatV3` is large; the others are unit variants).
    Migrated {
        format: Box<FormatV3>,
        quorum_members: Vec<bool>,
    },
    /// A MinIO `format.json` was present but could not be migrated (topology /
    /// version mismatch, or a parse failure). The caller must decide how to
    /// proceed; creating a fresh format would leave the legacy objects unreadable.
    Incompatible,
    /// Observed legacy formats agree with the native read quorum, without granting writer authority.
    ReadCompatible,
    /// No MinIO `format.json` was present on any disk (a normal fresh install).
    None,
}

/// Native reads validate observed legacy identities without electing a migration writer.
enum LegacyFormatMode<'a> {
    Migration,
    NativeRead {
        reference: &'a FormatV3,
        native_errors: &'a [Option<DiskError>],
        allow_migration: bool,
    },
}

/// Tries to migrate an on-disk MinIO `format.json` into RustFS format files.
///
/// Returns [`LegacyFormatOutcome`] describing whether a legacy format was present
/// and, if so, whether it was compatible. `Err` is returned for read or persist
/// failures that prevent a conclusive migration decision. Native read admission
/// checks every observed legacy format against its existing layout and tolerates
/// unavailable nonvoters. Migration requires complete observations and a strict majority.
async fn try_migrate_format(
    disks: &[Option<DiskStore>],
    rustfs_formats: &[Option<FormatV3>],
    set_count: usize,
    set_drive_count: usize,
    mode: LegacyFormatMode<'_>,
) -> Result<LegacyFormatOutcome> {
    let (native_reference, native_errors, allow_migration) = match mode {
        LegacyFormatMode::Migration => (None, None, true),
        LegacyFormatMode::NativeRead {
            reference,
            native_errors,
            allow_migration,
        } => (Some(reference), Some(native_errors), allow_migration),
    };
    let legacy_format_max_bytes = legacy_format_max_bytes(disks.len())?;
    let mut legacy_seen = false;
    let mut invalid_legacy_format = false;
    let mut read_error: Option<Error> = None;
    let mut unavailable_error = None;
    let mut legacy_formats = vec![None; disks.len()];

    let reads = stream::iter(
        disks
            .iter()
            .cloned()
            .enumerate()
            .map(|(index, disk): (usize, Option<DiskStore>)| async move {
                let Some(disk) = disk else {
                    return (index, None);
                };
                // Native format loading already proved this peer unavailable.
                // Reuse that observation and keep it ineligible for migration.
                if let Some(error) = native_errors.and_then(|errors| errors.get(index)).and_then(Option::as_ref)
                    && is_network_like_disk_error(error)
                {
                    return (index, Some(Err(error.clone())));
                }
                let reader = match tokio::time::timeout(
                    STARTUP_FORMAT_READ_TIMEOUT,
                    disk.read_format_control(MIGRATING_META_BUCKET, FORMAT_CONFIG_FILE),
                )
                .await
                {
                    Ok(Ok(reader)) => reader,
                    Ok(Err(DiskError::FileNotFound | DiskError::VolumeNotFound)) => return (index, None),
                    Ok(Err(err)) => return (index, Some(Err(err))),
                    Err(_) => return (index, Some(Err(DiskError::Timeout))),
                };
                let data = match read_legacy_format_bytes(reader, legacy_format_max_bytes).await {
                    Ok(data) => data,
                    Err(err) => return (index, Some(Err(err))),
                };
                if data.is_empty() {
                    return (index, Some(Ok(None)));
                }

                match FormatV3::try_from(data.as_slice()) {
                    Ok(format) => (index, Some(Ok(Some(format)))),
                    Err(err) => {
                        warn!(
                            event = "legacy_format_decode_failed",
                            component = "ecstore",
                            subsystem = "store_init",
                            disk_index = index,
                            error = %err,
                            "failed to decode legacy storage format"
                        );
                        (index, Some(Ok(None)))
                    }
                }
            }),
    )
    .buffer_unordered(LEGACY_FORMAT_READ_CONCURRENCY);
    tokio::pin!(reads);
    while let Some((index, read)) = reads.next().await {
        let Some(read) = read else {
            continue;
        };
        legacy_seen = true;
        match read {
            Ok(Some(format)) => legacy_formats[index] = Some(format),
            Ok(None) => invalid_legacy_format = true,
            Err(err) if native_reference.is_some() && is_network_like_disk_error(&err) => {
                unavailable_error.get_or_insert(err);
            }
            Err(err) => {
                read_error.get_or_insert_with(|| err.into());
            }
        }
    }

    if let Some(err) = read_error {
        return Err(err);
    }
    if !legacy_seen {
        return Ok(LegacyFormatOutcome::None);
    }
    if invalid_legacy_format {
        return Ok(LegacyFormatOutcome::Incompatible);
    }

    if let Some(reference) = native_reference {
        if !formats_match_reference_slots(&legacy_formats, reference, 0) {
            return Ok(LegacyFormatOutcome::Incompatible);
        }
        if !allow_migration || unavailable_error.is_some() || legacy_formats.iter().flatten().count() <= disks.len() / 2 {
            return Ok(LegacyFormatOutcome::ReadCompatible);
        }
    }

    let format = match get_format_erasure_in_quorum(&legacy_formats, 0) {
        Ok(format) => format,
        Err(_) => return Ok(LegacyFormatOutcome::Incompatible),
    };
    if format.erasure.sets.len() != set_count
        || check_format_erasure_value_for_topology(&format, disks.len(), set_drive_count).is_err()
        || !formats_match_reference_slots(&legacy_formats, &format, 0)
        || !formats_match_reference_slots(rustfs_formats, &format, 0)
    {
        return Ok(LegacyFormatOutcome::Incompatible);
    }

    let mut formats_to_write = vec![None; disks.len()];
    for (index, disk) in disks.iter().enumerate() {
        if disk.is_some() {
            let mut disk_format = format.clone();
            disk_format.erasure.this = format.erasure.sets[index / set_drive_count][index % set_drive_count];
            formats_to_write[index] = Some(disk_format);
        }
    }

    let mut write_error = None;
    {
        #[allow(clippy::needless_collect)]
        let pending_writes: Vec<(DiskStore, FormatV3)> = disks
            .iter()
            .zip(&formats_to_write)
            .zip(rustfs_formats)
            .filter_map(|((disk, format), existing)| {
                if existing.is_some() {
                    return None;
                }
                Some((disk.clone()?, format.clone()?))
            })
            .collect();
        let writes = stream::iter(
            pending_writes
                .into_iter()
                .map(|(disk, format)| async move { write_format_file(&disk, &format).await }),
        )
        .buffer_unordered(FORMAT_DISK_IO_CONCURRENCY);
        tokio::pin!(writes);
        while let Some(result) = writes.next().await {
            if let Err(error) = result {
                write_error.get_or_insert(error);
            }
        }
    }
    let (persisted_formats, persisted_errors) = load_format_erasure_all(disks, false).await;
    let Some((persisted_format, quorum_members)) =
        select_persisted_migration_format(&persisted_formats, persisted_errors, &format, set_drive_count, write_error)?
    else {
        return Ok(LegacyFormatOutcome::Incompatible);
    };

    Ok(LegacyFormatOutcome::Migrated {
        format: Box::new(persisted_format),
        quorum_members,
    })
}

fn select_persisted_migration_format(
    persisted_formats: &[Option<FormatV3>],
    persisted_errors: Vec<Option<DiskError>>,
    reference: &FormatV3,
    set_drive_count: usize,
    write_error: Option<DiskError>,
) -> Result<Option<(FormatV3, Vec<bool>)>> {
    if !formats_match_reference_slots(persisted_formats, reference, 0) {
        return Ok(None);
    }
    let quorum_error = match select_format_erasure_in_quorum(persisted_formats, 0) {
        Ok((format, quorum_members)) => {
            check_format_erasure_value_for_topology(&format, persisted_formats.len(), set_drive_count)?;
            return Ok(Some((format, quorum_members)));
        }
        Err(error) => error,
    };
    if let Some(error) = persisted_errors
        .into_iter()
        .flatten()
        .find(|error| !matches!(error, DiskError::UnformattedDisk | DiskError::DiskNotFound))
    {
        return match error {
            DiskError::CorruptedFormat | DiskError::CorruptedBackend | DiskError::InconsistentDisk => Ok(None),
            error => Err(error.into()),
        };
    }
    Err(write_error.map_or(quorum_error, Into::into))
}

pub(super) fn legacy_format_max_bytes(disk_count: usize) -> Result<usize> {
    disk_count
        .checked_mul(LEGACY_FORMAT_MAX_BYTES_PER_DISK)
        .and_then(|size| size.checked_add(LEGACY_FORMAT_BASE_MAX_BYTES))
        .ok_or_else(|| Error::other("legacy format size limit overflow"))
}

pub(super) async fn read_legacy_format_bytes(
    reader: impl tokio::io::AsyncRead + Unpin,
    max_bytes: usize,
) -> disk::error::Result<Vec<u8>> {
    let read_limit = max_bytes.checked_add(1).ok_or(DiskError::CorruptedFormat)?;
    let mut data = Vec::with_capacity(read_limit.min(64 * 1024));
    reader
        .take(u64::try_from(read_limit).map_err(|_| DiskError::CorruptedFormat)?)
        .read_to_end(&mut data)
        .await?;
    if data.len() > max_bytes {
        return Err(DiskError::CorruptedFormat);
    }
    Ok(data)
}

pub(crate) fn formats_match_reference_slots(formats: &[Option<FormatV3>], reference: &FormatV3, slot_offset: usize) -> bool {
    let Ok(set_drive_count) = validate_format_erasure_layout(reference) else {
        return false;
    };

    formats.iter().enumerate().all(|(index, format)| {
        format.as_ref().is_none_or(|format| {
            format.shared_identity() == reference.shared_identity()
                && slot_offset
                    .checked_add(index)
                    .and_then(|slot| {
                        reference
                            .erasure
                            .sets
                            .get(slot / set_drive_count)
                            .and_then(|set| set.get(slot % set_drive_count))
                    })
                    .is_some_and(|expected| *expected == format.erasure.this)
        })
    })
}

pub fn get_format_erasure_in_quorum(formats: &[Option<FormatV3>], slot_offset: usize) -> Result<FormatV3> {
    select_format_erasure_in_quorum(formats, slot_offset).map(|(format, _)| format)
}

/// Load a consistent existing layout with enough members per set to read the
/// max-parity system metadata containing the persisted storage classes. This
/// is not object-read admission: STANDARD, RRS and historical objects can have
/// different EC layouts, which are validated after this bootstrap read.
/// Format migration and healing still use strict-majority election.
fn select_existing_format_read_quorum(
    formats: &[Option<FormatV3>],
    errors: &[Option<DiskError>],
    set_drive_count: usize,
) -> Option<(FormatV3, Vec<bool>)> {
    if set_drive_count == 0 || formats.is_empty() || formats.len() != errors.len() {
        return None;
    }
    let metadata_parity = set_drive_count / 2;
    let metadata_read_quorum = set_drive_count - metadata_parity;
    let reference = formats.iter().flatten().next()?;
    if !formats_match_reference_slots(formats, reference, 0)
        || check_format_erasure_value_for_topology(reference, formats.len(), set_drive_count).is_err()
        || formats.iter().zip(errors).any(|(format, error)| match (format, error) {
            (Some(_), None) => false,
            (None, Some(DiskError::DiskNotFound | DiskError::UnformattedDisk)) => false,
            (None, Some(error)) => !is_network_like_disk_error(error),
            _ => true,
        })
        || formats
            .chunks(set_drive_count)
            .any(|set| set.iter().flatten().count() < metadata_read_quorum)
    {
        return None;
    }

    let mut format = reference.clone();
    format.erasure.this = Uuid::nil();
    format.disk_info = None;
    Some((format, formats.iter().map(Option::is_some).collect()))
}

pub(crate) fn select_format_erasure_in_quorum(formats: &[Option<FormatV3>], slot_offset: usize) -> Result<(FormatV3, Vec<bool>)> {
    let mut candidates = HashMap::new();
    let formats_present = formats.iter().flatten().count();
    let required_votes = formats.len() / 2 + 1;

    for (index, format) in formats
        .iter()
        .enumerate()
        .filter_map(|(index, format)| Some((index, format.as_ref()?)))
    {
        let Some(slot) = slot_offset.checked_add(index) else {
            continue;
        };
        let (representative, set_drive_count, member_indices) = candidates
            .entry(format.shared_identity())
            .or_insert_with(|| (format, validate_format_erasure_layout(format).ok(), Vec::new()));
        let Some(set_drive_count) = *set_drive_count else {
            continue;
        };
        if representative
            .erasure
            .sets
            .get(slot / set_drive_count)
            .and_then(|set| set.get(slot % set_drive_count))
            .is_some_and(|expected| *expected == format.erasure.this)
        {
            member_indices.push(index);
        }
    }

    let candidate_groups = candidates
        .values()
        .filter(|(_, _, member_indices)| !member_indices.is_empty())
        .count();
    let log_quorum_failure = |max_votes| {
        warn!(
            event = "format_quorum_failed",
            component = "ecstore",
            subsystem = "store_init",
            state = "rejected",
            formats_total = formats.len(),
            formats_present,
            candidate_groups,
            max_votes,
            required_votes,
            "storage format quorum not reached"
        );
    };
    let Some((format, _, member_indices)) = candidates
        .into_values()
        .max_by_key(|(_, _, member_indices)| member_indices.len())
    else {
        log_quorum_failure(0);
        return Err(Error::ErasureReadQuorum);
    };

    let max_count = member_indices.len();
    if max_count < required_votes {
        log_quorum_failure(max_count);
        return Err(Error::ErasureReadQuorum);
    }

    let mut format = (*format).clone();
    format.erasure.this = Uuid::nil();
    format.disk_info = None;

    let mut member_mask = vec![false; formats.len()];
    for index in member_indices {
        member_mask[index] = true;
    }

    Ok((format, member_mask))
}

pub fn check_format_erasure_values(
    formats: &[Option<FormatV3>],
    // disks: &Vec<Option<DiskStore>>,
    set_drive_count: usize,
) -> Result<()> {
    let mut checked_identities = HashSet::new();
    for format in formats.iter().flatten() {
        // `shared_identity` contains every persisted field inspected by the
        // validators; only the per-slot UUID and runtime-only disk info differ.
        if checked_identities.insert(format.shared_identity()) {
            check_format_erasure_value_for_topology(format, formats.len(), set_drive_count)?;
        }
    }
    Ok(())
}

fn check_format_erasure_value_for_topology(format: &FormatV3, format_count: usize, set_drive_count: usize) -> Result<()> {
    let set_drive_count_in_format = validate_format_erasure_layout(format)?;
    let format_drive_count = format
        .erasure
        .sets
        .len()
        .checked_mul(set_drive_count_in_format)
        .ok_or_else(|| Error::other("erasure set drive count overflow"))?;
    if format_drive_count == 1 && format_count > 1 {
        return Err(Error::UnsupportedSnsdExpansion {
            configured_drives: format_count,
        });
    }
    if format_count != format_drive_count || set_drive_count_in_format != set_drive_count {
        return Err(Error::PoolTopologyMismatch {
            stored_drives: format_drive_count,
            stored_set_drive_count: set_drive_count_in_format,
            configured_drives: format_count,
            configured_set_drive_count: set_drive_count,
        });
    }
    Ok(())
}

fn check_format_erasure_value(format: &FormatV3) -> Result<()> {
    if format.version != FormatMetaVersion::V1 {
        return Err(Error::other("invalid FormatMetaVersion"));
    }

    if !matches!(format.format, FormatBackend::Erasure | FormatBackend::ErasureSingle) {
        return Err(Error::other("invalid FormatBackend"));
    }

    if format.id.is_nil() || format.id == Uuid::max() {
        return Err(Error::other("invalid deployment ID"));
    }

    if format.erasure.version != FormatErasureVersion::V3 {
        return Err(Error::other("invalid FormatErasureVersion"));
    }
    Ok(())
}

fn validate_format_erasure_layout(format: &FormatV3) -> Result<usize> {
    check_format_erasure_value(format)?;

    let set_drive_count = format
        .erasure
        .sets
        .first()
        .map(Vec::len)
        .filter(|count| *count > 0)
        .ok_or_else(|| Error::other("erasure.sets must contain at least one drive"))?;
    if format.erasure.sets.iter().any(|set| set.len() != set_drive_count) {
        return Err(Error::other("erasure.sets must be rectangular"));
    }
    let drive_count = format
        .erasure
        .sets
        .len()
        .checked_mul(set_drive_count)
        .ok_or_else(|| Error::other("erasure set drive count overflow"))?;
    let mut disk_ids = HashSet::with_capacity(drive_count);

    for disk_id in format.erasure.sets.iter().flatten() {
        if disk_id.is_nil() || *disk_id == Uuid::max() {
            return Err(Error::other("erasure.sets contains an invalid disk UUID"));
        }
        if !disk_ids.insert(*disk_id) {
            return Err(Error::other("erasure.sets contains a duplicate disk UUID"));
        }
    }

    Ok(set_drive_count)
}

// load_format_erasure_all reads all format.json files
#[allow(clippy::type_complexity)]
pub fn load_format_erasure_all(
    disks: &[Option<DiskStore>],
    heal: bool,
) -> futures::future::BoxFuture<'_, (Vec<Option<FormatV3>>, Vec<Option<DiskError>>)> {
    Box::pin(async move {
        let (formats, errors, _) = load_format_erasure_all_observing_bootstrap_routes(disks, heal).await;
        (formats, errors)
    })
}

async fn load_format_erasure_all_observing_bootstrap_routes(
    disks: &[Option<DiskStore>],
    heal: bool,
) -> (Vec<Option<FormatV3>>, Vec<Option<DiskError>>, Vec<bool>) {
    let count = disks.len();
    let mut datas = vec![None; count];
    let mut errors = vec![None; count];
    let mut unformatted_bootstrap_routes = vec![false; count];
    let template_cache: Arc<std::sync::OnceLock<(FormatV3, FormatJsonTemplate)>> = Arc::new(std::sync::OnceLock::new());

    let mut results = stream::iter(disks.iter().cloned().enumerate().map(|(index, disk)| {
        let template_cache = Arc::clone(&template_cache);
        async move {
            let mut unformatted_bootstrap_route = false;
            let result = if let Some(disk) = disk.as_ref() {
                load_format_erasure_observing_bootstrap_route_with_template(
                    disk,
                    heal,
                    &mut unformatted_bootstrap_route,
                    Some(&template_cache),
                )
                .await
            } else {
                Err(DiskError::DiskNotFound)
            };
            (index, result, unformatted_bootstrap_route)
        }
    }))
    .buffer_unordered(FORMAT_DISK_IO_CONCURRENCY);

    while let Some((index, result, unformatted_bootstrap_route)) = results.next().await {
        unformatted_bootstrap_routes[index] = unformatted_bootstrap_route;
        match result {
            Ok(s) => {
                datas[index] = Some(s);
            }
            Err(e) => {
                errors[index] = Some(e);
            }
        }
    }

    // Log aggregation summary of format load results
    let ok_count = errors.iter().filter(|e| e.is_none()).count();
    let err_count = errors.iter().filter(|e| e.is_some()).count();
    // Count occurrences of each unique error
    let mut err_counts: HashMap<String, usize> = HashMap::new();
    for err in errors.iter().flatten() {
        *err_counts.entry(format!("{err}")).or_default() += 1;
    }
    if !err_counts.is_empty() {
        debug!(
            disks_ok = ok_count,
            disks_err = err_count,
            disks_total = disks.len(),
            "load format erasure all errors: {:?}",
            err_counts
        );
    }

    (datas, errors, unformatted_bootstrap_routes)
}

pub fn load_format_erasure(disk: &DiskStore, heal: bool) -> futures::future::BoxFuture<'_, disk::error::Result<FormatV3>> {
    Box::pin(async move {
        let mut unformatted_bootstrap_route = false;
        load_format_erasure_observing_bootstrap_route(disk, heal, &mut unformatted_bootstrap_route).await
    })
}

async fn load_format_erasure_observing_bootstrap_route(
    disk: &DiskStore,
    heal: bool,
    unformatted_bootstrap_route: &mut bool,
) -> disk::error::Result<FormatV3> {
    load_format_erasure_observing_bootstrap_route_with_template(disk, heal, unformatted_bootstrap_route, None).await
}

async fn load_format_erasure_observing_bootstrap_route_with_template(
    disk: &DiskStore,
    heal: bool,
    unformatted_bootstrap_route: &mut bool,
    template_cache: Option<&std::sync::OnceLock<(FormatV3, FormatJsonTemplate)>>,
) -> disk::error::Result<FormatV3> {
    let data = tokio::time::timeout(STARTUP_FORMAT_READ_TIMEOUT, disk.read_all(RUSTFS_META_BUCKET, FORMAT_CONFIG_FILE))
        .await
        .unwrap_or(Err(DiskError::Timeout))
        .inspect_err(|error| {
            // Do not use the normalized error below: DiskNotFound can mean a
            // stale UUID or unavailable routing, not an absent local format.
            *unformatted_bootstrap_route =
                disk.is_local() && matches!(error, DiskError::FileNotFound | DiskError::UnformattedDisk);
        })
        .map_err(|e| match e {
            DiskError::FileNotFound => DiskError::UnformattedDisk,
            DiskError::DiskNotFound => DiskError::UnformattedDisk,
            _ => {
                warn!("load_format_erasure err: {:?} {:?}", disk.to_string(), e);
                e
            }
        })?;

    let mut fm = if let Some(cache) = template_cache
        && let Some((reference, template)) = cache.get()
        && let Some(slot_id) = template.try_parse_matching_slot(data.as_ref())
    {
        let mut cloned = reference.clone();
        cloned.erasure.this = slot_id;
        cloned
    } else {
        let parsed = FormatV3::try_from(data.as_ref())?;
        if let Some(cache) = template_cache
            && cache.get().is_none()
            && let Ok(template) = FormatJsonTemplate::from_reference(&parsed)
        {
            let _ = cache.set((parsed.clone(), template));
        }
        parsed
    };

    if heal {
        let info = disk
            .disk_info(&DiskInfoOptions {
                noop: heal,
                ..Default::default()
            })
            .await?;
        fm.disk_info = Some(info);
    }

    Ok(fm)
}

#[allow(dead_code)]
async fn write_format_file_all(disks: &[Option<DiskStore>], formats: &[Option<FormatV3>]) -> disk::error::Result<()> {
    let mut errors = vec![None; disks.len()];
    let mut results = stream::iter((0..disks.len()).map(|index| {
        let disk = disks[index].clone();
        let format = formats[index].clone();
        async move {
            let outcome = async {
                let disk = disk.as_ref().ok_or(DiskError::DiskNotFound)?;
                let format = format.as_ref().ok_or_else(|| DiskError::other("format is none"))?;
                write_format_file(disk, format).await
            }
            .await;
            (index, outcome)
        }
    }))
    .buffer_unordered(FORMAT_DISK_IO_CONCURRENCY);

    while let Some((index, result)) = results.next().await {
        if let Err(e) = result {
            errors[index] = Some(e);
        }
    }

    if let Some(e) = reduce_write_quorum_errs(&errors, &[], disks.len()) {
        return Err(e);
    }

    Ok(())
}

async fn write_format_file_all_from_reference(disks: &[Option<DiskStore>], reference: &FormatV3) -> disk::error::Result<()> {
    let slot_ids: Vec<Uuid> = reference.erasure.sets.iter().flatten().copied().collect();
    if disks.len() != slot_ids.len() {
        return Err(DiskError::CorruptedFormat);
    }
    let template = FormatJsonTemplate::from_reference(reference).ok().map(Arc::new);
    let shared_ref = Arc::new(reference.clone());
    let mut errors = vec![None; disks.len()];
    let mut results = stream::iter((0..disks.len()).map(|index| {
        let disk = disks[index].clone();
        let slot_id = slot_ids[index];
        let template = template.clone();
        let shared_ref = Arc::clone(&shared_ref);
        async move {
            let outcome = async {
                let disk = disk.as_ref().ok_or(DiskError::DiskNotFound)?;
                if let Some(template) = template.as_ref() {
                    disk.write_format_control(FORMAT_CONFIG_FILE, template.render_for_slot(slot_id))
                        .await
                } else {
                    let mut slot_format = (*shared_ref).clone();
                    slot_format.erasure.this = slot_id;
                    write_format_file(disk, &slot_format).await
                }
            }
            .await;
            (index, outcome)
        }
    }))
    .buffer_unordered(FORMAT_DISK_IO_CONCURRENCY);

    while let Some((index, result)) = results.next().await {
        if let Err(e) = result {
            errors[index] = Some(e);
        }
    }

    if let Some(e) = reduce_write_quorum_errs(&errors, &[], disks.len()) {
        return Err(e);
    }

    Ok(())
}

pub fn save_format_file<'a>(
    disk: &'a Option<DiskStore>,
    format: &'a Option<FormatV3>,
) -> futures::future::BoxFuture<'a, disk::error::Result<()>> {
    Box::pin(async move {
        let Some(disk) = disk else {
            return Err(DiskError::DiskNotFound);
        };

        let Some(format) = format else {
            return Err(DiskError::other("format is none"));
        };

        // Replacement healing retains the interoperable write/rename contract
        // while configured peers are upgraded independently.
        let temporary = Uuid::new_v4().to_string();
        disk.write_all(RUSTFS_META_BUCKET, &temporary, format.to_json()?.into_bytes().into())
            .await?;
        disk.rename_file_durable(RUSTFS_META_BUCKET, &temporary, RUSTFS_META_BUCKET, FORMAT_CONFIG_FILE)
            .await?;
        disk.set_disk_id(Some(format.erasure.this)).await?;

        Ok(())
    })
}

pub(super) async fn write_format_file(disk: &DiskStore, format: &FormatV3) -> disk::error::Result<()> {
    let json_data = format.to_json()?;

    disk.write_format_control(FORMAT_CONFIG_FILE, json_data.into_bytes().into())
        .await
}

pub fn ec_drives_no_config(set_drive_count: usize) -> Result<usize> {
    let parity = storageclass::default_parity_count(set_drive_count);
    storageclass::validate_parity(parity, set_drive_count)?;
    Ok(parity)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::layout::endpoint::Endpoint;
    use crate::runtime::global::{current_ctx, reset_local_disk_test_state};
    use crate::runtime::sources::{local_disk_path_by_id, record_local_disks};
    use crate::store::peer::{find_local_disk_by_ref, prewarm_local_disk_id_map_with_instance_ctx};
    use serial_test::serial;

    pub(super) async fn local_disks(count: usize) -> (tempfile::TempDir, Vec<Option<DiskStore>>) {
        local_disks_with_set_width(count, count).await
    }

    async fn local_disks_with_set_width(count: usize, set_width: usize) -> (tempfile::TempDir, Vec<Option<DiskStore>>) {
        let temp_dir = tempfile::tempdir().expect("temporary disk root should be created");
        let mut endpoints = Vec::with_capacity(count);
        for disk_index in 0..count {
            let path = temp_dir.path().join(format!("disk-{disk_index}"));
            tokio::fs::create_dir_all(&path)
                .await
                .expect("temporary disk path should be created");
            let mut endpoint =
                Endpoint::try_from(path.to_str().expect("temporary disk path should be UTF-8")).expect("endpoint should parse");
            endpoint.set_pool_index(0);
            endpoint.set_set_index(disk_index / set_width);
            endpoint.set_disk_index(disk_index % set_width);
            endpoints.push(endpoint);
        }

        let (disks, errors) = init_disks(
            &InstanceContext::new(),
            &Endpoints::from(endpoints),
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await;
        assert!(errors.iter().all(Option::is_none), "local disk initialization failed: {errors:?}");

        (temp_dir, disks)
    }

    async fn two_local_disks_with_missing_third() -> (tempfile::TempDir, Vec<Option<DiskStore>>) {
        let (temp_dir, mut disks) = local_disks(2).await;
        disks.push(None);

        (temp_dir, disks)
    }

    #[tokio::test]
    async fn init_disks_preserves_live_staging_on_registered_local_disks() {
        let (temp_dir, disks) = local_disks(1).await;
        let registered = disks[0].as_ref().expect("registered disk should exist");
        let instance_ctx = Arc::new(InstanceContext::new());
        record_local_disks(&instance_ctx, vec![registered.clone()]).await;
        let staging = temp_dir.path().join("disk-0/.rustfs.sys/tmp/in-flight/xl.meta");
        tokio::fs::create_dir_all(staging.parent().expect("staging has a parent"))
            .await
            .expect("create staging directory");
        tokio::fs::write(&staging, b"in-flight pool metadata")
            .await
            .expect("stage metadata through the registered disk");

        let (initialized, errors) = init_disks(
            &instance_ctx,
            &Endpoints::from(vec![registered.endpoint()]),
            &DiskOption {
                cleanup: true,
                health_check: false,
            },
        )
        .await;

        assert!(errors.iter().all(Option::is_none), "disk initialization failed: {errors:?}");
        assert_eq!(
            tokio::fs::read(&staging)
                .await
                .expect("startup must preserve live RPC staging"),
            b"in-flight pool metadata"
        );
        assert!(Arc::ptr_eq(registered, initialized[0].as_ref().expect("initialized disk should exist")));
    }

    #[tokio::test]
    async fn init_disks_cleans_stale_staging_without_a_registered_disk() {
        let temp_dir = tempfile::tempdir().expect("create disk root");
        let endpoint =
            Endpoint::try_from(temp_dir.path().to_str().expect("disk root should be UTF-8")).expect("endpoint should parse");
        let staging = temp_dir.path().join(".rustfs.sys/tmp/stale/xl.meta");
        tokio::fs::create_dir_all(staging.parent().expect("staging has a parent"))
            .await
            .expect("create stale staging directory");
        tokio::fs::write(&staging, b"stale pool metadata")
            .await
            .expect("write stale staging");

        let (disks, errors) = init_disks(
            &InstanceContext::new(),
            &Endpoints::from(vec![endpoint]),
            &DiskOption {
                cleanup: true,
                health_check: false,
            },
        )
        .await;

        assert!(errors.iter().all(Option::is_none), "disk initialization failed: {errors:?}");
        assert!(disks[0].is_some());
        assert!(!staging.exists(), "a fresh disk open must still clear stale staging");
    }

    #[tokio::test]
    async fn init_disks_rejects_registered_disk_topology_mismatch() {
        let (_temp_dir, disks) = local_disks(1).await;
        let registered = disks[0].as_ref().expect("registered disk should exist");
        let instance_ctx = Arc::new(InstanceContext::new());
        record_local_disks(&instance_ctx, vec![registered.clone()]).await;
        let mut endpoint = registered.endpoint();
        endpoint.set_pool_index(1);

        let (initialized, errors) = init_disks(
            &instance_ctx,
            &Endpoints::from(vec![endpoint]),
            &DiskOption {
                cleanup: true,
                health_check: false,
            },
        )
        .await;

        assert!(initialized[0].is_none(), "a registered disk must not be reopened in a different slot");
        assert_eq!(errors[0], Some(DiskError::InconsistentDisk));
    }

    async fn format_bytes(disks: &[Option<DiskStore>]) -> Vec<Option<Vec<u8>>> {
        let mut snapshots = Vec::with_capacity(disks.len());
        for disk in disks {
            let disk = disk.as_ref().expect("snapshot disk should exist");
            // Inspect bytes even when the disk wrapper rejects a format whose
            // stored slot differs from the attempted new endpoint geometry.
            match tokio::fs::read(disk.path().join(RUSTFS_META_BUCKET).join(FORMAT_CONFIG_FILE)).await {
                Ok(data) => snapshots.push(Some(data)),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => snapshots.push(None),
                Err(err) => panic!("format snapshot failed: {err}"),
            }
        }
        snapshots
    }

    async fn write_legacy_format(disk: &Option<DiskStore>, format: &FormatV3) {
        write_legacy_bytes(disk, bytes::Bytes::from(format.to_json().expect("legacy format should serialize"))).await;
    }

    async fn write_legacy_majority(disks: &[Option<DiskStore>], format: &FormatV3) {
        for (index, disk) in disks.iter().enumerate().take(disks.len() / 2 + 1) {
            let mut disk_format = format.clone();
            disk_format.erasure.this = format.erasure.sets[0][index];
            write_legacy_format(disk, &disk_format).await;
        }
    }

    async fn write_legacy_bytes(disk: &Option<DiskStore>, data: bytes::Bytes) {
        let disk = disk.as_ref().expect("legacy disk should exist");
        if let Err(err) = disk.make_volume(MIGRATING_META_BUCKET).await {
            assert_eq!(err, DiskError::VolumeExists, "legacy metadata volume should be created");
        }
        disk.write_all(MIGRATING_META_BUCKET, FORMAT_CONFIG_FILE, data)
            .await
            .expect("legacy format should be written");
    }

    async fn write_rustfs_bytes(disk: &Option<DiskStore>, data: bytes::Bytes) {
        let disk = disk.as_ref().expect("RustFS disk should exist");
        if let Err(err) = disk.make_volume(RUSTFS_META_BUCKET).await {
            assert_eq!(err, DiskError::VolumeExists, "RustFS metadata volume should be created");
        }
        disk.write_all(RUSTFS_META_BUCKET, FORMAT_CONFIG_FILE, data)
            .await
            .expect("RustFS format should be written");
    }

    #[tokio::test]
    async fn legacy_format_reader_rejects_oversized_input() {
        let max_bytes = 32;
        let accepted = read_legacy_format_bytes(std::io::Cursor::new(vec![0; max_bytes]), max_bytes)
            .await
            .expect("input at the limit should be accepted");
        assert_eq!(accepted.len(), max_bytes);

        let err = read_legacy_format_bytes(std::io::Cursor::new(vec![0; max_bytes + 1]), max_bytes)
            .await
            .expect_err("input above the limit must be rejected before parsing");
        assert_eq!(err, DiskError::CorruptedFormat);
    }

    #[tokio::test]
    async fn oversized_legacy_format_fails_closed_without_rustfs_writes() {
        let (_temp_dir, mut disks) = local_disks(3).await;
        let legacy = FormatV3::new(1, 3);
        let oversized_len = legacy_format_max_bytes(disks.len()).expect("size limit should resolve") + 1;
        for (index, disk) in disks.iter().enumerate().take(2) {
            let mut disk_format = legacy.clone();
            disk_format.erasure.this = legacy.erasure.sets[0][index];
            let mut data = disk_format.to_json().expect("legacy format should serialize").into_bytes();
            data.resize(oversized_len, b' ');
            write_legacy_bytes(disk, data.into()).await;
        }

        let error = connect_load_init_formats(true, &mut disks, 1, 3, None)
            .await
            .expect_err("oversized legacy metadata must be rejected");
        assert!(matches!(error, Error::CorruptedFormat), "unexpected error: {error:?}");
        let (formats, errors) = load_format_erasure_all(&disks, false).await;
        assert!(formats.iter().all(Option::is_none), "oversized legacy metadata must not be migrated");
        assert!(
            errors.iter().all(|error| matches!(error, Some(DiskError::UnformattedDisk))),
            "oversized legacy metadata must not create RustFS format files: {errors:?}"
        );
    }

    #[test]
    fn ec_drives_no_config_uses_topology_defaults() {
        assert_eq!(ec_drives_no_config(1).expect("single-drive topology should resolve"), 0);
        assert_eq!(ec_drives_no_config(2).expect("two-drive topology should resolve"), 1);
        assert_eq!(ec_drives_no_config(6).expect("six-drive topology should resolve"), 3);
    }

    #[test]
    fn format_quorum_rejects_duplicate_sentinel_and_ragged_layouts() {
        let mut duplicate = FormatV3::new(1, 3);
        duplicate.erasure.sets[0][1] = duplicate.erasure.sets[0][0];

        let mut nil = FormatV3::new(1, 3);
        nil.erasure.sets[0][2] = Uuid::nil();

        let mut max = FormatV3::new(1, 3);
        max.erasure.sets[0][2] = Uuid::max();

        let mut ragged = FormatV3::new(2, 2);
        ragged.erasure.sets[1].pop();

        for (name, format, total_slots, voting_slots) in [
            ("duplicate", duplicate, 3, vec![0, 1]),
            ("nil", nil, 3, vec![0, 1]),
            ("max", max, 3, vec![0, 1]),
            ("ragged", ragged, 4, vec![0, 1, 2]),
        ] {
            let set_drive_count = format.erasure.sets[0].len();
            let mut formats = vec![None; total_slots];
            for index in voting_slots {
                let mut vote = format.clone();
                vote.erasure.this = format.erasure.sets[index / set_drive_count][index % set_drive_count];
                formats[index] = Some(vote);
            }

            assert!(
                matches!(get_format_erasure_in_quorum(&formats, 0), Err(Error::ErasureReadQuorum)),
                "{name} layout must not form a format quorum"
            );
            assert!(
                check_format_erasure_values(&formats, set_drive_count).is_err(),
                "{name} layout must fail startup format validation"
            );
        }
    }

    #[test]
    fn format_quorum_rejects_unknown_backend_and_invalid_deployment_ids() {
        let mut unknown_backend = FormatV3::new(1, 3);
        unknown_backend.format = FormatBackend::Unknown;

        let mut nil_deployment = FormatV3::new(1, 3);
        nil_deployment.id = Uuid::nil();

        let mut max_deployment = FormatV3::new(1, 3);
        max_deployment.id = Uuid::max();

        for (name, format) in [
            ("unknown backend", unknown_backend),
            ("nil deployment ID", nil_deployment),
            ("max deployment ID", max_deployment),
        ] {
            let mut formats = vec![None; 3];
            for (index, slot) in formats.iter_mut().take(2).enumerate() {
                let mut vote = format.clone();
                vote.erasure.this = format.erasure.sets[0][index];
                *slot = Some(vote);
            }

            assert!(
                matches!(get_format_erasure_in_quorum(&formats, 0), Err(Error::ErasureReadQuorum)),
                "{name} must not form a format quorum"
            );
        }
    }

    #[test]
    fn reference_slot_validation_rejects_wrong_slot_and_foreign_minorities() {
        let reference = FormatV3::new(1, 3);
        let mut formats = (0..3)
            .map(|index| {
                let mut format = reference.clone();
                format.erasure.this = reference.erasure.sets[0][index];
                Some(format)
            })
            .collect::<Vec<_>>();
        assert!(formats_match_reference_slots(&formats, &reference, 0));

        formats[2].as_mut().expect("third format should exist").erasure.this = reference.erasure.sets[0][0];
        assert!(!formats_match_reference_slots(&formats, &reference, 0));

        formats[2] = {
            let mut foreign = reference.clone();
            foreign.id = Uuid::new_v4();
            foreign.erasure.this = foreign.erasure.sets[0][2];
            Some(foreign)
        };
        assert!(!formats_match_reference_slots(&formats, &reference, 0));
    }

    fn half_pool_formats() -> (Vec<Option<FormatV3>>, Vec<Option<DiskError>>) {
        let reference = FormatV3::new(6, 4);
        let formats = (0..24)
            .map(|slot| {
                (slot % 4 < 2).then(|| {
                    let mut format = reference.clone();
                    format.erasure.this = reference.erasure.sets[slot / 4][slot % 4];
                    format
                })
            })
            .collect::<Vec<_>>();
        let errors = formats
            .iter()
            .map(|format| format.is_none().then_some(DiskError::DiskNotFound))
            .collect();
        (formats, errors)
    }

    #[test]
    fn existing_format_read_quorum_follows_each_sets_metadata_layout() {
        // These are system-metadata EC boundaries, independent of user-object
        // storage classes and of how many drives are hosted by each node.
        for (set_width, read_quorum) in [(1, 1), (2, 1), (3, 2), (4, 2), (6, 3), (8, 4), (12, 6), (16, 8)] {
            for set_count in [1, 2, 5] {
                let reference = FormatV3::new(set_count, set_width);
                let mut formats = (0..set_count * set_width)
                    .map(|slot| {
                        let set = slot / set_width;
                        let drive = slot % set_width;
                        // Rotate surviving slots between sets so admission
                        // cannot depend on the first drive or node being up.
                        ((drive + set) % set_width < read_quorum).then(|| {
                            let mut format = reference.clone();
                            format.erasure.this = reference.erasure.sets[set][drive];
                            format
                        })
                    })
                    .collect::<Vec<_>>();
                let mut errors = formats
                    .iter()
                    .map(|format| format.is_none().then_some(DiskError::DiskNotFound))
                    .collect::<Vec<_>>();
                let (loaded, members) = select_existing_format_read_quorum(&formats, &errors, set_width)
                    .unwrap_or_else(|| panic!("metadata read quorum must load {set_count} sets of {set_width} drives"));
                assert_eq!(loaded.shared_identity(), reference.shared_identity());
                assert!(loaded.erasure.this.is_nil());
                assert_eq!(members.iter().filter(|member| **member).count(), set_count * read_quorum);

                // More members in other sets cannot compensate for one set
                // falling below its own metadata reconstruction boundary.
                for slot in 0..(set_count - 1) * set_width {
                    let mut format = reference.clone();
                    format.erasure.this = reference.erasure.sets[slot / set_width][slot % set_width];
                    formats[slot] = Some(format);
                    errors[slot] = None;
                }
                let lost_slot = formats
                    .iter()
                    .rposition(Option::is_some)
                    .expect("at least one surviving drive");
                formats[lost_slot] = None;
                errors[lost_slot] = Some(DiskError::DiskNotFound);
                assert!(
                    select_existing_format_read_quorum(&formats, &errors, set_width).is_none(),
                    "one set below read quorum must block {set_count} sets of {set_width} drives"
                );
            }
        }
    }

    #[test]
    fn existing_format_read_quorum_preserves_election_and_set_boundaries() {
        let (mut formats, mut errors) = half_pool_formats();
        assert!(select_existing_format_read_quorum(&[], &[], 0).is_none());
        assert!(select_existing_format_read_quorum(&formats, &errors[..23], 4).is_none());
        assert!(select_existing_format_read_quorum(&formats, &errors, 0).is_none());
        assert!(select_existing_format_read_quorum(&formats, &errors, 6).is_none());
        assert!(select_existing_format_read_quorum(&formats, &errors, 4).is_some());
        assert!(matches!(get_format_erasure_in_quorum(&formats, 0), Err(Error::ErasureReadQuorum)));

        let mut extra = formats[0].as_ref().expect("seed format").clone();
        extra.erasure.this = extra.erasure.sets[0][2];
        formats[2] = Some(extra);
        errors[2] = None;
        assert!(get_format_erasure_in_quorum(&formats, 0).is_ok(), "13 votes must establish a majority");
        formats[5] = None;
        errors[5] = Some(DiskError::DiskNotFound);
        assert!(
            select_existing_format_read_quorum(&formats, &errors, 4).is_none(),
            "12 votes cannot compensate for a set with only one readable drive"
        );
        formats[2] = None;
        errors[2] = Some(DiskError::DiskNotFound);
        assert!(select_existing_format_read_quorum(&formats, &errors, 4).is_none(), "11 votes must wait");
    }

    #[test]
    fn existing_format_read_quorum_excludes_blank_and_network_unavailable_slots() {
        let (formats, mut errors) = half_pool_formats();
        errors[2] = Some(DiskError::UnformattedDisk);
        errors[3] = Some(DiskError::Timeout);
        let (_, members) = select_existing_format_read_quorum(&formats, &errors, 4)
            .expect("blank and unreachable slots cannot block an existing native read quorum");
        assert!(!members[2] && !members[3]);
        assert_eq!(members.iter().filter(|member| **member).count(), 12);
    }

    #[test]
    fn existing_format_read_quorum_rejects_conflicts_and_invalid_slots() {
        for failure in [
            "conflict",
            "wrong_slot",
            "nil",
            "duplicate",
            "corrupt",
            "access_denied",
            "tie",
        ] {
            let (mut formats, mut errors) = half_pool_formats();
            match failure {
                "conflict" => formats[1].as_mut().expect("second format").id = Uuid::new_v4(),
                "wrong_slot" => {
                    let first_id = formats[0].as_ref().expect("first format").erasure.this;
                    formats[1].as_mut().expect("second format").erasure.this = first_id;
                }
                "nil" => {
                    for format in formats.iter_mut().flatten() {
                        format.id = Uuid::nil();
                    }
                }
                "duplicate" => {
                    for format in formats.iter_mut().flatten() {
                        format.erasure.sets[5][3] = format.erasure.sets[0][0];
                    }
                }
                "corrupt" => errors[2] = Some(DiskError::CorruptedFormat),
                "access_denied" => errors[2] = Some(DiskError::FileAccessDenied),
                "tie" => {
                    let other = FormatV3::new(6, 4);
                    for slot in 0..24 {
                        if formats[slot].is_none() {
                            let mut format = other.clone();
                            format.erasure.this = other.erasure.sets[slot / 4][slot % 4];
                            formats[slot] = Some(format);
                            errors[slot] = None;
                        }
                    }
                }
                _ => unreachable!(),
            }
            assert!(
                select_existing_format_read_quorum(&formats, &errors, 4).is_none(),
                "{failure} must not authorize degraded startup"
            );
        }
    }

    #[tokio::test]
    async fn existing_format_load_accepts_each_half_of_four_by_six_without_format_writes() {
        let (_root, all_disks) = local_disks_with_set_width(24, 4).await;
        let reference = FormatV3::new(6, 4);
        for (slot, disk) in all_disks.iter().enumerate() {
            let mut format = reference.clone();
            format.erasure.this = reference.erasure.sets[slot / 4][slot % 4];
            save_format_file(disk, &Some(format)).await.expect("persist existing format");
        }
        let before = format_bytes(&all_disks).await;
        for first in 0..4 {
            for second in first + 1..4 {
                let mut disks = all_disks.clone();
                for (slot, disk) in disks.iter_mut().enumerate() {
                    if slot % 4 != first && slot % 4 != second {
                        *disk = None;
                    }
                }
                let loaded = connect_load_init_formats_with_instance_ctx(
                    &Arc::new(InstanceContext::new()),
                    first == 0,
                    &mut disks,
                    6,
                    4,
                    None,
                )
                .await
                .expect("two nodes must load the existing format");
                assert_eq!(loaded.format.shared_identity(), reference.shared_identity());
                assert!(matches!(loaded.pool_meta_bootstrap_authority, PoolMetaBootstrapAuthority::None));
                assert_eq!(disks.iter().flatten().count(), 12);
                assert_eq!(format_bytes(&all_disks).await, before, "read startup must never rewrite formats");
            }
        }
    }

    #[tokio::test]
    async fn existing_format_read_quorum_quarantines_blank_replacement_without_writes() {
        for first_disk in [false, true] {
            for surviving_slot in 0..2 {
                let (_directory, mut disks) = local_disks_with_set_width(2, 2).await;
                let blank = 1 - surviving_slot;
                let mut format = FormatV3::new(1, 2);
                format.erasure.this = format.erasure.sets[0][surviving_slot];
                save_format_file(&disks[surviving_slot], &Some(format.clone()))
                    .await
                    .expect("persist surviving format");
                let original = disks.clone();
                let before = format_bytes(&original).await;
                let loaded = connect_load_init_formats_with_instance_ctx(
                    &Arc::new(InstanceContext::new()),
                    first_disk,
                    &mut disks,
                    1,
                    2,
                    None,
                )
                .await
                .expect("existing native format must load at read quorum with a blank replacement");
                assert_eq!(loaded.format.shared_identity(), format.shared_identity());
                assert_eq!(loaded.pool_meta_bootstrap_authority, PoolMetaBootstrapAuthority::None);
                assert!(disks[surviving_slot].is_some());
                assert!(disks[blank].is_none(), "blank replacement cannot vote or serve data");
                assert_eq!(format_bytes(&original).await, before, "read admission cannot write either format");
                assert!(matches!(
                    load_format_erasure(original[blank].as_ref().expect("blank handle"), false).await,
                    Err(DiskError::UnformattedDisk)
                ));
            }
        }
    }

    #[tokio::test]
    async fn native_read_quorum_with_blank_and_unavailable_slots_validates_legacy_without_writes() {
        for first_disk in [false, true] {
            for scenario in [
                "native-remote",
                "legacy-missing",
                "foreign-remote",
                "corrupt-remote",
                "wrong-slot-missing",
            ] {
                let (_directory, mut disks) = local_disks_with_set_width(4, 4).await;
                let reference = FormatV3::new(1, 4);
                for (slot, disk) in disks.iter().take(2).enumerate() {
                    let mut format = reference.clone();
                    format.erasure.this = format.erasure.sets[0][slot];
                    save_format_file(disk, &Some(format.clone()))
                        .await
                        .expect("persist native read quorum");
                    if scenario != "native-remote" {
                        write_legacy_format(disk, &format).await;
                    }
                }
                match scenario {
                    "foreign-remote" => {
                        let mut foreign = FormatV3::new(1, 4);
                        foreign.erasure.this = foreign.erasure.sets[0][2];
                        write_legacy_format(&disks[2], &foreign).await;
                    }
                    "corrupt-remote" => write_legacy_bytes(&disks[2], bytes::Bytes::from_static(b"corrupt legacy")).await,
                    "wrong-slot-missing" => {
                        let mut wrong_slot = reference.clone();
                        wrong_slot.erasure.this = reference.erasure.sets[0][0];
                        write_legacy_format(&disks[2], &wrong_slot).await;
                    }
                    _ => {}
                }
                let original = disks.clone();
                let before = format_bytes(&original).await;
                if scenario.ends_with("remote") {
                    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve unavailable peer address");
                    let address = listener.local_addr().expect("peer address");
                    drop(listener);
                    let mut endpoint = Endpoint::try_from(format!("http://{address}/disk").as_str()).expect("remote endpoint");
                    endpoint.is_local = false;
                    endpoint.set_pool_index(0);
                    endpoint.set_set_index(0);
                    endpoint.set_disk_index(3);
                    let remote = crate::cluster::rpc::RemoteDisk::new(
                        &endpoint,
                        &DiskOption {
                            cleanup: false,
                            health_check: false,
                        },
                        Arc::new(crate::cluster::rpc::TcpHttpInternodeDataTransport),
                    )
                    .await
                    .expect("construct unavailable remote handle");
                    let remote = Arc::new(crate::disk::Disk::Remote(Box::new(remote)));
                    let error = remote
                        .read_all(RUSTFS_META_BUCKET, FORMAT_CONFIG_FILE)
                        .await
                        .expect_err("remote peer must be unavailable");
                    assert!(is_network_like_disk_error(&error), "expected unavailable peer, got {error:?}");
                    disks[3] = Some(remote);
                } else {
                    disks[3] = None;
                }
                let result = connect_load_init_formats_with_instance_ctx(
                    &Arc::new(InstanceContext::new()),
                    first_disk,
                    &mut disks,
                    1,
                    4,
                    None,
                )
                .await;
                if matches!(scenario, "native-remote" | "legacy-missing") {
                    let loaded = result.unwrap_or_else(|error| panic!("{scenario} must admit native reads: {error:?}"));
                    assert_eq!(loaded.format.shared_identity(), reference.shared_identity());
                    assert_eq!(loaded.pool_meta_bootstrap_authority, PoolMetaBootstrapAuthority::None);
                    assert!(disks[..2].iter().all(Option::is_some));
                    assert!(disks[2..].iter().all(Option::is_none), "unavailable and blank slots cannot vote");
                } else {
                    assert!(
                        matches!(result, Err(Error::CorruptedFormat)),
                        "{scenario} observed legacy evidence must reject reads"
                    );
                }
                assert_eq!(format_bytes(&original).await, before, "{scenario} cannot write native formats");
            }
        }
    }

    #[tokio::test]
    async fn partial_native_format_with_legacy_quorum_reads_without_migration_writes() {
        let (_directory, mut disks) = local_disks_with_set_width(2, 2).await;
        let legacy = FormatV3::new(1, 2);
        write_legacy_majority(&disks, &legacy).await;
        let mut native = legacy.clone();
        native.erasure.this = native.erasure.sets[0][0];
        save_format_file(&disks[0], &Some(native))
            .await
            .expect("persist partial native format");
        let original = disks.clone();
        let before = format_bytes(&disks).await;
        let loaded =
            connect_load_init_formats_with_instance_ctx(&Arc::new(InstanceContext::new()), false, &mut disks, 1, 2, None)
                .await
                .expect("follower can read the existing native layout without migrating legacy formats");
        assert_eq!(loaded.pool_meta_bootstrap_authority, PoolMetaBootstrapAuthority::None);
        assert!(disks[0].is_some() && disks[1].is_none(), "legacy-only slots cannot vote for native reads");
        assert_eq!(format_bytes(&original).await, before, "follower legacy inspection cannot persist formats");
    }

    #[tokio::test]
    async fn follower_below_native_read_quorum_skips_legacy_reads_without_writes() {
        let (_directory, mut disks) = local_disks_with_set_width(3, 3).await;
        let mut format = FormatV3::new(1, 3);
        format.erasure.this = format.erasure.sets[0][0];
        save_format_file(&disks[0], &Some(format))
            .await
            .expect("persist one native format below the two-drive read quorum");
        for disk in &disks {
            write_legacy_bytes(disk, bytes::Bytes::from_static(b"invalid legacy format")).await;
        }
        let before = format_bytes(&disks).await;

        let result = connect_load_init_formats(false, &mut disks, 1, 3, None).await;

        assert!(
            matches!(result, Err(Error::ErasureReadQuorum)),
            "a non-reader must reject quorum before probing corrupt legacy files"
        );
        assert_eq!(format_bytes(&disks).await, before);
        for disk in disks.iter().flatten() {
            assert_eq!(
                disk.read_all(MIGRATING_META_BUCKET, FORMAT_CONFIG_FILE)
                    .await
                    .expect("legacy bytes must remain untouched"),
                bytes::Bytes::from_static(b"invalid legacy format")
            );
        }
    }

    #[tokio::test]
    async fn existing_format_load_succeeds_with_a_strict_majority() {
        let (_temp_dir, mut disks) = two_local_disks_with_missing_third().await;
        let mut format = FormatV3::new(1, 3);
        let mut expected = format.clone();
        expected.erasure.this = Uuid::nil();

        format.erasure.this = format.erasure.sets[0][0];
        save_format_file(&disks[0], &Some(format.clone()))
            .await
            .expect("existing format should be written to the first disk");
        assert!(matches!(
            connect_load_init_formats(true, &mut disks, 1, 3, None).await,
            Err(Error::ErasureReadQuorum)
        ));
        assert!(matches!(
            load_format_erasure(disks[1].as_ref().expect("second disk should exist"), false).await,
            Err(DiskError::UnformattedDisk)
        ));

        format.erasure.this = format.erasure.sets[0][1];
        save_format_file(&disks[1], &Some(format))
            .await
            .expect("existing format should be written to the second disk");

        assert_eq!(
            connect_load_init_formats(true, &mut disks, 1, 3, None)
                .await
                .expect("two existing formats should satisfy the production load path"),
            expected
        );
    }

    #[tokio::test]
    async fn single_drive_format_rejects_in_place_expansion_without_writes() {
        for configured_drives in [2, 4] {
            for first_disk in [false, true] {
                let (_temp_dir, mut disks) = local_disks(configured_drives).await;
                let mut original = FormatV3::new(1, 1);
                original.erasure.this = original.erasure.sets[0][0];
                save_format_file(&disks[0], &Some(original))
                    .await
                    .expect("SNSD format should be written");
                let before = format_bytes(&disks).await;

                let err = connect_load_init_formats(first_disk, &mut disks, 1, configured_drives, None)
                    .await
                    .expect_err("an existing SNSD deployment cannot expand in place");
                let message = err.to_string();
                assert!(message.contains("SNSD"), "expected a single-drive expansion error: {message}");
                assert!(message.contains("migrate data through S3"), "expected actionable guidance: {message}");
                assert_eq!(format_bytes(&disks).await, before, "neither old nor new formats may be written");
            }
        }
    }

    #[tokio::test]
    async fn existing_pool_rejects_drive_count_or_set_width_changes_without_writes() {
        for (stored_sets, stored_width, configured_sets, configured_width) in
            [(1, 4, 1, 6), (1, 4, 1, 8), (1, 4, 1, 2), (1, 4, 2, 2), (2, 2, 1, 4)]
        {
            for first_disk in [false, true] {
                let (_temp_dir, mut disks) =
                    local_disks_with_set_width(configured_sets * configured_width, configured_width).await;
                let original = FormatV3::new(stored_sets, stored_width);
                for (disk, disk_id) in disks.iter().zip(original.erasure.sets.iter().flatten()) {
                    let mut format = original.clone();
                    format.erasure.this = *disk_id;
                    save_format_file(disk, &Some(format))
                        .await
                        .expect("existing format should be written");
                }
                let before = format_bytes(&disks).await;

                let err = connect_load_init_formats(first_disk, &mut disks, configured_sets, configured_width, None)
                    .await
                    .expect_err("an existing pool's geometry is immutable");
                let message = err.to_string();
                assert!(message.contains("pool topology mismatch"), "expected a topology error: {message}");
                assert!(
                    message.contains(&format!("stored 4 drives with {stored_width} drives per erasure set")),
                    "expected stored geometry: {message}"
                );
                assert!(message.contains("append a new pool"), "expected expansion guidance: {message}");
                assert_eq!(format_bytes(&disks).await, before, "rejection must not rewrite any format");
            }
        }
    }

    #[tokio::test]
    async fn subquorum_existing_layout_with_missing_drives_is_not_expansion() {
        let (_temp_dir, mut disks) = local_disks(1).await;
        let mut original = FormatV3::new(1, 4);
        original.erasure.this = original.erasure.sets[0][0];
        save_format_file(&disks[0], &Some(original))
            .await
            .expect("existing format should be written");
        disks.extend([None, None, None]);

        for first_disk in [false, true] {
            assert!(matches!(
                connect_load_init_formats(first_disk, &mut disks, 1, 4, None).await,
                Err(Error::ErasureReadQuorum)
            ));
        }
    }

    #[tokio::test]
    async fn conflicting_layouts_without_quorum_are_not_expansion_proof() {
        let (_temp_dir, mut disks) = local_disks(2).await;
        for (index, (disk, width)) in disks.iter().zip([4, 2]).enumerate() {
            let mut format = FormatV3::new(1, width);
            format.erasure.this = format.erasure.sets[0][index];
            save_format_file(disk, &Some(format))
                .await
                .expect("existing format should be written");
        }
        disks.extend([None, None]);

        let result = connect_load_init_formats(true, &mut disks, 1, 4, None).await;
        assert!(matches!(result, Err(Error::ErasureReadQuorum)), "conflicting layout result: {result:?}");
    }

    #[tokio::test]
    async fn existing_format_quorum_ignores_single_drive_outlier() {
        let (_temp_dir, mut disks) = local_disks(3).await;
        let majority = FormatV3::new(1, 3);
        for (index, disk) in disks.iter().enumerate() {
            // Slot zero lets the SNSD outlier pass the disk wrapper's own
            // slot check, so quorum selection must exclude the parsed format.
            let mut format = if index == 0 { FormatV3::new(1, 1) } else { majority.clone() };
            format.erasure.this = format.erasure.sets[0][index];
            save_format_file(disk, &Some(format))
                .await
                .expect("existing format should be written");
        }

        let loaded = connect_load_init_formats(true, &mut disks, 1, 3, None)
            .await
            .expect("a foreign SNSD outlier must not block a healthy majority");
        assert_eq!(loaded.shared_identity(), majority.shared_identity());
        assert!(disks[0].is_none(), "the foreign single-drive format must be quarantined");
    }

    #[tokio::test]
    async fn multi_drive_pool_expansion_preserves_existing_format() {
        let (_original_dir, mut disks) = local_disks(4).await;
        let (_new_dir, mut new_disks) = local_disks(4).await;
        let original = connect_load_init_formats(true, &mut disks, 1, 4, None)
            .await
            .expect("original multi-drive pool should initialize");
        let before = format_bytes(&disks).await;

        let added = connect_load_init_formats(true, &mut new_disks, 1, 4, Some(original.id))
            .await
            .expect("a new multi-drive pool should initialize with the existing deployment ID");
        assert_eq!(added.id, original.id);
        assert_ne!(added.erasure.sets, original.erasure.sets);
        assert_eq!(format_bytes(&disks).await, before);
        assert_eq!(
            connect_load_init_formats(true, &mut disks, 1, 4, Some(original.id))
                .await
                .expect("the original pool should restart with unchanged geometry"),
            original
        );
        assert_eq!(
            connect_load_init_formats(true, &mut new_disks, 1, 4, Some(original.id))
                .await
                .expect("the new pool should restart with its own format"),
            added
        );
    }

    #[tokio::test]
    async fn store_startup_rejects_pool_resize_before_retry_loop() {
        use crate::layout::endpoints::{EndpointServerPools, PoolEndpoints};
        use tokio_util::sync::CancellationToken;

        for (stored_width, configured_width) in [(1, 4), (4, 8)] {
            let (_temp_dir, disks) = local_disks(configured_width).await;
            let original = FormatV3::new(1, stored_width);
            for (disk, disk_id) in disks.iter().zip(&original.erasure.sets[0]) {
                let mut format = original.clone();
                format.erasure.this = *disk_id;
                save_format_file(disk, &Some(format))
                    .await
                    .expect("old format should be written");
            }
            let before = format_bytes(&disks).await;
            let endpoints = disks.iter().flatten().map(|disk| disk.endpoint()).collect::<Vec<_>>();
            let pools = EndpointServerPools::from(vec![PoolEndpoints {
                legacy: true,
                set_count: 1,
                drives_per_set: configured_width,
                endpoints: Endpoints::from(endpoints),
                cmd_line: "test-pool".to_string(),
                platform: String::new(),
            }]);
            let shutdown = CancellationToken::new();
            let result = temp_env::async_with_vars(
                [
                    (storageclass::STANDARD_ENV, None::<&str>),
                    (storageclass::RRS_ENV, None::<&str>),
                    (storageclass::OPTIMIZE_ENV, None::<&str>),
                    (storageclass::INLINE_BLOCK_ENV, None::<&str>),
                ],
                tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    crate::store::ECStore::new_with_instance_ctx(
                        "127.0.0.1:0".parse().expect("test address"),
                        pools,
                        shutdown.clone(),
                        Arc::new(InstanceContext::new()),
                    ),
                ),
            )
            .await;
            shutdown.cancel();
            let err = result
                .expect("invalid topology must abort without the format retry backoff")
                .expect_err("resize must fail");
            match stored_width {
                1 => assert!(matches!(err, Error::UnsupportedSnsdExpansion { configured_drives: 4 }), "{err}"),
                _ => assert!(
                    matches!(
                        err,
                        Error::PoolTopologyMismatch {
                            stored_drives: 4,
                            configured_drives: 8,
                            ..
                        }
                    ),
                    "{err}"
                ),
            }
            assert_eq!(format_bytes(&disks).await, before, "failed store startup must not write formats");
        }
    }

    #[tokio::test]
    async fn existing_format_load_rejects_conflicting_formats_without_a_majority() {
        let (_temp_dir, mut disks) = two_local_disks_with_missing_third().await;
        let mut first = FormatV3::new(1, 3);
        first.erasure.this = first.erasure.sets[0][0];
        save_format_file(&disks[0], &Some(first))
            .await
            .expect("first existing format should be written");

        let mut second = FormatV3::new(1, 3);
        second.erasure.this = second.erasure.sets[0][1];
        save_format_file(&disks[1], &Some(second))
            .await
            .expect("conflicting existing format should be written");

        assert!(matches!(
            connect_load_init_formats(true, &mut disks, 1, 3, None).await,
            Err(Error::ErasureReadQuorum)
        ));
    }

    #[tokio::test]
    async fn existing_format_load_excludes_disks_outside_the_selected_quorum() {
        for wrong_slot_id in [false, true] {
            let (_temp_dir, mut disks) = local_disks(3).await;
            let mut majority = FormatV3::new(1, 3);
            let mut expected = majority.clone();
            expected.erasure.this = Uuid::nil();

            for (index, disk) in disks.iter().take(2).enumerate() {
                majority.erasure.this = majority.erasure.sets[0][index];
                save_format_file(disk, &Some(majority.clone()))
                    .await
                    .expect("majority format should be written");
            }

            let mut outlier = if wrong_slot_id {
                majority.clone()
            } else {
                FormatV3::new(1, 3)
            };
            outlier.erasure.this = if wrong_slot_id {
                outlier.erasure.sets[0][0]
            } else {
                outlier.erasure.sets[0][2]
            };
            save_format_file(&disks[2], &Some(outlier))
                .await
                .expect("outlier format should be written");

            assert_eq!(
                connect_load_init_formats(true, &mut disks, 1, 3, None)
                    .await
                    .expect("two valid members should select the majority format"),
                expected
            );
            assert!(disks[0].is_some() && disks[1].is_some());
            assert!(disks[2].is_none(), "the outlier disk must not enter the selected erasure set");
        }
    }

    #[tokio::test]
    #[serial]
    async fn existing_format_load_publishes_only_validated_quorum_disk_ids() {
        reset_local_disk_test_state().await;
        let (_temp_dir, mut disks) = local_disks(5).await;
        let canonical = FormatV3::new(1, 5);
        for (index, disk) in disks.iter().enumerate().take(3) {
            let mut disk_format = canonical.clone();
            disk_format.erasure.this = canonical.erasure.sets[0][index];
            save_format_file(disk, &Some(disk_format))
                .await
                .expect("canonical format should be written");
        }
        let canonical_id = canonical.erasure.sets[0][0];
        let mut foreign = FormatV3::new(1, 5);
        foreign.erasure.this = foreign.erasure.sets[0][4];
        let foreign_id = foreign.erasure.this;
        save_format_file(&disks[4], &Some(foreign))
            .await
            .expect("foreign format should be written");
        let mut collision = FormatV3::new(1, 5);
        collision.erasure.sets[0][3] = canonical_id;
        collision.erasure.this = canonical_id;
        save_format_file(&disks[3], &Some(collision))
            .await
            .expect("foreign collision format should be written");
        let canonical_endpoint = disks[0].as_ref().expect("canonical disk should exist").endpoint().to_string();
        let collision_endpoint = disks[3].as_ref().expect("collision disk should exist").endpoint().to_string();
        let foreign_endpoint = disks[4].as_ref().expect("foreign disk should exist").endpoint().to_string();
        let prewarm_endpoints = Endpoints::from(
            disks
                .iter()
                .map(|disk| disk.as_ref().expect("test disk should exist").endpoint())
                .collect::<Vec<_>>(),
        );
        for disk in disks.iter().flatten() {
            disk.set_disk_id(None).await.expect("test disk ID should be reset");
        }
        let (prewarm_disks, prewarm_errors) = init_disks(
            &InstanceContext::new(),
            &prewarm_endpoints,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await;
        assert!(prewarm_errors.iter().all(Option::is_none));
        let prewarm_disks = prewarm_disks
            .into_iter()
            .map(|disk| disk.expect("prewarm disk should exist"))
            .collect::<Vec<_>>();
        let instance_ctx = current_ctx();
        record_local_disks(&instance_ctx, prewarm_disks.clone()).await;
        *instance_ctx.local_disk_set_drives().write().await = vec![vec![prewarm_disks.into_iter().map(Some).collect()]];
        prewarm_local_disk_id_map_with_instance_ctx(&instance_ctx).await;
        instance_ctx
            .local_disk_id_map()
            .write()
            .await
            .insert(canonical_id, collision_endpoint.clone());
        assert!(local_disk_path_by_id(&foreign_id).await.is_some(), "foreign ID should be prewarmed");
        assert_eq!(local_disk_path_by_id(&canonical_id).await, Some(collision_endpoint));
        disks[4] = None;

        connect_load_init_formats(true, &mut disks, 1, 5, None)
            .await
            .expect("the canonical strict majority should load");

        assert!(disks[..3].iter().all(Option::is_some));
        assert!(disks[3..].iter().all(Option::is_none));
        assert_eq!(local_disk_path_by_id(&canonical_id).await, Some(canonical_endpoint.clone()));
        assert_eq!(local_disk_path_by_id(&foreign_id).await, None);
        assert!(
            instance_ctx
                .local_disk_map()
                .read()
                .await
                .get(&foreign_endpoint)
                .is_some_and(Option::is_none)
        );
        assert!(instance_ctx.local_disk_set_drives().read().await[0][0][4].is_none());
        assert!(find_local_disk_by_ref(&foreign_id.to_string()).await.is_none());
        assert_eq!(
            find_local_disk_by_ref(&canonical_id.to_string())
                .await
                .map(|disk| disk.endpoint().to_string()),
            Some(canonical_endpoint)
        );
        reset_local_disk_test_state().await;
    }

    #[test]
    fn persisted_migration_quorum_ignores_nonmember_read_errors() {
        for drive_count in [3, 4] {
            let reference = FormatV3::new(1, drive_count);
            let required = drive_count / 2 + 1;
            let mut formats = vec![None; drive_count];
            let mut errors = (0..drive_count).map(|_| None).collect::<Vec<Option<DiskError>>>();
            for (index, format) in formats.iter_mut().enumerate().take(required) {
                let mut disk_format = reference.clone();
                disk_format.erasure.this = reference.erasure.sets[0][index];
                *format = Some(disk_format);
            }
            errors[drive_count - 1] = Some(DiskError::FaultyDisk);

            let (selected, members) =
                select_persisted_migration_format(&formats, errors, &reference, drive_count, Some(DiskError::FaultyDisk))
                    .expect("a persisted strict majority must outrank a nonmember read error")
                    .expect("the persisted formats should be compatible");

            assert_eq!(selected.shared_identity(), reference.shared_identity());
            assert_eq!(members.iter().filter(|member| **member).count(), required);
            assert!(members[..required].iter().all(|member| *member));
            assert!(members[required..].iter().all(|member| !*member));
        }
    }

    #[tokio::test]
    async fn existing_format_load_excludes_a_malformed_outlier() {
        let (_temp_dir, mut disks) = local_disks(3).await;
        let mut majority = FormatV3::new(1, 3);
        let mut expected = majority.clone();
        expected.erasure.this = Uuid::nil();

        for (index, disk) in disks.iter().take(2).enumerate() {
            majority.erasure.this = majority.erasure.sets[0][index];
            save_format_file(disk, &Some(majority.clone()))
                .await
                .expect("majority format should be written");
        }
        let mut malformed = majority;
        malformed.erasure.sets[0][1] = malformed.erasure.sets[0][0];
        malformed.erasure.this = malformed.erasure.sets[0][2];
        save_format_file(&disks[2], &Some(malformed))
            .await
            .expect("malformed outlier should be written");

        assert_eq!(
            connect_load_init_formats(true, &mut disks, 1, 3, None)
                .await
                .expect("one malformed outlier must not block a valid strict majority"),
            expected
        );
        assert!(disks[0].is_some() && disks[1].is_some());
        assert!(disks[2].is_none(), "the malformed outlier must be isolated");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn format_observer_preserves_bootstrap_routes_until_the_real_creator_finishes() {
        use crate::disk::os::prepared_publication_test_hooks::{Stage, install_at};
        use std::time::Duration;

        let (_root, disks) = local_disks_with_set_width(6, 3).await;
        let context = Arc::new(InstanceContext::new());
        let registered = disks.iter().flatten().cloned().collect::<Vec<_>>();
        record_local_disks(&context, registered).await;
        *context.local_disk_set_drives().write().await = vec![disks.chunks(3).map(|set| set.to_vec()).collect()];
        let mut hooks = Vec::new();
        let mut entered = Vec::new();
        let mut releases = Vec::new();
        for slot in [2, 5] {
            let destination = disks[slot]
                .as_ref()
                .expect("paused format disk exists")
                .get_object_path_for_io_if_local(RUSTFS_META_BUCKET, FORMAT_CONFIG_FILE)
                .expect("format publication uses a real local backend")
                .expect("format publication path");
            let (arrived, arrival) = tokio::sync::oneshot::channel();
            let (release, released) = std::sync::mpsc::channel();
            hooks.push(install_at(Stage::PreparedRename, &destination, move || {
                let _ = arrived.send(());
                let _ = released.recv();
            }));
            entered.push(arrival);
            releases.push(release);
        }
        let creator_context = context.clone();
        let mut creator_disks = disks.clone();
        let creator = tokio::spawn(async move {
            let result =
                connect_load_init_formats_with_instance_ctx(&creator_context, true, &mut creator_disks, 2, 3, None).await;
            (result, creator_disks)
        });
        for arrival in entered {
            tokio::time::timeout(Duration::from_secs(5), arrival)
                .await
                .expect("creator reaches each actual paused format rename")
                .expect("format rename reports its physical entry");
        }
        let partial = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let bytes = format_bytes(&disks).await;
                if bytes
                    .iter()
                    .enumerate()
                    .all(|(slot, bytes)| bytes.is_some() != matches!(slot, 2 | 5))
                {
                    break bytes;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("other physical format publications reach two real copies per three-disk set");
        let mut observer_disks = disks.clone();
        let observer = connect_load_init_formats_with_instance_ctx(&context, false, &mut observer_disks, 2, 3, None)
            .await
            .expect("the observer loads each set at read quorum without waiting for its third format");
        assert_eq!(observer.pool_meta_bootstrap_authority, PoolMetaBootstrapAuthority::None);
        assert!(observer_disks.chunks(3).all(|set| set.iter().flatten().count() == 2));
        assert!(
            observer_disks[2].is_none() && observer_disks[5].is_none(),
            "unformatted routes are never service votes"
        );
        {
            let slots = context.local_disk_set_drives();
            let slots = slots.read().await;
            assert!(
                slots[0][0][2].is_none() && slots[0][1][2].is_none(),
                "runtime voting slots must also exclude both unformatted paths"
            );
        }
        assert_eq!(format_bytes(&disks).await, partial, "the observer cannot publish or rewrite formats");
        {
            let routes = context.local_disk_map();
            let routes = routes.read().await;
            for slot in [2, 5] {
                let endpoint = disks[slot]
                    .as_ref()
                    .expect("original participant exists")
                    .endpoint()
                    .to_string();
                assert!(
                    routes.get(&endpoint).is_some_and(Option::is_some),
                    "the actual bootstrap RPC path must survive while its format publisher is in flight"
                );
            }
        }
        assert!(
            !creator.is_finished(),
            "the elected formatter still waits for both actual ALLN publications"
        );
        for release in releases {
            release.send(()).expect("release the actual format rename");
        }
        let (created, creator_disks) = tokio::time::timeout(Duration::from_secs(5), creator)
            .await
            .expect("the real formatter finishes after its physical publications are released")
            .expect("format creator joins");
        let created = created.expect("the original all-unformatted creator commits its complete format");
        assert_eq!(created.pool_meta_bootstrap_authority, PoolMetaBootstrapAuthority::Fresh);
        let (formats, errors) = load_format_erasure_all(&creator_disks, false).await;
        assert!(errors.iter().all(Option::is_none), "all actual formats are readable: {errors:?}");
        assert!(formats_match_reference_slots(&formats, &created.format, 0));
        assert!(
            observer_disks[2].is_none() && observer_disks[5].is_none(),
            "bootstrap routing never promotes an observer's votes"
        );
        drop(hooks);
    }

    #[tokio::test]
    async fn existing_format_keeps_only_explicitly_unformatted_local_bootstrap_routes() {
        for invalid_format_is_directory in [false, true] {
            let (_root, mut disks) = local_disks(8).await;
            let context = Arc::new(InstanceContext::new());
            let canonical = FormatV3::new(1, 8);
            for (slot, disk) in disks.iter().enumerate().take(5) {
                let mut format = canonical.clone();
                format.erasure.this = canonical.erasure.sets[0][slot];
                save_format_file(disk, &Some(format))
                    .await
                    .expect("actual canonical majority format");
            }
            let mut foreign = FormatV3::new(1, 8);
            foreign.erasure.this = foreign.erasure.sets[0][6];
            let foreign_id = foreign.erasure.this;
            save_format_file(&disks[6], &Some(foreign))
                .await
                .expect("actual foreign format");
            disks[6]
                .as_ref()
                .expect("foreign disk exists")
                .set_disk_id_state(Some(Uuid::new_v4()))
                .await
                .expect("model a stale wrapper UUID without changing the foreign format");
            let invalid_path = disks[7]
                .as_ref()
                .expect("invalid format participant exists")
                .path()
                .join(RUSTFS_META_BUCKET)
                .join(FORMAT_CONFIG_FILE);
            tokio::fs::create_dir_all(invalid_path.parent().expect("format parent"))
                .await
                .expect("invalid format's real metadata directory");
            if invalid_format_is_directory {
                tokio::fs::create_dir(&invalid_path)
                    .await
                    .expect("actual format read I/O failure");
            } else {
                tokio::fs::write(&invalid_path, b"invalid format JSON")
                    .await
                    .expect("actual corrupt format bytes");
            }
            let physical_disks = disks.clone();
            let before = format_bytes(&physical_disks[..7]).await;
            record_local_disks(&context, disks.iter().flatten().cloned().collect()).await;
            *context.local_disk_set_drives().write().await = vec![vec![disks.clone()]];
            let unformatted_endpoint = disks[5]
                .as_ref()
                .expect("unformatted participant exists")
                .endpoint()
                .to_string();
            let foreign_endpoint = disks[6].as_ref().expect("foreign participant exists").endpoint().to_string();
            let invalid_endpoint = disks[7].as_ref().expect("invalid participant exists").endpoint().to_string();
            context
                .local_disk_id_map()
                .write()
                .await
                .insert(foreign_id, foreign_endpoint.clone());
            let (_, errors, bootstrap_routes) = load_format_erasure_all_observing_bootstrap_routes(&disks, false).await;
            assert!(matches!(errors[5], Some(DiskError::UnformattedDisk)));
            assert!(
                matches!(errors[6], Some(DiskError::UnformattedDisk)),
                "the public error still normalizes stale DiskNotFound"
            );
            assert_eq!(bootstrap_routes, [false, false, false, false, false, true, false, false]);
            let loaded = connect_load_init_formats_with_instance_ctx(&context, false, &mut disks, 1, 8, None)
                .await
                .expect("a real formatted majority remains available");
            assert_eq!(loaded.pool_meta_bootstrap_authority, PoolMetaBootstrapAuthority::None);
            assert_eq!(disks.iter().flatten().count(), 5);
            assert!(disks[5..].iter().all(Option::is_none));
            assert!(
                context.local_disk_set_drives().read().await[0][0][5..]
                    .iter()
                    .all(Option::is_none)
            );
            let routes = context.local_disk_map();
            let routes = routes.read().await;
            assert!(routes.get(&unformatted_endpoint).is_some_and(Option::is_some));
            assert!(routes.get(&foreign_endpoint).is_some_and(Option::is_none));
            assert!(routes.get(&invalid_endpoint).is_some_and(Option::is_none));
            drop(routes);
            assert!(!context.local_disk_id_map().read().await.contains_key(&foreign_id));
            assert_eq!(
                format_bytes(&physical_disks[..7]).await,
                before,
                "route retention cannot rewrite any actual format, including a foreign stale-ID disk"
            );
            if invalid_format_is_directory {
                assert!(
                    tokio::fs::metadata(&invalid_path)
                        .await
                        .expect("invalid format path remains")
                        .is_dir()
                );
            } else {
                assert_eq!(
                    tokio::fs::read(&invalid_path).await.expect("corrupt format remains"),
                    b"invalid format JSON"
                );
            }
        }
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn replacement_format_publication_keeps_interoperable_rename_contract() {
        use crate::disk::os::prepared_publication_test_hooks::{Stage, install_at};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (_directory, disks) = local_disks(1).await;
        let disk = disks[0].as_ref().expect("replacement fixture disk");
        let destination = disk
            .get_object_path_for_io_if_local(RUSTFS_META_BUCKET, FORMAT_CONFIG_FILE)
            .expect("format publication uses a real local backend")
            .expect("format publication path");
        let renamed = Arc::new(AtomicUsize::new(0));
        let observed = renamed.clone();
        let _hook = install_at(Stage::Rename, &destination, move || {
            observed.fetch_add(1, Ordering::SeqCst);
        });
        let mut format = FormatV3::new(1, 1);
        format.erasure.this = format.erasure.sets[0][0];
        save_format_file(&disks[0], &Some(format.clone()))
            .await
            .expect("publish replacement through established RPCs");
        assert_eq!(
            renamed.load(Ordering::SeqCst),
            1,
            "replacement publication uses the interoperable durable rename"
        );
        assert_eq!(load_format_erasure(disk, false).await.expect("load replacement format"), format);
        assert_eq!(disk.get_disk_id().await.expect("load replacement identity"), Some(format.erasure.this));
    }

    #[tokio::test]
    async fn fresh_format_load_initializes_all_disks() {
        let (_temp_dir, mut disks) = local_disks(3).await;

        let loaded = connect_load_init_formats_with_instance_ctx(&current_ctx(), true, &mut disks, 1, 3, None)
            .await
            .expect("fresh disks should receive a storage format");
        assert_eq!(loaded.pool_meta_bootstrap_authority, PoolMetaBootstrapAuthority::Fresh);
        let format = loaded.format;

        let (formats, errors) = load_format_erasure_all(&disks, false).await;
        assert!(errors.iter().all(Option::is_none), "every disk should load its fresh format: {errors:?}");
        assert!(
            formats_match_reference_slots(&formats, &format, 0),
            "fresh format publication must preserve every disk slot"
        );
    }

    #[tokio::test]
    async fn fresh_format_load_does_not_initialize_with_a_missing_disk() {
        let (_temp_dir, mut disks) = two_local_disks_with_missing_third().await;

        assert!(matches!(
            connect_load_init_formats(true, &mut disks, 1, 3, None).await,
            Err(Error::FirstDiskWait)
        ));
        assert!(matches!(
            connect_load_init_formats(false, &mut disks, 1, 3, None).await,
            Err(Error::NotFirstDisk)
        ));

        let (formats, errors) = load_format_erasure_all(&disks, false).await;
        assert!(formats.iter().all(Option::is_none));
        assert!(matches!(
            errors.as_slice(),
            [
                Some(DiskError::UnformattedDisk),
                Some(DiskError::UnformattedDisk),
                Some(DiskError::DiskNotFound)
            ]
        ));
    }

    #[tokio::test]
    async fn compatible_legacy_format_migrates() {
        let (_temp_dir, mut disks) = local_disks(3).await;
        let legacy = FormatV3::new(1, 3);
        write_legacy_majority(&disks, &legacy).await;

        let mut expected = legacy;
        expected.erasure.this = Uuid::nil();
        let loaded = connect_load_init_formats_with_instance_ctx(&current_ctx(), true, &mut disks, 1, 3, None)
            .await
            .expect("compatible legacy format should migrate");
        assert_eq!(loaded.format, expected);
        assert_eq!(loaded.pool_meta_bootstrap_authority, PoolMetaBootstrapAuthority::LegacyAdoption);
        let (formats, errors) = load_format_erasure_all(&disks, false).await;
        assert!(
            errors.iter().all(Option::is_none),
            "every available disk should receive the migrated format"
        );
        for (index, format) in formats.iter().enumerate() {
            assert_eq!(
                format.as_ref().map(|format| format.erasure.this),
                Some(expected.erasure.sets[0][index]),
                "the migrated format must preserve each disk's physical slot"
            );
        }
    }

    #[tokio::test]
    async fn compatible_single_drive_legacy_format_marks_adoption_proof() {
        let (_temp_dir, mut disks) = local_disks(1).await;
        let legacy = FormatV3::new(1, 1);
        write_legacy_majority(&disks, &legacy).await;

        let loaded = connect_load_init_formats_with_instance_ctx(&current_ctx(), true, &mut disks, 1, 1, None)
            .await
            .expect("single-drive MinIO format should migrate");

        assert_eq!(loaded.pool_meta_bootstrap_authority, PoolMetaBootstrapAuthority::LegacyAdoption);
    }

    #[tokio::test]
    async fn existing_migrated_format_keeps_legacy_adoption_proof() {
        let (_temp_dir, mut disks) = local_disks(1).await;
        let legacy = FormatV3::new(1, 1);
        write_legacy_majority(&disks, &legacy).await;

        connect_load_init_formats_with_instance_ctx(&current_ctx(), true, &mut disks, 1, 1, None)
            .await
            .expect("first run should migrate the MinIO format");
        let loaded = connect_load_init_formats_with_instance_ctx(&current_ctx(), true, &mut disks, 1, 1, None)
            .await
            .expect("retry after a partial adoption should reload the migrated RustFS format");

        assert_eq!(loaded.pool_meta_bootstrap_authority, PoolMetaBootstrapAuthority::LegacyAdoption);
    }

    #[tokio::test]
    async fn existing_rustfs_format_without_legacy_source_is_not_legacy_adoption() {
        let (_temp_dir, mut disks) = local_disks(1).await;
        let mut format = FormatV3::new(1, 1);
        format.erasure.this = format.erasure.sets[0][0];
        save_format_file(&disks[0], &Some(format))
            .await
            .expect("existing RustFS format should be written");

        let loaded = connect_load_init_formats_with_instance_ctx(&current_ctx(), true, &mut disks, 1, 1, None)
            .await
            .expect("existing RustFS format should load");

        assert_eq!(loaded.pool_meta_bootstrap_authority, PoolMetaBootstrapAuthority::None);
    }

    #[tokio::test]
    async fn compatible_legacy_format_migrates_when_the_file_is_missing() {
        let (_temp_dir, mut disks) = local_disks(3).await;
        let legacy = FormatV3::new(1, 3);
        write_legacy_majority(&disks, &legacy).await;
        disks[2]
            .as_ref()
            .expect("third legacy disk should exist")
            .make_volume(MIGRATING_META_BUCKET)
            .await
            .expect("legacy metadata volume should be created without a format file");

        connect_load_init_formats(true, &mut disks, 1, 3, None)
            .await
            .expect("a missing legacy format file should be initialized from the majority");
        let (formats, errors) = load_format_erasure_all(&disks, false).await;
        assert!(
            errors.iter().all(Option::is_none),
            "every available disk should receive the migrated format"
        );
        assert_eq!(
            formats[2].as_ref().map(|format| format.erasure.this),
            Some(legacy.erasure.sets[0][2]),
            "the missing legacy format file must be replaced with the third slot"
        );
    }

    #[tokio::test]
    async fn legacy_format_migration_resumes_partial_rustfs_writes() {
        for drive_count in [2, 3, 4] {
            let (_temp_dir, mut disks) = local_disks(drive_count).await;
            let legacy = FormatV3::new(1, drive_count);
            write_legacy_majority(&disks, &legacy).await;
            for (index, disk) in disks.iter().enumerate().take(drive_count / 2) {
                let mut disk_format = legacy.clone();
                disk_format.erasure.this = legacy.erasure.sets[0][index];
                save_format_file(disk, &Some(disk_format))
                    .await
                    .expect("partial RustFS format should be written");
            }

            let mut expected = legacy;
            expected.erasure.this = Uuid::nil();
            assert_eq!(
                connect_load_init_formats(true, &mut disks, 1, drive_count, None)
                    .await
                    .expect("a partial migration should resume from the legacy quorum"),
                expected
            );
            let (formats, errors) = load_format_erasure_all(&disks, false).await;
            assert!(errors.iter().all(Option::is_none), "the resumed migration should format every disk");
            for (index, format) in formats.iter().enumerate() {
                assert_eq!(
                    format.as_ref().map(|format| format.erasure.this),
                    Some(expected.erasure.sets[0][index]),
                    "the resumed migration must preserve each physical slot"
                );
            }
        }
    }

    #[tokio::test]
    async fn legacy_format_migration_resumes_to_quorum_with_an_unavailable_disk() {
        let (_temp_dir, mut disks) = two_local_disks_with_missing_third().await;
        let legacy = FormatV3::new(1, 3);
        write_legacy_majority(&disks, &legacy).await;
        let mut partial = legacy.clone();
        partial.erasure.this = partial.erasure.sets[0][0];
        save_format_file(&disks[0], &Some(partial))
            .await
            .expect("partial RustFS format should be written");

        let mut expected = legacy;
        expected.erasure.this = Uuid::nil();
        assert_eq!(
            connect_load_init_formats(true, &mut disks, 1, 3, None)
                .await
                .expect("the available blank disk should complete the migration quorum"),
            expected
        );
        let (formats, errors) = load_format_erasure_all(&disks, false).await;
        assert!(formats[0].is_some() && formats[1].is_some());
        assert!(formats[2].is_none());
        assert!(matches!(errors[2], Some(DiskError::DiskNotFound)));
    }

    #[tokio::test]
    async fn legacy_format_migration_rejects_a_foreign_partial_rustfs_format() {
        for first_disk in [false, true] {
            for drive_count in [2, 3] {
                let (_temp_dir, mut disks) = local_disks(drive_count).await;
                let legacy = FormatV3::new(1, drive_count);
                write_legacy_majority(&disks, &legacy).await;
                let mut foreign = FormatV3::new(1, drive_count);
                foreign.erasure.this = foreign.erasure.sets[0][0];
                let foreign_id = foreign.id;
                save_format_file(&disks[0], &Some(foreign))
                    .await
                    .expect("foreign partial RustFS format should be written");

                let result = connect_load_init_formats(first_disk, &mut disks, 1, drive_count, None).await;
                if !first_disk && drive_count == 3 {
                    assert!(matches!(result, Err(Error::ErasureReadQuorum)), "a follower below read quorum must wait");
                } else {
                    assert!(
                        matches!(result, Err(Error::CorruptedFormat)),
                        "an eligible reader or migration writer must reject the foreign legacy layout"
                    );
                }
                let (formats, _) = load_format_erasure_all(&disks, false).await;
                assert_eq!(formats[0].as_ref().map(|format| format.id), Some(foreign_id));
                assert!(formats[1..].iter().all(Option::is_none), "foreign partial state must not be extended");
            }
        }
    }

    #[tokio::test]
    async fn legacy_format_migration_rejects_a_wrong_slot_partial_rustfs_format() {
        let (_temp_dir, mut disks) = local_disks(3).await;
        let legacy = FormatV3::new(1, 3);
        write_legacy_majority(&disks, &legacy).await;
        let mut wrong_slot = legacy;
        wrong_slot.erasure.this = wrong_slot.erasure.sets[0][1];
        save_format_file(&disks[0], &Some(wrong_slot))
            .await
            .expect("wrong-slot partial RustFS format should be written");

        let error = connect_load_init_formats(true, &mut disks, 1, 3, None)
            .await
            .expect_err("a wrong-slot partial RustFS format must be rejected");
        assert!(matches!(error, Error::CorruptedFormat), "unexpected error: {error:?}");
        let (formats, errors) = load_format_erasure_all(&disks, false).await;
        assert!(matches!(errors[0], Some(DiskError::InconsistentDisk)));
        assert!(formats[1..].iter().all(Option::is_none), "wrong-slot partial state must not be extended");
    }

    #[tokio::test]
    async fn legacy_format_migration_does_not_extend_a_malformed_rustfs_format() {
        let (_temp_dir, mut disks) = local_disks(3).await;
        let legacy = FormatV3::new(1, 3);
        write_legacy_majority(&disks, &legacy).await;
        write_rustfs_bytes(&disks[0], bytes::Bytes::from_static(b"{not-json")).await;

        assert!(connect_load_init_formats(true, &mut disks, 1, 3, None).await.is_err());
        let (formats, _) = load_format_erasure_all(&disks, false).await;
        assert!(formats.iter().all(Option::is_none), "malformed partial state must not be extended");
    }

    #[tokio::test]
    async fn incompatible_legacy_format_fails_closed() {
        let (_temp_dir, mut disks) = local_disks(3).await;
        let mut legacy = FormatV3::new(1, 3);
        legacy.id = Uuid::nil();
        write_legacy_majority(&disks, &legacy).await;

        assert!(matches!(
            connect_load_init_formats(true, &mut disks, 1, 3, None).await,
            Err(Error::CorruptedFormat)
        ));

        let (formats, errors) = load_format_erasure_all(&disks, false).await;
        assert!(formats.iter().all(Option::is_none), "incompatible legacy metadata must not be replaced");
        assert!(
            errors.iter().all(|error| matches!(error, Some(DiskError::UnformattedDisk))),
            "fresh RustFS formats must not be written after a rejected migration: {errors:?}"
        );
    }

    #[tokio::test]
    async fn legacy_format_migration_rejects_a_foreign_minority() {
        let (_temp_dir, mut disks) = local_disks(3).await;
        let majority = FormatV3::new(1, 3);
        write_legacy_majority(&disks, &majority).await;
        let minority = FormatV3::new(1, 3);
        let mut minority_disk = minority;
        minority_disk.erasure.this = minority_disk.erasure.sets[0][2];
        write_legacy_format(&disks[2], &minority_disk).await;

        assert!(matches!(
            connect_load_init_formats(true, &mut disks, 1, 3, None).await,
            Err(Error::CorruptedFormat)
        ));
        let (formats, _) = load_format_erasure_all(&disks, false).await;
        assert!(formats.iter().all(Option::is_none), "a foreign legacy minority must not be overwritten");
    }

    #[tokio::test]
    async fn legacy_format_migration_rejects_a_wrong_slot_minority() {
        let (_temp_dir, mut disks) = local_disks(3).await;
        let majority = FormatV3::new(1, 3);
        write_legacy_majority(&disks, &majority).await;
        let mut wrong_slot = majority;
        wrong_slot.erasure.this = wrong_slot.erasure.sets[0][1];
        write_legacy_format(&disks[2], &wrong_slot).await;

        assert!(matches!(
            connect_load_init_formats(true, &mut disks, 1, 3, None).await,
            Err(Error::CorruptedFormat)
        ));
        let (formats, _) = load_format_erasure_all(&disks, false).await;
        assert!(
            formats.iter().all(Option::is_none),
            "a wrong-slot legacy minority must not be overwritten"
        );
    }

    #[tokio::test]
    async fn legacy_format_migration_rejects_a_malformed_minority() {
        let (_temp_dir, mut disks) = local_disks(3).await;
        let majority = FormatV3::new(1, 3);
        write_legacy_majority(&disks, &majority).await;
        write_legacy_bytes(&disks[2], bytes::Bytes::from_static(b"{not-json")).await;

        assert!(matches!(
            connect_load_init_formats(true, &mut disks, 1, 3, None).await,
            Err(Error::CorruptedFormat)
        ));
        let (formats, _) = load_format_erasure_all(&disks, false).await;
        assert!(formats.iter().all(Option::is_none), "a malformed legacy minority must not be overwritten");
    }

    #[tokio::test]
    async fn legacy_format_migration_rejects_an_empty_minority() {
        let (_temp_dir, mut disks) = local_disks(3).await;
        let majority = FormatV3::new(1, 3);
        write_legacy_majority(&disks, &majority).await;
        write_legacy_bytes(&disks[2], bytes::Bytes::new()).await;

        assert!(matches!(
            connect_load_init_formats(true, &mut disks, 1, 3, None).await,
            Err(Error::CorruptedFormat)
        ));
        let (formats, _) = load_format_erasure_all(&disks, false).await;
        assert!(formats.iter().all(Option::is_none), "an empty legacy minority must not be overwritten");
    }

    #[tokio::test]
    async fn legacy_format_migration_rejects_a_parseable_invalid_minority() {
        let (_temp_dir, mut disks) = local_disks(3).await;
        let majority = FormatV3::new(1, 3);
        write_legacy_majority(&disks, &majority).await;
        let mut invalid = majority;
        invalid.id = Uuid::nil();
        invalid.erasure.this = invalid.erasure.sets[0][2];
        write_legacy_format(&disks[2], &invalid).await;

        assert!(matches!(
            connect_load_init_formats(true, &mut disks, 1, 3, None).await,
            Err(Error::CorruptedFormat)
        ));
        let (formats, _) = load_format_erasure_all(&disks, false).await;
        assert!(
            formats.iter().all(Option::is_none),
            "a parseable invalid legacy minority must not be overwritten"
        );
    }

    #[tokio::test]
    async fn legacy_format_migration_rejects_conflicting_candidates_without_a_quorum() {
        let (_temp_dir, mut disks) = local_disks(3).await;
        for (index, disk) in disks.iter().enumerate().take(2) {
            let mut disk_format = FormatV3::new(1, 3);
            disk_format.erasure.this = disk_format.erasure.sets[0][index];
            write_legacy_format(disk, &disk_format).await;
        }

        assert!(matches!(
            connect_load_init_formats(true, &mut disks, 1, 3, None).await,
            Err(Error::CorruptedFormat)
        ));
        let (formats, _) = load_format_erasure_all(&disks, false).await;
        assert!(formats.iter().all(Option::is_none), "a legacy split vote must not write RustFS formats");
    }

    #[test]
    fn is_unformatted_or_transient_network_classifies_errors() {
        // UnformattedDisk is recognized.
        assert!(is_unformatted_or_transient_network(&Some(DiskError::UnformattedDisk)));
        // None (healthy disk) is not.
        assert!(!is_unformatted_or_transient_network(&None));
        // Transient network errors are recognized.
        assert!(is_unformatted_or_transient_network(&Some(DiskError::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            "connection refused"
        )))));
        assert!(is_unformatted_or_transient_network(&Some(DiskError::Timeout)));
        // Non-network errors are not.
        assert!(!is_unformatted_or_transient_network(&Some(DiskError::FileNotFound)));
        assert!(!is_unformatted_or_transient_network(&Some(DiskError::CorruptedFormat)));
        assert!(!is_unformatted_or_transient_network(&Some(DiskError::DiskFull)));
        assert!(should_init_erasure_disks(&[
            Some(DiskError::UnformattedDisk),
            Some(DiskError::UnformattedDisk),
        ]));
        assert!(
            !should_init_erasure_disks(&[Some(DiskError::UnformattedDisk), Some(DiskError::Timeout)]),
            "an unreachable peer is not fresh-topology proof"
        );
    }

    proptest::proptest! {
        #[test]
        fn format_json_template_fast_parse_matches_full_decode(
            slot_bytes in proptest::array::uniform16(proptest::num::u8::ANY),
            mutations in proptest::collection::vec((0usize..4096, proptest::num::u8::ANY), 0..12),
        ) {
            let reference = FormatV3::new(2, 4);
            let template = FormatJsonTemplate::from_reference(&reference).expect("valid template");
            let slot = Uuid::from_bytes(slot_bytes);
            let mut raw = template.render_for_slot(slot).to_vec();
            proptest::prop_assert_eq!(template.try_parse_matching_slot(&raw), Some(slot));
            for (index, value) in mutations {
                let index = index % raw.len();
                raw[index] = value;
            }
            if let Some(parsed_slot) = template.try_parse_matching_slot(&raw) {
                let parsed = FormatV3::try_from(raw.as_slice()).expect("fast-path accepted bytes must decode");
                proptest::prop_assert_eq!(parsed.erasure.this, parsed_slot);
                proptest::prop_assert_eq!(parsed.shared_identity(), reference.shared_identity());
            }
        }

        #[test]
        fn format_json_template_rejects_truncated_or_extended_payloads(cut in 0usize..4096) {
            let reference = FormatV3::new(2, 4);
            let template = FormatJsonTemplate::from_reference(&reference).expect("valid template");
            let mut raw = template.render_for_slot(reference.erasure.sets[0][0]).to_vec();
            let truncated = cut % raw.len();
            proptest::prop_assert_eq!(template.try_parse_matching_slot(&raw[..truncated]), None);
            raw.push(b' ');
            proptest::prop_assert_eq!(template.try_parse_matching_slot(&raw), None);
        }
    }

    #[test]
    fn format_json_template_rejects_invalid_uuid_and_utf8() {
        let reference = FormatV3::new(2, 4);
        let template = FormatJsonTemplate::from_reference(&reference).expect("valid template");
        let mut raw = template.render_for_slot(reference.erasure.sets[0][0]).to_vec();
        for invalid in [b'g', 0xff, b'"', b'|'] {
            raw[template.prefix.len()] = invalid;
            assert_eq!(template.try_parse_matching_slot(&raw), None);
        }
    }

    #[test]
    fn format_json_template_renders_and_validates_slot_uuids_in_o1() {
        let mut reference = FormatV3::new(4, 16);
        let slot_a = reference.erasure.sets[0][0];
        let slot_b = reference.erasure.sets[3][15];
        reference.erasure.this = slot_a;

        let template = FormatJsonTemplate::from_reference(&reference).expect("template must split around erasure.this");
        let rendered_b = template.render_for_slot(slot_b);
        assert_eq!(template.try_parse_matching_slot(&rendered_b), Some(slot_b));

        let parsed_b = FormatV3::try_from(rendered_b.as_ref()).expect("rendered format must parse as FormatV3");
        assert_eq!(parsed_b.id, reference.id);
        assert_eq!(parsed_b.erasure.this, slot_b);
        assert_eq!(parsed_b.erasure.sets, reference.erasure.sets);

        // A payload from a different deployment must fail template matching.
        let mut other = FormatV3::new(4, 16);
        other.erasure.this = slot_b;
        let other_json = other.to_json().expect("serialize other format");
        assert_eq!(template.try_parse_matching_slot(other_json.as_bytes()), None);
    }
}

// #[derive(Debug, PartialEq, thiserror::Error)]
// pub enum ErasureError {
//     #[error("erasure read quorum")]
//     ErasureReadQuorum,

//     #[error("erasure write quorum")]
//     _ErasureWriteQuorum,

//     #[error("not first disk")]
//     NotFirstDisk,

//     #[error("first disk wait")]
//     FirstDiskWait,

//     #[error("invalid part id {0}")]
//     InvalidPart(usize),
// }

// impl ErasureError {
//     pub fn is(&self, err: &Error) -> bool {
//         if let Some(e) = err.downcast_ref::<ErasureError>() {
//             return self == e;
//         }

//         false
//     }
// }

// impl ErasureError {
//     pub fn to_u32(&self) -> u32 {
//         match self {
//             ErasureError::ErasureReadQuorum => 0x01,
//             ErasureError::_ErasureWriteQuorum => 0x02,
//             ErasureError::NotFirstDisk => 0x03,
//             ErasureError::FirstDiskWait => 0x04,
//             ErasureError::InvalidPart(_) => 0x05,
//         }
//     }

//     pub fn from_u32(error: u32) -> Option<Self> {
//         match error {
//             0x01 => Some(ErasureError::ErasureReadQuorum),
//             0x02 => Some(ErasureError::_ErasureWriteQuorum),
//             0x03 => Some(ErasureError::NotFirstDisk),
//             0x04 => Some(ErasureError::FirstDiskWait),
//             0x05 => Some(ErasureError::InvalidPart(Default::default())),
//             _ => None,
//         }
//     }
// }

#[cfg(test)]
#[path = "init_format_bootstrap_tests.rs"]
mod bootstrap_tests;
