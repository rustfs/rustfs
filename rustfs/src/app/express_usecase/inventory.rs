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

//! Scheduled directory inventory delivery to a general-purpose bucket or the source directory.

use super::*;
use crate::app::object::{DefaultObjectUsecase, InternalPutContext};
use crate::app::storage_api::express_usecase::{check_valid_bucket_name_strict, metadata_sys};
use flate2::{Compression, write::GzEncoder};
use md5::Md5;
use rustfs_policy::policy::{
    BucketPolicy, BucketPolicyArgs,
    action::{Action, S3Action},
};
use rustfs_s3express::state::{DirectoryBucketState, InventoryEncryption, InventoryManifestRecord};
use std::collections::HashMap;
use std::io::Write;
use time::OffsetDateTime;

const SERVICE: &str = "s3express.amazonaws.com";
const DAY: i64 = 86_400;
const FIELDS: &[&str] = &[
    "Size",
    "LastModifiedDate",
    "ETag",
    "StorageClass",
    "IsMultipartUploaded",
    "EncryptionStatus",
    "BucketKeyStatus",
    "ChecksumAlgorithm",
    "LifecycleExpirationDate",
];

// A directory ARN is valid only for this exact source, including region and account.
// Never interpret a directory name under a general-purpose bucket ARN.
pub(super) fn validate_configuration<'a>(
    config: &'a InventoryConfiguration,
    source_arn: &str,
) -> Result<Option<&'a str>, ExpressError> {
    let target = if config.destination_bucket == source_arn && source_arn.starts_with("arn:aws:s3express:") {
        None
    } else {
        let name = config
            .destination_bucket
            .strip_prefix("arn:aws:s3:::")
            .filter(|b| !b.ends_with("--x-s3") && check_valid_bucket_name_strict(b).is_ok())
            .ok_or_else(|| {
                ExpressError::InvalidArgument(
                    "Inventory requires a general-purpose bucket ARN or the source directory ARN".into(),
                )
            })?;
        Some(name)
    };
    if config.id.is_empty()
        || config.id.len() > 64
        || !config
            .id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
        || matches!(config.id.as_str(), "." | "..")
    {
        return Err(ExpressError::InvalidArgument("Invalid Inventory configuration ID".into()));
    }
    if config
        .destination_account_id
        .as_ref()
        .is_some_and(|id| id != &configured_account_id())
    {
        return Err(ExpressError::AccessDenied(
            "Inventory destination account does not match this deployment".into(),
        ));
    }
    if !matches!(config.frequency.as_str(), "Daily" | "Weekly")
        || config
            .included_object_versions
            .as_deref()
            .is_some_and(|v| !matches!(v, "Current" | "All"))
    {
        return Err(ExpressError::InvalidArgument(
            "Inventory requires Current or All versions and Daily or Weekly frequency".into(),
        ));
    }
    if config.optional_fields.iter().flatten().any(|f| !FIELDS.contains(&f.as_str())) {
        return Err(ExpressError::MalformedXml(
            "Inventory field is not supported for directory buckets".into(),
        ));
    }
    if config.format != "CSV" || matches!(config.destination_encryption, Some(InventoryEncryption::SseKms(_))) {
        return Err(ExpressError::NotImplemented(
            "Directory inventory currently supports CSV with bucket defaults or SSE-S3".into(),
        ));
    }
    // The CSV filename is longer than the manifest, checksum and Hive paths.
    let source = source_arn.rsplit('/').next().unwrap_or_default();
    if data_path(&inventory_base(source, config), Uuid::nil(), &"0".repeat(32)).len() > 1024 {
        return Err(ExpressError::InvalidArgument("Inventory output key exceeds 1024 bytes".into()));
    }
    Ok(target)
}

fn inventory_base(source: &str, config: &InventoryConfiguration) -> String {
    let mut prefix = config.destination_prefix.clone().unwrap_or_default();
    if !prefix.is_empty() && !prefix.ends_with('/') {
        prefix.push('/');
    }
    format!("{prefix}{source}/{}", config.id)
}

fn data_path(base: &str, job_id: Uuid, md5: &str) -> String {
    format!("{base}/data/{job_id}-{md5}.csv.gz")
}

fn expiration_time(modified: i64, days: u32) -> i64 {
    let earliest = modified.saturating_add(i64::from(days) * DAY);
    earliest.saturating_add((DAY - earliest.rem_euclid(DAY)) % DAY)
}

fn period(config: &InventoryConfiguration) -> i64 {
    if config.frequency == "Weekly" { 7 * DAY } else { DAY }
}

fn due(config: &InventoryConfiguration, history: &[InventoryManifestRecord], now: i64) -> bool {
    config.enabled
        && !history.iter().any(|r| {
            r.config_id == config.id
                && r.config_version == config.version
                && now.saturating_sub(r.generated_at_unix) < period(config)
        })
}

fn timestamp(secs: i64) -> Result<OffsetDateTime, ExpressError> {
    OffsetDateTime::from_unix_timestamp(secs).map_err(|_| ExpressError::InternalError("Invalid inventory timestamp".into()))
}

fn iso8601(secs: i64) -> Result<String, ExpressError> {
    timestamp(secs)?
        .format(&time::format_description::well_known::Rfc3339)
        .map_err(|_| ExpressError::InternalError("Invalid inventory timestamp".into()))
}

fn expiration(bucket: &DirectoryBucketRecord, key: &str, entry: &DirectoryObjectEntry) -> Result<String, ExpressError> {
    bucket
        .lifecycle
        .iter()
        .flat_map(|lc| &lc.rules)
        .filter(|rule| {
            rule.enabled
                && key.starts_with(&rule.prefix)
                && rule.object_size_greater_than.is_none_or(|n| entry.logical_size > n)
                && rule.object_size_less_than.is_none_or(|n| entry.logical_size < n)
        })
        .filter_map(|rule| rule.expiration_days)
        .min()
        .map(|days| iso8601(expiration_time(entry.last_modified_unix, days)))
        .transpose()
        .map(Option::unwrap_or_default)
}

struct Snapshot {
    job_id: Uuid,
    now: i64,
    index: u64,
    schema: String,
    rows: Vec<u8>,
    count: u64,
    total: u64,
}

fn capture(
    bucket: &DirectoryBucketRecord,
    config: &InventoryConfiguration,
    index: u64,
    now: i64,
) -> Result<Snapshot, ExpressError> {
    let mut digest = Sha256::new();
    digest.update(bucket.bucket_instance_id.as_bytes());
    digest.update(config.version.to_be_bytes());
    digest.update(now.div_euclid(period(config)).to_be_bytes());
    digest.update(config.id.as_bytes());
    let mut job = [0u8; 16];
    job.copy_from_slice(&digest.finalize()[..16]);

    let mut result = Snapshot {
        job_id: Uuid::from_bytes(job),
        now,
        index,
        schema: "Bucket, Key".to_owned(),
        rows: Vec::new(),
        count: 0,
        total: 0,
    };
    let include_versions = config.included_object_versions.as_deref() == Some("All");
    if include_versions {
        result.schema.push_str(", VersionId, IsLatest, IsDeleteMarker");
    }
    let fields = FIELDS
        .iter()
        .copied()
        .filter(|field| config.optional_fields.iter().flatten().any(|v| v.as_str() == *field))
        .collect::<Vec<_>>();
    for field in &fields {
        result.schema.push_str(", ");
        result.schema.push_str(field);
    }
    let prefix = config.prefix.as_deref().unwrap_or_default();
    for (key, entry) in bucket
        .objects
        .range::<str, _>((std::ops::Bound::Included(prefix), std::ops::Bound::Unbounded))
        .take_while(|(k, _)| k.starts_with(prefix))
    {
        // The key is URL-encoded before CSV quoting, including embedded commas, quotes and CR/LF.
        let mut row = format!("\"{}\",\"{}\"", bucket.name, urlencoding::encode(key));
        if include_versions {
            // Directory buckets have a single current, unversioned object and no delete markers.
            row.push_str(",\"\",\"true\",\"false\"");
        }
        for field in &fields {
            let value = match *field {
                "Size" => entry.logical_size.to_string(),
                "ETag" => entry.etag.trim_matches('"').to_owned(),
                "LastModifiedDate" => iso8601(entry.last_modified_unix)?,
                "StorageClass" => entry.storage_class.clone(),
                "IsMultipartUploaded" => (entry.part_count > 1 || entry.etag.contains('-')).to_string(),
                "EncryptionStatus" => match entry.encryption_algorithm {
                    DirectorySseAlgorithm::Aes256 => "SSE-S3",
                    DirectorySseAlgorithm::AwsKms => "SSE-KMS",
                }
                .to_owned(),
                "BucketKeyStatus" => if entry.bucket_key_enabled { "ENABLED" } else { "DISABLED" }.to_owned(),
                "ChecksumAlgorithm" => entry
                    .checksum
                    .as_ref()
                    .map(|c| c.algorithm.as_str())
                    .unwrap_or_default()
                    .to_owned(),
                "LifecycleExpirationDate" => expiration(bucket, key, entry)?,
                _ => return Err(ExpressError::MalformedXml("Unsupported inventory field".into())),
            };
            row.push_str(",\"");
            row.push_str(&value.replace('"', "\"\""));
            row.push('"');
        }
        result.rows.extend_from_slice(row.as_bytes());
        result.rows.push(b'\n');
        result.count += 1;
        result.total = result.total.saturating_add(entry.logical_size);
    }
    Ok(result)
}

fn md5_hex(bytes: &[u8]) -> String {
    faster_hex::hex_string(&Md5::digest(bytes))
}

struct File {
    key: String,
    content_type: &'static str,
    body: Vec<u8>,
}

fn render(
    source: &str,
    destination: &str,
    config: &InventoryConfiguration,
    snapshot: Snapshot,
) -> Result<(InventoryManifestRecord, [File; 4]), ExpressError> {
    let Snapshot {
        job_id,
        now,
        index,
        schema,
        rows,
        count,
        total,
    } = snapshot;
    let generated = timestamp(now)?;
    let date = format!("{:04}-{:02}-{:02}", generated.year(), generated.month() as u8, generated.day());
    let clock = format!("{:02}-{:02}", generated.hour(), generated.minute());
    let base = inventory_base(source, config);
    let mut gzip = GzEncoder::new(Vec::new(), Compression::default());
    gzip.write_all(&rows).map_err(inventory_error)?;
    let data = gzip.finish().map_err(inventory_error)?;
    // A retry after a published manifest but before the durable acknowledgement
    // must never replace the data that the prior manifest checksums.
    let data_md5 = md5_hex(&data);
    let data_key = data_path(&base, job_id, &data_md5);
    let manifest = serde_json::to_vec(&serde_json::json!({
        "sourceBucket":source, "destinationBucket":config.destination_bucket,
        "version":"2016-11-30","creationTimestamp":now.saturating_mul(1000).to_string(),
        "fileFormat":"CSV","fileSchema":schema,
        "files":[{"key":data_key,"size":data.len(),"MD5checksum":data_md5}]
    }))
    .map_err(inventory_error)?;
    let record = InventoryManifestRecord {
        config_id: config.id.clone(),
        config_version: config.version,
        job_id,
        generated_at_unix: now,
        snapshot_commit_index: index,
        object_count: count,
        total_bytes: total,
        manifest_sha256: faster_hex::hex_string(&Sha256::digest(&manifest)),
        destination_bucket: config.destination_bucket.clone(),
    };
    let symlink = format!("s3://{destination}/{data_key}\n");
    // Publish manifest.json last. A partial attempt must never be recorded as delivered.
    Ok((
        record,
        [
            File {
                key: data_key,
                content_type: "application/gzip",
                body: data,
            },
            File {
                key: format!("{base}/hive/dt={date}-{clock}/symlink.txt"),
                content_type: "text/plain",
                body: symlink.into_bytes(),
            },
            File {
                key: format!("{base}/{date}T{clock}Z/manifest.checksum"),
                content_type: "text/plain",
                body: md5_hex(&manifest).into_bytes(),
            },
            File {
                key: format!("{base}/{date}T{clock}Z/manifest.json"),
                content_type: "application/json",
                body: manifest,
            },
        ],
    ))
}

fn inventory_error(err: impl std::fmt::Display) -> ExpressError {
    ExpressError::InternalError(format!("Inventory delivery failed: {err}"))
}

async fn authorize_files(
    mut policy: BucketPolicy,
    bucket: &str,
    source_arn: &str,
    account: &str,
    sse_s3: bool,
    files: &[File],
) -> Result<(), ExpressError> {
    for statement in &mut policy.statements {
        statement.principal = statement.principal.for_service(SERVICE);
    }
    let mut conditions = HashMap::from([
        ("SourceArn".to_owned(), vec![source_arn.to_owned()]),
        ("SourceAccount".to_owned(), vec![account.to_owned()]),
        ("x-amz-acl".to_owned(), vec!["bucket-owner-full-control".to_owned()]),
        ("SecureTransport".to_owned(), vec!["true".to_owned()]),
    ]);
    if sse_s3 {
        conditions.insert("x-amz-server-side-encryption".to_owned(), vec!["AES256".to_owned()]);
    }
    for file in files {
        let args = BucketPolicyArgs {
            account: SERVICE,
            groups: &None,
            action: Action::S3Action(S3Action::PutObjectAction),
            bucket,
            conditions: &conditions,
            is_owner: false,
            object: &file.key,
        };
        if !policy.is_allowed(&args).await {
            return Err(ExpressError::AccessDenied(
                "Inventory delivery requires s3express.amazonaws.com PutObject on the destination prefix".into(),
            ));
        }
    }
    Ok(())
}

// The four logical objects and their delivery record become visible in one state CAS.
// A failed attempt leaves only reserved, reclaimable physical segments.
async fn deliver_to_source(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    job: &rustfs_lock::NamespaceLockGuard,
    bucket: &BucketSettings,
    config: &InventoryConfiguration,
    manifest: InventoryManifestRecord,
    files: [File; 4],
) -> Result<(), ExpressError> {
    let sse_s3 = matches!(config.destination_encryption, Some(InventoryEncryption::SseS3));
    let policy = bucket
        .policy_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<BucketPolicy>(raw).ok())
        .ok_or_else(|| ExpressError::AccessDenied("Directory inventory requires a destination policy".into()))?;
    authorize_files(policy, &bucket.arn, &bucket.arn, &bucket.account_id, sse_s3, &files).await?;
    let (alg, kms, bucket_key) = resolve_and_validate_write_encryption(
        &bucket.encryption,
        bucket.lifetime_bound_kms_key.as_deref(),
        None,
        sse_s3.then_some(DirectorySseAlgorithm::Aes256),
        None,
        None,
    )?;
    let mut reservations = Vec::with_capacity(files.len());
    let mut commands = Vec::with_capacity(files.len());
    for File { key, content_type, body } in files {
        transaction::check_guard(job)?;
        if key.len() > 1024 {
            return Err(ExpressError::InvalidArgument("Inventory output key exceeds 1024 bytes".into()));
        }
        let object_id = Uuid::new_v4();
        let crcs = PrecomputedSegmentCrcs::compute(&body);
        let (segment, lock, _, _) = write_physical_segment(
            store,
            engine,
            &bucket.name,
            bucket.bucket_instance_id,
            &bucket.zone_id,
            object_id,
            0,
            None,
            None,
            SegmentPlaintext::Owned(body),
            alg,
            kms.as_deref(),
            bucket_key,
            #[cfg(feature = "e2e-test-hooks")]
            None,
        )
        .await?;
        reservations.push(lock);
        commands.push(ZonalCommand::PutObjectOrAppend {
            bucket_name: bucket.name.clone(),
            bucket_instance_id: bucket.bucket_instance_id,
            object_id,
            key,
            write_offset_bytes: None,
            expected_conditions: ObjectConditions {
                if_none_match: Some("*".into()),
                ..Default::default()
            },
            new_segment: segment,
            content_type: content_type.into(),
            user_metadata: BTreeMap::new(),
            encryption_algorithm: alg,
            kms_key_id: kms.clone(),
            bucket_key_enabled: bucket_key,
            checksum_algorithm: None,
            checksum_type: None,
            segment_checksum_raw: None,
            segment_precomputed_crcs: Some(crcs),
            promoted_base_segment: None,
            now_unix: manifest.generated_at_unix,
        });
    }
    let locks: Vec<_> = std::iter::once(job)
        .chain(reservations.iter().map(|owner| &**owner))
        .collect();
    let result = transaction::update_state(store, engine, true, &locks, |state| {
        let current = state.buckets.get(&bucket.name).filter(|b| {
            b.state == DirectoryBucketState::Active
                && b.bucket_instance_id == bucket.bucket_instance_id
                && b.config_generation == bucket.config_generation
                && b.inventories.get(&config.id) == Some(config)
                && due(config, &b.inventory_manifests, manifest.generated_at_unix)
        });
        if current.is_none() {
            return Err(ExpressError::PreconditionFailed("Directory inventory configuration changed".into()));
        }
        for command in commands {
            transaction::apply_command(state, command)?;
        }
        transaction::apply_command(
            state,
            ZonalCommand::RecordInventoryManifest {
                bucket_name: bucket.name.clone(),
                bucket_instance_id: Some(bucket.bucket_instance_id),
                manifest,
            },
        )
    })
    .await;
    let success = result.is_ok();
    for owner in reservations {
        owner.finish(success).await?;
    }
    result.map(|_| ())
}

async fn deliver(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    writer: &DefaultObjectUsecase,
    source: &str,
    instance: Uuid,
    config: &InventoryConfiguration,
    now: i64,
) -> Result<(), ExpressError> {
    let lock = store
        .new_ns_lock(RUSTFS_META_BUCKET, &format!("s3express/inventory/{instance}/{}.lock", config.id))
        .await
        .map_err(inventory_error)?;
    let Ok(guard) = lock.get_write_lock_quiet(Duration::from_millis(100)).await else { return Ok(()) };
    sync_from_ecstore(store, engine).await?;
    let (snapshot, settings) = {
        let state = engine.state.read();
        let Some(bucket) = state
            .buckets
            .get(source)
            .filter(|b| b.state == DirectoryBucketState::Active && b.bucket_instance_id == instance)
        else {
            return Ok(());
        };
        if bucket.inventories.get(&config.id) != Some(config) || !due(config, &bucket.inventory_manifests, now) {
            return Ok(());
        }
        (capture(bucket, config, state.applied_index, now)?, BucketSettings::from(bucket))
    };
    let target = validate_configuration(config, &settings.arn)?;
    let destination = target.unwrap_or(source);
    let destination_name = destination.to_owned();
    let source_name = source.to_owned();
    let cfg = config.clone();
    let (manifest, files) = tokio::task::spawn_blocking(move || render(&source_name, &destination_name, &cfg, snapshot))
        .await
        .map_err(inventory_error)??;
    let sse_s3 = matches!(config.destination_encryption, Some(InventoryEncryption::SseS3));
    if target.is_none() {
        return deliver_to_source(store, engine, &guard, &settings, config, manifest, files).await;
    }
    let generation = store.bucket_incarnation_id(destination).await.map_err(inventory_error)?;
    let (policy, _) = metadata_sys::get_bucket_policy(destination).await.map_err(inventory_error)?;
    authorize_files(policy, destination, &settings.arn, &settings.account_id, sse_s3, &files).await?;
    let mut written: Vec<(String, Option<Uuid>)> = Vec::with_capacity(files.len());
    let delivery_res: Result<(), ExpressError> = async {
        for File { key, content_type, body } in files {
            transaction::check_guard(&guard)?;
            let written_key = key.clone();
            let ctx = InternalPutContext {
                bucket: destination.to_owned(),
                expected_bucket_incarnation_id: Some(generation),
                key,
                size: Some(body.len() as u64),
                expected_md5_hex: Some(md5_hex(&body)),
                preserve_etag: None,
                if_absent: false,
                preserve_delete_marker: false,
                content_headers: HashMap::from([("content-type".to_owned(), content_type.to_owned())]),
                user_metadata: HashMap::new(),
                tags: None,
                internal_metadata: HashMap::new(),
                emit_events: true,
                principal_id: SERVICE,
            };
            let stream = futures::stream::iter([Ok(bytes::Bytes::from(body))]);
            let info = writer
                .internal_put_object_with_sse_s3(ctx, stream, sse_s3)
                .await
                .map_err(inventory_error)?;
            written.push((written_key, info.version_id));
        }
        transaction::check_guard(&guard)?;
        distributed_commit(
            store,
            engine,
            ZonalCommand::RecordInventoryManifest {
                bucket_name: source.to_owned(),
                bucket_instance_id: Some(instance),
                manifest,
            },
        )
        .await?;
        Ok(())
    }
    .await;
    if let Err(err) = delivery_res {
        for (orphan_key, orphan_vid) in written.into_iter().rev() {
            let del_opts = ObjectOptions {
                version_id: orphan_vid.filter(|id| !id.is_nil()).map(|id| id.to_string()),
                expected_bucket_incarnation_id: Some(generation),
                ..Default::default()
            };
            if let Err(cleanup_err) = store.delete_object(destination, &orphan_key, del_opts).await {
                warn!(%cleanup_err, destination, key = %orphan_key, "Failed cleaning up partial inventory object");
            }
        }
        return Err(err);
    }
    Ok(())
}

pub(super) fn scheduled(
    state: &ZonalStateMachine,
    now: i64,
) -> impl Iterator<Item = (&DirectoryBucketRecord, &InventoryConfiguration)> {
    state
        .buckets
        .values()
        .filter(|bucket| bucket.state == DirectoryBucketState::Active)
        .flat_map(move |bucket| {
            bucket
                .inventories
                .values()
                .filter(move |config| due(config, &bucket.inventory_manifests, now))
                .map(move |config| (bucket, config))
        })
}

/// Called outside the Express commit lock. Failed deliveries remain due on the next tick.
pub(crate) async fn run_due_inventory(context: Option<Arc<AppContext>>) {
    let Some(store) = current_object_store_handle_for_context(context.as_deref()) else { return };
    let Ok(engine) = get_or_init_express_engine(context.as_deref()).await else { return };
    if let Err(error) = sync_from_ecstore(&store, &engine).await {
        warn!(%error,"Failed to load S3 Express inventory schedules");
        return;
    }
    let now = now_unix_secs();
    let jobs: Vec<_> = scheduled(&engine.state.read(), now)
        .map(|(bucket, config)| (bucket.name.clone(), bucket.bucket_instance_id, config.clone()))
        .collect();
    let writer = DefaultObjectUsecase::with_context(context);
    for (bucket, instance, config) in jobs {
        if let Err(error) = deliver(&store, &engine, &writer, &bucket, instance, &config, now).await {
            warn!(%error,%bucket,configuration=%config.id,"S3 Express inventory remains pending");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SOURCE: &str = "arn:aws:s3express:us-east-1:123456789012:bucket/src--use1-az1--x-s3";

    #[test]
    fn directory_destination_must_be_the_exact_source_arn() {
        let mut cfg = config();
        assert_eq!(validate_configuration(&cfg, SOURCE).expect("reports"), Some("reports"));
        cfg.destination_bucket = SOURCE.into();
        assert_eq!(validate_configuration(&cfg, SOURCE).expect("same directory"), None);
        for different in [
            SOURCE.replace("us-east-1", "us-west-2"),
            SOURCE.replace("123456789012", "000000000000"),
            SOURCE.replace("src--", "another--"),
            "arn:aws:s3:::src--use1-az1--x-s3".into(),
        ] {
            cfg.destination_bucket = different;
            assert!(matches!(validate_configuration(&cfg, SOURCE), Err(ExpressError::InvalidArgument(_))));
        }
    }

    #[test]
    fn inventory_expiration_matches_utc_maintenance() {
        assert_eq!(expiration_time(0, 1), DAY);
        assert_eq!(expiration_time(DAY / 2, 1), 2 * DAY);
        assert_eq!(expiration_time(DAY - 1, 2), 3 * DAY);
    }

    #[test]
    fn longest_inventory_key_uses_utf8_bytes() {
        let mut cfg = config();
        let source = "src--use1-az1--x-s3";
        cfg.destination_prefix = Some("目录/".into());
        let len = data_path(&inventory_base(source, &cfg), Uuid::nil(), &"a".repeat(32)).len();
        cfg.destination_prefix = Some(format!("目录{}/", "x".repeat(1024 - len)));
        assert!(validate_configuration(&cfg, SOURCE).is_ok());
        cfg.destination_prefix.as_mut().expect("prefix").insert(0, 'x');
        assert!(matches!(validate_configuration(&cfg, SOURCE), Err(ExpressError::InvalidArgument(_))));
    }

    #[tokio::test]
    async fn inventory_directory_resource_matches_exact_prefix() {
        let policy: BucketPolicy = serde_json::from_value(serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{"Effect":"Allow", "Principal":{"Service":SERVICE}, "Action":"s3:PutObject",
                "Resource":format!("{SOURCE}/dest/*")}]
        }))
        .expect("directory policy");
        let mut files = [File {
            key: "dest/report.csv.gz".into(),
            body: Vec::new(),
            content_type: "application/gzip",
        }];
        authorize_files(policy.clone(), SOURCE, SOURCE, "123456789012", false, &files)
            .await
            .expect("authorized");
        files[0].key = "other/report.csv.gz".into();
        assert!(
            authorize_files(policy, SOURCE, SOURCE, "123456789012", false, &files)
                .await
                .is_err()
        );
    }

    fn config() -> InventoryConfiguration {
        InventoryConfiguration {
            id: "daily".into(),
            enabled: true,
            prefix: None,
            destination_bucket: "arn:aws:s3:::reports".into(),
            destination_prefix: Some("dest".into()),
            destination_account_id: None,
            destination_encryption: None,
            included_object_versions: Some("Current".into()),
            optional_fields: Some(vec!["Size".into()]),
            format: "CSV".into(),
            frequency: "Daily".into(),
            raw_xml: String::new(),
            version: 7,
        }
    }

    #[test]
    fn inventory_rejects_unsupported_formats_and_fields_before_commit() {
        let mut config = config();
        validate_configuration(&config, SOURCE).expect("supported CSV");
        config.format = "Parquet".into();
        assert!(matches!(validate_configuration(&config, SOURCE), Err(ExpressError::NotImplemented(_))));
        config.format = "CSV".into();
        config.optional_fields = Some(vec!["ReplicationStatus".into()]);
        assert!(matches!(validate_configuration(&config, SOURCE), Err(ExpressError::MalformedXml(_))));
        config.optional_fields = None;
        config.destination_bucket = "arn:aws:s3:::another--use1-az1--x-s3".into();
        assert!(matches!(validate_configuration(&config, SOURCE), Err(ExpressError::InvalidArgument(_))));
    }

    #[test]
    fn inventory_schedule_tracks_config_versions_and_committed_deliveries() {
        let mut config = config();
        let snapshot = Snapshot {
            job_id: Uuid::new_v4(),
            now: 100,
            index: 99,
            schema: "Bucket, Key, Size".to_owned(),
            rows: Vec::new(),
            count: 0,
            total: 0,
        };
        let (history, files) = render("src", "reports", &config, snapshot).expect("render empty inventory");
        assert_eq!(history.snapshot_commit_index, 99);
        assert_eq!(history.object_count, 0);
        assert_eq!(files[2].body, md5_hex(&files[3].body).as_bytes());
        assert_eq!(files[3].key, "dest/src/daily/1970-01-01T00-01Z/manifest.json");
        let history = [history];
        assert!(due(&config, &[], 100));
        assert!(!due(&config, &history, 100 + DAY - 1));
        assert!(due(&config, &history, 100 + DAY));
        config.frequency = "Weekly".into();
        assert!(!due(&config, &history, 100 + 7 * DAY - 1));
        assert!(due(&config, &history, 100 + 7 * DAY));
        config.version += 1;
        assert!(due(&config, &history, 101));
        config.enabled = false;
        assert!(!due(&config, &[], 101));
    }

    #[tokio::test]
    async fn inventory_requires_permission_for_each_file_and_honors_explicit_deny() {
        let source = "arn:aws:s3express:us-east-1:123456789012:bucket/src--use1-az1--x-s3";
        let account = "123456789012";
        let policy_json = serde_json::json!({
            "Version":"2012-10-17",
            "Statement":[{
                "Effect":"Allow", "Principal":{"Service":SERVICE}, "Action":"s3:PutObject",
                "Resource":"arn:aws:s3:::reports/dest/*",
                "Condition":{"StringEquals":{"aws:SourceAccount":account,"s3:x-amz-acl":"bucket-owner-full-control"},"ArnLike":{"aws:SourceARN":source}}
            },{
                "Effect":"Deny","Principal":"*", "Action":"s3:PutObject",
                "Resource":"arn:aws:s3:::reports/dest/manifest.json"
            }]
        }).to_string();
        let mut policy: BucketPolicy = serde_json::from_str(&policy_json).expect("valid destination policy");
        let files = ["dest/report.csv.gz", "dest/manifest.json"].map(|key| File {
            key: key.into(),
            body: Vec::new(),
            content_type: "text/plain",
        });
        assert!(
            authorize_files(policy.clone(), "reports", source, account, false, &files)
                .await
                .is_err()
        );
        policy.statements.pop();
        assert!(
            authorize_files(policy.clone(), "reports", source, "000000000000", false, &files)
                .await
                .is_err()
        );
        assert!(
            authorize_files(policy.clone(), "reports", "another source", account, false, &files)
                .await
                .is_err()
        );
        assert!(
            authorize_files(policy.clone(), "other", source, account, false, &files)
                .await
                .is_err()
        );
        authorize_files(policy, "reports", source, account, false, &files)
            .await
            .expect("named inventory service");
    }
}
