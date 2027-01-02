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

//! Bucket lifecycle configuration use-case operations.

use super::*;
use rustfs_gateway_types::persistence::{PersistedLifecycleRule, parse_lifecycle_dto};
use rustfs_s3_types::{S3Error, S3ErrorCode, s3_error};

const ERR_LIFECYCLE_RULE_STATUS: &str = "Rule status must be either Enabled or Disabled";

static TRANSITION_SCAN_ADMISSION: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
static EXPIRY_SCAN_ADMISSION: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
static ABORT_SCAN_ADMISSION: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);

fn spawn_bounded_lifecycle_scan(
    admission: &'static tokio::sync::Semaphore,
    context: Option<request_context::RequestContext>,
    future: impl std::future::Future<Output = ()> + Send + 'static,
) -> bool {
    // These are best-effort accelerators; the regular scanner observes persisted
    // lifecycle configuration. Acquire before spawning so neither tasks nor waiters
    // can accumulate when configuration is updated faster than a bucket is scanned.
    let Ok(permit) = admission.try_acquire() else { return false };
    spawn_background_with_context(context, async move {
        let _permit = permit;
        future.await;
    });
    true
}

pub(super) fn spawn_expiry_scan(store: Arc<ECStore>, bucket: String, request_context: Option<request_context::RequestContext>) {
    spawn_bounded_lifecycle_scan(&EXPIRY_SCAN_ADMISSION, request_context, async move {
        if let Err(err) = enqueue_expiry_for_existing_objects(store, &bucket).await {
            warn!(bucket = %bucket, error = %err, "failed to enqueue expiry for existing objects");
        }
    });
}

pub(crate) enum PreparedLifecycleConfiguration {
    Missing,
    InvalidStatus,
    InvalidTransitionMinimum,
    Prepared(std::io::Result<(PersistedLifecycleConfiguration, Result<(), rustfs_gateway::LifecycleRejection>)>),
}

fn assign_lifecycle_rule_ids(rules: &mut [PersistedLifecycleRule]) {
    let mut rule_ids: HashSet<String> = HashSet::new();

    for rule in rules.iter() {
        if let Some(id) = rule.id.as_ref() {
            rule_ids.insert(id.to_string());
        }
    }

    for (idx, rule) in rules.iter_mut().enumerate() {
        if rule.id.is_none() {
            let mut suffix = 0usize;
            let mut generated_id = format!("rule-{}", idx);

            while rule_ids.contains(&generated_id) {
                suffix += 1;
                generated_id = format!("rule-{idx}-{suffix}");
            }

            rule_ids.insert(generated_id.clone());
            rule.id = Some(generated_id);
        }
    }
}

pub(crate) fn validate_lifecycle_rule_status<'a>(
    statuses: impl IntoIterator<Item = &'a str>,
) -> std::result::Result<(), &'static str> {
    for status in statuses {
        if status != "Enabled" && status != "Disabled" {
            return Err(ERR_LIFECYCLE_RULE_STATUS);
        }
    }

    Ok(())
}

/// Map a lifecycle validation failure onto the S3 error the client should see.
///
/// The validator reports a schema-shape violation (a `Filter` with more than
/// one predicate, a one-member `And`) with
/// [`LIFECYCLE_MALFORMED_XML_ERROR_KIND`]; AWS answers those with
/// `MalformedXML`. Everything else is a value the schema allows but S3 refuses,
/// which stays `InvalidArgument` — the code this path has always returned
/// (backlog#2201).
fn lifecycle_validation_error(err: &std::io::Error) -> S3Error {
    if err.kind() == LIFECYCLE_MALFORMED_XML_ERROR_KIND {
        return S3Error::with_message(S3ErrorCode::MalformedXML, format!("Malformed XML: {err}"));
    }
    s3_error!(InvalidArgument, "{err}")
}

fn lifecycle_has_transition_rules(config: &PersistedLifecycleConfiguration) -> bool {
    config.rules.iter().any(|rule| {
        rule.status == "Enabled"
            && (rule.transitions.as_ref().is_some_and(|transitions| {
                transitions.iter().any(|transition| {
                    transition
                        .storage_class
                        .as_ref()
                        .is_some_and(|storage_class| !storage_class.as_str().is_empty())
                })
            }) || rule.noncurrent_version_transitions.as_ref().is_some_and(|transitions| {
                transitions.iter().any(|transition| {
                    transition
                        .storage_class
                        .as_ref()
                        .is_some_and(|storage_class| !storage_class.as_str().is_empty())
                })
            }))
    })
}

fn lifecycle_expiry_time() -> time::OffsetDateTime {
    // Windows parity runs supply the reference writer's clock input.
    #[cfg(all(windows, feature = "e2e-test-hooks"))]
    if let Ok(value) = std::env::var("RUSTFS_E2E_LIFECYCLE_EXPIRY_TIME")
        && let Ok(instant) = time::OffsetDateTime::parse(&value, &time::format_description::well_known::Rfc3339)
    {
        return instant;
    }
    time::OffsetDateTime::now_utc()
}

fn lifecycle_has_expiry_rules(config: &PersistedLifecycleConfiguration) -> bool {
    config.rules.iter().any(|rule| {
        rule.status == "Enabled"
            && (rule.expiration.is_some() || rule.del_marker_expiration.is_some() || rule.noncurrent_version_expiration.is_some())
    })
}

fn lifecycle_has_abort_multipart_rules(config: &PersistedLifecycleConfiguration) -> bool {
    config
        .rules
        .iter()
        .any(|rule| rule.status == "Enabled" && rule.abort_incomplete_multipart_upload.is_some())
}

/// Put a lifecycle configuration, as it is stored here, into the item for the other sites.
pub(crate) fn set_lifecycle_item(
    item: &mut rustfs_madmin::SRBucketMeta,
    stored: &PersistedLifecycleConfiguration,
) -> S3Result<()> {
    item.expiry_lc_config = Some(serialize_config(stored).and_then(|bytes| String::from_utf8(bytes).map_err(to_internal_error))?);
    // The item travels with the expiry axis, not the wall clock: a site
    // whose expiry knowledge is old (or absent — UNIX_EPOCH) must not
    // out-rank newer peer expiry state at the receivers.
    item.expiry_updated_at = stored
        .expiry_updated_at
        .as_deref()
        .map(|value| time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339))
        .transpose()
        .map_err(to_internal_error)?
        .or(Some(time::OffsetDateTime::UNIX_EPOCH));
    Ok(())
}

async fn publish_standard_lifecycle_update(
    bucket: &str,
    input_cfg: &PersistedLifecycleConfiguration,
    updated_at: time::OffsetDateTime,
    store: Option<Arc<ECStore>>,
    request_context: Option<request_context::RequestContext>,
) -> S3Result<()> {
    let mut item = sr_bucket_meta_item(bucket.to_owned(), "lc-config", updated_at);
    set_lifecycle_item(&mut item, input_cfg)?;
    if let Err(err) = site_replication_bucket_meta_hook(item).await {
        warn!(bucket = %bucket, error = ?err, "site replication bucket lifecycle hook failed");
    }

    if lifecycle_has_transition_rules(input_cfg)
        && let Some(store) = store.as_ref()
    {
        let bucket_name = bucket.to_owned();
        let store = Arc::clone(store);
        spawn_bounded_lifecycle_scan(&TRANSITION_SCAN_ADMISSION, request_context.clone(), async move {
            if let Err(err) = enqueue_transition_for_existing_objects(store, &bucket_name).await {
                warn!(bucket = %bucket_name, error = ?err, "failed to enqueue transition for existing objects");
            }
        });
    }

    if lifecycle_has_expiry_rules(input_cfg)
        && let Some(store) = store.as_ref()
    {
        spawn_expiry_scan(Arc::clone(store), bucket.to_owned(), request_context.clone());
    }

    if lifecycle_has_abort_multipart_rules(input_cfg)
        && let Some(store) = store.as_ref()
    {
        let bucket_name = bucket.to_owned();
        let store = Arc::clone(store);
        spawn_bounded_lifecycle_scan(&ABORT_SCAN_ADMISSION, request_context, async move {
            let deleted = run_stale_multipart_upload_cleanup_once(store).await;
            debug!(bucket = %bucket_name, deleted, "completed lifecycle abort multipart cleanup trigger");
        });
    }
    Ok(())
}

async fn publish_standard_lifecycle_delete(bucket: &str, updated_at: time::OffsetDateTime) {
    let item = sr_bucket_meta_item(bucket.to_owned(), "lc-config", updated_at);
    if let Err(err) = site_replication_bucket_meta_hook(item).await {
        warn!(bucket = %bucket, error = ?err, "site replication bucket lifecycle delete hook failed");
    }
}

fn replicated_expiry_rules(configuration: &PersistedLifecycleConfiguration) -> impl Iterator<Item = impl PartialEq + '_> {
    configuration.rules.iter().filter_map(|rule| {
        (rule.expiration.is_some() || rule.noncurrent_version_expiration.is_some()).then_some((
            &rule.id,
            &rule.status,
            &rule.prefix,
            &rule.filter,
            &rule.expiration,
            &rule.noncurrent_version_expiration,
        ))
    })
}

pub(crate) async fn replace_bucket_standard_lifecycle(
    envelope: &RequestEnvelope,
    bucket: &str,
    snapshot: &metadata_sys::BucketSettingsSnapshot,
    previous: &PersistedLifecycleConfiguration,
    next: PersistedLifecycleConfiguration,
) -> S3Result<()> {
    let context = envelope
        .server_context()
        .and_then(|server| server.installed_app_context())
        .ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let is_clear = next.rules.is_empty();
    let replaced = if is_clear {
        snapshot.clear_standard_lifecycle().await.map(|updated_at| (None, updated_at))
    } else {
        validate_lifecycle_rule_status(next.rules.iter().map(|rule| rule.status.as_str()))
            .map_err(|message| s3_error!(InvalidArgument, "{message}"))?;
        let lock = snapshot.object_lock().map_err(ApiError::from)?.unwrap_or_default();
        validate_lifecycle_config(&next, &lock)
            .await
            .map_err(|error| lifecycle_validation_error(&error))?;
        validate_transition_tier(&next)
            .await
            .map_err(|error| s3_error!(InvalidArgument, "{error}"))?;
        let replaces_expiry = !replicated_expiry_rules(previous).eq(replicated_expiry_rules(&next));
        snapshot
            .replace_standard_lifecycle(next, replaces_expiry, lifecycle_expiry_time())
            .await
            .map(|(stored, updated_at)| (Some(stored), updated_at))
    };
    let (stored, updated_at) = replaced.map_err(|error| match error {
        StorageError::PreconditionFailed | StorageError::BucketNotFound(_) => {
            let mut conflict = S3Error::new(S3ErrorCode::Custom("EtagMismatch".into()));
            conflict.set_status_code(StatusCode::CONFLICT);
            conflict
        }
        _ => ApiError::from(error).into(),
    })?;

    let request_context = envelope.request_context().cloned();
    let operation = if is_clear {
        "delete bucket lifecycle"
    } else {
        "put bucket lifecycle"
    };
    notify_bucket_metadata_reload_with_context(
        bucket.to_owned(),
        operation,
        request_context.clone(),
        true,
        Some(context.clone()),
    )
    .await;
    match stored {
        None => publish_standard_lifecycle_delete(bucket, updated_at).await,
        Some(stored) => {
            publish_standard_lifecycle_update(bucket, &stored, updated_at, Some(context.object_store()), request_context).await?;
        }
    }
    Ok(())
}

impl DefaultBucketUsecase {
    #[instrument(level = "debug", skip(self, envelope, bucket))]
    pub(crate) async fn execute_delete_bucket_lifecycle(
        &self,
        envelope: RequestEnvelope,
        bucket: &str,
    ) -> rustfs_s3_types::S3Result<gateway_dto::DeleteBucketLifecycleOutput> {
        async move {
            RequestEnvelope::audit_only_operation(envelope, S3Operation::DeleteBucketLifecycle, StatusCode::OK, |envelope| {
                async move {
                    let expected_incarnation_id = bucket_config_mutation_incarnation(&envelope, bucket)?;
                    let request_context = envelope.request_context().cloned();

                    let Some(store) = self.object_store() else {
                        return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
                    };

                    store
                        .get_bucket_info(bucket, &BucketOptions::default())
                        .await
                        .map_err(ApiError::from)?;

                    let updated_at =
                        delete_bucket_config_for_incarnation(bucket, BUCKET_LIFECYCLE_CONFIG, expected_incarnation_id)
                            .await
                            .map_err(ApiError::from)?;

                    notify_bucket_metadata_reload(bucket.to_owned(), "delete bucket lifecycle", request_context, true).await;

                    publish_standard_lifecycle_delete(bucket, updated_at).await;

                    Ok(gateway_dto::DeleteBucketLifecycleOutput::default())
                }
                .boxed()
            })
            .await
        }
        .boxed()
        .await
    }

    /// The stored lifecycle configuration as the gateway's answer holds it.
    ///
    /// # Errors
    ///
    /// `InternalError` when the store is not initialized or the stored document cannot be
    /// represented; the lookup's storage error, `NoSuchBucket` among them;
    /// `NoSuchLifecycleConfiguration` when none is stored.
    pub fn execute_get_bucket_lifecycle_configuration<'a>(
        &'a self,
        input: gateway_dto::GetBucketLifecycleConfigurationInput,
    ) -> BoxFuture<'a, rustfs_s3_types::S3Result<gateway_dto::GetBucketLifecycleConfigurationOutput>> {
        tracing::Instrument::instrument(
            async move {
                let bucket = input.bucket.as_str();
                let Some(store) = self.object_store() else {
                    return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
                };

                store
                    .get_bucket_info(bucket, &BucketOptions::default())
                    .await
                    .map_err(ApiError::from)?;

                let mut config = match metadata_sys::get_lifecycle_config(bucket).await {
                    Ok((cfg, _)) => cfg,
                    Err(StorageError::ConfigNotFound) => {
                        let code = S3ErrorCode::NoSuchLifecycleConfiguration;
                        let message = ApiError::error_code_to_message(&code);
                        return Err(S3Error::with_message(code, message));
                    }
                    // An unreadable stored configuration is not an absent one.
                    Err(err) => return Err(ApiError::from(err).into()),
                };

                // The default travels as a header. The body-only codec refuses to drop it.
                let minimum = config.transition_default_minimum_object_size.take();
                Ok(gateway_dto::GetBucketLifecycleConfigurationOutput {
                    transition_default_minimum_object_size: minimum
                        .map(|size| gateway_dto::TransitionDefaultMinimumObjectSize::custom(size.as_str())),
                    rules: dto_values::stored_config(&config, parse_lifecycle_dto)?.rules,
                })
            },
            tracing::debug_span!("execute_get_bucket_lifecycle_configuration"),
        )
        .boxed()
    }

    /// Validates and persists a lifecycle configuration fenced to the authorized bucket incarnation.
    ///
    /// # Errors
    /// Returns the original configuration validation or storage error. A missing body returns
    /// `MissingRequestBodyError`, an unknown transition minimum returns `InvalidArgument`, and
    /// an invalid status returns `MalformedXML`. Rule errors retain the gateway's S3 code, and
    /// conversion errors are `InternalError`.
    #[instrument(level = "debug", skip(self, envelope, bucket, prepared_configuration))]
    pub(crate) async fn execute_put_bucket_lifecycle_configuration(
        &self,
        envelope: RequestEnvelope,
        bucket: &str,
        prepared_configuration: PreparedLifecycleConfiguration,
    ) -> rustfs_s3_types::S3Result<gateway_dto::PutBucketLifecycleConfigurationOutput> {
        async move {
            RequestEnvelope::audit_only_operation(
                envelope,
                S3Operation::PutBucketLifecycleConfiguration,
                StatusCode::OK,
                |envelope| {
                    async move {
                        let expected_incarnation_id = bucket_config_mutation_incarnation(&envelope, bucket)?;
                        let request_context = envelope.request_context().cloned();
                        let prepared_configuration = match prepared_configuration {
                            PreparedLifecycleConfiguration::Missing => {
                                return Err(rustfs_s3_types::s3_error!(MissingRequestBodyError, "Request body is empty."));
                            }
                            PreparedLifecycleConfiguration::InvalidStatus => {
                                return Err(rustfs_s3_types::s3_error!(
                                    MalformedXML,
                                    "Malformed XML: {ERR_LIFECYCLE_RULE_STATUS}"
                                ));
                            }
                            PreparedLifecycleConfiguration::InvalidTransitionMinimum => {
                                return Err(rustfs_s3_types::s3_error!(
                                    InvalidArgument,
                                    "Invalid x-amz-transition-default-minimum-object-size"
                                ));
                            }
                            PreparedLifecycleConfiguration::Prepared(result) => result,
                        };

                        let rcfg = match metadata_sys::get_object_lock_config(bucket).await {
                            Ok((cfg, _)) => cfg,
                            Err(StorageError::ConfigNotFound) => ObjectLockConfiguration::default(),
                            Err(err) => {
                                warn!(
                                    component = LOG_COMPONENT_APP,
                                    subsystem = LOG_SUBSYSTEM_BUCKET,
                                    event = "bucket_object_lock_config_load_failed",
                                    bucket = %bucket,
                                    error = ?err,
                                    "Failed to load bucket object lock configuration"
                                );
                                return Err(ApiError::from(err).into());
                            }
                        };

                        // Preserve the order of Object Lock, date conversion and rule errors.
                        let (mut input_cfg, validation) = prepared_configuration.map_err(to_internal_error)?;
                        validation.map_err(|rejection| {
                            let Ok(code) = rejection.code().as_str().parse::<S3ErrorCode>();
                            S3Error::with_message(code, rejection.reason())
                        })?;
                        assign_lifecycle_rule_ids(&mut input_cfg.rules);
                        if let Err(err) = validate_lifecycle_config(&input_cfg, &rcfg).await {
                            return Err(lifecycle_validation_error(&err));
                        }

                        if let Err(err) = validate_transition_tier(&input_cfg).await {
                            return Err(rustfs_s3_types::s3_error!(InvalidArgument, "{err}"));
                        }

                        // The write stamps the expiry axis, and only when the expiry subset can have
                        // changed (MinIO: HasExpiry() || expiryRuleRemoved). Site-replication peers
                        // judge lc-config staleness on this axis; a transition-only edit that
                        // advanced it would let this site's stale expiry subset shadow — and
                        // roll back — a newer peer expiry edit fleet-wide.
                        let (stored, updated_at) = metadata_sys::update_lifecycle_config(
                            bucket,
                            input_cfg,
                            expected_incarnation_id,
                            lifecycle_expiry_time(),
                        )
                        .await
                        .map_err(ApiError::from)?;

                        notify_bucket_metadata_reload(bucket.to_owned(), "put bucket lifecycle", request_context, true).await;

                        publish_standard_lifecycle_update(
                            bucket,
                            &stored,
                            updated_at,
                            self.object_store(),
                            envelope.request_context().cloned(),
                        )
                        .await?;

                        Ok(gateway_dto::PutBucketLifecycleConfigurationOutput {
                            transition_default_minimum_object_size: stored
                                .transition_default_minimum_object_size
                                .map(|size| gateway_dto::TransitionDefaultMinimumObjectSize::custom(size.as_str())),
                        })
                    }
                    .boxed()
                },
            )
            .await
        }
        .boxed()
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn immediate_lifecycle_scans_have_no_unbounded_waiters() {
        let admission = Box::leak(Box::new(tokio::sync::Semaphore::new(1)));
        let finish = std::sync::Arc::new(tokio::sync::Notify::new());
        let started = std::sync::Arc::new(tokio::sync::Notify::new());
        let completed = std::sync::Arc::new(tokio::sync::Notify::new());
        let (task_finish, task_started, task_completed) = (finish.clone(), started.clone(), completed.clone());
        assert!(spawn_bounded_lifecycle_scan(admission, None, async move {
            task_started.notify_one();
            task_finish.notified().await;
            task_completed.notify_one();
        }));
        tokio::time::timeout(std::time::Duration::from_secs(5), started.notified())
            .await
            .expect("scan starts");
        assert!(!spawn_bounded_lifecycle_scan(admission, None, async {
            panic!("overlapping scan must not run")
        }));
        finish.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(5), completed.notified())
            .await
            .expect("scan completes");
        // The task drops its admission permit before the scheduler can run this
        // waiter again on the single-thread test runtime.
        assert_eq!(admission.available_permits(), 1);
    }
    use crate::app::bucket_usecase::test_support::owned_envelope;
    use crate::app::gating_test_env::{run_large_stack_test, shared_gating_ambient};
    use crate::app::runtime_sources::ServerContextSlot;
    use crate::app::storage_api::bucket_usecase::helper::MutationCompletionProbe;
    use crate::app::storage_api::owned_parity::{ReqInfo, authorize_bucket_config_mutation};
    use crate::site_replication::hooks::{BUCKET_META_HOOK_CALLS, BucketMetaHookCall};
    use http::Method;
    use rustfs_credentials::Credentials;
    use rustfs_gateway_types::persistence::{
        PersistedAbortIncompleteMultipartUpload, PersistedNoncurrentVersionTransition, parse_lifecycle_legacy_dates,
    };
    use rustfs_policy::policy::action::{Action, S3Action};
    use serial_test::serial;
    use std::cell::RefCell;
    use std::sync::Arc;

    const DELETE_LIFECYCLE_XML: &[u8] = b"<LifecycleConfiguration><Rule><ID>kept</ID><Status>Disabled</Status>\
<Filter/><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>";
    const DELETE_REQUEST_ID: &str = "lifecycle-delete-context";

    fn delete_envelope(context: &Arc<AppContext>, bucket: &str) -> (Arc<ServerContextSlot>, RequestEnvelope) {
        let server = ServerContextSlot::new();
        assert!(server.install(Arc::clone(context)));
        let mut extensions = http::Extensions::new();
        extensions.insert(Arc::clone(&server));
        extensions.insert(ReqInfo {
            cred: Some(Credentials {
                access_key: "lifecycle-delete-owner".to_owned(),
                ..Default::default()
            }),
            is_owner: true,
            ..Default::default()
        });
        extensions.insert(request_context::RequestContext {
            request_id: DELETE_REQUEST_ID.to_owned(),
            x_amz_request_id: DELETE_REQUEST_ID.to_owned(),
            trace_id: None,
            span_id: None,
            start_time: std::time::Instant::now(),
        });
        let envelope = RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: Method::DELETE,
                uri: format!("/{bucket}?lifecycle").parse().expect("bucket request URI"),
                headers: http::HeaderMap::new(),
                credentials: None,
                region: None,
                service: None,
            },
            extensions,
        );
        (server, envelope)
    }

    async fn authorized_lifecycle_envelope(context: &Arc<AppContext>, bucket: &str) -> RequestEnvelope {
        let (server, mut envelope) = delete_envelope(context, bucket);
        authorize_bucket_config_mutation(&server, &mut envelope, bucket, Action::S3Action(S3Action::PutBucketLifecycleAction))
            .await
            .expect("bucket owner authorization installs the incarnation snapshot");
        envelope
    }

    async fn seed_lifecycle(bucket: &str) {
        metadata_sys::update(bucket, BUCKET_LIFECYCLE_CONFIG, DELETE_LIFECYCLE_XML.to_vec())
            .await
            .expect("store lifecycle configuration");
    }

    async fn persisted_lifecycle(bucket: &str) -> Vec<u8> {
        metadata_sys::get_global_bucket_metadata_sys()
            .expect("initialized metadata system")
            .read()
            .await
            .get_config_from_disk(bucket)
            .await
            .expect("persisted bucket metadata")
            .lifecycle_config_xml
    }

    async fn observed_delete(
        usecase: &DefaultBucketUsecase,
        envelope: RequestEnvelope,
        bucket: &str,
    ) -> (
        rustfs_s3_types::S3Result<gateway_dto::DeleteBucketLifecycleOutput>,
        Vec<BucketMetaHookCall>,
    ) {
        BUCKET_META_HOOK_CALLS
            .scope(RefCell::default(), async move {
                let result = usecase.execute_delete_bucket_lifecycle(envelope, bucket).await;
                (result, BUCKET_META_HOOK_CALLS.with(RefCell::take))
            })
            .await
    }

    #[test]
    #[serial]
    fn delete_lifecycle_rejects_a_stale_bucket_incarnation() {
        run_large_stack_test("delete-lifecycle-stale", || async {
            let ambient = shared_gating_ambient().await;
            let store = ambient.object_store();
            let bucket = format!("lifecycle-delete-stale-{}", uuid::Uuid::new_v4().simple());
            store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("create original bucket");
            let envelope = authorized_lifecycle_envelope(&ambient, &bucket).await;

            store
                .delete_bucket(&bucket, &DeleteBucketOptions::default())
                .await
                .expect("delete original bucket");
            store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("recreate bucket");
            seed_lifecycle(&bucket).await;

            let before = rustfs_scanner::scanner_dirty_usage_bucket_generation(&bucket);
            let usecase = DefaultBucketUsecase::with_context(Some(ambient));
            let (result, calls) = observed_delete(&usecase, envelope, &bucket).await;
            let error = result.expect_err("a stale bucket incarnation cannot delete replacement configuration");
            assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::NoSuchBucket);
            assert_eq!(persisted_lifecycle(&bucket).await, DELETE_LIFECYCLE_XML);
            assert!(calls.is_empty());
            assert_eq!(rustfs_scanner::scanner_dirty_usage_bucket_generation(&bucket), before);
        });
    }

    #[test]
    #[serial]
    fn delete_lifecycle_rejects_misbound_or_missing_bucket_snapshots() {
        run_large_stack_test("delete-lifecycle-unbound", || async {
            let ambient = shared_gating_ambient().await;
            let store = ambient.object_store();
            let authorized = format!("lifecycle-delete-authorized-{}", uuid::Uuid::new_v4().simple());
            let target = format!("lifecycle-delete-target-{}", uuid::Uuid::new_v4().simple());
            for bucket in [&authorized, &target] {
                store
                    .make_bucket(bucket, &MakeBucketOptions::default())
                    .await
                    .expect("create bucket");
            }
            seed_lifecycle(&target).await;
            let misbound = authorized_lifecycle_envelope(&ambient, &authorized).await;
            let (_, missing) = delete_envelope(&ambient, &target);
            let usecase = DefaultBucketUsecase::with_context(Some(ambient));

            for (envelope, message) in [
                (misbound, "bucket config mutation snapshot does not match request bucket"),
                (missing, "bucket config mutation snapshot is missing"),
            ] {
                let before = rustfs_scanner::scanner_dirty_usage_bucket_generation(&target);
                let (result, calls) = observed_delete(&usecase, envelope, &target).await;
                let error = result.expect_err("an unbound snapshot cannot delete lifecycle configuration");
                assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
                assert_eq!(error.message(), Some(message));
                assert_eq!(persisted_lifecycle(&target).await, DELETE_LIFECYCLE_XML);
                assert!(calls.is_empty());
                assert_eq!(rustfs_scanner::scanner_dirty_usage_bucket_generation(&target), before);
            }
        });
    }

    #[test]
    #[serial]
    fn delete_lifecycle_reloads_scanner_and_audits_success_once() {
        run_large_stack_test("delete-lifecycle-completion", || async {
            let ambient = shared_gating_ambient().await;
            let store = ambient.object_store();
            let bucket = format!("lifecycle-delete-audit-{}", uuid::Uuid::new_v4().simple());
            store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("create bucket");
            seed_lifecycle(&bucket).await;
            let envelope = authorized_lifecycle_envelope(&ambient, &bucket).await;
            let before = rustfs_scanner::scanner_dirty_usage_bucket_generation(&bucket);
            let maintenance_before = rustfs_scanner::scanner_maintenance_generation();
            let audit = MutationCompletionProbe::install(&bucket);

            let usecase = DefaultBucketUsecase::with_context(Some(ambient));
            let (result, calls) = observed_delete(&usecase, envelope, &bucket).await;
            result.expect("delete lifecycle configuration");

            assert!(persisted_lifecycle(&bucket).await.is_empty());
            let [call] = calls.as_slice() else { panic!("expected one site replication hook call") };
            assert_eq!(call.bucket, bucket);
            assert_eq!(call.item_type, "lc-config");
            // Persistence and the local lifecycle reload each advance the maintenance generation.
            assert_eq!(
                call.scanner_maintenance_generation,
                maintenance_before.saturating_add(2),
                "lifecycle reload advances maintenance before the site hook"
            );
            assert_eq!(rustfs_scanner::scanner_maintenance_generation(), call.scanner_maintenance_generation);
            assert!(call.scanner_generation > before, "scanner reload precedes site replication");
            assert_eq!(rustfs_scanner::scanner_dirty_usage_bucket_generation(&bucket), call.scanner_generation);
            let audits = audit.audits.lock().expect("audit entries");
            assert_eq!(audits.len(), 1, "one audit entry");
            assert_eq!(audits[0].request_id.as_deref(), Some(DELETE_REQUEST_ID));
            assert_eq!(audits[0].api.status_code, Some(200), "audit status uses 200");
        });
    }

    /// The bucket holds the expiry rules of a site whose clock is ahead. What an edit here sends has to be later than them, or
    /// that site keeps its rules and goes on to expire objects by them.
    #[test]
    #[serial]
    fn lifecycle_edits_are_sent_later_than_the_expiry_rules_that_they_replace() {
        run_large_stack_test("lifecycle-clock-ahead", || async {
            let ambient = shared_gating_ambient().await;
            let bucket = format!("lifecycle-clock-ahead-{}", uuid::Uuid::new_v4().simple());
            ambient
                .object_store()
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("create bucket");
            let usecase = DefaultBucketUsecase::with_context(Some(ambient.clone()));
            let ahead = time::OffsetDateTime::now_utc() + time::Duration::minutes(5);
            let axis = |config: &PersistedLifecycleConfiguration| {
                let at = config.expiry_updated_at.as_deref().expect("time of the expiry rules");
                time::OffsetDateTime::parse(at, &time::format_description::well_known::Rfc3339).expect("valid time")
            };
            let rules = || parse_lifecycle_legacy_dates(DELETE_LIFECYCLE_XML).expect("rules");
            let receive = || async {
                let mut received = rules();
                let at = ahead.format(&time::format_description::well_known::Rfc3339).expect("time");
                received.expiry_updated_at = Some(at);
                metadata_sys::update(&bucket, BUCKET_LIFECYCLE_CONFIG, serialize_config(&received).expect("received rules"))
                    .await
                    .expect("store the rules of the other site");
            };

            receive().await;
            let envelope = authorized_lifecycle_envelope(&ambient, &bucket).await;
            let (result, calls) = BUCKET_META_HOOK_CALLS
                .scope(RefCell::default(), async {
                    let prepared = PreparedLifecycleConfiguration::Prepared(Ok((rules(), Ok(()))));
                    let result = usecase
                        .execute_put_bucket_lifecycle_configuration(envelope, &bucket, prepared)
                        .await;
                    (result, BUCKET_META_HOOK_CALLS.with(RefCell::take))
                })
                .await;
            result.expect("put lifecycle configuration");
            let [call] = calls.as_slice() else { panic!("expected one item for the other sites") };
            let stored = parse_lifecycle_legacy_dates(&persisted_lifecycle(&bucket).await).expect("stored");
            assert!(axis(&stored) > ahead);
            assert_eq!(
                call.item.expiry_updated_at,
                Some(axis(&stored)),
                "the sites order the edit by the same time"
            );
            let sent = call.item.expiry_lc_config.as_deref().expect("sent rules");
            assert_eq!(parse_lifecycle_legacy_dates(sent.as_bytes()).expect("sent rules"), stored);

            receive().await;
            let envelope = authorized_lifecycle_envelope(&ambient, &bucket).await;
            let (result, calls) = observed_delete(&usecase, envelope, &bucket).await;
            result.expect("delete lifecycle configuration");
            let [call] = calls.as_slice() else { panic!("expected one item for the other sites") };
            assert!(call.item.updated_at.is_some_and(|at| at > ahead), "{:?}", call.item.updated_at);
            assert!(call.item.expiry_updated_at.is_none() && call.item.expiry_lc_config.is_none());
        });
    }

    /// An edit of one rule has a new time for the other sites only if it is about expiry.
    #[test]
    #[serial]
    fn an_edit_of_one_rule_moves_the_time_of_the_expiry_rules_only_if_it_changes_them() {
        run_large_stack_test("lifecycle-rule-edit", || async {
            let ambient = shared_gating_ambient().await;
            let store = ambient.object_store();
            let bucket = format!("lifecycle-rule-edit-{}", uuid::Uuid::new_v4().simple());
            store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("create bucket");
            let at = "2026-01-02T03:04:05.000Z";
            let mut config = parse_lifecycle_legacy_dates(DELETE_LIFECYCLE_XML).expect("rules");
            config.expiry_updated_at = Some(at.to_owned());
            metadata_sys::update(&bucket, BUCKET_LIFECYCLE_CONFIG, serialize_config(&config).expect("rules"))
                .await
                .expect("store rules");

            let mut uploads = config.rules[0].clone();
            uploads.id = Some("uploads".to_owned());
            uploads.expiration = None;
            uploads.abort_incomplete_multipart_upload = Some(PersistedAbortIncompleteMultipartUpload {
                days_after_initiation: Some(1),
            });
            let mut previous = config;
            for changes_expiry in [false, true] {
                let mut next = previous.clone();
                if changes_expiry {
                    next.rules[0].expiration.as_mut().expect("expiry rule").days = Some(2);
                } else {
                    next.rules.push(uploads.clone());
                }
                let envelope = authorized_lifecycle_envelope(&ambient, &bucket).await;
                let snapshot = metadata_sys::BucketSettingsSnapshot::read(store.clone(), &bucket)
                    .await
                    .expect("read settings");
                replace_bucket_standard_lifecycle(&envelope, &bucket, &snapshot, &previous, next.clone())
                    .await
                    .expect("edit one rule");
                let stored = parse_lifecycle_legacy_dates(&persisted_lifecycle(&bucket).await).expect("stored");
                assert_eq!(stored.rules, next.rules);
                assert_eq!(stored.expiry_updated_at.as_deref() != Some(at), changes_expiry);
                previous = stored;
            }
        });
    }

    #[tokio::test]
    async fn execute_get_bucket_lifecycle_configuration_returns_internal_error_when_store_uninitialized() {
        let input = gateway_dto::GetBucketLifecycleConfigurationInput {
            bucket: rustfs_gateway_types::BucketName::new("test-bucket").expect("valid bucket name"),
            ..Default::default()
        };
        let usecase = DefaultBucketUsecase::without_context();

        let err = usecase.execute_get_bucket_lifecycle_configuration(input).await.unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
    }

    fn persisted_rule(id: Option<&str>, status: &str) -> PersistedLifecycleRule {
        PersistedLifecycleRule {
            status: status.to_owned(),
            expiration: None,
            abort_incomplete_multipart_upload: None,
            del_marker_expiration: None,
            filter: None,
            id: id.map(str::to_owned),
            noncurrent_version_expiration: None,
            noncurrent_version_transitions: None,
            prefix: None,
            transitions: None,
        }
    }

    fn persisted_config(rule: PersistedLifecycleRule) -> PersistedLifecycleConfiguration {
        PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![rule],
        }
    }

    #[test]
    fn normalize_lifecycle_rules_generate_rule_ids_for_missing_values() {
        let expiring = |id: Option<&str>, days| PersistedLifecycleRule {
            expiration: Some(rustfs_gateway_types::persistence::PersistedLifecycleExpiration {
                days: Some(days),
                ..Default::default()
            }),
            ..persisted_rule(id, "Enabled")
        };
        let mut rules = vec![expiring(None, 30), expiring(Some("rule-1"), 60), expiring(None, 90)];
        assign_lifecycle_rule_ids(&mut rules);

        assert_eq!(rules[0].id.as_deref(), Some("rule-0"));
        assert_eq!(rules[1].id.as_deref(), Some("rule-1"));
        assert_eq!(rules[2].id.as_deref(), Some("rule-2"));
    }

    #[tokio::test]
    async fn put_bucket_lifecycle_validation_errors_keep_their_s3_code() {
        // The PUT path answers a schema-shape violation with MalformedXML and a
        // rejected value with InvalidArgument. Both categories are produced by
        // the real validator here, so the mapping cannot drift from it
        // (backlog#2201).
        let malformed = validate_lifecycle_config(
            &rustfs_gateway_types::persistence::PersistedLifecycleConfiguration {
                transition_default_minimum_object_size: None,
                expiry_updated_at: None,
                rules: vec![rustfs_gateway_types::persistence::PersistedLifecycleRule {
                    status: "Enabled".to_owned(),
                    expiration: Some(rustfs_gateway_types::persistence::PersistedLifecycleExpiration {
                        days: Some(1),
                        ..Default::default()
                    }),
                    abort_incomplete_multipart_upload: None,
                    del_marker_expiration: None,
                    filter: Some(rustfs_gateway_types::persistence::PersistedLifecycleFilter {
                        and: Some(rustfs_gateway_types::persistence::PersistedLifecycleAnd {
                            prefix: Some("logs/".to_string()),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    id: Some("one-member-and".to_string()),
                    noncurrent_version_expiration: None,
                    noncurrent_version_transitions: None,
                    prefix: None,
                    transitions: None,
                }],
            },
            &ObjectLockConfiguration::default(),
        )
        .await
        .expect_err("a Filter And with one predicate is a schema violation");

        let invalid_value = validate_lifecycle_config(
            &rustfs_gateway_types::persistence::PersistedLifecycleConfiguration {
                transition_default_minimum_object_size: None,
                expiry_updated_at: None,
                rules: vec![rustfs_gateway_types::persistence::PersistedLifecycleRule {
                    status: "Enabled".to_owned(),
                    expiration: None,
                    abort_incomplete_multipart_upload: None,
                    del_marker_expiration: None,
                    filter: None,
                    id: Some("negative-count".to_string()),
                    noncurrent_version_expiration: Some(
                        rustfs_gateway_types::persistence::PersistedNoncurrentVersionExpiration {
                            noncurrent_days: Some(30),
                            newer_noncurrent_versions: Some(-1),
                        },
                    ),
                    noncurrent_version_transitions: None,
                    prefix: None,
                    transitions: None,
                }],
            },
            &ObjectLockConfiguration::default(),
        )
        .await
        .expect_err("a negative retention count is rejected");
        for (failure, code, message) in [
            (
                malformed,
                S3ErrorCode::MalformedXML,
                "Malformed XML: Filter And must contain at least two predicates",
            ),
            (
                invalid_value,
                S3ErrorCode::InvalidArgument,
                "'NewerNoncurrentVersions' must be a non-negative integer",
            ),
        ] {
            let error = lifecycle_validation_error(&failure);
            assert_eq!(error.code(), &code);
            assert_eq!(error.message(), Some(message));
            assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST));
            assert!(error.headers().is_none());
            assert!(std::error::Error::source(&error).is_none());
        }
    }

    #[test]
    fn validate_lifecycle_rule_status_checks_exact_values() {
        assert!(validate_lifecycle_rule_status(["Enabled", "Disabled"]).is_ok());
        for invalid in ["enabled", "unknown"] {
            assert_eq!(
                validate_lifecycle_rule_status(["Enabled", invalid]),
                Err(ERR_LIFECYCLE_RULE_STATUS),
                "{invalid}"
            );
        }
    }

    #[test]
    fn lifecycle_has_transition_rules_ignores_disabled_rules() {
        let config = persisted_config(PersistedLifecycleRule {
            transitions: Some(vec![rustfs_gateway_types::persistence::PersistedTransition {
                days: Some(1),
                date: None,
                storage_class: Some("WARM".to_owned()),
            }]),
            ..persisted_rule(Some("disabled-transition"), "Disabled")
        });

        assert!(!lifecycle_has_transition_rules(&config));
    }

    #[test]
    fn lifecycle_has_transition_rules_accepts_enabled_noncurrent_transitions() {
        let config = persisted_config(PersistedLifecycleRule {
            noncurrent_version_transitions: Some(vec![PersistedNoncurrentVersionTransition {
                noncurrent_days: Some(1),
                newer_noncurrent_versions: None,
                storage_class: Some("WARM".to_owned()),
            }]),
            ..persisted_rule(Some("enabled-noncurrent-transition"), "Enabled")
        });

        assert!(lifecycle_has_transition_rules(&config));
    }

    #[test]
    fn lifecycle_has_abort_multipart_rules_accepts_enabled_abort_rule() {
        let config = persisted_config(PersistedLifecycleRule {
            abort_incomplete_multipart_upload: Some(PersistedAbortIncompleteMultipartUpload {
                days_after_initiation: Some(0),
            }),
            ..persisted_rule(Some("enabled-abort"), "Enabled")
        });

        assert!(lifecycle_has_abort_multipart_rules(&config));
        assert!(!lifecycle_has_expiry_rules(&config));
    }

    #[tokio::test]
    async fn execute_put_bucket_lifecycle_configuration_rejects_missing_configuration() {
        let usecase = DefaultBucketUsecase::without_context();

        let err = usecase
            .execute_put_bucket_lifecycle_configuration(
                owned_envelope(Method::PUT),
                "test-bucket",
                PreparedLifecycleConfiguration::Missing,
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::MissingRequestBodyError);
        assert_eq!(err.message(), Some("Request body is empty."));
    }
}
