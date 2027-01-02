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

//! Bucket create, delete, head and location use-case operations.

use super::*;
use crate::app::storage_api::bucket_usecase::access::requested_bucket_force_delete;
use crate::app::storage_api::bucket_usecase::contract::bucket::NamespaceLocking as _;
use crate::app::storage_api::bucket_usecase::get_lock_acquire_timeout;
use rustfs_s3_types::Region;

/// Whether the deployment serves `location`: the server's own region, or
/// one of the further regions listed after it in `RUSTFS_REGION`. `location`
/// has already had the `EU` alias resolved.
fn location_constraint_is_served(location: &str, server_region: &str, additional_regions: &[Region]) -> bool {
    location == server_region || additional_regions.iter().any(|region| region.as_str() == location)
}

/// The region `HeadBucket` reports for a stored bucket.
///
/// AWS returns the region name in `x-amz-bucket-region` even for the default
/// region; `GetBucketLocation` is the operation that omits `us-east-1`.
fn head_bucket_region(region: Option<Region>) -> String {
    region.map_or_else(|| RUSTFS_REGION.to_string(), |region| region.to_string())
}

/// Answer a `CreateBucket` for a bucket that already exists.
///
/// A deployment owns one bucket namespace, so every requester that passed
/// authorization belongs to the same owner as the bucket's creator; there is no
/// second account that could trigger `BucketAlreadyExists`. That leaves the AWS
/// account-owner semantics: the default region returns the legacy idempotent
/// `200 OK`, any other region returns `BucketAlreadyOwnedByYou`.
fn create_bucket_exists_response(region: &str) -> rustfs_s3_types::S3Result<gateway_dto::CreateBucketOutput> {
    if region == RUSTFS_REGION {
        return Ok(gateway_dto::CreateBucketOutput::default());
    }

    Err(rustfs_s3_types::s3_error!(
        BucketAlreadyOwnedByYou,
        "The requested bucket already exists."
    ))
}

/// The `LocationConstraint` of a CreateBucket body, as written; an empty one is none.
pub(crate) fn requested_location_constraint(input: &gateway_dto::CreateBucketInput) -> Option<&str> {
    input
        .create_bucket_configuration
        .as_ref()
        .and_then(|config| config.location_constraint.as_ref())
        .map(|location| location.as_str())
        .filter(|location| !location.is_empty())
}

impl DefaultBucketUsecase {
    /// Checks that the bucket exists before reading or writing a stored configuration.
    pub(super) fn ensure_config_bucket<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, rustfs_s3_types::S3Result<()>> {
        async move {
            let Some(store) = self.object_store() else {
                return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
            };
            store
                .get_bucket_info(bucket, &BucketOptions::default())
                .await
                .map_err(ApiError::from)?;
            Ok(())
        }
        .boxed()
    }

    fn create_bucket_exists_result(&self) -> rustfs_s3_types::S3Result<gateway_dto::CreateBucketOutput> {
        let region = self
            .global_region()
            .map(|region| region.to_string())
            .unwrap_or_else(|| RUSTFS_REGION.to_string());
        create_bucket_exists_response(&region)
    }

    /// Creates `input.bucket`, for either edge, on a fresh admitted task. The access phase has
    /// authorized it; an existing bucket is answered without entering the mutation queue.
    ///
    /// # Errors
    ///
    /// `InvalidLocationConstraint` for a constraint this server does not serve;
    /// `BucketAlreadyOwnedByYou` for an existing bucket outside the default region;
    /// `InternalError` when the access phase installed no `ReqInfo` or the store is not
    /// initialized; otherwise the admission refusal or the storage error of the creation.
    pub async fn execute_create_bucket(
        &self,
        envelope: RequestEnvelope,
        input: gateway_dto::CreateBucketInput,
    ) -> rustfs_s3_types::S3Result<gateway_dto::CreateBucketOutput> {
        self.execute_create_bucket_with_mode(envelope, input, false).await
    }

    /// Creates `input.bucket` only when it does not already exist, rejecting an existing or
    /// competing bucket with `BucketAlreadyExists`.
    pub async fn execute_create_bucket_if_absent(
        &self,
        envelope: RequestEnvelope,
        input: gateway_dto::CreateBucketInput,
    ) -> rustfs_s3_types::S3Result<gateway_dto::CreateBucketOutput> {
        self.execute_create_bucket_with_mode(envelope, input, true).await
    }

    #[instrument(
        level = "debug",
        skip(self, envelope, input),
        fields(start_time=?time::OffsetDateTime::now_utc())
    )]
    async fn execute_create_bucket_with_mode(
        &self,
        envelope: RequestEnvelope,
        input: gateway_dto::CreateBucketInput,
        create_only: bool,
    ) -> rustfs_s3_types::S3Result<gateway_dto::CreateBucketOutput> {
        async move {
            rustfs_io_metrics::s3_http_metrics::observe_s3_http_operation(S3Operation::CreateBucket);
            if input
                .bucket
                .as_str()
                .starts_with(crate::app::storage_api::managed::BUCKET_VECTOR_STORAGE_PREFIX)
            {
                return Err(rustfs_s3_types::s3_error!(
                    InvalidBucketName,
                    "bucket name is reserved for managed storage"
                ));
            }
            if let Some(location) = requested_location_constraint(&input) {
                // S3 represents us-east-1 by omitting the constraint, even when the site serves it.
                if location == RUSTFS_REGION {
                    return Err(rustfs_s3_types::s3_error!(
                        InvalidLocationConstraint,
                        "Omit the location constraint for us-east-1."
                    ));
                }
                let location = if location == "EU" { "eu-west-1" } else { location };
                let region = self.global_region();
                if !location_constraint_is_served(
                    location,
                    region.as_ref().map_or(RUSTFS_REGION, Region::as_str),
                    &self.additional_regions(),
                ) {
                    return Err(rustfs_s3_types::s3_error!(
                        InvalidLocationConstraint,
                        "The specified location constraint does not match this server's region."
                    ));
                }
            }

            // An existing bucket needs no mutation. Answer before the mutation queue and the
            // bucket's exclusive locks, which wait for every in-flight object write. Create-only
            // callers skip this shortcut so the storage mutation decides existence atomically.
            if !create_only
                && envelope.req_info().is_some()
                && let Some(store) = self.object_store()
                && store
                    .get_bucket_info(input.bucket.as_str(), &BucketOptions::default())
                    .await
                    .is_ok()
            {
                let helper =
                    OperationHelper::from_view(&envelope.audit_view(), EventName::BucketCreated, S3Operation::CreateBucket);
                let result = self.create_bucket_exists_result();
                let _ = helper.complete_owned(&result, StatusCode::OK, &http::HeaderMap::new());
                return result;
            }
            let usecase = self.clone();
            await_bucket_usecase_on_fresh_task("bucket creation", move |mutation_permit| async move {
                Ok(usecase
                    .execute_create_bucket_inner(envelope, input, mutation_permit, create_only)
                    .await)
            })
            .await?
        }
        .boxed()
        .await
    }

    async fn execute_create_bucket_inner(
        &self,
        envelope: RequestEnvelope,
        input: gateway_dto::CreateBucketInput,
        mutation_permit: OwnedSemaphorePermit,
        create_only: bool,
    ) -> rustfs_s3_types::S3Result<gateway_dto::CreateBucketOutput> {
        async move {
            let helper = OperationHelper::from_view(&envelope.audit_view(), EventName::BucketCreated, S3Operation::CreateBucket);
            let request_context = envelope.request_context().cloned();
            if envelope.req_info().is_none() {
                return Err(rustfs_s3_types::s3_error!(InternalError, "Missing request info"));
            }
            let bucket = input.bucket.as_str().to_owned();
            let lock_enabled = input.object_lock_enabled_for_bucket.is_some_and(|v| v);
            let requests_non_object_engine = envelope
                .headers()
                .get(rustfs_bucket_engine::CREATE_BUCKET_ENGINE_HEADER)
                .is_some_and(|value| {
                    value
                        .to_str()
                        .ok()
                        .map(str::trim)
                        .is_none_or(|name| name != rustfs_bucket_engine::OBJECT_ENGINE)
                });
            if !envelope.req_info().is_some_and(|info| info.is_owner) && requests_non_object_engine {
                return Err(rustfs_s3_types::s3_error!(
                    AccessDenied,
                    "only the root identity may bind a bucket to a non-object engine"
                ));
            }
            // Checked before the bucket exists so an invalid engine request creates nothing.
            let engine_binding =
                bucket_engine::lifecycle::create_bucket_binding(EngineRegistry::global(), envelope.headers(), lock_enabled)?;

            let Some(store) = self.object_store() else {
                return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
            };
            let binding_store = store.clone();

            // Keep the local namespace mutation and its peer hook ordered across
            // every node in this site. Otherwise a delete waiting for repair
            // coordination can arrive after this create on remote sites.
            let operation_bucket = bucket.clone();
            let operation_store = store.clone();
            let make_result = with_site_replication_bucket_mutation_lock(store, &bucket, move || async move {
                let make_result = operation_store
                    .make_bucket(
                        &operation_bucket,
                        &MakeBucketOptions {
                            force_create: false,
                            create_only,
                            lock_enabled,
                            ..Default::default()
                        },
                    )
                    .await;
                if make_result.is_ok()
                    && let Err(err) = site_replication_make_bucket_hook(&operation_bucket, lock_enabled).await
                {
                    warn!(bucket = %operation_bucket, error = ?err, "site replication make bucket hook failed");
                }
                make_result
            })
            .await?;

            // The storage/site mutation and its lock fences have finished. Keep
            // the operation's in-flight slot while peers reload, without holding
            // an execution slot needed by other creates and deletes.
            drop(mutation_permit);

            match make_result {
                Ok(()) => {
                    if let Some(requested) = engine_binding
                        && let Err(err) =
                            bucket_engine::binding::set_binding(binding_store.clone(), &bucket, requested, create_only).await
                    {
                        // The bucket must not outlive a failed binding as an
                        // object-engine bucket; it is still empty here.
                        if let Err(rollback) = binding_store.delete_bucket_with_notification(&bucket, false).await {
                            warn!(bucket = %bucket, error = ?rollback, "failed to remove bucket after engine binding failed");
                        }
                        return Err(err);
                    }
                    // A peer may have cached this bucket as missing before the
                    // create. Refresh peer metadata after the namespace and
                    // metadata commit fences are released so the peer reload can
                    // acquire its bucket namespace read lock without an ABBA
                    // interleaving with creation.
                    notify_bucket_metadata_reload_with_context(
                        bucket.clone(),
                        "create bucket",
                        request_context,
                        false,
                        self.context.clone(),
                    )
                    .await;
                }
                Err(StorageError::BucketExists(_)) if create_only => {
                    return Err(rustfs_s3_types::s3_error!(BucketAlreadyExists, "bucket already exists"));
                }
                Err(StorageError::BucketExists(_)) => {
                    let result = self.create_bucket_exists_result();
                    let _ = helper.complete_owned(&result, StatusCode::OK, &http::HeaderMap::new());
                    return result;
                }
                Err(e) => return Err(ApiError::from(e).into()),
            }

            counter!("rustfs_create_bucket_total").increment(1);
            let result = Ok(gateway_dto::CreateBucketOutput::default());
            let _ = helper.complete_owned(&result, StatusCode::OK, &http::HeaderMap::new());
            rustfs_scanner::record_dirty_usage_bucket_from_producer(
                &bucket,
                rustfs_scanner::SegmentInvalidationProducerIdentity::BucketMetadata,
            );
            result
        }
        .boxed()
        .await
    }

    /// Deletes `input.bucket`, for either edge, on a fresh admitted task. The access phase has
    /// authorized `s3:DeleteBucket`, and `s3:ForceDeleteBucket` when a force-delete header is
    /// present; a force delete asks it again here, as the legacy body did.
    ///
    /// # Errors
    ///
    /// `InternalError` when the store is not initialized; the refusal of
    /// `requested_bucket_force_delete` for a force-delete header it cannot read; `AccessDenied`
    /// for a force delete the caller may not make; otherwise the admission refusal or the storage
    /// error of the deletion (`NoSuchBucket`, `BucketNotEmpty`).
    #[instrument(level = "debug", skip(self, envelope, input))]
    pub async fn execute_delete_bucket(
        &self,
        envelope: RequestEnvelope,
        input: gateway_dto::DeleteBucketInput,
    ) -> rustfs_s3_types::S3Result<gateway_dto::DeleteBucketOutput> {
        self.execute_delete_bucket_with_binding(envelope, input, None).await
    }

    pub(crate) async fn execute_delete_bucket_with_binding(
        &self,
        envelope: RequestEnvelope,
        input: gateway_dto::DeleteBucketInput,
        binding: Option<std::sync::Arc<bucket_engine::BoundBucket>>,
    ) -> rustfs_s3_types::S3Result<gateway_dto::DeleteBucketOutput> {
        async move {
            rustfs_io_metrics::s3_http_metrics::observe_s3_http_operation(S3Operation::DeleteBucket);
            let usecase = self.clone();
            await_bucket_usecase_on_fresh_task("bucket deletion", move |mutation_permit| async move {
                let _mutation_permit = mutation_permit;
                Ok(usecase.execute_delete_bucket_inner(envelope, input, binding).await)
            })
            .await?
        }
        .boxed()
        .await
    }

    async fn execute_delete_bucket_inner(
        &self,
        mut envelope: RequestEnvelope,
        input: gateway_dto::DeleteBucketInput,
        binding: Option<std::sync::Arc<bucket_engine::BoundBucket>>,
    ) -> rustfs_s3_types::S3Result<gateway_dto::DeleteBucketOutput> {
        async move {
            let helper = OperationHelper::from_view(&envelope.audit_view(), EventName::BucketRemoved, S3Operation::DeleteBucket);
            let bucket = input.bucket.as_str().to_owned();

            let Some(store) = self.object_store() else {
                return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
            };

            let expected = match envelope.bucket_config_mutation() {
                Some(_) => bucket_config_mutation_incarnation(&envelope, &bucket)?,
                None => None,
            };
            let force = requested_bucket_force_delete(envelope.headers())?.unwrap_or(false);
            if let Some(bound) = &binding {
                if bound.context.bucket != bucket || expected.is_none_or(|id| id.as_u128() != bound.context.incarnation) {
                    return Err(S3Error::new(S3ErrorCode::PreconditionFailed));
                }
            } else if force && expected.is_some() {
                return Err(S3Error::new(S3ErrorCode::InvalidArgument));
            }

            if force {
                authorize_request(&mut envelope, Action::S3Action(S3Action::ForceDeleteBucketAction)).await?;
            }

            crate::app::table_usecase::bucket_config::refuse_bucket_delete_while_enabling(store.clone(), &bucket).await?;
            if expected.is_none() {
                bucket_engine::lifecycle::before_delete_bucket(EngineRegistry::global(), &bucket, force).await?;
            }

            // Keep the local namespace mutation and its peer hook ordered across
            // every node in this site so an older delete cannot overtake a new
            // same-name make while it waits for repair coordination.
            let operation_bucket = bucket.clone();
            let operation_store = store.clone();
            let removed_targets = with_site_replication_bucket_mutation_lock(store, &bucket, move || async move {
                // Match the native lock order: site mutation, publication, then
                // storage lifecycle and namespace. Compare before reserving any
                // peer deletes and retain the publication fence through removal.
                let fence = if let Some(expected) = expected {
                    let lock = operation_store
                        .new_ns_lock(&operation_bucket, rustfs_common::table_catalog::TABLE_BUCKET_PUBLICATION_LOCK_PATH)
                        .await
                        .map_err(ApiError::from)?;
                    let guard = lock.get_write_lock(get_lock_acquire_timeout()).await
                        .map_err(|_| S3Error::new(S3ErrorCode::ServiceUnavailable))?;
                    let current = operation_store.find_live_bucket_incarnation_id_from_disk(&operation_bucket).await
                        .map_err(ApiError::from)?;
                    if current != Some(expected) || expected.is_nil() {
                        return Err(S3Error::new(S3ErrorCode::PreconditionFailed));
                    }
                    if !lock.still_holds_write_guard(&guard) {
                        return Err(S3Error::new(S3ErrorCode::ServiceUnavailable));
                    }
                    if binding.is_none() {
                        bucket_engine::dispatch::refuse_unrouted(&operation_bucket, "DeleteBucket")?;
                    }
                    Some((lock,guard))
                } else {
                    None
                };
                let intent = prepare_site_replication_delete_bucket(&operation_bucket, force).await?;
                let delete_result = if let Some((lock,guard)) = fence {
                    tokio::select! {
                        biased;
                        () = guard.lock_lost_notified() => Err(S3Error::new(S3ErrorCode::ServiceUnavailable)),
                        result = async {
                            // A failed replication reservation must leave engine data untouched.
                            // Keep both the binding check and purge inside the publication fence.
                            if let Some(bound) = &binding {
                                if !lock.still_holds_write_guard(&guard) {
                                    return Err(S3Error::new(S3ErrorCode::ServiceUnavailable));
                                }
                                bucket_engine::lifecycle::before_delete_checked(EngineRegistry::global(), &operation_bucket, force, Some(bound)).await?;
                                if !lock.still_holds_write_guard(&guard) {
                                    return Err(S3Error::new(S3ErrorCode::ServiceUnavailable));
                                }
                            }
                            operation_store.delete_bucket_with_notification_under_publication_lock(&operation_bucket, force).await
                                .map_err(|error| S3Error::from(ApiError::from(error)))
                        } => result,
                    }
                } else {
                    operation_store.delete_bucket_with_notification(&operation_bucket, force).await
                        .map_err(|error| S3Error::from(ApiError::from(error)))
                };
                match delete_result {
                    Ok(notification) => {
                        if let Some(intent) = intent
                            && let Err(err) = commit_site_replication_delete_bucket(&intent).await
                        {
                            warn!(bucket = %operation_bucket, error = ?err, "site replication delete bucket hook failed");
                        }
                        Ok::<_, S3Error>(notification)
                    }
                    Err(err) => {
                        if let Some(intent) = intent {
                            cancel_site_replication_delete_bucket(intent).await;
                        }
                        Err(err)
                    }
                }
            })
            .await??;

            // Drop every cached object body for the now-deleted bucket so dead
            // bytes do not sit resident until TTL. Covers both the normal and the
            // force-delete path, which share this single delete_bucket call
            // (ODC-28, backlog#1133).
            let cache_adapter = current_object_data_cache_for_context(self.context.as_deref());
            let _ = invalidate_object_data_cache_bucket_after_delete(&cache_adapter, &bucket).await;

            // Re-evaluate lifecycle and replication after bucket removal.
            rustfs_scanner::record_scanner_maintenance_change(&bucket);

            // Notify peers to drop their cached metadata for the now-deleted bucket.
            notify_bucket_metadata_delete(bucket, envelope.request_context().cloned());

            let (incarnation, targets) = removed_targets
                .map(|metadata| {
                    (
                        Some(metadata.bucket_incarnation_id),
                        rustfs_notify::bucket_removed_targets_from_metadata(&metadata),
                    )
                })
                .unwrap_or_default();
            let helper = helper
                .with_bucket_incarnation_id(incarnation)
                .with_bucket_removed_targets(targets);
            let result = Ok(gateway_dto::DeleteBucketOutput::default());
            let _ = helper.complete_owned(&result, StatusCode::OK, &http::HeaderMap::new());
            result
        }
        .boxed()
        .await
    }

    /// Answers whether `input.bucket` exists, for either edge. The access phase has authorized it.
    ///
    /// # Errors
    ///
    /// `InternalError` when the store is not initialized; otherwise the storage error of the
    /// lookup, `NoSuchBucket` among them.
    pub fn execute_head_bucket<'a>(
        &'a self,
        input: gateway_dto::HeadBucketInput,
    ) -> BoxFuture<'a, rustfs_s3_types::S3Result<gateway_dto::HeadBucketOutput>> {
        tracing::Instrument::instrument(
            async move {
                let Some(store) = self.object_store() else {
                    return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
                };

                store
                    .get_bucket_info(input.bucket.as_str(), &BucketOptions::default())
                    .await
                    .map_err(ApiError::from)?;

                Ok(gateway_dto::HeadBucketOutput {
                    access_point_alias: None,
                    bucket_arn: None,
                    bucket_location_name: None,
                    bucket_location_type: None,
                    bucket_region: head_bucket_region(self.global_region()),
                })
            },
            tracing::debug_span!("execute_head_bucket"),
        )
        .boxed()
    }

    /// Answers the region `input.bucket` is in, for either edge: none for the default region,
    /// as AWS answers for `us-east-1`. The access phase has authorized it.
    ///
    /// # Errors
    ///
    /// `InternalError` when the store is not initialized; otherwise the storage error of the
    /// lookup, `NoSuchBucket` among them.
    pub fn execute_get_bucket_location<'a>(
        &'a self,
        input: gateway_dto::GetBucketLocationInput,
    ) -> BoxFuture<'a, rustfs_s3_types::S3Result<gateway_dto::GetBucketLocationOutput>> {
        tracing::Instrument::instrument(
            async move {
                let Some(store) = self.object_store() else {
                    return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
                };

                store
                    .get_bucket_info(input.bucket.as_str(), &BucketOptions::default())
                    .await
                    .map_err(ApiError::from)?;

                let location_constraint = self
                    .global_region()
                    .filter(|region| region.as_str() != RUSTFS_REGION)
                    .map(|region| gateway_dto::LocationConstraint::custom(region.to_string()));
                Ok(gateway_dto::GetBucketLocationOutput { location_constraint })
            },
            tracing::debug_span!("execute_get_bucket_location"),
        )
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::bucket_usecase::test_support::{owned_envelope, s3_op_total};
    use http::Method;

    #[test]
    fn location_constraint_is_served_accepts_server_and_additional_regions() {
        assert!(location_constraint_is_served("us-east-1", "us-east-1", &[]));
        assert!(!location_constraint_is_served("us-west-2", "us-east-1", &[]));

        let additional: Vec<Region> = ["ap-southeast-2", "us-west-2"]
            .into_iter()
            .map(|region| region.parse().expect("region"))
            .collect();
        assert!(location_constraint_is_served("ap-southeast-2", "us-east-1", &additional));
        assert!(location_constraint_is_served("us-west-2", "us-east-1", &additional));
        assert!(location_constraint_is_served("us-east-1", "us-east-1", &additional));
        assert!(!location_constraint_is_served("eu-west-1", "us-east-1", &additional));
        // whole region names only, never a prefix
        assert!(!location_constraint_is_served("us-west", "us-east-1", &additional));
    }

    /// A CreateBucket input for `bucket` with an optional `LocationConstraint`.
    fn create_input(bucket: &str, location: Option<&str>) -> gateway_dto::CreateBucketInput {
        gateway_dto::CreateBucketInput {
            bucket: rustfs_gateway_types::BucketName::new(bucket).expect("valid bucket name"),
            create_bucket_configuration: location.map(|location| gateway_dto::CreateBucketConfiguration {
                location_constraint: Some(gateway_dto::LocationConstraint::custom(location.to_owned())),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    /// The envelope of a request whose access phase installed `req_info`, or none.
    /// Method PUT, URI `/`, empty headers, and that extension only.
    fn envelope(req_info: Option<ReqInfo>) -> RequestEnvelope {
        match req_info {
            Some(req_info) => {
                let mut extensions = http::Extensions::new();
                extensions.insert(req_info);
                RequestEnvelope::from_parts(
                    crate::app::RequestHead {
                        method: Method::PUT,
                        uri: http::Uri::from_static("/"),
                        headers: http::HeaderMap::new(),
                        credentials: None,
                        region: None,
                        service: None,
                    },
                    extensions,
                )
            }
            None => owned_envelope(Method::PUT),
        }
    }

    #[test]
    fn head_bucket_region_reports_the_default_and_configured_region() {
        assert_eq!(head_bucket_region(None), RUSTFS_REGION);
        let region = Region::new("eu-west-1").expect("valid region");
        assert_eq!(head_bucket_region(Some(region)), "eu-west-1");
    }

    #[test]
    fn create_bucket_exists_response_returns_ok_in_default_region() {
        let output = create_bucket_exists_response(RUSTFS_REGION).expect("recreate in us-east-1 should succeed");
        assert_eq!(output.location, None);
    }

    #[test]
    fn create_bucket_exists_response_returns_owned_by_you_outside_default_region() {
        let err = create_bucket_exists_response("eu-west-1").expect_err("recreate outside us-east-1 should report ownership");
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::BucketAlreadyOwnedByYou);
    }

    #[test]
    fn an_empty_or_absent_location_constraint_is_none() {
        assert_eq!(requested_location_constraint(&create_input("b-location", None)), None);
        assert_eq!(requested_location_constraint(&create_input("b-location", Some(""))), None);
        assert_eq!(
            requested_location_constraint(&create_input("b-location", Some("eu-west-1"))),
            Some("eu-west-1")
        );
    }

    #[tokio::test]
    async fn execute_create_bucket_returns_internal_error_when_store_uninitialized() {
        let usecase = DefaultBucketUsecase::without_context();

        let mut request = rustfs_io_metrics::s3_http_metrics::S3HttpRequestGuard::new("PUT");
        let mut call = Box::pin(usecase.execute_create_bucket(envelope(None), create_input("test-bucket", None)));
        let err = std::future::poll_fn(|cx| request.in_scope(|| call.as_mut().poll(cx)))
            .await
            .expect_err("an uninitialized store must fail");
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
        assert_eq!(
            request.in_scope(rustfs_io_metrics::s3_http_metrics::current_s3_http_operation_name),
            Some("s3:CreateBucket")
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_create_bucket_rejects_managed_names_before_existing_bucket_response() {
        let (request, access, _, _reset) = crate::app::object::managed_request_fixture().await;
        let context = request
            .server_context()
            .expect("server context")
            .installed_app_context()
            .expect("installed context");
        let usecase = DefaultBucketUsecase::with_context(Some(context));
        for bucket in [access.bucket().storage_bucket_id().as_str(), "rustfs-v-unallocated"] {
            let error = usecase
                .execute_create_bucket(envelope(Some(ReqInfo::default())), create_input(bucket, None))
                .await
                .expect_err("ordinary S3 creation must reject the complete managed namespace");
            assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::InvalidBucketName);
        }
    }

    #[test]
    #[serial_test::serial]
    fn execute_create_bucket_on_existing_bucket_does_not_wait_for_bucket_lifecycle_lock() {
        crate::app::gating_test_env::run_large_stack_test("create-existing-bucket", || async {
            let context = crate::app::gating_test_env::shared_gating_ambient().await;
            let store = crate::app::gating_test_env::shared_gating_ecstore().await;
            let bucket = format!("create-existing-{}", uuid::Uuid::new_v4().simple());
            store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("create bucket");

            // Object writes hold this lock shared; an exclusive guard exposes any lifecycle-lock wait.
            let _lifecycle_guard = store
                .lock_bucket_for_recursive_delete(&bucket)
                .await
                .expect("hold the bucket lifecycle lock");
            let usecase = DefaultBucketUsecase::with_context(Some(context));

            // The requester's owner flag must not change the duplicate response:
            // one deployment has a single bucket owner.
            for (requester_is_owner, location, expected_error) in [
                (true, None, None),
                (false, None, None),
                (true, Some("us-east-1"), Some(rustfs_s3_types::S3ErrorCode::InvalidLocationConstraint)),
                (true, Some("ap-south-1"), Some(rustfs_s3_types::S3ErrorCode::InvalidLocationConstraint)),
            ] {
                let req_info = ReqInfo {
                    is_owner: requester_is_owner,
                    ..Default::default()
                };
                let call = usecase.execute_create_bucket(envelope(Some(req_info)), create_input(&bucket, location));
                let result = tokio::time::timeout(Duration::from_secs(2), call)
                    .await
                    .expect("CreateBucket on an existing bucket must not wait for the bucket lifecycle lock");
                match expected_error {
                    Some(code) => assert_eq!(result.expect_err("invalid request must fail").code(), &code),
                    None => {
                        result.expect("recreating a bucket in us-east-1 returns the idempotent success");
                    }
                }
            }

            let call = usecase.execute_create_bucket(envelope(None), create_input(&bucket, None));
            let err = tokio::time::timeout(Duration::from_secs(2), call)
                .await
                .expect("missing request info must fail before storage mutation")
                .expect_err("an existing bucket must not bypass request-info validation");
            assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
        });
    }

    #[test]
    #[serial_test::serial]
    fn execute_create_bucket_creates_missing_bucket() {
        crate::app::gating_test_env::run_large_stack_test("create-missing-bucket", || async {
            let context = crate::app::gating_test_env::shared_gating_ambient().await;
            let store = crate::app::gating_test_env::shared_gating_ecstore().await;
            let bucket = format!("create-missing-{}", uuid::Uuid::new_v4().simple());
            let req_info = ReqInfo {
                is_owner: true,
                ..Default::default()
            };
            let usecase = DefaultBucketUsecase::with_context(Some(context));
            usecase
                .execute_create_bucket(envelope(Some(req_info)), create_input(&bucket, None))
                .await
                .expect("create a missing bucket");
            let info = store
                .get_bucket_info(&bucket, &BucketOptions::default())
                .await
                .expect("the missing-bucket lookup must fall through to real creation");
            assert_eq!(info.name, bucket);
        });
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn conditional_delete_bucket_rechecks_incarnation_after_same_name_recreation() {
        use crate::app::object::ManagedEncryption;
        use crate::app::storage_api::context::{AuthorizationRequest as _, BucketConfigMutationSnapshot};

        let (request, _access, store, _reset) =
            crate::app::object::managed_request_fixture_with_encryption(ManagedEncryption::Unencrypted).await;
        let context = request.server_context().unwrap().installed_app_context().unwrap();
        let usecase = DefaultBucketUsecase::with_context(Some(context));
        let name = format!("delete-cas-{}", uuid::Uuid::new_v4().simple());
        store.make_bucket(&name, &MakeBucketOptions::default()).await.unwrap();
        let old = store.bucket_incarnation_id_from_disk(&name).await.unwrap();
        let mut auth = request.fork_for_authorization();
        auth.install_bucket_config_mutation(BucketConfigMutationSnapshot {
            bucket: name.clone(),
            incarnation_id: old,
        });
        store.delete_bucket(&name, &DeleteBucketOptions::default()).await.unwrap();
        store.make_bucket(&name, &MakeBucketOptions::default()).await.unwrap();
        let current = store.bucket_incarnation_id_from_disk(&name).await.unwrap();
        assert_ne!(old, current);
        let input = gateway_dto::DeleteBucketInput {
            bucket: rustfs_gateway_types::BucketName::new(name.as_str()).unwrap(),
            ..Default::default()
        };
        let err = usecase.execute_delete_bucket(auth, input).await.unwrap_err();
        assert_eq!(err.code(), &S3ErrorCode::PreconditionFailed);
        assert_eq!(store.find_live_bucket_incarnation_id_from_disk(&name).await.unwrap(), Some(current));
        store.delete_bucket(&name, &DeleteBucketOptions::default()).await.unwrap();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_create_bucket_refuses_engine_binding_for_non_root_callers() {
        let _ = crate::bucket_engine::EngineRegistry::global()
            .register_engine(std::sync::Arc::new(crate::bucket_engine::memory::MemoryEngine::new()));
        for (header_value, lock_enabled) in [
            (crate::bucket_engine::memory::MEMORY_ENGINE, false),
            (crate::bucket_engine::memory::MEMORY_ENGINE, true),
            ("not-registered", false),
        ] {
            let mut headers = http::HeaderMap::new();
            headers.insert(
                rustfs_bucket_engine::CREATE_BUCKET_ENGINE_HEADER,
                http::HeaderValue::from_static(header_value),
            );
            let mut extensions = http::Extensions::new();
            extensions.insert(ReqInfo {
                is_owner: false,
                ..Default::default()
            });
            let request = RequestEnvelope::from_parts(
                crate::app::RequestHead {
                    method: Method::PUT,
                    uri: http::Uri::from_static("/"),
                    headers,
                    credentials: None,
                    region: None,
                    service: None,
                },
                extensions,
            );
            let mut input = create_input("engine-binding-denied", None);
            input.object_lock_enabled_for_bucket = lock_enabled.then_some(true);
            let error = DefaultBucketUsecase::without_context()
                .execute_create_bucket(request, input)
                .await
                .expect_err("a non-root caller must not probe or bind a bucket engine");
            assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied);
        }

        // The explicit "object" spelling requests no binding and must not be
        // rejected at the root-only engine gate.
        let mut headers = http::HeaderMap::new();
        headers.insert(
            rustfs_bucket_engine::CREATE_BUCKET_ENGINE_HEADER,
            http::HeaderValue::from_static(rustfs_bucket_engine::OBJECT_ENGINE),
        );
        let mut extensions = http::Extensions::new();
        extensions.insert(ReqInfo {
            is_owner: false,
            ..Default::default()
        });
        let request = RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: Method::PUT,
                uri: http::Uri::from_static("/"),
                headers,
                credentials: None,
                region: None,
                service: None,
            },
            extensions,
        );
        let error = DefaultBucketUsecase::without_context()
            .execute_create_bucket(request, create_input("engine-object-spelling", None))
            .await
            .expect_err("without a store the request still fails after the engine gate");
        assert_ne!(
            error.code(),
            &rustfs_s3_types::S3ErrorCode::AccessDenied,
            "the object engine spelling must not be treated as a non-object binding"
        );
    }

    #[tokio::test]
    async fn execute_delete_bucket_returns_internal_error_when_store_uninitialized() {
        let input = gateway_dto::DeleteBucketInput {
            bucket: rustfs_gateway_types::BucketName::new("test-bucket").expect("valid bucket name"),
            ..Default::default()
        };
        let usecase = DefaultBucketUsecase::without_context();

        let mut request = rustfs_io_metrics::s3_http_metrics::S3HttpRequestGuard::new("DELETE");
        let mut call = Box::pin(usecase.execute_delete_bucket(envelope(None), input));
        let err = std::future::poll_fn(|cx| request.in_scope(|| call.as_mut().poll(cx)))
            .await
            .expect_err("an uninitialized store must fail");
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
        assert_eq!(
            request.in_scope(rustfs_io_metrics::s3_http_metrics::current_s3_http_operation_name),
            Some("s3:DeleteBucket")
        );
    }

    #[tokio::test]
    async fn execute_head_bucket_returns_internal_error_when_store_uninitialized() {
        let input = gateway_dto::HeadBucketInput {
            bucket: rustfs_gateway_types::BucketName::new("test-bucket").expect("valid bucket name"),
            ..Default::default()
        };
        let usecase = DefaultBucketUsecase::without_context();
        let before = s3_op_total(S3Operation::HeadBucket);

        let err = usecase.execute_head_bucket(input).await.unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
        // Each edge counts the operation once, before it calls the use case.
        assert_eq!(s3_op_total(S3Operation::HeadBucket), before);
    }

    #[tokio::test]
    async fn execute_get_bucket_location_returns_internal_error_when_store_uninitialized() {
        let input = gateway_dto::GetBucketLocationInput {
            bucket: rustfs_gateway_types::BucketName::new("test-bucket").expect("valid bucket name"),
            ..Default::default()
        };
        let usecase = DefaultBucketUsecase::without_context();

        let err = usecase.execute_get_bucket_location(input).await.unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
    }
}
