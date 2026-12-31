// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Use the durable manual-transition worker and its existing lease-fenced
//! journal. A request claim is separate so older workers can read the job.

use super::reads_v5::job_view;
use super::*;
use crate::admin::auth::{
    AdminResourceScope, authenticate_envelope_credentials_with_context,
    authorize_authenticated_admin_envelope_with_context_and_scope,
};
use crate::admin::handlers::admin_v5::{
    etag_mismatch, local_methods, read_json_body_with_validated_query, read_limited_json_body, supports_revisioned_writes,
    valid_etag,
};
use crate::admin::handlers::bucket_settings_v5::present_value;
use crate::admin::handlers::operation_claims_v5::{MAX_RECORD_BYTES, credential_digest, write_operation_record};
use crate::admin::handlers::pagination_v5::parse_query;
use crate::admin::handlers::upload_v5::{request_id, request_id_reused};
use crate::admin::runtime_sources::app_context_from_envelope;
use crate::admin::storage_api::bucket::{metadata_sys::BucketSettingsSnapshot, utils::check_valid_bucket_name_strict};
use crate::storage::storage_api::{StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com};
use rustfs_s3_types::s3_error;

const BODY_LIMIT: usize = 16 * 1024;

pub(in crate::admin::handlers) struct CreateTransitionJobV5Handler;
pub(in crate::admin::handlers) struct CancelTransitionJobV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CreateQuery {
    request_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Create {
    bucket: String,
    #[serde(default)]
    prefix: String,
    #[serde(default, deserialize_with = "present_value")]
    tier: Option<String>,
    mode: String,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    max_objects: Option<u64>,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    max_duration_seconds: Option<u64>,
    #[serde(default)]
    dry_run: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Cancel {
    etag: String,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn conflict() -> S3Error {
    let mut error = s3_error!(OperationAborted, "manual transition already in progress");
    error.set_status_code(StatusCode::CONFLICT);
    error
}

impl Create {
    async fn read(req: &mut AdminRequest) -> S3Result<(Self, Option<Uuid>)> {
        let query: CreateQuery = parse_query(req.uri().query())?;
        let id = request_id(query.request_id.as_deref())?;
        let input: Self = read_json_body_with_validated_query(req, BODY_LIMIT).await?;
        input.validate()?;
        Ok((input, id))
    }

    fn validate(&self) -> S3Result<()> {
        check_valid_bucket_name_strict(&self.bucket).map_err(|_| s3_error!(InvalidArgument))?;
        // A legacy enqueue-only submission has no durable identity to cancel.
        if self.mode != "ASYNC"
            || self
                .max_objects
                .is_some_and(|max| !(1..=MAX_MANUAL_TRANSITION_OBJECTS).contains(&max))
            || self
                .max_duration_seconds
                .is_some_and(|seconds| !(1..=MAX_MANUAL_TRANSITION_DURATION_SECONDS).contains(&seconds))
            || is_reserved_or_invalid_bucket(&self.bucket, false)
            || self.prefix.len() > 1024
            || !is_valid_object_prefix(&self.prefix)
            || self.tier.as_deref().is_some_and(|tier| {
                tier.is_empty() || tier.trim() != tier || tier.contains('/') || tier.chars().any(char::is_control)
            })
        {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(())
    }

    async fn scope(&self, req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<Uuid> {
        let snapshot = BucketSettingsSnapshot::read(store.clone(), &self.bucket)
            .await
            .map_err(|_| unavailable())?;
        let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
        if row.engine_config().is_some() {
            return Err(s3_error!(AccessDenied));
        }
        if row.bucket_incarnation_id.is_nil() {
            return Err(unavailable());
        }
        if let Some(tier) = &self.tier {
            let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
            let handle = app.tier_config().handle();
            if !handle.read().await.list_tiers().iter().any(|config| &config.name == tier) {
                return Err(s3_error!(NoSuchKey));
            }
        }
        Ok(row.bucket_incarnation_id)
    }

    fn options(&self, job: Uuid) -> ManualTransitionRunOptions {
        ManualTransitionRunOptions {
            prefix: self.prefix.clone(),
            tier: self.tier.clone(),
            dry_run: self.dry_run,
            max_objects: Some(self.max_objects.unwrap_or(DEFAULT_MANUAL_TRANSITION_MAX_OBJECTS)),
            max_duration: self.max_duration_seconds.map(std::time::Duration::from_secs),
            job_id: Some(job),
            ..Default::default()
        }
    }
}

pub(super) struct TierAccess {
    cred: Credentials,
    owner: bool,
}

impl TierAccess {
    // The resource can live in the body or a sealed observation. Authenticate
    // before decoding it, then evaluate the action against that exact target.
    pub(super) async fn authenticate(req: &AdminRequest) -> S3Result<Self> {
        let input = req
            .credentials()
            .ok_or_else(|| s3_error!(InvalidRequest, "authentication required"))?;
        let (cred, owner) = authenticate_envelope_credentials_with_context(input, req.envelope()).await?;
        Ok(Self { cred, owner })
    }

    pub(super) async fn authorize(&self, req: &AdminRequest, action: AdminAction, scope: AdminResourceScope<'_>) -> S3Result<()> {
        authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            &self.cred,
            self.owner,
            vec![Action::AdminAction(action)],
            scope,
        )
        .await
    }

    pub(super) fn digest(&self) -> [u8; 32] {
        credential_digest(&self.cred)
    }

    pub(super) async fn job(&self, req: &AdminRequest, store: &Arc<ECStore>, id: Uuid) -> S3Result<ManualTransitionJobRecord> {
        let record = job_record(store, id).await?;
        self.authorize(
            req,
            AdminAction::SetTierAction,
            AdminResourceScope::bucket_object(&record.bucket, &record.prefix),
        )
        .await?;
        Ok(record)
    }
}

async fn job_record(store: &Arc<ECStore>, job: Uuid) -> S3Result<ManualTransitionJobRecord> {
    load_manual_transition_job_record(store.clone(), job).await.map_err(|err| {
        if err == StorageError::ConfigNotFound {
            s3_error!(NoSuchKey)
        } else {
            unavailable()
        }
    })
}

fn cancellable(deployment: Uuid, record: &ManualTransitionJobRecord, expected: &str) -> S3Result<()> {
    if record.is_terminal()
        || record.cancel_requested
        || manual_transition_job_lease_expired(record)
        || job_view(deployment, record, false)?["etag"] != expected
    {
        return Err(etag_mismatch());
    }
    Ok(())
}

async fn cancel(
    store: &Arc<ECStore>,
    current: &ManualTransitionJobRecord,
    expected: &str,
) -> S3Result<ManualTransitionJobRecord> {
    let job = current.job_id;
    cancellable(store.id, current, expected)?;
    let mut checked = Ok(());
    let record = update_manual_transition_job_record(store.clone(), job, Some(current.lease_id), |record| {
        // The journal retries after a concurrent progress update. Re-evaluate
        // the generation on every attempt, including when the worker finished.
        checked = if record.bucket == current.bucket && record.prefix == current.prefix {
            cancellable(store.id, record, expected)
        } else {
            Err(etag_mismatch())
        };
        if checked.is_err() {
            return false;
        }
        record.mark_cancel_requested();
        true
    })
    .await
    .map_err(|err| {
        if err == StorageError::PreconditionFailed {
            etag_mismatch()
        } else {
            unavailable()
        }
    })?;
    checked?;
    if let Some(token) = active_manual_transition_cancel_token(job) {
        token.cancel();
    }
    Ok(record)
}

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Admitted,
    Accepted,
    Conflict,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Claim {
    version: u8,
    digest: [u8; 32],
    job: Uuid,
    phase: Phase,
}

fn digest(input: &impl Serialize) -> S3Result<[u8; 32]> {
    Ok(Sha256::digest(serde_json::to_vec(input).map_err(|_| unavailable())?).into())
}

impl Claim {
    fn path(deployment: Uuid, caller: &[u8; 32], id: Uuid) -> String {
        format!("admin-v5/transition-jobs/{deployment}/{}/{id}.json", faster_hex::hex_string(caller))
    }

    fn check(&self, digest: [u8; 32]) -> S3Result<()> {
        if self.version != 1 || self.job.is_nil() {
            return Err(unavailable());
        }
        if self.digest != digest {
            return Err(request_id_reused());
        }
        Ok(())
    }

    async fn read(store: &Arc<ECStore>, path: &str) -> S3Result<(Self, String)> {
        let (bytes, info) = com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            path,
            &StorageObjectOptions::default(),
            MAX_RECORD_BYTES,
        )
        .await
        .map_err(|_| unavailable())?;
        let saved = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
        let revision = info.etag.filter(|v| !v.is_empty()).ok_or_else(unavailable)?;
        Ok((saved, revision))
    }
}

enum Mutation {
    Create(Create, Uuid),
    Cancel(Box<ManualTransitionJobRecord>, String),
}

impl Mutation {
    fn binding(&self) -> S3Result<[u8; 32]> {
        match self {
            Self::Create(input, incarnation) => digest(&("create", input, incarnation)),
            Self::Cancel(record, tag) => digest(&("cancel", record.job_id, tag)),
        }
    }

    fn job(&self) -> Uuid {
        match self {
            Self::Create(..) => Uuid::new_v4(),
            Self::Cancel(record, _) => record.job_id,
        }
    }

    async fn apply(&self, store: &Arc<ECStore>, job: Uuid) -> S3Result<ManualTransitionJobRecord> {
        match self {
            Self::Create(input, _) => {
                match start_manual_transition_job(store.clone(), input.bucket.clone(), input.options(job)).await {
                    Ok(StartManualTransitionJobResult::Started(record)) => Ok(*record),
                    Ok(StartManualTransitionJobResult::Conflict(_)) => Err(conflict()),
                    Err(_) => Err(unavailable()),
                }
            }
            Self::Cancel(current, expected) => cancel(store, current, expected).await,
        }
    }

    async fn run(&self, store: &Arc<ECStore>, caller: &[u8; 32], id: Option<Uuid>) -> S3Result<ManualTransitionJobRecord> {
        let job = self.job();
        let Some(id) = id else {
            return self.apply(store, job).await;
        };
        let path = Claim::path(store.id, caller, id);
        let mut claim = Claim {
            version: 1,
            digest: self.binding()?,
            job,
            phase: Phase::Admitted,
        };
        let create = HTTPPreconditions {
            if_none_match: Some("*".into()),
            ..Default::default()
        };
        let owner = match write_operation_record(store.clone(), &path, &claim, create).await {
            Ok(()) => true,
            Err(StorageError::PreconditionFailed) => false,
            Err(_) => return Err(unavailable()),
        };
        let (saved, revision) = Claim::read(store, &path).await?;
        saved.check(claim.digest)?;
        if !owner {
            // A timeout after admission cannot prove that the worker did not
            // start. Never submit another job, even after a process restart.
            return match saved.phase {
                Phase::Accepted => {
                    let record = job_record(store, saved.job).await?;
                    let matches = match self {
                        Self::Create(input, _) => record.bucket == input.bucket && record.prefix == input.prefix,
                        Self::Cancel(current, _) => {
                            record.job_id == current.job_id && record.bucket == current.bucket && record.prefix == current.prefix
                        }
                    };
                    if !matches {
                        return Err(unavailable());
                    }
                    Ok(record)
                }
                Phase::Admitted => Err(unavailable()),
                Phase::Conflict => Err(match self {
                    Self::Create(..) => conflict(),
                    Self::Cancel(..) => etag_mismatch(),
                }),
            };
        }
        if saved.job != job || saved.phase != Phase::Admitted {
            return Err(unavailable());
        }
        let result = self.apply(store, job).await;
        claim.phase = match &result {
            Ok(_) => Phase::Accepted,
            Err(error) if error.status_code() == Some(StatusCode::CONFLICT) => Phase::Conflict,
            Err(_) => return result,
        };
        let replace = HTTPPreconditions {
            if_match: Some(revision),
            ..Default::default()
        };
        write_operation_record(store.clone(), &path, &claim, replace)
            .await
            .map_err(|_| unavailable())?;
        result
    }
}

fn store_for(req: &AdminRequest, method: &str) -> S3Result<Arc<ECStore>> {
    let store = object_store_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    let disabled = req.disabled_v5_methods.as_deref().unwrap_or_default();
    if !supports_revisioned_writes(&store) || !local_methods(disabled).contains(&method) {
        return Err(unavailable());
    }
    Ok(store)
}

fn response(store: &ECStore, record: ManualTransitionJobRecord, create: bool) -> S3Result<AdminResponse> {
    let status = if create && !record.is_terminal() {
        StatusCode::ACCEPTED
    } else {
        StatusCode::OK
    };
    let lost_lease = !record.is_terminal()
        && manual_transition_job_lease_expired(&record)
        && active_manual_transition_cancel_token(record.job_id).is_none();
    owned_json_response(status, &job_view(store.id, &record, lost_lease)?)
}

#[async_trait::async_trait]
impl Operation for CreateTransitionJobV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let access = TierAccess::authenticate(&req).await?;
        let parsed = Create::read(&mut req).await;
        let scope = match &parsed {
            Ok((input, _)) => AdminResourceScope::bucket_object(&input.bucket, &input.prefix),
            Err(_) => AdminResourceScope::bucket_object("", ""),
        };
        access.authorize(&req, AdminAction::SetTierAction, scope).await?;
        let (input, id) = parsed?;
        let store = store_for(&req, "CreateTransitionJob")?;
        let incarnation = input.scope(&req, &store).await?;
        let record = Mutation::Create(input, incarnation).run(&store, &access.digest(), id).await?;
        response(&store, record, true)
    }
}

#[async_trait::async_trait]
impl Operation for CancelTransitionJobV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let access = TierAccess::authenticate(&req).await?;
        access
            .authorize(&req, AdminAction::SetTierAction, AdminResourceScope::bucket_object("", ""))
            .await?;
        let raw = params.get("job").ok_or_else(|| s3_error!(InvalidArgument))?;
        let job = Uuid::try_parse(raw)
            .ok()
            .filter(|id| !id.is_nil() && id.to_string() == raw)
            .ok_or_else(|| s3_error!(InvalidArgument))?;
        let input: Cancel = read_limited_json_body(&mut req, BODY_LIMIT).await?;
        if !valid_etag(&input.etag) {
            return Err(s3_error!(InvalidArgument));
        }
        let id = request_id(input.request_id.as_deref())?;
        let store = store_for(&req, "CancelTransitionJob")?;
        // Check the durable scope before claiming an ID, including on replay.
        let current = access.job(&req, &store, job).await?;
        let record = Mutation::Cancel(Box::new(current), input.etag)
            .run(&store, &access.digest(), id)
            .await?;
        response(&store, record, false)
    }
}

#[cfg(test)]
mod authorization;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use crate::storage::storage_api::ecstore_bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
    use proptest::prelude::*;
    use serde_json::json;

    fn create() -> Create {
        serde_json::from_value(json!({"bucket":"transition-test","mode":"ASYNC","prefix":"中文+A%2F: v1/","dryRun":true}))
            .unwrap()
    }

    fn record() -> ManualTransitionJobRecord {
        ManualTransitionJobRecord::new(Uuid::new_v4(), "transition-test", &ManualTransitionRunOptions::default(), "owner")
    }

    fn tag(deployment: Uuid, record: &ManualTransitionJobRecord) -> String {
        job_view(deployment, record, false).unwrap()["etag"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    #[test]
    fn duration_is_enforced_by_the_worker_and_part_of_the_input() {
        let mut input = create();
        let original = serde_json::to_value(&input).unwrap();
        assert!(original.get("maxDurationSeconds").is_none());
        for seconds in [1, MAX_MANUAL_TRANSITION_DURATION_SECONDS] {
            input.max_duration_seconds = Some(seconds);
            input.validate().unwrap();
            assert_eq!(input.options(Uuid::new_v4()).max_duration, Some(std::time::Duration::from_secs(seconds)));
            assert_ne!(serde_json::to_value(&input).unwrap(), original);
        }
        for seconds in [0, MAX_MANUAL_TRANSITION_DURATION_SECONDS + 1] {
            input.max_duration_seconds = Some(seconds);
            assert!(input.validate().is_err());
        }
    }

    #[test]
    fn only_durable_mode_accepts_the_exact_scope_and_job_id() {
        let input = create();
        input.validate().unwrap();
        let job = Uuid::new_v4();
        let options = input.options(job);
        assert_eq!(options.job_id, Some(job));
        assert_eq!(options.prefix, input.prefix);
        assert_eq!(options.max_objects, Some(DEFAULT_MANUAL_TRANSITION_MAX_OBJECTS));
        assert!(options.dry_run);
        for max in [1, 1000, MAX_MANUAL_TRANSITION_OBJECTS] {
            let value = json!({"bucket":"transition-test","mode":"ASYNC","maxObjects":max});
            let bounded: Create = serde_json::from_value(value).unwrap();
            bounded.validate().unwrap();
            assert_eq!(bounded.options(job).max_objects, Some(max));
        }
        for extra in [
            json!({"maxObjects":null}),
            json!({"maxObjects":0}),
            json!({"maxObjects":MAX_MANUAL_TRANSITION_OBJECTS+1}),
            json!({"maxObjects":"1000"}),
            json!({"prefix":"../"}),
            json!({"prefix":"a//b"}),
            json!({"prefix":"字".repeat(342)}),
            json!({"tier":""}),
            json!({"tier":" cold"}),
            json!({"tier":null}),
            json!({"tier":"a/b"}),
            json!({"bucket":"BAD"}),
            json!({"mode":"ENQUEUE_ONLY"}),
            json!({"mode":"async"}),
            json!({"mode":{"ASYNC":null}}),
            json!({"requestId":job}),
            json!({"dryRun":null}),
        ] {
            let mut value = json!({"bucket":"transition-test","mode":"ASYNC"});
            value.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
            assert!(!serde_json::from_value::<Create>(value).is_ok_and(|v| v.validate().is_ok()));
        }
        assert!(serde_json::from_str::<Cancel>(r#"{"etag":"one","etag":"two"}"#).is_err());
        assert!(serde_json::from_value::<Cancel>(json!({"etag":"one","requestId":null})).is_err());
        for query in ["requestId=a&requestId=b", "dryRun=true", "requestId=%ZZ"] {
            assert!(parse_query::<CreateQuery>(Some(query)).is_err());
        }
    }

    #[test]
    fn cancellation_tracks_the_job_and_lease_not_scan_progress() {
        let deployment = Uuid::new_v4();
        let mut live = record();
        let expected = tag(deployment, &live);
        live.report.transition_completed += 1;
        cancellable(deployment, &live, &expected).unwrap();
        assert!(cancellable(deployment, &record(), &expected).is_err());
        assert!(cancellable(Uuid::new_v4(), &live, &expected).is_err());
        live.claim_recovery_lease("new-owner", ManualTransitionQueueSnapshot::default());
        assert!(cancellable(deployment, &live, &expected).is_err());
        let new_tag = tag(deployment, &live);
        cancellable(deployment, &live, &new_tag).unwrap();
        live.abandon_recovery_lease(live.lease_id);
        assert!(cancellable(deployment, &live, &new_tag).is_err());
        live.state = ManualTransitionJobState::Completed;
        assert!(cancellable(deployment, &live, &tag(deployment, &live)).is_err());
    }

    #[test]
    fn claims_bind_principal_deployment_incarnation_and_exact_input() {
        let generation = Uuid::new_v4();
        let id = Uuid::new_v4();
        let path = Claim::path(generation, &[1; 32], id);
        assert_ne!(path, Claim::path(generation, &[2; 32], id));
        assert_ne!(path, Claim::path(id, &[1; 32], id));
        let input = Mutation::Create(create(), generation);
        let claim = Claim {
            version: 1,
            digest: input.binding().unwrap(),
            job: id,
            phase: Phase::Accepted,
        };
        claim
            .check(Mutation::Create(create(), generation).binding().unwrap())
            .unwrap();
        let mut changed = create();
        changed.dry_run = false;
        let mut bounded = create();
        bounded.max_objects = Some(1000);
        for other in [
            Mutation::Create(bounded, generation),
            Mutation::Create(changed, generation),
            Mutation::Create(create(), id),
            Mutation::Cancel(Box::new(record()), "other".into()),
        ] {
            assert_eq!(claim.check(other.binding().unwrap()).unwrap_err().code().as_str(), "RequestIdReused");
        }
    }

    #[tokio::test]
    async fn durable_cancellation_stops_only_the_claimed_job_and_replays_once() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let first = record();
        let second = record();
        for job in [&first, &second] {
            save_manual_transition_job_record(store.clone(), job).await.unwrap();
        }
        let a = CancellationToken::new();
        let b = CancellationToken::new();
        insert_active_manual_transition_job(first.job_id, a.clone());
        insert_active_manual_transition_job(second.job_id, b.clone());
        let mut changed = first.clone();
        changed.prefix = "other/".into();
        let stale = Mutation::Cancel(Box::new(changed), tag(store.id, &first));
        let denied = stale.run(&store, &[9; 32], None).await.unwrap_err();
        assert_eq!(denied.code().as_str(), "EtagMismatch");
        assert!(!a.is_cancelled());
        assert!(!job_record(&store, first.job_id).await.unwrap().cancel_requested);
        let request = Mutation::Cancel(Box::new(first.clone()), tag(store.id, &first));
        let id = Some(Uuid::new_v4());
        let claim = request.run(&store, &[9; 32], id).await.unwrap();
        assert!(claim.cancel_requested && a.is_cancelled());
        assert!(!b.is_cancelled());
        assert!(!job_record(&store, second.job_id).await.unwrap().cancel_requested);
        let replay = request.run(&store, &[9; 32], id).await.unwrap();
        assert_eq!(claim, replay);
        assert_eq!(
            stale.run(&store, &[9; 32], id).await.unwrap_err().code(),
            &S3ErrorCode::ServiceUnavailable
        );
        let second_request = Mutation::Cancel(Box::new(second.clone()), tag(store.id, &second));
        assert_eq!(
            second_request.run(&store, &[9; 32], id).await.unwrap_err().code().as_str(),
            "RequestIdReused"
        );
        assert!(request.run(&store, &[7; 32], id).await.is_err());
        assert!(!b.is_cancelled());
        remove_active_manual_transition_job(first.job_id);
        remove_active_manual_transition_job(second.job_id);
    }

    #[tokio::test]
    async fn both_mutations_require_credentials_before_reading_parameters() {
        let unsigned = || {
            TestRequest::new(Method::POST, "/rustfs/admin/v5/transitionJobs")
                .body(Body::empty())
                .build()
        };
        let create = CreateTransitionJobV5Handler
            .call(unsigned(), Params::new())
            .await
            .unwrap_err();
        let cancel = CancelTransitionJobV5Handler
            .call(unsigned(), Params::new())
            .await
            .unwrap_err();
        assert_eq!(create.code(), cancel.code());
        assert!(matches!(create.code(), S3ErrorCode::AccessDenied | S3ErrorCode::InvalidRequest));
    }

    #[test]
    fn store_for_allows_multinode_and_mixed_version_while_enforcing_local_guards() {
        crate::app::gating_test_env::run_large_stack_test("transition-v5-store-for", || async {
            use crate::admin::handlers::admin_v5::{deployment_methods, single_node_deployment};
            use crate::admin::runtime_sources::{AppContext, ServerContextSlot};

            let (_dir, _paths, store, instance_ctx) =
                crate::app::gating_test_env::isolated_multi_pool_ecstore_with_context().await;
            let mut pools = (*store.instance_endpoint_snapshot().expect("endpoint snapshot")).clone();
            pools.0[1].endpoints.as_mut()[0].is_local = false;
            instance_ctx.replace_endpoints(pools);
            assert!(!single_node_deployment(&store));
            assert!(supports_revisioned_writes(&store));

            let iam = rustfs_iam::build_iam_sys(store.clone()).await.unwrap();
            let app = Arc::new(AppContext::with_default_interfaces(
                store.clone(),
                iam,
                Arc::new(rustfs_kms::KmsServiceManager::new()),
            ));
            let slot = ServerContextSlot::new();
            assert!(slot.install(app));

            let make_req = |disabled: &[&str]| {
                let mut req = TestRequest::new(Method::POST, "/rustfs/admin/v5/transitionJobs")
                    .extension(slot.clone())
                    .build();
                if !disabled.is_empty() {
                    req.disabled_v5_methods = Some(disabled.iter().map(|m| (*m).to_owned()).collect());
                }
                req
            };

            let req = make_req(&[]);
            assert!(
                deployment_methods(&req, &store).await.is_empty(),
                "multi-node without peer capability convergence simulates a mixed-version cluster"
            );
            assert!(store_for(&req, "CreateTransitionJob").is_ok());
            assert!(store_for(&req, "CancelTransitionJob").is_ok());

            let no_read = make_req(&["GetTransitionJob"]);
            assert_eq!(
                store_for(&no_read, "CreateTransitionJob").unwrap_err().code(),
                &S3ErrorCode::ServiceUnavailable
            );
            assert_eq!(
                store_for(&no_read, "CancelTransitionJob").unwrap_err().code(),
                &S3ErrorCode::ServiceUnavailable
            );

            let no_create = make_req(&["CreateTransitionJob"]);
            assert_eq!(
                store_for(&no_create, "CreateTransitionJob").unwrap_err().code(),
                &S3ErrorCode::ServiceUnavailable
            );
            assert!(store_for(&no_create, "CancelTransitionJob").is_ok());

            let no_cancel = make_req(&["CancelTransitionJob"]);
            assert!(store_for(&no_cancel, "CreateTransitionJob").is_ok());
            assert_eq!(
                store_for(&no_cancel, "CancelTransitionJob").unwrap_err().code(),
                &S3ErrorCode::ServiceUnavailable
            );

            let (_unready_dirs, unready_store) = isolated_store_over_temp_disks().await;
            assert!(!supports_revisioned_writes(&unready_store));
            let unready_iam = rustfs_iam::build_iam_sys(unready_store.clone()).await.unwrap();
            let unready_app = Arc::new(AppContext::with_default_interfaces(
                unready_store,
                unready_iam,
                Arc::new(rustfs_kms::KmsServiceManager::new()),
            ));
            let unready_slot = ServerContextSlot::new();
            assert!(unready_slot.install(unready_app));
            let unready_req = TestRequest::new(Method::POST, "/rustfs/admin/v5/transitionJobs")
                .extension(unready_slot)
                .build();
            assert_eq!(
                store_for(&unready_req, "CreateTransitionJob").unwrap_err().code(),
                &S3ErrorCode::ServiceUnavailable
            );
            assert_eq!(
                store_for(&unready_req, "CancelTransitionJob").unwrap_err().code(),
                &S3ErrorCode::ServiceUnavailable
            );
        });
    }

    proptest! {
        #[test]
        fn arbitrary_prefixes_never_expand_scope(prefix in ".{0,200}", malformed in prop::collection::vec(any::<u8>(),0..96)) {
            let mut input = create();
            input.prefix.clone_from(&prefix);
            if input.validate().is_ok() {
                prop_assert_eq!(input.options(Uuid::new_v4()).prefix, prefix);
            }
            prop_assert!(serde_json::from_slice::<Claim>(&malformed).is_err());
        }
    }
}
