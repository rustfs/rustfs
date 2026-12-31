// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::operation_claims_v5::{
    read_bounded_operation_record, record_write_preconditions, write_bounded_operation_record,
};
use rustfs_s3_types::s3_error;

const MAX_RECORD: usize = 24 * 1024;

fn admission_error(code: &'static str, status: StatusCode) -> S3Error {
    let mut error = S3Error::with_message(rustfs_s3_types::S3ErrorCode::Custom(code.into()), "Heal admission refused.");
    error.set_status_code(status);
    error
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Key {
    deployment: Uuid,
    id: Uuid,
    cancel: bool,
}

impl Key {
    pub(super) fn new(access: &Access, method: &str, request: Option<Uuid>) -> Self {
        Self::derive(access.store.id, method, access.caller(), request.unwrap_or_else(Uuid::new_v4))
    }

    pub(super) fn derive(deployment: Uuid, method: &str, caller: [u8; 32], request: Uuid) -> Self {
        let mut hash = Sha256::new();
        hash.update(b"rustfs.admin.v5.heal.claim.v1\0");
        hash.update(deployment.as_bytes());
        hash.update(method.as_bytes());
        hash.update(caller);
        hash.update(request.as_bytes());
        let mut seed = [0; 16];
        seed.copy_from_slice(&hash.finalize()[..16]);
        Self {
            deployment,
            id: uuid::Builder::from_random_bytes(seed).into_uuid(),
            cancel: method == CANCEL,
        }
    }

    fn path(self) -> String {
        let method = if self.cancel { CANCEL } else { CREATE };
        format!("admin-v5/heal-jobs/{}/{method}/{}.json", self.deployment, self.id)
    }

    pub(super) fn lock(self) -> String {
        format!("{}:attempt", self.path())
    }

    pub(super) async fn read(self, store: &Arc<ECStore>) -> S3Result<Option<(Claim, String)>> {
        read_bounded_operation_record(store, &self.path(), MAX_RECORD, unavailable, |claim: &Claim| claim.validate(self)).await
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Job {
    key: Key,
    epoch: u64,
    pub(super) token: Uuid,
    bucket: String,
    prefix: String,
}

impl Job {
    pub(super) fn new(key: Key, input: &HealInitParams, epoch: u64) -> Self {
        Self {
            key,
            epoch,
            token: Uuid::new_v4(),
            bucket: input.bucket.clone(),
            prefix: input.obj_prefix.clone(),
        }
    }

    pub(super) async fn read(store: &Arc<ECStore>, id: Uuid) -> S3Result<Self> {
        let key = Key {
            deployment: store.id,
            id,
            cancel: false,
        };
        let (claim, _) = key.read(store).await?.ok_or_else(|| s3_error!(NoSuchKey))?;
        if !matches!(claim.state, Disposition::Pending | Disposition::Accepted) {
            return Err(s3_error!(NoSuchKey));
        }
        claim.job.ok_or_else(unavailable)
    }

    pub(super) fn route(&self, app: &AppContext) -> S3Result<PreparedHealControlRoute> {
        let route = prepare_heal_control_route(app)?;
        if route.coordinator_epoch != self.epoch || app.object_store().id != self.key.deployment {
            return Err(s3_error!(PreconditionFailed));
        }
        Ok(route)
    }

    pub(super) fn scope(&self) -> AdminResourceScope<'_> {
        AdminResourceScope::bucket_object(&self.bucket, &self.prefix)
    }

    pub(super) fn covers(&self, bucket: &str, object: &str) -> bool {
        self.bucket == bucket && object.starts_with(&self.prefix)
    }

    pub(super) fn path(&self) -> String {
        encode_heal_control_path(&self.bucket, &self.prefix)
    }

    pub(super) fn etag(&self) -> S3Result<String> {
        Ok(format!("\"{}\"", faster_hex::hex_string(&digest(self)?)))
    }

    pub(super) fn verify(&self, etag: &str) -> S3Result<()> {
        if self.etag()? != etag {
            return Err(etag_mismatch());
        }
        Ok(())
    }

    pub(super) fn accepted(&self) -> S3Result<Value> {
        let mut view = json!({"name": format!("healJobs/{}",self.key.id), "etag":self.etag()?, "progress":{"state":"ACCEPTED"}});
        // A merged admission can refer to an existing task. Correlate it with
        // the coordinator log without returning the internal control token.
        view["taskIdDigest"] = json!(faster_hex::hex_string(&Sha256::digest(self.token.to_string().as_bytes())));
        if !self.bucket.is_empty() {
            view["bucket"] = json!(self.bucket);
        }
        if !self.prefix.is_empty() {
            view["prefix"] = json!(self.prefix);
        }
        Ok(view)
    }
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Disposition {
    Pending,
    Accepted,
    Busy,
    Rejected,
    // Older Busy and Rejected records lack a specific scheduler decision.
    // Never infer one from a retry or from the current queue depth.
    QueueFull,
    OverlappingPaths,
    AlreadyRunning,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Claim {
    version: u8,
    key: Key,
    owner: [u8; 32],
    binding: [u8; 32],
    pub(super) state: Disposition,
    job: Option<Job>,
}

impl Claim {
    pub(super) fn new(key: Key, owner: [u8; 32], binding: [u8; 32], job: Option<Job>) -> Self {
        Self {
            version: 1,
            key,
            owner,
            binding,
            state: Disposition::Pending,
            job,
        }
    }

    pub(super) fn confirm_cancellation(&mut self, state: State) -> S3Result<()> {
        if !self.key.cancel || state != State::Cancelled {
            return Err(s3_error!(PreconditionFailed));
        }
        self.state = Disposition::Accepted;
        Ok(())
    }

    fn validate(&self, key: Key) -> S3Result<()> {
        if self.version != 1
            || self.key != key
            || key.deployment.is_nil()
            || key.id.is_nil()
            || key.cancel != self.job.is_none()
            || (key.cancel && !matches!(self.state, Disposition::Accepted | Disposition::Pending))
        {
            return Err(unavailable());
        }
        if let Some(job) = &self.job
            && (job.key != key
                || job.epoch == 0
                || canonical_id(&job.token.to_string()).is_none()
                || validate_heal_target(&job.bucket, &job.prefix).is_err())
        {
            return Err(unavailable());
        }
        Ok(())
    }

    pub(super) fn check(&self, caller: [u8; 32], binding: [u8; 32]) -> S3Result<()> {
        if self.owner != caller || self.binding != binding {
            return Err(request_id_reused());
        }
        Ok(())
    }

    pub(super) fn admit(&mut self, result: HealAdmissionResult, token: &str, require_new: bool) -> S3Result<()> {
        self.state = match result {
            // Persist rejection before returning. A merged task belongs to
            // another start and must never become this claim's cancel target.
            HealAdmissionResult::Merged if require_new => Disposition::Rejected,
            HealAdmissionResult::Accepted | HealAdmissionResult::Merged => {
                let id = canonical_id(token).ok_or_else(unavailable)?;
                let job = self.job.as_mut().ok_or_else(unavailable)?;
                if result == HealAdmissionResult::Accepted && id != job.token {
                    return Err(unavailable());
                }
                // An equivalent legacy start may already own this exact scan.
                // The coordinator's returned token is the sole cancellation target.
                job.token = id;
                Disposition::Accepted
            }
            HealAdmissionResult::Full => Disposition::QueueFull,
            HealAdmissionResult::Dropped(HealAdmissionDropReason::OverlappingPaths) => Disposition::OverlappingPaths,
            HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning) => Disposition::AlreadyRunning,
            HealAdmissionResult::Dropped(HealAdmissionDropReason::QueueFull) => Disposition::Busy,
            HealAdmissionResult::Dropped(_) => Disposition::Rejected,
        };
        Ok(())
    }

    pub(super) fn job(&self) -> S3Result<&Job> {
        match self.state {
            Disposition::Pending | Disposition::Accepted => self.job.as_ref().ok_or_else(unavailable),
            Disposition::QueueFull => Err(admission_error("HealQueueFull", StatusCode::SERVICE_UNAVAILABLE)),
            Disposition::OverlappingPaths => Err(admission_error("HealOverlappingPaths", StatusCode::CONFLICT)),
            Disposition::AlreadyRunning => Err(admission_error("HealAlreadyRunning", StatusCode::CONFLICT)),
            Disposition::Busy => Err(s3_error!(SlowDown)),
            Disposition::Rejected => Err(s3_error!(OperationAborted)),
        }
    }

    pub(super) async fn save(
        &self,
        store: &Arc<ECStore>,
        guard: &WriteCommitGuard,
        revision: Option<String>,
    ) -> S3Result<String> {
        self.validate(self.key)?;
        if guard.is_lock_lost() || self.key.deployment != store.id {
            return Err(unavailable());
        }
        let conditions = record_write_preconditions(revision);
        write_bounded_operation_record(store.clone(), &self.key.path(), self, conditions, MAX_RECORD)
            .await
            .map_err(|_| unavailable())?;
        let (confirmed, revision) = self.key.read(store).await?.ok_or_else(unavailable)?;
        if guard.is_lock_lost() || confirmed != *self {
            return Err(unavailable());
        }
        Ok(revision)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(not(feature = "license"))]
    #[tokio::test]
    #[serial_test::serial]
    async fn ghsa_cq6h_heal_job_access_follows_the_stored_bucket_and_literal_prefix() {
        use crate::admin::operation::test_support::TestRequest;
        use crate::admin::runtime_sources::ServerContextSlot;
        use rustfs_iam::store::{Store as _, UserType, object::IAM_CONFIG_PREFIX};
        use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
        use rustfs_policy::policy::Policy;
        use rustfs_s3_types::S3ErrorCode;

        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("heal_v5_scope")
            .disk_count(1)
            .build()
            .await;
        crate::admin::storage_api::runtime::bootstrap_ctx().set_endpoints(env.endpoint_pools.clone());
        let store = &env.ecstore;
        rustfs_iam::store::object::ObjectStore::new(store.clone())
            .save_iam_config(json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .unwrap();
        let iam = rustfs_iam::build_iam_sys(store.clone()).await.unwrap();
        let user = "heal-worker";
        let secret = Uuid::new_v4().to_string();
        iam.create_user(
            user,
            &AddOrUpdateUserReq {
                secret_key: secret.clone(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .unwrap();
        iam.set_policy(user, Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"admin:Heal","Resource":"arn:aws:s3:::photos/public/*"}]}"#,
        ).unwrap()).await.unwrap();
        iam.policy_db_set(user, UserType::Reg, false, user).await.unwrap();
        let context = Arc::new(AppContext::with_default_interfaces(
            store.clone(),
            iam.clone(),
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));
        assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: "heal-test-root".to_owned(),
            secret_key: Uuid::new_v4().to_string(),
            status: "on".to_owned(),
            ..Default::default()
        }));
        let slot = ServerContextSlot::new();
        assert!(slot.install(context));
        let req = TestRequest::new(http::Method::GET, "/rustfs/admin/v5/healJobs/test")
            .extension(slot)
            .credentials(user, &secret, None)
            .build();
        let access = Access::authenticate(&req, GET).await.unwrap();
        let input = Create {
            bucket: Some("photos".into()),
            prefix: Some("public/picture".into()),
            ..Default::default()
        }
        .normalize()
        .unwrap();
        let key = Key::new(&access, CREATE, None);
        let job = Job::new(key, &input, 1);
        assert!(job.covers("photos", "public/picture"));
        assert!(!job.covers("other", "public/picture"));
        assert!(!job.covers("photos", "private/picture"));
        let owner = access.caller();
        let claim = Claim::new(key, owner, digest(&input).unwrap(), Some(job));
        let saved = store.clone();
        with_config_object_write_lock(
            store.clone(),
            key.lock(),
            move |guard| async move { claim.save(&saved, &guard, None).await },
        )
        .await
        .unwrap()
        .unwrap();
        let job = access.read_job(&req, key.id).await.expect("allowed stored prefix");
        assert_eq!(job.path(), "photos/public/picture");
        iam.set_policy(user, Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"admin:Heal","Resource":"arn:aws:s3:::photos/public/*"},{"Effect":"Deny","Action":"admin:Heal","Resource":"arn:aws:s3:::photos/public/picture/private"}]}"#,
        ).unwrap()).await.unwrap();
        let job = access.read_job(&req, key.id).await.expect("the job prefix is still allowed");
        let mut outcome = rustfs_heal::heal::outcome::HealTaskOutcome::default();
        outcome.objects.push_back(rustfs_heal::heal::outcome::HealObjectOutcome {
            identity: rustfs_heal_contracts::outcome::HealObjectIdentity {
                kind: rustfs_heal_contracts::outcome::HealObjectKind::Object,
                bucket: "photos".into(),
                object: "public/picture/private".into(),
                version_id: None,
                bucket_incarnation_id: None,
                pool_index: Some(0),
                set_index: Some(0),
            },
            disposition: rustfs_heal_contracts::outcome::HealObjectDisposition::VerifiedHealthy,
            detail: Some("hidden".into()),
            quorum_selected_data_dir: None,
            deep_check_observed: false,
        });
        outcome.counters.processed = 1;
        outcome.counters.unchanged = 1;
        let payload = HealTaskStatusPayload {
            summary: "running".into(),
            outcome: Some(json!(outcome)),
            ..Default::default()
        };
        let error = execution::project(&access, &req, &job, &payload).await.unwrap_err();
        assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
        let root = Job::new(key, &HealInitParams::default(), 1);
        let aggregate = execution::project(&access, &req, &root, &payload).await.unwrap();
        assert_eq!(aggregate["outcome"]["objects"], json!([]));
        assert_eq!(aggregate["outcome"]["objectsTruncated"], true);
        assert_eq!(aggregate["outcome"]["counters"]["processed"], 1);
        assert!(!aggregate.to_string().contains("private"));
        for scope in [
            AdminResourceScope::bucket(""),
            AdminResourceScope::bucket("photos"),
            AdminResourceScope::bucket_object("photos", "private/picture"),
            AdminResourceScope::bucket_object("other", "public/picture"),
        ] {
            assert_eq!(access.authorize(&req, scope).await.unwrap_err().code(), &S3ErrorCode::AccessDenied);
        }
        iam.set_policy(user, Policy::parse_config(
                br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"admin:Heal","Resource":"*"},{"Effect":"Deny","Action":"admin:Heal","Resource":"arn:aws:s3:::photos/public/*"}]}"#,
            ).unwrap()).await.unwrap();
        let error = access
            .read_job(&req, key.id)
            .await
            .err()
            .expect("the current explicit deny applies");
        assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
    }

    #[test]
    fn refused_admission_replays_the_scheduler_decision_without_a_job() {
        let owner = [1; 32];
        let input = Create::default().normalize().unwrap();
        for (decision, code, status) in [
            (HealAdmissionResult::Full, "HealQueueFull", 503),
            (
                HealAdmissionResult::Dropped(HealAdmissionDropReason::OverlappingPaths),
                "HealOverlappingPaths",
                409,
            ),
            (HealAdmissionResult::Dropped(HealAdmissionDropReason::QueueFull), "SlowDown", 503),
            (
                HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning),
                "HealAlreadyRunning",
                409,
            ),
        ] {
            let key = Key::derive(Uuid::new_v4(), CREATE, owner, Uuid::new_v4());
            let binding = create_binding(&input, false).unwrap();
            let mut claim = Claim::new(key, owner, binding, Some(Job::new(key, &input, 7)));
            claim.admit(decision, "", false).unwrap();
            let replay: Claim = serde_json::from_slice(&serde_json::to_vec(&claim).unwrap()).unwrap();
            replay.validate(key).unwrap();
            replay.check(owner, binding).unwrap();
            let error = replay.job().map(|_| ()).unwrap_err();
            assert_eq!(error.code().as_str(), code);
            assert_eq!(error.status_code().unwrap().as_u16(), status);
        }
    }

    #[test]
    fn admission_claim_pins_the_deployment_caller_method_and_normalized_request() {
        let deployment = Uuid::new_v4();
        let request = Uuid::new_v4();
        let owner = [1; 32];
        let key = Key::derive(deployment, CREATE, owner, request);
        assert!(key == Key::derive(deployment, CREATE, owner, request));
        assert!(key != Key::derive(deployment, CANCEL, owner, request));
        assert!(key != Key::derive(deployment, CREATE, [2; 32], request));
        assert!(key != Key::derive(Uuid::new_v4(), CREATE, owner, request));
        let input = Create::default().normalize().expect("cluster");
        let binding = digest(&input).expect("request");
        assert_eq!(binding, create_binding(&input, false).unwrap());
        let exclusive_binding = create_binding(&input, true).unwrap();
        assert_ne!(binding, exclusive_binding);
        let mut exclusive = Claim::new(key, owner, exclusive_binding, Some(Job::new(key, &input, 7)));
        exclusive
            .admit(HealAdmissionResult::Merged, &Uuid::new_v4().to_string(), true)
            .unwrap();
        let rejected: Claim = serde_json::from_slice(&serde_json::to_vec(&exclusive).unwrap()).unwrap();
        rejected.validate(key).unwrap();
        assert!(rejected.check(owner, binding).is_err());
        assert!(matches!(rejected.state, Disposition::Rejected));
        assert!(rejected.job().is_err());
        let owned = Job::new(key, &input, 7);
        let token = owned.token;
        let mut fresh = Claim::new(key, owner, exclusive_binding, Some(owned));
        fresh.admit(HealAdmissionResult::Accepted, &token.to_string(), true).unwrap();
        assert_eq!(fresh.job().unwrap().token, token);
        assert!(
            Create {
                require_new: true,
                force_start: true,
                ..Default::default()
            }
            .normalize()
            .is_err()
        );
        let job = Job::new(key, &input, 7);
        let mut claim = Claim::new(key, owner, binding, Some(job));
        let mut changed = input;
        changed.force_start = true;
        let mismatch = claim
            .check(owner, digest(&changed).expect("new digest"))
            .expect_err("different forceStart");
        assert_eq!(mismatch.code().as_str(), "RequestIdReused");
        assert!(claim.check([2; 32], binding).is_err());
        assert!(claim.validate(key).is_ok());
        assert!(
            claim
                .validate(Key::derive(deployment, CREATE, owner, Uuid::new_v4()))
                .is_err()
        );
        assert!(
            claim
                .admit(HealAdmissionResult::Accepted, &Uuid::new_v4().to_string(), false)
                .is_err()
        );
        let existing = Uuid::new_v4();
        claim
            .admit(HealAdmissionResult::Merged, &existing.to_string(), false)
            .expect("merged generation");
        let snapshot = serde_json::to_vec(&claim).expect("encode admission");
        let stored: Claim = serde_json::from_slice(&snapshot).expect("read admission");
        stored.validate(key).expect("validate admission");
        let resumed = stored.job().expect("active");
        assert_eq!(resumed.token, existing);
        let view = resumed.accepted().expect("public job");
        assert_eq!(view["name"], format!("healJobs/{}", key.id));
        assert_eq!(
            view["taskIdDigest"],
            faster_hex::hex_string(&Sha256::digest(existing.to_string().as_bytes()))
        );
        assert!(view.get("bucket").is_none() && view.get("prefix").is_none());
        assert!(!view.to_string().contains(&existing.to_string()));
        assert!(view.get("requestId").is_none());
        assert!(view.get("clientToken").is_none());
    }

    #[test]
    fn cancellation_replay_requires_the_original_job_to_have_stopped_by_cancellation() {
        let key = Key::derive(Uuid::new_v4(), CANCEL, [1; 32], Uuid::new_v4());
        let mut claim = Claim::new(key, [1; 32], [2; 32], None);
        for state in [State::Succeeded, State::Failed, State::Partial, State::Running] {
            let error = claim.confirm_cancellation(state).expect_err("cancellation did not win");
            assert_eq!(error.code().as_str(), "PreconditionFailed");
            assert!(claim.state == Disposition::Pending);
        }
        claim
            .confirm_cancellation(State::Cancelled)
            .expect("authoritative cancellation");
        assert!(claim.state == Disposition::Accepted);
    }

    #[test]
    fn previous_heal_etag_cannot_cancel_a_replacement_even_on_the_same_path() {
        let key = Key::derive(Uuid::new_v4(), CREATE, [1; 32], Uuid::new_v4());
        let input = Create {
            bucket: Some("example".into()),
            prefix: Some("/x%2Fy".into()),
            ..Default::default()
        }
        .normalize()
        .expect("target");
        let mut job = Job::new(key, &input, 3);
        assert_eq!(job.path(), "example//x%2Fy");
        let tag = job.etag().expect("etag");
        assert!(valid_etag(&tag));
        job.verify(&tag).expect("current");
        job.token = Uuid::new_v4();
        assert_eq!(job.verify(&tag).expect_err("later run").code().as_str(), "EtagMismatch");
        let next = job.etag().expect("next tag");
        job.epoch += 1;
        assert!(job.verify(&next).is_err());
    }
}
