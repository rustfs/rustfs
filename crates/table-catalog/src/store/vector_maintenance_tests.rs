use super::*;
use crate::tests::prepared_commit::{PreparedFixture, prepared_v3_fixture};

async fn maintenance_fixture() -> (PreparedFixture, VectorMaintenanceJobSpec) {
    maintenance_fixture_for(VectorMaintenanceKind::AnnBuild).await
}

async fn maintenance_fixture_for(kind: VectorMaintenanceKind) -> (PreparedFixture, VectorMaintenanceJobSpec) {
    let mut fixture = prepared_v3_fixture().await;
    let initial = VectorCatalogEntry::from_entry(fixture.entry.clone()).expect("v3 entry");
    let head = initial.head();
    let commit_id = vector_maintenance_enroll_commit_id(
        head.resource_identity(),
        &VectorMaintenanceHeadV1::from_entry(&initial).expect("v3 head"),
    )
    .expect("enrollment ID");
    let entry = fixture
        .store
        .enroll_vector_maintenance(&initial, commit_id)
        .await
        .expect("enroll");
    fixture.entry = entry.entry.clone();
    let resource = VectorMaintenanceResourceV1::try_new(head.resource_identity(), head.namespace(), head.name()).unwrap();
    let input =
        VectorMaintenanceInputV1::try_new(Some(VectorMaintenanceHeadV1::from_entry(&entry).unwrap()), None, None).unwrap();
    let spec = VectorMaintenanceSemanticSpec::try_new(
        resource,
        kind,
        VectorMaintenanceOrigin::Periodic,
        input,
        VectorMaintenanceExecutionIdentityV1::try_new("maintenance-test".into(), [7; 16]).unwrap(),
        None,
        VectorMaintenancePolicyV1::default(),
    )
    .unwrap();
    (fixture, VectorMaintenanceJobSpec::from_semantic(spec).unwrap())
}

#[tokio::test]
async fn vector_maintenance_dispatch_timeout_requires_a_competing_claim() {
    use rustfs_lock::LockError;

    let (fixture, spec) = maintenance_fixture_for(VectorMaintenanceKind::Compaction).await;
    let store = &fixture.store;
    let resource = spec.resource.identity().unwrap();
    let job_id = spec.job_id;
    let queued = store.create_vector_maintenance_job(spec.clone()).await.unwrap();
    let observed = store
        .read_vector_maintenance_resource(
            &resource,
            &Namespace::parse(&spec.resource.namespace).unwrap(),
            &CatalogName::parse(&spec.resource.name).unwrap(),
        )
        .await
        .unwrap();
    let condition = VectorMaintenanceClaimCondition::from_snapshot(&queued, observed);
    let worker = VectorMaintenanceWorker::try_new("contender".into(), Uuid::new_v4(), spec.execution_identity.clone()).unwrap();
    let lock = store.paths.vector_maintenance_dispatch_path(&resource, job_id).unwrap();
    let timeout = || LockError::timeout(lock.clone(), std::time::Duration::from_secs(5));
    let contend = async |lease_id, error| {
        fixture
            .backend
            .fail_next_write_lock(lock.clone(), catalog_lock_acquisition_error("acquire catalog table lock", error))
            .await;
        store
            .claim_vector_maintenance_job(&resource, job_id, condition.clone(), worker.clone(), lease_id)
            .await
    };
    assert!(matches!(
        contend(Uuid::new_v4(), timeout()).await,
        Err(TableCatalogStoreError::LockUnavailable { .. })
    ));

    let owner = VectorMaintenanceWorker::try_new("owner".into(), Uuid::new_v4(), spec.execution_identity).unwrap();
    let lease_id = Uuid::new_v4();
    let VectorMaintenanceClaimOutcome::Acquired(work) = store
        .claim_vector_maintenance_job(&resource, job_id, condition.clone(), owner, lease_id)
        .await
        .unwrap()
    else {
        panic!("expected the owner to acquire the job")
    };
    assert!(matches!(
        contend(lease_id, timeout()).await,
        Err(TableCatalogStoreError::LockUnavailable { .. })
    ));
    assert!(matches!(
        contend(
            Uuid::new_v4(),
            LockError::network("transport failed", std::io::Error::other("disconnected"))
        )
        .await,
        Err(TableCatalogStoreError::LockUnavailable { .. })
    ));
    assert!(matches!(
        contend(Uuid::new_v4(), timeout()).await.unwrap(),
        VectorMaintenanceClaimOutcome::NotEligible(VectorMaintenanceNotEligible::Owned)
    ));
    let current = store.read_vector_maintenance_job(&resource, job_id).await.unwrap().unwrap();
    assert_eq!(current.job(), work.snapshot().job());
    let expires_at = vector_maintenance_timestamp(&current.job.lease.as_ref().unwrap().expires_at).unwrap();
    assert_eq!(condition.competing_claim(current.job(), Uuid::new_v4(), expires_at), None);

    let path = store.paths.vector_maintenance_job_path(&resource, job_id).unwrap();
    let assert_timeout = async || {
        assert!(matches!(
            contend(Uuid::new_v4(), timeout()).await,
            Err(TableCatalogStoreError::LockUnavailable { source, .. }) if matches!(*source, LockError::Timeout { .. })
        ));
    };
    fixture.backend.fail_next_read(RUSTFS_META_BUCKET, &path).await;
    assert_timeout().await;

    // A mismatched job reads as Conflict, which the worker normally treats as a benign skip.
    let mut other = queued.job.semantic_spec();
    other.kind = VectorMaintenanceKind::AnnBuild;
    let different = store
        .create_vector_maintenance_job(VectorMaintenanceJobSpec::from_semantic(other).unwrap())
        .await
        .unwrap();
    fixture
        .backend
        .seed_object(RUSTFS_META_BUCKET, &path, encode_vector_maintenance_record(different.job()).unwrap())
        .await;
    assert_timeout().await;
}

#[tokio::test]
async fn vector_maintenance_authorization_reads_one_resource_revision() {
    let fixture = prepared_v3_fixture().await;
    let entry = VectorCatalogEntry::from_entry(fixture.entry.clone()).expect("active index");
    let head = entry.head();
    let identity = head.resource_identity();
    let namespace = head.namespace();
    let name = head.name();
    let store = &fixture.store;
    let before = store
        .read_vector_maintenance_resource(identity, namespace, name)
        .await
        .expect("original revision");
    let path = before.observed_object().object_key().as_str();
    let pause = fixture.backend.pause_next_read(RUSTFS_META_BUCKET, path).await;
    // Replace the revision after the backend captured its bytes. A second
    // read within this authorization would conflict with the first one.
    let refresh = async {
        pause.wait_started().await;
        fixture
            .backend
            .seed_object(RUSTFS_META_BUCKET, path, serde_json::to_vec(&fixture.entry).unwrap())
            .await;
        pause.release();
    };
    let (authorization, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(store.read_vector_maintenance_authorization(identity, namespace, name), refresh)
    })
    .await
    .expect("authorization reached the protected read");
    let authorization = authorization.expect("authorize a coherent revision");
    assert_eq!(authorization.resource(), &before);
    assert_eq!(authorization.definition(), entry.definition());
    let after = store
        .read_vector_maintenance_authorization(identity, namespace, name)
        .await
        .expect("next authorization refreshes the revision");
    assert_ne!(after.resource().observed_object(), before.observed_object());
    assert!(matches!(
        store.maintenance_read_ref(before.observed_object()).await,
        Err(TableCatalogStoreError::Conflict(_))
    ));
}

#[tokio::test]
async fn text_build_reclaims_an_expired_lease_only_for_the_same_unpublished_v3_head() {
    recover_interrupted_text_build(None, true).await;
}

#[tokio::test]
async fn text_build_recovers_an_expired_lease_after_publication() {
    recover_interrupted_text_build(Some(CommitLogStatus::Committed), false).await;
}

#[tokio::test]
async fn text_build_recovery_finalizes_the_staged_receipt_before_recording_success() {
    recover_interrupted_text_build(Some(CommitLogStatus::Staged), false).await;
}

#[tokio::test]
async fn vector_text_retry_reclaims_a_failed_stage_after_supersession() {
    recover_interrupted_text_build(None, false).await;
}

#[tokio::test]
async fn vector_text_retry_recovers_a_published_stage_after_multiple_retry_budgets() {
    recover_interrupted_text_build(Some(CommitLogStatus::Staged), true).await;
}

async fn recover_interrupted_text_build(publication: Option<CommitLogStatus>, exhaust_budgets: bool) {
    let fixture = prepared_v3_fixture().await;
    let entry = VectorCatalogEntry::from_entry(fixture.entry.clone()).expect("current v3 entry");
    let head = entry.head();
    let identity = head.resource_identity();
    let resource = VectorMaintenanceResourceV1::try_new(identity, head.namespace(), head.name()).expect("resource");
    let account = VectorMaintenanceExecutionIdentityV1::try_new("text-worker".into(), [7; 16]).expect("identity");
    let semantic = VectorMaintenanceSemanticSpec::try_new(
        resource,
        VectorMaintenanceKind::TextBuild,
        VectorMaintenanceOrigin::MetadataUpdate,
        VectorMaintenanceInputV1::try_new(Some(VectorMaintenanceHeadV1::from_entry(&entry).expect("head")), None, None)
            .expect("input"),
        account.clone(),
        None,
        VectorMaintenancePolicyV1::try_new(900, 60, 2, 5, 300).expect("bounded retry policy"),
    )
    .expect("text job for a v3 index");
    let spec = VectorMaintenanceJobSpec::from_semantic(semantic).expect("stable job identity");
    let store = &fixture.store;
    let queued = store.create_vector_maintenance_job(spec.clone()).await.expect("queue");
    let observed = store
        .read_vector_maintenance_resource(identity, head.namespace(), head.name())
        .await
        .expect("observe");
    let claim = async |snapshot: &VectorMaintenanceJobSnapshot| {
        store
            .claim_vector_maintenance_job(
                identity,
                spec.job_id,
                VectorMaintenanceClaimCondition::from_snapshot(snapshot, observed.clone()),
                VectorMaintenanceWorker::try_new("test-node".into(), Uuid::new_v4(), account.clone()).expect("worker"),
                Uuid::new_v4(),
            )
            .await
    };
    let VectorMaintenanceClaimOutcome::Acquired(first) = claim(&queued).await.expect("first claim") else {
        panic!("expected first claim");
    };
    assert!(!first.snapshot().job().is_retry_attempt());
    assert!(matches!(
        claim(first.snapshot()).await.expect("live competitor"),
        VectorMaintenanceClaimOutcome::NotEligible(VectorMaintenanceNotEligible::Owned)
    ));
    let mut expired = first.snapshot().job.clone();
    let expires_at = OffsetDateTime::now_utc() - Duration::seconds(1);
    let heartbeat_at =
        expires_at - Duration::seconds(i64::try_from(expired.policy.lease_timeout_seconds).expect("bounded lease"));
    let lease = expired.lease.as_mut().expect("claimed lease");
    lease.claimed_at = maintenance_format_time(heartbeat_at);
    lease.heartbeat_at = maintenance_format_time(heartbeat_at);
    lease.expires_at = maintenance_format_time(expires_at);
    expired.created_at = maintenance_format_time(heartbeat_at);
    expired.updated_at = maintenance_format_time(heartbeat_at);
    let revision = expired.revision;
    maintenance_stamp(
        &mut expired,
        "RECOVER",
        Some(revision),
        serde_json::json!({"fixture":"expired-text-build"}),
    )
    .expect("stamp expiry");
    let path = store
        .paths
        .vector_maintenance_job_path(identity, spec.job_id)
        .expect("job path");
    fixture
        .backend
        .seed_object(
            RUSTFS_META_BUCKET,
            &path,
            encode_vector_maintenance_record(&expired).expect("expired job"),
        )
        .await;
    let current = store
        .read_vector_maintenance_job(identity, spec.job_id)
        .await
        .expect("reopen")
        .expect("durable job");
    let first_id = first.snapshot().job.stage_commit_id("text-build").expect("first stage");
    if !exhaust_budgets {
        if publication.is_some() {
            resolve_text_batch(&fixture, &entry, &current, &account, first_id.as_str(), publication).await;
        } else {
            let stage_path = stage_interrupted_text_build(&fixture, &entry, first_id.as_str()).await;
            resolve_text_batch(&fixture, &entry, &current, &account, &Uuid::new_v4().to_string(), None).await;
            let stored = fixture
                .backend
                .read_object(RUSTFS_META_BUCKET, &stage_path)
                .await
                .unwrap()
                .unwrap();
            let closed: CommitLogEntry = serde_json::from_slice(&stored.data).unwrap();
            assert_eq!(closed.status, CommitLogStatus::Failed);
            assert_eq!(reclaim_failed_text_receipts(&fixture, &entry).await, 0);
            fixture
                .backend
                .seed_object(RUSTFS_META_BUCKET, &stage_path, stored.data)
                .await;
            assert_eq!(reclaim_failed_text_receipts(&fixture, &entry).await, 1);
            assert!(
                fixture
                    .backend
                    .read_object(RUSTFS_META_BUCKET, &stage_path)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        return;
    }
    assert!(matches!(claim(first.snapshot()).await, Err(TableCatalogStoreError::Conflict(_))));
    let stage_path = stage_interrupted_text_build(&fixture, &entry, first_id.as_str()).await;
    fixture.backend.fail_next_read(RUSTFS_META_BUCKET, &stage_path).await;
    assert!(claim(&current).await.is_err());
    assert_eq!(
        store
            .read_vector_maintenance_job(identity, spec.job_id)
            .await
            .unwrap()
            .unwrap(),
        current
    );
    // A lost response after closing the old receipt must not issue another lease.
    fixture.backend.fail_after_next_put(RUSTFS_META_BUCKET, &stage_path).await;
    assert!(claim(&current).await.is_err());
    assert_eq!(
        store
            .read_vector_maintenance_job(identity, spec.job_id)
            .await
            .unwrap()
            .unwrap(),
        current
    );
    let stored = fixture
        .backend
        .read_object(RUSTFS_META_BUCKET, &stage_path)
        .await
        .unwrap()
        .unwrap();
    let closed: CommitLogEntry = serde_json::from_slice(&stored.data).unwrap();
    assert_eq!(closed.status, CommitLogStatus::Failed);
    // The fixture's default timestamp predates the retention window.
    fixture
        .backend
        .seed_object(RUSTFS_META_BUCKET, &stage_path, stored.data)
        .await;
    assert_eq!(reclaim_failed_text_receipts(&fixture, &entry).await, 0);
    let VectorMaintenanceClaimOutcome::Acquired(mut work) = claim(&current).await.expect("recover expired claim") else {
        panic!("expected second claim");
    };
    assert_eq!(work.lease().attempt(), 2);
    assert_eq!(reclaim_failed_text_receipts(&fixture, &entry).await, 1);
    assert_ne!(first.lease().lease_id(), work.lease().lease_id());
    let mut commits = std::collections::BTreeSet::from([first_id.as_str().to_owned()]);

    for delay in [10, 20, 40, 80, 160, 300, 300] {
        let job = work.snapshot().job();
        assert!(commits.insert(job.stage_commit_id("text-build").unwrap().as_str().to_owned()));
        let mut interrupted = job.clone();
        interrupted.state = VectorMaintenanceJobState::RecoveryRequired;
        interrupted.failure = Some(VectorMaintenanceFailureCode::StorageUnavailable);
        let due = interrupted.text_retry_at().unwrap();
        assert_eq!(due - vector_maintenance_timestamp(&job.updated_at).unwrap(), Duration::seconds(delay));
        interrupted.next_retry_at = Some(maintenance_format_time(due));
        maintenance_stamp(&mut interrupted, "FINISH", Some(job.revision), serde_json::json!({})).unwrap();
        fixture
            .backend
            .seed_object(RUSTFS_META_BUCKET, &path, encode_vector_maintenance_record(&interrupted).unwrap())
            .await;
        let retry = store.create_vector_maintenance_job(spec.clone()).await.unwrap();
        assert_eq!(retry.job, interrupted);
        assert!(matches!(
            claim(&retry).await.unwrap(),
            VectorMaintenanceClaimOutcome::NotEligible(VectorMaintenanceNotEligible::NotDue)
        ));

        // Reopen a persisted deadline in the past without sleeping or changing the retry policy.
        interrupted.updated_at = maintenance_format_time(OffsetDateTime::now_utc() - Duration::seconds(delay + 1));
        interrupted.next_retry_at = Some(maintenance_format_time(interrupted.text_retry_at().unwrap()));
        fixture
            .backend
            .seed_object(RUSTFS_META_BUCKET, &path, encode_vector_maintenance_record(&interrupted).unwrap())
            .await;
        let reopened = store.create_vector_maintenance_job(spec.clone()).await.unwrap();
        let VectorMaintenanceClaimOutcome::Acquired(next) = claim(&reopened).await.unwrap() else {
            panic!("expected a due retry");
        };
        assert_eq!(next.lease().job_id(), spec.job_id);
        assert_eq!(next.lease().attempt(), job.attempt % 2 + 1);
        assert!(next.snapshot().job().is_retry_attempt());
        assert_eq!(
            next.snapshot().job.text_retry_generation,
            job.text_retry_generation + u64::from(job.attempt == 2)
        );
        assert!(next.snapshot().job.next_retry_at.is_none());
        assert!(!first.lease().matches(next.snapshot().job()).unwrap());
        assert!(matches!(
            claim(&reopened).await.unwrap(),
            VectorMaintenanceClaimOutcome::NotEligible(VectorMaintenanceNotEligible::Owned)
        ));
        work = next;
    }
    let jobs = fixture
        .backend
        .list_catalog_objects_page(
            RUSTFS_META_BUCKET,
            &format!("{}jobs/", store.paths.vector_maintenance_prefix(identity).unwrap()),
            None,
            NonZeroUsize::new(2).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(jobs.objects.len(), 1);
    assert!(!jobs.is_truncated);
    assert_eq!(jobs.objects[0].key, path);
    assert!(commits.insert(work.snapshot().job.stage_commit_id("text-build").unwrap().as_str().to_owned()));

    // Resolve a superseded attempt even while the retry deadline is pending.
    let mut interrupted = work.snapshot().job.clone();
    interrupted.state = VectorMaintenanceJobState::RecoveryRequired;
    interrupted.failure = Some(VectorMaintenanceFailureCode::UnknownOutcome);
    interrupted.next_retry_at = Some(maintenance_format_time(interrupted.text_retry_at().unwrap()));
    fixture
        .backend
        .seed_object(RUSTFS_META_BUCKET, &path, encode_vector_maintenance_record(&interrupted).unwrap())
        .await;
    let interrupted = store
        .read_vector_maintenance_job(identity, spec.job_id)
        .await
        .unwrap()
        .unwrap();
    let id = match publication {
        Some(_) => interrupted.job.stage_commit_id("text-build").unwrap().as_str().to_owned(),
        None => Uuid::new_v4().to_string(),
    };
    resolve_text_batch(&fixture, &entry, &interrupted, &account, &id, publication).await;
}

async fn reclaim_failed_text_receipts(fixture: &PreparedFixture, entry: &VectorCatalogEntry) -> usize {
    let head = entry.head();
    let (guard, _) = fixture
        .store
        .begin_vector_operation(&fixture.bucket, head.namespace(), head.name())
        .await
        .unwrap();
    fixture
        .store
        .reclaim_expired_failed_vector_commit_logs_with_guard(&guard)
        .await
        .unwrap()
}

async fn stage_interrupted_text_build(fixture: &PreparedFixture, entry: &VectorCatalogEntry, commit_id: &str) -> String {
    let staged =
        crate::tests::prepared_commit::prepared_candidate_for_operation(fixture, commit_id, b"unpublished", "text-build").await;
    let candidate = PreparedCatalogCommit::try_from_validated_parts(
        CatalogCommitParts {
            resource_identity: staged.resource_identity().clone(),
            namespace: staged.namespace().clone(),
            name: staged.name().clone(),
            expected_head: staged.expected_head().clone(),
            commit_id: staged.commit_id().clone(),
            operation: staged.operation().to_owned(),
            idempotency_key: None,
            writer: Some("vector-maintenance".into()),
        },
        staged.candidate_metadata().clone(),
        staged.format_descriptor().clone(),
        staged.entry_updates().clone(),
        Vec::new(),
    )
    .unwrap();
    let store = &fixture.store;
    let head = entry.head();
    let identity = head.resource_identity();
    let table_path = store
        .paths
        .table_entry_path(identity.storage_bucket_id(), head.namespace(), head.name());
    let (guard, _) = store
        .begin_vector_operation(&fixture.bucket, head.namespace(), head.name())
        .await
        .unwrap();
    fixture.backend.fail_next_put(RUSTFS_META_BUCKET, &table_path).await;
    assert!(
        store
            .commit_vector_prepared_with_guard(&guard, candidate, entry.definition())
            .await
            .is_err()
    );
    let path = store
        .paths
        .commit_log_entry_path(identity.storage_bucket_id(), identity.table_id().as_str(), commit_id);
    let stored = fixture.backend.read_object(RUSTFS_META_BUCKET, &path).await.unwrap().unwrap();
    let receipt: CommitLogEntry = serde_json::from_slice(&stored.data).unwrap();
    assert_eq!(receipt.status, CommitLogStatus::Staged);
    path
}

async fn resolve_text_batch(
    fixture: &PreparedFixture,
    entry: &VectorCatalogEntry,
    previous: &VectorMaintenanceJobSnapshot,
    account: &VectorMaintenanceExecutionIdentityV1,
    commit_id: &str,
    publication: Option<CommitLogStatus>,
) {
    let operation = if publication.is_some() { "text-build" } else { "append" };
    let store = &fixture.store;
    let head = entry.head();
    let identity = head.resource_identity();
    let candidate =
        crate::tests::prepared_commit::prepared_candidate_for_operation(fixture, commit_id, b"after-interruption", operation)
            .await;
    let (guard, _) = store
        .begin_vector_operation(&fixture.bucket, head.namespace(), head.name())
        .await
        .expect("write guard");
    let committed = store
        .commit_vector_prepared_with_guard(&guard, candidate, entry.definition())
        .await
        .expect("advance head");
    drop(guard);
    if publication == Some(CommitLogStatus::Staged) {
        let mut staged = committed.commit_log.clone();
        staged.status = CommitLogStatus::Staged;
        let path = store
            .paths
            .commit_log_entry_path(identity.storage_bucket_id(), identity.table_id().as_str(), commit_id);
        fixture
            .backend
            .seed_object(RUSTFS_META_BUCKET, &path, serde_json::to_vec(&staged).expect("staged log"))
            .await;
    }
    let newer = store
        .read_vector_maintenance_resource(identity, head.namespace(), head.name())
        .await
        .expect("newer head");
    let resolution = store
        .claim_vector_maintenance_job(
            identity,
            previous.job.job_id,
            VectorMaintenanceClaimCondition::from_snapshot(previous, newer.clone()),
            VectorMaintenanceWorker::try_new("recovery".into(), Uuid::new_v4(), account.clone()).expect("recovery worker"),
            Uuid::new_v4(),
        )
        .await
        .expect("resolve superseded job");
    let VectorMaintenanceClaimOutcome::Replay(finished) = resolution else {
        panic!("expected a resolved result");
    };
    assert_eq!(finished.job.state, VectorMaintenanceJobState::Succeeded);
    let receipt =
        CatalogMetadataRef::try_from(finished.job.result_ref.as_ref().expect("result reference")).expect("exact reference");
    let proof = store.maintenance_read_ref(&receipt).await.expect("verified result");
    let result = decode_vector_maintenance_record::<VectorMaintenanceResultV1>(&proof.data).expect("result");
    assert_eq!(result.text_retry_generation, previous.job.text_retry_generation);
    assert!(finished.job.next_retry_at.is_none());
    if operation == "text-build" {
        assert_eq!(result.effect, VectorMaintenanceResultEffect::Published);
        assert_eq!(result.stages.len(), 1);
        assert_eq!(result.stages[0].commit_id, commit_id);
        assert_eq!(result.stages[0].commit_ref.as_ref(), result.commit_refs.first());
        let exact = CatalogMetadataRef::try_from(&result.commit_refs[0]).expect("stage receipt");
        let saved = store.maintenance_read_ref(&exact).await.expect("stable final reference");
        let log: CommitLogEntry = serde_json::from_slice(&saved.data).expect("stage log");
        assert_eq!(log.status, CommitLogStatus::Committed);
        assert_eq!(log, committed.commit_log);
        let before = fixture.backend.list_call_count().await;
        store
            .maintenance_verify_stages(&committed.table, &previous.job, &result.stages)
            .await
            .expect("current stage");
        assert_eq!(fixture.backend.list_call_count().await, before);
        let mut different = committed.table.clone();
        different.version_token = Uuid::new_v4().to_string();
        assert!(
            store
                .maintenance_verify_stages(&different, &previous.job, &result.stages)
                .await
                .is_err()
        );
        assert_eq!(fixture.backend.list_call_count().await, before);
        different.generation += 1;
        assert!(
            store
                .maintenance_verify_stages(&different, &previous.job, &result.stages)
                .await
                .is_err()
        );
        assert!(fixture.backend.list_call_count().await > before);
    } else {
        assert_eq!(result.effect, VectorMaintenanceResultEffect::NoWork);
        assert_eq!(result.reason, Some(VectorMaintenanceNoWorkReason::Superseded));
    }
    assert_eq!(
        store
            .read_vector_maintenance_resource(identity, head.namespace(), head.name())
            .await
            .expect("read after resolution"),
        newer
    );
}

#[tokio::test]
async fn object_maintenance_job_replay_preserves_revision_and_single_write() {
    let (fixture, spec) = maintenance_fixture().await;
    let first = fixture.store.create_vector_maintenance_job(spec.clone()).await.unwrap();
    let second = fixture.store.create_vector_maintenance_job(spec.clone()).await.unwrap();
    assert_eq!(first, second);
    let path = fixture
        .store
        .paths
        .vector_maintenance_job_path(&spec.resource.identity().unwrap(), spec.job_id)
        .unwrap();
    assert_eq!(fixture.backend.put_attempt_count(RUSTFS_META_BUCKET, &path).await, 1);
    assert_eq!(first.job().state(), &VectorMaintenanceJobState::Queued);
}

#[tokio::test]
async fn object_maintenance_job_recovers_lost_create_response() {
    let (fixture, spec) = maintenance_fixture().await;
    let path = fixture
        .store
        .paths
        .vector_maintenance_job_path(&spec.resource.identity().unwrap(), spec.job_id)
        .unwrap();
    fixture.backend.fail_after_next_put(RUSTFS_META_BUCKET, &path).await;
    let created = fixture.store.create_vector_maintenance_job(spec.clone()).await.unwrap();
    assert_eq!(created.job().job_id(), &spec.job_id);
    assert_eq!(fixture.store.create_vector_maintenance_job(spec).await.unwrap(), created);
    assert_eq!(fixture.backend.put_attempt_count(RUSTFS_META_BUCKET, &path).await, 1);
}

#[tokio::test]
async fn object_maintenance_claim_replays_exact_lease_and_rejects_old_revision() {
    let (fixture, spec) = maintenance_fixture().await;
    let snapshot = fixture.store.create_vector_maintenance_job(spec.clone()).await.unwrap();
    let resource = spec.resource.identity().unwrap();
    let observed = fixture
        .store
        .read_vector_maintenance_resource(
            &resource,
            &Namespace::parse("indexes").unwrap(),
            &CatalogName::parse(&spec.resource.name).unwrap(),
        )
        .await
        .unwrap();
    let condition = VectorMaintenanceClaimCondition::from_snapshot(&snapshot, observed);
    let worker = VectorMaintenanceWorker::try_new("worker-a".into(), Uuid::new_v4(), spec.execution_identity.clone()).unwrap();
    let lease = Uuid::new_v4();
    let acquired = fixture
        .store
        .claim_vector_maintenance_job(&resource, spec.job_id, condition.clone(), worker.clone(), lease)
        .await
        .unwrap();
    let VectorMaintenanceClaimOutcome::Acquired(work) = acquired else {
        panic!("job was not acquired")
    };
    assert_eq!(work.lease().attempt(), 1);
    assert!(matches!(
        fixture
            .store
            .claim_vector_maintenance_job(&resource, spec.job_id, condition.clone(), worker.clone(), lease)
            .await
            .unwrap(),
        VectorMaintenanceClaimOutcome::Replay(_)
    ));
    assert!(matches!(
        fixture
            .store
            .claim_vector_maintenance_job(&resource, spec.job_id, condition, worker, Uuid::new_v4())
            .await
            .unwrap(),
        VectorMaintenanceClaimOutcome::NotEligible(VectorMaintenanceNotEligible::Owned)
    ));
}

#[tokio::test]
async fn object_maintenance_job_rejects_recreated_bucket_identity() {
    let (fixture, spec) = maintenance_fixture().await;
    fixture
        .backend
        .state
        .lock()
        .await
        .bucket_handles
        .remove(fixture.bucket.storage_bucket_id().as_str());
    assert!(matches!(
        fixture.store.create_vector_maintenance_job(spec).await,
        Err(TableCatalogStoreError::Conflict(_))
    ));
}

#[test]
#[serial_test::serial]
fn object_maintenance_enrollment_and_v4_delete_preserve_exact_terminal() {
    use crate::tests::prepared_commit::{native_vector_index_fixture, run_native_vector_delete_test};
    run_native_vector_delete_test("maintenance-v4-delete", || async {
        let (store, original, _fixture) = native_vector_index_fixture().await;
        let entry = VectorCatalogEntry::from_entry(original.clone()).unwrap();
        let resource = entry.head().resource_identity().clone();
        let commit_id =
            vector_maintenance_enroll_commit_id(&resource, &VectorMaintenanceHeadV1::from_entry(&entry).unwrap()).unwrap();
        let enrolled = store.enroll_vector_maintenance(&entry, commit_id).await.unwrap();
        assert_eq!(enrolled.entry.version, 4);
        assert_eq!(enrolled.head().metadata(), entry.head().metadata());
        assert_eq!(enrolled.entry.vector_maintenance_binding, Some(VectorMaintenanceBindingV1::empty()));
        let (guard, _) = store
            .begin_vector_operation(resource.vector_bucket().unwrap(), enrolled.head().namespace(), enrolled.head().name())
            .await
            .unwrap();
        store
            .delete_vector_index_with_guard(&guard, &enrolled, CatalogCommitId::try_new(Uuid::new_v4().to_string()).unwrap())
            .await
            .unwrap();
        drop(guard);
        let state = store
            .read_vector_maintenance_resource(&resource, enrolled.head().namespace(), enrolled.head().name())
            .await
            .unwrap();
        assert_eq!(state.state, VectorMaintenanceResourceState::Deleted);
        assert_eq!(state.maintenance, Some(VectorMaintenanceBindingV1::empty()));
        let object = store.maintenance_read_ref(&state.observed_object).await.unwrap();
        let intent: VectorIndexDeleteIntent = serde_json::from_slice(&object.data).unwrap();
        assert!(matches!(intent, VectorIndexDeleteIntent::V2(_)));
        assert_eq!(intent.expected_entry, enrolled.entry);
        assert_eq!(intent.deleted_entry.state, TableCatalogEntryState::Deleted);
        let mut malformed = serde_json::from_slice::<serde_json::Value>(&object.data).unwrap();
        malformed.as_object_mut().unwrap().remove("maintenance_binding");
        assert!(serde_json::from_value::<VectorIndexDeleteIntent>(malformed).is_err());
        assert!(serde_json::from_slice::<VectorIndexDeleteIntentV1>(&object.data).is_err());
    });
}

#[test]
#[serial_test::serial]
fn object_maintenance_deleted_enrollment_preserves_v1_receipt_and_replays() {
    use crate::tests::prepared_commit::{native_vector_index_fixture, run_native_vector_delete_test};
    run_native_vector_delete_test("maintenance-deleted-enroll", || async {
        let (store, original, _fixture) = native_vector_index_fixture().await;
        let entry = VectorCatalogEntry::from_entry(original).unwrap();
        let resource = entry.head().resource_identity().clone();
        let (guard, _) = store
            .begin_vector_operation(resource.vector_bucket().unwrap(), entry.head().namespace(), entry.head().name())
            .await
            .unwrap();
        store
            .delete_vector_index_with_guard(&guard, &entry, CatalogCommitId::try_new(Uuid::new_v4().to_string()).unwrap())
            .await
            .unwrap();
        drop(guard);
        let previous = store
            .read_vector_maintenance_resource(&resource, entry.head().namespace(), entry.head().name())
            .await
            .unwrap();
        let before = store.maintenance_read_ref(previous.observed_object()).await.unwrap();
        let original: VectorIndexDeleteIntentV1 = serde_json::from_slice(&before.data).unwrap();
        let update_id = vector_maintenance_enroll_deleted_update_id(&resource, previous.observed_object()).unwrap();
        let upgraded = store
            .enroll_deleted_vector_maintenance(&resource, previous.observed_object(), update_id)
            .await
            .unwrap();
        assert_eq!(upgraded.maintenance, Some(VectorMaintenanceBindingV1::empty()));
        assert_eq!(
            upgraded,
            store
                .enroll_deleted_vector_maintenance(&resource, previous.observed_object(), update_id)
                .await
                .unwrap()
        );
        let after = store.maintenance_read_ref(upgraded.observed_object()).await.unwrap();
        let intent: VectorIndexDeleteIntent = serde_json::from_slice(&after.data).unwrap();
        assert_eq!(intent.expected_entry, original.expected_entry);
        assert_eq!(intent.deleted_entry, original.deleted_entry);
        assert_eq!(intent.request_sha256, original.request_sha256);
        assert_eq!(intent.phase, VectorIndexDeletePhase::LogicallyDeleted);
        assert!(upgraded.observed_object().content_length() > previous.observed_object().content_length());
        assert_ne!(upgraded.observed_object().content_sha256(), previous.observed_object().content_sha256());
        assert_ne!(upgraded.observed_object().body_revision(), previous.observed_object().body_revision());
        let sources = format!("{}sources/", store.paths.vector_maintenance_prefix(&resource).unwrap());
        let stale = store
            .copy_vector_maintenance_source(&resource, previous.observed_object())
            .await;
        assert!(matches!(stale, Err(TableCatalogStoreError::Invalid(message)) if message.contains("exceeds the maximum size")));
        let retained = store
            .backend
            .list_catalog_objects_page(store.catalog_bucket(), &sources, None, std::num::NonZeroUsize::new(1).unwrap())
            .await
            .unwrap();
        assert!(retained.objects.is_empty() && !retained.is_truncated);
        assert_eq!(store.maintenance_read_ref(upgraded.observed_object()).await.unwrap().data, after.data);
        let copied = store
            .copy_vector_maintenance_source(&resource, upgraded.observed_object())
            .await
            .unwrap();
        assert_eq!(copied.content_length(), upgraded.observed_object().content_length());
        assert_eq!(copied.content_sha256(), upgraded.observed_object().content_sha256());
        assert_ne!(copied.object_key(), upgraded.observed_object().object_key());
        assert_eq!(store.maintenance_read_ref(&copied).await.unwrap().data, after.data);
    });
}

async fn claim_native_job<B: TableCatalogObjectBackend>(
    store: &ObjectTableCatalogStore<B>,
    spec: VectorMaintenanceJobSpec,
) -> VectorMaintenanceWork {
    let created = store.create_vector_maintenance_job(spec.clone()).await.unwrap();
    let resource = spec.resource.identity().unwrap();
    let observed = store
        .read_vector_maintenance_resource(
            &resource,
            &Namespace::parse(&spec.resource.namespace).unwrap(),
            &CatalogName::parse(&spec.resource.name).unwrap(),
        )
        .await
        .unwrap();
    let condition = VectorMaintenanceClaimCondition::from_snapshot(&created, observed);
    let worker =
        VectorMaintenanceWorker::try_new("native-maintenance-test".into(), Uuid::new_v4(), spec.execution_identity).unwrap();
    let VectorMaintenanceClaimOutcome::Acquired(work) = store
        .claim_vector_maintenance_job(&resource, spec.job_id, condition, worker, Uuid::new_v4())
        .await
        .unwrap()
    else {
        panic!("expected native maintenance claim");
    };
    *work
}

#[test]
#[serial_test::serial]
fn object_maintenance_heartbeat_and_finish_replay_preserve_latest_update() {
    use crate::tests::prepared_commit::{native_vector_index_fixture, run_native_vector_delete_test};
    run_native_vector_delete_test("maintenance-native-replay", || async {
        let (store, original, _fixture) = native_vector_index_fixture().await;
        let entry = VectorCatalogEntry::from_entry(original).unwrap();
        let resource = entry.head().resource_identity().clone();
        let entry = store
            .enroll_vector_maintenance(
                &entry,
                vector_maintenance_enroll_commit_id(&resource, &VectorMaintenanceHeadV1::from_entry(&entry).unwrap()).unwrap(),
            )
            .await
            .unwrap();
        let resource_record =
            VectorMaintenanceResourceV1::try_new(&resource, entry.head().namespace(), entry.head().name()).unwrap();
        let spec = VectorMaintenanceJobSpec::from_semantic(
            VectorMaintenanceSemanticSpec::try_new(
                resource_record,
                VectorMaintenanceKind::AnnBuild,
                VectorMaintenanceOrigin::Periodic,
                VectorMaintenanceInputV1::try_new(Some(VectorMaintenanceHeadV1::from_entry(&entry).unwrap()), None, None)
                    .unwrap(),
                VectorMaintenanceExecutionIdentityV1::try_new("maintenance-test".into(), [9; 16]).unwrap(),
                None,
                VectorMaintenancePolicyV1::default(),
            )
            .unwrap(),
        )
        .unwrap();
        let work = claim_native_job(&store, spec).await;
        let guard = store.begin_vector_maintenance_dispatch(work.lease()).await.unwrap();
        assert!(VectorMaintenanceRecoveryOwner::new(work.lease()).complete(&guard).is_err());
        let pending_owner = VectorMaintenanceRecoveryOwner::new(work.lease());
        let pending = pending_owner.begin_native_operation(Uuid::new_v4()).unwrap();
        assert!(pending_owner.complete(&guard).is_err());
        drop(pending);
        let cancelled_owner = VectorMaintenanceRecoveryOwner::new(work.lease());
        drop(cancelled_owner.begin_native_operation(Uuid::new_v4()).unwrap());
        assert!(cancelled_owner.complete(&guard).is_err());
        let beat = store
            .heartbeat_vector_maintenance_job(&guard, *work.snapshot().job.revision())
            .await
            .unwrap();
        assert_eq!(
            beat,
            store
                .heartbeat_vector_maintenance_job(&guard, *work.snapshot().job.revision())
                .await
                .unwrap()
        );
        let observed = store
            .read_vector_maintenance_resource(&resource, entry.head().namespace(), entry.head().name())
            .await
            .unwrap();
        let reason = VectorMaintenanceNoWorkReason::NoCandidates;
        let finished = store
            .finish_vector_maintenance_job(
                &guard,
                *beat.job.revision(),
                VectorMaintenanceExecutionOutcome::NoWork {
                    observed: Box::new(observed.clone()),
                    reason,
                },
            )
            .await
            .unwrap();
        assert_eq!(finished.job.state, VectorMaintenanceJobState::Succeeded);
        let competing = VectorMaintenanceClaimCondition::from_snapshot(&beat, observed.clone());
        assert_eq!(
            competing.competing_claim(finished.job(), Uuid::new_v4(), OffsetDateTime::now_utc()),
            Some(VectorMaintenanceNotEligible::Terminal)
        );
        assert_eq!(
            finished,
            store
                .finish_vector_maintenance_job(
                    &guard,
                    *beat.job.revision(),
                    VectorMaintenanceExecutionOutcome::NoWork {
                        observed: Box::new(observed),
                        reason
                    }
                )
                .await
                .unwrap()
        );
        assert!(
            store
                .heartbeat_vector_maintenance_job(&guard, *beat.job.revision())
                .await
                .is_err()
        );
    });
}

async fn assert_published_progress<B: TableCatalogObjectBackend>(
    store: &ObjectTableCatalogStore<B>,
    entry: &VectorCatalogEntry,
    authorization: &CatalogMetadataRef,
) {
    // Discovery only reads the progress record. A dispatch read can create it on demand.
    let budget = VectorMaintenanceDiscoveryBudget::new(
        tokio_util::sync::CancellationToken::new(),
        tokio::time::Instant::now() + std::time::Duration::from_secs(60),
        NonZeroUsize::new(8).unwrap(),
    );
    let head = entry.head();
    let (items, _) = store
        .list_vector_retirement_authorities(
            head.resource_identity(),
            head.namespace(),
            head.name(),
            None,
            NonZeroU16::MIN,
            &budget,
        )
        .await
        .expect("read published retirement and initial progress")
        .into_parts();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].authorization_ref(), authorization);
    assert_eq!(items[0].state(), &Some(VectorRetirementProgressState::Authorized));
}

#[test]
#[serial_test::serial]
fn object_maintenance_retirement_publishes_exact_chain_and_rejects_reintroduction() {
    check_active_retirement(false);
}

#[test]
#[serial_test::serial]
fn object_maintenance_distributed_active_retirement_keeps_gc_lock() {
    check_active_retirement(true);
}

fn check_active_retirement(distributed_locks: bool) {
    use crate::tests::prepared_commit::{build_native_vector_index_fixture, run_native_vector_delete_test};
    run_native_vector_delete_test("maintenance-retirement", move || async move {
        let (store, original, _fixture) = build_native_vector_index_fixture(None, distributed_locks).await;
        let entry = VectorCatalogEntry::from_entry(original).unwrap();
        let resource = entry.head().resource_identity().clone();
        let entry = store
            .enroll_vector_maintenance(
                &entry,
                vector_maintenance_enroll_commit_id(&resource, &VectorMaintenanceHeadV1::from_entry(&entry).unwrap()).unwrap(),
            )
            .await
            .unwrap();
        let (operation, _) = store
            .begin_vector_operation(resource.vector_bucket().unwrap(), entry.head().namespace(), entry.head().name())
            .await
            .unwrap();
        let key = format!("{}data/orphan.bin", resource.dataset_prefix());
        let mut reader = PutObjReader::from_vec(b"retirement-fixture".to_vec());
        store
            .backend
            .store
            .put_object(
                resource.storage_bucket_id(),
                &key,
                &mut reader,
                &ObjectOptions {
                    mod_time: Some(OffsetDateTime::now_utc() - Duration::seconds(1800)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let metadata = store
            .backend
            .object_metadata(resource.storage_bucket_id(), &key)
            .await
            .unwrap()
            .unwrap();
        let target =
            VectorRetirementTargetV1::from_object_metadata(&resource, CatalogObjectKey::try_new(key.clone()).unwrap(), &metadata)
                .unwrap();
        let resource_record =
            VectorMaintenanceResourceV1::try_new(&resource, entry.head().namespace(), entry.head().name()).unwrap();
        let evidence = VectorRetirementEvidenceV1::try_new(
            resource_record.clone(),
            VectorMaintenanceHeadV1::from_entry(&entry).unwrap(),
            None,
            vec![entry.head().metadata().into()],
            vec![entry.head().metadata().into()],
            Vec::new(),
            VectorHistoryRetentionV1::All,
        )
        .unwrap();
        let prepared = store
            .prepare_vector_retirement(&operation, evidence, vec![target.clone()])
            .await
            .unwrap();
        let spec = VectorMaintenanceJobSpec::from_semantic(
            VectorMaintenanceSemanticSpec::try_new(
                resource_record,
                VectorMaintenanceKind::OrphanGc,
                VectorMaintenanceOrigin::Periodic,
                VectorMaintenanceInputV1::try_new(
                    Some(VectorMaintenanceHeadV1::from_entry(&entry).unwrap()),
                    None,
                    Some(prepared.plan_ref().into()),
                )
                .unwrap(),
                VectorMaintenanceExecutionIdentityV1::try_new("maintenance-test".into(), [8; 16]).unwrap(),
                None,
                VectorMaintenancePolicyV1::default(),
            )
            .unwrap(),
        )
        .unwrap();
        drop(operation);
        let work = claim_native_job(&store, spec).await;
        let dispatch = store.begin_vector_maintenance_dispatch(work.lease()).await.unwrap();
        let authorization = store
            .publish_vector_retirement(
                &dispatch,
                prepared,
                Uuid::new_v4(),
                Uuid::new_v4(),
                CatalogCommitId::try_new(Uuid::new_v4().to_string()).unwrap(),
            )
            .await
            .unwrap();
        assert_published_progress(&store, &entry, &authorization).await;
        let current = store
            .read_vector_maintenance_resource(&resource, entry.head().namespace(), entry.head().name())
            .await
            .unwrap();
        assert_eq!(current.maintenance.as_ref().unwrap().retirement_count, 1);
        assert_eq!(current.maintenance.as_ref().unwrap().retirement_tip, Some((&authorization).into()));
        assert_eq!(
            store
                .read_vector_retirement_authorization_with_guard(&dispatch)
                .await
                .unwrap(),
            Some(authorization.clone())
        );
        let (operation, head) = store
            .begin_vector_operation(resource.vector_bucket().unwrap(), entry.head().namespace(), entry.head().name())
            .await
            .unwrap();
        let refs = vec![
            CatalogManagedObjectIdentity::try_new(
                head.head().metadata().object_key().clone(),
                head.head().metadata().body_revision().unwrap(),
            )
            .unwrap(),
            CatalogManagedObjectIdentity::try_new(
                CatalogObjectKey::try_new(key.clone()).unwrap(),
                CatalogBodyRevision::try_new(target.body_revision).unwrap(),
            )
            .unwrap(),
        ];
        assert!(matches!(
            store
                .validate_vector_references_with_guard(&operation, head.head().metadata(), &refs)
                .await,
            Err(TableCatalogStoreError::Conflict(_))
        ));
        drop(operation);
        let progress = store
            .read_vector_retirement_progress(&dispatch, &authorization)
            .await
            .unwrap();
        let id = Uuid::new_v4();
        let VectorRetirementDispatchAdmission::Ready(permit) = store
            .begin_vector_retirement_delete(&dispatch, &authorization, 0, progress.revision, id)
            .await
            .unwrap()
        else {
            panic!("expected exact retirement permit");
        };
        assert_eq!(permit.target(), &target);
        assert_eq!(permit.dispatch_id(), &id);
        let in_flight = store
            .read_vector_retirement_progress(&dispatch, &authorization)
            .await
            .unwrap();
        assert!(matches!(
            store
                .begin_vector_retirement_delete(&dispatch, &authorization, 0, in_flight.revision, id)
                .await
                .unwrap(),
            VectorRetirementDispatchAdmission::NeedsRecovery
        ));
        let unknown = store
            .record_vector_retirement_delete(
                &dispatch,
                &authorization,
                0,
                id,
                in_flight.revision,
                VectorRetirementDeleteObservation::Unknown(VectorMaintenanceFailureCode::UnknownOutcome),
            )
            .await
            .unwrap();
        assert_eq!(unknown.targets[0].state, VectorRetirementTargetState::Unknown);
        assert_eq!(
            unknown,
            store
                .record_vector_retirement_delete(
                    &dispatch,
                    &authorization,
                    0,
                    id,
                    in_flight.revision,
                    VectorRetirementDeleteObservation::Unknown(VectorMaintenanceFailureCode::UnknownOutcome)
                )
                .await
                .unwrap()
        );
        assert!(
            store
                .backend
                .object_metadata(resource.storage_bucket_id(), &key)
                .await
                .unwrap()
                .is_some()
        );
        drop(permit);
        drop(dispatch);
        let budget = VectorMaintenanceDiscoveryBudget::new(
            tokio_util::sync::CancellationToken::new(),
            tokio::time::Instant::now() + std::time::Duration::from_secs(60),
            NonZeroUsize::new(3).unwrap(),
        );
        let (items, cursor) = store
            .list_vector_retirement_authorities(
                &resource,
                entry.head().namespace(),
                entry.head().name(),
                None,
                NonZeroU16::new(1).unwrap(),
                &budget,
            )
            .await
            .unwrap()
            .into_parts();
        assert!(items.is_empty());
        let cursor = cursor.unwrap();
        assert_eq!(cursor.resource(), &resource);
        assert_eq!(cursor.binding(), current.maintenance.as_ref());
        assert_eq!(cursor.next(), Some(&CatalogMetadataRefRecordV1::from(&authorization)));
        let budget = VectorMaintenanceDiscoveryBudget::new(
            tokio_util::sync::CancellationToken::new(),
            tokio::time::Instant::now() + std::time::Duration::from_secs(60),
            NonZeroUsize::new(8).unwrap(),
        );
        let (items, next) = store
            .list_vector_retirement_authorities(
                &resource,
                entry.head().namespace(),
                entry.head().name(),
                Some(&cursor),
                NonZeroU16::new(1).unwrap(),
                &budget,
            )
            .await
            .unwrap()
            .into_parts();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].authorization_ref(), &authorization);
        assert!(next.is_none());
        let recovered_identity = VectorMaintenanceExecutionIdentityV1::try_new("maintenance-test".into(), [10; 16]).unwrap();
        let recovery_spec = VectorMaintenanceJobSpec::from_semantic(
            VectorMaintenanceSemanticSpec::try_new(
                VectorMaintenanceResourceV1::try_new(&resource, entry.head().namespace(), entry.head().name()).unwrap(),
                VectorMaintenanceKind::DeleteRecovery,
                VectorMaintenanceOrigin::Recovery,
                VectorMaintenanceInputV1::try_new(
                    None,
                    Some(
                        VectorMaintenanceSourceV1::try_new(
                            VectorMaintenanceSourceKind::RetirementAuthorization,
                            (&authorization).into(),
                        )
                        .unwrap(),
                    ),
                    None,
                )
                .unwrap(),
                recovered_identity,
                None,
                VectorMaintenancePolicyV1::default(),
            )
            .unwrap(),
        )
        .unwrap();
        let recovery = claim_native_job(&store, recovery_spec).await;
        assert!(
            store
                .inspect_vector_retirement_job_recovery(
                    &resource,
                    recovery.lease().job_id(),
                    *recovery.snapshot().job.revision(),
                    recovery.lease().execution_identity()
                )
                .await
                .is_err(),
            "a live Running lease cannot enter recovery inspection"
        );
        let recovery_guard = store.begin_vector_maintenance_dispatch(recovery.lease()).await.unwrap();
        // Reproduce the lock race deterministically with an obsolete prior
        // owner set. The stale owner must be dropped and the actual one held.
        let actual = recovery_guard.inner.prior_dispatch_jobs.clone();
        assert!(actual.contains(&work.lease().job_id()));
        let lifecycle = recovery_guard.lifecycle_owner();
        drop(recovery_guard);
        let recovery_guard = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            store.lock_recovery_dispatch_set(
                recovery.lease(),
                recovery.snapshot().job(),
                lifecycle,
                BTreeSet::from([Uuid::new_v4()]),
            ),
        )
        .await
        .expect("old locks released before reacquisition")
        .expect("recover changed dispatch set");
        assert_eq!(recovery_guard.inner.prior_dispatch_jobs, actual);
        assert!(!recovery_guard.inner.prior_dispatch_owners.is_empty());
        recovery_guard.check_held().expect("current dispatch protected");
        assert_eq!(
            store
                .read_vector_retirement_authorization_with_guard(&recovery_guard)
                .await
                .unwrap(),
            Some(authorization.clone())
        );
        let mut requests = store.prepare_vector_retirement_recovery(&recovery_guard).await.unwrap();
        assert_eq!(requests.len(), 1);
        let observed = store
            .backend
            .object_metadata(resource.storage_bucket_id(), &key)
            .await
            .unwrap();
        assert!(
            VectorRetirementReadmissionEvidence::try_from_native_recovery(requests.remove(0), [0, 0, 0], observed, None).is_err()
        );
        let preserved = store
            .read_vector_retirement_progress(&recovery_guard, &authorization)
            .await
            .unwrap();
        assert_eq!(preserved, unknown);

        let unresolved = store
            .finish_vector_maintenance_job(
                &recovery_guard,
                *recovery.snapshot().job.revision(),
                VectorMaintenanceExecutionOutcome::Unknown {
                    reason: VectorMaintenanceFailureCode::UnknownOutcome,
                },
            )
            .await
            .unwrap();
        drop(recovery_guard);
        let inspection = store
            .inspect_vector_retirement_job_recovery(
                &resource,
                unresolved.job.job_id,
                unresolved.job.revision,
                &unresolved.job.execution_identity,
            )
            .await
            .unwrap();
        assert_eq!(inspection.job(), &unresolved);
        assert_eq!(inspection.progress(), &unknown);
        assert_eq!(inspection.requests().len(), 1);
        assert!(inspection.merge_owned_completions(&[]).is_err());
        assert!(
            store
                .resolve_vector_retirement_job_recovery(inspection.clone(), Vec::new(), None)
                .await
                .is_err()
        );
        assert_eq!(
            store
                .read_vector_maintenance_job(&resource, unresolved.job.job_id)
                .await
                .unwrap()
                .unwrap(),
            unresolved
        );
        assert!(
            store
                .inspect_vector_retirement_job_recovery(
                    &resource,
                    unresolved.job.job_id,
                    Uuid::new_v4(),
                    &unresolved.job.execution_identity
                )
                .await
                .is_err()
        );
        assert!(
            store
                .inspect_vector_retirement_job_recovery(
                    &resource,
                    unresolved.job.job_id,
                    unresolved.job.revision,
                    &VectorMaintenanceExecutionIdentityV1::try_new("maintenance-test".into(), [11; 16]).unwrap()
                )
                .await
                .is_err()
        );
        let condition = VectorMaintenanceClaimCondition::from_snapshot(&unresolved, inspection.resource().clone());
        let worker = VectorMaintenanceWorker::try_new(
            "recovery-inspection".into(),
            Uuid::new_v4(),
            unresolved.job.execution_identity.clone(),
        )
        .unwrap();
        assert!(matches!(
            store
                .claim_vector_maintenance_job(&resource, unresolved.job.job_id, condition, worker, Uuid::new_v4())
                .await
                .unwrap(),
            VectorMaintenanceClaimOutcome::NotEligible(VectorMaintenanceNotEligible::RecoveryRequired)
        ));
        let mut manual = unresolved.job.clone();
        manual.state = VectorMaintenanceJobState::ManualReview;
        manual.finished_at = Some(maintenance_now());
        maintenance_stamp(
            &mut manual,
            "RECOVER",
            Some(unresolved.job.revision),
            serde_json::json!({"fixture":"manual-review"}),
        )
        .unwrap();
        let path = store.paths.vector_maintenance_job_path(&resource, manual.job_id).unwrap();
        store
            .backend
            .put_object(
                RUSTFS_META_BUCKET,
                &path,
                encode_vector_maintenance_record(&manual).unwrap(),
                TableCatalogPutPrecondition::IfMatch(unresolved.etag.clone()),
            )
            .await
            .unwrap();
        let inspected = store
            .inspect_vector_retirement_job_recovery(&resource, manual.job_id, manual.revision, &manual.execution_identity)
            .await
            .unwrap();
        assert_eq!(inspected.job().job(), &manual);
        let worker =
            VectorMaintenanceWorker::try_new("recovery-inspection".into(), Uuid::new_v4(), manual.execution_identity.clone())
                .unwrap();
        let condition = VectorMaintenanceClaimCondition::from_snapshot(inspected.job(), inspected.resource().clone());
        assert!(matches!(
            store
                .claim_vector_maintenance_job(&resource, manual.job_id, condition, worker, Uuid::new_v4())
                .await
                .unwrap(),
            VectorMaintenanceClaimOutcome::NotEligible(VectorMaintenanceNotEligible::Terminal)
        ));
        assert!(
            store
                .resolve_vector_retirement_job_recovery(inspected, Vec::new(), None)
                .await
                .is_err()
        );
        assert_eq!(
            store
                .read_vector_maintenance_job(&resource, manual.job_id)
                .await
                .unwrap()
                .unwrap()
                .job(),
            &manual
        );
        let manual_snapshot = store
            .read_vector_maintenance_job(&resource, manual.job_id)
            .await
            .unwrap()
            .unwrap();
        let mut expired = manual.clone();
        expired.state = VectorMaintenanceJobState::Running;
        expired.failure = None;
        expired.finished_at = None;
        let expires_at = OffsetDateTime::now_utc() - Duration::seconds(1);
        let heartbeat_at = expires_at - Duration::seconds(expired.policy.lease_timeout_seconds as i64);
        let lease = expired.lease.as_mut().unwrap();
        lease.claimed_at = maintenance_format_time(heartbeat_at);
        lease.heartbeat_at = maintenance_format_time(heartbeat_at);
        lease.expires_at = maintenance_format_time(expires_at);
        expired.created_at = maintenance_format_time(heartbeat_at);
        expired.updated_at = maintenance_format_time(heartbeat_at);
        maintenance_stamp(
            &mut expired,
            "RECOVER",
            Some(manual.revision),
            serde_json::json!({"fixture":"expired-running"}),
        )
        .unwrap();
        store
            .backend
            .put_object(
                RUSTFS_META_BUCKET,
                &path,
                encode_vector_maintenance_record(&expired).unwrap(),
                TableCatalogPutPrecondition::IfMatch(manual_snapshot.etag),
            )
            .await
            .unwrap();
        let inspection = store
            .inspect_vector_retirement_job_recovery(&resource, expired.job_id, expired.revision, &expired.execution_identity)
            .await
            .unwrap();
        assert_eq!(inspection.job().job(), &expired);
        let condition = VectorMaintenanceClaimCondition::from_snapshot(inspection.job(), inspection.resource().clone());
        let worker =
            VectorMaintenanceWorker::try_new("recovery-inspection".into(), Uuid::new_v4(), expired.execution_identity.clone())
                .unwrap();
        assert!(matches!(
            store
                .claim_vector_maintenance_job(&resource, expired.job_id, condition, worker, Uuid::new_v4())
                .await
                .unwrap(),
            VectorMaintenanceClaimOutcome::NotEligible(VectorMaintenanceNotEligible::RecoveryRequired)
        ));
        assert!(
            store
                .resolve_vector_retirement_job_recovery(inspection, Vec::new(), None)
                .await
                .is_err(),
            "lease expiry does not establish original owner completion"
        );
        assert_eq!(
            store
                .read_vector_maintenance_job(&resource, expired.job_id)
                .await
                .unwrap()
                .unwrap()
                .job(),
            &expired
        );
    });
}

async fn persist_observer_test_result<B: TableCatalogObjectBackend>(
    store: &ObjectTableCatalogStore<B>,
    observed: &VectorMaintenanceJobSnapshot,
    result: &VectorMaintenanceResultV1,
) -> VectorMaintenanceJobSnapshot {
    let resource = observed.job.resource.identity().unwrap();
    let bytes = encode_vector_maintenance_record(result).unwrap();
    let digest = hex_simd::encode_to_string(Sha256::digest(&bytes), hex_simd::AsciiCase::Lower);
    let path = format!(
        "{}results/{}/attempt-{}/{digest}.json",
        store.paths.vector_maintenance_prefix(&resource).unwrap(),
        table_catalog_path_hash(&observed.job.job_id.to_string()),
        observed.job.attempt
    );
    if let Some(existing) = store.backend.read_object(store.catalog_bucket(), &path).await.unwrap() {
        assert_eq!(existing.data, bytes);
    } else {
        store
            .backend
            .put_object(store.catalog_bucket(), &path, bytes, TableCatalogPutPrecondition::IfAbsent)
            .await
            .unwrap();
    }
    let object = store
        .backend
        .read_object(store.catalog_bucket(), &path)
        .await
        .unwrap()
        .unwrap();
    let reference = CatalogMetadataRef::from_read(CatalogObjectKey::try_new(path).unwrap(), &object).unwrap();
    let mut changed = observed.job.clone();
    changed.result_ref = Some((&reference).into());
    store
        .backend
        .put_object(
            store.catalog_bucket(),
            observed.observed_object.object_key().as_str(),
            encode_vector_maintenance_record(&changed).unwrap(),
            TableCatalogPutPrecondition::IfMatch(observed.etag.clone()),
        )
        .await
        .unwrap();
    let actual = store
        .read_vector_maintenance_job(&resource, changed.job_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(actual.job, changed);
    actual
}

async fn assert_partial_compaction_observer_references<B: TableCatalogObjectBackend>(
    store: &ObjectTableCatalogStore<B>,
    recovered: &VectorMaintenanceJobSnapshot,
    result: &VectorMaintenanceResultV1,
    original_log: &CatalogMetadataRef,
) {
    let resource = recovered.job.resource.identity().unwrap();
    let snapshot = store
        .read_vector_maintenance_resource(
            &resource,
            &Namespace::parse(&recovered.job.resource.namespace).unwrap(),
            &CatalogName::parse(&recovered.job.resource.name).unwrap(),
        )
        .await
        .unwrap();
    let guard = store.begin_vector_maintenance_resource_operation(&snapshot).await.unwrap();
    let mut observed = store
        .read_vector_maintenance_test_job_with_guard(&guard, recovered.job.job_id)
        .await
        .unwrap()
        .unwrap();
    let evidence = store
        .inspect_vector_maintenance_evidence_with_guard(&guard, &observed)
        .await
        .expect("PartialRecovered must preserve the observed original Compaction result");
    assert_eq!(evidence.job, recovered.job);
    assert_eq!(evidence.result.unwrap().result, *result);
    let reference = CatalogMetadataRef::try_from(result.stages[0].commit_ref.as_ref().unwrap()).unwrap();
    let prefix = store.paths.vector_maintenance_prefix(&resource).unwrap();
    assert_eq!(
        reference.object_key().as_str(),
        format!("{prefix}sources/{}.json", reference.content_sha256().to_hex())
    );
    let copied = store.maintenance_read_ref(&reference).await.unwrap();
    let original = store.maintenance_read_ref(original_log).await.unwrap();
    assert_eq!(copied.data, original.data);
    assert_eq!(result.stages[0].outcome, VectorMaintenanceStageOutcome::Committed);
    assert_eq!(result.stages[1].outcome, VectorMaintenanceStageOutcome::NotPrepared);

    // Persist valid native bytes and exact references so rejection exercises the stage path check.
    let wrong_digest_path = format!("{prefix}sources/{}.json", "0".repeat(64));
    assert_ne!(wrong_digest_path, reference.object_key().as_str());
    let foreign_path = format!(
        "{}resources/{}/maintenance/v1/sources/{}.json",
        store.paths.table_bucket_root_prefix(resource.storage_bucket_id()),
        table_catalog_path_hash(&Uuid::new_v4().to_string()),
        reference.content_sha256().to_hex()
    );
    for path in [wrong_digest_path, foreign_path] {
        store
            .backend
            .put_object(store.catalog_bucket(), &path, copied.data.clone(), TableCatalogPutPrecondition::IfAbsent)
            .await
            .unwrap();
        let bytes = store
            .backend
            .read_object(store.catalog_bucket(), &path)
            .await
            .unwrap()
            .unwrap();
        let exact = CatalogMetadataRef::from_read(CatalogObjectKey::try_new(path).unwrap(), &bytes).unwrap();
        let mut altered = result.clone();
        altered.stages[0].commit_ref = Some((&exact).into());
        observed = persist_observer_test_result(store, &observed, &altered).await;
        assert!(matches!(
            store.inspect_vector_maintenance_evidence_with_guard(&guard, &observed).await,
            Err(TableCatalogStoreError::Invalid(message)) if message == "result stage reference is outside its deterministic path"
        ));
    }
    let mut altered = result.clone();
    let different_candidate = altered.stages[0].expected_head.as_ref().unwrap().binding.metadata.clone();
    assert_ne!(altered.stages[0].candidate.as_ref(), Some(&different_candidate));
    altered.stages[0].candidate = Some(different_candidate);
    observed = persist_observer_test_result(store, &observed, &altered).await;
    assert!(matches!(
        store.inspect_vector_maintenance_evidence_with_guard(&guard, &observed).await,
        Err(TableCatalogStoreError::Invalid(message)) if message == "result stage log and candidate differ"
    ));

    let mut direct = result.clone();
    direct.stages[0].commit_ref = Some(original_log.into());
    observed = persist_observer_test_result(store, &observed, &direct).await;
    assert_eq!(
        store
            .inspect_vector_maintenance_evidence_with_guard(&guard, &observed)
            .await
            .unwrap()
            .result
            .unwrap()
            .result,
        direct
    );
    observed = persist_observer_test_result(store, &observed, result).await;
    assert_eq!(observed.job, recovered.job);
    assert_eq!(
        store
            .inspect_vector_maintenance_evidence_with_guard(&guard, &observed)
            .await
            .unwrap()
            .result
            .unwrap()
            .result,
        *result
    );
    assert_eq!(store.read_vector_maintenance_resource_with_guard(&guard).await.unwrap(), snapshot);
}

#[test]
#[serial_test::serial]
fn object_maintenance_recovers_partial_compaction_without_repeating_reservation() {
    use crate::tests::prepared_commit::{native_vector_index_fixture, run_native_vector_delete_test};
    run_native_vector_delete_test("maintenance-partial-compaction", || async {
        let (store, original, _fixture) = native_vector_index_fixture().await;
        let entry = VectorCatalogEntry::from_entry(original).unwrap();
        let resource = entry.head().resource_identity().clone();
        let entry = store
            .enroll_vector_maintenance(
                &entry,
                vector_maintenance_enroll_commit_id(&resource, &VectorMaintenanceHeadV1::from_entry(&entry).unwrap()).unwrap(),
            )
            .await
            .unwrap();
        let base = VectorMaintenanceHeadV1::from_entry(&entry).unwrap();
        let resource_record =
            VectorMaintenanceResourceV1::try_new(&resource, entry.head().namespace(), entry.head().name()).unwrap();
        let identity = VectorMaintenanceExecutionIdentityV1::try_new("maintenance-test".into(), [6; 16]).unwrap();
        let spec = VectorMaintenanceJobSpec::from_semantic(
            VectorMaintenanceSemanticSpec::try_new(
                resource_record.clone(),
                VectorMaintenanceKind::Compaction,
                VectorMaintenanceOrigin::Periodic,
                VectorMaintenanceInputV1::try_new(Some(base.clone()), None, None).unwrap(),
                identity.clone(),
                None,
                VectorMaintenancePolicyV1::default(),
            )
            .unwrap(),
        )
        .unwrap();
        let work = claim_native_job(&store, spec).await;
        let dispatch = store.begin_vector_maintenance_dispatch(work.lease()).await.unwrap();
        let operation = store
            .begin_vector_operation_with_lifecycle(
                resource.vector_bucket().unwrap(),
                entry.head().namespace(),
                entry.head().name(),
                dispatch.lifecycle_owner(),
            )
            .await
            .unwrap();
        let reserve_id =
            vector_maintenance_stage_commit_id(work.lease().job_id(), work.lease().attempt(), "reserve-fragments").unwrap();
        let rewrite_id = vector_maintenance_stage_commit_id(work.lease().job_id(), work.lease().attempt(), "rewrite").unwrap();
        let original_bytes = store
            .backend
            .read_object(resource.storage_bucket_id(), entry.head().metadata().object_key().as_str())
            .await
            .unwrap()
            .unwrap();
        let candidate_key =
            CatalogObjectKey::try_new(format!("{}_versions/{}/2.manifest", resource.dataset_prefix(), reserve_id.as_str()))
                .unwrap();
        store
            .backend
            .put_object(
                resource.storage_bucket_id(),
                candidate_key.as_str(),
                original_bytes.data,
                TableCatalogPutPrecondition::IfAbsent,
            )
            .await
            .unwrap();
        let candidate_bytes = store
            .backend
            .read_object(resource.storage_bucket_id(), candidate_key.as_str())
            .await
            .unwrap()
            .unwrap();
        let candidate = CatalogMetadataRef::from_read(candidate_key.clone(), &candidate_bytes).unwrap();
        let descriptor = CatalogFormatDescriptor::try_new(
            1,
            CatalogFormat::Lance,
            entry.head().format_descriptor().format_version(),
            candidate.clone(),
            entry.head().format_descriptor().payload().to_vec(),
        )
        .unwrap();
        let proof = store
            .validate_vector_references_with_guard(
                &operation,
                &candidate,
                &[CatalogManagedObjectIdentity::try_new(candidate_key, candidate.body_revision().unwrap()).unwrap()],
            )
            .await
            .unwrap();
        let prepared = PreparedCatalogCommit::try_from_validated_parts(
            CatalogCommitParts {
                resource_identity: resource.clone(),
                namespace: entry.head().namespace().clone(),
                name: entry.head().name().clone(),
                expected_head: entry.head().expected_head(),
                commit_id: reserve_id.clone(),
                operation: "reserve-fragments".into(),
                idempotency_key: None,
                writer: None,
            },
            candidate.clone(),
            descriptor,
            CatalogEntryUpdates::try_new(Some(entry.entry.warehouse_location.clone()), Some(entry.entry.format_version)).unwrap(),
            Vec::new(),
        )
        .unwrap()
        .with_retirement_validation(proof)
        .unwrap();
        let published = store
            .commit_vector_prepared_with_guard(&operation, prepared, entry.definition())
            .await
            .unwrap();
        let reserve_head = VectorMaintenanceHeadV1::from_catalog_entry(&published.table).unwrap();
        dispatch.check_held().unwrap();
        let completion = VectorMaintenanceOwnedCompletion::try_from_completed_operations(
            work.lease(),
            vec![Uuid::parse_str(reserve_id.as_str()).unwrap()],
            Vec::new(),
        )
        .unwrap();
        drop(operation);
        let original = store
            .finish_vector_maintenance_job(
                &dispatch,
                *work.snapshot().job.revision(),
                VectorMaintenanceExecutionOutcome::Unknown {
                    reason: VectorMaintenanceFailureCode::PartialPublication,
                },
            )
            .await
            .unwrap();
        drop(dispatch);
        let original_source = store
            .copy_vector_maintenance_source(&resource, original.observed_object())
            .await
            .unwrap();
        let recovery_spec = VectorMaintenanceJobSpec::from_semantic(
            VectorMaintenanceSemanticSpec::try_new(
                resource_record.clone(),
                VectorMaintenanceKind::CommitRecovery,
                VectorMaintenanceOrigin::Recovery,
                VectorMaintenanceInputV1::try_new(
                    None,
                    Some(
                        VectorMaintenanceSourceV1::try_new(
                            VectorMaintenanceSourceKind::MaintenanceJob,
                            (&original_source).into(),
                        )
                        .unwrap(),
                    ),
                    None,
                )
                .unwrap(),
                identity,
                None,
                VectorMaintenancePolicyV1::default(),
            )
            .unwrap(),
        )
        .unwrap();
        let recovery = claim_native_job(&store, recovery_spec).await;
        let recovery_guard = store.begin_vector_maintenance_dispatch(recovery.lease()).await.unwrap();
        let (_, log_ref) = store
            .read_vector_maintenance_stage_commit(&recovery_guard, &original, "reserve-fragments")
            .await
            .unwrap()
            .unwrap();
        let log_copy = store
            .copy_vector_maintenance_source_with_guard(&recovery_guard, &log_ref)
            .await
            .unwrap();
        let stages = vec![
            VectorMaintenanceStageResultV1::try_new(
                "reserve-fragments".into(),
                reserve_id,
                Some(base),
                Some((&candidate).into()),
                VectorMaintenanceStageOutcome::Committed,
                Some((&log_copy).into()),
            )
            .unwrap(),
            VectorMaintenanceStageResultV1::try_new(
                "rewrite".into(),
                rewrite_id.clone(),
                Some(reserve_head.clone()),
                None,
                VectorMaintenanceStageOutcome::NotPrepared,
                None,
            )
            .unwrap(),
        ];
        let evidence = PreparedVectorMaintenanceRecovery::try_from_verified_parts(
            original_source,
            recovery.lease().clone(),
            stages,
            completion,
        )
        .unwrap()
        .with_absent_candidates(vec![
            VectorMaintenanceAbsentStageCandidate::try_new(
                "rewrite".into(),
                CatalogObjectKey::try_new(format!("{}_versions/{}/3.manifest", resource.dataset_prefix(), rewrite_id.as_str()))
                    .unwrap(),
            )
            .unwrap(),
        ])
        .unwrap();
        let recovered = store
            .recover_vector_maintenance_job(&recovery_guard, &original, evidence)
            .await
            .unwrap();
        assert_eq!(recovered.job.state, VectorMaintenanceJobState::PartialRecovered);
        assert_eq!(recovered.job.failure, Some(VectorMaintenanceFailureCode::PartialPublication));
        assert_eq!(recovered.job.spec(), original.job.spec());
        assert!(recovered.job.next_retry_at.is_none());
        let result = store
            .maintenance_read_ref(&CatalogMetadataRef::try_from(recovered.job.result_ref.as_ref().unwrap()).unwrap())
            .await
            .unwrap();
        let result = decode_vector_maintenance_record::<VectorMaintenanceResultV1>(&result.data).unwrap();
        assert_eq!(result.effect, VectorMaintenanceResultEffect::PartialRecovered);
        assert_eq!(result.recorded_by_job_id, recovery.lease().job_id());
        let current = store
            .read_vector_maintenance_resource(&resource, entry.head().namespace(), entry.head().name())
            .await
            .unwrap();
        assert_eq!(current.head, Some(reserve_head));
        let replay = store
            .read_vector_maintenance_completed_original_with_guard(&recovery_guard)
            .await
            .unwrap()
            .unwrap();
        let replay = store.maintenance_read_ref(&replay).await.unwrap();
        assert_eq!(
            decode_vector_maintenance_record::<VectorMaintenanceJobV1>(&replay.data).unwrap(),
            recovered.job
        );
        drop(recovery_guard);
        assert_partial_compaction_observer_references(&store, &recovered, &result, &log_ref).await;

        let ordinary_spec = VectorMaintenanceJobSpec::from_semantic(
            VectorMaintenanceSemanticSpec::try_new(
                VectorMaintenanceResourceV1::try_new(&resource, entry.head().namespace(), entry.head().name()).unwrap(),
                VectorMaintenanceKind::CommitRecovery,
                VectorMaintenanceOrigin::Recovery,
                VectorMaintenanceInputV1::try_new(
                    None,
                    Some(VectorMaintenanceSourceV1::try_new(VectorMaintenanceSourceKind::CommitLog, (&log_copy).into()).unwrap()),
                    None,
                )
                .unwrap(),
                VectorMaintenanceExecutionIdentityV1::try_new("maintenance-test".into(), [6; 16]).unwrap(),
                None,
                VectorMaintenancePolicyV1::default(),
            )
            .unwrap(),
        )
        .unwrap();
        let ordinary = claim_native_job(&store, ordinary_spec).await;
        let guard = store.begin_vector_maintenance_dispatch(ordinary.lease()).await.unwrap();
        let operation = store
            .begin_vector_operation_with_lifecycle(
                resource.vector_bucket().unwrap(),
                entry.head().namespace(),
                entry.head().name(),
                guard.lifecycle_owner(),
            )
            .await
            .unwrap();
        let (log, parts) = store
            .read_vector_maintenance_commit_source_with_operation_guard(&guard, &operation)
            .await
            .unwrap();
        let binding = log.vector_commit_binding.as_ref().unwrap();
        let proof = store
            .validate_vector_references_with_guard(
                &operation,
                &candidate,
                &[
                    CatalogManagedObjectIdentity::try_new(candidate.object_key().clone(), candidate.body_revision().unwrap())
                        .unwrap(),
                ],
            )
            .await
            .unwrap();
        let prepared = PreparedCatalogCommit::try_from_validated_parts(
            parts,
            candidate.clone(),
            CatalogFormatDescriptor::try_from(&binding.descriptor).unwrap(),
            CatalogEntryUpdates::try_new(Some(entry.entry.warehouse_location.clone()), Some(entry.entry.format_version)).unwrap(),
            Vec::new(),
        )
        .unwrap()
        .with_retirement_validation(proof)
        .unwrap();
        let result = store
            .finalize_vector_maintenance_commit_with_operation_guard(&guard, &operation, prepared.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            store
                .finalize_vector_maintenance_commit_with_operation_guard(&guard, &operation, prepared)
                .await
                .unwrap(),
            Some(result.clone())
        );
        let saved = store.maintenance_read_ref(&result).await.unwrap();
        let saved: CommitLogEntry = serde_json::from_slice(&saved.data).unwrap();
        assert_eq!(saved.status, CommitLogStatus::Committed);
        assert_eq!(saved.commit_id, log.commit_id);
        let current = store.read_vector_maintenance_resource_with_guard(&operation).await.unwrap();
        assert_eq!(current.head, Some(VectorMaintenanceHeadV1::from_catalog_entry(&published.table).unwrap()));
    });
}

#[test]
fn object_maintenance_retirement_enforces_modification_age_and_unknown_time() {
    let now = OffsetDateTime::UNIX_EPOCH + Duration::seconds(3000);
    let mut target = VectorRetirementTargetV1 {
        object_key: ".rustfs-table/22222222-2222-4222-8222-222222222222/dataset/data/fixture".into(),
        body_revision: Uuid::new_v4(),
        mod_time: Some(VectorObjectTimeV1::from_time(now - Duration::seconds(900))),
        content_length: 1,
        etag: None,
        version_id: None,
        delete_marker: false,
    };
    assert!(vector_retirement_target_is_old_enough(&target, VectorHistoryRetentionV1::All, now).unwrap());
    target.mod_time = Some(VectorObjectTimeV1::from_time(now - Duration::seconds(899)));
    assert!(!vector_retirement_target_is_old_enough(&target, VectorHistoryRetentionV1::All, now).unwrap());
    target.mod_time = Some(VectorObjectTimeV1::from_time(now - Duration::seconds(1000)));
    assert!(
        !vector_retirement_target_is_old_enough(
            &target,
            VectorHistoryRetentionV1::Last {
                count: 1,
                min_age_seconds: 1800
            },
            now
        )
        .unwrap()
    );
    target.mod_time = Some(VectorObjectTimeV1::from_time(now - Duration::seconds(3599)));
    assert!(
        !vector_retirement_target_is_old_enough(&target, VectorHistoryRetentionV1::default_active_sliding_window(), now).unwrap()
    );
    target.mod_time = Some(VectorObjectTimeV1::from_time(now - Duration::seconds(3600)));
    assert!(
        vector_retirement_target_is_old_enough(&target, VectorHistoryRetentionV1::default_active_sliding_window(), now).unwrap()
    );
    target.mod_time = None;
    assert!(!vector_retirement_target_is_old_enough(&target, VectorHistoryRetentionV1::All, now).unwrap());
}

#[tokio::test]
async fn vector_history_rejects_receipt_tokens_at_generation_one() {
    let mut fixture = prepared_v3_fixture().await;
    for token in ["vector-abc", "delete-abc"] {
        fixture.entry.version_token = token.into();
        let logs: &[CommitLogEntry] = &[];
        assert!(vector_committed_history_versions(&fixture.entry, logs).is_err());
        assert!(
            fixture
                .store
                .walk_vector_history(&fixture.entry, |_, _| Ok(()))
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn vector_history_rejects_v4_without_enrollment_before_and_after_tag_update() {
    let mut fixture = prepared_v3_fixture().await;
    fixture.entry.version = 4;
    fixture.entry.vector_maintenance_binding = Some(VectorMaintenanceBindingV1::empty());
    let namespace = Namespace::parse(&fixture.entry.namespace).expect("namespace");
    let name = CatalogName::parse(&fixture.entry.table).expect("name");
    let store = &fixture.store;
    let path = store.paths.table_entry_path(&fixture.entry.table_bucket, &namespace, &name);
    fixture
        .backend
        .seed_object(RUSTFS_META_BUCKET, &path, serde_json::to_vec(&fixture.entry).expect("encode v4 entry"))
        .await;
    let (guard, entry) = store
        .begin_vector_operation(&fixture.bucket, &namespace, &name)
        .await
        .expect("guard");
    assert_eq!(entry.entry.generation, 1);
    let check_history = async |entry: &VectorCatalogEntry| {
        assert!(matches!(
            store.read_committed_history_with_guard(&guard, entry.head()).await,
            Err(TableCatalogStoreError::Invalid(_))
        ));
        assert!(matches!(
            store.read_vector_maintenance_history_with_guard(&guard).await,
            Err(TableCatalogStoreError::Invalid(_))
        ));
    };
    check_history(&entry).await;
    let tagged = store
        .update_vector_tags_with_guard(
            &guard,
            &entry,
            VectorTagUpdate::Set(BTreeMap::from([("team".into(), "search".into())])),
            CatalogCommitId::try_new(Uuid::new_v4().to_string()).expect("tag ID"),
        )
        .await
        .expect("publish tag update");
    assert_eq!(tagged.entry.generation, 2);
    check_history(&tagged).await;
}

#[tokio::test]
async fn vector_history_accepts_enrollment_followed_by_v4_tag_update() {
    let (fixture, _) = maintenance_fixture().await;
    let store = &fixture.store;
    let namespace = Namespace::parse(&fixture.entry.namespace).expect("namespace");
    let name = CatalogName::parse(&fixture.entry.table).expect("name");
    let (guard, entry) = store
        .begin_vector_operation(&fixture.bucket, &namespace, &name)
        .await
        .expect("guard");
    let tagged = store
        .update_vector_tags_with_guard(
            &guard,
            &entry,
            VectorTagUpdate::Set(BTreeMap::from([("team".into(), "search".into())])),
            CatalogCommitId::try_new(Uuid::new_v4().to_string()).expect("tag ID"),
        )
        .await
        .expect("publish tag update");
    let history = store
        .read_committed_history_with_guard(&guard, tagged.head())
        .await
        .expect("tag update, enrollment and initial version");
    assert_eq!(history.versions().len(), 3);
    assert!(history.versions()[2].commit_id().is_none());
    let retained = store
        .read_vector_maintenance_history_with_guard(&guard)
        .await
        .expect("GC history");
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].metadata(), &fixture.initial);
}

#[tokio::test]
async fn object_maintenance_history_rejects_bytes_before_decoding() {
    let fixture = prepared_v3_fixture().await;
    let prefix = fixture
        .store
        .paths
        .commit_log_entries_prefix(&fixture.entry.table_bucket, &fixture.entry.table_id);
    let path = format!("{prefix}oversized.json");
    fixture
        .backend
        .seed_object(RUSTFS_META_BUCKET, &path, vec![b' '; VECTOR_MAINTENANCE_RECORD_MAX_BYTES + 1])
        .await;
    let (guard, _) = fixture
        .store
        .begin_vector_operation(
            &fixture.bucket,
            &Namespace::parse("indexes").unwrap(),
            &CatalogName::parse("index.v1").unwrap(),
        )
        .await
        .unwrap();
    let result = fixture.store.read_vector_maintenance_history_with_guard(&guard).await;
    assert!(matches!(result, Err(TableCatalogStoreError::Unavailable(message)) if message.contains("CapacityExceeded")));
    assert!(
        fixture
            .backend
            .object_metadata(RUSTFS_META_BUCKET, &path)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn object_maintenance_history_rejects_excess_discovery_without_partial_proof() {
    let fixture = prepared_v3_fixture().await;
    let prefix = fixture
        .store
        .paths
        .commit_log_entries_prefix(&fixture.entry.table_bucket, &fixture.entry.table_id);
    for index in 0..=VECTOR_RETIREMENT_MAX_REFERENCES {
        fixture
            .backend
            .seed_object(RUSTFS_META_BUCKET, &format!("{prefix}{index:06}.unresolved"), vec![1])
            .await;
    }
    let (guard, _) = fixture
        .store
        .begin_vector_operation(
            &fixture.bucket,
            &Namespace::parse("indexes").unwrap(),
            &CatalogName::parse("index.v1").unwrap(),
        )
        .await
        .unwrap();
    let result = fixture.store.read_vector_maintenance_candidate_roots_with_guard(&guard).await;
    assert!(matches!(result, Err(TableCatalogStoreError::Unavailable(message)) if message.contains("CapacityExceeded")));
    assert_eq!(
        fixture.backend.list_objects(RUSTFS_META_BUCKET, &prefix).await.unwrap().len(),
        VECTOR_RETIREMENT_MAX_REFERENCES + 1
    );
}

#[test]
#[serial_test::serial]
fn object_maintenance_deleted_batches_reuse_published_complete_evidence() {
    check_deleted_retirement(false);
}

#[test]
#[serial_test::serial]
fn object_maintenance_distributed_deleted_retirement_keeps_intent_lock() {
    check_deleted_retirement(true);
}

fn check_deleted_retirement(distributed_locks: bool) {
    use crate::tests::prepared_commit::{build_native_vector_index_fixture, run_native_vector_delete_test};
    run_native_vector_delete_test("maintenance-deleted-evidence", move || async move {
        let old_time = OffsetDateTime::now_utc() - Duration::seconds(1800);
        let (store, original, _fixture) = build_native_vector_index_fixture(Some(old_time), distributed_locks).await;
        let entry = VectorCatalogEntry::from_entry(original).unwrap();
        let resource = entry.head().resource_identity().clone();
        let entry = store
            .enroll_vector_maintenance(
                &entry,
                vector_maintenance_enroll_commit_id(&resource, &VectorMaintenanceHeadV1::from_entry(&entry).unwrap()).unwrap(),
            )
            .await
            .unwrap();
        let namespace = entry.head().namespace().clone();
        let name = entry.head().name().clone();
        let second_key = format!("{}data/second-batch.bin", resource.dataset_prefix());
        let mut reader = PutObjReader::from_vec(b"second retained file".to_vec());
        store
            .backend
            .store
            .put_object(
                resource.storage_bucket_id(),
                &second_key,
                &mut reader,
                &ObjectOptions {
                    mod_time: Some(old_time),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let second_object = store
            .backend
            .read_object(resource.storage_bucket_id(), &second_key)
            .await
            .unwrap()
            .unwrap();
        let second_ref =
            CatalogMetadataRef::from_read(CatalogObjectKey::try_new(second_key.clone()).unwrap(), &second_object).unwrap();
        let (operation, _) = store
            .begin_vector_operation(resource.vector_bucket().unwrap(), &namespace, &name)
            .await
            .unwrap();
        store
            .delete_vector_index_with_guard(&operation, &entry, CatalogCommitId::try_new(Uuid::new_v4().to_string()).unwrap())
            .await
            .unwrap();
        drop(operation);
        let resource_record = VectorMaintenanceResourceV1::try_new(&resource, &namespace, &name).unwrap();
        let original_refs = vec![entry.head().metadata().into(), (&second_ref).into()];
        let mut latest_auth = None;
        for (batch, target_ref) in [entry.head().metadata(), &second_ref].into_iter().enumerate() {
            let snapshot = store
                .read_vector_maintenance_resource(&resource, &namespace, &name)
                .await
                .unwrap();
            let operation = store.begin_vector_maintenance_resource_operation(&snapshot).await.unwrap();
            let history_refs = if batch == 0 {
                assert!(
                    store
                        .read_vector_deleted_retirement_evidence_with_guard(&operation)
                        .await
                        .unwrap()
                        .is_none()
                );
                original_refs.clone()
            } else {
                assert!(
                    store
                        .backend
                        .object_metadata(resource.storage_bucket_id(), entry.head().metadata().object_key().as_str())
                        .await
                        .unwrap()
                        .is_none()
                );
                let reused = store
                    .read_vector_deleted_retirement_evidence_with_guard(&operation)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(reused.history_refs, original_refs);
                reused.history_refs
            };
            let source = store
                .copy_vector_maintenance_source_with_operation_guard(&operation, snapshot.source_intent().unwrap())
                .await
                .unwrap();
            let evidence = VectorRetirementEvidenceV1::try_new(
                resource_record.clone(),
                snapshot.head.clone().unwrap(),
                Some((&source).into()),
                history_refs,
                Vec::new(),
                Vec::new(),
                VectorHistoryRetentionV1::All,
            )
            .unwrap();
            let metadata = store
                .backend
                .object_metadata(resource.storage_bucket_id(), target_ref.object_key().as_str())
                .await
                .unwrap()
                .unwrap();
            let target =
                VectorRetirementTargetV1::from_object_metadata(&resource, target_ref.object_key().clone(), &metadata).unwrap();
            let prepared = store
                .prepare_vector_retirement(&operation, evidence, vec![target])
                .await
                .unwrap();
            let gc_spec = |kind| {
                VectorMaintenanceJobSpec::from_semantic(
                    VectorMaintenanceSemanticSpec::try_new(
                        resource_record.clone(),
                        kind,
                        VectorMaintenanceOrigin::Periodic,
                        VectorMaintenanceInputV1::try_new(snapshot.head.clone(), None, Some(prepared.plan_ref().into())).unwrap(),
                        VectorMaintenanceExecutionIdentityV1::try_new("maintenance-test".into(), [8; 16]).unwrap(),
                        None,
                        VectorMaintenancePolicyV1::default(),
                    )
                    .unwrap(),
                )
                .unwrap()
            };
            drop(operation);
            let superseded = claim_native_job(&store, gc_spec(VectorMaintenanceKind::OrphanGc)).await;
            let work = claim_native_job(&store, gc_spec(VectorMaintenanceKind::HistoryGc)).await;
            let dispatch = store.begin_vector_maintenance_dispatch(work.lease()).await.unwrap();
            let auth = store
                .publish_vector_retirement(
                    &dispatch,
                    prepared,
                    Uuid::new_v4(),
                    Uuid::new_v4(),
                    CatalogCommitId::try_new(Uuid::new_v4().to_string()).unwrap(),
                )
                .await
                .unwrap();
            assert_published_progress(&store, &entry, &auth).await;
            assert!(
                store
                    .read_vector_retirement_authorization_with_guard(&dispatch)
                    .await
                    .unwrap()
                    .is_some()
            );
            let no_work = |reason| VectorMaintenanceExecutionOutcome::NoWork {
                observed: Box::new(snapshot.clone()),
                reason,
            };
            // The publisher still owes its retirement work. A second GC that
            // observed the old tip can only finish as superseded.
            assert!(matches!(
                store
                    .finish_vector_maintenance_job(
                        &dispatch,
                        *work.snapshot().job.revision(),
                        no_work(VectorMaintenanceNoWorkReason::Superseded),
                    )
                    .await,
                Err(TableCatalogStoreError::Conflict(_))
            ));
            drop(dispatch);
            let other = store.begin_vector_maintenance_dispatch(superseded.lease()).await.unwrap();
            let revision = *superseded.snapshot().job.revision();
            assert!(matches!(
                store
                    .finish_vector_maintenance_job(&other, revision, no_work(VectorMaintenanceNoWorkReason::NoCandidates),)
                    .await,
                Err(TableCatalogStoreError::Conflict(_))
            ));
            let finish =
                || store.finish_vector_maintenance_job(&other, revision, no_work(VectorMaintenanceNoWorkReason::Superseded));
            let terminal = finish().await.expect("another GC extended the same deletion");
            assert_eq!(terminal.job.state, VectorMaintenanceJobState::Succeeded);
            assert_eq!(finish().await.expect("replay the same observed revision"), terminal);
            drop(other);
            // The native backend removes the exact fixture body after its retirement became authoritative.
            store
                .backend
                .delete_object(resource.storage_bucket_id(), target_ref.object_key().as_str())
                .await
                .unwrap();
            latest_auth = Some(auth);
        }
        let snapshot = store
            .read_vector_maintenance_resource(&resource, &namespace, &name)
            .await
            .unwrap();
        let operation = store.begin_vector_maintenance_resource_operation(&snapshot).await.unwrap();
        assert_eq!(snapshot.maintenance.as_ref().unwrap().retirement_count, 2);
        assert_eq!(
            store
                .read_vector_deleted_retirement_evidence_with_guard(&operation)
                .await
                .unwrap()
                .unwrap()
                .history_refs,
            original_refs
        );
        let intent_object = store.maintenance_read_ref(snapshot.observed_object()).await.unwrap();
        let mut different: VectorIndexDeleteIntent = serde_json::from_slice(&intent_object.data).unwrap();
        different.created_at = (old_time - Duration::seconds(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        different.validate().unwrap();
        store
            .backend
            .put_object(
                store.catalog_bucket(),
                snapshot.observed_object().object_key().as_str(),
                serde_json::to_vec(&different).unwrap(),
                TableCatalogPutPrecondition::Any,
            )
            .await
            .unwrap();
        assert!(matches!(store.read_vector_deleted_retirement_evidence_with_guard(&operation).await,
            Err(TableCatalogStoreError::Conflict(message)) if message.contains("another deletion transaction")));
        store
            .backend
            .put_object(
                store.catalog_bucket(),
                snapshot.observed_object().object_key().as_str(),
                intent_object.data,
                TableCatalogPutPrecondition::Any,
            )
            .await
            .unwrap();
        let entry = store
            .read_vector_maintenance_entry_with_operation_guard(&operation)
            .await
            .unwrap();
        let (_, mut log) = store.read_table_commit_logs(&entry.entry).await.unwrap().pop().unwrap();
        log.commit_id = Uuid::new_v4().to_string();
        log.new_version_token = format!("unpublished-{}", log.commit_id);
        log.status = CommitLogStatus::Staged;
        store
            .paths
            .validate_commit_entry(&log, resource.storage_bucket_id(), resource.table_id().as_str())
            .unwrap();
        let log_path =
            store
                .paths
                .commit_log_entry_path(resource.storage_bucket_id(), resource.table_id().as_str(), &log.commit_id);
        store
            .backend
            .put_object(
                store.catalog_bucket(),
                &log_path,
                serde_json::to_vec(&log).unwrap(),
                TableCatalogPutPrecondition::Any,
            )
            .await
            .unwrap();
        let history = store
            .read_vector_maintenance_history_with_guard(&operation)
            .await
            .expect("an unpublished stage must preserve the complete committed history");
        assert!(!history.is_empty());
        assert!(
            history
                .iter()
                .all(|version| version.commit_id().is_none_or(|id| id.as_str() != log.commit_id))
        );
        let rejected = store.read_vector_deleted_retirement_evidence_with_guard(&operation).await;
        assert!(
            matches!(&rejected, Err(TableCatalogStoreError::Conflict(message)) if message.contains("NeedsRecovery")),
            "unresolved stage must require recovery: {rejected:?}"
        );
        store.backend.delete_object(store.catalog_bucket(), &log_path).await.unwrap();
        let auth = store.maintenance_read_ref(&latest_auth.unwrap()).await.unwrap();
        let auth = decode_vector_maintenance_record::<VectorRetirementAuthorizationV1>(&auth.data).unwrap();
        store
            .backend
            .put_object(
                store.catalog_bucket(),
                &auth.reference_evidence_ref.object_key,
                b"corrupt evidence".to_vec(),
                TableCatalogPutPrecondition::Any,
            )
            .await
            .unwrap();
        assert!(
            store
                .read_vector_deleted_retirement_evidence_with_guard(&operation)
                .await
                .is_err()
        );
    });
}

#[tokio::test]
async fn object_maintenance_candidate_page_advances_past_a_long_retirement_chain() {
    let (mut fixture, spec) = maintenance_fixture().await;
    let resource = spec.resource.identity().unwrap();
    let prefix = fixture.store.paths.vector_maintenance_prefix(&resource).unwrap();
    let listed_key = format!("{}data/pending.lance", resource.dataset_prefix());
    let live_key = format!("{}data/live.lance", resource.dataset_prefix());
    for key in [&listed_key, &live_key] {
        fixture.backend.seed_object(resource.storage_bucket_id(), key, vec![1]).await;
    }
    let metadata = fixture
        .backend
        .object_metadata(resource.storage_bucket_id(), &listed_key)
        .await
        .unwrap()
        .unwrap();
    let mut target = VectorRetirementTargetV1::from_object_metadata(
        &resource,
        CatalogObjectKey::try_new(listed_key.clone()).unwrap(),
        &metadata,
    )
    .unwrap();
    let root_ref: CatalogMetadataRefRecordV1 = (&fixture.initial).into();
    let refs_per_batch = 1024;
    let batches = VECTOR_RETIREMENT_MAX_REFERENCES / refs_per_batch + 1;
    let write_record = async |directory: &str, bytes: Vec<u8>| {
        let digest = hex_simd::encode_to_string(Sha256::digest(&bytes), hex_simd::AsciiCase::Lower);
        fixture
            .store
            .maintenance_write_immutable(
                &resource,
                format!("{prefix}{directory}/{digest}.json"),
                bytes,
                &TableCatalogObjectMutationFence::default(),
            )
            .await
            .unwrap()
    };
    for batch in 0..batches {
        let current = VectorCatalogEntry::from_entry(fixture.entry.clone()).unwrap();
        let head = VectorMaintenanceHeadV1::from_entry(&current).unwrap();
        if batch + 1 < batches {
            target.object_key = format!("{}data/removed-{batch}.lance", resource.dataset_prefix());
        } else {
            target.object_key.clone_from(&listed_key);
        }
        let old_refs = (0..refs_per_batch)
            .map(|index| CatalogMetadataRefRecordV1 {
                object_key: format!("{}data/history-{batch}-{index}.lance", resource.dataset_prefix()),
                ..root_ref.clone()
            })
            .collect();
        let evidence = VectorRetirementEvidenceV1::try_new(
            spec.resource.clone(),
            head.clone(),
            None,
            old_refs,
            vec![root_ref.clone()],
            Vec::new(),
            VectorHistoryRetentionV1::All,
        )
        .unwrap();
        let evidence_ref = write_record("evidence", encode_vector_maintenance_record(&evidence).unwrap()).await;
        let plan = VectorRetirementPlanV1 {
            version: 1,
            resource: spec.resource.clone(),
            evidence_ref: (&evidence_ref).into(),
            targets: vec![target.clone()],
        };
        let plan_ref = write_record("plans", encode_vector_maintenance_record(&plan).unwrap()).await;
        let binding = fixture.entry.vector_maintenance_binding.as_ref().expect("enrolled binding");
        let retirement_id = Uuid::new_v4();
        let authorization = VectorRetirementAuthorizationV1 {
            version: 1,
            retirement_id,
            retirement_revision: Uuid::new_v4(),
            created_by_job_id: Uuid::new_v4(),
            created_by_attempt: 1,
            resource: spec.resource.clone(),
            execution_identity: spec.execution_identity.clone(),
            created_at: maintenance_format_time(OffsetDateTime::now_utc()),
            previous_ref: binding.retirement_tip.clone(),
            base_head: head,
            delete_intent_ref: None,
            plan_ref: (&plan_ref).into(),
            reference_evidence_ref: plan.evidence_ref,
            targets: plan.targets,
        };
        let path = format!("{prefix}authorizations/{}.json", table_catalog_path_hash(&retirement_id.to_string()));
        let reference = fixture
            .store
            .maintenance_write_immutable(
                &resource,
                path,
                encode_vector_maintenance_record(&authorization).unwrap(),
                &TableCatalogObjectMutationFence::default(),
            )
            .await
            .unwrap();
        let commit = PreparedCatalogCommit::try_from_validated_parts(
            CatalogCommitParts {
                resource_identity: resource.clone(),
                namespace: current.head().namespace().clone(),
                name: current.head().name().clone(),
                expected_head: current.head().expected_head(),
                commit_id: CatalogCommitId::try_new(retirement_id.to_string()).expect("retirement ID"),
                operation: "vector-maintenance-retire".into(),
                idempotency_key: None,
                writer: None,
            },
            fixture.initial.clone(),
            fixture.initial_descriptor.clone(),
            CatalogEntryUpdates::try_new(Some(fixture.entry.warehouse_location.clone()), Some(fixture.entry.format_version))
                .expect("entry updates"),
            Vec::new(),
        )
        .expect("retirement commit")
        .with_vector_resource_mutation_v2(VectorResourceMutationBindingV2 {
            version: 2,
            kind: VectorResourceMutationKind::Retire,
            expected_definition: current.definition().clone(),
            next_definition: current.definition().clone(),
            expected_state: TableCatalogEntryState::Active,
            next_state: TableCatalogEntryState::Active,
            expected_maintenance: Some(binding.clone()),
            next_maintenance: VectorMaintenanceBindingV1 {
                version: 1,
                retirement_count: binding.retirement_count + 1,
                retirement_tip: Some((&reference).into()),
            },
        })
        .expect("retirement mutation");
        fixture.entry = fixture.store.commit_prepared(commit).await.expect("commit retirement").table;
    }
    let namespace = Namespace::parse(&fixture.entry.namespace).unwrap();
    let name = CatalogName::parse(&fixture.entry.table).unwrap();
    let (guard, _) = fixture
        .store
        .begin_vector_operation(&fixture.bucket, &namespace, &name)
        .await
        .unwrap();
    let budget = VectorMaintenanceDiscoveryBudget::new(
        tokio_util::sync::CancellationToken::new(),
        tokio::time::Instant::now() + std::time::Duration::from_secs(30),
        NonZeroUsize::new(64).unwrap(),
    );
    let (mut page, next) = fixture
        .store
        .list_vector_maintenance_object_candidates(&guard, None, NonZeroU16::new(32).unwrap(), &budget)
        .await
        .expect("a full retiring history must not exhaust the LIST page budget")
        .into_parts();
    assert!(next.is_none());
    let (history, _) = fixture
        .store
        .read_vector_gc_history_with_guard(&guard, &mut page, &VectorHistoryRetentionV1::All)
        .await
        .unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].metadata(), &fixture.initial);
    assert!(page.iter().all(|(k, _)| k.as_str() != listed_key));
    let (key, metadata) = page.into_iter().find(|(k, _)| k.as_str() == live_key).unwrap();
    let target = VectorRetirementTargetV1::from_object_metadata(&resource, key, &metadata).unwrap();
    let current = VectorCatalogEntry::from_entry(fixture.entry).unwrap();
    let evidence = VectorRetirementEvidenceV1::try_new(
        spec.resource,
        VectorMaintenanceHeadV1::from_entry(&current).unwrap(),
        None,
        Vec::new(),
        vec![root_ref],
        Vec::new(),
        VectorHistoryRetentionV1::All,
    )
    .unwrap();
    let prepared = fixture
        .store
        .prepare_vector_retirement(&guard, evidence.clone(), vec![target])
        .await
        .unwrap();
    assert_eq!(fixture.store.retirement_plan_evidence_for_test(prepared.plan_ref()).await, evidence);
}

#[tokio::test]
async fn object_maintenance_query_sessions_have_exact_scope_and_expiry_window() {
    let fixture = prepared_v3_fixture().await;
    let (guard, _) = fixture
        .store
        .begin_vector_operation(
            &fixture.bucket,
            &Namespace::parse(&fixture.entry.namespace).unwrap(),
            &CatalogName::parse(&fixture.entry.table).unwrap(),
        )
        .await
        .unwrap();
    let resource = guard.resource_identity();
    let prefix = format!(".rustfs-table/{}/query-results/", resource.table_id().as_str());
    let key = format!("{prefix}{}.session", "a".repeat(64));
    assert_eq!(vector_retirement_object_prefix(resource, &key).unwrap(), prefix);
    for key in [
        format!("{prefix}session"),
        format!("{prefix}../dataset/object"),
        format!("{prefix}{}.session/extra", "a".repeat(64)),
        format!(".rustfs-table/{}/query-results/{}.session", Uuid::new_v4(), "a".repeat(64)),
    ] {
        assert!(vector_retirement_object_prefix(resource, &key).is_err());
    }
    let now = OffsetDateTime::now_utc();
    let mut target = VectorRetirementTargetV1 {
        object_key: key,
        body_revision: Uuid::new_v4(),
        mod_time: Some(VectorObjectTimeV1::from_time(now - Duration::seconds(3599))),
        content_length: 1,
        etag: None,
        version_id: None,
        delete_marker: false,
    };
    assert!(!vector_retirement_target_is_old_enough(&target, VectorHistoryRetentionV1::All, now).unwrap());
    target.mod_time = Some(VectorObjectTimeV1::from_time(now - Duration::seconds(3600)));
    assert!(vector_retirement_target_is_old_enough(&target, VectorHistoryRetentionV1::All, now).unwrap());
}

pub(super) async fn seed_catalog_retirement_admission_header<B: TableCatalogObjectBackend>(
    store: &ObjectTableCatalogStore<B>,
    bucket: &BucketHandle,
) -> String {
    use crate::vector_bucket_retirement_model::VectorBucketCatalogRetirementV1;
    let authority_path = store.paths.vector_bucket_retirement_authority_path(bucket).unwrap();
    let prefix = authority_path.strip_suffix("/authority.json").unwrap();
    let retirement_id = Uuid::new_v4();
    let plan_path = format!("{prefix}/{retirement_id}/plan/{}.json", Uuid::new_v4());
    // This header-only fixture exercises admission and supplies no executable cleanup proof.
    store
        .backend
        .put_object(
            RUSTFS_META_BUCKET,
            &plan_path,
            br#"{"fixture":"maintenance-admission"}"#.to_vec(),
            TableCatalogPutPrecondition::IfAbsent,
        )
        .await
        .unwrap();
    let plan = store
        .backend
        .read_object(RUSTFS_META_BUCKET, &plan_path)
        .await
        .unwrap()
        .unwrap();
    let plan_ref = CatalogMetadataRef::from_read(CatalogObjectKey::try_new(plan_path).unwrap(), &plan).unwrap();
    let body = serde_json::to_vec(&serde_json::json!({
        "version":1,"bucket":VectorBucketBindingV1::from_handle(bucket).unwrap(),
        "retirement_id":retirement_id,"created_at":maintenance_now(),
        "plan_root":CatalogMetadataRefRecordV1::from(&plan_ref),
        "plan_page_count":1,"target_count":1,"resource_count":0,
        "inventory_sha256":"1".repeat(64),"closure_sha256":"2".repeat(64)
    }))
    .unwrap();
    decode_vector_maintenance_record::<VectorBucketCatalogRetirementV1>(&body).unwrap();
    store
        .backend
        .put_object(RUSTFS_META_BUCKET, &authority_path, body, TableCatalogPutPrecondition::IfAbsent)
        .await
        .unwrap();
    authority_path
}

impl crate::test_support::TestCatalogObjectBackend {
    pub(crate) async fn with_retiring_vector_job() -> (ObjectTableCatalogStore<Self>, VectorMaintenanceJobSpec) {
        let (fixture, spec) = maintenance_fixture().await;
        fixture.store.create_vector_maintenance_job(spec.clone()).await.unwrap();
        seed_catalog_retirement_admission_header(&fixture.store, &fixture.bucket).await;
        (fixture.store, spec)
    }
}

#[tokio::test]
async fn retired_vector_job_disappearing_during_recovery_listing_requires_authority() {
    for retired in [false, true] {
        let (fixture, spec) = maintenance_fixture().await;
        fixture.store.create_vector_maintenance_job(spec.clone()).await.unwrap();
        let resource = spec.resource.identity().unwrap();
        let key = fixture
            .store
            .paths
            .vector_maintenance_job_path(&resource, spec.job_id)
            .unwrap();
        let pause = fixture.backend.pause_before_next_read(RUSTFS_META_BUCKET, &key).await;
        let budget = VectorMaintenanceDiscoveryBudget::new(
            tokio_util::sync::CancellationToken::new(),
            tokio::time::Instant::now() + std::time::Duration::from_secs(10),
            NonZeroUsize::new(3).unwrap(),
        );
        let listing = fixture
            .store
            .list_vector_maintenance_jobs(&resource, None, NonZeroU16::MIN, &budget);
        let remove = async {
            tokio::time::timeout(std::time::Duration::from_secs(5), pause.wait_started())
                .await
                .unwrap();
            if retired {
                seed_catalog_retirement_admission_header(&fixture.store, &fixture.bucket).await;
            }
            fixture.backend.delete_object(RUSTFS_META_BUCKET, &key).await.unwrap();
            pause.release();
        };
        let (result, ()) = tokio::join!(listing, remove);
        let error = result.expect_err("missing job");
        if retired {
            assert_eq!(error.retired_maintenance_bucket(), Some(&fixture.bucket));
        } else {
            assert!(matches!(error, TableCatalogStoreError::Unavailable(message) if message == DISCOVERED_JOB_DISAPPEARED));
        }
        assert_eq!(budget.remaining_calls(), 0);
    }
}

#[tokio::test]
async fn retired_vector_inspection_rechecks_admission_after_reading_the_job() {
    let (fixture, spec) = maintenance_fixture().await;
    let original = fixture.store.create_vector_maintenance_job(spec.clone()).await.unwrap();
    let resource = spec.resource.identity().unwrap();
    let key = fixture
        .store
        .paths
        .vector_maintenance_job_path(&resource, spec.job_id)
        .unwrap();
    let pause = fixture.backend.pause_next_read(RUSTFS_META_BUCKET, &key).await;
    let inspection = fixture.store.inspect_vector_retirement_job_recovery(
        &resource,
        spec.job_id,
        *original.job().revision(),
        &spec.execution_identity,
    );
    let retire = async {
        tokio::time::timeout(std::time::Duration::from_secs(5), pause.wait_started())
            .await
            .unwrap();
        seed_catalog_retirement_admission_header(&fixture.store, &fixture.bucket).await;
        fixture.backend.delete_object(RUSTFS_META_BUCKET, &key).await.unwrap();
        pause.release();
    };
    let (result, ()) = tokio::join!(inspection, retire);
    let error = fixture.store.scheduled_input_error(result.err().expect("reject inspection"));
    assert_eq!(error.retired_maintenance_bucket(), Some(&fixture.bucket));
}

#[tokio::test]
async fn object_maintenance_retirement_admission_rejects_create_claim_and_source_copy() {
    for corrupt in [false, true] {
        let (fixture, spec) = maintenance_fixture().await;
        let snapshot = fixture.store.create_vector_maintenance_job(spec.clone()).await.unwrap();
        let resource = spec.resource.identity().unwrap();
        let observed = fixture
            .store
            .read_vector_maintenance_resource(
                &resource,
                &Namespace::parse(&spec.resource.namespace).unwrap(),
                &CatalogName::parse(&spec.resource.name).unwrap(),
            )
            .await
            .unwrap();
        let condition = VectorMaintenanceClaimCondition::from_snapshot(&snapshot, observed);
        let worker =
            VectorMaintenanceWorker::try_new("retirement-admission".into(), Uuid::new_v4(), spec.execution_identity.clone())
                .unwrap();
        fixture
            .store
            .copy_vector_maintenance_source(&resource, snapshot.observed_object())
            .await
            .unwrap();
        let mut next_spec = snapshot.job().semantic_spec();
        next_spec.execution_identity = VectorMaintenanceExecutionIdentityV1::try_new("next-account".into(), [9; 16]).unwrap();
        let next_spec = VectorMaintenanceJobSpec::from_semantic(next_spec).unwrap();
        assert_ne!(next_spec.job_id, spec.job_id);
        let authority = seed_catalog_retirement_admission_header(&fixture.store, &fixture.bucket).await;
        if corrupt {
            fixture
                .backend
                .seed_object(RUSTFS_META_BUCKET, &authority, b"{".to_vec())
                .await;
        }
        let before = {
            let state = fixture.backend.state.lock().await;
            (state.objects.clone(), state.put_attempts.clone(), state.delete_attempts.clone())
        };
        let created = fixture.store.create_vector_maintenance_job(next_spec).await;
        let claimed = fixture
            .store
            .claim_vector_maintenance_job(&resource, spec.job_id, condition, worker, Uuid::new_v4())
            .await;
        let copied = fixture
            .store
            .copy_vector_maintenance_source(&resource, snapshot.observed_object())
            .await;
        if corrupt {
            assert!(created.is_err() && claimed.is_err() && copied.is_err());
        } else {
            assert!(matches!(created, Err(TableCatalogStoreError::Conflict(_))));
            assert!(matches!(claimed, Err(TableCatalogStoreError::Conflict(_))));
            assert!(matches!(copied, Err(TableCatalogStoreError::Conflict(_))));
            for error in [created.err(), claimed.err(), copied.err()] {
                let error = fixture.store.scheduled_input_error(error.unwrap());
                assert_eq!(error.retired_maintenance_bucket(), Some(&fixture.bucket));
            }
        }
        let state = fixture.backend.state.lock().await;
        assert_eq!(state.objects, before.0);
        assert_eq!(state.put_attempts, before.1);
        assert_eq!(state.delete_attempts, before.2);
    }
}

#[tokio::test]
async fn object_maintenance_retirement_admission_uses_exact_incarnation() {
    let (fixture, spec) = maintenance_fixture().await;
    let mut old = VectorBucketBindingV1::from_handle(&fixture.bucket).unwrap();
    old.bucket_incarnation = Uuid::new_v4();
    let old = old.to_handle().unwrap();
    let old_path = seed_catalog_retirement_admission_header(&fixture.store, &old).await;
    assert_ne!(
        old_path,
        fixture
            .store
            .paths
            .vector_bucket_retirement_authority_path(&fixture.bucket)
            .unwrap()
    );
    let old_before = fixture
        .backend
        .read_object(RUSTFS_META_BUCKET, &old_path)
        .await
        .unwrap()
        .unwrap();
    let created = fixture.store.create_vector_maintenance_job(spec.clone()).await.unwrap();
    assert_eq!(created.job().resource().bucket().to_handle().unwrap(), fixture.bucket);
    let old_after = fixture
        .backend
        .read_object(RUSTFS_META_BUCKET, &old_path)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old_before.data, old_after.data);
    assert_eq!(old_before.etag, old_after.etag);
    assert_eq!(old_before.body_revision, old_after.body_revision);
}

#[test]
#[serial_test::serial]
fn object_maintenance_retirement_admission_rejects_dispatch_and_enrollment() {
    use crate::tests::prepared_commit::{native_vector_index_fixture, run_native_vector_delete_test};
    run_native_vector_delete_test("maintenance-retirement-admission", || async {
        let (store, original, _fixture) = native_vector_index_fixture().await;
        let entry = VectorCatalogEntry::from_entry(original).unwrap();
        let resource = entry.head().resource_identity().clone();
        let bucket = resource.vector_bucket().unwrap();
        drop(store.begin_vector_maintenance_enrollment(&entry).await.unwrap());
        let enrollment_entry = entry.clone();
        let entry = store
            .enroll_vector_maintenance(
                &entry,
                vector_maintenance_enroll_commit_id(&resource, &VectorMaintenanceHeadV1::from_entry(&entry).unwrap()).unwrap(),
            )
            .await
            .unwrap();
        let spec = VectorMaintenanceJobSpec::from_semantic(
            VectorMaintenanceSemanticSpec::try_new(
                VectorMaintenanceResourceV1::try_new(&resource, entry.head().namespace(), entry.head().name()).unwrap(),
                VectorMaintenanceKind::AnnBuild,
                VectorMaintenanceOrigin::Periodic,
                VectorMaintenanceInputV1::try_new(Some(VectorMaintenanceHeadV1::from_entry(&entry).unwrap()), None, None)
                    .unwrap(),
                VectorMaintenanceExecutionIdentityV1::try_new("retirement-admission".into(), [7; 16]).unwrap(),
                None,
                VectorMaintenancePolicyV1::default(),
            )
            .unwrap(),
        )
        .unwrap();
        let work = claim_native_job(&store, spec).await;
        drop(store.begin_vector_maintenance_dispatch(work.lease()).await.unwrap());
        let current = store
            .read_vector_maintenance_resource(&resource, entry.head().namespace(), entry.head().name())
            .await
            .unwrap();
        drop(store.begin_vector_maintenance_resource_operation(&current).await.unwrap());
        let head_before = store.maintenance_read_ref(current.observed_object()).await.unwrap();
        let job_before = store.maintenance_read_ref(work.snapshot().observed_object()).await.unwrap();
        let authority = seed_catalog_retirement_admission_header(&store, bucket).await;
        assert!(matches!(
            store.begin_vector_maintenance_dispatch(work.lease()).await,
            Err(TableCatalogStoreError::Conflict(_))
        ));
        let enrollment = store.begin_vector_maintenance_enrollment(&enrollment_entry).await;
        assert!(matches!(&enrollment, Err(TableCatalogStoreError::Conflict(_))));
        assert!(matches!(enrollment,
            Err(TableCatalogStoreError::Conflict(message))
                if message == "Vector bucket Catalog retirement prevents ordinary admission"));
        assert!(matches!(
            store.begin_vector_maintenance_resource_operation(&current).await,
            Err(TableCatalogStoreError::Conflict(_))
        ));
        let head_after = store.maintenance_read_ref(current.observed_object()).await.unwrap();
        let job_after = store.maintenance_read_ref(work.snapshot().observed_object()).await.unwrap();
        assert_eq!(head_after.data, head_before.data);
        assert_eq!(job_after.data, job_before.data);
        assert!(
            store
                .backend
                .read_object(RUSTFS_META_BUCKET, &authority)
                .await
                .unwrap()
                .is_some()
        );
    });
}

#[test]
#[serial_test::serial]
fn object_maintenance_retirement_admission_rejects_deleted_enrollment() {
    use crate::tests::prepared_commit::{native_vector_index_fixture, run_native_vector_delete_test};
    run_native_vector_delete_test("maintenance-retirement-deleted", || async {
        let (store, original, _fixture) = native_vector_index_fixture().await;
        let entry = VectorCatalogEntry::from_entry(original).unwrap();
        let resource = entry.head().resource_identity().clone();
        let bucket = resource.vector_bucket().unwrap();
        let (guard, _) = store
            .begin_vector_operation(bucket, entry.head().namespace(), entry.head().name())
            .await
            .unwrap();
        store
            .delete_vector_index_with_guard(&guard, &entry, CatalogCommitId::try_new(Uuid::new_v4().to_string()).unwrap())
            .await
            .unwrap();
        drop(guard);
        let current = store
            .read_vector_maintenance_resource(&resource, entry.head().namespace(), entry.head().name())
            .await
            .unwrap();
        assert_eq!(current.state(), VectorMaintenanceResourceState::Deleted);
        let before = store.maintenance_read_ref(current.observed_object()).await.unwrap();
        let intent: VectorIndexDeleteIntent = serde_json::from_slice(&before.data).unwrap();
        assert!(matches!(intent, VectorIndexDeleteIntent::V1(_)));
        let update_id = vector_maintenance_enroll_deleted_update_id(&resource, current.observed_object()).unwrap();
        seed_catalog_retirement_admission_header(&store, bucket).await;
        assert!(matches!(
            store
                .enroll_deleted_vector_maintenance(&resource, current.observed_object(), update_id)
                .await,
            Err(TableCatalogStoreError::Conflict(_))
        ));
        let after = store.maintenance_read_ref(current.observed_object()).await.unwrap();
        assert_eq!(after.data, before.data);
    });
}

#[test]
#[serial_test::serial]
fn heartbeat_tolerates_minor_backward_ntp_step_and_rejects_large_skew() {
    use crate::tests::prepared_commit::{native_vector_index_fixture, run_native_vector_delete_test};
    run_native_vector_delete_test("maintenance-heartbeat-ntp-skew", || async {
        let (store, original, _fixture) = native_vector_index_fixture().await;
        let entry = VectorCatalogEntry::from_entry(original).unwrap();
        let resource = entry.head().resource_identity().clone();
        let update_id =
            vector_maintenance_enroll_commit_id(&resource, &VectorMaintenanceHeadV1::from_entry(&entry).unwrap()).unwrap();
        let entry = store.enroll_vector_maintenance(&entry, update_id).await.unwrap();
        let identity = VectorMaintenanceExecutionIdentityV1::try_new("maint-user".to_string(), [1; 16]).unwrap();
        let spec = VectorMaintenanceJobSpec::from_semantic(
            VectorMaintenanceSemanticSpec::try_new(
                VectorMaintenanceResourceV1::try_new(&resource, entry.head().namespace(), entry.head().name()).unwrap(),
                VectorMaintenanceKind::AnnBuild,
                VectorMaintenanceOrigin::Periodic,
                VectorMaintenanceInputV1::try_new(Some(VectorMaintenanceHeadV1::from_entry(&entry).unwrap()), None, None)
                    .unwrap(),
                identity,
                None,
                VectorMaintenancePolicyV1::default(),
            )
            .unwrap(),
        )
        .unwrap();
        let work = claim_native_job(&store, spec).await;
        let guard = store.begin_vector_maintenance_dispatch(work.lease()).await.unwrap();

        // Simulate a 5s backward NTP clock step (previous heartbeat is 5s ahead of current wall clock).
        let path = work.snapshot().observed_object.object_key().as_str().to_owned();
        let mut ahead = work.snapshot().job.clone();
        let future_hb = OffsetDateTime::now_utc() + Duration::seconds(5);
        let future_exp = future_hb + Duration::seconds(ahead.policy.lease_timeout_seconds as i64);
        let lease_mut = ahead.lease.as_mut().unwrap();
        lease_mut.heartbeat_at = maintenance_format_time(future_hb);
        lease_mut.expires_at = maintenance_format_time(future_exp);
        ahead.updated_at = maintenance_format_time(future_hb);
        store
            .backend
            .put_object(
                RUSTFS_META_BUCKET,
                &path,
                encode_vector_maintenance_record(&ahead).unwrap(),
                TableCatalogPutPrecondition::IfMatch(work.snapshot().etag.clone()),
            )
            .await
            .unwrap();

        let refreshed = store
            .heartbeat_vector_maintenance_job(&guard, *ahead.revision())
            .await
            .expect("sub-60s NTP clock skew must be tolerated and clamped monotonically");
        let refreshed_hb = vector_maintenance_timestamp(&refreshed.job.lease.as_ref().unwrap().heartbeat_at).unwrap();
        assert!(refreshed_hb >= future_hb);

        // Skew > 60s must still be rejected.
        let mut excessive = refreshed.job.clone();
        let far_future = OffsetDateTime::now_utc() + Duration::seconds(90);
        let far_exp = far_future + Duration::seconds(excessive.policy.lease_timeout_seconds as i64);
        let lease_mut = excessive.lease.as_mut().unwrap();
        lease_mut.heartbeat_at = maintenance_format_time(far_future);
        lease_mut.expires_at = maintenance_format_time(far_exp);
        excessive.updated_at = maintenance_format_time(far_future);
        store
            .backend
            .put_object(
                RUSTFS_META_BUCKET,
                &path,
                encode_vector_maintenance_record(&excessive).unwrap(),
                TableCatalogPutPrecondition::IfMatch(refreshed.etag),
            )
            .await
            .unwrap();
        assert!(matches!(
            store.heartbeat_vector_maintenance_job(&guard, *excessive.revision()).await,
            Err(TableCatalogStoreError::Unavailable(_))
        ));
    });
}

#[tokio::test]
async fn vector_history_follows_exact_predecessors_across_listing_pages() {
    let fixture = prepared_v3_fixture().await;
    let store = &fixture.store;
    let initial = VectorCatalogEntry::from_entry(fixture.entry.clone()).unwrap();
    let (guard, _) = store
        .begin_vector_operation(&fixture.bucket, initial.head().namespace(), initial.head().name())
        .await
        .unwrap();
    let candidate = crate::tests::prepared_commit::prepared_candidate_for_operation(
        &fixture,
        &Uuid::new_v4().to_string(),
        b"next",
        "text-build",
    )
    .await;
    let published = store
        .commit_vector_prepared_with_guard(&guard, candidate, initial.definition())
        .await
        .unwrap();
    let mut cursor = store
        .read_vector_maintenance_entry_with_operation_guard(&guard)
        .await
        .unwrap()
        .entry;
    let mut log = published.commit_log;
    let mut middle = String::new();
    for generation in 2..=130 {
        log.commit_id = Uuid::new_v4().to_string();
        log.expected_version_token.clone_from(&cursor.version_token);
        log.new_version_token = format!("vector-{}", table_catalog_path_hash(&log.commit_id));
        log.previous_metadata_location.clone_from(&cursor.metadata_location);
        let binding = log.vector_commit_binding.as_mut().unwrap();
        binding.expected_generation = generation;
        binding.expected_metadata = Some(binding.candidate_metadata.clone());
        binding.expected_descriptor = Some(binding.descriptor.clone());
        binding.candidate_metadata.object_key = format!(
            "{}_versions/{}/{generation}.manifest",
            initial.head().resource_identity().dataset_prefix(),
            log.commit_id
        );
        binding.descriptor.metadata.clone_from(&binding.candidate_metadata);
        log.new_metadata_location.clone_from(&binding.candidate_metadata.object_key);
        cursor.generation = generation + 1;
        cursor.version_token.clone_from(&log.new_version_token);
        cursor.metadata_location.clone_from(&log.new_metadata_location);
        let head = cursor.vector_head_binding.as_mut().unwrap();
        head.metadata.clone_from(&binding.candidate_metadata);
        head.descriptor.clone_from(&binding.descriptor);
        let path = store
            .paths
            .commit_log_entry_path(&cursor.table_bucket, &cursor.table_id, &log.commit_id);
        fixture
            .backend
            .seed_object(RUSTFS_META_BUCKET, &path, serde_json::to_vec(&log).unwrap())
            .await;
        if generation == 64 {
            middle = path;
        }
    }
    let snapshot = store.read_vector_maintenance_resource_with_guard(&guard).await.unwrap();
    let (versions, _) = store
        .vector_gc_versions(&cursor, &snapshot, &mut Vec::new(), None, VECTOR_MAINTENANCE_HISTORY_MAX_BYTES)
        .await
        .unwrap();
    assert_eq!(versions.len(), 131);
    assert_eq!(versions.last().unwrap().metadata(), &fixture.initial);
    let mut count = 0;
    assert!(
        !store
            .visit_vector_receipts(&cursor, |_| {
                count += 1;
                Ok(())
            })
            .await
            .unwrap()
    );
    assert_eq!(count, 130);
    let mut fork = log.clone();
    fork.commit_id = Uuid::new_v4().to_string();
    let key = store
        .paths
        .commit_log_entry_path(&cursor.table_bucket, &cursor.table_id, &fork.commit_id);
    fixture
        .backend
        .seed_object(RUSTFS_META_BUCKET, &key, serde_json::to_vec(&fork).unwrap())
        .await;
    assert!(store.visit_vector_receipts(&cursor, |_| Ok(())).await.is_err());
    fixture.backend.delete_object(RUSTFS_META_BUCKET, &key).await.unwrap();
    fixture.backend.delete_object(RUSTFS_META_BUCKET, &middle).await.unwrap();
    assert!(
        store
            .vector_gc_versions(&cursor, &snapshot, &mut Vec::new(), None, VECTOR_MAINTENANCE_HISTORY_MAX_BYTES)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn vector_history_reassembles_exact_evidence_and_rejects_missing_pages() {
    let (fixture, spec) = maintenance_fixture().await;
    let entry = VectorCatalogEntry::from_entry(fixture.entry.clone()).unwrap();
    let store = &fixture.store;
    let (guard, _) = store
        .begin_vector_operation(&fixture.bucket, entry.head().namespace(), entry.head().name())
        .await
        .unwrap();
    let make_ref = |i| {
        let mut reference = CatalogMetadataRefRecordV1::from(&fixture.initial);
        reference.object_key = format!("{}_versions/{i}.manifest", entry.head().resource_identity().dataset_prefix());
        reference
    };
    let evidence = VectorRetirementEvidenceV1::try_new(
        spec.resource,
        VectorMaintenanceHeadV1::from_entry(&entry).unwrap(),
        None,
        (0..255).map(make_ref).collect(),
        (255..510).map(make_ref).collect(),
        (510..513).map(make_ref).collect(),
        VectorHistoryRetentionV1::All,
    )
    .unwrap();
    let root = store.persist_retirement_evidence(&guard, evidence.clone()).await.unwrap();
    let object = store.maintenance_read_ref(&root).await.unwrap();
    let index: VectorRetirementEvidenceV1 = decode_vector_maintenance_record(&object.data).unwrap();
    assert_eq!(index.pages.len(), 3);
    assert_eq!(index.reference_count(), 0);
    assert_eq!(store.load_retirement_evidence(&object.data).await.unwrap(), evidence);
    let mut invalid = index.clone();
    invalid.pages[0] = invalid.pages[2].clone();
    assert!(invalid.validate().is_err());
    let prefix = store
        .paths
        .vector_maintenance_prefix(entry.head().resource_identity())
        .unwrap();
    let mut wrong_path = index.clone();
    wrong_path.pages[0].object_key = format!("{prefix}sources/unrelated.json");
    assert!(wrong_path.validate_pages(&prefix).is_err());
    let mut oversized = index.clone();
    oversized.pages[1].content_length = VECTOR_MAINTENANCE_RECORD_MAX_BYTES as u64 + 1;
    assert!(oversized.validate_pages(&prefix).is_err());
    let mut legacy = index.clone();
    for page in &mut legacy.pages {
        let bytes = store
            .maintenance_read_ref(&CatalogMetadataRef::try_from(&*page).expect("page identity"))
            .await
            .expect("current page")
            .data;
        let key = format!("{prefix}evidence/{}.json", page.content_sha256);
        let saved = store
            .maintenance_write_immutable(guard.resource_identity(), key, bytes, &guard.inner.fence)
            .await
            .expect("original evidence path");
        *page = (&saved).into();
    }
    let bytes = encode_vector_maintenance_record(&legacy).expect("original root format");
    assert_eq!(
        store
            .load_retirement_evidence(&bytes)
            .await
            .expect("read original page paths"),
        evidence
    );
    let middle = &index.pages[1].object_key;
    fixture
        .backend
        .seed_object(RUSTFS_META_BUCKET, middle, b"corrupted page".to_vec())
        .await;
    assert!(store.load_retirement_evidence(&object.data).await.is_err());
    fixture.backend.delete_object(RUSTFS_META_BUCKET, middle).await.unwrap();
    assert!(store.load_retirement_evidence(&object.data).await.is_err());
}

async fn retirement_evidence_fixture(
    count: usize,
    etag: &str,
) -> (PreparedFixture, VectorCatalogOperationGuard, VectorRetirementEvidenceV1) {
    let (fixture, spec) = maintenance_fixture().await;
    let entry = VectorCatalogEntry::from_entry(fixture.entry.clone()).expect("enrolled index");
    let head = entry.head();
    let (guard, _) = fixture
        .store
        .begin_vector_operation(&fixture.bucket, head.namespace(), head.name())
        .await
        .expect("guard evidence writes");
    let prefix = head.resource_identity().dataset_prefix();
    let references = (0..count)
        .map(|i| CatalogMetadataRefRecordV1 {
            object_key: format!("{prefix}data/fragment-{i}.lance"),
            etag: Some(etag.to_owned()),
            ..CatalogMetadataRefRecordV1::from(&fixture.initial)
        })
        .collect();
    let evidence = VectorRetirementEvidenceV1::try_new(
        spec.resource,
        VectorMaintenanceHeadV1::from_entry(&entry).expect("maintenance head"),
        None,
        references,
        Vec::new(),
        Vec::new(),
        VectorHistoryRetentionV1::All,
    )
    .expect("valid logical evidence");
    (fixture, guard, evidence)
}

#[tokio::test]
async fn vector_history_rejects_oversized_evidence_before_any_write() {
    // 32 MiB of ETags alone occupy 64 MiB after JSON escaping.
    let (fixture, guard, evidence) = retirement_evidence_fixture(8192, &"\\".repeat(4096)).await;
    let before = fixture.backend.state.lock().await.put_attempts.clone();
    let result = fixture.store.persist_retirement_evidence(&guard, evidence).await;
    assert!(
        matches!(result, Err(TableCatalogStoreError::Unavailable(ref message)) if message.contains("CapacityExceeded")),
        "{result:?}"
    );
    assert_eq!(fixture.backend.state.lock().await.put_attempts, before);
}

#[tokio::test]
async fn vector_history_retries_interrupted_evidence_without_replacing_shared_pages() {
    let (fixture, guard, evidence) = retirement_evidence_fixture(257, "etag").await;
    let prefix = fixture
        .store
        .paths
        .vector_maintenance_prefix(guard.resource_identity())
        .expect("maintenance prefix");
    let mut last = evidence.clone();
    last.history_refs = last.history_refs.split_off(256);
    let bytes = encode_vector_maintenance_record(&last).expect("encode the second page");
    let second = format!("{prefix}evidence-pages/{}.json", CatalogContentSha256::digest(&bytes).to_hex());
    fixture.backend.fail_next_put(RUSTFS_META_BUCKET, &second).await;
    let store = &fixture.store;
    assert!(store.persist_retirement_evidence(&guard, evidence.clone()).await.is_err());
    let partial = fixture
        .backend
        .list_objects(RUSTFS_META_BUCKET, &format!("{prefix}evidence"))
        .await
        .expect("partial objects");
    assert_eq!(partial.len(), 1, "only the first page can exist before retry");

    let root = store
        .persist_retirement_evidence(&guard, evidence.clone())
        .await
        .expect("retry the same evidence");
    let object = store.maintenance_read_ref(&root).await.expect("read the published root");
    let index: VectorRetirementEvidenceV1 = decode_vector_maintenance_record(&object.data).expect("decode page references");
    assert_eq!(index.pages[0].object_key, partial[0]);
    let mut other = evidence.clone();
    other.history_refs[256].etag = Some("updated".into());
    let other_root = store
        .persist_retirement_evidence(&guard, other.clone())
        .await
        .expect("publish a second root");
    let other_object = store.maintenance_read_ref(&other_root).await.expect("read second root");
    let other_index: VectorRetirementEvidenceV1 =
        decode_vector_maintenance_record(&other_object.data).expect("decode second root");
    assert_eq!(other_index.pages[0], index.pages[0]);
    assert_ne!(other_index.pages[1], index.pages[1]);
    assert_eq!(
        store
            .load_retirement_evidence(&other_object.data)
            .await
            .expect("read second root pages"),
        other
    );
    assert_eq!(fixture.backend.put_attempt_count(RUSTFS_META_BUCKET, &partial[0]).await, 1);
    assert_eq!(fixture.backend.put_attempt_count(RUSTFS_META_BUCKET, &second).await, 2);
    assert_eq!(store.load_retirement_evidence(&object.data).await.expect("read all pages"), evidence);
}

#[test]
fn vector_maintenance_kind_partitions_necessary_and_performance_optimization() {
    for kind in [
        VectorMaintenanceKind::TextBuild,
        VectorMaintenanceKind::CommitRecovery,
        VectorMaintenanceKind::CreateRecovery,
        VectorMaintenanceKind::DeleteRecovery,
        VectorMaintenanceKind::HistoryGc,
        VectorMaintenanceKind::OrphanGc,
    ] {
        assert!(kind.is_necessary_maintenance(), "{kind:?} must be necessary maintenance");
        assert!(!kind.is_performance_optimization(), "{kind:?} must not be optimization");
    }
    for kind in [VectorMaintenanceKind::AnnBuild, VectorMaintenanceKind::Compaction] {
        assert!(kind.is_performance_optimization(), "{kind:?} must be optimization");
        assert!(!kind.is_necessary_maintenance(), "{kind:?} must not be necessary maintenance");
    }
}

#[test]
#[serial_test::serial]
fn vector_catalog_recovery_and_gc_inspection_recover_expired_leases_safely() {
    use crate::tests::prepared_commit::{native_vector_index_fixture, run_native_vector_delete_test};
    run_native_vector_delete_test("vector-pr01-recovery-takeover", || async {
        let (store, original, _fixture) = native_vector_index_fixture().await;
        let entry = VectorCatalogEntry::from_entry(original).unwrap();
        let resource = entry.head().resource_identity().clone();
        let entry = store
            .enroll_vector_maintenance(
                &entry,
                vector_maintenance_enroll_commit_id(&resource, &VectorMaintenanceHeadV1::from_entry(&entry).unwrap()).unwrap(),
            )
            .await
            .unwrap();
        let resource_record =
            VectorMaintenanceResourceV1::try_new(&resource, entry.head().namespace(), entry.head().name()).unwrap();
        let identity = VectorMaintenanceExecutionIdentityV1::try_new("maintenance-test".into(), [12; 16]).unwrap();

        // Prepare an OrphanGc retirement plan and test unpublished + published-completed inspection recovery.
        let (operation, _) = store
            .begin_vector_operation(resource.vector_bucket().unwrap(), entry.head().namespace(), entry.head().name())
            .await
            .unwrap();
        let key = format!("{}data/orphan-pr01.bin", resource.dataset_prefix());
        let mut reader = PutObjReader::from_vec(b"orphan-pr01".to_vec());
        store
            .backend
            .store
            .put_object(
                resource.storage_bucket_id(),
                &key,
                &mut reader,
                &ObjectOptions {
                    mod_time: Some(OffsetDateTime::now_utc() - Duration::seconds(1800)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let metadata = store
            .backend
            .object_metadata(resource.storage_bucket_id(), &key)
            .await
            .unwrap()
            .unwrap();
        let target =
            VectorRetirementTargetV1::from_object_metadata(&resource, CatalogObjectKey::try_new(key.clone()).unwrap(), &metadata)
                .unwrap();
        let evidence = VectorRetirementEvidenceV1::try_new(
            resource_record.clone(),
            VectorMaintenanceHeadV1::from_entry(&entry).unwrap(),
            None,
            vec![entry.head().metadata().into()],
            vec![entry.head().metadata().into()],
            Vec::new(),
            VectorHistoryRetentionV1::All,
        )
        .unwrap();
        let prepared = store
            .prepare_vector_retirement(&operation, evidence, vec![target])
            .await
            .unwrap();
        drop(operation);

        let policy = VectorMaintenancePolicyV1::try_new(120, 30, 3, 1, 300).unwrap();
        let gc_spec = VectorMaintenanceJobSpec::from_semantic(
            VectorMaintenanceSemanticSpec::try_new(
                resource_record.clone(),
                VectorMaintenanceKind::OrphanGc,
                VectorMaintenanceOrigin::Periodic,
                VectorMaintenanceInputV1::try_new(
                    Some(VectorMaintenanceHeadV1::from_entry(&entry).unwrap()),
                    None,
                    Some(prepared.plan_ref().into()),
                )
                .unwrap(),
                identity.clone(),
                None,
                policy.clone(),
            )
            .unwrap(),
        )
        .unwrap();
        let gc_job_id = gc_spec.job_id;
        let work_a = claim_native_job(&store, gc_spec).await;
        let dispatch_a = store.begin_vector_maintenance_dispatch(work_a.lease()).await.unwrap();
        let interrupted_gc = store
            .finish_vector_maintenance_job(
                &dispatch_a,
                *work_a.snapshot().job.revision(),
                VectorMaintenanceExecutionOutcome::Unknown {
                    reason: VectorMaintenanceFailureCode::Interrupted,
                },
            )
            .await
            .unwrap();
        drop(dispatch_a);
        assert_eq!(interrupted_gc.job.state, VectorMaintenanceJobState::RecoveryRequired);

        // Unpublished OrphanGc inspection resolves cleanly to RetryScheduled.
        let unpublished_inspection = store
            .inspect_vector_retirement_job_recovery(&resource, gc_job_id, interrupted_gc.job.revision, &identity)
            .await
            .unwrap();
        assert!(unpublished_inspection.published_progress().is_none());
        assert!(unpublished_inspection.requests().is_empty());
        let resolved_retry = store
            .resolve_vector_retirement_job_recovery(unpublished_inspection, Vec::new(), None)
            .await
            .unwrap();
        let mut retry_gc = resolved_retry.job;
        assert_eq!(retry_gc.state, VectorMaintenanceJobState::RetryScheduled);
        retry_gc.next_retry_at = Some(maintenance_format_time(OffsetDateTime::now_utc() - Duration::seconds(1)));
        let gc_path = store.paths.vector_maintenance_job_path(&resource, gc_job_id).unwrap();
        store
            .backend
            .put_object(
                RUSTFS_META_BUCKET,
                &gc_path,
                encode_vector_maintenance_record(&retry_gc).unwrap(),
                TableCatalogPutPrecondition::IfMatch(resolved_retry.etag),
            )
            .await
            .unwrap();

        let retry_snap = store
            .read_vector_maintenance_job(&resource, gc_job_id)
            .await
            .unwrap()
            .unwrap();
        let current_res = store
            .read_vector_maintenance_resource(&resource, entry.head().namespace(), entry.head().name())
            .await
            .unwrap();
        let worker_b = VectorMaintenanceWorker::try_new("worker-b".into(), Uuid::new_v4(), identity.clone()).unwrap();
        let VectorMaintenanceClaimOutcome::Acquired(work_b) = store
            .claim_vector_maintenance_job(
                &resource,
                gc_job_id,
                VectorMaintenanceClaimCondition::from_snapshot(&retry_snap, current_res),
                worker_b.clone(),
                Uuid::new_v4(),
            )
            .await
            .unwrap()
        else {
            panic!("worker B must claim RetryScheduled OrphanGc at attempt 2");
        };
        assert_eq!(work_b.lease().attempt(), 2);
        let dispatch_b = store.begin_vector_maintenance_dispatch(work_b.lease()).await.unwrap();
        let auth = store
            .publish_vector_retirement(
                &dispatch_b,
                prepared,
                Uuid::new_v4(),
                Uuid::new_v4(),
                CatalogCommitId::try_new(Uuid::new_v4().to_string()).unwrap(),
            )
            .await
            .unwrap();
        let progress = store.read_vector_retirement_progress(&dispatch_b, &auth).await.unwrap();
        let dispatch_id = Uuid::new_v4();
        let VectorRetirementDispatchAdmission::Ready(_) = store
            .begin_vector_retirement_delete(&dispatch_b, &auth, 0, progress.revision, dispatch_id)
            .await
            .unwrap()
        else {
            panic!("admit delete");
        };
        let in_flight = store.read_vector_retirement_progress(&dispatch_b, &auth).await.unwrap();
        let completed_progress = store
            .record_vector_retirement_delete(
                &dispatch_b,
                &auth,
                0,
                dispatch_id,
                in_flight.revision,
                VectorRetirementDeleteObservation::Committed(VectorDeleteAccountingV1::try_new(Some(11), None, true).unwrap()),
            )
            .await
            .unwrap();
        assert_eq!(completed_progress.state, VectorRetirementProgressState::Completed);

        // Simulate worker B crashing before finish_vector_maintenance_job (Running with expired lease).
        let running_snap = store
            .read_vector_maintenance_job(&resource, gc_job_id)
            .await
            .unwrap()
            .unwrap();
        drop(dispatch_b);
        let mut expired_gc = running_snap.job.clone();
        let past_exp = OffsetDateTime::now_utc() - Duration::seconds(2);
        let past_hb = past_exp - Duration::seconds(expired_gc.policy.lease_timeout_seconds as i64);
        expired_gc.created_at = maintenance_format_time(past_hb);
        expired_gc.updated_at = maintenance_format_time(past_hb);
        let lease = expired_gc.lease.as_mut().unwrap();
        lease.claimed_at = maintenance_format_time(past_hb);
        lease.heartbeat_at = maintenance_format_time(past_hb);
        lease.expires_at = maintenance_format_time(past_exp);
        store
            .backend
            .put_object(
                RUSTFS_META_BUCKET,
                &gc_path,
                encode_vector_maintenance_record(&expired_gc).unwrap(),
                TableCatalogPutPrecondition::IfMatch(running_snap.etag),
            )
            .await
            .unwrap();

        let completed_inspection = store
            .inspect_vector_retirement_job_recovery(&resource, gc_job_id, expired_gc.revision, &identity)
            .await
            .unwrap();
        assert_eq!(
            completed_inspection.published_progress().unwrap().state,
            VectorRetirementProgressState::Completed
        );
        let finished_gc = store
            .resolve_vector_retirement_job_recovery(completed_inspection, Vec::new(), None)
            .await
            .unwrap();
        assert_eq!(finished_gc.job.state, VectorMaintenanceJobState::Succeeded);

        // Delete the index and test catalog-only DeleteRecovery(DeleteIntent) expired-lease takeover & backoff.
        let (del_guard, current_entry) = store
            .begin_vector_operation(resource.vector_bucket().unwrap(), entry.head().namespace(), entry.head().name())
            .await
            .unwrap();
        store
            .delete_vector_index_with_guard(
                &del_guard,
                &current_entry,
                CatalogCommitId::try_new(Uuid::new_v4().to_string()).unwrap(),
            )
            .await
            .unwrap();
        drop(del_guard);

        let deleted_res = store
            .read_vector_maintenance_resource(&resource, entry.head().namespace(), entry.head().name())
            .await
            .unwrap();
        let source_copy = store
            .copy_vector_maintenance_source(&resource, deleted_res.source_intent().unwrap())
            .await
            .unwrap();
        let del_spec = VectorMaintenanceJobSpec::from_semantic(
            VectorMaintenanceSemanticSpec::try_new(
                resource_record,
                VectorMaintenanceKind::DeleteRecovery,
                VectorMaintenanceOrigin::Recovery,
                VectorMaintenanceInputV1::try_new(
                    deleted_res.head().cloned(),
                    Some(
                        VectorMaintenanceSourceV1::try_new(VectorMaintenanceSourceKind::DeleteIntent, (&source_copy).into())
                            .unwrap(),
                    ),
                    None,
                )
                .unwrap(),
                identity.clone(),
                None,
                VectorMaintenancePolicyV1::try_new(120, 30, 3, 10, 300).unwrap(),
            )
            .unwrap(),
        )
        .unwrap();
        let del_job_id = del_spec.job_id;
        let del_work_1 = claim_native_job(&store, del_spec).await;
        assert_eq!(del_work_1.lease().attempt(), 1);
        let del_dispatch_1 = store.begin_vector_maintenance_dispatch(del_work_1.lease()).await.unwrap();
        let del_interrupted = store
            .finish_vector_maintenance_job(
                &del_dispatch_1,
                *del_work_1.snapshot().job.revision(),
                VectorMaintenanceExecutionOutcome::Unknown {
                    reason: VectorMaintenanceFailureCode::StorageUnavailable,
                },
            )
            .await
            .unwrap();
        drop(del_dispatch_1);
        assert_eq!(del_interrupted.job.state, VectorMaintenanceJobState::RecoveryRequired);

        // Before 10s retry backoff expires, claiming returns NotDue.
        assert!(matches!(
            store
                .claim_vector_maintenance_job(
                    &resource,
                    del_job_id,
                    VectorMaintenanceClaimCondition::from_snapshot(&del_interrupted, deleted_res.clone()),
                    worker_b.clone(),
                    Uuid::new_v4(),
                )
                .await
                .unwrap(),
            VectorMaintenanceClaimOutcome::NotEligible(VectorMaintenanceNotEligible::NotDue)
        ));

        // Once backoff has elapsed, Worker B takes over attempt 2 cleanly.
        let mut due_del = del_interrupted.job.clone();
        due_del.created_at = maintenance_format_time(OffsetDateTime::now_utc() - Duration::seconds(30));
        due_del.updated_at = maintenance_format_time(OffsetDateTime::now_utc() - Duration::seconds(15));
        let del_path = store.paths.vector_maintenance_job_path(&resource, del_job_id).unwrap();
        store
            .backend
            .put_object(
                RUSTFS_META_BUCKET,
                &del_path,
                encode_vector_maintenance_record(&due_del).unwrap(),
                TableCatalogPutPrecondition::IfMatch(del_interrupted.etag),
            )
            .await
            .unwrap();
        let due_snap = store
            .read_vector_maintenance_job(&resource, del_job_id)
            .await
            .unwrap()
            .unwrap();
        let VectorMaintenanceClaimOutcome::Acquired(del_work_2) = store
            .claim_vector_maintenance_job(
                &resource,
                del_job_id,
                VectorMaintenanceClaimCondition::from_snapshot(&due_snap, deleted_res),
                worker_b,
                Uuid::new_v4(),
            )
            .await
            .unwrap()
        else {
            panic!("worker B must take over catalog-only DeleteRecovery at attempt 2");
        };
        assert_eq!(del_work_2.lease().attempt(), 2);
        assert_eq!(del_work_2.lease().worker_id(), "worker-b");
    });
}

#[test]
#[serial_test::serial]
fn superseded_retry_scheduled_optimization_job_resolves_to_succeeded_before_backoff_even_when_deleted() {
    use crate::tests::prepared_commit::{native_vector_index_fixture, run_native_vector_delete_test};
    run_native_vector_delete_test("vector-pr05-superseded-retry-scheduled", || async {
        let (store, original, _fixture) = native_vector_index_fixture().await;
        let entry = VectorCatalogEntry::from_entry(original).expect("vector entry");
        let resource = entry.head().resource_identity().clone();
        let entry = store
            .enroll_vector_maintenance(
                &entry,
                vector_maintenance_enroll_commit_id(&resource, &VectorMaintenanceHeadV1::from_entry(&entry).expect("v3 head"))
                    .expect("enroll commit id"),
            )
            .await
            .expect("enroll vector maintenance");
        let bucket_budget = VectorMaintenanceDiscoveryBudget::new(
            tokio_util::sync::CancellationToken::new(),
            tokio::time::Instant::now() + std::time::Duration::from_secs(10),
            std::num::NonZeroUsize::new(256).expect("bucket discovery budget"),
        );
        let mut discovered_buckets = Vec::new();
        let mut bucket_cursor = None;
        loop {
            let (page, next) = list_vector_maintenance_buckets(
                &store.backend,
                bucket_cursor.as_ref(),
                std::num::NonZeroU16::new(32).expect("bucket page limit"),
                &bucket_budget,
            )
            .await
            .expect("list vector maintenance buckets via identifier-tree leaf scan")
            .into_parts();
            discovered_buckets.extend(page);
            match next {
                Some(cursor) => bucket_cursor = Some(cursor),
                None => break,
            }
        }
        assert!(
            discovered_buckets.contains(resource.vector_bucket().expect("vector bucket")),
            "identifier-tree leaf scan must discover the enrolled vector bucket"
        );
        let base_head = VectorMaintenanceHeadV1::from_entry(&entry).expect("enrolled v4 head");
        let resource_record = VectorMaintenanceResourceV1::try_new(&resource, entry.head().namespace(), entry.head().name())
            .expect("maintenance resource record");
        let identity =
            VectorMaintenanceExecutionIdentityV1::try_new("maintenance-test".into(), [17; 16]).expect("execution identity");
        let long_backoff_policy = VectorMaintenancePolicyV1::try_new(120, 30, 3, 300, 300).expect("long backoff policy");

        let ann_spec = VectorMaintenanceJobSpec::from_semantic(
            VectorMaintenanceSemanticSpec::try_new(
                resource_record.clone(),
                VectorMaintenanceKind::AnnBuild,
                VectorMaintenanceOrigin::Periodic,
                VectorMaintenanceInputV1::try_new(Some(base_head.clone()), None, None).expect("ann input"),
                identity.clone(),
                None,
                long_backoff_policy.clone(),
            )
            .expect("ann semantic spec"),
        )
        .expect("ann job spec");
        let ann_job_id = ann_spec.job_id;
        let ann_work = claim_native_job(&store, ann_spec).await;
        let ann_guard = store
            .begin_vector_maintenance_dispatch(ann_work.lease())
            .await
            .expect("begin ann dispatch");
        let unresolved_ann = store
            .finish_vector_maintenance_job(
                &ann_guard,
                *ann_work.snapshot().job.revision(),
                VectorMaintenanceExecutionOutcome::Unknown {
                    reason: VectorMaintenanceFailureCode::Conflict,
                },
            )
            .await
            .expect("finish ann unknown conflict");
        drop(ann_guard);
        assert_eq!(unresolved_ann.job.state, VectorMaintenanceJobState::RecoveryRequired);

        let original_source = store
            .copy_vector_maintenance_source(&resource, unresolved_ann.observed_object())
            .await
            .expect("copy unresolved ann source");
        let recovery_spec = VectorMaintenanceJobSpec::from_semantic(
            VectorMaintenanceSemanticSpec::try_new(
                resource_record.clone(),
                VectorMaintenanceKind::CommitRecovery,
                VectorMaintenanceOrigin::Recovery,
                VectorMaintenanceInputV1::try_new(
                    None,
                    Some(
                        VectorMaintenanceSourceV1::try_new(
                            VectorMaintenanceSourceKind::MaintenanceJob,
                            (&original_source).into(),
                        )
                        .expect("recovery source"),
                    ),
                    None,
                )
                .expect("recovery input"),
                identity.clone(),
                None,
                long_backoff_policy,
            )
            .expect("recovery semantic spec"),
        )
        .expect("recovery job spec");
        let recovery_work = claim_native_job(&store, recovery_spec).await;
        let recovery_guard = store
            .begin_vector_maintenance_dispatch(recovery_work.lease())
            .await
            .expect("begin recovery dispatch");
        let ann_stage_id = vector_maintenance_stage_commit_id(ann_job_id, 1, "ann-build").expect("ann stage commit id");
        let not_prepared = VectorMaintenanceStageResultV1::try_new(
            "ann-build".into(),
            ann_stage_id.clone(),
            Some(base_head),
            None,
            VectorMaintenanceStageOutcome::NotPrepared,
            None,
        )
        .expect("not prepared stage");
        let completion =
            VectorMaintenanceOwnedCompletion::try_from_completed_operations(ann_work.lease(), Vec::new(), Vec::new())
                .expect("owned completion");
        let recovery_evidence = PreparedVectorMaintenanceRecovery::try_from_verified_parts(
            original_source,
            recovery_work.lease().clone(),
            vec![not_prepared],
            completion,
        )
        .expect("recovery evidence")
        .with_absent_candidates(vec![
            VectorMaintenanceAbsentStageCandidate::try_new(
                "ann-build".into(),
                CatalogObjectKey::try_new(format!("{}_versions/{}/2.manifest", resource.dataset_prefix(), ann_stage_id.as_str()))
                    .expect("absent candidate key"),
            )
            .expect("absent candidate"),
        ])
        .expect("attach absent candidate");
        let retry_scheduled = store
            .recover_vector_maintenance_job(&recovery_guard, &unresolved_ann, recovery_evidence)
            .await
            .expect("recover ann to RetryScheduled");
        let completed_ref = store
            .read_vector_maintenance_completed_original_with_guard(&recovery_guard)
            .await
            .expect("read completed original")
            .expect("completed original ref");
        store
            .finish_vector_maintenance_job(
                &recovery_guard,
                *recovery_work.snapshot().job.revision(),
                VectorMaintenanceExecutionOutcome::Completed {
                    result: Box::new(
                        VectorMaintenanceResultV1::try_for_work(
                            &recovery_work,
                            VectorMaintenanceResultEffect::Recovered,
                            Vec::new(),
                            Vec::new(),
                            Vec::new(),
                            vec![(&completed_ref).into()],
                            None,
                        )
                        .expect("recovery result"),
                    ),
                },
            )
            .await
            .expect("finish CommitRecovery");
        drop(recovery_guard);
        assert_eq!(retry_scheduled.job.state, VectorMaintenanceJobState::RetryScheduled);
        assert_eq!(retry_scheduled.job.attempt, 1);

        let worker = VectorMaintenanceWorker::try_new("worker-superseded".into(), Uuid::new_v4(), identity).expect("worker");
        let active_same_head = store
            .read_vector_maintenance_resource(&resource, entry.head().namespace(), entry.head().name())
            .await
            .expect("read active resource");
        assert!(matches!(
            store
                .claim_vector_maintenance_job(
                    &resource,
                    ann_job_id,
                    VectorMaintenanceClaimCondition::from_snapshot(&retry_scheduled, active_same_head),
                    worker.clone(),
                    Uuid::new_v4(),
                )
                .await
                .expect("claim on unchanged head"),
            VectorMaintenanceClaimOutcome::NotEligible(VectorMaintenanceNotEligible::NotDue)
        ));

        // Delete the index while AnnBuild is still 300s before `next_retry_at`: claiming must
        // immediately finalize it to `Succeeded` (`NoWork / Superseded`) so bucket retirement succeeds!
        let (del_guard, current_entry) = store
            .begin_vector_operation(
                resource.vector_bucket().expect("vector bucket"),
                entry.head().namespace(),
                entry.head().name(),
            )
            .await
            .expect("begin delete op");
        store
            .delete_vector_index_with_guard(
                &del_guard,
                &current_entry,
                CatalogCommitId::try_new(Uuid::new_v4().to_string()).expect("delete commit id"),
            )
            .await
            .expect("delete vector index");
        drop(del_guard);

        let deleted_res = store
            .read_vector_maintenance_resource(&resource, entry.head().namespace(), entry.head().name())
            .await
            .expect("read deleted resource");
        assert!(
            store
                .vector_deleted_resource_has_due_retirement_work(&resource_record, false, OffsetDateTime::now_utc())
                .await
                .expect("check deleted resource due work before claim"),
            "superseded RetryScheduled optimization job on a deleted resource must report due retirement work before next_retry_at"
        );
        let VectorMaintenanceClaimOutcome::Replay(finished) = store
            .claim_vector_maintenance_job(
                &resource,
                ann_job_id,
                VectorMaintenanceClaimCondition::from_snapshot(&retry_scheduled, deleted_res),
                worker,
                Uuid::new_v4(),
            )
            .await
            .expect("claim superseded RetryScheduled job")
        else {
            panic!("superseded RetryScheduled job must immediately replay as finalized Succeeded");
        };
        assert_eq!(finished.job.state, VectorMaintenanceJobState::Succeeded);
        assert_eq!(finished.job.attempt, 1);
        assert!(finished.job.failure.is_none());
        assert!(finished.job.next_retry_at.is_none());
        let result_ref = CatalogMetadataRef::try_from(finished.job.result_ref.as_ref().expect("result_ref")).expect("parse ref");
        let result_obj = store.maintenance_read_ref(&result_ref).await.expect("read result");
        let result = decode_vector_maintenance_record::<VectorMaintenanceResultV1>(&result_obj.data).expect("decode result");
        assert_eq!(result.recorded_by_job_id, ann_job_id);
        assert_eq!(result.attempt, 1);
        assert_eq!(result.effect, VectorMaintenanceResultEffect::NoWork);
        assert_eq!(result.reason, Some(VectorMaintenanceNoWorkReason::Superseded));

        // Verify DeleteVectorBucket Catalog source indexing and job-result validation accept both
        // the CommitRecovery job and the finalized superseded `NoWork / Superseded` AnnBuild job
        // (reaching the deleted-data retirement binding check rather than failing on unfinished jobs).
        let bucket = resource.vector_bucket().expect("vector bucket");
        let lifecycle = store
            .backend
            .acquire_bucket_lifecycle_read(bucket)
            .await
            .expect("bucket lifecycle read");
        let guard = lifecycle.lifecycle_guard.clone().expect("native lifecycle guard");
        let prep_err = store
            .prepare_vector_bucket_delete(bucket, guard, CatalogCleanupExecution::new(Uuid::new_v4()).expect("cleanup execution"))
            .await
            .expect_err("data retirement has not run yet");
        assert!(
            matches!(
                &prep_err,
                TableCatalogStoreError::Conflict(msg)
                    if msg.contains("Deleted resource lacks original complete retirement evidence")
            ),
            "expected source/job classification to pass and reach deleted-data retirement evidence check, got {prep_err:?}"
        );
    });
}
