mod native_abort_closure_tests {
    use super::*;
    use crate::disk::multipart_source::{
        MULTIPART_SOURCE_PROTOCOL_VERSION, MultipartAbortCertificate, MultipartAbortRound, MultipartSourceOperation,
        MultipartSourcePhase, MultipartSourceRequest, MultipartSourceResponse, MultipartSourceSnapshot, ProofVerificationContext,
        SourceGeneration,
    };
    use crate::layout::endpoints::{EndpointServerPools, PoolEndpoints};

    async fn operation(disk: &DiskStore, path: &str, operation: MultipartSourceOperation) -> MultipartSourceResponse {
        disk.recover_multipart_source(MultipartSourceRequest {
            protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
            path: path.to_owned(),
            operation,
        })
        .await
        .expect("real native Abort operation")
    }

    async fn source_snapshots(disks: &[DiskStore], path: &str) -> Vec<MultipartSourceSnapshot> {
        let mut snapshots = Vec::with_capacity(disks.len());
        for disk in disks {
            let MultipartSourceResponse::Inspected(inspection) =
                operation(disk, path, MultipartSourceOperation::Inspect { lineage: None }).await
            else {
                panic!("native Inspect response");
            };
            snapshots.push(inspection.snapshot.expect("actual source snapshot"));
        }
        snapshots
    }

    async fn prepare_certificate(disks: &[DiskStore], set: &SetDisks, path: &str) -> MultipartAbortCertificate {
        let physical = disks.iter().cloned().map(Some).collect::<Vec<_>>();
        let authority = set.multipart_proof_verification_context();
        bind_multipart_proof_snapshot(&physical, &authority).expect("bind actual complete physical cohort");
        let snapshots = source_snapshots(disks, path).await;
        let round = MultipartAbortRound {
            lineage: snapshots[0].lineage.clone(),
            generation: SourceGeneration {
                epoch: snapshots
                    .iter()
                    .map(|snapshot| snapshot.generation.epoch)
                    .max()
                    .expect("nonempty cohort")
                    + 1,
                nonce: Uuid::new_v4(),
            },
            round: Uuid::new_v4(),
        };
        let mut proofs = Vec::with_capacity(disks.len());
        let mut disk_ids = Vec::with_capacity(disks.len());
        for (slot, disk) in disks.iter().enumerate() {
            let MultipartSourceResponse::AbortPrepared(proof) = operation(
                disk,
                path,
                MultipartSourceOperation::PrepareAbort {
                    expected: snapshots[slot].clone(),
                    round: round.clone(),
                },
            )
            .await
            else {
                panic!("native PrepareAbort response");
            };
            assert_eq!(proof.snapshot.physical_slot, slot);
            assert_eq!(proof.snapshot.phase, MultipartSourcePhase::Aborting);
            assert!(proof.snapshot.head_sha256.is_none() && proof.snapshot.capability_sha256.is_none());
            disk_ids.push(disk.get_disk_id().await.expect("actual disk ID").expect("formatted disk"));
            proofs.push(proof);
        }
        let certificate = MultipartAbortCertificate { round, disk_ids, proofs };
        certificate
            .verify_with_authority(&authority)
            .expect("complete N physical closure certificate");
        certificate
    }

    async fn cold_reopen(disks: Vec<DiskStore>, set: Arc<SetDisks>) -> (Vec<DiskStore>, Arc<SetDisks>) {
        let endpoints = disks.iter().map(|disk| disk.endpoint()).collect::<Vec<_>>();
        let format = set.format.clone();
        let old_context = Arc::downgrade(&set.ctx);
        let old_authority = match set.multipart_proof_verification_context() {
            ProofVerificationContext::Local(authority) => Arc::downgrade(&authority),
            ProofVerificationContext::RpcOnly => panic!("isolated native authority required"),
        };
        drop(set);
        drop(disks);
        assert!(old_context.upgrade().is_none(), "all old InstanceContext owners must die");
        assert!(
            old_authority.upgrade().is_none(),
            "no old local proof authority may hydrate cold evidence"
        );
        let mut reopened = Vec::with_capacity(endpoints.len());
        for endpoint in &endpoints {
            reopened.push(
                new_disk(
                    endpoint,
                    &DiskOption {
                        cleanup: false,
                        health_check: false,
                    },
                )
                .await
                .expect("cold formatted disk reopen"),
            );
        }
        let context = Arc::new(crate::runtime::instance::InstanceContext::new());
        context.update_erasure_type(SetupType::Erasure).await;
        context
            .bind_multipart_proof_topology(&EndpointServerPools(vec![PoolEndpoints {
                legacy: false,
                set_count: 1,
                drives_per_set: 4,
                endpoints: endpoints.clone().into(),
                cmd_line: String::new(),
                platform: String::new(),
            }]))
            .expect("fresh complete physical topology");
        let cold = SetDisks::new_with_instance_ctx(
            "native-abort-cold-owner".to_owned(),
            Arc::new(RwLock::new(reopened.iter().cloned().map(Some).collect())),
            4,
            2,
            0,
            0,
            endpoints,
            format,
            Vec::new(),
            context,
        )
        .await;
        // Direct disk inspection needs the same verified instance binding that
        // production coordinator entry points establish before native RPCs.
        bind_multipart_proof_snapshot(
            &reopened.iter().cloned().map(Some).collect::<Vec<_>>(),
            &cold.multipart_proof_verification_context(),
        )
        .expect("bind the actual cold physical cohort to its new native proof authority");
        (reopened, cold)
    }

    async fn rename_fanout_slot_for_physical_source(
        set: &SetDisks,
        disks: &[DiskStore],
        bucket: &str,
        object: &str,
        upload: &str,
        physical_slot: usize,
    ) -> usize {
        let (source, metadata) = set
            .check_upload_id_exists(bucket, object, upload, true)
            .await
            .expect("read the actual physical source layout before fault injection");
        let fanout_slot = metadata[physical_slot]
            .erasure
            .index
            .checked_sub(1)
            .filter(|slot| *slot < disks.len())
            .expect("actual source uses a valid one-based erasure role");
        let physical = disks.iter().cloned().map(Some).collect::<Vec<_>>();
        let (shuffled, _) = SetDisks::shuffle_disks_and_parts_metadata_by_index(&physical, &metadata, &source);
        assert_eq!(
            shuffled[fanout_slot]
                .as_ref()
                .expect("actual fanout participant")
                .get_disk_id()
                .await
                .expect("fanout disk ID"),
            disks[physical_slot].get_disk_id().await.expect("physical disk ID"),
            "rename fault indices follow erasure order, so select the actual physical producer explicitly"
        );
        fanout_slot
    }

    async fn originals(disks: &[DiskStore], path: &str) -> Vec<Bytes> {
        let mut raw = Vec::with_capacity(disks.len());
        for disk in disks {
            raw.push(
                disk.read_all(RUSTFS_META_MULTIPART_BUCKET, &format!("{path}/{STORAGE_FORMAT_FILE}"))
                    .await
                    .expect("snapshot actual initial original bytes"),
            );
        }
        raw
    }

    async fn body(set: &SetDisks, bucket: &str, object: &str, opts: &ObjectOptions) -> Vec<u8> {
        let mut reader = set
            .get_object_reader(bucket, object, None, HeaderMap::new(), opts)
            .await
            .expect("read actual target body");
        let mut bytes = Vec::new();
        reader
            .stream
            .read_to_end(&mut bytes)
            .await
            .expect("read the whole actual target body");
        bytes
    }

    #[tokio::test]
    async fn native_abort_requires_all_originals_and_preserves_every_source_on_missing_witness() {
        for missing in [false, true] {
            let (dirs, disks, set) = hermetic_set_disks(4).await;
            let bucket = "native-abort-all-originals";
            let object = if missing { "missing" } else { "healthy" };
            make_bucket_on_all(&disks, bucket).await;
            let (upload, _) = stage_upload_with_create_opts(&set, bucket, object, &[0x64; 4096], &ObjectOptions::default()).await;
            let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
            let before = originals(&disks, &path).await;
            for disk in &disks {
                let fi = disk
                    .read_version("", RUSTFS_META_MULTIPART_BUCKET, &path, "", &ReadOptions::default())
                    .await
                    .expect("marked initial source");
                assert!(native_source_protocol(&fi).expect("known birth marker"));
            }
            if missing {
                disks[3]
                    .delete(RUSTFS_META_MULTIPART_BUCKET, &format!("{path}/{STORAGE_FORMAT_FILE}"), Default::default())
                    .await
                    .expect("model initial publication without one physical original witness");
            }
            let aborted = set
                .abort_multipart_upload(bucket, object, &upload, &ObjectOptions::default())
                .await;
            if missing {
                assert!(
                    matches!(aborted, Err(StorageError::ErasureWriteQuorum | StorageError::InsufficientWriteQuorum(..))),
                    "marked native source cannot take the legacy read-quorum shortcut: {aborted:?}"
                );
                for (slot, dir) in dirs.iter().enumerate() {
                    assert!(
                        dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists(),
                        "no source root is deleted"
                    );
                    if slot != 3 {
                        assert_eq!(
                            disks[slot]
                                .read_all(RUSTFS_META_MULTIPART_BUCKET, &format!("{path}/{STORAGE_FORMAT_FILE}"))
                                .await
                                .expect("unchanged actual source"),
                            before[slot]
                        );
                    }
                }
            } else {
                aborted.expect("healthy full-N native upload can be ordinarily aborted");
                for dir in dirs {
                    assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
                }
            }
        }
    }

    #[tokio::test]
    async fn native_abort_unknown_disk_keeps_original_bytes_and_never_starts_deletion() {
        let (dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "native-abort-unknown";
        let object = "object";
        make_bucket_on_all(&disks, bucket).await;
        let (upload, _) = stage_upload_with_create_opts(&set, bucket, object, &[0x65; 4096], &ObjectOptions::default()).await;
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let before = originals(&disks, &path).await;
        let saved2 = set.disks.write().await[2].take();
        let saved3 = set.disks.write().await[3].take();
        {
            let sub_quorum = vec![Some(disks[0].clone()), Some(disks[1].clone()), None, None];
            let err = prepare_source_cleanup(
                &sub_quorum,
                set.cohort_disk_ids().expect("cohort disk IDs"),
                bucket,
                object,
                &path,
                true,
                &set.multipart_proof_verification_context(),
            )
            .await
            .err()
            .expect("sub-quorum participants cannot start native closure");
            assert_eq!(err, DiskError::ErasureWriteQuorum);
        }
        let failed = set
            .abort_multipart_upload(bucket, object, &upload, &ObjectOptions::default())
            .await;
        assert!(failed.is_err(), "sub-quorum participants cannot certify native closure");
        set.disks.write().await[2] = saved2;
        set.disks.write().await[3] = saved3;
        assert_eq!(originals(&disks, &path).await, before);
        for dir in &dirs {
            assert!(
                dir.path()
                    .join(RUSTFS_META_MULTIPART_BUCKET)
                    .join(&path)
                    .join(STORAGE_FORMAT_FILE)
                    .exists(),
                "sub-quorum abort rejection must never retire any participant head"
            );
        }
        set.abort_multipart_upload(bucket, object, &upload, &ObjectOptions::default())
            .await
            .expect("the same upload can abort once write quorum returns");
    }

    #[tokio::test]
    async fn native_abort_partial_prepare_cold_reopen_unifies_without_recreating_a_head() {
        let (dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "native-abort-partial-prepare";
        let object = "object";
        make_bucket_on_all(&disks, bucket).await;
        let (upload, _) = stage_upload_with_create_opts(&set, bucket, object, &[0x66; 4096], &ObjectOptions::default()).await;
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let before = originals(&disks, &path).await;
        {
            let physical = disks.iter().cloned().map(Some).collect::<Vec<_>>();
            bind_multipart_proof_snapshot(&physical, &set.multipart_proof_verification_context()).expect("real topology");
            let snapshot = source_snapshots(&disks, &path).await.remove(0);
            let round = MultipartAbortRound {
                lineage: snapshot.lineage.clone(),
                generation: SourceGeneration {
                    epoch: snapshot.generation.epoch + 1,
                    nonce: Uuid::new_v4(),
                },
                round: Uuid::new_v4(),
            };
            let response = operation(
                &disks[0],
                &path,
                MultipartSourceOperation::PrepareAbort {
                    expected: snapshot,
                    round,
                },
            )
            .await;
            assert!(matches!(response, MultipartSourceResponse::AbortPrepared(_)));
        }
        assert!(matches!(
            disks[0]
                .read_all(RUSTFS_META_MULTIPART_BUCKET, &format!("{path}/{STORAGE_FORMAT_FILE}"))
                .await,
            Err(DiskError::FileNotFound)
        ));
        for (slot, disk) in disks.iter().enumerate() {
            assert_eq!(retained_native_multipart_original(disk, slot, bucket, object, &path).await, before[slot]);
        }
        let (reopened, cold) = cold_reopen(disks, set).await;
        cold.abort_multipart_upload(bucket, object, &upload, &ObjectOptions::default())
            .await
            .expect("abandoned preparation converges to a new closed round under a new authority");
        for dir in dirs {
            assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
        }
        drop(reopened);
    }

    #[tokio::test]
    async fn native_abort_partial_certificate_commit_cold_reopen_preserves_full_n_authority() {
        let (dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "native-abort-partial-commit";
        let object = "object";
        make_bucket_on_all(&disks, bucket).await;
        let (upload, _) = stage_upload_with_create_opts(&set, bucket, object, &[0x67; 4096], &ObjectOptions::default()).await;
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let before = originals(&disks, &path).await;
        {
            let certificate = prepare_certificate(&disks, &set, &path).await;
            let response = operation(
                &disks[0],
                &path,
                MultipartSourceOperation::CommitAbort {
                    expected: certificate.proofs[0].snapshot.clone(),
                    certificate,
                },
            )
            .await;
            assert!(matches!(response, MultipartSourceResponse::AbortCommitted(_)));
        }
        for (slot, disk) in disks.iter().enumerate() {
            assert_eq!(retained_native_multipart_original(disk, slot, bucket, object, &path).await, before[slot]);
        }
        let (_reopened, cold) = cold_reopen(disks, set).await;
        cold.abort_multipart_upload(bucket, object, &upload, &ObjectOptions::default())
            .await
            .expect("one persisted complete N certificate resumes the all-copy barrier before cleanup");
        for dir in dirs {
            assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
        }
    }

    #[tokio::test]
    async fn stale_cleanup_reclaims_certified_one_and_two_disk_residuals_after_reopen() {
        for survivors in [1, 2] {
            let (dirs, disks, set) = hermetic_set_disks(4).await;
            let bucket = "native-stale-certified";
            let object = format!("survivors-{survivors}");
            make_bucket_on_all(&disks, bucket).await;
            let opts = ObjectOptions {
                max_parity: true,
                ..Default::default()
            };
            let (upload, _) = stage_upload_with_create_opts(&set, bucket, &object, &[0x61; 4096], &opts).await;
            let path = SetDisks::get_upload_id_dir(bucket, &object, &upload);
            let before = originals(&disks, &path).await;
            {
                let physical = disks.iter().cloned().map(Some).collect::<Vec<_>>();
                let SourceCleanupAuthority::Native { certificate, snapshots } = prepare_source_cleanup(
                    &physical,
                    set.cohort_disk_ids().expect("cohort disk IDs"),
                    bucket,
                    &object,
                    &path,
                    true,
                    &set.multipart_proof_verification_context(),
                )
                .await
                .expect("close every original and persist the certificate") else {
                    panic!("native upload must retain a native certificate")
                };
                for slot in 0..(4 - survivors) {
                    let response = operation(
                        &disks[slot],
                        &path,
                        MultipartSourceOperation::DeleteAborted {
                            expected: snapshots[slot].clone().expect("actual certified source"),
                            certificate: certificate.as_ref().clone(),
                        },
                    )
                    .await;
                    assert!(matches!(response, MultipartSourceResponse::AbortDeleted(_)));
                }
            }
            let (reopened, cold) = cold_reopen(disks, set).await;
            for slot in (4 - survivors)..4 {
                assert_eq!(
                    retained_native_multipart_original(&reopened[slot], slot, bucket, &object, &path).await,
                    before[slot]
                );
            }
            cold.lock_stale_multipart_cleanup(&path)
                .await
                .expect("complete certificate authorizes the background retry")
                .delete(&cold)
                .await
                .expect("background retry removes certified survivors");
            for dir in &dirs {
                assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
            }
            assert!(
                cold.lock_stale_multipart_cleanup(&path).await.is_err(),
                "a repeated pass must not recreate the retired upload"
            );
        }
    }

    #[tokio::test]
    #[serial]
    async fn stale_certified_residual_survives_lock_loss_then_converges() {
        let target = Arc::new(std::sync::RwLock::new(None));
        let refresh_calls = Arc::new(AtomicUsize::new(0));
        let lockers: Vec<Arc<dyn LockClient>> = (0..4)
            .map(|_| {
                Arc::new(SelectiveLockLossClient::new(Arc::clone(&target), Arc::clone(&refresh_calls))) as Arc<dyn LockClient>
            })
            .collect();
        let (dirs, disks, set) = hermetic_set_disks_with_lockers(4, 0, 2, lockers).await;
        let bucket = "stale-certified-lock-loss";
        let object = "object";
        make_bucket_on_all(&disks, bucket).await;
        let opts = ObjectOptions {
            max_parity: true,
            ..Default::default()
        };
        let (upload, _) = stage_upload_with_create_opts(&set, bucket, object, &[0x63; 4096], &opts).await;
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let (fi, _) = set
            .check_upload_id_exists(bucket, object, &upload, false)
            .await
            .expect("source metadata before closure");
        let part_path = format!("{path}/{}/part.1", fi.data_dir.expect("source data directory"));
        let original = originals(&disks, &path).await;
        let surviving_part = disks[3]
            .read_all(RUSTFS_META_MULTIPART_BUCKET, &part_path)
            .await
            .expect("snapshot surviving shard");
        {
            let physical = disks.iter().cloned().map(Some).collect::<Vec<_>>();
            let SourceCleanupAuthority::Native { certificate, snapshots } = prepare_source_cleanup(
                &physical,
                set.cohort_disk_ids().expect("cohort disk IDs"),
                bucket,
                object,
                &path,
                true,
                &set.multipart_proof_verification_context(),
            )
            .await
            .expect("all original participants close and persist the certificate") else {
                panic!("native certificate required")
            };
            let authority = set.multipart_proof_verification_context();
            let mut ids = certificate.disk_ids.iter().copied().map(Some).collect::<Vec<_>>();
            ids[0] = None;
            assert_eq!(
                crate::set_disk::core::multipart_source::abort_certificate_cohort(&certificate, &ids, &authority),
                Ok(()),
                "a single unavailable participant still leaves write quorum matching cohort identities"
            );
            ids[2] = None;
            assert_eq!(
                crate::set_disk::core::multipart_source::abort_certificate_cohort(&certificate, &ids, &authority),
                Err(DiskError::ErasureWriteQuorum),
                "sub-quorum matching participants remain a retryable proof gap"
            );
            ids[2] = Some(certificate.disk_ids[2]);
            ids[1] = Some(Uuid::new_v4());
            assert_eq!(
                crate::set_disk::core::multipart_source::abort_certificate_cohort(&certificate, &ids, &authority),
                Err(DiskError::FileCorrupt),
                "a missing participant cannot hide a known identity conflict"
            );
            ids[0] = Some(Uuid::new_v4());
            ids[1] = Some(certificate.disk_ids[1]);
            assert_eq!(
                crate::set_disk::core::multipart_source::abort_certificate_cohort(&certificate, &ids, &authority),
                Err(DiskError::FileCorrupt),
                "a known different identity remains a certificate conflict"
            );
            for slot in 0..3 {
                let response = operation(
                    &disks[slot],
                    &path,
                    MultipartSourceOperation::DeleteAborted {
                        expected: snapshots[slot].clone().expect("certified source"),
                        certificate: certificate.as_ref().clone(),
                    },
                )
                .await;
                assert!(matches!(response, MultipartSourceResponse::AbortDeleted(_)));
            }
        }
        assert!(dirs[3].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
        let offline0 = set.disks.write().await[0]
            .take()
            .expect("take first participant offline");
        let offline1 = set.disks.write().await[1]
            .take()
            .expect("take second participant offline");
        let rejected = set.lock_stale_multipart_cleanup(&path).await;
        set.disks.write().await[0] = Some(offline0);
        set.disks.write().await[1] = Some(offline1);
        let err = rejected
            .err()
            .expect("a certificate must not substitute for sub-quorum participants");
        assert!(
            matches!(err, StorageError::ErasureWriteQuorum | StorageError::InsufficientWriteQuorum(..)),
            "sub-quorum participants must be reported as a quorum failure: {err:?}"
        );
        assert_eq!(retained_native_multipart_original(&disks[3], 3, bucket, object, &path).await, original[3]);
        assert_eq!(
            disks[3]
                .read_all(RUSTFS_META_MULTIPART_BUCKET, &part_path)
                .await
                .expect("surviving shard while a participant was offline"),
            surviving_part
        );
        tokio::time::pause();
        *target.write().expect("lock-loss target") =
            Some(rustfs_lock::ObjectKey::new(RUSTFS_META_MULTIPART_BUCKET, path.clone()));
        let _setup_type_guard = SetupTypeGuard::switch_to(SetupType::DistErasure).await;
        let guard = set
            .lock_stale_multipart_cleanup(&path)
            .await
            .expect("certificate admits the one-disk residual");
        tokio::time::advance(Duration::from_secs(11)).await;
        for _ in 0..20 {
            if guard.is_lock_lost() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(refresh_calls.load(Ordering::Acquire) > 0, "the real lock refresh must fail");
        assert!(guard.is_lock_lost(), "the cleanup guard must observe lock loss");
        // Real disk I/O must not run under Tokio's auto-advancing paused clock:
        // a pending blocking operation could otherwise exhaust its timeout.
        tokio::time::resume();
        let err = guard.delete(&set).await.expect_err("lock loss must fence physical deletion");
        assert!(matches!(err, StorageError::NamespaceLockQuorumUnavailable { .. }), "{err:?}");
        assert_eq!(retained_native_multipart_original(&disks[3], 3, bucket, object, &path).await, original[3]);
        assert_eq!(
            disks[3]
                .read_all(RUSTFS_META_MULTIPART_BUCKET, &part_path)
                .await
                .expect("surviving shard after loss"),
            surviving_part
        );

        *target.write().expect("restore lock service") = None;
        set.lock_stale_multipart_cleanup(&path)
            .await
            .expect("reacquire the cleanup lock")
            .delete(&set)
            .await
            .expect("the certified residual converges after lock recovery");
        for dir in &dirs {
            assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
        }
    }

    #[tokio::test]
    async fn native_abort_partial_delete_surviving_producer_confirms_current_and_historical_exact_target() {
        use crate::set_disk::core::io_primitives::{rename_fault_injection, rollback_fault_injection};
        for historical in [false, true] {
            let (dirs, disks, set) = hermetic_set_disks(4).await;
            let bucket = "native-abort-surviving-producer";
            let object = if historical { "historical" } else { "current" };
            let opts = ObjectOptions {
                versioned: historical,
                ..Default::default()
            };
            make_bucket_on_all(&disks, bucket).await;
            let expected_body = vec![0x68; 4096];
            let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &expected_body, &opts).await;
            let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
            let before = originals(&disks, &path).await;
            let failed_fanout = rename_fanout_slot_for_physical_source(&set, &disks, bucket, object, &upload, 3).await;
            {
                let rename_fault = rename_fault_injection::fail_rename_on(object, &[failed_fanout]);
                let coordinator_fault =
                    rollback_fault_injection::arm(object, 0, rollback_fault_injection::Fault::CoordinatorPanic);
                set.clone()
                    .complete_multipart_upload(bucket, object, &upload, parts.clone(), &opts)
                    .await
                    .expect_err("crash the coordinator after the actual three producer publications");
                drop(coordinator_fault);
                drop(rename_fault);
            }
            drop(
                set.acquire_write_lock_diag("native_abort_producer_tail", bucket, object)
                    .await
                    .expect("actual object owners drain"),
            );
            let completed = set
                .get_object_info(bucket, object, &opts)
                .await
                .expect("the real three-producer target exists");
            for (slot, disk) in disks.iter().enumerate() {
                let actual = disk.read_version("", bucket, object, "", &ReadOptions::default()).await;
                if slot < 3 {
                    let actual = actual.expect("each of physical slots 0/1/2 really produced C");
                    let publication = publication_identity(&actual)
                        .expect("strict native target tuple")
                        .expect("actual C producer");
                    assert_eq!(publication.lineage.path, path);
                    assert_eq!(actual.erasure.index, actual.erasure.distribution[slot]);
                    assert_eq!(actual.data_dir, completed.data_dir);
                    assert_eq!(
                        actual.version_id.filter(|id| !id.is_nil()),
                        completed.version_id.filter(|id| !id.is_nil())
                    );
                } else {
                    assert!(
                        matches!(actual, Err(DiskError::FileNotFound | DiskError::FileVersionNotFound)),
                        "physical slot3 must have no C and cannot later supply a RootMissing C vote: {actual:?}"
                    );
                }
            }
            let target_opts = ObjectOptions {
                versioned: historical,
                version_id: completed
                    .version_id
                    .filter(|version| !version.is_nil())
                    .map(|version| version.to_string()),
                ..Default::default()
            };
            assert_eq!(body(&set, bucket, object, &target_opts).await, expected_body);
            if historical {
                set.put_object(
                    bucket,
                    object,
                    &mut PutObjReader::from_vec(vec![0x69; 37]),
                    &ObjectOptions {
                        versioned: true,
                        write_completion: crate::object_api::WriteCompletion::TailDrained,
                        ..Default::default()
                    },
                )
                .await
                .expect("real successor PUT makes C a historical exact target");
            }
            {
                let physical = disks.iter().cloned().map(Some).collect::<Vec<_>>();
                let SourceCleanupAuthority::Native { certificate, snapshots } = prepare_source_cleanup(
                    &physical,
                    set.cohort_disk_ids().expect("cohort disk IDs"),
                    bucket,
                    object,
                    &path,
                    true,
                    &set.multipart_proof_verification_context(),
                )
                .await
                .expect("real all-N closure and all-copy commit") else {
                    panic!("marked native closure");
                };
                for slot in [0, 1, 3] {
                    let response = operation(
                        &disks[slot],
                        &path,
                        MultipartSourceOperation::DeleteAborted {
                            expected: snapshots[slot].clone().expect("actual committed source"),
                            certificate: certificate.as_ref().clone(),
                        },
                    )
                    .await;
                    assert!(matches!(response, MultipartSourceResponse::AbortDeleted(_)));
                }
            }
            assert!(!dirs[0].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
            assert!(!dirs[1].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
            assert!(dirs[2].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
            assert!(!dirs[3].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
            let (reopened, cold) = cold_reopen(disks, set).await;
            assert_eq!(
                retained_native_multipart_original(&reopened[2], 2, bucket, object, &path).await,
                before[2]
            );
            let replayed = cold
                .replay_completed_multipart_upload(bucket, object, &upload, &parts, None, &opts)
                .await
                .expect("fresh Q must include the surviving Aborting true producer")
                .expect("exact current/historical completed C");
            assert!(replayed.multipart_completion_replayed);
            assert_eq!(replayed.etag, completed.etag);
            assert_eq!(replayed.version_id, completed.version_id);
            assert_eq!(body(&cold, bucket, object, &target_opts).await, expected_body);
            cold.abort_multipart_upload(bucket, object, &upload, &opts)
                .await
                .expect("certified original on one remaining root can finish cold cleanup");
            for dir in &dirs {
                assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
            }
            assert_eq!(body(&cold, bucket, object, &target_opts).await, expected_body);
            if historical {
                assert_eq!(body(&cold, bucket, object, &opts).await, vec![0x69; 37]);
            }
        }
    }

    #[tokio::test]
    async fn native_birth_upgrade_is_guarded_and_readonly_cleanup_does_not_mark_legacy() {
        let (_dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "native-birth-upgrade";
        let object = "object";
        make_bucket_on_all(&disks, bucket).await;
        let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &[0x6a; 4096], &ObjectOptions::default()).await;
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        pin_historical_unmarked_upload(&disks, bucket, &path).await;
        let before = originals(&disks, &path).await;
        set.check_multipart_upload_path_exists(bucket, object, &upload, &path, MultipartMetadataQuorum::Read, true)
            .await
            .expect("readonly legacy cleanup identity lookup");
        assert_eq!(
            originals(&disks, &path).await,
            before,
            "readonly discovery cannot upgrade or create a private state"
        );
        {
            let _guard = set
                .acquire_multipart_upload_write_lock("native_birth_upgrade", bucket, object, &upload, &ObjectOptions::default())
                .await
                .expect("canonical source upgrade guard");
            let physical = disks.iter().cloned().map(Some).collect::<Vec<_>>();
            upgrade_legacy_source(&physical, bucket, object, &path, &set.multipart_proof_verification_context())
                .await
                .expect("exact-identity native upgrade through every physical source owner");
            for disk in &disks {
                let fi = disk
                    .read_version("", RUSTFS_META_MULTIPART_BUCKET, &path, "", &ReadOptions::default())
                    .await
                    .expect("marked source");
                assert!(native_source_protocol(&fi).expect("strict dual-family marker"));
            }
        }
        set.clone()
            .complete_multipart_upload(bucket, object, &upload, parts, &ObjectOptions::default())
            .await
            .expect("upgraded legacy source publishes through the real native path");
        for disk in &disks {
            let fi = disk
                .read_version("", bucket, object, "", &ReadOptions::default())
                .await
                .expect("actual final metadata");
            assert!(
                !rustfs_utils::http::contains_key_str(&fi.metadata, crate::disk::multipart_source::NATIVE_SOURCE_PROTOCOL_SUFFIX),
                "the source-only protocol marker cannot leak into target equivalence metadata"
            );
        }
        assert_eq!(body(&set, bucket, object, &ObjectOptions::default()).await, vec![0x6a; 4096]);
    }
    #[tokio::test]
    async fn native_birth_partial_upgrade_cold_reopen_completes_without_a_quorum_dead_end() {
        let (_dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "native-birth-partial-upgrade";
        let object = "object";
        make_bucket_on_all(&disks, bucket).await;
        let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &[0x6b; 4096], &ObjectOptions::default()).await;
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        pin_historical_unmarked_upload(&disks, bucket, &path).await;
        {
            let physical = disks.iter().cloned().map(Some).collect::<Vec<_>>();
            bind_multipart_proof_snapshot(&physical, &set.multipart_proof_verification_context()).expect("actual topology");
            let snapshots = source_snapshots(&disks, &path).await;
            for slot in [0, 1] {
                let response = operation(
                    &disks[slot],
                    &path,
                    MultipartSourceOperation::UpgradeLegacy {
                        expected: snapshots[slot].clone(),
                    },
                )
                .await;
                assert!(matches!(response, MultipartSourceResponse::LegacyUpgraded(_)));
            }
            for (slot, disk) in disks.iter().enumerate() {
                let fi = disk
                    .read_version("", RUSTFS_META_MULTIPART_BUCKET, &path, "", &ReadOptions::default())
                    .await
                    .expect("actual partially upgraded source");
                assert_eq!(native_source_protocol(&fi).expect("known protocol aliases"), slot < 2);
            }
        }
        let (reopened, cold) = cold_reopen(disks, set).await;
        cold.clone()
            .complete_multipart_upload(bucket, object, &upload, parts, &ObjectOptions::default())
            .await
            .expect("cold retry resumes a partial upgrade before dispatching native publication");
        assert_eq!(body(&cold, bucket, object, &ObjectOptions::default()).await, vec![0x6b; 4096]);
        for disk in &reopened {
            let final_info = disk
                .read_version("", bucket, object, "", &ReadOptions::default())
                .await
                .expect("actual completed target");
            assert!(!rustfs_utils::http::contains_key_str(
                &final_info.metadata,
                crate::disk::multipart_source::NATIVE_SOURCE_PROTOCOL_SUFFIX
            ));
        }
    }
    #[tokio::test]
    async fn native_orphan_controls_veto_genuine_legacy_read_quorum_without_deleting_any_source_or_target() {
        use crate::set_disk::core::io_primitives::{rename_fault_injection, rollback_fault_injection};
        use std::{
            collections::BTreeMap,
            path::{Path, PathBuf},
        };

        fn exact_tree(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
            let mut result = BTreeMap::new();
            if !root.exists() {
                return result;
            }
            let mut pending = vec![root.to_path_buf()];
            while let Some(path) = pending.pop() {
                let metadata = std::fs::symlink_metadata(&path).expect("inspect actual fixture tree");
                let relative = path
                    .strip_prefix(root)
                    .expect("fixture entry belongs to its exact root")
                    .to_path_buf();
                if metadata.is_dir() {
                    result.insert(relative, None);
                    pending.extend(
                        std::fs::read_dir(&path)
                            .expect("list actual fixture tree")
                            .map(|entry| entry.expect("actual fixture entry").path()),
                    );
                } else {
                    assert!(
                        metadata.is_file(),
                        "source and target fixtures contain only ordinary files and directories"
                    );
                    result.insert(relative, Some(std::fs::read(&path).expect("snapshot every actual file byte")));
                }
            }
            result
        }

        let (dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "native-orphan-legacy-veto";
        let object = "object";
        make_bucket_on_all(&disks, bucket).await;
        let predecessor = vec![0x71; 4096];
        set.put_object(
            bucket,
            object,
            &mut PutObjReader::from_vec(predecessor.clone()),
            &ObjectOptions {
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                ..Default::default()
            },
        )
        .await
        .expect("seed a real predecessor whose whole body remains readable");
        let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &[0x72; 4096], &ObjectOptions::default()).await;
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let initial = originals(&disks, &path).await;
        let producer_fanout = rename_fanout_slot_for_physical_source(&set, &disks, bucket, object, &upload, 0).await;
        let failed_fanout = (0..disks.len()).filter(|slot| *slot != producer_fanout).collect::<Vec<_>>();
        {
            let rename_fault = rename_fault_injection::fail_rename_on(object, &failed_fanout);
            let coordinator_fault = rollback_fault_injection::arm(object, 0, rollback_fault_injection::Fault::CoordinatorPanic);
            set.clone()
                .complete_multipart_upload(bucket, object, &upload, parts, &ObjectOptions::default())
                .await
                .expect_err("stop the coordinator after exactly one actual native publication");
            drop(coordinator_fault);
            drop(rename_fault);
        }
        drop(
            set.acquire_write_lock_diag("orphan_legacy_veto_tail", bucket, object)
                .await
                .expect("actual publication owners drain"),
        );
        let produced = disks[0]
            .read_version("", bucket, object, "", &ReadOptions::default())
            .await
            .expect("read the actual single-producer target metadata");
        let publication = publication_identity(&produced)
            .expect("strict native publication tuple")
            .expect("real producer C");
        assert_eq!(publication.lineage.path, path);
        assert_eq!(produced.erasure.index, produced.erasure.distribution[0]);
        let challenge = Uuid::new_v4();
        let MultipartSourceResponse::TerminalConfirmed(proof) = operation(
            &disks[0],
            &path,
            MultipartSourceOperation::ConfirmTerminal {
                expected: None,
                publication: publication.clone(),
                challenge,
            },
        )
        .await
        else {
            panic!("real physical producer must return a native exact-target proof");
        };
        proof
            .verify_with_authority(&set.multipart_proof_verification_context())
            .expect("real native proof authority");
        assert_eq!(proof.kind, crate::disk::multipart_source::MultipartProofKind::TerminalTarget);
        assert_eq!(proof.challenge, challenge);
        assert_eq!(proof.snapshot.physical_slot, 0);
        assert_eq!(
            Some(proof.snapshot.disk_id),
            disks[0].get_disk_id().await.expect("actual producer disk ID")
        );
        assert_eq!(proof.snapshot.publication.as_ref(), Some(&publication));
        drop(proof);
        assert_eq!(retained_native_multipart_original(&disks[0], 0, bucket, object, &path).await, initial[0]);
        let source0 = dirs[0].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path);
        assert!(
            !source0.join(STORAGE_FORMAT_FILE).exists(),
            "the publisher really consumed its source head"
        );
        assert!(
            source0.join(".mpu-completions").is_dir(),
            "real independently owned native originals remain"
        );

        // Slots 1/2 use their own genuine historical originals. Slot 3 has no
        // authority, so a legacy decision depends on exactly two physical votes.
        pin_historical_unmarked_upload(&disks[1..], bucket, &path).await;
        let mut legacy_originals = Vec::new();
        for slot in [1, 2] {
            legacy_originals.push(
                disks[slot]
                    .read_all(RUSTFS_META_MULTIPART_BUCKET, &format!("{path}/{STORAGE_FORMAT_FILE}"))
                    .await
                    .expect("pin the original belonging to this exact legacy physical slot"),
            );
            let source = dirs[slot].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path);
            std::fs::create_dir(source.join(MULTIPART_RECOVERY_DIR)).expect("create the historical recovery directory");
            std::fs::rename(
                source.join(STORAGE_FORMAT_FILE),
                source.join(MULTIPART_RECOVERY_DIR).join(STORAGE_FORMAT_FILE),
            )
            .expect("retain this slot's genuine authority without duplicating votes");
        }
        disks[3]
            .delete(RUSTFS_META_MULTIPART_BUCKET, &format!("{path}/{STORAGE_FORMAT_FILE}"), Default::default())
            .await
            .expect("remove the fourth historical head without adding an authority vote");
        let physical = disks.iter().cloned().map(Some).collect::<Vec<_>>();
        let recovery = format!("{path}/{MULTIPART_RECOVERY_DIR}");
        let (metadata, errors) =
            SetDisks::read_all_fileinfo(&physical, bucket, RUSTFS_META_MULTIPART_BUCKET, &recovery, "", false, false, false)
                .await
                .expect("observe the actual legacy recovery fanout");
        assert_eq!(errors.iter().filter(|error| error.is_none()).count(), 2);
        assert_eq!(
            SetDisks::object_quorum_from_meta(&metadata, &errors, 2),
            Ok((2, 3)),
            "the genuine legacy files alone reach readQ"
        );
        for (index, slot) in [1, 2].into_iter().enumerate() {
            assert_eq!(metadata[slot].erasure.index, metadata[slot].erasure.distribution[slot]);
            assert!(!recognized_native_source_controls(&metadata[slot]).expect("historical recovery files remain unmarked"));
            assert_eq!(
                disks[slot]
                    .read_all(RUSTFS_META_MULTIPART_BUCKET, &format!("{recovery}/{STORAGE_FORMAT_FILE}"))
                    .await
                    .expect("actual same-slot recovery bytes"),
                legacy_originals[index]
            );
        }
        std::fs::remove_file(source0.join(".mpu-source-state")).expect("inject loss of only the native state record");
        let source_roots = dirs
            .iter()
            .map(|dir| dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path))
            .collect::<Vec<_>>();
        let target_roots = dirs
            .iter()
            .map(|dir| dir.path().join(bucket).join(object))
            .collect::<Vec<_>>();
        let sources_before = source_roots.iter().map(|root| exact_tree(root)).collect::<Vec<_>>();
        let targets_before = target_roots.iter().map(|root| exact_tree(root)).collect::<Vec<_>>();
        let inspected = disks[0]
            .recover_multipart_source(MultipartSourceRequest {
                protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                path: path.clone(),
                operation: MultipartSourceOperation::Inspect { lineage: None },
            })
            .await;
        assert!(
            matches!(inspected, Err(DiskError::ConditionalDeleteConflict)),
            "known orphan native evidence remains unknown: {inspected:?}"
        );
        let readonly = set
            .check_multipart_upload_path_exists(bucket, object, &upload, &path, MultipartMetadataQuorum::Read, true)
            .await;
        assert!(
            matches!(
                readonly,
                Err(StorageError::ErasureReadQuorum
                    | StorageError::ErasureWriteQuorum
                    | StorageError::InsufficientReadQuorum(..)
                    | StorageError::InsufficientWriteQuorum(..))
            ),
            "one orphan native slot vetoes legacy fallback despite a genuine readQ: {readonly:?}"
        );
        assert_eq!(
            source_roots.iter().map(|root| exact_tree(root)).collect::<Vec<_>>(),
            sources_before,
            "readonly classification changes zero source bytes"
        );
        assert_eq!(target_roots.iter().map(|root| exact_tree(root)).collect::<Vec<_>>(), targets_before);
        let aborted = set
            .abort_multipart_upload(bucket, object, &upload, &ObjectOptions::default())
            .await;
        assert!(
            matches!(
                aborted,
                Err(StorageError::ErasureReadQuorum
                    | StorageError::ErasureWriteQuorum
                    | StorageError::InsufficientReadQuorum(..)
                    | StorageError::InsufficientWriteQuorum(..))
            ),
            "uncertain native state cannot authorize legacy source deletion: {aborted:?}"
        );
        assert_eq!(
            source_roots.iter().map(|root| exact_tree(root)).collect::<Vec<_>>(),
            sources_before,
            "ordinary Abort deletes no source and preserves every original/part/control byte"
        );
        assert_eq!(
            target_roots.iter().map(|root| exact_tree(root)).collect::<Vec<_>>(),
            targets_before,
            "Abort never mutates any target metadata, shard or native anchor"
        );
        assert_eq!(body(&set, bucket, object, &ObjectOptions::default()).await, predecessor);
    }

    #[tokio::test]
    async fn native_abort_succeeds_at_write_quorum_and_fences_rejoined_straggler_across_all_apis() {
        let (dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "native-abort-quorum-rejoin";
        let object = "quorum-rejoin-object";
        make_bucket_on_all(&disks, bucket).await;
        let opts = ObjectOptions::default();
        let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &[0x71; 4096], &opts).await;
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);

        let offline = set.disks.write().await[3].take().expect("take slot 3 offline");
        set.abort_multipart_upload(bucket, object, &upload, &opts)
            .await
            .expect("AbortMultipartUpload must succeed with 3/4 disks online (write_quorum = 3)");
        for dir in dirs.iter().take(3) {
            assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
        }
        assert!(
            dirs[3].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists(),
            "offline disk retains its unvisited staging root until background GC"
        );

        // Verify multipart APIs while slot 3 is still offline.
        assert!(crate::error::is_err_invalid_upload_id(
            &set.abort_multipart_upload(bucket, object, &upload, &opts)
                .await
                .expect_err("re-Abort at 3/4 must return NoSuchUpload")
        ));
        // Lost-response Complete replay refuses NoSuchUpload while any target slot is unreadable.
        let complete_while_offline = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload, parts.clone(), &opts)
            .await
            .expect_err("Complete at 3/4 after quorum Abort must never succeed");
        assert!(
            crate::error::is_err_invalid_upload_id(&complete_while_offline)
                || matches!(
                    complete_while_offline,
                    StorageError::ErasureWriteQuorum | StorageError::InsufficientWriteQuorum(..)
                ),
            "unexpected Complete error at 3/4: {complete_while_offline:?}"
        );
        assert!(crate::error::is_err_invalid_upload_id(
            &set.list_object_parts(bucket, object, &upload, Some(0), 100, &opts)
                .await
                .expect_err("ListParts at 3/4 after quorum Abort must return NoSuchUpload")
        ));
        assert!(crate::error::is_err_invalid_upload_id(
            &set.put_object_part(
                bucket,
                object,
                &upload,
                2,
                &mut PutObjReader::from_vec(vec![0x72; 4096]),
                &opts,
            )
            .await
            .expect_err("UploadPart at 3/4 after quorum Abort must return NoSuchUpload")
        ));
        let listed_degraded = set
            .list_multipart_uploads_for_incarnation(bucket, object, None, None, None, 100, None)
            .await
            .expect("ListMultipartUploads at 3/4");
        assert!(listed_degraded.uploads.is_empty());

        // Rejoin slot 3 (4/4 online with 1 stale Active root on slot 3).
        set.disks.write().await[3] = Some(offline);
        let listed_rejoined = set
            .list_multipart_uploads_for_incarnation(bucket, object, None, None, None, 100, None)
            .await
            .expect("ListMultipartUploads after slot 3 rejoin");
        assert!(
            listed_rejoined.uploads.is_empty(),
            "1-of-4 straggler root is below read quorum and must never reappear in ListMultipartUploads"
        );
        assert!(crate::error::is_err_invalid_upload_id(
            &set.list_object_parts(bucket, object, &upload, Some(0), 100, &opts)
                .await
                .expect_err("ListParts after rejoin must return NoSuchUpload")
        ));
        assert!(crate::error::is_err_invalid_upload_id(
            &set.put_object_part(
                bucket,
                object,
                &upload,
                2,
                &mut PutObjReader::from_vec(vec![0x73; 4096]),
                &opts,
            )
            .await
            .expect_err("UploadPart after rejoin must return NoSuchUpload")
        ));
        assert!(crate::error::is_err_invalid_upload_id(
            &set.clone()
                .complete_multipart_upload(bucket, object, &upload, parts, &opts)
                .await
                .expect_err("Complete after rejoin must return NoSuchUpload, not 503")
        ));
        assert!(crate::error::is_err_invalid_upload_id(
            &set.abort_multipart_upload(bucket, object, &upload, &opts)
                .await
                .expect_err("re-Abort after rejoin must return NoSuchUpload, not 503")
        ));
        assert!(crate::error::is_err_object_not_found(
            &set.get_object_info(bucket, object, &opts)
                .await
                .expect_err("aborted upload must never materialize target object")
        ));

        // Background stale multipart cleanup must reclaim the 1-disk straggler root cleanly.
        set.lock_stale_multipart_cleanup(&path)
            .await
            .expect("quorum-retired 1-disk residual must be admitted for stale cleanup")
            .delete(&set)
            .await
            .expect("stale cleanup closes slot 3 + proves missing on 0..2 and deletes slot 3");
        for dir in &dirs {
            assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
        }
    }

    #[tokio::test]
    async fn native_abort_reclaims_upload_created_with_one_disk_offline_both_before_and_after_rejoin() {
        let (dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "native-abort-created-degraded";
        make_bucket_on_all(&disks, bucket).await;
        let opts = ObjectOptions::default();

        let offline = set.disks.write().await[3].take().expect("take slot 3 offline before Create");
        let (upload_while_down, _) =
            stage_upload_with_create_opts(&set, bucket, "degraded-abort", &[0x74; 4096], &opts).await;
        let (upload_after_rejoin, _) =
            stage_upload_with_create_opts(&set, bucket, "rejoined-abort", &[0x75; 4096], &opts).await;
        let path_down = SetDisks::get_upload_id_dir(bucket, "degraded-abort", &upload_while_down);
        let path_rejoin = SetDisks::get_upload_id_dir(bucket, "rejoined-abort", &upload_after_rejoin);
        assert!(!dirs[3].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path_down).exists());
        assert!(!dirs[3].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path_rejoin).exists());

        // Abort while still at 3/4.
        set.abort_multipart_upload(bucket, "degraded-abort", &upload_while_down, &opts)
            .await
            .expect("upload created at 3/4 must abort cleanly at 3/4");
        for dir in &dirs {
            assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path_down).exists());
        }

        // Rejoin slot 3 (4/4 online; slot 3 has root_missing = true, snapshot = None).
        set.disks.write().await[3] = Some(offline);
        set.abort_multipart_upload(bucket, "rejoined-abort", &upload_after_rejoin, &opts)
            .await
            .expect("upload created at 3/4 must abort cleanly after 4/4 rejoin without permanent 503 wedge");
        for dir in &dirs {
            assert!(
                !dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path_rejoin).exists(),
                "PrepareMissingAbort must never materialize any directory on the uninitialized disk"
            );
        }
        let listed = set
            .list_multipart_uploads_for_incarnation(bucket, "", None, None, None, 100, None)
            .await
            .expect("ListMultipartUploads after both aborts");
        assert!(listed.uploads.is_empty());
    }

    #[tokio::test]
    async fn native_abort_quorum_closure_prevents_concurrent_or_late_complete_publication() {
        let (dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "native-abort-fences-complete";
        let object = "quorum-fence-object";
        make_bucket_on_all(&disks, bucket).await;
        let opts = ObjectOptions::default();
        let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &[0x76; 4096], &opts).await;
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);

        // Close and commit Abort on 3/4 (slots 0..2), leaving slot 3 Active and undeleted.
        {
            let degraded = vec![Some(disks[0].clone()), Some(disks[1].clone()), Some(disks[2].clone()), None];
            let authority = prepare_source_cleanup(
                &degraded,
                set.cohort_disk_ids().expect("cohort disk IDs"),
                bucket,
                object,
                &path,
                true,
                &set.multipart_proof_verification_context(),
            )
            .await
            .expect("3/4 closure certificate");
            assert!(matches!(authority, SourceCleanupAuthority::Native { .. }));
        }

        // Even with all 4/4 online before DeleteAborted runs, CompleteMultipartUpload cannot publish.
        let complete_err = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload, parts.clone(), &opts)
            .await
            .expect_err("3/4 Aborting cohort leaves only 1 Active source (< write_quorum) and fences Complete");
        assert!(
            matches!(complete_err, StorageError::ErasureWriteQuorum | StorageError::InsufficientWriteQuorum(..)),
            "in-flight Abort closure must fence Complete: {complete_err:?}"
        );
        assert!(crate::error::is_err_object_not_found(
            &set.get_object_info(bucket, object, &opts)
                .await
                .expect_err("fenced Complete must not materialize target object")
        ));

        // Resuming Abort at 4/4 upgrades the round to close slot 3 too and deletes all 4 roots.
        set.abort_multipart_upload(bucket, object, &upload, &opts)
            .await
            .expect("resumed Abort at 4/4 upgrades closure to include rejoined slot 3 and cleans all roots");
        for dir in &dirs {
            assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
        }
        assert!(crate::error::is_err_invalid_upload_id(
            &set.clone()
                .complete_multipart_upload(bucket, object, &upload, parts, &opts)
                .await
                .expect_err("post-Abort Complete must return NoSuchUpload")
        ));
    }

    #[tokio::test]
    async fn native_abort_rejects_unprepared_slot_commit_delete_and_unifies_divergent_same_epoch_abort_round() {
        let (dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "native-abort-cohort-membership";
        let object = "divergent-round-object";
        make_bucket_on_all(&disks, bucket).await;
        let opts = ObjectOptions::default();
        let (upload, _) = stage_upload_with_create_opts(&set, bucket, object, &[0x77; 4096], &opts).await;
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let before = originals(&disks, &path).await;

        let physical = disks.iter().cloned().map(Some).collect::<Vec<_>>();
        bind_multipart_proof_snapshot(&physical, &set.multipart_proof_verification_context()).expect("bind cohort");

        // Attempt 0 leaves slot 3 uncommitted in Aborting at epoch = 1 (round R0), while slots 0..2 stay Active (epoch = 0).
        let slot3_initial = source_snapshots(&disks, &path).await.remove(3);
        let r0 = MultipartAbortRound {
            lineage: slot3_initial.lineage.clone(),
            generation: SourceGeneration {
                epoch: slot3_initial.generation.epoch + 1,
                nonce: Uuid::new_v4(),
            },
            round: Uuid::new_v4(),
        };
        let MultipartSourceResponse::AbortPrepared(slot3_r0_proof) = operation(
            &disks[3],
            &path,
            MultipartSourceOperation::PrepareAbort {
                expected: slot3_initial,
                round: r0.clone(),
            },
        )
        .await
        else {
            panic!("PrepareAbort on slot 3 for R0");
        };
        assert_eq!(slot3_r0_proof.snapshot.generation.epoch, 1);

        // Slot 3 goes offline; Attempt 1 prepares and commits C1 on slots 0..2 also at epoch = 1 (round R1 != R0).
        let degraded = vec![Some(disks[0].clone()), Some(disks[1].clone()), Some(disks[2].clone()), None];
        let SourceCleanupAuthority::Native { certificate: c1, .. } = prepare_source_cleanup(
            &degraded,
            set.cohort_disk_ids().expect("cohort disk IDs"),
            bucket,
            object,
            &path,
            true,
            &set.multipart_proof_verification_context(),
        )
        .await
        .expect("commit 3/4 certificate C1 at epoch = 1 while slot 3 is offline") else {
            panic!("native certificate required");
        };
        assert_eq!(c1.round.generation.epoch, 1);
        assert_ne!(c1.round.round, r0.round);
        assert_eq!(c1.proofs.len(), 3);

        // verify_abort_cohort on slot 3 MUST reject CommitAbort and DeleteAborted with C1 (slot 3 omitted from C1.proofs).
        for rejected_op in [
            MultipartSourceOperation::CommitAbort {
                expected: slot3_r0_proof.snapshot.clone(),
                certificate: (*c1).clone(),
            },
            MultipartSourceOperation::DeleteAborted {
                expected: slot3_r0_proof.snapshot.clone(),
                certificate: (*c1).clone(),
            },
        ] {
            let err = disks[3]
                .recover_multipart_source(MultipartSourceRequest {
                    protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                    path: path.clone(),
                    operation: rejected_op,
                })
                .await
                .expect_err("slot omitted from certificate.proofs must reject CommitAbort/DeleteAborted");
            assert_eq!(err, DiskError::ConditionalDeleteConflict);
        }
        assert_eq!(retained_native_multipart_original(&disks[3], 3, bucket, object, &path).await, before[3]);
        assert!(dirs[3].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());

        // Also verify a RootMissing proof at slot 3 cannot authorize CommitAbort/DeleteAborted on a slot with state.
        let (upload_rm, _) = {
            let saved3 = set.disks.write().await[3].take().expect("take slot 3 offline");
            let created = stage_upload_with_create_opts(&set, bucket, "root-missing-proof-veto", &[0x78; 4096], &opts).await;
            set.disks.write().await[3] = Some(saved3);
            created
        };
        let path_rm = SetDisks::get_upload_id_dir(bucket, "root-missing-proof-veto", &upload_rm);
        let snaps_rm = {
            let mut v = Vec::new();
            for disk in &disks[0..3] {
                let MultipartSourceResponse::Inspected(ins) =
                    operation(disk, &path_rm, MultipartSourceOperation::Inspect { lineage: None }).await
                else {
                    panic!("inspect");
                };
                v.push(ins.snapshot.expect("snapshot on 0..2"));
            }
            v
        };
        let r_rm = MultipartAbortRound {
            lineage: snaps_rm[0].lineage.clone(),
            generation: SourceGeneration {
                epoch: 1,
                nonce: Uuid::new_v4(),
            },
            round: Uuid::new_v4(),
        };
        let mut proofs_rm = Vec::new();
        for (slot, snap) in snaps_rm.into_iter().enumerate() {
            let MultipartSourceResponse::AbortPrepared(p) = operation(
                &disks[slot],
                &path_rm,
                MultipartSourceOperation::PrepareAbort {
                    expected: snap,
                    round: r_rm.clone(),
                },
            )
            .await
            else {
                panic!("prepare 0..2");
            };
            proofs_rm.push(p);
        }
        let MultipartSourceResponse::AbortPrepared(p3_missing) = operation(
            &disks[3],
            &path_rm,
            MultipartSourceOperation::PrepareMissingAbort { round: r_rm.clone() },
        )
        .await
        else {
            panic!("prepare missing on slot 3");
        };
        assert_eq!(p3_missing.kind, crate::disk::multipart_source::MultipartAbortProofKind::RootMissing);
        proofs_rm.push(p3_missing.clone());
        let cert_rm = MultipartAbortCertificate {
            round: r_rm,
            disk_ids: set.cohort_disk_ids().expect("cohort IDs").to_vec(),
            proofs: proofs_rm,
        };
        cert_rm
            .verify_with_authority(&set.multipart_proof_verification_context())
            .expect("valid 3 Prepared + 1 RootMissing certificate");
        for rejected_op in [
            MultipartSourceOperation::CommitAbort {
                expected: p3_missing.snapshot.clone(),
                certificate: cert_rm.clone(),
            },
            MultipartSourceOperation::DeleteAborted {
                expected: p3_missing.snapshot.clone(),
                certificate: cert_rm,
            },
        ] {
            let err = disks[3]
                .recover_multipart_source(MultipartSourceRequest {
                    protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                    path: path_rm.clone(),
                    operation: rejected_op,
                })
                .await
                .expect_err("RootMissing slot in certificate.proofs must reject CommitAbort/DeleteAborted");
            assert_eq!(err, DiskError::ConditionalDeleteConflict);
        }
        set.abort_multipart_upload(bucket, "root-missing-proof-veto", &upload_rm, &opts)
            .await
            .expect("clean up upload_rm");

        // Now with all 4/4 online on the divergent-same-epoch upload (slots 0..2 committed C1 at epoch=1,
        // slot 3 Aborting uncommitted R0 at epoch=1), abort_multipart_upload must start a fresh epoch=2
        // round across all 4 slots and delete all 4/4 roots cleanly.
        set.abort_multipart_upload(bucket, object, &upload, &opts)
            .await
            .expect("divergent same-epoch Aborting slot must trigger a fresh unified abort round");
        for dir in &dirs {
            assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
        }
    }

    mod initial_probe_tests {
        include!("multipart_initial_probe_tests.rs");
    }
}

mod abort_owner_tests {
    use super::*;
    use crate::storage_api_contracts::multipart::{MultipartAbortAuthorization, MultipartOwner};

    #[test]
    fn recorded_multipart_owner_requires_unambiguous_metadata_for_the_selected_namespace() {
        const BUCKET: &str = "abort-owner";
        const ENCODED: &str = "directory__XLDIR__";
        const RUSTFS: &str = RUSTFS_MULTIPART_BUCKET_KEY;
        const MINIO: &str = "x-minio-internal-multipart-bucket";
        const RUSTFS_OBJECT: &str = RUSTFS_MULTIPART_OBJECT_KEY;
        const MINIO_OBJECT: &str = "x-minio-internal-multipart-object";

        let expected = MultipartOwner {
            bucket: BUCKET.to_owned(),
            object: "directory/".to_owned(),
        };
        let rustfs = [(RUSTFS, BUCKET), (RUSTFS_OBJECT, ENCODED)];
        let minio = [(MINIO, BUCKET), (MINIO_OBJECT, ENCODED)];
        for fields in [rustfs.to_vec(), minio.to_vec(), [rustfs, minio].concat()] {
            let metadata = fields
                .into_iter()
                .map(|(key, value)| (key.to_owned(), value.to_owned()))
                .collect();
            assert_eq!(recorded_multipart_owner(&metadata, BUCKET, ENCODED), Some(expected.clone()));
        }
        for fields in [
            vec![(RUSTFS, BUCKET)],
            vec![(RUSTFS_OBJECT, ENCODED)],
            vec![(RUSTFS, ""), (RUSTFS_OBJECT, ENCODED)],
            vec![(RUSTFS, BUCKET), (RUSTFS_OBJECT, "")],
            vec![(RUSTFS, "foreign"), (RUSTFS_OBJECT, ENCODED)],
            vec![(RUSTFS, BUCKET), (RUSTFS_OBJECT, "directory/")],
            [rustfs, [(MINIO, "foreign"), (MINIO_OBJECT, ENCODED)]].concat(),
            [rustfs, [(MINIO, BUCKET), ("X-MINIO-INTERNAL-MULTIPART-OBJECT", "other")]].concat(),
        ] {
            let metadata = fields
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect();
            assert_eq!(recorded_multipart_owner(&metadata, BUCKET, ENCODED), None, "{fields:?}");
        }
    }

    struct AbortGate {
        expected: Option<MultipartOwner>,
        accepted: bool,
        calls: AtomicUsize,
    }

    impl MultipartAbortAuthorization for AbortGate {
        type Error = StorageError;

        fn authorize(&self, owner: Option<&MultipartOwner>) -> Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            assert_eq!(owner, self.expected.as_ref(), "gate sees the actual selected upload owner");
            if self.accepted {
                Ok(())
            } else {
                Err(StorageError::InvalidUploadID(String::new(), String::new(), String::new()))
            }
        }
    }

    #[tokio::test]
    async fn abort_owner_callback_controls_physical_deletion() {
        let (_dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "abort-locked-owner";
        let key = "staged-object";
        make_bucket_on_all(&disks, bucket).await;
        let (id, _) = stage_upload_with_create_opts(&set, bucket, key, b"staged part", &ObjectOptions::default()).await;
        let path = SetDisks::get_upload_id_dir(bucket, key, &id);
        let (fi, _) = set
            .check_upload_id_exists(bucket, key, &id, true)
            .await
            .expect("staged upload");
        let part = format!("{path}/{}/part.1", fi.data_dir.expect("staged data directory"));
        let expected = MultipartOwner {
            bucket: bucket.to_owned(),
            object: key.to_owned(),
        };
        let mut before = Vec::new();
        for disk in &disks {
            before.push(
                disk.read_all(RUSTFS_META_MULTIPART_BUCKET, &part)
                    .await
                    .expect("staged shard"),
            );
        }
        let rejected = Arc::new(AbortGate {
            expected: Some(expected.clone()),
            accepted: false,
            calls: AtomicUsize::new(0),
        });
        let opts = ObjectOptions {
            multipart_abort_authorization: Some(rejected.clone()),
            ..Default::default()
        };
        let result = set.abort_multipart_upload(bucket, key, &id, &opts).await;
        for (disk, staged) in disks.iter().zip(before) {
            let after = disk
                .read_all(RUSTFS_META_MULTIPART_BUCKET, &part)
                .await
                .expect("denied Abort preserves the shard");
            assert_eq!(staged, after);
        }
        assert!(matches!(result, Err(StorageError::InvalidUploadID(..))));
        assert_eq!(rejected.calls.load(Ordering::Relaxed), 1);

        let allowed = Arc::new(AbortGate {
            expected: Some(expected),
            accepted: true,
            calls: AtomicUsize::new(0),
        });
        let opts = ObjectOptions {
            multipart_abort_authorization: Some(allowed.clone()),
            ..Default::default()
        };
        set.abort_multipart_upload(bucket, key, &id, &opts)
            .await
            .expect("owner permits Abort");
        assert_eq!(allowed.calls.load(Ordering::Relaxed), 1);
        for disk in &disks {
            assert!(matches!(
                disk.read_all(RUSTFS_META_MULTIPART_BUCKET, &part).await,
                Err(DiskError::FileNotFound)
            ));
        }
    }

    #[tokio::test]
    async fn abort_owner_comes_from_the_selected_metadata_on_all_disks() {
        use rustfs_utils::http::{get_str, remove_str};

        let (_dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "abort-owner-metadata";
        make_bucket_on_all(&disks, bucket).await;
        for (key, bucket_fields, object_fields, accepted) in [
            ("rustfs", [Some(bucket), None], [Some("rustfs"), None], true),
            ("minio", [None, Some(bucket)], [None, Some("minio")], true),
            ("matching", [Some(bucket), Some(bucket)], [Some("matching"), Some("matching")], true),
            ("empty", [Some(bucket), Some(bucket)], [Some("empty"), Some("")], false),
            ("missing", [None, None], [Some("missing"), None], false),
            ("foreign-bucket", [Some("foreign"), None], [Some("foreign-bucket"), None], false),
            ("foreign-key", [Some(bucket), None], [Some("unrelated"), None], false),
            ("conflict", [Some(bucket), Some("foreign")], [Some("conflict"), Some("conflict")], false),
        ] {
            let (id, _) = stage_upload_with_create_opts(&set, bucket, key, b"staged shard data", &ObjectOptions::default()).await;
            let path = SetDisks::get_upload_id_dir(bucket, key, &id);
            pin_historical_unmarked_upload(&disks, bucket, &path).await;
            let mut part_path = None;
            let mut staged = Vec::new();
            let fields = [
                (RUSTFS_MULTIPART_BUCKET_KEY, bucket_fields[0]),
                ("x-minio-internal-multipart-bucket", bucket_fields[1]),
                (RUSTFS_MULTIPART_OBJECT_KEY, object_fields[0]),
                ("x-minio-internal-multipart-object", object_fields[1]),
            ];
            for disk in &disks {
                let mut head = disk
                    .read_version("", RUSTFS_META_MULTIPART_BUCKET, &path, "", &ReadOptions::default())
                    .await
                    .expect("read the staged metadata on each disk");
                let part = part_path.get_or_insert_with(|| format!("{path}/{}/part.1", head.data_dir.expect("part directory")));
                staged.push(
                    disk.read_all(RUSTFS_META_MULTIPART_BUCKET, part)
                        .await
                        .expect("read staged part before Abort"),
                );
                assert_eq!(get_str(&head.metadata, "multipart-bucket").as_deref(), Some(bucket));
                remove_str(&mut head.metadata, "multipart-bucket");
                remove_str(&mut head.metadata, "multipart-object");
                for (name, value) in fields {
                    if let Some(value) = value {
                        head.metadata.insert(name.to_owned(), value.to_owned());
                    }
                }
                disk.write_metadata(bucket, RUSTFS_META_MULTIPART_BUCKET, &path, head)
                    .await
                    .expect("write the test owner on each disk");
                let persisted = disk
                    .read_version("", RUSTFS_META_MULTIPART_BUCKET, &path, "", &ReadOptions::default())
                    .await
                    .expect("verify the actual persisted metadata");
                for (name, value) in fields {
                    assert_eq!(persisted.metadata.get(name).map(String::as_str), value);
                }
            }
            let gate = Arc::new(AbortGate {
                expected: accepted.then(|| MultipartOwner {
                    bucket: bucket.to_owned(),
                    object: key.to_owned(),
                }),
                accepted,
                calls: AtomicUsize::new(0),
            });
            let opts = ObjectOptions {
                multipart_abort_authorization: Some(gate.clone()),
                ..Default::default()
            };
            let result = set.abort_multipart_upload(bucket, key, &id, &opts).await;
            for (disk, previous) in disks.iter().zip(staged) {
                let after = disk
                    .read_all(RUSTFS_META_MULTIPART_BUCKET, part_path.as_deref().expect("part path"))
                    .await;
                if accepted {
                    assert!(matches!(after, Err(DiskError::FileNotFound)), "{key}: authorized data removed");
                } else {
                    assert_eq!(after.expect("refused Abort preserves the staged part"), previous, "{key}");
                }
            }
            let calls = gate.calls.load(Ordering::Relaxed);
            if accepted {
                assert_eq!(calls, 1, "{key}");
                result.expect("Abort with agreeing persisted owner");
            } else {
                assert!(result.is_err(), "{key}: invalid metadata must not authorize Abort");
                if key == "empty" {
                    // The existing source inspection refuses this head before selecting an owner.
                    assert_eq!(calls, 0, "malformed physical owner was refused before the callback");
                }
            }
        }
    }
}
