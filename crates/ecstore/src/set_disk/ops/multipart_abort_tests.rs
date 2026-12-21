mod native_abort_closure_tests {
    use super::*;
    use crate::disk::multipart_source::{
        MULTIPART_SOURCE_PROTOCOL_VERSION, MultipartAbortCertificate, MultipartAbortProofKind, MultipartAbortRound,
        MultipartAbortV2Certificate, MultipartAbortV2ProofKind, MultipartSourceOperation, MultipartSourcePhase,
        MultipartSourceRequest, MultipartSourceResponse, MultipartSourceSnapshot, MultipartSourceV2Operation,
        MultipartSourceV2Request, MultipartSourceV2Response, ProofVerificationContext, SourceGeneration, SourceGeometry,
    };
    use crate::layout::endpoints::{EndpointServerPools, PoolEndpoints};
    use crate::set_disk::ops::object::hermetic_set_disks_support::hermetic_set_disks_for_pool_with_default_parity_isolated;

    async fn operation(disk: &DiskStore, path: &str, operation: MultipartSourceOperation) -> MultipartSourceResponse {
        disk.recover_multipart_source(MultipartSourceRequest {
            protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
            path: path.to_owned(),
            operation,
        })
        .await
        .expect("real native Abort operation")
    }

    async fn operation_v2(disk: &DiskStore, path: &str, operation: MultipartSourceV2Operation) -> MultipartSourceV2Response {
        disk.recover_multipart_source_v2(MultipartSourceV2Request::new(path.to_owned(), operation))
            .await
            .expect("real native v2 Abort operation")
    }

    fn set_force_v1_only(disk: &DiskStore, v1_only: bool) {
        match disk.as_ref() {
            crate::disk::Disk::Local(wrapper) => wrapper.set_force_v1_multipart_source_only(v1_only),
            _ => panic!("expected local hermetic disk"),
        }
    }

    fn set_fail_source_recovery_timeout(disk: &DiskStore, fail: bool) {
        match disk.as_ref() {
            crate::disk::Disk::Local(wrapper) => wrapper.set_fail_multipart_source_recovery_with_timeout(fail),
            _ => panic!("expected local hermetic disk"),
        }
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
                let SourceCleanupAuthority::Native {
                    certificate, snapshots, ..
                } = prepare_source_cleanup(
                    &physical,
                    set.cohort_disk_ids().expect("cohort disk IDs"),
                    bucket,
                    &object,
                    &path,
                    true,
                    &set.multipart_proof_verification_context(),
                )
                .await
                .expect("close every original and persist the certificate")
                else {
                    panic!("native upload must retain a native certificate")
                };
                for slot in 0..(4 - survivors) {
                    let response = operation(
                        &disks[slot],
                        &path,
                        MultipartSourceOperation::DeleteAborted {
                            expected: snapshots[slot].clone().expect("actual certified source"),
                            certificate: certificate
                                .as_v1()
                                .expect("healthy all-N closure uses v1 certificate")
                                .clone(),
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
            let SourceCleanupAuthority::Native {
                certificate, snapshots, ..
            } = prepare_source_cleanup(
                &physical,
                set.cohort_disk_ids().expect("cohort disk IDs"),
                bucket,
                object,
                &path,
                true,
                &set.multipart_proof_verification_context(),
            )
            .await
            .expect("all original participants close and persist the certificate")
            else {
                panic!("native certificate required")
            };
            let authority = set.multipart_proof_verification_context();
            let expected_ids = certificate.disk_ids().to_vec();
            let mut ids = expected_ids.iter().copied().map(Some).collect::<Vec<_>>();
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
            ids[2] = Some(expected_ids[2]);
            ids[1] = Some(Uuid::new_v4());
            assert_eq!(
                crate::set_disk::core::multipart_source::abort_certificate_cohort(&certificate, &ids, &authority),
                Err(DiskError::FileCorrupt),
                "a missing participant cannot hide a known identity conflict"
            );
            ids[0] = Some(Uuid::new_v4());
            ids[1] = Some(expected_ids[1]);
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
                        certificate: certificate
                            .as_v1()
                            .expect("healthy all-N closure uses v1 certificate")
                            .clone(),
                    },
                )
                .await;
                assert!(matches!(response, MultipartSourceResponse::AbortDeleted(_)));
            }
        }
        assert!(dirs[3].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
        let offline0 = set.disks.write().await[0].take().expect("take first participant offline");
        let offline1 = set.disks.write().await[1].take().expect("take second participant offline");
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
    #[serial]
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
                let SourceCleanupAuthority::Native {
                    certificate, snapshots, ..
                } = prepare_source_cleanup(
                    &physical,
                    set.cohort_disk_ids().expect("cohort disk IDs"),
                    bucket,
                    object,
                    &path,
                    true,
                    &set.multipart_proof_verification_context(),
                )
                .await
                .expect("real all-N closure and all-copy commit")
                else {
                    panic!("marked native closure");
                };
                for slot in [0, 1, 3] {
                    let response = operation(
                        &disks[slot],
                        &path,
                        MultipartSourceOperation::DeleteAborted {
                            expected: snapshots[slot].clone().expect("actual committed source"),
                            certificate: certificate
                                .as_v1()
                                .expect("healthy all-N closure uses v1 certificate")
                                .clone(),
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
    #[serial]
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
    #[serial]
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
        let object = "native-orphan-legacy-veto-object";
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
    async fn complete_replay_after_clean_abort_tolerates_loss_of_a_marker_disk_and_an_empty_root() {
        let (dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "clean-abort-replay";
        let object = "object";
        make_bucket_on_all(&disks, bucket).await;
        let opts = ObjectOptions::default();
        let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &[0x41; 4096], &opts).await;
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let handles = set.get_disks_internal().await;
        SetDisks::write_aborted_marker_and_sweep_parts(&handles, &path, 3)
            .await
            .expect("commit the abort and sweep all four reachable roots");
        for dir in &dirs {
            assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
        }

        let offline = set.disks.write().await[0].take().expect("marker-bearing disk");
        let error = set.clone().complete_multipart_upload(bucket, object, &upload, parts.clone(), &opts)
            .await.expect_err("abort stays terminal when a prepared disk goes offline");
        assert!(crate::error::is_err_invalid_upload_id(&error), "{error:?}");

        set.disks.write().await[0] = Some(offline);
        tokio::fs::create_dir_all(dirs[2].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path))
            .await.expect("leave an empty directory without a source snapshot");
        let error = set.clone().complete_multipart_upload(bucket, object, &upload, parts, &opts)
            .await.expect_err("an empty root cannot reopen the aborted upload");
        assert!(crate::error::is_err_invalid_upload_id(&error), "{error:?}");
    }

    #[tokio::test]
    async fn complete_replay_after_a_committed_abort_participant_rejoins_before_cleanup() {
        let (_dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "committed-abort-replay";
        let object = "object";
        make_bucket_on_all(&disks, bucket).await;
        let opts = ObjectOptions::default();
        let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &[0x42; 4096], &opts).await;
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let certificate = prepare_certificate(&disks, &set, &path).await;
        for index in [0, 3] {
            let response = operation(&disks[index], &path, MultipartSourceOperation::CommitAbort {
                expected: certificate.proofs[index].snapshot.clone(), certificate: certificate.clone(),
            }).await;
            assert!(matches!(response, MultipartSourceResponse::AbortCommitted(_)));
        }
        let offline = set.disks.write().await[3].take().expect("committed disk awaiting cleanup");
        set.abort_multipart_upload(bucket, object, &upload, &opts).await.expect("close the abort on three disks");
        set.disks.write().await[3] = Some(offline);
        let error = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload, parts.clone(), &opts)
            .await
            .expect_err("the committed participant cannot reopen the upload");
        assert!(crate::error::is_err_invalid_upload_id(&error), "{error:?}");

        set.disks.write().await[0].take().expect("take an acknowledged marker disk offline");
        let error = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload, parts, &opts)
            .await
            .expect_err("the surviving marker and committed participant prove the same abort");
        assert!(crate::error::is_err_invalid_upload_id(&error), "{error:?}");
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
            matches!(
                complete_while_offline,
                StorageError::ErasureWriteQuorum | StorageError::InsufficientWriteQuorum(..)
            ),
            "Complete at 3/4 with an unreadable slot must return 503 quorum failure, never NoSuchUpload: {complete_while_offline:?}"
        );
        assert!(crate::error::is_err_invalid_upload_id(
            &set.list_object_parts(bucket, object, &upload, Some(0), 100, &opts)
                .await
                .expect_err("ListParts at 3/4 after quorum Abort must return NoSuchUpload")
        ));
        assert!(crate::error::is_err_invalid_upload_id(
            &set.put_object_part(bucket, object, &upload, 2, &mut PutObjReader::from_vec(vec![0x72; 4096]), &opts,)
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
            &set.put_object_part(bucket, object, &upload, 2, &mut PutObjReader::from_vec(vec![0x73; 4096]), &opts,)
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
        let (upload_while_down, _) = stage_upload_with_create_opts(&set, bucket, "degraded-abort", &[0x74; 4096], &opts).await;
        let (upload_after_rejoin, _) = stage_upload_with_create_opts(&set, bucket, "rejoined-abort", &[0x75; 4096], &opts).await;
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
        assert_eq!(c1.round().generation.epoch, 1);
        assert_ne!(c1.round().round, r0.round);
        assert_eq!(c1.proof_len(), 3);
        let c1_v2 = c1.as_v2().expect("degraded 3/4 closure uses v2 certificate").clone();

        // verify_abort_v2_cohort on slot 3 MUST reject CommitAbort and DeleteAborted with C1 (slot 3 omitted from C1.proofs).
        for rejected_op in [
            MultipartSourceV2Operation::CommitAbort {
                expected: slot3_r0_proof.snapshot.clone(),
                certificate: c1_v2.clone(),
            },
            MultipartSourceV2Operation::DeleteAborted {
                expected: slot3_r0_proof.snapshot.clone(),
                certificate: c1_v2,
            },
        ] {
            let err = disks[3]
                .recover_multipart_source_v2(MultipartSourceV2Request::new(path.clone(), rejected_op))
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
                let MultipartSourceV2Response::Inspected(ins) =
                    operation_v2(disk, &path_rm, MultipartSourceV2Operation::Inspect { lineage: None }).await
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
            let MultipartSourceV2Response::AbortPrepared(p) = operation_v2(
                &disks[slot],
                &path_rm,
                MultipartSourceV2Operation::PrepareAbort {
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
        let MultipartSourceV2Response::AbortPrepared(p3_missing) = operation_v2(
            &disks[3],
            &path_rm,
            MultipartSourceV2Operation::PrepareMissingAbort { round: r_rm.clone() },
        )
        .await
        else {
            panic!("prepare missing on slot 3");
        };
        assert_eq!(p3_missing.kind, MultipartAbortV2ProofKind::RootMissing);
        proofs_rm.push(p3_missing.clone());
        let cert_rm = MultipartAbortV2Certificate::new(r_rm, set.cohort_disk_ids().expect("cohort IDs").to_vec(), proofs_rm);
        cert_rm
            .verify_with_authority(&set.multipart_proof_verification_context())
            .expect("valid 3 Prepared + 1 RootMissing certificate");
        for rejected_op in [
            MultipartSourceV2Operation::CommitAbort {
                expected: p3_missing.snapshot.clone(),
                certificate: cert_rm.clone(),
            },
            MultipartSourceV2Operation::DeleteAborted {
                expected: p3_missing.snapshot.clone(),
                certificate: cert_rm,
            },
        ] {
            let err = disks[3]
                .recover_multipart_source_v2(MultipartSourceV2Request::new(path_rm.clone(), rejected_op))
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

    #[tokio::test]
    async fn native_abort_multi_geometry_matrix_preserves_listing_bucket_delete_and_explicit_geometry_retirement() {
        use crate::set_disk::core::multipart_source::{SourceRecovery, recover_source};

        // (a) Asymmetric even (`4+2`, `12+4`) and odd-width (`3+2`, `2+1`) EC sets:
        // verify quorum Abort, post-rejoin bucket-wide ListMultipartUploads, and DeleteBucket (`ensure_no_multipart_uploads`).
        for (n, parity, expected_q) in [(6usize, 2usize, 4usize), (16, 4, 12), (5, 2, 3), (3, 1, 2)] {
            let (dirs, disks, set) = hermetic_set_disks_for_pool_with_default_parity_isolated(n, 0, parity).await;
            let bucket = format!("multi-geom-{n}-{parity}");
            let empty_bucket = format!("empty-sibling-{n}-{parity}");
            let object = "quorum-abort-object";
            make_bucket_on_all(&disks, &bucket).await;
            make_bucket_on_all(&disks, &empty_bucket).await;
            let opts = ObjectOptions::default();

            let (upload, parts) = stage_upload_with_create_opts(&set, &bucket, object, &[0x7a; 8192], &opts).await;
            let path = SetDisks::get_upload_id_dir(&bucket, object, &upload);

            let mut taken = Vec::new();
            {
                let mut guard = set.disks.write().await;
                for slot in expected_q..n {
                    taken.push((slot, guard[slot].take().expect("take straggler slot offline")));
                }
            }
            set.abort_multipart_upload(&bucket, object, &upload, &opts)
                .await
                .unwrap_or_else(|err| panic!("Abort at {expected_q}/{n} must succeed: {err:?}"));

            for dir in dirs.iter().take(expected_q) {
                assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
            }
            for dir in dirs.iter().skip(expected_q) {
                assert!(dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
            }

            // Rejoin all offline slots (`n - expected_q` Active stragglers; on `3+2` and `2+1`, `n - expected_q == discovery_quorum`).
            {
                let mut guard = set.disks.write().await;
                for (slot, disk) in taken {
                    guard[slot] = Some(disk);
                }
            }

            let listed = set
                .list_multipart_uploads_for_incarnation(&bucket, "", None, None, None, 100, None)
                .await
                .unwrap_or_else(|err| panic!("bucket ListMultipartUploads after rejoin on {n}/{parity} failed: {err:?}"));
            assert!(
                listed.uploads.is_empty(),
                "quorum-retired stragglers on {n}/{parity} must never reappear or error in ListMultipartUploads"
            );

            set.ensure_no_multipart_uploads(&bucket)
                .await
                .unwrap_or_else(|err| panic!("DeleteBucket check on {bucket} ({n}/{parity}) must succeed: {err:?}"));
            set.ensure_no_multipart_uploads(&empty_bucket)
                .await
                .unwrap_or_else(|err| panic!("DeleteBucket check on {empty_bucket} ({n}/{parity}) must succeed: {err:?}"));

            // If one missing-root witness goes offline so verified_missing drops below write_quorum,
            // ensure_no_multipart_uploads must still fail closed (`503`) rather than guessing absence.
            let saved0 = set.disks.write().await[0]
                .take()
                .expect("take one missing-root witness offline");
            let blocked_bucket_check = set
                .ensure_no_multipart_uploads(&bucket)
                .await
                .expect_err("sub-quorum missing-root witnesses must fail closed for DeleteBucket");
            assert!(
                matches!(
                    blocked_bucket_check,
                    StorageError::ErasureReadQuorum | StorageError::InsufficientReadQuorum(..)
                ),
                "unexpected sub-quorum DeleteBucket error on {n}/{parity}: {blocked_bucket_check:?}"
            );
            set.disks.write().await[0] = Some(saved0);

            assert!(crate::error::is_err_invalid_upload_id(
                &set.clone()
                    .complete_multipart_upload(&bucket, object, &upload, parts, &opts)
                    .await
                    .expect_err("Complete after rejoin must return NoSuchUpload")
            ));
            assert!(crate::error::is_err_invalid_upload_id(
                &set.abort_multipart_upload(&bucket, object, &upload, &opts)
                    .await
                    .expect_err("re-Abort after rejoin must return NoSuchUpload")
            ));

            set.lock_stale_multipart_cleanup(&path)
                .await
                .unwrap_or_else(|err| panic!("admit stale cleanup on {n}/{parity}: {err:?}"))
                .delete(&set)
                .await
                .unwrap_or_else(|err| panic!("reclaim stragglers on {n}/{parity}: {err:?}"));
            for dir in &dirs {
                assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
            }
        }

        // (b) Explicit `12+4` (`majority = 9 != write_quorum = 12`) `recover_source` predicate verification:
        let (dirs16, disks16, set16) = hermetic_set_disks_for_pool_with_default_parity_isolated(16, 0, 4).await;
        let bucket = "explicit-geom-12-4";
        let object = "recover-source-boundary";
        make_bucket_on_all(&disks16, bucket).await;
        let opts = ObjectOptions::default();
        let authority = set16.multipart_proof_verification_context();
        let geometry = SourceGeometry {
            data_blocks: 12,
            parity_blocks: 4,
            block_size: 1024 * 1024,
            distribution: (1..=16).collect(),
        };

        let absent_path = SetDisks::get_upload_id_dir(bucket, object, &Uuid::new_v4().to_string());
        // `lineage.is_none()` with 10 online missing + 6 offline (`10 > 8` majority, yet `< Q = 12` and slots missing) -> 503.
        let ten_online_six_offline = disks16
            .iter()
            .enumerate()
            .map(|(slot, d)| (slot < 10).then(|| d.clone()))
            .collect::<Vec<_>>();
        assert_eq!(
            recover_source(&ten_online_six_offline, &geometry, (bucket, object, &absent_path), None, &authority, None)
                .await
                .err(),
            Some(DiskError::ErasureWriteQuorum),
            "majority (10/16) missing must never return Missing when write_quorum is 12 and 6 slots are offline"
        );
        // `lineage.is_none()` with 15 online missing + 1 timeout -> 503 (all N slots must be cleanly inspected).
        let full_16 = disks16.iter().cloned().map(Some).collect::<Vec<_>>();
        set_fail_source_recovery_timeout(&disks16[15], true);
        assert_eq!(
            recover_source(&full_16, &geometry, (bucket, object, &absent_path), None, &authority, None)
                .await
                .err(),
            Some(DiskError::ErasureWriteQuorum),
            "15/16 missing + 1 unreadable slot must return ErasureWriteQuorum, never Missing"
        );
        set_fail_source_recovery_timeout(&disks16[15], false);
        assert!(matches!(
            recover_source(&full_16, &geometry, (bucket, object, &absent_path), None, &authority, None)
                .await
                .expect("16/16 verified missing must return Missing"),
            SourceRecovery::Missing
        ));

        // `lineage.is_some()`: `12 == data_blocks` surviving Active roots + 4 missing -> Active (never Missing).
        let (upload16, _) = stage_upload_with_create_opts(&set16, bucket, object, &[0x7b; 16384], &opts).await;
        let path16 = SetDisks::get_upload_id_dir(bucket, object, &upload16);
        for dir in dirs16.iter().take(4) {
            std::fs::remove_dir_all(dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path16))
                .expect("remove 4 roots leaving 12 == data_blocks Active");
        }
        assert!(matches!(
            recover_source(&full_16, &geometry, (bucket, object, &path16), None, &authority, None)
                .await
                .expect("12 == data_blocks Active roots must recover as Active"),
            SourceRecovery::Active
        ));

        // Remove 8 more roots -> 4 (`< data_blocks = 12`) surviving Active + 12 (`>= write_quorum = 12`) missing:
        // with 1 unreadable slot -> ErasureWriteQuorum; with all 16/16 cleanly inspected -> Missing.
        for dir in dirs16.iter().skip(4).take(8) {
            std::fs::remove_dir_all(dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path16))
                .expect("remove 8 more roots leaving 4 Active + 12 missing");
        }
        set_fail_source_recovery_timeout(&disks16[15], true);
        assert_eq!(
            recover_source(&full_16, &geometry, (bucket, object, &path16), None, &authority, None)
                .await
                .err(),
            Some(DiskError::ErasureWriteQuorum),
            "12 missing + 3 Active + 1 unreadable slot must fail closed with ErasureWriteQuorum"
        );
        set_fail_source_recovery_timeout(&disks16[15], false);
        assert!(matches!(
            recover_source(&full_16, &geometry, (bucket, object, &path16), None, &authority, None)
                .await
                .expect("4 (< 12) surviving + 12 (>= Q) verified missing across all 16 slots must return Missing"),
            SourceRecovery::Missing
        ));
    }

    #[tokio::test]
    #[serial]
    async fn complete_replay_with_minority_published_target_and_unreadable_staging_slot_returns_503_not_404() {
        use crate::set_disk::core::io_primitives::{rename_fault_injection, rollback_fault_injection};

        let (dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "minority-target-unreadable-staging";
        let object = "minority-published-object";
        make_bucket_on_all(&disks, bucket).await;
        let opts = ObjectOptions::default();
        let expected_body = vec![0x7c; 4096];
        let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &expected_body, &opts).await;
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);

        // Publish target shards on exactly 2/4 physical disks (`read_quorum = 2 < write_quorum = 3`) without rollback.
        let fail2 = rename_fanout_slot_for_physical_source(&set, &disks, bucket, object, &upload, 2).await;
        let fail3 = rename_fanout_slot_for_physical_source(&set, &disks, bucket, object, &upload, 3).await;
        {
            let rename_fault = rename_fault_injection::fail_rename_on(object, &[fail2, fail3]);
            let coordinator_fault = rollback_fault_injection::arm(object, 0, rollback_fault_injection::Fault::CoordinatorPanic);
            set.clone()
                .complete_multipart_upload(bucket, object, &upload, parts.clone(), &opts)
                .await
                .expect_err("abort coordinator after 2/4 minority publication");
            drop(coordinator_fault);
            drop(rename_fault);
        }
        drop(
            set.acquire_write_lock_diag("minority_target_drain", bucket, object)
                .await
                .expect("drain publication owners"),
        );

        // Minority published object IS readable via GetObject across the 4-disk set (`2 >= data_blocks = 2`).
        assert_eq!(body(&set, bucket, object, &opts).await, expected_body);

        // Staging has `3 == Q` `root_missing` slots (0, 1, 2) + 1 unreadable staging slot (slot 3 times out on Inspect).
        for dir in dirs.iter().take(3) {
            std::fs::remove_dir_all(dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path))
                .expect("remove staging root on slots 0..3");
        }
        set_fail_source_recovery_timeout(&disks[3], true);

        let replay_err = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload, parts, &opts)
            .await
            .expect_err("Complete replay with minority target + 1 unreadable staging slot must fail");
        assert!(
            !crate::error::is_err_invalid_upload_id(&replay_err)
                && matches!(replay_err, StorageError::ErasureWriteQuorum | StorageError::InsufficientWriteQuorum(..)),
            "Complete replay MUST return 503 quorum failure (never 404 NoSuchUpload) while GetObject succeeds: {replay_err:?}"
        );
        assert_eq!(
            body(&set, bucket, object, &opts).await,
            expected_body,
            "GetObject must continue succeeding on the 2/4 minority published object"
        );
        set_fail_source_recovery_timeout(&disks[3], false);
    }

    #[tokio::test]
    async fn native_abort_rejoins_older_epoch_aborting_straggler_without_503_deadlock_and_guards_participant_generation() {
        let (dirs, disks, set) = hermetic_set_disks_for_pool_with_default_parity_isolated(6, 0, 2).await;
        let bucket = "older-epoch-aborting-rejoin";
        make_bucket_on_all(&disks, bucket).await;
        let opts = ObjectOptions::default();

        for (object, via_background_gc) in [("fg-rejoin", false), ("gc-rejoin", true)] {
            let (upload, _) = stage_upload_with_create_opts(&set, bucket, object, &[0x7d; 8192], &opts).await;
            let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
            let physical = disks.iter().cloned().map(Some).collect::<Vec<_>>();
            bind_multipart_proof_snapshot(&physical, &set.multipart_proof_verification_context()).expect("bind 6-disk cohort");

            // Attempt 1 prepares epoch = 1 on slots 0 and 1 (`Aborting`, uncommitted), leaving slots 2..6 `Active(epoch = 0)`.
            let initial_snaps = source_snapshots(&disks, &path).await;
            let r1 = MultipartAbortRound {
                lineage: initial_snaps[0].lineage.clone(),
                generation: SourceGeneration {
                    epoch: 1,
                    nonce: Uuid::new_v4(),
                },
                round: Uuid::new_v4(),
            };
            for slot in [0, 1] {
                let MultipartSourceV2Response::AbortPrepared(p) = operation_v2(
                    &disks[slot],
                    &path,
                    MultipartSourceV2Operation::PrepareAbort {
                        expected: initial_snaps[slot].clone(),
                        round: r1.clone(),
                    },
                )
                .await
                else {
                    panic!("prepare epoch=1 on slot {slot}");
                };
                assert_eq!(p.snapshot.generation.epoch, 1);
            }

            // Capture an alternate uncommitted epoch = 2 state for slot 4 before running C2 (`epoch = 2`) so we can
            // also verify participant same-epoch `generation` mismatch detection (`overtrue` Observation #2).
            let slot4_root = dirs[4].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path);
            let slot4_backup_active = dirs[4].path().join("slot4-active-backup");
            let slot4_backup_alt_e2 = dirs[4].path().join("slot4-alt-e2-backup");
            if via_background_gc {
                std::fs::rename(&slot4_root, &slot4_backup_active).expect("stash slot 4 active dir");
                // Copy active dir back so we can advance slot 4 to a divergent epoch = 2 generation.
                fn copy_tree(src: &std::path::Path, dst: &std::path::Path) {
                    std::fs::create_dir_all(dst).expect("mkdir copy_tree");
                    for entry in std::fs::read_dir(src).expect("read_dir copy_tree") {
                        let entry = entry.expect("dir entry");
                        let ty = entry.file_type().expect("file_type");
                        let to = dst.join(entry.file_name());
                        if ty.is_dir() {
                            copy_tree(&entry.path(), &to);
                        } else {
                            std::fs::copy(entry.path(), to).expect("copy file");
                        }
                    }
                }
                copy_tree(&slot4_backup_active, &slot4_root);
                let r1_slot4 = MultipartAbortRound {
                    lineage: initial_snaps[4].lineage.clone(),
                    generation: SourceGeneration {
                        epoch: 1,
                        nonce: Uuid::new_v4(),
                    },
                    round: Uuid::new_v4(),
                };
                let MultipartSourceV2Response::AbortPrepared(s4_e1) = operation_v2(
                    &disks[4],
                    &path,
                    MultipartSourceV2Operation::PrepareAbort {
                        expected: initial_snaps[4].clone(),
                        round: r1_slot4,
                    },
                )
                .await
                else {
                    panic!("slot 4 temp e1");
                };
                let r2_alt = MultipartAbortRound {
                    lineage: initial_snaps[4].lineage.clone(),
                    generation: SourceGeneration {
                        epoch: 2,
                        nonce: Uuid::new_v4(),
                    },
                    round: Uuid::new_v4(),
                };
                let MultipartSourceV2Response::AbortPrepared(s4_alt_e2) = operation_v2(
                    &disks[4],
                    &path,
                    MultipartSourceV2Operation::PrepareAbort {
                        expected: s4_e1.snapshot,
                        round: r2_alt,
                    },
                )
                .await
                else {
                    panic!("slot 4 alt e2");
                };
                assert_eq!(s4_alt_e2.snapshot.generation.epoch, 2);
                std::fs::rename(&slot4_root, &slot4_backup_alt_e2).expect("save alt epoch=2 tree");
                std::fs::rename(&slot4_backup_active, &slot4_root).expect("restore active tree on slot 4");
            }

            // Slots 0 and 5 go offline; Attempt 2 runs on slots 1..5 (`4/6 == Q`), committing C2 at `epoch = 2`.
            let degraded = vec![
                None,
                Some(disks[1].clone()),
                Some(disks[2].clone()),
                Some(disks[3].clone()),
                Some(disks[4].clone()),
                None,
            ];
            let SourceCleanupAuthority::Native {
                certificate: c2,
                snapshots: c2_snaps,
                ..
            } = prepare_source_cleanup(
                &degraded,
                set.cohort_disk_ids().expect("cohort IDs"),
                bucket,
                object,
                &path,
                true,
                &set.multipart_proof_verification_context(),
            )
            .await
            .expect("commit C2 at epoch = 2 on slots 1..5")
            else {
                panic!("native v2 certificate expected");
            };
            assert_eq!(c2.round().generation.epoch, 2);
            let c2_v2 = c2.as_v2().expect("v2 certificate").clone();

            // Delete slots 1 and 2 (`DeleteAborted`), leaving slots 3 & 4 with committed C2 (`epoch = 2`),
            // slot 0 rejoining at `Aborting(epoch = 1 < 2)` (non-participant), and slot 5 at `Active(epoch = 0)`.
            for slot in [1, 2] {
                let response = operation_v2(
                    &disks[slot],
                    &path,
                    MultipartSourceV2Operation::DeleteAborted {
                        expected: c2_snaps[slot].clone().expect("committed snapshot"),
                        certificate: c2_v2.clone(),
                    },
                )
                .await;
                assert!(matches!(response, MultipartSourceV2Response::AbortDeleted(_)));
            }

            if via_background_gc {
                // Swap Prepared participant slot 4 to the divergent same-epoch (`epoch = 2`, different nonce) tree:
                // cleanup_source_metadata MUST reject a Prepared participant with mismatched `generation` at the same epoch.
                let slot4_c2 = dirs[4].path().join("slot4-true-c2");
                std::fs::rename(&slot4_root, &slot4_c2).expect("stash true C2 slot 4");
                std::fs::rename(&slot4_backup_alt_e2, &slot4_root).expect("install divergent epoch=2 on participant slot 4");

                let mismatch_err = set
                    .lock_stale_multipart_cleanup(&path)
                    .await
                    .err()
                    .expect("Prepared participant with mismatched same-epoch generation must fail closed");
                assert!(
                    matches!(mismatch_err, StorageError::ErasureWriteQuorum | StorageError::InsufficientWriteQuorum(..)),
                    "unexpected participant generation mismatch error: {mismatch_err:?}"
                );

                // Restore true C2 on slot 4; now non-participant straggler slot 0 (`Aborting, epoch = 1 < 2`) and
                // slot 5 (`Active, epoch = 0`) must pass cleanup_source_metadata and converge via a new epoch = 3 round!
                std::fs::remove_dir_all(&slot4_root).expect("remove alt e2 tree");
                std::fs::rename(&slot4_c2, &slot4_root).expect("restore true C2 slot 4");

                set.lock_stale_multipart_cleanup(&path)
                    .await
                    .expect("older-epoch non-participant Aborting straggler must not deadlock stale cleanup")
                    .delete(&set)
                    .await
                    .expect("stale cleanup advances to epoch = 3 and deletes all remaining roots");
            } else {
                set.abort_multipart_upload(bucket, object, &upload, &opts)
                    .await
                    .expect("foreground Abort with older-epoch Aborting straggler must advance to epoch = 3 and succeed");
            }

            for dir in &dirs {
                assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
            }
        }
    }

    #[tokio::test]
    async fn prepare_missing_abort_fences_delayed_initial_write_metadata_without_creating_directories() {
        let (dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "missing-abort-delayed-init-fence";
        make_bucket_on_all(&disks, bucket).await;
        let opts = ObjectOptions::default();

        // Case 1: 3/4 Create (slot 3 offline) -> rejoin slot 3 -> Abort (`RootMissing` on slot 3) -> delayed Init to slot 3.
        let offline3 = set.disks.write().await[3].take().expect("take slot 3 offline");
        let upload_res = set
            .new_multipart_upload(bucket, "delayed-init-single", &opts)
            .await
            .expect("3/4 CreateMultipartUpload");
        let upload_id = upload_res.upload_id;
        let path = SetDisks::get_upload_id_dir(bucket, "delayed-init-single", &upload_id);
        let mut delayed_slot3_fi = disks[0]
            .read_version("", RUSTFS_META_MULTIPART_BUCKET, &path, "", &ReadOptions::default())
            .await
            .expect("read slot 0 initial metadata");
        delayed_slot3_fi.erasure.index = delayed_slot3_fi.erasure.distribution[3];
        delayed_slot3_fi.fresh = true;
        set.disks.write().await[3] = Some(offline3);

        set.abort_multipart_upload(bucket, "delayed-init-single", &upload_id, &opts)
            .await
            .expect("Abort 3/4-created upload after slot 3 rejoins");
        assert!(!dirs[3].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());

        let late_err = disks[3]
            .write_metadata("", RUSTFS_META_MULTIPART_BUCKET, &path, delayed_slot3_fi)
            .await
            .expect_err("delayed initial WriteMetadata after PrepareMissingAbort must be rejected");
        assert_eq!(late_err, DiskError::ConditionalDeleteConflict);
        for dir in &dirs {
            assert!(
                !dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists(),
                "rejected delayed initial WriteMetadata must create zero directories/files"
            );
        }

        // Case 2: 2/4 sub-quorum failed-Create orphan (slots 0, 1 initialized; slots 2, 3 delayed in flight):
        // Abort at 4/4 (`2 Prepared + 2 RootMissing`) -> deliver BOTH delayed initial writes to slots 2 & 3 -> never resurrects!
        let orphan_res = set
            .new_multipart_upload(bucket, "delayed-init-orphan", &opts)
            .await
            .expect("create upload to snapshot genuine per-slot initial FileInfo");
        let orphan_id = orphan_res.upload_id;
        let orphan_path = SetDisks::get_upload_id_dir(bucket, "delayed-init-orphan", &orphan_id);
        let mut delayed_slot2_fi = disks[2]
            .read_version("", RUSTFS_META_MULTIPART_BUCKET, &orphan_path, "", &ReadOptions::default())
            .await
            .expect("slot 2 initial fi");
        let mut delayed_slot3_orphan_fi = disks[3]
            .read_version("", RUSTFS_META_MULTIPART_BUCKET, &orphan_path, "", &ReadOptions::default())
            .await
            .expect("slot 3 initial fi");
        delayed_slot2_fi.fresh = true;
        delayed_slot3_orphan_fi.fresh = true;
        for slot in [2, 3] {
            std::fs::remove_dir_all(dirs[slot].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&orphan_path))
                .expect("simulate uninitialized slots 2 & 3 whose initial WriteMetadata RPCs are still in flight");
        }
        let listed_before = set
            .list_multipart_uploads_for_incarnation(bucket, "", None, None, None, 100, None)
            .await
            .expect("ListMultipartUploads before aborting 2/4 orphan");
        assert_eq!(
            listed_before.uploads.len(),
            1,
            "2/4 sub-quorum orphan must be visible at read quorum before abort"
        );

        set.abort_multipart_upload(bucket, "delayed-init-orphan", &orphan_id, &opts)
            .await
            .expect("2/4 listable orphan must abort cleanly once 4/4 peers are online");
        for (slot, fi) in [(2, delayed_slot2_fi), (3, delayed_slot3_orphan_fi)] {
            let err = disks[slot]
                .write_metadata("", RUSTFS_META_MULTIPART_BUCKET, &orphan_path, fi)
                .await
                .expect_err("delayed initial WriteMetadata on missing-fenced slot must fail");
            assert_eq!(err, DiskError::ConditionalDeleteConflict);
            assert!(
                !dirs[slot]
                    .path()
                    .join(RUSTFS_META_MULTIPART_BUCKET)
                    .join(&orphan_path)
                    .exists()
            );
        }
        let listed = set
            .list_multipart_uploads_for_incarnation(bucket, "", None, None, None, 100, None)
            .await
            .expect("ListMultipartUploads after delayed writes rejected");
        assert!(listed.uploads.is_empty(), "aborted orphan must never resurrect in ListMultipartUploads");
    }

    #[tokio::test]
    async fn v1_v2_rolling_upgrade_downgrade_disk_separation_and_public_enum_semver_exhaustiveness() {
        // 1. Compile-time Semver exhaustiveness verification for public `crate::api::disk` v1 enums (NO wildcard `_ =>` arm!).
        fn assert_v1_operation_exhaustive(op: &crate::api::disk::MultipartSourceOperation) -> &'static str {
            match op {
                MultipartSourceOperation::Inspect { .. } => "inspect",
                MultipartSourceOperation::UpgradeLegacy { .. } => "upgrade_legacy",
                MultipartSourceOperation::PrepareAbort { .. } => "prepare_abort",
                MultipartSourceOperation::CommitAbort { .. } => "commit_abort",
                MultipartSourceOperation::DeleteAborted { .. } => "delete_aborted",
                MultipartSourceOperation::ConfirmCleanupTarget { .. } => "confirm_cleanup_target",
                MultipartSourceOperation::Claim { .. } => "claim",
                MultipartSourceOperation::UndoAndClaim { .. } => "undo_and_claim",
                MultipartSourceOperation::Restore { .. } => "restore",
                MultipartSourceOperation::Activate { .. } => "activate",
                MultipartSourceOperation::ConfirmTerminal { .. } => "confirm_terminal",
                MultipartSourceOperation::SealConsumedTerminal { .. } => "seal_consumed_terminal",
            }
        }
        fn assert_v1_proof_kind_exhaustive(kind: crate::api::disk::MultipartAbortProofKind) -> &'static str {
            match kind {
                MultipartAbortProofKind::Prepared => "prepared",
                MultipartAbortProofKind::Committed => "committed",
                MultipartAbortProofKind::Deleted => "deleted",
                MultipartAbortProofKind::CleanupTarget => "cleanup_target",
            }
        }
        assert_eq!(
            assert_v1_operation_exhaustive(&MultipartSourceOperation::Inspect { lineage: None }),
            "inspect"
        );
        assert_eq!(assert_v1_proof_kind_exhaustive(MultipartAbortProofKind::Prepared), "prepared");

        let (dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "v1-v2-compat-matrix";
        make_bucket_on_all(&disks, bucket).await;
        let opts = ObjectOptions::default();

        // 2. Mixed v1+v2 cluster (`slots 2, 3` v1-only; `slots 0, 1` v2) on healthy `4/4` upload:
        // uses v1 (`abort-0.msgpack`), writes zero `abort-v2-*` files, and succeeds cleanly (`204`).
        let (upload_v1, _) = stage_upload_with_create_opts(&set, bucket, "healthy-mixed-v1", &[0x7f; 4096], &opts).await;
        let path_v1 = SetDisks::get_upload_id_dir(bucket, "healthy-mixed-v1", &upload_v1);
        set_force_v1_only(&disks[2], true);
        set_force_v1_only(&disks[3], true);
        {
            let physical = disks.iter().cloned().map(Some).collect::<Vec<_>>();
            let SourceCleanupAuthority::Native { certificate, .. } = prepare_source_cleanup(
                &physical,
                set.cohort_disk_ids().expect("cohort IDs"),
                bucket,
                "healthy-mixed-v1",
                &path_v1,
                true,
                &set.multipart_proof_verification_context(),
            )
            .await
            .expect("healthy 4/4 mixed v1+v2 cluster must close via v1") else {
                panic!("native v1 certificate expected");
            };
            assert!(certificate.as_v1().is_some(), "healthy 4/4 closure must select v1 certificate");
            let completions_dir = dirs[0]
                .path()
                .join(RUSTFS_META_MULTIPART_BUCKET)
                .join(&path_v1)
                .join(".mpu-completions");
            let owner_dir = std::fs::read_dir(&completions_dir)
                .expect("read .mpu-completions")
                .next()
                .expect("backup_owner dir")
                .expect("dir entry")
                .path();
            assert!(owner_dir.join("abort-0.msgpack").is_file(), "v1 round must write abort-0.msgpack");
            assert!(
                !owner_dir.join("abort-v2-0.msgpack").exists() && !owner_dir.join("abort-v2-committed.msgpack").exists(),
                "v1 round must never write abort-v2-* files"
            );
        }
        set.abort_multipart_upload(bucket, "healthy-mixed-v1", &upload_v1, &opts)
            .await
            .expect("resume and finish healthy mixed v1+v2 Abort");
        for dir in &dirs {
            assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path_v1).exists());
        }

        // 3. Mixed v1+v2 degraded cluster (`slot 3` offline, `slot 2` v1-only, `slots 0, 1` v2 -> only 2 < Q=3 v2 peers):
        // MUST fail closed with `503` BEFORE mutating v1 peer `slot 2` (or any online peer)!
        let (upload_mixed_subq, _) =
            stage_upload_with_create_opts(&set, bucket, "degraded-mixed-subq", &[0x80; 4096], &opts).await;
        let path_mixed_subq = SetDisks::get_upload_id_dir(bucket, "degraded-mixed-subq", &upload_mixed_subq);
        let offline3 = set.disks.write().await[3].take().expect("take slot 3 offline");
        let mixed_err = set
            .abort_multipart_upload(bucket, "degraded-mixed-subq", &upload_mixed_subq, &opts)
            .await
            .expect_err("2 v2 peers + 1 v1 peer + 1 offline (< Q=3 v2 peers) must fail closed");
        assert!(
            matches!(mixed_err, StorageError::ErasureWriteQuorum | StorageError::InsufficientWriteQuorum(..)),
            "unexpected mixed degraded error: {mixed_err:?}"
        );
        for (slot, dir) in dirs.iter().enumerate().take(3) {
            let root = dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path_mixed_subq);
            assert!(
                root.join(STORAGE_FORMAT_FILE).is_file() && !root.join(".mpu-source-state").exists(),
                "slot {slot} must stay Active with intact xl.meta and zero .mpu-source-state mutation when v2 quorum is unmet"
            );
        }

        // Upgrade slot 2 to v2 (`3 == Q` v2 peers online while slot 3 stays offline):
        // 4. Commit v2 3/4 round -> writes ONLY `abort-v2-0.msgpack` + `abort-v2-committed.msgpack` (zero `abort-0.msgpack`),
        // and v1 `Inspect` returns `phase == Aborting, abort_certificate == None` without `FileCorrupt` (Case 2B & Case 3A)!
        set_force_v1_only(&disks[2], false);
        set_force_v1_only(&disks[3], false);
        {
            let degraded = vec![Some(disks[0].clone()), Some(disks[1].clone()), Some(disks[2].clone()), None];
            let SourceCleanupAuthority::Native { certificate, .. } = prepare_source_cleanup(
                &degraded,
                set.cohort_disk_ids().expect("cohort IDs"),
                bucket,
                "degraded-mixed-subq",
                &path_mixed_subq,
                true,
                &set.multipart_proof_verification_context(),
            )
            .await
            .expect("3/4 v2 peers must commit v2 certificate") else {
                panic!("native v2 certificate expected");
            };
            assert!(certificate.as_v2().is_some(), "degraded 3/4 closure must use v2 certificate");

            let completions_dir = dirs[0]
                .path()
                .join(RUSTFS_META_MULTIPART_BUCKET)
                .join(&path_mixed_subq)
                .join(".mpu-completions");
            let owner_dir = std::fs::read_dir(&completions_dir)
                .expect("read .mpu-completions")
                .next()
                .expect("backup_owner dir")
                .expect("dir entry")
                .path();
            assert!(
                owner_dir.join("abort-v2-0.msgpack").is_file() && owner_dir.join("abort-v2-committed.msgpack").is_file(),
                "v2 round must persist abort-v2-0.msgpack and abort-v2-committed.msgpack"
            );
            assert!(
                !owner_dir.join("abort-0.msgpack").exists() && !owner_dir.join("abort-1.msgpack").exists(),
                "v2 round must never write v1 abort-{{0,1}}.msgpack files (downgrade safety)"
            );

            // Simulate an Old `main` v1 coordinator inspecting upgraded storage node 0 (and verify wire round-trip!):
            let mut v1_response =
                operation(&disks[0], &path_mixed_subq, MultipartSourceOperation::Inspect { lineage: None }).await;
            let MultipartSourceResponse::Inspected(ref v1_ins) = v1_response else {
                panic!("expected v1 Inspected response");
            };
            assert_eq!(
                v1_ins.snapshot.as_ref().map(|s| s.phase),
                Some(MultipartSourcePhase::Aborting),
                "v1 Inspect must report Aborting phase so old coordinators fail closed with 503"
            );
            assert!(
                v1_ins.abort_certificate.is_none(),
                "v1 Inspect must omit v2 certificate so old coordinators and downgraded binaries never hit FileCorrupt"
            );
            v1_response.prepare_wire().expect("v1 Inspect response prepares for wire");
            let encoded = rmp_serde::to_vec_named(&v1_response).expect("encode v1 Inspect response");
            let decoded: MultipartSourceResponse =
                rustfs_protos::decode_multipart_source_recovery_payload(&encoded).expect("decode v1 Inspect payload");
            decoded
                .validate_wire()
                .expect("v1 wire validation succeeds with zero FileCorrupt");
        }

        set.abort_multipart_upload(bucket, "degraded-mixed-subq", &upload_mixed_subq, &opts)
            .await
            .expect("finish 3/4 v2 Abort");
        set.disks.write().await[3] = Some(offline3);
        set.lock_stale_multipart_cleanup(&path_mixed_subq)
            .await
            .expect("admit rejoined slot 3 straggler")
            .delete(&set)
            .await
            .expect("clean up rejoined slot 3 straggler");
        for dir in &dirs {
            assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path_mixed_subq).exists());
        }
    }

    fn metadata_replies(
        head: &FileInfo,
        heads: usize,
        missing: usize,
        offline: usize,
        corrupt: usize,
    ) -> (Vec<FileInfo>, Vec<Option<DiskError>>) {
        let mut metadata = Vec::with_capacity(heads + missing + offline + corrupt);
        let mut errors = Vec::with_capacity(metadata.capacity());
        for _ in 0..heads {
            metadata.push(head.clone());
            errors.push(None);
        }
        for (count, error) in [
            (missing, DiskError::FileNotFound),
            (offline, DiskError::DiskNotFound),
            (corrupt, DiskError::FileCorrupt),
        ] {
            for _ in 0..count {
                metadata.push(FileInfo::default());
                errors.push(Some(error.clone()));
            }
        }
        (metadata, errors)
    }

    #[tokio::test]
    async fn bucket_absence_certified_residual_requires_shared_write_quorum_retirement_on_high_parity_layouts() {
        use crate::set_disk::core::multipart_source::certified_residual_quorum_retired;

        let template = FileInfo::default();
        // The pre-fix certified fallback only required `verified_missing >= write_quorum`.
        let missing_only = |data: usize, parity: usize, errors: &[Option<DiskError>]| {
            let write_quorum = data + usize::from(data == parity);
            errors
                .iter()
                .filter(|err| matches!(err, Some(DiskError::FileNotFound)))
                .count()
                >= write_quorum
        };

        // (a) High-parity `2+4` (`write_quorum = 2`): `>= data_blocks` surviving roots are never retired,
        // even though their verified-missing count alone reaches write quorum.
        let high_parity = FileInfo::new("bucket/high-parity", 2, 4).erasure;
        for (surviving, missing, offline, retired, missing_only_retired) in [
            (4, 2, 0, false, true),
            (2, 4, 0, false, true),
            (2, 2, 2, false, true),
            (3, 3, 0, false, true),
            (1, 5, 0, true, true),
            (1, 2, 3, true, true),
            (1, 1, 4, false, false),
        ] {
            let (_, errors) = metadata_replies(&template, surviving, missing, offline, 0);
            assert_eq!(
                certified_residual_quorum_retired(&high_parity, 6, &errors),
                retired,
                "2+4 certified residual with {surviving} surviving, {missing} missing, {offline} offline"
            );
            assert_eq!(missing_only(2, 4, &errors), missing_only_retired);
        }

        // (b) Every layout RustFS can write (`parity_blocks <= data_blocks`) keeps the exact previous
        // decision for every reply combination, so the shared predicate is not a behavior change there.
        for (data, parity) in [
            (2usize, 1usize),
            (2, 2),
            (3, 2),
            (3, 3),
            (4, 2),
            (6, 2),
            (8, 4),
            (12, 4),
            (8, 8),
        ] {
            let n = data + parity;
            let erasure = FileInfo::new("bucket/supported-layout", data, parity).erasure;
            for surviving in 1..=n {
                for missing in 0..=(n - surviving) {
                    let (_, errors) = metadata_replies(&template, surviving, missing, n - surviving - missing, 0);
                    assert_eq!(
                        certified_residual_quorum_retired(&erasure, n, &errors),
                        missing_only(data, parity, &errors),
                        "{data}+{parity} with {surviving} surviving and {missing} missing must keep its previous decision"
                    );
                }
            }
        }

        // (c) The residual's own geometry must be valid and span the cohort.
        let (_, one_surviving_five_missing) = metadata_replies(&template, 1, 5, 0, 0);
        let mismatched = FileInfo::new("bucket/mismatched", 2, 2).erasure;
        assert!(!certified_residual_quorum_retired(&mismatched, 6, &one_surviving_five_missing));
        let mut duplicated = FileInfo::new("bucket/duplicated", 2, 4).erasure;
        duplicated.distribution[1] = duplicated.distribution[0];
        assert!(!certified_residual_quorum_retired(&duplicated, 6, &one_surviving_five_missing));

        // (d) Production `DeleteBucket` wiring on a writable `2+2` cohort: a 1/4 certified residual is
        // retired, while a 2/4 certified residual fails closed until cold cleanup reclaims it.
        for survivors in [1usize, 2] {
            let (dirs, disks, set) = hermetic_set_disks(4).await;
            let bucket = format!("certified-residual-bucket-{survivors}");
            let object = "object";
            make_bucket_on_all(&disks, &bucket).await;
            let (upload, _) =
                stage_upload_with_create_opts(&set, &bucket, object, &[0x2d; 4096], &ObjectOptions::default()).await;
            let path = SetDisks::get_upload_id_dir(&bucket, object, &upload);
            let physical = disks.iter().cloned().map(Some).collect::<Vec<_>>();
            let SourceCleanupAuthority::Native {
                certificate, snapshots, ..
            } = prepare_source_cleanup(
                &physical,
                set.cohort_disk_ids().expect("cohort disk IDs"),
                &bucket,
                object,
                &path,
                true,
                &set.multipart_proof_verification_context(),
            )
            .await
            .expect("close every original and persist the certificate")
            else {
                panic!("native upload must retain a native certificate")
            };
            for slot in 0..(4 - survivors) {
                let response = operation(
                    &disks[slot],
                    &path,
                    MultipartSourceOperation::DeleteAborted {
                        expected: snapshots[slot].clone().expect("actual certified source"),
                        certificate: certificate
                            .as_v1()
                            .expect("healthy all-N closure uses v1 certificate")
                            .clone(),
                    },
                )
                .await;
                assert!(matches!(response, MultipartSourceResponse::AbortDeleted(_)));
            }
            let check = set.ensure_no_multipart_uploads(&bucket).await;
            if survivors == 1 {
                check.expect("1 surviving < data_blocks and 3 verified missing >= write_quorum retire the residual");
            } else {
                check.expect_err("2 surviving == data_blocks certified roots must not be treated as retired");
            }
            set.lock_stale_multipart_cleanup(&path)
                .await
                .expect("complete certificate authorizes the background retry")
                .delete(&set)
                .await
                .expect("background retry removes certified survivors");
            for dir in &dirs {
                assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
            }
            set.ensure_no_multipart_uploads(&bucket)
                .await
                .expect("DeleteBucket succeeds once certified survivors are reclaimed");
        }
    }

    #[tokio::test]
    async fn listing_candidate_visibility_stays_on_read_quorum_and_only_narrows_omission_to_write_quorum_retired_natives() {
        use crate::disk::multipart_source::multipart_metadata_read_quorum;
        use crate::set_disk::core::multipart_source::{
            MultipartListingCandidateDisposition as Disposition, classify_multipart_listing_candidate,
        };

        let (_dirs16, disks16, set16) = hermetic_set_disks_for_pool_with_default_parity_isolated(16, 0, 4).await;
        let bucket = "listing-classify-12-4";
        let object = "object";
        make_bucket_on_all(&disks16, bucket).await;
        let upload = set16
            .new_multipart_upload(bucket, object, &ObjectOptions::default())
            .await
            .expect("12+4 CreateMultipartUpload")
            .upload_id;
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let native = disks16[0]
            .read_version("", RUSTFS_META_MULTIPART_BUCKET, &path, "", &ReadOptions::default())
            .await
            .expect("actual native 12+4 upload head");
        assert!(recognized_native_source_controls(&native).expect("native source controls decode"));
        assert_eq!((native.erasure.data_blocks, native.erasure.parity_blocks), (12, 4));
        let legacy = FileInfo::new(&path, 12, 4);
        assert!(!recognized_native_source_controls(&legacy).expect("unmarked head decodes"));
        let is_corrupt = |err: &DiskError| matches!(err, DiskError::FileCorrupt);
        let classify = |n: usize, parity: usize, metadata: &[FileInfo], errors: &[Option<DiskError>]| {
            classify_multipart_listing_candidate(n, parity, metadata, errors, is_corrupt)
        };

        // (a) Explicit `12+4` boundaries (`read_quorum = 8`, `write_quorum = 12`).
        assert_eq!(multipart_metadata_read_quorum(16, 4), 8);
        for (heads, missing, offline, corrupt, expected) in [
            (8, 8, 0, 0, Disposition::ReadQuorumCandidate),
            (4, 12, 0, 0, Disposition::QuorumRetiredNative),
            (7, 9, 0, 0, Disposition::AbsentOrPostCompletion),
            (5, 9, 2, 0, Disposition::AbsentOrPostCompletion),
            (4, 11, 1, 0, Disposition::AbsentOrPostCompletion),
            (7, 7, 2, 0, Disposition::InsufficientReadQuorum),
            (7, 5, 0, 4, Disposition::CorruptBelowQuorum),
        ] {
            let (metadata, errors) = metadata_replies(&native, heads, missing, offline, corrupt);
            assert_eq!(
                classify(16, 4, &metadata, &errors),
                expected,
                "12+4 listing with {heads} heads, {missing} missing, {offline} offline, {corrupt} corrupt"
            );
        }
        // Unmarked legacy heads and heads that disagree on geometry keep the read-quorum omission
        // without being reported as write-quorum retired native sources.
        let (metadata, errors) = metadata_replies(&legacy, 4, 12, 0, 0);
        assert_eq!(classify(16, 4, &metadata, &errors), Disposition::AbsentOrPostCompletion);
        let (mut metadata, errors) = metadata_replies(&native, 4, 12, 0, 0);
        metadata[3].erasure.distribution.reverse();
        assert_eq!(classify(16, 4, &metadata, &errors), Disposition::AbsentOrPostCompletion);

        // (b) Verify the read and absence thresholds across every writable geometry.
        // `QuorumRetiredNative` only relabels an omission with write-quorum retirement proof.
        for n in 1usize..=16 {
            for parity in 0..=(n / 2) {
                let data = n - parity;
                let geometry = SourceGeometry {
                    data_blocks: data,
                    parity_blocks: parity,
                    block_size: native.erasure.block_size,
                    distribution: (1..=n).collect(),
                };
                let mut head = native.clone();
                head.erasure.data_blocks = data;
                head.erasure.parity_blocks = parity;
                head.erasure.distribution = geometry.distribution.clone();
                let read_quorum = multipart_metadata_read_quorum(n, parity);
                for heads in 0..=n {
                    for missing in 0..=(n - heads) {
                        let (metadata, errors) = metadata_replies(&head, heads, missing, n - heads - missing, 0);
                        let visibility = if heads >= read_quorum {
                            Disposition::ReadQuorumCandidate
                        } else if missing >= read_quorum {
                            Disposition::AbsentOrPostCompletion
                        } else {
                            Disposition::InsufficientReadQuorum
                        };
                        let expected = if heads > 0 && heads < read_quorum && geometry.is_quorum_retired(heads, missing) {
                            assert_eq!(visibility, Disposition::AbsentOrPostCompletion);
                            Disposition::QuorumRetiredNative
                        } else {
                            visibility
                        };
                        assert_eq!(
                            classify(n, parity, &metadata, &errors),
                            expected,
                            "{data}+{parity} listing with {heads} heads and {missing} missing"
                        );
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn list_multipart_uploads_requires_quorum_before_reporting_missing_metadata() {
        let (dirs, disks, set) = hermetic_set_disks_for_pool_with_default_parity_isolated(3, 0, 1).await;
        let bucket = "multipart-list-read-quorum";
        let key = "registry/upload/data";
        make_bucket_on_all(&disks, bucket).await;
        let upload = set
            .new_multipart_upload(bucket, key, &ObjectOptions::default())
            .await
            .expect("create target upload");
        let source = SetDisks::get_upload_id_dir(bucket, key, &upload.upload_id);
        tokio::fs::remove_file(dirs[0].path().join(RUSTFS_META_MULTIPART_BUCKET).join(source).join("xl.meta"))
            .await
            .expect("leave a discoverable directory without metadata on the reachable disk");
        let offline = {
            let mut slots = set.disks.write().await;
            [slots[1].take(), slots[2].take()]
        };

        let error = set
            .list_multipart_uploads_for_incarnation(bucket, key, None, None, None, 100, None)
            .await
            .expect_err("one missing head with two unavailable disks cannot prove absence");
        assert!(matches!(error, StorageError::ErasureReadQuorum), "unexpected error: {error:?}");

        set.disks.write().await[1..].clone_from_slice(&offline);
        let listed = set
            .list_multipart_uploads_for_incarnation(bucket, key, None, None, None, 100, None)
            .await
            .expect("two surviving heads make the upload readable again");
        assert_eq!(listed.uploads.len(), 1);
        assert_eq!(listed.uploads[0].upload_id, upload.upload_id);
    }

    #[tokio::test]
    async fn list_multipart_uploads_decodes_read_quorum_candidates_below_data_blocks_on_low_parity_sets() {
        // 8-drive EC:1 set: data_blocks = 7, metadata_read_quorum = ceil(8 / 2) = 4.
        // A concurrent mid-create/abort/complete sibling upload with 5 surviving heads and 3
        // FileNotFound replies satisfies metadata_read_quorum (5 >= 4) while sitting below
        // data_blocks (5 < 7). Listing must decode it cleanly instead of failing with 503.
        let (dirs, disks, set) = hermetic_set_disks_for_pool_with_default_parity_isolated(8, 0, 1).await;
        let bucket = "multipart-list-low-parity-churn";
        let target_key = "registry/target/data";
        let churn_key = "registry/churn/data";
        make_bucket_on_all(&disks, bucket).await;

        let target = set
            .new_multipart_upload(bucket, target_key, &ObjectOptions::default())
            .await
            .expect("create target upload");
        let churn = set
            .new_multipart_upload(bucket, churn_key, &ObjectOptions::default())
            .await
            .expect("create concurrent churn upload");

        let churn_source = SetDisks::get_upload_id_dir(bucket, churn_key, &churn.upload_id);
        for dir in &dirs[..3] {
            tokio::fs::remove_file(dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&churn_source).join("xl.meta"))
                .await
                .expect("remove churn metadata on 3 disks to leave 5 heads (< data_blocks=7, >= metadata_read_quorum=4)");
        }

        let target_only = set
            .list_multipart_uploads_for_incarnation(bucket, target_key, None, None, None, 100, None)
            .await
            .expect("mid-churn sibling upload must not cause 503 ErasureReadQuorum on prefix listing");
        assert_eq!(target_only.uploads.len(), 1);
        assert_eq!(target_only.uploads[0].upload_id, target.upload_id);

        let all_listed = set
            .list_multipart_uploads_for_incarnation(bucket, "", None, None, None, 100, None)
            .await
            .expect("bucket-wide listing must decode 5-head candidate at metadata_read_quorum=4");
        assert_eq!(all_listed.uploads.len(), 2);

        // Once 2 more disks drop xl.meta (3 heads, 5 missing >= metadata_read_quorum=4), the
        // churn upload is cleanly omitted while the target upload stays listed.
        for dir in &dirs[3..5] {
            tokio::fs::remove_file(dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&churn_source).join("xl.meta"))
                .await
                .expect("remove churn metadata on 2 more disks to cross absence quorum");
        }
        let after_absence = set
            .list_multipart_uploads_for_incarnation(bucket, "", None, None, None, 100, None)
            .await
            .expect("listing must omit absent churn upload once missing >= metadata_read_quorum");
        assert_eq!(after_absence.uploads.len(), 1);
        assert_eq!(after_absence.uploads[0].upload_id, target.upload_id);
    }

    #[tokio::test]
    async fn prepared_abort_without_committed_evidence_keeps_complete_retryable() {
        let (_dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "prepared-abort-without-commit";
        let object = "object";
        make_bucket_on_all(&disks, bucket).await;
        let opts = ObjectOptions::default();
        let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &[0x45; 4096], &opts).await;
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let _prepared = prepare_certificate(&disks, &set, &path).await;
        assert!(!SetDisks::has_multipart_aborted_marker(&set.get_disks_internal().await, &path, 3).await);
        let error = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload, parts, &opts)
            .await
            .expect_err("preparing the abort alone cannot establish its outcome");
        assert!(matches!(error, StorageError::ErasureWriteQuorum | StorageError::InsufficientWriteQuorum(..)), "{error:?}");
    }

    #[tokio::test]
    async fn v1_abort_round_closes_at_write_quorum_after_mid_abort_peer_drop_only_with_v2_capable_quorum() {
        for v1_only_slots in [Vec::new(), vec![0usize, 1]] {
            let (dirs, disks, set) = hermetic_set_disks(4).await;
            let bucket = format!("mid-abort-peer-drop-{}", v1_only_slots.len());
            let object = "object";
            make_bucket_on_all(&disks, &bucket).await;
            let opts = ObjectOptions::default();
            let (upload, parts) = stage_upload_with_create_opts(&set, &bucket, object, &[0x4d; 4096], &opts).await;
            let path = SetDisks::get_upload_id_dir(&bucket, object, &upload);
            for &slot in &v1_only_slots {
                set_force_v1_only(&disks[slot], true);
            }

            // Phase 1 closed all four originals under one v1 `N`-proof certificate and slot 0 already
            // persisted it; slot 3 then drops before the coordinator commits the remaining slots.
            let certificate = prepare_certificate(&disks, &set, &path).await;
            assert_eq!(certificate.proofs.len(), 4);
            let committed = operation(
                &disks[0],
                &path,
                MultipartSourceOperation::CommitAbort {
                    expected: certificate.proofs[0].snapshot.clone(),
                    certificate,
                },
            )
            .await;
            assert!(matches!(committed, MultipartSourceResponse::AbortCommitted(_)));
            let offline3 = set.disks.write().await[3].take().expect("take slot 3 offline mid-abort");

            let aborted = set.abort_multipart_upload(&bucket, object, &upload, &opts).await;
            if v1_only_slots.is_empty() {
                aborted.expect("3/4 v2-capable committed participants close the v1 round at write quorum");
                for dir in dirs.iter().take(3) {
                    assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
                }
                assert!(
                    dirs[3].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists(),
                    "the offline uncommitted participant keeps its Aborting root until it rejoins"
                );
                let unseen = set
                    .lookup_recorded_multipart_completion(&bucket, object, &upload, &opts)
                    .await
                    .expect_err("S3 preflight cannot rule out a target on a disk outside the abort cohort");
                assert!(matches!(unseen, StorageError::ErasureWriteQuorum | StorageError::InsufficientWriteQuorum(..)), "{unseen:?}");
            } else {
                let err = aborted.expect_err("fewer than write_quorum v2-capable participants must keep the all-N v1 barrier");
                assert!(
                    matches!(err, StorageError::ErasureWriteQuorum | StorageError::InsufficientWriteQuorum(..)),
                    "mixed sub-v2-quorum mid-abort drop must return a retryable quorum error, got {err:?}"
                );
                for dir in &dirs {
                    assert!(
                        dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists(),
                        "no slot may be deleted while the v1 barrier is incomplete"
                    );
                }
            }

            set.disks.write().await[3] = Some(offline3);
            if v1_only_slots.is_empty() {
                let listed = set
                    .list_multipart_uploads_for_incarnation(&bucket, "", None, None, None, 100, None)
                    .await
                    .expect("ListMultipartUploads after the straggler rejoins");
                assert!(listed.uploads.is_empty(), "the aborted upload must not reappear after rejoin");
                let complete_before_gc = set
                    .clone()
                    .complete_multipart_upload(&bucket, object, &upload, parts.clone(), &opts)
                    .await
                    .expect_err("a successful quorum abort stays terminal after the prepared disk rejoins");
                assert!(crate::error::is_err_invalid_upload_id(&complete_before_gc), "{complete_before_gc:?}");
                assert!(dirs[3].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());

                let offline0 = set.disks.write().await[0].take().expect("take a marker-bearing disk offline");
                assert!(
                    set.lookup_recorded_multipart_completion(&bucket, object, &upload, &opts)
                        .await
                        .expect("S3 preflight recognizes the committed abort with a marker-bearing disk offline")
                        .is_none()
                );
                let degraded = set
                    .clone()
                    .complete_multipart_upload(&bucket, object, &upload, parts.clone(), &opts)
                    .await
                    .expect_err("a prepared straggler cannot reopen a quorum-aborted upload after marker disk loss");
                assert!(crate::error::is_err_invalid_upload_id(&degraded), "{degraded:?}");
                set.disks.write().await[0] = Some(offline0);
                set.lock_stale_multipart_cleanup(&path)
                    .await
                    .expect("admit the rejoined Aborting straggler")
                    .delete(&set)
                    .await
                    .expect("a later v2 epoch+1 round reclaims the rejoined straggler");
                assert!(crate::error::is_err_invalid_upload_id(
                    &set.clone()
                        .complete_multipart_upload(&bucket, object, &upload, parts, &opts)
                        .await
                        .expect_err("Complete after straggler reclamation must return NoSuchUpload")
                ));
            } else {
                set.abort_multipart_upload(&bucket, object, &upload, &opts)
                    .await
                    .expect("all four participants commit the persisted v1 round once slot 3 rejoins");
            }
            for dir in &dirs {
                assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
            }
            for &slot in &v1_only_slots {
                set_force_v1_only(&disks[slot], false);
            }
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
