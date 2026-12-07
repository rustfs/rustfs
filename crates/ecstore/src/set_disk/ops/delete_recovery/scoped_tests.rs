use rustfs_filemeta::FileMeta;

fn lab_metadata(paths: &[std::path::PathBuf]) -> Vec<FileMeta> {
    paths
        .iter()
        .map(|path| FileMeta::load(&std::fs::read(path.join(STORAGE_FORMAT_FILE)).unwrap()).unwrap())
        .collect()
}

fn lab_journal_files(paths: &[std::path::PathBuf], ids: &[Uuid]) -> BTreeMap<std::path::PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    for root in paths {
        for id in ids {
            let Ok(entries) = std::fs::read_dir(root.join(id.to_string())) else {
                continue;
            };
            for entry in entries {
                let entry = entry.unwrap();
                assert!(entry.file_type().unwrap().is_file());
                files.insert(entry.path(), std::fs::read(entry.path()).unwrap());
            }
        }
    }
    files
}

#[tokio::test]
async fn delete_recovery_operator_finishes_only_selected_historical_markers() {
    let bucket = "scoped-marker-heal-lab";
    let object = "object";
    let (dirs, store) = crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks_with_count(6).await;
    store.background_cancel_token().expect("fixture background token").cancel();
    tokio::task::yield_now().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    store
        .make_bucket(
            bucket,
            &MakeBucketOptions {
                versioning_enabled: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.unwrap();
    let set = &store.pools[0].disk_set[0];
    let disks: Vec<_> = set.disk_inventory().await.into_iter().map(Option::unwrap).collect();
    let roots: Vec<_> = dirs.iter().map(|dir| dir.path().join(bucket).join(object)).collect();
    let mut group_ids = Vec::new();
    let mut markers = Vec::new();
    let mut payloads = Vec::new();
    for index in 0..9_u8 {
        let payload = vec![index; 8192];
        let version = put(&store, bucket, &payload, true).await.unwrap();
        payloads.push((version, payload));
        set.disks.write().await[0] = None;
        let marker = store
            .delete_object(
                bucket,
                object,
                ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .version_id
            .unwrap();
        set.disks.write().await[0] = Some(disks[0].clone());
        let record = std::fs::read_dir(&roots[1])
            .unwrap()
            .filter_map(|entry| {
                let bytes = std::fs::read(entry.unwrap().path().join("delete-prepared")).ok()?;
                let journal: DeleteRecoveryJournal = serde_json::from_slice(&bytes).unwrap();
                journal
                    .requests
                    .iter()
                    .any(|request| request.version_id == Some(marker))
                    .then_some(journal)
            })
            .next()
            .unwrap();
        // Keep committed receipts as historical witnesses and settle every
        // live copy explicitly, independently of foreground delete cleanup.
        for disk in &disks[1..] {
            let copy = disk.inspect_delete_transaction(bucket, object, record.transaction).await.unwrap();
            let state = match copy.state {
                DeleteRecoveryState::QuorumCommitted => disk
                    .settle_delete_transaction(
                        bucket,
                        object,
                        record.transaction,
                        copy.fingerprint,
                        DeleteRecoveryAction::FinishCommit,
                    )
                    .await
                    .unwrap()
                    .state,
                state => state,
            };
            assert_eq!(state, DeleteRecoveryState::CommitFinished);
        }
        group_ids.push(record.transaction);
        markers.push(marker);
    }
    let newest_body = vec![0x94; 262_144];
    let newest = put(&store, bucket, &newest_body, true).await.unwrap();
    // In six unrelated groups, only two of the five receipts still have the marker in live metadata.
    let blocked: HashSet<_> = markers[3..].iter().copied().collect();
    for root in &roots[1..4] {
        let path = root.join(STORAGE_FORMAT_FILE);
        let mut meta = FileMeta::load(&std::fs::read(&path).unwrap()).unwrap();
        meta.versions
            .retain(|version| !version.header.version_id.is_some_and(|id| blocked.contains(&id)));
        std::fs::write(path, meta.marshal_msg().unwrap()).unwrap();
    }
    let before = lab_metadata(&roots);
    let siblings_before = lab_journal_files(&roots, &group_ids[2..]);
    let all_before = lab_journal_files(&roots, &group_ids);
    assert!(!siblings_before.is_empty());
    let selected = [group_ids[0], group_ids[1]];
    let request = |ids: &[Uuid], dry_run, expected_fingerprint| crate::store::HistoricalMarkerHealRequest {
        bucket: bucket.into(),
        object: object.into(),
        pool: 0,
        set: 0,
        incarnation,
        transaction_ids: ids.to_vec(),
        dry_run,
        expected_fingerprint,
    };
    let blocked = store
        .heal_historical_marker_transactions(request(&[group_ids[0], group_ids[3]], true, None))
        .await
        .unwrap();
    assert!(blocked.fingerprint.is_none());
    assert!(
        blocked
            .transactions
            .iter()
            .any(|row| row.state == "historical_marker_unproven"),
        "unexpected preflight states: {:?}",
        blocked.transactions
    );
    assert!(
        store
            .heal_historical_marker_transactions(request(&selected, false, Some("0".repeat(64))))
            .await
            .is_err()
    );
    let mut stale = request(&selected, true, None);
    stale.incarnation = Uuid::new_v4();
    assert!(store.heal_historical_marker_transactions(stale).await.is_err());
    let preview = store
        .heal_historical_marker_transactions(request(&selected, true, None))
        .await
        .unwrap();
    assert!(preview.transactions.iter().all(|row| row.state == "ready"));
    let fingerprint = preview.fingerprint.expect("both selected transactions passed preflight");
    assert_eq!(lab_metadata(&roots), before);
    assert_eq!(lab_journal_files(&roots, &group_ids), all_before);

    let apply = store
        .heal_historical_marker_transactions(request(&selected, false, Some(fingerprint.clone())))
        .await
        .unwrap();
    assert!(apply.transactions.iter().all(|row| row.state == "finished"));
    assert!(
        store
            .heal_historical_marker_transactions(request(&selected, false, Some(fingerprint)))
            .await
            .is_err()
    );
    let after = lab_metadata(&roots);
    for marker in &markers[..2] {
        for disk in &disks {
            let found = disk
                .read_version("", bucket, object, &marker.to_string(), &ReadOptions::default())
                .await
                .unwrap();
            assert!(found.deleted);
        }
    }
    for (index, record) in selected.into_iter().enumerate() {
        for disk in &disks {
            let copy = disk.inspect_delete_transaction(bucket, object, record).await.unwrap();
            assert_eq!(copy.state, DeleteRecoveryState::CommitFinished, "selected group {index}");
        }
    }
    assert_eq!(lab_journal_files(&roots, &group_ids[2..]), siblings_before);
    assert_eq!(&after[1..], &before[1..]);
    let mut restored = after[0].clone();
    assert_eq!(restored.versions.first().unwrap().header.version_id, Some(newest));
    restored
        .versions
        .retain(|version| !version.header.version_id.is_some_and(|id| markers[..2].contains(&id)));
    assert_eq!(restored, before[0]);
    assert_eq!(body(&store, bucket, None).await, newest_body);
    for (version, payload) in payloads {
        assert_eq!(body(&store, bucket, Some(version)).await, payload);
    }
    let finished = lab_journal_files(&roots, &group_ids);
    let repeat = store
        .heal_historical_marker_transactions(request(&selected, true, None))
        .await
        .unwrap();
    assert!(repeat.transactions.iter().all(|row| row.state == "finished"));
    store
        .heal_historical_marker_transactions(request(&selected, false, repeat.fingerprint))
        .await
        .unwrap();
    assert_eq!(lab_metadata(&roots), after);
    assert_eq!(lab_journal_files(&roots, &group_ids), finished);

    // A third historical marker still needs adoption on disk 0.
    let remaining = [group_ids[2]];
    let preview = store
        .heal_historical_marker_transactions(request(&remaining, true, None))
        .await
        .unwrap();
    assert_eq!(preview.transactions[0].state, "ready");
    let fingerprint = preview.fingerprint.unwrap();

    let sibling = Uuid::new_v4();
    disks[0]
        .delete_version_recoverable(
            bucket,
            object,
            FileInfo {
                name: object.into(),
                version_id: Some(Uuid::new_v4()),
                mod_time: Some(time::OffsetDateTime::now_utc()),
                deleted: true,
                mark_deleted: true,
                ..Default::default()
            },
            false,
            DeleteOptions {
                old_data_dir: Some(sibling),
                delete_recovery_bucket_incarnation: Some(incarnation),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    group_ids.push(sibling);
    for state in [DeleteRecoveryState::NewPrepared, DeleteRecoveryState::QuorumCommitted] {
        let copy = disks[0].inspect_delete_transaction(bucket, object, sibling).await.unwrap();
        assert_eq!(copy.state, state);
        let before = lab_metadata(&roots);
        let journals = lab_journal_files(&roots, &group_ids);
        let blocked = store
            .heal_historical_marker_transactions(request(&remaining, true, None))
            .await
            .unwrap();
        assert_eq!(blocked.transactions[0].state, "conflicting_sibling_history");
        assert!(blocked.fingerprint.is_none());
        assert!(matches!(
            store
                .heal_historical_marker_transactions(request(&remaining, false, Some(fingerprint.clone())))
                .await,
            Err(crate::error::StorageError::PreconditionFailed)
        ));
        assert_eq!(lab_metadata(&roots), before);
        assert_eq!(lab_journal_files(&roots, &group_ids), journals);

        if state == DeleteRecoveryState::NewPrepared {
            publish(&disks[0], bucket, sibling).await;
        }
    }
}
