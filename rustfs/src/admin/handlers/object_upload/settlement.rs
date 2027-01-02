// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A publication's pending effects live in the same conditional record as
//! its frozen plan and result. Only the original upload claim may advance
//! them. Recovery never holds credentials or executes another S3 mutation.

use super::*;
use crate::shared_types::offset_date_time_to_timestamp;
use crate::storage::options::response_user_metadata_value;
use rustfs_notify::{EventArgs, EventArgsBuilder, NotifyObjectInfo};
use rustfs_s3_types::EventName;
use rustfs_scanner::SegmentInvalidationProducerIdentity;

#[derive(Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(super) enum Effects {
    #[default]
    Reconcile,
    Notify,
    Settled,
}

impl Effects {
    pub(super) fn done(self) -> bool {
        self == Self::Settled
    }
}

impl Session {
    /// Rebuild only the public creation event from the confirmed result. A
    /// lookup by name could already refer to a replacement or a delete marker.
    fn creation_event(&self) -> S3Result<EventArgs> {
        let publication = self.publication.as_ref().ok_or_else(unavailable)?;
        let result = publication.result.as_ref().ok_or_else(unavailable)?;
        let file = &self.plan.file;
        if self.state != State::Completed
            || publication.id.is_nil()
            || result["object"].as_str() != Some(file.object.as_str())
            || result["sizeBytes"].as_str() != Some(file.size_bytes.as_str())
            || !result["revision"].as_str().is_some_and(protocol::valid_digest)
        {
            return Err(unavailable());
        }
        let version_id = match result.get("versionId") {
            None => None,
            Some(Value::String(id))
                if id == "null" || Uuid::try_parse(id).is_ok_and(|version| !version.is_nil() && version.to_string() == *id) =>
            {
                Some(id.clone())
            }
            _ => return Err(unavailable()),
        };
        let modified = result["lastModified"]
            .as_str()
            .and_then(|value| OffsetDateTime::parse(value, &Rfc3339).ok())
            .and_then(offset_date_time_to_timestamp)
            .ok_or_else(unavailable)?;
        let object = NotifyObjectInfo {
            bucket: self.plan.bucket.clone(),
            name: file.object.clone(),
            size: i64::try_from(self.plan.size).map_err(|_| unavailable())?,
            etag: result
                .get("contentEtag")
                .and_then(Value::as_str)
                .map(|value| value.trim_matches('"').to_owned()),
            content_type: file.content_type.clone(),
            user_defined: file
                .metadata
                .iter()
                .map(|(key, value)| (format!("x-amz-meta-{key}"), response_user_metadata_value(value.clone())))
                .collect(),
            version_id,
            mod_time: Some(modified),
            ..Default::default()
        };
        let event = if self.plan.multipart() {
            EventName::ObjectCreatedCompleteMultipartUpload
        } else {
            EventName::ObjectCreatedPut
        };
        Ok(EventArgsBuilder::new(event, &self.plan.bucket, object)
            .bucket_incarnation_id(Some(self.incarnation))
            .resp_element("x-amz-request-id", publication.id.to_string())
            .build())
    }
}

async fn dispatch_creation(args: EventArgs) -> bool {
    // The sweeper starts before IAM and notifier bootstrap. The initial
    // module switch is false even when persisted targets are enabled.
    let Some(system) = rustfs_notify::notification_system() else {
        return false;
    };
    if !crate::server::is_event_notifier_reconciled() || !system.runtime_lifecycle_is_converged() {
        return false;
    }
    if !crate::module_switches::is_notify_module_enabled() && !system.has_live_listeners() {
        return true;
    }
    // Await handoff to the native notification pipeline before checkpointing.
    // A crash between handoff and the receipt CAS can redeliver the same
    // request ID. Downstream targets can use it to deduplicate deliveries.
    let Some(app) = crate::admin::runtime_sources::current_app_context() else {
        return false;
    };
    app.notify().notify(args).await;
    true
}

impl Claim {
    pub(super) async fn settle_effects(&mut self) -> S3Result<bool> {
        self.settle_effects_with(dispatch_creation).await
    }

    async fn checkpoint_effects(&mut self, effects: Effects) -> S3Result<()> {
        self.session_mut()?.publication.as_mut().ok_or_else(unavailable)?.effects = effects;
        self.save().await
    }

    async fn settle_effects_with<F, Fut>(&mut self, dispatch: F) -> S3Result<bool>
    where
        F: FnOnce(EventArgs) -> Fut,
        Fut: std::future::Future<Output = bool>,
    {
        self.held()?;
        let row = self.session()?;
        let effects = row.publication.as_ref().ok_or_else(unavailable)?.effects;
        if effects.done() {
            return Ok(true);
        }
        let event = row.creation_event()?;
        // Never send the old bucket's event to a new owner of the same
        // name. A missing incarnation or a transient lookup failure is not
        // proof that the original bucket is gone.
        match self.store.find_live_bucket_incarnation_id_from_disk(&row.plan.bucket).await {
            Ok(Some(current)) if current == row.incarnation => {}
            Ok(Some(_)) | Err(StorageError::BucketNotFound(_)) => {
                self.checkpoint_effects(Effects::Settled).await?;
                return Ok(true);
            }
            Ok(None) | Err(_) => return Ok(false),
        }
        self.held()?;
        if effects == Effects::Reconcile {
            // Storage owns the durable quota reservation and committed the
            // replication generation with the object. Never add a second
            // in-memory usage delta or schedule an unqualified copy of the
            // current key. The scanner reconciles usage, lifecycle and pending
            // replication against the generations actually still present.
            let producer = if row.plan.multipart() {
                SegmentInvalidationProducerIdentity::CompleteMultipartUpload
            } else {
                SegmentInvalidationProducerIdentity::PutObject
            };
            rustfs_scanner::record_dirty_usage_object_from_producer(&row.plan.bucket, &row.plan.file.object, producer);
            self.checkpoint_effects(Effects::Notify).await?;
        }
        self.held()?;
        if !dispatch(event).await {
            return Ok(false);
        }
        self.checkpoint_effects(Effects::Settled).await?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::super::receipt::{Part, Publication};
    use super::super::tests::open;
    use super::*;
    use rustfs_notify::{Event, NotificationSystem};

    fn complete(mut row: Session) -> Session {
        for number in 1..=row.plan.part_count {
            row.parts.insert(
                number,
                Part {
                    number,
                    size: row.plan.bytes(number).unwrap(),
                    sha256: "b".repeat(64),
                    stage: Uuid::new_v4(),
                    native_etag: row.plan.multipart().then(|| "stored-part".to_owned()),
                },
            );
        }
        row.publication = Some(Publication {
            request: Complete {
                etag: row.etag(),
                request_id: Uuid::new_v4().to_string(),
                sha256: None,
            },
            id: Uuid::new_v4(),
            parts_revision: row.parts_revision,
            manifest_digest: row.manifest_digest().unwrap(),
            result: Some(json!({
                "object":row.plan.file.object, "sizeBytes":row.plan.file.size_bytes,
                "revision":"a".repeat(64), "lastModified":"2026-12-29T08:00:00Z",
                "versionId":Uuid::new_v4(), "contentEtag":"\"original\"",
            })),
            staging_released: false,
            effects: Effects::Reconcile,
        });
        row.state = State::Completed;
        row.validate(row.key).unwrap();
        row
    }

    #[test]
    fn object_upload_creation_event_uses_only_the_original_confirmed_attempt() {
        for size in [0, 1, 8 * 1024 * 1024 + 1] {
            let row = complete(open(size));
            let mut restored: Session = serde_json::from_slice(&serde_json::to_vec(&row).unwrap()).unwrap();
            let proof = row.publication.as_ref().unwrap();
            let args = restored.creation_event().unwrap();
            assert_eq!(args.bucket_incarnation_id, Some(row.incarnation));
            assert_eq!(args.object.name, row.plan.file.object);
            assert_eq!(args.object.size, size as i64);
            assert_eq!(args.object.user_defined.len(), 1);
            assert_eq!(args.object.user_defined["x-amz-meta-author"], "studio");
            assert!(args.req_params.is_empty());
            let event = Event::new(args);
            assert_eq!(
                event.event_name,
                if size > 1 {
                    EventName::ObjectCreatedCompleteMultipartUpload
                } else {
                    EventName::ObjectCreatedPut
                }
            );
            assert_eq!(event.response_elements["x-amz-request-id"], proof.id.to_string());
            assert_eq!(
                event.s3.object.version_id.as_deref(),
                proof.result.as_ref().unwrap()["versionId"].as_str()
            );
            assert_eq!(event.s3.object.e_tag.as_deref(), Some("original"));
            assert!(!serde_json::to_string(&event).unwrap().contains("not-a-public-token"));
            restored.publication.as_mut().unwrap().result.as_mut().unwrap()["object"] = json!("replacement");
            assert!(restored.creation_event().is_err());
            restored.publication.as_mut().unwrap().result = None;
            restored.state = State::Reconciling;
            assert!(restored.creation_event().is_err());
        }
    }

    #[test]
    #[serial_test::serial]
    fn object_upload_settlement_reacquires_pending_work_and_skips_acknowledged_delivery() {
        use crate::admin::storage_api::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        crate::app::gating_test_env::run_large_stack_test("upload-event-recovery", || async {
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            store.make_bucket("photos", &MakeBucketOptions::default()).await.unwrap();
            let mut row = open(0);
            row.key.deployment = store.id;
            row.incarnation = store.bucket_incarnation_id("photos").await.unwrap();
            let key = row.key;
            let row = complete(row);
            let id = row.publication.as_ref().unwrap().id;
            let mut initial = Some(row);
            let system = Arc::new(NotificationSystem::new(Default::default()));
            // There is deliberately no current object to consult. A new owner
            // of the claim has only the stored result after each interruption.
            for attempt in 0..3 {
                let current = store.clone();
                let sink = system.clone();
                let initial = initial.take();
                with_config_object_write_lock(store.clone(), key.lock(), move |guard| async move {
                    let mut claim = Claim::acquire(current, guard, key).await.unwrap();
                    if let Some(row) = initial {
                        claim.row = Some(row);
                        claim.save().await.unwrap();
                    } else {
                        let effects = claim.session().unwrap().publication.as_ref().unwrap().effects;
                        assert!(if attempt == 1 {
                            effects == Effects::Notify
                        } else {
                            effects.done()
                        });
                    }
                    let done = claim
                        .settle_effects_with(|args| async move {
                            assert_eq!(args.resp_elements["x-amz-request-id"], id.to_string());
                            match attempt {
                                0 => false,
                                1 => {
                                    sink.send_event(Arc::new(Event::new(args))).await;
                                    true
                                }
                                _ => panic!("an acknowledged publication must not be redelivered"),
                            }
                        })
                        .await
                        .unwrap();
                    assert_eq!(done, attempt != 0);
                    if attempt == 2 {
                        claim.settle().await.unwrap();
                        assert!(!claim.session().unwrap().settlement_pending());
                    }
                })
                .await
                .unwrap();
            }
            let batch = system.recent_live_events_since(0, 16, false, None).await;
            assert_eq!(batch.events.len(), 1);
            assert_eq!(batch.events[0].response_elements["x-amz-request-id"], id.to_string());
            assert_eq!(batch.events[0].s3.object.e_tag.as_deref(), Some("original"));
            let (saved, _) = key.read(&store).await.unwrap().unwrap();
            assert!(!saved.settlement_pending());

            // A new owner of the bucket name must not receive an event from
            // an older bucket generation, even when only delivery was pending.
            let mut old = open(0);
            old.key.deployment = store.id;
            let mut old = complete(old);
            old.publication.as_mut().unwrap().effects = Effects::Notify;
            with_config_object_write_lock(store.clone(), old.key.lock(), move |guard| async move {
                let mut claim = Claim::acquire(store, guard, old.key).await.unwrap();
                claim.row = Some(old);
                claim.save().await.unwrap();
                assert!(
                    claim
                        .settle_effects_with(|_| async { panic!("bucket was replaced") })
                        .await
                        .unwrap()
                );
                assert!(claim.session().unwrap().publication.as_ref().unwrap().effects.done());
            })
            .await
            .unwrap();
        });
    }
}
