// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::operation::test_support::TestRequest;
use crate::storage::storage_api::ecstore_bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
use proptest::prelude::*;

fn tag() -> String {
    format!("\"{}\"", "a".repeat(64))
}

#[test]
fn reconcile_bodies_do_not_accept_operator_actions_or_remote_selector_overrides() {
    let transaction = json!({"etag":tag(),"validateOnly":true,"observationReceipt":"sealed"});
    let state = json!({"etag":tag(),"validateOnly":true,"planId":"sealed"});
    let tx: TransactionRequest = serde_json::from_value(transaction.clone()).unwrap();
    let legacy: StateRequest = serde_json::from_value(state.clone()).unwrap();
    Input::Transaction(Uuid::new_v4(), tx).parameters().unwrap();
    Input::State(legacy).parameters().unwrap();
    assert!(serde_json::from_value::<StateRequest>(transaction.clone()).is_err());
    assert!(serde_json::from_value::<TransactionRequest>(state.clone()).is_err());
    for extra in [
        json!({"action":"delete_candidate"}),
        json!({"remoteVersionId":"other"}),
        json!({"object":"different"}),
        json!({"confirm":true}),
        json!({"requestId":null}),
        json!({"validateOnly":null}),
    ] {
        let mut tx = transaction.clone();
        let mut legacy = state.clone();
        for item in [&mut tx, &mut legacy] {
            item.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        }
        assert!(serde_json::from_value::<TransactionRequest>(tx).is_err());
        assert!(serde_json::from_value::<StateRequest>(legacy).is_err());
    }
    assert!(serde_json::from_str::<StateRequest>(r#"{"etag":"a","validateOnly":true,"validateOnly":false}"#).is_err());
    assert!(serde_json::from_str::<StateRequest>(r#"{"etag":"a","validateOnly":true,"planId":null}"#).is_err());
}

#[test]
fn exact_observations_expire_and_cannot_be_rebound() {
    let now = OffsetDateTime::now_utc().unix_timestamp();
    check_observation("first", "first", now + 60).unwrap();
    assert!(check_observation("first", "another", now + 60).is_err());
    assert!(check_observation("first", "first", now).is_err());
    assert!(check_observation("first", "first", now - 1).is_err());
}

#[test]
fn readiness_preview_does_not_mint_a_plan_or_persist_operator_evidence() {
    let target = Target::State;
    let key = Key::new(Uuid::new_v4(), [1; 32], Uuid::new_v4(), target);
    let receipt = Receipt::new(key, [2; 32], target);
    let input = Input::State(StateRequest {
        etag: tag(),
        validate_only: true,
        plan_id: None,
        request_id: None,
    });
    for (ready, expected) in [(false, "FLEET_NOT_READY"), (true, "SELECTION_REQUIRED")] {
        let result = Plan::Readiness(ready).preview(&input).unwrap();
        let op = receipt.render(Some(result)).unwrap();
        assert_eq!(op["done"], true);
        assert_eq!(op["metadata"]["target"], "transitionState");
        assert_eq!(op["response"], json!({"state":expected}));
        assert!(
            op["name"]
                .as_str()
                .unwrap()
                .starts_with("operations/validate-transition-state-")
        );
    }
    assert!(receipt.outcome.is_none());
    let running = receipt.render(None).unwrap();
    assert_eq!(running["done"], false);
    assert!(running.get("response").is_none());
}

#[tokio::test]
async fn request_receipts_survive_readback_and_keep_operation_indexes_disjoint() {
    let (_dirs, store) = isolated_store_over_temp_disks().await;
    let owner = [2; 32];
    let id = Uuid::new_v4();
    let target = Target::Transaction(Uuid::new_v4());
    let key = Key::new(store.id, owner, id, target);
    let mut row = Receipt::new(key, [3; 32], target);
    let commit = store.clone();
    with_config_object_write_lock(store.clone(), key.lock(), move |guard| async move {
        let revision = row.save(&commit, &guard, None).await?;
        row.finish(&commit, &guard, revision, Outcome::CommitUnconfirmed).await
    })
    .await
    .unwrap()
    .unwrap();
    let (saved, _) = key.read(&store).await.unwrap().unwrap();
    let operation = saved.render(None).unwrap();
    assert!(operation.get("response").is_none());
    assert_eq!(operation["error"]["code"], 2);
    assert_eq!(operation["metadata"]["state"], "UNKNOWN");
    assert_eq!(operation["metadata"]["target"], target.name());
    assert_eq!(operation["name"], format!("operations/reconcile-transition-transaction-{id}"));
    let recovery = Target::Recovery([9; 32]);
    let retry_key = Key::new(store.id, owner, id, recovery);
    assert!(retry_key.read(&store).await.unwrap().is_none());
    let mut retry = Receipt::new(retry_key, [3; 32], recovery);
    let commit = store.clone();
    with_config_object_write_lock(store.clone(), retry_key.lock(), move |guard| async move {
        let revision = retry.save(&commit, &guard, None).await?;
        retry.finish(&commit, &guard, revision, Outcome::RetryRequested).await
    })
    .await
    .unwrap()
    .unwrap();
    let (mut retry, _) = retry_key.read(&store).await.unwrap().unwrap();
    assert!(matches!(retry.outcome, Some(Outcome::RetryRequested)));
    retry.outcome = Some(Outcome::Migrated);
    assert!(retry.render(None).is_err());
    retry.outcome = Some(Outcome::StateChanged);
    let failure = retry.render(None).unwrap();
    assert!(failure.get("response").is_none());
    assert_eq!(failure["error"]["code"], 10);
    retry.outcome = Some(Outcome::RetryRequested);
    let success = retry.render(None).unwrap();
    assert!(success.get("error").is_none());
    assert_eq!(success["response"]["state"], "RETRY_REQUESTED");
    assert_eq!(success["name"], format!("operations/retry-transition-recovery-{id}"));
    assert!(Key::new(store.id, [1; 32], id, target).read(&store).await.unwrap().is_none());
    assert!(
        Key::new(store.id, owner, id, Target::State)
            .read(&store)
            .await
            .unwrap()
            .is_none()
    );
    let (ids, _) = transaction::list_ids(store.clone(), &owner, None, None).await.unwrap();
    assert_eq!(ids, vec![id]);
    let (others, _) = state::list_ids(store, &owner, None, None).await.unwrap();
    assert!(others.is_empty());
}

#[tokio::test]
async fn neither_reconciliation_decodes_evidence_before_proving_authority() {
    let unsigned = || TestRequest::new(Method::POST, "/rustfs/admin/v5/transitionState:reconcile").build();
    let state_error = ReconcileTransitionStateV5Handler
        .call(unsigned(), Params::new())
        .await
        .unwrap_err();
    let tx_error = ReconcileTransitionTransactionV5Handler
        .call(unsigned(), Params::new())
        .await
        .unwrap_err();
    assert_eq!(state_error.code(), &S3ErrorCode::InvalidRequest);
    assert_eq!(state_error.code(), tx_error.code());
}

proptest! {
    #[test]
    fn exact_generation_and_receipt_decoders_reject_malformed_data(
        raw in ".{0,64}", bytes in prop::collection::vec(any::<u8>(),0..96)
    ) {
        let input=Input::State(StateRequest{etag:raw,validate_only:true,plan_id:None,request_id:None});
        prop_assert!(input.parameters().is_err());
        prop_assert!(serde_json::from_slice::<Receipt>(&bytes).is_err());
    }
}
