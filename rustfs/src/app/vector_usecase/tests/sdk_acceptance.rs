// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

mod authorization;
mod boundaries;
pub(super) mod encryption;
mod pagination;

use super::compat_harness::{SdkServer, cleanup_iam, restore_permissions};
use super::{Fixture, run_large_stack_test};
use aws_sdk_s3vectors::{
    error::ProvideErrorMetadata,
    types::{DataType, DistanceMetric, IndexMode, MetadataConfiguration, PutInputVector, VectorData},
};
use aws_smithy_types::Document;
use futures_util::FutureExt;
use serde_json::json;
use sha2::{Digest as _, Sha256};
use std::{
    collections::{BTreeSet, HashMap},
    panic::AssertUnwindSafe,
    sync::Arc,
};
use uuid::Uuid;

fn metadata(group: &str) -> Document {
    Document::Object(HashMap::from([
        ("group".into(), Document::String(group.into())),
        ("private".into(), Document::String("retained".into())),
    ]))
}

fn vector(key: &str, data: [f32; 2], group: &str) -> PutInputVector {
    PutInputVector::builder()
        .key(key)
        .data(VectorData::Float32(data.to_vec()))
        .metadata(metadata(group))
        .build()
        .unwrap()
}

macro_rules! assert_sdk_error {
    ($result:expr, $code:literal, $status:literal) => {{
        let error = $result.unwrap_err();
        assert_eq!(error.as_service_error().expect("service error response").code(), Some($code));
        assert_eq!(error.raw_response().expect("real HTTP response").status().as_u16(), $status);
    }};
}

#[test]
#[serial_test::serial]
fn vector_aws_sdk_listener_recovers_after_app_install() {
    run_large_stack_test("vector-aws-sdk-listener-readiness", || async {
        let fixture = Fixture::new().await;
        let (server, server_ctx) = SdkServer::start_uninstalled(&fixture).await;
        let client = &server.client;
        let bucket = format!("sdk-ready-{}", Uuid::new_v4().simple());
        let result = AssertUnwindSafe(async {
            assert!(server_ctx.installed_app_context().is_none());
            assert_sdk_error!(
                client.create_vector_bucket().vector_bucket_name(&bucket).send().await,
                "ServiceUnavailableException",
                503
            );
            assert!(server_ctx.installed_app_context().is_none());
            assert!(fixture.app.iam().is_ready());
            assert!(server_ctx.install(fixture.app.clone()));
            assert!(Arc::ptr_eq(&server_ctx.installed_app_context().unwrap(), &fixture.app));

            let created = client
                .create_vector_bucket()
                .vector_bucket_name(&bucket)
                .send()
                .await
                .unwrap();
            let arn = format!("arn:aws:s3vectors:{}::bucket/{bucket}", fixture.service.region);
            assert_eq!(created.vector_bucket_arn(), Some(arn.as_str()));
            let read = client.get_vector_bucket().vector_bucket_name(&bucket).send().await.unwrap();
            assert_eq!(read.vector_bucket().unwrap().vector_bucket_name(), bucket);
            client
                .delete_vector_bucket()
                .vector_bucket_name(&bucket)
                .send()
                .await
                .unwrap();

            let observations = server.observations.lock().unwrap();
            let received = observations
                .iter()
                .map(|request| (request.method.clone(), request.uri.path(), request.status.as_u16()))
                .collect::<Vec<_>>();
            assert_eq!(
                received,
                vec![
                    (http::Method::POST, "/CreateVectorBucket", 503),
                    (http::Method::POST, "/CreateVectorBucket", 200),
                    (http::Method::POST, "/GetVectorBucket", 200),
                    (http::Method::POST, "/DeleteVectorBucket", 200),
                ]
            );
        })
        .catch_unwind()
        .await;
        server.finish().await;
        cleanup_iam(&fixture).await;
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    });
}

#[test]
#[serial_test::serial]
fn vector_aws_sdk_business_operations_use_real_iam_and_storage() {
    run_large_stack_test("vector-aws-sdk-business", || async {
        let fixture = Fixture::new().await;
        let server = SdkServer::new(&fixture).await;
        let client = &server.client;
        let bucket = format!("sdk-{}", Uuid::new_v4().simple());
        let expected_arn = format!("arn:aws:s3vectors:{}::bucket/{bucket}", fixture.service.region);
        let result = AssertUnwindSafe(async {
            let created = client
                .create_vector_bucket()
                .vector_bucket_name(&bucket)
                .tags("seed", "bucket")
                .send()
                .await
                .unwrap();
            assert_eq!(created.vector_bucket_arn().unwrap(), expected_arn);
            let bucket_arn = created.vector_bucket_arn().unwrap();
            let read = client.get_vector_bucket().vector_bucket_arn(bucket_arn).send().await.unwrap();
            let found = read.vector_bucket().unwrap();
            assert_eq!(found.vector_bucket_name(), bucket);
            assert_eq!(found.vector_bucket_arn(), expected_arn);
            assert!(found.creation_time().secs() > 0);
            assert!(found.encryption_configuration().is_none());
            assert_eq!(found.default_index_mode(), Some(&IndexMode::Enhanced));
            let listed = client
                .list_vector_buckets()
                .prefix(&bucket)
                .max_results(500)
                .send()
                .await
                .unwrap();
            assert_eq!(listed.vector_buckets().len(), 1);
            assert_eq!(listed.vector_buckets()[0].vector_bucket_arn(), expected_arn);
            assert!(listed.next_token().is_none());
            client
                .put_vector_bucket_default_index_mode()
                .vector_bucket_name(&bucket)
                .default_index_mode(IndexMode::Enhanced)
                .send()
                .await
                .unwrap();
            let read = client.get_vector_bucket().vector_bucket_name(&bucket).send().await.unwrap();
            assert_eq!(read.vector_bucket().unwrap().default_index_mode(), Some(&IndexMode::Enhanced));

            client
                .tag_resource()
                .resource_arn(bucket_arn)
                .tags("remove-one", "one")
                .tags("remove-two", "two")
                .send()
                .await
                .unwrap();
            let tags = client.list_tags_for_resource().resource_arn(bucket_arn).send().await.unwrap();
            assert_eq!(tags.tags().len(), 3);
            assert_eq!(tags.tags()["remove-two"], "two");
            client
                .untag_resource()
                .resource_arn(bucket_arn)
                .tag_keys("remove-one")
                .tag_keys("remove-two")
                .send()
                .await
                .unwrap();
            let tags = client.list_tags_for_resource().resource_arn(bucket_arn).send().await.unwrap();
            assert_eq!(tags.tags(), &HashMap::from([("seed".to_owned(), "bucket".to_owned())]));

            let policy = json!({"Version":"2012-10-17", "Statement":[{
                "Effect":"Deny", "Principal":"*", "Action":"s3vectors:GetVectorBucket", "Resource":bucket_arn
            }]})
            .to_string();
            assert_sdk_error!(
                client.get_vector_bucket_policy().vector_bucket_name(&bucket).send().await,
                "NotFoundException",
                404
            );
            client
                .put_vector_bucket_policy()
                .vector_bucket_name(&bucket)
                .policy(&policy)
                .send()
                .await
                .unwrap();
            let stored = client
                .get_vector_bucket_policy()
                .vector_bucket_arn(bucket_arn)
                .send()
                .await
                .unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(stored.policy().unwrap()).unwrap(),
                serde_json::from_str::<serde_json::Value>(&policy).unwrap()
            );
            assert_sdk_error!(
                client.get_vector_bucket().vector_bucket_name(&bucket).send().await,
                "AccessDeniedException",
                403
            );
            client
                .delete_vector_bucket_policy()
                .vector_bucket_name(&bucket)
                .send()
                .await
                .unwrap();
            assert_sdk_error!(
                client.get_vector_bucket_policy().vector_bucket_name(&bucket).send().await,
                "NotFoundException",
                404
            );
            client.get_vector_bucket().vector_bucket_name(&bucket).send().await.unwrap();

            let created = client
                .create_index()
                .vector_bucket_arn(bucket_arn)
                .index_name("sdk.index")
                .data_type(DataType::Float32)
                .dimension(2)
                .distance_metric(DistanceMetric::Euclidean)
                .metadata_configuration(
                    MetadataConfiguration::builder()
                        .non_filterable_metadata_keys("private")
                        .build(),
                )
                .tags("seed", "index")
                .send()
                .await
                .unwrap();
            let index_arn = created.index_arn().unwrap();
            assert_eq!(index_arn, format!("{bucket_arn}/index/sdk.index"));
            let read = client.get_index().index_arn(index_arn).send().await.unwrap();
            let found = read.index().unwrap();
            assert_eq!(found.vector_bucket_name(), bucket);
            assert_eq!(found.index_name(), "sdk.index");
            assert_eq!(found.index_arn(), index_arn);
            assert_eq!(found.data_type(), &DataType::Float32);
            assert_eq!(found.dimension(), 2);
            assert_eq!(found.distance_metric(), &DistanceMetric::Euclidean);
            assert_eq!(found.index_mode(), Some(&IndexMode::Enhanced));
            assert!(found.encryption_configuration().is_none());
            assert_eq!(found.metadata_configuration().unwrap().non_filterable_metadata_keys(), &["private"]);
            let indexes = client
                .list_indexes()
                .vector_bucket_name(&bucket)
                .prefix("sdk.")
                .max_results(500)
                .send()
                .await
                .unwrap();
            assert_eq!(indexes.indexes().len(), 1);
            assert_eq!(indexes.indexes()[0].index_arn(), index_arn);
            assert!(indexes.next_token().is_none());
            client
                .update_index_mode()
                .index_arn(index_arn)
                .index_mode(IndexMode::Enhanced)
                .send()
                .await
                .unwrap();
            let read = client
                .get_index()
                .vector_bucket_name(&bucket)
                .index_name("sdk.index")
                .send()
                .await
                .unwrap();
            assert_eq!(read.index().unwrap().index_mode(), Some(&IndexMode::Enhanced));
            client
                .tag_resource()
                .resource_arn(index_arn)
                .tags("owner", "sdk")
                .send()
                .await
                .unwrap();
            let tags = client.list_tags_for_resource().resource_arn(index_arn).send().await.unwrap();
            assert_eq!(tags.tags()["owner"], "sdk");
            client
                .untag_resource()
                .resource_arn(index_arn)
                .tag_keys("owner")
                .send()
                .await
                .unwrap();
            let tags = client.list_tags_for_resource().resource_arn(index_arn).send().await.unwrap();
            assert_eq!(tags.tags(), &HashMap::from([("seed".to_owned(), "index".to_owned())]));

            client
                .put_vectors()
                .index_arn(index_arn)
                .vectors(vector("near", [0.0, 0.0], "excluded"))
                .vectors(vector("far", [3.0, 4.0], "included"))
                .send()
                .await
                .unwrap();
            let read = client
                .get_vectors()
                .index_arn(index_arn)
                .keys("near")
                .keys("far")
                .return_data(true)
                .return_metadata(true)
                .send()
                .await
                .unwrap();
            assert_eq!(read.vectors().len(), 2);
            let far = read.vectors().iter().find(|item| item.key() == "far").unwrap();
            assert_eq!(far.data().unwrap().as_float32().unwrap(), &[3.0, 4.0]);
            assert_eq!(far.metadata(), Some(&metadata("included")));
            let listed = client
                .list_vectors()
                .index_arn(index_arn)
                .max_results(500)
                .return_data(true)
                .return_metadata(true)
                .send()
                .await
                .unwrap();
            assert_eq!(
                listed.vectors().iter().map(|item| item.key()).collect::<BTreeSet<_>>(),
                BTreeSet::from(["near", "far"])
            );
            assert!(listed.next_token().is_none());
            let far = listed.vectors().iter().find(|item| item.key() == "far").unwrap();
            assert_eq!(far.data().unwrap().as_float32().unwrap(), &[3.0, 4.0]);
            assert_eq!(far.metadata(), Some(&metadata("included")));
            let query = client
                .query_vectors()
                .index_arn(index_arn)
                .query_vector(VectorData::Float32(vec![0.0, 0.0]))
                .top_k(1)
                .filter(Document::Object(HashMap::from([("group".into(), Document::String("included".into()))])))
                .return_distance(true)
                .return_metadata(true)
                .send()
                .await
                .unwrap();
            assert_eq!(query.vectors().len(), 1);
            assert_eq!(query.vectors()[0].key(), "far");
            assert!((query.vectors()[0].distance().unwrap() - 5.0).abs() < 1.0e-6);
            assert_eq!(query.vectors()[0].metadata(), Some(&metadata("included")));
            assert_eq!(query.distance_metric(), Some(&DistanceMetric::Euclidean));
            assert!(query.next_token().is_none());

            let bad_dim_err = client
                .query_vectors()
                .index_arn(index_arn)
                .query_vector(VectorData::Float32(vec![0.0, 0.0, 0.0]))
                .top_k(1)
                .send()
                .await
                .unwrap_err();
            let bad_dim_fields = match bad_dim_err.as_service_error().unwrap() {
                aws_sdk_s3vectors::operation::query_vectors::QueryVectorsError::ValidationException(ve) => ve.field_list(),
                other => panic!("expected ValidationException, got {other:?}"),
            };
            assert_eq!(bad_dim_fields[0].path(), "queryVector.float32");

            let bad_filter_err = client
                .query_vectors()
                .index_arn(index_arn)
                .query_vector(VectorData::Float32(vec![0.0, 0.0]))
                .top_k(1)
                .filter(Document::Object(HashMap::from([(
                    "private".into(),
                    Document::String("non-filterable".into()),
                )])))
                .send()
                .await
                .unwrap_err();
            let bad_filter_fields = match bad_filter_err.as_service_error().unwrap() {
                aws_sdk_s3vectors::operation::query_vectors::QueryVectorsError::ValidationException(ve) => ve.field_list(),
                other => panic!("expected ValidationException, got {other:?}"),
            };
            assert_eq!(bad_filter_fields[0].path(), "filter");

            let dup_key_err = client
                .put_vectors()
                .index_arn(index_arn)
                .vectors(vector("dup", [1.0, 2.0], "first"))
                .vectors(vector("dup", [3.0, 4.0], "second"))
                .send()
                .await
                .unwrap_err();
            let dup_key_fields = match dup_key_err.as_service_error().unwrap() {
                aws_sdk_s3vectors::operation::put_vectors::PutVectorsError::ValidationException(ve) => ve.field_list(),
                other => panic!("expected ValidationException, got {other:?}"),
            };
            assert_eq!(dup_key_fields[0].path(), "vectors[1].key");

            client.delete_vectors().index_arn(index_arn).keys("far").send().await.unwrap();
            let missing = client.get_vectors().index_arn(index_arn).keys("far").send().await.unwrap();
            assert!(missing.vectors().is_empty());
            let listed = client
                .list_vectors()
                .index_arn(index_arn)
                .max_results(500)
                .send()
                .await
                .unwrap();
            assert_eq!(listed.vectors().iter().map(|item| item.key()).collect::<Vec<_>>(), ["near"]);
            client
                .delete_vectors()
                .index_arn(index_arn)
                .keys("near")
                .send()
                .await
                .unwrap();
            assert!(
                client
                    .list_vectors()
                    .index_arn(index_arn)
                    .max_results(500)
                    .send()
                    .await
                    .unwrap()
                    .vectors()
                    .is_empty()
            );
            client.delete_index().index_arn(index_arn).send().await.unwrap();
            assert_sdk_error!(client.get_index().index_arn(index_arn).send().await, "NotFoundException", 404);
            assert!(
                client
                    .list_indexes()
                    .vector_bucket_name(&bucket)
                    .max_results(500)
                    .send()
                    .await
                    .unwrap()
                    .indexes()
                    .is_empty()
            );
            client
                .untag_resource()
                .resource_arn(bucket_arn)
                .tag_keys("seed")
                .send()
                .await
                .unwrap();
            assert!(
                client
                    .list_tags_for_resource()
                    .resource_arn(bucket_arn)
                    .send()
                    .await
                    .unwrap()
                    .tags()
                    .is_empty()
            );
            // Catalog deletion history is retained for the separate M4 GC acceptance.
            server.assert_success_routes(&[
                "CreateVectorBucket",
                "GetVectorBucket",
                "ListVectorBuckets",
                "PutVectorBucketDefaultIndexMode",
                "PutVectorBucketPolicy",
                "GetVectorBucketPolicy",
                "DeleteVectorBucketPolicy",
                "CreateIndex",
                "GetIndex",
                "ListIndexes",
                "UpdateIndexMode",
                "PutVectors",
                "GetVectors",
                "ListVectors",
                "QueryVectors",
                "DeleteVectors",
                "DeleteIndex",
            ]);
        })
        .catch_unwind()
        .await;
        server.finish().await;
        cleanup_iam(&fixture).await;
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    });
}

#[test]
#[serial_test::serial]
fn vector_aws_sdk_deletes_empty_bucket() {
    run_large_stack_test("vector-aws-sdk-delete-empty", || async {
        let fixture = Fixture::new().await;
        let server = SdkServer::new(&fixture).await;
        let client = &server.client;
        let bucket = format!("sdk-empty-{}", Uuid::new_v4().simple());
        let result = AssertUnwindSafe(async {
            let created = client
                .create_vector_bucket()
                .vector_bucket_name(&bucket)
                .send()
                .await
                .unwrap();
            let indexes = client
                .list_indexes()
                .vector_bucket_name(&bucket)
                .max_results(500)
                .send()
                .await
                .unwrap();
            assert!(indexes.indexes().is_empty());
            client
                .delete_vector_bucket()
                .vector_bucket_arn(created.vector_bucket_arn().unwrap())
                .send()
                .await
                .unwrap();
            assert_sdk_error!(
                client.get_vector_bucket().vector_bucket_name(&bucket).send().await,
                "NotFoundException",
                404
            );
            let listed = client
                .list_vector_buckets()
                .prefix(&bucket)
                .max_results(500)
                .send()
                .await
                .unwrap();
            assert!(listed.vector_buckets().is_empty());
            assert!(listed.next_token().is_none());
            assert!(server.observations.lock().unwrap().iter().any(|item| {
                item.method == http::Method::POST
                    && item.uri.path() == "/DeleteVectorBucket"
                    && item.status == http::StatusCode::OK
            }));
        })
        .catch_unwind()
        .await;
        server.finish().await;
        cleanup_iam(&fixture).await;
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    });
}

#[test]
#[serial_test::serial]
fn vector_aws_sdk_quota_refusal_preserves_current_vectors_and_catalog() {
    use crate::app::storage_api::test::{
        StorageObjectOptions,
        bucket::quota::{BucketQuota, checker::QuotaChecker},
        contract::{list::ListOperations as _, object::ObjectOperations as _},
        data_usage::quota_object_size,
        set_disk::initialize_quota_ledger_for_test,
    };
    use crate::app::vector_usecase::{RequestTarget, index_namespace};
    use crate::vector::protocol::Request;

    run_large_stack_test("vector-aws-sdk-quota", || async {
        let fixture = Fixture::new().await;
        let server = SdkServer::new(&fixture).await;
        let client = &server.client;
        let bucket = format!("sdk-quota-{}", Uuid::new_v4().simple());
        let metadata_sys = crate::app::storage_api::test::get_global_bucket_metadata_sys().unwrap();
        let mut quota_checker = QuotaChecker::new(metadata_sys);
        let mut quota_bucket = None;
        let result = AssertUnwindSafe(async {
            client
                .create_vector_bucket()
                .vector_bucket_name(&bucket)
                .send()
                .await
                .unwrap();
            let created = client
                .create_index()
                .vector_bucket_name(&bucket)
                .index_name("quota.index")
                .data_type(DataType::Float32)
                .dimension(2)
                .distance_metric(DistanceMetric::Euclidean)
                .send()
                .await
                .unwrap();
            let index_arn = created.index_arn().unwrap();
            client
                .put_vectors()
                .index_arn(index_arn)
                .vectors(vector("alpha", [1.0, 2.0], "original"))
                .vectors(vector("beta", [3.0, 4.0], "retained"))
                .send()
                .await
                .unwrap();

            let request = Request::GetVectors(serde_json::from_value(json!({"indexArn":index_arn,"keys":["alpha"]})).unwrap());
            let admitted = fixture.service.admit(fixture.verified(request)).await.unwrap();
            let handle = admitted.bucket.as_ref().unwrap().clone();
            let catalog = admitted.catalog.as_ref().unwrap().clone();
            let RequestTarget::Index { index, .. } = &admitted.target else {
                panic!("quota fixture requires an Index target");
            };
            let index = index.clone();
            drop(admitted);
            let current_head = async || {
                let (_guard, entry) = catalog
                    .begin_vector_operation(&handle, &index_namespace().unwrap(), &index)
                    .await
                    .unwrap();
                (entry.head().metadata().clone(), entry.head().generation().get())
            };
            let before = current_head().await;
            let store = fixture.app.object_store();
            let storage_bucket = handle.storage_bucket_id().as_str();
            quota_bucket = Some(storage_bucket.to_owned());
            let page = store
                .clone()
                .list_objects_v2(storage_bucket, "", None, None, 1000, false, None, false)
                .await
                .unwrap();
            assert!(!page.is_truncated, "the fixture must account for every existing object");
            let mut current_bytes = 0_u64;
            for object in page.objects {
                let info = store
                    .get_object_info(storage_bucket, &object.name, &StorageObjectOptions::default())
                    .await
                    .unwrap();
                current_bytes = current_bytes.checked_add(quota_object_size(&info).unwrap()).unwrap();
            }
            assert!(current_bytes > 1);

            for limit in [current_bytes, 1] {
                quota_checker
                    .set_quota_config(storage_bucket, BucketQuota::new(Some(limit)))
                    .await
                    .unwrap();
                initialize_quota_ledger_for_test(store.clone(), storage_bucket).await.unwrap();
                assert_sdk_error!(
                    client
                        .put_vectors()
                        .index_arn(index_arn)
                        .vectors(vector("alpha", [9.0, 9.0], "replaced"))
                        .vectors(vector("gamma", [5.0, 6.0], "inserted"))
                        .send()
                        .await,
                    "ServiceQuotaExceededException",
                    402
                );
                assert_eq!(current_head().await, before);
                let read = client
                    .get_vectors()
                    .index_arn(index_arn)
                    .keys("alpha")
                    .keys("beta")
                    .keys("gamma")
                    .return_data(true)
                    .return_metadata(true)
                    .send()
                    .await
                    .unwrap();
                assert_eq!(read.vectors().len(), 2);
                for (key, data, group) in [("alpha", [1.0, 2.0], "original"), ("beta", [3.0, 4.0], "retained")] {
                    let retained = read.vectors().iter().find(|item| item.key() == key).unwrap();
                    assert_eq!(retained.data().unwrap().as_float32().unwrap(), &data);
                    assert_eq!(retained.metadata(), Some(&metadata(group)));
                }
            }
            assert_eq!(
                server
                    .observations
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|item| item.uri.path() == "/PutVectors" && item.status == http::StatusCode::PAYMENT_REQUIRED)
                    .count(),
                2
            );
            quota_checker
                .set_quota_config(storage_bucket, BucketQuota::new(None))
                .await
                .unwrap();
            quota_bucket = None;
            client.delete_index().index_arn(index_arn).send().await.unwrap();
        })
        .catch_unwind()
        .await;
        if let Some(bucket) = quota_bucket {
            quota_checker.set_quota_config(&bucket, BucketQuota::new(None)).await.unwrap();
        }
        server.finish().await;
        cleanup_iam(&fixture).await;
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    });
}

#[test]
#[serial_test::serial]
fn vector_aws_sdk_permission_denials_preserve_resources() {
    run_large_stack_test("vector-aws-sdk-permissions", || permission_case(false));
}

#[test]
#[serial_test::serial]
fn vector_aws_sdk_supplementary_permissions_are_required() {
    run_large_stack_test("vector-aws-sdk-extra-permissions", || permission_case(true));
}

async fn permission_case(supplementary: bool) {
    let fixture = Fixture::new().await;
    let server = SdkServer::new(&fixture).await;
    let client = &server.client;
    let bucket = format!("sdk-deny-{}", Uuid::new_v4().simple());
    let absent_bucket = format!("sdk-absent-{}", Uuid::new_v4().simple());
    let result = AssertUnwindSafe(async {
        let created = client
            .create_vector_bucket()
            .vector_bucket_name(&bucket)
            .tags("seed", "bucket")
            .send()
            .await
            .unwrap();
        let bucket_arn = created.vector_bucket_arn().unwrap();
        let created = client
            .create_index()
            .vector_bucket_name(&bucket)
            .index_name("sdk.index")
            .data_type(DataType::Float32)
            .dimension(2)
            .distance_metric(DistanceMetric::Euclidean)
            .send()
            .await
            .unwrap();
        let index_arn = created.index_arn().unwrap();
        client
            .put_vectors()
            .index_arn(index_arn)
            .vectors(vector("saved", [3.0, 4.0], "included"))
            .send()
            .await
            .unwrap();
        let policy = json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Deny","Principal":"*","Action":"s3vectors:GetVectors","Resource":format!("{bucket_arn}/index/absent")
        }]})
        .to_string();
        client
            .put_vector_bucket_policy()
            .vector_bucket_name(&bucket)
            .policy(&policy)
            .send()
            .await
            .unwrap();
        let attempted_policy = json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Deny","Principal":"*","Action":"s3vectors:GetVectorBucket","Resource":bucket_arn
        }]})
        .to_string();
        macro_rules! denied {
                ($action:literal, $builder:expr) => {{
                    fixture.set_statements(json!([
                        {"Effect":"Allow","Action":"s3vectors:*","Resource":"*"},
                        {"Effect":"Deny","Action":concat!("s3vectors:", $action),"Resource":"*"},
                        {"Effect":"Deny","Action":"s3:*","Resource":"*"}
                    ])).await;
                    assert_sdk_error!($builder.send().await, "AccessDeniedException", 403);
                }};
            }
        if supplementary {
            fixture
                .set_statements(json!([
                    {"Effect":"Allow","Action":["s3vectors:QueryVectors","s3vectors:ListVectors"],"Resource":index_arn},
                    {"Effect":"Deny","Action":"s3:*","Resource":"*"}
                ]))
                .await;
            assert_eq!(
                client
                    .query_vectors()
                    .index_arn(index_arn)
                    .query_vector(VectorData::Float32(vec![0.0, 0.0]))
                    .top_k(1)
                    .send()
                    .await
                    .unwrap()
                    .vectors()[0]
                    .key(),
                "saved"
            );
            assert_sdk_error!(
                client
                    .query_vectors()
                    .index_arn(index_arn)
                    .query_vector(VectorData::Float32(vec![0.0, 0.0]))
                    .top_k(1)
                    .return_metadata(true)
                    .send()
                    .await,
                "AccessDeniedException",
                403
            );
            assert_sdk_error!(
                client
                    .query_vectors()
                    .index_arn(index_arn)
                    .query_vector(VectorData::Float32(vec![0.0, 0.0]))
                    .top_k(1)
                    .filter(Document::Object(HashMap::from([("group".into(), Document::String("included".into()))])))
                    .send()
                    .await,
                "AccessDeniedException",
                403
            );
            assert_eq!(
                client
                    .list_vectors()
                    .index_arn(index_arn)
                    .max_results(500)
                    .send()
                    .await
                    .unwrap()
                    .vectors()[0]
                    .key(),
                "saved"
            );
            assert_sdk_error!(
                client.list_vectors().index_arn(index_arn).return_data(true).send().await,
                "AccessDeniedException",
                403
            );
            assert_sdk_error!(
                client.list_vectors().index_arn(index_arn).return_metadata(true).send().await,
                "AccessDeniedException",
                403
            );
            denied!(
                "TagResource",
                client
                    .create_vector_bucket()
                    .vector_bucket_name(&absent_bucket)
                    .tags("denied", "value")
            );
            denied!(
                "TagResource",
                client
                    .create_index()
                    .vector_bucket_name(&bucket)
                    .index_name("sdk.absent")
                    .data_type(DataType::Float32)
                    .dimension(2)
                    .distance_metric(DistanceMetric::Euclidean)
                    .tags("denied", "value")
            );
        } else {
            denied!("CreateVectorBucket", client.create_vector_bucket().vector_bucket_name(&absent_bucket));
            denied!("GetVectorBucket", client.get_vector_bucket().vector_bucket_name(&bucket));
            denied!("ListVectorBuckets", client.list_vector_buckets().prefix(&bucket));
            denied!("DeleteVectorBucket", client.delete_vector_bucket().vector_bucket_name(&bucket));
            denied!(
                "PutVectorBucketPolicy",
                client
                    .put_vector_bucket_policy()
                    .vector_bucket_name(&bucket)
                    .policy(&attempted_policy)
            );
            denied!("GetVectorBucketPolicy", client.get_vector_bucket_policy().vector_bucket_name(&bucket));
            denied!(
                "DeleteVectorBucketPolicy",
                client.delete_vector_bucket_policy().vector_bucket_name(&bucket)
            );
            denied!(
                "PutVectorBucketDefaultIndexMode",
                client
                    .put_vector_bucket_default_index_mode()
                    .vector_bucket_name(&bucket)
                    .default_index_mode(IndexMode::Enhanced)
            );
            denied!(
                "CreateIndex",
                client
                    .create_index()
                    .vector_bucket_name(&bucket)
                    .index_name("sdk.absent")
                    .data_type(DataType::Float32)
                    .dimension(2)
                    .distance_metric(DistanceMetric::Euclidean)
            );
            denied!("GetIndex", client.get_index().index_arn(index_arn));
            denied!("ListIndexes", client.list_indexes().vector_bucket_name(&bucket));
            denied!("DeleteIndex", client.delete_index().index_arn(index_arn));
            denied!(
                "UpdateIndexMode",
                client
                    .update_index_mode()
                    .index_arn(index_arn)
                    .index_mode(IndexMode::Enhanced)
            );
            denied!(
                "PutVectors",
                client
                    .put_vectors()
                    .index_arn(index_arn)
                    .vectors(vector("saved", [9.0, 9.0], "overwritten"))
            );
            denied!("GetVectors", client.get_vectors().index_arn(index_arn).keys("saved"));
            denied!("ListVectors", client.list_vectors().index_arn(index_arn));
            denied!(
                "QueryVectors",
                client
                    .query_vectors()
                    .index_arn(index_arn)
                    .query_vector(VectorData::Float32(vec![0.0, 0.0]))
                    .top_k(1)
            );
            denied!("DeleteVectors", client.delete_vectors().index_arn(index_arn).keys("saved"));
            denied!("TagResource", client.tag_resource().resource_arn(bucket_arn).tags("denied", "value"));
            denied!("UntagResource", client.untag_resource().resource_arn(bucket_arn).tag_keys("seed"));
            denied!("ListTagsForResource", client.list_tags_for_resource().resource_arn(bucket_arn));
            denied!("GetVectorBucket", client.get_vector_bucket().vector_bucket_name(&absent_bucket));
            denied!("GetIndex", client.get_index().vector_bucket_name(&bucket).index_name("sdk.absent"));
        }
        restore_permissions(&fixture).await;
        assert_sdk_error!(
            client.get_vector_bucket().vector_bucket_name(&absent_bucket).send().await,
            "NotFoundException",
            404
        );
        assert_sdk_error!(
            client
                .get_index()
                .vector_bucket_name(&bucket)
                .index_name("sdk.absent")
                .send()
                .await,
            "NotFoundException",
            404
        );
        let read = client
            .get_vectors()
            .index_arn(index_arn)
            .keys("saved")
            .return_data(true)
            .return_metadata(true)
            .send()
            .await
            .unwrap();
        assert_eq!(read.vectors().len(), 1);
        assert_eq!(read.vectors()[0].data().unwrap().as_float32().unwrap(), &[3.0, 4.0]);
        assert_eq!(read.vectors()[0].metadata(), Some(&metadata("included")));
        let tags = client.list_tags_for_resource().resource_arn(bucket_arn).send().await.unwrap();
        assert_eq!(tags.tags(), &HashMap::from([("seed".to_owned(), "bucket".to_owned())]));
        let stored = client
            .get_vector_bucket_policy()
            .vector_bucket_name(&bucket)
            .send()
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(stored.policy().unwrap()).unwrap(),
            serde_json::from_str::<serde_json::Value>(&policy).unwrap()
        );
        client
            .delete_vector_bucket_policy()
            .vector_bucket_name(&bucket)
            .send()
            .await
            .unwrap();
        client
            .delete_vectors()
            .index_arn(index_arn)
            .keys("saved")
            .send()
            .await
            .unwrap();
        client.delete_index().index_arn(index_arn).send().await.unwrap();
        client
            .untag_resource()
            .resource_arn(bucket_arn)
            .tag_keys("seed")
            .send()
            .await
            .unwrap();
    })
    .catch_unwind()
    .await;
    server.finish().await;
    cleanup_iam(&fixture).await;
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[test]
#[serial_test::serial]
fn vector_aws_sdk_delete_bucket_after_last_index_delete_recreates_immediately_and_reclaims_in_background() {
    run_large_stack_test("vector-aws-sdk-pr03-default-bg-retirement", || async {
        use crate::app::storage_api::managed::{AccountNamespaceId, BucketKind, BucketPublicName};
        use crate::app::storage_api::vector_usecase::StorageError;
        use crate::app::vector_usecase::maintenance;
        use crate::table_catalog::{
            EcStoreTableCatalogObjectBackend, VectorMaintenanceRuntimeConfig, lookup_pending_vector_bucket_retirement,
        };
        use std::time::Duration;
        use tokio_util::sync::CancellationToken;

        let fixture = Fixture::new().await;
        // Verify default config has no manual `s3vectors_maintenance` override and enables maintenance by default.
        let default_cfg = fixture.app.server_config().get().unwrap_or_default();
        assert!(
            !default_cfg.0.contains_key(rustfs_config::S3VECTORS_MAINTENANCE_SUB_SYS),
            "default server configuration must not inject an explicit s3vectors_maintenance override"
        );
        let runtime_cfg = VectorMaintenanceRuntimeConfig::from_server_config(&default_cfg)
            .unwrap()
            .with_env_overrides()
            .unwrap();
        assert!(
            runtime_cfg.enabled,
            "default configuration must enable s3vectors_maintenance out of the box"
        );

        let shutdown = CancellationToken::new();
        let mut maint_worker = maintenance::spawn(fixture.service.server.clone(), None, &shutdown);
        let server = SdkServer::new(&fixture).await;
        let client = &server.client;
        let store = fixture.app.object_store();
        let backend = EcStoreTableCatalogObjectBackend::new(store.clone());
        let account = AccountNamespaceId::empty();
        let region = fixture.service.region.clone();

        let result = AssertUnwindSafe(async {
            let bucket = format!("sdk-pr03-e2e-{}", Uuid::new_v4().simple());
            let public_name = BucketPublicName::try_new(bucket.clone()).unwrap();

            client
                .create_vector_bucket()
                .vector_bucket_name(&bucket)
                .tags("generation", "first")
                .send()
                .await
                .unwrap();
            let first_handle = fixture
                .service
                .buckets()
                .resolve_bucket_handle(BucketKind::Vector, &account, &region, &public_name)
                .await
                .unwrap();

            client
                .create_index()
                .vector_bucket_name(&bucket)
                .index_name("items.v1")
                .data_type(DataType::Float32)
                .dimension(2)
                .distance_metric(DistanceMetric::Euclidean)
                .send()
                .await
                .unwrap();
            client
                .put_vectors()
                .vector_bucket_name(&bucket)
                .index_name("items.v1")
                .vectors(vector("old-1", [1.0, 0.0], "first"))
                .vectors(vector("old-2", [0.0, 1.0], "first"))
                .send()
                .await
                .unwrap();

            // Active index present -> 409 ConflictException and bucket + vectors remain intact!
            assert_sdk_error!(
                client.delete_vector_bucket().vector_bucket_name(&bucket).send().await,
                "ConflictException",
                409
            );
            let intact = client
                .get_vectors()
                .vector_bucket_name(&bucket)
                .index_name("items.v1")
                .keys("old-1")
                .return_data(true)
                .send()
                .await
                .unwrap();
            assert_eq!(intact.vectors().len(), 1);
            assert_eq!(intact.vectors()[0].data().unwrap().as_float32().unwrap(), &[1.0, 0.0]);

            // Delete last index, then immediately DeleteVectorBucket -> HTTP 200 immediately!
            client
                .delete_index()
                .vector_bucket_name(&bucket)
                .index_name("items.v1")
                .send()
                .await
                .unwrap();
            client
                .delete_vector_bucket()
                .vector_bucket_name(&bucket)
                .send()
                .await
                .expect("DeleteVectorBucket returns 200 OK immediately after last active index is deleted");

            // Immediately recreate same-name bucket -> fresh independent (storage_bucket_id, incarnation)!
            client
                .create_vector_bucket()
                .vector_bucket_name(&bucket)
                .tags("generation", "second")
                .send()
                .await
                .expect("immediate same-name CreateVectorBucket succeeds with 200 OK");
            let second_handle = fixture
                .service
                .buckets()
                .resolve_bucket_handle(BucketKind::Vector, &account, &region, &public_name)
                .await
                .unwrap();
            assert_ne!(second_handle.storage_bucket_id(), first_handle.storage_bucket_id());
            assert_ne!(second_handle.incarnation(), first_handle.incarnation());

            client
                .create_index()
                .vector_bucket_name(&bucket)
                .index_name("items.v1")
                .data_type(DataType::Float32)
                .dimension(2)
                .distance_metric(DistanceMetric::Euclidean)
                .send()
                .await
                .unwrap();
            client
                .put_vectors()
                .vector_bucket_name(&bucket)
                .index_name("items.v1")
                .vectors(vector("new-1", [3.0, 4.0], "second"))
                .send()
                .await
                .unwrap();

            // Wait for default background necessary maintenance to automatically retire the old index's
            // physical objects, verify catalog retirement proofs, and delete the old physical bucket volume!
            let first_storage_id = first_handle.storage_bucket_id().as_str();
            tokio::time::timeout(Duration::from_secs(20), async {
                loop {
                    let pending_cleared = lookup_pending_vector_bucket_retirement(&backend, &first_handle)
                        .await
                        .unwrap()
                        .is_none();
                    let metadata_removed = matches!(
                        store.get_bucket_metadata_from_disk(first_storage_id).await,
                        Err(StorageError::ConfigNotFound)
                    );
                    if pending_cleared && metadata_removed {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("default background maintenance reclaims old physical bucket volume without manual opt-in");

            assert!(
                store
                    .is_bucket_incarnation_retired(first_storage_id, first_handle.incarnation().as_uuid())
                    .await
                    .unwrap()
            );

            // Verify the recreated bucket and its same-name index & vectors remain completely unaffected!
            let got_old = client
                .get_vectors()
                .vector_bucket_name(&bucket)
                .index_name("items.v1")
                .keys("old-1")
                .send()
                .await
                .unwrap();
            assert!(got_old.vectors().is_empty());

            let got_new = client
                .get_vectors()
                .vector_bucket_name(&bucket)
                .index_name("items.v1")
                .keys("new-1")
                .return_data(true)
                .return_metadata(true)
                .send()
                .await
                .unwrap();
            assert_eq!(got_new.vectors().len(), 1);
            assert_eq!(got_new.vectors()[0].data().unwrap().as_float32().unwrap(), &[3.0, 4.0]);

            let bucket_arn = format!("arn:aws:s3vectors:{region}::bucket/{bucket}");
            let tags = client
                .list_tags_for_resource()
                .resource_arn(&bucket_arn)
                .send()
                .await
                .unwrap();
            assert_eq!(tags.tags(), &HashMap::from([("generation".to_owned(), "second".to_owned())]));
        })
        .catch_unwind()
        .await;

        shutdown.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), maint_worker.join()).await;
        server.finish().await;
        cleanup_iam(&fixture).await;
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    });
}

#[test]
#[serial_test::serial]
fn vector_aws_sdk_multi_generation_same_name_recreate_reclaims_all_generations_and_isolates_tokens_and_requests() {
    run_large_stack_test("vector-aws-sdk-pr03-multi-gen-isolation", || async {
        use crate::app::storage_api::managed::{AccountNamespaceId, BucketKind, BucketPublicName};
        use crate::app::storage_api::vector_usecase::StorageError;
        use crate::app::vector_usecase::{catalog_worker_capture_bucket_delete, maintenance};
        use crate::table_catalog::{
            EcStoreTableCatalogObjectBackend, VectorMaintenanceExecutionIdentityV1, lookup_pending_vector_bucket_retirement,
        };
        use crate::vector::protocol::{ErrorCode, Request};
        use std::time::Duration;
        use tokio_util::sync::CancellationToken;

        let fixture = Fixture::new().await;
        let server = SdkServer::new(&fixture).await;
        let client = &server.client;
        let store = fixture.app.object_store();
        let backend = EcStoreTableCatalogObjectBackend::new(store.clone());
        let account = AccountNamespaceId::empty();
        let region = fixture.service.region.clone();

        let result = AssertUnwindSafe(async {
            let prefix = format!("sdk-multigen-{}", Uuid::new_v4().simple());
            let anchor_bucket = format!("{prefix}-0-anchor");
            let target_bucket = format!("{prefix}-1-target");
            let tail_bucket = format!("{prefix}-2-tail");
            let public_name = BucketPublicName::try_new(target_bucket.clone()).unwrap();

            for b in [&anchor_bucket, &tail_bucket] {
                client.create_vector_bucket().vector_bucket_name(b).send().await.unwrap();
            }

            // Generation 0: create bucket + 2 indexes + vectors, capture pagination tokens, stale admitted request,
            // and stale maintenance replay BEFORE deleting and recreating twice!
            client
                .create_vector_bucket()
                .vector_bucket_name(&target_bucket)
                .tags("gen", "0")
                .send()
                .await
                .unwrap();
            let gen0_handle = fixture
                .service
                .buckets()
                .resolve_bucket_handle(BucketKind::Vector, &account, &region, &public_name)
                .await
                .unwrap();

            for idx in ["idx.a", "idx.b"] {
                client
                    .create_index()
                    .vector_bucket_name(&target_bucket)
                    .index_name(idx)
                    .data_type(DataType::Float32)
                    .dimension(2)
                    .distance_metric(DistanceMetric::Euclidean)
                    .send()
                    .await
                    .unwrap();
            }
            let mut gen0_vectors = Vec::new();
            for i in 0..120 {
                gen0_vectors.push(vector(&format!("g0-{i:03}"), [1.0, (i as f32) * 0.005], "gen0"));
            }
            client
                .put_vectors()
                .vector_bucket_name(&target_bucket)
                .index_name("idx.a")
                .set_vectors(Some(gen0_vectors))
                .send()
                .await
                .unwrap();

            // Capture signed pagination tokens from Gen 0 across all 4 paginated operations!
            let buckets_page1 = client
                .list_vector_buckets()
                .prefix(&prefix)
                .max_results(1)
                .send()
                .await
                .unwrap();
            let gen0_list_buckets_token = buckets_page1.next_token().unwrap().to_owned();

            let indexes_page1 = client
                .list_indexes()
                .vector_bucket_name(&target_bucket)
                .max_results(1)
                .send()
                .await
                .unwrap();
            let gen0_list_indexes_token = indexes_page1.next_token().unwrap().to_owned();

            let vectors_page1 = client
                .list_vectors()
                .vector_bucket_name(&target_bucket)
                .index_name("idx.a")
                .max_results(5)
                .send()
                .await
                .unwrap();
            let gen0_list_vectors_token = vectors_page1.next_token().unwrap().to_owned();

            let query_page1 = client
                .query_vectors()
                .vector_bucket_name(&target_bucket)
                .index_name("idx.a")
                .top_k(120)
                .query_vector(VectorData::Float32(vec![1.0, 0.0]))
                .send()
                .await
                .unwrap();
            let gen0_query_vectors_token = query_page1
                .next_token()
                .expect("top_k=120 > 100 emits query nextToken")
                .to_owned();

            // Capture pre-admitted foreground mutation and maintenance replay bound to Gen 0.
            let stale_put_req = Request::PutVectors(
                serde_json::from_value(json!({
                    "vectorBucketName": target_bucket,
                    "indexName": "idx.a",
                    "vectors": [{"key": "stale-write", "data": {"float32": [9.0, 9.0]}}]
                }))
                .unwrap(),
            );
            let stale_admitted_put = fixture.service.admit(fixture.verified(stale_put_req.clone())).await.unwrap();

            let (maint_id, _) = maintenance::resolve_identity(&fixture.app, &fixture.credentials.access_key)
                .await
                .unwrap();
            let exec_id =
                VectorMaintenanceExecutionIdentityV1::try_new(maint_id.account().into(), *maint_id.user_generation()).unwrap();
            let stale_maint_replay = catalog_worker_capture_bucket_delete(fixture.service.server.clone(), &gen0_handle, &exec_id)
                .await
                .unwrap();

            // Delete Gen 0 indexes + DeleteVectorBucket (returns 200 immediately!).
            for idx in ["idx.a", "idx.b"] {
                client
                    .delete_index()
                    .vector_bucket_name(&target_bucket)
                    .index_name(idx)
                    .send()
                    .await
                    .unwrap();
            }
            client
                .delete_vector_bucket()
                .vector_bucket_name(&target_bucket)
                .send()
                .await
                .unwrap();

            // Generation 1: immediately recreate same-name bucket, write data, delete index, delete bucket!
            client
                .create_vector_bucket()
                .vector_bucket_name(&target_bucket)
                .tags("gen", "1")
                .send()
                .await
                .unwrap();
            let gen1_handle = fixture
                .service
                .buckets()
                .resolve_bucket_handle(BucketKind::Vector, &account, &region, &public_name)
                .await
                .unwrap();
            assert_ne!(gen1_handle.storage_bucket_id(), gen0_handle.storage_bucket_id());
            assert_ne!(gen1_handle.incarnation(), gen0_handle.incarnation());

            client
                .create_index()
                .vector_bucket_name(&target_bucket)
                .index_name("idx.a")
                .data_type(DataType::Float32)
                .dimension(2)
                .distance_metric(DistanceMetric::Euclidean)
                .send()
                .await
                .unwrap();
            client
                .put_vectors()
                .vector_bucket_name(&target_bucket)
                .index_name("idx.a")
                .vectors(vector("g1-only", [5.0, 5.0], "gen1"))
                .send()
                .await
                .unwrap();
            client
                .delete_index()
                .vector_bucket_name(&target_bucket)
                .index_name("idx.a")
                .send()
                .await
                .unwrap();
            client
                .delete_vector_bucket()
                .vector_bucket_name(&target_bucket)
                .send()
                .await
                .unwrap();

            // Both Gen 0 and Gen 1 pending retirement records are durably retained in the multi-gen queue!
            assert!(
                lookup_pending_vector_bucket_retirement(&backend, &gen0_handle)
                    .await
                    .unwrap()
                    .is_some()
            );
            assert!(
                lookup_pending_vector_bucket_retirement(&backend, &gen1_handle)
                    .await
                    .unwrap()
                    .is_some()
            );

            // Generation 2: immediately recreate same-name bucket + same-name index `idx.a`!
            client
                .create_vector_bucket()
                .vector_bucket_name(&target_bucket)
                .tags("gen", "2")
                .send()
                .await
                .unwrap();
            let gen2_handle = fixture
                .service
                .buckets()
                .resolve_bucket_handle(BucketKind::Vector, &account, &region, &public_name)
                .await
                .unwrap();
            assert_ne!(gen2_handle.storage_bucket_id(), gen0_handle.storage_bucket_id());
            assert_ne!(gen2_handle.storage_bucket_id(), gen1_handle.storage_bucket_id());

            client
                .create_index()
                .vector_bucket_name(&target_bucket)
                .index_name("idx.a")
                .data_type(DataType::Float32)
                .dimension(2)
                .distance_metric(DistanceMetric::Euclidean)
                .send()
                .await
                .unwrap();
            client
                .put_vectors()
                .vector_bucket_name(&target_bucket)
                .index_name("idx.a")
                .vectors(vector("g2-live", [7.0, 8.0], "gen2"))
                .send()
                .await
                .unwrap();

            // Verify cross-instance isolation: old pagination tokens, old pre-admitted request, and old
            // maintenance replay MUST NOT access or mutate Generation 2!
            assert_sdk_error!(
                client
                    .list_indexes()
                    .vector_bucket_name(&target_bucket)
                    .next_token(&gen0_list_indexes_token)
                    .send()
                    .await,
                "ValidationException",
                400
            );
            assert_sdk_error!(
                client
                    .list_vectors()
                    .vector_bucket_name(&target_bucket)
                    .index_name("idx.a")
                    .next_token(&gen0_list_vectors_token)
                    .send()
                    .await,
                "ValidationException",
                400
            );
            assert_sdk_error!(
                client
                    .query_vectors()
                    .vector_bucket_name(&target_bucket)
                    .index_name("idx.a")
                    .top_k(120)
                    .query_vector(VectorData::Float32(vec![1.0, 0.0]))
                    .next_token(&gen0_query_vectors_token)
                    .send()
                    .await,
                "ValidationException",
                400
            );

            // ListVectorBuckets continuation token across recreations only sees the single live Gen 2 entry!
            let buckets_page2 = client
                .list_vector_buckets()
                .prefix(&prefix)
                .max_results(10)
                .next_token(&gen0_list_buckets_token)
                .send()
                .await
                .unwrap();
            let remaining_names: Vec<&str> = buckets_page2
                .vector_buckets()
                .iter()
                .map(|b| b.vector_bucket_name())
                .collect();
            assert_eq!(remaining_names, vec![target_bucket.as_str(), tail_bucket.as_str()]);

            let stale_put_err = fixture
                .service
                .execute_authorized(stale_admitted_put, stale_put_req)
                .await
                .expect_err("stale Gen 0 pre-admitted PutVectors must be rejected");
            assert_eq!(stale_put_err.code(), ErrorCode::NotFound);

            let stale_maint_err = stale_maint_replay
                .execute(&exec_id)
                .await
                .expect_err("stale Gen 0 maintenance delete replay must be rejected");
            assert_eq!(stale_maint_err.code(), ErrorCode::NotFound);

            // Start background maintenance with optimization explicitly set to `off` and verify BOTH Gen 0 and Gen 1 physical volumes are reclaimed!
            temp_env::async_with_vars([(crate::table_catalog::ENV_S3VECTORS_MAINTENANCE_ENABLE, Some("off"))], async {
                let shutdown = CancellationToken::new();
                let mut maint_worker = maintenance::spawn(fixture.service.server.clone(), None, &shutdown);
                tokio::time::timeout(Duration::from_secs(25), async {
                    loop {
                        let mut all_reclaimed = true;
                        for old in [&gen0_handle, &gen1_handle] {
                            let pending_gone = lookup_pending_vector_bucket_retirement(&backend, old)
                                .await
                                .unwrap()
                                .is_none();
                            let meta_gone = matches!(
                                store.get_bucket_metadata_from_disk(old.storage_bucket_id().as_str()).await,
                                Err(StorageError::ConfigNotFound)
                            );
                            if !pending_gone || !meta_gone {
                                all_reclaimed = false;
                            }
                        }
                        if all_reclaimed {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                })
                .await
                .expect("background necessary maintenance reclaims all retired bucket generations even when enable=off");
                shutdown.cancel();
                let _ = tokio::time::timeout(Duration::from_secs(5), maint_worker.join()).await;
            })
            .await;

            for old in [&gen0_handle, &gen1_handle] {
                assert!(
                    store
                        .is_bucket_incarnation_retired(old.storage_bucket_id().as_str(), old.incarnation().as_uuid())
                        .await
                        .unwrap()
                );
            }

            // Gen 2 remains intact with only `g2-live`!
            let gen2_list = client
                .list_vectors()
                .vector_bucket_name(&target_bucket)
                .index_name("idx.a")
                .return_data(true)
                .send()
                .await
                .unwrap();
            let gen2_keys: Vec<&str> = gen2_list.vectors().iter().map(|v| v.key()).collect();
            assert_eq!(gen2_keys, vec!["g2-live"]);
        })
        .catch_unwind()
        .await;

        server.finish().await;
        cleanup_iam(&fixture).await;
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    });
}
