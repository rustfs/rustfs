// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::pagination_v5::PageScope;
use crate::admin::operation::test_support::TestRequest;
use crate::admin::runtime_sources::{AppContext, ServerContextSlot};
use rustfs_iam::store::{Store as _, UserType, object::ObjectStore};
use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
use rustfs_policy::policy::Policy;
use serde_json::json;

#[test]
fn ghsa_cq6h_transition_v5_checks_bucket_prefix_and_sealed_object_before_admission() {
    crate::app::gating_test_env::run_large_stack_test("transition-v5-scope", || async {
        let (_dir, _paths, store, _context) = crate::app::gating_test_env::isolated_multi_pool_ecstore_with_context().await;
        ObjectStore::new(store.clone())
            .save_iam_config(
                json!({"version":1}),
                format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
            )
            .await
            .unwrap();
        let iam = rustfs_iam::build_iam_sys(store.clone()).await.unwrap();
        let user = "transition-operator";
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
        let policy = Policy::parse_config(br#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":["admin:SetTier","admin:ListTier"],"Resource":["*"]},
            {"Effect":"Deny","Action":["admin:SetTier","admin:ListTier"],"Resource":["arn:aws:s3:::excluded","arn:aws:s3:::archive/private/*"]}
        ]}"#).unwrap();
        iam.set_policy("tier-operator", policy).await.unwrap();
        iam.policy_db_set(user, UserType::Reg, false, "tier-operator").await.unwrap();
        let app = Arc::new(AppContext::with_default_interfaces(
            store.clone(),
            iam,
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));
        assert!(app.publish_action_credentials(Credentials {
            access_key: "transition-test-root".to_owned(),
            secret_key: Uuid::new_v4().to_string(),
            status: "on".to_owned(),
            ..Default::default()
        }));
        let slot = ServerContextSlot::new();
        assert!(slot.install(app));
        let request = |method, path: &str| {
            TestRequest::new(method, path)
                .extension(slot.clone())
                .credentials(user, &secret, None)
                .header("host", "console.test")
                .header("content-type", "application/json")
                .console_enabled(true)
        };

        let mut routes = matchit::Router::new();
        routes.insert("/rustfs/admin/v5/transitionJobs/{job}", ()).unwrap();
        for (bucket, prefix) in [("archive", "public/"), ("archive", "private/docs/"), ("excluded", "")] {
            let job = ManualTransitionJobRecord::new(
                Uuid::new_v4(),
                bucket,
                &ManualTransitionRunOptions {
                    prefix: prefix.into(),
                    ..Default::default()
                },
                "worker",
            );
            save_manual_transition_job_record(store.clone(), &job).await.unwrap();
            let path = format!("/rustfs/admin/v5/transitionJobs/{}", job.job_id);
            let result = GetTransitionJobV5Handler
                .call(request(Method::GET, &path).build(), routes.at(&path).unwrap().params)
                .await;
            if prefix == "public/" {
                assert_eq!(result.unwrap().into_parts().0, StatusCode::OK);
                continue;
            }
            assert_eq!(result.unwrap_err().code(), &S3ErrorCode::AccessDenied);
            let create = request(Method::POST, "/rustfs/admin/v5/transitionJobs")
                .body(json!({"bucket":bucket,"prefix":prefix,"mode":"ASYNC"}).to_string())
                .build();
            let error = CreateTransitionJobV5Handler.call(create, Params::new()).await.unwrap_err();
            assert_eq!(error.code(), &S3ErrorCode::AccessDenied);

            let tag = job_view(store.id, &job, false).unwrap()["etag"].clone();
            let cancel = request(Method::POST, &format!("{path}:cancel"))
                .body(json!({"etag":tag,"requestId":Uuid::new_v4()}).to_string())
                .build();
            let error = CancelTransitionJobV5Handler
                .call(cancel, routes.at(&path).unwrap().params)
                .await
                .unwrap_err();
            assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
            assert!(!job_record(&store, job.job_id).await.unwrap().cancel_requested);
        }

        for query in ["bucket=excluded", "bucket=archive&object=private%2Freport&versionId=null"] {
            let req = request(Method::GET, &format!("/rustfs/admin/v5/transitionState?{query}")).build();
            let error = GetTransitionStateV5Handler.call(req, Params::new()).await.unwrap_err();
            assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
        }
        // An observation issued before access was revoked cannot authorize a
        // preview or a write under the current policy.
        let read = request(Method::GET, "/rustfs/admin/v5/transitionState").build();
        let selector = LegacyTransitionStateReconcileSelector {
            bucket: "archive".to_owned(),
            object: "private/report".to_owned(),
            version_id: "null".to_owned(),
        };
        let etag = format!("\"{}\"", "a".repeat(64));
        let plan = PageScope::new(&read, "GetTransitionState", &"transitionState")
            .unwrap()
            .encode(&(selector, Uuid::new_v4(), &etag, OffsetDateTime::now_utc().unix_timestamp() + 60))
            .unwrap();
        for preview in [true, false] {
            let req = request(Method::POST, "/rustfs/admin/v5/transitionState:reconcile")
                .body(json!({"etag":etag,"planId":plan,"validateOnly":preview,"requestId":Uuid::new_v4()}).to_string())
                .build();
            let error = reconcile_v5::ReconcileTransitionStateV5Handler
                .call(req, Params::new())
                .await
                .unwrap_err();
            assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
        }
    });
}
