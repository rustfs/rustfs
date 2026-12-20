// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::dual_target::CompatTarget;
use futures_util::FutureExt as _;
use http::StatusCode;
use serde_json::{Value, json};
use std::panic::AssertUnwindSafe;

/// Record requested names immediately after a successful create, before checking the response ARN.
#[derive(Default)]
pub(super) struct CreatedResources {
    buckets: Vec<String>,
    indexes: Vec<(String, String)>,
}

impl CreatedResources {
    pub(super) fn bucket_created(&mut self, bucket: &str) {
        self.buckets.push(bucket.to_owned());
    }

    pub(super) fn index_created(&mut self, bucket: &str, index: &str) {
        self.indexes.push((bucket.to_owned(), index.to_owned()));
    }

    pub(super) fn bucket_deleted(&mut self, bucket: &str) {
        self.buckets.retain(|name| name != bucket);
    }

    pub(super) fn index_deleted(&mut self, bucket: &str, index: &str) {
        self.indexes.retain(|(b, i)| b != bucket || i != index);
    }

    fn delete_requests(self) -> impl Iterator<Item = (&'static str, Value)> {
        let indexes = self
            .indexes
            .into_iter()
            .rev()
            .map(|(bucket, index)| ("DeleteIndex", json!({"vectorBucketName": bucket, "indexName": index})));
        let buckets = self
            .buckets
            .into_iter()
            .rev()
            .map(|bucket| ("DeleteVectorBucket", json!({"vectorBucketName": bucket})));
        indexes.chain(buckets)
    }
}

impl CompatTarget {
    pub(super) async fn with_resources<T>(&self, scenario: impl AsyncFnOnce(&mut CreatedResources) -> T) -> T {
        run_with_cleanup(scenario, async |operation, input| {
            let out = self.wire.call(operation, input).await;
            // A retired local index can keep the catalog nonempty until collection.
            if self.kind.is_rustfs() && operation == "DeleteVectorBucket" && out.status == StatusCode::CONFLICT {
                return StatusCode::OK;
            }
            out.status
        })
        .await
    }
}

async fn run_with_cleanup<T>(
    scenario: impl AsyncFnOnce(&mut CreatedResources) -> T,
    mut delete: impl AsyncFnMut(&'static str, Value) -> StatusCode,
) -> T {
    let mut resources = CreatedResources::default();
    let result = AssertUnwindSafe(scenario(&mut resources)).catch_unwind().await;
    let mut failures = Vec::new();
    for (operation, input) in resources.delete_requests() {
        let attempt = AssertUnwindSafe(delete(operation, input.clone())).catch_unwind().await;
        match attempt {
            Ok(StatusCode::OK | StatusCode::NOT_FOUND) => {}
            Ok(status) => failures.push(format!("{operation} {input} returned {status}")),
            Err(_) => failures.push(format!("{operation} {input} panicked")),
        }
    }
    if !failures.is_empty() {
        let message = failures.join(", ");
        if result.is_ok() {
            panic!("S3 Vectors cleanup failed: {message}");
        }
        eprintln!("S3 Vectors cleanup also failed: {message}");
    }
    match result {
        Ok(value) => value,
        Err(error) => std::panic::resume_unwind(error),
    }
}

#[tokio::test]
async fn cleanup_continues_after_delete_failure_and_preserves_the_scenario_error() {
    let mut requests = Vec::new();
    let run = run_with_cleanup(
        async |owned| {
            owned.bucket_created("owned");
            owned.index_created("owned", "first");
            owned.index_created("owned", "removed");
            owned.index_deleted("owned", "removed");
            panic!("sample failed");
        },
        async |operation, input| {
            requests.push((operation, input));
            StatusCode::INTERNAL_SERVER_ERROR
        },
    );
    let err = AssertUnwindSafe(run).catch_unwind().await.unwrap_err();
    assert_eq!(err.downcast_ref::<&str>(), Some(&"sample failed"));
    assert_eq!(
        requests,
        [
            ("DeleteIndex", json!({"vectorBucketName":"owned", "indexName":"first"})),
            ("DeleteVectorBucket", json!({"vectorBucketName":"owned"})),
        ]
    );
}

#[tokio::test]
#[should_panic(expected = "DeleteVectorBucket")]
async fn cleanup_failure_fails_an_otherwise_successful_scenario() {
    run_with_cleanup(async |owned| owned.bucket_created("owned"), async |_, _| StatusCode::CONFLICT).await;
}
