// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! RustFS-side source-inspection, runtime-endpoint, and cross-crate constant
//! parity guards that stay in `rustfs` after extracting `rustfs-site-replication`.

use super::runtime_tls_enabled_with;
use crate::storage_api::site_replication::{Endpoint, EndpointServerPools, Endpoints, PoolEndpoints};
use rustfs_config::ENV_RUSTFS_TLS_PATH;
use temp_env::with_var;
use url::Url;

/// The reservation and the local delete must both be inside `execute_delete_bucket_inner`, in
/// that order; the slice ends at that method's own closing line.
fn assert_delete_bucket_reserves_before_local_delete(usecase: &crate::guard_sources::SourceSet) {
    let delete = usecase.method_body("execute_delete_bucket_inner");
    let local_delete = [".delete_bucket(", ".delete_bucket_with_notification("]
        .into_iter()
        .filter_map(|call| delete.find(call))
        .min()
        .expect("local delete");
    assert!(
        delete
            .find("prepare_site_replication_delete_bucket")
            .expect("durable reservation")
            < local_delete,
        "destructive peer liabilities must be persisted before the local bucket is deleted"
    );
}

const DELETE_BUCKET_INNER_FIXTURE: &str = "\
impl DefaultBucketUsecase {
    async fn execute_delete_bucket_inner(&self) {
        let intent = prepare_site_replication_delete_bucket(&bucket, force).await?;
        LOCAL_DELETE
    }
}
";

fn delete_bucket_fixture(core: &str) -> crate::guard_sources::SourceSet {
    let root = crate::guard_sources::fixture_root(&[
        ("src/app/bucket_usecase.rs", "pub struct DefaultBucketUsecase;\n"),
        ("src/app/bucket_usecase/core.rs", core),
    ]);
    crate::guard_sources::SourceSet::production_under(root.path(), "src/app/bucket_usecase.rs", "src/app/bucket_usecase")
}

#[test]
fn test_delete_bucket_reserves_before_local_delete_in_bucket_usecase() {
    assert_delete_bucket_reserves_before_local_delete(&crate::guard_sources::SourceSet::production(
        "src/app/bucket_usecase.rs",
        "src/app/bucket_usecase",
    ));
}

#[test]
fn delete_bucket_order_guard_passes_after_the_method_moves_into_the_split_directory() {
    for call in [
        "store.delete_bucket(&bucket).await;",
        "store.delete_bucket_with_notification(&bucket, false).await;",
    ] {
        let core = DELETE_BUCKET_INNER_FIXTURE.replace("LOCAL_DELETE", call);
        assert_delete_bucket_reserves_before_local_delete(&delete_bucket_fixture(&core));
    }
}

#[test]
fn delete_bucket_order_guard_fails_when_the_local_delete_leaves_the_method() {
    let core = format!(
        "{}\nimpl DefaultBucketUsecase {{\n    pub(crate) async fn delete_helper(&self) {{\n        store.delete_bucket(&bucket).await;\n    }}\n}}\n",
        DELETE_BUCKET_INNER_FIXTURE.replace("LOCAL_DELETE", "")
    );
    let usecase = delete_bucket_fixture(&core);

    let message = crate::guard_sources::panic_message(move || assert_delete_bucket_reserves_before_local_delete(&usecase));

    assert!(message.contains("local delete"), "{message}");
}

#[test]
fn delete_bucket_order_guard_fails_when_the_delete_precedes_the_reservation() {
    for call in [
        "store.delete_bucket(&bucket).await;",
        "store.delete_bucket_with_notification(&bucket, false).await;",
    ] {
        let core = DELETE_BUCKET_INNER_FIXTURE.replace(
            "        let intent = prepare_site_replication_delete_bucket(&bucket, force).await?;\n        LOCAL_DELETE",
            &format!("        {call}\n        let intent = prepare_site_replication_delete_bucket(&bucket, force).await?;"),
        );
        let usecase = delete_bucket_fixture(&core);
        let message = crate::guard_sources::panic_message(move || assert_delete_bucket_reserves_before_local_delete(&usecase));
        assert!(message.contains("destructive peer liabilities"), "{message}");
    }
}

#[test]
fn delete_bucket_order_guard_fails_when_the_method_has_no_closing_line() {
    let core = DELETE_BUCKET_INNER_FIXTURE
        .replace("LOCAL_DELETE", "store.delete_bucket(&bucket).await;")
        .replace("    }\n}\n", "");
    let usecase = delete_bucket_fixture(&core);

    let message = crate::guard_sources::panic_message(move || assert_delete_bucket_reserves_before_local_delete(&usecase));

    assert!(message.contains("no closing"), "{message}");
}

#[test]
fn test_runtime_tls_enabled_prefers_explicit_tls_over_http_runtime_endpoint() {
    let endpoints = EndpointServerPools::from(vec![PoolEndpoints {
        legacy: false,
        set_count: 1,
        drives_per_set: 1,
        endpoints: Endpoints::from(vec![Endpoint {
            url: Url::parse("http://127.0.0.1:9000/tmp").unwrap(),
            is_local: true,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        }]),
        cmd_line: String::new(),
        platform: String::new(),
    }]);

    with_var(ENV_RUSTFS_TLS_PATH, Some("/tmp/tls"), || {
        assert!(runtime_tls_enabled_with(Some(&endpoints)));
    });
}

#[test]
fn test_site_replication_iam_constants_match_rustfs_iam() {
    assert_eq!(
        rustfs_site_replication::OIDC_VIRTUAL_PARENT_CLAIM,
        rustfs_iam::federation::OIDC_VIRTUAL_PARENT_CLAIM
    );
    assert_eq!(
        rustfs_site_replication::SITE_REPLICATOR_SERVICE_ACCOUNT,
        rustfs_iam::sys::SITE_REPLICATOR_SERVICE_ACCOUNT
    );
}

#[test]
#[serial_test::serial]
fn test_outbound_tls_generation_hook_updates_global_generation() {
    let previous = rustfs_tls_runtime::load_global_outbound_tls_generation().0;
    crate::runtime_sources::set_test_outbound_tls_generation(previous.wrapping_add(1));
    assert_eq!(rustfs_tls_runtime::load_global_outbound_tls_generation().0, previous.wrapping_add(1));
    crate::runtime_sources::set_test_outbound_tls_generation(previous);
}
