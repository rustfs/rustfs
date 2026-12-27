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

//! Source-text guards over the bucket use-case sources.

/// Production text of this file plus `bucket_usecase/`, where a split moves its methods.
fn bucket_usecase_sources() -> crate::guard_sources::SourceSet {
    crate::guard_sources::SourceSet::production("src/app/bucket_usecase.rs", "src/app/bucket_usecase")
}

/// The one `async fn method` of the set, through its own closing line, so a neighbour of any
/// visibility or a test module can never satisfy a check about it.
fn usecase_method_source<'a>(source: &'a crate::guard_sources::SourceSet, method: &str) -> &'a str {
    source.method_body(method)
}

#[test]
fn bucket_create_and_delete_use_admitted_fresh_tasks() {
    let sources = bucket_usecase_sources();
    let source = &sources;
    for (method, expected_call) in [
        ("execute_create_bucket", "execute_create_bucket_with_mode(envelope, input, false).await"),
        (
            "execute_create_bucket_if_absent",
            "execute_create_bucket_with_mode(envelope, input, true).await",
        ),
    ] {
        let body = usecase_method_source(source, method);
        assert!(body.contains(expected_call), "{method} must use the shared admitted bucket creation path");
    }
    let create_body = usecase_method_source(source, "execute_create_bucket_with_mode");
    let create_body_spaced = create_body.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(
        create_body_spaced.contains("await_bucket_usecase_on_fresh_task(\"bucket creation\""),
        "bucket creation must use bounded detached-task admission"
    );
    let create_body_compact: String = create_body.split_whitespace().collect();
    let create_inner_call: String = "execute_create_bucket_inner(envelope, input, mutation_permit, create_only).await"
        .split_whitespace()
        .collect();
    assert!(
        create_body_compact.contains(&create_inner_call),
        "bucket creation must run its mutation inside the admitted task"
    );
    {
        let method = "execute_delete_bucket";
        let operation = "bucket deletion";
        let inner_call = "execute_delete_bucket_inner(envelope, input).await";
        let body = usecase_method_source(source, method);
        assert!(
            body.contains(&format!("await_bucket_usecase_on_fresh_task(\"{operation}\"")),
            "{method} must use bounded detached-task admission"
        );
        assert!(body.contains(inner_call), "{method} must run its mutation inside the admitted task");
    }
    let create_body = usecase_method_source(source, "execute_create_bucket_inner");
    assert!(
        create_body.contains("notify_bucket_metadata_reload_with_context("),
        "a successful bucket creation must refresh peer metadata caches"
    );
}

const REPLICATION_MUTATION_CALLS: [(&str, &str); 2] = [
    (
        "execute_delete_bucket_replication",
        "self.delete_bucket_replication(envelope, bucket, site_peers, contract).await",
    ),
    (
        "execute_put_bucket_replication",
        "self.put_bucket_replication(envelope, bucket, replication_configuration, site_peers, contract).await",
    ),
];

fn assert_replication_mutation_delegation(source: &crate::guard_sources::SourceSet) {
    for (method, call) in REPLICATION_MUTATION_CALLS {
        let body: String = usecase_method_source(source, method).split_whitespace().collect();
        let call: String = call.split_whitespace().collect();
        assert!(body.contains(call.as_str()), "{method} must await its bucket metadata mutation");
    }
}

#[test]
fn bucket_metadata_config_changes_notify_peer_metadata_reload() {
    let sources = bucket_usecase_sources();
    let source = &sources;
    assert_replication_mutation_delegation(source);
    for (method, operation, scanner_maintenance_change) in [
        ("execute_delete_bucket_policy", "delete bucket policy", false),
        ("execute_put_bucket_policy", "put bucket policy", false),
        ("execute_delete_public_access_block", "delete public access block", false),
        ("execute_put_public_access_block", "put public access block", false),
        ("execute_delete_bucket_lifecycle", "delete bucket lifecycle", true),
        ("execute_put_bucket_lifecycle_configuration", "put bucket lifecycle", true),
        ("execute_put_bucket_versioning", "put bucket versioning", false),
        ("execute_delete_bucket_tagging", "delete bucket tagging", false),
        ("execute_put_bucket_tagging", "put bucket tagging", false),
        ("delete_bucket_replication", "delete bucket replication", true),
        ("put_bucket_replication", "put bucket replication", true),
        ("execute_delete_bucket_cors", "delete bucket cors", false),
        ("execute_put_bucket_cors", "put bucket cors", false),
        ("execute_delete_bucket_encryption", "delete bucket encryption", false),
        ("execute_put_bucket_encryption", "put bucket encryption", false),
        ("execute_put_bucket_notification_configuration", "put bucket notification", false),
    ] {
        let body = usecase_method_source(source, method);
        assert!(
            body.contains("notify_bucket_metadata_reload("),
            "{method} should notify peers to reload cached bucket metadata"
        );
        assert!(
            body.contains(operation),
            "{method} should identify the bucket metadata operation in reload logs"
        );
        let expected_reload = |bucket| {
            format!(
                "notify_bucket_metadata_reload({bucket}, \"{operation}\", request_context, {scanner_maintenance_change}).await;"
            )
        };
        assert!(
            body.contains(&expected_reload("bucket.clone()")) || body.contains(&expected_reload("bucket.to_owned()")),
            "{method} should propagate scanner_maintenance_change={scanner_maintenance_change}"
        );
    }
}

#[test]
fn replication_metadata_reload_guard_rejects_disconnected_mutations() {
    let methods: String = REPLICATION_MUTATION_CALLS
        .iter()
        .map(|(method, call)| format!("    async fn {method}(&self) {{\n        {call};\n    }}\n"))
        .collect();
    let production = format!("impl Usecase {{\n{methods}}}\n");
    let root = crate::guard_sources::fixture_root(&[("src/app/bucket_usecase.rs", &production)]);
    let source =
        crate::guard_sources::SourceSet::production_under(root.path(), "src/app/bucket_usecase.rs", "src/app/bucket_usecase");
    assert_replication_mutation_delegation(&source);

    for (method, call) in REPLICATION_MUTATION_CALLS {
        let broken = production.replacen(call, "self.unrelated().await", 1);
        let broken = format!(
            "{broken}\nimpl Sibling {{\n    async fn unrelated(&self) {{\n        {call};\n    }}\n}}\n#[cfg(test)]\nmod tests {{\n    fn mention() {{ {call}; }}\n}}\n"
        );
        let root = crate::guard_sources::fixture_root(&[("src/app/bucket_usecase.rs", &broken)]);
        let source =
            crate::guard_sources::SourceSet::production_under(root.path(), "src/app/bucket_usecase.rs", "src/app/bucket_usecase");
        let message = crate::guard_sources::panic_message(|| assert_replication_mutation_delegation(&source));
        assert!(message.contains(method), "{message}");
    }
}
