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
        assert!(
            usecase_method_source(source, "execute_delete_bucket")
                .contains("execute_delete_bucket_with_binding(envelope, input, None).await")
        );
        let method = "execute_delete_bucket_with_binding";
        let operation = "bucket deletion";
        let inner_call = "execute_delete_bucket_inner(envelope, input, binding).await";
        let body = usecase_method_source(source, method);
        assert!(
            body.contains(&format!("await_bucket_usecase_on_fresh_task(\"{operation}\"")),
            "{method} must use bounded detached-task admission"
        );
        assert!(body.contains(inner_call), "{method} must run its mutation inside the admitted task");
    }
    // The peer queue may refuse a reservation before any destructive work.
    let deletion = usecase_method_source(source, "execute_delete_bucket_inner");
    let reserve = deletion.find("prepare_site_replication_delete_bucket(").unwrap();
    let purge = deletion.find("before_delete_checked(").unwrap();
    let remove = deletion
        .find("delete_bucket_with_notification_under_publication_lock(")
        .unwrap();
    assert!(reserve < purge && purge < remove);
    assert!(deletion[remove..].contains("cancel_site_replication_delete_bucket(intent).await"));
    let create_body = usecase_method_source(source, "execute_create_bucket_inner");
    assert!(
        create_body.contains("notify_bucket_metadata_reload_with_context("),
        "a successful bucket creation must refresh peer metadata caches"
    );
}

const METHOD_DELEGATIONS: &[(&str, &str)] = &[
    (
        "execute_delete_bucket_replication",
        "self.delete_bucket_replication(envelope, bucket, site_peers, contract).await",
    ),
    (
        "execute_put_bucket_replication",
        "self.put_bucket_replication(envelope, bucket, replication_configuration, site_peers, contract).await",
    ),
    (
        "execute_delete_bucket_policy",
        "publish_bucket_policy(bucket, None, None, request_context).await",
    ),
    (
        "execute_put_bucket_policy",
        "publish_bucket_policy(bucket, Some(policy.document), None, request_context).await",
    ),
    (
        "execute_delete_bucket_cors",
        "publish_bucket_cors(bucket, None, updated, request_context).await",
    ),
    (
        "execute_put_bucket_cors",
        "publish_bucket_cors(bucket, Some(document), updated, request_context).await",
    ),
    (
        "execute_delete_bucket_tagging",
        "publish_bucket_tagging(bucket, None, updated, request_context).await",
    ),
    (
        "execute_put_bucket_tagging",
        "publish_bucket_tagging(bucket, Some(tags), updated, request_context).await",
    ),
    (
        "execute_put_bucket_versioning",
        "publish_versioning_configuration(bucket, item, request_context, None).await",
    ),
];

const FUNCTION_DELEGATIONS: &[(&str, &str)] = &[
    (
        "replace_bucket_policy",
        "publish_bucket_policy(bucket, document, Some(updated), envelope.request_context().cloned()).await",
    ),
    (
        "replace_bucket_cors",
        "publish_bucket_cors(bucket, document, updated, envelope.request_context().cloned()).await",
    ),
    (
        "replace_bucket_tags",
        "publish_bucket_tagging(bucket, tags, updated, envelope.request_context().cloned()).await",
    ),
    (
        "replace_bucket_versioning_status",
        "publish_versioning_configuration(bucket, item, envelope.request_context().cloned(), context).await",
    ),
];

fn assert_mutation_delegation(source: &crate::guard_sources::SourceSet) {
    let methods = METHOD_DELEGATIONS
        .iter()
        .map(|&(name, call)| (name, source.method_body(name), call));
    let functions = FUNCTION_DELEGATIONS
        .iter()
        .map(|&(name, call)| (name, source.function_body(name), call));
    for (name, body, call) in methods.chain(functions) {
        let body: String = body.split_whitespace().collect();
        let call: String = call.split_whitespace().collect();
        assert!(body.contains(call.as_str()), "{name} must await its bucket metadata mutation");
    }
}

fn assert_publication(source: &crate::guard_sources::SourceSet, publisher: &str, expected: &str) {
    let normalize = |text: &str| text.split_whitespace().collect::<Vec<_>>().join(" ");
    let body = normalize(source.function_body(publisher));
    assert!(
        body.contains(&normalize(expected)),
        "{publisher} must reload peers with the corresponding operation and scanner flag"
    );
}

fn assert_document_publication(
    source: &crate::guard_sources::SourceSet,
    publisher: &str,
    kind: &str,
    value: &str,
    context: &str,
) {
    let expected = format!(
        r#"let operation = if {value}.is_some() {{
                "put bucket {kind}"
            }} else {{
                "delete bucket {kind}"
            }};
            notify_bucket_metadata_reload(bucket.to_owned(), operation, {context}, false).await;"#
    );
    assert_publication(source, publisher, &expected);
}

fn assert_reload_publishers(source: &crate::guard_sources::SourceSet) {
    for (publisher, kind, value, context) in [
        ("publish_bucket_policy", "policy", "document", "request_context"),
        ("publish_bucket_cors", "cors", "document", "request_context"),
        ("publish_bucket_tagging", "tagging", "tags", "request_context"),
        (
            "replace_bucket_encryption",
            "encryption",
            "document",
            "envelope.request_context().cloned()",
        ),
    ] {
        assert_document_publication(source, publisher, kind, value, context);
    }
    assert_publication(
        source,
        "publish_versioning_configuration",
        r#"notify_bucket_metadata_reload_with_context(bucket.to_owned(), "put bucket versioning", request_context, false, context).await;"#,
    );
    assert_publication(
        source,
        "replace_bucket_standard_lifecycle",
        r#"let operation = if is_clear {
            "delete bucket lifecycle"
        } else {
            "put bucket lifecycle"
        };
        notify_bucket_metadata_reload_with_context(
            bucket.to_owned(), operation, request_context.clone(), true, Some(context.clone()),
        )
        .await;"#,
    );
    assert_publication(
        source,
        "notify_bucket_metadata_reload",
        "notify_bucket_metadata_reload_with_context(bucket, operation, request_context, scanner_maintenance_change, None)",
    );
    let reload = "notify_bucket_metadata_reload_with_context";
    assert_publication(
        source,
        reload,
        "record_local_scanner_maintenance_reload(&bucket, scanner_maintenance_change);",
    );
    assert_publication(
        source,
        reload,
        "if scanner_maintenance_change {
            notification_sys.load_bucket_metadata_for_scanner_maintenance(&bucket).await
        } else {
            notification_sys.load_bucket_metadata(&bucket).await
        }",
    );
}

#[test]
fn bucket_metadata_config_changes_notify_peer_metadata_reload() {
    let sources = bucket_usecase_sources();
    let source = &sources;
    assert_mutation_delegation(source);
    assert_reload_publishers(source);
    for (method, operation, scanner_maintenance_change) in [
        ("execute_delete_public_access_block", "delete public access block", false),
        ("execute_put_public_access_block", "put public access block", false),
        ("execute_delete_bucket_lifecycle", "delete bucket lifecycle", true),
        ("execute_put_bucket_lifecycle_configuration", "put bucket lifecycle", true),
        ("delete_bucket_replication", "delete bucket replication", true),
        ("put_bucket_replication", "put bucket replication", true),
        ("execute_delete_bucket_encryption", "delete bucket encryption", false),
        ("execute_put_bucket_encryption", "put bucket encryption", false),
        ("execute_delete_bucket_notification_configuration", "delete bucket notification", false),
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
    let methods: String = METHOD_DELEGATIONS
        .iter()
        .map(|(method, call)| format!("    async fn {method}(&self) {{\n        {call};\n    }}\n"))
        .collect();
    let functions: String = FUNCTION_DELEGATIONS
        .iter()
        .map(|(name, call)| format!("async fn {name}() {{\n    {call};\n}}\n"))
        .collect();
    let production = format!("impl Usecase {{\n{methods}}}\n{functions}");
    let root = crate::guard_sources::fixture_root(&[("src/app/bucket_usecase.rs", &production)]);
    let source =
        crate::guard_sources::SourceSet::production_under(root.path(), "src/app/bucket_usecase.rs", "src/app/bucket_usecase");
    assert_mutation_delegation(&source);

    for &(method, call) in METHOD_DELEGATIONS.iter().chain(FUNCTION_DELEGATIONS) {
        let broken = production.replacen(call, "self.unrelated().await", 1);
        let broken = format!(
            "{broken}\nimpl Sibling {{\n    async fn unrelated(&self) {{\n        {call};\n    }}\n}}\n#[cfg(test)]\nmod tests {{\n    fn mention() {{ {call}; }}\n}}\n"
        );
        let root = crate::guard_sources::fixture_root(&[("src/app/bucket_usecase.rs", &broken)]);
        let source =
            crate::guard_sources::SourceSet::production_under(root.path(), "src/app/bucket_usecase.rs", "src/app/bucket_usecase");
        let message = crate::guard_sources::panic_message(|| assert_mutation_delegation(&source));
        assert!(message.contains(method), "{message}");
    }
}

#[test]
fn metadata_reload_guard_rejects_disconnected_or_mislabeled_publications() {
    let production = bucket_usecase_sources();
    let publisher = "publish_bucket_policy";
    let original = production.function_body(publisher);
    let sibling = original.replacen(publisher, "unrelated", 1);
    for (from, to) in [
        ("notify_bucket_metadata_reload(", "unrelated("),
        ("document.is_some()", "document.is_none()"),
        ("delete bucket policy", "put bucket policy"),
        ("request_context, false", "request_context, true"),
    ] {
        let broken = original.replacen(from, to, 1);
        let text = format!("{broken}\n{sibling}\n");
        let root = crate::guard_sources::fixture_root(&[("src/app/bucket_usecase.rs", &text)]);
        let source =
            crate::guard_sources::SourceSet::production_under(root.path(), "src/app/bucket_usecase.rs", "src/app/bucket_usecase");
        let message = crate::guard_sources::panic_message(|| {
            assert_document_publication(&source, publisher, "policy", "document", "request_context");
        });
        assert!(message.contains(publisher), "{message}");
    }
}
