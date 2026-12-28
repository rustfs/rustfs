// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::super::tests::fixture_job;
use super::*;
use proptest::prelude::*;

fn create() -> Value {
    json!({
        "name": "buckets/photos/migration", "etag": format!("\"{}\"","0".repeat(64)),
        "source": {"provider":"S3","bucket":"archive","endpoint":"https://archive.example.org","pathStyle":"PATH"},
        "credentials": {"accessKey":"source-access","secretKey":"source-secret","sessionToken":"source-session"},
        "filter":{"prefix":"photos/"},
    })
}

fn parse(value: Value) -> Update {
    serde_json::from_value(value).expect("valid migration fields")
}

fn row() -> BucketMetadata {
    let mut row = BucketMetadata::new("photos");
    row.bucket_incarnation_id = Uuid::new_v4();
    row
}

#[test]
fn migration_masks_and_source_credentials_are_exact() {
    let body = parse(create());
    body.validate("photos", "credentials,filter,source")
        .expect("all supplied fields");
    assert!(body.validate("other", "credentials,filter,source").is_err());
    for mask in [
        "",
        "source",
        "source,credentials,filter,",
        "source,credentials,filter,filter",
        "source,credentials, filter",
        "source,credentials,filter,policy",
        "source,credentials,filter,unknown",
    ] {
        assert!(body.validate("photos", mask).is_err());
    }
    let config = body.apply(None).expect("create");
    let mut fields = json!({"name":"buckets/photos/migration","etag":"unused","enabled":false});
    assert!(parse(fields.clone()).apply(None).is_err());
    let changed = parse(fields.clone()).apply(Some(config.clone())).expect("change enabled");
    assert!(!changed.enabled);
    assert_eq!(changed.source, config.source);
    assert_eq!(changed.filter, config.filter);
    fields["source"] = create()["source"].clone();
    let preserved = parse(fields.clone()).apply(Some(config.clone())).expect("unchanged source");
    assert_eq!(preserved.source, config.source);
    fields["source"]["endpoint"] = json!("https://different.example.org");
    assert!(parse(fields.clone()).apply(Some(config.clone())).is_err());
    let before = digest(&parse(fields.clone())).expect("digest omitted");
    fields["credentials"] = Value::Null;
    assert_ne!(before, digest(&parse(fields.clone())).expect("digest explicit clear"));
    let moved = parse(fields).apply(Some(config)).expect("explicit anonymous access");
    assert!(moved.source.credentials.is_none());
}

#[test]
fn migration_rejects_unknown_fields_positional_arrays_and_cross_provider_secrets() {
    for (field, bad) in [
        ("enabled", json!(null)),
        ("filter", json!(["photos/", ""])),
        ("policy", json!({"unknown":true})),
        ("source", json!({"provider":"S3","bucket":"archive","credentials":{}})),
        ("source", json!({"provider":"UNKNOWN","bucket":"archive"})),
        ("source", json!({"provider":"S3","bucket":"archive","options":{"accountKey":"bad"}})),
        ("credentials", json!({"session":"not-defined"})),
        ("credentials", json!([])),
        ("extra", json!(false)),
    ] {
        let mut fields = create();
        fields[field] = bad;
        assert!(serde_json::from_value::<Update>(fields).is_err(), "accepted unexpected {field}");
    }
    let mut body = create();
    body["credentials"] = json!({"serviceAccountJson":"wrong type"});
    assert!(parse(body).apply(None).is_err());
    assert!(serde_json::from_str::<Reset>(r#"{"etag":"a","etag":"b"}"#).is_err());
    assert!(serde_json::from_str::<Start>(r#"{"etag":"a","runId":"other"}"#).is_err());
    assert!(serde_json::from_str::<Start>(r#"{"etag":"a","requestId":null}"#).is_err());
    for query in [
        "updateMask=enabled&updateMask=source",
        "validateOnly=false",
        "updateMask=enabled&x=x",
        "updateMask=enabled&validateOnly=1",
    ] {
        assert!(parse_query::<Query>(Some(query)).is_err());
    }
}

#[test]
fn migration_read_revisions_distinguish_status_config_and_recreation_without_disclosing_credentials() {
    let mut row = row();
    let first = config_etag(&row);
    let absent = current_configuration(&row, None).expect("empty config");
    assert_eq!(absent["configured"], false);
    assert_eq!(absent["credentialsConfigured"], false);
    assert_eq!(absent["etag"], first);
    let config = parse(create()).apply(None).expect("configure");
    let mut job = fixture_job();
    row.on_demand_migration_config_updated_at = job.config_updated_at;
    row.on_demand_migration_config_json = config.to_json().expect("encode");
    let settings = current_configuration(&row, Some(&config)).expect("read settings");
    assert_eq!(settings["credentialsConfigured"], true);
    assert_eq!(settings["source"]["pathStyle"], "PATH");
    for value in ["source-access", "source-secret", "source-session"] {
        assert!(!settings.to_string().contains(value));
    }
    let saved = config_etag(&row);
    assert_ne!(first, saved);
    let idle = status_etag(&row, None, true);
    assert_ne!(idle, saved);
    assert_ne!(idle, status_etag(&row, None, false));
    let initial = status_etag(&row, Some(&job), true);
    assert_ne!(idle, initial);
    job.job_id = Uuid::new_v4();
    assert_ne!(initial, status_etag(&row, Some(&job), true));
    let before = status_etag(&row, Some(&job), true);
    job.updated_at += time::Duration::seconds(1);
    assert_ne!(before, status_etag(&row, Some(&job), true));
    assert_eq!(saved, config_etag(&row));
    row.bucket_incarnation_id = Uuid::new_v4();
    assert_ne!(saved, config_etag(&row));
    job.config_updated_at += time::Duration::seconds(1);
    assert_eq!(status_etag(&row, Some(&job), true), status_etag(&row, None, true));
}

#[test]
fn start_maps_legacy_modes_without_confusing_preview_and_dry_run() {
    let input: Start = serde_json::from_value(json!({"etag":"test"})).expect("defaults");
    assert_eq!(input.request().expect("default mode"), BackfillRequest::default());
    let input: Start =
        serde_json::from_value(json!({"etag":"test","prefix":"a","skipExisting":false,"dryRun":true})).expect("parameters");
    let request = input.request().expect("backfill");
    assert_eq!(request.skip_existing, SkipExisting::EtagOrSize);
    assert!(request.dry_run);
    assert_eq!(request.prefix.as_deref(), Some("a"));
    let id = Uuid::new_v4().to_string();
    assert!(request_id(Some(&id)).expect("valid request").is_some());
    for value in [
        "",
        "00000000-0000-0000-0000-000000000000",
        "8e0513ac-fb80-174e-be5a-b6c87e08cec0",
        "bad",
    ] {
        assert!(request_id(Some(value)).is_err());
    }
}

proptest! {
    #[test]
    fn migration_mask_matches_each_field_once(mask in ".{0,96}") {
        let accepted=parse(create()).validate("photos",&mask).is_ok();
        let mut fields=mask.split(',').collect::<Vec<_>>();
        fields.sort_unstable();
        prop_assert_eq!(accepted,fields==["credentials","filter","source"]);
    }

    #[test]
    fn backfill_prefix_limit_is_measured_in_bytes(count in 0..600usize) {
        let start:Start=serde_json::from_value(json!({"etag":"test","prefix":"相".repeat(count)})).expect("string prefix");
        prop_assert_eq!(start.request().is_ok(),count*3<=1024);
    }
}
