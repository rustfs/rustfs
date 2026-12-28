// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::operation::test_support::TestRequest;
use http::Method;
use proptest::prelude::*;
use rustfs_kms::{KeyState, KeyUsage};

fn etag() -> String {
    format!("\"{}\"", "a".repeat(64))
}

async fn parse(kind: KmsMetadataV5Handler, query: &str, body: Value) -> bool {
    let (_, suffix, _, _) = kind.details();
    let method = if suffix.is_empty() { Method::PATCH } else { Method::POST };
    let path = format!("/rustfs/admin/v5/kmsKeys/a%2Fb%2520{suffix}{query}");
    let mut req = TestRequest::new(method, path)
        .header("content-type", "application/json")
        .body(body.to_string())
        .build();
    let Ok((token, _, _)) = read_metadata_change(kind, &mut req, "a/b%20").await else { return false };
    revision(&token).is_ok()
}

#[tokio::test]
async fn description_edits_bind_the_encoded_name_and_only_accept_the_description_mask() {
    let update = KmsMetadataV5Handler::Update;
    let id = "b953f371-9337-485b-88e7-55ea90ba3143";
    let mask = "?updateMask=description";
    let body = json!({"etag":etag(),"name":"kmsKeys/a%2Fb%2520","description":"changed"});
    assert!(parse(update, mask, body.clone()).await);
    assert!(parse(update, &format!("{mask}&requestId={id}"), body.clone()).await);
    for query in [
        "",
        "?updateMask=tags",
        "?updateMask=description%2Cdescription",
        "?updateMask=description&requestId=bad",
    ] {
        assert!(!parse(update, query, body.clone()).await);
    }
    for (key, wrong) in [
        ("name", json!("kmsKeys/a/b%20")),
        ("name", json!("kmsKeys/a%2Fb%20")),
        ("etag", json!("bad")),
        ("description", json!("x".repeat(8193))),
        ("description", Value::Null),
        ("requestId", json!(id)),
        ("tags", json!([])),
    ] {
        let mut invalid = body.clone();
        invalid[key] = wrong;
        assert!(!parse(update, mask, invalid).await);
    }
}

#[tokio::test]
async fn empty_description_clears_the_value_like_the_legacy_service() {
    let body = json!({"etag":etag(),"name":"kmsKeys/a","description":""});
    let mut req = TestRequest::new(Method::PATCH, "/rustfs/admin/v5/kmsKeys/a?updateMask=description")
        .header("content-type", "application/json")
        .body(body.to_string())
        .build();
    let (_, change, _) = read_metadata_change(KmsMetadataV5Handler::Update, &mut req, "a")
        .await
        .expect("explicit empty description");
    assert!(matches!(change, Change::Description(None)));
}

#[tokio::test]
async fn tags_have_distinct_keys_and_never_change_the_key_identity() {
    let add = KmsMetadataV5Handler::AddTags;
    let remove = KmsMetadataV5Handler::RemoveTags;
    let overlong = "x".repeat(129);
    for invalid in [
        vec![],
        vec!["name"],
        vec![""],
        vec![" "],
        vec!["a\n"],
        vec!["x", "x"],
        vec![&overlong],
    ] {
        let tags = invalid.iter().map(|k| json!({"key":k,"value":"x"})).collect::<Vec<_>>();
        assert!(!parse(add, "", json!({"etag":etag(),"tags":tags})).await);
        assert!(!parse(remove, "", json!({"etag":etag(),"tagKeys":invalid})).await);
    }
    let id = "b953f371-9337-485b-88e7-55ea90ba3143";
    let tags = json!({"etag":etag(),"tags":[{"key":"team","value":"ops"}],"requestId":id});
    assert!(parse(add, "", tags.clone()).await);
    assert!(!parse(add, "?updateMask=tags", tags.clone()).await);
    assert!(!parse(add, "", json!({"requestId":null,"etag":etag(),"tags":tags["tags"]})).await);
    assert!(!parse(add, "", json!({"etag":etag(),"tags":[{"key":"a","value":"a".repeat(257)}]})).await);
    assert!(parse(remove, "", json!({"etag":etag(),"tagKeys":["team"],"requestId":id})).await);
    assert!(!parse(remove, "", tags).await);
    let many = (0..51).map(|n| format!("field-{n}")).collect::<Vec<_>>();
    assert!(validate_keys(many[..50].iter().map(String::as_str)).is_ok());
    assert!(validate_keys(many.iter().map(String::as_str)).is_err());
}

#[test]
fn writes_use_their_own_key_permissions_and_only_return_the_receipt_projection() {
    use KmsMetadataV5Handler::{AddTags, RemoveTags, Update};
    for (edit, expected, audit) in [
        (Update, KmsAction::UpdateKeyDescriptionAction, KmsAdminOperation::UpdateKeyDescription),
        (AddTags, KmsAction::TagResourceAction, KmsAdminOperation::TagResource),
        (RemoveTags, KmsAction::UntagResourceAction, KmsAdminOperation::UntagResource),
    ] {
        let (_, _, actual, operation) = edit.details();
        assert_eq!(actual, expected);
        assert_eq!(operation, audit);
    }
    let mut key = KeyMetadata {
        key_id: "a/b%20".into(),
        key_state: KeyState::Enabled,
        key_usage: KeyUsage::EncryptDecrypt,
        description: Some("not a receipt".into()),
        creation_date: jiff::ZonedDateTime::now(),
        deletion_date: None,
        origin: "KMS".into(),
        key_manager: "CUSTOMER".into(),
        tags: [("private".into(), "label".into()), ("team".into(), "ops".into())].into(),
    };
    let original = metadata_etag(&key).expect("revision");
    assert_eq!(
        receipt(&key).expect("minimal response"),
        json!({"name":"kmsKeys/a%2Fb%2520","state":"ENABLED","etag":original})
    );
    key.tags = [("team".into(), "ops".into()), ("private".into(), "label".into())].into();
    assert_eq!(metadata_etag(&key).expect("same set"), original);
    key.key_state = KeyState::Disabled;
    assert_ne!(metadata_etag(&key).expect("state changed"), original);
    key.key_state = KeyState::Enabled;
    key.key_id = "another".into();
    assert_ne!(metadata_etag(&key).expect("different key"), original);
    assert!(reply(json!({"rejection":"ETAG_MISMATCH"})).is_err());
}

proptest! {
    #[test]
    fn metadata_tokens_and_tag_names_reject_malformed_input(raw in ".{0,150}") {
        let canonical=raw.strip_prefix('"').and_then(|s|s.strip_suffix('"'))
            .is_some_and(|s|s.len()==64 && s.bytes().all(|b|b.is_ascii_digit() || (b'a'..=b'f').contains(&b)));
        prop_assert_eq!(revision(&raw).is_ok(),canonical);
        let accepted=raw!="name" && !raw.trim().is_empty() && raw.len()<=128 && !raw.chars().any(char::is_control);
        prop_assert_eq!(validate_keys([raw.as_str()].into_iter()).is_ok(),accepted);
        prop_assert!(validate_keys([raw.as_str(),raw.as_str()].into_iter()).is_err());
    }
}
