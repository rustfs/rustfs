// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;

fn parsed(body: Value) -> Option<Selection> {
    serde_json::from_slice::<Input>(&serde_json::to_vec(&body).unwrap())
        .ok()?
        .validate("deletion-test")
        .ok()
}

#[test]
fn deletion_never_expands_an_exact_key_or_a_selection() {
    let exact = json!({"scope":"EXACT","object":"photos","confirm":true,"allVersions":false});
    let Some(Selection::Items(items)) = parsed(exact.clone()) else {
        panic!("expected an exact selection")
    };
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].object, "photos");
    let mut all = exact.clone();
    all["allVersions"] = json!(true);
    assert!(matches!(parsed(all.clone()),Some(Selection::Scan{prefix,exact:true,versions:true}) if prefix=="photos"));
    all["versionId"] = json!("null");
    assert!(parsed(all).is_none());
    for (field, value) in [
        ("confirm", json!(false)),
        ("allVersions", Value::Null),
        ("versionId", Value::Null),
        ("prefix", json!("photos/")),
        ("bindingEtag", json!("old")),
        ("versionId", json!(Uuid::nil())),
    ] {
        let mut bad = exact.clone();
        bad[field] = value;
        assert!(parsed(bad).is_none());
    }
    let prefix = |value: &str| json!({"scope":"PREFIX","prefix":value,"confirm":true,"allVersions":false});
    for invalid in ["", "/", "///", "photos", "dir\n/"] {
        assert!(parsed(prefix(invalid)).is_none());
    }
    assert!(matches!(
        parsed(prefix("photos/")),
        Some(Selection::Scan {
            exact: false,
            versions: false,
            ..
        })
    ));
}

#[test]
fn deletion_selection_requires_distinct_named_items_and_enforces_the_limit() {
    let selected = |objects: Value| json!({"scope":"SELECTION","objects":objects,"allVersions":false,"confirm":true});
    for invalid in [
        json!([]),
        json!([["a"]]),
        json!([{"object":"a","versionId":null}]),
        json!([{"object":"a","bucket":"elsewhere"}]),
        json!([{"prefix":"a/"}]),
        json!([{"object":"a"},{"object":"a"}]),
    ] {
        assert!(parsed(selected(invalid)).is_none());
    }
    let mut items: Vec<Value> = (0..1000).map(|index| json!({"object":format!("item-{index}")})).collect();
    let good = selected(json!(items));
    assert!(matches!(parsed(good.clone()),Some(Selection::Items(items)) if items.len()==1000));
    let mut kv = good;
    kv["bindingEtag"] = json!("binding");
    assert!(parsed(kv).is_none());
    items.push(json!({"object":"extra"}));
    assert!(parsed(selected(json!(items))).is_none());
    for malformed in [
        r#"{"scope":"EXACT","object":"x","object":"y","confirm":true,"allVersions":false}"#,
        r#"{"scope":"SELECTION","objects":[{"object":"x","object":"y"}],"confirm":true,"allVersions":false}"#,
        r#"{"scope":"EXACT","scope":"PREFIX","object":"x","confirm":true,"allVersions":false}"#,
    ] {
        assert!(serde_json::from_str::<Input>(malformed).is_err());
    }
}

#[test]
fn kv_deletion_only_selects_exact_distinct_unversioned_keys() {
    let tag = format!("\"{}\"", "f".repeat(64));
    let make = |items: Value| json!({"scope":"SELECTION","objects":items,"bindingEtag":tag,"confirm":true,"allVersions":false});
    let original = "目录/中文+A%2F: live";
    let valid = make(json!([{"object":original},{"object":"raw/child"}]));
    assert!(matches!(parsed(valid.clone()),Some(Selection::Items(items)) if items.len()==2 && items[0].object==original));
    for key in ["", "/", "dir/", "/entry", "a//b", "a/../b", "a/./b", "a\u{0}b", "a\tb"] {
        assert!(parsed(make(json!([{"object":key}]))).is_none(), "{key:?}");
    }
    for items in [
        json!([{"object":"k","versionId":"null"}]),
        json!([{"object":"k","versionId":Uuid::new_v4()}]),
        json!([{"object":"k"},{"object":"k"}]),
        json!([{"object":"k","bucket":"elsewhere"}]),
        json!([{"object":"k"},{"prefix":"dir/"}]),
    ] {
        assert!(parsed(make(items)).is_none());
    }
    for (key, value) in [
        ("scope", json!("PREFIX")),
        ("scope", json!("EXACT")),
        ("bindingEtag", Value::Null),
        ("bindingEtag", json!("unquoted")),
        ("allVersions", json!(true)),
        ("confirm", json!(false)),
    ] {
        let mut bad = valid.clone();
        bad[key] = value;
        assert!(parsed(bad).is_none());
    }
}

proptest! {
    #[test]
    fn deletion_explicit_version_never_falls_back_to_current(id in ".{0,73}"){
        let body=json!({"scope":"EXACT","object":"a","versionId":id,"allVersions":false,"confirm":true});
        let valid=id=="null"||Uuid::parse_str(&id).is_ok_and(|v|!v.is_nil()&&v.to_string()==id);
        let result=parsed(body);
        prop_assert_eq!(result.is_some(),valid);
        if let Some(Selection::Items(items))=result{
            prop_assert_eq!(items[0].version_id.as_deref(),Some(id.as_str()));
        }
    }

    #[test]
    fn prefix_scope_never_covers_the_root(prefix in ".{0,75}"){
        if !prefix.ends_with('/')||prefix.trim_matches('/').is_empty(){
            let result=parsed(json!({"scope":"PREFIX","prefix":prefix,"confirm":true,"allVersions":true}));
            prop_assert!(result.is_none());
        }
    }
}
