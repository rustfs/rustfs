// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::{
    groups_v5::batch::parse_operation, operation_cancel_v5::parse_target, operation_claims_v5::CancelTarget,
};
use proptest::prelude::*;
use rustfs_s3_types::s3_error;
use serde_json::{Value, json};

fn tag() -> String {
    format!("\"{}\"", "a".repeat(64))
}

fn normalize(kind: Kind, rows: Value) -> S3Result<[u8; 32]> {
    let mut body: Batch =
        serde_json::from_value(json!({"requestId":Uuid::new_v4(),"requests":rows})).map_err(|_| s3_error!(InvalidArgument))?;
    Ok(body.normalize(kind)?.1)
}

#[tokio::test]
async fn principal_batches_confirm_changes_only_after_express_publication() {
    async fn unexpected() -> S3Result<()> {
        panic!("an unchanged or rejected commit must not publish")
    }
    assert_eq!(
        confirm_change::<()>(Err(IamError::IAMActionNotAllowed), false, unexpected()).await,
        Outcome::Unconfirmed
    );
    assert_eq!(confirm_change(Ok(()), false, unexpected()).await, Outcome::Succeeded);
    let mut published = false;
    let unresolved = confirm_change::<()>(Err(IamError::NoSuchUser("readback".into())), true, async {
        published = true;
        Ok(())
    })
    .await;
    assert!(published);
    assert_eq!(unresolved, Outcome::Unconfirmed);
    assert_eq!(
        confirm_change(Ok(()), true, async { Err(s3_error!(ServiceUnavailable)) }).await,
        Outcome::Unconfirmed
    );
    assert_eq!(confirm_change(Ok(()), true, async { Ok(()) }).await, Outcome::Succeeded);
}

#[test]
fn principal_batches_validate_every_item_before_admitting_any() {
    for kind in [Kind::DeleteUsers, Kind::DeleteServiceAccounts] {
        let row = |n: usize| json!({"name":format!("{}/test{n}",kind.target()),"etag":tag()});
        for count in [0, 1, 100, 101] {
            let rows = Value::Array((0..count).map(row).collect());
            assert_eq!(normalize(kind, rows).is_ok(), matches!(count, 1 | 100));
        }
        for bad in [
            row(1),
            json!(null),
            json!(["users/test", tag()]),
            json!({"name":"groups/name","etag":tag()}),
            json!({"name":format!("{}/other",kind.target()),"etag":null}),
            json!({"name":format!("{}/alias/path",kind.target()),"etag":tag()}),
            json!({"name":format!("{}/{}",kind.target(),"x".repeat(256)),"etag":tag()}),
            json!({"name":format!("{}/other",kind.target()),"etag":tag(),"requestId":Uuid::new_v4()}),
            json!({"name":format!("{}/other",kind.target()),"etag":"invalid"}),
        ] {
            assert!(normalize(kind, json!([row(1), bad])).is_err());
        }
        assert_ne!(
            normalize(kind, json!([row(1), row(2)])).unwrap(),
            normalize(kind, json!([row(2), row(1)])).unwrap()
        );
        let mut bad: Batch =
            serde_json::from_value(json!({"requestId":Uuid::new_v4().simple().to_string(),"requests":[row(1)]})).unwrap();
        assert!(bad.normalize(kind).is_err());
    }
    assert!(normalize(Kind::DeleteServiceAccounts, json!([{"name":"users/alice","etag":tag()}])).is_err());
    assert!(normalize(Kind::DeleteUsers, json!([{"name":"serviceAccounts/alice","etag":tag()}])).is_err());
}

#[test]
fn binding_batches_require_explicit_complete_sets_and_bind_order_and_revision() {
    let run = |rows| normalize(Kind::ReplaceBindings, rows);
    let row = |principal: &str, policies: Value| json!({"principal":principal,"policies":policies,"etag":tag()});
    let group = row("groups/demo", json!(["policies/a", "policies/b"]));
    let reverse = row("groups/demo", json!(["policies/b", "policies/a"]));
    let clear = row("users/demo", json!([]));
    let digest = run(json!([group, clear])).unwrap();
    assert_eq!(digest, run(json!([reverse, clear])).unwrap());
    assert_ne!(digest, run(json!([clear, group])).unwrap());
    let mut stale = clear;
    stale["etag"] = json!(format!("\"{}\"", "b".repeat(64)));
    assert_ne!(digest, run(json!([group, stale])).unwrap());
    for bad in [
        reverse,
        json!({"principal":"users/test","etag":tag()}),
        row("users/test", json!(null)),
        row("users/test", json!(["policies/a", "policies/a"])),
        row("ldap/unknown", json!([])),
        row("users/test", json!(["bad"])),
        json!({"principal":"groups/team","policies":[],"etag":tag(),"requestId":Uuid::new_v4()}),
        json!({"name":"users/demo","etag":tag()}),
    ] {
        assert!(run(json!([group, bad])).is_err());
    }
}

#[test]
fn principal_batch_errors_separate_dependencies_conflicts_and_lost_confirmations() {
    assert_eq!(failed(IamError::UserInUse), Outcome::InUse);
    assert_eq!(failed(IamError::UserRevisionMismatch), Outcome::Conflict);
    assert_eq!(failed(IamError::PolicyRevisionMismatch), Outcome::Conflict);
    assert_eq!(failed(IamError::IAMActionNotAllowed), Outcome::Denied);
    assert_eq!(failed(IamError::NoSuchUser("missing".into())), Outcome::NotFound);
}

proptest! {
    #[test]
    fn principal_batch_operation_names_never_accept_aliases(suffix in "[A-Za-z0-9/%._:-]{1,30}") {
        let id=Uuid::new_v4();
        for kind in [Kind::DeleteUsers,Kind::DeleteServiceAccounts,Kind::ReplaceBindings] {
            let name=format!("{}{id}",kind.prefix());
            prop_assert_eq!(parse_operation(&name),Some((kind,id)));
            prop_assert_eq!(parse_target(&name),Some(CancelTarget::PrincipalBatch(kind,id)));
            let bad=format!("{name}{suffix}");
            prop_assert!(parse_target(&bad).is_none());
        }
    }

    #[test]
    fn principal_batch_parser_rejects_extra_fields(field in "[a-z]{1,20}") {
        let mut item=json!({"name":"users/one","etag":tag()});
        item[format!("extra{field}")]=json!(true);
        let rows=json!([item]);
        prop_assert!(normalize(Kind::DeleteUsers,rows).is_err());
    }
}
