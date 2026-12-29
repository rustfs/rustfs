// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;
use serde_json::json;
const ID: &str = "webhook:primary";

fn fixture(domain: TargetDomain) -> Target {
    let (kind, _, id) = identity(domain, ID).unwrap();
    let mut target = Target::resolve(id).unwrap();
    target.resource = Some(Resource {
        name: format!("{}/{ID}", collection(domain)),
        domain,
        kind,
        arn: (domain == TargetDomain::Notify).then(|| {
            TargetID::new("primary".to_owned(), kind.to_owned())
                .to_arn("test")
                .to_string()
        }),
    });
    target
}

fn update(target: &Target, mask: &str, values: Value) -> S3Result<Edit> {
    let mut body = json!({"name":target.resource.as_ref().unwrap().name,"etag":format!("\"{}\"","a".repeat(64))});
    body.as_object_mut().unwrap().extend(values.as_object().unwrap().clone());
    target.update_target(mask, serde_json::from_value(body).map_err(|_| invalid())?)
}

fn create(target: &Target, data: &str) -> S3Result<Edit> {
    target.create_target(serde_json::from_str(data).map_err(|_| invalid())?)
}

#[test]
fn target_writes_v5_authorize_each_operation_before_reading_provider_configuration() {
    let source = include_str!("../targets.rs");
    let registry = include_str!("../../../admin_v5.rs");
    for resource in ["AuditTarget", "NotificationTarget"] {
        for verb in ["Create", "Update", "Delete"] {
            let handler = format!("{verb}{resource}V5Handler");
            let method = source.split_once(&format!("impl Operation for {handler}")).unwrap().1;
            assert!(
                method
                    .split_once("S3Result<AdminResponse> {")
                    .unwrap()
                    .1
                    .trim_start()
                    .starts_with("let app = authorize(&mut req).await?;")
            );
            assert!(registry.contains(&format!("AdminOperation(&{handler})")));
        }
    }
    assert!(source.contains("Target::authorized(req, id).await?"));
    for verb in ["create", "update"] {
        let method = source.split_once(&format!("async fn {verb}(")).unwrap().1;
        assert!(method.find("resolve(&req,").unwrap() < method.find("read_json_body_with_validated_query(").unwrap());
    }
}

#[test]
fn target_writes_v5_match_the_builtin_domain_and_exact_member() {
    let audit = fixture(TargetDomain::Audit);
    let notify = fixture(TargetDomain::Notify);
    assert_eq!(audit.id, "builtin:webhook:audit:primary");
    assert_eq!(notify.id, "builtin:webhook:notify:primary");
    let raw = "/rustfs/admin/v5/notificationTargets/webhook%3Aprimary+%25%E7%BB%84";
    assert_eq!(member_id(raw, "notificationTargets").unwrap(), "webhook:primary+%组");
    assert!(member_id(raw, "auditTargets").is_err());
    for value in [
        "_",
        "webhook:_",
        "webhook:",
        "webhook:a:b",
        "webhook:a/b",
        "webhook:..",
        "unknown:primary",
    ] {
        assert!(identity(TargetDomain::Notify, value).is_err());
    }
    for t in [audit, notify] {
        let edit=create(&t,r#"{"kind":"webhook","settings":{"endpoint":"https://test.invalid"},"credentials":[{"key":"auth_token","value":"sample"}]}"#).unwrap();
        let resource = t.resource.as_ref().unwrap();
        assert_eq!(
            resource.method(&edit),
            if resource.domain == TargetDomain::Notify {
                "CreateNotificationTarget"
            } else {
                "CreateAuditTarget"
            }
        );
        assert!(create(&t, r#"{"kind":"kafka","settings":{"endpoint":"https://test.invalid"}}"#).is_err());
        assert!(create(&t, r#"{"kind":"webhook","settings":{"endpoint":"a","endpoint":"b"}}"#).is_err());
        assert!(create(&t, r#"{"kind":"webhook","settings":{"endpoint":1}}"#).is_err());
        assert!(create(&t, r#"{"kind":"webhook","settings":{"auth_token":"not-public"}}"#).is_err());
        assert!(
            create(
                &t,
                r#"{"kind":"webhook","settings":{"endpoint":"a"},"credentials":[{"key":"auth_token","value":"***redacted***"}]}"#
            )
            .is_err()
        );
    }
}

#[test]
fn target_writes_v5_masks_bind_each_field_and_boolean_disablement() {
    let target = fixture(TargetDomain::Notify);
    let disabled = update(&target, "enabled", json!({"enabled":false})).unwrap();
    let enabled = update(&target, "enabled", json!({"enabled":true})).unwrap();
    assert!(disabled.disables_only() && !enabled.disables_only());
    assert_ne!(disabled.binding(ID, b"sample").unwrap(), enabled.binding(ID, b"sample").unwrap());
    assert_eq!(target.resource.as_ref().unwrap().method(&disabled), "UpdateNotificationTarget");
    let changes = json!({"settings":{"endpoint":"https://test.invalid"},"credentials":[{"key":"auth_token","value":"sample"}],"enabled":false});
    assert!(update(&target, "settings,enabled,credentials", changes.clone()).is_ok());
    for mask in [
        "*",
        "settings",
        "enabled",
        "enabled,enabled",
        "settings,credentials",
        "settings,credentials,enabled,",
        "settings,credentials,enabled,credentials",
    ] {
        assert!(update(&target, mask, changes.clone()).is_err());
    }
    for (mask, body) in [
        ("enabled", json!({"enabled":null})),
        ("enabled", json!({"enabled":"false"})),
        ("settings", json!({"settings":{}})),
        ("settings", json!({"settings":{"enable":"off"}})),
        ("credentials", json!({"credentials":[]})),
        ("credentials", json!({"credentials":[{"key":"endpoint","value":"secret"}]})),
        ("enabled", json!({"enabled":true,"name":"auditTargets/webhook:primary"})),
        ("enabled", json!({"enabled":true,"etag":"*"})),
    ] {
        assert!(update(&target, mask, body).is_err());
    }
}

#[test]
fn target_writes_v5_replies_are_redacted_and_revisions_bind_source_and_domain() {
    let generation = Uuid::new_v4();
    let audit = fixture(TargetDomain::Audit).resource.unwrap();
    let notify = fixture(TargetDomain::Notify).resource.unwrap();
    let a = audit.response(false, generation).unwrap();
    let n = notify.response(false, generation).unwrap();
    assert_ne!(a["etag"], n["etag"]);
    assert!(a.get("arn").is_none() && n["arn"].is_string());
    assert_eq!(a["settings"], json!({}));
    assert_eq!(n["settings"], json!({}));
    assert_eq!(a["state"], "DISABLED");
    assert_eq!(a["etag"], target_directory_v5::revision(&audit.name, Some(generation), "CONFIG", false));
    assert_ne!(a["etag"], target_directory_v5::revision(&audit.name, Some(generation), "MIXED", false));
    assert_ne!(a["etag"], audit.response(false, Uuid::new_v4()).unwrap()["etag"]);
    assert_ne!(a["etag"], audit.response(true, generation).unwrap()["etag"]);
}

proptest! {
    #[test]
    fn target_writes_v5_reject_duplicate_fields_and_ambiguous_members(value in "[a-zA-Z0-9]{0,120}"){
        let target=fixture(TargetDomain::Notify);
        let raw=format!(r#"{{"kind":"webhook","settings":{{"endpoint":"{value}","endpoint":"other"}}}}"#);
        prop_assert!(create(&target,&raw).is_err());
        let malformed=format!("webhook:primary:{value}");
        prop_assert!(identity(TargetDomain::Notify,&malformed).is_err());
    }
}
