// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;

fn change(value: Value) -> S3Result<Change> {
    let mut change: Change = serde_json::from_value(value).map_err(|_| s3_error!(InvalidArgument))?;
    change.normalize()?;
    Ok(change)
}

fn record() -> UserAccessRecord {
    UserAccessRecord {
        status: AccountStatus::Disabled,
        direct: PolicyBindingRecord {
            principal_revision: [1; 16],
            mapping_revision: Some([2; 16]),
            policies: vec!["readonly".into()],
            edit_at: time::OffsetDateTime::UNIX_EPOCH,
        },
        groups: vec!["one".into(), "two".into()],
    }
}

/// With a time of its own the removal could be older than what it removes on a peer, which would ignore it.
#[test]
fn clearing_the_policies_tells_the_peers_the_time_of_the_record() {
    let mut direct = record().direct;
    direct.edit_at = time::OffsetDateTime::now_utc() + time::Duration::hours(1);
    let removal = cleared_assignment("example", &direct).expect("stored assignment");
    assert_eq!(removal.user, "example");
    assert_eq!((removal.principal, removal.mapping), ([1; 16], Some([2; 16])));
    assert_eq!(removal.started, direct.edit_at);
    direct.mapping_revision = None;
    assert!(cleared_assignment("example", &direct).is_none());
}

#[test]
fn set_user_access_binds_identity_policies_memberships_and_deployment() {
    let deployment = Uuid::new_v4();
    let mut current = record();
    let tag = access_etag(deployment, "example", &current);
    assert!(valid_etag(&tag));
    let mut user = User::basic("example".into(), AccountStatus::Disabled);
    user.etag = Some(user_etag(deployment, "example", [1; 16]));
    let groups = ["groups/one".into(), "groups/two".into()];
    let policies = ["policies/readonly".into()];
    assert_eq!(matching_revision(deployment, &user, &groups, &policies, &current), Some(tag.clone()));
    assert!(matching_revision(deployment, &user, &groups, &[], &current).is_none());
    assert!(matching_revision(deployment, &user, &[], &policies, &current).is_none());
    assert_ne!(tag, access_etag(Uuid::new_v4(), "example", &current));
    assert_ne!(tag, access_etag(deployment, "other", &current));
    current.direct.principal_revision = [4; 16];
    assert!(matching_revision(deployment, &user, &groups, &policies, &current).is_none());
    assert_ne!(tag, access_etag(deployment, "example", &current));
    current = record();
    current.direct.mapping_revision = Some([3; 16]);
    assert_ne!(tag, access_etag(deployment, "example", &current));
    current = record();
    current.groups.pop();
    assert_ne!(tag, access_etag(deployment, "example", &current));
}

#[test]
fn set_user_access_distinguishes_omission_and_clear_before_admission() {
    let tag = access_etag(Uuid::new_v4(), "example", &record());
    assert_eq!(change(json!({"etag":tag,"policies":[]})).unwrap().policies, Some(vec![]));
    let selected =
        change(json!({"etag":tag,"addGroups":["groups/second","groups/first"],"removeGroups":["groups/old"]})).unwrap();
    assert_eq!(selected.add_groups, ["first", "second"]);
    assert!(selected.policies.is_none());
    for bad in [
        json!({"etag":tag}),
        json!({"etag":"bad","policies":[]}),
        json!({"etag":tag,"policies":null}),
        json!({"etag":tag,"policies":["policies/a","policies/a"]}),
        json!({"etag":tag,"policies":["policies/a,b"]}),
        json!({"etag":tag,"addGroups":["groups/a"],"removeGroups":["groups/a"]}),
        json!({"etag":tag,"addGroups":["groups/a","groups/a"]}),
        json!({"etag":tag,"addGroups":["groups/../invalid"]}),
        json!({"etag":tag,"removeGroups":null}),
        json!({"etag":tag,"policies":[],"requestId":null}),
        json!({"etag":tag,"policies":[],"unknown":true}),
        json!({"etag":tag,"policies":[],"requestId":Uuid::nil()}),
    ] {
        assert!(change(bad).is_err());
    }
}

proptest! {
    #[test]
    fn set_user_access_limits_both_directions_together(add in 0..=101usize, remove in 0..=101usize) {
        let tag=access_etag(Uuid::new_v4(),"example",&record());
        let additions=(0..add).map(|i|format!("groups/a{i}")).collect::<Vec<_>>();
        let removals=(0..remove).map(|i|format!("groups/b{i}")).collect::<Vec<_>>();
        let input=json!({"etag":tag,"addGroups":additions,"removeGroups":removals});
        prop_assert_eq!(change(input).is_ok(),(1..=100).contains(&(add+remove)));
    }
}
