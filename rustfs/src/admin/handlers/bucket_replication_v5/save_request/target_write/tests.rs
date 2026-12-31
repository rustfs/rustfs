// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::super::{BucketTargetType, BucketTargets, ReplicaRepairEndpoint, parse_replication, target_etag};
use super::*;
use proptest::prelude::*;
use serde_json::json;

const ARN: &str = "arn:rustfs:replication::remote:destination";

fn patch(row: &BucketMetadata) -> Input {
    serde_json::from_value(json!({
        "name":format!("buckets/source/replicationTargets/{ARN}"),
        "etag":target_etag(row, ARN),
        "options":{"replicationSync":true},
    }))
    .unwrap()
}

#[test]
fn independent_target_write_requires_a_named_input_and_an_exact_mask() {
    let row = BucketMetadata::new("source");
    let update = |mask| patch(&row).destination("source", Some(ARN.to_owned()), mask);
    assert!(update(Some("options")).is_ok());
    for mask in [
        None,
        Some(""),
        Some("credentials"),
        Some("options,options"),
        Some("options,source"),
        Some("options.replicationSync"),
    ] {
        assert!(update(mask).is_err());
    }
    assert!(
        patch(&row)
            .destination("other", Some(ARN.to_owned()), Some("options"))
            .is_err()
    );
    assert!(patch(&row).destination("source", None, None).is_err());
    for body in [
        json!({"source": ["S3","https://s3.example","destination"]}),
        json!({"name":null}),
        json!({"etag":null}),
        json!({"options":null}),
        json!({"credentials":null}),
        json!({"options":{"adminDeploymentId":"untrusted"}}),
        json!({"requestId":Uuid::new_v4()}),
    ] {
        assert!(serde_json::from_value::<Input>(body).is_err());
    }
    for query in [
        "target=other",
        "updateMask=options&updateMask=source",
        "validateOnly=1",
        "validateOnly=true&validateOnly=false",
    ] {
        assert!(parse_query::<Query>(Some(query)).is_err());
    }
    assert!(parse_query::<Query>(Some("validateOnly=true")).unwrap().validate_only);
    assert!(!parse_query::<Query>(None).unwrap().validate_only);
}

#[test]
fn site_binding_requires_an_existing_target_and_fresh_credentials() {
    let row = BucketMetadata::new("source");
    let mut input = patch(&row);
    input.bind_site = Some(format!("replicationSites/{}", Uuid::new_v4()));
    assert!(input.destination("source", Some(ARN.to_owned()), Some("options")).is_err());
    let input: Input = serde_json::from_value(json!({
        "bindSite":format!("replicationSites/{}", Uuid::new_v4()),
        "source":{"provider":"S3","endpoint":"https://remote.test","bucket":"destination"},
        "credentials":{"accessKey":"fixture","secretKey":"fixture-secret"},
    }))
    .unwrap();
    assert!(input.destination("source", None, None).is_err());
}

#[test]
fn standalone_patch_preserves_shared_rule_arn_and_verified_management_binding() {
    let mut row = BucketMetadata::new("source");
    row.replication_config_xml = format!("<ReplicationConfiguration><Role>{ARN}</Role>
        <Rule><ID>active</ID><Destination><Bucket>arn:aws:s3:::destination</Bucket></Destination><Status>Enabled</Status></Rule>
        <Rule><ID>disabled</ID><Destination><Bucket>arn:aws:s3:::destination</Bucket></Destination><Status>Disabled</Status></Rule>
        </ReplicationConfiguration>").into_bytes();
    row.replication_config = Some(parse_replication(&row.replication_config_xml).unwrap());
    let binding = ReplicaRepairEndpoint {
        origin: "https://admin.example".to_owned(),
        deployment_id: Some(Uuid::new_v4()),
    };
    row.bucket_target_config = Some(BucketTargets {
        targets: vec![BucketTarget {
            target_type: BucketTargetType::ReplicationService,
            source_bucket: row.name.clone(),
            arn: ARN.to_owned(),
            target_bucket: "destination".to_owned(),
            endpoint: "https://s3.example".to_owned(),
            replica_repair_endpoint: Some(binding.clone()),
            ..Default::default()
        }],
    });
    let prepare = |input: Input| {
        input
            .destination("source", Some(ARN.to_owned()), Some("options"))?
            .prepare(&row, None)
    };
    let PreparedDestination::Replace { targets, index } = prepare(patch(&row)).unwrap() else {
        panic!("expected target update")
    };
    let candidate = &targets.targets[index];
    assert!(candidate.replication_sync);
    assert_eq!(candidate.arn, ARN);
    assert_eq!(candidate.replica_repair_endpoint.as_ref(), Some(&binding));
    assert_eq!(target(&row, candidate)["source"]["endpoint"], "https://s3.example");
    assert!(check_unique(&row, candidate, true).is_ok());
    let mut duplicate = candidate.clone();
    duplicate.arn = "arn:rustfs:replication::other:destination".to_owned();
    assert!(check_unique(&row, &duplicate, false).is_err());
    let mut stale = patch(&row);
    stale.etag = Some(target_etag(&row, "changed"));
    assert!(prepare(stale).is_err());
    let mut redirect = patch(&row);
    redirect.options.as_mut().unwrap().admin_endpoint = Some("https://other.example".to_owned());
    assert!(prepare(redirect).is_err());
}

proptest! {
    #[test]
    fn target_mask_and_resource_decoding_are_strict(
        mask in "[a-zA-Z,.*]{0,24}", tail in "[a-z0-9]{0,16}"
    ) {
        let row=BucketMetadata::new("source");
        let accepted=patch(&row).destination("source",Some(ARN.to_owned()),Some(&mask)).is_ok();
        prop_assert_eq!(accepted,mask=="options");
        for invalid in ["%00","%2F","%5C","%ff","%XX"] {
            let id=format!("arn%3A{tail}{invalid}");
            prop_assert!(target_id(&id).is_err());
        }
        let id=format!("arn%3A{tail}");
        prop_assert_eq!(target_id(&id).unwrap(),format!("arn:{tail}"));
    }
}
