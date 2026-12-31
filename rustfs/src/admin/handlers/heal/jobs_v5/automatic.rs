// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read one automatic worker on its owner. It has no Admin claim, cursor or cancellation lease.

use super::*;
use rustfs_heal::heal::outcome::HealOutcomeCounters;
use rustfs_heal_contracts::outcome::{HealObjectDisposition, HealObjectIdentity};

pub(super) async fn read(id: Uuid, bucket: &str, object: &str) -> S3Result<Value> {
    let manager = rustfs_heal::get_heal_manager().ok_or_else(unavailable)?;
    let processor = rustfs_heal::HealChannelProcessor::new(manager.clone());
    let response = tokio::time::timeout(
        super::super::PEER_HEAL_STATUS_TIMEOUT,
        processor.execute_local_automatic_object_query(bucket, object, &id.to_string()),
    )
    .await
    .map_err(|_| unavailable())?
    .map_err(|_| unavailable())?
    .ok_or_else(|| rustfs_s3_types::s3_error!(NoSuchKey))?;
    project(id, bucket, object, &status_payload(&response)?)
}

fn project(id: Uuid, bucket: &str, object: &str, payload: &HealTaskStatusPayload) -> S3Result<Value> {
    let state = State::from_report(payload)?;
    let mut result = json!({
        "name": format!("healJobs/{id}"),
        "taskIdDigest": faster_hex::hex_string(&Sha256::digest(id.to_string().as_bytes())),
        "bucket": bucket,
        "prefix": object,
        "progress": state.progress(payload),
        "etag": format!("\"{}\"", faster_hex::hex_string(&digest(&("automatic", id, bucket, object))?))
    });
    // A diagnostic window or a successful traversal is not proof for one version.
    // Never return arbitrary result details, peer names or data directories.
    if state == State::Succeeded
        && !payload.truncated
        && let Some(outcome) = payload.outcome.as_ref()
        && outcome["objectsTruncated"] == false
        && outcome["coverage"] == "complete"
        && outcome["execution"]["state"] == "completed"
        && let Some([entry]) = outcome["objects"].as_array().map(Vec::as_slice)
    {
        let identity: HealObjectIdentity = serde_json::from_value(entry["identity"].clone()).map_err(|_| unavailable())?;
        if identity.bucket != bucket || identity.object != object {
            return Err(unavailable());
        }
        let disposition: HealObjectDisposition =
            serde_json::from_value(entry["disposition"].clone()).map_err(|_| unavailable())?;
        let counters: HealOutcomeCounters = serde_json::from_value(outcome["counters"].clone()).map_err(|_| unavailable())?;
        result["versionReceipt"] = json!({
            "kind": identity.kind,
            "versionId": identity.version_id,
            "bucketIncarnationId": identity.bucket_incarnation_id,
            "poolIndex": identity.pool_index,
            "setIndex": identity.set_index,
            "disposition": match disposition {
                HealObjectDisposition::Repaired => "REPAIRED",
                HealObjectDisposition::AuthoritativelyAbsent => "AUTHORITATIVELY_ABSENT",
                HealObjectDisposition::MetadataHealthy => "METADATA_HEALTHY",
                HealObjectDisposition::VerifiedHealthy => "VERIFIED_HEALTHY",
                _ => return Ok(result),
            },
            "counters": counters,
        });
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn automatic_worker_requires_the_exact_target_and_no_coordinator_cursor() {
        let query = "view=AUTOMATIC&bucket=logs&object=prefix%2Fpart%2B%25";
        let page: Page = parse_query(Some(query)).unwrap();
        assert_eq!(page.automatic_target().unwrap(), Some(("logs", "prefix/part+%")));
        for invalid in [
            "view=AUTOMATIC",
            "bucket=logs&object=one",
            "view=AUTOMATIC&bucket=logs&object=",
            "view=AUTOMATIC&bucket=logs&object=%00",
            "view=AUTOMATIC&bucket=logs&object=prefix%2F%2Fpart",
            "view=AUTOMATIC&bucket=logs&object=a&object=b",
            "view=AUTOMATIC&bucket=logs&object=a&pageToken=x",
            "view=AUTOMATIC&bucket=logs&object=a&pageSize=0",
            "view=UNKNOWN&bucket=logs&object=one",
        ] {
            assert!(
                parse_query::<Page>(Some(invalid))
                    .and_then(|p| p.automatic_target().map(|_| ()))
                    .is_err()
            );
        }
    }

    proptest! {
        #[test]
        fn automatic_worker_never_accepts_a_partial_or_unbounded_selector(object in ".{0,1100}") {
            let query = url::form_urlencoded::Serializer::new(String::from("view=AUTOMATIC&bucket=logs"))
                .append_pair("object", &object).finish();
            if let Ok(page) = parse_query::<Page>(Some(&query)) && let Ok(target) = page.automatic_target() {
                prop_assert_eq!(target, Some(("logs", object.as_str())));
                prop_assert!(!object.is_empty() && !object.contains('\0') && object.len() <= 1024);
            }
        }
    }

    #[test]
    fn version_receipt_requires_one_complete_matching_result_and_omits_private_details() {
        let id = Uuid::new_v4();
        let mut payload = HealTaskStatusPayload {
            summary: "finished".into(),
            outcome: Some(json!({
                "objectsTruncated":false, "coverage":"complete","execution":{"state":"completed"},
                "objects":[{
                    "identity":{"bucket":"logs","object":"nested/key","kind":"object","versionId":"v1",
                        "poolIndex":0,"setIndex":0,"bucketIncarnationId":Uuid::new_v4()},
                    "disposition":{"state":"repaired"}, "detail":"private-detail", "quorumSelectedDataDir":"private-directory"
                }],
                "counters":HealOutcomeCounters{processed:1,healed:1,..Default::default()}
            })),
            ..Default::default()
        };
        let read = |source: &HealTaskStatusPayload| project(id, "logs", "nested/key", source).unwrap();
        let result = read(&payload);
        assert_eq!(result["versionReceipt"]["versionId"], "v1");
        assert_eq!(result["versionReceipt"]["disposition"], "REPAIRED");
        assert_eq!(result["versionReceipt"]["counters"]["healed"], 1);
        assert!(!result.to_string().contains("private-"));
        assert!(project(id, "other", "nested/key", &payload).is_err());
        assert!(project(id, "logs", "key", &payload).is_err());
        payload.truncated = true;
        assert!(read(&payload).get("versionReceipt").is_none());
        payload.truncated = false;
        for (key, value) in [
            ("objectsTruncated", json!(true)),
            ("coverage", json!("partial")),
            ("execution", json!({"state":"running"})),
            ("objects", json!([])),
        ] {
            let mut copy = HealTaskStatusPayload {
                summary: "finished".into(),
                outcome: payload.outcome.clone(),
                ..Default::default()
            };
            copy.outcome.as_mut().unwrap()[key] = value;
            assert!(read(&copy).get("versionReceipt").is_none());
        }
    }
}
