// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A bounded outcome for the admitted traversal. Never forward free-form
//! diagnostics, raw control tokens, local drive identities or storage paths.

use super::*;
use rustfs_heal::heal::outcome::HealTaskOutcome;
use rustfs_madmin::heal_commands::{HealDriveInfo, HealResultItem};

pub(super) async fn project(access: &Access, req: &AdminRequest, job: &Job, payload: &HealTaskStatusPayload) -> S3Result<Value> {
    let mut view = job.accepted()?;
    view["progress"] = State::from_report(payload)?.progress(payload);
    view["resultsTruncated"] = json!(payload.truncated);
    if let Some(settings) = &payload.heal_settings {
        view["settings"] = json!(settings);
    }
    if let Some(raw) = &payload.outcome {
        let outcome: HealTaskOutcome = serde_json::from_value(raw.clone()).map_err(|_| unavailable())?;
        // A grant to operate on a prefix must not disclose names denied by
        // a more specific policy. Root jobs report counters only.
        if !job.path().is_empty() {
            let mut checked = std::collections::HashSet::new();
            for entry in &outcome.objects {
                let id = &entry.identity;
                if job.covers(&id.bucket, &id.object) && checked.insert((&id.bucket, &id.object)) {
                    access
                        .authorize(req, AdminResourceScope::bucket_object(&id.bucket, &id.object))
                        .await?;
                }
            }
            let (items, omitted) = measurements(&payload.items, |item| checked.contains(&(&item.bucket, &item.object)))?;
            view["measurements"] = Value::Array(items);
            view["measurementsTruncated"] = json!(omitted || payload.truncated);
        }
        view["outcome"] = redacted(outcome, |bucket, object| !bucket.is_empty() && job.covers(bucket, object));
    }
    Ok(view)
}

// A selector echoed in the outcome does not establish the version or size
// observed by the storage worker. Only project items already authorized above.
fn measurements(items: &[HealResultItem], allowed: impl Fn(&HealResultItem) -> bool) -> S3Result<(Vec<Value>, bool)> {
    let drive_state = |drive: &HealDriveInfo| match drive.state.as_str() {
        "ok" => "OK",
        "" => "UNKNOWN",
        _ => "ISSUE",
    };
    let mut rows = Vec::new();
    let mut bytes = 2;
    let mut omitted = false;
    for item in items.iter().filter(|item| item.heal_item_type == "object") {
        if rows.len() == 128 {
            omitted = true;
            break;
        }
        if !allowed(item) || item.before.drives.len() > 256 || item.after.drives.len() > 256 {
            omitted = true;
            continue;
        }
        let target = digest(&[&item.bucket, &item.object, &item.version_id])?;
        let row = json!({
            "targetDigest":faster_hex::hex_string(&target), "objectSize":item.object_size.to_string(),
            "before":item.before.drives.iter().map(drive_state).collect::<Vec<_>>(),
            "after":item.after.drives.iter().map(drive_state).collect::<Vec<_>>()
        });
        bytes += serde_json::to_vec(&row).map_err(|_| unavailable())?.len() + 1;
        if bytes > 64 * 1024 {
            omitted = true;
            break;
        }
        rows.push(row);
    }
    Ok((rows, omitted))
}

fn redacted(outcome: HealTaskOutcome, covers: impl Fn(&str, &str) -> bool) -> Value {
    let objects: Vec<_> = outcome
        .objects
        .iter()
        .filter(|entry| covers(&entry.identity.bucket, &entry.identity.object))
        .map(|entry| json!({"identity":entry.identity,"disposition":entry.disposition}))
        .collect();
    json!({
        "execution":outcome.execution, "coverage":outcome.coverage, "counters":outcome.counters,
        "objectsTruncated":outcome.objects_truncated || objects.len()!=outcome.objects.len(),
        "objects":objects
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_heal::heal::outcome::HealObjectOutcome;
    use rustfs_heal_contracts::outcome::{HealObjectDisposition, HealObjectIdentity, HealObjectKind};

    #[test]
    fn execution_measurements_require_a_grant_and_omit_drive_details() {
        let mut item = HealResultItem {
            heal_item_type: "object".into(),
            bucket: "logs".into(),
            object: "a/b".into(),
            version_id: "v1".into(),
            object_size: 917,
            ..Default::default()
        };
        item.before.drives.push(HealDriveInfo {
            uuid: "hidden-id".into(),
            endpoint: "http://hidden-host/disk".into(),
            state: "hidden-error".into(),
        });
        item.after = item.before.clone();
        item.after.drives[0].state = "ok".into();
        let items = std::slice::from_ref(&item);
        assert_eq!(measurements(items, |_| false).unwrap(), (vec![], true));
        let (rows, omitted) = measurements(items, |_| true).unwrap();
        assert!(!omitted);
        assert_eq!(
            rows[0],
            json!({
                "targetDigest": faster_hex::hex_string(&digest(&["logs", "a/b", "v1"]).unwrap()),
                "objectSize":"917", "before":["ISSUE"], "after":["OK"]
            })
        );
        let (rows, omitted) = measurements(&vec![item.clone(); 129], |_| true).unwrap();
        assert!(omitted);
        assert_eq!(rows.len(), 128);
        item.before.drives.resize(256, item.before.drives[0].clone());
        let (rows, omitted) = measurements(&vec![item; 64], |_| true).unwrap();
        assert!(omitted && !rows.is_empty() && serde_json::to_vec(&rows).unwrap().len() <= 64 * 1024);
    }

    #[test]
    fn execution_omits_diagnostics_and_marks_filtered_receipts_incomplete() {
        let mut outcome = HealTaskOutcome::default();
        for (bucket, object) in [("logs", "a/key"), ("other", "a/private"), ("logs", "private")] {
            outcome.objects.push_back(HealObjectOutcome {
                identity: HealObjectIdentity {
                    kind: HealObjectKind::Object,
                    bucket: bucket.into(),
                    object: object.into(),
                    version_id: None,
                    pool_index: Some(0),
                    set_index: Some(0),
                    bucket_incarnation_id: None,
                },
                disposition: HealObjectDisposition::VerifiedHealthy,
                detail: Some("hidden-endpoint".into()),
                quorum_selected_data_dir: None,
                deep_check_observed: false,
            });
        }
        let view = redacted(outcome, |b, k| b == "logs" && k.starts_with("a/"));
        assert_eq!(view["objects"].as_array().unwrap().len(), 1);
        assert_eq!(view["objects"][0]["identity"]["object"], "a/key");
        assert_eq!(view["objectsTruncated"], true);
        assert!(!view.to_string().contains("private"));
        assert!(!view.to_string().contains("hidden-endpoint"));
    }

    #[test]
    fn execution_view_rejects_selectors_and_cursors() {
        let page: Page = parse_query(Some("view=EXECUTION")).unwrap();
        assert!(page.execution().unwrap());
        for extra in ["pageSize=1", "pageToken=x", "bucket=logs", "object=x", "versionId=null"] {
            let page: Page = parse_query(Some(&format!("view=EXECUTION&{extra}"))).unwrap();
            assert!(page.execution().is_err());
        }
    }
}
