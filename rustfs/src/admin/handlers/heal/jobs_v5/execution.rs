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

// A cursor refers to the coordinator's exact sequence. Never filter a row
// out of the middle or substitute a count from the bounded outcome.
pub(super) async fn result_window(
    access: &Access,
    req: &AdminRequest,
    job: &Job,
    payload: &HealTaskStatusPayload,
    after: u64,
) -> S3Result<Value> {
    let (min, next, truncated) = window_bounds(payload, after)?;
    if job.path().is_empty() {
        return Ok(root_window(min, next, truncated, payload.items.len()));
    }
    let mut rows = Vec::with_capacity(payload.items.len());
    let mut checked = std::collections::HashSet::new();
    for item in &payload.items {
        if !job.covers(&item.bucket, &item.object)
            || (item.heal_item_type == "bucket" && job.path() != encode_heal_control_path(&item.bucket, &item.object))
        {
            return Err(unavailable());
        }
        if checked.insert((&item.bucket, &item.object)) {
            access
                .authorize(req, AdminResourceScope::bucket_object(&item.bucket, &item.object))
                .await?;
        }
        rows.push(window_item(item)?);
    }
    Ok(json!({"minSeq":min.to_string(), "nextSeq":next.to_string(), "truncated":truncated, "items":rows}))
}

// Root progress is aggregate-only, including for callers with global access.
fn root_window(min: u64, next: u64, truncated: bool, count: usize) -> Value {
    json!({"minSeq":min.to_string(), "nextSeq":next.to_string(), "truncated":truncated, "returnedCount":count})
}

fn window_bounds(payload: &HealTaskStatusPayload, after: u64) -> S3Result<(u64, u64, bool)> {
    // Queue entries and tasks cancelled before the worker starts have
    // no result sequence. The coordinator omits both zeroes on the wire.
    let (min, next) = match (payload.min_seq, payload.next_seq) {
        (None, None) if payload.items.is_empty() => return Ok((0, 0, payload.truncated)),
        (Some(min), Some(next)) if min > 0 && next >= min => (min, next),
        _ => return Err(unavailable()),
    };
    let available = next.saturating_sub(min.max(after.saturating_add(1)));
    if payload.items.len() > report::MAX_ITEMS || payload.items.len() as u64 > available {
        return Err(unavailable());
    }
    Ok((
        min,
        next,
        payload.truncated || after.saturating_add(1) < min || available != payload.items.len() as u64,
    ))
}

fn window_item(item: &HealResultItem) -> S3Result<Value> {
    if item.bucket.is_empty()
        || item.bucket.len() > 63
        || item.object.len() > 1024
        || item.version_id.len() > 1024
        || [&item.bucket, &item.object, &item.version_id]
            .iter()
            .any(|s| s.contains('\0'))
    {
        return Err(unavailable());
    }
    match item.heal_item_type.as_str() {
        "bucket" if item.version_id.is_empty() => Ok(json!({"bucket":item.bucket})),
        "object" if !item.object.is_empty() => Ok(json!({
            "bucket":item.bucket,"object":item.object,"versionId":item.version_id,"objectSize":item.object_size.to_string()
        })),
        _ => Err(unavailable()),
    }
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
        assert_eq!(
            window_item(&item).unwrap(),
            json!({"bucket":"logs", "object":"a/b","versionId":"v1","objectSize":"917"})
        );
        assert!(window_item(&HealResultItem::default()).is_err());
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
    fn window_keeps_bucket_rows_and_never_invents_sequence_bounds() {
        assert_eq!(
            root_window(1, 3, false, 2),
            json!({"minSeq":"1","nextSeq":"3","truncated":false,"returnedCount":2})
        );
        let mut payload = HealTaskStatusPayload::default();
        assert_eq!(window_bounds(&payload, 0).unwrap(), (0, 0, false));
        payload.items.push(HealResultItem {
            heal_item_type: "bucket".into(),
            bucket: "logs".into(),
            ..Default::default()
        });
        assert_eq!(window_item(&payload.items[0]).unwrap(), json!({"bucket":"logs"}));
        payload.items[0].object = "a/".into();
        assert_eq!(window_item(&payload.items[0]).unwrap(), json!({"bucket":"logs"}));
        assert!(window_bounds(&payload, 0).is_err());
        payload.next_seq = Some(4);
        assert!(window_bounds(&payload, 0).is_err());
        payload.min_seq = Some(3);
        assert_eq!(window_bounds(&payload, 0).unwrap(), (3, 4, true));
        assert_eq!(window_bounds(&payload, 2).unwrap(), (3, 4, false));
        assert!(window_bounds(&payload, 3).is_err());
        payload.items.clear();
        assert_eq!(window_bounds(&payload, 2).unwrap(), (3, 4, true));
        assert_eq!(window_bounds(&payload, 3).unwrap(), (3, 4, false));
    }

    #[test]
    fn incremental_window_is_exclusive_to_execution() {
        for query in [
            "afterSequence=0",
            "view=REPAIR&afterSequence=1",
            "view=AUTOMATIC&afterSequence=1",
            "view=EXECUTION&afterSequence=1&pageSize=2",
        ] {
            assert!(parse_query::<Page>(Some(query)).unwrap().execution().is_err());
        }
        for invalid in ["", "-1", "01", "+1", "18446744073709551616", "1&afterSequence=1"] {
            assert!(parse_query::<Page>(Some(&format!("view=EXECUTION&afterSequence={invalid}"))).is_err());
        }
    }

    proptest::proptest! {
        #[test]
        fn incremental_sequence_is_canonical(n in proptest::prelude::any::<u64>()) {
            let raw = format!("view=EXECUTION&afterSequence={n}");
            let page: Page = parse_query(Some(&raw)).unwrap();
            proptest::prop_assert!(page.execution().unwrap());
            proptest::prop_assert_eq!(page.after_sequence, Some(n));
            let invalid = format!("view=EXECUTION&afterSequence=0{n}");
            proptest::prop_assert!(parse_query::<Page>(Some(&invalid)).is_err());
        }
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
