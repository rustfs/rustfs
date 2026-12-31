// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A bounded outcome for the admitted traversal. Never forward free-form
//! diagnostics, raw control tokens, local drive identities or storage paths.

use super::*;
use rustfs_heal::heal::outcome::HealTaskOutcome;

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
        }
        view["outcome"] = redacted(outcome, |bucket, object| !bucket.is_empty() && job.covers(bucket, object));
    }
    Ok(view)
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
