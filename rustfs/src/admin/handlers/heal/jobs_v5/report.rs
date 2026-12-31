// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use rustfs_madmin::heal_commands::HealResultItem;

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(super) enum State {
    Running,
    Succeeded,
    Partial,
    Failed,
    Cancelled,
}

impl State {
    pub(super) fn from_report(payload: &HealTaskStatusPayload) -> S3Result<Self> {
        let execution = payload
            .outcome
            .as_ref()
            .and_then(|outcome| outcome["execution"]["state"].as_str());
        match (payload.summary.as_str(), payload.cancelled) {
            ("running", false) => Ok(Self::Running),
            ("finished", false) => Ok(Self::Succeeded),
            ("stopped", true) => Ok(Self::Cancelled),
            ("stopped", false) if execution == Some("completed_with_errors") => Ok(Self::Partial),
            ("stopped", false) => Ok(Self::Failed),
            _ => Err(unavailable()),
        }
    }

    pub(super) fn progress(self, payload: &HealTaskStatusPayload) -> Value {
        let mut result = json!({"state":self});
        if let Some(counts) = payload.progress.as_ref()
            && counts["counterUnknown"] != true
        {
            if let Some(scanned) = counts["objectsScanned"].as_u64() {
                result["completed"] = json!(scanned.to_string());
            }
            for field in ["objectsHealed", "objectsFailed"] {
                if let Some(count) = counts[field].as_u64() {
                    result[field] = json!(count.to_string());
                }
            }
            if counts["baselineKnown"] == true
                && let Some(total) = counts["objectsTotalCount"].as_u64()
            {
                result["total"] = json!(total.to_string());
            }
        }
        // A finished job alone does not prove complete execution and coverage.
        if self == Self::Succeeded
            && let Some(outcome) = &payload.outcome
        {
            result["executionComplete"] = json!(outcome["execution"]["state"] == "completed");
            result["coverageComplete"] = json!(outcome["coverage"] == "complete");
        }
        if matches!(self, Self::Failed | Self::Partial) {
            result["lastError"] =
                json!({"field":"progress","reason":if self == Self::Partial {"HEAL_PARTIAL"} else {"HEAL_FAILED"}});
        }
        result
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Page {
    page_size: Option<String>,
    page_token: Option<String>,
    view: Option<String>,
    bucket: Option<String>,
    object: Option<String>,
    version_id: Option<String>,
    #[serde(default, deserialize_with = "sequence")]
    pub(super) after_sequence: Option<u64>,
}

fn sequence<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<Option<u64>, D::Error> {
    let raw = String::deserialize(decoder)?;
    raw.parse::<u64>()
        .ok()
        .filter(|value| value.to_string() == raw)
        .map(Some)
        .ok_or_else(|| serde::de::Error::custom("invalid result sequence"))
}

// Only the bounded, redacted observations go in the authenticated cursor.
// The live ring can slide and a legacy terminal marker can lack its report.
// Pinning this projection keeps continuation stable through both transitions.
pub(super) const MAX_ITEMS: usize = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Observation {
    #[serde(rename = "r")]
    Repaired,
    #[serde(rename = "i")]
    Issue,
    #[serde(rename = "o")]
    Observed,
    #[serde(rename = "t")]
    Truncated,
}

impl Observation {
    fn from_item(item: &HealResultItem) -> Self {
        if item.after.drives.iter().any(|drive| drive.state != "ok") {
            Self::Issue
        } else if item.drives_healed().is_some_and(|count| count > 0) {
            Self::Repaired
        } else {
            Self::Observed
        }
    }

    fn finding(self, position: usize) -> Value {
        let reason = match self {
            Self::Repaired => "DRIVE_STATE_IMPROVED",
            Self::Issue => "DRIVE_NOT_OK",
            Self::Observed => "HEAL_RESULT_RECORDED",
            Self::Truncated => "HEAL_RESULTS_TRUNCATED",
        };
        json!({"field":format!("items[{position}]"),"reason":reason})
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    offset: usize,
    items: Vec<Observation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dry_run_discovered: Option<usize>,
}

impl Snapshot {
    fn capture(payload: &HealTaskStatusPayload, path: &str) -> S3Result<Self> {
        if payload.items.len() > MAX_ITEMS {
            return Err(unavailable());
        }
        let items = payload
            .items
            .iter()
            .map(Observation::from_item)
            .chain(payload.truncated.then_some(Observation::Truncated))
            .collect();
        // A traversal count belongs only to the exact bucket and prefix authorized
        // for this generation. Never infer counts from legacy diagnostic strings.
        let (bucket, prefix) = path.split_once('/').unwrap_or((path, ""));
        let dry_run_discovered = payload.delete_recovery_dry_run.and_then(|(index, count)| {
            let item = payload.items.get(index)?;
            (!payload.truncated
                && payload
                    .heal_settings
                    .as_ref()
                    .is_some_and(|settings| settings.dry_run && settings.recursive)
                && !bucket.is_empty()
                && item.bucket == bucket
                && item.object == prefix
                && item.delete_recovery.is_some())
            .then_some(count)
        });
        Ok(Self {
            offset: 0,
            items,
            dry_run_discovered,
        })
    }

    fn take(&mut self, size: usize) -> S3Result<Vec<Value>> {
        if self.items.len() > MAX_ITEMS + 1 || self.offset > self.items.len() || size == 0 {
            return Err(invalid_page_token());
        }
        let end = self.offset.saturating_add(size).min(self.items.len());
        let items = (self.offset..end).map(|i| self.items[i].finding(i)).collect();
        self.offset = end;
        Ok(items)
    }
}

pub(super) struct Window {
    size: Option<usize>,
    snapshot: Option<Snapshot>,
}

impl Page {
    pub(super) fn execution(&self) -> S3Result<bool> {
        if self.view.as_deref() != Some("EXECUTION") {
            if self.after_sequence.is_some() {
                return Err(rustfs_s3_types::s3_error!(InvalidArgument));
            }
            return Ok(false);
        }
        if self.page_size.is_some()
            || self.page_token.is_some()
            || self.bucket.is_some()
            || self.object.is_some()
            || self.version_id.is_some()
        {
            return Err(rustfs_s3_types::s3_error!(InvalidArgument));
        }
        Ok(true)
    }

    pub(super) fn repair_target(&self) -> S3Result<Option<(&str, &str, &str)>> {
        if self.view.as_deref() != Some("REPAIR") {
            if self.version_id.is_some() {
                return Err(rustfs_s3_types::s3_error!(InvalidArgument));
            }
            return Ok(None);
        }
        match (self.bucket.as_deref(), self.object.as_deref(), self.version_id.as_deref()) {
            (Some(bucket), Some(object), Some(version))
                if self.page_size.is_none()
                    && self.page_token.is_none()
                    && !bucket.is_empty()
                    && [object, version]
                        .iter()
                        .all(|s| !s.is_empty() && s.len() <= 1024 && !s.contains('\0')) =>
            {
                validate_heal_target(bucket, object)?;
                Ok(Some((bucket, object, version)))
            }
            _ => Err(rustfs_s3_types::s3_error!(InvalidArgument)),
        }
    }

    pub(super) fn automatic_target(&self) -> S3Result<Option<(&str, &str)>> {
        match (self.view.as_deref(), self.bucket.as_deref(), self.object.as_deref()) {
            (None, None, None) => Ok(None),
            (Some("AUTOMATIC"), Some(bucket), Some(object))
                if self.page_size.is_none()
                    && self.page_token.is_none()
                    && !bucket.is_empty()
                    && !object.is_empty()
                    && object.len() <= 1024
                    && !object.contains('\0') =>
            {
                validate_heal_target(bucket, object)?;
                Ok(Some((bucket, object)))
            }
            _ => Err(rustfs_s3_types::s3_error!(InvalidArgument)),
        }
    }

    pub(super) fn open(self, scope: &PageScope) -> S3Result<Window> {
        let details = self.page_size.is_some() || self.page_token.is_some();
        let size = details.then(|| page_size(self.page_size.as_deref())).transpose()?;
        let snapshot = scope.decode(self.page_token.as_deref())?;
        Ok(Window { size, snapshot })
    }
}

impl Window {
    pub(super) fn needs_items(&self) -> bool {
        self.size.is_some() && self.snapshot.is_none()
    }

    pub(super) fn render(self, job: &Job, payload: &HealTaskStatusPayload, scope: &PageScope) -> S3Result<Value> {
        let mut view = job.accepted()?;
        view["progress"] = State::from_report(payload)?.progress(payload);
        if let Some(size) = self.size {
            let mut snapshot = match self.snapshot {
                Some(snapshot) => snapshot,
                None => Snapshot::capture(payload, &job.path())?,
            };
            view["items"] = Value::Array(snapshot.take(size)?);
            if let Some(count) = snapshot.dry_run_discovered {
                view["deleteRecoveryDryRunDiscovered"] = json!(count.to_string());
            }
            if snapshot.offset < snapshot.items.len() {
                view["nextPageToken"] = json!(scope.encode(&snapshot)?);
            }
        }
        Ok(view)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_resumes_after_ring_eviction_and_redacts_the_wire_items() {
        let item = HealResultItem {
            object: "private-key".into(),
            detail: "private-endpoint".into(),
            ..Default::default()
        };
        let mut report = HealTaskStatusPayload {
            items: vec![item; MAX_ITEMS],
            truncated: true,
            ..Default::default()
        };
        let mut cursor = Snapshot::capture(&report, "bucket").expect("bounded projection");
        let mut result = cursor.take(2).expect("first two");
        report.items.clear();
        let bytes = serde_json::to_vec(&cursor).expect("checkpoint");
        assert!(bytes.len() < 8 * 1024);
        let mut restored: Snapshot = serde_json::from_slice(&bytes).expect("resume");
        for size in [500, 500, 23] {
            result.extend(restored.take(size).expect("next page"));
        }
        assert_eq!(result.len(), MAX_ITEMS + 1);
        for (index, finding) in result.iter().enumerate() {
            assert_eq!(finding["field"], format!("items[{index}]"));
        }
        assert_eq!(result[MAX_ITEMS]["reason"], "HEAL_RESULTS_TRUNCATED");
        assert!(!serde_json::to_string(&result).expect("findings").contains("private-"));
        restored.offset = usize::MAX;
        assert!(restored.take(1).is_err());
    }

    #[test]
    fn dry_run_discovery_requires_the_authorized_scope_and_complete_typed_evidence() {
        let mut report = HealTaskStatusPayload {
            heal_settings: Some(
                HealOpts {
                    dry_run: true,
                    recursive: true,
                    ..Default::default()
                }
                .into(),
            ),
            items: vec![HealResultItem {
                bucket: "photos".into(),
                object: "selected/".into(),
                detail: "private-endpoint discovered=99".into(),
                delete_recovery: Some(Default::default()),
                ..Default::default()
            }],
            delete_recovery_dry_run: Some((0, 2)),
            ..Default::default()
        };
        let path = "photos/selected/";
        let snapshot = Snapshot::capture(&report, path).expect("scope");
        let bytes = serde_json::to_string(&snapshot).expect("checkpoint");
        assert!(!bytes.contains("private-"));
        assert_eq!(serde_json::from_str::<Snapshot>(&bytes).expect("resume").dry_run_discovered, Some(2));
        for different in ["", "photos", "photos/selected", "other/selected/"] {
            assert!(
                Snapshot::capture(&report, different)
                    .expect("different scope")
                    .dry_run_discovered
                    .is_none()
            );
        }
        report.truncated = true;
        assert!(
            Snapshot::capture(&report, path)
                .expect("truncated")
                .dry_run_discovered
                .is_none()
        );
        report.truncated = false;
        report.delete_recovery_dry_run = None;
        assert!(
            Snapshot::capture(&report, path)
                .expect("old coordinator")
                .dry_run_discovered
                .is_none()
        );
        report.delete_recovery_dry_run = Some((0, 2));
        report.heal_settings = Some(HealOpts::default().into());
        assert!(
            Snapshot::capture(&report, path)
                .expect("not a dry run")
                .dry_run_discovered
                .is_none()
        );
    }

    #[test]
    fn heal_job_progress_never_invents_a_total_or_discloses_current_object() {
        let mut payload = HealTaskStatusPayload {
            summary: "running".into(),
            progress: Some(json!({"currentObject":"private-key","objectsTotalCount":0,"objectsScanned":u64::MAX})),
            ..Default::default()
        };
        assert_eq!(
            State::Running.progress(&payload),
            json!({"state":"RUNNING","completed":u64::MAX.to_string()})
        );
        payload.progress = Some(json!({"baselineKnown":true,"objectsTotalCount":0,"objectsScanned":0}));
        assert_eq!(State::Running.progress(&payload)["total"], "0");
        assert!(State::Succeeded.progress(&payload).get("coverageComplete").is_none());
        payload.outcome = Some(json!({"execution":{"state":"completed"},"coverage":"partial","error":"private"}));
        let progress = State::Succeeded.progress(&payload);
        assert_eq!(progress["executionComplete"], true);
        assert_eq!(progress["coverageComplete"], false);
        assert!(!progress.to_string().contains("private"));
        payload.outcome = Some(json!({"execution":{"state":"completed"},"coverage":"complete"}));
        assert_eq!(State::Succeeded.progress(&payload)["coverageComplete"], true);
        payload.progress = Some(json!({"objectsFailed":0,"objectsHealed":u64::MAX}));
        assert_eq!(
            State::Running.progress(&payload),
            json!({"state":"RUNNING","objectsFailed":"0","objectsHealed":u64::MAX.to_string()})
        );
        payload.progress = Some(json!({"counterUnknown":true,"objectsScanned":4,"objectsFailed":0,"objectsHealed":0}));
        assert_eq!(State::Running.progress(&payload), json!({"state":"RUNNING"}));
    }
}
