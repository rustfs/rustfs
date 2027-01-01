// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Evidence for one version in a bucket-scoped job. Keep drive paths, host
//! names, identifiers and untrusted diagnostics out of the response.
use super::*;
use rustfs_madmin::heal_commands::{HealDriveInfo, HealResultItem};

pub(super) fn project(job: &Job, payload: &HealTaskStatusPayload, bucket: &str, object: &str, version: &str) -> S3Result<Value> {
    let mut view = job.accepted()?;
    let state = State::from_report(payload)?;
    view["progress"] = state.progress(payload);
    if state == State::Succeeded
        && !payload.truncated
        && let Some(proof) = proof(&payload.items, bucket, object, version)?
    {
        view["repairEvidence"] = proof;
    }
    Ok(view)
}

fn proof(items: &[HealResultItem], bucket: &str, object: &str, version: &str) -> S3Result<Option<Value>> {
    let mut matching = items
        .iter()
        .filter(|item| item.bucket == bucket && item.object == object && item.version_id == version);
    let Some(item) = matching.next() else { return Ok(None) };
    let before = &item.before.drives;
    let after = &item.after.drives;
    if matching.next().is_some() || before.is_empty() || before.len() != after.len() {
        return Ok(None);
    }
    Ok(Some(json!({
        "targetDigest":faster_hex::hex_string(&digest(&[bucket,object,version])?),
        "before":before.iter().map(drive).collect::<Vec<_>>(),
        "after":after.iter().map(drive).collect::<Vec<_>>()
    })))
}

fn drive(d: &HealDriveInfo) -> Value {
    let hash = |s: &str| faster_hex::hex_string(&Sha256::digest(s.as_bytes()));
    let mut result = json!({"state":match d.state.trim(){""=>"UNKNOWN","ok" if d.state=="ok"=>"OK",_=>"ISSUE"}});
    if !d.uuid.is_empty() {
        result["driveDigest"] = json!(hash(&d.uuid));
    }
    if let Ok(uri) = d.endpoint.parse::<http::Uri>()
        && uri.scheme().is_some()
        && uri.path().starts_with('/')
        && uri.path() != "/"
        && uri.query().is_none()
        && let Some(authority) = uri.authority()
    {
        result["serverDigest"] = json!(hash(&authority.as_str().to_ascii_lowercase()));
        result["endpointDigest"] = json!(hash(&d.endpoint));
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn unique_complete_version_only_and_no_paths_or_identifiers() {
        let mut item = HealResultItem {
            bucket: "logs".into(),
            object: "a/b".into(),
            version_id: "v1".into(),
            ..Default::default()
        };
        item.before.drives.push(HealDriveInfo {
            uuid: "hidden-id".into(),
            endpoint: "http://hidden-host:9000/hidden-drive".into(),
            state: "corrupt".into(),
        });
        assert!(proof(std::slice::from_ref(&item), "logs", "a/b", "v1").unwrap().is_none());
        item.after = item.before.clone();
        item.after.drives[0].state = "ok".into();
        let items = std::slice::from_ref(&item);
        let result = proof(items, "logs", "a/b", "v1").unwrap().unwrap();
        assert_eq!(result["before"][0]["state"], "ISSUE");
        assert_eq!(result["after"][0]["state"], "OK");
        assert!(result["after"][0]["serverDigest"].is_string());
        assert!(!result.to_string().contains("hidden"));
        for (bucket, object, version) in [("other", "a/b", "v1"), ("logs", "b", "v1"), ("logs", "a/b", "v2")] {
            assert!(proof(items, bucket, object, version).unwrap().is_none());
        }
        assert!(proof(&[item.clone(), item], "logs", "a/b", "v1").unwrap().is_none());
    }

    proptest! {
      #[test]
      fn only_a_bounded_full_repair_selector_without_a_cursor(version in ".{0,1100}"){
        let query=url::form_urlencoded::Serializer::new(String::new()).append_pair("view","REPAIR").append_pair("bucket","logs").append_pair("object","part").append_pair("versionId",&version).finish();
        if let Ok(page)=parse_query::<Page>(Some(&query)) && let Ok(Some((_,_,v)))=page.repair_target(){
           prop_assert!(!v.is_empty() && v.len()<=1024 && !v.contains('\0'));
           prop_assert_eq!(v,version);
        }
        let invalid=format!("{query}&pageSize=1");
        prop_assert!(parse_query::<Page>(Some(&invalid)).and_then(|p|p.repair_target().map(|_|())).is_err());
      }
    }
}
