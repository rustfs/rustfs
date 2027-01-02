// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use serde::{Deserialize, Serialize, de::Error};
use serde_json::Value;
use time::OffsetDateTime;

use super::{BucketPolicy, Policy};

// RUSTFS_COMPAT_TODO(rustfs-11032): older writers accepted NullIfExists. Remove after all retained IAM and bucket policies using it have been migrated.
// Only these synchronous reads of persisted bytes opt in. Use the same serde
// visitors so field validation and duplicate operator checks still apply.
tokio::task_local! {
    static READING_STORED_POLICY: ();
}

pub(super) fn reading_stored_policy() -> bool {
    READING_STORED_POLICY.try_with(|_| ()).is_ok()
}

impl Policy {
    /// Decode an IAM policy embedded in previously issued credentials.
    /// Use regular deserialization for new policy submissions.
    ///
    /// # Errors
    /// Returns the JSON decoding error for malformed stored policies.
    pub fn from_stored_json(bytes: &[u8]) -> serde_json::Result<Self> {
        READING_STORED_POLICY.sync_scope((), || serde_json::from_slice(bytes))
    }
}

impl BucketPolicy {
    /// Decode persisted bucket metadata, including operators accepted by older writers.
    /// Use regular deserialization for new policy submissions.
    ///
    /// # Errors
    /// Returns the JSON decoding error for malformed metadata.
    pub fn from_stored_json(bytes: &[u8]) -> serde_json::Result<Self> {
        READING_STORED_POLICY.sync_scope((), || serde_json::from_slice(bytes))
    }
}

/// The bytes of `document` that are the same wherever the same policy is stored.
///
/// One site keeps a policy as its author wrote it, another one as it came out of a JSON parser, and a typed policy writes its
/// sets in no fixed order. The order of keys and of array entries has no meaning in a policy, so both are sorted here.
pub fn canonical_policy_json(mut document: Value) -> Vec<u8> {
    fn sort(value: &mut Value) {
        match value {
            Value::Object(fields) => {
                let mut entries: Vec<(String, Value)> = std::mem::take(fields).into_iter().collect();
                entries.iter_mut().for_each(|(_, entry)| sort(entry));
                entries.sort_by(|(left, _), (right, _)| left.cmp(right));
                fields.extend(entries);
            }
            Value::Array(entries) => {
                entries.iter_mut().for_each(sort);
                entries.sort_by_cached_key(Value::to_string);
            }
            _ => {}
        }
    }
    sort(&mut document);
    document.to_string().into_bytes()
}

#[derive(Serialize, Deserialize, Default, Clone)]
pub struct PolicyDoc {
    /// Version (omitempty), legacy: version.
    #[serde(rename = "Version", alias = "version", default)]
    pub version: i64,
    /// Policy, legacy: policy. Serialize as Policy.
    #[serde(rename = "Policy", alias = "policy")]
    pub policy: Policy,
    /// CreateDate (RFC3339), legacy: create_date. Serialize as CreateDate.
    #[serde(
        rename = "CreateDate",
        alias = "create_date",
        default,
        with = "crate::serde_datetime::option"
    )]
    pub create_date: Option<OffsetDateTime>,
    /// UpdateDate (RFC3339), legacy: update_date. Serialize as UpdateDate.
    #[serde(
        rename = "UpdateDate",
        alias = "update_date",
        default,
        with = "crate::serde_datetime::option"
    )]
    pub update_date: Option<OffsetDateTime>,
}

impl PolicyDoc {
    pub fn new(policy: Policy) -> Self {
        Self::new_at(policy, OffsetDateTime::now_utc())
    }

    /// [`Self::new`] with an explicit `UpdateDate` (and `CreateDate`).
    ///
    /// A replicated document keeps the edit's source time: the receiver
    /// judges the next incoming revision against the stored stamp, so a
    /// local stamp would reject a newer source edit that was merely
    /// delivered later.
    pub fn new_at(policy: Policy, at: OffsetDateTime) -> Self {
        Self {
            version: 1,
            policy,
            create_date: Some(at),
            update_date: Some(at),
        }
    }

    pub fn update(&mut self, policy: Policy) {
        self.update_at(policy, OffsetDateTime::now_utc());
    }

    /// [`Self::update`] with an explicit `UpdateDate`; see [`Self::new_at`].
    pub fn update_at(&mut self, policy: Policy, at: OffsetDateTime) {
        self.version += 1;
        self.policy = policy;
        self.update_date = Some(at);

        if self.create_date.is_none() {
            self.create_date = self.update_date;
        }
    }

    pub fn default_policy(policy: Policy) -> Self {
        Self {
            version: 1,
            policy,
            create_date: None,
            update_date: None,
        }
    }
}

impl TryFrom<Vec<u8>> for PolicyDoc {
    type Error = serde_json::Error;

    fn try_from(value: Vec<u8>) -> Result<Self, Self::Error> {
        READING_STORED_POLICY.sync_scope((), || {
            if let Ok(policy_doc) = serde_json::from_slice::<PolicyDoc>(&value) {
                return Ok(policy_doc);
            }

            // Earlier IAM stores wrote the policy without its document envelope.
            serde_json::from_slice::<Policy>(&value)
                .map(|policy| Self {
                    policy,
                    ..Default::default()
                })
                .map_err(|_| serde_json::Error::custom("Failed to parse as PolicyDoc or Policy"))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::policy::Policy;

    fn stored_policy(operator: &str) -> String {
        format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Deny","Action":["s3:PutObject"],"Resource":["arn:aws:s3:::example-bucket/*"],"Condition":{{"{operator}":{{"aws:UserAgent":"false","aws:SourceIp":"false"}}}}}}]}}"#
        )
    }

    #[tokio::test]
    async fn reload_null_if_exists_preserves_the_original_whole_condition() {
        use std::collections::HashMap;

        for prefix in ["", "ForAnyValue:", "ForAllValues:"] {
            for suffix in ["IfExists", "IfExistsIfExists"] {
                let operator = format!("{prefix}Null{suffix}");
                let raw = stored_policy(&operator);
                let wrapped = format!(r#"{{"Version":1,"Policy":{raw}}}"#);
                for json in [&raw, &wrapped] {
                    let doc = PolicyDoc::try_from(json.as_bytes().to_vec()).expect("reload persisted policy");
                    let conditions = &doc.policy.statements[0].conditions;
                    let mut values = HashMap::new();
                    assert!(conditions.evaluate(&values).await);
                    values.insert("SourceIp".to_owned(), vec![String::new()]);
                    assert!(conditions.evaluate(&values).await);
                    values.insert("UserAgent".to_owned(), Vec::new());
                    assert!(!conditions.evaluate(&values).await);
                    values.insert("UserAgent".to_owned(), vec![String::new()]);
                    assert!(!conditions.evaluate(&values).await);
                    values.insert("SourceIp".to_owned(), vec!["192.0.2.1".to_owned()]);
                    assert!(conditions.evaluate(&values).await);
                    assert!(serde_json::to_string(&doc).unwrap().contains(&operator));
                }
                assert!(serde_json::from_str::<PolicyDoc>(&wrapped).is_err());
                assert!(Policy::parse_config(raw.as_bytes()).is_err());
            }
        }
    }

    proptest::proptest! {
        #[test]
        fn stored_null_suffixes_are_bounded(count in 0..32usize) {
            let policy = stored_policy(&format!("Null{}", "IfExists".repeat(count)));
            proptest::prop_assert_eq!(PolicyDoc::try_from(policy.as_bytes().to_vec()).is_ok(), count <= 2);
            proptest::prop_assert_eq!(serde_json::from_str::<Policy>(&policy).is_ok(), count == 0);
        }
    }

    #[test]
    fn stored_condition_exceptions_do_not_admit_malformed_policies() {
        for op in ["NullIfExistsIfExistsIfExists", "UnknownIfExists", "Bad:NullIfExists"] {
            assert!(PolicyDoc::try_from(stored_policy(op).into_bytes()).is_err());
        }
        let duplicate = stored_policy("NullIfExists")
            .replace(r#""NullIfExists":"#, r#""NullIfExists":{"aws:UserAgent":"true"},"NullIfExists":"#);
        assert!(PolicyDoc::try_from(duplicate.into_bytes()).is_err());
    }

    #[test]
    fn a_policy_has_one_canonical_form_whatever_its_spelling() {
        let canonical = |raw: &str| canonical_policy_json(serde_json::from_str(raw).expect("policy"));
        let written = r#"{ "Version": "2012-10-17", "Statement": [
            { "Sid": "a" }, { "Sid": "b", "Effect": "Allow", "Action": ["s3:PutObject", "s3:GetObject"] } ] }"#;
        let parsed = r#"{"Statement":[{"Action":["s3:GetObject","s3:PutObject"],"Effect":"Allow","Sid":"b"},{"Sid":"a"}],"Version":"2012-10-17"}"#;
        assert_eq!(canonical(written), parsed.as_bytes());
        assert_eq!(canonical(parsed), parsed.as_bytes());
        assert_ne!(canonical(&parsed.replace("Allow", "Deny")), parsed.as_bytes());
    }

    #[test]
    fn test_policy_doc_timestamps_serialize_as_rfc3339() {
        let policy = Policy::default();
        let doc = PolicyDoc::new(policy);
        let json = serde_json::to_string(&doc).expect("serialize");
        // RFC3339 uses 'T' between date and time and 'Z' or offset for UTC
        assert!(json.contains('T'), "PolicyDoc timestamps should be RFC3339 (contain 'T'); got: {}", json);
        assert!(
            json.contains('Z') || json.contains("+00:00"),
            "PolicyDoc timestamps should be RFC3339 (contain 'Z' or +00:00); got: {}",
            json
        );
    }

    #[test]
    fn test_policy_doc_deserialize_minio_style_rfc3339_timestamps() {
        let minio_style = r#"{"Version":1,"Policy":{"Version":"2012-10-17","Statement":[]},"CreateDate":"2025-03-07T12:00:00Z","UpdateDate":"2025-03-07T12:00:00Z"}"#;
        let doc: PolicyDoc = serde_json::from_str(minio_style).expect("deserialize MinIO-style JSON");
        assert_eq!(doc.version, 1);
        assert!(doc.create_date.is_some());
        assert!(doc.update_date.is_some());
    }

    /// Round-trip: serialize then deserialize PolicyDoc; timestamps must match.
    #[test]
    fn test_policy_doc_timestamp_roundtrip() {
        let policy = Policy::default();
        let doc = PolicyDoc::new(policy);
        let json = serde_json::to_string(&doc).expect("serialize");
        let restored: PolicyDoc = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(doc.create_date, restored.create_date);
        assert_eq!(doc.update_date, restored.update_date);
    }
}
