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

use hashbrown::HashMap;
use jiff::Timestamp;
use rustfs_s3_types::EventName;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// ObjectVersion represents an object version with key and versionId
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct ObjectVersion {
    #[serde(rename = "objectName")]
    pub object_name: String,
    #[serde(rename = "versionId", skip_serializing_if = "Option::is_none")]
    pub version_id: Option<String>,
}

impl ObjectVersion {
    pub fn new(object_name: String, version_id: Option<String>) -> Self {
        Self { object_name, version_id }
    }
}

/// `ApiDetails` contains API information for the audit entry.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ApiDetails {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bucket: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub object: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub objects: Option<Vec<ObjectVersion>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status_code: Option<i32>,
    #[serde(rename = "rx", skip_serializing_if = "Option::is_none")]
    pub input_bytes: Option<i64>,
    #[serde(rename = "tx", skip_serializing_if = "Option::is_none")]
    pub output_bytes: Option<i64>,
    #[serde(rename = "txHeaders", skip_serializing_if = "Option::is_none")]
    pub header_bytes: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_to_first_byte: Option<String>,
    #[serde(rename = "timeToFirstByteInNS", skip_serializing_if = "Option::is_none")]
    pub time_to_first_byte_in_ns: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_to_response: Option<String>,
    #[serde(rename = "timeToResponseInNS", skip_serializing_if = "Option::is_none")]
    pub time_to_response_in_ns: Option<String>,
}

/// Builder for `ApiDetails`.
#[derive(Default, Clone)]
pub struct ApiDetailsBuilder(pub ApiDetails);

macro_rules! optional_setters {
    ($($field:ident($arg:ident: $ty:ty) => $value:expr;)+) => {
        $(
            pub fn $field(mut self, $arg: $ty) -> Self {
                self.0.$field = Some($value);
                self
            }
        )+
    };
}

impl ApiDetailsBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    optional_setters! {
        name(name: impl Into<String>) => name.into();
        bucket(bucket: impl Into<String>) => bucket.into();
        object(object: impl Into<String>) => object.into();
        objects(objects: Vec<ObjectVersion>) => objects;
        status(status: impl Into<String>) => status.into();
        status_code(code: i32) => code;
        input_bytes(bytes: i64) => bytes;
        output_bytes(bytes: i64) => bytes;
        header_bytes(bytes: i64) => bytes;
        time_to_first_byte(t: impl Into<String>) => t.into();
        time_to_first_byte_in_ns(t: impl Into<String>) => t.into();
        time_to_response(t: impl Into<String>) => t.into();
        time_to_response_in_ns(t: impl Into<String>) => t.into();
    }

    pub fn build(self) -> ApiDetails {
        self.0
    }
}

/// `AuditEntry` represents an audit log entry.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct AuditEntry {
    pub version: String,
    #[serde(rename = "deploymentid", skip_serializing_if = "Option::is_none")]
    pub deployment_id: Option<String>,
    #[serde(rename = "siteName", skip_serializing_if = "Option::is_none")]
    pub site_name: Option<String>,
    #[serde(with = "jiff::fmt::serde::timestamp::millisecond::required")]
    pub time: Timestamp,
    pub event: EventName,
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub entry_type: Option<String>,
    pub trigger: String,
    pub api: ApiDetails,
    #[serde(rename = "remotehost", skip_serializing_if = "Option::is_none")]
    pub remote_host: Option<String>,
    // Historical external audit contract: keep `requestID` instead of normalizing
    // this field to `request_id` or `request-id`.
    #[serde(rename = "requestID", skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(rename = "userAgent", skip_serializing_if = "Option::is_none")]
    pub user_agent: Option<String>,
    #[serde(rename = "requestPath", skip_serializing_if = "Option::is_none")]
    pub req_path: Option<String>,
    #[serde(rename = "requestHost", skip_serializing_if = "Option::is_none")]
    pub req_host: Option<String>,
    #[serde(rename = "requestNode", skip_serializing_if = "Option::is_none")]
    pub req_node: Option<String>,
    #[serde(rename = "requestClaims", skip_serializing_if = "Option::is_none")]
    pub req_claims: Option<HashMap<String, Value>>,
    #[serde(rename = "requestQuery", skip_serializing_if = "Option::is_none")]
    pub req_query: Option<HashMap<String, String>>,
    #[serde(rename = "requestHeader", skip_serializing_if = "Option::is_none")]
    pub req_header: Option<HashMap<String, String>>,
    #[serde(rename = "responseHeader", skip_serializing_if = "Option::is_none")]
    pub resp_header: Option<HashMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tags: Option<HashMap<String, Value>>,
    #[serde(rename = "accessKey", skip_serializing_if = "Option::is_none")]
    pub access_key: Option<String>,
    #[serde(rename = "parentUser", skip_serializing_if = "Option::is_none")]
    pub parent_user: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Constructor for `AuditEntry`.
pub struct AuditEntryBuilder(AuditEntry);

impl AuditEntryBuilder {
    /// Create a new builder with all required fields.
    pub fn new(version: impl Into<String>, event: EventName, trigger: impl Into<String>, api: ApiDetails) -> Self {
        Self(AuditEntry {
            version: version.into(),
            time: Timestamp::now(),
            event,
            trigger: trigger.into(),
            api,
            ..Default::default()
        })
    }

    // event
    pub fn version(mut self, version: impl Into<String>) -> Self {
        self.0.version = version.into();
        self
    }

    pub fn event(mut self, event: EventName) -> Self {
        self.0.event = event;
        self
    }

    pub fn api(mut self, api_details: ApiDetails) -> Self {
        self.0.api = api_details;
        self
    }

    optional_setters! {
        deployment_id(id: impl Into<String>) => id.into();
        site_name(name: impl Into<String>) => name.into();
    }

    pub fn time(mut self, time: Timestamp) -> Self {
        self.0.time = time;
        self
    }

    optional_setters! {
        entry_type(entry_type: impl Into<String>) => entry_type.into();
        remote_host(host: impl Into<String>) => host.into();
        request_id(id: impl Into<String>) => id.into();
        user_agent(agent: impl Into<String>) => agent.into();
        req_path(path: impl Into<String>) => path.into();
        req_host(host: impl Into<String>) => host.into();
        req_node(node: impl Into<String>) => node.into();
        req_claims(claims: HashMap<String, Value>) => claims;
        req_query(query: HashMap<String, String>) => query;
        req_header(header: HashMap<String, String>) => header;
        resp_header(header: HashMap<String, String>) => header;
        tags(tags: HashMap<String, Value>) => tags;
        access_key(key: impl Into<String>) => key.into();
        parent_user(user: impl Into<String>) => user.into();
        error(error: impl Into<String>) => error.into();
    }

    /// Construct the final `AuditEntry`.
    pub fn build(self) -> AuditEntry {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[test]
    fn audit_entry_serializes_historical_request_id_field_name() {
        let entry = AuditEntryBuilder::new(
            "1",
            EventName::ObjectCreatedPut,
            "s3",
            ApiDetailsBuilder::new()
                .name("PutObject")
                .status("OK")
                .status_code(200)
                .build(),
        )
        .request_id("req-audit-123")
        .build();

        let value = serde_json::to_value(entry).expect("audit entry should serialize");
        assert_eq!(value["requestID"], Value::String("req-audit-123".to_string()));
        assert!(value.get("request_id").is_none(), "historical audit contract must not expose request_id");
    }

    #[test]
    fn audit_entry_time_serializes_as_epoch_milliseconds() {
        let entry = AuditEntryBuilder::new(
            "1",
            EventName::ObjectCreatedPut,
            "s3",
            ApiDetailsBuilder::new()
                .name("PutObject")
                .status("OK")
                .status_code(200)
                .build(),
        )
        .time(Timestamp::from_millisecond(1_711_423_698_870).expect("timestamp should be valid"))
        .build();

        let value = serde_json::to_value(entry).expect("audit entry should serialize");
        assert_eq!(value["time"], Value::Number(1_711_423_698_870_i64.into()));
    }
}
