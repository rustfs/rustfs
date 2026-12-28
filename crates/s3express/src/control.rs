// Copyright 2026 RustFS Team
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

//! Independent AWS S3 Control REST/XML wire protocol for the 13 Directory Bucket S3 Control operations:
//! 1. CreateAccessPoint (`PUT /v20180820/accesspoint/{name}`)
//! 2. GetAccessPoint (`GET /v20180820/accesspoint/{name}`)
//! 3. DeleteAccessPoint (`DELETE /v20180820/accesspoint/{name}`)
//! 4. ListAccessPointsForDirectoryBuckets (`GET /v20180820/accesspointfordirectory`)
//! 5. PutAccessPointPolicy (`PUT /v20180820/accesspoint/{name}/policy`)
//! 6. GetAccessPointPolicy (`GET /v20180820/accesspoint/{name}/policy`)
//! 7. DeleteAccessPointPolicy (`DELETE /v20180820/accesspoint/{name}/policy`)
//! 8. PutAccessPointScope (`PUT /v20180820/accesspoint/{name}/scope`)
//! 9. GetAccessPointScope (`GET /v20180820/accesspoint/{name}/scope`)
//! 10. DeleteAccessPointScope (`DELETE /v20180820/accesspoint/{name}/scope`)
//! 11. TagResource (`POST /v20180820/tags/{resourceArn}`)
//! 12. UntagResource (`DELETE /v20180820/tags/{resourceArn}`)
//! 13. ListTagsForResource (`GET /v20180820/tags/{resourceArn}`)

use crate::ExpressError;
use crate::state::{AccessPointRecord, AccessPointScope};
use http::Method;
use percent_encoding::percent_decode_str;
use quick_xml::Reader;
use quick_xml::events::Event;
use std::collections::BTreeMap;

/// S3 Control XML namespace.
pub const S3_CONTROL_XMLNS: &str = "http://awss3control.amazonaws.com/doc/2018-08-20/";

/// Classified S3 Control operation routed from HTTP method, path, and query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum S3ControlRoute {
    CreateAccessPoint {
        name: String,
    },
    GetAccessPoint {
        name: String,
    },
    DeleteAccessPoint {
        name: String,
    },
    ListAccessPointsForDirectoryBuckets {
        directory_bucket: Option<String>,
        next_token: Option<String>,
        max_results: usize,
    },
    PutAccessPointPolicy {
        name: String,
    },
    GetAccessPointPolicy {
        name: String,
    },
    DeleteAccessPointPolicy {
        name: String,
    },
    PutAccessPointScope {
        name: String,
    },
    GetAccessPointScope {
        name: String,
    },
    DeleteAccessPointScope {
        name: String,
    },
    TagResource {
        resource_arn: String,
    },
    UntagResource {
        resource_arn: String,
        tag_keys: Vec<String>,
    },
    ListTagsForResource {
        resource_arn: String,
    },
}

impl S3ControlRoute {
    /// AWS operation name matching `OPERATION_MATRIX.json`.
    #[must_use]
    pub const fn operation_name(&self) -> &'static str {
        match self {
            Self::CreateAccessPoint { .. } => "CreateAccessPoint",
            Self::GetAccessPoint { .. } => "GetAccessPoint",
            Self::DeleteAccessPoint { .. } => "DeleteAccessPoint",
            Self::ListAccessPointsForDirectoryBuckets { .. } => "ListAccessPointsForDirectoryBuckets",
            Self::PutAccessPointPolicy { .. } => "PutAccessPointPolicy",
            Self::GetAccessPointPolicy { .. } => "GetAccessPointPolicy",
            Self::DeleteAccessPointPolicy { .. } => "DeleteAccessPointPolicy",
            Self::PutAccessPointScope { .. } => "PutAccessPointScope",
            Self::GetAccessPointScope { .. } => "GetAccessPointScope",
            Self::DeleteAccessPointScope { .. } => "DeleteAccessPointScope",
            Self::TagResource { .. } => "TagResource",
            Self::UntagResource { .. } => "UntagResource",
            Self::ListTagsForResource { .. } => "ListTagsForResource",
        }
    }

    /// Corresponding `s3express:*` IAM action name.
    #[must_use]
    pub const fn iam_action(&self) -> &'static str {
        match self {
            Self::CreateAccessPoint { .. } => "s3express:CreateAccessPoint",
            Self::GetAccessPoint { .. } => "s3express:GetAccessPoint",
            Self::DeleteAccessPoint { .. } => "s3express:DeleteAccessPoint",
            Self::ListAccessPointsForDirectoryBuckets { .. } => "s3express:ListAccessPointsForDirectoryBuckets",
            Self::PutAccessPointPolicy { .. } => "s3express:PutAccessPointPolicy",
            Self::GetAccessPointPolicy { .. } => "s3express:GetAccessPointPolicy",
            Self::DeleteAccessPointPolicy { .. } => "s3express:DeleteAccessPointPolicy",
            Self::PutAccessPointScope { .. } => "s3express:PutAccessPointScope",
            Self::GetAccessPointScope { .. } => "s3express:GetAccessPointScope",
            Self::DeleteAccessPointScope { .. } => "s3express:DeleteAccessPointScope",
            Self::TagResource { .. } => "s3express:TagResource",
            Self::UntagResource { .. } => "s3express:UntagResource",
            Self::ListTagsForResource { .. } => "s3express:ListTagsForResource",
        }
    }
}

/// Returns `true` if an incoming HTTP request path targets the S3 Control `/v20180820/...` surface.
#[must_use]
pub fn claims_s3_control_request(path: &str) -> bool {
    path.starts_with("/v20180820/accesspoint/")
        || path == "/v20180820/accesspointfordirectory"
        || path.starts_with("/v20180820/tags/")
}

/// Disambiguates S3 Control `/v20180820/...` requests from path-style general-purpose S3 requests
/// targeting a bucket literally named `v20180820`.
#[must_use]
pub fn claims_s3_control_request_with_context(
    path: &str,
    host: Option<&str>,
    has_account_id_header: bool,
    auth_header: Option<&str>,
    query: Option<&str>,
) -> bool {
    if !claims_s3_control_request(path) {
        return false;
    }
    if has_account_id_header {
        return true;
    }
    if let Some(h) = host {
        let host_only = h.split(':').next().unwrap_or(h).trim();
        let lower = host_only.to_ascii_lowercase();
        if lower.starts_with("s3control.") || lower.contains(".s3control.") {
            return true;
        }
    }
    if let Some(auth) = auth_header
        && (auth.contains("/s3control/aws4_request") || auth.contains("/s3express/aws4_request"))
    {
        return true;
    }
    if let Some(q) = query {
        let lower_q = q.to_ascii_lowercase();
        if lower_q.contains("s3control%2faws4_request") || lower_q.contains("s3control/aws4_request") {
            return true;
        }
    }
    false
}

/// Parse HTTP method, path, and raw query string into one of the 13 `S3ControlRoute` variants.
pub fn parse_s3_control_route(method: &Method, path: &str, query: Option<&str>) -> Result<S3ControlRoute, ExpressError> {
    let qparams = parse_query_params(query.unwrap_or(""));

    if path == "/v20180820/accesspointfordirectory" {
        if *method != Method::GET {
            return Err(ExpressError::MethodNotAllowed(
                "Expected GET for ListAccessPointsForDirectoryBuckets".into(),
            ));
        }
        let directory_bucket = qparams.get("directoryBucket").and_then(|v| v.first()).cloned();
        let next_token = qparams.get("nextToken").and_then(|v| v.first()).cloned();
        let max_results = qparams
            .get("maxResults")
            .and_then(|v| v.first())
            .map(|s| {
                s.parse::<usize>()
                    .map_err(|_| ExpressError::InvalidArgument("Invalid maxResults parameter".into()))
            })
            .transpose()?
            .unwrap_or(1000)
            .clamp(1, 1000);
        return Ok(S3ControlRoute::ListAccessPointsForDirectoryBuckets {
            directory_bucket,
            next_token,
            max_results,
        });
    }

    if let Some(rest) = path.strip_prefix("/v20180820/accesspoint/") {
        let decode_ap_name = |enc: &str| -> Result<String, ExpressError> {
            let decoded = decode_segment(enc)?;
            if decoded.is_empty() || decoded.contains('/') || decoded.contains('\0') {
                return Err(ExpressError::InvalidArgument("Invalid access point name in S3 Control path".into()));
            }
            Ok(decoded)
        };
        if let Some(name_enc) = rest.strip_suffix("/policy")
            && !name_enc.contains('/')
            && !name_enc.is_empty()
        {
            let name = decode_ap_name(name_enc)?;
            return match *method {
                Method::PUT => Ok(S3ControlRoute::PutAccessPointPolicy { name }),
                Method::GET => Ok(S3ControlRoute::GetAccessPointPolicy { name }),
                Method::DELETE => Ok(S3ControlRoute::DeleteAccessPointPolicy { name }),
                _ => Err(ExpressError::MethodNotAllowed("Unsupported method on accesspoint policy".into())),
            };
        }
        if let Some(name_enc) = rest.strip_suffix("/scope")
            && !name_enc.contains('/')
            && !name_enc.is_empty()
        {
            let name = decode_ap_name(name_enc)?;
            return match *method {
                Method::PUT => Ok(S3ControlRoute::PutAccessPointScope { name }),
                Method::GET => Ok(S3ControlRoute::GetAccessPointScope { name }),
                Method::DELETE => Ok(S3ControlRoute::DeleteAccessPointScope { name }),
                _ => Err(ExpressError::MethodNotAllowed("Unsupported method on accesspoint scope".into())),
            };
        }
        if !rest.contains('/') && !rest.is_empty() {
            let name = decode_ap_name(rest)?;
            return match *method {
                Method::PUT => Ok(S3ControlRoute::CreateAccessPoint { name }),
                Method::GET => Ok(S3ControlRoute::GetAccessPoint { name }),
                Method::DELETE => Ok(S3ControlRoute::DeleteAccessPoint { name }),
                _ => Err(ExpressError::MethodNotAllowed("Unsupported method on accesspoint".into())),
            };
        }
    }

    if let Some(arn_enc) = path.strip_prefix("/v20180820/tags/") {
        let resource_arn = decode_segment(arn_enc)?;
        if resource_arn.trim().is_empty() || resource_arn.contains('\0') {
            return Err(ExpressError::InvalidArgument("Resource ARN cannot be empty".into()));
        }
        return match *method {
            Method::POST => Ok(S3ControlRoute::TagResource { resource_arn }),
            Method::GET => Ok(S3ControlRoute::ListTagsForResource { resource_arn }),
            Method::DELETE => {
                let tag_keys = qparams.get("tagKeys").cloned().unwrap_or_default();
                Ok(S3ControlRoute::UntagResource { resource_arn, tag_keys })
            }
            _ => Err(ExpressError::MethodNotAllowed("Unsupported method on tags resource".into())),
        };
    }

    Err(ExpressError::InvalidRequest(format!("Unknown S3 Control route: {method} {path}")))
}

/// Parsed `CreateAccessPointRequest` XML payload.
#[derive(Debug, Clone)]
pub struct CreateAccessPointXmlInput {
    pub bucket: String,
    pub scope: Option<AccessPointScope>,
    pub tags: BTreeMap<String, String>,
}

/// Parse `CreateAccessPoint` XML body (extracts `<Bucket>`, optional `<Scope>`, optional `<Tags>`).
/// Uses a real streaming XML parser (`quick-xml`) so namespaces/attributes (`<Scope xmlns="...">`)
/// and XML entity references (`&amp;`, `&quot;`, numeric char refs, CDATA) are handled accurately,
/// literal `<Key>`/`<Value>`/`<Prefix>` whitespace is preserved, and malformed/duplicate/nested
/// leaf elements are rejected with `400 MalformedXML`.
pub fn parse_create_access_point_xml(body: &[u8]) -> Result<CreateAccessPointXmlInput, ExpressError> {
    const LEAF_ELEMENTS: &[&str] = &["Bucket", "Permission", "Prefix", "Key", "Value"];
    let text =
        std::str::from_utf8(body).map_err(|_| ExpressError::MalformedXml("Invalid UTF-8 in CreateAccessPointRequest".into()))?;
    let mut reader = Reader::from_str(text);

    let mut stack: Vec<String> = Vec::new();
    let mut cur_text = String::new();
    let mut bucket: Option<String> = None;
    let mut has_scope = false;
    let mut permissions: Vec<String> = Vec::new();
    let mut prefixes: Vec<String> = Vec::new();
    let mut tags: BTreeMap<String, String> = BTreeMap::new();
    let mut cur_tag_key: Option<String> = None;
    let mut cur_tag_val: Option<String> = None;

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                cur_text.clear();
                let local = local_xml_name(e.name().as_ref())?;
                reject_nested_in_leaf(&stack, &local, LEAF_ELEMENTS)?;
                if local == "Scope" {
                    if has_scope {
                        return Err(ExpressError::MalformedXml("Duplicate <Scope> in CreateAccessPointRequest".into()));
                    }
                    has_scope = true;
                } else if local == "Tag" {
                    cur_tag_key = None;
                    cur_tag_val = None;
                }
                stack.push(local);
            }
            Ok(Event::Empty(e)) => {
                let local = local_xml_name(e.name().as_ref())?;
                reject_nested_in_leaf(&stack, &local, LEAF_ELEMENTS)?;
                let parent = stack.last().map(String::as_str);
                match (parent, local.as_str()) {
                    (_, "Scope") => {
                        if has_scope {
                            return Err(ExpressError::MalformedXml("Duplicate <Scope> in CreateAccessPointRequest".into()));
                        }
                        has_scope = true;
                    }
                    (Some(_), "Bucket") if stack.len() == 1 => {
                        if bucket.is_some() {
                            return Err(ExpressError::MalformedXml("Duplicate <Bucket> in CreateAccessPointRequest".into()));
                        }
                        return Err(ExpressError::MalformedXml("Missing <Bucket> in CreateAccessPointRequest".into()));
                    }
                    (Some("Permissions"), "Permission") | (Some("Scope"), "Permission") => {
                        return Err(ExpressError::MalformedXml("Scope <Permission> cannot be empty".into()));
                    }
                    (Some("Prefixes"), "Prefix") | (Some("Scope"), "Prefix") => {
                        return Err(ExpressError::MalformedXml("Scope <Prefix> cannot be empty".into()));
                    }
                    (Some("Tag"), "Key") => {
                        if cur_tag_key.is_some() {
                            return Err(ExpressError::MalformedXml("Duplicate <Key> in <Tag>".into()));
                        }
                        return Err(ExpressError::MalformedXml("Tag <Key> cannot be empty".into()));
                    }
                    (Some("Tag"), "Value") => {
                        if cur_tag_val.is_some() {
                            return Err(ExpressError::MalformedXml("Duplicate <Value> in <Tag>".into()));
                        }
                        cur_tag_val = Some(String::new());
                    }
                    (_, "Tag") => {
                        return Err(ExpressError::MalformedXml("Tag <Key> cannot be empty".into()));
                    }
                    _ => {}
                }
            }
            Ok(Event::Text(e)) => cur_text.push_str(&decode_xml_text(&e)),
            Ok(Event::GeneralRef(e)) => cur_text.push_str(&decode_xml_general_ref(&e)?),
            Ok(Event::CData(e)) => cur_text.push_str(&e),
            Ok(Event::End(e)) => {
                let local = local_xml_name(e.name().as_ref())?;
                let depth = stack.len();
                let parent = depth.checked_sub(2).and_then(|i| stack.get(i)).cloned();
                let expected = stack.pop();
                if expected.as_deref() != Some(local.as_str()) {
                    return Err(ExpressError::MalformedXml(format!("Mismatched closing tag </{local}>")));
                }
                let val = std::mem::take(&mut cur_text);
                match (parent.as_deref(), local.as_str()) {
                    (Some(_), "Bucket") if depth == 2 => {
                        if bucket.is_some() {
                            return Err(ExpressError::MalformedXml("Duplicate <Bucket> in CreateAccessPointRequest".into()));
                        }
                        let trimmed = val.trim();
                        if trimmed.is_empty() {
                            return Err(ExpressError::MalformedXml("Missing <Bucket> in CreateAccessPointRequest".into()));
                        }
                        bucket = Some(trimmed.to_owned());
                    }
                    (Some("Permissions"), "Permission") | (Some("Scope"), "Permission") => {
                        let trimmed = val.trim();
                        if trimmed.is_empty() {
                            return Err(ExpressError::MalformedXml("Scope <Permission> cannot be empty".into()));
                        }
                        permissions.push(trimmed.to_owned());
                    }
                    (Some("Prefixes"), "Prefix") | (Some("Scope"), "Prefix") => {
                        if val.is_empty() {
                            return Err(ExpressError::MalformedXml("Scope <Prefix> cannot be empty".into()));
                        }
                        prefixes.push(val);
                    }
                    (Some("Tag"), "Key") => {
                        if cur_tag_key.is_some() {
                            return Err(ExpressError::MalformedXml("Duplicate <Key> in <Tag>".into()));
                        }
                        if val.is_empty() {
                            return Err(ExpressError::MalformedXml("Tag <Key> cannot be empty".into()));
                        }
                        cur_tag_key = Some(val);
                    }
                    (Some("Tag"), "Value") => {
                        if cur_tag_val.is_some() {
                            return Err(ExpressError::MalformedXml("Duplicate <Value> in <Tag>".into()));
                        }
                        cur_tag_val = Some(val);
                    }
                    (_, "Tag") => {
                        let key = cur_tag_key
                            .take()
                            .filter(|k| !k.is_empty())
                            .ok_or_else(|| ExpressError::MalformedXml("Tag <Key> cannot be empty".into()))?;
                        if tags.contains_key(&key) {
                            return Err(ExpressError::MalformedXml(format!(
                                "Duplicate tag key '{key}' in CreateAccessPointRequest"
                            )));
                        }
                        tags.insert(key, cur_tag_val.take().unwrap_or_default());
                    }
                    _ => {}
                }
            }
            Ok(Event::Eof) => break,
            Err(err) => return Err(ExpressError::MalformedXml(format!("Malformed CreateAccessPoint XML: {err}"))),
            _ => {}
        }
    }
    if !stack.is_empty() {
        return Err(ExpressError::MalformedXml("Unclosed XML elements in CreateAccessPointRequest".into()));
    }
    let bucket = bucket
        .filter(|b| !b.is_empty())
        .ok_or_else(|| ExpressError::MalformedXml("Missing <Bucket> in CreateAccessPointRequest".into()))?;
    let scope = if has_scope {
        let s = AccessPointScope { permissions, prefixes };
        s.validate()?;
        Some(s)
    } else {
        None
    };
    Ok(CreateAccessPointXmlInput { bucket, scope, tags })
}

/// Parse `PutAccessPointPolicy` XML body (`<Policy>...</Policy>`).
pub fn parse_access_point_policy_xml(body: &[u8]) -> Result<String, ExpressError> {
    const LEAF_ELEMENTS: &[&str] = &["Policy"];
    let text = std::str::from_utf8(body)
        .map_err(|_| ExpressError::MalformedXml("Invalid UTF-8 in PutAccessPointPolicyRequest".into()))?;
    let mut reader = Reader::from_str(text);
    let mut stack: Vec<String> = Vec::new();
    let mut cur_text = String::new();
    let mut saw_policy = false;
    let mut policy: Option<String> = None;

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let local = local_xml_name(e.name().as_ref())?;
                reject_nested_in_leaf(&stack, &local, LEAF_ELEMENTS)?;
                if local == "Policy" {
                    if saw_policy {
                        return Err(ExpressError::MalformedXml("Duplicate <Policy> in PutAccessPointPolicyRequest".into()));
                    }
                    saw_policy = true;
                    cur_text.clear();
                }
                stack.push(local);
            }
            Ok(Event::Empty(e)) => {
                let local = local_xml_name(e.name().as_ref())?;
                reject_nested_in_leaf(&stack, &local, LEAF_ELEMENTS)?;
                if local == "Policy" {
                    if saw_policy {
                        return Err(ExpressError::MalformedXml("Duplicate <Policy> in PutAccessPointPolicyRequest".into()));
                    }
                    return Err(ExpressError::MalformedXml("Missing <Policy> in PutAccessPointPolicyRequest".into()));
                }
            }
            Ok(Event::Text(e)) => {
                if stack.last().map(String::as_str) == Some("Policy") {
                    cur_text.push_str(&decode_xml_text(&e));
                }
            }
            Ok(Event::GeneralRef(e)) => {
                if stack.last().map(String::as_str) == Some("Policy") {
                    cur_text.push_str(&decode_xml_general_ref(&e)?);
                }
            }
            Ok(Event::CData(e)) => {
                if stack.last().map(String::as_str) == Some("Policy") {
                    cur_text.push_str(&e);
                }
            }
            Ok(Event::End(e)) => {
                let local = local_xml_name(e.name().as_ref())?;
                if stack.pop().as_deref() != Some(local.as_str()) {
                    return Err(ExpressError::MalformedXml(format!("Mismatched closing tag </{local}>")));
                }
                if local == "Policy" {
                    let trimmed = std::mem::take(&mut cur_text).trim().to_owned();
                    if trimmed.is_empty() {
                        return Err(ExpressError::MalformedXml("Missing <Policy> in PutAccessPointPolicyRequest".into()));
                    }
                    policy = Some(trimmed);
                }
            }
            Ok(Event::Eof) => break,
            Err(err) => return Err(ExpressError::MalformedXml(format!("Malformed PutAccessPointPolicy XML: {err}"))),
            _ => {}
        }
    }
    if !stack.is_empty() {
        return Err(ExpressError::MalformedXml("Unclosed XML elements in PutAccessPointPolicyRequest".into()));
    }
    policy.ok_or_else(|| ExpressError::MalformedXml("Missing <Policy> in PutAccessPointPolicyRequest".into()))
}

/// Parse `PutAccessPointScope` XML body (`<Permissions><Permission>...</Permission></Permissions>`, `<Prefixes><Prefix>...</Prefix></Prefixes>`).
pub fn parse_access_point_scope_xml(body: &[u8]) -> Result<AccessPointScope, ExpressError> {
    const LEAF_ELEMENTS: &[&str] = &["Permission", "Prefix"];
    let text = std::str::from_utf8(body)
        .map_err(|_| ExpressError::MalformedXml("Invalid UTF-8 in PutAccessPointScopeRequest".into()))?;
    let mut reader = Reader::from_str(text);
    let mut stack: Vec<String> = Vec::new();
    let mut cur_text = String::new();
    let mut saw_scope = false;
    let mut permissions: Vec<String> = Vec::new();
    let mut prefixes: Vec<String> = Vec::new();

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                cur_text.clear();
                let local = local_xml_name(e.name().as_ref())?;
                reject_nested_in_leaf(&stack, &local, LEAF_ELEMENTS)?;
                if local == "Scope" {
                    if saw_scope {
                        return Err(ExpressError::MalformedXml("Duplicate <Scope> in PutAccessPointScopeRequest".into()));
                    }
                    saw_scope = true;
                }
                stack.push(local);
            }
            Ok(Event::Empty(e)) => {
                let local = local_xml_name(e.name().as_ref())?;
                reject_nested_in_leaf(&stack, &local, LEAF_ELEMENTS)?;
                match local.as_str() {
                    "Scope" => {
                        if saw_scope {
                            return Err(ExpressError::MalformedXml("Duplicate <Scope> in PutAccessPointScopeRequest".into()));
                        }
                        saw_scope = true;
                    }
                    "Permission" => {
                        return Err(ExpressError::MalformedXml("Scope <Permission> cannot be empty".into()));
                    }
                    "Prefix" => {
                        return Err(ExpressError::MalformedXml("Scope <Prefix> cannot be empty".into()));
                    }
                    _ => {}
                }
            }
            Ok(Event::Text(e)) => cur_text.push_str(&decode_xml_text(&e)),
            Ok(Event::GeneralRef(e)) => cur_text.push_str(&decode_xml_general_ref(&e)?),
            Ok(Event::CData(e)) => cur_text.push_str(&e),
            Ok(Event::End(e)) => {
                let local = local_xml_name(e.name().as_ref())?;
                if stack.pop().as_deref() != Some(local.as_str()) {
                    return Err(ExpressError::MalformedXml(format!("Mismatched closing tag </{local}>")));
                }
                let val = std::mem::take(&mut cur_text);
                match local.as_str() {
                    "Permission" => {
                        let trimmed = val.trim();
                        if trimmed.is_empty() {
                            return Err(ExpressError::MalformedXml("Scope <Permission> cannot be empty".into()));
                        }
                        permissions.push(trimmed.to_owned());
                    }
                    "Prefix" => {
                        if val.is_empty() {
                            return Err(ExpressError::MalformedXml("Scope <Prefix> cannot be empty".into()));
                        }
                        prefixes.push(val);
                    }
                    _ => {}
                }
            }
            Ok(Event::Eof) => break,
            Err(err) => return Err(ExpressError::MalformedXml(format!("Malformed PutAccessPointScope XML: {err}"))),
            _ => {}
        }
    }
    if !stack.is_empty() {
        return Err(ExpressError::MalformedXml("Unclosed XML elements in PutAccessPointScopeRequest".into()));
    }
    if !saw_scope && permissions.is_empty() && prefixes.is_empty() {
        return Err(ExpressError::MalformedXml("Missing <Scope> in PutAccessPointScopeRequest".into()));
    }
    let scope = AccessPointScope { permissions, prefixes };
    scope.validate()?;
    Ok(scope)
}

/// Parse `TagResource` XML body (`<Tags><Tag><Key>..</Key><Value>..</Value></Tag></Tags>`).
pub fn parse_tag_resource_xml(body: &[u8]) -> Result<BTreeMap<String, String>, ExpressError> {
    const LEAF_ELEMENTS: &[&str] = &["Key", "Value"];
    let text = std::str::from_utf8(body).map_err(|_| ExpressError::MalformedXml("Invalid UTF-8 in TagResourceRequest".into()))?;
    let mut reader = Reader::from_str(text);
    let mut stack: Vec<String> = Vec::new();
    let mut cur_text = String::new();
    let mut tags: BTreeMap<String, String> = BTreeMap::new();
    let mut cur_key: Option<String> = None;
    let mut cur_val: Option<String> = None;

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                cur_text.clear();
                let local = local_xml_name(e.name().as_ref())?;
                reject_nested_in_leaf(&stack, &local, LEAF_ELEMENTS)?;
                if local == "Tag" {
                    cur_key = None;
                    cur_val = None;
                }
                stack.push(local);
            }
            Ok(Event::Empty(e)) => {
                let local = local_xml_name(e.name().as_ref())?;
                reject_nested_in_leaf(&stack, &local, LEAF_ELEMENTS)?;
                let parent = stack.last().map(String::as_str);
                match (parent, local.as_str()) {
                    (Some("Tag"), "Key") => {
                        if cur_key.is_some() {
                            return Err(ExpressError::MalformedXml("Duplicate <Key> in <Tag>".into()));
                        }
                        return Err(ExpressError::MalformedXml("Tag <Key> cannot be empty".into()));
                    }
                    (Some("Tag"), "Value") => {
                        if cur_val.is_some() {
                            return Err(ExpressError::MalformedXml("Duplicate <Value> in <Tag>".into()));
                        }
                        cur_val = Some(String::new());
                    }
                    (_, "Tag") => {
                        return Err(ExpressError::MalformedXml("Tag <Key> cannot be empty".into()));
                    }
                    _ => {}
                }
            }
            Ok(Event::Text(e)) => cur_text.push_str(&decode_xml_text(&e)),
            Ok(Event::GeneralRef(e)) => cur_text.push_str(&decode_xml_general_ref(&e)?),
            Ok(Event::CData(e)) => cur_text.push_str(&e),
            Ok(Event::End(e)) => {
                let local = local_xml_name(e.name().as_ref())?;
                let parent = stack.len().checked_sub(2).and_then(|i| stack.get(i)).cloned();
                if stack.pop().as_deref() != Some(local.as_str()) {
                    return Err(ExpressError::MalformedXml(format!("Mismatched closing tag </{local}>")));
                }
                let val = std::mem::take(&mut cur_text);
                match (parent.as_deref(), local.as_str()) {
                    (Some("Tag"), "Key") => {
                        if cur_key.is_some() {
                            return Err(ExpressError::MalformedXml("Duplicate <Key> in <Tag>".into()));
                        }
                        if val.is_empty() {
                            return Err(ExpressError::MalformedXml("Tag <Key> cannot be empty".into()));
                        }
                        cur_key = Some(val);
                    }
                    (Some("Tag"), "Value") => {
                        if cur_val.is_some() {
                            return Err(ExpressError::MalformedXml("Duplicate <Value> in <Tag>".into()));
                        }
                        cur_val = Some(val);
                    }
                    (_, "Tag") => {
                        let key = cur_key
                            .take()
                            .filter(|k| !k.is_empty())
                            .ok_or_else(|| ExpressError::MalformedXml("Tag <Key> cannot be empty".into()))?;
                        if tags.contains_key(&key) {
                            return Err(ExpressError::MalformedXml(format!("Duplicate tag key '{key}' in TagResourceRequest")));
                        }
                        tags.insert(key, cur_val.take().unwrap_or_default());
                    }
                    _ => {}
                }
            }
            Ok(Event::Eof) => break,
            Err(err) => return Err(ExpressError::MalformedXml(format!("Malformed TagResource XML: {err}"))),
            _ => {}
        }
    }
    if !stack.is_empty() {
        return Err(ExpressError::MalformedXml("Unclosed XML elements in TagResourceRequest".into()));
    }
    if tags.is_empty() {
        return Err(ExpressError::MalformedXml("TagResourceRequest requires at least one <Tag>".into()));
    }
    Ok(tags)
}

fn reject_nested_in_leaf(stack: &[String], child: &str, leaves: &[&str]) -> Result<(), ExpressError> {
    if let Some(parent) = stack.last().map(String::as_str)
        && leaves.contains(&parent)
    {
        return Err(ExpressError::MalformedXml(format!(
            "Unexpected nested element <{child}> inside <{parent}>"
        )));
    }
    Ok(())
}

fn decode_xml_text(e: &quick_xml::events::BytesText<'_>) -> String {
    e.xml_content(quick_xml::XmlVersion::Implicit1_0).into_owned()
}

fn decode_xml_general_ref(e: &quick_xml::events::BytesRef<'_>) -> Result<String, ExpressError> {
    if let Some(ch) = e
        .resolve_char_ref()
        .map_err(|err| ExpressError::MalformedXml(format!("Invalid XML character reference: {err}")))?
    {
        return Ok(ch.to_string());
    }
    let name = e.xml_content(quick_xml::XmlVersion::Implicit1_0);
    match name.as_ref() {
        "amp" => Ok("&".to_owned()),
        "lt" => Ok("<".to_owned()),
        "gt" => Ok(">".to_owned()),
        "quot" => Ok("\"".to_owned()),
        "apos" => Ok("'".to_owned()),
        other => Err(ExpressError::MalformedXml(format!("Unknown XML entity reference: &{other};"))),
    }
}

fn local_xml_name(raw: &str) -> Result<String, ExpressError> {
    let local = raw.rsplit_once(':').map_or(raw, |(_, tail)| tail);
    Ok(local.to_owned())
}

/// Render `CreateAccessPointResult` XML response.
#[must_use]
pub fn render_create_access_point_xml(arn: &str, alias: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><CreateAccessPointResult xmlns="{S3_CONTROL_XMLNS}"><AccessPointArn>{}</AccessPointArn><Alias>{}</Alias></CreateAccessPointResult>"#,
        xml_escape(arn),
        xml_escape(alias)
    )
}

/// Render `GetAccessPointResult` XML response.
#[must_use]
pub fn render_get_access_point_xml(ap: &AccessPointRecord) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><GetAccessPointResult xmlns="{S3_CONTROL_XMLNS}"><Name>{}</Name><Bucket>{}</Bucket><NetworkOrigin>Internet</NetworkOrigin><AccessPointArn>{}</AccessPointArn><Alias>{}</Alias><BucketAccountId>{}</BucketAccountId></GetAccessPointResult>"#,
        xml_escape(&ap.name),
        xml_escape(&ap.bucket_name),
        xml_escape(&ap.arn),
        xml_escape(&ap.alias),
        xml_escape(&ap.account_id)
    )
}

/// Render `ListAccessPointsForDirectoryBucketsResult` XML response.
#[must_use]
pub fn render_list_directory_access_points_xml(items: &[&AccessPointRecord], next_token: Option<&str>) -> String {
    let mut entries = String::new();
    for ap in items {
        entries.push_str(&format!(
            "<AccessPoint><Name>{}</Name><NetworkOrigin>Internet</NetworkOrigin><Bucket>{}</Bucket><AccessPointArn>{}</AccessPointArn><Alias>{}</Alias><BucketAccountId>{}</BucketAccountId></AccessPoint>",
            xml_escape(&ap.name),
            xml_escape(&ap.bucket_name),
            xml_escape(&ap.arn),
            xml_escape(&ap.alias),
            xml_escape(&ap.account_id),
        ));
    }
    let next = next_token
        .map(|t| format!("<NextToken>{}</NextToken>", xml_escape(t)))
        .unwrap_or_default();
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><ListAccessPointsForDirectoryBucketsResult xmlns="{S3_CONTROL_XMLNS}"><AccessPointList>{entries}</AccessPointList>{next}</ListAccessPointsForDirectoryBucketsResult>"#
    )
}

/// Render `GetAccessPointPolicyResult` XML response.
#[must_use]
pub fn render_get_access_point_policy_xml(policy_json: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><GetAccessPointPolicyResult xmlns="{S3_CONTROL_XMLNS}"><Policy>{}</Policy></GetAccessPointPolicyResult>"#,
        xml_escape(policy_json)
    )
}

/// Render `GetAccessPointScopeResult` XML response.
#[must_use]
pub fn render_get_access_point_scope_xml(scope: &AccessPointScope) -> String {
    let perms: String = scope
        .permissions
        .iter()
        .map(|p| format!("<Permission>{}</Permission>", xml_escape(p)))
        .collect();
    let prefs: String = scope
        .prefixes
        .iter()
        .map(|p| format!("<Prefix>{}</Prefix>", xml_escape(p)))
        .collect();
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><GetAccessPointScopeResult xmlns="{S3_CONTROL_XMLNS}"><Scope><Permissions>{perms}</Permissions><Prefixes>{prefs}</Prefixes></Scope></GetAccessPointScopeResult>"#
    )
}

/// Render `ListTagsForResourceResult` XML response.
#[must_use]
pub fn render_list_tags_xml(tags: &BTreeMap<String, String>) -> String {
    let mut items = String::new();
    for (k, v) in tags {
        items.push_str(&format!("<Tag><Key>{}</Key><Value>{}</Value></Tag>", xml_escape(k), xml_escape(v)));
    }
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><ListTagsForResourceResult xmlns="{S3_CONTROL_XMLNS}"><Tags>{items}</Tags></ListTagsForResourceResult>"#
    )
}

fn decode_segment(raw: &str) -> Result<String, ExpressError> {
    percent_decode_str(raw)
        .decode_utf8()
        .map(|s| s.into_owned())
        .map_err(|_| ExpressError::InvalidArgument("Invalid percent-encoded path segment".into()))
}

fn parse_query_params(query: &str) -> BTreeMap<String, Vec<String>> {
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        let dk = percent_decode_str(k).decode_utf8_lossy().into_owned();
        let dv = percent_decode_str(v).decode_utf8_lossy().into_owned();
        out.entry(dk).or_default().push(dv);
    }
    out
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_all_13_s3_control_routes() {
        let cases = [
            (Method::PUT, "/v20180820/accesspoint/ap--use1-az4--xa-s3", None, "CreateAccessPoint"),
            (Method::GET, "/v20180820/accesspoint/ap--use1-az4--xa-s3", None, "GetAccessPoint"),
            (Method::DELETE, "/v20180820/accesspoint/ap--use1-az4--xa-s3", None, "DeleteAccessPoint"),
            (
                Method::GET,
                "/v20180820/accesspointfordirectory",
                Some("directoryBucket=b--use1-az4--x-s3&maxResults=50"),
                "ListAccessPointsForDirectoryBuckets",
            ),
            (
                Method::PUT,
                "/v20180820/accesspoint/ap--use1-az4--xa-s3/policy",
                None,
                "PutAccessPointPolicy",
            ),
            (
                Method::GET,
                "/v20180820/accesspoint/ap--use1-az4--xa-s3/policy",
                None,
                "GetAccessPointPolicy",
            ),
            (
                Method::DELETE,
                "/v20180820/accesspoint/ap--use1-az4--xa-s3/policy",
                None,
                "DeleteAccessPointPolicy",
            ),
            (
                Method::PUT,
                "/v20180820/accesspoint/ap--use1-az4--xa-s3/scope",
                None,
                "PutAccessPointScope",
            ),
            (
                Method::GET,
                "/v20180820/accesspoint/ap--use1-az4--xa-s3/scope",
                None,
                "GetAccessPointScope",
            ),
            (
                Method::DELETE,
                "/v20180820/accesspoint/ap--use1-az4--xa-s3/scope",
                None,
                "DeleteAccessPointScope",
            ),
            (
                Method::POST,
                "/v20180820/tags/arn%3Aaws%3As3express%3Aus-east-1%3A123%3Abucket%2Fb--use1-az4--x-s3",
                None,
                "TagResource",
            ),
            (
                Method::DELETE,
                "/v20180820/tags/arn%3Aaws%3As3express%3Aus-east-1%3A123%3Abucket%2Fb--use1-az4--x-s3",
                Some("tagKeys=env&tagKeys=team"),
                "UntagResource",
            ),
            (
                Method::GET,
                "/v20180820/tags/arn%3Aaws%3As3express%3Aus-east-1%3A123%3Abucket%2Fb--use1-az4--x-s3",
                None,
                "ListTagsForResource",
            ),
        ];
        for (m, p, q, expected) in cases {
            assert!(claims_s3_control_request(p));
            let route = parse_s3_control_route(&m, p, q).unwrap();
            assert_eq!(route.operation_name(), expected);
        }
    }

    #[test]
    fn s3_control_context_disambiguation_does_not_shadow_general_purpose_v20180820_bucket() {
        let path = "/v20180820/tags/my-object";
        assert!(!claims_s3_control_request_with_context(
            path,
            Some("127.0.0.1:9000"),
            false,
            Some("AWS4-HMAC-SHA256 Credential=AKIA/20261220/us-east-1/s3/aws4_request"),
            None,
        ));
        assert!(claims_s3_control_request_with_context(path, Some("127.0.0.1:9000"), true, None, None));
        assert!(claims_s3_control_request_with_context(
            path,
            Some("123456789012.s3control.us-east-1.amazonaws.com"),
            false,
            None,
            None,
        ));
        assert!(claims_s3_control_request_with_context(
            path,
            Some("127.0.0.1:9000"),
            false,
            Some("AWS4-HMAC-SHA256 Credential=AKIA/20261220/us-east-1/s3control/aws4_request"),
            None,
        ));
        assert!(parse_s3_control_route(&Method::GET, "/v20180820/tags/", None).is_err());
        assert!(parse_s3_control_route(&Method::GET, "/v20180820/accesspoint/bad%2Fname", None).is_err());
        assert!(
            parse_create_access_point_xml(
                b"<CreateAccessPointRequest><Bucket>a--use1-az4--x-s3</Bucket><Bucket>b--use1-az4--x-s3</Bucket></CreateAccessPointRequest>"
            )
            .is_err()
        );
        assert!(
            parse_create_access_point_xml(
                b"<CreateAccessPointRequest><Bucket>a--use1-az4--x-s3</Bucket><Tags><Tag><Key></Key><Value>v</Value></Tag></Tags></CreateAccessPointRequest>"
            )
            .is_err()
        );
    }

    #[test]
    fn xml_parsers_decode_general_entities_char_refs_and_cdata_preserving_spaces() {
        let policy_json = r#"{"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": "*", "Action": "s3express:CreateSession", "Resource": "arn:aws:s3express:us-east-1:123456789012:accesspoint/ap--use1-az1--xa-s3"}]}"#;
        let escaped_xml = format!(
            r#"<PutAccessPointPolicyRequest xmlns="{S3_CONTROL_XMLNS}"><Policy>{}</Policy></PutAccessPointPolicyRequest>"#,
            xml_escape(policy_json)
        );
        assert_eq!(parse_access_point_policy_xml(escaped_xml.as_bytes()).unwrap(), policy_json);

        // Numeric character references and CDATA in Policy
        let charref_xml = b"<PutAccessPointPolicyRequest><Policy>{&#34;Version&#x22;:&#34;2012-10-17&#34;}</Policy></PutAccessPointPolicyRequest>";
        assert_eq!(parse_access_point_policy_xml(charref_xml).unwrap(), r#"{"Version":"2012-10-17"}"#);
        let cdata_xml =
            format!("<PutAccessPointPolicyRequest><Policy><![CDATA[{policy_json}]]></Policy></PutAccessPointPolicyRequest>");
        assert_eq!(parse_access_point_policy_xml(cdata_xml.as_bytes()).unwrap(), policy_json);

        // Unknown XML entity fails closed with MalformedXML
        assert!(
            parse_access_point_policy_xml(b"<PutAccessPointPolicyRequest><Policy>&bogus;</Policy></PutAccessPointPolicyRequest>")
                .is_err()
        );

        // CreateAccessPoint + Scope + TagResource preserve entities and interior spaces without splitting
        let cap_xml = r#"<CreateAccessPointRequest xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/">
            <Bucket>b--use1-az1--x-s3</Bucket>
            <Scope>
                <Permissions><Permission>GetObject</Permission></Permissions>
                <Prefixes><Prefix>team &amp; ops/dir&#x2F;</Prefix></Prefixes>
            </Scope>
            <Tags><Tag><Key>owner &amp; team</Key><Value>&quot;core &lt;1&gt;&apos;</Value></Tag></Tags>
        </CreateAccessPointRequest>"#;
        let cap = parse_create_access_point_xml(cap_xml.as_bytes()).unwrap();
        assert_eq!(cap.bucket, "b--use1-az1--x-s3");
        assert_eq!(cap.scope.unwrap().prefixes, vec!["team & ops/dir/"]);
        assert_eq!(cap.tags.get("owner & team").map(String::as_str), Some("\"core <1>'"));

        let scope_xml = r#"<PutAccessPointScopeRequest><Scope><Permissions><Permission>PutObject</Permission></Permissions><Prefixes><Prefix>  a &amp; b/</Prefix></Prefixes></Scope></PutAccessPointScopeRequest>"#;
        let scope = parse_access_point_scope_xml(scope_xml.as_bytes()).unwrap();
        assert_eq!(scope.prefixes, vec!["  a & b/"]);
        let roundtripped_scope = parse_access_point_scope_xml(render_get_access_point_scope_xml(&scope).as_bytes()).unwrap();
        assert_eq!(roundtripped_scope, scope);
        // Trailing space on <Prefix> is preserved literally and therefore rejected by AccessPointScope::validate().
        let trailing_ws_prefix = r#"<PutAccessPointScopeRequest><Scope><Permissions><Permission>PutObject</Permission></Permissions><Prefixes><Prefix>a &amp; b/ </Prefix></Prefixes></Scope></PutAccessPointScopeRequest>"#;
        assert!(parse_access_point_scope_xml(trailing_ws_prefix.as_bytes()).is_err());

        let tag_xml = r#"<TagResourceRequest><Tags><Tag><Key>  k &amp; 1  </Key><Value>  v &quot;2&quot;  </Value></Tag><Tag><Key> ws-only </Key><Value>   </Value></Tag><Tag><Key>empty-val</Key><Value/></Tag></Tags></TagResourceRequest>"#;
        let tags = parse_tag_resource_xml(tag_xml.as_bytes()).unwrap();
        assert_eq!(tags.get("  k & 1  ").map(String::as_str), Some("  v \"2\"  "));
        assert_eq!(tags.get(" ws-only ").map(String::as_str), Some("   "));
        assert_eq!(tags.get("empty-val").map(String::as_str), Some(""));
        let roundtripped_tags = parse_tag_resource_xml(render_list_tags_xml(&tags).as_bytes()).unwrap();
        assert_eq!(roundtripped_tags, tags);

        let cap_ws_xml = r#"<CreateAccessPointRequest><Bucket>b--use1-az1--x-s3</Bucket><Scope><Permissions><Permission>GetObject</Permission></Permissions><Prefixes><Prefix>  leading &amp; dir/</Prefix></Prefixes></Scope><Tags><Tag><Key> env </Key><Value>  prod  </Value></Tag></Tags></CreateAccessPointRequest>"#;
        let cap_ws = parse_create_access_point_xml(cap_ws_xml.as_bytes()).unwrap();
        assert_eq!(cap_ws.scope.unwrap().prefixes, vec!["  leading & dir/"]);
        assert_eq!(cap_ws.tags.get(" env ").map(String::as_str), Some("  prod  "));
    }

    #[test]
    fn xml_parsers_reject_malformed_and_duplicate_leaf_elements() {
        // PutAccessPointPolicy: duplicate/empty/nested/bad-charref/unclosed
        for bad in [
            "<PutAccessPointPolicyRequest><Policy>{}</Policy><Policy>{}</Policy></PutAccessPointPolicyRequest>",
            "<PutAccessPointPolicyRequest><Policy>{}</Policy><Policy/></PutAccessPointPolicyRequest>",
            "<PutAccessPointPolicyRequest><Policy/></PutAccessPointPolicyRequest>",
            "<PutAccessPointPolicyRequest><Policy>   </Policy></PutAccessPointPolicyRequest>",
            "<PutAccessPointPolicyRequest><Policy><nested/>{}</Policy></PutAccessPointPolicyRequest>",
            "<PutAccessPointPolicyRequest><Policy>&#0;</Policy></PutAccessPointPolicyRequest>",
            "<PutAccessPointPolicyRequest><Policy>&#xZZ;</Policy></PutAccessPointPolicyRequest>",
            "<PutAccessPointPolicyRequest><Policy>{}</PutAccessPointPolicyRequest>",
        ] {
            assert!(
                parse_access_point_policy_xml(bad.as_bytes()).is_err(),
                "expected Err for policy XML: {bad}"
            );
        }

        // CreateAccessPoint: duplicate/empty/nested Bucket, Scope, Permission, Prefix, Tag Key/Value
        for bad in [
            "<CreateAccessPointRequest><Bucket>a--use1-az1--x-s3</Bucket><Bucket/></CreateAccessPointRequest>",
            "<CreateAccessPointRequest><Bucket/></CreateAccessPointRequest>",
            "<CreateAccessPointRequest><Bucket>a<nested/>b--use1-az1--x-s3</Bucket></CreateAccessPointRequest>",
            "<CreateAccessPointRequest><Bucket>a--use1-az1--x-s3</Bucket><Scope><Permissions><Permission>GetObject</Permission></Permissions></Scope><Scope><Permissions><Permission>PutObject</Permission></Permissions></Scope></CreateAccessPointRequest>",
            "<CreateAccessPointRequest><Bucket>a--use1-az1--x-s3</Bucket><Scope><Permissions><Permission/></Permissions></Scope></CreateAccessPointRequest>",
            "<CreateAccessPointRequest><Bucket>a--use1-az1--x-s3</Bucket><Scope><Permissions><Permission>GetObject</Permission></Permissions><Prefixes><Prefix/></Prefixes></Scope></CreateAccessPointRequest>",
            "<CreateAccessPointRequest><Bucket>a--use1-az1--x-s3</Bucket><Scope><Permissions><Permission>GetObject</Permission></Permissions><Prefixes><Prefix>a<x/>b/</Prefix></Prefixes></Scope></CreateAccessPointRequest>",
            "<CreateAccessPointRequest><Bucket>a--use1-az1--x-s3</Bucket><Tags><Tag><Key>a</Key><Key>b</Key><Value>v</Value></Tag></Tags></CreateAccessPointRequest>",
            "<CreateAccessPointRequest><Bucket>a--use1-az1--x-s3</Bucket><Tags><Tag><Key>a</Key><Value>1</Value><Value>2</Value></Tag></Tags></CreateAccessPointRequest>",
            "<CreateAccessPointRequest><Bucket>a--use1-az1--x-s3</Bucket><Tags><Tag><Key>a</Key><Value>1</Value></Tag><Tag><Key>a</Key><Value>2</Value></Tag></Tags></CreateAccessPointRequest>",
            "<CreateAccessPointRequest><Bucket>a--use1-az1--x-s3</Bucket><Tags><Tag><Key>a<x/></Key><Value>1</Value></Tag></Tags></CreateAccessPointRequest>",
            "<CreateAccessPointRequest><Bucket>a--use1-az1--x-s3</Bucket><Tags><Tag/></Tags></CreateAccessPointRequest>",
        ] {
            assert!(
                parse_create_access_point_xml(bad.as_bytes()).is_err(),
                "expected Err for create AP XML: {bad}"
            );
        }

        // PutAccessPointScope: duplicate Scope, empty/nested Permission or Prefix
        for bad in [
            "<PutAccessPointScopeRequest><Scope><Permissions><Permission>GetObject</Permission></Permissions></Scope><Scope/></PutAccessPointScopeRequest>",
            "<PutAccessPointScopeRequest><Scope><Permissions><Permission></Permission></Permissions></Scope></PutAccessPointScopeRequest>",
            "<PutAccessPointScopeRequest><Scope><Permissions><Permission/></Permissions></Scope></PutAccessPointScopeRequest>",
            "<PutAccessPointScopeRequest><Scope><Permissions><Permission>GetObject</Permission></Permissions><Prefixes><Prefix></Prefix></Prefixes></Scope></PutAccessPointScopeRequest>",
            "<PutAccessPointScopeRequest><Scope><Permissions><Permission>GetObject</Permission></Permissions><Prefixes><Prefix/></Prefixes></Scope></PutAccessPointScopeRequest>",
            "<PutAccessPointScopeRequest><Scope><Permissions><Permission>Get<x/>Object</Permission></Permissions></Scope></PutAccessPointScopeRequest>",
            "<PutAccessPointScopeRequest><Scope><Permissions><Permission>GetObject</Permission></Permissions><Prefixes><Prefix>a<x/>/</Prefix></Prefixes></Scope></PutAccessPointScopeRequest>",
        ] {
            assert!(parse_access_point_scope_xml(bad.as_bytes()).is_err(), "expected Err for scope XML: {bad}");
        }

        // TagResource: duplicate Key/Value, missing/empty Key even after valid Tag, duplicate tag key, nested leaf, unknown entity
        for bad in [
            "<TagResourceRequest><Tags><Tag><Key>a</Key><Key>b</Key><Value>1</Value></Tag></Tags></TagResourceRequest>",
            "<TagResourceRequest><Tags><Tag><Key>a</Key><Key/></Tag></Tags></TagResourceRequest>",
            "<TagResourceRequest><Tags><Tag><Key>a</Key><Value>1</Value><Value>2</Value></Tag></Tags></TagResourceRequest>",
            "<TagResourceRequest><Tags><Tag><Key>a</Key><Value>1</Value><Value/></Tag></Tags></TagResourceRequest>",
            "<TagResourceRequest><Tags><Tag><Key>good</Key><Value>1</Value></Tag><Tag><Value>orphan</Value></Tag></Tags></TagResourceRequest>",
            "<TagResourceRequest><Tags><Tag><Key></Key><Value>1</Value></Tag></Tags></TagResourceRequest>",
            "<TagResourceRequest><Tags><Tag><Key/><Value>1</Value></Tag></Tags></TagResourceRequest>",
            "<TagResourceRequest><Tags><Tag/></Tags></TagResourceRequest>",
            "<TagResourceRequest><Tags><Tag><Key>dup</Key><Value>1</Value></Tag><Tag><Key>dup</Key><Value>2</Value></Tag></Tags></TagResourceRequest>",
            "<TagResourceRequest><Tags><Tag><Key>a<x/></Key><Value>1</Value></Tag></Tags></TagResourceRequest>",
            "<TagResourceRequest><Tags><Tag><Key>a</Key><Value>1<x/></Value></Tag></Tags></TagResourceRequest>",
            "<TagResourceRequest><Tags><Tag><Key>a</Key><Value>&unknown;</Value></Tag></Tags></TagResourceRequest>",
        ] {
            assert!(parse_tag_resource_xml(bad.as_bytes()).is_err(), "expected Err for tag XML: {bad}");
        }
    }
}
