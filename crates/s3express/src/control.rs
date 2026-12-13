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
use std::collections::BTreeMap;

/// S3 Control XML namespace.
pub const S3_CONTROL_XMLNS: &str = "http://awss3control.amazonaws.com/doc/2018-08-20/";

/// Classified S3 Control operation routed from HTTP method, path, and query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum S3ControlRoute {
    CreateAccessPoint { name: String },
    GetAccessPoint { name: String },
    DeleteAccessPoint { name: String },
    ListAccessPointsForDirectoryBuckets {
        directory_bucket: Option<String>,
        next_token: Option<String>,
        max_results: usize,
    },
    PutAccessPointPolicy { name: String },
    GetAccessPointPolicy { name: String },
    DeleteAccessPointPolicy { name: String },
    PutAccessPointScope { name: String },
    GetAccessPointScope { name: String },
    DeleteAccessPointScope { name: String },
    TagResource { resource_arn: String },
    UntagResource { resource_arn: String, tag_keys: Vec<String> },
    ListTagsForResource { resource_arn: String },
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

/// Parse HTTP method, path, and raw query string into one of the 13 `S3ControlRoute` variants.
pub fn parse_s3_control_route(method: &Method, path: &str, query: Option<&str>) -> Result<S3ControlRoute, ExpressError> {
    let qparams = parse_query_params(query.unwrap_or(""));

    if path == "/v20180820/accesspointfordirectory" {
        if *method != Method::GET {
            return Err(ExpressError::MethodNotAllowed("Expected GET for ListAccessPointsForDirectoryBuckets".into()));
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
        if let Some(name_enc) = rest.strip_suffix("/policy") {
            let name = decode_segment(name_enc)?;
            return match *method {
                Method::PUT => Ok(S3ControlRoute::PutAccessPointPolicy { name }),
                Method::GET => Ok(S3ControlRoute::GetAccessPointPolicy { name }),
                Method::DELETE => Ok(S3ControlRoute::DeleteAccessPointPolicy { name }),
                _ => Err(ExpressError::MethodNotAllowed("Unsupported method on accesspoint policy".into())),
            };
        }
        if let Some(name_enc) = rest.strip_suffix("/scope") {
            let name = decode_segment(name_enc)?;
            return match *method {
                Method::PUT => Ok(S3ControlRoute::PutAccessPointScope { name }),
                Method::GET => Ok(S3ControlRoute::GetAccessPointScope { name }),
                Method::DELETE => Ok(S3ControlRoute::DeleteAccessPointScope { name }),
                _ => Err(ExpressError::MethodNotAllowed("Unsupported method on accesspoint scope".into())),
            };
        }
        if !rest.contains('/') && !rest.is_empty() {
            let name = decode_segment(rest)?;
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
pub fn parse_create_access_point_xml(body: &[u8]) -> Result<CreateAccessPointXmlInput, ExpressError> {
    let text = std::str::from_utf8(body)
        .map_err(|_| ExpressError::MalformedXml("Invalid UTF-8 in CreateAccessPointRequest".into()))?;
    let bucket = extract_xml_tag(text, "Bucket")
        .ok_or_else(|| ExpressError::MalformedXml("Missing <Bucket> in CreateAccessPointRequest".into()))?;
    let scope = if text.contains("<Scope>") {
        Some(parse_access_point_scope_xml(body)?)
    } else {
        None
    };
    let tags = parse_tags_xml(text);
    Ok(CreateAccessPointXmlInput { bucket, scope, tags })
}

/// Parse `PutAccessPointPolicy` XML body (`<Policy>...</Policy>`).
pub fn parse_access_point_policy_xml(body: &[u8]) -> Result<String, ExpressError> {
    let text = std::str::from_utf8(body)
        .map_err(|_| ExpressError::MalformedXml("Invalid UTF-8 in PutAccessPointPolicyRequest".into()))?;
    let raw = extract_xml_tag(text, "Policy")
        .ok_or_else(|| ExpressError::MalformedXml("Missing <Policy> in PutAccessPointPolicyRequest".into()))?;
    Ok(xml_unescape(&raw))
}

/// Parse `PutAccessPointScope` XML body (`<Permissions><Permission>...</Permission></Permissions>`, `<Prefixes><Prefix>...</Prefix></Prefixes>`).
pub fn parse_access_point_scope_xml(body: &[u8]) -> Result<AccessPointScope, ExpressError> {
    let text = std::str::from_utf8(body)
        .map_err(|_| ExpressError::MalformedXml("Invalid UTF-8 in PutAccessPointScopeRequest".into()))?;
    let permissions = extract_all_xml_tags(text, "Permission");
    let prefixes = extract_all_xml_tags(text, "Prefix");
    Ok(AccessPointScope { permissions, prefixes })
}

/// Parse `TagResource` XML body (`<Tags><Tag><Key>..</Key><Value>..</Value></Tag></Tags>`).
pub fn parse_tag_resource_xml(body: &[u8]) -> Result<BTreeMap<String, String>, ExpressError> {
    let text = std::str::from_utf8(body)
        .map_err(|_| ExpressError::MalformedXml("Invalid UTF-8 in TagResourceRequest".into()))?;
    let tags = parse_tags_xml(text);
    if tags.is_empty() {
        return Err(ExpressError::MalformedXml("TagResourceRequest requires at least one <Tag>".into()));
    }
    Ok(tags)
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
pub fn render_list_directory_access_points_xml(
    items: &[&AccessPointRecord],
    next_token: Option<&str>,
) -> String {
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
        items.push_str(&format!(
            "<Tag><Key>{}</Key><Value>{}</Value></Tag>",
            xml_escape(k),
            xml_escape(v)
        ));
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

fn extract_xml_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(xml[start..end].trim().to_owned())
}

fn extract_all_xml_tags(xml: &str, tag: &str) -> Vec<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(s) = rest.find(&open) {
        let after_open = &rest[s + open.len()..];
        let Some(e) = after_open.find(&close) else {
            break;
        };
        out.push(xml_unescape(after_open[..e].trim()));
        rest = &after_open[e + close.len()..];
    }
    out
}

fn parse_tags_xml(xml: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let mut rest = xml;
    while let Some(s) = rest.find("<Tag>") {
        let after = &rest[s + 5..];
        let Some(e) = after.find("</Tag>") else {
            break;
        };
        let block = &after[..e];
        if let (Some(k), Some(v)) = (extract_xml_tag(block, "Key"), extract_xml_tag(block, "Value")) {
            out.insert(xml_unescape(&k), xml_unescape(&v));
        }
        rest = &after[e + 6..];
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

fn xml_unescape(s: &str) -> String {
    s.replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&amp;", "&")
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
            (Method::GET, "/v20180820/accesspointfordirectory", Some("directoryBucket=b--use1-az4--x-s3&maxResults=50"), "ListAccessPointsForDirectoryBuckets"),
            (Method::PUT, "/v20180820/accesspoint/ap--use1-az4--xa-s3/policy", None, "PutAccessPointPolicy"),
            (Method::GET, "/v20180820/accesspoint/ap--use1-az4--xa-s3/policy", None, "GetAccessPointPolicy"),
            (Method::DELETE, "/v20180820/accesspoint/ap--use1-az4--xa-s3/policy", None, "DeleteAccessPointPolicy"),
            (Method::PUT, "/v20180820/accesspoint/ap--use1-az4--xa-s3/scope", None, "PutAccessPointScope"),
            (Method::GET, "/v20180820/accesspoint/ap--use1-az4--xa-s3/scope", None, "GetAccessPointScope"),
            (Method::DELETE, "/v20180820/accesspoint/ap--use1-az4--xa-s3/scope", None, "DeleteAccessPointScope"),
            (Method::POST, "/v20180820/tags/arn%3Aaws%3As3express%3Aus-east-1%3A123%3Abucket%2Fb--use1-az4--x-s3", None, "TagResource"),
            (Method::DELETE, "/v20180820/tags/arn%3Aaws%3As3express%3Aus-east-1%3A123%3Abucket%2Fb--use1-az4--x-s3", Some("tagKeys=env&tagKeys=team"), "UntagResource"),
            (Method::GET, "/v20180820/tags/arn%3Aaws%3As3express%3Aus-east-1%3A123%3Abucket%2Fb--use1-az4--x-s3", None, "ListTagsForResource"),
        ];
        for (m, p, q, expected) in cases {
            assert!(claims_s3_control_request(p));
            let route = parse_s3_control_route(&m, p, q).unwrap();
            assert_eq!(route.operation_name(), expected);
        }
    }
}
