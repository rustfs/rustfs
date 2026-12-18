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

//! Canonical AST normalization and structural diffing for `botocore` S3 Vectors models.

use super::{ModelCheckError, ModelDiff};
use serde_json::{Number, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FieldKind {
    Structure,
    Union,
    Document,
    List,
    Map,
    String,
    Integer,
    Long,
    Float,
    Double,
    Boolean,
    Timestamp,
    RecursiveRef(String),
}

impl FieldKind {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Structure => "structure",
            Self::Union => "union",
            Self::Document => "document",
            Self::List => "list",
            Self::Map => "map",
            Self::String => "string",
            Self::Integer => "integer",
            Self::Long => "long",
            Self::Float => "float",
            Self::Double => "double",
            Self::Boolean => "boolean",
            Self::Timestamp => "timestamp",
            Self::RecursiveRef(name) => name.as_str(),
        }
    }
}

impl fmt::Display for FieldKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FieldLocation {
    /// A JSON member's effective wire name. Roots and collection elements are unnamed.
    Body(Option<String>),
    Uri(String),
    QueryString(String),
    Header(String),
}

impl fmt::Display for FieldLocation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Body(None) => formatter.write_str("body"),
            Self::Body(Some(name)) => write!(formatter, "body:{name}"),
            Self::Uri(name) => write!(formatter, "uri:{name}"),
            Self::QueryString(name) => write!(formatter, "querystring:{name}"),
            Self::Header(name) => write!(formatter, "header:{name}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalField {
    pub shape_name: String,
    pub kind: FieldKind,
    pub location: FieldLocation,
    pub required: bool,
    pub enum_values: Vec<String>,
    pub min: Option<Number>,
    pub max: Option<Number>,
    pub pattern: Option<String>,
    pub sensitive: bool,
}

impl CanonicalField {
    pub fn summary(&self) -> String {
        let mut parts = vec![
            format!("type={}", self.kind),
            format!("location={}", self.location),
            format!("required={}", self.required),
        ];
        if !self.enum_values.is_empty() {
            parts.push(format!("enum={:?}", self.enum_values));
        }
        if let Some(min) = &self.min {
            parts.push(format!("min={min}"));
        }
        if let Some(max) = &self.max {
            parts.push(format!("max={max}"));
        }
        if let Some(pattern) = &self.pattern {
            parts.push(format!("pattern={pattern:?}"));
        }
        if self.sensitive {
            parts.push("sensitive=true".to_owned());
        }
        parts.join(", ")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalOperation {
    pub http_method: String,
    pub request_uri: String,
    pub response_code: u16,
    pub uri_parameters: Vec<String>,
    pub query_parameters: BTreeMap<String, String>,
    pub errors: BTreeSet<String>,
    pub input_fields: BTreeMap<String, CanonicalField>,
    pub output_fields: BTreeMap<String, CanonicalField>,
}

impl CanonicalOperation {
    pub fn endpoint_summary(&self) -> String {
        format!("{} {} -> {}", self.http_method, self.request_uri, self.response_code)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalErrorShape {
    pub code: String,
    pub http_status_code: u16,
    pub sender_fault: bool,
    pub fields: BTreeMap<String, CanonicalField>,
}

impl CanonicalErrorShape {
    pub fn summary(&self) -> String {
        format!(
            "code={}, httpStatusCode={}, senderFault={}",
            self.code, self.http_status_code, self.sender_fault
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalPaginator {
    pub input_tokens: Vec<String>,
    pub output_tokens: Vec<String>,
    pub limit_key: Option<String>,
    pub result_keys: Vec<String>,
    pub more_results: Option<String>,
    pub non_aggregate_keys: Vec<String>,
}

fn format_keys(keys: &[String]) -> String {
    match keys {
        [] => "<none>".to_owned(),
        [key] => format!("{key:?}"),
        _ => format!("{keys:?}"),
    }
}

impl CanonicalPaginator {
    pub fn summary(&self) -> String {
        format!(
            "input_token={}, output_token={}, limit_key={}, result_key={}, more_results={}, non_aggregate_keys={:?}",
            format_keys(&self.input_tokens),
            format_keys(&self.output_tokens),
            fmt_opt_str(self.limit_key.as_deref()),
            format_keys(&self.result_keys),
            fmt_opt_str(self.more_results.as_deref()),
            self.non_aggregate_keys
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalServiceModel {
    pub metadata: BTreeMap<String, String>,
    pub operations: BTreeMap<String, CanonicalOperation>,
    pub error_shapes: BTreeMap<String, CanonicalErrorShape>,
    pub paginators: BTreeMap<String, CanonicalPaginator>,
}

/// Intermediate shape representation shared between the JSON parser and the pure-Rust baseline spec.
#[derive(Debug, Clone)]
pub(super) struct RawMember {
    pub shape: String,
    pub location: FieldLocation,
    pub sensitive: bool,
}

#[derive(Debug, Clone)]
pub(super) enum RawShapeBody {
    Structure {
        union: bool,
        document: bool,
        required: BTreeSet<String>,
        members: BTreeMap<String, RawMember>,
    },
    List {
        member: String,
        min: Option<i64>,
        max: Option<i64>,
    },
    Map {
        key: String,
        value: String,
        min: Option<i64>,
        max: Option<i64>,
    },
    String {
        enum_values: Vec<String>,
        min: Option<i64>,
        max: Option<i64>,
        pattern: Option<String>,
    },
    Number {
        kind: FieldKind,
        min: Option<Number>,
        max: Option<Number>,
    },
    Boolean,
    Timestamp,
}

#[derive(Debug, Clone)]
pub(super) struct RawShape {
    pub sensitive: bool,
    pub exception: Option<(String, u16, bool)>,
    pub body: RawShapeBody,
}

#[derive(Debug, Clone)]
pub(super) struct RawOperation {
    pub http_method: String,
    pub request_uri: String,
    pub response_code: u16,
    pub input_shape: Option<String>,
    pub output_shape: Option<String>,
    pub errors: BTreeSet<String>,
}

impl CanonicalServiceModel {
    pub fn from_botocore(
        service: &Value,
        paginators: &Value,
        paginators_extras: Option<&Value>,
    ) -> Result<Self, ModelCheckError> {
        let meta_obj = service
            .get("metadata")
            .and_then(Value::as_object)
            .ok_or_else(|| ModelCheckError::InvalidModel("service-2.json missing metadata object".into()))?;
        let mut metadata = BTreeMap::new();
        for key in [
            "apiVersion",
            "protocol",
            "serviceId",
            "signingName",
            "signatureVersion",
            "uid",
        ] {
            let value = meta_obj
                .get(key)
                .and_then(Value::as_str)
                .ok_or_else(|| ModelCheckError::InvalidModel(format!("metadata missing string field `{key}`")))?;
            metadata.insert(key.to_owned(), value.to_owned());
        }

        let shapes_obj = service
            .get("shapes")
            .and_then(Value::as_object)
            .ok_or_else(|| ModelCheckError::InvalidModel("service-2.json missing shapes object".into()))?;
        let mut raw_shapes = BTreeMap::new();
        for (shape_name, shape_val) in shapes_obj {
            raw_shapes.insert(shape_name.clone(), parse_raw_shape(shape_name, shape_val)?);
        }

        let ops_obj = service
            .get("operations")
            .and_then(Value::as_object)
            .ok_or_else(|| ModelCheckError::InvalidModel("service-2.json missing operations object".into()))?;
        let mut raw_ops = BTreeMap::new();
        for (op_name, op_val) in ops_obj {
            raw_ops.insert(op_name.clone(), parse_raw_operation(op_name, op_val)?);
        }

        let parsed_paginators = parse_paginators(paginators, paginators_extras)?;
        Self::build(metadata, &raw_shapes, &raw_ops, parsed_paginators)
    }

    pub(super) fn build(
        metadata: BTreeMap<String, String>,
        shapes: &BTreeMap<String, RawShape>,
        raw_ops: &BTreeMap<String, RawOperation>,
        paginators: BTreeMap<String, CanonicalPaginator>,
    ) -> Result<Self, ModelCheckError> {
        let mut error_shapes = BTreeMap::new();
        for (shape_name, shape) in shapes {
            if let Some((code, http_status_code, sender_fault)) = &shape.exception {
                let mut fields = BTreeMap::new();
                let mut stack = Vec::new();
                expand_shape(
                    shapes,
                    shape_name,
                    "error",
                    FieldLocation::Body(None),
                    true,
                    false,
                    &mut stack,
                    &mut fields,
                )?;
                error_shapes.insert(
                    shape_name.clone(),
                    CanonicalErrorShape {
                        code: code.clone(),
                        http_status_code: *http_status_code,
                        sender_fault: *sender_fault,
                        fields,
                    },
                );
            }
        }

        let mut operations = BTreeMap::new();
        for (op_name, raw_op) in raw_ops {
            let uri_parameters = extract_uri_template_params(&raw_op.request_uri)?;
            let mut query_parameters = BTreeMap::new();
            let mut input_fields = BTreeMap::new();
            if let Some(input_shape_name) = &raw_op.input_shape {
                let input_shape = shapes.get(input_shape_name).ok_or_else(|| {
                    ModelCheckError::InvalidModel(format!(
                        "operation {op_name} references unknown input shape {input_shape_name}"
                    ))
                })?;
                if let RawShapeBody::Structure { members, .. } = &input_shape.body {
                    for (member_name, member_def) in members {
                        if let FieldLocation::QueryString(loc_name) = &member_def.location {
                            query_parameters.insert(member_name.clone(), loc_name.clone());
                        }
                    }
                }
                let mut stack = Vec::new();
                expand_shape(
                    shapes,
                    input_shape_name,
                    "input",
                    FieldLocation::Body(None),
                    true,
                    false,
                    &mut stack,
                    &mut input_fields,
                )?;
            }

            let mut output_fields = BTreeMap::new();
            if let Some(output_shape_name) = &raw_op.output_shape {
                let mut stack = Vec::new();
                expand_shape(
                    shapes,
                    output_shape_name,
                    "output",
                    FieldLocation::Body(None),
                    true,
                    false,
                    &mut stack,
                    &mut output_fields,
                )?;
            }

            for err_name in &raw_op.errors {
                if !error_shapes.contains_key(err_name) {
                    return Err(ModelCheckError::InvalidModel(format!(
                        "operation {op_name} references non-exception error shape {err_name}"
                    )));
                }
            }

            operations.insert(
                op_name.clone(),
                CanonicalOperation {
                    http_method: raw_op.http_method.clone(),
                    request_uri: raw_op.request_uri.clone(),
                    response_code: raw_op.response_code,
                    uri_parameters,
                    query_parameters,
                    errors: raw_op.errors.clone(),
                    input_fields,
                    output_fields,
                },
            );
        }

        Ok(Self {
            metadata,
            operations,
            error_shapes,
            paginators,
        })
    }
}

#[allow(clippy::too_many_arguments)]
fn expand_shape<'a>(
    shapes: &'a BTreeMap<String, RawShape>,
    shape_name: &'a str,
    path: &str,
    location: FieldLocation,
    required: bool,
    member_sensitive: bool,
    ancestors: &mut Vec<&'a str>,
    out: &mut BTreeMap<String, CanonicalField>,
) -> Result<(), ModelCheckError> {
    let shape = shapes
        .get(shape_name)
        .ok_or_else(|| ModelCheckError::InvalidModel(format!("unknown shape `{shape_name}` at `{path}`")))?;
    let sensitive = shape.sensitive || member_sensitive;

    // Shape references form a graph independent of the JSON nesting depth.
    if ancestors.len() >= 64 {
        return Err(ModelCheckError::InvalidModel(format!("shape nesting exceeds 64 at `{path}`")));
    }
    let mut field = CanonicalField {
        shape_name: shape_name.to_owned(),
        kind: FieldKind::Structure,
        location,
        required,
        enum_values: Vec::new(),
        min: None,
        max: None,
        pattern: None,
        sensitive,
    };
    if ancestors.contains(&shape_name) {
        field.kind = FieldKind::RecursiveRef(shape_name.to_owned());
        out.insert(path.to_owned(), field);
        return Ok(());
    }

    ancestors.push(shape_name);
    match &shape.body {
        RawShapeBody::Structure {
            union,
            document,
            required: req_set,
            members,
        } => {
            if *document {
                field.kind = FieldKind::Document;
            } else {
                if *union {
                    field.kind = FieldKind::Union;
                }
                for (member_name, member) in members {
                    expand_shape(
                        shapes,
                        &member.shape,
                        &format!("{path}.{member_name}"),
                        member.location.clone(),
                        req_set.contains(member_name),
                        member.sensitive,
                        ancestors,
                        out,
                    )?;
                }
            }
        }
        RawShapeBody::List { member, min, max } => {
            field.kind = FieldKind::List;
            field.min = min.map(Number::from);
            field.max = max.map(Number::from);
            expand_shape(
                shapes,
                member,
                &format!("{path}[]"),
                FieldLocation::Body(None),
                true,
                false,
                ancestors,
                out,
            )?;
        }
        RawShapeBody::Map { key, value, min, max } => {
            field.kind = FieldKind::Map;
            field.min = min.map(Number::from);
            field.max = max.map(Number::from);
            for (element, target) in [("key", key), ("value", value)] {
                expand_shape(
                    shapes,
                    target,
                    &format!("{path}.<{element}>"),
                    FieldLocation::Body(None),
                    true,
                    false,
                    ancestors,
                    out,
                )?;
            }
        }
        RawShapeBody::String {
            enum_values,
            min,
            max,
            pattern,
        } => {
            field.kind = FieldKind::String;
            field.enum_values.clone_from(enum_values);
            field.min = min.map(Number::from);
            field.max = max.map(Number::from);
            field.pattern.clone_from(pattern);
        }
        RawShapeBody::Number { kind, min, max } => {
            field.kind = kind.clone();
            field.min.clone_from(min);
            field.max.clone_from(max);
        }
        RawShapeBody::Boolean => field.kind = FieldKind::Boolean,
        RawShapeBody::Timestamp => field.kind = FieldKind::Timestamp,
    }
    ancestors.pop();
    out.insert(path.to_owned(), field);
    Ok(())
}

fn parse_raw_shape(shape_name: &str, value: &Value) -> Result<RawShape, ModelCheckError> {
    let obj = value
        .as_object()
        .ok_or_else(|| ModelCheckError::InvalidModel(format!("shape `{shape_name}` is not an object")))?;
    let ty = obj
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| ModelCheckError::InvalidModel(format!("shape `{shape_name}` missing `type`")))?;
    let sensitive = obj.get("sensitive").and_then(Value::as_bool).unwrap_or(false);
    let is_exception = obj.get("exception").and_then(Value::as_bool).unwrap_or(false);
    let exception = if is_exception {
        let error_obj = obj.get("error").and_then(Value::as_object);
        let is_server_fault = obj.get("fault").and_then(Value::as_bool).unwrap_or(false);
        let default_status = if is_server_fault { 500 } else { 400 };
        let status = match error_obj.and_then(|err| err.get("httpStatusCode")) {
            Some(code_val) => u16::try_from(
                code_val
                    .as_u64()
                    .ok_or_else(|| ModelCheckError::InvalidModel(format!("invalid httpStatusCode on `{shape_name}`")))?,
            )
            .map_err(|_| ModelCheckError::InvalidModel(format!("out-of-range httpStatusCode on `{shape_name}`")))?,
            None => default_status,
        };
        let sender_fault = error_obj
            .and_then(|err| err.get("senderFault"))
            .and_then(Value::as_bool)
            .unwrap_or(!is_server_fault);
        let code = match error_obj.and_then(|err| err.get("code")) {
            None => shape_name,
            Some(value) => value
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| ModelCheckError::InvalidModel(format!("invalid error code on `{shape_name}`")))?,
        };
        Some((code.to_owned(), status, sender_fault))
    } else {
        None
    };

    let bound = |key: &str| -> Result<Option<Number>, ModelCheckError> {
        let Some(value) = obj.get(key) else { return Ok(None) };
        let number = value
            .as_number()
            .filter(|n| matches!(ty, "float" | "double") || n.is_i64())
            .ok_or_else(|| ModelCheckError::InvalidModel(format!("invalid `{key}` on `{shape_name}`")))?;
        Ok(Some(number.clone()))
    };
    let min_bound = bound("min")?;
    let max_bound = bound("max")?;
    let min = min_bound.as_ref().and_then(Number::as_i64);
    let max = max_bound.as_ref().and_then(Number::as_i64);

    let body = match ty {
        "structure" => {
            let union = obj.get("union").and_then(Value::as_bool).unwrap_or(false);
            let document = obj.get("document").and_then(Value::as_bool).unwrap_or(false);
            let mut required = BTreeSet::new();
            if let Some(req_arr) = obj.get("required").and_then(Value::as_array) {
                for item in req_arr {
                    let name = item
                        .as_str()
                        .ok_or_else(|| ModelCheckError::InvalidModel(format!("non-string required entry on `{shape_name}`")))?;
                    required.insert(name.to_owned());
                }
            }
            let mut members = BTreeMap::new();
            if let Some(members_obj) = obj.get("members").and_then(Value::as_object) {
                for (member_name, member_val) in members_obj {
                    let m_obj = member_val.as_object().ok_or_else(|| {
                        ModelCheckError::InvalidModel(format!("member `{shape_name}.{member_name}` is not an object"))
                    })?;
                    let target_shape = m_obj.get("shape").and_then(Value::as_str).ok_or_else(|| {
                        ModelCheckError::InvalidModel(format!("member `{shape_name}.{member_name}` missing shape"))
                    })?;
                    let loc_name = match m_obj.get("locationName") {
                        None => member_name.as_str(),
                        Some(name) => name.as_str().ok_or_else(|| {
                            ModelCheckError::InvalidModel(format!("invalid locationName on `{shape_name}.{member_name}`"))
                        })?,
                    };
                    let location = match m_obj.get("location").and_then(Value::as_str) {
                        None => FieldLocation::Body(Some(loc_name.to_owned())),
                        Some("uri") => FieldLocation::Uri(loc_name.to_owned()),
                        Some("querystring") => FieldLocation::QueryString(loc_name.to_owned()),
                        Some("header") => FieldLocation::Header(loc_name.to_owned()),
                        Some(other) => {
                            return Err(ModelCheckError::InvalidModel(format!(
                                "unsupported location `{other}` on `{shape_name}.{member_name}`"
                            )));
                        }
                    };
                    let m_sensitive = m_obj.get("sensitive").and_then(Value::as_bool).unwrap_or(false);
                    members.insert(
                        member_name.clone(),
                        RawMember {
                            shape: target_shape.to_owned(),
                            location,
                            sensitive: m_sensitive,
                        },
                    );
                }
            }
            RawShapeBody::Structure {
                union,
                document,
                required,
                members,
            }
        }
        "list" => {
            let member = obj
                .get("member")
                .and_then(Value::as_object)
                .and_then(|m| m.get("shape"))
                .and_then(Value::as_str)
                .ok_or_else(|| ModelCheckError::InvalidModel(format!("list `{shape_name}` missing member.shape")))?
                .to_owned();
            RawShapeBody::List { member, min, max }
        }
        "map" => {
            let key = obj
                .get("key")
                .and_then(Value::as_object)
                .and_then(|m| m.get("shape"))
                .and_then(Value::as_str)
                .ok_or_else(|| ModelCheckError::InvalidModel(format!("map `{shape_name}` missing key.shape")))?
                .to_owned();
            let value = obj
                .get("value")
                .and_then(Value::as_object)
                .and_then(|m| m.get("shape"))
                .and_then(Value::as_str)
                .ok_or_else(|| ModelCheckError::InvalidModel(format!("map `{shape_name}` missing value.shape")))?
                .to_owned();
            RawShapeBody::Map { key, value, min, max }
        }
        "string" => {
            let mut enum_values = Vec::new();
            if let Some(arr) = obj.get("enum").and_then(Value::as_array) {
                for item in arr {
                    let variant = item
                        .as_str()
                        .ok_or_else(|| ModelCheckError::InvalidModel(format!("non-string enum variant on `{shape_name}`")))?;
                    enum_values.push(variant.to_owned());
                }
            }
            let pattern = match obj.get("pattern") {
                None => None,
                Some(v) => Some(
                    v.as_str()
                        .ok_or_else(|| ModelCheckError::InvalidModel(format!("non-string pattern on `{shape_name}`")))?
                        .to_owned(),
                ),
            };
            RawShapeBody::String {
                enum_values,
                min,
                max,
                pattern,
            }
        }
        "integer" | "long" | "float" | "double" => RawShapeBody::Number {
            kind: match ty {
                "long" => FieldKind::Long,
                "float" => FieldKind::Float,
                "double" => FieldKind::Double,
                _ => FieldKind::Integer,
            },
            min: min_bound,
            max: max_bound,
        },
        "boolean" => RawShapeBody::Boolean,
        "timestamp" => RawShapeBody::Timestamp,
        other => {
            return Err(ModelCheckError::InvalidModel(format!(
                "unsupported shape type `{other}` on `{shape_name}`"
            )));
        }
    };

    Ok(RawShape {
        sensitive,
        exception,
        body,
    })
}

fn parse_raw_operation(op_name: &str, value: &Value) -> Result<RawOperation, ModelCheckError> {
    let obj = value
        .as_object()
        .ok_or_else(|| ModelCheckError::InvalidModel(format!("operation `{op_name}` is not an object")))?;
    let http = obj
        .get("http")
        .and_then(Value::as_object)
        .ok_or_else(|| ModelCheckError::InvalidModel(format!("operation `{op_name}` missing `http`")))?;
    let http_method = http
        .get("method")
        .and_then(Value::as_str)
        .ok_or_else(|| ModelCheckError::InvalidModel(format!("operation `{op_name}` missing `http.method`")))?
        .to_owned();
    let request_uri = http
        .get("requestUri")
        .and_then(Value::as_str)
        .ok_or_else(|| ModelCheckError::InvalidModel(format!("operation `{op_name}` missing `http.requestUri`")))?
        .to_owned();
    let response_code = match http.get("responseCode") {
        Some(code) => u16::try_from(
            code.as_u64()
                .ok_or_else(|| ModelCheckError::InvalidModel(format!("operation `{op_name}` invalid responseCode")))?,
        )
        .map_err(|_| ModelCheckError::InvalidModel(format!("operation `{op_name}` responseCode out of range")))?,
        None => 200,
    };
    let input_shape = obj
        .get("input")
        .and_then(Value::as_object)
        .and_then(|inp| inp.get("shape"))
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let output_shape = obj
        .get("output")
        .and_then(Value::as_object)
        .and_then(|out| out.get("shape"))
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let mut errors = BTreeSet::new();
    if let Some(err_arr) = obj.get("errors").and_then(Value::as_array) {
        for err in err_arr {
            let err_shape = err
                .as_object()
                .and_then(|e| e.get("shape"))
                .and_then(Value::as_str)
                .ok_or_else(|| ModelCheckError::InvalidModel(format!("operation `{op_name}` malformed error entry")))?;
            errors.insert(err_shape.to_owned());
        }
    }
    Ok(RawOperation {
        http_method,
        request_uri,
        response_code,
        input_shape,
        output_shape,
        errors,
    })
}

fn parse_paginators(
    paginators: &Value,
    paginators_extras: Option<&Value>,
) -> Result<BTreeMap<String, CanonicalPaginator>, ModelCheckError> {
    let base = paginators
        .get("pagination")
        .and_then(Value::as_object)
        .ok_or_else(|| ModelCheckError::InvalidModel("paginators-1.json missing `pagination` object".into()))?;
    let mut merged = base.clone();
    // Botocore merges by operation and then by property. Token expressions and lists
    // are replaced in full, including an explicitly empty non_aggregate_keys list.
    if let Some(extras) = paginators_extras {
        let overrides = extras
            .pointer("/merge/pagination")
            .and_then(Value::as_object)
            .ok_or_else(|| ModelCheckError::InvalidModel("paginator merge.pagination must be an object".into()))?;
        for (name, spec) in overrides {
            let fields = spec
                .as_object()
                .ok_or_else(|| ModelCheckError::InvalidModel(format!("paginator extra `{name}` is not an object")))?;
            let entry = merged
                .entry(name.clone())
                .or_insert_with(|| Value::Object(Default::default()));
            let target = entry
                .as_object_mut()
                .ok_or_else(|| ModelCheckError::InvalidModel(format!("paginator `{name}` is not an object")))?;
            target.extend(fields.clone());
        }
    }

    let mut result = BTreeMap::new();
    for (name, spec) in merged {
        let spec = spec
            .as_object()
            .ok_or_else(|| ModelCheckError::InvalidModel(format!("paginator `{name}` is not an object")))?;
        let keys = |property: &str| -> Result<Vec<String>, ModelCheckError> {
            let invalid = || ModelCheckError::InvalidModel(format!("invalid paginator `{name}.{property}`"));
            match spec.get(property) {
                None => Ok(Vec::new()),
                Some(Value::String(key)) if property != "non_aggregate_keys" => Ok(vec![key.clone()]),
                Some(Value::Array(items)) if !items.is_empty() || property == "non_aggregate_keys" => items
                    .iter()
                    .map(|key| key.as_str().map(ToOwned::to_owned).ok_or_else(invalid))
                    .collect(),
                _ => Err(invalid()),
            }
        };
        let paginator = CanonicalPaginator {
            input_tokens: keys("input_token")?,
            output_tokens: keys("output_token")?,
            limit_key: parse_opt_paginator_str(spec.get("limit_key"), &name, "limit_key")?,
            result_keys: keys("result_key")?,
            more_results: parse_opt_paginator_str(spec.get("more_results"), &name, "more_results")?,
            non_aggregate_keys: keys("non_aggregate_keys")?,
        };
        result.insert(name, paginator);
    }
    Ok(result)
}

fn parse_opt_paginator_str(value: Option<&Value>, op_name: &str, field: &str) -> Result<Option<String>, ModelCheckError> {
    match value {
        None => Ok(None),
        Some(v) => v
            .as_str()
            .map(|s| Some(s.to_owned()))
            .ok_or_else(|| ModelCheckError::InvalidModel(format!("paginator `{op_name}.{field}` must be a string"))),
    }
}

pub(super) fn extract_uri_template_params(uri: &str) -> Result<Vec<String>, ModelCheckError> {
    let mut params = Vec::new();
    let mut rest = uri;
    while let Some(open) = rest.find('{') {
        let after_open = &rest[open + 1..];
        let Some(close) = after_open.find('}') else {
            return Err(ModelCheckError::InvalidModel(format!("unclosed URI template brace in `{uri}`")));
        };
        let raw_param = &after_open[..close];
        let clean = raw_param.strip_prefix('+').unwrap_or(raw_param);
        if clean.is_empty() {
            return Err(ModelCheckError::InvalidModel(format!("empty URI template parameter in `{uri}`")));
        }
        params.push(clean.to_owned());
        rest = &after_open[close + 1..];
    }
    Ok(params)
}

/// Compare two canonical models and return all `(operation, field_path, old_definition, new_definition)` diffs.
pub fn diff_canonical_models(old: &CanonicalServiceModel, new: &CanonicalServiceModel) -> Vec<ModelDiff> {
    let mut diffs = Vec::new();

    // 1. Service metadata
    let all_meta_keys: BTreeSet<&String> = old.metadata.keys().chain(new.metadata.keys()).collect();
    for key in all_meta_keys {
        let old_val = old.metadata.get(key).map(String::as_str).unwrap_or("<absent>");
        let new_val = new.metadata.get(key).map(String::as_str).unwrap_or("<absent>");
        if old_val != new_val {
            diffs.push(ModelDiff::new("<service>", format!("metadata.{key}"), old_val, new_val));
        }
    }

    // 2. Global exception shapes
    let all_err_names: BTreeSet<&String> = old.error_shapes.keys().chain(new.error_shapes.keys()).collect();
    for err_name in all_err_names {
        let scope = format!("<error:{err_name}>");
        match (old.error_shapes.get(err_name), new.error_shapes.get(err_name)) {
            (None, Some(added)) => {
                diffs.push(ModelDiff::new(scope, "exception", "<absent>", added.summary()));
            }
            (Some(removed), None) => {
                diffs.push(ModelDiff::new(scope, "exception", removed.summary(), "<absent>"));
            }
            (Some(old_err), Some(new_err)) => {
                if old_err.code != new_err.code {
                    diffs.push(ModelDiff::new(&scope, "code", &old_err.code, &new_err.code));
                }
                if old_err.http_status_code != new_err.http_status_code {
                    diffs.push(ModelDiff::new(
                        &scope,
                        "httpStatusCode",
                        old_err.http_status_code.to_string(),
                        new_err.http_status_code.to_string(),
                    ));
                }
                if old_err.sender_fault != new_err.sender_fault {
                    diffs.push(ModelDiff::new(
                        &scope,
                        "senderFault",
                        old_err.sender_fault.to_string(),
                        new_err.sender_fault.to_string(),
                    ));
                }
                diff_field_maps(&scope, &old_err.fields, &new_err.fields, &mut diffs);
            }
            (None, None) => {}
        }
    }

    // 3. Operations (HTTP bindings, URI/query params, errors, recursive input & output fields)
    let all_op_names: BTreeSet<&String> = old.operations.keys().chain(new.operations.keys()).collect();
    for op_name in all_op_names {
        match (old.operations.get(op_name), new.operations.get(op_name)) {
            (None, Some(added)) => {
                diffs.push(ModelDiff::new(op_name.as_str(), "operation", "<absent>", added.endpoint_summary()));
            }
            (Some(removed), None) => {
                diffs.push(ModelDiff::new(op_name.as_str(), "operation", removed.endpoint_summary(), "<absent>"));
            }
            (Some(old_op), Some(new_op)) => {
                if old_op.http_method != new_op.http_method {
                    diffs.push(ModelDiff::new(op_name.as_str(), "http.method", &old_op.http_method, &new_op.http_method));
                }
                if old_op.request_uri != new_op.request_uri {
                    diffs.push(ModelDiff::new(
                        op_name.as_str(),
                        "http.requestUri",
                        &old_op.request_uri,
                        &new_op.request_uri,
                    ));
                }
                if old_op.response_code != new_op.response_code {
                    diffs.push(ModelDiff::new(
                        op_name.as_str(),
                        "http.responseCode",
                        old_op.response_code.to_string(),
                        new_op.response_code.to_string(),
                    ));
                }
                if old_op.uri_parameters != new_op.uri_parameters {
                    diffs.push(ModelDiff::new(
                        op_name.as_str(),
                        "http.uriParameters",
                        format!("{:?}", old_op.uri_parameters),
                        format!("{:?}", new_op.uri_parameters),
                    ));
                }
                let all_q_keys: BTreeSet<&String> =
                    old_op.query_parameters.keys().chain(new_op.query_parameters.keys()).collect();
                for qk in all_q_keys {
                    let old_q = old_op
                        .query_parameters
                        .get(qk)
                        .map(|s| format!("{s:?}"))
                        .unwrap_or_else(|| "<absent>".to_owned());
                    let new_q = new_op
                        .query_parameters
                        .get(qk)
                        .map(|s| format!("{s:?}"))
                        .unwrap_or_else(|| "<absent>".to_owned());
                    if old_q != new_q {
                        diffs.push(ModelDiff::new(op_name.as_str(), format!("http.queryParameters.{qk}"), old_q, new_q));
                    }
                }

                let all_errs: BTreeSet<&String> = old_op.errors.iter().chain(new_op.errors.iter()).collect();
                for err in all_errs {
                    match (old_op.errors.contains(err), new_op.errors.contains(err)) {
                        (false, true) => {
                            diffs.push(ModelDiff::new(op_name.as_str(), format!("errors.{err}"), "<absent>", err.as_str()));
                        }
                        (true, false) => {
                            diffs.push(ModelDiff::new(op_name.as_str(), format!("errors.{err}"), err.as_str(), "<absent>"));
                        }
                        _ => {}
                    }
                }

                diff_field_maps(op_name, &old_op.input_fields, &new_op.input_fields, &mut diffs);
                diff_field_maps(op_name, &old_op.output_fields, &new_op.output_fields, &mut diffs);
            }
            (None, None) => {}
        }
    }

    // 4. Paginators
    let all_pag_ops: BTreeSet<&String> = old.paginators.keys().chain(new.paginators.keys()).collect();
    for op_name in all_pag_ops {
        match (old.paginators.get(op_name), new.paginators.get(op_name)) {
            (None, Some(added)) => {
                diffs.push(ModelDiff::new(op_name.as_str(), "paginator", "<absent>", added.summary()));
            }
            (Some(removed), None) => {
                diffs.push(ModelDiff::new(op_name.as_str(), "paginator", removed.summary(), "<absent>"));
            }
            (Some(old_p), Some(new_p)) => {
                for (property, before, after) in [
                    ("input_token", &old_p.input_tokens, &new_p.input_tokens),
                    ("output_token", &old_p.output_tokens, &new_p.output_tokens),
                    ("result_key", &old_p.result_keys, &new_p.result_keys),
                ] {
                    if before != after {
                        diffs.push(ModelDiff::new(
                            op_name,
                            format!("paginator.{property}"),
                            format_keys(before),
                            format_keys(after),
                        ));
                    }
                }
                diff_opt_str(
                    op_name,
                    "paginator.limit_key",
                    old_p.limit_key.as_deref(),
                    new_p.limit_key.as_deref(),
                    &mut diffs,
                );
                diff_opt_str(
                    op_name,
                    "paginator.more_results",
                    old_p.more_results.as_deref(),
                    new_p.more_results.as_deref(),
                    &mut diffs,
                );
                if old_p.non_aggregate_keys != new_p.non_aggregate_keys {
                    diffs.push(ModelDiff::new(
                        op_name.as_str(),
                        "paginator.non_aggregate_keys",
                        format!("{:?}", old_p.non_aggregate_keys),
                        format!("{:?}", new_p.non_aggregate_keys),
                    ));
                }
            }
            (None, None) => {}
        }
    }

    diffs.sort();
    diffs.dedup();
    diffs
}

fn diff_field_maps(
    operation: &str,
    old_map: &BTreeMap<String, CanonicalField>,
    new_map: &BTreeMap<String, CanonicalField>,
    diffs: &mut Vec<ModelDiff>,
) {
    let all_paths: BTreeSet<&String> = old_map.keys().chain(new_map.keys()).collect();
    for path in all_paths {
        match (old_map.get(path), new_map.get(path)) {
            (None, Some(added)) => {
                diffs.push(ModelDiff::new(operation, path.as_str(), "<absent>", added.summary()));
            }
            (Some(removed), None) => {
                diffs.push(ModelDiff::new(operation, path.as_str(), removed.summary(), "<absent>"));
            }
            (Some(old_f), Some(new_f)) => {
                if old_f.kind != new_f.kind {
                    diffs.push(ModelDiff::new(
                        operation,
                        format!("{path}.type"),
                        old_f.kind.to_string(),
                        new_f.kind.to_string(),
                    ));
                }
                if old_f.location != new_f.location {
                    match (&old_f.location, &new_f.location) {
                        (FieldLocation::Body(Some(old)), FieldLocation::Body(Some(new))) => {
                            diffs.push(ModelDiff::new(operation, format!("{path}.locationName"), old, new));
                        }
                        (old, new) => {
                            diffs.push(ModelDiff::new(operation, format!("{path}.location"), old.to_string(), new.to_string()))
                        }
                    }
                }
                if old_f.required != new_f.required {
                    diffs.push(ModelDiff::new(
                        operation,
                        format!("{path}.required"),
                        old_f.required.to_string(),
                        new_f.required.to_string(),
                    ));
                }
                if old_f.enum_values != new_f.enum_values {
                    diffs.push(ModelDiff::new(
                        operation,
                        format!("{path}.enum"),
                        format!("{:?}", old_f.enum_values),
                        format!("{:?}", new_f.enum_values),
                    ));
                }
                if old_f.min != new_f.min {
                    diffs.push(ModelDiff::new(
                        operation,
                        format!("{path}.min"),
                        fmt_opt_number(old_f.min.as_ref()),
                        fmt_opt_number(new_f.min.as_ref()),
                    ));
                }
                if old_f.max != new_f.max {
                    diffs.push(ModelDiff::new(
                        operation,
                        format!("{path}.max"),
                        fmt_opt_number(old_f.max.as_ref()),
                        fmt_opt_number(new_f.max.as_ref()),
                    ));
                }
                if old_f.pattern != new_f.pattern {
                    diffs.push(ModelDiff::new(
                        operation,
                        format!("{path}.pattern"),
                        fmt_opt_str(old_f.pattern.as_deref()),
                        fmt_opt_str(new_f.pattern.as_deref()),
                    ));
                }
                if old_f.sensitive != new_f.sensitive {
                    diffs.push(ModelDiff::new(
                        operation,
                        format!("{path}.sensitive"),
                        old_f.sensitive.to_string(),
                        new_f.sensitive.to_string(),
                    ));
                }
            }
            (None, None) => {}
        }
    }
}

fn diff_opt_str(operation: &str, field_path: &str, old: Option<&str>, new: Option<&str>, diffs: &mut Vec<ModelDiff>) {
    if old != new {
        diffs.push(ModelDiff::new(operation, field_path, fmt_opt_str(old), fmt_opt_str(new)));
    }
}

fn fmt_opt_str(value: Option<&str>) -> String {
    match value {
        Some(v) => format!("{v:?}"),
        None => "<none>".to_owned(),
    }
}

fn fmt_opt_number(value: Option<&Number>) -> String {
    match value {
        Some(v) => v.to_string(),
        None => "<none>".to_owned(),
    }
}
