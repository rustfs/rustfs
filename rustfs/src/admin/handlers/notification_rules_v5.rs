// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Projection and lossless single-rule edits of persisted notification XML.

use quick_xml::Writer;
use quick_xml::events::{BytesText, Event};
use rustfs_gateway_types::persistence::{NotificationRouteProjection, PersistenceCodecError, parse_notification};
use rustfs_notify::rules::xml_config::{FilterRule, ParseConfigError, S3KeyFilter};
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use rustfs_targets::{EventName, arn::ARN};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::ops::Range;

// Same per-configuration bound as BucketMetadata::update_config_at.
const MAX_CONFIG_BYTES: usize = 2 * 1024 * 1024;
const MAX_RULES: usize = 100;
const EMPTY_CONFIGURATION: &[u8] = b"<NotificationConfiguration/>";

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SubscriptionRule {
    rule_id: String,
    rule: NotificationRule,
    pub(super) read_only: bool,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct NotificationRule {
    target: String,
    events: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prefix: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    suffix: Option<String>,
    kind: Kind,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "UPPERCASE")]
enum Kind {
    Queue,
    Topic,
    Lambda,
}

impl Kind {
    fn xml_names(self) -> (&'static str, &'static str) {
        match self {
            Self::Queue => ("QueueConfiguration", "Queue"),
            Self::Topic => ("TopicConfiguration", "Topic"),
            Self::Lambda => ("CloudFunctionConfiguration", "CloudFunction"),
        }
    }
}

struct Destination {
    kind: Kind,
    span: Range<usize>,
    editable: bool,
}

struct Layout {
    destinations: Vec<Destination>,
    root_close: usize,
    empty_root: bool,
    editable: bool,
}

pub(super) enum RuleEdit {
    Create(Option<String>, NotificationRule),
    Update(String, NotificationRule),
    Remove(String),
}

pub(super) struct PreparedRuleEdit {
    pub(super) xml: Vec<u8>,
    pub(super) new_target: Option<ARN>,
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn unsupported() -> S3Error {
    s3_error!(NotImplemented)
}

// The persistence codec ignores unknown root children and groups routes by kind.
// Check just the envelope and retain its order before letting that codec decode values.
fn layout(raw: &[u8]) -> S3Result<Layout> {
    if raw.len() > MAX_CONFIG_BYTES {
        return Err(unavailable());
    }
    let mut reader = quick_xml::Reader::from_reader(raw);
    reader.config_mut().expand_empty_elements = true;
    let mut depth = 0usize;
    let mut scalar = false;
    let mut layout = Layout {
        destinations: Vec::new(),
        root_close: 0,
        empty_root: false,
        editable: true,
    };
    loop {
        let offset = reader.buffer_position() as usize;
        match reader.read_event().map_err(|_| unavailable())? {
            Event::Start(element) => {
                depth += 1;
                scalar = depth == 6 || (depth == 3 && element.local_name().as_ref() != "Filter");
                match depth {
                    1 if element.local_name().as_ref() != "NotificationConfiguration" => return Err(unavailable()),
                    1 if element.name().as_ref() != "NotificationConfiguration" => layout.editable = false,
                    2 => layout.destinations.push(Destination {
                        kind: match element.local_name().as_ref() {
                            "QueueConfiguration" => Kind::Queue,
                            "TopicConfiguration" => Kind::Topic,
                            "CloudFunctionConfiguration" => Kind::Lambda,
                            _ => return Err(unsupported()),
                        },
                        span: offset..offset,
                        editable: true,
                    }),
                    // The deepest scalar is Filter/S3Key/FilterRule/Value under a destination.
                    7.. => return Err(unsupported()),
                    _ => {}
                }
                if depth >= 2 && (element.attributes().next().is_some() || element.name().as_ref().contains(':')) {
                    layout.destinations.last_mut().ok_or_else(unavailable)?.editable = false;
                }
            }
            Event::End(_) => {
                let end = reader.buffer_position() as usize;
                match depth {
                    1 => {
                        layout.empty_root = offset == end;
                        layout.root_close = if layout.empty_root {
                            offset.checked_sub(2).ok_or_else(unavailable)?
                        } else {
                            offset
                        };
                    }
                    2 => layout.destinations.last_mut().ok_or_else(unavailable)?.span.end = end,
                    _ => {}
                }
                depth = depth.checked_sub(1).ok_or_else(unavailable)?;
                scalar = false;
            }
            Event::Text(text) if !scalar && !text.as_ref().bytes().all(|byte| byte.is_ascii_whitespace()) => {
                return Err(unavailable());
            }
            Event::GeneralRef(_) if !scalar => return Err(unavailable()),
            // Legacy persistence silently ignores CDATA, including inside a filter.
            Event::CData(_) => return Err(unsupported()),
            Event::Comment(_) | Event::PI(_) if depth >= 2 => {
                layout.destinations.last_mut().ok_or_else(unavailable)?.editable = false;
            }
            Event::DocType(_) => return Err(unsupported()),
            Event::Eof if depth == 0 => return Ok(layout),
            Event::Eof => return Err(unavailable()),
            _ => {}
        }
    }
}

fn subscription(kind: Kind, route: NotificationRouteProjection) -> S3Result<SubscriptionRule> {
    let rule_id = route.id.filter(|id| !id.trim().is_empty()).ok_or_else(unsupported)?;
    // Native queue, topic and function routes can all use the same RustFS SQS ARN.
    // Validate the reference without looking up or exposing target settings.
    let arn = ARN::parse(&route.destination).map_err(|_| unavailable())?;
    if arn.target_id.id.trim().is_empty()
        || arn.target_id.name.trim().is_empty()
        || route.destination.contains(['/', '\\', '?', '#'])
        || route.destination.chars().any(char::is_control)
        || route.events.is_empty()
        || route.events.iter().any(|event| event.trim().is_empty())
    {
        return Err(unavailable());
    }
    let mut filter = S3KeyFilter::default();
    for (name, value) in route.filter_rules.into_iter().flatten() {
        filter.filter_rule_list.push(FilterRule {
            name: name.ok_or_else(unavailable)?,
            value: value.ok_or_else(unavailable)?,
        });
    }
    filter.validate().map_err(|error| match error {
        ParseConfigError::InvalidFilterName(_) => unsupported(),
        _ => unavailable(),
    })?;
    let mut rule = NotificationRule {
        target: route.destination,
        // EventName::parse is for dispatch. A read must retain future events verbatim.
        events: route.events,
        prefix: None,
        suffix: None,
        kind,
    };
    for entry in filter.filter_rule_list {
        if entry.name.eq_ignore_ascii_case("prefix") {
            rule.prefix = Some(entry.value);
        } else if entry.name.eq_ignore_ascii_case("suffix") {
            rule.suffix = Some(entry.value);
        } else {
            return Err(unsupported());
        }
    }
    Ok(SubscriptionRule {
        rule_id,
        rule,
        read_only: true,
    })
}

pub(super) fn subscriptions(raw: &[u8], allow_edits: bool) -> S3Result<(Vec<SubscriptionRule>, bool)> {
    let layout = layout(raw)?;
    let items = project(raw, &layout, allow_edits)?;
    Ok((items, allow_edits && layout.editable))
}

fn project(raw: &[u8], layout: &Layout, allow_edits: bool) -> S3Result<Vec<SubscriptionRule>> {
    let config = parse_notification(raw).map_err(|error| match error {
        PersistenceCodecError::UnexpectedNotificationElement => unsupported(),
        _ => unavailable(),
    })?;
    let routes = config.behavior();
    if routes.event_bridge_enabled
        || layout.destinations.len() != routes.queue_routes.len() + routes.topic_routes.len() + routes.lambda_routes.len()
    {
        return Err(unsupported());
    }
    let mut queues = routes.queue_routes.into_iter();
    let mut topics = routes.topic_routes.into_iter();
    let mut lambdas = routes.lambda_routes.into_iter();
    let mut seen = HashSet::with_capacity(layout.destinations.len());
    let mut result = Vec::with_capacity(layout.destinations.len());
    for destination in &layout.destinations {
        let route = match destination.kind {
            Kind::Queue => queues.next(),
            Kind::Topic => topics.next(),
            Kind::Lambda => lambdas.next(),
        }
        .ok_or_else(unavailable)?;
        let mut item = subscription(destination.kind, route)?;
        if !seen.insert(item.rule_id.clone()) {
            return Err(unsupported());
        }
        item.read_only = !(allow_edits && layout.editable && destination.editable);
        result.push(item);
    }
    Ok(result)
}

pub(super) fn prepare_edit(raw: &[u8], edit: RuleEdit) -> S3Result<PreparedRuleEdit> {
    let raw = if raw.is_empty() { EMPTY_CONFIGURATION } else { raw };
    let layout = layout(raw)?;
    let current = project(raw, &layout, true).map_err(|error| {
        if error.code() == &rustfs_s3_types::S3ErrorCode::NotImplemented {
            s3_error!(InvalidRequest, "stored notification configuration is read-only")
        } else {
            error
        }
    })?;
    if !layout.editable {
        return Err(s3_error!(InvalidRequest, "stored notification configuration is read-only"));
    }
    let append = layout.root_close..layout.root_close;
    let selected = |id: &str| {
        let index = current
            .iter()
            .position(|row| row.rule_id == id)
            .ok_or_else(|| s3_error!(NoSuchKey, "notification rule not found"))?;
        if current[index].read_only {
            return Err(s3_error!(InvalidRequest, "stored notification rule is read-only"));
        }
        Ok(index)
    };
    let (span, replacement, new_target) = match edit {
        RuleEdit::Create(id, rule) => {
            let id = id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
            if id.trim() != id || id.is_empty() || id.len() > 255 || id.chars().any(char::is_control) {
                return Err(s3_error!(InvalidArgument, "invalid notification rule ID"));
            }
            if current.iter().any(|row| row.rule_id == id) {
                let mut error = S3Error::new(rustfs_s3_types::S3ErrorCode::Custom("RuleAlreadyExists".into()));
                error.set_status_code(http::StatusCode::CONFLICT);
                return Err(error);
            }
            if current.len() >= MAX_RULES {
                return Err(s3_error!(InvalidArgument, "too many notification rules"));
            }
            let (xml, target) = encode_rule(&id, rule, None)?;
            (append, xml, target)
        }
        RuleEdit::Update(id, rule) => {
            let index = selected(&id)?;
            let (xml, target) = encode_rule(&id, rule, Some(&current[index].rule))?;
            (layout.destinations[index].span.clone(), xml, target)
        }
        RuleEdit::Remove(id) => {
            let index = selected(&id)?;
            (layout.destinations[index].span.clone(), Vec::new(), None)
        }
    };
    let mut xml = Vec::with_capacity(raw.len() + replacement.len());
    xml.extend_from_slice(&raw[..span.start]);
    if layout.empty_root {
        xml.push(b'>');
    }
    xml.extend_from_slice(&replacement);
    if layout.empty_root {
        xml.extend_from_slice(b"</NotificationConfiguration>");
        xml.extend_from_slice(&raw[span.end + 2..]);
    } else {
        xml.extend_from_slice(&raw[span.end..]);
    }
    if xml.len() > MAX_CONFIG_BYTES {
        return Err(s3_error!(InvalidArgument, "notification configuration exceeds its size limit"));
    }
    subscriptions(&xml, false)?;
    Ok(PreparedRuleEdit { xml, new_target })
}

fn encode_rule(id: &str, mut rule: NotificationRule, previous: Option<&NotificationRule>) -> S3Result<(Vec<u8>, Option<ARN>)> {
    let target = ARN::parse(&rule.target).map_err(|_| s3_error!(InvalidArgument, "invalid notification target"))?;
    let same_binding = previous.is_some_and(|old| old.target == rule.target && old.kind == rule.kind);
    // Existing topic and function rules can use a RustFS queue ARN. Keep the
    // historical binding, but only bind a new rule to the kind declared by its ARN.
    if !same_binding && rule.kind != Kind::Queue {
        return Err(s3_error!(InvalidArgument, "notification kind does not match the target"));
    }
    if rule.target.contains(['/', '\\', '?', '#'])
        || rule.target.chars().any(char::is_control)
        || target.target_id.id.trim().is_empty()
        || target.target_id.name.trim().is_empty()
    {
        return Err(s3_error!(InvalidArgument, "invalid notification target"));
    }
    let old_events = previous.map_or(&[][..], |old| old.events.as_slice());
    if rule.events.is_empty()
        || rule
            .events
            .iter()
            .any(|event| EventName::parse(event).is_err() && !old_events.contains(event))
    {
        return Err(s3_error!(InvalidArgument, "invalid notification events"));
    }
    for event in old_events.iter().filter(|event| EventName::parse(event).is_err()) {
        if !rule.events.contains(event) {
            rule.events.push(event.clone());
        }
    }
    let mut seen = HashSet::new();
    if rule.events.iter().any(|event| !seen.insert(event)) {
        return Err(s3_error!(InvalidArgument, "duplicate notification event"));
    }
    let filters = [("prefix", rule.prefix.as_deref()), ("suffix", rule.suffix.as_deref())];
    let filter = S3KeyFilter {
        filter_rule_list: filters
            .iter()
            .filter_map(|(name, value)| {
                value.map(|value| FilterRule {
                    name: (*name).into(),
                    value: value.into(),
                })
            })
            .collect(),
    };
    if filters
        .iter()
        .filter_map(|(_, value)| *value)
        .any(|value| value.len() > 1024 || value.chars().any(char::is_control))
        || filter.validate().is_err()
    {
        return Err(s3_error!(InvalidArgument, "invalid notification filter"));
    }

    let (element, destination) = rule.kind.xml_names();
    let mut output = Writer::new(Vec::new());
    output
        .create_element(element)
        .write_inner_content(|writer| {
            writer.create_element("Id").write_text_content(BytesText::new(id))?;
            for event in &rule.events {
                writer.create_element("Event").write_text_content(BytesText::new(event))?;
            }
            if !filter.is_empty() {
                writer.create_element("Filter").write_inner_content(|writer| {
                    writer.create_element("S3Key").write_inner_content(|writer| {
                        for rule in &filter.filter_rule_list {
                            writer.create_element("FilterRule").write_inner_content(|writer| {
                                writer.create_element("Name").write_text_content(BytesText::new(&rule.name))?;
                                writer
                                    .create_element("Value")
                                    .write_text_content(BytesText::new(&rule.value))?;
                                Ok::<_, std::io::Error>(())
                            })?;
                        }
                        Ok::<_, std::io::Error>(())
                    })?;
                    Ok::<_, std::io::Error>(())
                })?;
            }
            writer
                .create_element(destination)
                .write_text_content(BytesText::new(&rule.target))?;
            Ok::<_, std::io::Error>(())
        })
        .map_err(|_| unavailable())?;
    Ok((output.into_inner(), (!same_binding).then_some(target)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use rustfs_s3_types::S3ErrorCode;
    use serde_json::json;

    const QUEUE: &str = concat!(
        "<QueueConfiguration><Id>q</Id><Event>s3:ObjectCreated:Put</Event>",
        "<Queue>arn:rustfs:sqs::primary:webhook</Queue></QueueConfiguration>"
    );

    fn document(children: &str) -> String {
        format!(
            r#"<NotificationConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">{children}</NotificationConfiguration>"#
        )
    }

    fn read(raw: &[u8]) -> S3Result<Vec<SubscriptionRule>> {
        subscriptions(raw, false).map(|(items, _)| items)
    }

    fn refusal(raw: &[u8]) -> S3Error {
        match read(raw) {
            Ok(_) => panic!("unexpected subscription result"),
            Err(error) => error,
        }
    }

    #[test]
    fn subscriptions_preserve_destination_kinds_order_and_literal_filters() {
        let xml = document(&format!(
            "<TopicConfiguration><Event>s3:ObjectAccessed:*</Event><Event>s3:ObjectRemoved:Delete</Event>\
             <Id>t</Id><Topic>arn:rustfs:sqs:us-east-1:topic:webhook</Topic></TopicConfiguration>\
             {QUEUE}\
             <CloudFunctionConfiguration><Event>s3:ObjectCreated:Copy</Event><Event>s3:ObjectRestore:Completed</Event>\
             <Event>s3:ObjectTransition:Complete</Event><Event>s3:Scanner:*</Event><Event>s3:Future:Unrecognized</Event>\
             <Filter><S3Key><FilterRule><Name>SuFfIx</Name><Value>.csv</Value></FilterRule>\
             <FilterRule><Name>PREFIX</Name><Value>目录/+%2F&amp;</Value></FilterRule></S3Key></Filter>\
             <Id>f</Id><CloudFunction>arn:rustfs:sqs:us-east-1:function:webhook</CloudFunction></CloudFunctionConfiguration>"
        ));
        let actual = serde_json::to_value(read(xml.as_bytes()).unwrap()).unwrap();
        assert_eq!(
            actual,
            json!([
                {"ruleId":"t","readOnly":true,"rule":{"kind":"TOPIC","target":"arn:rustfs:sqs:us-east-1:topic:webhook",
                    "events":["s3:ObjectAccessed:*","s3:ObjectRemoved:Delete"]}},
                {"ruleId":"q","readOnly":true,"rule":{"kind":"QUEUE","target":"arn:rustfs:sqs::primary:webhook",
                    "events":["s3:ObjectCreated:Put"]}},
                {"ruleId":"f","readOnly":true,"rule":{"kind":"LAMBDA","target":"arn:rustfs:sqs:us-east-1:function:webhook",
                    "events":["s3:ObjectCreated:Copy","s3:ObjectRestore:Completed","s3:ObjectTransition:Complete","s3:Scanner:*","s3:Future:Unrecognized"],
                    "prefix":"目录/+%2F&","suffix":".csv"}}
            ])
        );
    }

    #[test]
    fn subscriptions_keep_distinct_rules_on_one_target_and_an_explicit_empty_prefix() {
        let filtered = QUEUE.replace(
            "<Id>q</Id>",
            concat!(
                "<Id>second</Id><Filter><S3Key><FilterRule><Name>prefix</Name><Value/>",
                "</FilterRule></S3Key></Filter>"
            ),
        );
        let xml = document(&format!("{QUEUE}{filtered}"));
        let rows = read(xml.as_bytes()).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].rule.target, rows[1].rule.target);
        assert_eq!(rows[0].rule.prefix, None);
        assert_eq!(rows[1].rule.prefix.as_deref(), Some(""));
    }

    #[test]
    fn subscriptions_require_unique_stored_rule_ids_and_a_complete_projection() {
        for extra in [
            "<QueueConfiguration><Event>s3:ObjectCreated:*</Event><Queue>arn:rustfs:sqs::a:webhook</Queue></QueueConfiguration>",
            "<TopicConfiguration><Id> </Id><Event>s3:ObjectCreated:*</Event><Topic>arn:rustfs:sqs::a:webhook</Topic></TopicConfiguration>",
            "<TopicConfiguration><Id>q</Id><Event>s3:ObjectCreated:*</Event><Topic>arn:rustfs:sqs::b:webhook</Topic></TopicConfiguration>",
            "<EventBridgeConfiguration/>",
            "<CloudWatchConfiguration><Id>other</Id></CloudWatchConfiguration>",
        ] {
            let xml = document(&format!("{QUEUE}{extra}"));
            assert_eq!(refusal(xml.as_bytes()).code(), &S3ErrorCode::NotImplemented);
        }
        for filter in [
            "<FilterRule><Name>regex</Name><Value>.*</Value></FilterRule>",
            "<FilterRule><Name>prefix</Name><Value><![CDATA[logs/]]></Value></FilterRule>",
            "<Extension/>",
        ] {
            let xml = document(&QUEUE.replace("<Queue>", &format!("<Filter><S3Key>{filter}</S3Key></Filter><Queue>")));
            assert_eq!(refusal(xml.as_bytes()).code(), &S3ErrorCode::NotImplemented);
        }
    }

    #[test]
    fn subscriptions_reject_corruption_without_exposing_stored_values() {
        assert!(read(b"<NotificationConfiguration/>").unwrap().is_empty());
        assert!(read(document("").as_bytes()).unwrap().is_empty());
        for raw in [
            String::new(),
            "<Unexpected/>".into(),
            "<NotificationConfiguration><QueueConfiguration>".into(),
            document("private-data"),
            document(&QUEUE.replace("arn:rustfs:sqs::primary:webhook", "https://user:private-data@example.org/")),
            document(&QUEUE.replace("primary:webhook", ":webhook")),
            document(&QUEUE.replace("s3:ObjectCreated:Put", "")),
            document(&QUEUE.replace("<Event>s3:ObjectCreated:Put</Event>", "")),
            document(&QUEUE.replace("<Queue>", "<Filter>private-data</Filter><Queue>")),
        ] {
            let error = refusal(raw.as_bytes());
            assert_eq!(error.code(), &S3ErrorCode::ServiceUnavailable);
            assert!(!format!("{error:?}").contains("private-data"));
        }
        for filter in [
            "<FilterRule><Value>private-data</Value></FilterRule>",
            "<FilterRule><Name>prefix</Name></FilterRule>",
            "<FilterRule><Name>suffix</Name><Value>../private-data</Value></FilterRule>",
            "<FilterRule><Name>prefix</Name><Value>one</Value></FilterRule><FilterRule><Name>Prefix</Name><Value>two</Value></FilterRule>",
        ] {
            let xml = document(&QUEUE.replace("<Queue>", &format!("<Filter><S3Key>{filter}</S3Key></Filter><Queue>")));
            let error = refusal(xml.as_bytes());
            assert_eq!(error.code(), &S3ErrorCode::ServiceUnavailable);
            assert!(!format!("{error:?}").contains("private-data"));
        }
    }

    #[test]
    fn subscriptions_bound_metadata_before_projection() {
        let mut raw = document(QUEUE).into_bytes();
        raw.resize(MAX_CONFIG_BYTES, b' ');
        assert_eq!(read(&raw).unwrap().len(), 1);
        raw.push(b' ');
        assert_eq!(refusal(&raw).code(), &S3ErrorCode::ServiceUnavailable);
        let deep = document(&format!(
            "<QueueConfiguration>{}{}</QueueConfiguration>",
            "<a>".repeat(64),
            "</a>".repeat(64)
        ));
        assert_eq!(refusal(deep.as_bytes()).code(), &S3ErrorCode::NotImplemented);
    }

    proptest! {
        #[test]
        fn subscriptions_never_drop_unknown_destinations_or_accept_truncation(
            name in "[A-Z][a-z]{0,20}", before in any::<bool>(), cut in 1..=QUEUE.len(),
        ) {
            let extension = format!("<{name}><Id>another</Id></{name}>");
            let xml = document(&if before { format!("{extension}{QUEUE}") } else { format!("{QUEUE}{extension}") });
            prop_assert!(refusal(xml.as_bytes()).code() == &S3ErrorCode::NotImplemented);
            let valid = document(QUEUE);
            prop_assert!(read(&valid.as_bytes()[..valid.len() - cut]).is_err());
        }
    }

    proptest! {
        #[test]
        fn single_rule_edit_keeps_unrelated_routes_and_unknown_events(prefix in "[a-z&<>]{1,20}") {
            let topic = concat!(
                "<TopicConfiguration><Id>t</Id><Event>s3:ObjectRemoved:Delete</Event>",
                "<Topic>arn:rustfs:sqs::topic:webhook</Topic></TopicConfiguration>"
            );
            let queue = QUEUE.replace("<Id>q</Id>", "<Id>q</Id><Event>s3:Future:Unrecognized</Event>");
            let before = document(&format!("{topic}{queue}"));
            let rule = NotificationRule {
                kind: Kind::Queue,
                target: "arn:rustfs:sqs::primary:webhook".into(),
                events: vec!["s3:ObjectCreated:Copy".into()],
                prefix: Some(prefix.clone()),
                suffix: None,
            };
            let after = prepare_edit(before.as_bytes(), RuleEdit::Update("q".into(), rule)).unwrap();
            let text = std::str::from_utf8(&after.xml).unwrap();
            prop_assert!(text.contains(topic));
            prop_assert!(after.new_target.is_none());
            let rows = read(&after.xml).unwrap();
            prop_assert_eq!(&rows[1].rule.prefix, &Some(prefix));
            prop_assert_eq!(&rows[1].rule.events, &["s3:ObjectCreated:Copy", "s3:Future:Unrecognized"]);
            let removed = prepare_edit(&after.xml, RuleEdit::Remove("q".into())).unwrap();
            prop_assert_eq!(removed.xml, document(topic).into_bytes());
        }
    }

    #[test]
    fn an_existing_topic_binding_can_stay_or_be_replaced_by_a_queue() {
        let topic = QUEUE.replace("Queue", "Topic").replace("<Id>q</Id>", "<Id>topic</Id>");
        let raw = document(&topic);
        let mut rule = read(raw.as_bytes()).unwrap().pop().unwrap().rule;
        rule.prefix = Some("retained/".into());
        let edited = prepare_edit(raw.as_bytes(), RuleEdit::Update("topic".into(), rule)).unwrap();
        assert!(edited.new_target.is_none());
        let mut rule = read(&edited.xml).unwrap().pop().unwrap().rule;
        assert!(rule.kind == Kind::Topic);
        assert_eq!(rule.prefix.as_deref(), Some("retained/"));

        rule.target = "arn:rustfs:sqs::other:webhook".into();
        let result = prepare_edit(raw.as_bytes(), RuleEdit::Create(Some("unmatched".into()), rule));
        assert!(matches!(result, Err(error) if error.code() == &S3ErrorCode::InvalidArgument));

        let mut rule = read(raw.as_bytes()).unwrap().pop().unwrap().rule;
        rule.kind = Kind::Queue;
        let changed = prepare_edit(raw.as_bytes(), RuleEdit::Update("topic".into(), rule)).unwrap();
        assert!(changed.new_target.is_some());
        let row = read(&changed.xml).unwrap().pop().unwrap();
        assert_eq!(row.rule_id, "topic");
        assert!(row.rule.kind == Kind::Queue);
    }

    #[test]
    fn create_from_empty_root_and_remove_last_rule() {
        let raw = b"<NotificationConfiguration />";
        let rule = read(document(QUEUE).as_bytes()).unwrap().pop().unwrap().rule;
        let created = prepare_edit(raw, RuleEdit::Create(Some("new".into()), rule)).unwrap();
        assert!(created.new_target.is_some());
        assert_eq!(read(&created.xml).unwrap()[0].rule_id, "new");
        let removed = prepare_edit(&created.xml, RuleEdit::Remove("new".into())).unwrap();
        assert!(read(&removed.xml).unwrap().is_empty());
    }
}
