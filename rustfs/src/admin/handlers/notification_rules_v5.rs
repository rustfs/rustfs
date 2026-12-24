// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read-only projection of an authorized bucket's persisted notification configuration.

use quick_xml::events::Event;
use rustfs_gateway_types::persistence::{NotificationRouteProjection, PersistenceCodecError, parse_notification};
use rustfs_notify::rules::xml_config::{FilterRule, ParseConfigError, S3KeyFilter};
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use rustfs_targets::arn::ARN;
use serde::Serialize;
use std::collections::HashSet;

// Same per-configuration bound as BucketMetadata::update_config_at.
const MAX_CONFIG_BYTES: usize = 2 * 1024 * 1024;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SubscriptionRule {
    rule_id: String,
    rule: NotificationRule,
    read_only: bool,
}

#[derive(Serialize)]
struct NotificationRule {
    target: String,
    events: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prefix: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    suffix: Option<String>,
    kind: Kind,
}

#[derive(Serialize)]
#[serde(rename_all = "UPPERCASE")]
enum Kind {
    Queue,
    Topic,
    Lambda,
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn unsupported() -> S3Error {
    s3_error!(NotImplemented)
}

// The persistence codec ignores unknown root children and groups routes by kind.
// Check just the envelope and retain its order before letting that codec decode values.
fn destination_order(raw: &[u8]) -> S3Result<Vec<Kind>> {
    if raw.len() > MAX_CONFIG_BYTES {
        return Err(unavailable());
    }
    let mut reader = quick_xml::Reader::from_reader(raw);
    reader.config_mut().expand_empty_elements = true;
    let mut depth = 0usize;
    let mut scalar = false;
    let mut order = Vec::new();
    loop {
        match reader.read_event().map_err(|_| unavailable())? {
            Event::Start(element) => {
                depth += 1;
                scalar = depth == 6 || (depth == 3 && element.local_name().as_ref() != "Filter");
                match depth {
                    1 if element.local_name().as_ref() != "NotificationConfiguration" => return Err(unavailable()),
                    2 => order.push(match element.local_name().as_ref() {
                        "QueueConfiguration" => Kind::Queue,
                        "TopicConfiguration" => Kind::Topic,
                        "CloudFunctionConfiguration" => Kind::Lambda,
                        _ => return Err(unsupported()),
                    }),
                    // The deepest scalar is Filter/S3Key/FilterRule/Value under a destination.
                    7.. => return Err(unsupported()),
                    _ => {}
                }
            }
            Event::End(_) => {
                depth = depth.checked_sub(1).ok_or_else(unavailable)?;
                scalar = false;
            }
            Event::Text(text) if !scalar && !text.as_ref().bytes().all(|byte| byte.is_ascii_whitespace()) => {
                return Err(unavailable());
            }
            Event::GeneralRef(_) if !scalar => return Err(unavailable()),
            // Legacy persistence silently ignores CDATA, including inside a filter.
            Event::CData(_) => return Err(unsupported()),
            Event::Eof if depth == 0 => return Ok(order),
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

pub(super) fn subscriptions(raw: &[u8]) -> S3Result<Vec<SubscriptionRule>> {
    let order = destination_order(raw)?;
    let config = parse_notification(raw).map_err(|error| match error {
        PersistenceCodecError::UnexpectedNotificationElement => unsupported(),
        _ => unavailable(),
    })?;
    let routes = config.behavior();
    if routes.event_bridge_enabled
        || order.len() != routes.queue_routes.len() + routes.topic_routes.len() + routes.lambda_routes.len()
    {
        return Err(unsupported());
    }
    let mut queues = routes.queue_routes.into_iter();
    let mut topics = routes.topic_routes.into_iter();
    let mut lambdas = routes.lambda_routes.into_iter();
    let mut seen = HashSet::with_capacity(order.len());
    let mut result = Vec::with_capacity(order.len());
    for kind in order {
        let route = match kind {
            Kind::Queue => queues.next(),
            Kind::Topic => topics.next(),
            Kind::Lambda => lambdas.next(),
        }
        .ok_or_else(unavailable)?;
        let item = subscription(kind, route)?;
        if !seen.insert(item.rule_id.clone()) {
            return Err(unsupported());
        }
        result.push(item);
    }
    Ok(result)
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

    fn refusal(raw: &[u8]) -> S3Error {
        match subscriptions(raw) {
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
        let actual = serde_json::to_value(subscriptions(xml.as_bytes()).unwrap()).unwrap();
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
        let rows = subscriptions(xml.as_bytes()).unwrap();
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
        assert!(subscriptions(b"<NotificationConfiguration/>").unwrap().is_empty());
        assert!(subscriptions(document("").as_bytes()).unwrap().is_empty());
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
        assert_eq!(subscriptions(&raw).unwrap().len(), 1);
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
            prop_assert!(subscriptions(&valid.as_bytes()[..valid.len() - cut]).is_err());
        }
    }
}
