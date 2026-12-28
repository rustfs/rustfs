// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;

const XML:&[u8]=br#"<NotificationConfiguration>
<QueueConfiguration><Id>private-id</Id><Queue>arn:rustfs:sqs:eu-west-1:primary:webhook</Queue>
<Event>s3:ObjectCreated:*</Event><Event>s3:ObjectRemoved:*</Event>
<Filter><S3Key><FilterRule><Name>prefix</Name><Value>private/path/</Value></FilterRule></S3Key></Filter></QueueConfiguration>
<QueueConfiguration><Id>other-kind</Id><Queue>arn:rustfs:sqs:eu-west-1:primary:kafka</Queue><Event>s3:ObjectCreated:*</Event></QueueConfiguration>
<QueueConfiguration><Id>other-site</Id><Queue>arn:rustfs:sqs:us-east-1:primary:webhook</Queue><Event>s3:ObjectCreated:*</Event></QueueConfiguration>
<QueueConfiguration><Id>other-target</Id><Queue>arn:rustfs:sqs:eu-west-1:secondary:webhook</Queue><Event>s3:ObjectCreated:*</Event></QueueConfiguration>
<TopicConfiguration><Id>another</Id><Topic>arn:rustfs:sqs:eu-west-1:primary:webhook</Topic><Event>s3:ObjectCreated:Put</Event></TopicConfiguration>
<CloudFunctionConfiguration><CloudFunction>arn:rustfs:sqs:eu-west-1:primary:webhook</CloudFunction><Event>s3:ObjectRemoved:Delete</Event></CloudFunctionConfiguration>
</NotificationConfiguration>"#;

fn destination() -> Destination {
    Destination {
        key: "webhook:primary".into(),
        arn: "arn:rustfs:sqs:eu-west-1:primary:webhook".into(),
    }
}

fn sample(bucket: &str, revision: &str) -> S3Result<Option<Matches>> {
    destination()
        .matches(bucket, Uuid::from_u128(1), revision.into(), XML)
        .map(Some)
}

#[test]
fn subscriptions_require_exact_arn_and_expose_only_the_resource_and_events() {
    let target = destination();
    let id = Uuid::from_u128(1);
    let first = target.matches("photos", id, "r1".into(), XML).unwrap();
    assert_eq!(first.rows.len(), 3);
    assert!(
        first
            .rows
            .iter()
            .any(|row| row.events == ["s3:ObjectCreated:*", "s3:ObjectRemoved:*"])
    );
    assert!(first.rows.iter().any(|row| row.events == ["s3:ObjectCreated:Put"]));
    assert!(first.rows.iter().any(|row| row.events == ["s3:ObjectRemoved:Delete"]));
    for row in &first.rows {
        assert_eq!(row.bucket, "photos");
        let suffix = row
            .name
            .strip_prefix("notificationTargets/webhook:primary/subscriptions/")
            .unwrap();
        assert_eq!(suffix.len(), 64);
        assert!(suffix.bytes().all(|b| b.is_ascii_hexdigit()));
        assert_eq!(serde_json::to_value(row).unwrap().as_object().unwrap().len(), 3);
    }
    let count = |other: Matches| {
        other
            .rows
            .iter()
            .filter(|row| first.rows.iter().any(|r| r.name == row.name))
            .count()
    };
    assert_eq!(count(target.matches("photos", id, "r1".into(), XML).unwrap()), 3);
    // Only the anonymous legacy rule changes identity across XML revisions.
    assert_eq!(count(target.matches("photos", id, "r2".into(), XML).unwrap()), 2);
    assert_eq!(count(target.matches("photos", Uuid::from_u128(2), "r1".into(), XML).unwrap()), 0);
    assert_eq!(count(target.matches("other", id, "r1".into(), XML).unwrap()), 0);
    assert!(target.matches("photos", id, "r1".into(), b"").unwrap().rows.is_empty());
    assert!(target.matches("photos", id, "r1".into(), b"<bad").is_err());
    let duplicate = std::str::from_utf8(XML)
        .unwrap()
        .replace("primary:kafka", "primary:webhook")
        .replace("other-kind", "private-id");
    assert!(target.matches("photos", id, "r1".into(), duplicate.as_bytes()).is_err());
}

impl<F: FnMut(&str) -> S3Result<Option<Matches>> + Send> RuleSource for F {
    async fn load(&mut self, bucket: &str) -> S3Result<Option<Matches>> {
        self(bucket)
    }
}

#[tokio::test]
async fn subscriptions_charge_every_examined_bucket_without_prefetching_the_next_page() {
    let names: Vec<_> = (0..100).map(|i| format!("photos-{i:03}")).collect();
    let mut examined = Vec::new();
    let (rows, cursor) = scan(&[], &mut PageBudget::new(10), None, |_: &str| panic!("empty inventory cannot read rules"))
        .await
        .unwrap();
    assert!(rows.is_empty() && cursor.is_none());
    let (first, cursor) = scan(&names, &mut PageBudget::new(1), None, |name: &str| {
        examined.push(name.to_owned());
        sample(name, "r1")
    })
    .await
    .unwrap();
    assert_eq!(examined, ["photos-000"]);
    assert_eq!(first.len(), 1);
    let (next, cursor) = scan(&names, &mut PageBudget::new(2), cursor, |name: &str| {
        examined.push(name.to_owned());
        sample(name, "r1")
    })
    .await
    .unwrap();
    assert_eq!(examined, ["photos-000", "photos-000"]);
    assert_eq!(next.len(), 2);
    assert!(next.iter().all(|row| row.name != first[0].name));
    examined.clear();
    let (rows, cursor) = scan(&names, &mut PageBudget::new(500), cursor, |name: &str| {
        examined.push(name.to_owned());
        if name.ends_with('0') {
            return Ok(None);
        }
        destination().matches(name, Uuid::from_u128(1), "r1".into(), b"").map(Some)
    })
    .await
    .unwrap();
    assert!(rows.is_empty());
    assert_eq!(examined, &names[1..51]);
    examined.clear();
    let (rows, cursor) = scan(&names, &mut PageBudget::new(500), cursor, |name: &str| {
        examined.push(name.to_owned());
        Ok(None)
    })
    .await
    .unwrap();
    assert_eq!(examined, &names[51..]);
    assert!(rows.is_empty() && cursor.is_none());
}

#[tokio::test]
async fn discarded_subscription_pages_share_one_configuration_read_budget() {
    let initial: Query = parse_query(None).unwrap();
    let resumed: Query = parse_query(Some("pageToken=existing")).unwrap();
    for size in [1, 2, 50, 500] {
        let names = (0..100).map(|i| format!("photos-{i:03}")).collect::<Vec<_>>();
        let mut budget = PageBudget::new(size);
        let mut examined = Vec::new();
        let (discarded, _) = scan(&names[..1], &mut budget, None, |name: &str| {
            examined.push(name.to_owned());
            sample(name, "r1")
        })
        .await
        .unwrap();
        assert!(!discarded.is_empty());
        assert!(!budget.can_restart(&resumed));
        if size == 1 {
            assert!(!budget.can_restart(&initial));
            assert_eq!(examined.len(), 1);
            continue;
        }
        assert!(budget.can_restart(&initial));

        // Re-evaluation no longer grants access to the first bucket.
        let (fresh, next) = scan(&names, &mut budget, None, |name: &str| {
            examined.push(name.to_owned());
            Ok(None)
        })
        .await
        .unwrap();
        assert!(fresh.is_empty());
        let limit = size.min(MAX_BUCKETS_PER_PAGE);
        assert_eq!(examined.len(), limit);
        assert_eq!(next.unwrap().bucket, limit - 1);
        assert_eq!(budget.remaining, 0);
    }
}

#[tokio::test]
async fn subscriptions_recheck_access_and_revision_on_partial_bucket_resume() {
    let names = ["photos".to_owned()];
    for changed in [true, false] {
        let (_, cursor) = scan(&names, &mut PageBudget::new(1), None, |name: &str| sample(name, "r1"))
            .await
            .unwrap();
        let result = scan(&names, &mut PageBudget::new(2), cursor, |name: &str| {
            if changed { sample(name, "r2") } else { Ok(None) }
        })
        .await;
        let Err(error) = result else { panic!("a stale partial bucket must never resume") };
        assert_eq!(error.code(), &S3ErrorCode::Custom("InvalidPageToken".into()));
    }
    assert!(
        scan(&names, &mut PageBudget::new(1), None, |_: &str| Err(unavailable()))
            .await
            .is_err()
    );
}

#[test]
fn subscriptions_decode_once_and_limit_filter_to_bucket() {
    assert_eq!(target_key("webhook%3Apri+%252F").unwrap(), "webhook:pri+%2F");
    assert_eq!(target_key("webhook:%E9%9B%AA").unwrap(), "webhook:雪");
    for bad in ["webhook:%", "webhook:%FF", "webhook:%0"] {
        assert!(target_key(bad).is_err())
    }
    let exact = Filter::parse(r#"bucket = "photos""#).unwrap();
    assert!(exact.matches("photos") && !exact.matches("myphotos"));
    assert!(Filter::parse(r#"bucket : "PHOT""#).unwrap().matches("photos"));
    for filter in [
        "",
        r#"bucket : """#,
        r#"bucket = "a/b""#,
        r#"id = "private-id""#,
        r#"bucket = "photos" OR true"#,
    ] {
        assert!(Filter::parse(filter).is_err());
    }
    for query in ["view=ARN", "filter=%FF", "pageToken=x&pageToken=y", "filter=x&filter=x"] {
        assert!(parse_query::<Query>(Some(query)).is_err());
    }
}

proptest! {
    #[test]
    fn subscriptions_never_accept_an_extra_query_selector(input in ".{0,200}") {
        let query=format!("filter={input}&filter=extra");
        prop_assert!(parse_query::<Query>(Some(&query)).is_err());
        let _=Filter::parse(&input);
        let _=target_key(&input);
    }
}
