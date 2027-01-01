// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Node-local, bounded observations. A page is a read of the original sequence
//! range, never a subscription and never an implicit restart at the newest row.

use super::{
    cluster_v5,
    pagination_v5::{self, PageScope},
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::current_app_context;
use crate::admin::storage_api::metrics::{CollectMetricsOpts, MetricType, collect_local_metrics};
use crate::admin::utils::owned_json_response;
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_madmin::metrics::RealtimeMetrics;
use rustfs_obs::observations::{self, History, LogRecord, ResponseRecord, Snapshot};
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::{Arc, LazyLock};
use std::time::Duration as StdDuration;
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

static INSTANCE: LazyLock<Uuid> = LazyLock::new(Uuid::new_v4);
static METRICS: History<Metric> = History::new();
static SAMPLER: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
const WINDOW: Duration = Duration::minutes(1);
const MAX_WINDOW: Duration = Duration::minutes(5);
const CURSOR_TTL: Duration = Duration::minutes(1);

#[derive(Clone, Copy)]
pub(super) enum ListObservationsV5Handler {
    LogEntries,
    TraceEntries,
    MetricSamples,
}

impl ListObservationsV5Handler {
    fn contract(self) -> (&'static str, &'static str, AdminAction) {
        match self {
            Self::LogEntries => ("ListLogEntries", "logEntries", AdminAction::ConsoleLogAdminAction),
            Self::TraceEntries => ("ListTraceEntries", "traceEntries", AdminAction::TraceAdminAction),
            Self::MetricSamples => ("ListMetricSamples", "metricSamples", AdminAction::GetMetricsAction),
        }
    }

    fn filter(self, raw: Option<&str>) -> S3Result<Filter> {
        let Some(raw) = raw else { return Ok(Filter::All) };
        let (key, value) = raw.split_once('=').ok_or_else(invalid)?;
        let value = value.trim();
        if matches!(self, Self::TraceEntries) && key.trim() == "status" {
            let code = value.parse::<u16>().map_err(|_| invalid())?;
            if value.len() == 3 && code >= 100 {
                return Ok(Filter::Status(code));
            }
            return Err(invalid());
        }
        let value = value
            .strip_prefix('"')
            .and_then(|v| v.strip_suffix('"'))
            .ok_or_else(invalid)?;
        match (self, key.trim()) {
            (Self::LogEntries, "severity") if matches!(value, "TRACE" | "DEBUG" | "INFO" | "WARN" | "ERROR") => {
                Ok(Filter::Severity(value.to_owned()))
            }
            (Self::TraceEntries, "method") if observations::METHODS.contains(&value) => Ok(Filter::Method(value.to_owned())),
            (Self::MetricSamples, "metric") if Metric::NAMES.contains(&value) => Ok(Filter::Metric(value.to_owned())),
            _ => Err(invalid()),
        }
    }
}

#[derive(Debug, Serialize)]
enum Filter {
    All,
    Severity(String),
    Method(String),
    Status(u16),
    Metric(String),
}

fn invalid() -> S3Error {
    s3_error!(InvalidArgument, "invalid observation query")
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable, "local observations unavailable")
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    start_time: Option<String>,
    end_time: Option<String>,
    filter: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

#[derive(Debug, Serialize)]
struct Selection {
    start: Option<OffsetDateTime>,
    end: Option<OffsetDateTime>,
    filter: Filter,
}

impl Query {
    fn selection(&self, kind: ListObservationsV5Handler) -> S3Result<Selection> {
        fn parse(raw: &str) -> S3Result<OffsetDateTime> {
            OffsetDateTime::parse(raw, &Rfc3339).map_err(|_| invalid())
        }
        Ok(Selection {
            start: self.start_time.as_deref().map(parse).transpose()?,
            end: self.end_time.as_deref().map(parse).transpose()?,
            filter: kind.filter(self.filter.as_deref())?,
        })
    }
}

impl Selection {
    fn window(&self, now: OffsetDateTime) -> S3Result<(OffsetDateTime, OffsetDateTime)> {
        let end = self.end.unwrap_or(now);
        let start = self.start.unwrap_or_else(|| end.saturating_sub(WINDOW));
        if end > now || start >= end || end - start > MAX_WINDOW {
            return Err(invalid());
        }
        Ok((start, end))
    }
}

#[derive(Clone, Copy, Debug)]
struct Metric {
    metric: &'static str,
    value: u64,
    unit: &'static str,
}

impl Metric {
    const NAMES: [&'static str; 5] = [
        "scanner.cycle",
        "scanner.objects_scanned",
        "network.received_bytes",
        "network.sent_bytes",
        "http.requests",
    ];

    fn collect(scanner: &RealtimeMetrics, network: &RealtimeMetrics, http: &RealtimeMetrics) -> S3Result<Vec<Self>> {
        let mut rows = Vec::with_capacity(Self::NAMES.len());
        if let Some(scan) = &scanner.scanner_node {
            rows.push(Self {
                metric: Self::NAMES[0],
                value: scan.cycle,
                unit: "cycles",
            });
            rows.push(Self {
                metric: Self::NAMES[1],
                value: scan.objects_scanned,
                unit: "objects",
            });
        }
        if let Some(net) = &network.aggregated.net {
            rows.push(Self {
                metric: Self::NAMES[2],
                value: net.net_stats.rx_bytes,
                unit: "bytes",
            });
            rows.push(Self {
                metric: Self::NAMES[3],
                value: net.net_stats.tx_bytes,
                unit: "bytes",
            });
        }
        if let Some(http) = &http.aggregated.http {
            let value = http
                .requests
                .iter()
                .try_fold(0u64, |count, row| count.checked_add(row.total))
                .ok_or_else(unavailable)?;
            rows.push(Self {
                metric: Self::NAMES[4],
                value,
                unit: "requests",
            });
        }
        Ok(rows)
    }
}

// The sampled history intentionally collapses all HTTP series. A live read
// preserves the bounded method/operation/outcome labels without retaining
// another history or collecting peer addresses.
fn http_detail(metrics: RealtimeMetrics) -> S3Result<rustfs_madmin::metrics::HttpMetrics> {
    if !metrics.errors.is_empty() {
        return Err(unavailable());
    }
    metrics.aggregated.http.ok_or_else(unavailable)
}

async fn sample_metrics() -> S3Result<()> {
    // No background polling, disk walks, queued samplers or cross-node requests.
    let _permit = SAMPLER.try_acquire().map_err(|_| unavailable())?;
    if METRICS
        .snapshot()
        .entries
        .last()
        .is_some_and(|entry| entry.time.elapsed().is_ok_and(|age| age < StdDuration::from_secs(1)))
    {
        return Ok(());
    }
    let opts = CollectMetricsOpts::default();
    let (scanner, network, http) = tokio::time::timeout(StdDuration::from_secs(2), async {
        tokio::join!(
            collect_local_metrics(MetricType::SCANNER_SUMMARY, &opts),
            collect_local_metrics(MetricType::NET, &opts),
            collect_local_metrics(MetricType::HTTP, &opts)
        )
    })
    .await
    .map_err(|_| unavailable())?;
    for metric in Metric::collect(&scanner, &network, &http)? {
        METRICS.record(metric);
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Reading {
    Log(LogRecord),
    Trace(ResponseRecord),
    Metric(Metric),
}

impl Reading {
    fn matches(self, filter: &Filter) -> bool {
        match (self, filter) {
            (_, Filter::All) => true,
            (Self::Log(row), Filter::Severity(level)) => row.severity == level,
            (Self::Trace(row), Filter::Method(method)) => row.method == method,
            (Self::Trace(row), Filter::Status(status)) => row.status == *status,
            (Self::Metric(row), Filter::Metric(metric)) => row.metric == metric,
            _ => false,
        }
    }

    fn view(self, name: String, time: String, node: &str) -> Value {
        match self {
            Self::Log(log) => json!({"name":name,"time":time,"node":node,"severity":log.severity,"message":log.message}),
            Self::Trace(trace) => json!({"name":name,"time":time,"method":trace.method,"status":trace.status,
                "latency":format!("{}.{:03}s",trace.latency_ms/1000,trace.latency_ms%1000)}),
            Self::Metric(sample) => {
                json!({"name":name,"time":time,"metric":sample.metric,"value":sample.value,"unit":sample.unit})
            }
        }
    }
}

fn timestamp(time: OffsetDateTime) -> S3Result<String> {
    time.format(&Rfc3339).map_err(|_| unavailable())
}

fn gap(start: OffsetDateTime, end: OffsetDateTime) -> S3Result<Value> {
    Ok(json!({"startTime":timestamp(start)?,"endTime":timestamp(end)?}))
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct Cursor {
    instance: Uuid,
    topology: u64,
    expires: OffsetDateTime,
    start: OffsetDateTime,
    end: OffsetDateTime,
    next_time: OffsetDateTime,
    next: u64,
    last: u64,
}

struct Read<'a> {
    collection: &'static str,
    node: &'a str,
    boot: OffsetDateTime,
    topology: u64,
    now: OffsetDateTime,
    selection: &'a Selection,
    size: usize,
}

struct Page {
    status: StatusCode,
    body: Value,
    next: Option<Cursor>,
}

impl Page {
    fn expired(cursor: Cursor) -> S3Result<Self> {
        let metadata = gap(cursor.next_time, cursor.end)?;
        let body = json!({"error":{"code":409,"status":"ABORTED",
            "message":"This observation window can no longer be resumed.",
            "details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","domain":"admin.rustfs.com",
            "reason":"OBSERVATION_GAP","metadata":metadata}]}});
        Ok(Self {
            status: StatusCode::CONFLICT,
            body,
            next: None,
        })
    }
}

impl Read<'_> {
    fn page<T: Copy>(&self, snapshot: Snapshot<T>, cursor: Option<Cursor>, project: fn(T) -> Reading) -> S3Result<Page> {
        let window = if let Some(saved) = cursor {
            if saved.instance != *INSTANCE
                || saved.topology != self.topology
                || saved.expires <= self.now
                || !snapshot.entries.iter().any(|row| row.sequence == saved.next)
            {
                return Page::expired(saved);
            }
            saved
        } else {
            let (start, end) = self.selection.window(self.now)?;
            Cursor {
                instance: *INSTANCE,
                topology: self.topology,
                expires: self.now + CURSOR_TTL,
                start,
                end,
                next_time: start,
                next: 0,
                last: snapshot.entries.last().map_or(0, |row| row.sequence),
            }
        };
        let mut rows = Vec::new();
        let mut next = None;
        for row in snapshot.entries {
            let time = OffsetDateTime::from(row.time);
            if row.sequence < window.next
                || row.sequence > window.last
                || time < self.boot
                || time < window.start
                || time > window.end
            {
                continue;
            }
            let reading = project(row.value);
            if !reading.matches(&self.selection.filter) {
                continue;
            }
            if rows.len() == self.size {
                next = Some(Cursor {
                    next: row.sequence,
                    next_time: time,
                    ..window
                });
                break;
            }
            let name = format!("{}/{}-{}", self.collection, window.instance, row.sequence);
            rows.push(reading.view(name, timestamp(time)?, self.node));
        }
        let mut body = json!({(self.collection):rows});
        if cursor.is_none() {
            let incomplete = snapshot
                .gap_through
                .map(OffsetDateTime::from)
                .unwrap_or(self.boot)
                .max(self.boot)
                .min(window.end);
            if incomplete > window.start {
                body["gap"] = gap(window.start, incomplete)?;
            }
        }
        Ok(Page {
            status: StatusCode::OK,
            body,
            next,
        })
    }
}

#[async_trait::async_trait]
impl Operation for ListObservationsV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.method() != Method::GET {
            return Err(s3_error!(MethodNotAllowed));
        }
        if !req.body_is_known_empty() || req.uri().query().is_some_and(|raw| raw.len() > 20 * 1024) {
            return Err(invalid());
        }
        let (method, collection, action) = self.contract();
        if matches!(self, Self::MetricSamples) {
            let detailed = cluster_v5::detail::requested(&req)?;
            if detailed {
                let app = cluster_v5::authorize(&req, action).await?;
                let http = cluster_v5::detail::running(&req, &app, async {
                    let _permit = SAMPLER.try_acquire().map_err(|_| unavailable())?;
                    http_detail(collect_local_metrics(MetricType::HTTP, &CollectMetricsOpts::default()).await)
                })
                .await?;
                return owned_json_response(StatusCode::OK, &json!({"http": http}));
            }
        }
        let query: Query = pagination_v5::parse_query(req.uri().query())?;
        let selection = query.selection(*self)?;
        let size = pagination_v5::page_size(query.page_size.as_deref())?;
        let app = cluster_v5::authorize(&req, action).await?;
        let topology = app.object_store().topology_generation();
        let active = || {
            current_app_context().is_some_and(|current| Arc::ptr_eq(&current, &app))
                && app.object_store().topology_generation() == topology
        };
        if req.envelope().server_context().is_none() || !active() {
            return Err(unavailable());
        }
        let boot = app.boot_time().get().ok_or_else(unavailable)?;
        let node = cluster_v5::local_node_name(&app)?;
        let scope = PageScope::new(&req, method, &(&node, &selection))?;
        let cursor = scope.decode::<Cursor>(query.page_token.as_deref())?;
        if cursor.is_none() {
            selection.window(OffsetDateTime::now_utc())?;
            let live_metrics = matches!(self, Self::MetricSamples) && selection.end.is_none();
            if live_metrics {
                sample_metrics().await?;
            }
        }
        let read = Read {
            collection,
            node: &node,
            boot: boot.into(),
            topology,
            now: OffsetDateTime::now_utc(),
            selection: &selection,
            size,
        };
        let mut page = match self {
            Self::LogEntries => read.page(observations::log_snapshot(), cursor, Reading::Log)?,
            Self::TraceEntries => read.page(observations::response_snapshot(), cursor, Reading::Trace)?,
            Self::MetricSamples => read.page(METRICS.snapshot(), cursor, Reading::Metric)?,
        };
        if !active() {
            return Err(unavailable());
        }
        if let Some(next) = page.next {
            page.body["nextPageToken"] = json!(scope.encode(&next)?);
        }
        owned_json_response(page.status, &page.body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use proptest::prelude::*;
    use rustfs_madmin::metrics::{HttpMetrics, HttpRequestMetric, ScannerNodeSample};
    use rustfs_obs::observations::Observation;
    use rustfs_s3_types::S3ErrorCode;

    fn read(selection: &Selection) -> Read<'_> {
        let now = OffsetDateTime::UNIX_EPOCH + Duration::hours(1);
        Read {
            collection: "traceEntries",
            node: "nodes/test",
            boot: OffsetDateTime::UNIX_EPOCH,
            topology: 5,
            now,
            selection,
            size: 1,
        }
    }

    fn traces(until: u64) -> Snapshot<ResponseRecord> {
        let entries = (1..=until)
            .map(|sequence| Observation {
                sequence,
                time: std::time::UNIX_EPOCH + StdDuration::from_secs(3590 + sequence),
                value: ResponseRecord {
                    method: if sequence == 2 { "POST" } else { "GET" },
                    status: 200,
                    latency_ms: 1025,
                },
            })
            .collect();
        Snapshot {
            entries,
            gap_through: None,
        }
    }

    fn query(kind: ListObservationsV5Handler, raw: &str) -> S3Result<Selection> {
        let parsed: Query = pagination_v5::parse_query(Some(raw))?;
        parsed.selection(kind)
    }

    #[test]
    fn observations_preserve_the_filtered_snapshot_across_pages() {
        let selection = query(ListObservationsV5Handler::TraceEntries, "filter=method%20%3D%20%22GET%22").expect("method");
        let mut read = read(&selection);
        let first = read.page(traces(3), None, Reading::Trace).expect("first page");
        let row = &first.body["traceEntries"][0];
        assert_eq!(row["latency"], "1.025s");
        assert!(row["name"].as_str().is_some_and(|name| name.ends_with("-1")));
        assert_eq!(row.as_object().expect("trace entry").len(), 5);
        let cursor = first.next.expect("more entries");
        assert_eq!(cursor.next, 3);
        read.size = 10;
        let second = read.page(traces(5), Some(cursor), Reading::Trace).expect("next page");
        assert_eq!(second.body["traceEntries"].as_array().expect("page").len(), 1);
        assert!(
            second.body["traceEntries"][0]["name"]
                .as_str()
                .is_some_and(|name| name.ends_with("-3"))
        );
        assert!(second.next.is_none());
    }

    #[test]
    fn observations_report_dropped_intervals_and_reject_stale_continuations() {
        let selection = query(ListObservationsV5Handler::TraceEntries, "").expect("unfiltered");
        let mut read = read(&selection);
        let mut early = traces(3);
        early.gap_through = Some(early.entries[0].time);
        let first = read.page(early, None, Reading::Trace).expect("first page");
        assert_eq!(first.body["gap"]["endTime"], "1970-01-01T00:59:51Z");
        let next = first.next.expect("continuation");
        let mut evicted = traces(4);
        evicted.entries.drain(..2);
        let lost = read.page(evicted, Some(next), Reading::Trace).expect("gap");
        assert_eq!(lost.status, StatusCode::CONFLICT);
        let info = &lost.body["error"]["details"][0];
        assert_eq!(info["reason"], "OBSERVATION_GAP");
        assert_eq!(info["metadata"]["startTime"], "1970-01-01T00:59:52Z");
        assert_eq!(info["metadata"]["endTime"], "1970-01-01T01:00:00Z");
        for stale in [
            Cursor {
                instance: Uuid::nil(),
                ..next
            },
            Cursor { topology: 42, ..next },
        ] {
            let page = read.page(traces(3), Some(stale), Reading::Trace).expect("changed generation");
            assert_eq!(page.body, lost.body);
        }
        read.now += CURSOR_TTL;
        assert_eq!(read.page(traces(3), Some(next), Reading::Trace).expect("expired").body, lost.body);
    }

    #[test]
    fn observations_do_not_invent_history_or_expose_prior_application_events() {
        let selection =
            query(ListObservationsV5Handler::TraceEntries, "endTime=1970-01-01T00:59:50Z").expect("historical window");
        let mut read = read(&selection);
        let past = read.page(traces(3), None, Reading::Trace).expect("no old samples");
        assert_eq!(past.body, json!({"traceEntries":[]}));
        read.boot = read.now - Duration::seconds(3);
        let prior = read.page(traces(3), None, Reading::Trace).expect("prior boot");
        assert!(prior.body.get("gap").is_some());
        assert_eq!(prior.body["traceEntries"], json!([]));
    }

    #[test]
    fn observations_distinguish_absent_metrics_from_zero_and_refuse_overflow() {
        let absent = RealtimeMetrics::default();
        assert!(Metric::collect(&absent, &absent, &absent).expect("no counters").is_empty());
        let measured = RealtimeMetrics {
            scanner_node: Some(ScannerNodeSample::default()),
            ..Default::default()
        };
        let values = Metric::collect(&measured, &absent, &absent).expect("measured values");
        assert_eq!(values.len(), 2);
        assert_eq!(values[1].metric, "scanner.objects_scanned");
        assert_eq!(values[1].value, 0);
        let mut bad = RealtimeMetrics::default();
        bad.aggregated.http = Some(HttpMetrics {
            requests: [u64::MAX, 1]
                .into_iter()
                .map(|total| HttpRequestMetric {
                    method: "GET".into(),
                    operation: "GetObject".into(),
                    outcome: "Success".into(),
                    total,
                })
                .collect(),
            ..Default::default()
        });
        assert!(Metric::collect(&absent, &absent, &bad).is_err());
    }

    #[test]
    fn live_http_detail_preserves_distinct_series_and_rejects_partial_reads() {
        assert!(http_detail(RealtimeMetrics::default()).is_err());
        let mut metrics = RealtimeMetrics::default();
        let requests: Vec<_> = ["s3:CompleteMultipartUpload", "unknown"]
            .into_iter()
            .map(|operation| HttpRequestMetric {
                method: "POST".into(),
                operation: operation.into(),
                outcome: "2xx".into(),
                total: 1,
            })
            .collect();
        metrics.aggregated.http = Some(HttpMetrics {
            requests: requests.clone(),
            ..Default::default()
        });
        let mut partial = RealtimeMetrics::default();
        partial.aggregated.http = metrics.aggregated.http.clone();
        partial.errors.push("partial sample".into());
        assert!(http_detail(partial).is_err());
        assert_eq!(http_detail(metrics).unwrap().requests, requests);
    }

    #[test]
    fn observation_windows_and_filters_are_strict_and_method_specific() {
        use ListObservationsV5Handler::*;
        let now = OffsetDateTime::UNIX_EPOCH + Duration::hours(1);
        for invalid in [
            "startTime=bad",
            "startTime=1970-01-01T00:54:59Z",
            "endTime=1970-01-01T01:00:01Z",
            "startTime=1970-01-01T01:00:00Z",
            "filter=method%3DGET",
            "filter=status%3D%22200%22",
            "filter=status%3D200%26method%3D%22GET%22",
            "filter=path%3D%22secret%22",
            "filter=method%3D%22OTHER%22",
            "filter=status%3D000",
            "filter=severity%3D%22INFO%22",
            "pageToken=a&pageToken=b",
            "preview=true",
        ] {
            assert!(query(TraceEntries, invalid).and_then(|s| s.window(now)).is_err(), "{invalid}");
        }
        assert!(
            query(TraceEntries, "startTime=1970-01-01T00:55:00Z")
                .expect("start")
                .window(now)
                .is_ok()
        );
        assert!(query(TraceEntries, "filter=status%3D404").is_ok());
        assert!(query(LogEntries, "filter=severity%3D%22WARN%22").is_ok());
        assert!(query(MetricSamples, "filter=metric%3D%22network.received_bytes%22").is_ok());
        assert!(query(MetricSamples, "filter=metric%3D%22network.private%22").is_err());
    }

    proptest! {
        #[test]
        fn observation_status_filter_only_accepts_three_digit_codes(value in ".{0,24}") {
            let expr=format!("status={value}");
            let result=ListObservationsV5Handler::TraceEntries.filter(Some(&expr));
            let value=value.trim();
            prop_assert_eq!(result.is_ok(),value.len()==3&&value.bytes().all(|v|v.is_ascii_digit())&&!value.starts_with('0'));
        }
    }

    #[tokio::test]
    async fn observation_reads_reject_writes_request_bodies_and_unknown_queries() {
        use ListObservationsV5Handler::*;
        for handler in [LogEntries, TraceEntries, MetricSamples] {
            let path = format!("/rustfs/admin/v5/{}", handler.contract().1);
            for (request, expected) in [
                (TestRequest::new(Method::POST, path.clone()), S3ErrorCode::MethodNotAllowed),
                (TestRequest::new(Method::GET, format!("{path}?execute=1")), S3ErrorCode::InvalidArgument),
                (
                    TestRequest::new(Method::GET, format!("{path}?view=DETAIL&pageSize=1")),
                    S3ErrorCode::InvalidArgument,
                ),
                (
                    TestRequest::new(Method::GET, format!("{path}?view=DETAIL")).body(b"{}".to_vec()),
                    S3ErrorCode::InvalidArgument,
                ),
                (
                    TestRequest::new(Method::GET, path.clone()).body(b"{}".to_vec()),
                    S3ErrorCode::InvalidArgument,
                ),
            ] {
                let result = handler.call(request.build(), Params::new()).await;
                assert!(matches!(result,Err(error) if error.code()==&expected));
            }
        }
    }
}
