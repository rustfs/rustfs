// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::storage_api::replication::{DurableMrfBacklog, read_durable_mrf_backlog};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    bucket: Option<String>,
    filter: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
    view: Option<metrics::Detail>,
}

fn selection(query: &Query) -> S3Result<Selection> {
    if query.view.is_some()
        && (query.bucket.is_none() || query.filter.is_some() || query.page_size.is_some() || query.page_token.is_some())
    {
        return Err(invalid());
    }
    let target = query
        .filter
        .as_deref()
        .map(|input| {
            let value = input
                .trim()
                .strip_prefix("target")
                .and_then(|value| value.trim_start().strip_prefix('='))
                .ok_or_else(invalid)?;
            serde_json::from_str::<String>(value.trim()).map_err(|_| invalid())
        })
        .transpose()?;
    Selection::parse(query.bucket.as_deref(), target.as_deref())
}

#[derive(Serialize)]
struct Failure {
    name: String,
    bucket: String,
    target: String,
    reason: &'static str,
}

type Rows = BTreeMap<String, Failure>;

fn rows(
    deployment: Uuid,
    ledger: &DurableMrfBacklog,
    selection: &Selection,
    stamps: &BTreeMap<String, Stamp>,
    hidden: &BTreeSet<(&str, &str)>,
) -> S3Result<Rows> {
    let mut result = BTreeMap::new();
    for entry in &ledger.entries {
        let Some(stamp) = stamps.get(&entry.bucket) else { continue };
        if hidden.contains(&(entry.bucket.as_str(), entry.object.as_str())) {
            continue;
        }
        // Older backlogs did not attribute failures to a target. Keep those
        // entries visible without assigning them to an arbitrary current ARN.
        let mut targets: BTreeSet<_> = entry
            .target_arns
            .iter()
            .filter(|arn| !arn.is_empty())
            .map(String::as_str)
            .collect();
        if targets.is_empty() {
            targets.insert("");
        }
        for arn in targets {
            if selection.target.as_deref().is_some_and(|target| target != arn) {
                continue;
            }
            if !arn.is_empty() && !valid_target(arn) {
                return Err(unavailable());
            }
            let (target, reason) = if arn.is_empty() {
                (String::new(), "UNATTRIBUTED_RETRY")
            } else {
                (format!("buckets/{}/replicationTargets/{arn}", entry.bucket), "PENDING_RETRY")
            };
            // Identical retries may be flushed more than once. The immutable
            // work identity excludes attempt counters and ledger order.
            let bytes = serde_json::to_vec(&(
                deployment,
                stamp.incarnation,
                &entry.bucket,
                &entry.object,
                entry.version_id,
                entry.delete_marker_version_id,
                entry.force_delete_id,
                entry.op,
                arn,
            ))
            .map_err(|_| unavailable())?;
            let id = faster_hex::hex_string(&Sha256::digest(bytes));
            result.entry(id.clone()).or_insert_with(|| Failure {
                name: format!("replicationFailures/{id}"),
                bucket: format!("buckets/{}", entry.bucket),
                target,
                reason,
            });
        }
    }
    Ok(result)
}

async fn collect(reader: &Reader<'_>, selection: &Selection) -> S3Result<(Rows, BTreeMap<String, Stamp>)> {
    let mut stamps = BTreeMap::new();
    if let Some(bucket) = &selection.bucket {
        let snapshot = reader.snapshot(bucket).await?;
        let row = configured(&snapshot, true)?.ok_or_else(unavailable)?;
        stamps.insert(bucket.clone(), Stamp::new(row));
    }
    let ledger = read_durable_mrf_backlog(reader.store.clone()).await;
    if !ledger.available {
        return Err(unavailable());
    }
    if selection.bucket.is_none() {
        let buckets = ledger
            .entries
            .iter()
            .map(|entry| entry.bucket.as_str())
            .collect::<BTreeSet<_>>();
        for bucket in buckets {
            if BucketMetadata::is_canonical_vector_storage_bucket_id(bucket) || !reader.visible(bucket, "").await? {
                continue;
            }
            if bucket_id(bucket)? != bucket {
                return Err(unavailable());
            }
            let snapshot = reader.snapshot(bucket).await?;
            if let Some(row) = configured(&snapshot, false)? {
                stamps.insert(bucket.to_owned(), Stamp::new(row));
            }
        }
    }
    let mut hidden = BTreeSet::new();
    let keys = ledger
        .entries
        .iter()
        .filter(|entry| stamps.contains_key(&entry.bucket))
        .map(|entry| (entry.bucket.as_str(), entry.object.as_str()))
        .collect::<BTreeSet<_>>();
    for (bucket, key) in keys {
        if !reader.visible(bucket, key).await? {
            hidden.insert((bucket, key));
        }
    }
    let result = rows(reader.store.id, &ledger, selection, &stamps, &hidden)?;
    for (bucket, stamp) in &stamps {
        reader.recheck(bucket, stamp).await?;
    }
    Ok((result, stamps))
}

fn page(
    req: &AdminRequest,
    selection: &Selection,
    stamps: &BTreeMap<String, Stamp>,
    rows: &Rows,
    size: usize,
    token: Option<&str>,
) -> S3Result<Value> {
    // Never turn a changed backlog into a skipped or duplicated page. A read
    // may continue with a different page size while the visible set is stable.
    let mut hash = Sha256::new();
    for id in rows.keys() {
        hash.update(id.as_bytes());
    }
    let scope = PageScope::new(req, "ListReplicationFailures", &(selection, stamps, <[u8; 32]>::from(hash.finalize())))?;
    let after: Option<String> = scope.decode(token)?;
    if after.as_ref().is_some_and(|id| !rows.contains_key(id)) {
        return Err(invalid_page_token());
    }
    let mut available = rows.iter().filter(|(id, _)| after.as_ref().is_none_or(|cursor| *id > cursor));
    let mut page = Vec::with_capacity(size);
    let mut last = None;
    for (id, row) in available.by_ref().take(size) {
        page.push(row);
        last = Some(id);
    }
    let mut response = json!({"replicationFailures":page});
    if let Some(last) = last
        && available.next().is_some()
    {
        response["nextPageToken"] = json!(scope.encode(last)?);
    }
    Ok(response)
}

#[async_trait::async_trait]
impl Operation for ListReplicationFailuresV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let query: Query = parse_query(req.uri().query())?;
        let selection = selection(&query)?;
        if query.view.is_some() {
            return metrics::bucket_report(&mut req, selection.bucket.as_deref().ok_or_else(invalid)?, metrics::Report::Failures)
                .await;
        }
        let size = page_size(query.page_size.as_deref())?;
        let reader = Reader::new(&mut req, AdminAction::ReplicationDiff, selection.bucket.as_deref(), "").await?;
        let (rows, stamps) = collect(&reader, &selection).await?;
        let response = page(reader.req, &selection, &stamps, &rows, size, query.page_token.as_deref())?;
        owned_json_response(StatusCode::OK, &response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::storage_api::replication::MrfReplicateEntry;
    use proptest::prelude::*;

    const TARGET: &str = "arn:minio:replication::first:dest";
    const OTHER: &str = "arn:minio:replication::second:dest";

    #[test]
    fn failure_detail_requires_one_bucket_and_no_list_options() {
        for query in ["bucket=photos&view=DETAIL", "view=DETAIL&bucket=buckets%2Fphotos"] {
            assert_eq!(
                selection(&parse_query::<Query>(Some(query)).unwrap())
                    .unwrap()
                    .bucket
                    .as_deref(),
                Some("photos")
            );
        }
        for query in [
            "view=DETAIL",
            "view=DETAIL&bucket=*",
            "view=DETAIL&bucket=",
            "view=DETAIL&bucket=photos&bucket=other",
            "bucket=photos&view=DETAIL&view=DETAIL",
            "bucket=photos&view=DETAIL&pageToken=",
            "bucket=photos&view=DETAIL&pageSize=1",
            "bucket=photos&view=DETAIL&filter=target",
            "bucket=photos&view=detail",
            "bucket=photos&aggregate=true",
        ] {
            assert!(parse_query::<Query>(Some(query)).and_then(|q| selection(&q)).is_err(), "{query}");
        }
    }

    #[test]
    fn detail_counters_exclude_other_buckets_and_object_ids() {
        let ledger = DurableMrfBacklog {
            available: true,
            entries: ["photos", "other"]
                .into_iter()
                .map(|bucket| MrfReplicateEntry {
                    bucket: bucket.into(),
                    object: "private-key".into(),
                    size: 8,
                    target_arns: vec![if bucket == "photos" { TARGET } else { OTHER }.into()],
                    ..Default::default()
                })
                .collect(),
        };
        let value =
            serde_json::to_value(super::super::super::build_mrf_response("photos".into(), &Default::default(), &ledger)).unwrap();
        assert_eq!(value["Bucket"], "photos");
        assert_eq!(value["DurableCount"], 1);
        assert_eq!(value["DurableSize"], 8);
        assert!(!value.to_string().contains("private-key"));
        assert!(!value.to_string().contains(OTHER));
    }

    #[test]
    fn exact_target_filter_excludes_unattributed_legacy_entries_and_hidden_keys() {
        let query: Query = parse_query(Some("filter=target%20%3D%20%22arn%3Aminio%3Areplication%3A%3Afirst%3Adest%22")).unwrap();
        let selected = selection(&query).unwrap();
        assert_eq!(selected.target.as_deref(), Some(TARGET));
        let all = Selection::parse(None, None).unwrap();
        let entry = MrfReplicateEntry {
            bucket: "source".into(),
            object: "private-key".into(),
            version_id: Some(Uuid::new_v4()),
            target_arns: vec![TARGET.into(), OTHER.into(), TARGET.into()],
            ..Default::default()
        };
        let ledger = DurableMrfBacklog {
            available: true,
            entries: vec![
                entry.clone(),
                MrfReplicateEntry {
                    object: "legacy".into(),
                    target_arns: Vec::new(),
                    ..entry.clone()
                },
                entry,
            ],
        };
        let stamps = BTreeMap::from([(
            "source".into(),
            Stamp {
                incarnation: Uuid::new_v4(),
                configuration: [0; 32],
            },
        )]);
        let deployment = Uuid::new_v4();
        let result = rows(deployment, &ledger, &all, &stamps, &BTreeSet::new()).unwrap();
        assert_eq!(result.len(), 3);
        assert_eq!(result.values().filter(|row| row.reason == "UNATTRIBUTED_RETRY").count(), 1);
        let filtered = rows(deployment, &ledger, &selected, &stamps, &BTreeSet::new()).unwrap();
        assert_eq!(filtered.len(), 1);
        let value = serde_json::to_string(&filtered).unwrap();
        assert!(value.contains(TARGET));
        assert!(!value.contains(OTHER) && !value.contains("private-key"));
        let hidden = BTreeSet::from([("source", "private-key")]);
        assert!(rows(deployment, &ledger, &selected, &stamps, &hidden).unwrap().is_empty());
    }

    #[test]
    fn failure_identity_ignores_order_and_retries_but_includes_version_and_bucket_generation() {
        let deployment = Uuid::new_v4();
        let incarnation = Uuid::new_v4();
        let entry = MrfReplicateEntry {
            bucket: "source".into(),
            object: "one".into(),
            version_id: Some(Uuid::new_v4()),
            target_arns: vec![TARGET.into()],
            ..Default::default()
        };
        let mut ledger = DurableMrfBacklog {
            available: true,
            entries: vec![
                entry.clone(),
                MrfReplicateEntry {
                    version_id: Some(Uuid::new_v4()),
                    ..entry
                },
            ],
        };
        let names = |ledger: &DurableMrfBacklog, deployment, incarnation| {
            let stamps = BTreeMap::from([(
                "source".into(),
                Stamp {
                    incarnation,
                    configuration: [0; 32],
                },
            )]);
            rows(deployment, ledger, &Selection::parse(None, None).unwrap(), &stamps, &BTreeSet::new())
                .unwrap()
                .into_keys()
                .collect::<Vec<_>>()
        };
        let original = names(&ledger, deployment, incarnation);
        assert_eq!(original.len(), 2);
        ledger.entries.reverse();
        ledger.entries[0].retry_count = 7;
        assert_eq!(original, names(&ledger, deployment, incarnation));
        assert_ne!(original, names(&ledger, deployment, Uuid::new_v4()));
        assert_ne!(original, names(&ledger, Uuid::new_v4(), incarnation));
    }

    proptest! {
        #[test]
        fn invalid_filter_fields_and_duplicate_selectors_are_rejected(raw in ".{0,80}"){
            let query = Query {
                bucket: None,
                filter: Some(format!("object={raw}")),
                page_size: None,
                page_token: None,
                view: None,
            };
            prop_assert!(selection(&query).is_err());
            let duplicate=format!("bucket=source&bucket={raw}");
            prop_assert!(parse_query::<Query>(Some(&duplicate)).is_err());
        }
    }
}
