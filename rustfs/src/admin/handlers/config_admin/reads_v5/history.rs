// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Each request reads one bounded storage page, even for sparse filters. The
//! cursor carries the original cutoff and is bound to the authorized caller.
use super::super::{history_restore_id_from_name, parse_config_directives};
use super::{authorize, defaults, invalid, selector, unavailable};
use crate::admin::handlers::{
    pagination_v5::{PageScope, invalid_page_token, page_size, parse_query},
    upload_v5::canonical_id,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::service::config_history::{
    CONFIG_HISTORY_PREFIX, format_scope, open_config_history_data, split_config_history_snapshot,
};
use crate::admin::storage_api::config::{RUSTFS_META_BUCKET, read_admin_config};
use crate::admin::storage_api::contract::list::ListOperations as _;
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use matchit::Params;
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_s3_types::S3Result;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, sync::Arc};
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};
use zeroize::Zeroizing;

pub(in crate::admin::handlers) struct ListConfigRevisionsV5Handler;

// Bound each history read, allowing both display and recovery data, escaped
// values and the encrypted envelope around them.
const MAX_SNAPSHOT: usize = 8 * MAX_ADMIN_REQUEST_BODY_SIZE;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    filter: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

#[derive(Deserialize, Serialize)]
struct Cursor {
    cutoff: OffsetDateTime,
    next: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Revision {
    name: String,
    create_time: String,
    sections: BTreeSet<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    config_revisions: Vec<Revision>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

fn filter(raw: &str) -> S3Result<String> {
    let (key, value) = raw.split_once('=').ok_or_else(invalid)?;
    if key.trim() != "section" {
        return Err(invalid());
    }
    let name: String = serde_json::from_str(value.trim()).map_err(|_| invalid())?;
    let id = name.strip_prefix("configSections/").ok_or_else(invalid)?;
    selector(id)?;
    Ok(name)
}

// The recovery half contains the exact scopes. The display half and all
// setting values are deliberately excluded from the public representation.
fn sections(data: &[u8]) -> S3Result<BTreeSet<String>> {
    let plain = Zeroizing::new(open_config_history_data(data).map_err(|_| unavailable())?);
    let recovery = split_config_history_snapshot(&plain)
        .map_err(|_| unavailable())?
        .map_or(plain.as_slice(), |(recovery, _)| recovery);
    let text = std::str::from_utf8(recovery).map_err(|_| unavailable())?;
    let known = defaults()?;
    let mut ids = BTreeSet::new();
    for directive in parse_config_directives(text, true).map_err(|_| unavailable())? {
        if !known.contains_key(&directive.sub_system) {
            continue;
        }
        let id = format_scope(&directive.sub_system, &directive.target);
        if selector(&id).is_ok() {
            ids.insert(format!("configSections/{id}"));
        }
    }
    Ok(ids)
}

async fn read_page(
    store: Arc<ECStore>,
    selected: Option<&str>,
    size: usize,
    cursor: Option<Cursor>,
) -> S3Result<(Vec<Revision>, Option<Cursor>)> {
    let now = OffsetDateTime::now_utc();
    let cutoff = cursor.as_ref().map_or(now, |c| c.cutoff);
    if now - cutoff >= Duration::minutes(15) {
        return Err(invalid_page_token());
    }
    let continuation = cursor.map(|c| c.next);
    // Each object is a separate encrypted snapshot. Keep the number of
    // decryption and storage operations bounded even at the largest page size.
    let limit = i32::try_from(size.min(64)).map_err(|_| invalid())?;
    let page = store
        .clone()
        .list_objects_v2(
            RUSTFS_META_BUCKET,
            &format!("{CONFIG_HISTORY_PREFIX}/"),
            continuation.clone(),
            None,
            limit,
            false,
            None,
            false,
        )
        .await
        .map_err(|_| unavailable())?;
    let mut rows = Vec::new();
    for object in page.objects {
        let Some(id) = history_restore_id_from_name(&object.name).and_then(|id| canonical_id(&id)) else {
            continue;
        };
        if object.is_dir {
            continue;
        }
        let created = object.mod_time.ok_or_else(unavailable)?;
        if created > cutoff {
            continue;
        }
        if !matches!(usize::try_from(object.size), Ok(1..=MAX_SNAPSHOT)) {
            return Err(unavailable());
        }
        let raw = Zeroizing::new(
            read_admin_config(store.clone(), &object.name)
                .await
                .map_err(|_| unavailable())?,
        );
        let sections = sections(&raw)?;
        if selected.is_some_and(|section| !sections.contains(section)) {
            continue;
        }
        rows.push(Revision {
            name: format!("configRevisions/{id}"),
            create_time: created
                .to_offset(time::UtcOffset::UTC)
                .format(&Rfc3339)
                .map_err(|_| unavailable())?,
            sections,
        });
    }
    let next = if page.is_truncated {
        let next = page
            .next_continuation_token
            .filter(|token| !token.is_empty() && Some(token) != continuation.as_ref())
            .ok_or_else(unavailable)?;
        Some(Cursor { cutoff, next })
    } else {
        None
    };
    Ok((rows, next))
}

#[async_trait::async_trait]
impl Operation for ListConfigRevisionsV5Handler {
    async fn call(&self, req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = authorize(&req, true).await?;
        let query: Query = parse_query(req.uri().query())?;
        let size = page_size(query.page_size.as_deref())?;
        let selected = query.filter.as_deref().map(filter).transpose()?;
        let scope = PageScope::new(&req, "ListConfigRevisions", &selected)?;
        let cursor = scope.decode(query.page_token.as_deref())?;
        let (config_revisions, next) = read_page(app.object_store(), selected.as_deref(), size, cursor).await?;
        let next_page_token = next.map(|c| scope.encode(&c)).transpose()?;
        owned_json_response(
            StatusCode::OK,
            &Page {
                config_revisions,
                next_page_token,
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::service::config_history::{encode_config_history_snapshot, history_object_name};
    use crate::admin::storage_api::config::save_admin_config;
    use crate::storage::storage_api::ecstore_bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
    use proptest::prelude::*;
    use rustfs_config::server_config::Config;
    use uuid::Uuid;

    #[test]
    fn revisions_contain_only_recorded_identifiers() {
        let raw = br#"notify_webhook:edge auth_token="old-secret" endpoint="https://owner:pass@webhook.invalid"
scanner speed="default"
notify_webhook:edge client_key="key"
unknown:future value="private""#;
        let names = sections(raw).unwrap();
        assert_eq!(
            names,
            BTreeSet::from([
                "configSections/scanner".to_string(),
                "configSections/notify_webhook:edge".to_string()
            ])
        );
        let snapshot = encode_config_history_snapshot(&Config::new()).unwrap();
        assert!(sections(&snapshot).unwrap().contains("configSections/scanner"));
        assert!(sections(b"scanner speed=\"unclosed").is_err());
        assert!(sections(b"\xff").is_err());
        assert!(sections(b"# rustfs-config-history: snapshot-envelope-v2\ntruncated").is_err());
    }

    #[tokio::test]
    async fn historical_page_is_bounded_and_preserves_sparse_continuations() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let mut ids = [Uuid::new_v4(), Uuid::new_v4()];
        ids.sort();
        for (id, body) in ids
            .iter()
            .zip(["scanner speed=default", "notify_webhook:edge auth_token=test-value"])
        {
            save_admin_config(store.clone(), &history_object_name(&id.to_string()), body.as_bytes().to_vec())
                .await
                .unwrap();
        }
        let selected = Some("configSections/notify_webhook:edge");
        let (rows, cursor) = read_page(store.clone(), selected, 1, None).await.unwrap();
        assert!(rows.is_empty());
        let cursor = cursor.unwrap();
        let (rows, next) = read_page(store.clone(), selected, 50, Some(cursor)).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].name, format!("configRevisions/{}", ids[1]));
        assert!(!serde_json::to_string(&rows).unwrap().contains("test-value"));
        assert!(next.is_none());
        let stale = Cursor {
            cutoff: OffsetDateTime::now_utc() - Duration::minutes(16),
            next: "next".to_owned(),
        };
        assert!(read_page(store, None, 50, Some(stale)).await.is_err());
    }

    #[test]
    fn revisions_accept_only_a_single_quoted_section_filter() {
        let name = "configSections/notify_webhook:primary";
        assert_eq!(filter(&format!("section = \"{name}\"")).unwrap(), name);
        for bad in [
            "",
            "key=1",
            "section=secret",
            "section=\"scanner\"",
            "section=\"configSections/scanner\" and enabled",
            "section=\"configSections/../x\"",
        ] {
            assert!(filter(bad).is_err());
        }
        for raw in ["pageSize=1&pageSize=2", "view=FULL", "filter=x&filter=y", "pageToken=bad%"] {
            assert!(parse_query::<Query>(Some(raw)).is_err());
        }
    }

    proptest! {
        #[test]
        fn history_projection_never_returns_config_values(raw in prop::collection::vec(any::<u8>(),0..512)) {
            if let Ok(names)=sections(&raw){
                for name in names{
                    let id=name.strip_prefix("configSections/").unwrap();
                    prop_assert!(selector(id).is_ok());
                }
            }
        }
    }
}
