// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! The v2 ingress keeps the v1 admission envelope but adds owner-scoped projections.
//! A v1-only controller rejects the v2 path before it can accept a write.

use super::{
    MAX_PAGE_REQUEST_BYTES, MAX_PAGE_RESPONSE_BYTES, ReplayRequest, RunPageCursor, SubmitRequest, bounded_body,
    cancel_status_error, configured_client, configured_url, replay_at, submit_at,
};
use crate::admin::storage_api::s3::{self, S3Error, S3ErrorCode, S3Result};
use reqwest::StatusCode;
use rustfs_iam::delegation::Delegation;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum State {
    Queued,
    Leased,
    Running,
    RetryWait,
    Succeeded,
    Failed,
    Cancelled,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Run {
    pub run_id: Uuid,
    pub instance_id: Uuid,
    #[serde(deserialize_with = "Option::deserialize")]
    pub origin_run_id: Option<Uuid>,
    pub state: State,
    epoch: i64,
    created_at_unix_micros: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Page {
    version: u32,
    pub runs: Vec<Run>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub next_cursor: Option<RunPageCursor>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Event {
    pub id: i64,
    pub state: State,
    pub created_at_unix_micros: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Events {
    version: u32,
    run_id: Uuid,
    pub events: Vec<Event>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub next_after: Option<i64>,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Selection {
    Get {
        run_id: Uuid,
    },
    List {
        limit: u32,
        cursor: Option<RunPageCursor>,
        state: Option<State>,
    },
    Events {
        run_id: Uuid,
        after: Option<i64>,
        limit: u32,
    },
    Cancel {
        run_id: Uuid,
        epoch: i64,
        state: State,
    },
}

#[derive(Serialize)]
struct Query<'a> {
    version: u32,
    actual_signer_access_key: &'a str,
    delegation_id: &'a str,
    delegation_revision: &'a str,
    select: Selection,
}

fn invalid() -> S3Error {
    s3::error(S3ErrorCode::ServiceUnavailable, "invalid plugin runner projection")
}

impl Page {
    fn validate(&self, limit: u32, cursor: Option<RunPageCursor>, state: Option<State>) -> S3Result<()> {
        if self.version != 2 || self.runs.len() > limit as usize {
            return Err(invalid());
        }
        let mut previous = cursor.map(|c| (c.created_at_unix_micros, c.run_id));
        let mut seen = std::collections::HashSet::new();
        for run in &self.runs {
            let key = (run.created_at_unix_micros, run.run_id);
            if run.run_id.is_nil()
                || run.instance_id.is_nil()
                || run.epoch < 0
                || run.origin_run_id.is_some_and(|id| id.is_nil() || id == run.run_id)
                || state.is_some_and(|s| s != run.state)
                || !seen.insert(run.run_id)
                || previous.is_some_and(|prev| prev <= key)
            {
                return Err(invalid());
            }
            previous = Some(key);
        }
        if self
            .next_cursor
            .is_some_and(|c| self.runs.len() != limit as usize || previous != Some((c.created_at_unix_micros, c.run_id)))
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn single(mut self, expected: Uuid) -> S3Result<Run> {
        self.validate(1, None, None)?;
        self.runs
            .pop()
            .filter(|run| run.run_id == expected && self.next_cursor.is_none())
            .ok_or_else(invalid)
    }
}

impl Events {
    fn validate(&self, id: Uuid, after: Option<i64>, limit: u32) -> S3Result<()> {
        if self.version != 2
            || self.run_id != id
            || self.events.len() > limit as usize
            || (self.events.is_empty() && after.is_none())
        {
            return Err(invalid());
        }
        let mut previous = after.unwrap_or(0);
        for event in &self.events {
            if event.id <= previous {
                return Err(invalid());
            }
            previous = event.id;
        }
        if self
            .next_after
            .is_some_and(|next| self.events.len() != limit as usize || previous != next)
        {
            return Err(invalid());
        }
        Ok(())
    }
}

async fn select<T: DeserializeOwned>(record: &Delegation, select: Selection) -> S3Result<T> {
    let body = serde_json::to_vec(&Query {
        version: 2,
        actual_signer_access_key: &record.owner_access_key,
        delegation_id: &record.id,
        delegation_revision: &record.revision,
        select,
    })
    .map_err(|_| invalid())?;
    if body.len() > MAX_PAGE_REQUEST_BYTES {
        return Err(s3::error(S3ErrorCode::InvalidRequest, "plugin run request too large"));
    }
    let mut url = configured_url()?;
    url.set_path("/v2/ingress/manual/jobs/projection");
    let response = configured_client()
        .await?
        .post(url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body)
        .send()
        .await
        .map_err(|_| s3::error(S3ErrorCode::ServiceUnavailable, "plugin runner unavailable"))?;
    if response.status() != StatusCode::OK {
        return Err(cancel_status_error(response.status()));
    }
    let body = bounded_body(response, MAX_PAGE_RESPONSE_BYTES).await?;
    serde_json::from_slice(&body).map_err(|_| invalid())
}

pub(crate) async fn get(record: &Delegation, run_id: Uuid) -> S3Result<Run> {
    select::<Page>(record, Selection::Get { run_id }).await?.single(run_id)
}

pub(crate) async fn list(record: &Delegation, limit: u32, cursor: Option<RunPageCursor>, state: Option<State>) -> S3Result<Page> {
    let page: Page = select(record, Selection::List { limit, cursor, state }).await?;
    page.validate(limit, cursor, state)?;
    Ok(page)
}

pub(crate) async fn events(record: &Delegation, run_id: Uuid, after: Option<i64>, limit: u32) -> S3Result<Events> {
    let page: Events = select(record, Selection::Events { run_id, after, limit }).await?;
    page.validate(run_id, after, limit)?;
    Ok(page)
}

pub(crate) async fn cancel(record: &Delegation, run: Run) -> S3Result<Run> {
    let updated = select::<Page>(
        record,
        Selection::Cancel {
            run_id: run.run_id,
            epoch: run.epoch,
            state: run.state,
        },
    )
    .await?
    .single(run.run_id)?;
    if updated.state != State::Cancelled
        || updated.epoch != run.epoch
        || updated.instance_id != run.instance_id
        || updated.origin_run_id != run.origin_run_id
    {
        return Err(invalid());
    }
    Ok(updated)
}

pub(crate) async fn submit(request: &SubmitRequest<'_>) -> S3Result<Uuid> {
    Ok(submit_at(request, "/v2/ingress/manual/jobs").await?.run_id)
}

pub(crate) async fn replay(request: &ReplayRequest<'_>) -> S3Result<Uuid> {
    let run = replay_at(request, "/v2/ingress/manual/jobs/replay").await?.run_id;
    if run == request.origin_run_id {
        return Err(invalid());
    }
    Ok(run)
}

#[cfg(test)]
mod tests;
