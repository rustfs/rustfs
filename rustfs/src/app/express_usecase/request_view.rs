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

//! A successful read can supply routing and read-only metadata for the same
//! gateway request. A watermark, permission check or commit never uses this hint.

use super::{ECStore, ExpressEngine, ExpressError, global_express_engine, sync_from_ecstore, sync_watermark};
use std::cell::Cell;
use std::future::Future;
use std::sync::{Arc, Weak};

struct Revision<S = ECStore> {
    store: Weak<S>,
    engine: Arc<ExpressEngine>,
    index: u64,
    etag: String,
}

impl<S> Revision<S> {
    fn matches(&self, store: &Arc<S>, engine: &Arc<ExpressEngine>, retired: bool) -> bool {
        if retired
            || !Weak::ptr_eq(&Arc::downgrade(store), &self.store)
            || !Arc::ptr_eq(engine, &self.engine)
            || self.etag.is_empty()
        {
            return false;
        }
        let state = engine.state.read();
        state.applied_index == self.index && state.checkpoint_etag.as_deref() == Some(self.etag.as_str())
    }

    async fn revalidate(
        &self,
        store: &Arc<S>,
        engine: &Arc<ExpressEngine>,
        retired: impl Fn() -> bool,
        watermark: impl Future<Output = Result<Option<String>, ExpressError>>,
    ) -> Result<bool, ExpressError> {
        if !self.matches(store, engine, retired()) {
            return Ok(false);
        }
        watermark.await?;
        Ok(self.matches(store, engine, retired()))
    }
}

struct RequestView {
    read_only: bool,
    revision: Cell<Option<Revision>>,
}

tokio::task_local! {
    static VIEW: RequestView;
}

pub(crate) fn with_request_read_scope<F: Future>(read_only: bool, future: F) -> impl Future<Output = F::Output> {
    VIEW.scope(
        RequestView {
            read_only,
            revision: Cell::new(None),
        },
        future,
    )
}

pub(super) fn invalidate() {
    let _ = VIEW.try_with(|slot| slot.revision.set(None));
}

// A concurrent publisher may have advanced the local index while we awaited
// storage. Never stamp the newer local state with an earlier read's proof.
pub(super) fn confirm(store: &Arc<ECStore>, engine: &ExpressEngine, index: u64, etag: String) {
    let _ = VIEW.try_with(|slot| {
        let Some(installed) = global_express_engine().filter(|current| std::ptr::eq(current.as_ref(), engine)) else {
            return;
        };
        let revision = Revision {
            store: Arc::downgrade(store),
            engine: installed,
            index,
            etag,
        };
        if revision.matches(store, &revision.engine, store.is_retired()) {
            slot.revision.set(Some(revision));
        }
    });
}

#[derive(Clone, Copy)]
pub(super) enum Purpose {
    Routing,
    Metadata,
}

fn take(purpose: Purpose) -> Option<Revision> {
    VIEW.try_with(|slot| {
        let revision = slot.revision.take();
        if slot.read_only || matches!(purpose, Purpose::Routing) {
            revision
        } else {
            None
        }
    })
    .ok()
    .flatten()
}

pub(super) async fn sync_request_view(
    store: &Arc<ECStore>,
    engine: &Arc<ExpressEngine>,
    purpose: Purpose,
) -> Result<(), ExpressError> {
    // Consume before awaiting so cancellation or a failed read cannot leave a hit.
    if let Some(revision) = take(purpose) {
        let retired = || store.is_retired() || global_express_engine().is_none_or(|current| !Arc::ptr_eq(&current, engine));
        if revision
            .revalidate(store, engine, retired, sync_watermark(store, engine))
            .await?
        {
            let _ = VIEW.try_with(|slot| slot.revision.set(Some(revision)));
            return Ok(());
        }
    }
    sync_from_ecstore(store, engine).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn engine() -> Arc<ExpressEngine> {
        let engine = Arc::new(ExpressEngine::in_memory(
            Uuid::from_u128(1),
            "region".into(),
            "account".into(),
            b"fixture",
        ));
        {
            let mut state = engine.state.write();
            state.applied_index = 8;
            state.checkpoint_etag = Some("v8".into());
        }
        engine
    }

    #[test]
    fn only_the_same_live_store_and_engine_at_the_confirmed_revision_match() {
        let store = Arc::new(());
        let current = engine();
        let revision = Revision {
            store: Arc::downgrade(&store),
            engine: current.clone(),
            index: 8,
            etag: "v8".into(),
        };
        assert!(revision.matches(&store, &current, false));
        assert!(!revision.matches(&Arc::new(()), &current, false));
        assert!(!revision.matches(&store, &engine(), false));
        assert!(!revision.matches(&store, &current, true));
        current.state.write().applied_index = 9;
        assert!(!revision.matches(&store, &current, false));
        current.state.write().applied_index = 8;
        for tag in [None, Some(String::new()), Some("other".into())] {
            current.state.write().checkpoint_etag = tag;
            assert!(!revision.matches(&store, &current, false));
        }
    }

    #[tokio::test]
    async fn a_hit_requires_a_successful_watermark_read_and_a_stable_revision() {
        let store = Arc::new(());
        let current = engine();
        let revision = Revision {
            store: Arc::downgrade(&store),
            engine: current.clone(),
            index: 8,
            etag: "v8".into(),
        };
        let check = |watermark| revision.revalidate(&store, &current, || false, std::future::ready(watermark));
        assert!(matches!(check(Ok(None)).await, Ok(true)));
        let failed = ExpressError::ServiceUnavailable("watermark unavailable".into());
        assert!(matches!(check(Err(failed)).await, Err(ExpressError::ServiceUnavailable(_))));
        let advanced = async {
            current.state.write().applied_index += 1;
            Ok(None)
        };
        let result = revision.revalidate(&store, &current, || false, advanced).await;
        assert!(matches!(result, Ok(false)));
    }

    #[tokio::test]
    async fn request_revisions_are_one_shot_and_never_shared_across_scopes() {
        let seed = || {
            VIEW.with(|slot| {
                slot.revision.set(Some(Revision {
                    store: Weak::new(),
                    engine: engine(),
                    index: 8,
                    etag: "v8".into(),
                }))
            })
        };
        assert!(take(Purpose::Metadata).is_none());
        with_request_read_scope(true, async {
            seed();
            with_request_read_scope(false, async {
                assert!(take(Purpose::Routing).is_none());
                seed();
                assert!(take(Purpose::Metadata).is_none());
                seed();
                assert!(take(Purpose::Routing).is_some());
            })
            .await;
            assert!(take(Purpose::Metadata).is_some());
            assert!(take(Purpose::Metadata).is_none());
            seed();
            invalidate();
            assert!(take(Purpose::Routing).is_none());
            seed();
        })
        .await;
        with_request_read_scope(true, async {
            assert!(take(Purpose::Metadata).is_none());
        })
        .await;
    }
}
