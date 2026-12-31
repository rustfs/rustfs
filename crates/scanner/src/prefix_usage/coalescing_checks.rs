// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::{aggregate_set_prefix_usage, cached_prefix_usage, invalidate_prefix_usage_cache};
use futures::FutureExt;
use std::{cell::Cell, sync::Arc};
use tokio::sync::Notify;
use uuid::Uuid;

/// Poll every caller up to the blocked loader before choosing which request to cancel.
pub(crate) fn check_burst(count: usize, cancel: Option<usize>, change: u8) {
    let bucket = "prefix-usage-replay";
    let key = (bucket.to_owned(), Uuid::nil(), None, "logs".to_owned(), 10);
    invalidate_prefix_usage_cache(bucket);
    let starts = Cell::new(0);
    let release = Notify::new();
    let request = || {
        Box::pin(cached_prefix_usage(&key, async {
            starts.set(starts.get() + 1);
            release.notified().await;
            aggregate_set_prefix_usage(bucket, "logs", 10, 1, [])
        }))
    };
    let mut queries = (0..count).map(|_| request()).collect::<Vec<_>>();
    for query in &mut queries {
        assert!(query.as_mut().now_or_never().is_none());
    }
    assert_eq!(starts.get(), 1);

    if let Some(index) = cancel {
        drop(queries.remove(index));
        for query in &mut queries {
            assert!(query.as_mut().now_or_never().is_none());
        }
        assert_eq!(starts.get(), 1 + usize::from(index == 0));
    }

    // A different key or a fresh reservation must progress while the old one waits.
    let mut other = key.clone();
    match change {
        0 => invalidate_prefix_usage_cache(bucket),
        1 => other.1 = Uuid::from_u128(1),
        2 => other.2 = Some(Uuid::from_u128(2)),
        3 => other.3 = "images".to_owned(),
        _ => other.4 = 1,
    }
    let fresh = cached_prefix_usage(&other, async { aggregate_set_prefix_usage(bucket, &other.3, other.4, 2, []) })
        .now_or_never()
        .expect("independent load");

    release.notify_waiters();
    for query in queries {
        let shared = query.now_or_never().expect("waiter completed");
        assert_eq!(shared.sets_total, 1);
    }
    if key != other {
        assert_eq!(request().now_or_never().expect("warm query").sets_total, 1);
    }
    let hit = cached_prefix_usage(&other, std::future::pending())
        .now_or_never()
        .expect("ready entry");
    assert!(Arc::ptr_eq(&hit, &fresh));
    invalidate_prefix_usage_cache(bucket);
}
