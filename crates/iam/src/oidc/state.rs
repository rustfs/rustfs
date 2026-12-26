// Copyright 2024 RustFS Team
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

use moka::future::Cache;
use moka::policy::EvictionPolicy;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::warn;

use super::config::console_session_duration_secs;

const OIDC_STATE_CAPACITY: u64 = 10_000;
const OIDC_STATE_CAPACITY_WARNING: u64 = 9_000;
const OIDC_STATE_CAPACITY_CRITICAL: u64 = 10_000;
const OIDC_STATE_CAPACITY_LOG_INTERVAL_SECS: u64 = 60;

/// Stores the PKCE verifier and nonce for an in-flight OIDC authorization flow.
#[derive(Debug, Clone)]
pub(super) struct OidcAuthSession {
    pub(super) provider_id: String,
    pub(super) pkce_verifier: String,
    pub(super) nonce: String,
    pub(super) redirect_after: Option<String>,
}

/// Stores an ID token behind a one-time opaque handle so the console can trigger
/// RP-initiated logout without persisting the raw token in browser storage.
#[derive(Debug, Clone)]
pub(super) struct OidcLogoutSession {
    pub(super) provider_id: String,
    pub(super) id_token: String,
    pub(super) callback_origin: url::Origin,
}

/// TTL cache for OIDC auth state (PKCE verifiers + nonces) during the authorization flow.
/// Entries expire after 5 minutes and are single-use (removed on retrieval).
#[derive(Clone)]
pub(super) struct OidcStateStore {
    cache: Cache<String, OidcAuthSession>,
    logout_cache: Cache<String, OidcLogoutSession>,
    last_capacity_log_at: Arc<AtomicU64>,
}

impl OidcStateStore {
    pub(super) fn new() -> Self {
        // Both stores hold random, single-use keys that are never read before `take`, so all keys
        // have identical access frequency. Moka's default TinyLFU admission filter rejects new
        // insertions once the cache reaches capacity because candidate frequency is never greater
        // than victim frequency, starving new logins until abandoned entries expire. LRU always
        // admits the newest entry and evicts the oldest pending one instead.
        let cache = Cache::builder()
            .max_capacity(OIDC_STATE_CAPACITY)
            .eviction_policy(EvictionPolicy::lru())
            .time_to_live(Duration::from_secs(crate::federation::CONSOLE_AUTH_STATE_TTL_SECS))
            .build();
        let logout_cache = Cache::builder()
            .max_capacity(OIDC_STATE_CAPACITY)
            .eviction_policy(EvictionPolicy::lru())
            // Keep the logout token alive for as long as the credentials it belongs to: if it
            // expired sooner, a session longer than the old hard-coded hour could no longer
            // trigger RP-initiated logout.
            .time_to_live(Duration::from_secs(console_session_duration_secs() as u64))
            .build();
        Self {
            cache,
            logout_cache,
            last_capacity_log_at: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Store a new auth session keyed by the OAuth2 `state` parameter.
    pub(super) async fn insert(&self, state: String, session: OidcAuthSession) {
        self.cache.insert(state, session).await;
        let size = self.cache.entry_count();

        if !Self::should_log_capacity_warning(&self.last_capacity_log_at) {
            return;
        }

        if size >= OIDC_STATE_CAPACITY_CRITICAL {
            self.cache.run_pending_tasks().await;
            warn!("OIDC state store reached configured capacity ({size}/{OIDC_STATE_CAPACITY})");
            return;
        }

        if size >= OIDC_STATE_CAPACITY_WARNING {
            self.cache.run_pending_tasks().await;
            warn!("OIDC state store approaching capacity ({size}/{OIDC_STATE_CAPACITY})");
        }
    }

    fn now_unix_secs() -> u64 {
        SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
    }

    fn should_log_capacity_warning(last_log_at: &AtomicU64) -> bool {
        let now = Self::now_unix_secs();
        let last = last_log_at.load(Ordering::Acquire);
        if now.saturating_sub(last) < OIDC_STATE_CAPACITY_LOG_INTERVAL_SECS {
            return false;
        }
        last_log_at
            .compare_exchange(last, now, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// Retrieve and remove an auth session (single-use). Returns None if expired or not found.
    /// Uses `remove` which returns the value and removes it in a single operation.
    pub(super) async fn take(&self, state: &str) -> Option<OidcAuthSession> {
        self.cache.remove(state).await
    }

    /// Check if a state key exists (without consuming it).
    #[cfg(test)]
    pub(super) async fn contains(&self, state: &str) -> bool {
        self.cache.get(state).await.is_some()
    }

    /// Store a new one-time logout session keyed by an opaque logout token.
    pub(super) async fn insert_logout(&self, token: String, session: OidcLogoutSession) {
        self.logout_cache.insert(token, session).await;
    }

    /// Retrieve and remove a logout session (single-use). Returns None if expired or not found.
    pub(super) async fn take_logout(&self, token: &str) -> Option<OidcLogoutSession> {
        self.logout_cache.remove(token).await
    }

    /// Check if a logout token exists (without consuming it).
    #[cfg(test)]
    pub(super) async fn contains_logout(&self, token: &str) -> bool {
        self.logout_cache.get(token).await.is_some()
    }
}

impl Default for OidcStateStore {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_config::ENV_CONSOLE_OIDC_SESSION_DURATION;
    use serial_test::serial;
    use std::sync::Arc;
    use tokio::sync::Barrier;

    #[tokio::test]
    async fn test_state_store_insert_and_take() {
        let store = OidcStateStore::new();
        let session = OidcAuthSession {
            provider_id: "okta".to_string(),
            pkce_verifier: "verifier123".to_string(),
            nonce: "nonce456".to_string(),
            redirect_after: Some("/dashboard".to_string()),
        };

        store.insert("state_abc".to_string(), session.clone()).await;
        assert!(store.contains("state_abc").await);

        let retrieved = store.take("state_abc").await;
        assert!(retrieved.is_some());
        let retrieved = retrieved.unwrap();
        assert_eq!(retrieved.provider_id, "okta");
        assert_eq!(retrieved.pkce_verifier, "verifier123");
        assert_eq!(retrieved.nonce, "nonce456");
        assert_eq!(retrieved.redirect_after, Some("/dashboard".to_string()));

        // Single-use: second take should return None
        assert!(store.take("state_abc").await.is_none());
    }

    #[tokio::test]
    async fn test_state_store_missing_key() {
        let store = OidcStateStore::new();
        assert!(store.take("nonexistent").await.is_none());
        assert!(!store.contains("nonexistent").await);
    }

    #[tokio::test]
    async fn test_state_store_multiple_entries() {
        let store = OidcStateStore::new();

        for i in 0..5 {
            let session = OidcAuthSession {
                provider_id: format!("provider_{i}"),
                pkce_verifier: format!("verifier_{i}"),
                nonce: format!("nonce_{i}"),
                redirect_after: None,
            };
            store.insert(format!("state_{i}"), session).await;
        }

        for i in 0..5 {
            let retrieved = store.take(&format!("state_{i}")).await;
            assert!(retrieved.is_some());
            assert_eq!(retrieved.unwrap().provider_id, format!("provider_{i}"));
        }

        // All consumed
        for i in 0..5 {
            assert!(store.take(&format!("state_{i}")).await.is_none());
        }
    }

    #[tokio::test]
    async fn full_state_store_evicts_oldest_pending_login_and_keeps_new_one() {
        let store = OidcStateStore::new();
        let session = OidcAuthSession {
            provider_id: "corp".to_string(),
            pkce_verifier: "verifier".to_string(),
            nonce: "nonce".to_string(),
            redirect_after: None,
        };

        for i in 0..OIDC_STATE_CAPACITY {
            store.insert(format!("abandoned_{i}"), session.clone()).await;
        }
        store.cache.run_pending_tasks().await;
        assert_eq!(store.cache.entry_count(), OIDC_STATE_CAPACITY);

        store.insert("new_login".to_string(), session).await;
        store.cache.run_pending_tasks().await;

        assert_eq!(store.cache.entry_count(), OIDC_STATE_CAPACITY, "the store must stay bounded");
        assert!(store.take("new_login").await.is_some(), "a full store must admit the newest login state");
        assert!(
            store.take("abandoned_0").await.is_none(),
            "the oldest pending login state must be evicted to make room"
        );
    }

    // Serial because the logout TTL is read from the environment, which
    // `logout_retention_follows_the_bounded_session_duration` lowers to one second.
    #[tokio::test]
    #[serial]
    async fn full_logout_store_evicts_oldest_session_and_keeps_new_one() {
        let store = OidcStateStore::new();
        let session = OidcLogoutSession {
            provider_id: "corp".to_string(),
            id_token: "jwt-token".to_string(),
            callback_origin: url::Url::parse("https://console.example.test/callback").unwrap().origin(),
        };

        for i in 0..OIDC_STATE_CAPACITY {
            store.insert_logout(format!("older_{i}"), session.clone()).await;
        }
        store.logout_cache.run_pending_tasks().await;
        assert_eq!(store.logout_cache.entry_count(), OIDC_STATE_CAPACITY);

        store.insert_logout("new_session".to_string(), session).await;
        store.logout_cache.run_pending_tasks().await;

        assert_eq!(
            store.logout_cache.entry_count(),
            OIDC_STATE_CAPACITY,
            "the logout store must stay bounded"
        );
        assert!(
            store.take_logout("new_session").await.is_some(),
            "a full logout store must admit the newest logout handle"
        );
        assert!(
            store.take_logout("older_0").await.is_none(),
            "the oldest logout handle must be evicted to make room"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn auth_state_is_consumed_once_under_concurrent_take() {
        let store = OidcStateStore::new();
        store
            .insert(
                "state_once".to_string(),
                OidcAuthSession {
                    provider_id: "corp".to_string(),
                    pkce_verifier: "verifier".to_string(),
                    nonce: "nonce".to_string(),
                    redirect_after: None,
                },
            )
            .await;

        let first_store = store.clone();
        let second_store = store.clone();
        let barrier = Arc::new(Barrier::new(3));
        let first_barrier = Arc::clone(&barrier);
        let first = tokio::spawn(async move {
            first_barrier.wait().await;
            first_store.take("state_once").await
        });
        let second_barrier = Arc::clone(&barrier);
        let second = tokio::spawn(async move {
            second_barrier.wait().await;
            second_store.take("state_once").await
        });
        barrier.wait().await;
        let first = first.await.expect("first state consumer should finish");
        let second = second.await.expect("second state consumer should finish");

        assert_eq!(first.is_some() as usize + second.is_some() as usize, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn distinct_auth_states_are_consumed_independently_under_concurrent_take() {
        let store = OidcStateStore::new();
        for (state, provider_id) in [("state_corp", "corp"), ("state_partner", "partner")] {
            store
                .insert(
                    state.to_string(),
                    OidcAuthSession {
                        provider_id: provider_id.to_string(),
                        pkce_verifier: format!("{provider_id}-verifier"),
                        nonce: format!("{provider_id}-nonce"),
                        redirect_after: None,
                    },
                )
                .await;
        }

        let barrier = Arc::new(Barrier::new(3));
        let first_store = store.clone();
        let first_barrier = Arc::clone(&barrier);
        let first = tokio::spawn(async move {
            first_barrier.wait().await;
            first_store.take("state_corp").await
        });
        let second_store = store.clone();
        let second_barrier = Arc::clone(&barrier);
        let second = tokio::spawn(async move {
            second_barrier.wait().await;
            second_store.take("state_partner").await
        });

        barrier.wait().await;
        let first = first
            .await
            .expect("first state consumer should finish")
            .expect("first state should remain available to its consumer");
        let second = second
            .await
            .expect("second state consumer should finish")
            .expect("second state should remain available to its consumer");

        assert_eq!(first.provider_id, "corp");
        assert_eq!(second.provider_id, "partner");
        assert!(!store.contains("state_corp").await);
        assert!(!store.contains("state_partner").await);
    }

    #[tokio::test]
    async fn test_logout_state_store_insert_and_take() {
        let store = OidcStateStore::new();
        let session = OidcLogoutSession {
            provider_id: "okta".to_string(),
            id_token: "jwt-token".to_string(),
            callback_origin: url::Url::parse("https://console.example.test/callback").unwrap().origin(),
        };

        store.insert_logout("logout_abc".to_string(), session.clone()).await;
        assert!(store.contains_logout("logout_abc").await);

        let retrieved = store.take_logout("logout_abc").await;
        assert!(retrieved.is_some());
        let retrieved = retrieved.unwrap();
        assert_eq!(retrieved.provider_id, "okta");
        assert_eq!(retrieved.id_token, "jwt-token");

        assert!(store.take_logout("logout_abc").await.is_none());
    }

    #[test]
    #[serial]
    fn logout_retention_follows_the_bounded_session_duration() {
        for (configured, expected_seconds) in [
            (None, 3600),
            (Some("1"), 1),
            (Some("7200"), 7200),
            (Some("604801"), 604_800),
            (Some("18446744073709551615"), 604_800),
        ] {
            temp_env::with_var(ENV_CONSOLE_OIDC_SESSION_DURATION, configured, || {
                let store = OidcStateStore::new();
                assert_eq!(
                    store.logout_cache.policy().time_to_live(),
                    Some(Duration::from_secs(expected_seconds)),
                    "logout retention for {configured:?} must match the issued session"
                );
                assert_eq!(store.cache.policy().time_to_live(), Some(Duration::from_secs(300)));
            });
        }
    }
}
