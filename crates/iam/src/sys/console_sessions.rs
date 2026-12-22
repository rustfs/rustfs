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

//! Durable reverse lookup for Console logins. Only the authorization code
//! binding registers access keys here. Never enumerate or delete by parent:
//! a web identity grant can share that parent with the browser.
use super::{Credentials, Error, IamSys, OffsetDateTime, Result};
use crate::federation::{ConsoleSession, FederatedAuthorization, VerifiedLogout};
use crate::store::object::ObjectStore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Default, Deserialize, Serialize)]
struct Index {
    sessions: Vec<Session>,
    events: Vec<Event>,
}

#[derive(Clone, Deserialize, Serialize)]
struct Session {
    target: String,
    subject: String,
    access_key: String,
    issued_at: i64,
    expires_at: i64,
}

#[derive(Clone, Deserialize, Serialize)]
struct Event {
    target: String,
    subject: Option<String>,
    id: String,
    issued_at: i64,
    expires_at: i64,
    completed: bool,
}

impl Event {
    fn matches(&self, session: &Session) -> bool {
        self.target == session.target
            && self.issued_at >= session.issued_at
            && self.subject.as_ref().is_none_or(|subject| subject == &session.subject)
    }
}

impl Index {
    fn prune(&mut self, now: i64) {
        self.sessions.retain(|session| session.expires_at > now);
        self.events.retain(|event| event.expires_at > now);
    }

    fn register(&mut self, session: &Session) -> Result<()> {
        self.prune(OffsetDateTime::now_utc().unix_timestamp());
        if self.events.iter().any(|event| event.matches(session)) {
            return Err(Error::IAMActionNotAllowed);
        }
        self.sessions.push(session.clone());
        Ok(())
    }

    fn begin(&mut self, event: &Event) -> Vec<String> {
        self.prune(OffsetDateTime::now_utc().unix_timestamp());
        if let Some(previous) = self.events.iter().find(|old| old.id == event.id) {
            if previous.completed {
                return Vec::new();
            }
        } else {
            self.events.push(event.clone());
        }
        let keys: Vec<_> = self
            .sessions
            .iter()
            .filter(|s| event.matches(s))
            .map(|s| s.access_key.clone())
            .collect();
        if keys.is_empty() {
            self.complete(event);
        }
        keys
    }

    fn complete(&mut self, event: &Event) {
        self.sessions.retain(|session| !event.matches(session));
        if let Some(entry) = self.events.iter_mut().find(|old| old.id == event.id) {
            entry.completed = true;
        }
    }
}

struct Scope<'a> {
    provider: &'a str,
    issuer: &'a str,
    client: &'a str,
}

impl Scope<'_> {
    // Fixed-size, path-safe selectors. Length prefixes keep arbitrary issuer
    // identifiers unambiguous. Use 12 bits for a bounded set of shared files.
    fn selector(&self, kind: &str, value: &str) -> String {
        let mut digest = Sha256::new();
        for part in [self.provider, self.issuer, self.client, kind, value] {
            digest.update((part.len() as u64).to_be_bytes());
            digest.update(part.as_bytes());
        }
        base64_simd::URL_SAFE_NO_PAD.encode_to_string(digest.finalize())
    }
}

impl IamSys<ObjectStore> {
    pub async fn set_console_session(
        &self,
        credentials: &Credentials,
        authorization: &FederatedAuthorization,
        console: &ConsoleSession,
    ) -> Result<OffsetDateTime> {
        let scope = Scope {
            provider: authorization.provider_id(),
            issuer: authorization.issuer().ok_or(Error::InvalidArgument)?,
            client: &console.client_id,
        };
        let subject = scope.selector("sub", authorization.subject());
        let mut session = Session {
            target: subject.clone(),
            subject,
            access_key: credentials.access_key.clone(),
            issued_at: console.issued_at,
            expires_at: credentials.expiration.ok_or(Error::InvalidArgument)?.unix_timestamp(),
        };
        let updated_at = self.set_temp_user(&credentials.access_key, credentials, None).await?;
        // Publish to the caller only after both selectors are registered.
        // A racing logout either sees the key or fences off this ID token.
        for target in std::iter::once(session.subject.clone()).chain(console.sid.as_ref().map(|sid| scope.selector("sid", sid))) {
            session.target = target;
            if let Err(err) = self
                .store
                .api
                .edit_console_index(&session.target[..2], |index: &mut Index| index.register(&session))
                .await
            {
                self.delete_temp_account(&credentials.access_key, true).await?;
                return Err(err);
            }
        }
        Ok(updated_at)
    }

    pub async fn revoke_console_sessions(&self, logout: VerifiedLogout) -> Result<()> {
        let scope = Scope {
            provider: &logout.provider_id,
            issuer: &logout.issuer,
            client: &logout.client_id,
        };
        let subject = logout.subject.as_ref().map(|sub| scope.selector("sub", sub));
        let target = match logout.sid.as_ref() {
            Some(sid) => scope.selector("sid", sid),
            None => subject.clone().ok_or(Error::InvalidArgument)?,
        };
        let now = OffsetDateTime::now_utc().unix_timestamp();
        if logout.expires_at <= now {
            return Err(Error::InvalidArgument);
        }
        let event = Event {
            target,
            subject,
            id: scope.selector("jti", &logout.jti),
            issued_at: logout.issued_at,
            // Keep the cutoff through the authorization state lifetime even
            // when the provider signs very short-lived logout tokens.
            expires_at: logout
                .expires_at
                .max(now + crate::federation::CONSOLE_AUTH_STATE_TTL_SECS as i64),
            completed: false,
        };
        let shard = &event.target[..2];
        let keys = self
            .store
            .api
            .edit_console_index(shard, |index: &mut Index| Ok(index.begin(&event)))
            .await?;
        if !keys.is_empty() {
            // Keep the event pending until peer invalidation succeeds. A retry
            // after a failure must also notify peers about already deleted keys.
            self.revoke_sts_accounts(keys).await?;
            self.store
                .api
                .edit_console_index(shard, |index: &mut Index| {
                    index.complete(&event);
                    Ok(())
                })
                .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{federation::FederatedAuthorizationFixture, manager::IamCache};
    use rustfs_policy::auth::get_new_credentials_with_metadata;
    use serde_json::json;
    use std::{collections::HashMap, sync::atomic::Ordering};

    #[test]
    fn oidc_console_selectors_do_not_cross_scopes_or_kinds() {
        let scope = Scope {
            provider: "one",
            issuer: "two",
            client: "three",
        };
        let selector = scope.selector("sid", "id");
        assert_ne!(selector, scope.selector("sub", "id"));
        assert_ne!(
            selector,
            Scope {
                provider: "other",
                ..scope
            }
            .selector("sid", "id")
        );
        assert_ne!(
            selector,
            Scope {
                issuer: "other",
                ..scope
            }
            .selector("sid", "id")
        );
        assert_ne!(
            selector,
            Scope {
                client: "other",
                ..scope
            }
            .selector("sid", "id")
        );
        assert_ne!(
            selector,
            Scope {
                provider: "onet",
                issuer: "wo",
                ..scope
            }
            .selector("sid", "id")
        );
    }

    #[tokio::test]
    async fn oidc_console_logout_survives_restart_and_preserves_other_grants() {
        if crate::root_credentials::credentials().is_none() {
            let _ = rustfs_credentials::init_global_action_credentials(
                Some("TESTROOTACCESSKEY".into()),
                Some("TESTROOTSECRET123".into()),
            );
        }
        let dir = tempfile::tempdir().unwrap();
        let env = Box::pin(
            rustfs_test_utils::TestECStoreEnv::builder()
                .base_dir(dir.path())
                .init_bucket_metadata(false)
                .build(),
        )
        .await;
        use crate::store::{Store, object::IAM_CONFIG_PREFIX};
        ObjectStore::new(env.ecstore.clone())
            .save_iam_config(json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .unwrap();
        let node = || async { IamSys::new(IamCache::new(ObjectStore::new(env.ecstore.clone())).await.unwrap()) };
        let iam = node().await;
        let auth = FederatedAuthorizationFixture {
            provider_id: "default".into(),
            sub: "alice".into(),
            attributes: HashMap::from([("iss".into(), json!("https://example.test"))]),
            ..Default::default()
        }
        .into_authorization();
        let parent = auth.oidc_virtual_parent().unwrap();
        let now = OffsetDateTime::now_utc().unix_timestamp();
        let issue = || {
            let claims = HashMap::from([
                ("parent".into(), json!(parent)),
                (crate::federation::OIDC_VIRTUAL_PARENT_CLAIM.into(), json!(parent)),
                ("iss".into(), json!("rustfs-oidc")),
                ("oidc_provider".into(), json!(auth.provider_id())),
                ("sub".into(), json!(auth.subject())),
                ("exp".into(), json!(now + 3600)),
            ]);
            let mut creds =
                get_new_credentials_with_metadata(&claims, &crate::root_credentials::token_signing_key().unwrap()).unwrap();
            creds.parent_user = parent.clone();
            creds
        };
        let login = |client: &str, sid: &str, issued_at| ConsoleSession {
            client_id: client.into(),
            sid: Some(sid.into()),
            issued_at,
        };
        let logout = |id: &str, sid: Option<&str>, subject: Option<&str>| VerifiedLogout {
            provider_id: "default".into(),
            issuer: "https://example.test".into(),
            client_id: "prod".into(),
            subject: subject.map(String::from),
            sid: sid.map(String::from),
            issued_at: now,
            expires_at: now + 120,
            jti: id.into(),
        };
        let (a, b, other, legacy, recent) = (issue(), issue(), issue(), issue(), issue());
        let (first, second) = (login("prod", "a", now - 2), login("prod", "b", now - 1));
        let (ra, rb) = tokio::join!(iam.set_console_session(&a, &auth, &first), iam.set_console_session(&b, &auth, &second));
        ra.unwrap();
        rb.unwrap();
        iam.set_console_session(&other, &auth, &login("dev", "a", now)).await.unwrap();
        iam.set_temp_user(&legacy.access_key, &legacy, None).await.unwrap();
        drop(iam);
        let iam = node().await;
        for credential in [&a, &b, &other, &legacy] {
            assert!(iam.get_user(&credential.access_key).await.is_some());
        }
        let probe = IamSys::<ObjectStore>::load_user_notification_probe(0, false, false);
        crate::LOAD_USER_NOTIFICATION_PROBE
            .scope(probe.clone(), async {
                iam.revoke_console_sessions(logout("wrong-user", Some("a"), Some("bob")))
                    .await
                    .unwrap();
                iam.revoke_console_sessions(logout("unknown", Some("missing"), Some("alice")))
                    .await
                    .unwrap();
                assert_eq!(probe.attempts.load(Ordering::SeqCst), 0);
                iam.revoke_console_sessions(logout("one", Some("a"), None)).await.unwrap();
                assert!(iam.get_user(&a.access_key).await.is_none());
                assert!(iam.get_user(&b.access_key).await.is_some());
                assert!(iam.set_console_session(&issue(), &auth, &first).await.is_err());
                iam.set_console_session(&recent, &auth, &login("prod", "a", now + 1))
                    .await
                    .unwrap();
                let attempts = probe.attempts.load(Ordering::SeqCst);
                iam.revoke_console_sessions(logout("one", Some("a"), None)).await.unwrap();
                assert_eq!(probe.attempts.load(Ordering::SeqCst), attempts);
                probe.remaining_failures.store(100, Ordering::SeqCst);
                assert!(iam.revoke_console_sessions(logout("all", None, Some("alice"))).await.is_err());
                probe.remaining_failures.store(0, Ordering::SeqCst);
                let attempts = probe.attempts.load(Ordering::SeqCst);
                iam.revoke_console_sessions(logout("all", None, Some("alice"))).await.unwrap();
                assert!(probe.attempts.load(Ordering::SeqCst) > attempts);
                assert!(iam.get_user(&b.access_key).await.is_none());
                for preserved in [legacy, other, recent] {
                    assert!(iam.get_user(&preserved.access_key).await.is_some());
                }
            })
            .await;
    }
}
