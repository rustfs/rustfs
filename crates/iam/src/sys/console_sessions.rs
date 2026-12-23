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
use rustfs_madmin::SRConsoleLogout;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::HashMap;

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

    fn register(&mut self, session: &Session) -> bool {
        self.prune(OffsetDateTime::now_utc().unix_timestamp());
        if self.events.iter().any(|event| event.matches(session)) {
            return false;
        }
        if !self
            .sessions
            .iter()
            .any(|s| s.target == session.target && s.access_key == session.access_key)
        {
            self.sessions.push(session.clone());
        }
        true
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

const CONSOLE_CLAIM: &str = "x-rustfs-internal-oidc-console";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConsoleGrant {
    subject: String,
    sid: Option<String>,
    issued_at: i64,
}

fn valid_selector(value: &str) -> bool {
    value.len() == 43
        && base64_simd::URL_SAFE_NO_PAD
            .decode_to_vec(value)
            .is_ok_and(|bytes| bytes.len() == 32)
}

impl ConsoleSession {
    fn grant(&self, authorization: &FederatedAuthorization) -> Result<ConsoleGrant> {
        let scope = Scope {
            provider: authorization.provider_id(),
            issuer: authorization.issuer().ok_or(Error::InvalidArgument)?,
            client: &self.client_id,
        };
        Ok(ConsoleGrant {
            subject: scope.selector("sub", authorization.subject()),
            sid: self.sid.as_ref().map(|sid| scope.selector("sid", sid)),
            issued_at: self.issued_at,
        })
    }

    /// Bind the scoped selectors to the signed STS token for site replication.
    pub fn add_replication_claim(
        &self,
        authorization: &FederatedAuthorization,
        claims: &mut HashMap<String, Value>,
    ) -> Result<()> {
        claims.insert(CONSOLE_CLAIM.to_owned(), serde_json::to_value(self.grant(authorization)?)?);
        Ok(())
    }
}

impl VerifiedLogout {
    /// Convert a verified IdP notification into the same scoped cutoff at every site.
    pub fn into_replication_event(self) -> Result<SRConsoleLogout> {
        let scope = Scope {
            provider: &self.provider_id,
            issuer: &self.issuer,
            client: &self.client_id,
        };
        let subject = self.subject.as_ref().map(|sub| scope.selector("sub", sub));
        let target = match self.sid.as_ref() {
            Some(sid) => scope.selector("sid", sid),
            None => subject.clone().ok_or(Error::InvalidArgument)?,
        };
        let now = OffsetDateTime::now_utc();
        if self.expires_at <= now {
            return Err(Error::InvalidArgument);
        }
        // A delayed site delivery can still contain a valid STS session long
        // after the original Logout Token and browser state have expired.
        let retention =
            rustfs_config::CONSOLE_OIDC_SESSION_DURATION_MAX_SECS as i64 + crate::federation::CONSOLE_AUTH_STATE_TTL_SECS as i64;
        Ok(SRConsoleLogout {
            target,
            subject,
            id: scope.selector("jti", &self.jti),
            issued_at: self.issued_at,
            expires_at: self.expires_at.unix_timestamp().max(now.unix_timestamp() + retention),
        })
    }
}

impl IamSys<ObjectStore> {
    pub async fn set_console_session(
        &self,
        credentials: &Credentials,
        authorization: &FederatedAuthorization,
        console: &ConsoleSession,
    ) -> Result<OffsetDateTime> {
        self.publish_console_session(credentials, console.grant(authorization)?)
            .await?
            .ok_or(Error::IAMActionNotAllowed)
    }

    /// Apply an authenticated site's STS grant using the receiver's verified
    /// token claims. A delivery superseded by logout is already settled.
    pub async fn set_replicated_temp_user(&self, credentials: &Credentials, policy: Option<&str>) -> Result<()> {
        let claims = credentials.claims.as_ref().ok_or(Error::InvalidArgument)?;
        let Some(value) = claims.get(CONSOLE_CLAIM) else {
            self.set_temp_user(&credentials.access_key, credentials, policy).await?;
            return Ok(());
        };
        if !super::is_verified_federated_session(claims, &credentials.parent_user) {
            return Err(Error::IAMActionNotAllowed);
        }
        let grant: ConsoleGrant = serde_json::from_value(value.clone())?;
        if !valid_selector(&grant.subject) || grant.sid.as_deref().is_some_and(|sid| !valid_selector(sid)) {
            return Err(Error::InvalidArgument);
        }
        self.publish_console_session(credentials, grant).await?;
        Ok(())
    }

    async fn publish_console_session(&self, credentials: &Credentials, grant: ConsoleGrant) -> Result<Option<OffsetDateTime>> {
        let mut session = Session {
            target: grant.subject.clone(),
            subject: grant.subject,
            access_key: credentials.access_key.clone(),
            issued_at: grant.issued_at,
            expires_at: credentials.expiration.ok_or(Error::InvalidArgument)?.unix_timestamp(),
        };
        // Always acquire selector locks in lexical order, before shard object
        // locks. Register before publishing even a previously seen access key.
        let mut targets = vec![session.subject.clone()];
        targets.extend(grant.sid);
        targets.sort_unstable();
        targets.dedup();
        let mut guards = Vec::with_capacity(targets.len());
        for target in targets {
            guards.push(self.store.api.lock_console_selector(&target).await?);
            session.target = target;
            let registered = self
                .store
                .api
                .edit_console_index(&session.target[..2], |index: &mut Index| Ok(index.register(&session)))
                .await?;
            if !registered {
                return Ok(None);
            }
        }
        if guards.iter().any(|guard| guard.is_lock_lost()) {
            return Err(Error::IAMActionNotAllowed);
        }
        let updated_at = self.set_temp_user(&credentials.access_key, credentials, None).await?;
        if guards.iter().any(|guard| guard.is_lock_lost()) {
            self.delete_temp_account(&credentials.access_key, true).await?;
            return Err(Error::IAMActionNotAllowed);
        }
        Ok(Some(updated_at))
    }

    /// Apply a cutoff from a verified IdP event or an authenticated replication
    /// peer. Replays retry incomplete deletions without forwarding the event.
    pub async fn revoke_console_sessions(&self, logout: &SRConsoleLogout) -> Result<()> {
        if !valid_selector(&logout.target)
            || !valid_selector(&logout.id)
            || logout.subject.as_deref().is_some_and(|sub| !valid_selector(sub))
            || logout.issued_at <= 0
            || logout.expires_at <= logout.issued_at
        {
            return Err(Error::InvalidArgument);
        }
        if logout.expires_at <= OffsetDateTime::now_utc().unix_timestamp() {
            return Ok(());
        }
        let event = Event {
            target: logout.target.clone(),
            subject: logout.subject.clone(),
            id: logout.id.clone(),
            issued_at: logout.issued_at,
            expires_at: logout.expires_at,
            completed: false,
        };
        let shard = &event.target[..2];
        let keys = {
            let _guard = self.store.api.lock_console_selector(&event.target).await?;
            self.store
                .api
                .edit_console_index(shard, |index: &mut Index| Ok(index.begin(&event)))
                .await?
        };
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
    use std::sync::atomic::Ordering;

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

    // TestECStoreEnv initializes the process-wide deployment ID. Serialize its
    // callers with the other IAM store tests while keeping login races inside each test.
    async fn site() -> (tempfile::TempDir, rustfs_test_utils::TestECStoreEnv) {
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
        (dir, env)
    }

    fn authorization() -> FederatedAuthorization {
        FederatedAuthorizationFixture {
            provider_id: "default".into(),
            sub: "alice".into(),
            attributes: HashMap::from([("iss".into(), json!("https://example.test"))]),
            ..Default::default()
        }
        .into_authorization()
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn oidc_console_logout_survives_restart_and_preserves_other_grants() {
        let (_dir, env) = site().await;
        let node = || async { IamSys::new(IamCache::new(ObjectStore::new(env.ecstore.clone())).await.unwrap()) };
        let iam = node().await;
        let auth = authorization();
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
        let logout = |id: &str, sid: Option<&str>, subject: Option<&str>| {
            VerifiedLogout {
                provider_id: "default".into(),
                issuer: "https://example.test".into(),
                client_id: "prod".into(),
                subject: subject.map(String::from),
                sid: sid.map(String::from),
                issued_at: now,
                expires_at: OffsetDateTime::from_unix_timestamp(now + 120).unwrap(),
                jti: id.into(),
            }
            .into_replication_event()
            .unwrap()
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
                iam.revoke_console_sessions(&logout("wrong-user", Some("a"), Some("bob")))
                    .await
                    .unwrap();
                iam.revoke_console_sessions(&logout("unknown", Some("missing"), Some("alice")))
                    .await
                    .unwrap();
                assert_eq!(probe.attempts.load(Ordering::SeqCst), 0);
                iam.revoke_console_sessions(&logout("one", Some("a"), None)).await.unwrap();
                assert!(iam.get_user(&a.access_key).await.is_none());
                assert!(iam.get_user(&b.access_key).await.is_some());
                assert!(iam.set_console_session(&issue(), &auth, &first).await.is_err());
                iam.set_console_session(&recent, &auth, &login("prod", "a", now + 1))
                    .await
                    .unwrap();
                let attempts = probe.attempts.load(Ordering::SeqCst);
                iam.revoke_console_sessions(&logout("one", Some("a"), None)).await.unwrap();
                assert_eq!(probe.attempts.load(Ordering::SeqCst), attempts);
                probe.remaining_failures.store(100, Ordering::SeqCst);
                assert!(
                    iam.revoke_console_sessions(&logout("all", None, Some("alice")))
                        .await
                        .is_err()
                );
                probe.remaining_failures.store(0, Ordering::SeqCst);
                let attempts = probe.attempts.load(Ordering::SeqCst);
                iam.revoke_console_sessions(&logout("all", None, Some("alice")))
                    .await
                    .unwrap();
                assert!(probe.attempts.load(Ordering::SeqCst) > attempts);
                assert!(iam.get_user(&b.access_key).await.is_none());
                for preserved in [legacy, other, recent] {
                    assert!(iam.get_user(&preserved.access_key).await.is_some());
                }
            })
            .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn oidc_console_site_logout_survives_reordered_and_repeated_sts_delivery() {
        let (_local_dir, local) = site().await;
        let (_replica_dir, replica) = site().await;
        let source = IamSys::new(IamCache::new(ObjectStore::new(local.ecstore)).await.unwrap());
        let target = IamSys::new(IamCache::new(ObjectStore::new(replica.ecstore)).await.unwrap());
        let auth = authorization();
        let parent = auth.oidc_virtual_parent().unwrap();
        let secret = crate::root_credentials::token_signing_key().unwrap();
        let now = OffsetDateTime::now_utc();
        let console = ConsoleSession {
            client_id: "console".into(),
            sid: Some("browser".into()),
            issued_at: now.unix_timestamp() - 1,
        };
        let issue = |login: Option<&ConsoleSession>| {
            let mut claims = HashMap::from([
                ("parent".into(), json!(parent)),
                (crate::federation::OIDC_VIRTUAL_PARENT_CLAIM.into(), json!(parent)),
                ("iss".into(), json!("rustfs-oidc")),
                ("oidc_provider".into(), json!(auth.provider_id())),
                ("sub".into(), json!(auth.subject())),
                ("exp".into(), json!(now.unix_timestamp() + 3600)),
            ]);
            if let Some(login) = login {
                login.add_replication_claim(&auth, &mut claims).unwrap();
            }
            let mut cred = get_new_credentials_with_metadata(&claims, &secret).unwrap();
            cred.parent_user = parent.clone();
            cred.claims = Some(crate::sys::get_claims_from_token_with_secret(&cred.session_token, &secret).unwrap());
            cred
        };
        let event = VerifiedLogout {
            provider_id: auth.provider_id().to_owned(),
            issuer: auth.issuer().unwrap().to_owned(),
            client_id: console.client_id.clone(),
            sid: console.sid.clone(),
            subject: Some(auth.subject().to_owned()),
            issued_at: now.unix_timestamp(),
            expires_at: now + time::Duration::minutes(1),
            jti: "event".into(),
        }
        .into_replication_event()
        .unwrap();
        let cred = issue(Some(&console));
        let late = issue(Some(&console));
        let workload = issue(None);
        source.set_console_session(&cred, &auth, &console).await.unwrap();
        source.set_console_session(&late, &auth, &console).await.unwrap();
        target.set_replicated_temp_user(&cred, None).await.unwrap();
        target.set_replicated_temp_user(&cred, None).await.unwrap();
        target.set_replicated_temp_user(&workload, None).await.unwrap();
        assert!(target.check_key(&cred.access_key).await.unwrap().1);
        let probe = IamSys::<ObjectStore>::load_user_notification_probe(0, false, false);
        crate::LOAD_USER_NOTIFICATION_PROBE
            .scope(probe.clone(), async {
                source.revoke_console_sessions(&event).await.unwrap();
                assert!(!source.check_key(&cred.access_key).await.unwrap().1);
                let before = probe.attempts.load(Ordering::SeqCst);
                target.revoke_console_sessions(&event).await.unwrap();
                target.revoke_console_sessions(&event).await.unwrap();
                assert_eq!(probe.attempts.load(Ordering::SeqCst), before + 1);
                assert!(!target.check_key(&cred.access_key).await.unwrap().1);
                for old in [&cred, &late] {
                    target.set_replicated_temp_user(old, None).await.unwrap();
                    assert!(!target.check_key(&old.access_key).await.unwrap().1);
                }
                let new = issue(Some(&ConsoleSession {
                    issued_at: now.unix_timestamp() + 1,
                    ..console
                }));
                target.set_replicated_temp_user(&new, None).await.unwrap();
                assert!(target.check_key(&new.access_key).await.unwrap().1);
                assert!(target.check_key(&workload.access_key).await.unwrap().1);
            })
            .await;
    }
}
