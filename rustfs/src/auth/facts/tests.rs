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

//! `auth::facts` against the legacy condition values.
//!
//! Every request in [`cases`] runs through the legacy derivation kept in
//! `auth::legacy_condition_oracle` and through [`build_conditions`]. The two
//! must agree key for key, value for value, and both must reproduce
//! `legacy_conditions.tsv`, which the legacy derivation wrote before
//! `auth::facts` existed. Run with `RUSTFS_AUTHZ_FACTS_BLESS=1` to rewrite it
//! from the legacy derivation.

use super::{
    AuthzFacts, AuthzPrincipal, AuthzTarget, SECRET_HEADERS, base_conditions, build_args, build_conditions,
    forward_secret_headers, list_query_pairs, merge_list_query_conditions,
};
use crate::auth::legacy_condition_oracle as oracle;
use crate::runtime_sources::current_action_credentials;
use http::{HeaderMap, HeaderName, HeaderValue};
use rustfs_credentials::{Credentials, IAM_POLICY_CLAIM_NAME_SA};
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_trusted_proxies::{ClientInfo, ValidationMode};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use time::format_description::well_known::Rfc3339;
use time::{Duration, OffsetDateTime};

type Conditions = HashMap<String, Vec<String>>;

const GOLDEN: &str = include_str!("legacy_conditions.tsv");
const GOLDEN_PATH: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/src/auth/facts/legacy_conditions.tsv");
const BLESS_ENV: &str = "RUSTFS_AUTHZ_FACTS_BLESS";

const SIGV4_AUTHORIZATION: &str = "AWS4-HMAC-SHA256 Credential=facts-user/20261009/us-east-1/s3/aws4_request, \
     SignedHeaders=host;x-amz-content-sha256;x-amz-date, \
     Signature=f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff00010203040506070809fafbfcfdfeff";
const SESSION_TOKEN: &str = "facts-header-session-token-value";
const CUSTOMER_KEY: &str = "ZmFjdHMtY3VzdG9tZXIta2V5LXZhbHVlLTMyYnl0ZXM=";

#[derive(Clone, Copy, Debug)]
enum Who {
    Anonymous,
    User,
    Sts,
    ExpiredSts,
    ServiceAccount,
    Federated,
    GroupMember,
    ClaimShadowsHeaders,
}

fn claims(pairs: &[(&str, Value)]) -> Option<HashMap<String, Value>> {
    Some(
        pairs
            .iter()
            .map(|(name, value)| ((*name).to_owned(), value.clone()))
            .collect(),
    )
}

fn credentials(who: Who) -> Credentials {
    let now = OffsetDateTime::now_utc();
    let session = |access_key: &str, expiration: OffsetDateTime| Credentials {
        access_key: access_key.to_owned(),
        secret_key: format!("{access_key}-secret"),
        session_token: format!("{access_key}-session-token"),
        expiration: Some(expiration),
        status: "on".to_owned(),
        parent_user: "facts-sts-parent".to_owned(),
        claims: claims(&[
            ("parent", json!("facts-sts-parent")),
            ("sub", json!("facts-sts-subject")),
            ("exp", json!(4_102_444_800_u64)),
        ]),
        ..Credentials::default()
    };
    let user = |access_key: &str| Credentials {
        access_key: access_key.to_owned(),
        secret_key: format!("{access_key}-secret"),
        status: "on".to_owned(),
        ..Credentials::default()
    };
    match who {
        Who::Anonymous => Credentials::default(),
        Who::User => user("facts-user"),
        Who::Sts => session("facts-sts", now + Duration::hours(1)),
        Who::ExpiredSts => session("facts-expired-sts", now - Duration::hours(1)),
        Who::ServiceAccount => Credentials {
            parent_user: "facts-svc-parent".to_owned(),
            session_token: "facts-svc-session-token".to_owned(),
            claims: claims(&[
                (IAM_POLICY_CLAIM_NAME_SA, json!("inherited-policy")),
                ("parent", json!("facts-svc-parent")),
            ]),
            ..user("facts-svc")
        },
        Who::Federated => Credentials {
            parent_user: "facts-fed-parent".to_owned(),
            session_token: "facts-fed-session-token".to_owned(),
            expiration: Some(now + Duration::hours(1)),
            groups: Some(vec!["fed-credential-group".to_owned()]),
            claims: claims(&[
                ("ldapUsername", json!("Facts-Ldap-User")),
                ("Email", json!("dev@example.test")),
                ("groups", json!(["fed-g1", "fed-g2"])),
                ("Roles", json!("fed-r1, fed-r2")),
                ("aud", json!(7)),
            ]),
            ..user("facts-fed")
        },
        Who::GroupMember => Credentials {
            groups: Some(vec!["cred-g1".to_owned(), "cred-g2".to_owned()]),
            ..user("facts-member")
        },
        Who::ClaimShadowsHeaders => Credentials {
            claims: claims(&[
                ("authorization", json!("claim-authorization")),
                ("x-amz-grant-read", json!("claim-grant-read")),
            ]),
            ..user("facts-claims")
        },
    }
}

/// One request: what the legacy derivation and `AuthzFacts` are both given.
#[derive(Clone)]
struct Case {
    name: &'static str,
    who: Who,
    headers: Vec<(&'static str, Vec<u8>)>,
    query: Option<&'static str>,
    peer: Option<&'static str>,
    trusted: Option<(&'static str, Option<&'static str>)>,
    version_id: Option<&'static str>,
    region: Option<&'static str>,
    action: Action,
}

impl Case {
    fn new(name: &'static str, who: Who) -> Self {
        Self {
            name,
            who,
            headers: Vec::new(),
            query: None,
            peer: None,
            trusted: None,
            version_id: None,
            region: None,
            action: Action::S3Action(S3Action::GetObjectAction),
        }
    }

    fn header(self, name: &'static str, value: &str) -> Self {
        self.raw_header(name, value.as_bytes())
    }

    fn raw_header(mut self, name: &'static str, value: &[u8]) -> Self {
        self.headers.push((name, value.to_vec()));
        self
    }

    fn sigv4(self) -> Self {
        self.header("Authorization", SIGV4_AUTHORIZATION)
            .header("X-Amz-Date", "20261009T101500Z")
            .header("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
    }

    fn query(mut self, query: &'static str) -> Self {
        self.query = Some(query);
        self
    }

    fn peer(mut self, peer: &'static str) -> Self {
        self.peer = Some(peer);
        self
    }

    fn trusted(mut self, client_ip: &'static str, forwarded_proto: Option<&'static str>) -> Self {
        self.trusted = Some((client_ip, forwarded_proto));
        self
    }

    fn version(mut self, version_id: &'static str) -> Self {
        self.version_id = Some(version_id);
        self
    }

    fn region(mut self, region: &'static str) -> Self {
        self.region = Some(region);
        self
    }

    fn action(mut self, action: S3Action) -> Self {
        self.action = Action::S3Action(action);
        self
    }

    fn header_map(&self) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in &self.headers {
            headers.append(
                HeaderName::from_bytes(name.as_bytes()).expect("test header name"),
                HeaderValue::from_bytes(value).expect("test header value"),
            );
        }
        headers
    }

    fn remote_addr(&self) -> Option<SocketAddr> {
        self.peer.map(|peer| peer.parse().expect("test peer address"))
    }

    fn client_info(&self) -> Option<ClientInfo> {
        self.trusted.map(|(client_ip, forwarded_proto)| {
            ClientInfo::from_trusted_proxy(
                client_ip.parse().expect("test client address"),
                None,
                forwarded_proto.map(str::to_owned),
                "10.9.9.9".parse().expect("test proxy address"),
                1,
                ValidationMode::Lenient,
                Vec::new(),
            )
        })
    }

    fn target(&self) -> AuthzTarget<'_> {
        AuthzTarget {
            action: self.action,
            bucket: "facts-bucket",
            object: "facts/object.txt",
            version_id: self.version_id,
            location_constraint: self.region,
        }
    }

    fn facts(&self, now: OffsetDateTime) -> AuthzFacts {
        AuthzFacts::from_request_parts(
            &self.header_map(),
            self.query,
            self.remote_addr(),
            self.client_info().as_ref(),
            self.target(),
            now,
        )
    }

    /// The legacy derivation, including the listing merge `storage/access.rs` applied after it.
    fn legacy(&self, credentials: &Credentials) -> Conditions {
        let mut conditions = oracle::get_condition_values_with_query_and_client_info(
            &self.header_map(),
            credentials,
            self.version_id,
            self.region.map(|region| region.parse().expect("test region")),
            self.remote_addr(),
            self.query,
            self.client_info().as_ref(),
        );
        if oracle::merge_list_bucket_query_conditions(self.action, self.query, &mut conditions).is_err() {
            return rejected_listing();
        }
        conditions
    }

    /// What the legacy edge now derives: the facts, plus the secret headers it still forwards.
    fn current(&self, credentials: &Credentials, now: OffsetDateTime) -> Conditions {
        let root = root_access_key();
        let principal = AuthzPrincipal::new(credentials, &root);
        let facts = self.facts(now);
        // The authorization edge rejects a repeated listing key before it
        // builds any condition.
        if facts.duplicate_list_query_key().is_some() {
            return rejected_listing();
        }
        let mut conditions = build_conditions(&principal, &facts);
        forward_secret_headers(&self.header_map(), &mut conditions);
        conditions
    }
}

/// The cases that build condition values, leaving out rejected listings.
fn condition_cases() -> usize {
    run_cases()
        .iter()
        .filter(|(_, legacy, _)| *legacy != rejected_listing())
        .count()
}

/// The stand-in for a listing request rejected for a repeated query key.
fn rejected_listing() -> Conditions {
    Conditions::from([("<rejected: duplicate listing query>".to_owned(), Vec::new())])
}

/// The root access key the legacy derivation compared against.
fn root_access_key() -> String {
    current_action_credentials().map(|root| root.access_key).unwrap_or_default()
}

/// The time the legacy derivation read, recovered from its `CurrentTime`, after
/// checking that it was read during the call and agrees with `EpochTime`.
fn legacy_now(case: &str, legacy: &Conditions, before: OffsetDateTime, after: OffsetDateTime) -> OffsetDateTime {
    let current_time = &legacy["CurrentTime"];
    assert_eq!(current_time.len(), 1, "{case}: CurrentTime");
    let now = OffsetDateTime::parse(&current_time[0], &Rfc3339).expect("legacy CurrentTime is RFC 3339");
    assert!(before <= now && now <= after, "{case}: CurrentTime {now} outside [{before}, {after}]");
    assert_eq!(legacy["EpochTime"], vec![now.unix_timestamp().to_string()], "{case}: EpochTime");
    now
}

/// Every case's legacy and current condition values, the current ones derived
/// at the instant the legacy derivation read.
fn run_cases() -> Vec<(Case, Conditions, Conditions)> {
    cases()
        .into_iter()
        .map(|case| {
            let credentials = credentials(case.who);
            let before = OffsetDateTime::now_utc();
            let mut legacy = case.legacy(&credentials);
            // The historical oracle supplied empty identity strings for anonymous requests.
            // The corrected policy contract omits these keys entirely.
            if matches!(case.who, Who::Anonymous) {
                legacy.remove("userid");
                legacy.remove("username");
            }
            let after = OffsetDateTime::now_utc();
            // A rejected listing read no clock.
            let now = if legacy == rejected_listing() {
                before
            } else {
                legacy_now(case.name, &legacy, before, after)
            };
            // The historical oracle copied client-supplied `x-amz-signature-age` instead of
            // deriving `s3:signatureAge` server-side from verified presigned `X-Amz-Date`.
            legacy.remove("signatureAge");
            if !credentials.access_key.is_empty()
                && let Some(age) = super::presigned_signature_age_millis(&case.header_map(), case.query, now)
            {
                legacy.insert("signatureAge".to_owned(), vec![age.to_string()]);
            }
            let current = case.current(&credentials, now);
            (case, legacy, current)
        })
        .collect()
}

fn cases() -> Vec<Case> {
    use S3Action::{ListBucketAction, ListBucketMultipartUploadsAction, ListBucketVersionsAction};
    use Who::{Anonymous, ClaimShadowsHeaders, ExpiredSts, Federated, GroupMember, ServiceAccount, Sts, User};
    vec![
        // How the request authenticated: `s3:authType` and `s3:signatureversion`.
        Case::new("anonymous_bare", Anonymous),
        Case::new("anonymous_with_peer_agent_referer", Anonymous)
            .peer("192.0.2.10:50000")
            .header("User-Agent", "aws-cli/2.17 md/facts")
            .header("Referer", "https://example.test/page"),
        Case::new("sigv4_header", User).sigv4().peer("192.0.2.11:50001"),
        Case::new("sigv2_header", User).header("Authorization", "AWS facts-user:ZmFjdHMtdjItc2lnbmF0dXJl"),
        Case::new("sigv4_presigned_query", User).query(
            "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=facts-user%2F20261009%2Fus-east-1%2Fs3%2Faws4_request\
             &X-Amz-Date=20261009T101500Z&X-Amz-Expires=300&X-Amz-SignedHeaders=host\
             &X-Amz-Signature=a0a1a2a3a4a5a6a7a8a9aaabacadaeaf",
        ),
        Case::new("sigv4_presigned_query_with_session_token", Sts).query(
            "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=facts-sts%2F20261009%2Fus-east-1%2Fs3%2Faws4_request\
             &X-Amz-Date=20261009T101500Z&X-Amz-Expires=300&X-Amz-SignedHeaders=host\
             &X-Amz-Security-Token=facts-presigned-session-token&X-Amz-Signature=b0b1b2b3b4b5b6b7b8b9babbbcbdbebf",
        ),
        Case::new("sigv2_presigned_query", User)
            .query("AWSAccessKeyId=facts-user&Expires=1791504000&Signature=ZmFjdHMtdjItcXVlcnk%3D"),
        Case::new("sigv4_credential_in_header", User).header("X-Amz-Credential", "facts-user/20261009/us-east-1/s3/aws4_request"),
        Case::new("empty_credential_query_is_anonymous", Anonymous).query("X-Amz-Credential=&prefix=ignored"),
        Case::new("streaming_signed", User)
            .header("Authorization", SIGV4_AUTHORIZATION)
            .header("X-Amz-Content-Sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"),
        Case::new("streaming_signed_trailer", User)
            .header("Authorization", SIGV4_AUTHORIZATION)
            .header("X-Amz-Content-Sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"),
        Case::new("streaming_unsigned_trailer_without_signature", Anonymous)
            .header("X-Amz-Content-Sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER"),
        Case::new("jwt_bearer", User).header("Authorization", "Bearer facts.jwt.bearer-token"),
        Case::new("post_policy_form", Anonymous).header("Content-Type", "multipart/form-data; boundary=facts"),
        Case::new("sigv4_with_form_content_type", User)
            .sigv4()
            .header("Content-Type", "multipart/form-data; boundary=facts"),
        Case::new("sts_action_header", Anonymous).header("Action", "AssumeRoleWithWebIdentity"),
        Case::new("sigv4a_header", User)
            .header(
                "Authorization",
                "AWS4-ECDSA-P256-SHA256 Credential=facts-user/20261009/s3/aws4_request, SignedHeaders=host;x-amz-date;x-amz-region-set, Signature=30440220",
            )
            .header("X-Amz-Date", "20261009T101500Z")
            .header("X-Amz-Region-Set", "*"),
        Case::new("sigv4a_presigned_query", User).query(
            "X-Amz-Algorithm=AWS4-ECDSA-P256-SHA256&X-Amz-Credential=facts-user%2F20261009%2Fs3%2Faws4_request\
             &X-Amz-Date=20261009T101500Z&X-Amz-Expires=300&X-Amz-Region-Set=%2A&X-Amz-SignedHeaders=host\
             &X-Amz-Signature=30440220",
        ),
        Case::new("unknown_authorization_scheme", User)
            .header("Authorization", "AWS4-UNKNOWN-SCHEME Credential=facts-user/20261009/s3/aws4_request"),
        // Who is asking: `aws:userid`, `aws:username`, `aws:principaltype` and claims.
        Case::new("sts_principal_with_token_header", Sts)
            .sigv4()
            .header("X-Amz-Security-Token", SESSION_TOKEN),
        Case::new("expired_sts_principal", ExpiredSts).sigv4(),
        Case::new("service_account_principal", ServiceAccount).sigv4(),
        Case::new("federated_claims", Federated).sigv4(),
        Case::new("credential_groups", GroupMember).sigv4(),
        Case::new("claims_shadow_secret_and_grant_headers", ClaimShadowsHeaders)
            .sigv4()
            .header("X-Amz-Grant-Read", "id=header-grantee"),
        Case::new("anonymous_with_session_token_header", Anonymous).header("X-Amz-Security-Token", SESSION_TOKEN),
        // Where the request came from: `aws:SourceIp` and `aws:SecureTransport`.
        Case::new("trusted_proxy_https", User)
            .sigv4()
            .peer("10.0.0.2:443")
            .trusted("203.0.113.9", Some("https")),
        Case::new("trusted_proxy_http", User)
            .sigv4()
            .peer("10.0.0.2:80")
            .trusted("203.0.113.10", Some("http")),
        Case::new("trusted_proxy_upper_case_https", User)
            .peer("10.0.0.2:443")
            .trusted("203.0.113.11", Some("HTTPS")),
        Case::new("trusted_proxy_without_scheme", User).trusted("203.0.113.12", None),
        Case::new("spoofed_forwarding_headers", User)
            .sigv4()
            .peer("192.0.2.20:51000")
            .header("X-Forwarded-For", "198.51.100.1, 198.51.100.2")
            .header("X-Real-IP", "198.51.100.3")
            .header("Forwarded", "for=198.51.100.4;proto=https")
            .header("X-Forwarded-Proto", "https"),
        Case::new("ipv6_peer", Anonymous).peer("[2001:db8::7]:8443"),
        Case::new("trusted_proxy_ipv6_client", User)
            .peer("10.0.0.3:443")
            .trusted("2001:db8::9", Some("https")),
        // What is asked about: `s3:versionid` and `s3:LocationConstraint`.
        Case::new("version_and_region", User)
            .sigv4()
            .version("3HL4kqtJlcpXroDTDmJ+rmSpXd3dIbrHY")
            .region("eu-west-3"),
        Case::new("empty_version_id", Anonymous).version(""),
        Case::new("region_only", Anonymous).region("us-east-1"),
        // Request headers: reserved names, `s3:x-amz-*` keys and multi-value headers.
        Case::new("spoofed_identity_headers", User)
            .sigv4()
            .header("userid", "admin")
            .header("username", "admin")
            .header("principaltype", "Account")
            .header("signatureversion", "AWS2")
            .header("authtype", "REST-HEADER")
            .header("versionid", "spoofed-version")
            .header("groups", "admins")
            .header("roles", "consoleAdmin")
            .header("sub", "someone-else")
            .header("sourceip", "198.51.100.9")
            .header("securetransport", "true")
            .header("currenttime", "2000-01-01T00:00:00Z")
            .header("locationconstraint", "spoofed-region"),
        Case::new("object_lock_headers_and_aliases", User)
            .sigv4()
            .header("X-Amz-Object-Lock-Mode", "GOVERNANCE")
            .header("X-Amz-Object-Lock-Legal-Hold", "ON")
            .header("X-Amz-Object-Lock-Retain-Until-Date", "2030-01-01T00:00:00Z")
            .header("object-lock-mode", "COMPLIANCE")
            .header("object-lock-legal-hold", "OFF"),
        Case::new("duplicate_object_lock_and_grant_headers", User)
            .sigv4()
            .header("X-Amz-Object-Lock-Mode", "GOVERNANCE")
            .header("x-amz-object-lock-mode", "COMPLIANCE")
            .header("X-Amz-Grant-Read", "id=reader-one")
            .header("x-amz-grant-read", "id=reader-two")
            .header("X-Amz-Grant-Full-Control", "id=owner")
            .header("X-Amz-Grant-Write", "id=writer")
            .header("X-Amz-Grant-Read-Acp", "id=acl-reader")
            .header("X-Amz-Grant-Write-Acp", "id=acl-writer"),
        Case::new("signature_age_header", User)
            .sigv4()
            .header("X-Amz-Signature-Age", "300")
            .header("x-amz-signature-age", "900"),
        Case::new("condition_key_amz_headers", User)
            .sigv4()
            .header("X-Amz-Copy-Source", "/source-bucket/source%20key?versionId=v1")
            .header("X-Amz-Server-Side-Encryption", "aws:kms")
            .header("X-Amz-Server-Side-Encryption-Customer-Algorithm", "AES256")
            .header("X-Amz-Acl", "bucket-owner-full-control")
            .header("X-Amz-Metadata-Directive", "REPLACE")
            .header("X-Amz-Storage-Class", "STANDARD_IA"),
        Case::new("duplicate_meta_headers_fold_case", User)
            .sigv4()
            .header("X-Amz-Meta-Color", "red")
            .header("x-amz-meta-color", "blue")
            .header("X-AMZ-META-SIZE", "3"),
        Case::new("tagging_header_is_not_a_key", User)
            .sigv4()
            .header("X-Amz-Tagging", "team=storage&tier=hot"),
        Case::new("customer_key_headers", User)
            .sigv4()
            .header("X-Amz-Server-Side-Encryption-Customer-Algorithm", "AES256")
            .header("X-Amz-Server-Side-Encryption-Customer-Key", CUSTOMER_KEY)
            .header("X-Amz-Server-Side-Encryption-Customer-Key-Md5", "ZmFjdHMtbWQ1LXZhbHVlLQ==")
            .header("X-Amz-Copy-Source-Server-Side-Encryption-Customer-Key", CUSTOMER_KEY),
        Case::new("empty_and_non_utf8_header_values", Anonymous)
            .header("User-Agent", "")
            .raw_header("Referer", b"https://example.test/\xff")
            .raw_header("X-Amz-Meta-Binary", b"\xfe\xff"),
        Case::new("duplicate_user_agent", Anonymous)
            .header("User-Agent", "first-agent")
            .header("user-agent", "second-agent"),
        // Listing queries: `s3:prefix`, `s3:delimiter` and `s3:max-keys`.
        Case::new("list_bucket_query", User)
            .sigv4()
            .action(ListBucketAction)
            .query("prefix=photos%2F2024%2F&delimiter=%2F&max-keys=10&encoding-type=url"),
        Case::new("list_versions_repeated_and_case_variant_keys", User)
            .sigv4()
            .action(ListBucketVersionsAction)
            .query("prefix=a&prefix=b+c&Prefix=ignored&delimiter=&MAX-KEYS=5"),
        Case::new("list_uploads_presigned_with_session_token", Sts)
            .action(ListBucketMultipartUploadsAction)
            .query(
                "uploads=&prefix=incoming%2F&X-Amz-Algorithm=AWS4-HMAC-SHA256\
                 &X-Amz-Credential=facts-sts%2F20261009%2Fus-east-1%2Fs3%2Faws4_request\
                 &X-Amz-Security-Token=facts-presigned-session-token&X-Amz-Signature=c0c1c2c3c4c5c6c7c8c9cacbcccdcecf",
            ),
        Case::new("non_list_action_ignores_list_query", User)
            .sigv4()
            .query("prefix=secret%2F&delimiter=%2F&max-keys=1"),
        Case::new("list_bucket_without_query", Anonymous).action(ListBucketAction),
    ]
}

/// One line per key, keys sorted, values as JSON; the clock keys are replaced by
/// placeholders after [`legacy_now`] checked them.
fn render(case: &str, conditions: &Conditions) -> String {
    let sorted: BTreeMap<&String, &Vec<String>> = conditions.iter().collect();
    let mut out = format!("== {case}\n");
    for (key, values) in sorted {
        let rendered = match key.as_str() {
            "CurrentTime" => "[\"<current-time>\"]".to_owned(),
            "EpochTime" => "[\"<epoch-time>\"]".to_owned(),
            "signatureAge" => "[\"<signature-age>\"]".to_owned(),
            _ => serde_json::to_string(values).expect("condition values serialize"),
        };
        out.push_str(&format!("{key}\t{rendered}\n"));
    }
    out
}

fn render_all(runs: &[(Case, Conditions, Conditions)], pick: impl Fn(&(Case, Conditions, Conditions)) -> &Conditions) -> String {
    runs.iter().map(|run| render(run.0.name, pick(run))).collect()
}

/// Asserts that `key` agrees with the legacy derivation for every case, and that
/// the case table has it present in `min_present` cases and absent in `min_absent`.
fn assert_key_matches_legacy(key: &str, min_present: usize, min_absent: usize) {
    let (mut present, mut absent) = (0, 0);
    for (case, legacy, current) in run_cases() {
        assert_eq!(current.get(key), legacy.get(key), "{}: condition key {key}", case.name);
        if legacy == rejected_listing() {
            continue;
        }
        if legacy.contains_key(key) {
            present += 1;
        } else {
            absent += 1;
        }
    }
    assert!(present >= min_present, "{key}: present in {present} cases, need {min_present}");
    assert!(absent >= min_absent, "{key}: absent in {absent} cases, need {min_absent}");
}

/// Asserts that every legacy value `key` takes in the case table is in `expected`
/// and every value in `expected` is taken, so the comparison above saw them all.
fn assert_legacy_values_seen(key: &str, expected: &[&str]) {
    let mut seen: Vec<String> = run_cases()
        .into_iter()
        .filter_map(|(_, legacy, _)| legacy.get(key).cloned())
        .flatten()
        .collect();
    seen.sort();
    seen.dedup();
    let mut expected: Vec<String> = expected.iter().map(|value| (*value).to_owned()).collect();
    expected.sort();
    assert_eq!(seen, expected, "{key}: values the case table exercises");
}

#[test]
fn case_table_covers_forty_requests_with_unique_names() {
    let cases = cases();
    assert!(cases.len() >= 40, "{} cases", cases.len());
    let mut names: Vec<&str> = cases.iter().map(|case| case.name).collect();
    names.sort_unstable();
    names.dedup();
    assert_eq!(names.len(), cases.len(), "case names must be unique");
}

#[test]
fn legacy_oracle_reproduces_the_committed_golden() {
    let rendered = render_all(&run_cases(), |run| &run.1);
    if std::env::var_os(BLESS_ENV).is_some() {
        std::fs::write(GOLDEN_PATH, &rendered).expect("write the golden file");
    }
    assert_eq!(rendered, GOLDEN, "the legacy oracle no longer produces {GOLDEN_PATH}");
}

#[test]
fn facts_reproduce_the_committed_golden() {
    assert_eq!(render_all(&run_cases(), |run| &run.2), GOLDEN);
}

#[test]
fn every_condition_value_matches_legacy() {
    for (case, legacy, current) in run_cases() {
        assert_eq!(current, legacy, "{}", case.name);
    }
}

#[test]
fn facts_alone_leave_out_exactly_the_secret_headers() {
    let mut left_out = 0;
    for (case, legacy, _) in run_cases() {
        if legacy == rejected_listing() {
            continue;
        }
        let credentials = credentials(case.who);
        let now = OffsetDateTime::parse(&legacy["CurrentTime"][0], &Rfc3339).expect("legacy CurrentTime");
        let root = root_access_key();
        let facts_only = build_conditions(&AuthzPrincipal::new(&credentials, &root), &case.facts(now));
        // The legacy value of a secret header's key came from the header unless a
        // claim of the same name took the key first; only the former is left out.
        let headers = case.header_map();
        let mut expected = legacy.clone();
        for name in SECRET_HEADERS {
            let sent: Vec<String> = headers
                .get_all(name)
                .iter()
                .map(|value| value.to_str().unwrap_or("").to_owned())
                .collect();
            if !sent.is_empty() && legacy.get(name) == Some(&sent) {
                expected.remove(name);
                left_out += 1;
            }
        }
        assert_eq!(facts_only, expected, "{}", case.name);
    }
    assert!(left_out >= SECRET_HEADERS.len(), "only {left_out} secret headers were left out");
}

#[test]
fn current_time_matches_legacy() {
    assert_key_matches_legacy("CurrentTime", condition_cases(), 0);
}

#[test]
fn epoch_time_matches_legacy() {
    assert_key_matches_legacy("EpochTime", condition_cases(), 0);
}

#[test]
fn secure_transport_matches_legacy() {
    assert_key_matches_legacy("SecureTransport", condition_cases(), 0);
    assert_legacy_values_seen("SecureTransport", &["false", "true"]);
}

#[test]
fn source_ip_matches_legacy() {
    assert_key_matches_legacy("SourceIp", condition_cases(), 0);
    assert_legacy_values_seen(
        "SourceIp",
        &[
            "",
            "192.0.2.10",
            "192.0.2.11",
            "192.0.2.20",
            "2001:db8::7",
            "2001:db8::9",
            "203.0.113.9",
            "203.0.113.10",
            "203.0.113.11",
            "203.0.113.12",
        ],
    );
}

#[test]
fn user_agent_matches_legacy() {
    assert_key_matches_legacy("UserAgent", 3, 1);
}

#[test]
fn referer_matches_legacy() {
    assert_key_matches_legacy("Referer", 2, 1);
}

#[test]
fn userid_matches_legacy() {
    assert_key_matches_legacy("userid", 1, 1);
}

#[test]
fn username_matches_legacy() {
    assert_key_matches_legacy("username", 1, 1);
}

#[test]
fn principal_type_matches_legacy() {
    assert_key_matches_legacy("principaltype", condition_cases(), 0);
    assert_legacy_values_seen("principaltype", &["Anonymous", "AssumedRole", "User"]);
}

#[test]
fn version_id_matches_legacy() {
    assert_key_matches_legacy("versionid", 1, 1);
}

#[test]
fn signature_version_matches_legacy() {
    assert_key_matches_legacy("signatureversion", 3, 1);
    assert_legacy_values_seen("signatureversion", &["AWS2", "AWS4-ECDSA-P256-SHA256", "AWS4-HMAC-SHA256"]);
}

#[test]
fn auth_type_matches_legacy() {
    assert_key_matches_legacy("authType", 6, 1);
    assert_legacy_values_seen("authType", &["Anonymous", "JWT", "POST", "REST-HEADER", "REST-QUERY-STRING", "STS"]);
}

#[test]
fn location_constraint_matches_legacy() {
    assert_key_matches_legacy("LocationConstraint", 2, 1);
}

#[test]
fn signature_age_matches_legacy() {
    assert_key_matches_legacy("signatureAge", 2, 1);
}

#[test]
fn object_lock_keys_match_legacy() {
    for key in ["object-lock-mode", "object-lock-legal-hold", "object-lock-retain-until-date"] {
        assert_key_matches_legacy(key, 1, 1);
    }
}

#[test]
fn grant_keys_match_legacy() {
    for key in [
        "x-amz-grant-full-control",
        "x-amz-grant-read",
        "x-amz-grant-write",
        "x-amz-grant-read-acp",
        "x-amz-grant-write-acp",
    ] {
        assert_key_matches_legacy(key, 1, 1);
    }
}

#[test]
fn list_keys_match_legacy() {
    for key in ["prefix", "delimiter", "max-keys"] {
        assert_key_matches_legacy(key, 1, 1);
    }
}

#[test]
fn amz_header_keys_match_legacy() {
    for key in [
        "x-amz-copy-source",
        "x-amz-server-side-encryption",
        "x-amz-server-side-encryption-customer-algorithm",
        "x-amz-content-sha256",
        "x-amz-acl",
        "x-amz-metadata-directive",
        "x-amz-storage-class",
        "x-amz-meta-color",
        "x-amz-date",
    ] {
        assert_key_matches_legacy(key, 1, 1);
    }
}

#[test]
fn claim_keys_match_legacy() {
    for key in ["groups", "roles", "email", "sub", "parent", "sa-policy"] {
        assert_key_matches_legacy(key, 1, 1);
    }
}

#[test]
fn secret_header_keys_match_legacy_through_forwarding() {
    for key in SECRET_HEADERS {
        assert_key_matches_legacy(key, 1, 1);
    }
}

// Negative cases: what must never happen.

fn request_with_every_secret() -> Case {
    Case::new("every_secret", Who::Sts)
        .header("Authorization", SIGV4_AUTHORIZATION)
        .header("X-Amz-Security-Token", SESSION_TOKEN)
        .header("X-Amz-Server-Side-Encryption-Customer-Key", CUSTOMER_KEY)
        .header("X-Amz-Copy-Source-Server-Side-Encryption-Customer-Key", CUSTOMER_KEY)
        .header("User-Agent", "facts-agent-value")
        .action(S3Action::ListBucketAction)
        .query(
            "prefix=facts-prefix-value&X-Amz-Security-Token=facts-query-session-token\
             &X-Amz-Signature=d0d1d2d3d4d5d6d7d8d9dadbdcdddedf&X-Amz-Credential=facts-sts%2F20261009",
        )
}

#[test]
fn facts_debug_prints_no_header_or_query_value() {
    let facts = request_with_every_secret().facts(OffsetDateTime::now_utc());
    let debug = format!("{facts:?}");
    for secret in [
        SIGV4_AUTHORIZATION,
        "f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff",
        SESSION_TOKEN,
        CUSTOMER_KEY,
        "facts-query-session-token",
        "d0d1d2d3d4d5d6d7d8d9dadbdcdddedf",
        "facts-agent-value",
        "facts-prefix-value",
    ] {
        assert!(!debug.contains(secret), "Debug printed {secret}: {debug}");
    }
    assert!(debug.contains("user-agent"), "Debug names the headers it holds: {debug}");
    assert!(debug.contains("\"prefix\""), "Debug names the query keys it holds: {debug}");
}

#[test]
fn facts_never_hold_secret_headers_or_query_credentials() {
    let facts = request_with_every_secret().facts(OffsetDateTime::now_utc());
    for name in SECRET_HEADERS {
        assert!(!facts.headers.contains_key(name), "{name} reached the facts");
    }
    assert_eq!(facts.list_query, vec![("prefix".to_owned(), "facts-prefix-value".to_owned())]);
}

#[test]
fn facts_conditions_carry_no_secret_value() {
    let case = request_with_every_secret();
    let credentials = credentials(case.who);
    let conditions = build_conditions(&AuthzPrincipal::new(&credentials, ""), &case.facts(OffsetDateTime::now_utc()));
    let values: Vec<&String> = conditions.values().flatten().collect();
    for secret in [SIGV4_AUTHORIZATION, SESSION_TOKEN, CUSTOMER_KEY, "facts-query-session-token"] {
        assert!(!values.iter().any(|value| value.contains(secret)), "{secret} reached a condition value");
    }
}

#[test]
fn unknown_client_address_is_the_empty_string_not_an_absent_key() {
    // The legacy derivation always emits `SourceIp`; an IP condition fails to parse
    // the empty string rather than finding no value. Kept as it was.
    let conditions = build_conditions(
        &AuthzPrincipal::new(&Credentials::default(), ""),
        &Case::new("peerless", Who::Anonymous).facts(OffsetDateTime::now_utc()),
    );
    assert_eq!(conditions.get("SourceIp"), Some(&vec![String::new()]));
}

#[tokio::test]
async fn bucket_key_enabled_header_condition_uses_canonical_boolean_spelling() {
    use rustfs_policy::policy::Policy;

    let now = OffsetDateTime::now_utc();
    let credentials = credentials(Who::User);
    let root = root_access_key();
    let deny = Policy::parse_config(
        br#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::facts-bucket/*"]},
            {"Effect":"Deny","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::facts-bucket/*"],"Condition":{"StringEquals":{"s3:x-amz-server-side-encryption-bucket-key-enabled":"true"}}}
        ]}"#,
    )
    .expect("Deny policy parses");
    for (raw, canonical) in [("TRUE", "true"), ("True", "true"), ("false", "false"), ("FALSE", "false")] {
        let facts = Case::new("bucket_key", Who::User)
            .header("x-amz-server-side-encryption-bucket-key-enabled", raw)
            .facts(now);
        let principal = AuthzPrincipal::new(&credentials, &root);
        let conditions = build_conditions(&principal, &facts);
        assert_eq!(
            conditions.get("x-amz-server-side-encryption-bucket-key-enabled"),
            Some(&vec![canonical.to_owned()]),
            "{raw}"
        );
        let denied = !deny.is_allowed(&build_args(&principal, &facts, &conditions)).await;
        assert_eq!(
            denied,
            canonical == "true",
            "{raw}: a Deny on bucket-key-enabled true must follow the canonical boolean value"
        );
    }
}

#[tokio::test]
async fn kms_key_id_header_condition_uses_storage_canonical_key_id() {
    use rustfs_policy::policy::Policy;

    let now = OffsetDateTime::now_utc();
    let credentials = credentials(Who::User);
    let root = root_access_key();
    let deny = Policy::parse_config(
        br#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::facts-bucket/*"]},
            {"Effect":"Deny","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::facts-bucket/*"],"Condition":{"StringEquals":{"s3:x-amz-server-side-encryption-aws-kms-key-id":"key-1"}}}
        ]}"#,
    )
    .expect("Deny policy parses");
    for (raw, canonical) in [
        ("arn:aws:kms:key-1", "key-1"),
        ("key-1", "key-1"),
        (
            "arn:aws:kms:eu-north-1:111122223333:key/key-1",
            "arn:aws:kms:eu-north-1:111122223333:key/key-1",
        ),
    ] {
        let facts = Case::new("kms_key", Who::User)
            .header("x-amz-server-side-encryption-aws-kms-key-id", raw)
            .facts(now);
        let principal = AuthzPrincipal::new(&credentials, &root);
        let conditions = build_conditions(&principal, &facts);
        assert_eq!(
            conditions.get("x-amz-server-side-encryption-aws-kms-key-id"),
            Some(&vec![canonical.to_owned()]),
            "{raw}"
        );
        let denied = !deny.is_allowed(&build_args(&principal, &facts, &conditions)).await;
        assert_eq!(
            denied,
            canonical == "key-1",
            "{raw}: the KMS key-id condition must evaluate the key id storage authorizes and records"
        );
    }
}

#[tokio::test]
async fn null_source_ip_deny_matches_missing_and_untrusted_client_addresses() {
    use rustfs_policy::policy::Policy;

    let deny_missing = Policy::parse_config(
        br#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::facts-bucket/*"]},
            {"Effect":"Deny","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::facts-bucket/*"],"Condition":{"Null":{"aws:SourceIp":"true"}}}
        ]}"#,
    )
    .expect("Null true policy parses");
    let deny_present = Policy::parse_config(
        br#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::facts-bucket/*"]},
            {"Effect":"Deny","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::facts-bucket/*"],"Condition":{"Null":{"aws:SourceIp":"false"}}}
        ]}"#,
    )
    .expect("Null false policy parses");
    let credentials = credentials(Who::User);
    let root = root_access_key();
    let now = OffsetDateTime::now_utc();

    for case in [
        Case::new("peerless", Who::User),
        Case::new("untrusted_forwarded", Who::User).header("X-Forwarded-For", "203.0.113.9"),
    ] {
        let facts = case.facts(now);
        let principal = AuthzPrincipal::new(&credentials, &root);
        let conditions = build_conditions(&principal, &facts);
        assert!(
            !deny_missing.is_allowed(&build_args(&principal, &facts, &conditions)).await,
            "{}: Null aws:SourceIp true must deny requests without a verified source address",
            case.name
        );
        assert!(
            deny_present.is_allowed(&build_args(&principal, &facts, &conditions)).await,
            "{}: a missing source address must not match Null aws:SourceIp false",
            case.name
        );
    }

    let with_peer = Case::new("peer", Who::User).peer("203.0.113.7:443");
    let facts = with_peer.facts(now);
    let principal = AuthzPrincipal::new(&credentials, &root);
    let conditions = build_conditions(&principal, &facts);
    assert!(
        deny_missing.is_allowed(&build_args(&principal, &facts, &conditions)).await,
        "a verified source address must not match Null aws:SourceIp true"
    );
    assert!(
        !deny_present.is_allowed(&build_args(&principal, &facts, &conditions)).await,
        "a verified source address must match Null aws:SourceIp false"
    );
}

#[test]
fn plaintext_and_unattested_transports_are_not_secure() {
    for case in [
        Case::new("no_client_info", Who::User).peer("192.0.2.30:80"),
        Case::new("spoofed_scheme_header", Who::User)
            .peer("192.0.2.31:80")
            .header("X-Forwarded-Proto", "https")
            .header("Forwarded", "proto=https"),
        Case::new("trusted_http", Who::User).trusted("203.0.113.30", Some("http")),
        Case::new("trusted_unknown_scheme", Who::User).trusted("203.0.113.31", None),
    ] {
        let conditions =
            build_conditions(&AuthzPrincipal::new(&credentials(case.who), ""), &case.facts(OffsetDateTime::now_utc()));
        assert_eq!(conditions["SecureTransport"], vec!["false".to_owned()], "{}", case.name);
    }
}

#[test]
fn forwarding_headers_never_set_the_source_ip() {
    let case = Case::new("spoofed", Who::User)
        .peer("192.0.2.32:443")
        .header("X-Forwarded-For", "198.51.100.40")
        .header("X-Real-IP", "198.51.100.41")
        .header("Forwarded", "for=198.51.100.42");
    let conditions = build_conditions(&AuthzPrincipal::new(&credentials(case.who), ""), &case.facts(OffsetDateTime::now_utc()));
    assert_eq!(conditions["SourceIp"], vec!["192.0.2.32".to_owned()]);
}

#[test]
fn absent_request_facts_leave_their_keys_absent() {
    let conditions = build_conditions(
        &AuthzPrincipal::new(&credentials(Who::User), ""),
        &Case::new("bare", Who::User)
            .header("Authorization", "AWS4-UNKNOWN-SCHEME Credential=unknown")
            .facts(OffsetDateTime::now_utc()),
    );
    for key in [
        "UserAgent",
        "Referer",
        "versionid",
        "signatureversion",
        "authType",
        "LocationConstraint",
        "signatureAge",
        "groups",
        "roles",
        "prefix",
    ] {
        assert!(!conditions.contains_key(key), "{key} was invented: {:?}", conditions.get(key));
    }
}

#[test]
fn listing_keys_ignore_other_actions_and_other_spellings() {
    let pairs = list_query_pairs(Some("Prefix=a&PREFIX=b&max_keys=1&delimiter%20=x&prefix=kept"));
    assert_eq!(pairs, vec![("prefix".to_owned(), "kept".to_owned())]);
    assert!(list_query_pairs(Some("partNumber=1&uploadId=abc")).is_empty());
    assert_eq!(
        list_query_pairs(Some("%70refix=encoded-key")),
        vec![("prefix".to_owned(), "encoded-key".to_owned())]
    );
    let now = OffsetDateTime::from_unix_timestamp(1_700_000_010).expect("valid timestamp");
    assert_eq!(
        super::presigned_signature_age_millis(&HeaderMap::new(), Some("partNumber=1&uploadId=abc"), now),
        None
    );
    assert_eq!(
        super::presigned_signature_age_millis(
            &HeaderMap::new(),
            Some("X%2DAmz%2DSignature=deadbeef&X-Amz-Date=20231114T221320Z"),
            now
        ),
        Some(10_000)
    );
    let mut conditions = HashMap::new();
    merge_list_query_conditions(Action::S3Action(S3Action::GetObjectAction), &pairs, &mut conditions);
    merge_list_query_conditions(Action::None, &pairs, &mut conditions);
    assert!(conditions.is_empty(), "{conditions:?}");
}

#[test]
fn root_account_needs_the_matching_root_key() {
    let root = credentials(Who::User);
    let conditions = |root_access_key: &str| {
        build_conditions(
            &AuthzPrincipal::new(&root, root_access_key),
            &Case::new("root", Who::User).facts(OffsetDateTime::now_utc()),
        )
    };
    assert_eq!(conditions("facts-user")["principaltype"], vec!["Account".to_owned()]);
    for other in ["", "facts-user-other", "facts-use", "FACTS-USER"] {
        assert_eq!(conditions(other)["principaltype"], vec!["User".to_owned()], "root key {other:?}");
    }
}

#[test]
fn conditions_depend_on_the_given_instant_only() {
    let case = Case::new("clock", Who::User).sigv4();
    let credentials = credentials(case.who);
    let principal = AuthzPrincipal::new(&credentials, "");
    let instant = OffsetDateTime::from_unix_timestamp(1_791_504_000).expect("instant");
    let facts = case.facts(instant);
    let first = build_conditions(&principal, &facts);
    assert_eq!(first, build_conditions(&principal, &facts));
    assert_eq!(first["CurrentTime"], vec!["2026-10-09T00:00:00Z".to_owned()]);
    assert_eq!(first["EpochTime"], vec!["1791504000".to_owned()]);
}

#[test]
fn internal_base_conditions_have_no_listing_keys() {
    let case = Case::new("internal_listing", Who::User)
        .action(S3Action::ListBucketAction)
        .query("prefix=a&delimiter=%2F&max-keys=2");
    let credentials = credentials(case.who);
    let principal = AuthzPrincipal::new(&credentials, "");
    let facts = case.facts(OffsetDateTime::now_utc());
    let base = base_conditions(&principal, &facts);
    for key in ["prefix", "delimiter", "max-keys"] {
        assert!(!base.contains_key(key), "{key}");
    }
    assert_eq!(build_conditions(&principal, &facts)["prefix"], vec!["a".to_owned()]);
}

#[test]
fn build_args_asks_about_the_target_as_the_principal() {
    let case = Case::new("args", Who::Federated).sigv4().version("v1");
    let credentials = credentials(case.who);
    let principal = AuthzPrincipal::new(&credentials, "").with_owner(true);
    let facts = case.facts(OffsetDateTime::now_utc());
    let conditions = build_conditions(&principal, &facts);
    let args = build_args(&principal, &facts, &conditions);
    assert_eq!(args.account, "facts-fed");
    assert_eq!(args.groups, &Some(vec!["fed-credential-group".to_owned()]));
    assert_eq!(args.action, Action::S3Action(S3Action::GetObjectAction));
    assert_eq!(args.bucket, "facts-bucket");
    assert_eq!(args.object, "facts/object.txt");
    assert!(args.is_owner);
    assert!(!args.deny_only);
    assert_eq!(args.claims, credentials.claims.as_ref().expect("federated claims"));
    assert!(std::ptr::eq(args.conditions, &conditions));

    let anonymous = Credentials::default();
    let principal = AuthzPrincipal::new(&anonymous, "");
    let args = build_args(&principal, &facts, &conditions);
    assert!(args.claims.is_empty());
    assert!(!args.is_owner, "ownership is never assumed");
    assert_eq!(args.account, "");
}

#[test]
fn multi_factor_auth_condition_is_true_only_for_verified_rustfs_sessions() {
    let now = OffsetDateTime::now_utc();
    let facts = Case::new("mfa", Who::Anonymous).facts(now);
    let condition = |credentials: &Credentials| {
        let principal = AuthzPrincipal::new(credentials, "");
        build_conditions(&principal, &facts).get("MultiFactorAuthPresent").cloned()
    };

    let anonymous = Credentials::default();
    assert_eq!(condition(&anonymous), Some(vec!["false".to_owned()]));

    let long_term = credentials(Who::User);
    assert_eq!(condition(&long_term), Some(vec!["false".to_owned()]));

    let verified = Credentials {
        access_key: "mfa-session".to_owned(),
        secret_key: "secret".to_owned(),
        session_token: "token".to_owned(),
        expiration: Some(now + Duration::hours(1)),
        parent_user: "mfa-parent".to_owned(),
        claims: claims(&[
            ("parent", json!("mfa-parent")),
            ("exp", json!(4_102_444_800_u64)),
            ("x-rustfs-mfa-verified", json!(true)),
        ]),
        ..Default::default()
    };
    assert_eq!(condition(&verified), Some(vec!["true".to_owned()]));

    let mfa_minted_service_account = Credentials {
        access_key: "mfa-service-account".to_owned(),
        secret_key: "secret".to_owned(),
        session_token: "token".to_owned(),
        expiration: Some(now + Duration::hours(1)),
        parent_user: "mfa-parent".to_owned(),
        claims: claims(&[
            ("parent", json!("mfa-parent")),
            ("exp", json!(4_102_444_800_u64)),
            ("sa-policy", json!("inherited-policy")),
            ("x-rustfs-mfa-verified", json!(true)),
        ]),
        ..Default::default()
    };
    assert_eq!(
        condition(&mfa_minted_service_account),
        Some(vec!["false".to_owned()]),
        "a static service account minted from an MFA session must never evaluate as MFA"
    );

    let spoofed_claim = Credentials {
        access_key: "long-term-spoof".to_owned(),
        secret_key: "secret".to_owned(),
        claims: claims(&[("x-rustfs-mfa-verified", json!(true))]),
        ..Default::default()
    };
    assert_eq!(
        condition(&spoofed_claim),
        Some(vec!["false".to_owned()]),
        "a bare verified claim on a non-temporary credential must not count"
    );

    let oidc = Credentials {
        access_key: "oidc-session".to_owned(),
        secret_key: "secret".to_owned(),
        session_token: "token".to_owned(),
        expiration: Some(now + Duration::hours(1)),
        parent_user: "oidc-parent".to_owned(),
        claims: claims(&[
            ("iss", json!("rustfs-oidc")),
            ("oidc_provider", json!("provider")),
            ("sub", json!("subject")),
            ("parent", json!("oidc-parent")),
            ("exp", json!(4_102_444_800_u64)),
            ("x-rustfs-mfa-verified", json!(true)),
        ]),
        ..Default::default()
    };
    assert_eq!(condition(&oidc), Some(vec!["false".to_owned()]));

    let keystone = Credentials {
        access_key: "keystone:user".to_owned(),
        parent_user: "keystone:user".to_owned(),
        expiration: Some(now + Duration::hours(1)),
        claims: claims(&[
            ("auth_source", json!("keystone")),
            ("parent", json!("keystone:user")),
            ("exp", json!(4_102_444_800_u64)),
            ("x-rustfs-mfa-verified", json!(true)),
        ]),
        ..Default::default()
    };
    assert_eq!(condition(&keystone), Some(vec!["false".to_owned()]));

    let spoofed_headers = Case::new("mfa-header-spoof", Who::User)
        .header("MultiFactorAuthPresent", "true")
        .header("x-rustfs-mfa-verified", "true")
        .facts(now);
    let long_term = credentials(Who::User);
    let principal = AuthzPrincipal::new(&long_term, "");
    assert_eq!(
        build_conditions(&principal, &spoofed_headers)
            .get("MultiFactorAuthPresent")
            .cloned(),
        Some(vec!["false".to_owned()]),
        "caller-supplied MFA headers must never satisfy the condition"
    );
}

#[test]
fn keystone_session_presence_preserves_legacy_username_without_retaining_a_token() {
    for (had_session, expired, expected) in [
        (false, false, "keystone:user-id"),
        (true, false, "legacy-parent"),
        (true, true, "keystone:user-id"),
        (false, true, "keystone:user-id"),
    ] {
        let mut credentials = Credentials {
            access_key: "keystone:user-id".into(),
            parent_user: "legacy-parent".into(),
            expiration: Some(
                OffsetDateTime::now_utc()
                    + if expired {
                        time::Duration::hours(-1)
                    } else {
                        time::Duration::hours(1)
                    },
            ),
            ..Default::default()
        };
        let principal = AuthzPrincipal::with_session_presence(&credentials, "", Some(had_session));
        assert_eq!(principal.username, expected);
        credentials.session_token = if had_session { "original-session" } else { "" }.into();
        assert_eq!(AuthzPrincipal::new(&credentials, "").username, expected);
    }
}

#[test]
fn signature_age_ignores_client_header_and_derives_from_presigned_date() {
    let now = time::macros::datetime!(2026-08-27 00:10:00.250 UTC);
    let user = credentials(Who::User);
    let user_principal = AuthzPrincipal::new(&user, "");
    let anon = Credentials::default();
    let anon_principal = AuthzPrincipal::new(&anon, "");

    // Spoofed x-amz-signature-age header is ignored for anonymous and header-signed requests.
    for (who, principal) in [(Who::Anonymous, &anon_principal), (Who::User, &user_principal)] {
        let case = Case::new("spoofed_age", who)
            .sigv4()
            .header("x-amz-signature-age", "0")
            .header("signatureage", "0");
        let conditions = build_conditions(principal, &case.facts(now));
        assert!(!conditions.contains_key("signatureAge"), "{who:?} must not set signatureAge from header");
        assert!(!conditions.contains_key("x-amz-signature-age"));
    }

    // Verified presigned SigV4 URL computes age from X-Amz-Date and ignores spoofed headers.
    let presigned = "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=20260827T000000Z&X-Amz-Expires=3600&X-Amz-Signature=00";
    let presigned_case = Case::new("presigned_with_spoofed_header", Who::User)
        .query(presigned)
        .header("x-amz-signature-age", "0")
        .header("x-amz-date", "20260827T001000Z")
        .header("Authorization", SIGV4_AUTHORIZATION);
    let conditions = build_conditions(&user_principal, &presigned_case.facts(now));
    assert_eq!(conditions.get("signatureAge"), Some(&vec!["600250".to_owned()]));
    assert!(!conditions.contains_key("x-amz-signature-age"));

    // Slightly-in-future X-Amz-Date (within clock skew) clamps to 0 ms.
    let future_case = Case::new("presigned_future_skew", Who::User).query("X-Amz-Date=20260827T001500Z&X-Amz-Signature=00");
    let future_conditions = build_conditions(&user_principal, &future_case.facts(now));
    assert_eq!(future_conditions.get("signatureAge"), Some(&vec!["0".to_owned()]));

    // Anonymous requests never get signatureAge even if presigned query parameters are sent.
    let anon_presigned = Case::new("anon_presigned", Who::Anonymous).query(presigned);
    let anon_conditions = build_conditions(&anon_principal, &anon_presigned.facts(now));
    assert!(!anon_conditions.contains_key("signatureAge"));
}

#[test]
fn presigned_signature_age_rejects_non_presigned_sigv2_and_malformed_queries() {
    let now = time::macros::datetime!(2026-08-27 00:10:00.250 UTC);
    let empty = HeaderMap::new();
    let presigned = "X-Amz-Date=20260827T000000Z&X-Amz-Signature=00";
    assert_eq!(super::presigned_signature_age_millis(&empty, Some(presigned), now), Some(600_250));

    // Non-SigV2 Authorization headers do not suppress presigned age.
    let mut non_sigv2 = HeaderMap::new();
    for value in [
        "AWS4-HMAC-SHA256 test:signature",
        "AWS test-without-colon",
        "Bearer token:part",
    ] {
        non_sigv2.insert("authorization", HeaderValue::from_static(value));
        assert_eq!(super::presigned_signature_age_millis(&non_sigv2, Some(presigned), now), Some(600_250));
    }
    non_sigv2.append("authorization", HeaderValue::from_static("AWS test:signature"));
    assert_eq!(
        super::presigned_signature_age_millis(&non_sigv2, Some(presigned), now),
        Some(600_250),
        "duplicate Authorization headers are not treated as SigV2"
    );

    // Single SigV2 Authorization header leaves signatureAge absent.
    let mut sigv2_header = HeaderMap::new();
    sigv2_header.insert("authorization", HeaderValue::from_static("AWS key:sig"));
    assert_eq!(super::presigned_signature_age_millis(&sigv2_header, Some(presigned), now), None);

    // Non-presigned, SigV2 query, wrong-case, duplicate, or malformed dates yield None.
    for (name, query) in [
        ("empty", ""),
        ("date without signature", "X-Amz-Date=20260827T000000Z"),
        ("lowercase signature", "X-Amz-Date=20260827T000000Z&x-amz-signature=00"),
        ("lowercase date", "x-amz-date=20260827T000000Z&X-Amz-Signature=00"),
        (
            "duplicate date",
            "X-Amz-Date=20260827T000000Z&X-Amz-Date=20260827T001000Z&X-Amz-Signature=00",
        ),
        ("malformed date", "X-Amz-Date=2026-08-27T00:00:00Z&X-Amz-Signature=00"),
        (
            "SigV2 presigned",
            "AWSAccessKeyId=test&Expires=1&Signature=00&X-Amz-Date=20260827T000000Z&X-Amz-Signature=00",
        ),
    ] {
        assert_eq!(super::presigned_signature_age_millis(&empty, Some(query), now), None, "{name}");
    }
}

#[tokio::test]
async fn signature_age_policy_denies_old_presigned_url_and_allows_fresh_one() {
    use rustfs_policy::policy::Policy;

    let policy: Policy = serde_json::from_str(
        r#"{
            "Version": "2012-10-17",
            "Statement": [
                {"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::facts-bucket/*"]},
                {
                    "Effect": "Deny",
                    "Action": ["s3:GetObject"],
                    "Resource": ["arn:aws:s3:::facts-bucket/*"],
                    "Condition": {"NumericGreaterThan": {"s3:signatureAge": 60000}}
                }
            ]
        }"#,
    )
    .expect("signatureAge policy");

    let now = time::macros::datetime!(2026-08-27 00:10:00 UTC);
    let user = credentials(Who::User);
    let principal = AuthzPrincipal::new(&user, "");

    // 10-minute-old presigned URL is denied even with a spoofed x-amz-signature-age: 0 header.
    let old_case = Case::new("old_presigned", Who::User)
        .query("X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=20260827T000000Z&X-Amz-Expires=3600&X-Amz-Signature=00")
        .header("x-amz-signature-age", "0");
    let old_facts = old_case.facts(now);
    let old_conditions = build_conditions(&principal, &old_facts);
    assert!(
        !policy.is_allowed(&build_args(&principal, &old_facts, &old_conditions)).await,
        "10-minute-old presigned URL must be denied when s3:signatureAge > 60000"
    );

    // 30-second-old presigned URL is allowed.
    let fresh_case = Case::new("fresh_presigned", Who::User)
        .query("X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=20260827T000930Z&X-Amz-Expires=3600&X-Amz-Signature=00");
    let fresh_facts = fresh_case.facts(now);
    let fresh_conditions = build_conditions(&principal, &fresh_facts);
    assert!(
        policy
            .is_allowed(&build_args(&principal, &fresh_facts, &fresh_conditions))
            .await,
        "30-second-old presigned URL must be allowed"
    );
}

#[test]
fn unsigned_headers_cannot_relabel_presigned_post_or_anonymous_auth_type_conditions() {
    let now = OffsetDateTime::from_unix_timestamp(1_791_504_000).expect("instant");
    let user = credentials(Who::User);
    let anon = Credentials::default();

    // 1. SigV4 presigned query with unsigned AWSAccessKeyId header remains REST-QUERY-STRING / AWS4-HMAC-SHA256.
    let mut headers = HeaderMap::new();
    headers.insert("awsaccesskeyid", HeaderValue::from_static("x"));
    let sigv4_query = "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=facts-user%2F20261009%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-SignedHeaders=host&X-Amz-Signature=deadbeef";
    let facts = AuthzFacts::from_request_parts_with_method(
        Some(&http::Method::PUT),
        &headers,
        Some(sigv4_query),
        None,
        None,
        AuthzTarget {
            action: Action::S3Action(S3Action::PutObjectAction),
            bucket: "facts-bucket",
            object: "upload.bin",
            version_id: None,
            location_constraint: None,
        },
        now,
    );
    let conditions = build_conditions(&AuthzPrincipal::new(&user, ""), &facts);
    assert_eq!(conditions.get("authType"), Some(&vec!["REST-QUERY-STRING".to_owned()]));
    assert_eq!(conditions.get("signatureversion"), Some(&vec!["AWS4-HMAC-SHA256".to_owned()]));

    // 2. SigV2 presigned query with empty AWSAccessKeyId header or percent-encoded AWSAccessKey%49d stays REST-QUERY-STRING / AWS2.
    let mut empty_ak_headers = HeaderMap::new();
    empty_ak_headers.insert("awsaccesskeyid", HeaderValue::from_static(""));
    for sigv2_query in [
        "AWSAccessKeyId=facts-user&Expires=1791504000&Signature=example",
        "AWSAccessKey%49d=facts-user&Expires=1791504000&Signature=example",
        "AWSAccessKey%49d=facts-user&Expires=1791504000&%53ignature=example",
    ] {
        let facts = AuthzFacts::from_request_parts_with_method(
            Some(&http::Method::GET),
            &empty_ak_headers,
            Some(sigv2_query),
            None,
            None,
            AuthzTarget {
                action: Action::S3Action(S3Action::GetObjectAction),
                bucket: "facts-bucket",
                object: "report.csv",
                version_id: None,
                location_constraint: None,
            },
            now,
        );
        let conditions = build_conditions(&AuthzPrincipal::new(&user, ""), &facts);
        assert_eq!(conditions.get("authType"), Some(&vec!["REST-QUERY-STRING".to_owned()]), "{sigv2_query}");
        assert_eq!(conditions.get("signatureversion"), Some(&vec!["AWS2".to_owned()]), "{sigv2_query}");
    }

    // 3. Signed POST form with AWSAccessKeyId header stays POST with no signatureversion.
    let mut post_headers = HeaderMap::new();
    post_headers.insert("content-type", HeaderValue::from_static("multipart/form-data; boundary=form"));
    post_headers.insert("awsaccesskeyid", HeaderValue::from_static("x"));
    let facts = AuthzFacts::from_request_parts_with_method(
        Some(&http::Method::POST),
        &post_headers,
        None,
        None,
        None,
        AuthzTarget {
            action: Action::S3Action(S3Action::PutObjectAction),
            bucket: "facts-bucket",
            object: "post.bin",
            version_id: None,
            location_constraint: None,
        },
        now,
    );
    let conditions = build_conditions(&AuthzPrincipal::new(&user, ""), &facts);
    assert_eq!(conditions.get("authType"), Some(&vec!["POST".to_owned()]));
    assert!(!conditions.contains_key("signatureversion"));

    // 4. Anonymous request with standalone STREAMING-* header stays Anonymous (never REST-HEADER).
    for value in [
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
        "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
    ] {
        let mut streaming_headers = HeaderMap::new();
        streaming_headers.insert("x-amz-content-sha256", HeaderValue::from_static(value));
        let facts = AuthzFacts::from_request_parts_with_method(
            Some(&http::Method::GET),
            &streaming_headers,
            None,
            None,
            None,
            AuthzTarget {
                action: Action::S3Action(S3Action::GetObjectAction),
                bucket: "facts-bucket",
                object: "secret.csv",
                version_id: None,
                location_constraint: None,
            },
            now,
        );
        let conditions = build_conditions(&AuthzPrincipal::new(&anon, ""), &facts);
        assert_eq!(conditions.get("authType"), Some(&vec!["Anonymous".to_owned()]), "{value}");
        assert!(!conditions.contains_key("signatureversion"), "{value}");
    }

    // 5. Anonymous GET with multipart/form-data or bare Action header stays Anonymous on S3 requests.
    let mut non_post_headers = HeaderMap::new();
    non_post_headers.insert("content-type", HeaderValue::from_static("multipart/form-data; boundary=form"));
    non_post_headers.insert("action", HeaderValue::from_static("AssumeRole"));
    for action in [Action::S3Action(S3Action::GetObjectAction), Action::None] {
        let facts = AuthzFacts::from_request_parts_with_method(
            Some(&http::Method::GET),
            &non_post_headers,
            None,
            None,
            None,
            AuthzTarget {
                action,
                bucket: "facts-bucket",
                object: "secret.csv",
                version_id: None,
                location_constraint: None,
            },
            now,
        )
        .without_s3_header_sts();
        let conditions = build_conditions(&AuthzPrincipal::new(&anon, ""), &facts);
        assert_eq!(conditions.get("authType"), Some(&vec!["Anonymous".to_owned()]), "{action:?}");
        assert!(!conditions.contains_key("signatureversion"), "{action:?}");
    }
}

/// GHSA-49rm-36pf-v8j4: `prefix`, `delimiter`, and `max-keys` (and `s3:`-prefixed spellings)
/// are listing query condition keys and must always be refused from HTTP request headers.
#[test]
fn ghsa_49rm_list_query_condition_keys_refuse_request_headers() {
    use crate::storage_api::auth_test::{
        AuthorizationRequest as _, PostObjectPolicyHeaders, PostObjectRequestMarker, authorization_conditions, request,
        request_authz_facts,
    };

    let empty = HashMap::new();
    for reserved in [
        "prefix",
        "Prefix",
        "PREFIX",
        "delimiter",
        "Delimiter",
        "DELIMITER",
        "max-keys",
        "Max-Keys",
        "MAX-KEYS",
        "s3:prefix",
        "S3:Prefix",
        "S3:PREFIX",
        "s3:delimiter",
        "S3:Delimiter",
        "S3:DELIMITER",
        "s3:max-keys",
        "S3:Max-Keys",
        "S3:MAX-KEYS",
    ] {
        assert!(
            super::is_reserved_condition_key(reserved, &empty),
            "{reserved} must be reserved against request-header injection"
        );
    }
    for allowed in ["x-amz-server-side-encryption", "x-amz-meta-prefix", "x-prefix", "éé"] {
        assert!(
            !super::is_reserved_condition_key(allowed, &empty),
            "{allowed} must not be treated as a reserved listing condition key"
        );
    }

    let assert_no_listing_keys = |conditions: &HashMap<String, Vec<String>>, context: &str| {
        for key in conditions.keys() {
            assert!(
                !["prefix", "delimiter", "max-keys", "s3:prefix", "s3:delimiter", "s3:max-keys",]
                    .iter()
                    .any(|forbidden| key.eq_ignore_ascii_case(forbidden)),
                "{context}: unexpected listing condition key {key:?} in {conditions:?}"
            );
        }
    };

    let now = OffsetDateTime::from_unix_timestamp(1_791_504_000).expect("instant");
    let anon = Credentials::default();
    let user = credentials(Who::User);

    let mut spoofed_headers = HeaderMap::new();
    spoofed_headers.append("prefix", HeaderValue::from_static("public/x"));
    spoofed_headers.append(HeaderName::from_bytes(b"Prefix").expect("header"), HeaderValue::from_static("public/y"));
    spoofed_headers.append("delimiter", HeaderValue::from_static("/"));
    spoofed_headers.append(HeaderName::from_bytes(b"Delimiter").expect("header"), HeaderValue::from_static("|"));
    spoofed_headers.append("max-keys", HeaderValue::from_static("1"));
    spoofed_headers.append(HeaderName::from_bytes(b"Max-Keys").expect("header"), HeaderValue::from_static("2"));
    spoofed_headers.insert("x-amz-server-side-encryption", HeaderValue::from_static("AES256"));
    spoofed_headers.insert("authorization", HeaderValue::from_static(SIGV4_AUTHORIZATION));

    // 1. Non-listing requests (GetObject, HeadObject, GetObjectVersion, PutObject, DeleteObject,
    // ListAllMyBuckets, ListMultipartUploadParts, and Action::None) never populate listing keys
    // from headers or URL query parameters.
    for (label, method, action) in [
        ("GetObject", http::Method::GET, Action::S3Action(S3Action::GetObjectAction)),
        ("HeadObject", http::Method::HEAD, Action::S3Action(S3Action::GetObjectAction)),
        ("GetObjectVersion", http::Method::GET, Action::S3Action(S3Action::GetObjectVersionAction)),
        ("PutObject", http::Method::PUT, Action::S3Action(S3Action::PutObjectAction)),
        ("DeleteObject", http::Method::DELETE, Action::S3Action(S3Action::DeleteObjectAction)),
        ("ListAllMyBuckets", http::Method::GET, Action::S3Action(S3Action::ListAllMyBucketsAction)),
        (
            "ListMultipartUploadParts",
            http::Method::GET,
            Action::S3Action(S3Action::ListMultipartUploadPartsAction),
        ),
        ("Action::None", http::Method::GET, Action::None),
    ] {
        for cred in [&anon, &user] {
            let principal = AuthzPrincipal::new(cred, "");
            let facts = AuthzFacts::from_request_parts_with_method(
                Some(&method),
                &spoofed_headers,
                Some("prefix=public%2Fx&delimiter=%2F&max-keys=1"),
                None,
                None,
                AuthzTarget {
                    action,
                    bucket: "files",
                    object: "private/b.txt",
                    version_id: None,
                    location_constraint: None,
                },
                now,
            );

            let base = base_conditions(&principal, &facts);
            assert_no_listing_keys(&base, &format!("{label} base_conditions"));

            let mut built = build_conditions(&principal, &facts);
            assert_no_listing_keys(&built, &format!("{label} build_conditions"));
            assert_eq!(built.get("x-amz-server-side-encryption"), Some(&vec!["AES256".to_owned()]));

            forward_secret_headers(&spoofed_headers, &mut built);
            assert_no_listing_keys(&built, &format!("{label} forward_secret_headers"));

            let legacy_values = crate::auth::get_condition_values_with_query(
                &spoofed_headers,
                cred,
                None,
                None,
                None,
                Some("prefix=public%2Fx&delimiter=%2F&max-keys=1"),
            );
            assert_no_listing_keys(&legacy_values, &format!("{label} get_condition_values_with_query"));
        }

        let env = request(method)
            .uri("/files/private/b.txt?prefix=public%2Fx&delimiter=%2F&max-keys=1")
            .header("prefix", "public/x")
            .header("Prefix", "public/y")
            .header("delimiter", "/")
            .header("max-keys", "1")
            .build();
        let principal = AuthzPrincipal::new(&anon, "");
        let env_facts = request_authz_facts(
            &env,
            AuthzTarget {
                action,
                bucket: "files",
                object: "private/b.txt",
                version_id: None,
                location_constraint: None,
            },
        );
        let env_conditions = authorization_conditions(&env, &principal, &env_facts).expect("conditions build");
        assert_no_listing_keys(&env_conditions, &format!("{label} authorization_conditions"));
    }

    // Browser PostObject form policy headers must also refuse listing condition keys.
    let mut post_env = request(http::Method::POST)
        .uri("/files?prefix=public%2Fx")
        .header("prefix", "public/x")
        .extension(PostObjectRequestMarker)
        .build();
    post_env.install_post_object_policy_headers(PostObjectPolicyHeaders(spoofed_headers.clone()));
    let post_principal = AuthzPrincipal::new(&anon, "");
    let post_facts = request_authz_facts(
        &post_env,
        AuthzTarget {
            action: Action::S3Action(S3Action::PutObjectAction),
            bucket: "files",
            object: "private/b.txt",
            version_id: None,
            location_constraint: None,
        },
    );
    let post_conditions = authorization_conditions(&post_env, &post_principal, &post_facts).expect("post conditions");
    assert_no_listing_keys(&post_conditions, "PostObject authorization_conditions");

    // 2. Listing requests (ListObjects v1, ListObjectsV2, ListObjectVersions, ListMultipartUploads)
    // still derive `prefix`, `delimiter`, and `max-keys` strictly from the URL query string and
    // never fall back to spoofed HTTP headers when a query parameter is omitted.
    for (label, query_prefix, action) in [
        ("ListObjects", "", S3Action::ListBucketAction),
        ("ListObjectsV2", "list-type=2&", S3Action::ListBucketAction),
        ("ListObjectVersions", "versions=&", S3Action::ListBucketVersionsAction),
        ("ListMultipartUploads", "uploads=&", S3Action::ListBucketMultipartUploadsAction),
    ] {
        let principal = AuthzPrincipal::new(&user, "");

        let without_listing_query = AuthzFacts::from_request_parts_with_method(
            Some(&http::Method::GET),
            &spoofed_headers,
            Some(query_prefix.trim_end_matches('&')),
            None,
            None,
            AuthzTarget {
                action: Action::S3Action(action),
                bucket: "files",
                object: "",
                version_id: None,
                location_constraint: None,
            },
            now,
        );
        assert_no_listing_keys(
            &base_conditions(&principal, &without_listing_query),
            &format!("{label} base_conditions without query"),
        );
        assert_no_listing_keys(
            &build_conditions(&principal, &without_listing_query),
            &format!("{label} build_conditions without query"),
        );

        let query = format!("{query_prefix}prefix=public%2Fdocs%2F&delimiter=%2F&max-keys=25");
        let with_listing_query = AuthzFacts::from_request_parts_with_method(
            Some(&http::Method::GET),
            &spoofed_headers,
            Some(&query),
            None,
            None,
            AuthzTarget {
                action: Action::S3Action(action),
                bucket: "files",
                object: "",
                version_id: None,
                location_constraint: None,
            },
            now,
        );
        assert_no_listing_keys(
            &base_conditions(&principal, &with_listing_query),
            &format!("{label} base_conditions with query"),
        );
        let conditions = build_conditions(&principal, &with_listing_query);
        assert_eq!(conditions.get("prefix"), Some(&vec!["public/docs/".to_owned()]), "{label}");
        assert_eq!(conditions.get("delimiter"), Some(&vec!["/".to_owned()]), "{label}");
        assert_eq!(conditions.get("max-keys"), Some(&vec!["25".to_owned()]), "{label}");
    }
}

/// GHSA-49rm-36pf-v8j4: reproduces the advisory PoC bucket policy and equivalent IAM policies
/// conditioned on `s3:prefix`, `s3:delimiter`, and `s3:max-keys`.
#[tokio::test]
async fn ghsa_49rm_spoofed_listing_headers_cannot_satisfy_policy_conditions() {
    use crate::storage_api::auth_test::{
        BUCKET_POLICY_CONFIG, BucketOperations as _, MakeBucketOptions, ServerContextSlot, authorize_bucket_request,
        authorize_object_request, request,
    };
    use rustfs_policy::policy::{BucketPolicy, BucketPolicyArgs, Policy};
    use rustfs_s3_types::S3ErrorCode;
    use std::sync::Arc;

    let poc_bucket_policy: BucketPolicy = serde_json::from_str(
        r#"{
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Principal": {"AWS": ["*"]},
                    "Action": ["s3:GetObject"],
                    "Resource": ["arn:aws:s3:::files/public/*"]
                },
                {
                    "Effect": "Allow",
                    "Principal": {"AWS": ["*"]},
                    "Action": [
                        "s3:ListBucket",
                        "s3:ListBucketVersions",
                        "s3:ListBucketMultipartUploads",
                        "s3:GetObject",
                        "s3:PutObject",
                        "s3:DeleteObject"
                    ],
                    "Resource": ["arn:aws:s3:::files", "arn:aws:s3:::files/*"],
                    "Condition": {"StringLike": {"s3:prefix": ["public/*"]}}
                },
                {
                    "Effect": "Allow",
                    "Principal": {"AWS": ["*"]},
                    "Action": ["s3:ListBucket", "s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
                    "Resource": ["arn:aws:s3:::files", "arn:aws:s3:::files/*"],
                    "Condition": {"StringEquals": {"s3:delimiter": ["/"]}}
                },
                {
                    "Effect": "Allow",
                    "Principal": {"AWS": ["*"]},
                    "Action": ["s3:ListBucket", "s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
                    "Resource": ["arn:aws:s3:::files", "arn:aws:s3:::files/*"],
                    "Condition": {"NumericLessThanEquals": {"s3:max-keys": 10}}
                }
            ]
        }"#,
    )
    .expect("PoC bucket policy parses");

    let iam_policy = Policy::parse_config(
        br#"{
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": [
                        "s3:ListBucket",
                        "s3:ListBucketVersions",
                        "s3:ListBucketMultipartUploads",
                        "s3:GetObject",
                        "s3:PutObject",
                        "s3:DeleteObject"
                    ],
                    "Resource": ["arn:aws:s3:::files", "arn:aws:s3:::files/*"],
                    "Condition": {"StringLike": {"s3:prefix": ["public/*"]}}
                },
                {
                    "Effect": "Allow",
                    "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
                    "Resource": ["arn:aws:s3:::files/*"],
                    "Condition": {"StringEquals": {"s3:delimiter": ["/"]}}
                },
                {
                    "Effect": "Allow",
                    "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
                    "Resource": ["arn:aws:s3:::files/*"],
                    "Condition": {"NumericEquals": {"s3:max-keys": 1}}
                }
            ]
        }"#,
    )
    .expect("IAM policy parses");

    let now = OffsetDateTime::from_unix_timestamp(1_791_504_000).expect("instant");
    let anon = Credentials::default();
    let user = credentials(Who::User);

    let mut spoofed_headers = HeaderMap::new();
    spoofed_headers.append("prefix", HeaderValue::from_static("public/x"));
    spoofed_headers.append(HeaderName::from_bytes(b"Prefix").expect("header"), HeaderValue::from_static("public/x"));
    spoofed_headers.insert("delimiter", HeaderValue::from_static("/"));
    spoofed_headers.insert("max-keys", HeaderValue::from_static("1"));

    // Public object remains readable without credentials under Statement 1.
    let public_facts = AuthzFacts::from_request_parts(
        &HeaderMap::new(),
        None,
        None,
        None,
        AuthzTarget {
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: "files",
            object: "public/a.txt",
            version_id: None,
            location_constraint: None,
        },
        now,
    );
    let anon_principal = AuthzPrincipal::new(&anon, "");
    let public_conditions = build_conditions(&anon_principal, &public_facts);
    assert!(
        poc_bucket_policy
            .is_allowed(&BucketPolicyArgs {
                account: "",
                groups: &None,
                action: Action::S3Action(S3Action::GetObjectAction),
                bucket: "files",
                object: "public/a.txt",
                conditions: &public_conditions,
                is_owner: false,
            })
            .await
    );

    // Private object requests carrying spoofed `prefix`, `Prefix`, `delimiter`, or `max-keys`
    // headers (and/or query parameters) must be denied across GetObject, HeadObject, PutObject,
    // and DeleteObject for both bucket policies and IAM policies.
    for (method, action) in [
        (http::Method::GET, S3Action::GetObjectAction),
        (http::Method::HEAD, S3Action::GetObjectAction),
        (http::Method::PUT, S3Action::PutObjectAction),
        (http::Method::DELETE, S3Action::DeleteObjectAction),
    ] {
        for cred in [&anon, &user] {
            let principal = AuthzPrincipal::new(cred, "");
            let facts = AuthzFacts::from_request_parts_with_method(
                Some(&method),
                &spoofed_headers,
                Some("prefix=public%2Fx&delimiter=%2F&max-keys=1"),
                None,
                None,
                AuthzTarget {
                    action: Action::S3Action(action),
                    bucket: "files",
                    object: "private/b.txt",
                    version_id: None,
                    location_constraint: None,
                },
                now,
            );
            let mut conditions = build_conditions(&principal, &facts);
            forward_secret_headers(&spoofed_headers, &mut conditions);

            assert!(
                !poc_bucket_policy
                    .is_allowed(&BucketPolicyArgs {
                        account: &cred.access_key,
                        groups: &cred.groups,
                        action: Action::S3Action(action),
                        bucket: "files",
                        object: "private/b.txt",
                        conditions: &conditions,
                        is_owner: false,
                    })
                    .await,
                "bucket policy must deny {method} {action:?} on private/b.txt with spoofed headers"
            );
            assert!(
                !iam_policy.is_allowed(&build_args(&principal, &facts, &conditions)).await,
                "IAM policy must deny {method} {action:?} on private/b.txt with spoofed headers"
            );
        }
    }

    // Listing actions still work when `?prefix=public/...` is in the URL query, and are denied
    // when only a `prefix: public/x` HTTP header is supplied without `?prefix=`.
    for (query_prefix, action) in [
        ("", S3Action::ListBucketAction),
        ("list-type=2&", S3Action::ListBucketAction),
        ("versions=&", S3Action::ListBucketVersionsAction),
        ("uploads=&", S3Action::ListBucketMultipartUploadsAction),
    ] {
        let user_principal = AuthzPrincipal::new(&user, "");

        let allowed_query = format!("{query_prefix}prefix=public%2Fsub%2F");
        let allowed_facts = AuthzFacts::from_request_parts_with_method(
            Some(&http::Method::GET),
            &HeaderMap::new(),
            Some(&allowed_query),
            None,
            None,
            AuthzTarget {
                action: Action::S3Action(action),
                bucket: "files",
                object: "",
                version_id: None,
                location_constraint: None,
            },
            now,
        );
        let allowed_conditions = build_conditions(&user_principal, &allowed_facts);
        assert!(
            poc_bucket_policy
                .is_allowed(&BucketPolicyArgs {
                    account: &user.access_key,
                    groups: &user.groups,
                    action: Action::S3Action(action),
                    bucket: "files",
                    object: "",
                    conditions: &allowed_conditions,
                    is_owner: false,
                })
                .await
        );
        assert!(
            iam_policy
                .is_allowed(&build_args(&user_principal, &allowed_facts, &allowed_conditions))
                .await
        );

        let mut header_only = HeaderMap::new();
        header_only.insert("prefix", HeaderValue::from_static("public/x"));
        let denied_facts = AuthzFacts::from_request_parts_with_method(
            Some(&http::Method::GET),
            &header_only,
            Some(query_prefix.trim_end_matches('&')),
            None,
            None,
            AuthzTarget {
                action: Action::S3Action(action),
                bucket: "files",
                object: "",
                version_id: None,
                location_constraint: None,
            },
            now,
        );
        let denied_conditions = build_conditions(&user_principal, &denied_facts);
        assert!(
            !poc_bucket_policy
                .is_allowed(&BucketPolicyArgs {
                    account: &user.access_key,
                    groups: &user.groups,
                    action: Action::S3Action(action),
                    bucket: "files",
                    object: "",
                    conditions: &denied_conditions,
                    is_owner: false,
                })
                .await,
            "spoofed prefix header without ?prefix= query must not authorize {action:?}"
        );
        assert!(
            !iam_policy
                .is_allowed(&build_args(&user_principal, &denied_facts, &denied_conditions))
                .await,
            "spoofed prefix header without ?prefix= query must not satisfy IAM {action:?}"
        );
    }

    // End-to-end storage authorization check: verify 403 AccessDenied on the PoC bucket policy.
    let context = crate::app::gating_test_env::shared_gating_ambient().await;
    let store = context.object_store();
    let bucket = format!("ghsa-49rm-{}", uuid::Uuid::new_v4().simple());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create PoC bucket");
    let stored_policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Principal": {"AWS": ["*"]},
                "Action": ["s3:GetObject"],
                "Resource": [format!("arn:aws:s3:::{bucket}/public/*")]
            },
            {
                "Effect": "Allow",
                "Principal": {"AWS": ["*"]},
                "Action": ["s3:ListBucket", "s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
                "Resource": [format!("arn:aws:s3:::{bucket}"), format!("arn:aws:s3:::{bucket}/*")],
                "Condition": {"StringLike": {"s3:prefix": ["public/*"]}}
            }
        ]
    });
    store
        .update_bucket_metadata_config(
            &bucket,
            BUCKET_POLICY_CONFIG,
            serde_json::to_vec(&stored_policy).expect("serialize PoC bucket policy"),
        )
        .await
        .expect("store PoC bucket policy");

    let slot = ServerContextSlot::new();
    assert!(slot.install(Arc::clone(&context)));

    let mut public_get = request(http::Method::GET)
        .uri(&format!("/{bucket}/public/a.txt"))
        .req_info()
        .server_context(&slot)
        .build();
    authorize_object_request(
        &mut public_get,
        &bucket,
        "public/a.txt",
        None,
        Action::S3Action(S3Action::GetObjectAction),
    )
    .await
    .expect("public object read succeeds without credentials");

    for (method, action) in [
        (http::Method::GET, S3Action::GetObjectAction),
        (http::Method::HEAD, S3Action::GetObjectAction),
        (http::Method::PUT, S3Action::PutObjectAction),
        (http::Method::DELETE, S3Action::DeleteObjectAction),
    ] {
        let mut spoofed_req = request(method.clone())
            .uri(&format!("/{bucket}/private/b.txt"))
            .header("prefix", "public/x")
            .header("Prefix", "public/y")
            .header("delimiter", "/")
            .header("max-keys", "1")
            .req_info()
            .server_context(&slot)
            .build();
        let err = authorize_object_request(&mut spoofed_req, &bucket, "private/b.txt", None, Action::S3Action(action))
            .await
            .expect_err("spoofed prefix header must be rejected with 403 AccessDenied");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied, "{method} {action:?}");
    }

    let mut allowed_list = request(http::Method::GET)
        .uri(&format!("/{bucket}?list-type=2&prefix=public%2Fx"))
        .req_info()
        .server_context(&slot)
        .build();
    authorize_bucket_request(&mut allowed_list, &bucket, Action::S3Action(S3Action::ListBucketAction))
        .await
        .expect("listing with allowed ?prefix=public/x succeeds");

    let mut spoofed_list = request(http::Method::GET)
        .uri(&format!("/{bucket}?list-type=2"))
        .header("prefix", "public/x")
        .req_info()
        .server_context(&slot)
        .build();
    let list_err = authorize_bucket_request(&mut spoofed_list, &bucket, Action::S3Action(S3Action::ListBucketAction))
        .await
        .expect_err("listing without ?prefix= must deny spoofed prefix header");
    assert_eq!(list_err.code(), &S3ErrorCode::AccessDenied);
}
