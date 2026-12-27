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

//! The request facts policy conditions are derived from, and the one function
//! that derives them (rustfs/backlog#2734 task T1.10).
//!
//! [`AuthzFacts`] holds every request fact a condition key reads, already
//! resolved: the client address, whether the transport was secure, how the
//! request was authenticated, its headers and its listing query. Each edge
//! builds one — the legacy s3s edge from borrowed request parts, the gateway
//! authorizer from its own request context — and both hand it to
//! [`build_conditions`], so a policy cannot be judged differently depending on
//! which edge accepted the request.
//!
//! [`build_conditions`] and [`build_args`] are pure: no I/O, no clock and no
//! process-wide state. What the condition values need from the environment —
//! the time, the root access key, whether a temporary credential has expired —
//! is resolved by the constructors and passed in.
//!
//! The facts hold no secret: the request headers that carry a credential or key
//! material are dropped when the facts are built, no query parameter other than
//! the listing keys is copied, and `Debug` prints names and counts only.

use crate::auth::{
    AuthType, OBJECT_CREATION_OPERATION_CONDITION, constant_time_eq, extract_string_list_claim,
    get_request_auth_type_with_method_and_query, get_request_auth_type_with_query,
};
use crate::runtime_sources::current_ready_iam_handle;
use http::header::{IF_MATCH, IF_NONE_MATCH};
use http::{HeaderMap, HeaderName, Method};
use rustfs_credentials::Credentials;
use rustfs_iam::sys::{OIDC_ISSUER_CLAIM, is_rustfs_oidc_claims};
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_policy::policy::variables::multi_factor_auth_present;
use rustfs_policy::policy::{Args, is_server_derived_condition_key};
use rustfs_trusted_proxies::ClientInfo;
use rustfs_utils::http::{AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER, AMZ_OBJECT_LOCK_MODE_LOWER, AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER};
use serde_json::Value;
use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::sync::LazyLock;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use url::form_urlencoded;

#[cfg(test)]
mod tests;

/// Request headers whose values authenticate the caller or unlock object data.
///
/// [`AuthzFacts`] never holds them. The legacy edge still copies them into the
/// condition values through [`forward_secret_headers`].
const SECRET_HEADERS: [&str; 4] = [
    "authorization",
    "x-amz-security-token",
    "x-amz-server-side-encryption-customer-key",
    "x-amz-copy-source-server-side-encryption-customer-key",
];

/// The query parameters a condition key reads: `s3:prefix`, `s3:delimiter` and
/// `s3:max-keys`, matched case-sensitively.
const LIST_QUERY_KEYS: [&str; 3] = ["prefix", "delimiter", "max-keys"];

const SIGNATURE_AGE_HEADER: &str = "x-amz-signature-age";

const OBJECT_LOCK_HEADERS: [&str; 3] = [
    AMZ_OBJECT_LOCK_MODE_LOWER,
    AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER,
    AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER,
];

/// The `s3:x-amz-grant-*` condition keys keep the header name.
const GRANT_HEADERS: [&str; 5] = [
    "x-amz-grant-full-control",
    "x-amz-grant-read",
    "x-amz-grant-write",
    "x-amz-grant-read-acp",
    "x-amz-grant-write-acp",
];

/// Request tags are matched through `s3:RequestObjectTag/<key>` instead.
const TAGGING_HEADER: &str = "x-amz-tagging";

/// What a request asks to do, as its caller resolved it.
pub(crate) struct AuthzTarget<'a> {
    /// `Action::None` for a caller that only derives condition values.
    pub(crate) action: Action,
    pub(crate) bucket: &'a str,
    pub(crate) object: &'a str,
    pub(crate) version_id: Option<&'a str>,
    /// The `s3:LocationConstraint` value, when the caller supplies one.
    pub(crate) location_constraint: Option<&'a str>,
}

/// The `s3:authType` value: where the request carried its authentication.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AuthTypeCondition {
    Jwt,
    RestHeader,
    RestQueryString,
    Post,
    Sts,
    Anonymous,
}

impl AuthTypeCondition {
    fn as_str(self) -> &'static str {
        match self {
            Self::Jwt => "JWT",
            Self::RestHeader => "REST-HEADER",
            Self::RestQueryString => "REST-QUERY-STRING",
            Self::Post => "POST",
            Self::Sts => "STS",
            Self::Anonymous => "Anonymous",
        }
    }
}

/// The `s3:signatureversion` value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SignatureVersionCondition {
    V2,
    V4,
    V4a,
}

impl SignatureVersionCondition {
    fn as_str(self) -> &'static str {
        match self {
            Self::V2 => "AWS2",
            Self::V4 => "AWS4-HMAC-SHA256",
            Self::V4a => "AWS4-ECDSA-P256-SHA256",
        }
    }
}

/// The `s3:authType` and `s3:signatureversion` values of a request the legacy
/// edge classified; `None` is a key the condition values leave out.
fn scheme_conditions(auth_type: &AuthType) -> (Option<AuthTypeCondition>, Option<SignatureVersionCondition>) {
    use AuthTypeCondition::{Anonymous, Jwt, Post, RestHeader, RestQueryString, Sts};
    use SignatureVersionCondition::{V2, V4, V4a};
    match auth_type {
        AuthType::JWT => (Some(Jwt), None),
        AuthType::SignedV2 => (Some(RestHeader), Some(V2)),
        AuthType::PresignedV2 => (Some(RestQueryString), Some(V2)),
        AuthType::StreamingSigned | AuthType::StreamingSignedTrailer | AuthType::StreamingUnsignedTrailer | AuthType::Signed => {
            (Some(RestHeader), Some(V4))
        }
        AuthType::Presigned => (Some(RestQueryString), Some(V4)),
        AuthType::StreamingSignedV4a
        | AuthType::StreamingSignedTrailerV4a
        | AuthType::StreamingUnsignedTrailerV4a
        | AuthType::SignedV4a => (Some(RestHeader), Some(V4a)),
        AuthType::PresignedV4a => (Some(RestQueryString), Some(V4a)),
        AuthType::PostPolicy => (Some(Post), None),
        AuthType::STS => (Some(Sts), None),
        AuthType::Anonymous => (Some(Anonymous), None),
        AuthType::Unknown => (None, None),
    }
}

/// Authentication placement and signature family of an already authenticated caller.
/// These typed facts carry no signature, credential or operation capability.
#[derive(Clone, Copy, Debug)]
pub(crate) struct CallerAuthentication {
    auth_type: Option<AuthTypeCondition>,
    signature_version: Option<SignatureVersionCondition>,
}

impl CallerAuthentication {
    /// The accepting edge has already authenticated these original request parts.
    /// A permission query captures them before replacing the operation URI.
    pub(crate) fn from_authenticated_request_parts(headers: &HeaderMap, raw_query: Option<&str>) -> Self {
        let (auth_type, signature_version) = scheme_conditions(&get_request_auth_type_with_query(headers, raw_query));
        Self {
            auth_type,
            signature_version,
        }
    }
}

/// Every request fact a policy condition key is derived from.
///
/// No field holds a secret: see the module documentation. There is no
/// `PartialEq`, and `Debug` prints header and query names, never their values.
#[derive(Clone)]
pub(crate) struct AuthzFacts {
    action: Action,
    bucket: String,
    object: String,
    version_id: Option<String>,
    location_constraint: Option<String>,
    source_ip: Option<IpAddr>,
    transport_secure: bool,
    auth_type: Option<AuthTypeCondition>,
    signature_version: Option<SignatureVersionCondition>,
    /// Server-derived age in milliseconds of a verified presigned SigV4 `X-Amz-Date`.
    presigned_signature_age_ms: Option<i64>,
    /// The request headers without [`SECRET_HEADERS`].
    headers: HeaderMap,
    /// The decoded [`LIST_QUERY_KEYS`] pairs, in request order.
    list_query: Vec<(String, String)>,
    now: OffsetDateTime,
}

impl AuthzFacts {
    /// Restore only the caller's authenticated scheme after a permission query replaces
    /// the URI. A later planned placement override does not change the signature family.
    pub(crate) fn with_caller_authentication(mut self, authentication: Option<CallerAuthentication>) -> Self {
        if let Some(authentication) = authentication {
            self.auth_type = authentication.auth_type;
            self.signature_version = authentication.signature_version;
        }
        self
    }
    /// An authenticated permission query may describe the authentication placement of the
    /// intended S3 operation. Identity, source address, transport and signing version stay verified.
    pub(crate) fn with_planned_auth_type(mut self, auth_type: Option<AuthTypeCondition>) -> Self {
        if let Some(auth_type) = auth_type {
            self.auth_type = Some(auth_type);
        }
        self
    }
    /// The facts of a request the legacy edge received, resolved by its rules.
    ///
    /// The client address is the one a trusted proxy attested, else the socket
    /// peer's. The transport is secure only when a trusted proxy reported
    /// `https`. Neither reads a forwarding header itself. The authentication
    /// scheme is classified from the headers and the query.
    pub(crate) fn from_request_parts(
        headers: &HeaderMap,
        raw_query: Option<&str>,
        remote_addr: Option<SocketAddr>,
        client_info: Option<&ClientInfo>,
        target: AuthzTarget<'_>,
        now: OffsetDateTime,
    ) -> Self {
        Self::from_request_parts_with_method(None, headers, raw_query, remote_addr, client_info, target, now)
    }

    /// Same as [`Self::from_request_parts`], with the HTTP method when the caller knows it so
    /// `multipart/form-data` only classifies `POST` form uploads as `POST`.
    pub(crate) fn from_request_parts_with_method(
        method: Option<&Method>,
        headers: &HeaderMap,
        raw_query: Option<&str>,
        remote_addr: Option<SocketAddr>,
        client_info: Option<&ClientInfo>,
        target: AuthzTarget<'_>,
        now: OffsetDateTime,
    ) -> Self {
        let source_ip = client_info
            .map(|info| info.real_ip)
            .or_else(|| remote_addr.map(|addr| addr.ip()));
        let transport_secure = client_info
            .and_then(|info| info.forwarded_proto.as_deref())
            .is_some_and(|proto| proto.eq_ignore_ascii_case("https"));
        let (auth_type, signature_version) =
            scheme_conditions(&get_request_auth_type_with_method_and_query(method, headers, raw_query));
        let presigned_signature_age_ms = presigned_signature_age_millis(headers, raw_query, now);
        let mut headers = headers.clone();
        for name in SECRET_HEADERS {
            headers.remove(name);
        }
        Self {
            action: target.action,
            bucket: target.bucket.to_owned(),
            object: target.object.to_owned(),
            version_id: target.version_id.map(str::to_owned),
            location_constraint: target.location_constraint.map(str::to_owned),
            source_ip,
            transport_secure,
            auth_type,
            signature_version,
            presigned_signature_age_ms,
            headers,
            list_query: list_query_pairs(raw_query),
            now,
        }
    }

    /// An unauthenticated S3 or resource-free storage request carrying a bare `Action` header is
    /// still anonymous, not STS.
    pub(crate) fn without_s3_header_sts(mut self) -> Self {
        if !matches!(self.action, Action::StsAction(_)) && self.auth_type == Some(AuthTypeCondition::Sts) {
            self.auth_type = Some(AuthTypeCondition::Anonymous);
        }
        self
    }

    /// Pins [`AuthzFacts`] to `PostObject` form authentication (`s3:authType = "POST"`, no
    /// header/query `s3:signatureversion`, `s3:signatureAge`, or listing query keys) regardless
    /// of wire `Content-Type`, `Authorization`, `Action`, or URL query parameters.
    pub(crate) fn with_post_object_authentication(mut self) -> Self {
        self.auth_type = Some(AuthTypeCondition::Post);
        self.signature_version = None;
        self.presigned_signature_age_ms = None;
        self.list_query.clear();
        self
    }

    /// A listing key the query names more than once. Policy conditions must
    /// see one value, so such a listing request is rejected.
    pub(crate) fn duplicate_list_query_key(&self) -> Option<&str> {
        if !is_list_action(self.action) {
            return None;
        }
        self.list_query
            .iter()
            .enumerate()
            .find(|(index, (key, _))| self.list_query[..*index].iter().any(|(earlier, _)| earlier == key))
            .map(|(_, (key, _))| key.as_str())
    }

    pub(crate) fn clear_list_query(&mut self) {
        self.list_query.clear();
    }

    pub(crate) fn action(&self) -> Action {
        self.action
    }
}

impl fmt::Debug for AuthzFacts {
    /// Names and counts only: a header or query value can be a credential.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let header_names: Vec<&str> = self.headers.keys().map(HeaderName::as_str).collect();
        let query_keys: Vec<&str> = self.list_query.iter().map(|(key, _)| key.as_str()).collect();
        f.debug_struct("AuthzFacts")
            .field("action", &self.action)
            .field("bucket", &self.bucket)
            .field("object", &self.object)
            .field("has_version_id", &self.version_id.is_some())
            .field("has_location_constraint", &self.location_constraint.is_some())
            .field("source_ip", &self.source_ip)
            .field("transport_secure", &self.transport_secure)
            .field("auth_type", &self.auth_type)
            .field("signature_version", &self.signature_version)
            .field("has_presigned_signature_age", &self.presigned_signature_age_ms.is_some())
            .field("now", &self.now)
            .field("header_count", &self.headers.len())
            .field("header_names", &header_names)
            .field("query_pair_count", &self.list_query.len())
            .field("query_keys", &query_keys)
            .finish()
    }
}

/// Age in milliseconds of a SigV4 presigned URL's signature, for `s3:signatureAge`.
///
/// Amazon S3 defines `s3:signatureAge` for presigned URLs only. Detection mirrors
/// signature verification dispatch rather than the coarse [`AuthType`]: SigV2
/// requests (a `Signature` query parameter or a single `Authorization: AWS key:sig`
/// header) leave the key absent because SigV2 does not sign SigV4 query parameters;
/// otherwise any query containing exact-case `X-Amz-Signature` and a unique
/// exact-case `X-Amz-Date` is dated against `now` (clamped at 0 for slight future
/// skew). Extra request headers can neither re-date nor suppress a presigned URL's
/// age. POST Object forms are authenticated by form fields and drop any derived
/// age in `authorization_conditions_with_internal`.
pub(super) fn presigned_signature_age_millis(headers: &HeaderMap, raw_query: Option<&str>, now: OffsetDateTime) -> Option<i64> {
    let raw_query = raw_query?;
    if !raw_query.contains("X-Amz-Signature") && !raw_query.contains('%') {
        return None;
    }
    let mut is_presigned_v4 = false;
    let mut amz_dates = Vec::new();
    for (name, value) in form_urlencoded::parse(raw_query.as_bytes()) {
        match name.as_ref() {
            "Signature" => return None,
            "X-Amz-Signature" => is_presigned_v4 = true,
            "X-Amz-Date" => amz_dates.push(value),
            _ => {}
        }
    }
    if !is_presigned_v4 {
        return None;
    }

    let mut authorizations = headers.get_all(http::header::AUTHORIZATION).iter();
    if let (Some(authorization), None) = (authorizations.next(), authorizations.next())
        && std::str::from_utf8(authorization.as_bytes())
            .ok()
            .and_then(|value| value.strip_prefix(super::SIGN_V2_ALGORITHM))
            .is_some_and(|value| value.contains(':'))
    {
        return None;
    }

    let [amz_date] = amz_dates.as_slice() else {
        return None;
    };
    let parsed = rustfs_gateway::sig::AmzDate::parse(amz_date).ok()?;
    let signed_at = amz_date_to_offset_date_time(parsed)?;
    let age_millis = (now - signed_at).whole_milliseconds().max(0);
    i64::try_from(age_millis).ok()
}

fn amz_date_to_offset_date_time(date: rustfs_gateway::sig::AmzDate) -> Option<OffsetDateTime> {
    let text = date.as_str();
    let year: i32 = text.get(0..4)?.parse().ok()?;
    let month: u8 = text.get(4..6)?.parse().ok()?;
    let day: u8 = text.get(6..8)?.parse().ok()?;
    let hour: u8 = text.get(9..11)?.parse().ok()?;
    let minute: u8 = text.get(11..13)?.parse().ok()?;
    let second: u8 = text.get(13..15)?.parse().ok()?;
    let month = time::Month::try_from(month).ok()?;
    let calendar_date = time::Date::from_calendar_date(year, month, day).ok()?;
    let (time_of_day, leap_second) = if second == 60 {
        (time::Time::from_hms(hour, minute, 59).ok()?, true)
    } else {
        (time::Time::from_hms(hour, minute, second).ok()?, false)
    };
    let instant = calendar_date.with_time(time_of_day).assume_utc();
    if leap_second {
        instant.checked_add(time::Duration::seconds(1))
    } else {
        Some(instant)
    }
}

/// The decoded listing-key pairs of a raw query string, in request order.
pub(crate) fn list_query_pairs(raw_query: Option<&str>) -> Vec<(String, String)> {
    let Some(raw_query) = raw_query else {
        return Vec::new();
    };
    if !raw_query.contains("prefix")
        && !raw_query.contains("delimiter")
        && !raw_query.contains("max-keys")
        && !raw_query.contains('%')
    {
        return Vec::new();
    }
    form_urlencoded::parse(raw_query.as_bytes())
        .filter(|(key, _)| LIST_QUERY_KEYS.contains(&key.as_ref()))
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect()
}

fn is_list_action(action: Action) -> bool {
    matches!(
        action,
        Action::S3Action(
            S3Action::ListBucketAction | S3Action::ListBucketVersionsAction | S3Action::ListBucketMultipartUploadsAction
        )
    )
}

/// Adds the `s3:prefix`, `s3:delimiter` and `s3:max-keys` values of a listing
/// request; any other action gets none of them.
pub(crate) fn merge_list_query_conditions(
    action: Action,
    list_query: &[(String, String)],
    conditions: &mut HashMap<String, Vec<String>>,
) {
    if !is_list_action(action) {
        return;
    }
    clear_list_query_conditions(conditions);
    for (key, value) in list_query {
        conditions.insert(key.clone(), vec![value.clone()]);
    }
}

/// Only an actual listing query can supply listing conditions.
pub(crate) fn clear_list_query_conditions(conditions: &mut HashMap<String, Vec<String>>) {
    for key in LIST_QUERY_KEYS {
        conditions.remove(key);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PrincipalType {
    Anonymous,
    Account,
    User,
    AssumedRole,
}

impl PrincipalType {
    fn as_str(self) -> &'static str {
        match self {
            Self::Anonymous => "Anonymous",
            Self::Account => "Account",
            Self::User => "User",
            Self::AssumedRole => "AssumedRole",
        }
    }
}

/// Who a request runs as, as condition values and policy arguments see it.
///
/// Borrowed from the authenticated credential, without its secret key or its
/// session token. It has no `Debug`.
pub(crate) struct AuthzPrincipal<'a> {
    account: &'a str,
    username: &'a str,
    principal_type: PrincipalType,
    groups: &'a Option<Vec<String>>,
    live_groups: Option<Vec<String>>,
    claims: Option<&'a HashMap<String, Value>>,
    /// Whether the credential is a short-lived STS session (not a static service account).
    is_temporary_credential: bool,
    is_service_account: bool,
    is_owner: bool,
}

impl<'a> AuthzPrincipal<'a> {
    /// The principal `credentials` names; `Credentials::default()` is the
    /// anonymous one.
    ///
    /// `root_access_key` is the deployment's root access key, empty when it is
    /// not known. A principal acting as that user is the `Account`.
    pub(crate) fn new(credentials: &'a Credentials, root_access_key: &str) -> Self {
        Self::with_session_presence(credentials, root_access_key, None)
    }

    /// Uses the original session presence when the accepting edge erased the token bytes.
    pub(crate) fn with_session_presence(
        credentials: &'a Credentials,
        root_access_key: &str,
        original_session: Option<bool>,
    ) -> Self {
        let is_temp = original_session.map_or_else(|| credentials.is_temp(), |present| present && !credentials.is_expired());
        let is_service_account = credentials.is_service_account();
        let username = if is_temp || is_service_account {
            credentials.parent_user.as_str()
        } else {
            credentials.access_key.as_str()
        };
        let principal_type = if username.is_empty() {
            PrincipalType::Anonymous
        } else if credentials.claims.is_some() {
            PrincipalType::AssumedRole
        } else if constant_time_eq(root_access_key, username) {
            PrincipalType::Account
        } else {
            PrincipalType::User
        };
        Self {
            account: &credentials.access_key,
            username,
            principal_type,
            groups: &credentials.groups,
            live_groups: None,
            claims: credentials.claims.as_ref(),
            is_temporary_credential: is_temp && !is_service_account,
            is_service_account,
            is_owner: false,
        }
    }

    fn effective_user(&self) -> &str {
        if self.username.is_empty() {
            self.account
        } else {
            self.username
        }
    }

    /// An empty result from the serving instance is authoritative.
    pub(crate) fn with_live_groups(mut self, groups_for: impl FnOnce(&str) -> Vec<String>) -> Self {
        self.live_groups = Some(groups_for(self.effective_user()));
        self
    }

    /// Whether the principal owns the deployment (root, or acting for root).
    /// Only [`build_args`] reads it.
    pub(crate) fn with_owner(mut self, is_owner: bool) -> Self {
        self.is_owner = is_owner;
        self
    }

    pub(crate) fn claims(&self) -> Option<&'a HashMap<String, Value>> {
        self.claims
    }
}

static NO_CLAIMS: LazyLock<HashMap<String, Value>> = LazyLock::new(HashMap::new);

/// The condition values of `facts` for `principal`, without the listing keys.
///
/// The internal table-catalog authorization uses this directly; every other
/// caller wants [`build_conditions`].
pub(crate) fn base_conditions(principal: &AuthzPrincipal<'_>, facts: &AuthzFacts) -> HashMap<String, Vec<String>> {
    let headers = &facts.headers;
    let mut args = HashMap::with_capacity(headers.keys_len() + 12);

    args.insert("CurrentTime".to_owned(), vec![facts.now.format(&Rfc3339).unwrap_or_default()]);
    args.insert("EpochTime".to_owned(), vec![facts.now.unix_timestamp().to_string()]);
    args.insert("SecureTransport".to_owned(), vec![facts.transport_secure.to_string()]);
    args.insert(
        "MultiFactorAuthPresent".to_owned(),
        vec![
            (principal.is_temporary_credential
                && !principal.is_service_account
                && principal.claims.is_some_and(multi_factor_auth_present))
            .to_string(),
        ],
    );
    // An unknown client address is the empty string, not an absent key; Null
    // conditions treat that empty value as absent.
    args.insert("SourceIp".to_owned(), vec![facts.source_ip.map(|ip| ip.to_string()).unwrap_or_default()]);

    if let Some(user_agent) = headers.get("user-agent") {
        args.insert("UserAgent".to_owned(), vec![user_agent.to_str().unwrap_or("").to_owned()]);
    }
    if let Some(referer) = headers.get("referer") {
        args.insert("Referer".to_owned(), vec![referer.to_str().unwrap_or("").to_owned()]);
    }

    if !principal.username.is_empty() {
        args.insert("userid".to_owned(), vec![principal.username.to_owned()]);
        args.insert("username".to_owned(), vec![principal.username.to_owned()]);
    }
    args.insert("principaltype".to_owned(), vec![principal.principal_type.as_str().to_owned()]);

    if let Some(version_id) = facts.version_id.as_deref()
        && !version_id.is_empty()
    {
        // Policy conditions must identify the same version the storage layer
        // resolves, whatever spelling the client used.
        args.insert("versionid".to_owned(), vec![super::canonical_policy_version_id(version_id)]);
    }
    if let Some(signature_version) = facts.signature_version {
        args.insert("signatureversion".to_owned(), vec![signature_version.as_str().to_owned()]);
    }
    if let Some(auth_type) = facts.auth_type {
        args.insert("authType".to_owned(), vec![auth_type.as_str().to_owned()]);
    }
    if let Some(location_constraint) = facts.location_constraint.as_deref()
        && !location_constraint.is_empty()
    {
        args.insert("LocationConstraint".to_owned(), vec![location_constraint.to_owned()]);
    }

    // `s3:signatureAge` describes the verified presigned signature, so only the
    // server may state it; a client-supplied `x-amz-signature-age` header is never read.
    if !principal.account.is_empty()
        && let Some(signature_age_ms) = facts.presigned_signature_age_ms
    {
        args.insert("signatureAge".to_owned(), vec![signature_age_ms.to_string()]);
    }
    for name in OBJECT_LOCK_HEADERS {
        let values = header_values(headers, name);
        if !values.is_empty() {
            args.insert(name.trim_start_matches("x-amz-").to_owned(), values);
        }
    }
    for name in GRANT_HEADERS {
        let values = header_values(headers, name);
        if !values.is_empty() {
            args.insert(name.to_owned(), values);
        }
    }

    // Claims and group membership are part of the verified identity, so they are
    // resolved before request headers are merged in below.
    if let Some(claims) = principal.claims {
        for (name, value) in claims {
            if let Some(value) = value.as_str() {
                let name = name.trim_start_matches("ldap");
                if name.eq_ignore_ascii_case(OBJECT_CREATION_OPERATION_CONDITION)
                    || name.eq_ignore_ascii_case(IF_MATCH.as_str())
                    || name.eq_ignore_ascii_case(IF_NONE_MATCH.as_str())
                {
                    continue;
                }
                args.insert(name.to_lowercase(), vec![value.to_owned()]);
            }
        }
        if is_rustfs_oidc_claims(claims) {
            args.remove("iss");
            if let Some(issuer) = claims
                .get(OIDC_ISSUER_CLAIM)
                .and_then(Value::as_str)
                .filter(|issuer| !issuer.is_empty())
            {
                args.insert("iss".to_owned(), vec![issuer.to_owned()]);
            }
        }
        let groups = extract_string_list_claim(claims, "groups");
        if !groups.is_empty() {
            args.insert("groups".to_owned(), groups);
        }
        let roles = extract_string_list_claim(claims, "roles");
        if !roles.is_empty() {
            args.insert("roles".to_owned(), roles);
        }
    }
    // Live IAM membership joins the credential's groups, so a group policy
    // condition sees memberships granted after the credential was issued.
    let live_groups = match principal.live_groups.as_deref() {
        Some(groups) => Cow::Borrowed(groups),
        None => Cow::Owned(
            current_ready_iam_handle()
                .map(|iam| iam.user_group_memberships(principal.effective_user()))
                .unwrap_or_default(),
        ),
    };
    for group in principal.groups.iter().flatten().chain(live_groups.iter()) {
        let groups = args.entry("groups".to_owned()).or_default();
        if !groups.contains(group) {
            groups.push(group.clone());
        }
    }

    // Every remaining header is attacker-controlled. A header must never contribute
    // to a condition key that describes the caller's own identity or the connection,
    // otherwise sending `userid: admin` (or any `jwt:`/`ldap:` claim name) would let a
    // request satisfy a policy condition about itself.
    for name in headers.keys() {
        let name = name.as_str();
        if name == IF_MATCH.as_str() || name == IF_NONE_MATCH.as_str() {
            // Match the precondition consumed by storage; blank or invalid values are absent.
            if let Some(value) = headers
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::trim)
                .filter(|value| !value.is_empty() && !(name == IF_MATCH.as_str() && *value == "*"))
            {
                args.insert(name.to_owned(), vec![value.to_owned()]);
            }
            continue;
        }
        if name == SIGNATURE_AGE_HEADER
            || OBJECT_LOCK_HEADERS.contains(&name)
            || GRANT_HEADERS.contains(&name)
            || name.eq_ignore_ascii_case(TAGGING_HEADER)
            || is_reserved_condition_key(name, &args)
        {
            continue;
        }
        let mut values = header_values(headers, name);
        if name == rustfs_sse::BUCKET_KEY_HEADER {
            // S3 accepts any ASCII case for this boolean header and publishes the
            // lowercase spelling, so conditions must evaluate the same canonical value.
            for value in &mut values {
                if value.eq_ignore_ascii_case("true") || value.eq_ignore_ascii_case("false") {
                    value.make_ascii_lowercase();
                }
            }
        }
        if name == "x-amz-server-side-encryption-aws-kms-key-id" {
            // Storage authorizes and records the key id reduced by
            // `requested_sse_kms_key_id`; conditions must evaluate that same key id.
            for value in &mut values {
                *value = rustfs_sse::requested_sse_kms_key_id(std::mem::take(value));
            }
        }
        args.insert(name.to_owned(), values);
    }

    args
}

/// The condition values of `facts` for `principal`: [`base_conditions`] and,
/// for a listing request, its `s3:prefix`, `s3:delimiter` and `s3:max-keys`.
pub(crate) fn build_conditions(principal: &AuthzPrincipal<'_>, facts: &AuthzFacts) -> HashMap<String, Vec<String>> {
    let mut conditions = base_conditions(principal, facts);
    merge_list_query_conditions(facts.action, &facts.list_query, &mut conditions);
    conditions
}

/// The policy arguments for `principal` asking `facts`, judged against `conditions`.
pub(crate) fn build_args<'a>(
    principal: &AuthzPrincipal<'a>,
    facts: &'a AuthzFacts,
    conditions: &'a HashMap<String, Vec<String>>,
) -> Args<'a> {
    Args {
        account: principal.account,
        groups: principal.groups,
        action: facts.action,
        bucket: &facts.bucket,
        conditions,
        is_owner: principal.is_owner,
        object: &facts.object,
        claims: principal.claims.unwrap_or(&NO_CLAIMS),
        deny_only: false,
    }
}

/// Copies the [`SECRET_HEADERS`] of `headers` into `conditions` under their own
/// names, as the legacy condition values always did.
///
/// No policy condition key names these headers, but the whole condition map is
/// part of the OPA input, so dropping them is a behaviour change of its own.
/// Until that change is made, this keeps the legacy edge's condition values
/// byte-identical while [`AuthzFacts`] stays free of secrets.
pub(crate) fn forward_secret_headers(headers: &HeaderMap, conditions: &mut HashMap<String, Vec<String>>) {
    // RUSTFS_COMPAT_TODO(authz-secret-header-conditions): the legacy condition map, and so the OPA input, carries these header values. Remove after a reviewed change stops putting credentials and customer keys into policy input.
    for name in SECRET_HEADERS {
        let values = header_values(headers, name);
        if values.is_empty() || is_reserved_condition_key(name, conditions) {
            continue;
        }
        conditions.insert(name.to_owned(), values);
    }
}

/// Every value of header `name`, in request order; a value that is not visible
/// ASCII becomes the empty string.
fn header_values(headers: &HeaderMap, name: &str) -> Vec<String> {
    headers
        .get_all(name)
        .iter()
        .map(|value| value.to_str().unwrap_or("").to_owned())
        .collect()
}

fn is_list_query_condition_key(key: &str) -> bool {
    let bare = key.strip_prefix("s3:").or_else(|| key.strip_prefix("S3:")).unwrap_or(key);
    LIST_QUERY_KEYS.iter().any(|reserved| bare.eq_ignore_ascii_case(reserved))
}

/// Whether a request header is forbidden from contributing to policy condition key
/// `key`, either because the server already derived that key from verified state or
/// because it is a well-known identity/context/listing key that only the server may populate.
fn is_reserved_condition_key(key: &str, server_derived: &HashMap<String, Vec<String>>) -> bool {
    server_derived.contains_key(key)
        || is_list_query_condition_key(key)
        || OBJECT_LOCK_HEADERS
            .iter()
            .any(|header| key.eq_ignore_ascii_case(header.trim_start_matches("x-amz-")))
        || key.eq_ignore_ascii_case(super::OBJECT_LOCK_REMAINING_RETENTION_DAYS_CONDITION)
        || is_server_derived_condition_key(key)
}
