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

use crate::rpc_secret_file::{RpcSecretFileLoadError, load_rpc_secret_file};
use crate::{
    DEFAULT_ACCESS_KEY, DEFAULT_SECRET_KEY, ENV_RPC_SECRET, ENV_RPC_SECRET_FILE, IAM_POLICY_CLAIM_NAME_SA, INHERITED_POLICY_TYPE,
};
use base64_simd::URL_SAFE_NO_PAD;
use hmac::{Hmac, KeyInit, Mac};
use rand::{Rng, RngExt};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::Sha256;
use std::collections::HashMap;
use std::env;
use std::ffi::{OsStr, OsString};
use std::fmt;
use std::io::Error;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, OnceLock};
use time::OffsetDateTime;

/// Global active credentials
static GLOBAL_ACTIVE_CRED: OnceLock<Credentials> = OnceLock::new();

/// Global RPC authentication secrets.
///
/// The signing and accept-only secrets live in one snapshot behind one cell,
/// so they are always set together and readers always see a matching pair.
/// `None` records a secret that was set explicitly but is not usable.
static GLOBAL_RUSTFS_RPC_SECRET: RpcSecretsCell = OnceLock::new();

type RpcSecretsCell = OnceLock<Option<Arc<RpcSecrets>>>;

/// Public error returned when RPC authentication is not safely configured.
pub const RPC_SECRET_REQUIRED_MESSAGE: &str = "RPC authentication secret is not configured";

/// Operator-facing guidance for configuring RPC authentication safely.
pub const RPC_SECRET_REQUIRED_OPERATOR_MESSAGE: &str =
    "RUSTFS_RPC_SECRET can be set explicitly; otherwise the RPC secret is derived from the active access/secret key pair";

/// Operator-facing guidance when the configured RPC secret file cannot be used.
pub const RPC_SECRET_FILE_OPERATOR_MESSAGE: &str =
    "RUSTFS_RPC_SECRET_FILE is set, so the file is the only source of the RPC secret";

type HmacSha256 = Hmac<Sha256>;

const RPC_SECRET_DERIVATION_CONTEXT: &[u8] = b"rustfs-rpc-secret:v1";

/// Error type for credentials operations
#[derive(Debug)]
pub enum CredentialsError {
    /// Credentials already initialized
    AlreadyInitialized,
    /// Failed to generate access key
    AccessKeyGenerationFailed(Error),
    /// Failed to generate secret key
    SecretKeyGenerationFailed(Error),
}

impl fmt::Display for CredentialsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CredentialsError::AlreadyInitialized => write!(f, "Credentials already initialized"),
            CredentialsError::AccessKeyGenerationFailed(e) => write!(f, "Failed to generate access key: {}", e),
            CredentialsError::SecretKeyGenerationFailed(e) => write!(f, "Failed to generate secret key: {}", e),
        }
    }
}

impl std::error::Error for CredentialsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            CredentialsError::AccessKeyGenerationFailed(e) => Some(e),
            CredentialsError::SecretKeyGenerationFailed(e) => Some(e),
            _ => None,
        }
    }
}

/// Initialize the global action credentials
///
/// # Arguments
/// * `ak` - Optional access key
/// * `sk` - Optional secret key
///
/// # Returns
/// * `Result<(), CredentialsError>` - Ok if successful, Err if already initialized or generation failed
pub fn init_global_action_credentials(ak: Option<String>, sk: Option<String>) -> Result<(), CredentialsError> {
    let ak = match ak {
        Some(k) => k,
        None => gen_access_key(20).map_err(CredentialsError::AccessKeyGenerationFailed)?,
    };

    let sk = match sk {
        Some(k) => k,
        None => gen_secret_key(32).map_err(CredentialsError::SecretKeyGenerationFailed)?,
    };

    let cred = Credentials {
        access_key: ak,
        secret_key: sk,
        ..Default::default()
    };

    GLOBAL_ACTIVE_CRED.set(cred).map_err(|_| CredentialsError::AlreadyInitialized)
}

/// Get the global action credentials
pub fn get_global_action_cred() -> Option<Credentials> {
    GLOBAL_ACTIVE_CRED.get().cloned()
}

/// Get the global secret key
///
/// # Returns
/// * `Option<String>` - The global secret key, if set
///
pub fn get_global_secret_key_opt() -> Option<String> {
    GLOBAL_ACTIVE_CRED.get().map(|cred| cred.secret_key.clone())
}

/// Get the global secret key
///
/// # Returns
/// * `String` - The global secret key, or empty string if not set
///
pub fn get_global_secret_key() -> String {
    GLOBAL_ACTIVE_CRED
        .get()
        .map(|cred| cred.secret_key.clone())
        .unwrap_or_default()
}

/// Get the global access key
///
/// # Returns
/// * `Option<String>` - The global access key, if set
///
pub fn get_global_access_key_opt() -> Option<String> {
    GLOBAL_ACTIVE_CRED.get().map(|cred| cred.access_key.clone())
}

/// Get the global access key
///
/// # Returns
/// * `String` - The global access key, or empty string if not set
///
pub fn get_global_access_key() -> String {
    GLOBAL_ACTIVE_CRED
        .get()
        .map(|cred| cred.access_key.clone())
        .unwrap_or_default()
}

/// Generates a random access key of the specified length.
///
/// # Arguments
/// * `length` - The length of the access key to generate
///
/// # Returns
/// * `Result<String>` - A result containing the generated access key or an error if the length is too short
///
/// # Errors
/// This function will return an error if the specified length is less than 3.
///
/// Examples
/// ```no_run
/// use rustfs_credentials::gen_access_key;
///
/// let access_key = gen_access_key(16).unwrap();
/// println!("Generated access key: {}", access_key);
/// ```
///
pub fn gen_access_key(length: usize) -> std::io::Result<String> {
    const ALPHA_NUMERIC_TABLE: [char; 36] = [
        '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L', 'M', 'N',
        'O', 'P', 'Q', 'R', 'S', 'T', 'U', 'V', 'W', 'X', 'Y', 'Z',
    ];

    if length < 3 {
        return Err(Error::other("access key length is too short"));
    }

    let mut result = String::with_capacity(length);
    let mut rng = rand::rng();

    for _ in 0..length {
        result.push(ALPHA_NUMERIC_TABLE[rng.random_range(0..ALPHA_NUMERIC_TABLE.len())]);
    }

    Ok(result)
}

/// Generates a random secret key of the specified length.
///
/// # Arguments
/// * `length` - The length of the secret key to generate
///
/// # Returns
/// * `Result<String>` - A result containing the generated secret key or an error if the length is too short
///
/// # Errors
/// This function will return an error if the specified length is less than 8.
///
/// # Examples
/// ```no_run
/// use rustfs_credentials::gen_secret_key;
///
/// let secret_key = gen_secret_key(32).unwrap();
/// println!("Generated secret key: {}", secret_key);
/// ```
///
pub fn gen_secret_key(length: usize) -> std::io::Result<String> {
    use base64_simd::URL_SAFE_NO_PAD;

    if length < 8 {
        return Err(Error::other("secret key length is too short"));
    }
    let mut rng = rand::rng();

    let mut key = vec![0u8; URL_SAFE_NO_PAD.estimated_decoded_length(length)];
    rng.fill_bytes(&mut key);

    // URL_SAFE_NO_PAD uses "-" and "_" instead of "+" and "/", so "/" never
    // appears in the output. The .replace("/", "+") was a dead no-op.
    let encoded = URL_SAFE_NO_PAD.encode_to_string(&key);

    Ok(encoded)
}

/// Get the RPC authentication token from the environment or derive it from the active credentials.
///
/// # Returns
/// * `String` - The RPC authentication token
///
fn normalize_rpc_secret(secret: &str) -> Option<String> {
    let secret = secret.trim();
    (!secret.is_empty() && secret != DEFAULT_SECRET_KEY && secret != DEFAULT_ACCESS_KEY).then(|| secret.to_string())
}

fn derive_rpc_secret(access_key: &str, secret_key: &str) -> Option<String> {
    let access_key = access_key.trim();
    let secret_key = secret_key.trim();

    if access_key.is_empty() || secret_key.is_empty() {
        return None;
    }

    let Ok(mut mac) = <HmacSha256 as KeyInit>::new_from_slice(secret_key.as_bytes()) else {
        return None;
    };
    mac.update(RPC_SECRET_DERIVATION_CONTEXT);
    mac.update(&[0]);
    mac.update(access_key.as_bytes());

    Some(URL_SAFE_NO_PAD.encode_to_string(mac.finalize().into_bytes()))
}

/// The value of `RUSTFS_RPC_SECRET` when the variable holds one.
fn configured_env_rpc_secret(env_secret: Option<&str>) -> Option<&str> {
    env_secret.map(str::trim).filter(|secret| !secret.is_empty())
}

fn resolve_rpc_secret(env_secret: Option<&str>, global_access: Option<&str>, global_secret: Option<&str>) -> Option<String> {
    if let Some(secret) = configured_env_rpc_secret(env_secret) {
        return normalize_rpc_secret(secret);
    }

    match (global_access, global_secret) {
        (Some(access_key), Some(secret_key)) => {
            // Fail closed when either half of the active credential pair still
            // uses the public default. Operators must configure both custom
            // credentials or provide RUSTFS_RPC_SECRET explicitly.
            if access_key.trim() == DEFAULT_ACCESS_KEY || secret_key.trim() == DEFAULT_SECRET_KEY {
                return None;
            }
            derive_rpc_secret(access_key, secret_key)
        }
        _ => None,
    }
}

/// Where the RPC secrets of this process come from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RpcSecretSource {
    /// The RPC secret file named by `RUSTFS_RPC_SECRET_FILE`.
    File,
    /// The `RUSTFS_RPC_SECRET` environment variable.
    Env,
    /// Derived from the active root credentials.
    Derived,
    /// Set through [`set_global_rpc_secret`].
    Explicit,
}

/// One immutable snapshot of the RPC authentication secrets of this process.
///
/// Both values are normalized when the snapshot is built. Readers take the
/// whole snapshot, never one value at a time.
pub(crate) struct RpcSecrets {
    /// Signs outgoing RPC messages and is always accepted when verifying.
    pub(crate) signing: String,
    /// Accepted when verifying only; never used to sign.
    pub(crate) accept_only: Option<String>,
    pub(crate) source: RpcSecretSource,
}

impl RpcSecrets {
    /// The signing secret first, then the accept-only secret when it is set and differs.
    pub(crate) fn verification(&self) -> Vec<String> {
        let accept_only = self.accept_only.as_ref().filter(|accept_only| **accept_only != self.signing);
        std::iter::once(&self.signing).chain(accept_only).cloned().collect()
    }
}

// The values must never reach a log line or an error through `{:?}`.
impl fmt::Debug for RpcSecrets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RpcSecrets")
            .field("signing", &"<redacted>")
            .field("accept_only", &self.accept_only.as_ref().map(|_| "<redacted>"))
            .field("source", &self.source)
            .finish()
    }
}

/// The snapshot for a secret that is set explicitly: no accept-only secret,
/// and `None` when the secret is not usable.
fn explicit_rpc_secrets(secret: &str) -> Option<Arc<RpcSecrets>> {
    normalize_rpc_secret(secret).map(|signing| {
        Arc::new(RpcSecrets {
            signing,
            accept_only: None,
            source: RpcSecretSource::Explicit,
        })
    })
}

/// Everything the RPC secrets are resolved from, read in one place so that
/// the precedence does not depend on the process environment.
#[derive(Default)]
struct RpcSecretInputs {
    secret_file: Option<OsString>,
    env_secret: Option<String>,
    access_key: Option<String>,
    secret_key: Option<String>,
}

impl RpcSecretInputs {
    fn from_process() -> Self {
        Self {
            // Not `env::var`: a path that is not UTF-8 is still a configured file.
            secret_file: env::var_os(ENV_RPC_SECRET_FILE),
            env_secret: env::var(ENV_RPC_SECRET).ok(),
            access_key: get_global_access_key_opt(),
            secret_key: get_global_secret_key_opt(),
        }
    }

    /// The configured RPC secret file. An empty setting means not set.
    fn secret_file(&self) -> Option<&Path> {
        let setting = self.secret_file.as_deref()?;
        let path = setting.to_str().map_or(setting, |text| OsStr::new(text.trim()));
        (!path.is_empty()).then(|| Path::new(path))
    }
}

/// Resolve the RPC secrets: the RPC secret file when one is configured,
/// otherwise `RUSTFS_RPC_SECRET`, otherwise the active root credentials.
fn resolve_rpc_secrets(inputs: &RpcSecretInputs) -> std::io::Result<RpcSecrets> {
    // A configured file is the only source. When it cannot be used, nothing
    // else is tried: a server must not run on a secret that whoever manages
    // the file did not put there.
    if let Some(path) = inputs.secret_file() {
        // The reason is reported at start by `init_rpc_secrets`. An accessor
        // only says that there is no secret.
        return load_rpc_secret_file(path).map_err(|_| Error::other(RPC_SECRET_REQUIRED_MESSAGE));
    }

    let source = match configured_env_rpc_secret(inputs.env_secret.as_deref()) {
        Some(_) => RpcSecretSource::Env,
        None => RpcSecretSource::Derived,
    };
    resolve_rpc_secret(inputs.env_secret.as_deref(), inputs.access_key.as_deref(), inputs.secret_key.as_deref())
        .map(|signing| RpcSecrets {
            signing,
            accept_only: None,
            source,
        })
        .ok_or_else(|| Error::other(RPC_SECRET_REQUIRED_MESSAGE))
}

/// Set the RPC signing secret explicitly. No accept-only secret is set.
pub fn set_global_rpc_secret(secret: String) -> Result<(), String> {
    GLOBAL_RUSTFS_RPC_SECRET
        .set(explicit_rpc_secrets(&secret))
        .map_err(|_| secret)
}

/// The current snapshot of the RPC secrets, resolved on first use.
///
/// Callers get an owned handle, so whatever they read from it stays one
/// matching pair for as long as they hold it.
fn current_rpc_secrets() -> std::io::Result<Arc<RpcSecrets>> {
    current_rpc_secrets_in(&GLOBAL_RUSTFS_RPC_SECRET, RpcSecretInputs::from_process)
}

fn current_rpc_secrets_in(cell: &RpcSecretsCell, inputs: impl FnOnce() -> RpcSecretInputs) -> std::io::Result<Arc<RpcSecrets>> {
    let not_configured = || Error::other(RPC_SECRET_REQUIRED_MESSAGE);
    if let Some(stored) = cell.get() {
        return stored.clone().ok_or_else(not_configured);
    }

    // A failed resolution is not stored, so it is tried again on the next use.
    let secrets = resolve_rpc_secrets(&inputs())?;
    cell.get_or_init(|| Some(Arc::new(secrets)))
        .clone()
        .ok_or_else(not_configured)
}

/// What [`init_rpc_secrets`] loaded from the RPC secret file. It holds no secret value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RpcSecretFileLoaded {
    /// The configured path of the file.
    pub path: PathBuf,
    /// Whether the file holds an accept-only secret.
    pub accept_only_configured: bool,
    /// Whether `RUSTFS_RPC_SECRET` holds a value, which is ignored.
    pub env_secret_ignored: bool,
}

/// Load the RPC secrets from the RPC secret file at start.
///
/// Returns `None`, and does nothing, when `RUSTFS_RPC_SECRET_FILE` is not
/// set: the RPC secret is then resolved on first use from `RUSTFS_RPC_SECRET`
/// or the active root credentials. When the variable is set, the file is the
/// only source. It is read once per process; calling this again does not read
/// it again.
///
/// # Errors
/// Fails when the configured file is missing, unreadable or invalid. Nothing
/// is stored in that case and no other source is used, so the caller must not
/// continue to start.
pub fn init_rpc_secrets() -> Result<Option<RpcSecretFileLoaded>, RpcSecretFileLoadError> {
    init_rpc_secrets_in(&GLOBAL_RUSTFS_RPC_SECRET, &RpcSecretInputs::from_process())
}

fn init_rpc_secrets_in(
    cell: &RpcSecretsCell,
    inputs: &RpcSecretInputs,
) -> Result<Option<RpcSecretFileLoaded>, RpcSecretFileLoadError> {
    let Some(path) = inputs.secret_file() else {
        return Ok(None);
    };
    let stored = match cell.get() {
        Some(stored) => stored.clone(),
        None => {
            let secrets = load_rpc_secret_file(path)?;
            cell.get_or_init(|| Some(Arc::new(secrets))).clone()
        }
    };
    // A secret that was set explicitly before this call keeps precedence.
    Ok(stored
        .filter(|secrets| secrets.source == RpcSecretSource::File)
        .map(|secrets| RpcSecretFileLoaded {
            path: path.to_path_buf(),
            accept_only_configured: secrets.accept_only.is_some(),
            env_secret_ignored: configured_env_rpc_secret(inputs.env_secret.as_deref()).is_some(),
        }))
}

/// Get the RPC secret used to sign outgoing RPC messages.
///
/// # Errors
/// Fails when no usable RPC authentication secret is configured.
pub fn try_get_rpc_token() -> std::io::Result<String> {
    Ok(current_rpc_secrets()?.signing.clone())
}

/// Get the RPC secrets to verify incoming RPC messages against.
///
/// The first entry is always the signing secret returned by
/// [`try_get_rpc_token`]. It is followed by the accept-only secret when one
/// is set and differs from the signing secret. Both come from one snapshot.
/// A message is authentic when it verifies against any entry; never sign
/// with an entry other than the first.
///
/// # Errors
/// Fails when no usable RPC authentication secret is configured.
pub fn try_get_rpc_verification_tokens() -> std::io::Result<Vec<String>> {
    Ok(current_rpc_secrets()?.verification())
}

#[deprecated(note = "use try_get_rpc_token to handle missing RPC secrets explicitly")]
pub fn get_rpc_token() -> String {
    try_get_rpc_token().unwrap_or_default()
}

/// A wrapper struct for masking sensitive strings in Debug implementations.
/// It avoids allocating a new String just for formatting.
pub struct Masked<'a>(pub Option<&'a str>);

impl<'a> fmt::Debug for Masked<'a> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            None | Some("") => Ok(()),
            Some(s) if s.is_ascii() => {
                let bytes = s.as_bytes();
                let len = bytes.len();
                if len == 1 {
                    f.write_str("***")
                } else if len == 2 {
                    write!(f, "{}***|{}", char::from(bytes[0]), len)
                } else {
                    write!(f, "{}***{}|{}", char::from(bytes[0]), char::from(bytes[len - 1]), len)
                }
            }
            Some(s) => {
                let mut chars = s.chars();
                let Some(first) = chars.next() else {
                    return Ok(());
                };
                let mut len = 1usize;
                let mut last = first;
                for ch in chars {
                    len += 1;
                    last = ch;
                }
                if len == 1 {
                    f.write_str("***")
                } else if len == 2 {
                    write!(f, "{}***|{}", first, len)
                } else {
                    write!(f, "{}***{}|{}", first, last, len)
                }
            }
        }
    }
}

impl<'a> fmt::Display for Masked<'a> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

/// Credentials structure
///
/// Fields:
/// - access_key: Access key string
/// - secret_key: Secret key string
/// - session_token: Session token string
/// - expiration: Optional expiration time as OffsetDateTime
/// - status: Status string (e.g., "active", "off")
/// - parent_user: Parent user string
/// - groups: Optional list of groups
/// - claims: Optional map of claims
/// - name: Optional name string
/// - description: Optional description string
///
#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Credentials {
    #[serde(rename = "accessKey", alias = "access_key", default)]
    pub access_key: String,
    #[serde(rename = "secretKey", alias = "secret_key", default)]
    pub secret_key: String,
    #[serde(rename = "sessionToken", alias = "session_token", default)]
    pub session_token: String,
    #[serde(default, with = "crate::serde_datetime::option")]
    pub expiration: Option<OffsetDateTime>,
    #[serde(default)]
    pub status: String,
    #[serde(rename = "parentUser", alias = "parent_user", default)]
    pub parent_user: String,
    #[serde(default)]
    pub groups: Option<Vec<String>>,
    #[serde(default)]
    pub claims: Option<HashMap<String, Value>>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials")
            .field("access_key", &self.access_key)
            .field("secret_key", &Masked(Some(&self.secret_key)))
            .field("session_token", &Masked(Some(&self.session_token)))
            .field("expiration", &self.expiration)
            .field("status", &self.status)
            .field("parent_user", &self.parent_user)
            .field("groups", &self.groups)
            .field("claims", &self.claims)
            .field("name", &self.name)
            .field("description", &self.description)
            .finish()
    }
}

impl Credentials {
    /// Returns a reference to this credential's claims, or a shared empty map
    /// when the credential has no claims attached. Avoids per-call allocation
    /// at call sites that need an `&HashMap<String, Value>`.
    pub fn claims_or_empty(&self) -> &HashMap<String, Value> {
        static EMPTY: LazyLock<HashMap<String, Value>> = LazyLock::new(HashMap::new);
        match &self.claims {
            Some(c) => c,
            None => &EMPTY,
        }
    }

    pub fn is_expired(&self) -> bool {
        self.expiration.is_some_and(|e| OffsetDateTime::now_utc() > e)
    }

    pub fn is_temp(&self) -> bool {
        !self.session_token.is_empty() && !self.is_expired()
    }

    pub fn is_service_account(&self) -> bool {
        !self.parent_user.is_empty() && self.claims.as_ref().is_some_and(|x| x.contains_key(IAM_POLICY_CLAIM_NAME_SA))
    }

    pub fn is_implied_policy(&self) -> bool {
        !self.parent_user.is_empty()
            && self
                .claims
                .as_ref()
                .and_then(|x| x.get(IAM_POLICY_CLAIM_NAME_SA))
                .is_some_and(|v| v == INHERITED_POLICY_TYPE)
    }

    pub fn is_valid(&self) -> bool {
        if self.status == "off" {
            return false;
        }

        self.access_key.len() >= 3 && self.secret_key.len() >= 8 && !self.is_expired()
    }

    pub fn is_owner(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rpc_secret_file::tests::{ACCEPT_ONLY as FILE_ACCEPT_ONLY, SIGNING as FILE_SIGNING, TestDir, file_content};
    use crate::{DEFAULT_ACCESS_KEY, IAM_POLICY_CLAIM_NAME_SA, INHERITED_POLICY_TYPE};
    use time::Duration;

    #[test]
    fn test_credentials_is_expired() {
        let mut cred = Credentials::default();
        assert!(!cred.is_expired());

        cred.expiration = Some(OffsetDateTime::now_utc() + Duration::hours(1));
        assert!(!cred.is_expired());

        cred.expiration = Some(OffsetDateTime::now_utc() - Duration::hours(1));
        assert!(cred.is_expired());
    }

    #[test]
    fn test_credentials_is_temp() {
        let mut cred = Credentials::default();
        assert!(!cred.is_temp());

        cred.session_token = "token".to_string();
        assert!(cred.is_temp());

        cred.expiration = Some(OffsetDateTime::now_utc() - Duration::hours(1));
        assert!(!cred.is_temp());
    }

    #[test]
    fn test_credentials_is_service_account() {
        let mut cred = Credentials::default();
        assert!(!cred.is_service_account());

        let mut claims = HashMap::new();
        claims.insert(IAM_POLICY_CLAIM_NAME_SA.to_string(), Value::String("policy".to_string()));
        cred.claims = Some(claims);
        cred.parent_user = "parent".to_string();
        assert!(cred.is_service_account());
    }

    #[test]
    fn test_credentials_is_implied_policy() {
        let mut cred = Credentials::default();
        assert!(!cred.is_implied_policy());

        let mut claims = HashMap::new();
        claims.insert(IAM_POLICY_CLAIM_NAME_SA.to_string(), Value::String(INHERITED_POLICY_TYPE.to_string()));
        cred.claims = Some(claims);
        cred.parent_user = "parent".to_string();
        assert!(cred.is_implied_policy());
    }

    #[test]
    fn test_credentials_is_valid() {
        let mut cred = Credentials::default();
        assert!(!cred.is_valid());

        cred.access_key = "abc".to_string();
        cred.secret_key = "12345678".to_string();
        assert!(cred.is_valid());

        cred.status = "off".to_string();
        assert!(!cred.is_valid());
    }

    #[test]
    fn test_credentials_is_owner() {
        let cred = Credentials::default();
        assert!(!cred.is_owner());
    }

    #[test]
    fn test_global_credentials_flow() {
        // Since OnceLock can only be set once, we put together all globally related tests
        // If it has already been initialized (possibly from other tests), we verify the results directly
        if get_global_action_cred().is_none() {
            // Verify that the initial state is empty
            assert!(get_global_access_key_opt().is_none());
            assert_eq!(get_global_access_key(), "");
            assert!(get_global_secret_key_opt().is_none());
            assert_eq!(get_global_secret_key(), "");

            // Initialize
            let test_ak = "test_access_key".to_string();
            let test_sk = "test_secret_key_123456".to_string();
            init_global_action_credentials(Some(test_ak), Some(test_sk)).ok();
        }

        // Verify the state after initialization
        let cred = get_global_action_cred().expect("Global credentials should be set");
        assert!(!cred.access_key.is_empty());
        assert!(!cred.secret_key.is_empty());

        assert!(get_global_access_key_opt().is_some());
        assert!(!get_global_access_key().is_empty());
        assert!(get_global_secret_key_opt().is_some());
        assert!(!get_global_secret_key().is_empty());
    }

    #[test]
    fn test_init_global_credentials_auto_gen() {
        // If it hasn't already been initialized, the test automatically generates logic
        if get_global_action_cred().is_none() {
            init_global_action_credentials(None, None).ok();
        }

        let ak = get_global_access_key();
        let sk = get_global_secret_key();
        assert!(ak.len() >= 3);
        assert!(sk.len() >= 8);
    }

    #[test]
    fn test_gen_secret_key_uses_url_safe_base64_without_padding() {
        let key = gen_secret_key(32).expect("secret key should generate");

        assert_eq!(key.len(), 32);
        assert!(!key.contains('/'));
        assert!(!key.contains('+'));
        assert!(!key.contains('='));
    }

    #[test]
    fn test_gen_access_key_length_and_charset() {
        let err = gen_access_key(2).expect_err("length below 3 should fail");
        assert_eq!(err.to_string(), "access key length is too short");

        let key = gen_access_key(20).expect("access key should generate");
        assert_eq!(key.len(), 20);
        assert!(key.chars().all(|ch| ch.is_ascii_uppercase() || ch.is_ascii_digit()));
    }

    #[test]
    fn test_resolve_rpc_secret_rejects_default_credentials_for_derivation() {
        assert!(resolve_rpc_secret(None, None, None).is_none());

        // Fail closed when either half of the credential pair uses the public
        // default.
        assert!(resolve_rpc_secret(None, Some(DEFAULT_ACCESS_KEY), Some(DEFAULT_SECRET_KEY)).is_none());
        assert!(resolve_rpc_secret(None, Some(DEFAULT_ACCESS_KEY), Some("custom-global-secret")).is_none());
        assert!(resolve_rpc_secret(None, Some("custom-access"), Some(DEFAULT_SECRET_KEY)).is_none());

        assert!(resolve_rpc_secret(Some(DEFAULT_SECRET_KEY), Some("custom-access"), Some("custom-global-secret")).is_none());
    }

    #[test]
    fn test_rpc_secret_public_error_omits_configuration_details() {
        assert!(!RPC_SECRET_REQUIRED_MESSAGE.contains("RUSTFS_"));
        assert!(!RPC_SECRET_REQUIRED_MESSAGE.contains(DEFAULT_SECRET_KEY));
        assert!(RPC_SECRET_REQUIRED_OPERATOR_MESSAGE.contains("RUSTFS_RPC_SECRET"));
    }

    #[allow(deprecated)]
    #[test]
    fn test_get_rpc_token_preserves_string_return_type() {
        fn assert_string_return(_: fn() -> String) {}

        assert_string_return(get_rpc_token);
    }

    #[allow(deprecated)]
    #[test]
    fn test_get_rpc_token_matches_fallible_api_contract() {
        match try_get_rpc_token() {
            Ok(secret) => assert_eq!(get_rpc_token(), secret),
            Err(_) => assert_eq!(get_rpc_token(), ""),
        }
    }

    #[test]
    fn test_resolve_rpc_secret_accepts_non_default_secret() {
        assert_eq!(
            resolve_rpc_secret(Some("custom-rpc-secret"), None, None).as_deref(),
            Some("custom-rpc-secret")
        );
        assert_eq!(
            resolve_rpc_secret(Some("custom-rpc-secret"), Some(DEFAULT_ACCESS_KEY), Some(DEFAULT_SECRET_KEY)).as_deref(),
            Some("custom-rpc-secret")
        );
        let expected = derive_rpc_secret("custom-access", "custom-global-secret").expect("secret should derive");
        assert_eq!(
            resolve_rpc_secret(None, Some("custom-access"), Some("custom-global-secret")).as_deref(),
            Some(expected.as_str())
        );
    }

    #[test]
    fn test_resolve_rpc_secret_trims_and_falls_back_from_blank_env() {
        let expected = derive_rpc_secret("custom-access", "custom-global-secret").expect("secret should derive");
        assert_eq!(
            resolve_rpc_secret(Some("  custom-rpc-secret  "), None, None).as_deref(),
            Some("custom-rpc-secret")
        );
        assert_eq!(
            resolve_rpc_secret(Some(""), Some("custom-access"), Some("custom-global-secret")).as_deref(),
            Some(expected.as_str())
        );
        assert_eq!(
            resolve_rpc_secret(Some("  "), Some("  custom-access  "), Some("  custom-global-secret  ")).as_deref(),
            Some(expected.as_str())
        );
        assert_eq!(
            resolve_rpc_secret(Some("  "), Some("custom-access"), Some("custom-global-secret")).as_deref(),
            Some(expected.as_str())
        );
    }

    #[test]
    fn test_resolve_rpc_secret_returns_none_for_trimmed_default_secret() {
        let padded_default_secret = format!("  {}  ", DEFAULT_SECRET_KEY);
        assert!(
            resolve_rpc_secret(Some(padded_default_secret.as_str()), Some("custom-access"), Some("custom-global-secret"))
                .is_none()
        );

        let padded_default_access = format!("  {}  ", DEFAULT_ACCESS_KEY);
        assert!(
            resolve_rpc_secret(Some(padded_default_access.as_str()), Some("custom-access"), Some("custom-global-secret"))
                .is_none()
        );
    }

    fn rpc_secrets(signing: &str, accept_only: Option<&str>) -> Arc<RpcSecrets> {
        Arc::new(RpcSecrets {
            signing: signing.to_string(),
            accept_only: accept_only.map(str::to_string),
            source: RpcSecretSource::File,
        })
    }

    #[test]
    fn test_rpc_secrets_verify_with_signing_secret_then_accept_only_secret() {
        assert_eq!(rpc_secrets("signing-secret", None).verification(), ["signing-secret"]);
        assert_eq!(
            rpc_secrets("signing-secret", Some("accept-only-secret")).verification(),
            ["signing-secret", "accept-only-secret"]
        );
    }

    #[test]
    fn test_rpc_secrets_omit_accept_only_secret_equal_to_signing_secret() {
        assert_eq!(rpc_secrets("signing-secret", Some("signing-secret")).verification(), ["signing-secret"]);
    }

    #[test]
    fn test_rpc_secrets_debug_redacts_both_values() {
        let debug = format!("{:?}", rpc_secrets("signing-secret", Some("accept-only-secret")));
        assert_eq!(
            debug,
            r#"RpcSecrets { signing: "<redacted>", accept_only: Some("<redacted>"), source: File }"#
        );
        let debug = format!("{:?}", rpc_secrets("signing-secret", None));
        assert_eq!(debug, r#"RpcSecrets { signing: "<redacted>", accept_only: None, source: File }"#);
    }

    #[test]
    fn test_explicit_rpc_secret_is_normalized_once_and_has_no_accept_only_secret() {
        let secrets = explicit_rpc_secrets("  explicit-rpc-secret  ").expect("usable secret");
        assert_eq!(secrets.signing, "explicit-rpc-secret");
        assert_eq!(secrets.source, RpcSecretSource::Explicit);
        assert_eq!(secrets.verification(), ["explicit-rpc-secret"]);

        let padded_default_secret = format!("  {}  ", DEFAULT_SECRET_KEY);
        for unusable in [
            "",
            "   ",
            DEFAULT_SECRET_KEY,
            DEFAULT_ACCESS_KEY,
            padded_default_secret.as_str(),
        ] {
            assert!(explicit_rpc_secrets(unusable).is_none());
        }
    }

    // The only test of this crate that sets the process-wide RPC secret. It
    // sets the secret before it reads it, so the assertions always run.
    #[test]
    fn test_explicit_rpc_secret_is_set_once_and_read_as_one_snapshot() {
        let _ = set_global_rpc_secret("first-explicit-rpc-secret".to_string());
        assert_eq!(
            set_global_rpc_secret("second-explicit-rpc-secret".to_string()),
            Err("second-explicit-rpc-secret".to_string())
        );

        let first = current_rpc_secrets().expect("RPC secrets are set");
        let second = current_rpc_secrets().expect("RPC secrets are set");
        assert!(Arc::ptr_eq(&first, &second));

        assert_eq!(try_get_rpc_token().expect("signing secret"), first.signing);
        assert_eq!(try_get_rpc_verification_tokens().expect("verification secrets"), first.verification());
    }

    const ENV_SECRET: &str = "environment-rpc-secret";
    const ROOT_ACCESS_KEY: &str = "custom-access";
    const ROOT_SECRET_KEY: &str = "custom-global-secret";

    /// A process with `RUSTFS_RPC_SECRET` and non-default root credentials,
    /// so both other sources would resolve if they were consulted.
    fn inputs_with_file(secret_file: impl Into<OsString>) -> RpcSecretInputs {
        RpcSecretInputs {
            secret_file: Some(secret_file.into()),
            env_secret: Some(ENV_SECRET.to_string()),
            access_key: Some(ROOT_ACCESS_KEY.to_string()),
            secret_key: Some(ROOT_SECRET_KEY.to_string()),
        }
    }

    fn without_file(inputs: &RpcSecretInputs) -> RpcSecretInputs {
        RpcSecretInputs {
            secret_file: None,
            env_secret: inputs.env_secret.clone(),
            access_key: inputs.access_key.clone(),
            secret_key: inputs.secret_key.clone(),
        }
    }

    fn derived_secret() -> String {
        derive_rpc_secret(ROOT_ACCESS_KEY, ROOT_SECRET_KEY).expect("secret should derive")
    }

    #[test]
    fn test_rpc_secret_file_is_the_only_source_when_configured() {
        let dir = TestDir::new();
        let path = dir.write("rpc-secret.json", &file_content(FILE_SIGNING, Some(FILE_ACCEPT_ONLY)));

        let secrets = resolve_rpc_secrets(&inputs_with_file(&path)).expect("file should resolve");
        assert_eq!(secrets.source, RpcSecretSource::File);
        assert_eq!(secrets.signing, FILE_SIGNING);
        assert_eq!(secrets.verification(), [FILE_SIGNING, FILE_ACCEPT_ONLY]);

        // Without an accept-only value in the file there is none, whatever else is set.
        let path = dir.write("rpc-secret.json", &file_content(FILE_SIGNING, None));
        let secrets = resolve_rpc_secrets(&inputs_with_file(&path)).expect("file should resolve");
        assert_eq!(secrets.verification(), [FILE_SIGNING]);
    }

    #[test]
    fn test_rpc_secret_file_setting_is_trimmed_and_empty_means_not_set() {
        let dir = TestDir::new();
        let path = dir.write("rpc-secret.json", &file_content(FILE_SIGNING, None));
        let padded = format!("  {}\n", path.display());
        assert_eq!(inputs_with_file(&padded).secret_file(), Some(path.as_path()));

        for empty in ["", " ", "\t\n"] {
            let inputs = inputs_with_file(empty);
            assert_eq!(inputs.secret_file(), None);
            let secrets = resolve_rpc_secrets(&inputs).expect("environment should resolve");
            assert_eq!(secrets.source, RpcSecretSource::Env);
            assert_eq!(secrets.verification(), [ENV_SECRET]);

            let cell = RpcSecretsCell::new();
            assert_eq!(init_rpc_secrets_in(&cell, &inputs), Ok(None));
            assert!(cell.get().is_none(), "start must not resolve anything without a file");
        }
    }

    #[test]
    fn test_rpc_secrets_without_file_resolve_exactly_as_the_signing_secret_did() {
        let padded_default = format!("  {DEFAULT_SECRET_KEY}  ");
        let env_secrets = [
            None,
            Some(""),
            Some("  "),
            Some("custom-rpc-secret"),
            Some("  padded-rpc-secret  "),
            Some(DEFAULT_SECRET_KEY),
            Some(DEFAULT_ACCESS_KEY),
            Some(padded_default.as_str()),
        ];
        let root_credentials = [
            (None, None),
            (Some(ROOT_ACCESS_KEY), None),
            (None, Some(ROOT_SECRET_KEY)),
            (Some(ROOT_ACCESS_KEY), Some(ROOT_SECRET_KEY)),
            (Some("  custom-access  "), Some("  custom-global-secret  ")),
            (Some(DEFAULT_ACCESS_KEY), Some(DEFAULT_SECRET_KEY)),
            (Some(DEFAULT_ACCESS_KEY), Some(ROOT_SECRET_KEY)),
            (Some(ROOT_ACCESS_KEY), Some(DEFAULT_SECRET_KEY)),
            (Some(""), Some("")),
        ];
        for env_secret in env_secrets {
            for (access_key, secret_key) in root_credentials {
                let inputs = RpcSecretInputs {
                    secret_file: None,
                    env_secret: env_secret.map(str::to_string),
                    access_key: access_key.map(str::to_string),
                    secret_key: secret_key.map(str::to_string),
                };
                let expected = resolve_rpc_secret(env_secret, access_key, secret_key);
                match resolve_rpc_secrets(&inputs) {
                    Ok(secrets) => {
                        assert_eq!(Some(&secrets.signing), expected.as_ref());
                        assert_eq!(secrets.accept_only, None);
                        let from_env = env_secret.is_some_and(|secret| !secret.trim().is_empty());
                        let source = if from_env {
                            RpcSecretSource::Env
                        } else {
                            RpcSecretSource::Derived
                        };
                        assert_eq!(secrets.source, source);
                    }
                    Err(err) => {
                        assert_eq!(expected, None);
                        assert_eq!(err.to_string(), RPC_SECRET_REQUIRED_MESSAGE);
                    }
                }
            }
        }
    }

    #[test]
    fn test_rpc_secrets_without_file_keep_the_environment_and_derived_sources() {
        let from_env = resolve_rpc_secrets(&without_file(&inputs_with_file(""))).expect("environment should resolve");
        assert_eq!((from_env.source, from_env.signing.as_str()), (RpcSecretSource::Env, ENV_SECRET));

        let mut inputs = without_file(&inputs_with_file(""));
        inputs.env_secret = None;
        let derived = resolve_rpc_secrets(&inputs).expect("root credentials should derive");
        assert_eq!((derived.source, derived.signing), (RpcSecretSource::Derived, derived_secret()));
        assert_eq!(derived.accept_only, None);
    }

    #[test]
    fn test_start_loads_the_rpc_secret_file_once() {
        let dir = TestDir::new();
        let path = dir.write("rpc-secret.json", &file_content(FILE_SIGNING, Some(FILE_ACCEPT_ONLY)));
        let inputs = inputs_with_file(&path);
        let cell = RpcSecretsCell::new();

        let loaded = init_rpc_secrets_in(&cell, &inputs)
            .expect("valid file")
            .expect("file is configured");
        assert_eq!(
            loaded,
            RpcSecretFileLoaded {
                path: path.clone(),
                accept_only_configured: true,
                env_secret_ignored: true,
            }
        );
        let first = current_rpc_secrets_in(&cell, || without_file(&inputs)).expect("loaded secrets");
        assert_eq!(first.source, RpcSecretSource::File);
        assert_eq!(first.verification(), [FILE_SIGNING, FILE_ACCEPT_ONLY]);

        // Nothing changes while the process runs: a new file is not picked up,
        // neither by another start call nor by a later reader.
        dir.write("rpc-secret.json", &file_content(FILE_ACCEPT_ONLY, Some(FILE_SIGNING)));
        assert_eq!(init_rpc_secrets_in(&cell, &inputs), Ok(Some(loaded)));
        let second = current_rpc_secrets_in(&cell, || inputs_with_file(&path)).expect("loaded secrets");
        assert!(Arc::ptr_eq(&first, &second));
        std::fs::remove_file(&path).expect("remove file");
        assert!(init_rpc_secrets_in(&cell, &inputs).is_ok());
        assert_eq!(
            current_rpc_secrets_in(&cell, || inputs_with_file(&path))
                .expect("loaded secrets")
                .verification(),
            [FILE_SIGNING, FILE_ACCEPT_ONLY]
        );
    }

    #[test]
    fn test_start_reports_whether_the_environment_secret_is_ignored() {
        let dir = TestDir::new();
        let path = dir.write("rpc-secret.json", &file_content(FILE_SIGNING, None));
        for (env_secret, ignored) in [
            (None, false),
            (Some(""), false),
            (Some("  "), false),
            (Some(ENV_SECRET), true),
        ] {
            let mut inputs = inputs_with_file(&path);
            inputs.env_secret = env_secret.map(str::to_string);
            let loaded = init_rpc_secrets_in(&RpcSecretsCell::new(), &inputs)
                .expect("valid file")
                .expect("file is configured");
            assert!(!loaded.accept_only_configured);
            assert_eq!(loaded.env_secret_ignored, ignored);
        }
    }

    #[test]
    fn test_first_use_loads_the_rpc_secret_file_without_a_start_call() {
        let dir = TestDir::new();
        let path = dir.write("rpc-secret.json", &file_content(FILE_SIGNING, Some(FILE_ACCEPT_ONLY)));
        let cell = RpcSecretsCell::new();
        let secrets = current_rpc_secrets_in(&cell, || inputs_with_file(&path)).expect("file should resolve");
        assert_eq!(secrets.source, RpcSecretSource::File);
        assert_eq!(secrets.verification(), [FILE_SIGNING, FILE_ACCEPT_ONLY]);
    }

    #[test]
    fn test_unusable_rpc_secret_file_fails_without_falling_back() {
        use crate::RpcSecretFileErrorKind as Kind;

        let dir = TestDir::new();
        let missing = dir.path().join("absent.json");
        let directory = dir.path().to_path_buf();
        let empty = dir.write("empty.json", "");
        let truncated = dir.write("truncated.json", &file_content(FILE_SIGNING, None)[..20]);
        let unknown_field = dir.write(
            "unknown-field.json",
            &format!(r#"{{"version":1,"signing":"{FILE_SIGNING}","accept":"{FILE_ACCEPT_ONLY}"}}"#),
        );
        let bad_value = dir.write("bad-value.json", r#"{"version":1,"signing":" value-with-a-leading-space"}"#);
        let cases = [
            (missing, Kind::Missing),
            (directory, Kind::Unreadable),
            (empty, Kind::InvalidJson),
            (truncated, Kind::InvalidJson),
            (unknown_field, Kind::InvalidSchema),
            (bad_value, Kind::InvalidValue),
        ];

        for (path, kind) in cases {
            let inputs = inputs_with_file(&path);
            // Both other sources would resolve, so a fallback would be visible.
            let fallback = resolve_rpc_secrets(&without_file(&inputs)).expect("other sources resolve");
            assert_eq!(fallback.signing, ENV_SECRET);

            let cell = RpcSecretsCell::new();
            let error = init_rpc_secrets_in(&cell, &inputs).expect_err("start must fail");
            assert_eq!((error.path.as_path(), error.error.kind), (path.as_path(), kind));
            assert!(cell.get().is_none(), "a failed start must not store anything");

            // A reader that runs anyway gets no secret: not the file's, not the
            // variable's and not the derived one.
            let error = current_rpc_secrets_in(&cell, || inputs_with_file(&path)).expect_err("first use must fail");
            assert_eq!(error.to_string(), RPC_SECRET_REQUIRED_MESSAGE);
            assert!(cell.get().is_none(), "a failed first use must not store anything");
            for value in [ENV_SECRET, FILE_SIGNING, FILE_ACCEPT_ONLY, derived_secret().as_str()] {
                assert!(!format!("{error:?}").contains(value));
            }

            // The same holds with no variable and with no root credentials.
            for strip in [0, 1] {
                let mut inputs = inputs_with_file(&path);
                match strip {
                    0 => inputs.env_secret = None,
                    _ => (inputs.access_key, inputs.secret_key) = (None, None),
                }
                assert!(resolve_rpc_secrets(&inputs).is_err());
            }
        }
    }

    #[test]
    fn test_rpc_secret_file_is_retried_until_it_is_usable() {
        let dir = TestDir::new();
        let path = dir.path().join("rpc-secret.json");
        let cell = RpcSecretsCell::new();
        assert!(current_rpc_secrets_in(&cell, || inputs_with_file(&path)).is_err());
        dir.write("rpc-secret.json", &file_content(FILE_SIGNING, None));
        let secrets = current_rpc_secrets_in(&cell, || inputs_with_file(&path)).expect("file should resolve");
        assert_eq!(secrets.verification(), [FILE_SIGNING]);
    }

    #[cfg(unix)]
    #[test]
    fn test_rpc_secret_file_path_that_is_not_utf8_is_still_the_only_source() {
        use std::os::unix::ffi::OsStringExt;

        let inputs = inputs_with_file(OsString::from_vec(b"/nonexistent/rpc-secret-\xff.json".to_vec()));
        assert!(inputs.secret_file().is_some());
        let error = init_rpc_secrets_in(&RpcSecretsCell::new(), &inputs).expect_err("missing file");
        assert_eq!(error.error.kind, crate::RpcSecretFileErrorKind::Missing);
        assert!(resolve_rpc_secrets(&inputs).is_err());
    }

    #[test]
    fn test_explicit_rpc_secret_keeps_precedence_over_the_rpc_secret_file() {
        let dir = TestDir::new();
        let cell = RpcSecretsCell::new();
        cell.set(explicit_rpc_secrets("explicit-rpc-secret")).expect("empty cell");

        // The file is not read at all: it does not even have to exist.
        let inputs = inputs_with_file(dir.path().join("absent.json"));
        assert_eq!(init_rpc_secrets_in(&cell, &inputs), Ok(None));
        let secrets =
            current_rpc_secrets_in(&cell, || inputs_with_file(dir.path().join("absent.json"))).expect("explicit secret");
        assert_eq!(secrets.verification(), ["explicit-rpc-secret"]);

        // An explicit secret that is not usable fails closed and stays set.
        let cell = RpcSecretsCell::new();
        cell.set(explicit_rpc_secrets(DEFAULT_SECRET_KEY)).expect("empty cell");
        let error = current_rpc_secrets_in(&cell, || without_file(&inputs_with_file(""))).expect_err("unusable secret");
        assert_eq!(error.to_string(), RPC_SECRET_REQUIRED_MESSAGE);
    }

    #[test]
    fn test_derive_rpc_secret_is_stable_and_not_plaintext() {
        let first = derive_rpc_secret("custom-access", "custom-secret").expect("secret should derive");
        let second = derive_rpc_secret("custom-access", "custom-secret").expect("secret should derive");

        assert_eq!(first, second);
        assert_ne!(first, "custom-access");
        assert_ne!(first, "custom-secret");
        assert_ne!(first, format!("{}{}", "custom-access", "custom-secret"));
        assert!(!first.contains("custom-access"));
        assert!(!first.contains("custom-secret"));
    }

    #[test]
    fn test_masked_debug() {
        // Test None
        assert_eq!(format!("{:?}", Masked(None)), "");

        // Test empty string
        assert_eq!(format!("{:?}", Masked(Some(""))), "");

        // Test length 1
        assert_eq!(format!("{:?}", Masked(Some("a"))), "***");

        // Test length 2
        assert_eq!(format!("{:?}", Masked(Some("ab"))), "a***|2");

        // Test length 3
        assert_eq!(format!("{:?}", Masked(Some("abc"))), "a***c|3");

        // Test length 4
        assert_eq!(format!("{:?}", Masked(Some("abcd"))), "a***d|4");

        // Test longer string
        assert_eq!(format!("{:?}", Masked(Some("secretpassword"))), "s***d|14");

        // Test Unicode input should not panic and should keep character boundary
        assert_eq!(format!("{:?}", Masked(Some("中"))), "***");
        assert_eq!(format!("{:?}", Masked(Some("中文"))), "中***|2");
        assert_eq!(format!("{:?}", Masked(Some("中文测试"))), "中***试|4");
    }

    #[test]
    fn test_credentials_debug_masks_sensitive_fields() {
        let cred = Credentials {
            access_key: "debug-access-key".to_string(),
            secret_key: "debug-secret-key".to_string(),
            session_token: "debug-session-token".to_string(),
            parent_user: "parent-user".to_string(),
            ..Default::default()
        };

        let output = format!("{cred:?}");

        assert!(output.contains("debug-access-key"));
        assert!(output.contains("parent-user"));
        assert!(!output.contains("debug-secret-key"));
        assert!(!output.contains("debug-session-token"));
    }

    #[test]
    fn test_credentials_expiration_serialize_as_rfc3339() {
        use time::OffsetDateTime;

        let c = Credentials {
            access_key: "ak".to_string(),
            secret_key: "sk12345678".to_string(),
            expiration: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        };

        let json = serde_json::to_string(&c).expect("serialize");
        assert!(
            json.contains('T') && (json.contains('Z') || json.contains("+00:00")),
            "Credentials expiration should be RFC3339; got: {}",
            json
        );
    }

    #[test]
    fn test_credentials_deserialize_minio_style_rfc3339_expiration() {
        let minio_style = r#"{"accessKey":"ak","secretKey":"sk12345678","expiration":"2025-03-07T12:00:00Z"}"#;
        let c: Credentials = serde_json::from_str(minio_style).expect("deserialize");
        assert_eq!(c.access_key, "ak");
        assert!(c.expiration.is_some());
    }
}
