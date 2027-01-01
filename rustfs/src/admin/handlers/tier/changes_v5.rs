// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! The configuration service owns backend probes, reference proofs and the
//! durable commit. No request credentials are written to an operation record.

use super::*;
use crate::admin::handlers::{
    admin_v5::{etag_mismatch, read_json_body_with_validated_query, read_limited_json_body, valid_etag},
    bucket_settings_v5::present_value,
    operation_claims_v5::{caller_digest, credential_digest},
    pagination_v5::parse_query,
    tier_lists_v5::{public_endpoint, tier_etag},
    upload_v5::{canonical_id, request_id, request_id_reused},
};
use crate::admin::runtime_sources::{AppContext, current_token_signing_key};
use crate::admin::utils::owned_json_response;
use crate::storage::helper::spawn_detached_mutation_owner;
use crate::storage::storage_api::ecstore_error::Error as StorageError;
use rustfs_s3_types::s3_error;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

mod receipt;
pub(in crate::admin::handlers) use receipt::{get, list_ids, visible};

pub(in crate::admin::handlers) struct CreateTierV5Handler;
pub(in crate::admin::handlers) struct UpdateTierV5Handler;
pub(in crate::admin::handlers) struct DeleteTierV5Handler;
pub(in crate::admin::handlers) struct ClearTiersV5Handler;
pub(in crate::admin::handlers) struct CancelTierMutationV5Handler;
pub(in crate::admin::handlers) struct RetryTierCleanupV5Handler;

const BODY_LIMIT: usize = 128 * 1024;

fn invalid() -> S3Error {
    s3_error!(InvalidArgument)
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn proof_stalled() -> S3Error {
    let mut error = S3Error::new(S3ErrorCode::Custom("TierProofStalled".into()));
    error.set_status_code(StatusCode::SERVICE_UNAVAILABLE);
    error
}

fn credentials_rejected() -> S3Error {
    let mut error = S3Error::new(S3ErrorCode::Custom("TierInvalidCredentials".into()));
    error.set_status_code(StatusCode::BAD_REQUEST);
    error
}

fn conflict(code: &'static str) -> S3Error {
    let mut error = S3Error::new(S3ErrorCode::Custom(code.into()));
    error.set_status_code(StatusCode::CONFLICT);
    error
}

async fn authorize(req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<[u8; 32]> {
    if store.id.is_nil() || !object_store_from_envelope(req.envelope()).is_some_and(|live| Arc::ptr_eq(&live, store)) {
        return Err(unavailable());
    }
    let credentials = authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::SetTierAction)]).await?;
    Ok(credential_digest(&credentials))
}

async fn context(req: &AdminRequest) -> S3Result<Arc<AppContext>> {
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    authorize(req, &app.object_store()).await?;
    Ok(app)
}

fn name(tier: &str) -> String {
    format!("tiers/{}", urlencoding::encode(tier))
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Source {
    provider: String,
    #[serde(default)]
    endpoint: String,
    bucket: String,
    #[serde(default)]
    prefix: String,
    #[serde(default)]
    region: String,
    #[serde(default)]
    options: SourceOptions,
}

#[derive(Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SourceOptions {
    #[serde(default)]
    storage_class: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Secrets {
    #[serde(default)]
    access_key: String,
    #[serde(default)]
    secret_key: String,
    #[serde(default)]
    creds: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Create {
    source: Source,
    credentials: Secrets,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    force: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CreateQuery {
    tier_id: String,
    #[serde(default)]
    validate_only: bool,
    request_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Update {
    name: String,
    etag: String,
    #[serde(default, deserialize_with = "present_value")]
    source: Option<Source>,
    #[serde(default, deserialize_with = "present_value")]
    credentials: Option<Secrets>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UpdateQuery {
    update_mask: String,
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DeleteQuery {
    etag: String,
    #[serde(default)]
    force: bool,
    request_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Reference {
    name: String,
    etag: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Clear {
    tiers: Vec<Reference>,
    confirm: bool,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

impl Create {
    fn config(self, tier: &str) -> S3Result<TierConfig> {
        reads_v5::check_tier(tier)?;
        let Self { source, credentials, .. } = self;
        if source.bucket.trim().is_empty()
            || (!source.options.storage_class.is_empty()
                && !matches!(source.provider.as_str(), "s3" | "rustfs" | "azure" | "gcs"))
            || public_endpoint(source.endpoint.clone()) != source.endpoint
            || !matches!(
                source.provider.as_str(),
                "s3" | "rustfs" | "minio" | "aliyun" | "gcs" | "r2" | "wasabi" | "azure" | "tencent" | "huaweicloud"
            )
        {
            return Err(invalid());
        }
        let mut backend = json!({
            "name": tier, "endpoint": source.endpoint, "bucket": source.bucket, "prefix":source.prefix,
            "region":source.region, "storageClass":source.options.storage_class
        });
        if source.provider == "gcs" {
            if credentials.creds.is_empty() || !credentials.access_key.is_empty() || !credentials.secret_key.is_empty() {
                return Err(invalid());
            }
            backend["creds"] = json!(credentials.creds);
        } else {
            if credentials.access_key.is_empty() || credentials.secret_key.is_empty() || !credentials.creds.is_empty() {
                return Err(invalid());
            }
            backend["accessKey"] = json!(credentials.access_key);
            backend["secretKey"] = json!(credentials.secret_key);
        }
        let mut payload = json!({"type":source.provider,"name":tier});
        payload[source.provider.as_str()] = backend;
        let mut config: TierConfig = serde_json::from_value(payload).map_err(|_| invalid())?;
        normalize_add_tier_payload_name(&mut config)?;
        Ok(config)
    }
}

fn source(config: &TierConfig) -> Source {
    Source {
        provider: config.tier_type.as_lowercase(),
        endpoint: public_endpoint(config.endpoint()),
        bucket: config.bucket(),
        prefix: config.prefix(),
        region: config.region(),
        options: SourceOptions {
            storage_class: config
                .s3
                .as_ref()
                .map(|p| &p.storage_class)
                .or_else(|| config.rustfs.as_ref().map(|p| &p.storage_class))
                .or_else(|| config.azure.as_ref().map(|p| &p.storage_class))
                .or_else(|| config.gcs.as_ref().map(|p| &p.storage_class))
                .cloned()
                .unwrap_or_default(),
        },
    }
}

fn render(config: &TierConfig, etag: Option<String>) -> Value {
    let mut view = json!({
        "name":name(&config.name),
        "source":source(config),
        "credentialsConfigured":true,
        "state":if etag.is_some() {"ACTIVE"} else {"VALIDATED"}
    });
    if let Some(tag) = etag {
        view["etag"] = json!(tag);
    }
    view
}

fn update_error(err: TierConfigUpdateError) -> S3Error {
    match err {
        TierConfigUpdateError::StaleRevision => etag_mismatch(),
        TierConfigUpdateError::Mutation(err) if err.code == ERR_TIER_INVALID_CREDENTIALS.code => credentials_rejected(),
        TierConfigUpdateError::Mutation(err) if err.code == ERR_TIER_ALREADY_EXISTS.code => conflict("TierAlreadyExists"),
        TierConfigUpdateError::Mutation(err) if err.code == ERR_TIER_NOT_FOUND.code => s3_error!(NoSuchKey),
        // The final reference proof runs during publication, after the initial backend checks.
        TierConfigUpdateError::Mutation(err) | TierConfigUpdateError::Publish(err)
            if err.code == ERR_TIER_BACKEND_NOT_EMPTY.code || err.code == ERR_TIER_BACKEND_IN_USE.code =>
        {
            conflict("TierInUse")
        }
        TierConfigUpdateError::Publish(err) if err.code == "TierProofStalled" => proof_stalled(),
        TierConfigUpdateError::Publish(err) if err.code == "TierMutationCancelled" => conflict("TierMutationCancelled"),
        TierConfigUpdateError::Mutation(err) if err.status_code.is_client_error() => invalid(),
        // Provider errors can contain remote URLs and credential diagnostics.
        _ => unavailable(),
    }
}

#[derive(Deserialize, Serialize, PartialEq, Eq, Clone, Copy)]
enum MethodKind {
    Create,
    Update,
    Delete,
    Clear,
    Retry,
    Cancel,
}

impl MethodKind {
    fn operation(self) -> bool {
        matches!(self, Self::Delete | Self::Clear | Self::Retry)
    }
}

enum Change {
    Add(Box<TierConfig>, bool),
    Edit(String, Box<Update>),
    Remove(Vec<Reference>, bool),
    Proof(String, Uuid, String),
}

fn validate_refs(refs: &[Reference]) -> S3Result<()> {
    let mut names = HashSet::new();
    if refs.is_empty()
        || refs.len() > 100
        || refs
            .iter()
            .any(|item| !item.name.starts_with("tiers/") || !valid_etag(&item.etag) || !names.insert(&item.name))
    {
        return Err(invalid());
    }
    Ok(())
}

fn verify(configs: &[TierConfig], deployment: Uuid, revision: [u8; 32], resource: &str, tag: &str) -> S3Result<usize> {
    let index = configs
        .iter()
        .position(|config| name(&config.name) == resource)
        .ok_or_else(|| s3_error!(NoSuchKey))?;
    if tier_etag(deployment, &configs[index].name, revision) != tag {
        return Err(etag_mismatch());
    }
    Ok(index)
}

impl Update {
    fn validate(&self, tier: &str, mask: &str) -> S3Result<()> {
        let fields = mask.split(',').collect::<Vec<_>>();
        if self.name != name(tier)
            || !valid_etag(&self.etag)
            || fields.len() != usize::from(self.credentials.is_some()) + usize::from(self.source.is_some())
            || fields.contains(&"credentials") != self.credentials.is_some()
            || fields.contains(&"source") != self.source.is_some()
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn edit(self, current: &TierConfig) -> S3Result<TierCreds> {
        // A credential refresh cannot redirect existing remote references or
        // forward previously stored credentials to a different destination.
        if self.source.is_some_and(|wanted| wanted != source(current)) {
            return Err(invalid());
        }
        let Some(secrets) = self.credentials else { return Ok(TierCreds::default()) };
        let gcs = matches!(current.tier_type, TierType::GCS);
        let has_key_pair = !secrets.access_key.is_empty() && !secrets.secret_key.is_empty();
        let valid = if gcs {
            !secrets.creds.is_empty() && secrets.access_key.is_empty() && secrets.secret_key.is_empty()
        } else {
            has_key_pair && secrets.creds.is_empty()
        };
        if !valid {
            return Err(invalid());
        }
        Ok(TierCreds {
            access_key: secrets.access_key,
            secret_key: secrets.secret_key,
            creds_json: secrets.creds.into_bytes(),
            ..Default::default()
        })
    }
}

impl Change {
    async fn perform(self, app: &AppContext, kind: MethodKind) -> S3Result<Value> {
        let store = app.object_store();
        let handle = app.tier_config().handle();
        let target = match self {
            Self::Add(config, force) => {
                let tier = config.name.clone();
                TierConfigMgr::add_and_save(&handle, store.clone(), *config, force)
                    .await
                    .map_err(update_error)?;
                tier
            }
            Self::Edit(tier, input) => {
                let (rows, stamp) = TierConfigMgr::list_with_revision(store.clone())
                    .await
                    .map_err(|_| unavailable())?;
                let revision = stamp.ok_or_else(etag_mismatch)?;
                let index = verify(&rows, store.id, revision, &input.name, &input.etag)?;
                let secrets = (*input).edit(&rows[index])?;
                TierConfigMgr::edit_if_current(&handle, store.clone(), &tier, secrets, revision)
                    .await
                    .map_err(update_error)?;
                tier
            }
            Self::Proof(tier, id, etag) => {
                let proof = TierConfigMgr::proof_mutation(store.clone(), &tier, Some(id), false)
                    .await
                    .map_err(|err| {
                        if err.status_code == StatusCode::NOT_FOUND {
                            s3_error!(NoSuchKey)
                        } else {
                            unavailable()
                        }
                    })?;
                let observed = reads_v5::mutation(store.id, &tier, id, proof.phase());
                if observed["etag"] != etag {
                    return Err(etag_mismatch());
                }
                if kind == MethodKind::Retry {
                    // Only the cleanup scan is retried. The original proof
                    // remains terminal and is never reported as committed.
                    TierConfigMgr::retry_failed_cleanup(store, &tier, id)
                        .await
                        .map_err(update_error)?;
                    return Ok(observed);
                }
                if proof.phase() != "SCANNING" {
                    return Err(etag_mismatch());
                }
                let next = TierConfigMgr::proof_mutation(store.clone(), &tier, Some(id), true)
                    .await
                    .map_err(|err| {
                        if err.status_code.is_client_error() {
                            etag_mismatch()
                        } else {
                            unavailable()
                        }
                    })?;
                return Ok(reads_v5::mutation(store.id, &tier, id, next.phase()));
            }
            Self::Remove(refs, force) => {
                let (rows, stamp) = TierConfigMgr::list_with_revision(store.clone())
                    .await
                    .map_err(|_| unavailable())?;
                let revision = stamp.ok_or_else(etag_mismatch)?;
                let names = refs
                    .iter()
                    .map(|item| {
                        let index = verify(&rows, store.id, revision, &item.name, &item.etag)?;
                        Ok(rows[index].name.clone())
                    })
                    .collect::<S3Result<Vec<_>>>()?;
                TierConfigMgr::remove_if_current_with_force(&handle, store, names, revision, force)
                    .await
                    .map_err(update_error)?;
                spawn_transition_tier_config_propagation("remove_tier");
                return Ok(if kind == MethodKind::Clear {
                    json!({"completed":refs.len().to_string(),"failed":"0","failures":[]})
                } else {
                    json!({})
                });
            }
        };
        spawn_transition_tier_config_propagation("save_tier");
        let deployment = store.id;
        let snapshot = TierConfigMgr::directory_snapshot(store, current_token_signing_key().as_deref())
            .await
            .map_err(|_| unavailable())?;
        let row = snapshot
            .configs
            .iter()
            .find(|config| config.name == target)
            .ok_or_else(unavailable)?;
        let mut view = render(row, Some(tier_etag(deployment, &row.name, snapshot.revision.ok_or_else(unavailable)?)));
        if let Some(stamp) = snapshot.credential_etags.get(&row.name) {
            view["credentialEtag"] = json!(stamp);
        }
        Ok(view)
    }
}

async fn commit(
    req: AdminRequest,
    app: Arc<AppContext>,
    kind: MethodKind,
    id: Option<Uuid>,
    digest: [u8; 32],
    change: Change,
) -> S3Result<AdminResponse> {
    let result = spawn_detached_mutation_owner(async move {
        let store = app.object_store();
        let owner = authorize(&req, &store).await?;
        let key = receipt::Key::new(store.id, owner, id.unwrap_or_else(Uuid::new_v4));
        if let Some((old, _)) = key.read(&store).await? {
            return old.replay(kind, digest);
        }
        let claim = receipt::Record::new(key, kind, digest);
        let token = claim.admit(&store).await?;
        key.check_owner(&req, &store).await?;
        let output = change.perform(&app, kind).await;
        let value = claim.finish(&store, token, output).await?;
        key.check_owner(&req, &store).await?;
        Ok(value)
    })
    .await
    .map_err(|_| unavailable())??;
    owned_json_response(
        if result.get("done") == Some(&Value::Bool(false)) {
            StatusCode::ACCEPTED
        } else {
            StatusCode::OK
        },
        &result,
    )
}

fn digest(input: &impl Serialize) -> S3Result<[u8; 32]> {
    let encoded = serde_json::to_vec(input).map_err(|_| invalid())?;
    Ok(Sha256::digest(&encoded).into())
}

#[async_trait::async_trait]
impl Operation for CreateTierV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = context(&req).await?;
        let query: CreateQuery = parse_query(req.uri().query())?;
        let id = request_id(query.request_id.as_deref())?;
        let input: Create = read_json_body_with_validated_query(&mut req, BODY_LIMIT).await?;
        let digest = digest(&(id, &query.tier_id, &input))?;
        let force = input.force.unwrap_or_default();
        let config = input.config(&query.tier_id)?;
        if query.validate_only {
            let row = TierConfigMgr::validate_add_with_force(app.object_store(), config, force)
                .await
                .map_err(update_error)?;
            authorize(&req, &app.object_store()).await?;
            return owned_json_response(StatusCode::OK, &render(&row, None));
        }
        commit(req, app, MethodKind::Create, id, digest, Change::Add(Box::new(config), force)).await
    }
}

#[async_trait::async_trait]
impl Operation for UpdateTierV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = context(&req).await?;
        let query: UpdateQuery = parse_query(req.uri().query())?;
        let id = request_id(query.request_id.as_deref())?;
        let tier = tier_mutation_name(&params)?;
        reads_v5::check_tier(&tier)?;
        let input: Update = read_json_body_with_validated_query(&mut req, BODY_LIMIT).await?;
        input.validate(&tier, &query.update_mask)?;
        let digest = digest(&(id, &input))?;
        commit(req, app, MethodKind::Update, id, digest, Change::Edit(tier, Box::new(input))).await
    }
}

fn removal_digest(refs: &[Reference], force: bool) -> S3Result<[u8; 32]> {
    // Keep pre-existing non-forced request receipts replayable.
    if force { digest(&(refs, true)) } else { digest(&refs) }
}

#[async_trait::async_trait]
impl Operation for DeleteTierV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = context(&req).await?;
        if !req.body_is_known_empty() {
            return Err(invalid());
        }
        let query: DeleteQuery = parse_query(req.uri().query())?;
        let id = request_id(query.request_id.as_deref())?;
        let tier = tier_mutation_name(&params)?;
        reads_v5::check_tier(&tier)?;
        let refs = vec![Reference {
            name: name(&tier),
            etag: query.etag,
        }];
        validate_refs(&refs)?;
        let binding = removal_digest(&refs, query.force)?;
        commit(req, app, MethodKind::Delete, id, binding, Change::Remove(refs, query.force)).await
    }
}

#[async_trait::async_trait]
impl Operation for ClearTiersV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = context(&req).await?;
        let input: Clear = read_limited_json_body(&mut req, 64 * 1024).await?;
        if !input.confirm {
            return Err(invalid());
        }
        validate_refs(&input.tiers)?;
        let id = request_id(input.request_id.as_deref())?;
        commit(req, app, MethodKind::Clear, id, digest(&input.tiers)?, Change::Remove(input.tiers, false)).await
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ProofRequest {
    #[serde(default, deserialize_with = "present_value")]
    mutation_id: Option<String>,
    etag: String,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

async fn proof_change(mut req: AdminRequest, params: Params<'_, '_>, kind: MethodKind) -> S3Result<AdminResponse> {
    let app = context(&req).await?;
    let tier = tier_mutation_name(&params)?;
    reads_v5::check_tier(&tier)?;
    let input: ProofRequest = read_limited_json_body(&mut req, 16 * 1024).await?;
    let raw = match (kind, input.mutation_id.as_deref(), params.get("mutation")) {
        (MethodKind::Cancel, None, Some(raw)) | (MethodKind::Retry, Some(raw), None) => raw,
        _ => return Err(invalid()),
    };
    let mutation = parse_tier_mutation_id(raw)?;
    if mutation.is_nil() || mutation.to_string() != raw || !valid_etag(&input.etag) {
        return Err(invalid());
    }
    let id = request_id(input.request_id.as_deref())?;
    let digest = digest(&(&tier, mutation, &input.etag))?;
    commit(req, app, kind, id, digest, Change::Proof(tier, mutation, input.etag)).await
}

#[async_trait::async_trait]
impl Operation for CancelTierMutationV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        proof_change(req, params, MethodKind::Cancel).await
    }
}

#[async_trait::async_trait]
impl Operation for RetryTierCleanupV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        proof_change(req, params, MethodKind::Retry).await
    }
}

#[cfg(test)]
mod tests;
