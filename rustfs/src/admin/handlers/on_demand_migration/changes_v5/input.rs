// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::bucket_settings_v5::{named_fields, present_value};
use crate::on_demand_migration::{
    AzureSourceConfig, FilterConfig, GcsSourceConfig, ON_DEMAND_MIGRATION_CONFIG_VERSION, PolicyConfig, Provider, SourceConfig,
    SourceCredentials, TlsConfig,
};
use rustfs_s3_types::s3_error;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Query {
    pub update_mask: String,
    #[serde(default)]
    pub validate_only: bool,
    pub request_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(remote = "Provider", rename_all = "SCREAMING_SNAKE_CASE")]
enum WireProvider {
    S3,
    Aws,
    Minio,
    Rustfs,
    R2,
    Gcs,
    Azure,
    GcsNative,
}

#[derive(Deserialize, Serialize)]
#[serde(remote = "PathStyle", rename_all = "SCREAMING_SNAKE_CASE")]
enum WireStyle {
    Auto,
    Path,
    Virtual,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SourceOptions {
    account: Option<String>,
    #[serde(default)]
    skip_tls_verify: bool,
    ca_cert_pem: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Source {
    #[serde(with = "WireProvider")]
    provider: Provider,
    endpoint: Option<String>,
    bucket: String,
    region: Option<String>,
    #[serde(default, with = "WireStyle")]
    path_style: PathStyle,
    #[serde(default, deserialize_with = "named_fields")]
    options: SourceOptions,
}

impl Source {
    fn into_config(self) -> S3Result<SourceConfig> {
        let azure = match (self.provider, self.options.account) {
            (Provider::Azure, Some(account)) => Some(AzureSourceConfig {
                account,
                account_key: None,
                sas_token: None,
            }),
            (Provider::Azure, None) | (_, Some(_)) => return Err(s3_error!(InvalidArgument)),
            (_, None) => None,
        };
        Ok(SourceConfig {
            provider: self.provider,
            endpoint: self.endpoint,
            bucket: self.bucket,
            region: self.region.unwrap_or_else(|| "us-east-1".to_owned()),
            path_style: self.path_style,
            tls: TlsConfig {
                skip_verify: self.options.skip_tls_verify,
                ca_cert_pem: self.options.ca_cert_pem,
            },
            credentials: None,
            azure,
            gcs: None,
        })
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Secrets {
    access_key: Option<String>,
    secret_key: Option<String>,
    session_token: Option<String>,
    account_key: Option<String>,
    sas_token: Option<String>,
    service_account_json: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(untagged)]
enum CredentialsChange {
    Clear(()),
    Set(#[serde(deserialize_with = "named_fields")] Secrets),
}

impl CredentialsChange {
    fn apply(self, source: &mut SourceConfig) -> S3Result<()> {
        source.credentials = None;
        source.gcs = None;
        if let Some(azure) = &mut source.azure {
            azure.account_key = None;
            azure.sas_token = None;
        }
        let Self::Set(input) = self else { return Ok(()) };
        match (
            source.provider,
            input.access_key,
            input.secret_key,
            input.session_token,
            input.account_key,
            input.sas_token,
            input.service_account_json,
        ) {
            (Provider::Azure, None, None, None, key, sas, None) if key.is_some() != sas.is_some() => {
                let azure = source.azure.as_mut().ok_or_else(|| s3_error!(InvalidArgument))?;
                azure.account_key = key;
                azure.sas_token = sas;
            }
            (Provider::GcsNative, None, None, None, None, None, Some(service_account_json)) => {
                source.gcs = Some(GcsSourceConfig { service_account_json });
            }
            (provider, Some(access_key), Some(secret_key), session_token, None, None, None) if !provider.is_native() => {
                source.credentials = Some(SourceCredentials {
                    access_key,
                    secret_key,
                    session_token,
                });
            }
            _ => return Err(s3_error!(InvalidArgument)),
        }
        Ok(())
    }
}

pub(super) fn configured(config: &OnDemandMigrationConfig) -> bool {
    let source = &config.source;
    source.credentials.is_some()
        || source.gcs.is_some()
        || source
            .azure
            .as_ref()
            .is_some_and(|azure| azure.account_key.is_some() || azure.sas_token.is_some())
}

fn object<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(decoder: D) -> Result<Option<T>, D::Error> {
    named_fields(decoder).map(Some)
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Update {
    name: String,
    pub etag: String,
    #[serde(default, deserialize_with = "present_value")]
    enabled: Option<bool>,
    #[serde(default, deserialize_with = "object")]
    source: Option<Source>,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    credentials: Option<CredentialsChange>,
    #[serde(default, deserialize_with = "object")]
    filter: Option<FilterConfig>,
    #[serde(default, deserialize_with = "object")]
    policy: Option<PolicyConfig>,
}

impl Update {
    pub fn validate(&self, bucket: &str, mask: &str) -> S3Result<()> {
        let mut expected = [
            ("enabled", self.enabled.is_some()),
            ("source", self.source.is_some()),
            ("credentials", self.credentials.is_some()),
            ("filter", self.filter.is_some()),
            ("policy", self.policy.is_some()),
        ];
        for name in mask.split(',') {
            let selected = expected
                .iter_mut()
                .find(|(field, selected)| field == &name && *selected)
                .ok_or_else(|| s3_error!(InvalidArgument, "updateMask must select each supplied field exactly once"))?;
            selected.1 = false;
        }
        if expected.iter().any(|(_, selected)| *selected) || self.name != format!("buckets/{bucket}/migration") {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(())
    }

    pub fn apply(self, current: Option<OnDemandMigrationConfig>) -> S3Result<OnDemandMigrationConfig> {
        let source = self.source.map(Source::into_config).transpose()?;
        let mut config = if let Some(mut current) = current {
            if let Some(source) = source {
                // Never forward retained credentials to a replacement endpoint.
                if configured(&current) && self.credentials.is_none() {
                    let mut old = current.source.clone();
                    CredentialsChange::Clear(()).apply(&mut old)?;
                    if old != source {
                        return Err(s3_error!(
                            InvalidArgument,
                            "supply or explicitly clear credentials when replacing a source"
                        ));
                    }
                } else {
                    current.source = source;
                }
            }
            current
        } else {
            OnDemandMigrationConfig {
                version: ON_DEMAND_MIGRATION_CONFIG_VERSION,
                enabled: true,
                source: source.ok_or_else(|| s3_error!(InvalidArgument, "the initial configuration requires a source"))?,
                filter: FilterConfig::default(),
                policy: PolicyConfig::default(),
            }
        };
        if let Some(credentials) = self.credentials {
            credentials.apply(&mut config.source)?;
        }
        if let Some(enabled) = self.enabled {
            config.enabled = enabled;
        }
        if let Some(filter) = self.filter {
            config.filter = filter;
        }
        if let Some(policy) = self.policy {
            config.policy = policy;
        }
        Ok(config)
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Reset {
    pub etag: String,
    #[serde(default, deserialize_with = "present_value")]
    pub request_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Start {
    pub etag: String,
    #[serde(default, deserialize_with = "present_value")]
    pub request_id: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    prefix: Option<String>,
    #[serde(default = "skip_by_default")]
    skip_existing: bool,
    #[serde(default)]
    dry_run: bool,
}

fn skip_by_default() -> bool {
    true
}

impl Start {
    pub fn request(&self) -> S3Result<BackfillRequest> {
        if self.prefix.as_ref().is_some_and(|v| v.len() > 1024 || v.contains('\0')) {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(BackfillRequest {
            prefix: self.prefix.clone().filter(|v| !v.is_empty()),
            skip_existing: if self.skip_existing {
                SkipExisting::Always
            } else {
                SkipExisting::EtagOrSize
            },
            dry_run: self.dry_run,
        })
    }
}
