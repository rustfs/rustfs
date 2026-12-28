// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read-only projections never initiate discovery, validation or LDAP binds.

pub(super) mod writes;

use super::iam_directory_v5::{DirectoryRequest, member, name};
use super::idp_compat::ldap_config_entries;
use super::pagination_v5::{DirectoryPage, parse_query, valid_id};
use super::plugins_instances::reads_v5::revision_key;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::storage_api::config::read_optional_admin_server_config;
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use matchit::Params;
use rustfs_config::server_config::Config;
use rustfs_iam::oidc::{OidcProviderConfigSource, load_oidc_config_snapshot};
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3Result, s3_error};
use rustfs_utils::crypto::{HmacSha256, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use uuid::Uuid;
use zeroize::Zeroizing;

const COLLECTION: &str = "identityProviders";

pub(super) struct ListIdentityProvidersV5Handler;
pub(super) struct GetIdentityProviderV5Handler;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "UPPERCASE")]
enum ProviderType {
    Ldap,
    Oidc,
}

impl ProviderType {
    fn from_key(key: &str) -> S3Result<Self> {
        match key.split_once(':') {
            Some(("ldap", id)) if valid_id(id) => Ok(Self::Ldap),
            Some(("oidc", id)) if valid_id(id) => Ok(Self::Oidc),
            _ => Err(s3_error!(InvalidArgument, "invalid identity provider ID")),
        }
    }

    fn key(self, id: &str) -> S3Result<String> {
        if !valid_id(id) {
            return Err(s3_error!(ServiceUnavailable));
        }
        let prefix = match self {
            Self::Ldap => "ldap",
            Self::Oidc => "oidc",
        };
        Ok(format!("{prefix}:{id}"))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    provider_type: Option<ProviderType>,
    page_size: Option<String>,
    page_token: Option<String>,
}

fn selection(query: Option<&str>) -> S3Result<(Option<ProviderType>, DirectoryPage)> {
    let query: Query = parse_query(query)?;
    let page = DirectoryPage::new(COLLECTION, None, false, query.page_size.as_deref(), query.page_token)?;
    Ok((query.provider_type, page))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct IdentityProvider {
    name: String,
    provider_type: ProviderType,
    enabled: bool,
    credentials_configured: bool,
    settings: Settings,
    #[serde(skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
}

// No generic KVS serialization. An effective provider may come entirely from
// the environment, so the server-config object's generation is not its etag.
#[derive(Serialize)]
#[serde(untagged)]
enum Settings {
    Ldap {},
    #[serde(rename_all = "camelCase")]
    Oidc {
        source: &'static str,
        display_name: String,
        hide_from_ui: bool,
        redirect_uri_dynamic: bool,
    },
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ListIdentityProvidersResponse {
    identity_providers: Vec<IdentityProvider>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

async fn authorized_request(req: &AdminRequest) -> S3Result<DirectoryRequest<'_>> {
    let request = DirectoryRequest::resolve(req).await?;
    request.require(AdminAction::ServerInfoAdminAction, None).await?;
    Ok(request)
}

async fn directory(
    request: &DirectoryRequest<'_>,
    provider_type: Option<ProviderType>,
) -> S3Result<BTreeMap<String, IdentityProvider>> {
    // Avoid the legacy loader that initializes a missing config on the first node.
    let snapshot = read_optional_admin_server_config(request.context()?.object_store())
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    let app = request.context()?;
    let revision = Revision {
        deployment: app.object_store().id,
        generation: snapshot.as_ref().and_then(|read| read.generation),
        key: &revision_key(app)?,
    };
    project_at(snapshot.as_ref().map(|read| &read.config), provider_type, Some(&revision))
}

struct Revision<'a> {
    deployment: Uuid,
    generation: Option<Uuid>,
    key: &'a [u8],
}

fn binding(key: &[u8], domain: &[u8], value: &impl Serialize) -> S3Result<[u8; 32]> {
    let unavailable = || s3_error!(ServiceUnavailable);
    let mut mac = <HmacSha256 as KeyInit>::new_from_slice(key).map_err(|_| unavailable())?;
    mac.update(domain);
    mac.update(&Zeroizing::new(serde_json::to_vec(value).map_err(|_| unavailable())?));
    Ok(mac.finalize().into_bytes().into())
}

impl Revision<'_> {
    fn tag(&self, id: &str, source: &str, effective: &impl Serialize) -> S3Result<String> {
        let digest = binding(
            self.key,
            b"rustfs.admin.v5.identity-provider.v1",
            &(self.deployment, self.generation, id, source, effective),
        )?;
        Ok(format!("\"{}\"", faster_hex::hex_string(&digest)))
    }
}

#[cfg(test)]
fn project(config: Option<&Config>, provider_type: Option<ProviderType>) -> S3Result<BTreeMap<String, IdentityProvider>> {
    project_at(config, provider_type, None)
}

fn project_at(
    config: Option<&Config>,
    provider_type: Option<ProviderType>,
    revision: Option<&Revision<'_>>,
) -> S3Result<BTreeMap<String, IdentityProvider>> {
    let mut rows = BTreeMap::new();
    if provider_type != Some(ProviderType::Oidc) {
        for (id, enabled, kvs) in ldap_config_entries(config) {
            let key = ProviderType::Ldap.key(id)?;
            let row = IdentityProvider {
                name: name(COLLECTION, &key),
                provider_type: ProviderType::Ldap,
                enabled,
                credentials_configured: kvs
                    .0
                    .iter()
                    .find(|kv| kv.key == "lookup_bind_password")
                    .is_some_and(|kv| !kv.value.trim().is_empty()),
                settings: Settings::Ldap {},
                etag: revision.map(|rev| rev.tag(&key, "LDAP", &kvs.0)).transpose()?,
            };
            rows.insert(key, row);
        }
    }
    if provider_type != Some(ProviderType::Ldap) {
        // Use the same effective, environment-over-persisted configuration as
        // v3, including disabled entries and the default provider alias.
        for provider in load_oidc_config_snapshot(config).into_providers() {
            let config = provider.config;
            let key = ProviderType::Oidc.key(&config.id)?;
            let source = match provider.source {
                OidcProviderConfigSource::Env => "ENV",
                OidcProviderConfigSource::Persisted => "PERSISTED",
            };
            // Bind hidden configuration too, including environment-only providers
            // which may have no persistent generation at all.
            let etag = revision
                .map(|rev| {
                    rev.tag(
                        &key,
                        source,
                        &(
                            writes::input::effective_settings(&config),
                            config.client_secret.as_deref(),
                            config.enabled,
                        ),
                    )
                })
                .transpose()?;
            let row = IdentityProvider {
                name: name(COLLECTION, &key),
                provider_type: ProviderType::Oidc,
                enabled: config.enabled,
                credentials_configured: config.client_secret.as_deref().is_some_and(|v| !v.trim().is_empty()),
                etag,
                settings: Settings::Oidc {
                    source,
                    display_name: config.display_name,
                    hide_from_ui: config.hide_from_ui,
                    redirect_uri_dynamic: config.redirect_uri_dynamic,
                },
            };
            rows.insert(key, row);
        }
    }
    Ok(rows)
}

#[async_trait::async_trait]
impl Operation for ListIdentityProvidersV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let request = authorized_request(&req).await?;
        let (provider_type, page) = selection(req.uri().query())?;
        let rows = directory(&request, provider_type).await?;
        let (identity_providers, next_page_token) = page.select(&req, "ListIdentityProviders", &provider_type, rows)?;
        request.context()?;
        owned_json_response(
            StatusCode::OK,
            &ListIdentityProvidersResponse {
                identity_providers,
                next_page_token,
            },
        )
    }
}

#[async_trait::async_trait]
impl Operation for GetIdentityProviderV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let request = authorized_request(&req).await?;
        let key = member(&req, COLLECTION)?;
        let provider_type = ProviderType::from_key(&key)?;
        let rows = directory(&request, Some(provider_type)).await?;
        request.context()?;
        let row = rows.get(&key).ok_or_else(|| s3_error!(NoSuchResource))?;
        owned_json_response(StatusCode::OK, row)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use rustfs_config::server_config::KVS;
    use serde_json::json;

    #[test]
    fn golden_v5_oidc_config() {
        let mut kvs = KVS::new();
        for (key, value) in [
            ("enable", "true"),
            ("config_url", "https://idp.example.com/realms/rustfs/.well-known/openid-configuration"),
            ("client_id", "rustfs-console"),
            ("client_secret", "fixture-only"),
            ("display_name", "Corporate SSO"),
            ("hide_from_ui", "true"),
            ("redirect_uri_dynamic", "true"),
        ] {
            kvs.insert(key.into(), value.into());
        }
        let mut config = Config::new();
        config
            .0
            .entry("identity_openid".into())
            .or_default()
            .insert("corp_sso".into(), kvs);
        let providers = project(Some(&config), Some(ProviderType::Oidc)).expect("OIDC projection");
        let row = &providers["oidc:corp_sso"];
        assert!(matches!(&row.settings, Settings::Oidc { source: "PERSISTED", .. }));
        assert!(!serde_json::to_string(row).unwrap().contains("fixture-only"));
        super::super::assert_v5_golden("oidc_config.json", row);
    }

    #[test]
    fn provider_selection_is_strict_and_scoped_by_type() {
        assert_eq!(selection(None).unwrap().0, None);
        assert_eq!(selection(Some("providerType=OIDC&pageSize=0")).unwrap().0, Some(ProviderType::Oidc));
        assert_eq!(selection(Some("providerType=LDAP")).unwrap().0, Some(ProviderType::Ldap));
        for raw in [
            "providerType=",
            "providerType=openid",
            "providerType=ldap",
            "providerType=OIDC&providerType=OIDC",
            "providerType=LDAP&%70roviderType=OIDC",
            "providerType=%ff",
            "pageSize=-1",
            "pageToken=x&pageToken=y",
            "filter=name",
            "view=BASIC",
            "providerType=LDAP&",
        ] {
            assert!(selection(Some(raw)).is_err(), "{raw}");
        }
        for key in [
            "ldap",
            "LDAP:x",
            "oidc:",
            "oidc:.",
            "ldap:..",
            "ldap:a/b",
            "ldap:a\\b",
            "unknown:a",
        ] {
            assert!(ProviderType::from_key(key).is_err(), "{key}");
        }
    }

    #[test]
    fn ldap_compatibility_uses_only_the_recognized_password_field() {
        let mut config = Config::new();
        let instances = config.0.entry("identity_ldap".to_owned()).or_default();
        for (id, password) in [("_", "  "), ("directory", "test-bind-password")] {
            let mut kvs = KVS::new();
            kvs.insert("lookup_bind_password".into(), password.into());
            kvs.insert("bind_password".into(), "unknown-setting".into());
            kvs.insert("lookup_bind_dn".into(), "private-dn".into());
            kvs.insert("enable".into(), "true".into());
            instances.insert(id.into(), kvs);
        }
        let rows = project(Some(&config), Some(ProviderType::Ldap)).unwrap();
        assert!(!rows["ldap:_"].credentials_configured);
        assert_eq!(
            serde_json::to_value(&rows["ldap:directory"]).unwrap(),
            json!({
                "name":"identityProviders/ldap:directory", "providerType":"LDAP",
                "enabled":true, "credentialsConfigured":true, "settings":{}
            })
        );
    }

    proptest! {
        #[test]
        fn provider_keys_preserve_the_exact_id(raw in ".{0,128}") {
            for kind in [ProviderType::Ldap, ProviderType::Oidc] {
                if valid_id(&raw) {
                    let key = kind.key(&raw).unwrap();
                    prop_assert_eq!(ProviderType::from_key(&key).unwrap(), kind);
                    prop_assert_eq!(key.split_once(':').unwrap().1, raw.as_str());
                } else {
                    prop_assert!(kind.key(&raw).is_err());
                }
            }
        }

        #[test]
        fn provider_filter_never_accepts_other_enums(raw in ".{0,64}") {
            let value = percent_encoding::utf8_percent_encode(&raw, percent_encoding::NON_ALPHANUMERIC);
            let query = format!("providerType={value}");
            prop_assert_eq!(selection(Some(&query)).is_ok(), matches!(raw.as_str(), "OIDC" | "LDAP"));
        }
    }
}
