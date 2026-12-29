// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::{ProviderType, invalid};
use crate::admin::handlers::{
    admin_v5::valid_etag,
    bucket_settings_v5::{present_request_id, present_value},
    pagination_v5::valid_id,
};
use rustfs_iam::oidc::{OidcProviderConfig, OidcProviderValidationInput};
use rustfs_s3_types::{S3Result, s3_error};
use serde::{
    Deserialize, Serialize,
    de::{Error as _, MapAccess, Visitor},
};
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct CreateQuery {
    pub provider_id: String,
    #[serde(default, deserialize_with = "present_request_id")]
    pub request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct UpdateQuery {
    pub update_mask: String,
    #[serde(default, deserialize_with = "present_request_id")]
    pub request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct DeleteQuery {
    pub etag: String,
    #[serde(default, deserialize_with = "present_request_id")]
    pub request_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Create {
    pub provider_type: ProviderType,
    pub settings: Settings,
    #[serde(default, deserialize_with = "present_value")]
    pub credentials: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Update {
    pub name: String,
    pub etag: String,
    #[serde(default, deserialize_with = "present_value")]
    pub settings: Option<Settings>,
    #[serde(default, deserialize_with = "present_value")]
    pub credentials: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    pub enabled: Option<bool>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Revoke {
    #[serde(default, deserialize_with = "present_value")]
    pub principal: Option<String>,
    pub etag: String,
    pub reason: String,
    #[serde(default, deserialize_with = "present_request_id")]
    pub request_id: Option<String>,
}

impl Revoke {
    pub(super) fn target<'a>(&'a self, caller: &'a str) -> S3Result<&'a str> {
        if !valid_etag(&self.etag)
            || self.reason.trim().is_empty()
            || self.reason.len() > 256
            || self.reason.chars().any(char::is_control)
        {
            return Err(invalid());
        }
        let target = match self.principal.as_deref() {
            Some(name) => name.strip_prefix("users/").ok_or_else(invalid)?,
            None => caller,
        };
        valid_id(target).then_some(target).ok_or_else(invalid)
    }
}

impl Update {
    pub(super) fn validate(&self, id: &str, mask: &str) -> S3Result<()> {
        let mut expected = BTreeSet::new();
        if let Some(settings) = &self.settings {
            if settings.0.contains_key("enabled") {
                return Err(invalid());
            }
            expected.insert("settings");
        }
        if self.enabled.is_some() {
            expected.insert("enabled");
        }
        if self.credentials.is_some() {
            expected.insert("credentials");
        }
        if self.name != format!("identityProviders/oidc:{id}")
            || !valid_etag(&self.etag)
            || mask.split(',').any(|path| !expected.remove(path))
            || !expected.is_empty()
        {
            return Err(invalid());
        }
        Ok(())
    }
}

// Accept only the public camelCase settings. Credentials and provider identity
// have their own source of authority and cannot be smuggled into this map.
#[derive(Default, Serialize)]
pub(super) struct Settings(Map<String, Value>);

impl<'de> Deserialize<'de> for Settings {
    fn deserialize<D: serde::Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        struct Fields;
        impl<'de> Visitor<'de> for Fields {
            type Value = Settings;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an OIDC settings object")
            }

            fn visit_map<M: MapAccess<'de>>(self, mut input: M) -> Result<Settings, M::Error> {
                let mut values = Map::new();
                while let Some(key) = input.next_key::<String>()? {
                    let field = match key.as_str() {
                        "enabled" => "enabled",
                        "configUrl" => "config_url",
                        "issuer" => "issuer",
                        "clientId" => "client_id",
                        "scopes" => "scopes",
                        "otherAudiences" => "other_audiences",
                        "redirectUri" => "redirect_uri",
                        "redirectUriDynamic" => "redirect_uri_dynamic",
                        "claimName" => "claim_name",
                        "claimPrefix" => "claim_prefix",
                        "rolePolicy" => "role_policy",
                        "displayName" => "display_name",
                        "groupsClaim" => "groups_claim",
                        "allowedGroups" => "allowed_groups",
                        "allowedGroupsClaim" => "allowed_groups_claim",
                        "rolesClaim" => "roles_claim",
                        "emailClaim" => "email_claim",
                        "usernameClaim" => "username_claim",
                        "hideFromUi" => "hide_from_ui",
                        _ => return Err(M::Error::custom("unknown OIDC setting")),
                    };
                    let value = match field {
                        "enabled" | "redirect_uri_dynamic" | "hide_from_ui" => Value::Bool(input.next_value()?),
                        "scopes" | "other_audiences" | "allowed_groups" => {
                            let items: Vec<String> = input.next_value()?;
                            if items.iter().any(|item| item.trim().is_empty() || item.contains(',')) {
                                return Err(M::Error::custom("invalid list item"));
                            }
                            Value::from(items)
                        }
                        _ => Value::String(input.next_value()?),
                    };
                    if values.insert(field.to_owned(), value).is_some() {
                        return Err(M::Error::duplicate_field(field));
                    }
                }
                if values.is_empty() {
                    return Err(M::Error::custom("empty OIDC settings"));
                }
                Ok(Settings(values))
            }
        }
        decoder.deserialize_map(Fields)
    }
}

pub(in crate::admin::handlers::identity_providers_v5) fn effective_settings(provider: &OidcProviderConfig) -> Value {
    json!({
        "enabled": provider.enabled,
        "config_url": provider.config_url,
        "issuer": provider.issuer,
        "client_id": provider.client_id,
        "scopes": provider.scopes,
        "other_audiences": provider.other_audiences,
        "redirect_uri": provider.redirect_uri,
        "redirect_uri_dynamic": provider.redirect_uri_dynamic,
        "claim_name": provider.claim_name,
        "claim_prefix": provider.claim_prefix,
        "role_policy": provider.role_policy,
        "display_name": provider.display_name,
        "groups_claim": provider.groups_claim,
        "allowed_groups": provider.allowed_groups,
        "allowed_groups_claim": provider.allowed_groups_claim,
        "roles_claim": provider.roles_claim,
        "email_claim": provider.email_claim,
        "username_claim": provider.username_claim,
        "hide_from_ui": provider.hide_from_ui,
    })
}

impl Settings {
    pub(super) fn merge(
        self,
        current: Option<&OidcProviderConfig>,
        credentials: Option<String>,
        enabled: Option<bool>,
    ) -> S3Result<OidcProviderValidationInput> {
        if credentials.as_ref().is_some_and(|value| value.trim().is_empty()) {
            return Err(invalid());
        }
        let mut input = current.map(effective_settings).unwrap_or_else(|| json!({}));
        input.as_object_mut().ok_or_else(invalid)?.extend(self.0);
        let mut next: OidcProviderValidationInput = serde_json::from_value(input).map_err(|_| invalid())?;
        // A stored credential must never follow a changed issuer or client
        // unless the caller explicitly supplies its replacement.
        if let Some(current) = current
            && current.client_secret.is_some()
            && credentials.is_none()
            && (current.config_url != next.config_url || current.issuer != next.issuer || current.client_id != next.client_id)
        {
            return Err(s3_error!(PreconditionFailed));
        }
        if let Some(enabled) = enabled {
            next.enabled = enabled;
        }
        next.client_secret = credentials;
        Ok(next)
    }
}
