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

use super::kv;
use rustfs_config::server_config::KVS;
use rustfs_config::{
    ENABLE_KEY, EnableState,
    oidc::{
        OIDC_ALLOWED_GROUPS, OIDC_ALLOWED_GROUPS_CLAIM, OIDC_CLAIM_NAME, OIDC_CLAIM_PREFIX, OIDC_CLIENT_ID, OIDC_CLIENT_SECRET,
        OIDC_CONFIG_URL, OIDC_DEFAULT_CLAIM_NAME, OIDC_DEFAULT_EMAIL_CLAIM, OIDC_DEFAULT_GROUPS_CLAIM, OIDC_DEFAULT_ROLES_CLAIM,
        OIDC_DEFAULT_SCOPES, OIDC_DEFAULT_USERNAME_CLAIM, OIDC_DISPLAY_NAME, OIDC_EMAIL_CLAIM, OIDC_GROUPS_CLAIM,
        OIDC_HIDE_FROM_UI, OIDC_ISSUER, OIDC_OTHER_AUDIENCES, OIDC_REDIRECT_URI, OIDC_REDIRECT_URI_DYNAMIC, OIDC_ROLE_POLICY,
        OIDC_ROLES_CLAIM, OIDC_SCOPES, OIDC_USERNAME_CLAIM,
    },
};
use std::sync::LazyLock;

/// Default KVS for OIDC identity provider settings.
pub static DEFAULT_IDENTITY_OPENID_KVS: LazyLock<KVS> = LazyLock::new(|| {
    KVS(vec![
        kv(ENABLE_KEY, EnableState::Off.to_string(), false),
        kv(OIDC_CONFIG_URL, "", false),
        kv(OIDC_ISSUER, "", false),
        kv(OIDC_CLIENT_ID, "", false),
        kv(OIDC_CLIENT_SECRET, "", true),
        kv(OIDC_SCOPES, OIDC_DEFAULT_SCOPES, false),
        kv(OIDC_OTHER_AUDIENCES, "", false),
        kv(OIDC_REDIRECT_URI, "", false),
        kv(OIDC_REDIRECT_URI_DYNAMIC, EnableState::On.to_string(), false),
        kv(OIDC_CLAIM_NAME, OIDC_DEFAULT_CLAIM_NAME, false),
        kv(OIDC_CLAIM_PREFIX, "", false),
        kv(OIDC_ROLE_POLICY, "", false),
        kv(OIDC_DISPLAY_NAME, "", false),
        kv(OIDC_GROUPS_CLAIM, OIDC_DEFAULT_GROUPS_CLAIM, false),
        kv(OIDC_ALLOWED_GROUPS, "", false),
        kv(OIDC_ALLOWED_GROUPS_CLAIM, "", false),
        kv(OIDC_ROLES_CLAIM, OIDC_DEFAULT_ROLES_CLAIM, false),
        kv(OIDC_EMAIL_CLAIM, OIDC_DEFAULT_EMAIL_CLAIM, false),
        kv(OIDC_USERNAME_CLAIM, OIDC_DEFAULT_USERNAME_CLAIM, false),
        kv(OIDC_HIDE_FROM_UI, EnableState::Off.to_string(), false),
    ])
});
