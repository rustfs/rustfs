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

mod binding;
mod error;
mod mapper;
mod model;
mod profile;
mod provider;
mod transaction;

/// Lifetime of a pending Console authorization, including its browser state cookie.
pub const CONSOLE_AUTH_STATE_TTL_SECS: u64 = 300;

pub use binding::FederatedSessionBinding;
pub use error::{FederatedSessionBindingError, FederationError, Result};
pub(crate) use mapper::FederatedAuthorizationRule;
#[cfg(test)]
pub(crate) use mapper::FederatedAuthorizationRuleRef;
#[cfg(any(test, feature = "test-util"))]
pub use mapper::test_support::FederatedAuthorizationFixture;
pub use mapper::{CoreFederatedAuthorizationMapper, FederatedAuthorization, FederatedAuthorizationRules};
pub use model::{
    ConsoleSession, FederatedLoginSession, FederatedProviderRef, FederatedSession, FederatedSessionTransaction,
    OIDC_VIRTUAL_PARENT_CLAIM, VerifiedFederatedIdentity, VerifiedLogout,
};
pub(crate) use model::{FederatedClaims, OpaqueLogoutContinuation};
pub use profile::{FederatedProfile, OIDC_PROFILE_CLAIM};
pub(crate) use provider::{FederatedProviderQuery, StandardOidcAuthentication, VerifiedFederatedCodeExchange};
pub use provider::{FederatedProviderView, FederatedRedirectPolicy};
pub use transaction::FederatedIdentityService;
