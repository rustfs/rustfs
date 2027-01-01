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

use super::account::SetUserSecretKeyHandler;
use super::user::{AddUser, GetUserInfo, ListUsers, RemoveUser, SetUserStatus};
use crate::{
    admin::router::{AdminOperation, S3Router},
    server::ADMIN_PREFIX,
};
use hyper::Method;

pub fn register_user_lifecycle_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    for (method, path, operation) in [
        (Method::GET, "/v3/list-users", AdminOperation(&ListUsers {})),
        (Method::GET, "/v3/user-info", AdminOperation(&GetUserInfo {})),
        (Method::DELETE, "/v3/remove-user", AdminOperation(&RemoveUser {})),
        (Method::PUT, "/v3/add-user", AdminOperation(&AddUser {})),
        (Method::PUT, "/v3/set-user-status", AdminOperation(&SetUserStatus {})),
        (Method::PUT, "/v3/set-user-secret-key", AdminOperation(&SetUserSecretKeyHandler {})),
    ] {
        r.insert(method, &format!("{ADMIN_PREFIX}{path}"), operation)?;
    }
    Ok(())
}
