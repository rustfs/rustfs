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

use std::sync::Arc;

pub(crate) use crate::config::com::{
    delete_config, read_config, read_config_limited_preserve_empty,
    read_config_limited_preserve_empty_with_metadata_opts as read_config_limited_preserve_empty_with_metadata,
    read_config_with_metadata, save_config, save_config_with_opts, save_config_with_opts_quiet,
};
use crate::disk::RUSTFS_META_BUCKET;
use crate::error::{Error, Result};
use crate::object_api::ObjectOptions;
use crate::storage_api_contracts::object::{EcstoreObjectOperations, HTTPPreconditions};

pub(crate) async fn delete_config_if_match<S>(api: Arc<S>, file: &str, etag: &str) -> Result<()>
where
    S: EcstoreObjectOperations,
{
    delete_config_if_match_with_opts(api, file, etag, ObjectOptions::default()).await
}

pub(crate) async fn delete_config_if_match_with_opts<S>(
    api: Arc<S>,
    file: &str,
    etag: &str,
    mut options: ObjectOptions,
) -> Result<()>
where
    S: EcstoreObjectOperations,
{
    options.http_preconditions = Some(HTTPPreconditions {
        if_match: Some(etag.to_string()),
        ..Default::default()
    });
    match api.delete_object(RUSTFS_META_BUCKET, file, options).await {
        Ok(_) => Ok(()),
        Err(err) => {
            if err == Error::FileNotFound || matches!(err, Error::ObjectNotFound(_, _)) {
                Err(Error::ConfigNotFound)
            } else {
                Err(err)
            }
        }
    }
}
