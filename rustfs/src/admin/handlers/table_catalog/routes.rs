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

use super::*;
use crate::admin::operation::Operation;
use crate::server::{TABLE_CATALOG_COMPAT_PREFIX, TABLE_CATALOG_PREFIX};

const ROUTES: &[(Method, &str, &dyn Operation)] = &[
    (Method::GET, "/config", &GET_CONFIG_HANDLER),
    (Method::PUT, "/buckets/{warehouse}", &ENABLE_TABLE_BUCKET_HANDLER),
    (Method::DELETE, "/buckets/{warehouse}", &DISABLE_TABLE_BUCKET_HANDLER),
    (Method::GET, "/buckets/{warehouse}", &GET_TABLE_BUCKET_HANDLER),
    (Method::GET, "/{warehouse}/catalog/directory", &GetTableDirectoryHandler {}),
    (Method::POST, "/{warehouse}/catalog/directory", &AdvanceTableDirectoryHandler {}),
    (Method::DELETE, "/{warehouse}/catalog/directory", &DisableTableDirectoryHandler {}),
    (Method::POST, "/{warehouse}/catalog/backup", &CREATE_TABLE_CATALOG_BACKUP_HANDLER),
    (Method::POST, "/{warehouse}/catalog/backup/export", &EXPORT_TABLE_CATALOG_BACKUP_HANDLER),
    (Method::POST, "/{warehouse}/catalog/backup/import", &IMPORT_TABLE_CATALOG_BACKUP_HANDLER),
    (
        Method::POST,
        "/{warehouse}/catalog/backup/prepare",
        &PREPARE_TABLE_CATALOG_BACKUP_OBJECT_HANDLER,
    ),
    (Method::POST, "/{warehouse}/catalog/restore", &RESTORE_TABLE_CATALOG_BACKUP_HANDLER),
    (
        Method::POST,
        "/{warehouse}/catalog/warehouse-index/backfill",
        &BACKFILL_TABLE_WAREHOUSE_INDEX_HANDLER,
    ),
    (Method::GET, "/{warehouse}/namespaces", &LIST_NAMESPACES_HANDLER),
    (Method::POST, "/{warehouse}/namespaces", &CREATE_NAMESPACE_HANDLER),
    (Method::GET, "/{warehouse}/namespaces/{namespace}", &GET_NAMESPACE_HANDLER),
    (Method::HEAD, "/{warehouse}/namespaces/{namespace}", &NAMESPACE_EXISTS_HANDLER),
    (
        Method::POST,
        "/{warehouse}/namespaces/{namespace}/properties",
        &UPDATE_NAMESPACE_PROPERTIES_HANDLER,
    ),
    (Method::DELETE, "/{warehouse}/namespaces/{namespace}", &DROP_NAMESPACE_HANDLER),
    (Method::POST, "/{warehouse}/tables/rename", &RENAME_TABLE_HANDLER),
    (Method::GET, "/{warehouse}/namespaces/{namespace}/tables", &LIST_TABLES_HANDLER),
    (Method::POST, "/{warehouse}/namespaces/{namespace}/tables", &CREATE_TABLE_HANDLER),
    (Method::POST, "/{warehouse}/namespaces/{namespace}/register", &REGISTER_TABLE_HANDLER),
    (Method::GET, "/{warehouse}/namespaces/{namespace}/views", &LIST_VIEWS_HANDLER),
    (Method::POST, "/{warehouse}/namespaces/{namespace}/views", &CREATE_VIEW_HANDLER),
    (Method::GET, "/{warehouse}/namespaces/{namespace}/tables/{table}", &LOAD_TABLE_HANDLER),
    (Method::HEAD, "/{warehouse}/namespaces/{namespace}/tables/{table}", &TABLE_EXISTS_HANDLER),
    (
        Method::GET,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/credentials",
        &LOAD_CREDENTIALS_HANDLER,
    ),
    (Method::POST, "/{warehouse}/namespaces/{namespace}/tables/{table}", &COMMIT_TABLE_HANDLER),
    (Method::DELETE, "/{warehouse}/namespaces/{namespace}/tables/{table}", &DROP_TABLE_HANDLER),
    (Method::GET, "/{warehouse}/namespaces/{namespace}/views/{view}", &LOAD_VIEW_HANDLER),
    (Method::HEAD, "/{warehouse}/namespaces/{namespace}/views/{view}", &VIEW_EXISTS_HANDLER),
    (Method::POST, "/{warehouse}/namespaces/{namespace}/views/{view}", &REPLACE_VIEW_HANDLER),
    (Method::DELETE, "/{warehouse}/namespaces/{namespace}/views/{view}", &DROP_VIEW_HANDLER),
    (
        Method::GET,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/refs",
        &LIST_TABLE_REFS_HANDLER,
    ),
    (
        Method::PUT,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
        &PUT_TABLE_REF_HANDLER,
    ),
    (
        Method::DELETE,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
        &DELETE_TABLE_REF_HANDLER,
    ),
    (
        Method::GET,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/metadata-location",
        &GET_TABLE_METADATA_LOCATION_HANDLER,
    ),
    (
        Method::PUT,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/metadata-location",
        &UPDATE_TABLE_METADATA_LOCATION_HANDLER,
    ),
    (
        Method::POST,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/metadata",
        &TABLE_METADATA_MAINTENANCE_HANDLER,
    ),
    (
        Method::GET,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/config",
        &GET_TABLE_MAINTENANCE_CONFIG_HANDLER,
    ),
    (
        Method::PUT,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/config",
        &PUT_TABLE_MAINTENANCE_CONFIG_HANDLER,
    ),
    (
        Method::GET,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/jobs/{job}",
        &GET_TABLE_MAINTENANCE_JOB_HANDLER,
    ),
    (
        Method::GET,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/scheduler",
        &GET_TABLE_MAINTENANCE_SCHEDULER_HANDLER,
    ),
    (
        Method::POST,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/scheduler/run",
        &RUN_TABLE_MAINTENANCE_SCHEDULER_HANDLER,
    ),
    (
        Method::POST,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/worker/run",
        &RUN_TABLE_MAINTENANCE_WORKER_HANDLER,
    ),
    (
        Method::POST,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/jobs/{job}/heartbeat",
        &HEARTBEAT_TABLE_MAINTENANCE_JOB_HANDLER,
    ),
    (
        Method::POST,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/jobs/{job}/quarantine",
        &TABLE_MAINTENANCE_QUARANTINE_HANDLER,
    ),
    (
        Method::GET,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/export",
        &EXPORT_TABLE_CATALOG_HANDLER,
    ),
    (
        Method::POST,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/import",
        &IMPORT_TABLE_CATALOG_HANDLER,
    ),
    (
        Method::GET,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/external",
        &EXTERNAL_CATALOG_BRIDGE_HANDLER,
    ),
    (
        Method::PUT,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/external",
        &PUT_EXTERNAL_CATALOG_BRIDGE_HANDLER,
    ),
    (
        Method::POST,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/external/sync",
        &SYNC_EXTERNAL_CATALOG_BRIDGE_HANDLER,
    ),
    (
        Method::GET,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/diagnostics",
        &GET_TABLE_CATALOG_DIAGNOSTICS_HANDLER,
    ),
    (
        Method::POST,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/recovery",
        &RECOVER_TABLE_CATALOG_HANDLER,
    ),
    (
        Method::POST,
        "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/rollback",
        &ROLLBACK_TABLE_CATALOG_HANDLER,
    ),
];

pub fn register_table_catalog_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    for prefix in [TABLE_CATALOG_PREFIX, TABLE_CATALOG_COMPAT_PREFIX] {
        for (method, path, handler) in ROUTES {
            r.insert(method.clone(), &format!("{prefix}{path}"), AdminOperation(*handler))?;
        }
    }
    Ok(())
}
