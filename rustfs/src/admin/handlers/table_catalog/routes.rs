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
use crate::server::{TABLE_CATALOG_COMPAT_PREFIX, TABLE_CATALOG_PREFIX};

pub fn register_table_catalog_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    for prefix in [TABLE_CATALOG_PREFIX, TABLE_CATALOG_COMPAT_PREFIX] {
        register_table_catalog_prefix_routes(r, prefix)?;
    }

    Ok(())
}

fn register_table_catalog_prefix_routes(r: &mut S3Router<AdminOperation>, prefix: &str) -> std::io::Result<()> {
    // The gateway inventory reads the method, path and handler from each insert.
    const BUCKET: &str = "/buckets/{warehouse}";
    const CATALOG: &str = "/{warehouse}/catalog";
    const NAMESPACE: &str = "/{warehouse}/namespaces/{namespace}";
    const TABLE: &str = "/{warehouse}/namespaces/{namespace}/tables/{table}";
    const VIEW: &str = "/{warehouse}/namespaces/{namespace}/views/{view}";

    r.insert(Method::GET, &format!("{prefix}/config"), AdminOperation(&GET_CONFIG_HANDLER))?;

    r.insert(Method::PUT, &format!("{prefix}{BUCKET}"), AdminOperation(&ENABLE_TABLE_BUCKET_HANDLER))?;
    r.insert(
        Method::DELETE,
        &format!("{prefix}{BUCKET}"),
        AdminOperation(&DISABLE_TABLE_BUCKET_HANDLER),
    )?;
    r.insert(Method::GET, &format!("{prefix}{BUCKET}"), AdminOperation(&GET_TABLE_BUCKET_HANDLER))?;

    r.insert(
        Method::GET,
        &format!("{prefix}{CATALOG}/directory"),
        AdminOperation(&GetTableDirectoryHandler {}),
    )?;
    r.insert(
        Method::POST,
        &format!("{prefix}{CATALOG}/directory"),
        AdminOperation(&AdvanceTableDirectoryHandler {}),
    )?;
    r.insert(
        Method::DELETE,
        &format!("{prefix}{CATALOG}/directory"),
        AdminOperation(&DisableTableDirectoryHandler {}),
    )?;

    r.insert(
        Method::POST,
        &format!("{prefix}{CATALOG}/backup"),
        AdminOperation(&CREATE_TABLE_CATALOG_BACKUP_HANDLER),
    )?;
    r.insert(
        Method::POST,
        &format!("{prefix}{CATALOG}/backup/export"),
        AdminOperation(&EXPORT_TABLE_CATALOG_BACKUP_HANDLER),
    )?;
    r.insert(
        Method::POST,
        &format!("{prefix}{CATALOG}/backup/import"),
        AdminOperation(&IMPORT_TABLE_CATALOG_BACKUP_HANDLER),
    )?;
    r.insert(
        Method::POST,
        &format!("{prefix}{CATALOG}/backup/prepare"),
        AdminOperation(&PREPARE_TABLE_CATALOG_BACKUP_OBJECT_HANDLER),
    )?;
    r.insert(
        Method::POST,
        &format!("{prefix}{CATALOG}/restore"),
        AdminOperation(&RESTORE_TABLE_CATALOG_BACKUP_HANDLER),
    )?;
    r.insert(
        Method::POST,
        &format!("{prefix}{CATALOG}/warehouse-index/backfill"),
        AdminOperation(&BACKFILL_TABLE_WAREHOUSE_INDEX_HANDLER),
    )?;

    r.insert(
        Method::GET,
        &format!("{prefix}/{{warehouse}}/namespaces"),
        AdminOperation(&LIST_NAMESPACES_HANDLER),
    )?;
    r.insert(
        Method::POST,
        &format!("{prefix}/{{warehouse}}/namespaces"),
        AdminOperation(&CREATE_NAMESPACE_HANDLER),
    )?;
    r.insert(Method::GET, &format!("{prefix}{NAMESPACE}"), AdminOperation(&GET_NAMESPACE_HANDLER))?;
    r.insert(Method::HEAD, &format!("{prefix}{NAMESPACE}"), AdminOperation(&NAMESPACE_EXISTS_HANDLER))?;
    r.insert(
        Method::POST,
        &format!("{prefix}{NAMESPACE}/properties"),
        AdminOperation(&UPDATE_NAMESPACE_PROPERTIES_HANDLER),
    )?;
    r.insert(Method::DELETE, &format!("{prefix}{NAMESPACE}"), AdminOperation(&DROP_NAMESPACE_HANDLER))?;

    r.insert(
        Method::POST,
        &format!("{prefix}/{{warehouse}}/tables/rename"),
        AdminOperation(&RENAME_TABLE_HANDLER),
    )?;
    r.insert(Method::GET, &format!("{prefix}{NAMESPACE}/tables"), AdminOperation(&LIST_TABLES_HANDLER))?;
    r.insert(
        Method::POST,
        &format!("{prefix}{NAMESPACE}/tables"),
        AdminOperation(&CREATE_TABLE_HANDLER),
    )?;
    r.insert(
        Method::POST,
        &format!("{prefix}{NAMESPACE}/register"),
        AdminOperation(&REGISTER_TABLE_HANDLER),
    )?;
    r.insert(Method::GET, &format!("{prefix}{NAMESPACE}/views"), AdminOperation(&LIST_VIEWS_HANDLER))?;
    r.insert(Method::POST, &format!("{prefix}{NAMESPACE}/views"), AdminOperation(&CREATE_VIEW_HANDLER))?;

    r.insert(Method::GET, &format!("{prefix}{TABLE}"), AdminOperation(&LOAD_TABLE_HANDLER))?;
    r.insert(Method::HEAD, &format!("{prefix}{TABLE}"), AdminOperation(&TABLE_EXISTS_HANDLER))?;
    r.insert(
        Method::GET,
        &format!("{prefix}{TABLE}/credentials"),
        AdminOperation(&LOAD_CREDENTIALS_HANDLER),
    )?;
    r.insert(Method::POST, &format!("{prefix}{TABLE}"), AdminOperation(&COMMIT_TABLE_HANDLER))?;
    r.insert(Method::DELETE, &format!("{prefix}{TABLE}"), AdminOperation(&DROP_TABLE_HANDLER))?;

    r.insert(Method::GET, &format!("{prefix}{VIEW}"), AdminOperation(&LOAD_VIEW_HANDLER))?;
    r.insert(Method::HEAD, &format!("{prefix}{VIEW}"), AdminOperation(&VIEW_EXISTS_HANDLER))?;
    r.insert(Method::POST, &format!("{prefix}{VIEW}"), AdminOperation(&REPLACE_VIEW_HANDLER))?;
    r.insert(Method::DELETE, &format!("{prefix}{VIEW}"), AdminOperation(&DROP_VIEW_HANDLER))?;

    r.insert(Method::GET, &format!("{prefix}{TABLE}/refs"), AdminOperation(&LIST_TABLE_REFS_HANDLER))?;
    r.insert(
        Method::PUT,
        &format!("{prefix}{TABLE}/refs/{{ref}}"),
        AdminOperation(&PUT_TABLE_REF_HANDLER),
    )?;
    r.insert(
        Method::DELETE,
        &format!("{prefix}{TABLE}/refs/{{ref}}"),
        AdminOperation(&DELETE_TABLE_REF_HANDLER),
    )?;
    r.insert(
        Method::GET,
        &format!("{prefix}{TABLE}/metadata-location"),
        AdminOperation(&GET_TABLE_METADATA_LOCATION_HANDLER),
    )?;
    r.insert(
        Method::PUT,
        &format!("{prefix}{TABLE}/metadata-location"),
        AdminOperation(&UPDATE_TABLE_METADATA_LOCATION_HANDLER),
    )?;

    r.insert(
        Method::POST,
        &format!("{prefix}{TABLE}/maintenance/metadata"),
        AdminOperation(&TABLE_METADATA_MAINTENANCE_HANDLER),
    )?;
    r.insert(
        Method::GET,
        &format!("{prefix}{TABLE}/maintenance/config"),
        AdminOperation(&GET_TABLE_MAINTENANCE_CONFIG_HANDLER),
    )?;
    r.insert(
        Method::PUT,
        &format!("{prefix}{TABLE}/maintenance/config"),
        AdminOperation(&PUT_TABLE_MAINTENANCE_CONFIG_HANDLER),
    )?;
    r.insert(
        Method::GET,
        &format!("{prefix}{TABLE}/maintenance/jobs/{{job}}"),
        AdminOperation(&GET_TABLE_MAINTENANCE_JOB_HANDLER),
    )?;
    r.insert(
        Method::GET,
        &format!("{prefix}{TABLE}/maintenance/scheduler"),
        AdminOperation(&GET_TABLE_MAINTENANCE_SCHEDULER_HANDLER),
    )?;
    r.insert(
        Method::POST,
        &format!("{prefix}{TABLE}/maintenance/scheduler/run"),
        AdminOperation(&RUN_TABLE_MAINTENANCE_SCHEDULER_HANDLER),
    )?;
    r.insert(
        Method::POST,
        &format!("{prefix}{TABLE}/maintenance/worker/run"),
        AdminOperation(&RUN_TABLE_MAINTENANCE_WORKER_HANDLER),
    )?;
    r.insert(
        Method::POST,
        &format!("{prefix}{TABLE}/maintenance/jobs/{{job}}/heartbeat"),
        AdminOperation(&HEARTBEAT_TABLE_MAINTENANCE_JOB_HANDLER),
    )?;
    r.insert(
        Method::POST,
        &format!("{prefix}{TABLE}/maintenance/jobs/{{job}}/quarantine"),
        AdminOperation(&TABLE_MAINTENANCE_QUARANTINE_HANDLER),
    )?;

    r.insert(
        Method::GET,
        &format!("{prefix}{TABLE}/catalog/export"),
        AdminOperation(&EXPORT_TABLE_CATALOG_HANDLER),
    )?;
    r.insert(
        Method::POST,
        &format!("{prefix}{TABLE}/catalog/import"),
        AdminOperation(&IMPORT_TABLE_CATALOG_HANDLER),
    )?;
    r.insert(
        Method::GET,
        &format!("{prefix}{TABLE}/catalog/external"),
        AdminOperation(&EXTERNAL_CATALOG_BRIDGE_HANDLER),
    )?;
    r.insert(
        Method::PUT,
        &format!("{prefix}{TABLE}/catalog/external"),
        AdminOperation(&PUT_EXTERNAL_CATALOG_BRIDGE_HANDLER),
    )?;
    r.insert(
        Method::POST,
        &format!("{prefix}{TABLE}/catalog/external/sync"),
        AdminOperation(&SYNC_EXTERNAL_CATALOG_BRIDGE_HANDLER),
    )?;
    r.insert(
        Method::GET,
        &format!("{prefix}{TABLE}/catalog/diagnostics"),
        AdminOperation(&GET_TABLE_CATALOG_DIAGNOSTICS_HANDLER),
    )?;
    r.insert(
        Method::POST,
        &format!("{prefix}{TABLE}/catalog/recovery"),
        AdminOperation(&RECOVER_TABLE_CATALOG_HANDLER),
    )?;
    r.insert(
        Method::POST,
        &format!("{prefix}{TABLE}/catalog/rollback"),
        AdminOperation(&ROLLBACK_TABLE_CATALOG_HANDLER),
    )?;

    Ok(())
}
