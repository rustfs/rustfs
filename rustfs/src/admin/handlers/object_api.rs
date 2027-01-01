// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Object management has one route source shared with the browser SDK.
//! The gateway admits a signed request first. Each operation then checks
//! the caller's S3 actions against the literal JSON target, not the URL.

use super::{object_changes, object_download, object_upload};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::route_table::{is_object_api_path, route_key};
use http::Method;
use rustfs_s3_types::{S3Result, s3_error};
use std::io;

struct Entry {
    name: String,
    handler: &'static dyn Operation,
}

pub(crate) struct Routes {
    routes: matchit::Router<Entry>,
}

const METHODS: &[(&str, &dyn Operation)] = &[
    ("UpdateObjectProtection", &object_changes::UpdateObjectProtectionHandler),
    ("CreateEmptyObject", &object_changes::CreateEmptyObjectHandler),
    ("RestoreObjectVersion", &object_changes::RestoreObjectVersionHandler),
    ("CreateObjectDownload", &object_download::CreateObjectDownloadHandler),
    ("ReadObjectDownload", &object_download::ReadObjectDownloadHandler),
    ("CreateObjectUpload", &object_upload::CreateObjectUploadHandler),
    ("GetObjectUpload", &object_upload::GetObjectUploadHandler),
    ("WriteObjectUploadPart", &object_upload::WriteObjectUploadPartHandler),
    ("CompleteObjectUpload", &object_upload::CompleteObjectUploadHandler),
    ("DeleteObjectUpload", &object_upload::DeleteObjectUploadHandler),
    ("ListObjectEntries", &super::object_entries_v5::ListObjectEntriesV5Handler),
    ("CreateObjectDeletion", &super::object_deletion_v5::CreateObjectDeletionV5Handler),
    ("CreateObjectTransfer", &super::object_transfer_v5::CreateObjectTransferV5Handler),
    ("CreateObjectZipDownload", &super::object_zip_download::CreateObjectZipDownloadV5Handler),
    ("ModifyObjectTags", &super::object_tags_v5::ModifyObjectTagsV5Handler),
    ("SearchObjectVersions", &super::object_versions_v5::SearchObjectVersionsV5Handler),
    ("InspectObject", &super::inspection_v5::InspectObjectV5Handler),
];

pub(super) fn methods() -> impl ExactSizeIterator<Item = &'static str> {
    METHODS.iter().map(|(name, _)| *name)
}

fn implementation(name: &str) -> Option<&'static dyn Operation> {
    METHODS.iter().find_map(|(id, operation)| (*id == name).then_some(*operation))
}

impl Routes {
    pub(crate) fn from_contract() -> io::Result<Self> {
        let contract: serde_json::Value = serde_json::from_str(include_str!("../openapi.objects.json"))?;
        let invalid = || io::Error::other("invalid management object contract");
        let mut routes = matchit::Router::new();
        let mut ids = std::collections::BTreeSet::new();
        for (path, item) in contract["paths"].as_object().ok_or_else(invalid)? {
            if !path.starts_with("/rustfs/admin/") || !is_object_api_path(path) {
                return Err(invalid());
            }
            for (verb, operation) in item.as_object().ok_or_else(invalid)? {
                let name = operation["operationId"].as_str().ok_or_else(invalid)?;
                if !ids.insert(name) {
                    return Err(invalid());
                }
                let handler = implementation(name).ok_or_else(invalid)?;
                let method = match verb.as_str() {
                    "post" => Method::POST,
                    "put" => Method::PUT,
                    "delete" => Method::DELETE,
                    "get" => Method::GET,
                    _ => return Err(invalid()),
                };
                routes
                    .insert(
                        route_key(&method, path),
                        Entry {
                            name: name.into(),
                            handler,
                        },
                    )
                    .map_err(io::Error::other)?;
            }
        }
        if ids.len() != METHODS.len() {
            return Err(invalid());
        }
        Ok(Self { routes })
    }

    pub(crate) fn can_disable_new_work(name: &str) -> bool {
        matches!(
            name,
            "UpdateObjectProtection"
                | "CreateEmptyObject"
                | "RestoreObjectVersion"
                | "CreateObjectDownload"
                | "CreateObjectUpload"
                | "WriteObjectUploadPart"
                | "CompleteObjectUpload"
        )
    }

    pub(crate) async fn call(&self, req: AdminRequest) -> S3Result<AdminResponse> {
        if !req.management_listener() {
            return Err(s3_error!(AccessDenied));
        }
        let key = route_key(req.method(), req.uri().path());
        let Ok(entry) = self.routes.at(&key) else {
            let allowed: Vec<_> = [Method::GET, Method::POST, Method::PUT, Method::DELETE]
                .into_iter()
                .filter(|m| self.routes.at(&route_key(m, req.uri().path())).is_ok())
                .map(|m| m.to_string())
                .collect();
            if allowed.is_empty() {
                return Err(s3_error!(NoSuchKey));
            }
            return Ok(super::admin_v5::response(super::admin_v5::method_not_allowed(&allowed.join(", "))));
        };
        if req
            .disabled_v5_methods
            .as_ref()
            .is_some_and(|off| off.contains(&entry.value.name))
        {
            return Err(s3_error!(NotImplemented));
        }
        let mut contract = req.headers().get_all("x-rustfs-admin-contract").iter();
        if contract.next().is_none_or(|v| v != "distributed-v2") || contract.next().is_some() {
            return Err(s3_error!(InvalidArgument));
        }
        if matches!(
            entry.value.name.as_str(),
            "CreateObjectUpload"
                | "CreateEmptyObject"
                | "RestoreObjectVersion"
                | "UpdateObjectProtection"
                | "CreateObjectDeletion"
        ) {
            let store = crate::admin::runtime_sources::object_store_from_envelope(req.envelope())
                .ok_or_else(|| s3_error!(ServiceUnavailable))?;
            if !super::admin_v5::object_writes_available(&req, &store, &entry.value.name).await {
                return Err(s3_error!(ServiceUnavailable));
            }
        }
        entry.value.handler.call(req, entry.params).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn object_contract_routes_are_exact_and_exclusive() {
        let routes = Routes::from_contract().unwrap();
        for (method, path, name) in [
            ("POST", "buckets/b/objectDownloads", "CreateObjectDownload"),
            ("GET", "media/objectDownloads/t", "ReadObjectDownload"),
            ("POST", "buckets/b/objectUploads", "CreateObjectUpload"),
            ("GET", "objectUploads/u", "GetObjectUpload"),
            ("PUT", "media/objectUploads/u/parts/1", "WriteObjectUploadPart"),
            ("POST", "objectUploads/u:complete", "CompleteObjectUpload"),
            ("DELETE", "objectUploads/u", "DeleteObjectUpload"),
            ("POST", "buckets/b/objects:updateProtection", "UpdateObjectProtection"),
            ("POST", "buckets/b/objects:createEmpty", "CreateEmptyObject"),
            ("POST", "buckets/b/objects:restoreVersion", "RestoreObjectVersion"),
            ("GET", "buckets/b/objectEntries", "ListObjectEntries"),
            ("POST", "buckets/b/objectDeletions", "CreateObjectDeletion"),
            ("POST", "objectTransfers", "CreateObjectTransfer"),
            ("POST", "objectZipDownloads", "CreateObjectZipDownload"),
            ("POST", "buckets/b/objects:modifyTags", "ModifyObjectTags"),
            ("POST", "buckets/b/objectVersions:search", "SearchObjectVersions"),
            ("POST", "buckets/b/objects:inspect", "InspectObject"),
        ] {
            let key = format!("{method}|/rustfs/admin/{path}");
            let found = routes.routes.at(&key).unwrap();
            assert_eq!(found.value.name, name);
            assert!(routes.routes.at(&key.replace("/rustfs/", "/minio/")).is_err());
            assert!(routes.routes.at(&format!("PATCH|/rustfs/admin/{path}")).is_err());
        }
    }
}
