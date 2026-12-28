// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::{Pin, Pins, RegistrationTable, S3Result, SiteReplicationState, unavailable};
use crate::admin::handlers::{
    admin_v5::valid_etag,
    bucket_settings_v5::{named_fields, present_value},
    site_replication::{PeerSite, canonical_endpoint},
    upload_v5::request_id,
};
use hmac::{Hmac, KeyInit, Mac};
use rustfs_s3_types::s3_error;
use serde::Deserialize;
use sha2::Sha256;
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

// Do not derive Debug or Serialize on the one-shot join credentials.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Credentials {
    access_key: String,
    secret_key: String,
    #[serde(default, deserialize_with = "present_value")]
    data_ca_cert_pem: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SiteInput {
    display_name: String,
    s3_endpoint: String,
    admin_endpoint: String,
    #[serde(deserialize_with = "named_fields")]
    credentials: Credentials,
}

#[derive(Deserialize)]
struct Site(#[serde(deserialize_with = "named_fields")] SiteInput);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Request {
    pub etag: String,
    sites: Vec<Site>,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

fn origin(value: &str) -> S3Result<String> {
    let url = url::Url::parse(value).map_err(|_| s3_error!(InvalidArgument))?;
    let canonical = canonical_endpoint(value);
    if !matches!(url.scheme(), "http" | "https")
        || !url.has_host()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/"
        || (canonical != value && url.as_str().trim_end_matches('/') != value)
    {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(canonical)
}

impl Request {
    pub(super) fn prepare(&mut self, key: &str) -> S3Result<(Uuid, [u8; 32])> {
        if key.is_empty() {
            return Err(unavailable());
        }
        if self.sites.is_empty() || !valid_etag(&self.etag) {
            return Err(s3_error!(InvalidArgument));
        }
        let mut names = BTreeSet::new();
        let mut addresses = BTreeSet::new();
        for Site(site) in &mut self.sites {
            site.s3_endpoint = origin(&site.s3_endpoint)?;
            site.admin_endpoint = origin(&site.admin_endpoint)?;
            let name = &site.display_name;
            if name.is_empty()
                || name.trim() != name
                || name.len() > 255
                || name.chars().any(char::is_control)
                || !names.insert(name.clone())
                || !addresses.insert(site.s3_endpoint.clone())
                || !addresses.insert(site.admin_endpoint.clone())
                || site.credentials.access_key.trim().is_empty()
                || site.credentials.secret_key.trim().is_empty()
                || site
                    .credentials
                    .data_ca_cert_pem
                    .as_ref()
                    .is_some_and(|pem| pem.trim().is_empty())
            {
                return Err(s3_error!(InvalidArgument));
            }
        }
        self.sites.sort_unstable_by(|a, b| a.0.s3_endpoint.cmp(&b.0.s3_endpoint));
        // A public request hash would let readers of the state object guess
        // join credentials. Bind the normalized fields with the host signing key.
        let mut digest = Hmac::<Sha256>::new_from_slice(key.as_bytes()).map_err(|_| unavailable())?;
        digest.update(b"rustfs:site-add:v1\0");
        digest.update(self.etag.as_bytes());
        for Site(site) in &self.sites {
            for value in [
                site.display_name.as_str(),
                &site.s3_endpoint,
                &site.admin_endpoint,
                &site.credentials.access_key,
                &site.credentials.secret_key,
                site.credentials.data_ca_cert_pem.as_deref().unwrap_or_default(),
            ] {
                digest.update(&(value.len() as u64).to_be_bytes());
                digest.update(value.as_bytes());
            }
        }
        Ok((
            request_id(self.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4),
            digest.finalize().into_bytes().into(),
        ))
    }

    /// The underlying join snapshot replaces the peer set. An addition
    /// therefore needs every incumbent, without any implicit edit or removal.
    pub(super) fn bind(
        self,
        local: Uuid,
        state: &SiteReplicationState,
        bindings: &RegistrationTable,
    ) -> S3Result<(Pins, Vec<PeerSite>)> {
        let here = bindings.get(&local).ok_or_else(|| s3_error!(PreconditionFailed))?;
        let mut pins = BTreeMap::new();
        let mut sites = Vec::with_capacity(self.sites.len());
        for Site(site) in self.sites {
            let binding = bindings
                .values()
                .find(|b| {
                    canonical_endpoint(b.data_origin()) == site.s3_endpoint
                        && canonical_endpoint(b.admin_origin()) == site.admin_endpoint
                })
                .ok_or_else(|| s3_error!(PreconditionFailed))?;
            let id = binding.deployment_id();
            if pins.insert(id, Pin::from(binding)).is_some() {
                return Err(s3_error!(InvalidArgument));
            }
            let credentials = site.credentials;
            let previous = state.peers.get(&id.to_string());
            if previous.is_some_and(|peer| {
                peer.name != site.display_name
                    || canonical_endpoint(&peer.endpoint) != site.s3_endpoint
                    || peer.skip_tls_verify
                    || credentials
                        .data_ca_cert_pem
                        .as_ref()
                        .is_some_and(|pem| pem != &peer.ca_cert_pem)
            }) {
                return Err(s3_error!(PreconditionFailed));
            }
            sites.push(PeerSite {
                name: site.display_name,
                endpoint: site.s3_endpoint,
                access_key: credentials.access_key,
                secret_key: credentials.secret_key,
                skip_tls_verify: false,
                ca_cert_pem: credentials
                    .data_ca_cert_pem
                    .or_else(|| previous.map(|peer| peer.ca_cert_pem.clone()))
                    .unwrap_or_default(),
            });
        }
        pins.entry(local).or_insert_with(|| Pin::from(here));
        if pins.len() < 2
            || pins.len() <= state.peers.len()
            || state
                .peers
                .keys()
                .any(|id| !Uuid::parse_str(id).is_ok_and(|id| pins.contains_key(&id)))
        {
            return Err(s3_error!(InvalidArgument));
        }
        Ok((pins, sites))
    }
}
