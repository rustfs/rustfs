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

use rustls::RootCertStore;
use rustls::server::{
    ClientHello, ResolvesServerCert, ResolvesServerCertUsingSni, WebPkiClientVerifier, danger::ClientCertVerifier,
};
use rustls::sign::CertifiedKey;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use std::collections::HashMap;
use std::io::Error;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::{fs, io};
use tracing::{debug, warn};

#[derive(Debug, Clone)]
pub struct CertDirectoryLoadOptions {
    dir_path: PathBuf,
    cert_filename: String,
    key_filename: String,
}

impl CertDirectoryLoadOptions {
    pub fn builder(
        dir_path: impl Into<PathBuf>,
        cert_filename: impl Into<String>,
        key_filename: impl Into<String>,
    ) -> CertDirectoryLoadOptionsBuilder {
        CertDirectoryLoadOptionsBuilder {
            dir_path: dir_path.into(),
            cert_filename: cert_filename.into(),
            key_filename: key_filename.into(),
        }
    }

    fn validate(&self) -> io::Result<()> {
        if self.cert_filename.is_empty() {
            return Err(certs_error("certificate filename cannot be empty".to_string()));
        }
        if self.key_filename.is_empty() {
            return Err(certs_error("private key filename cannot be empty".to_string()));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct CertDirectoryLoadOptionsBuilder {
    dir_path: PathBuf,
    cert_filename: String,
    key_filename: String,
}

impl CertDirectoryLoadOptionsBuilder {
    pub fn cert_filename(mut self, cert_filename: impl Into<String>) -> Self {
        self.cert_filename = cert_filename.into();
        self
    }

    pub fn key_filename(mut self, key_filename: impl Into<String>) -> Self {
        self.key_filename = key_filename.into();
        self
    }

    pub fn build(self) -> CertDirectoryLoadOptions {
        CertDirectoryLoadOptions {
            dir_path: self.dir_path,
            cert_filename: self.cert_filename,
            key_filename: self.key_filename,
        }
    }
}

#[derive(Debug, Clone)]
pub struct WebPkiClientVerifierOptions {
    tls_path: PathBuf,
    enabled: bool,
    client_ca_cert_filename: String,
    fallback_ca_cert_filename: String,
}

impl WebPkiClientVerifierOptions {
    pub fn builder(
        tls_path: impl Into<PathBuf>,
        client_ca_cert_filename: impl Into<String>,
        fallback_ca_cert_filename: impl Into<String>,
    ) -> WebPkiClientVerifierOptionsBuilder {
        WebPkiClientVerifierOptionsBuilder {
            tls_path: tls_path.into(),
            enabled: false,
            client_ca_cert_filename: client_ca_cert_filename.into(),
            fallback_ca_cert_filename: fallback_ca_cert_filename.into(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct WebPkiClientVerifierOptionsBuilder {
    tls_path: PathBuf,
    enabled: bool,
    client_ca_cert_filename: String,
    fallback_ca_cert_filename: String,
}

impl WebPkiClientVerifierOptionsBuilder {
    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    pub fn client_ca_cert_filename(mut self, client_ca_cert_filename: impl Into<String>) -> Self {
        self.client_ca_cert_filename = client_ca_cert_filename.into();
        self
    }

    pub fn fallback_ca_cert_filename(mut self, fallback_ca_cert_filename: impl Into<String>) -> Self {
        self.fallback_ca_cert_filename = fallback_ca_cert_filename.into();
        self
    }

    pub fn build(self) -> WebPkiClientVerifierOptions {
        WebPkiClientVerifierOptions {
            tls_path: self.tls_path,
            enabled: self.enabled,
            client_ca_cert_filename: self.client_ca_cert_filename,
            fallback_ca_cert_filename: self.fallback_ca_cert_filename,
        }
    }
}

pub fn load_certs(filename: &str) -> io::Result<Vec<CertificateDer<'static>>> {
    let cert_file = fs::File::open(filename).map_err(|e| certs_error(format!("failed to open {filename}: {e}")))?;
    let mut reader = io::BufReader::new(cert_file);

    let certs = CertificateDer::pem_reader_iter(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| certs_error(format!("certificate file {filename} format error:{e:?}")))?;
    if certs.is_empty() {
        return Err(certs_error(format!("No valid certificate was found in the certificate file {filename}")));
    }
    Ok(certs)
}

pub fn load_cert_bundle_der_bytes(path: &str) -> io::Result<Vec<Vec<u8>>> {
    let pem = fs::read(path)?;
    let mut reader = io::BufReader::new(&pem[..]);

    let certs = CertificateDer::pem_reader_iter(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| certs_error(format!("Failed to parse PEM certs from {path}: {e}")))?;

    Ok(certs.into_iter().map(|c| c.to_vec()).collect())
}

pub fn build_webpki_client_verifier(options: WebPkiClientVerifierOptions) -> io::Result<Option<Arc<dyn ClientCertVerifier>>> {
    if !options.enabled {
        return Ok(None);
    }

    let tls_path = &options.tls_path;
    let ca_path = mtls_ca_bundle_path(&options).ok_or_else(|| {
        Error::other(format!(
            "mTLS is enabled but missing {}/{} (or fallback {}/{})",
            tls_path.display(),
            options.client_ca_cert_filename,
            tls_path.display(),
            options.fallback_ca_cert_filename
        ))
    })?;

    build_webpki_client_verifier_from_ca_file(&ca_path).map(Some)
}

/// Load a client CA bundle and require every TLS peer to present a certificate signed by it.
///
/// Returns an error if the bundle is missing, unreadable, empty, or contains an invalid CA certificate.
pub fn build_webpki_client_verifier_from_ca_file(ca_path: &std::path::Path) -> io::Result<Arc<dyn ClientCertVerifier>> {
    let ca_path = ca_path
        .to_str()
        .ok_or_else(|| Error::other(format!("Invalid UTF-8 in mTLS CA path: {ca_path:?}")))?;

    let der_list = load_cert_bundle_der_bytes(ca_path)?;

    let mut store = RootCertStore::empty();
    for der in der_list {
        store
            .add(der.into())
            .map_err(|e| Error::other(format!("Invalid client CA cert: {e}")))?;
    }

    let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(store), crate::crypto_provider().map_err(Error::other)?)
        .build()
        .map_err(|e| Error::other(format!("Build client cert verifier failed: {e}")))?;

    Ok(verifier)
}

fn mtls_ca_bundle_path(options: &WebPkiClientVerifierOptions) -> Option<PathBuf> {
    let p1 = options.tls_path.join(&options.client_ca_cert_filename);
    if p1.exists() {
        return Some(p1);
    }
    let p2 = options.tls_path.join(&options.fallback_ca_cert_filename);
    if p2.exists() {
        return Some(p2);
    }
    None
}

pub fn load_private_key(filename: &str) -> io::Result<PrivateKeyDer<'static>> {
    let keyfile = fs::File::open(filename).map_err(|e| certs_error(format!("failed to open {filename}: {e}")))?;
    let mut reader = io::BufReader::new(keyfile);

    PrivateKeyDer::from_pem_reader(&mut reader)
        .map_err(|e| certs_error(format!("failed to parse private key in {filename}: {e}")))
}

pub fn certs_error(err: String) -> Error {
    Error::other(err)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TlsCertPairStatus {
    MissingBoth,
    MissingCert,
    MissingKey,
    Valid,
    Invalid { error: String },
}

impl TlsCertPairStatus {
    pub fn is_valid(&self) -> bool {
        matches!(self, Self::Valid)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsCertPairInspection {
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
    pub status: TlsCertPairStatus,
}

impl TlsCertPairInspection {
    pub fn is_valid(&self) -> bool {
        self.status.is_valid()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsDomainInspection {
    pub domain_name: String,
    pub pair: TlsCertPairInspection,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsDirectoryInspection {
    pub directory: PathBuf,
    pub canonical_directory: Option<PathBuf>,
    pub root_pair: TlsCertPairInspection,
    pub domain_pairs: Vec<TlsDomainInspection>,
    pub skipped_directory_names: Vec<String>,
}

impl TlsDirectoryInspection {
    pub fn valid_domain_names(&self) -> Vec<&str> {
        self.domain_pairs
            .iter()
            .filter(|entry| entry.pair.is_valid())
            .map(|entry| entry.domain_name.as_str())
            .collect()
    }

    pub fn has_valid_root_pair(&self) -> bool {
        self.root_pair.is_valid()
    }
}

fn is_discoverable_cert_domain_dir(domain_name: &str) -> bool {
    !domain_name.starts_with('.')
}

pub fn inspect_cert_directory(options: CertDirectoryLoadOptions) -> io::Result<TlsDirectoryInspection> {
    options.validate()?;

    let dir = options.dir_path.as_path();
    if !dir.exists() || !dir.is_dir() {
        return Err(certs_error(format!(
            "The certificate directory does not exist or is not a directory: {}",
            dir.display()
        )));
    }

    let root_pair = inspect_cert_key_pair(dir, &options.cert_filename, &options.key_filename);
    let canonical_directory = fs::canonicalize(dir).ok();
    let mut domain_pairs = Vec::new();
    let mut skipped_directory_names = Vec::new();

    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();

        if !path.is_dir() {
            continue;
        }

        let domain_name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| certs_error(format!("invalid domain name directory:{path:?}")))?;
        if !is_discoverable_cert_domain_dir(domain_name) {
            skipped_directory_names.push(domain_name.to_string());
            continue;
        }

        domain_pairs.push(TlsDomainInspection {
            domain_name: domain_name.to_string(),
            pair: inspect_cert_key_pair(&path, &options.cert_filename, &options.key_filename),
        });
    }

    domain_pairs.sort_by(|left, right| left.domain_name.cmp(&right.domain_name));
    skipped_directory_names.sort();

    Ok(TlsDirectoryInspection {
        directory: dir.to_path_buf(),
        canonical_directory,
        root_pair,
        domain_pairs,
        skipped_directory_names,
    })
}

pub fn load_all_certs_from_directory(
    options: CertDirectoryLoadOptions,
) -> io::Result<HashMap<String, (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>> {
    options.validate()?;

    let mut cert_key_pairs = HashMap::new();
    let dir = options.dir_path.as_path();

    if !dir.exists() || !dir.is_dir() {
        return Err(certs_error(format!(
            "The certificate directory does not exist or is not a directory: {}",
            dir.display()
        )));
    }

    let root_cert_path = dir.join(&options.cert_filename);
    let root_key_path = dir.join(&options.key_filename);

    if root_cert_path.exists() && root_key_path.exists() {
        debug!("find the root directory certificate: {:?}", root_cert_path);
        let root_cert_str = root_cert_path
            .to_str()
            .ok_or_else(|| certs_error(format!("Invalid UTF-8 in root certificate path: {root_cert_path:?}")))?;
        let root_key_str = root_key_path
            .to_str()
            .ok_or_else(|| certs_error(format!("Invalid UTF-8 in root key path: {root_key_path:?}")))?;
        match load_cert_key_pair(root_cert_str, root_key_str) {
            Ok((certs, key)) => {
                cert_key_pairs.insert("default".to_string(), (certs, key));
            }
            Err(e) => {
                warn!("unable to load root directory certificate: {}", e);
            }
        }
    }

    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();

        if path.is_dir() {
            let domain_name: &str = path
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or_else(|| certs_error(format!("invalid domain name directory:{path:?}")))?;
            if !is_discoverable_cert_domain_dir(domain_name) {
                debug!("skip internal certificate directory: {:?}", path);
                continue;
            }

            let cert_path = path.join(&options.cert_filename);
            let key_path = path.join(&options.key_filename);

            if cert_path.exists() && key_path.exists() {
                debug!("find the domain name certificate: {} in {:?}", domain_name, cert_path);
                let cert_path = match cert_path.to_str() {
                    Some(path) => path,
                    None => {
                        warn!("skip domain certificate load, invalid UTF-8 path: {:?}", cert_path);
                        continue;
                    }
                };

                let key_path = match key_path.to_str() {
                    Some(path) => path,
                    None => {
                        warn!("skip domain key load, invalid UTF-8 path: {:?}", key_path);
                        continue;
                    }
                };

                match load_cert_key_pair(cert_path, key_path) {
                    Ok((certs, key)) => {
                        cert_key_pairs.insert(domain_name.to_string(), (certs, key));
                    }
                    Err(e) => {
                        warn!("unable to load the certificate for {} domain name: {}", domain_name, e);
                    }
                }
            }
        }
    }

    if cert_key_pairs.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("No valid certificate/private key pair found in directory {}", dir.display()),
        ));
    }

    Ok(cert_key_pairs)
}

/// Strict runtime loader: a discovered identity must never disappear through
/// best-effort filtering. The diagnostic inspection API remains independent.
pub fn load_all_certs_from_directory_strict(
    options: CertDirectoryLoadOptions,
) -> Result<HashMap<String, (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>, crate::error::TlsRuntimeError> {
    use crate::error::TlsRuntimeError;
    options.validate()?;
    let dir = &options.dir_path;
    let mut pairs = HashMap::new();
    if let Some(pair) = read_cert_key_pair_strict(dir, &options.cert_filename, &options.key_filename, "default", true)? {
        pairs.insert("default".to_string(), pair);
    }
    for entry in fs::read_dir(dir).map_err(|source| TlsRuntimeError::SourceIo {
        path: dir.clone(),
        source,
    })? {
        let entry = entry.map_err(|source| TlsRuntimeError::SourceIo {
            path: dir.clone(),
            source,
        })?;
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_str().ok_or_else(|| TlsRuntimeError::InvalidCertificate {
            name: "SNI directory".to_string(),
            reason: "directory name is not UTF-8".to_string(),
        })?;
        if !is_discoverable_cert_domain_dir(name) {
            continue;
        }
        let metadata = fs::metadata(&path).map_err(|source| TlsRuntimeError::SourceIo {
            path: path.clone(),
            source,
        })?;
        if !metadata.is_dir() {
            continue;
        }
        if let Some(pair) = read_cert_key_pair_strict(&path, &options.cert_filename, &options.key_filename, name, true)? {
            pairs.insert(name.to_string(), pair);
        }
    }
    Ok(pairs)
}

pub(crate) fn read_optional_tls_file(path: &Path) -> Result<Option<Vec<u8>>, crate::error::TlsRuntimeError> {
    use crate::error::TlsRuntimeError;
    match fs::symlink_metadata(path) {
        Ok(_) => fs::read(path).map(Some).map_err(|source| TlsRuntimeError::SourceIo {
            path: path.to_path_buf(),
            source,
        }),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            // A disappearing pinned generation is an error, not optional absence.
            if let Some(parent) = path.parent() {
                fs::read_dir(parent).map_err(|source| TlsRuntimeError::SourceIo {
                    path: parent.to_path_buf(),
                    source,
                })?;
            }
            Ok(None)
        }
        Err(source) => Err(TlsRuntimeError::SourceIo {
            path: path.to_path_buf(),
            source,
        }),
    }
}

pub(crate) fn parse_certificate_pem(
    pem: &[u8],
    name: &str,
) -> Result<Vec<CertificateDer<'static>>, crate::error::TlsRuntimeError> {
    use crate::error::TlsRuntimeError;
    let certs = CertificateDer::pem_slice_iter(pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| TlsRuntimeError::InvalidCertificate {
            name: name.to_string(),
            reason: error.to_string(),
        })?;
    if certs.is_empty() {
        return Err(TlsRuntimeError::InvalidCertificate {
            name: name.to_string(),
            reason: "empty certificate PEM".to_string(),
        });
    }
    for cert in &certs {
        let (remaining, _) =
            x509_parser::parse_x509_certificate(cert.as_ref()).map_err(|error| TlsRuntimeError::InvalidCertificate {
                name: name.to_string(),
                reason: error.to_string(),
            })?;
        if !remaining.is_empty() {
            return Err(TlsRuntimeError::InvalidCertificate {
                name: name.to_string(),
                reason: "trailing certificate DER".to_string(),
            });
        }
    }
    Ok(certs)
}

pub(crate) fn parse_private_key_pem(pem: &[u8], name: &str) -> Result<PrivateKeyDer<'static>, crate::error::TlsRuntimeError> {
    PrivateKeyDer::from_pem_slice(pem).map_err(|error| crate::error::TlsRuntimeError::InvalidPrivateKey {
        name: name.to_string(),
        reason: error.to_string(),
    })
}

pub(crate) fn read_cert_key_pair_strict(
    dir: &Path,
    cert_filename: &str,
    key_filename: &str,
    name: &str,
    server: bool,
) -> Result<Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>, crate::error::TlsRuntimeError> {
    let cert = read_optional_tls_file(&dir.join(cert_filename))?;
    let key = read_optional_tls_file(&dir.join(key_filename))?;
    match (cert, key) {
        (None, None) => Ok(None),
        (Some(cert), Some(key)) => {
            let certs = parse_certificate_pem(&cert, name)?;
            let key = parse_private_key_pem(&key, name)?;
            validate_certified_key(&certs, &key, name, server)?;
            Ok(Some((certs, key)))
        }
        _ => Err(crate::error::TlsRuntimeError::IncompleteIdentity { name: name.to_string() }),
    }
}

/// Validate before publication, including the default certificate that bypasses
/// rustls' SNI name checks.
pub fn validate_certified_key(
    certs: &[CertificateDer<'static>],
    key: &PrivateKeyDer<'static>,
    name: &str,
    server: bool,
) -> Result<CertifiedKey, crate::error::TlsRuntimeError> {
    use crate::error::TlsRuntimeError;
    if certs.is_empty() {
        return Err(TlsRuntimeError::InvalidCertificate {
            name: name.to_string(),
            reason: "empty certificate chain".to_string(),
        });
    }
    for (index, cert) in certs.iter().enumerate() {
        let (remaining, parsed) =
            x509_parser::parse_x509_certificate(cert.as_ref()).map_err(|error| TlsRuntimeError::InvalidCertificate {
                name: name.to_string(),
                reason: error.to_string(),
            })?;
        if !remaining.is_empty() {
            return Err(TlsRuntimeError::InvalidCertificate {
                name: name.to_string(),
                reason: "trailing certificate DER".to_string(),
            });
        }
        if index == 0 {
            if !parsed.validity().is_valid() {
                return Err(TlsRuntimeError::CertificateValidity { name: name.to_string() });
            }
            if parsed
                .extended_key_usage()
                .map_err(|error| TlsRuntimeError::InvalidCertificate {
                    name: name.to_string(),
                    reason: error.to_string(),
                })?
                .is_some_and(|eku| {
                    if server {
                        !eku.value.server_auth
                    } else {
                        !eku.value.client_auth
                    }
                })
            {
                return Err(if server {
                    TlsRuntimeError::InvalidServerEku { name: name.to_string() }
                } else {
                    TlsRuntimeError::InvalidClientEku { name: name.to_string() }
                });
            }
        }
    }
    let certified =
        CertifiedKey::from_der(certs.to_vec(), key.clone_key(), &crate::default_crypto_provider()).map_err(|source| {
            TlsRuntimeError::InvalidCertifiedKey {
                name: name.to_string(),
                source,
            }
        })?;
    certified
        .keys_match()
        .map_err(|source| TlsRuntimeError::InvalidCertifiedKey {
            name: name.to_string(),
            source,
        })?;
    if server && name != "default" {
        let mut sni = ResolvesServerCertUsingSni::new();
        sni.add(name, certified.clone())
            .map_err(|source| TlsRuntimeError::InvalidCertifiedKey {
                name: name.to_string(),
                source,
            })?;
    }
    Ok(certified)
}

fn load_cert_key_pair(cert_path: &str, key_path: &str) -> io::Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)> {
    let certs = load_certs(cert_path)?;
    let key = load_private_key(key_path)?;
    Ok((certs, key))
}

fn inspect_cert_key_pair(dir: &Path, cert_filename: &str, key_filename: &str) -> TlsCertPairInspection {
    let cert_path = dir.join(cert_filename);
    let key_path = dir.join(key_filename);
    let cert_exists = cert_path.exists();
    let key_exists = key_path.exists();

    let status = match (cert_exists, key_exists) {
        (false, false) => TlsCertPairStatus::MissingBoth,
        (false, true) => TlsCertPairStatus::MissingCert,
        (true, false) => TlsCertPairStatus::MissingKey,
        (true, true) => match cert_key_pair_utf8_paths(&cert_path, &key_path) {
            Ok((cert_path, key_path)) => match load_cert_key_pair(cert_path, key_path) {
                Ok(_) => TlsCertPairStatus::Valid,
                Err(err) => TlsCertPairStatus::Invalid { error: err.to_string() },
            },
            Err(err) => TlsCertPairStatus::Invalid { error: err.to_string() },
        },
    };

    TlsCertPairInspection {
        cert_path,
        key_path,
        status,
    }
}

fn cert_key_pair_utf8_paths<'a>(cert_path: &'a Path, key_path: &'a Path) -> io::Result<(&'a str, &'a str)> {
    let cert_path = cert_path
        .to_str()
        .ok_or_else(|| certs_error(format!("Invalid UTF-8 in certificate path: {cert_path:?}")))?;
    let key_path = key_path
        .to_str()
        .ok_or_else(|| certs_error(format!("Invalid UTF-8 in key path: {key_path:?}")))?;
    Ok((cert_path, key_path))
}

pub fn create_multi_cert_resolver(
    cert_key_pairs: HashMap<String, (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
) -> io::Result<impl ResolvesServerCert> {
    #[derive(Debug)]
    struct MultiCertResolver {
        cert_resolver: ResolvesServerCertUsingSni,
        default_cert: Option<Arc<CertifiedKey>>,
    }

    impl ResolvesServerCert for MultiCertResolver {
        fn resolve(&self, client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
            if let Some(cert) = self.cert_resolver.resolve(client_hello) {
                return Some(cert);
            }

            self.default_cert.clone()
        }
    }

    let mut resolver = ResolvesServerCertUsingSni::new();
    let mut default_cert = None;

    for (domain, (certs, key)) in cert_key_pairs {
        let certified_key = validate_certified_key(&certs, &key, &domain, true).map_err(io::Error::other)?;
        if domain == "default" {
            default_cert = Some(Arc::new(certified_key));
        } else {
            resolver
                .add(&domain, certified_key)
                .map_err(|e| certs_error(format!("failed to add a domain name certificate:{domain},err: {e:?}")))?;
        }
    }

    Ok(MultiCertResolver {
        cert_resolver: resolver,
        default_cert,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::io::ErrorKind;
    use std::path::PathBuf;
    use tempfile::TempDir;

    fn default_load_options(path: impl Into<PathBuf>) -> CertDirectoryLoadOptions {
        CertDirectoryLoadOptions::builder(path, "rustfs_cert.pem", "rustfs_key.pem").build()
    }

    fn write_test_cert_pair(dir: &std::path::Path) {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["example.com".to_string()]).expect("cert should generate");
        fs::write(dir.join("rustfs_cert.pem"), cert.pem()).expect("cert should write");
        fs::write(dir.join("rustfs_key.pem"), signing_key.serialize_pem()).expect("key should write");
    }

    #[test]
    fn test_certs_error_function() {
        let error_msg = "Test error message";
        let error = certs_error(error_msg.to_string());

        assert_eq!(error.kind(), ErrorKind::Other);
        assert_eq!(error.to_string(), error_msg);
    }

    #[test]
    fn test_load_certs_file_not_found() {
        let result = load_certs("non_existent_file.pem");
        assert!(result.is_err());

        let error = result.expect_err("missing cert should error");
        assert_eq!(error.kind(), ErrorKind::Other);
        assert!(error.to_string().contains("failed to open"));
    }

    #[test]
    fn test_load_private_key_file_not_found() {
        let result = load_private_key("non_existent_key.pem");
        assert!(result.is_err());

        let error = result.expect_err("missing key should error");
        assert_eq!(error.kind(), ErrorKind::Other);
        assert!(error.to_string().contains("failed to open"));
    }

    #[test]
    fn test_load_all_certs_from_directory_empty() {
        let temp_dir = TempDir::new().expect("tempdir should create");
        let result = load_all_certs_from_directory(default_load_options(temp_dir.path()));
        assert!(result.is_err());
        let error = result.expect_err("empty directory should error");
        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert!(error.to_string().contains("No valid certificate/private key pair found"));
    }

    #[test]
    fn test_load_all_certs_skips_kubernetes_secret_projection_dirs() {
        let temp_dir = TempDir::new().expect("tempdir should create");
        write_test_cert_pair(temp_dir.path());

        let domain_dir = temp_dir.path().join("example.com");
        fs::create_dir(&domain_dir).expect("domain dir should create");
        write_test_cert_pair(&domain_dir);

        for internal_dir_name in ["..data", "..2026_04_28_18_33_53.4209048473"] {
            let internal_dir = temp_dir.path().join(internal_dir_name);
            fs::create_dir(&internal_dir).expect("internal dir should create");
            write_test_cert_pair(&internal_dir);
        }

        let certs = load_all_certs_from_directory(default_load_options(temp_dir.path())).expect("certs should load");
        assert!(certs.contains_key("default"));
        assert!(certs.contains_key("example.com"));
        assert!(!certs.contains_key("..data"));
        assert_eq!(certs.len(), 2);
    }

    #[test]
    fn test_inspect_cert_directory_reports_valid_root_and_domain_pairs() {
        let temp_dir = TempDir::new().expect("tempdir should create");
        write_test_cert_pair(temp_dir.path());

        let domain_dir = temp_dir.path().join("example.com");
        fs::create_dir(&domain_dir).expect("domain dir should create");
        write_test_cert_pair(&domain_dir);

        let inspection = inspect_cert_directory(default_load_options(temp_dir.path())).expect("inspection should succeed");
        assert!(inspection.has_valid_root_pair());
        assert_eq!(inspection.valid_domain_names(), vec!["example.com"]);
        assert_eq!(inspection.domain_pairs.len(), 1);
        assert!(inspection.domain_pairs[0].pair.is_valid());
    }

    #[test]
    fn test_inspect_cert_directory_reports_invalid_and_missing_pairs() {
        let temp_dir = TempDir::new().expect("tempdir should create");
        fs::write(temp_dir.path().join("rustfs_cert.pem"), "invalid certificate").expect("invalid cert should write");
        fs::write(temp_dir.path().join("rustfs_key.pem"), "invalid key").expect("invalid key should write");

        let domain_dir = temp_dir.path().join("broken.example.com");
        fs::create_dir(&domain_dir).expect("domain dir should create");
        fs::write(domain_dir.join("rustfs_cert.pem"), "invalid certificate").expect("invalid cert should write");

        let inspection = inspect_cert_directory(default_load_options(temp_dir.path())).expect("inspection should succeed");
        assert!(matches!(inspection.root_pair.status, TlsCertPairStatus::Invalid { .. }));
        assert_eq!(inspection.domain_pairs.len(), 1);
        assert_eq!(inspection.domain_pairs[0].pair.status, TlsCertPairStatus::MissingKey);
    }
}
