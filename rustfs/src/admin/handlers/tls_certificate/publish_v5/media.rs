// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use rustls::{
    RootCertStore,
    client::verify_server_cert_signed_by_trust_anchor,
    pki_types::{CertificateDer, PrivateKeyDer, UnixTime, pem::PemObject},
    server::ParsedCertificate,
};

// Validate only the supplied chain. The last CA anchors this coherence check;
// publication never adds trust anchors to the server or to clients.
fn validate_chain(chain: &[CertificateDer<'static>]) -> S3Result<()> {
    let (leaf, issuers) = chain.split_first().ok_or_else(invalid)?;
    let Some((last, intermediates)) = issuers.split_last() else { return Ok(()) };
    for pair in chain.windows(2) {
        let (_, child) = x509_parser::parse_x509_certificate(&pair[0]).map_err(|_| invalid())?;
        let (_, issuer) = x509_parser::parse_x509_certificate(&pair[1]).map_err(|_| invalid())?;
        if child.issuer() != issuer.subject()
            || !issuer.validity().is_valid()
            || !issuer.is_ca()
            || issuer
                .key_usage()
                .map_err(|_| invalid())?
                .is_some_and(|usage| !usage.value.key_cert_sign())
        {
            return Err(invalid());
        }
    }
    let mut roots = RootCertStore::empty();
    roots.add(last.clone()).map_err(|_| invalid())?;
    let cert = ParsedCertificate::try_from(leaf).map_err(|_| invalid())?;
    verify_server_cert_signed_by_trust_anchor(
        &cert,
        &roots,
        intermediates,
        UnixTime::now(),
        rustfs_tls_runtime::default_crypto_provider()
            .signature_verification_algorithms
            .all,
    )
    .map_err(|_| invalid())
}

pub(super) fn decode(input: &Input, data: &[u8], generation: Uuid) -> S3Result<PublishRequest> {
    if !data.trim_ascii_start().starts_with(b"{") {
        return Err(invalid());
    }
    let mut request: PublishRequest = serde_json::from_slice(data).map_err(|_| invalid())?;
    if request.schema_version != tls_publish::SCHEMA
        || request.resource_id != input.resource_id
        || request.expected_target_revision != input.expected_target_revision
        || request.issuance_id.to_string() != input.issuance_id
        || request.certificate_pem.len() > tls_publish::MAX_CERT
        || request.private_key_pem.len() > tls_publish::MAX_KEY
    {
        return Err(invalid());
    }
    let chain = CertificateDer::pem_slice_iter(request.certificate_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| invalid())?;
    let key = PrivateKeyDer::from_pem_slice(request.private_key_pem.as_bytes()).map_err(|_| invalid())?;
    rustfs_tls_runtime::validate_certified_key(&chain, &key, "default", true).map_err(|_| invalid())?;
    validate_chain(&chain)?;
    request.reserved_revision = Some(generation);
    Ok(request)
}
