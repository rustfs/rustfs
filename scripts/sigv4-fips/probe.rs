// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 RustFS Team

use std::future::Future;
use std::hint::black_box;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use http::{Method, Request, StatusCode};
use http_body_util::BodyExt as _;
use rustfs_gateway::{
    ClockSkewAck, Credentials, Decision, FixedClock, Handler, HandlerError, HandlerResult, RegionSet, Req, Resp, S3Service,
    ServiceBuilder, SigV4Authenticator, StaticCredentials, decide_with, dto,
};
use rustfs_gateway_http::{ChunkScope, ChunkSeed, ChunkSigner, ChunkSigningKey, crypto};
use rustfs_gateway_sig::{PostPolicy, PostPolicyLimits, RequestNow, SecretBytes, SigV4aVerifyingKey, SigningKey};

const ACCESS_KEY: &str = "AKIDPROBE";
const SECRET_KEY: &[u8] = b"rustfs-fips-probe-secret";
const FIXED_UNIX_SECONDS: i64 = 1_440_938_160;
const AMZ_DATE: &str = "20150830T123600Z";
const SCOPE: &str = "20150830/us-east-1/s3/aws4_request";
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

const CANONICAL_REQUEST: &[u8] = b"canonical request";
const FRAGMENTS: [&[u8]; 2] = [b"first", b"second"];
const HMAC_KEY: [u8; 32] = [0x31; 32];
const STRING_TO_SIGN: &[u8] = b"string to sign";

// Precomputed SigV4 and P-256 test vectors so each verification probe invokes only the inbound
// verifier on the calling thread and never masks a missing FIPS call with client-side signing.
const SIG_HEADER_GET: &str = "ca342a99437943d4a6631292e6d86c55eb5c2e2fc5a6997601fffe14a6e7d31c";
const SIG_PRESIGNED_GET: &str = "502232b020ce871bc1703897e07dc1ebf1f74638f69c29a8fc8548a040a164ae";
const SIGNED_BODY: &[u8] = b"fips-signed-payload";
const SIGNED_BODY_SHA256: &str = "99037bed2d66a7313d8cb1e14cff1ddbab0eb9884fb98251cc15262fa00cc3ce";
const SIG_PUT_PAYLOAD: &str = "9f43f1bc6acc83d211d3b42d9960e730a509226b2a29222ac80cd9d1fb42f3ed";
const POST_POLICY_DOC: &str = "eyJleHBpcmF0aW9uIjoiMjAxNS0wOC0zMFQxMzozNjowMFoiLCJjb25kaXRpb25zIjpbeyJidWNrZXQiOiJleGFtcGxlLWJ1Y2tldCJ9LFsic3RhcnRzLXdpdGgiLCIka2V5IiwidXBsb2Fkcy8iXSx7IngtYW16LWFsZ29yaXRobSI6IkFXUzQtSE1BQy1TSEEyNTYifSx7IngtYW16LWNyZWRlbnRpYWwiOiJBS0lERVhBTVBMRS8yMDE1MDgzMC91cy1lYXN0LTEvczMvYXdzNF9yZXF1ZXN0In0seyJ4LWFtei1kYXRlIjoiMjAxNTA4MzBUMTIzNjAwWiJ9XX0=";
const SIG_POST_POLICY: &str = "a9be6e204e4f661096c43ae2b6a20e14d63b373b77684b596c449d9e5b1d8139";
const TAG_CHUNK: [u8; 32] = [
    89, 21, 250, 117, 28, 104, 88, 216, 170, 192, 133, 123, 61, 211, 41, 176, 171, 49, 155, 21, 114, 254, 39, 199, 74, 158, 150,
    28, 39, 193, 103, 94,
];
const P256_UNCOMPRESSED_PUB: [u8; 65] = [
    0x04, 0x3b, 0x2e, 0x8e, 0x57, 0x74, 0xb5, 0x90, 0xfa, 0xf2, 0x54, 0xf6, 0x5d, 0x0c, 0xea, 0xc5, 0x93, 0x99, 0xe5, 0x71, 0xc7,
    0x37, 0xc5, 0xa7, 0xd1, 0x2c, 0xff, 0x08, 0x06, 0x14, 0xdd, 0x8d, 0xc4, 0xd2, 0xce, 0x6b, 0x2d, 0x22, 0x27, 0xba, 0x46, 0x0f,
    0x8f, 0x48, 0xdb, 0x94, 0x10, 0x3c, 0x50, 0x81, 0xec, 0x33, 0xeb, 0x01, 0xa9, 0x34, 0x4c, 0x65, 0x58, 0xac, 0x9f, 0xf5, 0x19,
    0x3c, 0x73,
];
const P256_SIG_DER: &[u8] = &[
    0x30, 0x44, 0x02, 0x20, 0x6b, 0x8e, 0xd3, 0xe3, 0x76, 0x48, 0x0e, 0xe7, 0xbe, 0x6f, 0x11, 0x93, 0x9a, 0x7b, 0xec, 0xa3, 0xc0,
    0xf0, 0x1c, 0xbc, 0x36, 0xc3, 0xcb, 0xf7, 0x48, 0x16, 0x5d, 0xdb, 0xe1, 0x10, 0xb5, 0x74, 0x02, 0x20, 0x67, 0xb8, 0x6e, 0x70,
    0x32, 0x1f, 0xb3, 0x5e, 0xc0, 0x02, 0x0c, 0x22, 0x8b, 0xdf, 0xaa, 0xab, 0xf4, 0x41, 0xea, 0x9b, 0xeb, 0x3f, 0x29, 0x86, 0xe4,
    0xbb, 0xeb, 0xed, 0xc3, 0x37, 0x30, 0xfb,
];
const P256_MESSAGE: &[u8] = b"AWS4-ECDSA-P256-SHA256 probe string to sign";

struct ProbeHandler;

fn assert_probe_principal<Op: rustfs_gateway::Operation>(req: &Req<Op>) {
    assert_eq!(req.context().principal().map(|p| p.access_key_id()), Some(ACCESS_KEY));
}

impl Handler<dto::ListBuckets> for ProbeHandler {
    async fn call(&self, req: Req<dto::ListBuckets>) -> HandlerResult<dto::ListBuckets> {
        assert_probe_principal(&req);
        Ok(Resp::new(dto::ListBucketsOutput::default()))
    }
}

impl Handler<dto::PutObject> for ProbeHandler {
    async fn call(&self, req: Req<dto::PutObject>) -> HandlerResult<dto::PutObject> {
        assert_probe_principal(&req);
        let body = req
            .into_input()
            .body
            .expect("request body")
            .into_body()
            .collect()
            .await
            .map_err(|_| HandlerError::internal_error("body stream failed"))?
            .to_bytes();
        assert_eq!(body.as_ref(), SIGNED_BODY);
        Ok(Resp::new(dto::PutObjectOutput::default()))
    }
}

fn poll_ready<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    match future.as_mut().poll(&mut cx) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("in-memory gateway probe unexpectedly yielded Poll::Pending"),
    }
}

fn gateway_service() -> S3Service {
    let credentials = StaticCredentials::new().with(Credentials::new(ACCESS_KEY, SECRET_KEY).expect("probe credentials"));
    let regions = RegionSet::new(["us-east-1"]).expect("probe region");
    let authenticator = SigV4Authenticator::new(Arc::new(credentials), regions).rustfs_profile();
    let handler = Arc::new(ProbeHandler);
    ServiceBuilder::new()
        .rustfs_profile()
        .clock_with_skew_ack(
            FixedClock::at_unix_seconds(FIXED_UNIX_SECONDS),
            ClockSkewAck::i_understand_a_skewed_clock_can_disable_signature_expiry(),
        )
        .authenticator(authenticator)
        .authorizer(decide_with(|req| {
            if req.identity.is_some() {
                Decision::Allow
            } else {
                Decision::Deny
            }
        }))
        .register::<dto::ListBuckets, _>(Arc::clone(&handler))
        .register::<dto::PutObject, _>(handler)
        .build()
        .expect("probe service builds")
}

fn sigv4_authorization(signature: &str) -> String {
    format!(
        "AWS4-HMAC-SHA256 Credential={ACCESS_KEY}/{SCOPE}, \
         SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={signature}"
    )
}

fn signed_header_request(
    method: Method,
    uri: &str,
    payload_sha256: &str,
    signature: &str,
    body: &'static [u8],
) -> Request<Bytes> {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("host", "localhost")
        .header("x-amz-date", AMZ_DATE)
        .header("x-amz-content-sha256", payload_sha256)
        .header("authorization", sigv4_authorization(signature));
    if !body.is_empty() {
        builder = builder.header("content-length", body.len().to_string());
    }
    builder.body(Bytes::from_static(body)).expect("probe SigV4 request")
}

fn call_status(service: &S3Service, req: Request<Bytes>) -> StatusCode {
    poll_ready(service.call_bytes(req)).status()
}

fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("control") => {
            assert_eq!(crypto::BACKEND, "aws-lc-fips");
            assert!(crypto::fips_mode_active());
        }
        Some("sha256") => {
            black_box(rustfs_utils::crypto::hex_sha256(CANONICAL_REQUEST, str::len));
        }
        Some("fragments") => {
            let fragments = FRAGMENTS.map(Into::into);
            black_box(rustfs_utils::crypto::hex_sha256_chunk(&fragments, str::len));
        }
        Some("hmac") => {
            black_box(rustfs_utils::crypto::hmac_sha256(HMAC_KEY, STRING_TO_SIGN));
        }
        Some("gateway-sha256") => {
            black_box(crypto::sha256(CANONICAL_REQUEST));
        }
        Some("gateway-sha256-stream") => {
            let mut hasher = crypto::Sha256::new();
            for fragment in FRAGMENTS {
                hasher.update(fragment);
            }
            black_box(hasher.finalize());
        }
        Some("gateway-hmac") => {
            let tag = crypto::hmac_sha256(&HMAC_KEY, STRING_TO_SIGN);
            assert_eq!(tag, rustfs_utils::crypto::hmac_sha256(HMAC_KEY, STRING_TO_SIGN));
            black_box(tag);
        }
        Some("gateway-sigv4-header") => {
            let service = gateway_service();
            let req = signed_header_request(Method::GET, "/", EMPTY_SHA256, SIG_HEADER_GET, b"");
            assert_eq!(call_status(&service, req), StatusCode::OK);
        }
        Some("gateway-sigv4-presigned") => {
            let service = gateway_service();
            let uri = format!(
                "/?X-Amz-Algorithm=AWS4-HMAC-SHA256\
                 &X-Amz-Credential={ACCESS_KEY}%2F20150830%2Fus-east-1%2Fs3%2Faws4_request\
                 &X-Amz-Date={AMZ_DATE}&X-Amz-Expires=300&X-Amz-SignedHeaders=host\
                 &X-Amz-Signature={SIG_PRESIGNED_GET}"
            );
            let req = Request::builder()
                .method(Method::GET)
                .uri(uri)
                .header("host", "localhost")
                .body(Bytes::new())
                .expect("presigned SigV4 request");
            assert_eq!(call_status(&service, req), StatusCode::OK);
        }
        Some("gateway-payload-sha256") => {
            let service = gateway_service();
            let make_put = |body: &'static [u8]| {
                signed_header_request(Method::PUT, "/probe-bucket/probe-key", SIGNED_BODY_SHA256, SIG_PUT_PAYLOAD, body)
            };
            assert_eq!(call_status(&service, make_put(SIGNED_BODY)), StatusCode::OK);
            assert_eq!(call_status(&service, make_put(b"tampered-body-bytes")), StatusCode::BAD_REQUEST);
        }
        Some("gateway-post-policy") => {
            let credential = format!("AKIDEXAMPLE/{SCOPE}");
            let fields = [
                ("key", "uploads/${filename}"),
                ("bucket", "example-bucket"),
                ("x-amz-algorithm", "AWS4-HMAC-SHA256"),
                ("x-amz-credential", credential.as_str()),
                ("x-amz-date", AMZ_DATE),
                ("x-amz-signature", SIG_POST_POLICY),
                ("policy", POST_POLICY_DOC),
            ];
            let policy = PostPolicy::parse(
                &fields,
                "report.txt",
                PostPolicyLimits::default(),
                RequestNow::from_unix_seconds(FIXED_UNIX_SECONDS),
            )
            .expect("valid POST policy");
            policy
                .verify(&SigningKey::from_array([7u8; 32]))
                .expect("POST policy signature verifies");
        }
        Some("gateway-chunked") => {
            let scope = ChunkScope::new(SCOPE, AMZ_DATE).expect("chunk scope");
            let mut signer = ChunkSigner::new(
                ChunkSigningKey::from_derived([7u8; 32]),
                scope,
                ChunkSeed::from_request_signature([9u8; 32]),
            );
            signer.update(b"chunk-");
            signer.update(b"payload");
            signer.verify_chunk(&TAG_CHUNK).expect("chunk signature verifies");
        }
        Some("gateway-sigv4a") => {
            let derived = SigV4aVerifyingKey::derive(ACCESS_KEY, &SecretBytes::new(SECRET_KEY)).expect("SigV4a KDF");
            black_box(derived.compressed_sec1());
            let pubkey = crypto::P256VerifyingKey::from_sec1(&P256_UNCOMPRESSED_PUB).expect("P-256 SEC1 key");
            let sig = crypto::P256DerSignature::from_der(P256_SIG_DER).expect("canonical DER signature");
            assert!(pubkey.verify_der(P256_MESSAGE, sig.as_bytes()));
        }
        _ => panic!("unknown SigV4 probe"),
    }
}
