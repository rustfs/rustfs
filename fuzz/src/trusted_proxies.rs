// Copyright 2026 RustFS Team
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

//! Fuzzing for `rustfs-trusted-proxies`: `Forwarded` (RFC 7239), `X-Forwarded-For`, `X-Real-IP`,
//! IPv4-mapped IPv6 equivalence, CIDR hop trust chains, and anti-spoofing invariants.

use std::convert::Infallible;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use arbitrary::Unstructured;
use http::{HeaderMap, HeaderName, HeaderValue, Request, Response, StatusCode};
use ipnetwork::IpNetwork;
use rustfs_trusted_proxies::{
    CacheConfig, ClientInfo, IpUtils, ProxyChainAnalyzer, ProxyValidator, TrustedProxy, TrustedProxyConfig, TrustedProxyLayer,
    ValidationMode, ValidationUtils, is_valid_ip_address,
};
use tower::{Layer, ServiceExt, service_fn};

const MAX_BYTES: usize = 16 * 1024;

pub fn fuzz_trusted_proxies_forwarding(data: &[u8]) {
    let capped = if data.len() > MAX_BYTES { &data[..MAX_BYTES] } else { data };
    let lossy = String::from_utf8_lossy(capped);
    let text = crate::clamp_utf8(&lossy, 2048);

    // 1. Raw validation & IP parser consistency invariants.
    let xff_valid = ValidationUtils::validate_x_forwarded_for(text);
    let parsed_xff = ProxyValidator::parse_x_forwarded_for(text);
    if xff_valid {
        assert!(
            !parsed_xff.is_empty(),
            "ValidationUtils::validate_x_forwarded_for accepted {text:?} with 0 parseable IPs"
        );
    }
    let _ = ValidationUtils::extract_ip_part(text);
    let _ = ValidationUtils::validate_forwarded_header(text);
    let _ = ValidationUtils::validate_header_value(text);
    let _ = ValidationUtils::validate_cidr(text);
    let _ = IpUtils::parse_ip_or_cidr(text);
    let _ = IpUtils::parse_ip_list(text);
    let _ = IpUtils::parse_network_list(text);

    // 2. Structured anti-spoofing, cross-header smuggling, and IPv4-mapped IPv6 invariants.
    let mut u = Unstructured::new(capped);
    exercise_proxy_trust_invariants(&mut u, text);
}

fn exercise_proxy_trust_invariants(u: &mut Unstructured<'_>, fallback_hdr: &str) {
    let trusted_cidr: IpNetwork = "10.99.0.0/16".parse().expect("valid trusted CIDR");
    let proxies = vec![
        TrustedProxy::Cidr(trusted_cidr),
        TrustedProxy::Single(IpAddr::V4(Ipv4Addr::new(172, 16, 0, 10))),
    ];
    let private_nets = vec!["10.0.0.0/8".parse().expect("cidr"), "172.16.0.0/12".parse().expect("cidr")];

    let mut headers = HeaderMap::new();
    for name in [
        "x-forwarded-for",
        "forwarded",
        "x-real-ip",
        "x-forwarded-host",
        "x-forwarded-proto",
    ] {
        let should_insert: bool = u.arbitrary().unwrap_or(true);
        if should_insert {
            let val_str = u
                .arbitrary::<String>()
                .map(|s| crate::clamp_utf8(&s, 256).to_string())
                .unwrap_or_else(|_| fallback_hdr.to_string());
            if let Ok(hv) = HeaderValue::from_str(&val_str) {
                headers.insert(HeaderName::from_static(name), hv);
            }
        }
    }
    let _ = ValidationUtils::validate_headers(&headers);

    let no_cache = CacheConfig {
        capacity: 0,
        ttl_seconds: 1,
        cleanup_interval_seconds: 60,
    };

    // Invariant A: Untrusted direct peer MUST NEVER spoof real_ip, forwarded_host, or forwarded_proto.
    let untrusted_octet: u8 = u.int_in_range(1..=250).unwrap_or(42);
    let untrusted_ip = IpAddr::V4(Ipv4Addr::new(198, 51, 100, untrusted_octet));
    let _ = is_valid_ip_address(&untrusted_ip);
    let _ = ValidationUtils::validate_ip_in_range(&untrusted_ip, &["10.99.0.0/16".to_string()]);
    let untrusted_peer = SocketAddr::new(untrusted_ip, 54321);

    for mode in [ValidationMode::Lenient, ValidationMode::Strict, ValidationMode::HopByHop] {
        for rfc7239 in [false, true] {
            let cfg = TrustedProxyConfig::new(proxies.clone(), mode, rfc7239, 8, false, private_nets.clone());
            let validator = ProxyValidator::with_cache_config(cfg, no_cache.clone(), None);
            if let Ok(info) = validator.validate_request(Some(untrusted_peer), &headers) {
                assert_eq!(info.real_ip.to_string(), IpUtils::canonical_ip(&untrusted_ip));
                assert!(!info.is_from_trusted_proxy);
                assert_eq!(info.forwarded_host, None);
                assert_eq!(info.forwarded_proto, None);
            }
        }
    }

    // Also verify default runtime `TrustedProxyLayer` against untrusted direct peers.
    crate::shared_runtime().block_on(async {
        let layer = TrustedProxyLayer::with_trusted_proxies(proxies.clone());
        let svc = layer.layer(service_fn(|req: Request<()>| async move {
            let info = req.extensions().get::<ClientInfo>().cloned();
            Ok::<_, Infallible>(Response::new(info))
        }));
        let mut req = Request::new(());
        *req.headers_mut() = headers.clone();
        req.extensions_mut().insert(untrusted_peer);
        let resp = svc.oneshot(req).await.expect("infallible service");
        assert_eq!(resp.status(), StatusCode::OK);
        if let Some(info) = resp.into_body() {
            assert_eq!(info.real_ip.to_string(), IpUtils::canonical_ip(&untrusted_ip));
            assert!(!info.is_from_trusted_proxy);
        }
    });

    // Invariant B: Trusted peer IPv4 vs IPv4-mapped IPv6 canonical equivalence & HopByHop left-spoofing resistance.
    let trusted_v4 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 99, 1, 5)), 8080);
    let trusted_v6_mapped = SocketAddr::new(IpAddr::V6(Ipv6Addr::new(0, 0, 0, 0, 0, 0xffff, 0x0a63, 0x0105)), 8080);

    let cfg = TrustedProxyConfig::new(proxies.clone(), ValidationMode::HopByHop, false, 8, false, private_nets.clone());
    let validator = ProxyValidator::with_cache_config(cfg.clone(), no_cache.clone(), None);
    let res_v4 = validator.validate_request(Some(trusted_v4), &headers);
    let res_v6 = validator.validate_request(Some(trusted_v6_mapped), &headers);
    assert_eq!(
        res_v4.is_ok(),
        res_v6.is_ok(),
        "IPv4 and IPv4-mapped IPv6 trusted peer decisions diverged"
    );
    if let (Ok(i4), Ok(i6)) = (res_v4, res_v6) {
        assert_eq!(i4.real_ip, i6.real_ip);
    }

    // Leftmost attacker spoofing test: prepending arbitrary spoofed IP before real untrusted client IP `203.0.113.7`
    // when coming through trusted proxy `10.99.0.2` MUST always resolve `203.0.113.7`.
    let spoof_ip = IpAddr::V4(Ipv4Addr::new(
        u.int_in_range(1..=223).unwrap_or(8),
        u.arbitrary().unwrap_or(8),
        u.arbitrary().unwrap_or(4),
        u.int_in_range(1..=254).unwrap_or(4),
    ));
    let mut hop_headers = HeaderMap::new();
    let chain_val = format!("{spoof_ip}, 203.0.113.7, 10.99.0.2");
    hop_headers.insert(
        HeaderName::from_static("x-forwarded-for"),
        HeaderValue::from_str(&chain_val).expect("valid xff"),
    );
    let hop_info = validator
        .validate_request(Some(trusted_v4), &hop_headers)
        .expect("valid hop-by-hop XFF");
    assert_eq!(
        hop_info.real_ip,
        IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7)),
        "HopByHop trusted proxy allowed leftmost XFF spoofing"
    );

    let analyzer = ProxyChainAnalyzer::new(cfg);
    let parsed_chain = ProxyValidator::parse_x_forwarded_for(&chain_val);
    let _ = analyzer.analyze_chain(&parsed_chain, trusted_v4.ip(), &hop_headers);
}
