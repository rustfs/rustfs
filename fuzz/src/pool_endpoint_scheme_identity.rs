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

//! Differential and algebraic property fuzzing for HTTP <-> HTTPS pool endpoint
//! identity (`pool_cmd_lines_match_modulo_http_scheme`,
//! `url_endpoints_match_modulo_http_scheme`, and `alternate_http_scheme_pool_cmd_line`).

use rustfs_ecstore::fuzz_exports::{
    alternate_http_scheme_pool_cmd_line, pool_cmd_lines_match_modulo_http_scheme, url_endpoints_match_modulo_http_scheme,
};

pub fn fuzz_pool_endpoint_scheme_identity(data: &[u8]) {
    let text = String::from_utf8_lossy(data);
    let clamped = crate::clamp_utf8(&text, 2048);

    // 1. Arbitrary pair fuzzing: symmetry and panic-freedom on untrusted byte splits.
    let mid = clamped.floor_char_boundary(clamped.len() / 2);
    let (left, right) = clamped.split_at(mid);
    let lr = pool_cmd_lines_match_modulo_http_scheme(left, right);
    let rl = pool_cmd_lines_match_modulo_http_scheme(right, left);
    assert_eq!(lr, rl, "pool_cmd_lines_match_modulo_http_scheme must be symmetric");

    let ulr = url_endpoints_match_modulo_http_scheme(left, right);
    let url_sym = url_endpoints_match_modulo_http_scheme(right, left);
    assert_eq!(ulr, url_sym, "url_endpoints_match_modulo_http_scheme must be symmetric");

    // 2. Canonicalized round-trip involution and scheme equivalence when `clamped` is itself a valid HTTP(S) pool cmd_line.
    // RFC 3986 §3.1 schemes are ASCII case-insensitive (`httP://` == `http://`), while
    // `alternate_http_scheme_pool_cmd_line` emits canonical lowercase `http://` / `https://`.
    if pool_cmd_lines_match_modulo_http_scheme(clamped, clamped) {
        let swapped = alternate_http_scheme_pool_cmd_line(clamped)
            .expect("every valid HTTP(S) pool cmd_line must produce an alternate-scheme cmd_line");
        assert!(
            !swapped.eq_ignore_ascii_case(clamped),
            "alternate scheme cmd_line must flip http <-> https"
        );
        let roundtrip =
            alternate_http_scheme_pool_cmd_line(&swapped).expect("canonical alternate-scheme cmd_line must flip back cleanly");
        assert!(
            pool_cmd_lines_match_modulo_http_scheme(clamped, &swapped),
            "valid HTTP(S) pool cmd_line must match its scheme-flipped counterpart"
        );
        assert!(
            pool_cmd_lines_match_modulo_http_scheme(clamped, &roundtrip),
            "canonicalized round-trip cmd_line must preserve pool endpoint identity"
        );
        assert_eq!(
            alternate_http_scheme_pool_cmd_line(&roundtrip).as_deref(),
            Some(swapped.as_str()),
            "alternate_http_scheme_pool_cmd_line must be an exact involution on canonical lowercase schemes"
        );
    }

    // 3. Structured generator from fuzzer bytes to stress ellipsis / port / domain / IPv6 invariants.
    if data.len() >= 6 {
        let is_https = (data[0] & 1) != 0;
        let use_ellipsis = (data[0] & 2) != 0;
        let use_port = (data[0] & 4) != 0;
        let upper_host = (data[0] & 8) != 0;
        let nodes = usize::from(data[1] % 6) + 2;
        let drives = usize::from(data[2] % 4) + 2;
        let port = u16::from_le_bytes([data[3], data[4]]).max(1);
        let alt_port = if port == 65535 { 65534 } else { port + 1 };

        let scheme_a = if is_https { "https" } else { "http" };
        let scheme_b = if is_https { "http" } else { "https" };
        let host_a = if upper_host { "P0-N" } else { "p0-n" };
        let dom_a = if upper_host { "RUSTFS.COM.CN" } else { "rustfs.com.cn" };
        let port_seg = if use_port { format!(":{port}") } else { String::new() };
        let alt_port_seg = format!(":{alt_port}");

        let (cmd_a, cmd_b, cmd_bad_port, cmd_bad_host, cmd_bad_path) = if use_ellipsis {
            (
                format!("{scheme_a}://{host_a}{{1...{nodes}}}.{dom_a}{port_seg}/data{{1...{drives}}}"),
                format!("{scheme_b}://p0-n{{1...{nodes}}}.rustfs.com.cn{port_seg}/data{{1...{drives}}}"),
                format!("{scheme_b}://p0-n{{1...{nodes}}}.rustfs.com.cn{alt_port_seg}/data{{1...{drives}}}"),
                format!("{scheme_b}://other-n{{1...{nodes}}}.rustfs.com.cn{port_seg}/data{{1...{drives}}}"),
                format!("{scheme_b}://p0-n{{1...{nodes}}}.rustfs.com.cn{port_seg}/other{{1...{drives}}}"),
            )
        } else {
            let mk = |sch: &str, hprefix: &str, dom: &str, pseg: &str, dprefix: &str| {
                (1..=drives)
                    .map(|d| format!("{sch}://{hprefix}1.{dom}{pseg}/{dprefix}{d}"))
                    .collect::<Vec<_>>()
                    .join(" ")
            };
            (
                mk(scheme_a, host_a, dom_a, &port_seg, "data"),
                mk(scheme_b, "p0-n", "rustfs.com.cn", &port_seg, "data"),
                mk(scheme_b, "p0-n", "rustfs.com.cn", &alt_port_seg, "data"),
                mk(scheme_b, "other-n", "rustfs.com.cn", &port_seg, "data"),
                mk(scheme_b, "p0-n", "rustfs.com.cn", &port_seg, "other"),
            )
        };

        assert!(pool_cmd_lines_match_modulo_http_scheme(&cmd_a, &cmd_b));
        assert!(!pool_cmd_lines_match_modulo_http_scheme(&cmd_a, &cmd_bad_port));
        assert!(!pool_cmd_lines_match_modulo_http_scheme(&cmd_a, &cmd_bad_host));
        assert!(!pool_cmd_lines_match_modulo_http_scheme(&cmd_a, &cmd_bad_path));
    }
}
