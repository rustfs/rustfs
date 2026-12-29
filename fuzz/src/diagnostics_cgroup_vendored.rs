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

//! Fuzzing for `rustfs-log-analyzer` (archive ingestion bomb guards & redaction invariants),
//! `rustfs-cgroup-resources` (procfs/cgroup v2 parsers), `rustfs-zip` (`SniffedReader` magic/decoders),
//! `vendor/nkeys` (Ed25519 & X25519 XKey box codecs), and `crates/zstd-compat` (context-reuse canary isolation).

use std::io::{Cursor, Read, Write};
use std::sync::Arc;

use arbitrary::Unstructured;
use nkeys::{KeyPair, KeyPairType, XKey, decode_seed, from_public_key};
use rustfs_log_analyzer::analyze::{AnalyzeOptions, Analyzer};
use rustfs_log_analyzer::ingest::{IngestOptions, IngestReport, ingest_reader};
use rustfs_log_analyzer::parse::LineParser;
use rustfs_log_analyzer::report::{ReportFormat, render};
use rustfs_log_analyzer::rules::{RuleEngine, seed_rule_set, seed_rules_with_external};
use rustfs_zip::CompressionFormat;
use tokio::io::AsyncReadExt;
use zstd::zstd_safe::{CCtx, CParameter, DCtx, DParameter, InBuffer, OutBuffer, ResetDirective};

const MAX_BYTES: usize = 24 * 1024;

pub fn fuzz_diagnostics_cgroup_and_vendored(data: &[u8]) {
    let capped = if data.len() > MAX_BYTES { &data[..MAX_BYTES] } else { data };
    let lossy = String::from_utf8_lossy(capped);
    let text = crate::clamp_utf8(&lossy, 2048);

    // 1. `rustfs-log-analyzer`: LineParser accounting, external rule JSON, archive ingest bomb guards, and redaction.
    exercise_log_analyzer(capped, text);

    // 2. `rustfs-cgroup-resources`: Unix procfs & cgroup v2 text parsers.
    #[cfg(unix)]
    exercise_cgroup_parsers(text);

    // 3. `rustfs-zip`: magic sniffer, lossless lookahead replay, and bounded stream decoders.
    exercise_zip_sniffer_and_decoders(capped, text);

    // 4. `vendor/nkeys` & `crates/zstd-compat`: cryptographic round-trips & zero cross-tenant context leakage.
    if let Ok((limit, bytes, current, p)) = Unstructured::new(capped).arbitrary::<(u64, u64, u64, u8)>() {
        use rustfs_cgroup_resources::memory::{MemoryPressure, MemoryTarget};
        let percent = u64::from(p % 100) + 1;
        if let Some(target) = MemoryTarget::new(Some(percent), Some(bytes)) {
            let expected = (u128::from(limit) * u128::from(percent) / 100).min(u128::from(bytes));
            let effective = target.effective(Some(limit));
            assert_eq!(u128::from(effective.unwrap_or(0)), expected);
            if let Some(bound) = effective {
                assert_eq!(MemoryPressure::Normal.next(current, bound) == MemoryPressure::High, current >= bound);
            }
        }
    }
    let mut u = Unstructured::new(capped);
    exercise_nkeys(text, &mut u);
    exercise_zstd_compat(capped, &mut u);
}

fn exercise_log_analyzer(raw: &[u8], text: &str) {
    let _ = seed_rules_with_external(text);

    let mut parser = LineParser::new(Arc::from("acme-corp/node1/rustfs.log"), Some(Arc::from("node1")));
    let mut events = Vec::new();
    let mut line_count = 0u64;
    for line in text.lines().take(32) {
        line_count += 1;
        for ev in parser.feed(line, line_count) {
            events.push(ev);
        }
    }
    if let Some(tail) = parser.finish() {
        events.push(tail);
    }
    assert_eq!(parser.stats().total_lines, line_count);
    let ratio = parser.stats().json_ratio();
    assert!(ratio.is_finite() && (0.0..=1.0).contains(&ratio));

    // Decompression-bomb bounded `ingest_reader` across .log, .gz, .zst, .tar, and .zip framing.
    let ext = match raw.first().copied().unwrap_or(0) % 5 {
        0 => "sample.log",
        1 => "sample.log.gz",
        2 => "sample.log.zst",
        3 => "sample.tar",
        _ => "sample.zip",
    };
    let opts = IngestOptions {
        max_depth: 2,
        max_entries_per_archive: 8,
        max_total_bytes: 8 * 1024,
        max_in_memory_archive: 4 * 1024,
        max_line_bytes: 256,
    };
    let mut ingested_events = Vec::new();
    let mut cursor = Cursor::new(raw);
    if let Ok(report) = ingest_reader(&mut cursor, ext, &opts, &mut |ev| {
        assert!(ev.message.len() <= 16 * 1024);
        if ingested_events.len() < 16 {
            ingested_events.push(ev);
        }
    }) {
        assert!(report.bytes_fed <= opts.max_total_bytes);
    }

    // 1a. Deterministic redaction check on an isolated synthetic sensitive log line so arbitrary
    // fuzzed prose / non-boundary IPs / `target` fields cannot contaminate the canary assertion.
    let secret_ip = "10.203.45.67";
    // Use AWS's documented SigV4 example access key ID (excused by `scripts/check_embedded_secrets.sh`).
    let secret_ak = "AKIAIOSFODNN7EXAMPLE";
    let mut synth_parser = LineParser::new(Arc::from("customer-prod/node-secret/server.log"), None);
    let sensitive_line = format!(
        "{{\"timestamp\":\"2026-06-01T12:00:00Z\",\"level\":\"ERROR\",\"message\":\"auth failed from {secret_ip}\",\"fields\":{{\"access_key\":\"{secret_ak}\",\"bucket\":\"private-bkt\"}}}}"
    );
    let synth_events = synth_parser.feed(&sensitive_line, 1);
    let analyze_opts = AnalyzeOptions {
        redact: true,
        ..AnalyzeOptions::default()
    };
    let mut synth_analyzer = Analyzer::new(RuleEngine::new(seed_rule_set()), analyze_opts.clone());
    for ev in &synth_events {
        synth_analyzer.observe(ev.clone());
    }
    let synth_report = synth_analyzer.finalize(IngestReport::default());
    let mut synth_json = Vec::new();
    render(&synth_report, ReportFormat::Json, &mut synth_json).expect("render synthetic redacted JSON report");
    let rendered_synth = String::from_utf8_lossy(&synth_json);
    assert!(
        !rendered_synth.contains(secret_ip) && !rendered_synth.contains(secret_ak) && !rendered_synth.contains("private-bkt"),
        "redacted log-analyzer report leaked sensitive IP/access_key/bucket: {rendered_synth}"
    );

    // 1b. Exercise Analyzer + renderers over the arbitrary fuzzed event stream.
    let mut fwd = Analyzer::new(RuleEngine::new(seed_rule_set()), analyze_opts);
    for ev in events.into_iter().take(8) {
        // Clamp extreme out-of-range years so timeline bucketing never overflows.
        if ev
            .timestamp
            .as_ref()
            .is_some_and(|ts| ts.timestamp().as_second().abs() > 4_102_444_800)
        {
            continue;
        }
        fwd.observe(ev);
    }
    let report_fwd = fwd.finalize(IngestReport::default());
    let mut out_json = Vec::new();
    render(&report_fwd, ReportFormat::Json, &mut out_json).expect("render redacted JSON report");
    let mut out_md = Vec::new();
    let _ = render(&report_fwd, ReportFormat::Markdown, &mut out_md);
}

#[cfg(unix)]
fn exercise_cgroup_parsers(text: &str) {
    use rustfs_cgroup_resources::live::fuzz_exports;

    let count_res = fuzz_exports::cpu_count(text);
    let ids_res = fuzz_exports::allowed_cpu_ids(text);
    match (count_res, ids_res) {
        (Ok(count), Ok(ids)) => {
            assert!(count > 0 && count <= 65_536);
            assert_eq!(ids.len(), count as usize);
            for win in ids.windows(2) {
                assert!(win[0] < win[1], "allowed_cpu_ids must be strictly ascending and unique");
            }
        }
        (Ok(count), Err(_)) => {
            let has_id_above_u32 = text.trim().split(',').any(|item| {
                let (first, last) = item.split_once('-').unwrap_or((item, item));
                first.parse::<u32>().is_err() || last.parse::<u32>().is_err()
            });
            assert!(
                count > 65_536 || has_id_above_u32,
                "allowed_cpu_ids rejected valid u32 mask within 65_536 cap: {text:?}"
            );
        }
        (Err(_), Ok(_)) => panic!("allowed_cpu_ids succeeded when cpu_count failed"),
        (Err(_), Err(_)) => {}
    }

    let _ = fuzz_exports::parse_cpu_cores(text, &[0, 1]);
    let _ = fuzz_exports::allowed_cpus(text);
    if let Ok((quota, period, millis)) = fuzz_exports::cpu_limit_millis(text) {
        assert!(period > 0);
        if let Some(q) = quota {
            assert!(q > 0);
            assert!(millis.is_some());
        } else {
            assert!(millis.is_none());
        }
    }
    let _ = fuzz_exports::memory_limit(text);
    let _ = fuzz_exports::counter(text, "usage_usec");
    let _ = fuzz_exports::host_memory(text, "MemTotal:");
    if let Ok(mp) = fuzz_exports::mount_path(text) {
        assert!(mp.is_absolute(), "mount_path accepted relative path: {}", mp.display());
    }
    if let Ok(ap) = fuzz_exports::absolute_path(text) {
        assert!(ap.is_absolute());
    }
}

fn exercise_zip_sniffer_and_decoders(raw: &[u8], text: &str) {
    let fmt_ext = CompressionFormat::from_extension(text);
    let _ = fmt_ext.extension();
    let _ = CompressionFormat::from_magic(raw);

    let slice = &raw[..raw.len().min(4096)];
    crate::shared_runtime().block_on(async {
        if let Ok((detected, mut sniffed)) = CompressionFormat::sniff(Cursor::new(slice.to_vec())).await {
            // Unless the stream began with a Zstd/LZ4 skippable frame consumed during disambiguation,
            // reading SniffedReader in small chunks must replay the exact input bytes.
            let has_skippable_prefix = slice.len() >= 4 && (0x50..=0x5f).contains(&slice[0]) && slice[1..4] == [0x2a, 0x4d, 0x18];
            let mut replayed = Vec::new();
            let mut small = [0u8; 19];
            while let Ok(n) = sniffed.read(&mut small).await {
                if n == 0 {
                    break;
                }
                replayed.extend_from_slice(&small[..n]);
            }
            if !has_skippable_prefix {
                assert_eq!(replayed, slice, "SniffedReader lost or altered lookahead bytes");
            }

            // Exercise bounded async decompression for the detected format.
            if let Ok(decoder) = detected.get_decoder(Cursor::new(slice.to_vec())) {
                let mut bounded = decoder.take(16 * 1024);
                let mut out = Vec::new();
                let _ = bounded.read_to_end(&mut out).await;
            }
        }
    });
}

fn exercise_nkeys(text: &str, u: &mut Unstructured<'_>) {
    let _ = KeyPair::from_seed(text);
    let _ = KeyPair::from_public_key(text);
    let _ = decode_seed(text);
    let _ = from_public_key(text);
    let _ = XKey::from_seed(text);
    let _ = XKey::from_public_key(text);

    let kp_types = [
        KeyPairType::Operator,
        KeyPairType::Account,
        KeyPairType::User,
        KeyPairType::Cluster,
        KeyPairType::Server,
        KeyPairType::Curve,
    ];
    let kp_type = kp_types[u.int_in_range(0..=kp_types.len() - 1).unwrap_or(2)].clone();
    let raw_seed: [u8; 32] = u.arbitrary().unwrap_or([0x44; 32]);
    let msg = u.bytes(u.len().min(256)).unwrap_or(b"nkeys-msg").to_vec();

    let kp = KeyPair::new_from_raw(kp_type, raw_seed).expect("deterministic KeyPair");
    let seed_str = kp.seed().expect("KeyPair::seed");
    let pub_str = kp.public_key();
    let kp_from_seed = KeyPair::from_seed(&seed_str).expect("KeyPair::from_seed");
    assert_eq!(kp_from_seed.public_key(), pub_str);
    assert_eq!(kp_from_seed.seed().expect("seed"), seed_str);

    let pub_only = KeyPair::from_public_key(&pub_str).expect("KeyPair::from_public_key");
    assert!(pub_only.seed().is_err());
    assert!(pub_only.sign(&msg).is_err());

    let sig = kp.sign(&msg).expect("KeyPair::sign");
    pub_only.verify(&msg, &sig).expect("KeyPair::verify valid signature");
    let mut bad_sig = sig;
    bad_sig[0] ^= 0x01;
    assert!(pub_only.verify(&msg, &bad_sig).is_err());

    // XKey X25519 XSalsa20-Poly1305 authenticated box round-trip & tamper rejection.
    let sender = XKey::new_from_raw(raw_seed);
    let recip_seed: [u8; 32] = u.arbitrary().unwrap_or([0x99; 32]);
    let recipient = XKey::new_from_raw(recip_seed);
    let sender_pub = XKey::from_public_key(&sender.public_key()).expect("sender pub XKey");
    let recipient_pub = XKey::from_public_key(&recipient.public_key()).expect("recipient pub XKey");
    let nonce_bytes: [u8; 24] = u.arbitrary().unwrap_or([0x24; 24]);
    let sealed = sender
        .seal_with_nonce(&msg, &recipient_pub, nonce_bytes.into())
        .expect("XKey::seal_with_nonce");
    let opened = recipient.open(&sealed, &sender_pub).expect("XKey::open");
    assert_eq!(opened, msg);

    let mut tampered_box = sealed;
    let idx = tampered_box.len() - 1;
    tampered_box[idx] ^= 0x01;
    assert!(recipient.open(&tampered_box, &sender_pub).is_err());
}

fn exercise_zstd_compat(raw: &[u8], u: &mut Unstructured<'_>) {
    // 1. Bounded untrusted frame decompression (caps windowLog <= 20 = 1 MiB to prevent Frame_Content_Size / window OOM bombs!).
    let mut dctx = DCtx::create();
    dctx.set_parameter(DParameter::WindowLogMax(20)).expect("set WindowLogMax");
    let mut in_buf = InBuffer::around(raw);
    let mut scratch = vec![0u8; 4096];
    let mut total_out = 0usize;
    while in_buf.pos() < raw.len() && total_out < 32 * 1024 {
        let mut out_buf = OutBuffer::around(&mut scratch);
        let prev_in = in_buf.pos();
        if dctx.decompress_stream(&mut out_buf, &mut in_buf).is_err() {
            break;
        }
        let produced = out_buf.pos();
        total_out += produced;
        if produced == 0 && in_buf.pos() == prev_in {
            break;
        }
    }

    // 2. Cross-tenant context-reuse isolation invariant (`zstd-compat` security contract):
    // Abandoning an in-flight CCtx or DCtx holding secret canary bytes must NEVER leak canary bytes into the next frame!
    let canary = b"CANARY_CROSS_TENANT_ZSTD_SECRET_0091";
    let tenant_b = u.bytes(u.len().min(512)).unwrap_or(b"tenant-b-clean-payload");
    let level: i32 = u.int_in_range(1..=5).unwrap_or(1);

    let mut cctx = CCtx::create();
    let _ = cctx.set_parameter(CParameter::CompressionLevel(level));
    {
        let mut abandoned_out = Vec::new();
        let mut enc_a = zstd::stream::Encoder::with_context(&mut abandoned_out, &mut cctx);
        enc_a.write_all(canary).expect("stage canary in CCtx");
        // Intentionally drop `enc_a` WITHOUT `finish()`!
    }

    let mut out_b = Vec::new();
    {
        let mut enc_b = zstd::stream::Encoder::with_context(&mut out_b, &mut cctx);
        enc_b.write_all(tenant_b).expect("encode tenant B");
        enc_b.finish().expect("finish tenant B");
    }

    let canary_frame = zstd::encode_all(Cursor::new(canary), 1).expect("encode canary frame");
    let _ = dctx.reset(ResetDirective::SessionOnly);
    {
        let mut dec_a = zstd::stream::Decoder::with_context(Cursor::new(&canary_frame), &mut dctx);
        let mut partial = [0u8; 8];
        let _ = dec_a.read(&mut partial);
        // Intentionally drop `dec_a` mid-frame!
    }

    let _ = dctx.reset(ResetDirective::SessionOnly);
    let mut dec_b = zstd::stream::Decoder::with_context(Cursor::new(&out_b), &mut dctx);
    let mut recovered_b = Vec::new();
    dec_b.read_to_end(&mut recovered_b).expect("decode tenant B on reused DCtx");
    assert_eq!(recovered_b, tenant_b, "reused zstd CCtx/DCtx leaked cross-tenant bytes!");
}
