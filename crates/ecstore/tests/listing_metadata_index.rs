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
#![cfg(target_os = "linux")]

mod storage_api;

use bytes::Bytes;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use rustfs_filemeta::{FileInfo, FileMeta, MetacacheReader, ObjectPartInfo};
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};
use storage_api::listing_metadata_index::{DiskAPI, DiskOption, Endpoint, WalkDirOptions, new_disk};
use time::OffsetDateTime;
use uuid::Uuid;

const BUCKET: &str = "listing-fixture";
const ENV: &str = "RUSTFS_LIST_METADATA_INDEX_FILE";
const WARM_DIR: &str = "RUSTFS_LIST_METADATA_WARMUP_DIR";
const WARM_RATE: &str = "RUSTFS_LIST_METADATA_WARMUP_RATE";
const WARM_LIMIT: &str = "RUSTFS_LIST_METADATA_WARMUP_LIMIT";
const WARM_START: &str = "RUSTFS_LIST_METADATA_WARMUP_START";
const PAYLOAD: &[u8] = b"inline-object-content-must-stay-on-source";

fn metadata() -> Vec<u8> {
    let mut info = FileInfo::new("object", 1, 0);
    info.erasure.index = 1;
    info.version_id = Some(Uuid::nil());
    info.data_dir = Some(Uuid::new_v4());
    info.mod_time = Some(OffsetDateTime::now_utc());
    info.data = Some(Bytes::from_static(PAYLOAD));
    info.set_inline_data();
    info.size = i64::try_from(PAYLOAD.len()).unwrap();
    info.parts = vec![ObjectPartInfo {
        number: 1,
        size: PAYLOAD.len(),
        actual_size: info.size,
        ..Default::default()
    }];
    let mut meta = FileMeta::default();
    meta.add_version(info).unwrap();
    meta.marshal_msg().unwrap()
}

fn read_bytes() -> u64 {
    fs::read_to_string("/proc/self/io")
        .unwrap_or_default()
        .lines()
        .find_map(|line| line.strip_prefix("read_bytes: ")?.parse().ok())
        .unwrap_or_default()
}

fn evict(file: &File) {
    file.sync_data().unwrap();
    rustix::fs::fadvise(file, 0, None, rustix::fs::Advice::DontNeed).unwrap();
}

fn capable(bucket: &Path, index: &Path) -> bool {
    use rustix::fs::{AtFlags, CWD, Mode, OFlags, ResolveFlags, StatxFlags, openat2, statx};
    let probe = bucket.join(format!("{:072}/xl.meta", 0));
    let flags = StatxFlags::BTIME | StatxFlags::INO | StatxFlags::TYPE | StatxFlags::MTIME | StatxFlags::CTIME | StatxFlags::SIZE;
    let fs_type = rustix::fs::statfs(bucket).unwrap().f_type;
    matches!(fs_type, 0xEF53 | 0x5846_5342 | 0x0102_1994)
        && statx(CWD, &probe, AtFlags::empty(), flags).is_ok_and(|st| StatxFlags::from_bits_retain(st.stx_mask).contains(flags))
        && openat2(CWD, index, OFlags::RDWR, Mode::empty(), ResolveFlags::NO_SYMLINKS).is_ok()
}

async fn walk(root: &Path, start: usize, limit: i32) {
    let recorder = DebuggingRecorder::new();
    let snapshots = recorder.snapshotter();
    metrics::set_global_recorder(recorder).unwrap();
    let endpoint = Endpoint::try_from(root.to_str().unwrap()).unwrap();
    let now = Instant::now();
    let disk = new_disk(&endpoint, &DiskOption::default()).await.unwrap();
    if std::env::var_os(WARM_DIR).is_some() {
        // This process never lists. Wait for the worker and exit, forcing
        // the first actual page to reopen both disk and index from scratch.
        let phase = std::env::var("LISTING_FIXTURE_PHASE").unwrap();
        let other = if phase == "warmup_pair" {
            let second = root.with_file_name("second");
            let ep = Endpoint::try_from(second.to_str().unwrap()).unwrap();
            Some(new_disk(&ep, &DiskOption::default()).await.unwrap())
        } else {
            None
        };
        if phase == "warmup_close" {
            disk.close().await.unwrap();
        }
        let mut pending = if other.is_some() { 2_u64 } else { 1 };
        let mut reads = 0;
        let deadline = if limit < 1000 { 15 } else { 240 };
        tokio::time::timeout(Duration::from_secs(deadline), async {
            loop {
                let drained = pending == 0;
                for (key, _, _, value) in snapshots.snapshot().into_vec() {
                    if let DebugValue::Counter(n) = value {
                        match key.key().name() {
                            "rustfs_listing_metadata_warmup_reads_total" => reads += n,
                            "rustfs_listing_metadata_warmup_passes_total" if n > 0 => {
                                pending -= n;
                                let outcome = key.key().labels().find(|l| l.key() == "result").unwrap().value();
                                match phase.as_str() {
                                    "warmup_close" => assert_eq!(outcome, "cancelled"),
                                    "warmup_invalid" | "warmup_parent" => assert_eq!(outcome, "invalid"),
                                    "warmup_link" => assert_eq!(outcome, "skipped"),
                                    _ => {}
                                }
                            }
                            _ => {}
                        }
                    }
                }
                if drained {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("background pass completed");
        println!("WARM {reads} {}", now.elapsed().as_micros());
        return;
    }
    let mut output = Vec::new();
    let before = read_bytes();
    let now = Instant::now();
    disk.walk_dir(
        WalkDirOptions {
            bucket: BUCKET.to_owned(),
            recursive: true,
            forward_to: Some(format!("{start:072}")),
            limit,
            ..Default::default()
        },
        &mut output,
    )
    .await
    .unwrap();
    let elapsed = now.elapsed();
    let io = read_bytes().saturating_sub(before);
    let entries = MetacacheReader::new(output.as_slice()).read_all().await.unwrap();
    let mut digest = Sha256::new();
    for entry in &entries {
        digest.update(entry.name.len().to_le_bytes());
        digest.update(&entry.name);
        digest.update(entry.metadata.len().to_le_bytes());
        digest.update(&entry.metadata);
    }
    let mut hits = 0;
    let mut misses = 0;
    for (key, _, _, value) in snapshots.snapshot().into_vec() {
        if let DebugValue::Counter(n) = value {
            match key.key().name() {
                "rustfs_listing_metadata_index_hits_total" => hits += n,
                "rustfs_listing_metadata_index_misses_total" => misses += n,
                _ => {}
            }
        }
    }
    println!(
        "RESULT {} {hits} {misses} {} {} {io}",
        faster_hex::hex_string(&digest.finalize()),
        entries.iter().filter(|e| !e.metadata.is_empty()).count(),
        elapsed.as_micros()
    );
}

// Each invocation has an empty RustFS RAM cache, its own recorder and an
// independently opened disk. Never mutate the test runner's environment.
#[tokio::test]
async fn restart_and_fallback() {
    let count = std::env::var("RUSTFS_TEST_SSD_LISTING_OBJECTS").map_or(128, |n| n.parse::<usize>().unwrap());
    assert!(count >= 128);
    let limit = (count / 2).min(1000);
    let start = (count - limit) / 2;
    if let Some(root) = std::env::var_os("LISTING_FIXTURE_ROOT") {
        walk(Path::new(&root), start, i32::try_from(limit).unwrap()).await;
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("disk");
    let bucket = root.join(BUCKET);
    fs::create_dir_all(&bucket).unwrap();
    let index_dir = std::env::var_os("RUSTFS_TEST_SSD_DIR")
        .map(tempfile::tempdir_in)
        .transpose()
        .unwrap();
    let index = index_dir.as_ref().unwrap_or(&tmp).path().join("listing.index");
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&index)
        .unwrap();
    file.write_all(b"RustFS-list-metadata-v1\n").unwrap();
    file.set_len(if count > 10000 { 512 << 20 } else { 4 << 20 }).unwrap();
    let bytes = metadata();
    assert!(bytes.windows(PAYLOAD.len()).any(|w| w == PAYLOAD));
    for n in 0..count {
        let dir = if n == count - 1 {
            bucket.join(format!("{:072}__XLDIR__", count / 2))
        } else {
            bucket.join(format!("{n:072}"))
        };
        fs::create_dir(&dir).unwrap();
        if count > 10000 {
            fs::write(dir.join("xl.meta"), &bytes).unwrap();
        } else {
            fs::write(dir.join("xl.meta"), metadata()).unwrap();
        }
    }
    let warm_limit = if count > 10000 { limit } else { limit.min(48) };
    if count <= 10000 {
        let second = root.with_file_name("second").join(BUCKET);
        fs::create_dir_all(&second).unwrap();
        for n in start..start + warm_limit {
            let dir = second.join(format!("{n:072}"));
            fs::create_dir(&dir).unwrap();
            fs::write(dir.join("xl.meta"), &bytes).unwrap();
        }
        std::os::unix::fs::symlink(&second, root.join("linked-bucket")).unwrap();
    }
    let rate = if count > 10000 { 20_u64 } else { 100 };
    let run = |phase: &str, path: Option<&Path>| {
        if count > 10000 {
            // Evict only fixture content. Keep directory/inode caches intact.
            for n in start..start + limit + 128 {
                evict(&File::open(bucket.join(format!("{n:072}/xl.meta"))).unwrap());
            }
            evict(&File::open(bucket.join(format!("{:072}__XLDIR__/xl.meta", count / 2))).unwrap());
            if phase != "resident" {
                evict(&file);
            }
        }
        let mut cmd = Command::new(std::env::current_exe().unwrap());
        cmd.args(["--exact", "restart_and_fallback", "--nocapture"])
            .env("LISTING_FIXTURE_ROOT", &root)
            .env("RUSTFS_LIST_OBJECT_CACHE_ENABLE", "true")
            .env_remove(ENV)
            .env_remove(WARM_DIR);
        if phase.starts_with("warmup") {
            cmd.env("LISTING_FIXTURE_PHASE", phase)
                .env(WARM_DIR, BUCKET)
                .env(WARM_START, format!("{start:072}"))
                .env(WARM_RATE, rate.to_string())
                .env(WARM_LIMIT, warm_limit.to_string());
            match phase {
                "warmup_invalid" => {
                    cmd.env(WARM_RATE, "0");
                }
                "warmup_parent" => {
                    cmd.env(WARM_DIR, "listing-fixture/../linked-bucket");
                }
                "warmup_link" => {
                    cmd.env(WARM_DIR, "linked-bucket");
                }
                _ => {}
            }
        }
        if let Some(path) = path {
            cmd.env(ENV, path);
        }
        let out = cmd.output().unwrap();
        let log = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success(), "{log} {}", String::from_utf8_lossy(&out.stderr));
        if phase.starts_with("warmup") {
            let result = log.lines().find_map(|line| line.strip_prefix("WARM ")).unwrap();
            eprintln!("{phase} {result}");
            let (reads, us) = result.split_once(' ').unwrap();
            let reads = reads.parse::<usize>().unwrap();
            if reads > 0 {
                let elapsed = Duration::from_micros(us.parse().unwrap());
                assert!(elapsed >= Duration::from_millis(1000 / rate) * u32::try_from(reads - 1).unwrap());
            }
            return (String::new(), reads, 0);
        }
        let result = log.lines().find_map(|line| line.strip_prefix("RESULT ")).unwrap();
        eprintln!("{phase} {result}");
        let mut fields = result.split_whitespace();
        let hash = fields.next().unwrap().to_string();
        let hits = fields.next().unwrap().parse::<usize>().unwrap();
        let misses = fields.next().unwrap().parse::<usize>().unwrap();
        assert_eq!(fields.next().unwrap().parse::<usize>().unwrap(), limit);
        (hash, hits, misses)
    };
    // Wait out the cache's timestamp granularity guard, including whole-second filesystems.
    let stamp = fs::metadata(&bucket).unwrap().modified().unwrap();
    let quiet = if stamp.duration_since(std::time::UNIX_EPOCH).unwrap().subsec_nanos() == 0 {
        Duration::from_secs(3)
    } else {
        Duration::from_millis(110)
    };
    std::thread::sleep(quiet.saturating_sub(stamp.elapsed().unwrap()));
    let (baseline, _, _) = run("disabled", None);
    if count <= 10000 {
        for phase in ["warmup_invalid", "warmup_parent", "warmup_link", "warmup_close"] {
            assert_eq!(run(phase, Some(&index)).1, 0);
        }
        let (_, both, _) = run("warmup_pair", Some(&index));
        if capable(&bucket, &index) {
            assert_eq!(both, 2 * warm_limit);
        }
        // No process has the index open here. Keep the header only.
        file.set_len(4096).unwrap();
        file.set_len(4 << 20).unwrap();
    }
    let (_, reads, _) = run("warmup", Some(&index));
    assert!(reads <= warm_limit);
    if capable(&bucket, &index) || count > 10000 {
        assert_eq!(reads, warm_limit);
    }
    let (filled, first_hits, misses) = run("first_page", Some(&index));
    assert_eq!(baseline, filled);
    if reads > 0 {
        assert!(first_hits >= warm_limit / 2 && first_hits <= warm_limit);
        if count <= 10000 {
            let (_, repeated, _) = run("warmup_again", Some(&index));
            assert!(repeated < warm_limit / 2);
        }
    }
    let (reopened, hits, _) = run("restart", Some(&index));
    assert_eq!(baseline, reopened);
    if misses == 0 && first_hits == 0 {
        // Overlay and network filesystems cannot supply trustworthy stamps.
        assert!(!capable(&bucket, &index) && count <= 10000, "no eligible index probes");
        return;
    }
    assert!(hits >= limit / 2);
    if count > 10000 {
        for round in 0..5 {
            if round % 2 == 0 {
                assert_eq!(baseline, run("disabled", None).0);
            }
            assert_eq!(baseline, run("cold", Some(&index)).0);
            assert_eq!(baseline, run("resident", Some(&index)).0);
            if round % 2 == 1 {
                assert_eq!(baseline, run("disabled", None).0);
            }
        }
        return;
    }
    let raw = fs::read(&index).unwrap();
    assert!(!raw.windows(PAYLOAD.len()).any(|w| w == PAYLOAD));
    let target = bucket.join(format!("{:072}/xl.meta", start + 2));
    fs::write(&target, metadata()).unwrap();
    let changed = run("overwrite", Some(&index)).0;
    assert_ne!(changed, baseline);
    assert_eq!(changed, run("reference", None).0);
    fs::remove_dir_all(target.parent().unwrap()).unwrap();
    let deleted = run("delete", Some(&index)).0;
    assert_ne!(changed, deleted);
    assert_eq!(deleted, run("reference", None).0);
    let mut broken = fs::read(&index).unwrap();
    for slot in broken[4096..].as_chunks_mut::<2048>().0 {
        slot[60] ^= 1;
    }
    fs::write(&index, broken).unwrap();
    let (fallback, hits, _) = run("corrupt", Some(&index));
    assert_eq!(fallback, deleted);
    assert_eq!(hits, 0);
    // Recompute checksums to reach the length guard independently of the
    // checksum path. The file is untrusted until each record is verified.
    let mut malformed = fs::read(&index).unwrap();
    for (i, slot) in malformed[4096..].as_chunks_mut::<2048>().0.iter_mut().enumerate() {
        slot[56..58].copy_from_slice(&[0_u16, 1959, u16::MAX][i % 3].to_le_bytes());
        let hash = Sha256::digest(&slot[..2016]);
        slot[2016..].copy_from_slice(&hash);
    }
    fs::write(&index, malformed).unwrap();
    let (fallback, hits, _) = run("length", Some(&index));
    assert_eq!(fallback, deleted);
    assert_eq!(hits, 0);
    let link = tmp.path().join("symlink");
    std::os::unix::fs::symlink(&index, &link).unwrap();
    assert_eq!(run("symlink", Some(&link)), (deleted.clone(), 0, 0));
    file.try_lock().unwrap();
    assert_eq!(run("locked", Some(&index)), (deleted, 0, 0));
}
