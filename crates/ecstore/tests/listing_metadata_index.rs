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
    let disk = new_disk(&endpoint, &DiskOption::default()).await.unwrap();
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
            .env_remove(ENV);
        if let Some(path) = path {
            cmd.env(ENV, path);
        }
        let out = cmd.output().unwrap();
        let log = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success(), "{log} {}", String::from_utf8_lossy(&out.stderr));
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
    let (filled, _, misses) = run("fill", Some(&index));
    assert_eq!(baseline, filled);
    let (reopened, hits, _) = run("restart", Some(&index));
    assert_eq!(baseline, reopened);
    if misses == 0 {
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
