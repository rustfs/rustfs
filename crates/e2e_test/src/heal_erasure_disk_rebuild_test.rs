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

//! Erasure-set healing regression tests.

#[cfg(test)]
mod tests {
    use crate::chaos::{
        VersionShardCensus, census_object_version_on_disk, sha256_hex, signed_admin_post, start_root_heal_when_control_ready,
    };
    use crate::common::{
        ClusterTopology, FAST_DATA_USAGE_SCANNER_ENV, RustFSTestClusterEnvironment, RustFSTestEnvironment, admin_request,
        init_logging, local_http_client, rustfs_binary_path,
    };
    use crate::storage_api::RUSTFS_META_BUCKET;
    use aws_sdk_s3::{
        error::{ProvideErrorMetadata, SdkError},
        operation::{delete_object::DeleteObjectError, get_object::GetObjectError, put_object::PutObjectError},
        primitives::ByteStream,
    };
    use http::Method;
    use sha2::{Digest, Sha256};
    use std::collections::HashSet;
    use std::error::Error;
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::net::SocketAddr;
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use tokio::net::TcpStream;
    use tokio::time::{Duration, Instant, sleep, timeout};
    use tracing::info;
    #[cfg(target_os = "linux")]
    use tracing::warn;

    const POOL_METADATA_OBJECT: &str = "pool.bin";

    struct ReplacementDriveSelection {
        replaced_disk: PathBuf,
        drive_index: usize,
        replacement_format_path: PathBuf,
        replacement_format: Vec<u8>,
        expected_pool_metadata: Option<VersionShardCensus>,
    }

    fn pool_metadata_matches_republished_manifest(actual: &VersionShardCensus, expected: &VersionShardCensus) -> bool {
        for data_dir in [&actual.data_dir, &expected.data_dir] {
            if data_dir
                .as_deref()
                .and_then(|value| uuid::Uuid::parse_str(value).ok())
                .is_none_or(|value| value.is_nil())
            {
                return false;
            }
        }
        // The owning CAS republishes the same canonical payload with a fresh
        // physical identity. Every shard and layout field must still match.
        let mut republished = actual.clone();
        republished.data_dir = expected.data_dir.clone();
        republished.matches_manifest(expected)
    }

    fn pool_metadata_node_health_is_ready(status: u16, payload: &serde_json::Value) -> bool {
        (200..300).contains(&status)
            && payload["ready"] == true
            && payload["details"]["poolMetadata"]["ready"] == true
            && payload["details"]["storage"]["readQuorum"] == true
            && payload["details"]["storage"]["writeQuorum"] == true
    }

    async fn all_nodes_pool_metadata_readiness(
        cluster: &RustFSTestClusterEnvironment,
        deadline: Instant,
    ) -> (bool, serde_json::Value) {
        let http = local_http_client();
        let mut ready = !cluster.nodes.is_empty();
        let mut observations = Vec::with_capacity(cluster.nodes.len());
        for (node, environment) in cluster.nodes.iter().enumerate() {
            let response = tokio::time::timeout_at(deadline, async {
                let response = http
                    .get(format!("{}/health/ready", environment.url))
                    .timeout(Duration::from_secs(3))
                    .send()
                    .await?;
                let status = response.status().as_u16();
                let payload = response.json::<serde_json::Value>().await?;
                Ok::<_, reqwest::Error>((status, payload))
            })
            .await;
            let observation = match response {
                Ok(Ok((status, payload))) => {
                    let node_ready = pool_metadata_node_health_is_ready(status, &payload);
                    ready &= node_ready;
                    serde_json::json!({"node": node, "status": status, "ready": node_ready, "payload": payload})
                }
                Ok(Err(error)) => {
                    ready = false;
                    serde_json::json!({"node": node, "error": error.to_string()})
                }
                Err(_) => {
                    ready = false;
                    serde_json::json!({"node": node, "error": "pool metadata health deadline elapsed"})
                }
            };
            observations.push(observation);
        }
        let deadline_elapsed = Instant::now() >= deadline;
        (
            ready && !deadline_elapsed,
            serde_json::json!({"deadline_elapsed": deadline_elapsed, "nodes": observations}),
        )
    }

    fn pool_metadata_manifest_fixture() -> VersionShardCensus {
        VersionShardCensus {
            version_id: None,
            has_xl_meta: true,
            data_dir: Some(uuid::Uuid::from_u128(1).to_string()),
            erasure_index: Some(1),
            erasure_distribution: Some(vec![1, 2, 3, 4]),
            data_blocks: Some(2),
            parity_blocks: Some(2),
            expected_part_numbers: Default::default(),
            present_part_fingerprints: Default::default(),
            inline_data_fingerprint: Some(crate::chaos::PartShardFingerprint {
                size: 7,
                sha256: sha256_hex(b"payload"),
            }),
        }
    }

    #[test]
    fn pool_metadata_republication_allows_only_valid_data_dir_change() {
        let expected = pool_metadata_manifest_fixture();
        let mut actual = expected.clone();
        actual.data_dir = Some(uuid::Uuid::from_u128(2).to_string());
        assert!(pool_metadata_matches_republished_manifest(&actual, &expected));
        assert!(
            !actual.matches_manifest(&expected),
            "ordinary object manifests must retain their original identity"
        );
        for invalid in [
            None,
            Some(String::new()),
            Some("invalid".to_string()),
            Some(uuid::Uuid::nil().to_string()),
        ] {
            let mut changed = actual.clone();
            changed.data_dir = invalid.clone();
            assert!(!pool_metadata_matches_republished_manifest(&changed, &expected));
            let mut changed_expected = expected.clone();
            changed_expected.data_dir = invalid;
            assert!(!pool_metadata_matches_republished_manifest(&actual, &changed_expected));
        }
        let mut changed = actual.clone();
        changed
            .inline_data_fingerprint
            .as_mut()
            .expect("fixture has inline payload")
            .sha256 = sha256_hex(b"corrupt");
        assert!(!pool_metadata_matches_republished_manifest(&changed, &expected));
        let mut changed = actual.clone();
        changed.erasure_index = Some(2);
        assert!(!pool_metadata_matches_republished_manifest(&changed, &expected));
        let mut changed = actual.clone();
        changed.erasure_distribution = Some(vec![2, 1, 3, 4]);
        assert!(!pool_metadata_matches_republished_manifest(&changed, &expected));
        let mut changed = actual.clone();
        changed.data_blocks = Some(1);
        assert!(!pool_metadata_matches_republished_manifest(&changed, &expected));
        let mut changed = actual.clone();
        changed.parity_blocks = Some(3);
        assert!(!pool_metadata_matches_republished_manifest(&changed, &expected));
        let mut changed = actual.clone();
        changed.version_id = Some(uuid::Uuid::from_u128(3).to_string());
        assert!(!pool_metadata_matches_republished_manifest(&changed, &expected));
        let mut changed = actual;
        changed.has_xl_meta = false;
        assert!(!pool_metadata_matches_republished_manifest(&changed, &expected));
    }

    #[test]
    fn pool_metadata_republication_requires_exact_complete_part_fingerprints() {
        let mut expected = pool_metadata_manifest_fixture();
        expected.inline_data_fingerprint = None;
        expected.expected_part_numbers.insert(1);
        expected.present_part_fingerprints.insert(
            1,
            crate::chaos::PartShardFingerprint {
                size: 7,
                sha256: sha256_hex(b"payload"),
            },
        );
        let mut actual = expected.clone();
        actual.data_dir = Some(uuid::Uuid::from_u128(2).to_string());
        assert!(pool_metadata_matches_republished_manifest(&actual, &expected));
        let mut changed = actual.clone();
        changed.present_part_fingerprints.remove(&1);
        assert!(!pool_metadata_matches_republished_manifest(&changed, &expected));
        let mut changed = actual;
        changed
            .present_part_fingerprints
            .get_mut(&1)
            .expect("fixture has part 1")
            .sha256 = sha256_hex(b"corrupt");
        assert!(!pool_metadata_matches_republished_manifest(&changed, &expected));
    }

    #[test]
    fn pool_metadata_node_health_requires_explicit_metadata_and_both_quorums() {
        let expected = serde_json::json!({"ready": true, "details": {
            "poolMetadata": {"ready": true},
            "storage": {"readQuorum": true, "writeQuorum": true}
        }});
        assert!(pool_metadata_node_health_is_ready(200, &expected));
        assert!(!pool_metadata_node_health_is_ready(503, &expected));
        assert!(!pool_metadata_node_health_is_ready(200, &serde_json::json!({"ready": true})));
        for path in [
            "/ready",
            "/details/poolMetadata/ready",
            "/details/storage/readQuorum",
            "/details/storage/writeQuorum",
        ] {
            for value in [
                serde_json::Value::Bool(false),
                serde_json::Value::Null,
                serde_json::json!("true"),
            ] {
                let mut changed = expected.clone();
                *changed.pointer_mut(path).expect("fixture contains required health field") = value;
                assert!(!pool_metadata_node_health_is_ready(200, &changed), "required health field {path}");
            }
        }
    }

    #[derive(serde::Deserialize)]
    struct EvidenceBuild {
        sha256: String,
    }

    #[derive(serde::Deserialize)]
    struct RestartEvidenceRun {
        schema: u32,
        run_id: String,
        source_revision: String,
        test_build: serde_json::Value,
        binary: EvidenceBuild,
        test_binary: EvidenceBuild,
    }

    #[derive(Clone, Copy)]
    struct ScannerHealEvidenceCase {
        id: &'static str,
        oracle: &'static str,
        evidence: &'static str,
        unclean_shutdown_marker: bool,
        topology: EvidenceTopology,
        storage_class_standard: Option<&'static str>,
        erasure_set_drive_count: Option<usize>,
        outage_target_manifest_required: bool,
    }

    #[derive(Clone, Copy)]
    struct EvidenceTopology {
        nodes: usize,
        drives_per_node: usize,
        layout: EvidenceTopologyLayout,
    }

    #[derive(Clone, Copy)]
    enum EvidenceTopologyLayout {
        SinglePool,
        PerNodePools,
    }

    impl EvidenceTopology {
        const fn new(nodes: usize, drives_per_node: usize) -> Self {
            Self {
                nodes,
                drives_per_node,
                layout: EvidenceTopologyLayout::SinglePool,
            }
        }

        const fn per_node_pools(nodes: usize, drives_per_node: usize) -> Self {
            Self {
                nodes,
                drives_per_node,
                layout: EvidenceTopologyLayout::PerNodePools,
            }
        }

        fn total_drives(self) -> usize {
            self.nodes * self.drives_per_node
        }

        fn cluster_topology(self) -> ClusterTopology {
            match self.layout {
                EvidenceTopologyLayout::SinglePool => ClusterTopology::single_pool_multidrive(self.nodes, self.drives_per_node),
                EvidenceTopologyLayout::PerNodePools => {
                    ClusterTopology::per_node_pools(self.drives_per_node, (0..self.nodes).map(|node| vec![node]).collect())
                }
            }
        }

        fn pool_count(self) -> usize {
            match self.layout {
                EvidenceTopologyLayout::SinglePool => 1,
                EvidenceTopologyLayout::PerNodePools => self.nodes,
            }
        }

        fn set_count(self, erasure_set_drive_count: Option<usize>) -> usize {
            self.total_drives() / erasure_set_drive_count.unwrap_or_else(|| self.total_drives())
        }
    }

    const BACKGROUND_TARGET_RESTART_EVIDENCE: ScannerHealEvidenceCase = ScannerHealEvidenceCase {
        id: "background-target-restart",
        oracle: "background-target-restart.json",
        evidence: "process-restart",
        unclean_shutdown_marker: false,
        topology: EvidenceTopology::new(4, 1),
        storage_class_standard: None,
        erasure_set_drive_count: None,
        outage_target_manifest_required: true,
    };

    const BACKGROUND_TARGET_CRASH_EVIDENCE: ScannerHealEvidenceCase = ScannerHealEvidenceCase {
        id: "background-target-crash",
        oracle: "background-target-crash.json",
        evidence: "process-crash-restart",
        unclean_shutdown_marker: true,
        topology: EvidenceTopology::new(4, 1),
        storage_class_standard: None,
        erasure_set_drive_count: None,
        outage_target_manifest_required: true,
    };

    const BACKGROUND_TARGET_RESTART_EC84_EVIDENCE: ScannerHealEvidenceCase = ScannerHealEvidenceCase {
        id: "background-target-restart-ec8-4",
        oracle: "background-target-restart-ec8-4.json",
        evidence: "process-restart",
        unclean_shutdown_marker: false,
        topology: EvidenceTopology::new(3, 4),
        storage_class_standard: Some("EC:4"),
        erasure_set_drive_count: Some(12),
        outage_target_manifest_required: true,
    };

    const BACKGROUND_TARGET_CRASH_EC84_EVIDENCE: ScannerHealEvidenceCase = ScannerHealEvidenceCase {
        id: "background-target-crash-ec8-4",
        oracle: "background-target-crash-ec8-4.json",
        evidence: "process-crash-restart",
        unclean_shutdown_marker: true,
        topology: EvidenceTopology::new(3, 4),
        storage_class_standard: Some("EC:4"),
        erasure_set_drive_count: Some(12),
        outage_target_manifest_required: true,
    };

    const BACKGROUND_TARGET_RESTART_EC84_MULTI_SET_EVIDENCE: ScannerHealEvidenceCase = ScannerHealEvidenceCase {
        id: "background-target-restart-ec8-4-multi-set",
        oracle: "background-target-restart-ec8-4-multi-set.json",
        evidence: "process-restart",
        unclean_shutdown_marker: false,
        topology: EvidenceTopology::new(3, 8),
        storage_class_standard: Some("EC:4"),
        erasure_set_drive_count: Some(12),
        outage_target_manifest_required: true,
    };

    const BACKGROUND_TARGET_CRASH_EC84_MULTI_POOL_EVIDENCE: ScannerHealEvidenceCase = ScannerHealEvidenceCase {
        id: "background-target-crash-ec8-4-multi-pool",
        oracle: "background-target-crash-ec8-4-multi-pool.json",
        evidence: "process-crash-restart",
        unclean_shutdown_marker: true,
        topology: EvidenceTopology::per_node_pools(3, 12),
        storage_class_standard: Some("EC:4"),
        erasure_set_drive_count: Some(12),
        outage_target_manifest_required: false,
    };

    struct RestartEvidenceContext {
        directory: PathBuf,
        run: RestartEvidenceRun,
        case: ScannerHealEvidenceCase,
    }

    fn file_sha256(path: &Path) -> Result<String, Box<dyn Error + Send + Sync>> {
        let mut file = std::fs::File::open(path)?;
        let mut digest = Sha256::new();
        let mut buffer = [0_u8; 64 * 1024];
        loop {
            let read = file.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            digest.update(&buffer[..read]);
        }
        Ok(digest.finalize().iter().map(|byte| format!("{byte:02x}")).collect())
    }

    fn restart_evidence_run(
        binary: &Path,
        case: ScannerHealEvidenceCase,
    ) -> Result<Option<RestartEvidenceContext>, Box<dyn Error + Send + Sync>> {
        let Some(directory) = std::env::var_os("RUSTFS_SCANNER_HEAL_RUN_DIR") else {
            return Ok(None);
        };
        if case.id.is_empty()
            || case.oracle.is_empty()
            || !case.oracle.ends_with(".json")
            || case.oracle.contains('/')
            || case.oracle.contains('\\')
            || case.oracle.contains("..")
            || !matches!(case.evidence, "process-restart" | "process-crash-restart")
            || (case.evidence == "process-crash-restart") != case.unclean_shutdown_marker
        {
            return Err("invalid scanner/heal evidence case".into());
        }
        let directory = PathBuf::from(directory);
        let receipt = directory.join("run.json");
        if receipt.metadata()?.len() > 1024 * 1024 {
            return Err("oversized scanner/heal execution receipt".into());
        }
        let run: RestartEvidenceRun = serde_json::from_slice(&std::fs::read(receipt)?)?;
        if run.schema != 1 || run.run_id.len() != 32 || run.source_revision.len() != 40 {
            return Err("invalid scanner/heal execution identity".into());
        }
        let built = compiled_test_identity();
        for key in ["source_revision", "dirty", "lock_blob", "features"] {
            assert_eq!(built[key], run.test_build[key], "compiled test identity differs for {key}");
        }
        assert_eq!(file_sha256(binary)?, run.binary.sha256, "server binary must match the run receipt");
        assert_eq!(
            file_sha256(&std::env::current_exe()?)?,
            run.test_binary.sha256,
            "test executable must match the run receipt"
        );
        if directory.join(case.oracle).exists() {
            return Err("scanner/heal oracle already exists; create a new execution receipt".into());
        }
        Ok(Some(RestartEvidenceContext { directory, run, case }))
    }

    fn compiled_test_identity() -> serde_json::Value {
        serde_json::json!({
            "source_revision": env!("RUSTFS_E2E_BUILD_COMMIT"),
            "dirty": env!("RUSTFS_E2E_BUILD_DIRTY") != "false",
            "lock_blob": env!("RUSTFS_E2E_BUILD_LOCK"),
            "features": env!("RUSTFS_E2E_BUILD_FEATURES"),
            "target": env!("RUSTFS_E2E_BUILD_TARGET"),
            "profile": env!("RUSTFS_E2E_BUILD_PROFILE"),
            "rustflags_hex": env!("RUSTFS_E2E_BUILD_RUSTFLAGS_HEX"),
        })
    }

    struct TcpPortBlackhole {
        port: u16,
        comment: String,
        use_sudo: bool,
        active: bool,
    }

    impl TcpPortBlackhole {
        /// Environment flag that turns an unusable fault-injection host into a
        /// hard failure instead of a logged skip. Lanes that provision
        /// `CAP_NET_ADMIN` set it so a broken runner cannot pass silently.
        #[cfg(target_os = "linux")]
        const REQUIRE_ENV: &str = "RUSTFS_E2E_REQUIRE_NET_FAULT_INJECTION";

        /// Probe whether this host can manipulate the OUTPUT chain at all.
        ///
        /// Returns `Ok(Some(reason))` when `iptables` is missing or lacks
        /// `CAP_NET_ADMIN` (the nf_tables backend reports "Permission denied"
        /// even under `sudo` inside an unprivileged container) and the lane did
        /// not demand fault injection; returns an error when the lane demands
        /// it; returns `Ok(None)` when the blackhole can be installed.
        #[cfg(target_os = "linux")]
        fn unavailable_reason() -> Result<Option<String>, Box<dyn Error + Send + Sync>> {
            let id = Command::new("id").arg("-u").output()?;
            if !id.status.success() {
                return Err(format!("failed to determine the test process uid: {}", String::from_utf8_lossy(&id.stderr)).into());
            }
            let use_sudo = String::from_utf8_lossy(&id.stdout).trim() != "0";
            let mut command = if use_sudo {
                let mut command = Command::new("sudo");
                command.args(["-n", "iptables"]);
                command
            } else {
                Command::new("iptables")
            };
            let probe = command.args(["-w", "5", "-S", "OUTPUT"]).output();
            let reason = match probe {
                Ok(output) if output.status.success() => return Ok(None),
                Ok(output) => format!(
                    "iptables cannot read the OUTPUT chain (status {}): {}",
                    output.status,
                    String::from_utf8_lossy(&output.stderr).trim()
                ),
                Err(err) => format!("iptables is not runnable: {err}"),
            };
            if std::env::var_os(Self::REQUIRE_ENV).is_some() {
                return Err(format!("{} is set but network fault injection is unavailable: {reason}", Self::REQUIRE_ENV).into());
            }
            Ok(Some(reason))
        }

        fn install(address: &str) -> Result<Self, Box<dyn Error + Send + Sync>> {
            let address = address.parse::<SocketAddr>()?;
            if !address.ip().is_loopback() {
                return Err(format!("refusing to install a test firewall rule for non-loopback address {address}").into());
            }

            let id = Command::new("id").arg("-u").output()?;
            if !id.status.success() {
                return Err(format!("failed to determine the test process uid: {}", String::from_utf8_lossy(&id.stderr)).into());
            }
            let use_sudo = String::from_utf8_lossy(&id.stdout).trim() != "0";
            let mut blackhole = Self {
                port: address.port(),
                comment: format!("rustfs-e2e-{}", uuid::Uuid::new_v4()),
                use_sudo,
                active: false,
            };
            blackhole.run_iptables(true)?;
            blackhole.active = true;
            Ok(blackhole)
        }

        fn restore(&mut self) -> Result<(), Box<dyn Error + Send + Sync>> {
            if !self.active {
                return Ok(());
            }
            self.run_iptables(false)?;
            self.active = false;
            Ok(())
        }

        fn run_iptables(&self, insert: bool) -> Result<(), Box<dyn Error + Send + Sync>> {
            let mut command = if self.use_sudo {
                let mut command = Command::new("sudo");
                command.args(["-n", "iptables"]);
                command
            } else {
                Command::new("iptables")
            };
            command.args(["-w", "5"]);
            if insert {
                command.args(["-I", "OUTPUT", "1"]);
            } else {
                command.args(["-D", "OUTPUT"]);
            }
            let port = self.port.to_string();
            let output = command
                .args([
                    "-p",
                    "tcp",
                    "-d",
                    "127.0.0.1/32",
                    "--dport",
                    &port,
                    "-m",
                    "comment",
                    "--comment",
                    &self.comment,
                    "-j",
                    "DROP",
                ])
                .output()?;
            if !output.status.success() {
                let action = if insert { "install" } else { "remove" };
                return Err(format!(
                    "failed to {action} endpoint blackhole rule for port {}: stdout={}, stderr={}",
                    self.port,
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                )
                .into());
            }
            Ok(())
        }
    }

    impl Drop for TcpPortBlackhole {
        fn drop(&mut self) {
            if let Err(error) = self.restore() {
                eprintln!("failed to remove {} firewall rule during test cleanup: {error}", self.comment);
            }
        }
    }

    #[cfg(windows)]
    fn wipe_windows_disk_contents(disk: &Path) -> std::io::Result<()> {
        use std::io::{Error, ErrorKind};
        use std::os::windows::fs::MetadataExt as _;
        use walkdir::cursor::Cursor;
        use walkdir::os::windows::MetadataExt as _;

        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
        // RustFS can pin directories for the lifetime of the server. Delete via
        // their parent handles, then independently check that no files remain.
        for verify_only in [false, true] {
            let root = disk.symlink_metadata()?;
            if !root.is_dir() || root.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                return Err(Error::new(ErrorKind::InvalidData, "invalid fixture disk root"));
            }
            let mut cursor = Cursor::builder()
                .follow_root_links(false)
                .contents_first(true)
                .min_depth(1)
                .build(disk);
            while let Some(entry) = cursor.next() {
                let entry = entry.map_err(|err| {
                    err.into_io_error()
                        .unwrap_or_else(|| Error::other("fixture traversal failed"))
                })?;
                let parent = entry
                    .parent()
                    .ok_or_else(|| Error::other("missing fixture directory handle"))?;
                let name = entry.dir_entry().file_name();
                let metadata = parent.symlink_metadata(name)?;
                if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                    return Err(Error::new(ErrorKind::InvalidData, "unexpected reparse point in fixture disk"));
                }
                if verify_only {
                    if !metadata.is_dir() {
                        return Err(ErrorKind::DirectoryNotEmpty.into());
                    }
                } else if metadata.is_dir() {
                    match parent.remove_dir(name) {
                        Err(err) if err.raw_os_error() == Some(32) || err.kind() == ErrorKind::DirectoryNotEmpty => {}
                        result => result?,
                    }
                } else {
                    parent.remove_file(name)?;
                }
            }
        }
        Ok(())
    }

    /// Remove a disk directory underneath a running server. Background writers
    /// (scanner, usage cache, heal markers) can recreate entries between the
    /// recursive listing and the final `rmdir`, which surfaces as
    /// `DirectoryNotEmpty` on macOS; retry briefly so the wipe reflects the
    /// operator action rather than a listing race.
    fn wipe_directory_while_server_runs(disk: &Path) -> std::io::Result<()> {
        let mut last_err = None;
        for _ in 0..20 {
            #[cfg(windows)]
            let result = wipe_windows_disk_contents(disk);
            #[cfg(not(windows))]
            let result = std::fs::remove_dir_all(disk);
            match result {
                Ok(()) => return Ok(()),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound && !disk.try_exists()? => return Ok(()),
                Err(err)
                    if matches!(err.kind(), std::io::ErrorKind::NotFound | std::io::ErrorKind::DirectoryNotEmpty)
                        || (cfg!(windows) && err.raw_os_error() == Some(32)) =>
                {
                    last_err = Some(err);
                    std::thread::sleep(std::time::Duration::from_millis(100));
                }
                Err(err) => return Err(err),
            }
        }
        Err(last_err.expect("retry loop only exits without success after recording an error"))
    }

    fn has_file_under(path: &Path) -> bool {
        let Ok(entries) = std::fs::read_dir(path) else {
            return false;
        };

        for entry in entries.filter_map(Result::ok) {
            let path = entry.path();
            if path.is_dir() {
                if has_file_under(&path) {
                    return true;
                }
            } else {
                return true;
            }
        }

        false
    }

    fn object_metadata_exists_on_disk(disk: &Path, bucket: &str, key: &str) -> bool {
        disk.join(bucket).join(key).join("xl.meta").is_file()
    }

    // Healing may rewrite non-identity bookkeeping in xl.meta. The census
    // therefore compares the canonical selected metadata fields plus every
    // physical shard.
    #[derive(Debug)]
    struct PhysicalObjectManifest {
        key: String,
        shard_census: VersionShardCensus,
    }

    #[derive(Debug, Default)]
    struct OutagePeerManifest {
        erasure_indices: HashSet<usize>,
        erasure_distribution: Option<Vec<usize>>,
    }

    fn deterministic_object_body(len: usize, seed: u8) -> Vec<u8> {
        let mut value = seed;
        std::iter::repeat_with(|| {
            value = value.wrapping_mul(31).wrapping_add(17);
            value
        })
        .take(len)
        .collect()
    }

    fn matching_manifest_count(
        disk: &Path,
        bucket: &str,
        expected_manifests: &[PhysicalObjectManifest],
    ) -> Result<usize, Box<dyn Error + Send + Sync>> {
        let mut matching = 0;
        for expected in expected_manifests {
            let actual = census_object_version_on_disk(disk, bucket, &expected.key, None)?;
            if actual.matches_manifest(&expected.shard_census) {
                matching += 1;
            }
        }
        Ok(matching)
    }

    fn collect_outage_peer_manifest(
        cluster: &RustFSTestClusterEnvironment,
        offline_node_index: usize,
        bucket: &str,
        key: &str,
        erasure_set_drive_count: usize,
    ) -> Result<OutagePeerManifest, Box<dyn Error + Send + Sync>> {
        let mut manifest = OutagePeerManifest::default();
        for (node_index, node) in cluster.nodes.iter().enumerate() {
            if node_index == offline_node_index {
                continue;
            }
            for (drive_index, drive) in node.data_dirs.iter().enumerate() {
                let census = census_object_version_on_disk(Path::new(drive), bucket, key, None)?;
                if !census.has_xl_meta {
                    continue;
                }
                assert!(
                    census.is_complete(),
                    "online node {node_index} drive {drive_index} must hold a complete outage-object shard: {census:?}"
                );
                let erasure_index = census.erasure_index.ok_or_else(|| {
                    format!("online node {node_index} drive {drive_index} outage-object shard has no erasure index: {census:?}")
                })?;
                assert!(
                    (1..=erasure_set_drive_count).contains(&erasure_index),
                    "online node {node_index} drive {drive_index} outage-object erasure index is out of range: {census:?}"
                );
                let distribution = census.erasure_distribution.as_ref().ok_or_else(|| {
                    format!(
                        "online node {node_index} drive {drive_index} outage-object shard has no erasure distribution: {census:?}"
                    )
                })?;
                assert_eq!(
                    distribution.len(),
                    erasure_set_drive_count,
                    "online node {node_index} drive {drive_index} outage-object distribution must match the erasure set: {census:?}"
                );
                match &manifest.erasure_distribution {
                    Some(existing) => {
                        assert_eq!(existing, distribution, "outage-object shards must agree on one erasure distribution")
                    }
                    None => manifest.erasure_distribution = Some(distribution.clone()),
                }
                assert!(
                    manifest.erasure_indices.insert(erasure_index),
                    "outage-object erasure index {erasure_index} is duplicated across online drives"
                );
            }
        }
        Ok(manifest)
    }

    fn outage_candidate_replacement_erasure_index(
        peer_manifest: &OutagePeerManifest,
        erasure_set_drive_count: usize,
        replacement_set_slot: usize,
    ) -> Option<usize> {
        let distribution = peer_manifest.erasure_distribution.as_ref()?;
        distribution.get(replacement_set_slot).copied().filter(|replacement_index| {
            (1..=erasure_set_drive_count).contains(replacement_index)
                && !peer_manifest.erasure_indices.contains(replacement_index)
        })
    }

    fn outage_candidate_targets_replacement(
        peer_manifest: &OutagePeerManifest,
        erasure_set_drive_count: usize,
        replacement_set_slot: usize,
    ) -> bool {
        let min_online_data_shards = erasure_set_drive_count.saturating_sub(4);
        peer_manifest.erasure_indices.len() >= min_online_data_shards
            && outage_candidate_replacement_erasure_index(peer_manifest, erasure_set_drive_count, replacement_set_slot).is_some()
    }

    fn metadata_count(disk: &Path, bucket: &str, expected_manifests: &[PhysicalObjectManifest]) -> usize {
        expected_manifests
            .iter()
            .filter(|expected| object_metadata_exists_on_disk(disk, bucket, &expected.key))
            .count()
    }

    async fn assert_all_nodes_list_exact_keys(
        clients: &[aws_sdk_s3::Client],
        bucket: &str,
        expected_keys: &HashSet<String>,
    ) -> Result<Vec<Vec<String>>, Box<dyn Error + Send + Sync>> {
        const PAGE_SIZE: i32 = 10;
        let mut node_listings = Vec::with_capacity(clients.len());
        for (node_index, client) in clients.iter().enumerate() {
            let mut listed_keys = Vec::new();
            let mut continuation_token = None;
            let max_pages = expected_keys.len().div_ceil(PAGE_SIZE as usize) + 1;
            let mut page_count = 0;
            loop {
                page_count += 1;
                if page_count > max_pages {
                    return Err(format!("node {node_index} listing exceeded the bounded {max_pages}-page budget").into());
                }
                let response = timeout(
                    Duration::from_secs(15),
                    client
                        .list_objects_v2()
                        .bucket(bucket)
                        .max_keys(PAGE_SIZE)
                        .set_continuation_token(continuation_token.clone())
                        .send(),
                )
                .await
                .map_err(|error| format!("node {node_index} recovery listing timed out for bucket {bucket}: {error}"))?
                .map_err(|error| format!("node {node_index} recovery listing failed for bucket {bucket}: {error}"))?;
                listed_keys.extend(
                    response
                        .contents()
                        .iter()
                        .filter_map(|object| object.key().map(str::to_owned)),
                );
                if !response.is_truncated().unwrap_or(false) {
                    break;
                }
                let next_token = response
                    .next_continuation_token()
                    .filter(|token| Some(*token) != continuation_token.as_deref())
                    .ok_or_else(|| format!("node {node_index} returned a truncated listing without a new continuation token"))?;
                continuation_token = Some(next_token.to_owned());
            }

            let listed_key_set = listed_keys.iter().cloned().collect::<HashSet<_>>();
            assert_eq!(
                listed_keys.len(),
                listed_key_set.len(),
                "node {node_index} returned duplicate keys after recovery: {listed_keys:?}"
            );
            assert_eq!(
                &listed_key_set, expected_keys,
                "node {node_index} did not expose the complete recovered namespace"
            );
            listed_keys.sort();
            node_listings.push(listed_keys);
        }
        Ok(node_listings)
    }

    fn heal_task_status_diagnostic(body: &str) -> String {
        let Ok(status) = serde_json::from_str::<serde_json::Value>(body) else {
            return body.to_string();
        };
        let items = status["items"].as_array();
        let mut unresolved_states = HashSet::new();
        for item in items.into_iter().flatten() {
            for drive in item["after"]["drives"].as_array().into_iter().flatten() {
                if let Some(state) = drive["state"].as_str()
                    && state != "ok"
                {
                    unresolved_states.insert(state.to_string());
                }
            }
        }
        let mut unresolved_states = unresolved_states.into_iter().collect::<Vec<_>>();
        unresolved_states.sort();
        format!(
            "summary={:?}, detail={:?}, item_count={}, unresolved_drive_states={unresolved_states:?}",
            status["summary"].as_str(),
            status["detail"].as_str(),
            items.map_or(0, Vec::len)
        )
    }

    fn cluster_heal_is_idle(status: &serde_json::Value) -> bool {
        let operations = &status["healOperations"];
        status["clusterStatusComplete"] == serde_json::Value::Bool(true)
            && status["state"].as_str() == Some("idle")
            && operations["queueLength"].as_u64() == Some(0)
            && operations["activeTasks"].as_u64() == Some(0)
            && operations["retryingTasks"].as_u64() == Some(0)
    }

    // Admission slots are per node: remote read repairs can briefly overlap
    // the coordinator's admin task. Require them to drain before interruption.
    fn only_admin_heal_is_active(status: &serde_json::Value) -> bool {
        let operations = &status["healOperations"];
        status["clusterStatusComplete"] == serde_json::Value::Bool(true)
            && status["state"].as_str() == Some("active")
            && operations["activeTasks"].as_u64() == Some(1)
            && operations["retryingTasks"].as_u64() == Some(0)
            && operations["activeBySource"]["admin"].as_u64() == Some(1)
    }

    fn is_retryable_outage_put(error: &SdkError<PutObjectError>) -> bool {
        matches!(
            error.as_service_error().and_then(ProvideErrorMetadata::code),
            Some("SlowDownRead" | "ServiceUnavailable")
        )
    }

    fn is_service_unavailable_delete(error: &SdkError<DeleteObjectError>) -> bool {
        error.as_service_error().and_then(ProvideErrorMetadata::code) == Some("ServiceUnavailable")
    }

    fn is_retryable_recovery_get(error: &SdkError<GetObjectError>) -> bool {
        matches!(
            error.as_service_error().and_then(ProvideErrorMetadata::code),
            Some("SlowDownRead" | "ServiceUnavailable")
        )
    }

    async fn get_object_after_recovery(
        client: &aws_sdk_s3::Client,
        bucket: &str,
        key: &str,
        timeout_secs: u64,
    ) -> Result<bytes::Bytes, Box<dyn Error + Send + Sync>> {
        let deadline = Instant::now() + Duration::from_secs(timeout_secs);
        loop {
            match timeout(Duration::from_secs(30), client.get_object().bucket(bucket).key(key).send()).await {
                Ok(Ok(response)) => return Ok(response.body.collect().await?.into_bytes()),
                Ok(Err(error)) if is_retryable_recovery_get(&error) && Instant::now() < deadline => {
                    sleep(Duration::from_millis(250)).await;
                }
                Ok(Err(error)) => {
                    return Err(
                        format!("recovery GET failed for {bucket}/{key} after waiting up to {timeout_secs}s: {error}").into(),
                    );
                }
                Err(error) => {
                    return Err(format!("recovery GET timed out for {bucket}/{key} after 30s attempt: {error}").into());
                }
            }
        }
    }

    fn select_replacement_drive(
        cluster: &RustFSTestClusterEnvironment,
        node_index: usize,
        require_pool_metadata: bool,
    ) -> Result<ReplacementDriveSelection, Box<dyn Error + Send + Sync>> {
        let node = cluster
            .nodes
            .get(node_index)
            .ok_or_else(|| format!("replacement node {node_index} is absent"))?;
        let mut incomplete_pool_metadata = Vec::new();

        for (drive_index, drive) in node.data_dirs.iter().enumerate() {
            let replaced_disk = PathBuf::from(drive);
            let replacement_format_path = replaced_disk.join(".rustfs.sys").join("format.json");
            let replacement_format = std::fs::read(&replacement_format_path).map_err(|err| {
                format!("failed to capture target format before replacement wipe at {replacement_format_path:?}: {err}")
            })?;
            if !require_pool_metadata {
                return Ok(ReplacementDriveSelection {
                    replaced_disk,
                    drive_index,
                    replacement_format_path,
                    replacement_format,
                    expected_pool_metadata: None,
                });
            }

            let census = census_object_version_on_disk(&replaced_disk, RUSTFS_META_BUCKET, POOL_METADATA_OBJECT, None)?;
            if census.is_complete() {
                return Ok(ReplacementDriveSelection {
                    replaced_disk,
                    drive_index,
                    replacement_format_path,
                    replacement_format,
                    expected_pool_metadata: Some(census),
                });
            }
            incomplete_pool_metadata.push(census);
        }

        Err(format!(
            "no replacement drive on node {node_index} held complete pool metadata before the fault: {incomplete_pool_metadata:?}"
        )
        .into())
    }

    async fn replacement_recovery_status(
        cluster: &RustFSTestClusterEnvironment,
    ) -> Result<serde_json::Value, Box<dyn Error + Send + Sync>> {
        let (status, body) = admin_request(
            &cluster.nodes[0].admin_url(),
            Method::GET,
            "/rustfs/admin/v4/heal/replacement-recovery",
            None,
            &cluster.access_key,
            &cluster.secret_key,
        )
        .await?;
        if !status.is_success() {
            return Err(format!("replacement recovery status failed: {status} {body}").into());
        }
        serde_json::from_str(&body).map_err(|err| format!("replacement recovery status is not JSON ({err}): {body}").into())
    }

    async fn assert_object_body(env: &RustFSTestEnvironment, bucket: &str, key: &str, expected: &[u8]) {
        let client = env.create_s3_client();
        let response = client
            .get_object()
            .bucket(bucket)
            .key(key)
            .send()
            .await
            .expect("GET should succeed during/after heal");
        let body = response.body.collect().await.expect("GET body should collect").into_bytes();
        assert_eq!(body.as_ref(), expected, "object body changed for {key}");
    }

    #[tokio::test]
    async fn test_auto_heal_rebuilds_runtime_wiped_disk_without_restart() {
        init_logging();
        info!("Issue #1533: auto heal should rebuild a runtime-wiped disk in a 4-disk single-node erasure set without restart");

        let mut env = RustFSTestEnvironment::new().await.expect("Failed to create test environment");
        let root = PathBuf::from(env.temp_dir.clone());
        let disk0 = root.join("disk0");
        let disk1 = root.join("disk1");
        let disk2 = root.join("disk2");
        let disk3 = root.join("disk3");
        for disk in [&disk0, &disk1, &disk2, &disk3] {
            std::fs::create_dir_all(disk).expect("disk directory should be created");
        }

        env.temp_dir = disk3.to_string_lossy().to_string();
        let disk0_arg = disk0.to_string_lossy().to_string();
        let disk1_arg = disk1.to_string_lossy().to_string();
        let disk2_arg = disk2.to_string_lossy().to_string();
        env.start_rustfs_server_with_env(
            vec![disk0_arg.as_str(), disk1_arg.as_str(), disk2_arg.as_str()],
            &[
                ("RUSTFS_UNSAFE_BYPASS_DISK_CHECK", "true"),
                ("RUSTFS_HEAL_INTERVAL_SECS", "10"),
            ],
        )
        .await
        .expect("Failed to start 4-disk RustFS");
        env.temp_dir = root.to_string_lossy().to_string();

        let client = env.create_s3_client();
        let bucket = "heal-runtime-wiped-disk";
        let heal_timeout_secs = std::env::var("RUSTFS_AUTO_HEAL_RUNTIME_WIPE_TIMEOUT_SECS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(45);

        let objects: Vec<(String, Vec<u8>, &'static str)> = vec![
            (
                "runtime/alpha.txt".to_string(),
                b"alpha payload for runtime wipe heal".to_vec(),
                "text/plain; charset=utf-8",
            ),
            ("runtime/beta.bin".to_string(), (0..=127).collect::<Vec<u8>>(), "application/octet-stream"),
            (
                "runtime/dir/emoji-free-name.json".to_string(),
                br#"{"status":"runtime-heal"}"#.to_vec(),
                "application/json",
            ),
            (
                "runtime/dir/gamma.txt".to_string(),
                b"gamma payload for runtime wipe heal".to_vec(),
                "text/plain; charset=utf-8",
            ),
        ];

        client
            .create_bucket()
            .bucket(bucket)
            .send()
            .await
            .expect("bucket create should succeed");
        for (key, body, content_type) in &objects {
            client
                .put_object()
                .bucket(bucket)
                .key(key)
                .content_type(*content_type)
                .body(ByteStream::from(body.clone()))
                .send()
                .await
                .expect("PUT should succeed");
        }

        for (key, body, _) in &objects {
            assert_object_body(&env, bucket, key, body).await;
            assert!(
                object_metadata_exists_on_disk(&disk0, bucket, key),
                "disk0 should contain xl.meta before runtime wipe for {key}"
            );
        }

        wipe_directory_while_server_runs(&disk0).expect("disk0 wipe should succeed while server is running");
        std::fs::create_dir_all(&disk0).expect("disk0 should be recreated empty while server is running");
        assert!(!has_file_under(&disk0), "disk0 must be empty immediately after runtime wipe");

        let mut remaining_rebuild_keys: HashSet<String> = objects.iter().map(|(key, _, _)| key.clone()).collect();
        let format_path = disk0.join(".rustfs.sys").join("format.json");
        for _ in 0..heal_timeout_secs {
            for (key, body, _) in &objects {
                assert_object_body(&env, bucket, key, body).await;
            }

            if !remaining_rebuild_keys.is_empty() {
                let mut rebuilt = Vec::new();
                for key in &remaining_rebuild_keys {
                    if object_metadata_exists_on_disk(&disk0, bucket, key) {
                        rebuilt.push(key.clone());
                    }
                }
                for key in rebuilt {
                    let _ = remaining_rebuild_keys.remove(&key);
                }
            }

            if remaining_rebuild_keys.is_empty() && format_path.is_file() {
                return;
            }

            sleep(Duration::from_secs(1)).await;
        }

        panic!(
            "runtime-wiped disk did not recover within timeout: missing object metadata={remaining_rebuild_keys:?}, format.json present={}",
            format_path.is_file()
        );
    }

    #[tokio::test]
    async fn test_admin_deep_heal_rebuilds_cleared_disk_in_single_node_erasure_set() {
        init_logging();
        info!("Discussion #2964: admin deep heal should rebuild a wiped disk in a 4-disk single-node erasure set");

        let mut env = RustFSTestEnvironment::new().await.expect("Failed to create test environment");
        let root = PathBuf::from(env.temp_dir.clone());
        let disk0 = root.join("disk0");
        let disk1 = root.join("disk1");
        let disk2 = root.join("disk2");
        let disk3 = root.join("disk3");
        for disk in [&disk0, &disk1, &disk2, &disk3] {
            std::fs::create_dir_all(disk).expect("disk directory should be created");
        }

        // The test helper always appends env.temp_dir as the final storage path.
        // Point it at disk3 and pass the other three disks explicitly.
        env.temp_dir = disk3.to_string_lossy().to_string();
        let disk0_arg = disk0.to_string_lossy().to_string();
        let disk1_arg = disk1.to_string_lossy().to_string();
        let disk2_arg = disk2.to_string_lossy().to_string();
        env.start_rustfs_server_with_env(
            vec![disk0_arg.as_str(), disk1_arg.as_str(), disk2_arg.as_str()],
            &[("RUSTFS_UNSAFE_BYPASS_DISK_CHECK", "true")],
        )
        .await
        .expect("Failed to start 4-disk RustFS");

        let client = env.create_s3_client();
        let bucket = "heal-cleared-disk-regression";
        let target_object_count = std::env::var("RUSTFS_HEAL_REBUILD_OBJECT_COUNT")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(4)
            .max(4);
        let heal_timeout_secs = std::env::var("RUSTFS_HEAL_REBUILD_TIMEOUT_SECS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(60);

        let mut objects: Vec<(String, Vec<u8>, &'static str)> = vec![
            (
                "中文/报告-0001.json".to_string(),
                "{\"message\":\"hello 中文\"}".as_bytes().to_vec(),
                "application/json",
            ),
            (
                "english/images/photo-0002.jpg".to_string(),
                vec![0xff, 0xd8, 0xff, 0x00, 0x42, 0x24],
                "image/jpeg",
            ),
            (
                "mixed/空 格 + symbols @#%.txt".to_string(),
                b"text object with spaces and symbols".to_vec(),
                "text/plain; charset=utf-8",
            ),
            (
                "bin/archive-0004.bin".to_string(),
                (0..=255).collect::<Vec<u8>>(),
                "application/octet-stream",
            ),
        ];
        for index in objects.len()..target_object_count {
            objects.push((
                format!("bulk/prefix-{}/object-{index:04}.txt", index % 17),
                format!("bulk object {index}: heal regression payload").into_bytes(),
                "text/plain; charset=utf-8",
            ));
        }

        let object_keys = objects.iter().map(|(key, _, _)| key.clone()).collect::<Vec<_>>();
        let mut remaining_rebuild_keys: HashSet<String> = object_keys.iter().cloned().collect();

        client
            .create_bucket()
            .bucket(bucket)
            .send()
            .await
            .expect("bucket create should succeed");
        for (key, body, content_type) in &objects {
            client
                .put_object()
                .bucket(bucket)
                .key(key)
                .content_type(*content_type)
                .body(ByteStream::from(body.clone()))
                .send()
                .await
                .expect("PUT should succeed");
        }

        assert!(has_file_under(&disk0), "disk0 should contain object shards before wipe");
        env.stop_server();

        std::fs::remove_dir_all(&disk0).expect("disk0 wipe should succeed");
        std::fs::create_dir_all(&disk0).expect("disk0 should be recreated empty");
        assert!(!has_file_under(&disk0), "disk0 must be empty before restart");

        env.start_rustfs_server_with_env(
            vec![disk0_arg.as_str(), disk1_arg.as_str(), disk2_arg.as_str()],
            &[("RUSTFS_UNSAFE_BYPASS_DISK_CHECK", "true")],
        )
        .await
        .expect("Failed to restart 4-disk RustFS after disk wipe");
        // The helper's Drop cleanup removes env.temp_dir. Reset it to the parent
        // directory after server startup so all four disk directories are cleaned
        // without manually deleting a path Drop will also try to remove.
        env.temp_dir = root.to_string_lossy().to_string();

        let heal_body = r#"{"recursive":true,"dryRun":false,"remove":false,"recreate":true,"scanMode":2,"updateParity":false,"nolock":false}"#;
        let heal_url = format!("{}/rustfs/admin/v3/heal/{}?forceStart=true", env.admin_url(), bucket);
        start_root_heal_when_control_ready(&heal_url, heal_body, &env.access_key, &env.secret_key)
            .await
            .expect("admin deep heal should be accepted");

        for _ in 0..heal_timeout_secs {
            if !remaining_rebuild_keys.is_empty() {
                let mut rebuilt = Vec::new();
                for key in &remaining_rebuild_keys {
                    if object_metadata_exists_on_disk(&disk0, bucket, key) {
                        rebuilt.push(key.clone());
                    }
                }
                for key in rebuilt {
                    let _ = remaining_rebuild_keys.remove(&key);
                }
            }

            if remaining_rebuild_keys.is_empty() {
                for (key, body, _) in &objects {
                    assert_object_body(&env, bucket, key, body).await;
                }

                env.stop_server();
                for key in &object_keys {
                    assert!(
                        object_metadata_exists_on_disk(&disk0, bucket, key),
                        "wiped disk should contain rebuilt xl.meta for {key}"
                    );
                }
                return;
            }

            sleep(Duration::from_secs(1)).await;
        }

        panic!("admin deep heal did not rebuild all files on the wiped disk within timeout");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_cluster_root_heal_rebuilds_replaced_remote_disk() -> Result<(), Box<dyn Error + Send + Sync>> {
        init_logging();
        info!("Root recursive heal should rebuild data on a remote node after its disk is replaced and the node rejoins");

        let mut cluster = RustFSTestClusterEnvironment::new(4).await?;
        cluster.set_env("RUSTFS_UNSAFE_BYPASS_DISK_CHECK", "true");
        cluster.set_env("RUSTFS_HEAL_ENABLED", "true");
        cluster.set_env("RUSTFS_SCANNER_ENABLED", "true");
        cluster.start().await?;
        let clients = cluster.create_all_clients()?;

        let bucket = "heal-replaced-remote-disk";
        clients[0].create_bucket().bucket(bucket).send().await?;

        let online_key = "cluster/online-before-replacement.bin";
        let online_body = b"object written while all cluster nodes are online".to_vec();
        let replaced_disk = PathBuf::from(&cluster.nodes[1].data_dir);
        // A quorum write need not include the disk this fixture will replace.
        // Establish that disk's baseline before testing its reconstruction.
        timeout(Duration::from_secs(30), async {
            loop {
                clients[0]
                    .put_object()
                    .bucket(bucket)
                    .key(online_key)
                    .body(ByteStream::from(online_body.clone()))
                    .send()
                    .await?;
                if object_metadata_exists_on_disk(&replaced_disk, bucket, online_key) {
                    return Ok::<_, Box<dyn Error + Send + Sync>>(());
                }
                sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .map_err(|_| "node 1 did not store the baseline object before disk replacement")??;

        cluster.stop_node(1)?;
        std::fs::remove_dir_all(&replaced_disk)?;
        std::fs::create_dir_all(&replaced_disk)?;
        assert!(!has_file_under(&replaced_disk), "replacement disk must start empty");

        let outage_key = "cluster/written-while-node-down.bin";
        let outage_body = b"object written while one remote node is offline".to_vec();
        timeout(Duration::from_secs(30), async {
            clients[0]
                .put_object()
                .bucket(bucket)
                .key(outage_key)
                .body(ByteStream::from(outage_body.clone()))
                .send()
                .await
        })
        .await??;

        cluster.start_node(1).await?;

        let status_url = format!("{}/rustfs/admin/v3/background-heal/status", cluster.nodes[0].admin_url());
        let mut recovered = serde_json::Value::Null;
        for _ in 0..60 {
            let status_body = signed_admin_post(&status_url, None, &cluster.access_key, &cluster.secret_key).await?;
            assert!(
                !status_body.contains("MissingContentLength"),
                "background heal status should not fail without an explicit Content-Length: {status_body}"
            );
            recovered = serde_json::from_str(&status_body)
                .map_err(|err| format!("background heal status is not JSON ({err}): {status_body}"))?;
            if recovered["clusterStatusComplete"] == serde_json::Value::Bool(true) {
                break;
            }
            sleep(Duration::from_secs(1)).await;
        }
        assert_eq!(
            recovered["clusterStatusComplete"],
            serde_json::Value::Bool(true),
            "cluster heal status should recover before root heal starts: {recovered}"
        );

        let heal_body = r#"{"recursive":true,"dryRun":false,"remove":false,"recreate":true,"scanMode":2,"updateParity":false,"nolock":false}"#;
        let heal_url = format!("{}/rustfs/admin/v3/heal/?forceStart=true", cluster.nodes[0].admin_url());
        start_root_heal_when_control_ready(&heal_url, heal_body, &cluster.access_key, &cluster.secret_key).await?;

        let expected_objects = [(online_key, online_body.as_slice()), (outage_key, outage_body.as_slice())];
        let mut remaining_rebuild_keys: HashSet<&str> = expected_objects.iter().map(|(key, _)| *key).collect();
        let heal_timeout_secs = std::env::var("RUSTFS_HEAL_REPLACED_DISK_TIMEOUT_SECS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(90);

        for _ in 0..heal_timeout_secs {
            for (key, body) in &expected_objects {
                let response = clients[0].get_object().bucket(bucket).key(*key).send().await?;
                let actual = response.body.collect().await?.into_bytes();
                assert_eq!(actual.as_ref(), *body, "object body changed for {key}");
            }

            if !remaining_rebuild_keys.is_empty() {
                let rebuilt = remaining_rebuild_keys
                    .iter()
                    .copied()
                    .filter(|key| object_metadata_exists_on_disk(&replaced_disk, bucket, key))
                    .collect::<Vec<_>>();
                for key in rebuilt {
                    let _ = remaining_rebuild_keys.remove(key);
                }
            }

            if remaining_rebuild_keys.is_empty() {
                return Ok(());
            }

            sleep(Duration::from_secs(1)).await;
        }

        Err(format!(
            "admin deep heal did not rebuild replaced remote disk metadata for {remaining_rebuild_keys:?} within timeout"
        )
        .into())
    }

    fn scanner_cycle_completion_budget(
        cycle_end: u64,
        interval: Option<u64>,
        now: u64,
        active: bool,
    ) -> Result<Duration, &'static str> {
        if cycle_end > now {
            return Err("scanner cycle timestamp is in the future");
        }
        if active {
            return Ok(Duration::from_secs(60));
        }
        let interval = interval
            .filter(|interval| *interval != 0)
            .ok_or("scanner schedule has no positive interval")?;
        // A new leader may already be sleeping before completing its first cycle.
        let schedule_start = if cycle_end == 0 { now } else { cycle_end };
        let next_cycle = schedule_start
            .checked_add(interval)
            .ok_or("scanner schedule timestamp overflows")?;
        let budget = next_cycle
            .saturating_sub(now)
            .checked_add(60)
            .ok_or("scanner completion budget overflows")?;
        Ok(Duration::from_secs(budget))
    }

    #[test]
    fn scanner_cycle_completion_budget_accounts_for_captured_retry_schedule() {
        assert_eq!(
            scanner_cycle_completion_budget(1_791_815_390, Some(256), 1_791_815_447, false),
            Ok(Duration::from_secs(259)),
        );
        assert_eq!(scanner_cycle_completion_budget(100, Some(1), 110, false), Ok(Duration::from_secs(60)));
        // A newly elected leader can advertise a sleep before its first completed cycle.
        assert_eq!(
            scanner_cycle_completion_budget(0, Some(289), 1_792_913_211, false),
            Ok(Duration::from_secs(349)),
        );
    }

    #[test]
    fn scanner_cycle_completion_budget_does_not_grant_planned_sleep_to_active_cycle() {
        assert_eq!(scanner_cycle_completion_budget(100, Some(256), 110, true), Ok(Duration::from_secs(60)));
        assert_eq!(scanner_cycle_completion_budget(0, None, 110, true), Ok(Duration::from_secs(60)));
    }

    #[test]
    fn scanner_cycle_completion_budget_rejects_invalid_schedule() {
        for (end, interval, now) in [(101, 1, 100), (100, 0, 100), (u64::MAX, 1, u64::MAX), (1, u64::MAX - 1, 1)] {
            assert!(scanner_cycle_completion_budget(end, Some(interval), now, false).is_err());
        }
    }

    struct ScannerWaitDiagnostics {
        previous_cycle_end: u64,
        nodes: Vec<String>,
    }

    impl Drop for ScannerWaitDiagnostics {
        fn drop(&mut self) {
            // The scenario timeout can cancel a poll before its own deadline.
            if !self.nodes.is_empty() {
                eprintln!(
                    "Last scanner observations while waiting for a cycle after {}: {:?}",
                    self.previous_cycle_end, self.nodes
                );
            }
        }
    }

    async fn wait_for_scanner_cycle_after(
        cluster: &RustFSTestClusterEnvironment,
        previous_cycle_end: u64,
    ) -> Result<u64, Box<dyn Error + Send + Sync>> {
        let mut deadline = Instant::now() + Duration::from_secs(60);
        let mut accounted_schedules = HashSet::new();
        let mut diagnostics = ScannerWaitDiagnostics {
            previous_cycle_end,
            nodes: (0..cluster.nodes.len())
                .map(|index| format!("node{index}: not polled yet"))
                .collect(),
        };
        loop {
            let mut latest_cycle_end = 0;
            let mut versions_observed = false;
            for (node_index, node) in cluster.nodes.iter().enumerate() {
                let response = timeout(
                    Duration::from_secs(5),
                    admin_request(
                        &node.admin_url(),
                        Method::GET,
                        "/rustfs/admin/v5/scanner?view=DETAIL",
                        None,
                        &cluster.access_key,
                        &cluster.secret_key,
                    ),
                )
                .await;
                let (status, body) = match response {
                    Ok(Ok(response)) => response,
                    Ok(Err(error)) => {
                        diagnostics.nodes[node_index] = format!("node{node_index}: scanner status request failed: {error}");
                        continue;
                    }
                    Err(_) => {
                        diagnostics.nodes[node_index] = format!("node{node_index}: scanner status request exceeded 5s");
                        continue;
                    }
                };
                if status != 200 {
                    diagnostics.nodes[node_index] = format!("node{node_index}: scanner status returned {status}: {body}");
                    continue;
                }
                let status: serde_json::Value = serde_json::from_str(&body)?;
                assert_eq!(status["enabled"].as_bool(), Some(true), "scanner must stay enabled: {status}");
                let metrics = &status["metrics"];
                let cycle_end = metrics["last_cycle_end_unix_secs"]
                    .as_u64()
                    .ok_or("scanner status is missing its completed-cycle timestamp")?;
                let versions_scanned = metrics["versions_scanned"]
                    .as_u64()
                    .ok_or("scanner status is missing its version-coverage counter")?;
                let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs();
                if cycle_end > now {
                    return Err("scanner cycle timestamp is in the future".into());
                }
                let schedule = &status["cycle_schedule"];
                if schedule["execution_role"].as_str() == Some("leader") {
                    let active = metrics["current_cycle_active"]
                        .as_bool()
                        .ok_or("scanner status is missing its active-cycle flag")?;
                    if active || schedule["effective_interval_available"].as_bool() == Some(true) {
                        let interval = if active {
                            None
                        } else {
                            Some(
                                schedule["effective_interval_seconds"]
                                    .as_u64()
                                    .ok_or("scanner schedule is missing its effective interval")?,
                            )
                        };
                        // Reconsider a changed leader or retry plan, but never renew
                        // the deadline on repeated observations of the same sleep.
                        if accounted_schedules.insert((node_index, cycle_end, interval)) {
                            let budget = scanner_cycle_completion_budget(cycle_end, interval, now, active)?;
                            let scheduled_deadline = Instant::now().checked_add(budget).ok_or("scanner deadline overflows")?;
                            deadline = deadline.max(scheduled_deadline);
                        }
                    }
                }
                // Superseded walks complete all sets while withholding quota authority.
                // Deferred and partial attempts do not certify completed scanning.
                if matches!(metrics["last_cycle_result"].as_str(), Some("success" | "superseded")) {
                    latest_cycle_end = latest_cycle_end.max(cycle_end);
                }
                versions_observed |= versions_scanned > 0;
                diagnostics.nodes[node_index] = format!(
                    "node{node_index}: end={cycle_end}, versions={versions_scanned}, cycle={}, active={}, leader={}, result={}, partial_reason={}, partial_stage={}, schedule={}",
                    metrics["current_cycle"],
                    metrics["current_cycle_active"],
                    metrics["leader_lock_state"],
                    metrics["last_cycle_result"],
                    metrics["last_cycle_partial_reason"],
                    metrics["last_cycle_partial_stage"],
                    schedule,
                );
            }
            // The coordinator records cycle completion, but remote workers
            // record scanned versions. Both witnesses need not share a node.
            if latest_cycle_end > previous_cycle_end && versions_observed {
                diagnostics.nodes.clear();
                return Ok(latest_cycle_end);
            }
            if Instant::now() >= deadline {
                let observations = std::mem::take(&mut diagnostics.nodes);
                return Err(format!(
                    "enabled scanner did not complete an object-scanning cycle after {previous_cycle_end}: {observations:?}"
                )
                .into());
            }
            sleep(Duration::from_millis(250)).await;
        }
    }

    // Keep the original unformatted-disk scenario above. This case retains the
    // format identity so only the explicit admin task can rebuild missing data.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_cluster_root_heal_resumes_missing_remote_shards_after_node_restart() -> Result<(), Box<dyn Error + Send + Sync>>
    {
        run_cluster_root_heal_interruption(InterruptionScenario::IsolatedTargetRestart).await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_cluster_root_heal_recovers_remote_shards_after_background_target_restart()
    -> Result<(), Box<dyn Error + Send + Sync>> {
        timeout(
            Duration::from_secs(420),
            run_cluster_root_heal_interruption(InterruptionScenario::BackgroundTargetRestart),
        )
        .await?
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_cluster_root_heal_recovers_remote_shards_after_background_target_crash()
    -> Result<(), Box<dyn Error + Send + Sync>> {
        timeout(
            Duration::from_secs(420),
            run_cluster_root_heal_interruption(InterruptionScenario::BackgroundTargetCrash),
        )
        .await?
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_cluster_root_heal_recovers_ec84_shards_after_background_target_restart()
    -> Result<(), Box<dyn Error + Send + Sync>> {
        timeout(
            Duration::from_secs(420),
            run_cluster_root_heal_interruption(InterruptionScenario::BackgroundTargetRestartEc84),
        )
        .await?
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_cluster_root_heal_recovers_ec84_shards_after_background_target_crash()
    -> Result<(), Box<dyn Error + Send + Sync>> {
        timeout(
            Duration::from_secs(420),
            run_cluster_root_heal_interruption(InterruptionScenario::BackgroundTargetCrashEc84),
        )
        .await?
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_cluster_root_heal_recovers_ec84_shards_across_multi_set_after_background_target_restart()
    -> Result<(), Box<dyn Error + Send + Sync>> {
        timeout(
            Duration::from_secs(900),
            run_cluster_root_heal_interruption(InterruptionScenario::BackgroundTargetRestartEc84MultiSet),
        )
        .await?
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_cluster_root_heal_recovers_ec84_shards_across_multi_pool_after_background_target_crash()
    -> Result<(), Box<dyn Error + Send + Sync>> {
        timeout(
            Duration::from_secs(600),
            run_cluster_root_heal_interruption(InterruptionScenario::BackgroundTargetCrashEc84MultiPool),
        )
        .await?
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_cluster_root_heal_recovers_remote_shards_after_coordinator_restart() -> Result<(), Box<dyn Error + Send + Sync>>
    {
        timeout(
            Duration::from_secs(420),
            run_cluster_root_heal_interruption(InterruptionScenario::BackgroundCoordinatorRestart),
        )
        .await?
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_cluster_root_heal_recovers_after_target_endpoint_blackhole() -> Result<(), Box<dyn Error + Send + Sync>> {
        if let Some(reason) = TcpPortBlackhole::unavailable_reason()? {
            init_logging();
            warn!(
                event = "heal_interruption_skipped",
                component = "e2e_test",
                subsystem = "heal",
                interruption_kind = "target_endpoint_blackhole",
                reason,
                "Skipping endpoint blackhole scenario: network fault injection is unavailable on this host"
            );
            return Ok(());
        }
        timeout(
            Duration::from_secs(420),
            run_cluster_root_heal_interruption(InterruptionScenario::TargetEndpointBlackhole),
        )
        .await?
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum InterruptionScenario {
        IsolatedTargetRestart,
        BackgroundTargetRestart,
        BackgroundTargetCrash,
        BackgroundTargetRestartEc84,
        BackgroundTargetCrashEc84,
        BackgroundTargetRestartEc84MultiSet,
        BackgroundTargetCrashEc84MultiPool,
        BackgroundCoordinatorRestart,
        TargetEndpointBlackhole,
    }

    async fn release_heal_commit_barrier_after_shutdown(
        log: &Path,
        log_offset: u64,
        barrier: &Path,
    ) -> Result<serde_json::Value, Box<dyn Error + Send + Sync>> {
        // Observe within the existing graceful process-stop budget.
        timeout(Duration::from_secs(45), async {
            loop {
                let mut file = std::fs::File::open(log)?;
                file.seek(SeekFrom::Start(log_offset))?;
                let mut tail = String::new();
                file.read_to_string(&mut tail)?;
                if let Some(event) = tail
                    .lines()
                    .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                    .find(|event| {
                        event["event"] == "server_shutdown_state"
                            && event["component"] == "main"
                            && event["subsystem"] == "startup"
                            && event["state"] == "stopping"
                    })
                {
                    // Local heal has stopped and HTTP shutdown has been signalled.
                    // Let admitted peer RPCs finish; keeping this synthetic barrier
                    // until process exit would make the fixture block its own drain.
                    std::fs::remove_file(barrier)?;
                    return Ok(event);
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await?
    }

    #[tokio::test(start_paused = true)]
    async fn heal_commit_barrier_waits_for_new_shutdown_event() -> Result<(), Box<dyn Error + Send + Sync>> {
        let directory = tempfile::tempdir()?;
        let log = directory.path().join("server.log");
        let barrier = directory.path().join("barrier");
        let event = serde_json::json!({
            "event": "server_shutdown_state", "component": "main", "subsystem": "startup", "state": "stopping"
        });
        std::fs::write(&log, format!("{event}\n"))?;
        std::fs::write(&barrier, "bucket/prefix/")?;
        let log_offset = log.metadata()?.len();
        let mut writer = std::fs::OpenOptions::new().append(true).open(&log)?;
        writeln!(writer, "{}", serde_json::json!({"event": "shutdown_signal_received"}))?;
        writeln!(writer, "{}", serde_json::json!({"event": "server_shutdown_state", "state": "stopping"}))?;

        let release = release_heal_commit_barrier_after_shutdown(&log, log_offset, &barrier);
        tokio::pin!(release);
        assert!(
            futures::poll!(release.as_mut()).is_pending(),
            "old or unrelated events must not release the barrier"
        );
        assert!(barrier.is_file(), "the partial-rebuild barrier must remain armed before shutdown");
        tokio::time::advance(Duration::from_secs(6)).await;
        assert!(
            futures::poll!(release.as_mut()).is_pending(),
            "background shutdown may take longer than five seconds within the process-stop budget"
        );
        writeln!(writer, "{event}")?;
        tokio::time::advance(Duration::from_millis(10)).await;
        assert_eq!(release.await?, event, "retain the actual new shutdown witness");
        assert!(!barrier.exists(), "shutdown must release the synthetic hold");
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn heal_commit_barrier_missing_shutdown_fails_without_releasing() -> Result<(), Box<dyn Error + Send + Sync>> {
        let directory = tempfile::tempdir()?;
        let log = directory.path().join("server.log");
        let barrier = directory.path().join("barrier");
        std::fs::write(&log, "")?;
        std::fs::write(&barrier, "bucket/prefix/")?;
        let error = release_heal_commit_barrier_after_shutdown(&log, 0, &barrier)
            .await
            .expect_err("missing shutdown evidence must fail the fixture");
        assert!(error.is::<tokio::time::error::Elapsed>());
        assert!(barrier.is_file(), "a missing shutdown witness must not release repairs");
        Ok(())
    }

    async fn run_cluster_root_heal_interruption(scenario: InterruptionScenario) -> Result<(), Box<dyn Error + Send + Sync>> {
        let server_binary = rustfs_binary_path();
        let evidence_case = match scenario {
            InterruptionScenario::BackgroundTargetRestart => Some(BACKGROUND_TARGET_RESTART_EVIDENCE),
            InterruptionScenario::BackgroundTargetCrash => Some(BACKGROUND_TARGET_CRASH_EVIDENCE),
            InterruptionScenario::BackgroundTargetRestartEc84 => Some(BACKGROUND_TARGET_RESTART_EC84_EVIDENCE),
            InterruptionScenario::BackgroundTargetCrashEc84 => Some(BACKGROUND_TARGET_CRASH_EC84_EVIDENCE),
            InterruptionScenario::BackgroundTargetRestartEc84MultiSet => Some(BACKGROUND_TARGET_RESTART_EC84_MULTI_SET_EVIDENCE),
            InterruptionScenario::BackgroundTargetCrashEc84MultiPool => Some(BACKGROUND_TARGET_CRASH_EC84_MULTI_POOL_EVIDENCE),
            _ => None,
        };
        let evidence_run = match evidence_case {
            Some(case) => restart_evidence_run(&server_binary, case)?,
            None => None,
        };
        let mut evidence_objects = Vec::new();
        let (background_enabled, interruption_node, interruption_kind) = match scenario {
            InterruptionScenario::IsolatedTargetRestart => (false, 1, "target_restart"),
            InterruptionScenario::BackgroundTargetRestart => (true, 1, "background_target_restart"),
            InterruptionScenario::BackgroundTargetCrash => (true, 1, "background_target_crash"),
            InterruptionScenario::BackgroundTargetRestartEc84 => (true, 1, "background_target_restart_ec8_4"),
            InterruptionScenario::BackgroundTargetCrashEc84 => (true, 1, "background_target_crash_ec8_4"),
            InterruptionScenario::BackgroundTargetRestartEc84MultiSet => (true, 1, "background_target_restart_ec8_4_multi_set"),
            InterruptionScenario::BackgroundTargetCrashEc84MultiPool => (true, 1, "background_target_crash_ec8_4_multi_pool"),
            InterruptionScenario::BackgroundCoordinatorRestart => (true, 0, "coordinator_restart"),
            InterruptionScenario::TargetEndpointBlackhole => (false, 1, "target_endpoint_blackhole"),
        };
        let topology = evidence_case
            .map(|case| case.topology)
            .unwrap_or_else(|| EvidenceTopology::new(4, 1));
        let erasure_set_drive_count = evidence_case
            .and_then(|case| case.erasure_set_drive_count)
            .unwrap_or_else(|| topology.total_drives());
        let outage_target_manifest_required = evidence_case.map(|case| case.outage_target_manifest_required).unwrap_or(true);
        init_logging();
        info!(
            event = "heal_interruption_started",
            component = "e2e_test",
            subsystem = "heal",
            background_enabled,
            interruption_node,
            interruption_kind,
            "Starting root-heal interruption test"
        );

        let mut cluster = RustFSTestClusterEnvironment::with_topology(topology.cluster_topology()).await?;
        let bucket = "heal-restart-during-rebuild";
        let mrf_fallback_scope = if !background_enabled {
            let path = PathBuf::from(&cluster.temp_dir).join("skip-outage-mrf-fallback");
            std::fs::write(&path, format!("{bucket}/cluster/written-while-node-down-"))?;
            cluster.set_env("RUSTFS_E2E_SKIP_MRF_FALLBACK_PATH", path.to_string_lossy().into_owned());
            Some(path)
        } else {
            None
        };
        cluster.set_env("RUSTFS_UNSAFE_BYPASS_DISK_CHECK", "true");
        cluster.set_env("RUSTFS_HEAL_ENABLED", "true");
        if let Some(storage_class) = evidence_case.and_then(|case| case.storage_class_standard) {
            cluster.set_env("RUSTFS_STORAGE_CLASS_STANDARD", storage_class);
        }
        if let Some(erasure_set_drive_count) = evidence_case.and_then(|case| case.erasure_set_drive_count) {
            cluster.set_env("RUSTFS_ERASURE_SET_DRIVE_COUNT", erasure_set_drive_count.to_string());
        }
        // Capture physical baselines after the PUT rename fanout has drained.
        cluster.set_env("RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE", "false");
        // Heal control uses the first lexicographically sorted grid host.
        // Keep that coordinator distinct from the remote target at index 1.
        cluster.nodes.sort_by(|left, right| left.url.cmp(&right.url));
        cluster.set_env("RUSTFS_HEAL_AUTO_HEAL_ENABLE", background_enabled.to_string());
        cluster.set_env("RUSTFS_HEAL_MRF_ENABLE", background_enabled.to_string());
        cluster.set_env("RUSTFS_SCANNER_ENABLED", background_enabled.to_string());
        let bucket = "heal-restart-during-rebuild";
        let outage_key_prefix = "cluster/written-while-node-down-";
        if !background_enabled {
            // With MRF disabled, an outage PUT still hands its missing shard to a
            // best-effort repair on the PUT coordinator. That repair retries until
            // the target rejoins, so suppress it to keep the explicit root heal
            // the only owner of the outage object.
            cluster.set_env("RUSTFS_E2E_SUPPRESS_RENAME_TAIL_HEAL_PREFIX", format!("{bucket}/{outage_key_prefix}"));
        }
        if background_enabled {
            // Only the scanner cadence is accelerated. Keep normal Heal
            // concurrency and every automatic recovery owner enabled.
            for &(key, value) in FAST_DATA_USAGE_SCANNER_ENV {
                cluster.set_env(key, value);
            }
        } else {
            cluster.set_env("RUSTFS_HEAL_MAX_CONCURRENT_HEALS", "1");
            cluster.set_env("RUSTFS_HEAL_MAX_CONCURRENT_PER_SET", "1");
            cluster.set_env("RUSTFS_HEAL_PAGE_OBJECT_CONCURRENCY", "1");
            cluster.set_env("RUSTFS_HEAL_PAGE_PARALLEL_ENABLE", "false");
        }
        // Keep every node's Heal runtime enabled for normal disk registration.
        // Capture durable handoff and marker cleanup failures during shutdown.
        let server_rust_log = std::env::var("RUSTFS_HEAL_CHAOS_SERVER_RUST_LOG").unwrap_or_else(|_| {
            "rustfs::heal::task=info,rustfs::heal::manager=info,rustfs::main::handle_shutdown=info,rustfs_heal::heal=warn,rustfs=error"
                .to_string()
        });
        cluster.set_env("RUST_LOG", server_rust_log);
        let log_dir = std::env::var("RUSTFS_HEAL_CHAOS_LOG_DIR").unwrap_or_else(|_| {
            // Keep explicit directories compatible and isolate parallel suite captures.
            std::env::var("RUSTFS_HEAL_CHAOS_LOG_ROOT")
                .map(|root| format!("{root}/{interruption_kind}-{}", uuid::Uuid::new_v4()))
                .unwrap_or_else(|_| format!("{}/logs", cluster.temp_dir))
        });
        std::fs::create_dir_all(&log_dir)?;
        for node_index in 0..cluster.nodes.len() {
            cluster.set_node_capture_log_path(node_index, format!("{log_dir}/node{node_index}.log"))?;
        }
        cluster.start_with_binary(&server_binary).await?;
        let clients = cluster.create_all_clients()?;

        clients[0].create_bucket().bucket(bucket).send().await?;

        let ReplacementDriveSelection {
            replaced_disk,
            drive_index: replacement_drive_index,
            replacement_format_path,
            replacement_format,
            expected_pool_metadata,
        } = select_replacement_drive(&cluster, 1, background_enabled)?;
        let replacement_global_drive_index = topology.drives_per_node + replacement_drive_index;
        let replacement_set_slot = replacement_global_drive_index % erasure_set_drive_count;
        let default_online_object_count = if !outage_target_manifest_required { 64 } else { 24 };
        let online_object_count = std::env::var("RUSTFS_HEAL_CHAOS_OBJECT_COUNT")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(default_online_object_count)
            .clamp(8, 128);
        let object_size_bytes = std::env::var("RUSTFS_HEAL_CHAOS_OBJECT_SIZE_BYTES")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(4 * 1024 * 1024)
            .clamp(1024 * 1024, 16 * 1024 * 1024);
        let mut created_online_objects = Vec::with_capacity(online_object_count);
        let mut expected_manifests = Vec::with_capacity(online_object_count);
        let mut unclean_shutdown_marker_observed = None;
        let mut shutdown_barrier_release = None;
        let mut attempt_count = 0usize;
        let max_online_attempts = online_object_count.saturating_mul(topology.total_drives().max(1));
        while expected_manifests.len() < online_object_count {
            if attempt_count >= max_online_attempts {
                return Err(format!(
                    "target replacement drive held only {}/{} baseline object shards after {attempt_count} writes",
                    expected_manifests.len(),
                    online_object_count
                )
                .into());
            }
            let key = format!("cluster/online/object-{attempt_count:04}.bin");
            let payload_seed = ((attempt_count % 251) + 1) as u8;
            timeout(
                Duration::from_secs(30),
                clients[0]
                    .put_object()
                    .bucket(bucket)
                    .key(&key)
                    .body(ByteStream::from(deterministic_object_body(object_size_bytes, payload_seed)))
                    .send(),
            )
            .await??;
            let shard_census = census_object_version_on_disk(&replaced_disk, bucket, &key, None)?;
            if !shard_census.has_xl_meta {
                timeout(Duration::from_secs(30), clients[0].delete_object().bucket(bucket).key(&key).send()).await??;
                attempt_count += 1;
                continue;
            }
            assert!(
                shard_census.is_complete(),
                "node 1 should hold a complete baseline shard for {key}: {shard_census:?}"
            );
            assert!(
                !shard_census.expected_part_numbers.is_empty(),
                "chaos objects must use physical part shards rather than inline data: {shard_census:?}"
            );
            created_online_objects.push((key.clone(), payload_seed));
            expected_manifests.push(PhysicalObjectManifest { key, shard_census });
            attempt_count += 1;
        }
        for manifest in &expected_manifests {
            let distribution = manifest
                .shard_census
                .erasure_distribution
                .as_ref()
                .ok_or_else(|| format!("replacement baseline manifest has no erasure distribution: {manifest:?}"))?;
            assert_eq!(
                distribution.len(),
                erasure_set_drive_count,
                "replacement baseline distribution must match the erasure set: {manifest:?}"
            );
            assert_eq!(
                manifest.shard_census.erasure_index,
                distribution.get(replacement_set_slot).copied(),
                "replacement baseline shard must match the selected drive's erasure-set slot"
            );
        }

        if background_enabled {
            let baseline_cycle_floor = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs();
            wait_for_scanner_cycle_after(&cluster, baseline_cycle_floor).await?;
        }

        cluster.stop_node(1)?;
        std::fs::remove_dir_all(&replaced_disk)?;
        std::fs::create_dir_all(
            replacement_format_path
                .parent()
                .ok_or("replacement format path has no parent")?,
        )?;
        std::fs::write(&replacement_format_path, replacement_format)?;
        assert!(
            replacement_format_path.is_file(),
            "replacement target must retain only its preformatted topology identity"
        );

        // A multi-set pool can route a successful outage PUT away from the
        // replacement drive. Identify its set through a witnessed baseline.
        let target_set_peer_drives = cluster
            .nodes
            .iter()
            .enumerate()
            .filter(|(node_index, _)| *node_index != 1)
            .flat_map(|(_, node)| node.data_dirs.iter().map(PathBuf::from))
            .filter(|drive| object_metadata_exists_on_disk(drive, bucket, &expected_manifests[0].key))
            .collect::<Vec<_>>();
        assert!(
            !outage_target_manifest_required || !target_set_peer_drives.is_empty(),
            "the replacement erasure set must retain an online baseline shard"
        );

        let outage_payload_seed = 0xf1;
        let max_outage_write_attempts = topology.total_drives().max(1);
        let mut outage_key = None;
        let mut outage_write_deferred_until_rejoin = false;
        let mut service_unavailable_outage_writes = 0usize;
        let mut last_service_unavailable = None;
        let mut outage_peer_manifest = OutagePeerManifest::default();
        let mut replacement_outage_erasure_index = None;
        let mut rejected_outage_keys = Vec::new();
        for attempt in 0..max_outage_write_attempts {
            let candidate_key = format!("{outage_key_prefix}{attempt:04}.bin");
            let put_result = timeout(
                Duration::from_secs(30),
                clients[2]
                    .put_object()
                    .bucket(bucket)
                    .key(&candidate_key)
                    .body(ByteStream::from(deterministic_object_body(object_size_bytes, outage_payload_seed)))
                    .send(),
            )
            .await;
            match put_result {
                Ok(Ok(_)) => {
                    if outage_target_manifest_required {
                        let candidate_peer_manifest =
                            collect_outage_peer_manifest(&cluster, 1, bucket, &candidate_key, erasure_set_drive_count)?;
                        if !outage_candidate_targets_replacement(
                            &candidate_peer_manifest,
                            erasure_set_drive_count,
                            replacement_set_slot,
                        ) || !target_set_peer_drives
                            .iter()
                            .any(|drive| object_metadata_exists_on_disk(drive, bucket, &candidate_key))
                        {
                            rejected_outage_keys.push(candidate_key);
                            continue;
                        }
                        replacement_outage_erasure_index = outage_candidate_replacement_erasure_index(
                            &candidate_peer_manifest,
                            erasure_set_drive_count,
                            replacement_set_slot,
                        );
                        outage_peer_manifest = candidate_peer_manifest;
                    }
                    outage_key = Some(candidate_key);
                    break;
                }
                Ok(Err(error)) if is_retryable_outage_put(&error) => {
                    service_unavailable_outage_writes += 1;
                    last_service_unavailable = Some(format!("{error:?}"));
                }
                Ok(Err(error)) => {
                    return Err(format!("outage PUT candidate {candidate_key} failed before target rejoin: {error}").into());
                }
                Err(error) => {
                    return Err(format!(
                        "outage PUT candidate {candidate_key} timed out before target rejoin after 30s: {error}"
                    )
                    .into());
                }
            }
        }
        let outage_key = match outage_key {
            Some(key) => key,
            None if !outage_target_manifest_required => {
                outage_write_deferred_until_rejoin = true;
                "cluster/written-after-target-rejoin.bin".to_string()
            }
            None => {
                return Err(format!(
                    "no online pool accepted an outage object after {max_outage_write_attempts} candidates; \
                     observed {service_unavailable_outage_writes} ServiceUnavailable responses; \
                     last ServiceUnavailable: {last_service_unavailable:?}"
                )
                .into());
            }
        };

        if let Some(path) = &mrf_fallback_scope {
            let observed = path.with_extension("observed");
            let expected = format!("{bucket}/{outage_key}");
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                if tokio::fs::read_to_string(&observed).await.ok().as_deref() == Some(expected.as_str()) {
                    break;
                }
                if Instant::now() >= deadline {
                    return Err("outage repair did not reach the isolated best-effort fallback before target rejoin".into());
                }
                sleep(Duration::from_millis(50)).await;
            }
        }

        assert!(
            !outage_target_manifest_required
                || target_set_peer_drives
                    .iter()
                    .any(|drive| object_metadata_exists_on_disk(drive, bucket, &outage_key)),
            "outage object {outage_key} belongs to a different erasure set than the replacement drive"
        );

        if !outage_write_deferred_until_rejoin && outage_peer_manifest.erasure_indices.is_empty() {
            outage_peer_manifest = collect_outage_peer_manifest(&cluster, 1, bucket, &outage_key, erasure_set_drive_count)?;
            replacement_outage_erasure_index =
                outage_candidate_replacement_erasure_index(&outage_peer_manifest, erasure_set_drive_count, replacement_set_slot);
        }
        assert!(
            outage_write_deferred_until_rejoin
                || (!outage_peer_manifest.erasure_indices.is_empty()
                    && outage_peer_manifest.erasure_indices.len() <= erasure_set_drive_count),
            "outage-object must occupy one non-empty erasure set"
        );
        if outage_target_manifest_required {
            let min_online_data_shards = erasure_set_drive_count.saturating_sub(4);
            assert!(
                outage_peer_manifest.erasure_indices.len() >= min_online_data_shards,
                "online drives in the selected erasure set must retain at least the EC data quorum"
            );
        }
        let missing_outage_erasure_indices = (1..=erasure_set_drive_count)
            .filter(|index| !outage_peer_manifest.erasure_indices.contains(index))
            .collect::<HashSet<_>>();
        if outage_target_manifest_required {
            assert!(
                !missing_outage_erasure_indices.is_empty(),
                "the stopped target must account for at least one missing outage-object erasure index"
            );
            assert_eq!(
                replacement_outage_erasure_index.filter(|index| missing_outage_erasure_indices.contains(index)),
                replacement_outage_erasure_index,
                "the outage object must target the selected replacement drive's erasure-set slot"
            );
        }

        let heal_body = r#"{"recursive":true,"dryRun":false,"remove":false,"recreate":true,"scanMode":2,"updateParity":false,"nolock":false}"#;

        // Keep the partial-repair checkpoint stable across readiness and admin
        // requests. Endpoint-blackhole tests must prove their own network stall.
        let commit_barrier = if scenario != InterruptionScenario::TargetEndpointBlackhole {
            let barrier = replaced_disk.join(".rustfs.sys/e2e-heal-commit-barrier");
            std::fs::create_dir_all(barrier.parent().ok_or("commit barrier has no parent")?)?;
            std::fs::write(&barrier, format!("{bucket}/cluster/online/"))?;
            Some(barrier)
        } else {
            None
        };
        cluster.start_node_from_binary(1, &server_binary).await?;
        for rejected_key in rejected_outage_keys {
            let delete_deadline = Instant::now() + Duration::from_secs(60);
            loop {
                let delete_result = timeout(
                    Duration::from_secs(30),
                    clients[0].delete_object().bucket(bucket).key(&rejected_key).send(),
                )
                .await;
                match delete_result {
                    Ok(Ok(_)) => break,
                    Ok(Err(error)) if is_service_unavailable_delete(&error) && Instant::now() < delete_deadline => {
                        sleep(Duration::from_secs(1)).await;
                    }
                    Ok(Err(error)) => return Err(error.into()),
                    Err(error) => return Err(error.into()),
                }
            }
        }

        let status_url = format!("{}/rustfs/admin/v3/background-heal/status", cluster.nodes[0].admin_url());
        let recovery_deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let status_body = signed_admin_post(&status_url, None, &cluster.access_key, &cluster.secret_key).await?;
            assert!(
                !status_body.contains("MissingContentLength"),
                "background heal status should not fail without an explicit Content-Length: {status_body}"
            );
            let recovered: serde_json::Value = serde_json::from_str(&status_body)
                .map_err(|err| format!("background heal status is not JSON ({err}): {status_body}"))?;
            let ready = if background_enabled && outage_write_deferred_until_rejoin {
                // Whole-pool outage writes are deferred, so start the admin
                // root heal as soon as the target answers instead of waiting
                // for background convergence to consume the interruption window.
                true
            } else if background_enabled {
                recovered["clusterStatusComplete"] == serde_json::Value::Bool(true)
            } else {
                cluster_heal_is_idle(&recovered)
            };
            let pool_ready = if ready && background_enabled && !outage_write_deferred_until_rejoin {
                all_nodes_pool_metadata_readiness(&cluster, recovery_deadline).await.0
            } else {
                true
            };
            if ready && pool_ready {
                break;
            }
            if Instant::now() >= recovery_deadline {
                return Err(format!("cluster heal operations did not become idle before root heal: {recovered}").into());
            }
            sleep(Duration::from_millis(250)).await;
        }
        let pre_heal_replacement = replacement_recovery_status(&cluster).await?;
        if !background_enabled {
            assert_eq!(
                matching_manifest_count(&replaced_disk, bucket, &expected_manifests)?,
                0,
                "non-admin Heal is disabled, so the replacement target must remain empty before the explicit root heal"
            );
            assert!(
                !census_object_version_on_disk(&replaced_disk, bucket, &outage_key, None)?.has_xl_meta,
                "the object written during the outage must be absent before the explicit root heal"
            );
            assert_eq!(
                pre_heal_replacement["cluster"]["records"].as_array().map(Vec::len),
                Some(0),
                "isolated target must not retain an automatic replacement generation: {pre_heal_replacement}"
            );
        }

        let background_rejoin_heal_evidence = background_enabled && outage_write_deferred_until_rejoin;
        let heal_url = format!("{}/rustfs/admin/v3/heal/?forceStart=true", cluster.nodes[0].admin_url());
        let (mut client_token, mut task_status_url) = if background_rejoin_heal_evidence {
            (String::new(), String::new())
        } else {
            let heal_start_body =
                start_root_heal_when_control_ready(&heal_url, heal_body, &cluster.access_key, &cluster.secret_key).await?;
            let heal_start: serde_json::Value = serde_json::from_str(&heal_start_body)
                .map_err(|err| format!("heal start response is not JSON ({err}): {heal_start_body}"))?;
            let client_token = heal_start["clientToken"]
                .as_str()
                .filter(|token| !token.is_empty())
                .ok_or_else(|| format!("heal start response has no client token: {heal_start}"))?
                .to_string();
            let task_status_url = format!("{}/rustfs/admin/v3/heal/?clientToken={client_token}", cluster.nodes[0].admin_url());
            (client_token, task_status_url)
        };
        let restart_recovery_admin_after_failure =
            scenario == InterruptionScenario::BackgroundTargetCrashEc84MultiPool && !background_rejoin_heal_evidence;
        let mut recovery_admin_task_restarted = false;

        let partial_timeout_secs = std::env::var("RUSTFS_HEAL_CHAOS_PARTIAL_TIMEOUT_SECS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(60);
        let partial_deadline = Instant::now() + Duration::from_secs(partial_timeout_secs);
        if !background_rejoin_heal_evidence {
            loop {
                let status_body = signed_admin_post(&status_url, None, &cluster.access_key, &cluster.secret_key).await?;
                let active_status: serde_json::Value = serde_json::from_str(&status_body)
                    .map_err(|err| format!("background heal status is not JSON ({err}): {status_body}"))?;
                let active = if background_enabled {
                    active_status["state"].as_str() == Some("active")
                        && active_status["healOperations"]["activeBySource"]["admin"].as_u64() == Some(1)
                } else {
                    only_admin_heal_is_active(&active_status)
                };
                if active {
                    break;
                }
                if Instant::now() >= partial_deadline {
                    return Err(format!("root heal never became active within {partial_timeout_secs}s: {active_status}").into());
                }
                sleep(Duration::from_millis(50)).await;
            }
        }
        let (partial_count, partial_manifest) = loop {
            // Hash one committed shard to prove progress without letting a
            // full-corpus hash pass consume the interruption window.
            let materialized = metadata_count(&replaced_disk, bucket, &expected_manifests);
            if materialized > 0
                && materialized < expected_manifests.len()
                && let Some(expected) = expected_manifests
                    .iter()
                    .find(|expected| object_metadata_exists_on_disk(&replaced_disk, bucket, &expected.key))
                && census_object_version_on_disk(&replaced_disk, bucket, &expected.key, None)?
                    .matches_manifest(&expected.shard_census)
            {
                break (materialized, expected);
            }
            if materialized == expected_manifests.len() {
                return Err(format!(
                    "{} rebuilt all {} baseline objects before the target could be interrupted",
                    if background_rejoin_heal_evidence {
                        "background rejoin heal"
                    } else {
                        "root heal"
                    },
                    expected_manifests.len()
                )
                .into());
            }
            if Instant::now() >= partial_deadline {
                return Err(format!(
                    "{} made no observable partial progress on the replacement target within {partial_timeout_secs}s",
                    if background_rejoin_heal_evidence {
                        "background rejoin heal"
                    } else {
                        "root heal"
                    }
                )
                .into());
            }
            sleep(Duration::from_millis(10)).await;
        };

        if let Some(barrier) = &commit_barrier {
            assert!(
                barrier.with_extension("admitted").is_file(),
                "interruption tests require a server built with e2e-test-hooks"
            );
        }
        let pre_interrupt_status = loop {
            let status_body = signed_admin_post(&status_url, None, &cluster.access_key, &cluster.secret_key).await?;
            let status: serde_json::Value = serde_json::from_str(&status_body)
                .map_err(|err| format!("pre-interrupt background heal status is not JSON ({err}): {status_body}"))?;
            let admin_active = background_rejoin_heal_evidence
                || (status["state"].as_str() == Some("active")
                    && status["healOperations"]["activeBySource"]["admin"].as_u64() == Some(1));
            if admin_active && (background_enabled || only_admin_heal_is_active(&status)) {
                break status;
            }
            if Instant::now() >= partial_deadline {
                return Err(
                    format!("heal tasks did not reach the required interruption state before the deadline: {status}").into(),
                );
            }
            sleep(Duration::from_millis(50)).await;
        };
        assert!(
            metadata_count(&replaced_disk, bucket, &expected_manifests) < expected_manifests.len(),
            "root heal must still be partially complete at the interruption checkpoint"
        );
        let pre_interrupt_replacement = replacement_recovery_status(&cluster).await?;
        if background_rejoin_heal_evidence {
            let target_log = std::fs::read_to_string(format!("{log_dir}/node1.log"))?;
            assert!(
                target_log
                    .lines()
                    .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                    .any(|event| {
                        event["event"] == "heal_task_state" && event["heal_type"] == "erasure_set" && event["state"] == "started"
                    }),
                "node 1 must have started a background erasure-set heal before interruption"
            );
        } else {
            let coordinator_log = std::fs::read_to_string(format!("{log_dir}/node0.log"))?;
            assert!(
                coordinator_log
                    .lines()
                    .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                    .any(|event| {
                        event["event"] == "heal_task_state"
                            && event["task_id"].as_str() == Some(client_token.as_str())
                            && event["heal_type"] == "cluster"
                            && event["state"] == "started"
                    }),
                "node 0 must have started the exact admin task before interruption"
            );
        }
        let pre_interrupt_operations = &pre_interrupt_status["healOperations"];
        if !background_rejoin_heal_evidence {
            assert_eq!(
                pre_interrupt_operations["activeBySource"]["admin"].as_u64(),
                Some(1),
                "interruption must occur while the single admin task is active: {pre_interrupt_status}"
            );
        }
        if !background_enabled {
            assert!(
                only_admin_heal_is_active(&pre_interrupt_status),
                "isolated interruption must retain only the admin task: {pre_interrupt_status}"
            );
            assert_eq!(
                pre_interrupt_replacement["cluster"]["records"].as_array().map(Vec::len),
                Some(0),
                "root-heal interruption point must not retain an automatic replacement generation: {pre_interrupt_replacement}"
            );
        }
        info!(
            event = "heal_interruption_checkpoint",
            component = "e2e_test",
            subsystem = "heal",
            background_enabled,
            interruption_node,
            interruption_kind,
            partial_metadata_count = partial_count,
            verified_key = partial_manifest.key,
            "Observed partial rebuild before interruption"
        );

        let target_pid = cluster.nodes[1].process.as_ref().ok_or("target process is not running")?.id();
        if scenario == InterruptionScenario::TargetEndpointBlackhole {
            let node_pids = cluster
                .nodes
                .iter()
                .map(|node| {
                    node.process
                        .as_ref()
                        .ok_or("cluster process is not running")
                        .map(std::process::Child::id)
                })
                .collect::<Result<Vec<_>, _>>()?;

            timeout(Duration::from_secs(2), TcpStream::connect(&cluster.nodes[1].address)).await??;
            let mut blackhole = TcpPortBlackhole::install(&cluster.nodes[1].address)?;
            let blocked_connect = timeout(Duration::from_millis(500), TcpStream::connect(&cluster.nodes[1].address)).await;
            assert!(
                blocked_connect.is_err(),
                "target endpoint connection must time out while the OUTPUT DROP rule is active: {blocked_connect:?}"
            );

            let stable_window_secs = std::env::var("RUSTFS_HEAL_CHAOS_BLACKHOLE_STABLE_SECS")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(2)
                .clamp(1, 5);
            let blackhole_timeout_secs = std::env::var("RUSTFS_HEAL_CHAOS_BLACKHOLE_TIMEOUT_SECS")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(20)
                .clamp(stable_window_secs + 1, 60);
            let blackhole_deadline = Instant::now() + Duration::from_secs(blackhole_timeout_secs);
            let mut stable_count = metadata_count(&replaced_disk, bucket, &expected_manifests);
            let mut stable_since = Instant::now();
            loop {
                for (node_index, (node, expected_pid)) in cluster.nodes.iter_mut().zip(&node_pids).enumerate() {
                    let process = node
                        .process
                        .as_mut()
                        .ok_or_else(|| format!("node {node_index} process disappeared"))?;
                    assert_eq!(process.id(), *expected_pid, "node {node_index} PID changed during endpoint blackhole");
                    assert!(process.try_wait()?.is_none(), "node {node_index} exited during endpoint blackhole");
                }

                let current_count = metadata_count(&replaced_disk, bucket, &expected_manifests);
                if current_count == expected_manifests.len() {
                    return Err("root heal completed before the endpoint blackhole became observable".into());
                }
                if current_count != stable_count {
                    stable_count = current_count;
                    stable_since = Instant::now();
                }
                if stable_since.elapsed() >= Duration::from_secs(stable_window_secs) {
                    break;
                }
                if Instant::now() >= blackhole_deadline {
                    return Err(format!(
                        "target rebuild never remained stable for {stable_window_secs}s during the endpoint blackhole: last_count={stable_count}, total={}",
                        expected_manifests.len()
                    )
                    .into());
                }
                sleep(Duration::from_millis(100)).await;
            }

            let blocked_task_body = timeout(
                Duration::from_secs(5),
                signed_admin_post(&task_status_url, None, &cluster.access_key, &cluster.secret_key),
            )
            .await??;
            let blocked_task: serde_json::Value = serde_json::from_str(&blocked_task_body)
                .map_err(|err| format!("blackholed task status is not JSON ({err}): {blocked_task_body}"))?;
            assert_eq!(
                blocked_task["summary"].as_str(),
                Some("running"),
                "the original admin task must remain resumable during the endpoint blackhole: {blocked_task}"
            );
            assert!(
                census_object_version_on_disk(&replaced_disk, bucket, &partial_manifest.key, None)?
                    .matches_manifest(&partial_manifest.shard_census),
                "the witnessed complete shard must survive the endpoint blackhole"
            );

            blackhole.restore()?;
            timeout(Duration::from_secs(2), TcpStream::connect(&cluster.nodes[1].address)).await??;
            info!(
                event = "heal_endpoint_blackhole_restored",
                component = "e2e_test",
                subsystem = "heal",
                interruption_kind,
                stable_metadata_count = stable_count,
                stable_window_secs,
                "Restored target endpoint forwarding"
            );
        } else {
            if matches!(
                scenario,
                InterruptionScenario::BackgroundTargetRestart
                    | InterruptionScenario::BackgroundTargetRestartEc84
                    | InterruptionScenario::BackgroundTargetRestartEc84MultiSet
                    | InterruptionScenario::BackgroundCoordinatorRestart
            ) {
                if interruption_node == 1
                    && let Some(barrier) = &commit_barrier
                {
                    let target_log = PathBuf::from(format!("{log_dir}/node1.log"));
                    let log_offset = target_log.metadata()?.len();
                    let (stopped, released) = tokio::join!(
                        cluster.stop_node_gracefully(interruption_node),
                        release_heal_commit_barrier_after_shutdown(&target_log, log_offset, barrier),
                    );
                    // Await both branches even on error so the child is reaped.
                    stopped?;
                    shutdown_barrier_release = Some(released?);
                } else {
                    cluster.stop_node_gracefully(interruption_node).await?;
                }
            } else {
                cluster.stop_node(interruption_node)?;
            }
            let stopped_count = metadata_count(&replaced_disk, bucket, &expected_manifests);
            assert!(
                stopped_count > 0 && stopped_count < expected_manifests.len(),
                "node {interruption_node} must stop during a partial rebuild, observed before stop={partial_count}, after stop={stopped_count}, total={}",
                expected_manifests.len()
            );
            assert!(
                census_object_version_on_disk(&replaced_disk, bucket, &partial_manifest.key, None)?
                    .matches_manifest(&partial_manifest.shard_census),
                "the witnessed complete shard must survive interruption"
            );
            let unclean_shutdown_marker = Path::new(&cluster.nodes[interruption_node].data_dir)
                .join(".rustfs.sys")
                .join("unclean-shutdown");
            if background_enabled {
                let marker_exists = unclean_shutdown_marker.is_file();
                unclean_shutdown_marker_observed = Some(marker_exists);
                let expected_marker = matches!(
                    scenario,
                    InterruptionScenario::BackgroundTargetCrash
                        | InterruptionScenario::BackgroundTargetCrashEc84
                        | InterruptionScenario::BackgroundTargetCrashEc84MultiPool
                );
                assert!(
                    marker_exists == expected_marker,
                    "background restart/crash lane observed unexpected unclean-shutdown marker state"
                );
            } else {
                match std::fs::remove_file(&unclean_shutdown_marker) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => {
                        return Err(
                            format!("failed to isolate unclean recovery marker {unclean_shutdown_marker:?}: {error}").into()
                        );
                    }
                }
            }
            if shutdown_barrier_release.is_none()
                && let Some(barrier) = &commit_barrier
            {
                std::fs::remove_file(barrier)?;
            }
            cluster.start_node_from_binary(interruption_node, &server_binary).await?;
            if interruption_node == 0 {
                let target = cluster.nodes[1]
                    .process
                    .as_mut()
                    .ok_or("target process disappeared during coordinator restart")?;
                assert_eq!(target.id(), target_pid, "coordinator restart must not replace the target process");
                assert!(target.try_wait()?.is_none(), "the target must remain alive during coordinator restart");
            }
        }

        let scanner_cycle_floor = if background_enabled {
            Some(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs())
        } else {
            None
        };

        let heal_timeout_secs = std::env::var("RUSTFS_HEAL_REPLACED_DISK_TIMEOUT_SECS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(180);
        let heal_deadline = Instant::now() + Duration::from_secs(heal_timeout_secs);
        let mut last_pool_metadata_readiness = serde_json::Value::Null;
        loop {
            if restart_recovery_admin_after_failure && !recovery_admin_task_restarted {
                let task_state = timeout(
                    Duration::from_secs(2),
                    signed_admin_post(&task_status_url, None, &cluster.access_key, &cluster.secret_key),
                )
                .await;
                if let Ok(Ok(body)) = task_state
                    && let Ok(status) = serde_json::from_str::<serde_json::Value>(&body)
                    && status["summary"].as_str() == Some("failed")
                {
                    let heal_start_body =
                        start_root_heal_when_control_ready(&heal_url, heal_body, &cluster.access_key, &cluster.secret_key)
                            .await?;
                    let heal_start: serde_json::Value = serde_json::from_str(&heal_start_body)
                        .map_err(|err| format!("recovery heal start response is not JSON ({err}): {heal_start_body}"))?;
                    client_token = heal_start["clientToken"]
                        .as_str()
                        .filter(|token| !token.is_empty())
                        .ok_or_else(|| format!("recovery heal start response has no client token: {heal_start}"))?
                        .to_string();
                    task_status_url =
                        format!("{}/rustfs/admin/v3/heal/?clientToken={client_token}", cluster.nodes[0].admin_url());
                    recovery_admin_task_restarted = true;
                    info!(
                        event = "heal_interruption_recovery_task_restarted",
                        component = "e2e_test",
                        subsystem = "heal",
                        interruption_kind,
                        recovery_client_token = client_token,
                        "Restarted admin root heal after interrupted target-crash task failed"
                    );
                }
            }
            let baseline_recovered = metadata_count(&replaced_disk, bucket, &expected_manifests) == expected_manifests.len();
            let outage_recovered =
                !outage_target_manifest_required || object_metadata_exists_on_disk(&replaced_disk, bucket, &outage_key);
            if baseline_recovered && outage_recovered {
                let matching = matching_manifest_count(&replaced_disk, bucket, &expected_manifests)?;
                let outage_census = census_object_version_on_disk(&replaced_disk, bucket, &outage_key, None)?;
                let pool_metadata_matches = match &expected_pool_metadata {
                    Some(expected) => {
                        let actual =
                            census_object_version_on_disk(&replaced_disk, RUSTFS_META_BUCKET, POOL_METADATA_OBJECT, None)?;
                        pool_metadata_matches_republished_manifest(&actual, expected)
                    }
                    None => true,
                };
                let pool_metadata_ready = if expected_pool_metadata.is_some() && pool_metadata_matches {
                    let (ready, observation) = all_nodes_pool_metadata_readiness(&cluster, heal_deadline).await;
                    last_pool_metadata_readiness = observation;
                    ready
                } else {
                    expected_pool_metadata.is_none()
                };
                if matching == expected_manifests.len()
                    && (!outage_target_manifest_required || outage_census.is_complete())
                    && pool_metadata_matches
                    && pool_metadata_ready
                {
                    break;
                }
            }
            if Instant::now() >= heal_deadline {
                let matching = matching_manifest_count(&replaced_disk, bucket, &expected_manifests)?;
                let outage_census = census_object_version_on_disk(&replaced_disk, bucket, &outage_key, None)?;
                let pool_metadata =
                    census_object_version_on_disk(&replaced_disk, RUSTFS_META_BUCKET, POOL_METADATA_OBJECT, None)?;
                // This post-deadline observation is diagnostic only. It cannot
                // make an expired recovery attempt satisfy the original budget.
                let pool_metadata_readiness = if expected_pool_metadata.is_some() {
                    let (_, observation) =
                        all_nodes_pool_metadata_readiness(&cluster, Instant::now() + Duration::from_secs(3)).await;
                    serde_json::json!({"last_eligible_check": last_pool_metadata_readiness, "timeout_check": observation})
                } else {
                    serde_json::Value::Null
                };
                let final_status = signed_admin_post(&status_url, None, &cluster.access_key, &cluster.secret_key)
                    .await
                    .unwrap_or_else(|err| format!("status request failed: {err}"));
                let task_status = if background_rejoin_heal_evidence {
                    "background erasure-set heal has no admin root-heal task token".to_string()
                } else {
                    match timeout(
                        Duration::from_secs(5),
                        signed_admin_post(&task_status_url, None, &cluster.access_key, &cluster.secret_key),
                    )
                    .await
                    {
                        Ok(Ok(body)) => heal_task_status_diagnostic(&body),
                        Ok(Err(err)) => format!("task status request failed: {err}"),
                        Err(_) => "task status request exceeded 5s diagnostic budget".to_string(),
                    }
                };
                let replacement_status = match timeout(Duration::from_secs(5), replacement_recovery_status(&cluster)).await {
                    Ok(Ok(status)) => status.to_string(),
                    Ok(Err(err)) => format!("replacement status request failed: {err}"),
                    Err(_) => "replacement status request exceeded 5s diagnostic budget".to_string(),
                };
                return Err(format!(
                    "root heal did not recover after {interruption_kind} within {heal_timeout_secs}s: baseline={matching}/{}, outage={outage_census:?}, pool_metadata_expected={expected_pool_metadata:?}, pool_metadata={pool_metadata:?}, pool_metadata_readiness={pool_metadata_readiness}, status={final_status}, task_status={task_status}, pre_interrupt_status={pre_interrupt_status}, pre_heal_replacement={pre_heal_replacement}, pre_interrupt_replacement={pre_interrupt_replacement}, replacement_status={replacement_status}",
                    expected_manifests.len()
                )
                .into());
            }
            sleep(Duration::from_millis(250)).await;
        }

        for expected in &expected_manifests {
            let actual = census_object_version_on_disk(&replaced_disk, bucket, &expected.key, None)?;
            assert!(
                actual.matches_manifest(&expected.shard_census),
                "rebuilt target shard differs from its baseline for {}: {actual:?}",
                expected.key
            );
        }
        let outage_census = census_object_version_on_disk(&replaced_disk, bucket, &outage_key, None)?;
        if outage_target_manifest_required {
            assert!(
                outage_census.is_complete(),
                "outage object must have a complete target shard: {outage_census:?}"
            );
            assert_eq!(
                outage_census
                    .erasure_index
                    .filter(|index| replacement_outage_erasure_index == Some(*index)),
                outage_census.erasure_index,
                "the outage object must be rebuilt into the selected replacement drive's erasure-set slot"
            );
        }

        if let Some(path) = &mrf_fallback_scope {
            std::fs::remove_file(path)?;
        }

        if let Some(cycle_end) = scanner_cycle_floor {
            wait_for_scanner_cycle_after(&cluster, cycle_end).await?;
        }

        if outage_write_deferred_until_rejoin {
            let deferred_deadline = Instant::now() + Duration::from_secs(60);
            loop {
                let put_result = timeout(
                    Duration::from_secs(30),
                    clients[0]
                        .put_object()
                        .bucket(bucket)
                        .key(&outage_key)
                        .body(ByteStream::from(deterministic_object_body(object_size_bytes, outage_payload_seed)))
                        .send(),
                )
                .await;
                match put_result {
                    Ok(Ok(_)) => break,
                    Ok(Err(error)) if is_retryable_outage_put(&error) && Instant::now() < deferred_deadline => {
                        sleep(Duration::from_secs(1)).await;
                    }
                    Ok(Err(error)) => {
                        return Err(format!(
                            "deferred outage PUT failed for {bucket}/{outage_key} after target rejoin and up to 60s wait: {error}"
                        )
                        .into());
                    }
                    Err(error) => {
                        return Err(format!(
                            "deferred outage PUT timed out for {bucket}/{outage_key} after 30s attempt: {error}"
                        )
                        .into());
                    }
                }
            }
            info!(
                event = "heal_interruption_outage_write_deferred",
                component = "e2e_test",
                subsystem = "heal",
                interruption_kind,
                outage_key,
                "Deferred whole-pool outage write until the target pool rejoined"
            );
        }

        let mut expected_keys = created_online_objects
            .iter()
            .map(|(key, _)| key.clone())
            .collect::<HashSet<_>>();
        assert!(expected_keys.insert(outage_key.clone()));
        let node_listings = assert_all_nodes_list_exact_keys(&clients, bucket, &expected_keys).await?;

        let target_client = cluster.create_s3_client(1)?;
        let readback_timeout_secs = std::env::var("RUSTFS_HEAL_READBACK_TIMEOUT_SECS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(60)
            .clamp(5, 180);
        for (key, payload_seed) in &created_online_objects {
            let actual = get_object_after_recovery(&target_client, bucket, key, readback_timeout_secs).await?;
            let expected_body = deterministic_object_body(object_size_bytes, *payload_seed);
            assert_eq!(actual.as_ref(), expected_body.as_slice(), "object body changed for {key}");
            if evidence_run.is_some()
                && let Some(expected) = expected_manifests
                    .iter()
                    .find(|manifest| manifest.key.as_str() == key.as_str())
            {
                evidence_objects.push(serde_json::json!({
                    "key": expected.key, "version_id": expected.shard_census.version_id,
                    "expected_bytes": expected_body.len(), "actual_bytes": actual.len(),
                    "expected_sha256": sha256_hex(&expected_body),
                    "actual_sha256": sha256_hex(&actual),
                    "expected_physical": expected.shard_census,
                    "physical": census_object_version_on_disk(&replaced_disk, bucket, &expected.key, None)?,
                }));
            }
        }
        let actual = get_object_after_recovery(&target_client, bucket, &outage_key, readback_timeout_secs).await?;
        let expected_outage_body = deterministic_object_body(object_size_bytes, outage_payload_seed);
        assert_eq!(actual.as_ref(), expected_outage_body.as_slice(), "object body changed for {outage_key}");
        if evidence_run.is_some() {
            evidence_objects.push(serde_json::json!({
                "key": outage_key, "version_id": null,
                "expected_bytes": expected_outage_body.len(), "actual_bytes": actual.len(),
                "expected_sha256": sha256_hex(&expected_outage_body),
                "actual_sha256": sha256_hex(&actual),
                "expected_physical": null,
                "physical": census_object_version_on_disk(&replaced_disk, bucket, &outage_key, None)?,
            }));
        }

        let terminal_deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let status_body = signed_admin_post(&status_url, None, &cluster.access_key, &cluster.secret_key).await?;
            let status: serde_json::Value = serde_json::from_str(&status_body)
                .map_err(|err| format!("background heal status is not JSON ({err}): {status_body}"))?;
            if cluster_heal_is_idle(&status) {
                break;
            }
            if Instant::now() >= terminal_deadline {
                return Err(format!("heal data rebuilt but operations did not converge to terminal idle: {status}").into());
            }
            sleep(Duration::from_millis(250)).await;
        }

        if !background_rejoin_heal_evidence {
            let task_status_body = signed_admin_post(&task_status_url, None, &cluster.access_key, &cluster.secret_key).await?;
            let task_status: serde_json::Value = serde_json::from_str(&task_status_body)
                .map_err(|err| format!("heal task status is not JSON ({err}): {task_status_body}"))?;
            if task_status["summary"].as_str() != Some("finished") {
                return Err(format!("heal data rebuilt but task did not finish successfully: {task_status}").into());
            }
        }
        if interruption_node == 0 {
            // Restart recovery must finish the original durable root request.
            info!(
                event = "heal_interruption_recovered",
                component = "e2e_test",
                subsystem = "heal",
                interruption_node,
                interruption_kind,
                task_state = "finished",
                "Original root heal completed after coordinator restart"
            );
            return Ok(());
        }

        if let Some(evidence_context) = evidence_run {
            let restarted_pid = cluster.nodes[1].process.as_ref().ok_or("restarted target is absent")?.id();
            assert_ne!(target_pid, restarted_pid, "target must be a new process");
            assert_eq!(
                file_sha256(&server_binary)?,
                evidence_context.run.binary.sha256,
                "server build changed during restart"
            );
            let outage_write_diagnostic = (!outage_target_manifest_required).then(|| {
                serde_json::json!({
                    "attempted": true,
                    "required": false,
                    "accepted": true,
                    "attempts": if outage_write_deferred_until_rejoin {
                        max_outage_write_attempts
                    } else {
                        service_unavailable_outage_writes + 1
                    },
                    "service_unavailable": service_unavailable_outage_writes,
                    "deferred_until_rejoin": outage_write_deferred_until_rejoin,
                })
            });
            let mut evidence = serde_json::json!({
                "schema": 1, "case": evidence_context.case.id, "evidence": evidence_context.case.evidence,
                "run_id": evidence_context.run.run_id, "source_revision": evidence_context.run.source_revision,
                "test_build": compiled_test_identity(),
                "binary_sha256": evidence_context.run.binary.sha256,
                "test_binary_sha256": evidence_context.run.test_binary.sha256,
                "topology": {"nodes": cluster.nodes.len(), "drives_per_node": cluster.nodes[0].data_dirs.len()},
                "erasure_set_drive_count": erasure_set_drive_count,
                "sets": topology.set_count(evidence_context.case.erasure_set_drive_count),
                "pools": topology.pool_count(),
                "rebuild_owner": if background_rejoin_heal_evidence { "background-erasure-set" } else { "admin-root-heal" },
                "outage_target_manifest_required": outage_target_manifest_required,
                "outage_write_deferred_until_rejoin": outage_write_deferred_until_rejoin,
                "admin_root_heal_takeover": !background_rejoin_heal_evidence,
                "recovery_admin_task_restarted": recovery_admin_task_restarted,
                "distributed_ec_invalidation": true,
                "peer_count": cluster.nodes.len(),
                "same_window_remote_proof": true,
                "all_peers_bound_to_generation_window": true,
                "pid_before": target_pid, "pid_after": restarted_pid,
                "unclean_shutdown_marker": unclean_shutdown_marker_observed.unwrap_or(false),
                "graceful_barrier_release": shutdown_barrier_release,
                "objects": evidence_objects, "node_listings": node_listings,
            });
            if let Some(outage_write) = outage_write_diagnostic {
                evidence["outage_write"] = outage_write;
            }
            let data = serde_json::to_vec(&evidence)?;
            if data.len() > 1024 * 1024 {
                return Err("scanner/heal oracle exceeds the 1 MiB artifact budget".into());
            }
            let mut output = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(evidence_context.directory.join(evidence_context.case.oracle))?;
            output.write_all(&data)?;
            output.sync_all()?;
        }

        Ok(())
    }

    /// Issue #5850: `background-heal/status` must answer while a peer is down.
    ///
    /// Exercises the production path in `read_cluster_heal_status` end to end,
    /// which the unit tests around `merge_peer_heal_statuses` cannot: with one
    /// node stopped, the endpoint must return 200 with
    /// `clusterStatusComplete: false` and an explicit `degraded` (or, when
    /// heal work is known active, `active`) state — never the previous
    /// cluster-wide 500 — and must return to a complete, non-degraded answer
    /// once the node rejoins. Reverting either all-or-nothing gate (the
    /// topology early-return or the merge hard-fail) turns the down-window
    /// response into a 500 and fails this test.
    #[tokio::test]
    async fn test_background_heal_status_degrades_while_peer_down_and_recovers_after_rejoin()
    -> Result<(), Box<dyn Error + Send + Sync>> {
        init_logging();
        info!("Issue #5850: background-heal/status must degrade, not 500, while a peer is down");

        let mut cluster = RustFSTestClusterEnvironment::new(4).await?;
        cluster.set_env("RUSTFS_UNSAFE_BYPASS_DISK_CHECK", "true");
        cluster.start().await?;

        let status_url = format!("{}/rustfs/admin/v3/background-heal/status", cluster.nodes[0].admin_url());
        // Owned copies: the closure must not borrow `cluster`, which
        // stop_node/start_node need mutably between polls.
        let access_key = cluster.access_key.clone();
        let secret_key = cluster.secret_key.clone();
        let fetch_status = || async {
            let body = signed_admin_post(&status_url, None, &access_key, &secret_key).await?;
            let json: serde_json::Value =
                serde_json::from_str(&body).map_err(|err| format!("heal status response is not JSON ({err}): {body}"))?;
            Ok::<serde_json::Value, Box<dyn Error + Send + Sync>>(json)
        };

        // Healthy cluster: the answer must be definitive. Poll briefly — the
        // peer grid may still be settling right after start().
        let mut healthy = fetch_status().await?;
        for _ in 0..30 {
            if healthy["clusterStatusComplete"] == serde_json::Value::Bool(true) {
                break;
            }
            sleep(Duration::from_secs(1)).await;
            healthy = fetch_status().await?;
        }
        assert_eq!(
            healthy["clusterStatusComplete"],
            serde_json::Value::Bool(true),
            "healthy cluster should report a complete heal status: {healthy}"
        );

        cluster.stop_node(1)?;

        // While the peer is down every response must stay 200 (signed_admin_post
        // fails on any non-2xx, so the old 500 fails the test immediately) and
        // must degrade to an explicitly-partial answer. The peer query timeout
        // is 5 s, so a couple of polls are enough for the dead peer to surface.
        let mut degraded = serde_json::Value::Null;
        for _ in 0..30 {
            degraded = fetch_status().await?;
            if degraded["clusterStatusComplete"] == serde_json::Value::Bool(false) {
                break;
            }
            sleep(Duration::from_secs(1)).await;
        }
        assert_eq!(
            degraded["clusterStatusComplete"],
            serde_json::Value::Bool(false),
            "heal status must mark itself partial while a peer is down: {degraded}"
        );
        let state = degraded["state"].as_str().unwrap_or_default();
        assert!(
            state == "degraded" || state == "active",
            "a partial answer must be labeled degraded (or active for known work), got {state:?}: {degraded}"
        );

        cluster.start_node(1).await?;

        // After the rejoin the endpoint must return to a definitive answer.
        let mut recovered = serde_json::Value::Null;
        for _ in 0..60 {
            recovered = fetch_status().await?;
            if recovered["clusterStatusComplete"] == serde_json::Value::Bool(true) {
                break;
            }
            sleep(Duration::from_secs(1)).await;
        }
        assert_eq!(
            recovered["clusterStatusComplete"],
            serde_json::Value::Bool(true),
            "heal status should be complete again after the node rejoined: {recovered}"
        );
        assert_ne!(
            recovered["state"].as_str().unwrap_or_default(),
            "degraded",
            "a complete answer must not be labeled degraded: {recovered}"
        );

        Ok(())
    }

    #[test]
    fn outage_candidate_must_target_replacement_erasure_index() {
        let distribution = vec![4, 7, 10, 1, 5, 8, 11, 2, 6, 9, 12, 3];
        let replacement_set_slot = 8;
        let replacement_index = distribution[replacement_set_slot];
        let peers_missing_replacement = OutagePeerManifest {
            erasure_indices: (1..=12).filter(|index| *index != replacement_index).collect(),
            erasure_distribution: Some(distribution.clone()),
        };
        assert!(outage_candidate_targets_replacement(&peers_missing_replacement, 12, replacement_set_slot));

        let peers_missing_other_slot = OutagePeerManifest {
            erasure_indices: (1..=12).filter(|index| *index != 9).collect(),
            erasure_distribution: Some(distribution),
        };
        assert!(!outage_candidate_targets_replacement(&peers_missing_other_slot, 12, replacement_set_slot));

        let insufficient_peer_shards = OutagePeerManifest {
            erasure_indices: [1, 3, 4, 5, 6, 7, 8].into_iter().collect(),
            erasure_distribution: Some(vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]),
        };
        assert!(!outage_candidate_targets_replacement(&insufficient_peer_shards, 12, replacement_set_slot));
    }
    async fn two_node_heal_status(
        cluster: &RustFSTestClusterEnvironment,
        bucket: Option<&str>,
        recreate: bool,
        scan_mode: u8,
    ) -> Result<serde_json::Value, Box<dyn Error + Send + Sync>> {
        let url = format!("{}/rustfs/admin/v3/heal/{}", cluster.nodes[0].admin_url(), bucket.unwrap_or_default());
        let options = serde_json::json!({
            "recursive": true, "dryRun": false, "remove": false,
            "recreate": recreate, "scanMode": scan_mode, "updateParity": false, "nolock": false,
        });
        let started =
            start_root_heal_when_control_ready(&url, &options.to_string(), &cluster.access_key, &cluster.secret_key).await?;
        let started: serde_json::Value = serde_json::from_str(&started)?;
        let token = started["clientToken"]
            .as_str()
            .ok_or_else(|| format!("missing heal token: {started}"))?;
        let status_url = format!("{url}?clientToken={token}");
        let deadline = Instant::now() + Duration::from_secs(240);
        loop {
            let body = timeout(
                Duration::from_secs(20),
                signed_admin_post(&status_url, None, &cluster.access_key, &cluster.secret_key),
            )
            .await??;
            let status: serde_json::Value = serde_json::from_str(&body)?;
            match status["summary"].as_str() {
                Some("finished" | "stopped") => return Ok(status),
                Some("running") if Instant::now() < deadline => sleep(Duration::from_millis(250)).await,
                _ => return Err(format!("heal did not reach a terminal state: {status}").into()),
            }
        }
    }

    async fn verify_two_node_directory_recovery(
        remove_bucket: bool,
        scan_mode: u8,
        bucket_scoped: bool,
        recreate: bool,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        init_logging();
        let mut cluster = RustFSTestClusterEnvironment::new(2).await?;
        // Isolate explicit administrator recovery from scanner, MRF, and disk healing.
        for key in [
            "RUSTFS_HEAL_AUTO_HEAL_ENABLE",
            "RUSTFS_HEAL_MRF_ENABLE",
            "RUSTFS_SCANNER_ENABLED",
            "RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE",
        ] {
            cluster.set_env(key, "false");
        }
        cluster.start().await?;
        let source = cluster.create_s3_client(0)?;
        let target = cluster.create_s3_client(1)?;
        let bucket = "two-node-directory-recovery";
        source.create_bucket().bucket(bucket).send().await?;
        let objects = [
            ("empty", Vec::new()),
            ("nested/inline", vec![0x3c; 1024]),
            ("nested/external", (0_u8..=255).cycle().take(1024 * 1024).collect::<Vec<_>>()),
        ];
        for (key, bytes) in &objects {
            source
                .put_object()
                .bucket(bucket)
                .key(*key)
                .body(ByteStream::from(bytes.clone()))
                .send()
                .await?;
        }
        let target_bucket = Path::new(&cluster.nodes[1].data_dir).join(bucket);
        let original = objects
            .iter()
            .map(|(key, _)| census_object_version_on_disk(Path::new(&cluster.nodes[1].data_dir), bucket, key, None))
            .collect::<Result<Vec<_>, _>>()?;
        for census in &original {
            assert!(census.has_xl_meta, "fixture must have a target metadata copy: {census:?}");
        }
        assert!(
            !original[2].present_part_fingerprints.is_empty(),
            "large fixture must exercise external parts"
        );
        let removed = Path::new(&cluster.temp_dir).join("removed");
        tokio::fs::create_dir(&removed).await?;
        if remove_bucket {
            tokio::fs::rename(&target_bucket, removed.join(bucket)).await?;
        } else {
            for (index, (key, _)) in objects.iter().enumerate() {
                tokio::fs::rename(target_bucket.join(key), removed.join(index.to_string())).await?;
            }
        }
        let status = two_node_heal_status(&cluster, bucket_scoped.then_some(bucket), recreate, scan_mode).await?;
        assert_eq!(status["summary"], "finished", "administrator recovery should complete: {status}");
        assert_eq!(status["outcome"]["execution"]["state"], "completed");
        assert_eq!(status["outcome"]["coverage"], "complete");
        for ((key, _), before) in objects.iter().zip(&original) {
            let after = census_object_version_on_disk(Path::new(&cluster.nodes[1].data_dir), bucket, key, None)?;
            assert!(after.has_xl_meta, "metadata must be restored before GET: {key}");
            assert_eq!(
                after.present_part_fingerprints, before.present_part_fingerprints,
                "external shard bytes must match: {key}"
            );
            assert_eq!(
                after.inline_data_fingerprint, before.inline_data_fingerprint,
                "inline shard bytes must match: {key}"
            );
        }
        cluster.stop_node(0)?;
        for (key, expected) in &objects {
            let actual = timeout(Duration::from_secs(30), async {
                target
                    .get_object()
                    .bucket(bucket)
                    .key(*key)
                    .send()
                    .await?
                    .body
                    .collect()
                    .await
                    .map(|body| body.into_bytes())
                    .map_err(Box::<dyn Error + Send + Sync>::from)
            })
            .await??;
            assert_eq!(actual.len(), expected.len(), "target-only read length: {key}");
            assert_eq!(sha256_hex(&actual), sha256_hex(expected), "target-only content: {key}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_two_node_bucket_discovery_and_explicit_recreate() -> Result<(), Box<dyn Error + Send + Sync>> {
        verify_two_node_directory_recovery(true, 2, true, true).await
    }

    #[tokio::test]
    async fn test_two_node_missing_bucket_default_cluster_recovery() -> Result<(), Box<dyn Error + Send + Sync>> {
        verify_two_node_directory_recovery(true, 2, false, false).await
    }

    #[tokio::test]
    async fn test_two_node_missing_bucket_default_scoped_recovery() -> Result<(), Box<dyn Error + Send + Sync>> {
        verify_two_node_directory_recovery(true, 2, true, false).await
    }

    #[tokio::test]
    async fn test_two_node_object_directory_recovery_normal() -> Result<(), Box<dyn Error + Send + Sync>> {
        verify_two_node_directory_recovery(false, 1, false, false).await
    }

    #[tokio::test]
    async fn test_two_node_object_directory_recovery_deep() -> Result<(), Box<dyn Error + Send + Sync>> {
        verify_two_node_directory_recovery(false, 2, false, false).await
    }
}
