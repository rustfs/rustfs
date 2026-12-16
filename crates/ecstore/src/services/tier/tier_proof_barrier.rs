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

//! Isolated end-to-end test barrier for the tier proof worker.

use std::{io, path::PathBuf, time::Duration};

use serde::{Deserialize, Serialize};
use tokio::{fs, time};
use uuid::Uuid;

const BARRIER_DIR_ENV: &str = "RUSTFS_E2E_TIER_PROOF_BARRIER_DIR";
const RELEASE_TIMEOUT: Duration = Duration::from_secs(20 * 60);
const RELEASE_POLL_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Arm {
    nonce: String,
    tier: String,
    buckets: [String; 2],
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Reached<'a> {
    nonce: &'a str,
    bucket: &'a str,
    mutation_id: Uuid,
    progress_seq: u64,
}

pub(super) struct TierProofBarrier {
    directory: PathBuf,
    arm: Arm,
    next_bucket: usize,
}

impl TierProofBarrier {
    /// Consume the arm exactly once, and only for the specified Remove.
    pub(super) async fn consume(tier: &str) -> io::Result<Option<Self>> {
        let Some(directory) = std::env::var_os(BARRIER_DIR_ENV).map(PathBuf::from) else {
            return Ok(None);
        };
        if !directory.is_absolute() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "tier proof barrier requires an absolute directory",
            ));
        }
        let arm_path = directory.join("arm.json");
        let bytes = match fs::read(&arm_path).await {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err),
        };
        let arm: Arm = serde_json::from_slice(&bytes)?;
        if arm.tier != tier {
            return Ok(None);
        }
        if arm.nonce.len() != 32
            || !arm.nonce.bytes().all(|byte| byte.is_ascii_hexdigit())
            || arm.buckets.iter().any(String::is_empty)
            || arm.buckets[0] >= arm.buckets[1]
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid tier proof barrier nonce or bucket order",
            ));
        }
        match fs::remove_file(arm_path).await {
            Ok(()) => Ok(Some(Self {
                directory,
                arm,
                next_bucket: 0,
            })),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// Publish progress before pausing. The supervisor can drop this future
    /// without affecting the barrier or clock in another proof.
    pub(super) async fn pause_after_bucket(&mut self, bucket: &str, mutation_id: Uuid, progress_seq: u64) -> io::Result<()> {
        if self
            .arm
            .buckets
            .get(self.next_bucket)
            .is_none_or(|expected| expected != bucket)
        {
            return Ok(());
        }
        self.next_bucket += 1;
        let reached = Reached {
            nonce: &self.arm.nonce,
            bucket,
            mutation_id,
            progress_seq,
        };
        let release = self
            .directory
            .join(format!("release.{}.{}", self.arm.nonce, self.next_bucket));
        let observation = self
            .directory
            .join(format!("reached.{}.{}.json", self.arm.nonce, self.next_bucket));
        let temporary = observation.with_extension("tmp");
        fs::write(&temporary, serde_json::to_vec(&reached)?).await?;
        fs::rename(&temporary, &observation).await?;
        time::timeout(RELEASE_TIMEOUT, async {
            loop {
                match fs::metadata(&release).await {
                    Ok(_) => return Ok(()),
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                    Err(err) => return Err(err),
                }
                time::sleep(RELEASE_POLL_INTERVAL).await;
            }
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "tier proof barrier release timed out"))?
    }
}
