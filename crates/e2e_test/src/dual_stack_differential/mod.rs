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

//! Differential: two `rustfs` processes, one SDK script (rustfs/backlog#2740).
//!
//! Side B is the binary under test. Side A is the binary under test too, unless
//! `RUSTFS_E2E_REFERENCE_BINARY` names a released binary: then A is that binary, and a bad path
//! fails the run instead of falling back (see `reference`). The report names which side is the
//! reference and the `--version` each side ran. `RUSTFS_E2E_STACK_B_REGION`, when set, starts B
//! in another region so that a difference can be injected by hand. Neither side is given the
//! retired stack selector: the binary under test refuses to start with it, and the gateway stack
//! is its only S3 stack. Both servers
//! answer the script in `scenarios`, which covers every operation of `impl S3 for FS`; `compare`
//! reports each `(op, field, a, b)` on which the answers differ, and every run writes its report
//! to `<target>/dual-stack/<run>.json`. Two processes, not two embedded servers: bucket metadata
//! is process-global, so two stacks in one process would read each other's buckets.

mod compare;
mod middleware_contract;
mod observability_contract;
pub(crate) mod reference;
mod scenarios;

use crate::common::{RustFSTestEnvironment, init_logging, rustfs_binary_path, workspace_root};
use compare::{
    ACCEPTED_REFERENCE_CHANGES, ComparisonMode, Difference, Observation, PairedReceipts, Report, compare, compared_cases,
    compared_ops, partition_differences, render, render_accepted,
};
use reference::{SideA, binary_version};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Label of a side that runs the binary under test.
const UNDER_TEST: &str = "under-test";
/// Label of side A in the report when it is the released reference binary.
const STACK_A_REFERENCE: &str = "reference";
const ENV_STACK_B_REGION: &str = "RUSTFS_E2E_STACK_B_REGION";
/// The region the negative control gives stack A explicitly, so an inherited `RUSTFS_REGION`
/// cannot erase the injected difference. Not `us-east-1`: that region answers GetBucketLocation
/// with an empty LocationConstraint and re-creating an owned bucket with 200, so it would not
/// report its own name and would add CreateBucket differences to the control.
const CONTROL_REGION_A: &str = "us-west-2";
const CONTROL_REGION_B: &str = "eu-west-1";
/// `normal` cases side A must answer with a 2xx. The comparison alone cannot tell a
/// script that exercises real behavior from one in which both stacks fail the same way. Five of
/// the 73 fail on legacy by design of this script: PutBucketReplication (no registered remote
/// target), GetBucketReplication (so no configuration), PutBucketNotificationConfiguration (no
/// notification target configured), RestoreObject (the object is not archived) and
/// GetObjectTorrent (legacy answers `NoSuchKey`).
const MIN_NORMAL_SUCCESSES: usize = 68;

struct PairConfig {
    side_a: SideA,
    region_a: Option<String>,
    region_b: Option<String>,
}

impl PairConfig {
    fn from_env() -> Result<Self, BoxError> {
        Ok(Self {
            side_a: SideA::from_env()?,
            region_a: None,
            region_b: std::env::var(ENV_STACK_B_REGION).ok(),
        })
    }

    fn stack_a_label(&self) -> &'static str {
        match self.side_a {
            SideA::SameBinary => UNDER_TEST,
            SideA::Reference(_) => STACK_A_REFERENCE,
        }
    }

    fn comparison_mode(&self) -> ComparisonMode {
        match self.side_a {
            SideA::SameBinary => ComparisonMode::SameBinary,
            SideA::Reference(_) => ComparisonMode::Reference,
        }
    }
}

/// Starts one server of the binary under test, overriding its region only when asked.
async fn start_under_test(region: Option<&str>) -> Result<RustFSTestEnvironment, BoxError> {
    let mut env = RustFSTestEnvironment::new_https().await?;
    let mut vars = Vec::new();
    if let Some(region) = region {
        vars.push(("RUSTFS_REGION", region));
    }
    env.start_rustfs_server_without_cleanup_with_env(&vars).await?;
    Ok(env)
}

/// Starts one server of a released binary.
async fn start_reference(binary: &Path, region: Option<&str>) -> Result<RustFSTestEnvironment, BoxError> {
    let mut env = RustFSTestEnvironment::new_https().await?;
    let mut vars = Vec::new();
    if let Some(region) = region {
        vars.push(("RUSTFS_REGION", region));
    }
    env.start_rustfs_server_from_binary_without_cleanup(binary, vec![], &vars)
        .await?;
    Ok(env)
}

/// Starts stack A and stack B side by side, each with its own port and data directory.
async fn spawn_pair(config: &PairConfig) -> Result<(RustFSTestEnvironment, RustFSTestEnvironment), BoxError> {
    let side_a = async {
        match &config.side_a {
            SideA::SameBinary => start_under_test(config.region_a.as_deref()).await,
            SideA::Reference(binary) => start_reference(binary, config.region_a.as_deref()).await,
        }
    };
    tokio::try_join!(side_a, start_under_test(config.region_b.as_deref()))
}

fn report_directory() -> PathBuf {
    let target = std::env::var_os("CARGO_TARGET_DIR").map_or_else(|| PathBuf::from("target"), PathBuf::from);
    let target = if target.is_absolute() {
        target
    } else {
        workspace_root().join(target)
    };
    target.join("dual-stack")
}

struct Run {
    report: Report,
    path: PathBuf,
    a: Vec<Observation>,
}

/// Runs the script against both stacks concurrently and writes the report.
async fn run_differential(label: &str, config: &PairConfig) -> Run {
    let binary_under_test = rustfs_binary_path();
    let (version_a, version_b) = match &config.side_a {
        SideA::SameBinary => {
            let version = binary_version(&binary_under_test)
                .await
                .expect("capture the binary under test version");
            (version.clone(), version)
        }
        SideA::Reference(binary) => (
            binary_version(binary).await.expect("capture the reference binary version"),
            binary_version(&binary_under_test)
                .await
                .expect("capture the binary under test version"),
        ),
    };
    let (server_a, server_b) = spawn_pair(config).await.expect("start stack A and stack B");
    let (a, b) = tokio::join!(Box::pin(scenarios::run(&server_a)), Box::pin(scenarios::run(&server_b)));
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis());
    let (differences, accepted_differences) =
        partition_differences(compare(&a, &b), config.comparison_mode(), ACCEPTED_REFERENCE_CHANGES);
    let report = Report {
        schema: 2,
        run: format!("{label}-{millis}-{}", std::process::id()),
        stack_a: config.stack_a_label().to_owned(),
        stack_b: UNDER_TEST.to_owned(),
        reference_side: matches!(config.side_a, SideA::Reference(_)).then_some("a"),
        version_a,
        version_b,
        region_a: config.region_a.clone(),
        region_b: config.region_b.clone(),
        compared_ops: compared_ops(&a, &b).len(),
        compared_cases: compared_cases(&a, &b),
        differences,
        accepted_differences,
        responses: PairedReceipts::new(&a, &b),
    };
    let path = report.write_to(&report_directory()).expect("write the dual-stack report");
    Run { report, path, a }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn both_stacks_answer_every_operation_identically() {
        init_logging();
        let config = PairConfig::from_env().expect("RUSTFS_E2E_REFERENCE_BINARY must be valid when set");
        let run = run_differential("self-comparison", &config).await;
        let report = &run.report;

        let mut observed: Vec<_> = run.a.iter().map(|observation| observation.op).collect();
        observed.sort_unstable();
        observed.dedup();
        assert_eq!(
            observed,
            scenarios::OPERATIONS,
            "the script must drive exactly the operations of impl S3 for FS"
        );
        assert_eq!(report.compared_ops, scenarios::OPERATIONS.len(), "report: {}", run.path.display());
        if config.comparison_mode() == ComparisonMode::SameBinary {
            assert!(
                report.accepted_differences.is_empty(),
                "same-binary comparison must never accept differences (report: {}):\n{}",
                run.path.display(),
                render_accepted(&report.accepted_differences)
            );
        }
        if !report.accepted_differences.is_empty() {
            println!(
                "accepted reference differences ({} of {} cases, report: {}):\n{}",
                report.accepted_differences.len(),
                report.compared_cases,
                run.path.display(),
                render_accepted(&report.accepted_differences)
            );
        }
        assert!(
            report.differences.is_empty(),
            "stack {} ({}) and stack {} ({}) differ on {} of {} cases (report: {}):\n{}",
            report.stack_a,
            report.version_a,
            report.stack_b,
            report.version_b,
            report.differences.len(),
            report.compared_cases,
            run.path.display(),
            render(&report.differences)
        );

        let not_4xx: Vec<_> = run
            .a
            .iter()
            .filter(|observation| observation.case == "negative" && !(400..500).contains(&observation.status))
            .collect();
        assert!(
            not_4xx.is_empty(),
            "negative cases must fail with a 4xx on side A ({}): {not_4xx:#?}",
            report.version_a
        );
        let successes = run
            .a
            .iter()
            .filter(|observation| observation.case == "normal" && observation.is_success())
            .count();
        assert!(
            successes >= MIN_NORMAL_SUCCESSES,
            "only {successes} normal cases succeeded on side A ({}): {:#?}",
            report.version_a,
            run.a
        );
    }

    #[tokio::test]
    async fn differential_detects_an_injected_difference() {
        init_logging();
        let config = PairConfig {
            side_a: SideA::SameBinary,
            region_a: Some(CONTROL_REGION_A.to_owned()),
            region_b: Some(CONTROL_REGION_B.to_owned()),
        };
        let run = run_differential("injected-region", &config).await;
        let expected = Difference {
            op: "GetBucketLocation".to_owned(),
            case: "normal".to_owned(),
            field: "body.location_constraint".to_owned(),
            a: CONTROL_REGION_A.to_owned(),
            b: CONTROL_REGION_B.to_owned(),
        };
        assert!(
            run.report.accepted_differences.is_empty(),
            "same-binary negative control must never accept differences (report: {}):\n{}",
            run.path.display(),
            render_accepted(&run.report.accepted_differences)
        );
        assert!(
            run.report.differences.contains(&expected),
            "B started in {CONTROL_REGION_B} but GetBucketLocation was not reported (report: {}):\n{}",
            run.path.display(),
            render(&run.report.differences)
        );
    }
}
