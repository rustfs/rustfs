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

//! Self-heal rules.

use super::super::model::{Rule, Severity::*};
use super::{all, any, base, contains, field, prefix, strings};

pub(super) fn rules() -> Vec<Rule> {
    vec![
        Rule {
            evidence_fields: strings(["bucket", "object"]),
            anchors: strings(["has no data_dir, cannot heal object data"]),
            ..base(
                "heal-no-datadir",
                P0DataRisk,
                "heal",
                "元数据缺 data_dir,对象数据无法自愈",
                contains("has no data_dir, cannot heal object data"),
                "最新元数据缺 data_dir,对象数据无法自愈,存在数据不可恢复风险。",
                "保留现场,收集对象 versionId 与 xl.meta 上报。",
            )
        },
        Rule {
            evidence_fields: strings([
                "bucket",
                "object",
                "version_id",
                "target_count",
                "writer_failure_count",
                "error",
            ]),
            anchors: strings(["Set disk object heal writer failures"]),
            ..base(
                "heal-all-writes-failed",
                P0DataRisk,
                "heal",
                "所有自愈目标不可写",
                any([
                    contains("all drives had write errors, unable to heal"),
                    all([
                        contains("Set disk object heal writer failures"),
                        field("state", "writer_unavailable"),
                        field("result", "all_targets_unavailable"),
                    ]),
                ]),
                "所有自愈目标不可写,修复无法继续;健康源盘可能仍可读。",
                "先解决容量/盘故障 finding,再重跑 heal。",
            )
        },
        Rule {
            anchors: strings(["heal rename incomplete"]),
            ..base(
                "heal-rename-failed",
                P1Unavailable,
                "heal",
                "heal 数据落位失败",
                contains("heal rename incomplete"),
                "heal 数据落位(rename)未在全部目标盘完成。",
                "检查失败目标盘的写权限与空间,修复后重跑 heal。",
            )
        },
        Rule {
            anchors: strings(["failed to regenerate recoverable xl.meta"]),
            ..base(
                "heal-xlmeta-regen-failed",
                P1Unavailable,
                "heal",
                "可恢复 xl.meta 重建失败",
                contains("failed to regenerate recoverable xl.meta"),
                "可恢复 xl.meta 重建失败。",
                "收集对象路径上报;检查该盘可写性。",
            )
        },
        Rule {
            anchors: strings(["create_bitrot_writer"]),
            min_count: 3,
            ..base(
                "heal-writer-create-failed",
                P2Degraded,
                "heal",
                "heal 写入器创建失败",
                contains("create_bitrot_writer"),
                "heal 写入器创建失败并跳过部分盘。",
                "检查对应盘状态。",
            )
        },
        Rule {
            anchors: strings(["orphan data-dir reclaim failed"]),
            ..base(
                "heal-orphan-reclaim-failed",
                P3ClientSide,
                "heal",
                "孤儿数据目录清理失败",
                any([
                    contains("orphan data-dir reclaim failed"),
                    contains("Heal remote data-dir cleanup failed"),
                ]),
                "孤儿数据目录清理失败(空间泄漏隐患,非紧急)。",
                "观察容量;持续出现时排查对应盘。",
            )
        },
        Rule {
            evidence_fields: strings(["task_id", "heal_type", "set", "bucket", "object", "version_id", "error"]),
            anchors: strings(["Heal scheduler task failed", "heal_scheduler_state"]),
            ..base(
                "heal-task-failure",
                P2Degraded,
                "heal",
                "heal 任务调度/执行失败",
                any([
                    prefix("Heal task timeout"),
                    prefix("Heal task execution failed"),
                    all([field("event", "heal_scheduler_state"), field("state", "task_failed")]),
                ]),
                "heal 任务调度/执行层故障。",
                "检查 heal 后台服务状态与资源压力;按 task_id 与 bucket/object 关联具体对象。",
            )
        },
        Rule {
            evidence_fields: strings(["task_id", "bucket", "object", "transaction"]),
            anchors: strings([
                "blocked_delete_generation_conflict",
                "Committed delete conflicts with the live object generation",
            ]),
            ..base(
                "heal-delete-generation-conflict",
                P2Degraded,
                "heal",
                "heal 对象与已提交删除的代际冲突",
                any([
                    all([
                        field("event", "heal_scheduler_state"),
                        field("state", "blocked_delete_generation_conflict"),
                    ]),
                    contains("Committed delete conflicts with the live object generation"),
                ]),
                "heal 对象与一个已提交的删除事务代际冲突,该对象的数据去留需要人工确认。",
                "检查该对象的删除事务与可见版本;不要手工删除事务目录,按 delete-transaction-recovery 文档处理。",
            )
        },
        Rule {
            evidence_fields: strings(["task_id", "heal_type", "set", "bucket", "object", "version_id", "error"]),
            anchors: strings([
                "blocked_delete_legacy_ambiguous",
                "delete recovery found an ambiguous legacy residue",
            ]),
            ..base(
                "heal-delete-legacy-ambiguous",
                P2Degraded,
                "heal",
                "heal 检测到冲突或遗留删除残留需要人工核查",
                any([
                    all([
                        field("event", "heal_scheduler_state"),
                        field("state", "blocked_delete_legacy_ambiguous"),
                    ]),
                    contains("delete recovery found an ambiguous legacy residue"),
                ]),
                "删除恢复在对象目录中发现了无法自动判定的历史残留或冲突备份,已暂停自动清理并保留现场。",
                "保留遗留备份与事务回执,按 bucket/object 查看 MRF 阻塞项及 delete-transaction-recovery 文档,确认权威备份后再处理并执行 recheck。",
            )
        },
        Rule {
            evidence_fields: strings(["task_id", "heal_type", "set", "detail"]),
            anchors: strings([
                "verification_unavailable",
                "Heal attempt completed without independent verification",
            ]),
            ..base(
                "heal-verification-unavailable",
                P2Degraded,
                "heal",
                "heal 完成但缺少独立校验",
                any([
                    all([
                        field("event", "heal_scheduler_state"),
                        field("state", "verification_unavailable"),
                    ]),
                    contains("Heal attempt completed without independent verification"),
                ]),
                "heal 尝试结束但没有独立校验证据,不能视为已修复。",
                "收集 task_id 与 detail,检查对应盘/副本的校验证据后重跑 heal。",
            )
        },
    ]
}
