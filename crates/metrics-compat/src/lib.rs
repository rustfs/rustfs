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

//! Share the metrics recorder with dependencies requiring metrics 0.24.

// RUSTFS_COMPAT_TODO(metrics-024-recorder): Share the recorder with 0.24 consumers. Remove after all consumers accept metrics 0.25 directly.
pub use metrics_025::*;

#[cfg(test)]
mod tests {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    #[test]
    fn legacy_macros_reach_the_metrics_025_recorder() {
        let recorder = DebuggingRecorder::new();
        metrics_025::with_local_recorder(&recorder, || {
            crate::counter!("messages", "topic" => "events").increment(2);
            metrics_025::counter!("messages", "topic" => "events").increment(3);
            crate::gauge!("connections").set(4.0);
            crate::histogram!("latency").record(5.0);
        });

        let entries = recorder.snapshotter().snapshot().into_vec();
        let expected = [
            (
                metrics_025::Key::from_parts("messages", vec![metrics_025::Label::new("topic", "events")]),
                DebugValue::Counter(5),
            ),
            (metrics_025::Key::from_name("connections"), DebugValue::Gauge(4.0.into())),
            (metrics_025::Key::from_name("latency"), DebugValue::Histogram(vec![5.0.into()])),
        ];
        assert_eq!(entries.len(), expected.len());
        for (key, value) in expected {
            assert!(
                entries
                    .iter()
                    .any(|(entry, _, _, recorded)| entry.key() == &key && recorded == &value)
            );
        }
    }

    #[test]
    fn workspace_and_fuzz_use_only_one_recorder_implementation() {
        for (lockfile, needs_facade) in [
            (include_str!("../../../Cargo.lock"), true),
            (include_str!("../../../fuzz/Cargo.lock"), false),
        ] {
            let lock: toml::Value = toml::from_str(lockfile).expect("Cargo lockfile should parse");
            let packages = lock["package"].as_array().expect("Cargo lockfile should list packages");
            let metrics: Vec<_> = packages
                .iter()
                .filter(|package| package["name"].as_str() == Some("metrics"))
                .collect();
            assert_eq!(metrics.len(), 1 + usize::from(needs_facade), "metrics must have one implementation");
            assert_eq!(
                metrics
                    .iter()
                    .any(|package| { package["version"].as_str() == Some("0.24.6") && package.get("source").is_none() }),
                needs_facade,
            );
            assert!(metrics.iter().any(|package| {
                package["version"]
                    .as_str()
                    .is_some_and(|version| version.starts_with("0.25."))
                    && package["source"]
                        .as_str()
                        .is_some_and(|source| source.starts_with("registry+"))
            }));
        }
    }
}
