// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Optional page-cache pressure feedback. Metrics export is not a prerequisite.
use rustfs_config::{ENV_MEMORY_USAGE_LIMIT_BYTES, ENV_MEMORY_USAGE_LIMIT_PERCENT};
use tokio_util::sync::CancellationToken;
use tracing::warn;

const EVENT_MEMORY_TARGET: &str = "runtime.memory.target";
const LOG_COMPONENT_RUNTIME: &str = "runtime";
const LOG_SUBSYSTEM_MEMORY: &str = "memory";

pub(crate) fn start(cancel: CancellationToken) {
    let percent = rustfs_utils::get_env_opt_str(ENV_MEMORY_USAGE_LIMIT_PERCENT);
    let bytes = rustfs_utils::get_env_opt_str(ENV_MEMORY_USAGE_LIMIT_BYTES);
    if percent.is_none() && bytes.is_none() {
        return;
    }
    let parse = |s: String| s.trim().parse().unwrap_or(0);
    let target = rustfs_cgroup_resources::memory::MemoryTarget::new(percent.map(parse), bytes.map(parse));
    #[cfg(target_os = "linux")]
    if let Some(target) = target {
        tokio::spawn(monitor(target, cancel));
        return;
    }
    #[cfg(not(target_os = "linux"))]
    let _ = cancel;
    warn!(
        event = EVENT_MEMORY_TARGET,
        component = LOG_COMPONENT_RUNTIME,
        subsystem = LOG_SUBSYSTEM_MEMORY,
        state = "disabled",
        reason = if target.is_none() {
            "invalid_limit"
        } else {
            "unsupported_platform"
        },
        "Memory usage target disabled"
    );
}

#[cfg(target_os = "linux")]
async fn monitor(target: rustfs_cgroup_resources::memory::MemoryTarget, cancel: CancellationToken) {
    use rustfs_cgroup_resources::{live::memory_usage, memory::MemoryPressure};
    use std::time::{Duration, Instant};
    use tokio::time::{MissedTickBehavior, interval};

    let mut tick = interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut pressure = MemoryPressure::Normal;
    let mut over_since = None;
    let mut next_warning = Instant::now();
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            _ = tick.tick() => {}
        }
        let sample = tokio::task::spawn_blocking(memory_usage).await.ok().and_then(Result::ok);
        let now = Instant::now();
        let limit = sample.and_then(|s| target.effective(s.limit));
        let warn_now = if let Some((usage, limit)) = sample.zip(limit) {
            pressure = pressure.next(usage.current, limit);
            if usage.current > limit {
                let since = *over_since.get_or_insert(now);
                now.duration_since(since) >= Duration::from_secs(5)
            } else {
                over_since = None;
                false
            }
        } else {
            pressure = MemoryPressure::Normal;
            over_since = None;
            true
        };
        pressure.publish();
        if rustfs_io_metrics::metrics_enabled() {
            // Leaf memory.current in bytes, including file cache. A missing sample yields NaN.
            // In nested cgroups the legacy split metrics may describe the mount root.
            metrics::gauge!("rustfs_memory_usage_current_bytes").set(sample.map_or(f64::NAN, |s| s.current as f64));

            // Effective soft target in bytes after applying both settings and the visible cap.
            // Zero means the controller could not resolve a target for this sample.
            metrics::gauge!("rustfs_memory_usage_limit_bytes").set(limit.unwrap_or_default() as f64);

            // Normal reports 0. Cold and High report 1 even if the kernel frees no pages.
            metrics::gauge!("rustfs_memory_reclaim_active").set(u8::from(pressure != MemoryPressure::Normal) as f64);

            // Estimate the leaf working set as max(memory.current - inactive_file, 0) bytes.
            // A missing sample yields NaN, distinct from a measured zero.
            metrics::gauge!("rustfs_memory_working_set_bytes").set(sample.map_or(f64::NAN, |s| s.working_set as f64));

            if over_since.is_some() {
                // Count each sample strictly above the target, including the first one.
                // Missed ticks are skipped and warning rate limits do not affect this count.
                metrics::counter!("rustfs_memory_usage_over_limit_samples_total").increment(1);
            }
        }
        if warn_now && now >= next_warning {
            warn!(
                event = EVENT_MEMORY_TARGET,
                component = LOG_COMPONENT_RUNTIME,
                subsystem = LOG_SUBSYSTEM_MEMORY,
                state = if limit.is_some() { "above_target" } else { "unavailable" },
                current_bytes = sample.map(|s| s.current),
                target_bytes = limit,
                cgroup_limit_bytes = sample.and_then(|s| s.limit),
                "Memory usage target unmet"
            );
            next_warning = now + Duration::from_secs(60);
        }
    }
    MemoryPressure::Normal.publish();
}
