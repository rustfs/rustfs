// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

#![cfg(feature = "cache")]

use rustfs_cgroup_resources::memory::MemoryPressure;
use rustfs_object_data_cache::{ObjectDataCacheConfig, ObjectDataCacheStats, memory::ObjectDataCacheMemoryGate};
use std::sync::Arc;

// Separate test process because the sampler publishes a process-wide hint.
#[test]
fn memory_target_pauses_new_fills_even_with_the_local_floor_disabled() {
    let config = ObjectDataCacheConfig {
        min_free_memory_percent: 0,
        ..Default::default()
    };
    let stats = Arc::new(ObjectDataCacheStats::default());
    let gate = ObjectDataCacheMemoryGate::new(&config, stats.clone());
    let inflight = gate.try_claim(1024, 4096).expect("normal reservation");
    MemoryPressure::Cold.publish();
    assert!(!gate.allows_fill(1024, 4096));
    MemoryPressure::High.publish();
    assert!(gate.try_claim(1024, 4096).is_none());
    drop(inflight);
    MemoryPressure::Normal.publish();
    assert!(gate.allows_fill(1024, 4096));
    assert_eq!(stats.snapshot().memory_pressure_events, 2);
}
