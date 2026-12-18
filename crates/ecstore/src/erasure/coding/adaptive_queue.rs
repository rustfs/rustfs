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

use rustfs_object_data_cache::{EffectiveMemory, MemoryBasis, resolve_effective_memory};
use std::sync::{
    Mutex,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

const SAMPLE_INTERVAL: Duration = Duration::from_secs(2);
const MAX_SAMPLE_AGE: Duration = Duration::from_secs(6);
const RECOVERY_SAMPLES: u8 = 3;
const STALLED_SEND: Duration = Duration::from_millis(50);
const EVENT_EC_ENCODE_QUEUE_PRESSURE: &str = "ec_encode_queue_pressure";
const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_ERASURE_ENCODE: &str = "erasure_encode";

pub(super) fn node_queue_bytes(memory: EffectiveMemory) -> u64 {
    (memory.total_bytes / 20).min(memory.available_bytes / 2)
}

fn memory_pressure(memory: EffectiveMemory) -> bool {
    memory.total_bytes == 0 || memory.available_bytes <= memory.total_bytes / 10
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum QueuePressure {
    Clear,
    Writer,
    Memory,
}

impl QueuePressure {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Clear => "clear",
            Self::Writer => "writer",
            Self::Memory => "memory",
        }
    }
}

struct Sample {
    observed_at: Instant,
    node_bytes: u64,
    pressure: QueuePressure,
    recovery_samples: u8,
    probing: bool,
    cgroup_observed: bool,
}

impl Sample {
    fn pressure_at(&self, now: Instant) -> QueuePressure {
        if now.duration_since(self.observed_at) >= MAX_SAMPLE_AGE {
            QueuePressure::Memory
        } else {
            self.pressure
        }
    }

    fn update(&mut self, now: Instant, memory: EffectiveMemory, stalled_sends: u64, startup_node_bytes: u64) {
        let cgroup = memory.basis == MemoryBasis::Cgroup;
        // A host fallback after observing a finite cgroup cannot establish that the cgroup recovered.
        let missing_cgroup = self.cgroup_observed && !cgroup;
        self.cgroup_observed |= cgroup;
        let observation = if missing_cgroup || memory_pressure(memory) {
            QueuePressure::Memory
        } else if now.duration_since(self.observed_at) < MAX_SAMPLE_AGE && stalled_sends >= 2 {
            QueuePressure::Writer
        } else {
            QueuePressure::Clear
        };
        if observation > self.pressure {
            self.pressure = observation;
            self.recovery_samples = 0;
        } else if observation < self.pressure && memory.available_bytes >= memory.total_bytes / 5 {
            self.recovery_samples += 1;
            if self.recovery_samples == RECOVERY_SAMPLES {
                self.pressure = observation;
                self.recovery_samples = 0;
            }
        } else {
            self.recovery_samples = 0;
        }
        self.observed_at = now;
        self.node_bytes = if missing_cgroup {
            0
        } else {
            node_queue_bytes(memory).min(startup_node_bytes)
        };
    }
}

pub(super) struct AdaptiveQueue {
    startup_node_bytes: u64,
    active: AtomicU64,
    stalled_sends: AtomicU64,
    sample: Mutex<Sample>,
}

impl AdaptiveQueue {
    pub(super) fn new(memory: EffectiveMemory) -> Self {
        let startup_node_bytes = node_queue_bytes(memory);
        Self {
            startup_node_bytes,
            active: AtomicU64::new(0),
            stalled_sends: AtomicU64::new(0),
            sample: Mutex::new(Sample {
                observed_at: Instant::now(),
                node_bytes: startup_node_bytes,
                pressure: if memory_pressure(memory) {
                    QueuePressure::Memory
                } else {
                    QueuePressure::Clear
                },
                recovery_samples: 0,
                probing: false,
                cgroup_observed: memory.basis == MemoryBasis::Cgroup,
            }),
        }
    }

    pub(super) fn start_stream(&'static self) -> EncodeStream {
        self.active.fetch_add(1, Ordering::Relaxed);
        let mut sample = self.sample.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        let stream = EncodeStream {
            owner: self,
            active: self.active.load(Ordering::Relaxed),
            node_bytes: sample.node_bytes,
            pressure: sample.pressure_at(now),
        };
        let needs_probe = !sample.probing && now.duration_since(sample.observed_at) >= SAMPLE_INTERVAL;
        if needs_probe {
            sample.probing = true;
        }
        drop(sample);
        if needs_probe {
            let probe = Probe(self);
            // A reload or request cancellation may drop this caller while the probe is running.
            // The probe owns the scheduling slot until its blocking work finishes.
            drop(tokio::task::spawn_blocking(move || probe.refresh()));
        }
        stream
    }

    pub(super) fn observe_send_wait(&self, elapsed: Duration) {
        if elapsed >= STALLED_SEND {
            self.stalled_sends.fetch_add(1, Ordering::Relaxed);
        }
    }
}

pub(super) struct EncodeStream {
    owner: &'static AdaptiveQueue,
    pub(super) active: u64,
    pub(super) node_bytes: u64,
    pub(super) pressure: QueuePressure,
}

impl Drop for EncodeStream {
    fn drop(&mut self) {
        self.owner.active.fetch_sub(1, Ordering::Relaxed);
    }
}

struct Probe(&'static AdaptiveQueue);

impl Probe {
    fn refresh(&self) {
        let memory = resolve_effective_memory();
        let stalled_sends = self.0.stalled_sends.swap(0, Ordering::Relaxed);
        let now = Instant::now();
        let mut sample = self.0.sample.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let old = sample.pressure;
        sample.update(now, memory, stalled_sends, self.0.startup_node_bytes);
        let pressure = sample.pressure;
        let node_bytes = sample.node_bytes;
        drop(sample);
        if old != pressure {
            tracing::info!(
                event = EVENT_EC_ENCODE_QUEUE_PRESSURE,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_ERASURE_ENCODE,
                state = pressure.as_str(),
                previous = old.as_str(),
                node_bytes,
                stalled_sends,
                memory_available_bytes = memory.available_bytes,
                memory_total_bytes = memory.total_bytes,
                "Changed adaptive encode queue pressure"
            );
        }
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        self.0
            .sample
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .probing = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn memory(available: u64) -> EffectiveMemory {
        EffectiveMemory {
            total_bytes: 1000,
            available_bytes: available,
            basis: MemoryBasis::Cgroup,
        }
    }

    #[test]
    fn encode_queue_pressure_decreases_immediately_and_recovers_after_three_samples() {
        let start = Instant::now();
        let mut sample = Sample {
            observed_at: start,
            node_bytes: 50,
            pressure: QueuePressure::Clear,
            recovery_samples: 0,
            probing: false,
            cgroup_observed: true,
        };
        let mut now = start;
        let mut observe = |sample: &mut Sample, available, stalled| {
            now += SAMPLE_INTERVAL;
            sample.update(now, memory(available), stalled, 50);
            sample.pressure
        };

        assert_eq!(observe(&mut sample, 500, 1), QueuePressure::Clear);
        assert_eq!(observe(&mut sample, 500, 2), QueuePressure::Writer);
        assert_eq!(observe(&mut sample, 50, 0), QueuePressure::Memory);
        assert_eq!(sample.node_bytes, 25);
        assert_eq!(observe(&mut sample, 250, 0), QueuePressure::Memory);
        assert_eq!(observe(&mut sample, 150, 0), QueuePressure::Memory);
        for expected in [QueuePressure::Memory, QueuePressure::Memory, QueuePressure::Writer] {
            assert_eq!(observe(&mut sample, 250, 2), expected);
        }
        for expected in [QueuePressure::Writer, QueuePressure::Writer, QueuePressure::Clear] {
            assert_eq!(observe(&mut sample, 250, 0), expected);
        }
        assert_eq!(sample.node_bytes, 50);
        assert_eq!(sample.pressure_at(now + MAX_SAMPLE_AGE), QueuePressure::Memory);
        sample.update(now + MAX_SAMPLE_AGE, memory(250), 2, 40);
        assert_eq!(sample.pressure, QueuePressure::Clear, "old send waits must expire with the sample");
        assert_eq!(sample.node_bytes, 40);
        sample.update(
            now + MAX_SAMPLE_AGE + SAMPLE_INTERVAL,
            EffectiveMemory {
                basis: MemoryBasis::Host,
                ..memory(900)
            },
            0,
            40,
        );
        assert_eq!(sample.pressure, QueuePressure::Memory);
        assert_eq!(sample.node_bytes, 0);
    }
}
