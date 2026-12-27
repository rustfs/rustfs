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

use std::time::Duration;

use rustfs_obs::dial9::Dial9SessionGuard;

#[inline]
fn compute_default_thread_stack_size() -> usize {
    if cfg!(debug_assertions) {
        // Debug builds keep larger async futures and tracing state on the stack;
        // scanner e2e paths need more headroom than the release runtime.
        8 * rustfs_config::DEFAULT_THREAD_STACK_SIZE
    } else if cfg!(target_os = "macos") {
        // macOS is more conservative: many system libraries and backtracking are more "stack-eating"
        2 * rustfs_config::DEFAULT_THREAD_STACK_SIZE
    } else {
        rustfs_config::DEFAULT_THREAD_STACK_SIZE
    }
}

#[inline]
fn mark_allocator_threadpool_thread() {
    #[cfg(not(target_os = "windows"))]
    rustfs_mimalloc::set_current_thread_in_threadpool();
}

fn default_thread_counts(cores: usize) -> (usize, usize) {
    // Keep the small-object worker cap and limit stack pressure in small containers.
    let workers = cores.min(rustfs_config::DEFAULT_WORKER_THREADS);
    let blocking = rustfs_config::DEFAULT_MAX_BLOCKING_THREADS;
    (workers, if cores <= 4 { blocking.min(256) } else { blocking })
}

fn io_event_limits() -> Result<(usize, Option<usize>), BuildError> {
    use rustfs_config::{DEFAULT_MAX_IO_EVENTS_PER_TICK, ENV_MAX_IO_EVENTS_PER_BUSY_TICK, ENV_MAX_IO_EVENTS_PER_TICK};

    let regular = rustfs_utils::get_env_usize(ENV_MAX_IO_EVENTS_PER_TICK, DEFAULT_MAX_IO_EVENTS_PER_TICK);
    // Mio passes the event buffer capacity to epoll and kqueue as a signed count.
    if regular == 0 || i32::try_from(regular).is_err() {
        return Err(BuildError::invalid(format!("{ENV_MAX_IO_EVENTS_PER_TICK} must be in 1..={}", i32::MAX)));
    }
    let busy = rustfs_utils::get_env_usize(ENV_MAX_IO_EVENTS_PER_BUSY_TICK, regular);
    if busy == 0 || busy > regular {
        return Err(BuildError::invalid(format!(
            "{ENV_MAX_IO_EVENTS_PER_BUSY_TICK} must be in 1..={regular} (bounded by {ENV_MAX_IO_EVENTS_PER_TICK})"
        )));
    }
    // Tokio allocates a second event buffer when a busy limit is set.
    Ok((regular, (busy < regular).then_some(busy)))
}

fn tokio_runtime_builder() -> Result<tokio::runtime::Builder, BuildError> {
    let (default_worker_threads, default_max_blocking_threads) =
        default_thread_counts(crate::cgroup_resources::container_resources().cpu_cores);
    let worker_threads = rustfs_utils::get_env_usize(rustfs_config::ENV_WORKER_THREADS, default_worker_threads);
    let max_blocking_threads = rustfs_utils::get_env_usize(rustfs_config::ENV_MAX_BLOCKING_THREADS, default_max_blocking_threads);
    let default_stack = compute_default_thread_stack_size();
    let thread_stack_size = rustfs_utils::get_env_usize(rustfs_config::ENV_THREAD_STACK_SIZE, default_stack);
    let thread_keep_alive =
        rustfs_utils::get_env_u64(rustfs_config::ENV_THREAD_KEEP_ALIVE, rustfs_config::DEFAULT_THREAD_KEEP_ALIVE);
    let global_queue_interval =
        rustfs_utils::get_env_u32(rustfs_config::ENV_GLOBAL_QUEUE_INTERVAL, rustfs_config::DEFAULT_GLOBAL_QUEUE_INTERVAL);
    let event_interval = rustfs_utils::get_env_u32(rustfs_config::ENV_EVENT_INTERVAL, rustfs_config::DEFAULT_EVENT_INTERVAL);
    let thread_name = rustfs_utils::get_env_str(rustfs_config::ENV_THREAD_NAME, rustfs_config::DEFAULT_THREAD_NAME);
    let (max_io_events_per_tick, busy_limit) = io_event_limits()?;

    // Tokio asserts on zero capacities and intervals. A zero stack can also
    // leave workers with only the OS minimum. A zero keep-alive is supported.
    for (key, zero) in [
        (rustfs_config::ENV_WORKER_THREADS, worker_threads == 0),
        (rustfs_config::ENV_MAX_BLOCKING_THREADS, max_blocking_threads == 0),
        (rustfs_config::ENV_THREAD_STACK_SIZE, thread_stack_size == 0),
        (rustfs_config::ENV_GLOBAL_QUEUE_INTERVAL, global_queue_interval == 0),
        (rustfs_config::ENV_EVENT_INTERVAL, event_interval == 0),
    ] {
        if zero {
            return Err(BuildError::invalid(format!("{key} must be greater than zero")));
        }
    }
    // Tokio includes the async workers in its internal blocking pool capacity.
    if worker_threads.checked_add(max_blocking_threads).is_none() {
        return Err(BuildError::invalid(format!(
            "{} + {} overflows the thread count",
            rustfs_config::ENV_WORKER_THREADS,
            rustfs_config::ENV_MAX_BLOCKING_THREADS
        )));
    }

    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder
        .worker_threads(worker_threads)
        .max_blocking_threads(max_blocking_threads)
        .thread_stack_size(thread_stack_size)
        .thread_keep_alive(Duration::from_secs(thread_keep_alive))
        .global_queue_interval(global_queue_interval)
        .event_interval(event_interval)
        .enable_all()
        .max_io_events_per_tick(max_io_events_per_tick);
    if let Some(limit) = busy_limit {
        builder.max_io_events_per_busy_tick(limit);
    }

    let print_tokio_threads = print_tokio_thread_enable();
    builder.on_thread_start(move || {
        mark_allocator_threadpool_thread();
        if print_tokio_threads {
            tracing::trace!(thread_id = ?std::thread::current().id(), "worker thread started");
        }
    });

    // Optional: Simple log of thread stop
    if print_tokio_threads {
        builder.on_thread_stop(|| {
            tracing::trace!(thread_id = ?std::thread::current().id(), "worker thread stopped");
        });
    }
    if !rustfs_obs::is_production_environment() {
        println!(
            "Starting Tokio runtime with configured parameters: worker_threads={}, max_blocking_threads={}, \
             thread_stack_size={}, thread_keep_alive={}, global_queue_interval={}, event_interval={}, \
             max_io_events_per_tick={}, max_io_events_per_busy_tick={}, thread_name={}",
            worker_threads,
            max_blocking_threads,
            thread_stack_size,
            thread_keep_alive,
            global_queue_interval,
            event_interval,
            max_io_events_per_tick,
            busy_limit.unwrap_or(max_io_events_per_tick),
            thread_name
        );
    }
    builder.thread_name(thread_name);
    Ok(builder)
}

/// Whether to print tokio threads
/// This can be useful for debugging purposes
fn print_tokio_thread_enable() -> bool {
    rustfs_utils::get_env_bool(rustfs_config::ENV_THREAD_PRINT_ENABLED, rustfs_config::DEFAULT_THREAD_PRINT_ENABLED)
}

/// Build the Tokio runtime, attaching dial9 telemetry when it is enabled.
///
/// The returned [`Dial9SessionGuard`] owns the telemetry session. It **must**
/// be dropped before the process exits: dropping it flushes buffered events and
/// seals the final trace segment. Parking it in a `static` would mean it is
/// never dropped and the last events — usually the ones that explain a stall —
/// are lost.
///
/// When telemetry is requested but cannot be built, this falls back to a
/// standard runtime and returns `None` for the guard rather than failing
/// startup. The `rustfs_dial9_active_sessions` metric reports that outcome.
///
/// # Returns
///
/// The runtime, plus `Some(guard)` when a telemetry session is recording.
///
/// # Errors
///
/// Returns [`BuildError::Runtime`] for invalid runtime limits or a failed build.
pub fn build_tokio_runtime() -> Result<(tokio::runtime::Runtime, Option<Dial9SessionGuard>), BuildError> {
    let mut builder = tokio_runtime_builder()?;
    if !rustfs_obs::dial9::is_enabled() {
        let runtime = builder.build().map_err(BuildError::Runtime)?;
        return Ok((runtime, None));
    }

    tracing::info!("Dial9 telemetry enabled, building TracedRuntime");
    match rustfs_obs::dial9::build_traced_runtime(builder) {
        Ok((runtime, guard)) => {
            tracing::info!("TracedRuntime created and recording");
            Ok((runtime, Some(guard)))
        }
        Err(e) => {
            tracing::warn!("Failed to build TracedRuntime: {e}; falling back to standard Tokio runtime");
            let runtime = tokio_runtime_builder()?.build().map_err(BuildError::Runtime)?;
            Ok((runtime, None))
        }
    }
}

/// Error type for runtime building failures.
#[derive(Debug)]
pub enum BuildError {
    /// Tokio runtime creation failed
    Runtime(std::io::Error),
}

impl BuildError {
    fn invalid(message: String) -> Self {
        Self::Runtime(std::io::Error::new(std::io::ErrorKind::InvalidInput, message))
    }
}

impl std::fmt::Display for BuildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BuildError::Runtime(e) => write!(f, "Failed to build Tokio runtime: {}", e),
        }
    }
}

impl std::error::Error for BuildError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            BuildError::Runtime(e) => Some(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_thread_stack_size_matches_build_profile() {
        let default_stack = rustfs_config::DEFAULT_THREAD_STACK_SIZE;
        let expected = if cfg!(debug_assertions) {
            8 * default_stack
        } else if cfg!(target_os = "macos") {
            2 * default_stack
        } else {
            default_stack
        };

        assert_eq!(compute_default_thread_stack_size(), expected);
    }

    #[test]
    fn thread_defaults_respect_small_containers_and_worker_cap() {
        assert_eq!(default_thread_counts(1), (1, 256));
        assert_eq!(default_thread_counts(4), (4, 256));
        assert_eq!(default_thread_counts(5), (5, 1024));
        assert_eq!(default_thread_counts(64), (16, 1024));
    }

    #[test]
    fn invalid_runtime_limits_return_the_setting_instead_of_panicking() {
        for key in [
            rustfs_config::ENV_WORKER_THREADS,
            rustfs_config::ENV_MAX_BLOCKING_THREADS,
            rustfs_config::ENV_THREAD_STACK_SIZE,
            rustfs_config::ENV_GLOBAL_QUEUE_INTERVAL,
            rustfs_config::ENV_EVENT_INTERVAL,
            rustfs_config::ENV_MAX_IO_EVENTS_PER_TICK,
            rustfs_config::ENV_MAX_IO_EVENTS_PER_BUSY_TICK,
        ] {
            temp_env::with_var(key, Some("0"), || {
                let Err(BuildError::Runtime(err)) = build_tokio_runtime() else {
                    panic!("expected invalid runtime limit for {key}");
                };
                assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
                assert!(err.to_string().contains(key));
            });
        }
    }

    #[test]
    fn runtime_rejects_overflow_of_the_combined_thread_limit() {
        temp_env::with_var(rustfs_config::ENV_MAX_BLOCKING_THREADS, Some(usize::MAX.to_string()), || {
            let Err(BuildError::Runtime(err)) = tokio_runtime_builder() else {
                panic!("expected thread limit overflow");
            };
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
            assert!(err.to_string().contains(rustfs_config::ENV_MAX_BLOCKING_THREADS));
        });
    }

    #[test]
    fn busy_io_limit_only_allocates_a_separate_batch_for_a_smaller_limit() {
        use rustfs_config::{ENV_MAX_IO_EVENTS_PER_BUSY_TICK as BUSY, ENV_MAX_IO_EVENTS_PER_TICK as REGULAR};

        for (configured, expected) in [(None, None), (Some("32"), None), (Some("8"), Some(8))] {
            temp_env::with_vars([(REGULAR, Some("32")), (BUSY, configured)], || {
                assert_eq!(io_event_limits().expect("valid I/O limits"), (32, expected));
            });
        }
        for (regular, busy, invalid) in [("32", "33", BUSY), ("2147483648", "1", REGULAR)] {
            temp_env::with_vars([(REGULAR, Some(regular)), (BUSY, Some(busy))], || {
                let Err(BuildError::Runtime(err)) = tokio_runtime_builder() else {
                    panic!("expected invalid I/O limit for {invalid}");
                };
                assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
                assert!(err.to_string().contains(invalid));
            });
        }
    }

    #[cfg(unix)]
    #[test]
    fn busy_worker_drains_ready_sockets_in_bounded_batches() {
        use std::io::{ErrorKind, Write};

        let runtime = temp_env::with_vars(
            [
                (rustfs_config::ENV_WORKER_THREADS, Some("1")),
                (rustfs_config::ENV_MAX_IO_EVENTS_PER_TICK, Some("32")),
                (rustfs_config::ENV_MAX_IO_EVENTS_PER_BUSY_TICK, Some("1")),
                (rustfs_config::ENV_EVENT_INTERVAL, Some("1024")),
            ],
            || tokio_runtime_builder().expect("valid limits").build().expect("runtime"),
        );
        // Register a burst on the sole worker before yielding. Each yield drives
        // a nonblocking poll without another worker draining the same sockets.
        let task = runtime.spawn(async {
            let mut readers = Vec::new();
            for id in 0..8_u8 {
                let (rx, mut tx) = std::os::unix::net::UnixStream::pair().expect("socket pair");
                rx.set_nonblocking(true).expect("nonblocking reader");
                tx.write_all(&[id]).expect("preload socket");
                readers.push((id, tokio::net::UnixStream::from_std(rx).expect("register reader")));
            }
            for _ in 0..64 {
                tokio::task::yield_now().await;
                let before = readers.len();
                readers.retain(|(id, reader)| {
                    let mut byte = [0];
                    match reader.try_read(&mut byte) {
                        Ok(1) => {
                            assert_eq!(byte, [*id]);
                            false
                        }
                        Err(err) if err.kind() == ErrorKind::WouldBlock => true,
                        result => panic!("unexpected socket read: {result:?}"),
                    }
                });
                assert!(before - readers.len() <= 1, "busy poll exceeded the configured batch");
                if readers.is_empty() {
                    return;
                }
            }
            panic!("ready sockets stopped making progress");
        });
        runtime.block_on(task).expect("busy worker");
    }

    #[test]
    fn runtime_accepts_explicit_thread_limits_and_zero_keep_alive() {
        temp_env::with_vars(
            [
                (rustfs_config::ENV_WORKER_THREADS, Some("2")),
                (rustfs_config::ENV_MAX_BLOCKING_THREADS, Some("1")),
                (rustfs_config::ENV_THREAD_KEEP_ALIVE, Some("0")),
                (rustfs_config::ENV_THREAD_NAME, Some("runtime-test")),
            ],
            || {
                let runtime = tokio_runtime_builder().expect("valid limits").build().expect("runtime");
                assert_eq!(runtime.metrics().num_workers(), 2);
                let name = || std::thread::current().name().map(str::to_owned);
                let worker = runtime.spawn(async move { name() });
                let blocking = runtime.spawn_blocking(name);
                assert_eq!(runtime.block_on(worker).expect("worker task").as_deref(), Some("runtime-test"));
                assert_eq!(runtime.block_on(blocking).expect("blocking task").as_deref(), Some("runtime-test"));
            },
        );
    }

    #[cfg(feature = "dial9")]
    #[test]
    fn dial9_records_serving_runtime_with_a_busy_io_limit() {
        let output = tempfile::tempdir().expect("trace directory");
        let (runtime, guard) = temp_env::with_vars(
            [
                (rustfs_config::ENV_RUNTIME_DIAL9_ENABLED, Some("true")),
                (
                    rustfs_config::ENV_RUNTIME_DIAL9_OUTPUT_DIR,
                    Some(output.path().to_str().expect("UTF-8 path")),
                ),
                (rustfs_config::ENV_RUNTIME_DIAL9_FILE_PREFIX, Some("busy-io")),
                (rustfs_config::ENV_WORKER_THREADS, Some("2")),
                (rustfs_config::ENV_MAX_IO_EVENTS_PER_TICK, Some("32")),
                (rustfs_config::ENV_MAX_IO_EVENTS_PER_BUSY_TICK, Some("8")),
            ],
            || build_tokio_runtime().expect("build serving runtime"),
        );
        let guard = guard.expect("telemetry must not silently fall back to an untraced runtime");
        assert!(guard.is_active());
        runtime.block_on(async {
            for _ in 0..64 {
                tokio::spawn(tokio::task::yield_now()).await.expect("traced task");
            }
        });
        drop(guard);
        drop(runtime);

        // Match the smoke example's minimum so a header-only trace cannot pass.
        let bytes = output
            .path()
            .join("busy-io/trace.0.bin")
            .metadata()
            .expect("sealed trace segment")
            .len();
        assert!(bytes >= 2048, "expected recorded events, got {bytes} trace bytes");
    }
}
