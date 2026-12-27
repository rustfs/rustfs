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

use parking_lot::{Condvar, Mutex};
use std::sync::Arc;
use std::time::{Duration, Instant};

const MAX_GROUP: usize = 8;
const MAX_WAIT: Duration = Duration::from_micros(1_500);

/// Per-disk rendezvous for overlapping, new inline writes on the blocking pool.
/// File and directory syncs have independent waiters and deadlines.
#[derive(Default)]
pub(super) struct InlineSync {
    pub(super) file: Stage,
    pub(super) directory: Stage,
}

impl InlineSync {
    pub(super) fn for_filesystem(fs_type: &str) -> Option<Arc<Self>> {
        // Linux reports the ext family as EXT4. Only these disks showed a
        // repeatable benefit from aligning the journal commits.
        (fs_type == "EXT4").then(Arc::default)
    }
}

#[derive(Default)]
pub(super) struct Stage {
    state: Mutex<Arrivals>,
    ready: Condvar,
}

#[derive(Default)]
struct Arrivals {
    preparing: usize,
    waiting: usize,
    // A new group can start before the previous waiters resume.
    generation: u64,
    deadline: Option<Instant>,
}

pub(super) struct Pending<'a>(Option<&'a Stage>);

impl Stage {
    pub(super) fn enter(&self) -> Pending<'_> {
        self.state.lock().preparing += 1;
        Pending(Some(self))
    }

    fn release(&self, state: &mut Arrivals) {
        state.waiting = 0;
        state.deadline = None;
        state.generation = state.generation.wrapping_add(1);
        self.ready.notify_all();
    }
}

impl Pending<'_> {
    // Only the first waiter starts the timer. Every writer still has to sync
    // its own file and directory and handle those results independently.
    pub(super) fn arrive(mut self) {
        let Some(stage) = self.0.take() else {
            return;
        };
        let mut state = stage.state.lock();
        state.preparing -= 1;
        if state.preparing == 0 || state.waiting >= MAX_GROUP - 1 {
            if state.waiting != 0 {
                stage.release(&mut state);
            }
            return;
        }
        state.waiting += 1;
        let generation = state.generation;
        let deadline = *state.deadline.get_or_insert_with(|| Instant::now() + MAX_WAIT);
        while state.generation == generation {
            if stage.ready.wait_until(&mut state, deadline).timed_out() && state.generation == generation {
                stage.release(&mut state);
            }
        }
    }
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        // A failed or cancelled operation will not reach this stage.
        if let Some(stage) = self.0.take() {
            let mut state = stage.state.lock();
            state.preparing -= 1;
            if state.preparing == 0 && state.waiting != 0 {
                stage.release(&mut state);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn idle(s: &Stage) {
        let state = s.state.lock();
        assert_eq!((state.preparing, state.waiting), (0, 0));
        assert!(state.deadline.is_none());
    }

    #[test]
    fn only_ext_disks_join_inline_sync_groups() {
        assert!(InlineSync::for_filesystem("EXT4").is_some());
        for other in ["TMPFS", "XFS", "OVERLAY", "", "UNKNOWN"] {
            assert!(InlineSync::for_filesystem(other).is_none(), "{other}");
        }
    }

    #[test]
    fn solo_never_enqueues() {
        let s = Stage::default();
        for _ in 0..MAX_GROUP * 2 {
            s.enter().arrive();
        }
        idle(&s);
        assert_eq!(s.state.lock().generation, 0);
    }

    #[test]
    fn last_preparer_aborting_releases_waiters() {
        let s = Stage::default();
        let later = s.enter();
        {
            let mut state = s.state.lock();
            state.waiting = 2;
            state.deadline = Some(Instant::now() + Duration::from_secs(1));
        }
        drop(later);
        idle(&s);
        assert_eq!(s.state.lock().generation, 1);
    }

    #[test]
    fn timeout_leaves_other_preparers_free_to_finish() {
        let s = Stage::default();
        let later = s.enter();
        s.enter().arrive();
        assert_eq!(s.state.lock().generation, 1);
        assert_eq!(s.state.lock().preparing, 1);
        later.arrive();
        idle(&s);
    }

    #[test]
    fn full_group_releases_even_with_more_preparers() {
        let s = Stage::default();
        let later = s.enter();
        s.state.lock().waiting = MAX_GROUP - 1;
        s.enter().arrive();
        assert_eq!(s.state.lock().generation, 1);
        assert_eq!(s.state.lock().preparing, 1);
        later.arrive();
        idle(&s);
    }

    #[test]
    fn early_returns_leave_both_stages_reusable() {
        let s = InlineSync::default();
        std::thread::scope(|scope| {
            for id in 0..32 {
                let s = &s;
                scope.spawn(move || {
                    for i in 0..64 {
                        let file = s.file.enter();
                        let directory = s.directory.enter();
                        if (i + id) % 4 == 0 {
                            continue;
                        }
                        file.arrive();
                        if (i + id) % 7 == 0 {
                            continue;
                        }
                        directory.arrive();
                    }
                });
            }
        });
        idle(&s.file);
        idle(&s.directory);
    }
}
