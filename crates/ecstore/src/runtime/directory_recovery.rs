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

//! Process-local recovery hints. Publishers never read an Express checkpoint,
//! perform I/O or wait for recovery. The channel is only created on subscription.

use crate::store::ECStore;
use std::sync::OnceLock;
use tokio::sync::broadcast;

#[derive(Default)]
pub(crate) struct DirectoryRecovery(OnceLock<broadcast::Sender<()>>);

pub(crate) static HINTS: DirectoryRecovery = DirectoryRecovery(OnceLock::new());

impl DirectoryRecovery {
    pub(crate) fn subscribe(&self) -> broadcast::Receiver<()> {
        self.0.get_or_init(|| broadcast::channel(1).0).subscribe()
    }

    pub(crate) fn signal(&self) {
        if let Some(sender) = self.0.get() {
            // With no live receivers send returns immediately without storing a hint.
            let _ = sender.send(());
        }
    }
}

impl ECStore {
    /// Subscribe before the initial recovery pass. A message or a lagged
    /// receiver means recheck this instance's unfinished operations once.
    /// The hint is process-wide and can be unrelated to this instance. It
    /// confers no authority to mutate state and never identifies any data.
    pub fn subscribe_directory_recovery(&self) -> broadcast::Receiver<()> {
        HINTS.subscribe()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::broadcast::error::TryRecvError;

    #[test]
    fn directory_recovery_is_lazy_bounded_and_forgets_unobserved_events() {
        let hints = DirectoryRecovery::default();
        hints.signal();
        assert!(hints.0.get().is_none());
        let mut first = hints.subscribe();
        let mut second = hints.subscribe();
        assert_eq!(first.try_recv(), Err(TryRecvError::Empty));
        hints.signal();
        assert_eq!(first.try_recv(), Ok(()));
        hints.signal();
        assert!(matches!(second.try_recv(), Err(TryRecvError::Lagged(_))));
        assert_eq!(second.try_recv(), Ok(()));
        assert_eq!(first.try_recv(), Ok(()));
        drop((first, second));
        hints.signal();
        assert_eq!(hints.subscribe().try_recv(), Err(TryRecvError::Empty));
    }
}
