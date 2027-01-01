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
use tokio::time::Instant;

const WINDOW: Duration = Duration::from_secs(2);

/// Evidence for backing off ordinary object heal within a single erasure set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadQuorumWindow<I = Instant> {
    Witnessed { bucket: String, object: String, until: I },
    Cooling { until: I },
}

impl<I: Copy + Ord + std::ops::Add<Duration, Output = I>> ReadQuorumWindow<I> {
    pub fn first_failure(bucket: &str, object: &str, now: I) -> Self {
        Self::Witnessed {
            bucket: bucket.into(),
            object: object.into(),
            until: now + WINDOW,
        }
    }

    pub fn observe_failure(&mut self, bucket: &str, object: &str, now: I) {
        if self.expires_at() <= now {
            *self = Self::first_failure(bucket, object, now);
        } else if let Self::Witnessed {
            bucket: first_bucket,
            object: first_object,
            ..
        } = self
            && (first_bucket.as_str(), first_object.as_str()) != (bucket, object)
        {
            // Already-running failures cannot extend a cooldown.
            *self = Self::Cooling { until: now + WINDOW };
        }
    }

    pub fn expires_at(&self) -> I {
        match self {
            Self::Witnessed { until, .. } | Self::Cooling { until } => *until,
        }
    }

    pub fn cooling_until(&self, now: I) -> Option<I> {
        match self {
            Self::Cooling { until } if *until > now => Some(*until),
            _ => None,
        }
    }
}
