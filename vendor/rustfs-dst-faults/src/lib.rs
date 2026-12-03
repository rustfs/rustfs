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

//! Fault injection, Buggify, crash points, Swizzle-Clog schedulers, and
//! Antithesis-compatible property assertions for RustFS DST.

pub mod buggify;
pub mod crash;
pub mod probe;
pub mod scheduler;

#[doc(hidden)]
pub use serde_json as __serde_json;

/// Evaluate a named FoundationDB-style two-stage `Buggify` fault site on `$buggify`
/// with default stage-2 firing probability `0.05`.
#[macro_export]
macro_rules! dst_buggify {
    ($buggify:expr, $site:expr) => {
        ($buggify).should_fire($site)
    };
}

/// Evaluate a named `Buggify` fault site on `$buggify` with explicit stage-2
/// firing probability `$prob`.
#[macro_export]
macro_rules! dst_buggify_prob {
    ($buggify:expr, $site:expr, $prob:expr) => {
        ($buggify).should_fire_with_prob($site, $prob)
    };
}

/// Record an Antithesis-compatible `ALWAYS` safety assertion in `$probes`.
#[macro_export]
macro_rules! dst_assert_always {
    ($probes:expr, $id:expr, $cond:expr) => {
        ($probes).always($id, $cond, $crate::__serde_json::json!({}))
    };
    ($probes:expr, $id:expr, $cond:expr, $($json:tt)+) => {
        ($probes).always($id, $cond, $crate::__serde_json::json!($($json)+))
    };
}

/// Record an Antithesis-compatible `SOMETIMES` liveness/coverage assertion in `$probes`.
#[macro_export]
macro_rules! dst_assert_sometimes {
    ($probes:expr, $id:expr, $cond:expr) => {
        ($probes).sometimes($id, $cond, $crate::__serde_json::json!({}))
    };
    ($probes:expr, $id:expr, $cond:expr, $($json:tt)+) => {
        ($probes).sometimes($id, $cond, $crate::__serde_json::json!($($json)+))
    };
}

/// Record an Antithesis-compatible `REACHABLE` branch probe in `$probes`.
#[macro_export]
macro_rules! dst_assert_reachable {
    ($probes:expr, $id:expr) => {
        ($probes).reachable($id, $crate::__serde_json::json!({}))
    };
    ($probes:expr, $id:expr, $($json:tt)+) => {
        ($probes).reachable($id, $crate::__serde_json::json!($($json)+))
    };
}

/// Record an Antithesis-compatible `UNREACHABLE` violation probe in `$probes`.
#[macro_export]
macro_rules! dst_assert_unreachable {
    ($probes:expr, $id:expr) => {
        ($probes).unreachable($id, $crate::__serde_json::json!({}))
    };
    ($probes:expr, $id:expr, $($json:tt)+) => {
        ($probes).unreachable($id, $crate::__serde_json::json!($($json)+))
    };
}

#[cfg(test)]
mod tests {
    use crate::buggify::Buggify;
    use crate::probe::ProbeRegistry;

    #[test]
    fn dst_macros_wire_buggify_and_probes_ergonomically() {
        let buggify = Buggify::seeded(2026, 1.0);
        let probes = ProbeRegistry::new();

        let fired = dst_buggify_prob!(&buggify, "ecstore.macro_test", 1.0);
        assert!(fired);
        assert!(!dst_buggify!(&Buggify::disabled(), "ecstore.disabled"));

        dst_assert_always!(&probes, "macro.always_ok", true, {"site": "test"});
        dst_assert_sometimes!(&probes, "macro.sometimes_ok", fired);
        dst_assert_reachable!(&probes, "macro.reached", {"seed": 2026});
        assert!(probes.violations().is_empty());

        dst_assert_unreachable!(&probes, "macro.forbidden");
        assert_eq!(probes.violations().len(), 1);
    }
}
