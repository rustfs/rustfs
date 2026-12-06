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

//! Internal compatibility adapter mapping `paste` 1.x consumers onto maintained `pastey`.
//!
//! Eliminates external git-fork `[patch.crates-io]` overrides for transitive crates
//! (`lance-bitpacking`, `simba`, etc.) that have not yet migrated off `paste` on crates.io.

// RUSTFS_COMPAT_TODO(paste-1-pastey-bridge): Bridge transitive dependencies requiring paste 1.x onto maintained pastey. Remove after every consumer accepts pastey or migrates off paste on crates.io.
#[doc(hidden)]
pub use pastey as __pastey;

/// Token-pasting macro delegated to `pastey::paste!`.
#[macro_export]
macro_rules! paste {
    ($($tt:tt)*) => {
        $crate::__pastey::paste! { $($tt)* }
    };
}

/// Legacy `paste::item!` compatibility alias.
#[macro_export]
macro_rules! item {
    ($($tt:tt)*) => {
        $crate::__pastey::paste! { $($tt)* }
    };
}

/// Legacy `paste::expr!` compatibility alias.
#[macro_export]
macro_rules! expr {
    ($($tt:tt)*) => {
        $crate::__pastey::paste! { $($tt)* }
    };
}

#[cfg(test)]
mod tests {
    #[test]
    fn paste_macros_expand_ident_and_expr() {
        crate::paste! {
            let [<value_ 42>] = 42_u32;
            assert_eq!([<value_ 42>], 42);
        }
    }
}
