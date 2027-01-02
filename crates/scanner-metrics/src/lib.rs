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

// Counter slots and exported labels must follow the same declaration order.
macro_rules! counter_dimension {
    ($(#[$attr:meta])* pub enum $name:ident { $($variant:ident => $label:literal,)+ }) => {
        $(#[$attr])*
        pub enum $name {
            $($variant,)+
        }

        impl $name {
            pub const ALL: [Self; [$($label,)+].len()] = [$(Self::$variant,)+];

            pub const fn as_label(self) -> &'static str {
                match self {
                    $(Self::$variant => $label,)+
                }
            }
        }
    };
}

pub mod init_time;
pub mod last_minute;
pub mod metrics;
pub mod scan_observation;
pub mod startup;
pub mod usage_candidate;

pub use init_time::{GLOBAL_INIT_TIME, get_global_init_time, set_global_init_time_now};
