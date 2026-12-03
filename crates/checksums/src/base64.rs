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

use base64_simd::{AsOut, STANDARD};
use std::mem::MaybeUninit;

#[cfg(test)]
pub(crate) fn encode(input: impl AsRef<[u8]>) -> String {
    STANDARD.encode_to_string(input.as_ref())
}

pub(crate) fn with_encoded<R>(input: &[u8], f: impl FnOnce(&str) -> R) -> R {
    let mut stack_buf = [MaybeUninit::<u8>::uninit(); 88];
    if input.len() <= 64 {
        let encoded = STANDARD.encode_as_str(input, stack_buf.as_mut_slice().as_out());
        f(encoded)
    } else {
        let encoded = STANDARD.encode_to_string(input);
        f(&encoded)
    }
}

pub(crate) fn encoded_length(length: usize) -> usize {
    STANDARD.encoded_length(length)
}
