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

use std::time::{SystemTime, UNIX_EPOCH};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio_util::sync::CancellationToken;

#[derive(Debug)]
pub(super) enum CaptureError {
    InvalidRequest,
    TimestampFormat,
    Cancelled,
}

pub(super) fn unix_now() -> Result<i64, CaptureError> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| CaptureError::InvalidRequest)?;
    i64::try_from(elapsed.as_secs()).map_err(|_| CaptureError::InvalidRequest)
}

pub(super) fn timestamp(unix: i64) -> Result<String, CaptureError> {
    OffsetDateTime::from_unix_timestamp(unix)
        .map_err(|_| CaptureError::InvalidRequest)?
        .format(&Rfc3339)
        .map_err(|_| CaptureError::TimestampFormat)
}

pub(super) fn check_cancel(cancel: &CancellationToken) -> Result<(), CaptureError> {
    if cancel.is_cancelled() {
        Err(CaptureError::Cancelled)
    } else {
        Ok(())
    }
}

// Collectors agree on invalid Unix seconds but report RFC 3339 format failures differently.
macro_rules! impl_capture_error {
    ($error:ident, timestamp_format: $format_error:ident) => {
        impl From<$crate::diagnostics::capture::CaptureError> for $error {
            fn from(error: $crate::diagnostics::capture::CaptureError) -> Self {
                use $crate::diagnostics::capture::CaptureError;
                match error {
                    CaptureError::InvalidRequest => Self::InvalidRequest,
                    CaptureError::TimestampFormat => Self::$format_error,
                    CaptureError::Cancelled => Self::Cancelled,
                }
            }
        }
    };
}

pub(super) use impl_capture_error;
