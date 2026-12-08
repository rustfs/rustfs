// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::time::Duration;

#[test]
fn gc_lock_error_projection_bounds_original_error_text() {
    let error = LockError::Timeout {
        resource: "exact-gc-resource".into(),
        timeout: Duration::from_secs(5),
    };
    let (failure, overflow) = gc_failure(&error);
    assert!(!overflow);
    assert!(matches!(failure.unwrap().kind, VectorMaintenanceGcLockErrorKind::Timeout));
    let error = LockError::Internal {
        message: "x".repeat(MAX_MESSAGE_BYTES * 2),
    };
    let (_, overflow) = gc_failure(&error);
    assert!(overflow);
}
