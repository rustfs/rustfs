// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use crate::admin::auth::authorize_admin_envelope;
use crate::admin::operation::AdminRequest;
use crate::admin::storage_api::access::spawn_traced;
use bytes::Bytes;
use futures::{Stream, StreamExt};
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::StdError;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{sleep, timeout};
use tokio_stream::wrappers::ReceiverStream;

const RECHECK_INTERVAL: Duration = Duration::from_secs(5);
const RECHECK_TIMEOUT: Duration = Duration::from_secs(2);

/// The handler has authorized the initial subscription. Gate the receiver so
/// that revocation also stops frames queued behind a slow client.
pub(super) fn authorized(
    req: AdminRequest,
    action: AdminAction,
    rx: mpsc::Receiver<Result<Bytes, StdError>>,
) -> impl Stream<Item = Result<Bytes, StdError>> + Send + Sync + 'static {
    let envelope = req.into_envelope();
    let (mut stop, stopped) = oneshot::channel::<()>();
    spawn_traced(async move {
        loop {
            tokio::select! {
                _ = stop.closed() => return,
                _ = sleep(RECHECK_INTERVAL) => {}
            }
            let check = authorize_admin_envelope(&envelope, vec![Action::AdminAction(action)]);
            if !matches!(timeout(RECHECK_TIMEOUT, check).await, Ok(Ok(_))) {
                return;
            }
        }
    });

    // Dropping the sender also closes the stream if the check task exits early.
    ReceiverStream::new(rx).take_until(stopped)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use http::Method;
    use http_body_util::BodyExt;
    use rustfs_s3_types::Body;

    #[tokio::test(start_paused = true)]
    async fn lost_authorization_discards_frames_queued_before_the_next_read() {
        let req = TestRequest::new(Method::GET, "/rustfs/admin/v3/trace").build();
        let (tx, rx) = mpsc::channel(2);
        let mut stream = Body::from_stream(authorized(req, AdminAction::TraceAdminAction, rx));
        tx.send(Ok(Bytes::from_static(b"first"))).await.expect("open");
        let frame = stream.frame().await.expect("frame").expect("data");
        assert_eq!(frame.into_data().expect("bytes"), "first");
        tx.send(Ok(Bytes::from_static(b"queued"))).await.expect("open");

        // The test envelope has no credentials, so the first recheck must fail.
        sleep(RECHECK_INTERVAL + RECHECK_TIMEOUT).await;
        assert!(stream.frame().await.is_none());
        drop(stream);
        assert!(tx.is_closed());
    }
}
