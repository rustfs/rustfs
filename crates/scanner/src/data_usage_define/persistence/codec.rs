// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::{StorageError, StorageResult};
use tokio::sync::{OnceCell, mpsc, oneshot};

type Job = Box<dyn FnOnce() + Send>;

// Serializing a large checkpoint must leave both the async scheduler and the
// filesystem blocking pool available to foreground object requests.
static WORKER: OnceCell<mpsc::Sender<Job>> = OnceCell::const_new();

fn start_worker() -> std::io::Result<mpsc::Sender<Job>> {
    let (sender, mut receiver) = mpsc::channel::<Job>(1);
    std::thread::Builder::new().name("scanner-checkpoint".into()).spawn(move || {
        while let Some(job) = receiver.blocking_recv() {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
        }
    })?;
    Ok(sender)
}

pub(super) async fn run<T: Send + 'static>(operation: impl FnOnce() -> StorageResult<T> + Send + 'static) -> StorageResult<T> {
    let sender = WORKER
        .get_or_try_init(|| async { start_worker() })
        .await
        .map_err(StorageError::Io)?;
    let (complete, result) = oneshot::channel();
    sender
        .send(Box::new(move || {
            if !complete.is_closed() {
                let _ = complete.send(operation());
            }
        }))
        .await
        .map_err(|_| StorageError::other("scanner checkpoint worker stopped"))?;
    result
        .await
        .map_err(|_| StorageError::other("scanner checkpoint computation stopped"))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn checkpoint_work_leaves_the_scheduler_and_filesystem_pool_available() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .expect("single-worker runtime");
        runtime.block_on(async {
            let (started, running) = oneshot::channel();
            let (release, parked) = std::sync::mpsc::channel();
            let job = tokio::spawn(run(move || {
                started.send(()).expect("signal parked codec");
                parked
                    .recv_timeout(Duration::from_secs(5))
                    .expect("foreground releases codec");
                Ok(())
            }));
            running.await.expect("codec started");
            tokio::time::timeout(Duration::from_secs(1), tokio::task::spawn_blocking(|| ()))
                .await
                .expect("native blocking pool remains available")
                .expect("native foreground task completes");
            let (entered, cancelled) = std::sync::mpsc::channel();
            let mut waiting = Box::pin(run(move || {
                entered.send(()).expect("record unexpected execution");
                Ok(())
            }));
            assert!(futures::poll!(waiting.as_mut()).is_pending());
            drop(waiting);
            release.send(()).expect("release checkpoint");
            job.await.expect("join codec wait").expect("checkpoint completes");
            run(|| Ok(())).await.expect("drain cancelled sender");
            assert!(matches!(cancelled.try_recv(), Err(std::sync::mpsc::TryRecvError::Disconnected)));
        });
    }
}
