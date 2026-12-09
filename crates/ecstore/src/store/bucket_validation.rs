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

//! Positive S3 existence checks are shared within one ECStore generation.
//! A namespace mutation invalidates every generation still serving this instance.

use super::ECStore;
use crate::error::{Result, StorageError};
use crate::storage_api_contracts::bucket::{BucketOperations, BucketOptions};
use parking_lot::{Mutex, RwLock};
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

const VALIDATION_TTL: Duration = Duration::from_secs(5);
type ValidationResult = std::result::Result<(), Arc<StorageError>>;

#[derive(Default)]
pub(crate) struct BucketValidationCaches(Mutex<Vec<Weak<BucketValidationCache>>>);

impl BucketValidationCaches {
    fn register(&self) -> Arc<BucketValidationCache> {
        let cache = Arc::new(BucketValidationCache::default());
        let mut generations = self.0.lock();
        generations.retain(|cache| cache.strong_count() != 0);
        generations.push(Arc::downgrade(&cache));
        cache
    }

    /// Fence successful, partially applied, and cancelled namespace mutations
    /// before their caller releases the bucket's existing lifecycle guards.
    pub(crate) fn invalidate_on_exit<'a>(&'a self, bucket: &'a str) -> impl Drop + 'a {
        struct InvalidateOnDrop<'a>(&'a BucketValidationCaches, &'a str);
        impl Drop for InvalidateOnDrop<'_> {
            fn drop(&mut self) {
                self.0.invalidate(self.1);
            }
        }
        InvalidateOnDrop(self, bucket)
    }

    pub(crate) fn invalidate(&self, bucket: &str) {
        // Registration precedes any probe. Only namespace mutations take the
        // instance registry lock followed by an individual cache's entry lock.
        self.0.lock().retain(|generation| {
            if let Some(cache) = generation.upgrade() {
                cache.invalidate(bucket);
                true
            } else {
                false
            }
        });
    }
}

enum Entry {
    Present(Instant),
    Checking {
        reply: watch::Sender<Option<ValidationResult>>,
        invalidated: bool,
    },
}

impl Entry {
    fn is_fresh(&self) -> bool {
        matches!(self, Self::Present(at) if at.elapsed() < VALIDATION_TTL)
    }
}

#[derive(Default)]
pub(crate) struct BucketValidationCache {
    entries: RwLock<HashMap<String, Entry>>,
}

impl BucketValidationCache {
    fn invalidate(&self, bucket: &str) {
        let mut entries = self.entries.write();
        if let Some(Entry::Checking { invalidated, .. }) = entries.get_mut(bucket) {
            // Keep the running probe's slot until it exits. Both sides of
            // invalidation must retry together instead of accepting its reply.
            *invalidated = true;
        } else {
            entries.remove(bucket);
        }
    }

    async fn validate<F: Future<Output = Result<()>>>(&self, bucket: &str, probe: impl Fn() -> F) -> ValidationResult {
        loop {
            if self.entries.read().get(bucket).is_some_and(Entry::is_fresh) {
                return Ok(());
            }

            let listener = {
                let mut entries = self.entries.write();
                match entries.get(bucket) {
                    Some(entry) if entry.is_fresh() => return Ok(()),
                    Some(Entry::Checking { reply, .. }) => Some(reply.subscribe()),
                    _ => {
                        let (reply, _) = watch::channel(None);
                        entries.insert(
                            bucket.to_owned(),
                            Entry::Checking {
                                reply,
                                invalidated: false,
                            },
                        );
                        None
                    }
                }
            };

            if let Some(mut listener) = listener {
                if listener.changed().await.is_ok()
                    && let Some(result) = listener.borrow().clone()
                {
                    return result;
                }
            } else {
                let leader = ValidationLeader {
                    cache: self,
                    bucket,
                    active: true,
                };
                if let Some(result) = leader.complete(probe().await.map_err(Arc::new)) {
                    return result;
                }
            }
        }
    }
}

struct ValidationLeader<'a> {
    cache: &'a BucketValidationCache,
    bucket: &'a str,
    active: bool,
}

impl ValidationLeader<'_> {
    fn complete(mut self, result: ValidationResult) -> Option<ValidationResult> {
        let mut entries = self.cache.entries.write();
        self.active = false;
        let entry = entries.get_mut(self.bucket)?;
        if let Entry::Checking {
            reply,
            invalidated: false,
        } = entry
        {
            reply.send_replace(Some(result.clone()));
            if result.is_ok() {
                *entry = Entry::Present(Instant::now());
            } else {
                entries.remove(self.bucket);
            }
            Some(result)
        } else {
            entries.remove(self.bucket);
            None
        }
    }
}

impl Drop for ValidationLeader<'_> {
    fn drop(&mut self) {
        if self.active {
            // Dropping the only sender wakes joiners even if the leader was
            // cancelled or unwound at its storage await.
            self.cache.entries.write().remove(self.bucket);
        }
    }
}

impl ECStore {
    /// Check bucket existence for an S3 request, sharing one quorum lookup per
    /// bucket in this store generation. Success is cached for five seconds.
    /// Cancelling an in-flight caller lets a remaining caller take over.
    ///
    /// # Errors
    /// Returns the original storage error to callers waiting on the same lookup.
    /// A later request can retry immediately after a failed lookup.
    #[allow(clippy::type_complexity)]
    pub fn validate_bucket_exists<'a>(
        &'a self,
        bucket: &'a str,
    ) -> futures::future::Either<
        std::future::Ready<std::result::Result<(), Arc<StorageError>>>,
        futures::future::BoxFuture<'a, std::result::Result<(), Arc<StorageError>>>,
    > {
        let cache = self
            .bucket_validation
            .get_or_init(|| self.ctx.bucket_validation_caches.register());
        if cache.entries.read().get(bucket).is_some_and(Entry::is_fresh) {
            return futures::future::Either::Left(std::future::ready(Ok(())));
        }
        futures::future::Either::Right(Box::pin(async move {
            cache
                .validate(bucket, || async {
                    self.get_bucket_info(bucket, &BucketOptions::default()).await.map(|_| ())
                })
                .await
        }))
    }
}

#[cfg(test)]
mod tests;
