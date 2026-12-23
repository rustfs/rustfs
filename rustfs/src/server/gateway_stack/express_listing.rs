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

//! Distinguish service-root listings on SDK endpoint overrides. Host resolution runs
//! inside the gateway future. Scope the hint to that request, including nested calls.
//! The original URI, authority, headers and normal verification pipeline are unchanged.

use rustfs_gateway::{HostClass, HostQuery, HostRefusal, HostResolver, ResolvedHost, TargetKind};
use std::sync::Arc;

tokio::task_local! {
    pub(super) static DIRECTORY_LISTING: bool;
}

pub(super) fn is_directory_listing<B>(request: &http::Request<B>) -> bool {
    request.method() == http::Method::GET
        && request.uri().path() == "/"
        && request.uri().query().is_none_or(|query| {
            query.split('&').all(|field| {
                let name = field.split_once('=').map_or(field, |(k, _)| k);
                matches!(name, "" | "continuation-token" | "max-directory-buckets")
                    || name.starts_with("X-Amz-")
                    || field == "x-id=ListDirectoryBuckets"
            })
        })
        && crate::server::vector::claims_scope_service(request, "s3express")
}

pub(super) struct ListingHosts(pub(super) Arc<dyn HostResolver>);

impl HostResolver for ListingHosts {
    fn resolve(&self, query: &HostQuery<'_>) -> ResolvedHost {
        let host = self.0.resolve(query);
        if host.host_class == HostClass::Standard
            && host.target == TargetKind::Service
            && query.method == http::Method::GET
            && query.path == "/"
            && DIRECTORY_LISTING.try_with(|active| *active).unwrap_or(false)
        {
            ResolvedHost::s3_express_control(TargetKind::Service)
        } else {
            host
        }
    }

    fn refusal(&self, query: &HostQuery<'_>) -> Option<HostRefusal> {
        self.0.refusal(query)
    }

    fn signing_bucket(&self, query: &HostQuery<'_>, resolved: &ResolvedHost) -> Option<String> {
        self.0.signing_bucket(query, resolved)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn express_listing_hint_is_scoped_to_a_service_root() {
        let resolver = ListingHosts(rustfs_gateway_adapter::rustfs_host_resolver(["example.org"]).expect("domains"));
        let classify = |host: &str, path: &str| {
            let req = http::Request::get(path).header("host", host).body(()).expect("request");
            let host = rustfs_gateway_http::effective_host(&req).expect("host");
            resolver.resolve(&HostQuery {
                host: &host,
                method: req.method(),
                path,
            })
        };
        let ordinary = classify("example.org", "/");
        assert_eq!(ordinary.host_class, HostClass::Standard);
        let virtual_bucket = classify("bucket.example.org", "/");
        let path_bucket = classify("example.org", "/bucket");
        DIRECTORY_LISTING
            .scope(true, async {
                assert_eq!(classify("example.org", "/").host_class, HostClass::S3Express);
                assert_eq!(classify("bucket.example.org", "/"), virtual_bucket);
                assert_eq!(classify("example.org", "/bucket"), path_bucket);
                DIRECTORY_LISTING
                    .scope(false, async {
                        assert_eq!(classify("example.org", "/"), ordinary);
                    })
                    .await;
            })
            .await;
        assert_eq!(classify("example.org", "/"), ordinary);
    }
}
