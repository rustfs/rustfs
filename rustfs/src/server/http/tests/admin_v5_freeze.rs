// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;

fn request(method: Method, uri: &str) -> HttpRequest<Empty<Bytes>> {
    HttpRequest::builder()
        .method(method)
        .uri(uri)
        .header(http::header::HOST, "localhost")
        .header(http::header::CONTENT_LENGTH, "0")
        .body(Empty::new())
        .expect("request")
}

#[test]
fn node_freeze_preserves_admitted_requests_reads_and_the_management_recovery_path() {
    crate::app::gating_test_env::run_large_stack_test("node-freeze-admission", || async {
        let (_directory, store, slot) = isolated_admin_peer().await;
        let app = slot.installed_app_context().expect("installed");
        let peer = ServerContextSlot::new();
        assert!(peer.install(Arc::new(AppContext::new(store.clone(), app.iam(), app.kms()))));
        let inner =
            tower::service_fn(|_: HttpRequest<Empty<Bytes>>| async { Ok::<_, EdgeError>(Response::new(EdgeBody::default())) });
        let mut service = TopologyCutoverWriteFenceService::new(inner.clone(), slot.clone());
        let independent = TopologyCutoverWriteFenceService::new(inner, peer);
        let pending = service.call(request(Method::PUT, "/bucket/key"));
        assert!(!app.s3_writes_frozen());
        assert!(app.set_s3_writes_frozen(0, true));
        assert!(app.with_swapped_store(store).s3_writes_frozen());
        assert_eq!(pending.await.expect("already admitted").status(), StatusCode::OK);
        assert_eq!(
            independent
                .oneshot(request(Method::PUT, "/bucket/key"))
                .await
                .expect("peer")
                .status(),
            StatusCode::OK
        );
        for (method, uri) in [
            (Method::GET, "/bucket/key"),
            (Method::HEAD, "/bucket/key"),
            (Method::GET, "/health/ready"),
            (Method::POST, "/rustfs/admin/v5/nodes/local:unfreeze"),
            (Method::POST, "/rustfs/admin/v3/service?action=unfreeze"),
        ] {
            assert_eq!(service.call(request(method, uri)).await.expect("control").status(), StatusCode::OK);
        }
        for (method, uri) in [
            (Method::PUT, "/bucket/key"),
            (Method::DELETE, "/bucket/key"),
            (Method::PUT, "/bucket?replication-reset"),
        ] {
            let mut next = request(method, uri);
            *next.version_mut() = http::Version::HTTP_2;
            let response = service.call(next).await.expect("write refused");
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert!(response.headers().get(http::header::CONNECTION).is_none());
        }
        assert!(!app.set_s3_writes_frozen(0, false));
        assert!(app.set_s3_writes_frozen(1, false));
        assert!(app.set_s3_writes_frozen(2, true));
        assert!(!app.set_s3_writes_frozen(1, false));
        assert!(app.s3_writes_frozen());
        assert!(app.set_s3_writes_frozen(3, false));
        assert_eq!(
            service
                .call(request(Method::PUT, "/bucket/key"))
                .await
                .expect("resumed")
                .status(),
            StatusCode::OK
        );
    });
}

#[test]
fn node_freeze_classifies_s3_posts_with_the_serving_gateway() {
    crate::app::gating_test_env::run_large_stack_test("node-freeze-post", || async {
        let (_directory, _store, slot) = isolated_admin_peer().await;
        let app = slot.installed_app_context().expect("installed");
        let edge = GatewayEdgeService(GatewayStack::assemble(assembly(slot.clone())).expect("gateway"));
        let mut service = TopologyCutoverWriteFenceService::new(edge, slot);
        let sample = "/bucket/key?select&select-type=2";
        let ordinary = service
            .call(request(Method::POST, sample))
            .await
            .expect("ordinary select")
            .status();
        assert_ne!(ordinary, StatusCode::SERVICE_UNAVAILABLE);
        assert!(app.set_s3_writes_frozen(0, true));
        let read = service.call(request(Method::POST, sample)).await.expect("read-only select");
        assert_eq!(
            read.status(),
            ordinary,
            "a frozen node leaves the Select decoder and authorization in charge"
        );
        for path in [
            "/bucket?delete",
            "/bucket/key?uploads",
            "/bucket/key?uploadId=upload",
            "/bucket/key?restore",
            "/bucket",
        ] {
            let response = service.call(request(Method::POST, path)).await.expect("frozen write");
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE, "{path}");
            assert_eq!(response.headers()[http::header::CONNECTION], "close");
            assert_eq!(response.headers()[http::header::RETRY_AFTER], "1");
        }
        assert!(app.set_s3_writes_frozen(1, false));
        let resumed = service
            .call(request(Method::POST, "/bucket/key?uploads"))
            .await
            .expect("resumed");
        assert_ne!(resumed.status(), StatusCode::SERVICE_UNAVAILABLE);
    });
}
