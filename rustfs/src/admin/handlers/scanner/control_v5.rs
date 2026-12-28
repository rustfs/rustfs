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

use super::*;
use crate::admin::handlers::{admin_v5::read_json_body, cluster_v5::detail::running};
use rustfs_s3_types::s3_error;

pub(in crate::admin::handlers) struct GetScannerProgressV5Handler;
pub(in crate::admin::handlers) struct GetScannerConfigV5Handler;
pub(in crate::admin::handlers) struct UpdateScannerConfigV5Handler;

fn check_request(req: &AdminRequest, method: Method) -> S3Result<()> {
    if req.method() != method {
        return Err(s3_error!(MethodNotAllowed));
    }
    if req.credentials().is_none() {
        return Err(s3_error!(AccessDenied));
    }
    Ok(())
}

fn read_context(req: &AdminRequest) -> S3Result<std::sync::Arc<AppContext>> {
    if req.uri().query().is_some() || !req.body_is_known_empty() {
        return Err(s3_error!(InvalidArgument));
    }
    app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))
}

#[async_trait::async_trait]
impl Operation for GetScannerProgressV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        check_request(&req, Method::GET)?;
        validate_scanner_status_request(&req).await?;
        let app = read_context(&req)?;
        running(&req, &app, read_scanner_progress(&req)).await
    }
}

#[async_trait::async_trait]
impl Operation for GetScannerConfigV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        check_request(&req, Method::GET)?;
        let can_update = scanner_config_can_update(&req).await?;
        let app = read_context(&req)?;
        running(&req, &app, read_scanner_config(&req, can_update)).await
    }
}

// V5 distinguishes omitted fields from explicit nulls. Keep the original
// deserializer for clients using the older configuration protocol.
fn supplied<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(de: D) -> Result<Option<T>, D::Error> {
    T::deserialize(de).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Update {
    #[serde(default, deserialize_with = "supplied")]
    speed: Option<String>,
    #[serde(default, deserialize_with = "supplied")]
    max_concurrent_set_scans: Option<usize>,
    #[serde(default, deserialize_with = "supplied")]
    max_concurrent_disk_scans: Option<usize>,
    #[serde(default, deserialize_with = "supplied")]
    walkers_per_disk: Option<usize>,
    #[serde(default, deserialize_with = "supplied")]
    disk_io_budget_iops: Option<String>,
    #[serde(default, deserialize_with = "supplied")]
    disk_io_budget_bytes_per_sec: Option<String>,
}

async fn read_update(req: &mut AdminRequest) -> S3Result<Vec<ScannerConfigEntry>> {
    if req.uri().query().is_some() {
        return Err(s3_error!(InvalidRequest));
    }
    let input = read_json_body::<Update>(req).await?;
    if let Some(speed) = &input.speed
        && parse_scanner_speed(speed)? != *speed
    {
        return Err(s3_error!(InvalidRequest));
    }
    for value in [
        input.disk_io_budget_iops.as_deref(),
        input.disk_io_budget_bytes_per_sec.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        if !matches!(value, "auto" | "off") && (value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit())) {
            return Err(s3_error!(InvalidRequest));
        }
    }
    parse_scanner_config_update(ScannerConfigUpdateRequest {
        speed: input.speed,
        max_concurrent_set_scans: input.max_concurrent_set_scans,
        max_concurrent_disk_scans: input.max_concurrent_disk_scans,
        walkers_per_disk: input.walkers_per_disk,
        disk_io_budget_iops: input.disk_io_budget_iops,
        disk_io_budget_bytes_per_sec: input.disk_io_budget_bytes_per_sec,
    })
}

#[async_trait::async_trait]
impl Operation for UpdateScannerConfigV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        check_request(&req, Method::PUT)?;
        validate_scanner_reset_request(&req).await?;
        let entries = read_update(&mut req).await?;
        update_scanner_config(&req, entries).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::handlers::admin_v5::register;
    use crate::admin::operation::test_support::TestRequest;
    use proptest::prelude::*;

    const PROGRESS: &str = "/rustfs/admin/v5/scanner/progress";
    const CONFIG: &str = "/rustfs/admin/v5/scanner/config";

    #[test]
    fn scanner_control_routes_can_be_disabled_independently() {
        let methods = [
            (Method::GET, PROGRESS, "GetScannerProgress"),
            (Method::GET, CONFIG, "GetScannerConfig"),
            (Method::PUT, CONFIG, "UpdateScannerConfig"),
        ];
        for (_, _, disabled) in &methods {
            let mut router = S3Router::new(false);
            register(&mut router).unwrap();
            assert!(!router.contains_route(Method::PATCH, CONFIG));
            assert!(!router.contains_route(Method::PUT, PROGRESS));
            router.disable_v5_methods(&[(*disabled).to_owned()]).unwrap();
            for (verb, path, method) in &methods {
                assert_eq!(router.contains_route(verb.clone(), path), method != disabled, "{method}");
            }
        }
    }

    #[tokio::test]
    async fn scanner_control_requires_credentials_before_inspecting_input() {
        let handlers: [(Method, &str, &dyn Operation); 3] = [
            (Method::GET, PROGRESS, &GetScannerProgressV5Handler),
            (Method::GET, CONFIG, &GetScannerConfigV5Handler),
            (Method::PUT, CONFIG, &UpdateScannerConfigV5Handler),
        ];
        for (method, path, handler) in handlers {
            let req = TestRequest::new(method, format!("{path}?override=true"))
                .body("invalid".to_owned())
                .build();
            let error = handler.call(req, Params::new()).await.unwrap_err();
            assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
        }
    }

    #[test]
    fn scanner_reads_reject_query_and_body() {
        for path in [PROGRESS, CONFIG] {
            for req in [
                TestRequest::new(Method::GET, format!("{path}?view=DETAIL")).build(),
                TestRequest::new(Method::GET, path).body("{}".to_owned()).build(),
            ] {
                assert_eq!(read_context(&req).err().unwrap().code(), &S3ErrorCode::InvalidArgument);
            }
        }
    }

    fn json_request(body: &str) -> AdminRequest {
        TestRequest::new(Method::PUT, CONFIG)
            .header("content-type", "application/json")
            .body(body.to_owned())
            .build()
    }

    #[tokio::test]
    async fn scanner_update_accepts_only_the_six_writable_settings() {
        let mut req = json_request(
            r#"{"speed":"fast","max_concurrent_set_scans":0,"max_concurrent_disk_scans":2,"walkers_per_disk":16,"disk_io_budget_iops":"off","disk_io_budget_bytes_per_sec":"1234"}"#,
        );
        let entries = read_update(&mut req).await.unwrap();
        assert_eq!(entries.len(), 6);
        assert_eq!(entries[0].value, "fast");
        assert_eq!(entries[5].value, "1234");
        for body in [
            "{}",
            r#"{"speed":"fast","delay":1}"#,
            r#"{"speed":"fast","can_update":true}"#,
            r#"{"speed":"fast","speed":"slow"}"#,
            r#"{"speed":"fast","walkers_per_disk":null}"#,
            r#"{"speed":"FAST"}"#,
            r#"{"walkers_per_disk":0}"#,
            r#"{"walkers_per_disk":17}"#,
            r#"{"max_concurrent_set_scans":-1}"#,
            r#"{"max_concurrent_disk_scans":"1"}"#,
            r#"{"disk_io_budget_iops":"disabled"}"#,
            r#"{"disk_io_budget_iops":"18446744073709551616"}"#,
            r#"{"disk_io_budget_bytes_per_sec":4096}"#,
            r#"["slow",1,2,3,"auto","off"]"#,
        ] {
            let error = read_update(&mut json_request(body)).await.unwrap_err();
            assert_eq!(error.code(), &S3ErrorCode::InvalidRequest, "{body}");
        }
    }

    #[tokio::test]
    async fn scanner_update_limits_signed_json_and_rejects_query_overrides() {
        let body = r#"{"speed":"slow"}"#;
        let exact = format!("{body:16384}");
        assert_eq!(read_update(&mut json_request(&exact)).await.unwrap().len(), 1);
        for mut req in [
            json_request(&format!("{exact} ")),
            TestRequest::new(Method::PUT, CONFIG).body(body.to_owned()).build(),
            TestRequest::new(Method::PUT, CONFIG)
                .header("content-type", "text/plain")
                .body(body.to_owned())
                .build(),
            TestRequest::new(Method::PUT, CONFIG)
                .header("content-type", "application/json")
                .header("content-encoding", "gzip")
                .body(body.to_owned())
                .build(),
            TestRequest::new(Method::PUT, format!("{CONFIG}?force=true"))
                .header("content-type", "application/json")
                .body(body.to_owned())
                .build(),
        ] {
            assert_eq!(read_update(&mut req).await.unwrap_err().code(), &S3ErrorCode::InvalidRequest);
        }
    }

    proptest! {
        #[test]
        fn supplied_scanner_fields_cannot_be_null_or_duplicated(
            name in proptest::sample::select(vec![
                "speed", "walkers_per_disk", "disk_io_budget_iops", "disk_io_budget_bytes_per_sec",
                "max_concurrent_disk_scans", "max_concurrent_set_scans",
            ]),
            value in any::<u64>(),
        ) {
            let body = format!(r#"{{"{name}":null}}"#);
            prop_assert!(serde_json::from_str::<Update>(&body).is_err());
            let duplicate = format!(r#"{{"max_concurrent_set_scans":{value},"max_concurrent_set_scans":{value}}}"#);
            prop_assert!(serde_json::from_str::<Update>(&duplicate).is_err());
        }
    }
}
