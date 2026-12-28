use aws_sigv4::{
    http_request::{PayloadChecksumKind, SignableBody, SignableRequest, SigningSettings, sign},
    sign::v4,
};
use std::{
    env,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
const PLAN: [usize; 6] = [16, 32, 64, 96, 64, 16];
const SECS: u64 = 24;
fn target(age: u64) -> usize {
    PLAN.get((age / SECS) as usize).copied().unwrap_or_default()
}
#[tokio::main(worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let name = env::args().nth(1).ok_or("bucket")?;
    if !matches!(name.as_str(), "rpc-ramp-old" | "rpc-ramp-new") {
        return Err("unknown bucket".into());
    }
    let client = reqwest::Client::builder()
        .no_proxy()
        .http1_only()
        .redirect(reqwest::redirect::Policy::none())
        .tls_certs_only([reqwest::Certificate::from_pem(&std::fs::read("tls/public.crt")?)?])
        .timeout(Duration::from_secs(10))
        .build()?;
    let credentials =
        aws_credential_types::Credentials::new(env::var("WARP_ACCESS_KEY")?, env::var("WARP_SECRET_KEY")?, None, None, "lab");
    let data = bytes::Bytes::from(std::fs::read("sample")?);
    if data.len() != 32768 {
        return Err("size".into());
    }
    let mut jobs = tokio::task::JoinSet::new();
    let start = Instant::now();
    println!("start {}", SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos());
    for id in 0..96 {
        let client = client.clone();
        let data = data.clone();
        let bucket = name.clone();
        let identity = credentials.clone().into();
        jobs.spawn(async move {
            let mut results = Vec::new();
            loop {
                let age = start.elapsed().as_secs();
                if target(age) == 0 {
                    break;
                }
                if id >= target(age) {
                    tokio::time::sleep((Duration::from_secs((age / SECS + 1) * SECS)).saturating_sub(start.elapsed())).await;
                    continue;
                }
                let instant = Instant::now();
                let url = format!("https://node1:9000/{bucket}/w{id}-{}", results.len());
                let mut settings = SigningSettings::default();
                settings.payload_checksum_kind = PayloadChecksumKind::XAmzSha256;
                let params = v4::SigningParams::builder()
                    .identity(&identity)
                    .region("us-east-1")
                    .name("s3")
                    .time(SystemTime::now())
                    .settings(settings)
                    .build()
                    .expect("parameters")
                    .into();
                let req =
                    SignableRequest::new("PUT", url.as_str(), std::iter::empty(), SignableBody::Bytes(&data)).expect("request");
                let (headers, _) = sign(req, &params).expect("signing").into_parts();
                let mut b = client.put(&url).body(data.clone());
                for (k, v) in headers.headers() {
                    b = b.header(k, v);
                }
                let code = match b.send().await {
                    Ok(r) => {
                        let status = r.status().as_u16();
                        if r.bytes().await.is_ok() { status } else { 0 }
                    }
                    Err(_) => 0,
                };
                results.push((age, instant.elapsed().as_nanos(), code));
                if results.len() == 1 && code != 200 {
                    break;
                }
            }
            results
        });
    }
    let mut rows = vec![Vec::new(); 144];
    while let Some(job) = jobs.join_next().await {
        for (age, ns, code) in job? {
            rows[age as usize].push((ns, code));
        }
    }
    let mut errors = 0;
    for (sec, r) in rows.iter_mut().enumerate() {
        r.sort_unstable();
        let ok = r.iter().filter(|x| x.1 == 200).count();
        let bad = r.len() - ok;
        errors += bad;
        let p99 = r.get((r.len() * 99).div_ceil(100).saturating_sub(1)).map_or(0, |x| x.0);
        println!(
            "{} {} {} {} {} {}",
            sec,
            target(sec as u64),
            ok,
            bad,
            r.iter().map(|x| x.0).sum::<u128>(),
            p99
        );
    }
    if errors > 0 {
        return Err("PUT errors".into());
    }
    Ok(())
}
#[test]
fn continuous_boundaries() {
    for (i, &n) in PLAN.iter().enumerate() {
        assert_eq!(target(i as u64 * SECS), n);
        assert_eq!(target((i as u64 + 1) * SECS - 1), n);
    }
    assert_eq!(target(144), 0);
}
