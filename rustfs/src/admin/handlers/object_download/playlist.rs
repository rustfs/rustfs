// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Rewrite HLS references before returning a playlist. The browser only sees
//! scoped management media references. Resolution never opens a URL.
use super::{Body, MEDIA, PageScope, S3Result, Uuid, denied, invalid};
use serde::{Deserialize, Serialize};

const PLAYLIST_LIMIT: usize = 1024 * 1024;
const OUTPUT_LIMIT: usize = 8 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Resource {
    pub(super) object: String,
}

pub(super) fn manifest(key: &str, content_type: Option<&str>) -> bool {
    key.rsplit_once('.')
        .is_some_and(|(_, suffix)| suffix.eq_ignore_ascii_case("m3u8"))
        || content_type.and_then(|value| value.split(';').next()).is_some_and(|t| {
            t.eq_ignore_ascii_case("application/vnd.apple.mpegurl") || t.eq_ignore_ascii_case("application/x-mpegurl")
        })
}

fn relative(parent: &str, reference: &str) -> S3Result<String> {
    if reference.starts_with('/')
        || reference.contains([':', '?', '#', '\\', '%', '"', '{', '}'])
        || reference.chars().any(char::is_control)
        || reference.split('/').any(|part| matches!(part, "" | "." | ".."))
    {
        return Err(denied());
    }
    let key = if let Some((base, _)) = parent.rsplit_once('/') {
        format!("{base}/{reference}")
    } else {
        reference.to_owned()
    };
    if key.len() > 1024 || key == parent {
        return Err(denied());
    }
    Ok(key)
}

fn rewrite_line(line: &str, mut replace: impl FnMut(&str) -> S3Result<String>) -> S3Result<String> {
    if line.is_empty() {
        return Ok(String::new());
    }
    if !line.starts_with('#') {
        return replace(line);
    }
    if !line.starts_with("#EXT") {
        return Ok(String::new());
    }
    if line.contains("://") && !line.contains("URI=") {
        return Err(denied());
    }
    if line.contains("URI") {
        let (head, rest) = line.split_once("URI=\"").ok_or_else(denied)?;
        let (value, tail) = rest.split_once('"').ok_or_else(denied)?;
        if !head.ends_with([',', ':'])
            || head.contains("URI")
            || tail.contains("URI")
            || tail.contains("://")
            || head.contains("://")
        {
            return Err(denied());
        }
        return Ok(format!("{head}URI=\"{}\"{tail}", replace(value)?));
    }
    Ok(line.into())
}

pub(super) async fn rewrite(mut body: Body, scope: &PageScope, id: Uuid, parent: &str) -> S3Result<String> {
    let bytes = body.store_all_limited(PLAYLIST_LIMIT).await.map_err(|_| invalid())?;
    let text = std::str::from_utf8(&bytes).map_err(|_| invalid())?;
    let mut lines = text.lines();
    if lines.next() != Some("#EXTM3U") {
        return Err(invalid());
    }
    let mut out = String::from("#EXTM3U\n");
    for line in lines {
        let rewritten = rewrite_line(line.trim(), |reference| {
            let resource = scope.encode(&Resource {
                object: relative(parent, reference)?,
            })?;
            Ok(format!("{MEDIA}{id}?resource={resource}"))
        })?;
        if out.len() + rewritten.len() + 1 > OUTPUT_LIMIT {
            return Err(invalid());
        }
        out.push_str(&rewritten);
        out.push('\n');
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn playlists_do_not_forward_external_or_ambiguous_uris() {
        let resolve = |url: &str| relative("video/live.m3u8", url);
        assert_eq!(resolve("segments/1.ts").unwrap(), "video/segments/1.ts");
        assert_eq!(
            rewrite_line("#EXT-X-KEY:METHOD=AES-128,URI=\"key.bin\"", resolve).unwrap(),
            "#EXT-X-KEY:METHOD=AES-128,URI=\"video/key.bin\""
        );
        for line in [
            "//other/b",
            "https://host/file",
            "/bucket/key",
            "../key",
            "a/%2f/b",
            "?resource=x",
            "data:text/plain,abc",
            "#EXT-X-KEY:URI=\"https://host/key\"",
            "#EXT-X-MAP:URI=\"x\",URI=\"y\"",
        ] {
            assert!(rewrite_line(line, resolve).is_err(), "{line}");
        }
    }
    proptest::proptest! {
        #[test]
        fn resource_is_always_below_the_same_object_directory(reference in ".{0,1100}"){
            if let Ok(value)=relative("a/b/index.m3u8",&reference){
                proptest::prop_assert!(value.starts_with("a/b/") && value.len()<=1024);
                proptest::prop_assert!(!value.contains([':', '?','#','\\','%']));
                proptest::prop_assert!(value.split('/').all(|p|!matches!(p,""|"."|"..")));
            }
        }
    }
}
