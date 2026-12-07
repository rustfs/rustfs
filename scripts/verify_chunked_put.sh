#!/usr/bin/env bash
# Exercise ordinary HTTP/1.1 chunking against a disposable S3 test endpoint.
set -euo pipefail
endpoint=${1:?usage: verify_chunked_put.sh http://localhost:9000}
: "${AWS_ACCESS_KEY_ID:?}" "${AWS_SECRET_ACCESS_KEY:?}"
region=${AWS_REGION:-us-east-1}
bucket="chunked-put-$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
url="${endpoint%/}/$bucket"
tmp=$(mktemp -d)
created=false
signed() {
  curl --silent --show-error --http1.1 --aws-sigv4 "aws:amz:$region:s3" \
    --user "$AWS_ACCESS_KEY_ID:$AWS_SECRET_ACCESS_KEY" "$@"
}
cleanup() {
  if [[ $created == true ]]; then
    signed -X DELETE "$url/control" >/dev/null || true
    signed -X DELETE "$url/object" >/dev/null || true
    signed -X DELETE "$url" >/dev/null || true
  fi
  rm -rf "$tmp"
}
trap cleanup EXIT
signed --fail -X PUT "$url"
created=true
printf 'original object' > "$tmp/original"
printf 'replacement with an unknown length' > "$tmp/replacement"
signed --fail --upload-file "$tmp/original" "$url/object"
signed --fail "$url/object" > "$tmp/result"
cmp "$tmp/original" "$tmp/result"
hash=$(openssl dgst -sha256 -r "$tmp/replacement" | awk '{print $1}')
signed --fail --upload-file "$tmp/replacement" -H "x-amz-content-sha256: $hash" "$url/control"
signed --fail "$url/control" > "$tmp/result"
cmp "$tmp/replacement" "$tmp/result"
status=$(signed --upload-file - -H 'Transfer-Encoding: chunked' -H 'Content-Length:' \
  -H "x-amz-content-sha256: $hash" -o "$tmp/response" -w '%{http_code}' \
  "$url/object" < "$tmp/replacement")
signed --fail "$url/object" > "$tmp/result"
if [[ $status != 200 ]]; then
  cmp "$tmp/original" "$tmp/result"
  printf 'Chunked PUT returned HTTP %s; original object preserved.\n' "$status" >&2
  cat "$tmp/response" >&2
  exit 1
fi
cmp "$tmp/replacement" "$tmp/result"
