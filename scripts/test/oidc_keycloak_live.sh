#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
RUSTFS_BINARY="${1:-${ROOT_DIR}/target/debug/rustfs}"
REALM_FIXTURE="${ROOT_DIR}/scripts/test/fixtures/keycloak-rustfs-ci-realm.json"
KEYCLOAK_IMAGE="${KEYCLOAK_IMAGE:-quay.io/keycloak/keycloak@sha256:6a7217a100bd3e5de4063a27a538ef999a3c5a88c4b4ec0ffc0a642aee7b2597}"
WORK_DIR="${RUNNER_TEMP:-/tmp}/rustfs-keycloak-live-${$}"
KEYCLOAK_CONTAINER="rustfs-keycloak-live-${$}"
RUSTFS_PID=""
RUSTFS_PEER_PID=""
DOCKER=(docker)
mkdir -p "${WORK_DIR}"

stop_pid() {
  local pid="$1"
  if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
    kill "${pid}" 2>/dev/null || true
    wait "${pid}" 2>/dev/null || true
  fi
}

cleanup() {
  local status=$?
  stop_pid "${RUSTFS_PID}"
  stop_pid "${RUSTFS_PEER_PID}"
  if [[ "${status}" -ne 0 ]]; then
    "${DOCKER[@]}" logs "${KEYCLOAK_CONTAINER}" >"${WORK_DIR}/keycloak.log" 2>&1 || true
    echo "live-gate logs retained in ${WORK_DIR}" >&2
  fi
  "${DOCKER[@]}" rm -f "${KEYCLOAK_CONTAINER}" >/dev/null 2>&1 || true
  if [[ "${status}" -eq 0 ]]; then
    rm -rf "${WORK_DIR}"
  fi
}
trap cleanup EXIT INT TERM

for command in curl docker python3 aws; do
  command -v "${command}" >/dev/null || {
    echo "missing required command: ${command}" >&2
    exit 1
  }
done
if ! docker info >/dev/null 2>&1; then
  DOCKER=(sudo -n docker)
  "${DOCKER[@]}" info >/dev/null
fi
[[ -x "${RUSTFS_BINARY}" ]] || {
  echo "RustFS binary is not executable: ${RUSTFS_BINARY}" >&2
  exit 1
}
[[ -f "${REALM_FIXTURE}" ]] || {
  echo "Keycloak realm fixture is missing: ${REALM_FIXTURE}" >&2
  exit 1
}

free_port() {
  python3 - <<'PY'
import socket

with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    print(sock.getsockname()[1])
PY
}

KEYCLOAK_PORT="$(free_port)"
KEYCLOAK_MGMT_PORT="$(free_port)"
RUSTFS_PORT="$(free_port)"
RUSTFS_PEER_PORT="$(free_port)"
KEYCLOAK_ORIGIN="http://127.0.0.1:${KEYCLOAK_PORT}"
ISSUER="${KEYCLOAK_ORIGIN}/realms/rustfs-ci"
DISCOVERY_URL="${ISSUER}/.well-known/openid-configuration"
RUSTFS_ORIGIN="http://127.0.0.1:${RUSTFS_PORT}"
RUSTFS_PEER_ORIGIN="http://127.0.0.1:${RUSTFS_PEER_PORT}"
OUTBOUND_ALLOW_ORIGINS="${KEYCLOAK_ORIGIN},${RUSTFS_ORIGIN},${RUSTFS_PEER_ORIGIN}"

if [[ "$(uname -s)" == "Linux" ]]; then
  RUSTFS_BACKCHANNEL_ORIGIN="${RUSTFS_ORIGIN}"
  "${DOCKER[@]}" run --detach --rm \
    --name "${KEYCLOAK_CONTAINER}" \
    --memory 1g \
    --network host \
    --env KC_HTTP_HOST=127.0.0.1 \
    --env "KC_HTTP_PORT=${KEYCLOAK_PORT}" \
    --env KC_HTTP_MANAGEMENT_HOST=127.0.0.1 \
    --env "KC_HTTP_MANAGEMENT_PORT=${KEYCLOAK_MGMT_PORT}" \
    --env KC_BOOTSTRAP_ADMIN_USERNAME=admin \
    --env KC_BOOTSTRAP_ADMIN_PASSWORD=admin \
    --env KC_HEALTH_ENABLED=true \
    --env "KC_HOSTNAME=${KEYCLOAK_ORIGIN}" \
    --volume "${REALM_FIXTURE}:/opt/keycloak/data/import/rustfs-ci-realm.json:ro" \
    "${KEYCLOAK_IMAGE}" start-dev --import-realm >/dev/null
else
  RUSTFS_BACKCHANNEL_ORIGIN="http://host.docker.internal:${RUSTFS_PORT}"
  "${DOCKER[@]}" run --detach --rm \
    --name "${KEYCLOAK_CONTAINER}" \
    --memory 1g \
    --publish "127.0.0.1:${KEYCLOAK_PORT}:8080" \
    --env KC_BOOTSTRAP_ADMIN_USERNAME=admin \
    --env KC_BOOTSTRAP_ADMIN_PASSWORD=admin \
    --env KC_HEALTH_ENABLED=true \
    --env "KC_HOSTNAME=${KEYCLOAK_ORIGIN}" \
    --volume "${REALM_FIXTURE}:/opt/keycloak/data/import/rustfs-ci-realm.json:ro" \
    "${KEYCLOAK_IMAGE}" start-dev --import-realm >/dev/null
fi

for _ in $(seq 1 120); do
  if curl --noproxy '*' -fsS "${DISCOVERY_URL}" >"${WORK_DIR}/discovery.json" 2>/dev/null; then
    break
  fi
  if [[ "$("${DOCKER[@]}" inspect -f '{{.State.Running}}' "${KEYCLOAK_CONTAINER}" 2>/dev/null || true)" != "true" ]]; then
    "${DOCKER[@]}" logs "${KEYCLOAK_CONTAINER}" >&2 || true
    echo "Keycloak exited before discovery became ready" >&2
    exit 1
  fi
  sleep 1
done
curl --noproxy '*' -fsS "${DISCOVERY_URL}" >"${WORK_DIR}/discovery.json"
python3 - "${WORK_DIR}/discovery.json" "${ISSUER}" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as source:
    discovery = json.load(source)
expected_issuer = sys.argv[2]
assert discovery.get("issuer") == expected_issuer, discovery
for field in ("token_endpoint", "jwks_uri", "authorization_endpoint"):
    assert discovery.get(field), discovery
PY

start_rustfs_site() {
  local port="$1"
  local data_dir="$2"
  local log_file="$3"
  mkdir -p "${data_dir}"
  env \
    NO_PROXY=127.0.0.1,localhost \
    RUSTFS_ACCESS_KEY=rustfsadmin \
    RUSTFS_SECRET_KEY=rustfsadmin \
    RUSTFS_CONSOLE_ADDRESS=127.0.0.1:0 \
    RUSTFS_REPLICATION_ALLOW_LOOPBACK_TARGET=true \
    RUSTFS_OUTBOUND_ALLOW_ORIGINS="${OUTBOUND_ALLOW_ORIGINS}" \
    RUSTFS_IDENTITY_OPENID_ENABLE=on \
    RUSTFS_IDENTITY_OPENID_CONFIG_URL="${DISCOVERY_URL}" \
    RUSTFS_IDENTITY_OPENID_ISSUER="${ISSUER}" \
    RUSTFS_IDENTITY_OPENID_CLIENT_ID=rustfs-ci \
    RUSTFS_IDENTITY_OPENID_CLIENT_SECRET=rustfs-ci-secret \
    RUSTFS_IDENTITY_OPENID_SCOPES=openid,profile,email \
    RUSTFS_IDENTITY_OPENID_ROLE_POLICY=consoleAdmin \
    "${RUSTFS_BINARY}" --address "127.0.0.1:${port}" "${data_dir}" \
    >>"${log_file}" 2>&1 &
}

wait_rustfs_ready() {
  local origin="$1"
  local pid="$2"
  local log_file="$3"
  for _ in $(seq 1 90); do
    if curl --noproxy '*' -fsS "${origin}/health/ready" >/dev/null 2>&1; then
      return 0
    fi
    if ! kill -0 "${pid}" 2>/dev/null; then
      cat "${log_file}" >&2
      echo "RustFS (${origin}) exited before becoming ready" >&2
      exit 1
    fi
    sleep 1
  done
  curl --noproxy '*' -fsS "${origin}/health/ready" >/dev/null
}

# Start both processes as children of this shell so stop_pid can wait for shutdown.
start_origin() {
  start_rustfs_site "${RUSTFS_PORT}" "${WORK_DIR}/rustfs-data" "${WORK_DIR}/rustfs.log"
  RUSTFS_PID=$!
  wait_rustfs_ready "${RUSTFS_ORIGIN}" "${RUSTFS_PID}" "${WORK_DIR}/rustfs.log"
}

start_peer() {
  start_rustfs_site "${RUSTFS_PEER_PORT}" "${WORK_DIR}/rustfs-peer-data" "${WORK_DIR}/rustfs-peer.log"
  RUSTFS_PEER_PID=$!
  wait_rustfs_ready "${RUSTFS_PEER_ORIGIN}" "${RUSTFS_PEER_PID}" "${WORK_DIR}/rustfs-peer.log"
}

start_origin
start_peer

# Configure the Keycloak client's exact Console callback URI and back-channel logout endpoint,
# and pair the two RustFS sites in a site-replication group using stdlib SigV4 signing.
python3 - "${KEYCLOAK_ORIGIN}" "${RUSTFS_ORIGIN}" "${RUSTFS_PEER_ORIGIN}" "${RUSTFS_BACKCHANNEL_ORIGIN}" <<'PY'
import datetime
import hashlib
import hmac
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

keycloak_origin, site1_origin, site2_origin, backchannel_origin = sys.argv[1:5]
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def http_json(method, url, headers=None, body=None):
    req = urllib.request.Request(url, data=body, headers=headers or {}, method=method)
    try:
        with opener.open(req, timeout=15) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw.decode("utf-8")) if raw else None)
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"{method} {url} failed with HTTP {exc.code}: {detail}") from exc


def sigv4_admin(method, origin, path, query="", payload=b""):
    parsed = urllib.parse.urlsplit(origin)
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(payload).hexdigest()
    canonical_headers = (
        f"host:{parsed.netloc}\n"
        f"x-amz-content-sha256:{payload_hash}\n"
        f"x-amz-date:{amz_date}\n"
    )
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_request = "\n".join([
        method,
        path,
        query,
        canonical_headers,
        signed_headers,
        payload_hash,
    ])
    scope = f"{date_stamp}/us-east-1/s3/aws4_request"
    string_to_sign = "\n".join([
        "AWS4-HMAC-SHA256",
        amz_date,
        scope,
        hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
    ])
    key = b"AWS4rustfsadmin"
    for part in (date_stamp, "us-east-1", "s3", "aws4_request"):
        key = hmac.new(key, part.encode("utf-8"), hashlib.sha256).digest()
    signature = hmac.new(key, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    headers = {
        "Host": parsed.netloc,
        "x-amz-date": amz_date,
        "x-amz-content-sha256": payload_hash,
        "Authorization": (
            f"AWS4-HMAC-SHA256 Credential=rustfsadmin/{scope}, "
            f"SignedHeaders={signed_headers}, Signature={signature}"
        ),
    }
    if payload:
        headers["Content-Type"] = "application/json"
    url = f"{origin}{path}" + (f"?{query}" if query else "")
    return http_json(method, url, headers=headers, body=payload if payload else None)


token_body = urllib.parse.urlencode({
    "client_id": "admin-cli",
    "grant_type": "password",
    "username": "admin",
    "password": "admin",
}).encode("utf-8")
_, token_data = http_json(
    "POST",
    f"{keycloak_origin}/realms/master/protocol/openid-connect/token",
    headers={"Content-Type": "application/x-www-form-urlencoded"},
    body=token_body,
)
admin_headers = {
    "Authorization": f"Bearer {token_data['access_token']}",
    "Content-Type": "application/json",
}
_, clients = http_json(
    "GET",
    f"{keycloak_origin}/admin/realms/rustfs-ci/clients?clientId=rustfs-ci",
    headers=admin_headers,
)
assert len(clients) == 1, f"expected one rustfs-ci client, got {len(clients)}"
client = clients[0]
client["standardFlowEnabled"] = True
client["redirectUris"] = [f"{site1_origin}/rustfs/admin/v3/oidc/callback/default"]
attrs = client.setdefault("attributes", {})
attrs["backchannel.logout.url"] = f"{backchannel_origin}/rustfs/admin/v3/oidc/backchannel-logout/default"
attrs["backchannel.logout.session.required"] = "true"
attrs["backchannel.logout.revoke.offline.tokens"] = "false"
status, _ = http_json(
    "PUT",
    f"{keycloak_origin}/admin/realms/rustfs-ci/clients/{client['id']}",
    headers=admin_headers,
    body=json.dumps(client).encode("utf-8"),
)
assert status == 204, f"unexpected Keycloak client update status: {status}"

sites_payload = json.dumps([
    {
        "name": "site1",
        "endpoints": site1_origin,
        "accessKey": "rustfsadmin",
        "secretKey": "rustfsadmin",
    },
    {
        "name": "site2",
        "endpoints": site2_origin,
        "accessKey": "rustfsadmin",
        "secretKey": "rustfsadmin",
    },
]).encode("utf-8")
status, add_resp = sigv4_admin(
    "PUT",
    site1_origin,
    "/rustfs/admin/v3/site-replication/add",
    query="replicateILMExpiry=false",
    payload=sites_payload,
)
assert status == 200 and add_resp and add_resp.get("success"), f"site-replication add failed: {status} {add_resp}"

deadline = time.time() + 30
while True:
    ready = True
    for origin in (site1_origin, site2_origin):
        _, info = sigv4_admin("GET", origin, "/rustfs/admin/v3/site-replication/info")
        sites = (info or {}).get("sites") or []
        if not ((info or {}).get("enabled") and len(sites) == 2 and all(s.get("sync") == "enable" for s in sites)):
            ready = False
    if ready:
        break
    if time.time() >= deadline:
        raise AssertionError("timed out waiting for two-site replication to become enabled")
    time.sleep(0.5)
PY

token_for_client() {
  local client_id="$1"
  local client_secret="$2"
  local response_file="${WORK_DIR}/token-${client_id}.json"
  if ! curl --noproxy '*' -sS --fail-with-body "${ISSUER}/protocol/openid-connect/token" \
    --data-urlencode grant_type=password \
    --data-urlencode "client_id=${client_id}" \
    --data-urlencode "client_secret=${client_secret}" \
    --data-urlencode username=alice \
    --data-urlencode password=alice-password \
    --data-urlencode scope=openid \
    >"${response_file}"; then
    cat "${response_file}" >&2
    return 1
  fi
  python3 - "${response_file}" "${ISSUER}" "${client_id}" <<'PY'
import base64
import json
import sys

with open(sys.argv[1], encoding="utf-8") as source:
    token = json.load(source)["id_token"]
payload = token.split(".")[1]
payload += "=" * (-len(payload) % 4)
claims = json.loads(base64.urlsafe_b64decode(payload))
assert claims["iss"] == sys.argv[2], claims
audience = claims["aud"]
if isinstance(audience, str):
    audience = [audience]
assert sys.argv[3] in audience, claims
print(token)
PY
}

GOOD_TOKEN="$(token_for_client rustfs-ci rustfs-ci-secret)"
GOOD_STATUS="$(curl --noproxy '*' -sS \
  -D "${WORK_DIR}/sts-good.headers" \
  -o "${WORK_DIR}/sts-good.xml" \
  -w '%{http_code}' \
  -H 'Content-Type: application/x-www-form-urlencoded' \
  -X POST "${RUSTFS_ORIGIN}/" \
  --data-urlencode Action=AssumeRoleWithWebIdentity \
  --data-urlencode Version=2011-06-15 \
  --data-urlencode DurationSeconds=900 \
  --data-urlencode "WebIdentityToken=${GOOD_TOKEN}")"
[[ "${GOOD_STATUS}" == 200 ]] || {
  cat "${WORK_DIR}/sts-good.xml" >&2
  cat "${WORK_DIR}/rustfs.log" >&2
  echo "expected valid Keycloak token to return HTTP 200, got ${GOOD_STATUS}" >&2
  exit 1
}
grep -Eiq '^content-type: application/xml' "${WORK_DIR}/sts-good.headers"

IFS=$'\t' read -r STS_ACCESS_KEY STS_SECRET_KEY STS_SESSION_TOKEN < <(
  python3 - "${WORK_DIR}/sts-good.xml" <<'PY'
import sys
import xml.etree.ElementTree as ET

root = ET.parse(sys.argv[1]).getroot()
values = {}
for element in root.iter():
    values[element.tag.rsplit("}", 1)[-1]] = element.text or ""
for field in ("AccessKeyId", "SecretAccessKey", "SessionToken", "Expiration", "SubjectFromWebIdentityToken"):
    assert values.get(field), f"missing required STS field: {field}"
print("\t".join(values[field] for field in ("AccessKeyId", "SecretAccessKey", "SessionToken")))
PY
)

s3_list_buckets() {
  local origin="$1"
  local access_key="$2"
  local secret_key="$3"
  local session_token="$4"
  local out_file="$5"
  env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
    AWS_ACCESS_KEY_ID="${access_key}" \
    AWS_SECRET_ACCESS_KEY="${secret_key}" \
    AWS_SESSION_TOKEN="${session_token}" \
    AWS_EC2_METADATA_DISABLED=true \
    aws --endpoint-url "${origin}" --region us-east-1 \
    s3api list-buckets --output json >"${out_file}" 2>"${out_file}.err"
}

assert_session_active() {
  local origin="$1"
  local access_key="$2"
  local secret_key="$3"
  local session_token="$4"
  local label="$5"
  local out_file="${WORK_DIR}/s3-${label}.json"
  for _ in $(seq 1 30); do
    if s3_list_buckets "${origin}" "${access_key}" "${secret_key}" "${session_token}" "${out_file}" \
      && grep -q '"Buckets"' "${out_file}"; then
      return 0
    fi
    sleep 0.5
  done
  cat "${out_file}.err" >&2 || true
  echo "expected session ${label} to remain active on ${origin}" >&2
  exit 1
}

assert_session_revoked() {
  local origin="$1"
  local access_key="$2"
  local secret_key="$3"
  local session_token="$4"
  local expires_at="$5"
  local label="$6"
  local out_file="${WORK_DIR}/s3-revoked-${label}.json"
  for _ in $(seq 1 90); do
    if ! s3_list_buckets "${origin}" "${access_key}" "${secret_key}" "${session_token}" "${out_file}"; then
      # Check after the request because a key that expires in flight can also disappear.
      if (( $(date +%s) >= expires_at )); then
        echo "session ${label} expired before revocation could be verified" >&2
        exit 1
      fi
      if grep -Fq '(InvalidAccessKeyId)' "${out_file}.err"; then
        return 0
      fi
      echo "unexpected ListBuckets failure while verifying revocation of ${label}" >&2
      exit 1
    fi
    sleep 0.5
  done
  echo "expected session ${label} to be revoked on ${origin}" >&2
  exit 1
}

# Sign with the STS session to prove the web-identity credentials are usable across both sites.
# The AWS CLI replaces awscurl here: the functional fleet's system Python is
# PEP 668 managed, so the live gate must not require pip-installed tools. The
# security suite already requires the AWS CLI. Strip proxy env explicitly
# (the runners define it) so this localhost request never leaves the host.
env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
  AWS_ACCESS_KEY_ID="${STS_ACCESS_KEY}" \
  AWS_SECRET_ACCESS_KEY="${STS_SECRET_KEY}" \
  AWS_SESSION_TOKEN="${STS_SESSION_TOKEN}" \
  AWS_EC2_METADATA_DISABLED=true \
  aws --endpoint-url "${RUSTFS_ORIGIN}" --region us-east-1 \
  s3api list-buckets --output json >"${WORK_DIR}/list-buckets.json"
grep -q '"Buckets"' "${WORK_DIR}/list-buckets.json"
assert_session_active "${RUSTFS_PEER_ORIGIN}" "${STS_ACCESS_KEY}" "${STS_SECRET_KEY}" "${STS_SESSION_TOKEN}" "web-identity-peer-initial"

console_auth_code_login() {
  python3 - "${RUSTFS_ORIGIN}" "${KEYCLOAK_ORIGIN}" <<'PY'
import datetime
import html
import html.parser
import json
import sys
import urllib.parse
import urllib.request

site1_origin, keycloak_origin = sys.argv[1:3]


class NoRedirect(urllib.request.HTTPErrorProcessor):
    def http_response(self, request, response):
        return response

    https_response = http_response


class LoginFormParser(html.parser.HTMLParser):
    def __init__(self):
        super().__init__()
        self.in_login_form = False
        self.action = None
        self.inputs = {}

    def handle_starttag(self, tag, attrs):
        attr_map = dict(attrs)
        if tag == "form":
            if attr_map.get("id") == "kc-form-login" or self.action is None:
                self.in_login_form = True
                self.action = attr_map.get("action")
                self.inputs = {}
        elif tag == "input" and self.in_login_form and attr_map.get("name"):
            if attr_map.get("type", "").lower() not in ("submit", "button", "checkbox"):
                self.inputs[attr_map["name"]] = attr_map.get("value", "")

    def handle_endtag(self, tag):
        if tag == "form" and self.in_login_form:
            self.in_login_form = False


opener = urllib.request.build_opener(
    urllib.request.ProxyHandler({}),
    NoRedirect(),
)
# Browsers treat http://127.0.0.1 as a W3C Secure Context, so Keycloak 26 sets
# `Secure` on AUTH_SESSION_ID over loopback HTTP; track cookies per origin host:port.
cookies_by_netloc = {}


def request_with_cookies(method, url, form_data=None):
    netloc = urllib.parse.urlsplit(url).netloc
    headers = {}
    jar = cookies_by_netloc.get(netloc, {})
    if jar:
        headers["Cookie"] = "; ".join(f"{k}={v}" for k, v in jar.items() if v != "")
    body = None
    if form_data is not None:
        body = urllib.parse.urlencode(form_data).encode("utf-8")
        headers["Content-Type"] = "application/x-www-form-urlencoded"
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    resp = opener.open(req, timeout=15)
    for raw_cookie in resp.headers.get_all("Set-Cookie") or []:
        first = raw_cookie.split(";", 1)[0]
        if "=" in first:
            name, value = first.split("=", 1)
            cookies_by_netloc.setdefault(netloc, {})[name.strip()] = value.strip()
    return resp


admin_opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
token_req = urllib.request.Request(
    f"{keycloak_origin}/realms/master/protocol/openid-connect/token",
    data=urllib.parse.urlencode({
        "client_id": "admin-cli",
        "grant_type": "password",
        "username": "admin",
        "password": "admin",
    }).encode("utf-8"),
    headers={"Content-Type": "application/x-www-form-urlencoded"},
    method="POST",
)
with admin_opener.open(token_req, timeout=15) as tr:
    admin_tok = json.loads(tr.read().decode("utf-8"))["access_token"]


def list_alice_session_ids():
    sess_req = urllib.request.Request(
        f"{keycloak_origin}/admin/realms/rustfs-ci/users/00000000-0000-0000-0000-000000000001/sessions",
        headers={"Authorization": f"Bearer {admin_tok}"},
        method="GET",
    )
    with admin_opener.open(sess_req, timeout=15) as sr:
        sessions = json.loads(sr.read().decode("utf-8"))
    return {s["id"] for s in sessions if s.get("id")}


# Keycloak UserSessionRepresentation `start` timestamps have whole-second granularity,
# so back-to-back logins within the same second tie on `start`. Diffing active user
# session IDs before and after the browser flow deterministically identifies the newly
# created Keycloak session regardless of clock granularity or cookie encoding.
before_session_ids = list_alice_session_ids()

resp = request_with_cookies("GET", f"{site1_origin}/rustfs/admin/v3/oidc/authorize/default")
assert resp.status in (302, 303), f"expected redirect from OIDC authorize, got {resp.status}"
auth_url = resp.headers["Location"]
site1_netloc = urllib.parse.urlsplit(site1_origin).netloc
assert cookies_by_netloc.get(site1_netloc, {}).get("rustfs_oidc_state"), "missing rustfs_oidc_state cookie"

login_page = request_with_cookies("GET", auth_url)
assert login_page.status == 200, f"expected Keycloak login page 200, got {login_page.status}"
parser = LoginFormParser()
parser.feed(login_page.read().decode("utf-8"))
assert parser.action, "failed to locate Keycloak login form action"
action_url = html.unescape(parser.action)
if action_url.startswith("/"):
    action_url = f"{keycloak_origin}{action_url}"

form_fields = dict(parser.inputs)
form_fields["username"] = "alice"
form_fields["password"] = "alice-password"
login_resp = request_with_cookies("POST", action_url, form_data=form_fields)
assert login_resp.status in (302, 303), (
    f"expected redirect after Keycloak login, got {login_resp.status}: "
    f"{login_resp.read().decode('utf-8', errors='replace')[:300]}"
)
callback_url = login_resp.headers["Location"]
assert "/rustfs/admin/v3/oidc/callback/default" in callback_url, f"unexpected callback redirect: {callback_url}"

cb_resp = request_with_cookies("GET", callback_url)
assert cb_resp.status in (302, 303), f"expected redirect from RustFS OIDC callback, got {cb_resp.status}"
console_location = cb_resp.headers["Location"]
fragment = urllib.parse.urlsplit(console_location).fragment
params = dict(urllib.parse.parse_qsl(fragment, keep_blank_values=True))
for required in ("accessKey", "secretKey", "sessionToken", "expiration"):
    assert params.get(required), f"missing Console callback fragment field: {required}"

created_session_ids = sorted(list_alice_session_ids() - before_session_ids)
assert len(created_session_ids) == 1, (
    f"expected Console login to create 1 new Keycloak session, got {len(created_session_ids)}"
)
kc_session_id = created_session_ids[0]

expiration = datetime.datetime.fromisoformat(params["expiration"].replace("Z", "+00:00"))
assert expiration.tzinfo is not None, "Console expiration must specify a time zone"
print("\t".join([params["accessKey"], params["secretKey"], params["sessionToken"], kc_session_id, str(int(expiration.timestamp()))]))
PY
}

keycloak_terminate_session() {
  local session_id="$1"
  local allow_peer_failure="${2:-false}"
  python3 - "${KEYCLOAK_ORIGIN}" "${session_id}" "${allow_peer_failure}" <<'PY'
import json
import sys
import urllib.error
import urllib.parse
import urllib.request

keycloak_origin, session_id, allow_peer_failure = sys.argv[1:4]
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
token_req = urllib.request.Request(
    f"{keycloak_origin}/realms/master/protocol/openid-connect/token",
    data=urllib.parse.urlencode({
        "client_id": "admin-cli",
        "grant_type": "password",
        "username": "admin",
        "password": "admin",
    }).encode("utf-8"),
    headers={"Content-Type": "application/x-www-form-urlencoded"},
    method="POST",
)
with opener.open(token_req, timeout=15) as tr:
    admin_tok = json.loads(tr.read().decode("utf-8"))["access_token"]

del_req = urllib.request.Request(
    f"{keycloak_origin}/admin/realms/rustfs-ci/sessions/{urllib.parse.quote(session_id, safe='')}",
    headers={"Authorization": f"Bearer {admin_tok}"},
    method="DELETE",
)
try:
    with opener.open(del_req, timeout=15) as dr:
        assert dr.status in (200, 204), f"unexpected Keycloak session delete status: {dr.status}"
except urllib.error.HTTPError as exc:
    if not (allow_peer_failure == "true" and exc.code >= 500):
        raise
PY
}

# 1. Real authorization-code browser Console logins (two distinct IdP sessions for alice).
IFS=$'\t' read -r CONSOLE1_AK CONSOLE1_SK CONSOLE1_ST CONSOLE1_SID CONSOLE1_EXPIRES_AT < <(console_auth_code_login)
IFS=$'\t' read -r CONSOLE2_AK CONSOLE2_SK CONSOLE2_ST CONSOLE2_SID CONSOLE2_EXPIRES_AT < <(console_auth_code_login)
[[ "${CONSOLE1_SID}" != "${CONSOLE2_SID}" ]] || {
  echo "expected two independent browser logins to establish distinct Keycloak session IDs" >&2
  exit 1
}

assert_session_active "${RUSTFS_ORIGIN}" "${CONSOLE1_AK}" "${CONSOLE1_SK}" "${CONSOLE1_ST}" "console1-site1"
assert_session_active "${RUSTFS_PEER_ORIGIN}" "${CONSOLE1_AK}" "${CONSOLE1_SK}" "${CONSOLE1_ST}" "console1-site2"
assert_session_active "${RUSTFS_ORIGIN}" "${CONSOLE2_AK}" "${CONSOLE2_SK}" "${CONSOLE2_ST}" "console2-site1"
assert_session_active "${RUSTFS_PEER_ORIGIN}" "${CONSOLE2_AK}" "${CONSOLE2_SK}" "${CONSOLE2_ST}" "console2-site2"

# 2. Real Keycloak IdP back-channel logout of Console session #1 revokes it on BOTH sites,
#    while Console session #2 (different sid) and the independent AssumeRoleWithWebIdentity
#    grant both remain valid across both sites.
keycloak_terminate_session "${CONSOLE1_SID}" "false"
assert_session_revoked "${RUSTFS_ORIGIN}" "${CONSOLE1_AK}" "${CONSOLE1_SK}" "${CONSOLE1_ST}" "${CONSOLE1_EXPIRES_AT}" "console1-site1"
assert_session_revoked "${RUSTFS_PEER_ORIGIN}" "${CONSOLE1_AK}" "${CONSOLE1_SK}" "${CONSOLE1_ST}" "${CONSOLE1_EXPIRES_AT}" "console1-site2"
assert_session_active "${RUSTFS_ORIGIN}" "${CONSOLE2_AK}" "${CONSOLE2_SK}" "${CONSOLE2_ST}" "console2-still-active-site1"
assert_session_active "${RUSTFS_PEER_ORIGIN}" "${CONSOLE2_AK}" "${CONSOLE2_SK}" "${CONSOLE2_ST}" "console2-still-active-site2"
assert_session_active "${RUSTFS_ORIGIN}" "${STS_ACCESS_KEY}" "${STS_SECRET_KEY}" "${STS_SESSION_TOKEN}" "web-identity-after-logout1-site1"
assert_session_active "${RUSTFS_PEER_ORIGIN}" "${STS_ACCESS_KEY}" "${STS_SECRET_KEY}" "${STS_SESSION_TOKEN}" "web-identity-after-logout1-site2"

# 3. Peer site temporarily unavailable during real IdP back-channel logout of Console session #2,
#    followed by site recovery, node restart durability, and retry convergence to the peer site.
stop_pid "${RUSTFS_PEER_PID}"
RUSTFS_PEER_PID=""

keycloak_terminate_session "${CONSOLE2_SID}" "true"
assert_session_revoked "${RUSTFS_ORIGIN}" "${CONSOLE2_AK}" "${CONSOLE2_SK}" "${CONSOLE2_ST}" "${CONSOLE2_EXPIRES_AT}" "console2-site1-while-peer-down"

# Restart the origin with the peer still offline. Only the persisted local state is available.
stop_pid "${RUSTFS_PID}"
start_origin
assert_session_revoked "${RUSTFS_ORIGIN}" "${CONSOLE2_AK}" "${CONSOLE2_SK}" "${CONSOLE2_ST}" "${CONSOLE2_EXPIRES_AT}" "console2-site1-after-restart"
assert_session_active "${RUSTFS_ORIGIN}" "${STS_ACCESS_KEY}" "${STS_SECRET_KEY}" "${STS_SESSION_TOKEN}" "web-identity-site1-after-restart"

# Hold the origin down until the peer proves it still accepts the grant. Starting the
# origin again triggers IAM replay immediately instead of waiting for the ten-minute timer.
stop_pid "${RUSTFS_PID}"
RUSTFS_PID=""
start_peer
assert_session_active "${RUSTFS_PEER_ORIGIN}" "${CONSOLE2_AK}" "${CONSOLE2_SK}" "${CONSOLE2_ST}" "console2-site2-before-replay"
start_origin
assert_session_revoked "${RUSTFS_PEER_ORIGIN}" "${CONSOLE2_AK}" "${CONSOLE2_SK}" "${CONSOLE2_ST}" "${CONSOLE2_EXPIRES_AT}" "console2-site2-after-retry-convergence"

# 4. The independent AssumeRoleWithWebIdentity session remains valid on both sites throughout.
assert_session_active "${RUSTFS_ORIGIN}" "${STS_ACCESS_KEY}" "${STS_SECRET_KEY}" "${STS_SESSION_TOKEN}" "web-identity-final-site1"
assert_session_active "${RUSTFS_PEER_ORIGIN}" "${STS_ACCESS_KEY}" "${STS_SECRET_KEY}" "${STS_SESSION_TOKEN}" "web-identity-final-site2"

TAMPERED_TOKEN="$(python3 - "${GOOD_TOKEN}" <<'PY'
import sys

parts = sys.argv[1].split(".")
assert len(parts) == 3 and parts[2]
parts[2] = ("A" if parts[2][0] != "A" else "B") + parts[2][1:]
print(".".join(parts))
PY
)"
TAMPERED_STATUS="$(curl --noproxy '*' -sS \
  -o "${WORK_DIR}/sts-tampered.xml" \
  -w '%{http_code}' \
  -H 'Content-Type: application/x-www-form-urlencoded' \
  -X POST "${RUSTFS_ORIGIN}/" \
  --data-urlencode Action=AssumeRoleWithWebIdentity \
  --data-urlencode Version=2011-06-15 \
  --data-urlencode DurationSeconds=900 \
  --data-urlencode "WebIdentityToken=${TAMPERED_TOKEN}")"
[[ "${TAMPERED_STATUS}" == 403 ]] || {
  echo "expected tampered token to return HTTP 403, got ${TAMPERED_STATUS}" >&2
  exit 1
}
grep -q '<Code>AccessDenied</Code>' "${WORK_DIR}/sts-tampered.xml"

BAD_TOKEN="$(token_for_client wrong-audience wrong-audience-secret)"
BAD_STATUS="$(curl --noproxy '*' -sS \
  -o "${WORK_DIR}/sts-bad.xml" \
  -w '%{http_code}' \
  -H 'Content-Type: application/x-www-form-urlencoded' \
  -X POST "${RUSTFS_ORIGIN}/" \
  --data-urlencode Action=AssumeRoleWithWebIdentity \
  --data-urlencode Version=2011-06-15 \
  --data-urlencode DurationSeconds=900 \
  --data-urlencode "WebIdentityToken=${BAD_TOKEN}")"
[[ "${BAD_STATUS}" == 403 ]] || {
  echo "expected wrong-audience token to return HTTP 403, got ${BAD_STATUS}" >&2
  exit 1
}
grep -q '<Code>AccessDenied</Code>' "${WORK_DIR}/sts-bad.xml"

echo "OIDC Keycloak live gate passed"
