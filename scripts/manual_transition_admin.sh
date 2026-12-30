#!/usr/bin/env bash
#
# Copyright 2026 RustFS Team
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# The local journal uses compact IDs. V5 accepts canonical UUID paths only.
transition_job_uuid() {
  local id
  id="$(printf '%s' "$1" | tr '[:upper:]' '[:lower:]')" || return
  if [[ "$id" =~ ^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$ ]]; then
    id="${id//-/}"
  fi
  if [[ ! "$id" =~ ^[0-9a-f]{32}$ || "$id" == 00000000000000000000000000000000 ]]; then
    echo "Invalid transition job UUID" >&2
    return 1
  fi
  printf '%s-%s-%s-%s-%s' "${id:0:8}" "${id:8:4}" "${id:12:4}" "${id:16:4}" "${id:20:12}"
}

curl_admin() {
  local method="$1" url="$2" response
  shift 2
  local args=(--disable --globoff -sS -X "$method" --write-out '%{http_code}')
  if [[ -n "$ADMIN_TOKEN" ]]; then
    args+=(-H "Authorization: Bearer ${ADMIN_TOKEN}")
  else
    args+=(--aws-sigv4 "${AWS_SIGV4_SCOPE:-aws:amz:us-east-1:s3}" --user "${ACCESS_KEY:-${RUSTFS_ACCESS_KEY:?}}:${SECRET_KEY:-${RUSTFS_SECRET_KEY:?}}")
  fi
  response="$(curl "${args[@]}" "$url" "$@")" || return
  if [[ "${response: -3}" != 2[0-9][0-9] ]]; then
    echo "Transition request failed with HTTP ${response: -3}" >&2
    return 22
  fi
  printf '%s\n' "${response%???}"
}

transition_request_id() {
  local id
  id="$(python3 -c 'import uuid; print(uuid.uuid4())')" || return
  # An ambiguous admission must be reconciled before submitting this row again.
  if ! (set -C; printf '%s\n' "$id" >"$1"); then
    echo "Cannot reserve request ID in $1. Check the previous admission before rerunning." >&2
    return 1
  fi
  printf '%s\n' "$id"
}

transition_job_body() {
  local bucket="$1" prefix="$2" tier="$3" objects="$4" seconds="${5:-0}"
  if (( objects < 1 || objects > 100000 )); then
    echo "Transition job requires between 1 and 100000 objects" >&2
    return 1
  fi
  # A soak window can outlast the maximum scan budget of a single job.
  if (( seconds > 3600 )); then
    echo "Limiting this job to the 3600-second scan budget" >&2
    seconds=3600
  fi
  jq -cn --arg bucket "$bucket" --arg prefix "$prefix" --arg tier "$tier" \
    --argjson objects "$objects" --argjson seconds "$seconds" '
    {bucket:$bucket, prefix:$prefix, mode:"ASYNC", dryRun:false, maxObjects:$objects}
    + (if $tier == "" then {} else {tier:$tier} end)
    + (if $seconds == 0 then {} else {maxDurationSeconds:$seconds} end)'
}

transition_job_id() {
  jq -er '.name | strings | select(test("^transitionJobs/[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}\\z")) | split("/")[1] | select(. != "00000000-0000-0000-0000-000000000000")'
}

transition_job_status() {
  jq -er --arg id "$1" 'select(.job_id == $id) | .status | strings | select(length > 0)'
}
