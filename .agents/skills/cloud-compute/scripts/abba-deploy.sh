#!/usr/bin/env bash
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
# External Warp hook for a dedicated disposable multi-host, multi-drive lab.
set -euo pipefail
umask 077
run=${LAB_RUN_ID:?}
nodes=${LAB_NODES:?}
drives=${LAB_DRIVES:?}
# Bash 3.2 can continue after a failed standalone [[ ]] even with errexit.
[[ $run =~ ^cc-[a-f0-9]{12}$ && $nodes =~ ^[1-9][0-9]?$ && $drives =~ ^[1-9][0-9]?$ ]] || exit 1
(( nodes >= 2 && drives >= 2 )) || exit 1
options=(-F "${LAB_SSH_CONFIG:?}" -o BatchMode=yes -o ForwardAgent=no -o StrictHostKeyChecking=yes -o ConnectTimeout=10)
# Match the public fixture defaults. Never inherit a real account's AWS identity.
runner=scripts/run_hotpath_warp_abba.sh
AWS_ACCESS_KEY_ID=$(sed -n 's/^ACCESS_KEY="\([[:alnum:]]*\)"$/\1/p' "$runner")
AWS_SECRET_ACCESS_KEY=$(sed -n 's/^SECRET_KEY="\([[:alnum:]]*\)"$/\1/p' "$runner")
[[ $AWS_ACCESS_KEY_ID =~ ^[a-zA-Z0-9]+$ && $AWS_SECRET_ACCESS_KEY =~ ^[a-zA-Z0-9]+$ ]] || exit 1
unset AWS_SESSION_TOKEN AWS_SECURITY_TOKEN AWS_PROFILE AWS_DEFAULT_PROFILE
export AWS_EC2_METADATA_DISABLED=true AWS_MAX_ATTEMPTS=2 NO_PROXY='*' no_proxy='*'

if [[ ${1:-} == --stage ]]; then
  (( $# == 3 )) || exit 1
  # Check both local inputs before touching any worker. Equal digests share a destination.
  bins=("$2" "$3")
  hashes=()
  for bin in "${bins[@]}"; do
    [[ -f $bin && -x $bin ]] || exit 1
    hash=$(sha256sum "$bin" | cut -d' ' -f1)
    [[ $hash =~ ^[a-f0-9]{64}$ ]] || exit 1
    hashes+=("$hash")
  done
  if [[ ${hashes[0]} == "${hashes[1]}" ]]; then
    bins=("$2")
  fi
  for ((i=1; i<=nodes; i++)); do
    host="node$i"
    timeout 30 ssh "${options[@]}" "$host" bash -s -- "$run" "$drives" <<'STAGE'
set -euo pipefail
(( EUID != 0 )) || exit 1
[[ $(loginctl show-user "$USER" -p Linger --value) == yes ]] || exit 1
systemctl --user show-environment >/dev/null
mkdir -m 700 -- "$HOME/$1"
for ((d=1; d<=$2; d++)); do
  mountpoint -q "/data$d"
  mkdir -m 700 -- "/data$d/$1"
done
STAGE
    printf 'RUSTFS_ACCESS_KEY=%s\nRUSTFS_SECRET_KEY=%s\n' "$AWS_ACCESS_KEY_ID" "$AWS_SECRET_ACCESS_KEY" |
      timeout 30 ssh "${options[@]}" "$host" "umask 077 && cat > $run/test.env"
    for idx in "${!bins[@]}"; do
      timeout 300 scp -p "${options[@]}" "${bins[$idx]}" "$host:$run/${hashes[$idx]}"
    done
  done
  exit 0
fi
(( $# == 0 )) || exit 1
bucket=${HOTPATH_ABBA_BUCKET:?}
digest=${HOTPATH_ABBA_BINARY_SHA256:?}
sync=${HOTPATH_ABBA_DRIVE_SYNC:?}
evidence=${HOTPATH_ABBA_DEPLOY_EVIDENCE_FILE:?}
[[ $digest =~ ^[a-f0-9]{64}$ && $bucket =~ ^rustfs-abba-[a-z0-9-]{1,51}$ ]] || exit 1
[[ $sync == true || $sync == false ]] || exit 1
[[ ! -e $evidence ]] || exit 1
[[ $(sha256sum "${HOTPATH_ABBA_BINARY:?}" | cut -d' ' -f1) == "$digest" ]] || exit 1

# Pre-stage both immutable binaries. Finish stopping the old cluster before starting any new node.
for step in prepare start verify; do
  for ((i=1; i<=nodes; i++)); do
    timeout 100 ssh "${options[@]}" "node$i" \
      bash -s -- "$step" "$run" "$nodes" "$drives" "$bucket" "$digest" "$sync" <<'REMOTE'
set -euo pipefail
step=$1 run=$2 nodes=$3 drives=$4 bucket=$5 digest=$6 sync=$7
dir="$HOME/$run"
unit="rustfs-$run.service"
bin="$dir/$digest"
(( EUID != 0 )) || exit 1
case "$step" in
  prepare)
    [[ -x $bin && -f $dir/test.env && $(sha256sum "$bin" | cut -d' ' -f1) == "$digest" ]] || exit 1
    for ((d=1; d<=drives; d++)); do
      mountpoint -q "/data$d"
      mkdir -- "/data$d/$run/$bucket"
    done
    if systemctl --user is-active --quiet "$unit"; then
      pid=$(systemctl --user show -p MainPID --value "$unit")
      [[ $(readlink "/proc/$pid/exe") == "$dir/"* ]] || exit 1
      systemctl --user stop "$unit"
    fi
    ;;
  start)
    systemd-run --user --collect --quiet --unit="$unit" --property="EnvironmentFile=$dir/test.env" \
      --setenv=RUSTFS_CONSOLE_ENABLE=false --setenv="RUSTFS_DRIVE_SYNC_ENABLE=$sync" \
      "$bin" server "http://node{1...$nodes}:9000/data{1...$drives}/$run/$bucket"
    ;;
  verify)
    curl --noproxy '*' -fsS --retry 12 --retry-delay 2 --retry-connrefused --max-time 4 \
      http://127.0.0.1:9000/health/ready >/dev/null
    pid=$(systemctl --user show -p MainPID --value "$unit")
    [[ $(sha256sum "/proc/$pid/exe" | cut -d' ' -f1) == "$digest" ]] || exit 1
    ;;
esac
REMOTE
  done
done

export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null
s3=(aws --no-cli-pager --region us-east-1 --endpoint-url http://node1:9000 s3api)
"${s3[@]}" create-bucket --bucket "$bucket" >/dev/null
count=$("${s3[@]}" list-objects-v2 --bucket "$bucket" --max-keys 1 --no-paginate --query KeyCount --output text)
[[ $count == 0 ]] || exit 1
set -C
printf 'leg=%s\nphase=%s\nbucket=%s\nbinary_sha256=%s\ndataset_reset=true\n' \
  "${HOTPATH_ABBA_LEG:?}" "${HOTPATH_ABBA_PHASE:?}" "$bucket" "$digest" > "$evidence"
