#!/bin/sh
set -eu

# The ecstore test build peaked near 19 GiB on four cores. Only the
# disposable hosted VM should keep this extra swap until teardown.
if [ "${RUNNER_ENVIRONMENT:-}" != github-hosted ] || [ "${RUNNER_OS:-}" != Linux ]; then
    echo "The io_uring build needs a GitHub-hosted Linux runner" >&2
    exit 1
fi

swap_file=$(sudo mktemp /mnt/rustfs-uring-swap.XXXXXXXX)
sudo fallocate -l 8G "$swap_file"
sudo mkswap "$swap_file"
sudo swapon "$swap_file"
free -h
