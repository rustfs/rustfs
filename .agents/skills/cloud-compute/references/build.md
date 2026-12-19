# Parallel builds

Compare **time to all verified results**, including queueing, staging, cold dependencies and transfer. Prefer an existing verified binary with the same provenance. For one small patch compare a warm local build first. For four versions compare one large Spot host (e.g. 64 vCPU with four 14-job builds) with four smaller hosts. Limit concurrent links by measured peak RAM and scratch. Split into batches when tight.

For parallel jobs with identical inputs, stage each approved source and dependency bundle once per trust boundary. Reuse immutable content by digest, verify it at each destination and keep build outputs isolated. Share a test archive only with matching source, recipe, lockfile, toolchain, target, profile and features. A prebuilt test driver must also match its pinned harness and runtime. A cache hit never counts as an executed test.

## Stage

1. Copy the trusted [bootstrap](../scripts/bootstrap.sh) and [build driver](../scripts/build.sh) separately into a private `$HOME/tools` directory outside the snapshots. On a fresh Ubuntu 24.04 host install system packages **before** staging untrusted code with `sudo -n bash bootstrap.sh --packages`. As the unprivileged build user run `bash bootstrap.sh --toolchain`. On a prepared image use `bash bootstrap.sh --check`. For a trusted disposable worker with sudo, `--install` combines setup. Install the pinned generators from [CI setup](../../../../.github/actions/setup/action.yml) only for tasks that regenerate sources.
2. Honor the target [toolchain](../../../../rust-toolchain.toml) and [minimum Rust version](../../../../Cargo.toml). For comparisons set `RUSTUP_TOOLCHAIN` to the same resolved version on every host before setup and builds. Verify the native target, outbound dependency access, free space and any revision-specific tools. Reuse trusted caches only within one trust boundary.
3. Pin each source SHA, toolchain, target, features and lockfile hash. Use one trust level per host. For a public revision fetch just that SHA into an empty checkout on the builder. Alternatively stream an approved tracked snapshot from the controller. Example for a new directory on an already verified worker:

```bash
set -euo pipefail
git archive --format=tar "$base_sha" | ssh -F "$ssh_config" builder 'mkdir -p src && mkdir src/base && tar -xf - -C src/base'
```

4. Repeat for `candidate` and other unique labels. Check for submodules or LFS inputs first. For local modifications review `git diff --binary HEAD -- <approved paths>` and any required new files. Transfer only authorized inputs, record their hashes and compare the resulting files on the worker. Never sync the entire working directory.

## Build and return

On the worker use absolute, fresh output paths outside the sources. Run one command per bounded batch under the remaining deadline. The last arguments are one or more prepared source directories. Their basenames become output labels.

```bash
bash "$HOME/tools/build.sh" "$HOME/output" "$jobs" "$HOME/src/base" "$HOME/src/candidate"
```

- The driver uses native `cargo build --locked --release -p rustfs --bin rustfs` with independent targets. Any failed job fails the batch. Retrieve successful outputs as each final checksum appears. Preserve failures and rerun only incomplete labels in a new destination.
- Copy only each label’s `rustfs`, `rustfs.sha256`, `toolchain.txt`, `lock.sha256` and private log. Compare the source and lock hashes and recompute the binary digest at the destination. Never trust worker-supplied filenames or execute its binary on the controller. Associate hashes with the exact input manifest. Release the builder after verified handoff.
- Prefer direct private transfer. Use a private object prefix only for sharing, recovery or required distribution. Test architecture, ABI, version and a signed PUT/GET on an isolated target. For non-default features, cross-builds or release packages use the revision’s [GNU workflow](../../../../.github/workflows/nightly-gnu.yml) or [validation packaging](../../../../.github/workflows/rustfs-validation-package.yml) instead of this native development driver.
