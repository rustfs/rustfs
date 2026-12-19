# ci.yml slow-job benchmark

Measured analysis of which jobs in `.github/workflows/ci.yml` actually cost wall-clock
time, where that time goes at step level, and what can be done about it. This complements
the static review in `REPORT.md` with real run data.

## Data source and method

- **Source**: GitHub Actions REST API — `GET /actions/workflows/ci.yml/runs` and
  `GET /actions/runs/{id}/jobs` on `rustfs/rustfs` (read-only; no run was triggered).
- **Sample**: 13 successful *full* runs of `ci.yml` from 2026-12-19 (run numbers 34647–34680).
  "Quick" runs (10s, where `classify-changes` selects a no-op mode) were excluded.
- **Metric**: job duration = `completed_at - started_at` from the API (pure execution,
  excludes queue/dependency wait). Median / p90 / max are computed across the 13 runs.
- **Normalisation**: matrix-expanded names are collapsed to families, e.g. the 20–30
  `Security Input Gate / Smoke / <target>` jobs are one row.
- **Caveats**: durations include transient runner variance and self-hosted pool contention;
  this is observation, not a controlled A/B benchmark. No change was made to any workflow
  based on speculation — every recommendation below is tied to a measured step.

## Job duration ranking (median across 13 full runs)

| Job | Median | p90 | Max | Samples | Share of critical path |
|---|---|---|---|---|---|
| Security Rejection Mutants | 42.1m | 44.1m | 45.8m | 13 | parallel (fuzz gate) |
| Build Fuzz Harness (2 profiles) | 38.4m | 42.0m | 42.6m | 21 | parallel (fuzz gate) |
| Workspace Lint and Build | 30.9m | 33.0m | 33.5m | 13 | **critical** |
| Workspace tests | 22.2m | 24.0m | 24.9m | 13 | **critical** |
| Build RustFS Debug Binary | 14.4m | 15.7m | 16.9m | 13 | parallel (e2e leg) |
| Workspace Clippy | 10.6m | 11.6m | 11.6m | 13 | parallel |
| Production DST (ecstore) | 10.2m | 11.4m | 11.9m | 13 | parallel |
| Quick Checks | 9.6m | 10.8m | 11.1m | 13 | upstream gate |
| End-to-End Tests | 6.1m | 6.3m | 6.6m | 13 | parallel |
| S3 Lifecycle Behavior Tests | 4.3m | 4.4m | 4.4m | 13 | parallel |
| S3 Implemented Tests | 3.9m | 4.7m | 5.2m | 13 | parallel |
| Security Smoke (matrix, ~20 targets/run) | 2.0m | 2.6m | 4.7m | 266 | parallel |

Representative full run wall-clock: **66.5 min**. The last job to finish is
`Workspace tests` (ends at +66.2m), gated by `Workspace Lint and Build` (ends at +45m),
which is gated by `Quick Checks` (~10m). The fuzz gate's two 40m jobs run in parallel and
finish at +45m — they are *not* on the critical path, so their large absolute numbers
do **not** add to total CI time.

## Step-level attribution (representative run)

**Workspace Lint and Build — 30.9m total**
- `Archive workspace test binaries` — **29.7m**
- `Setup Rust environment` — 1.6m (cache hit)
- `Run documentation tests` — 0.7m

The step named "Archive" is actually `cargo nextest archive`: it compiles the entire
workspace's test binaries with `CARGO_BUILD_JOBS=2`. The workflow comment documents why:
concurrent rustc test builds peak at 13–17.5 GiB RSS and exceed the 28 GiB cgroup limit
of `sm-standard-4` at higher parallelism, wedging the pod. This is a deliberate
correctness-over-speed tradeoff, not an oversight.

**Workspace tests — 22.2m total**
- `Run nextest tests` — 17.8m (the 75m-budgeted workspace suite)
- `Extract and list workspace tests` — 1.6m
- `actions/download-artifact` — 1.4m
- `Run ignored ILM integration tests serially` — 0.5m (`-j1`, intentional)

**Build Fuzz Harness — 38.4m total**
- `Build selected fuzz targets` — 35.6–39.5m (`CARGO_BUILD_JOBS=2`, same memory constraint)

**Security Rejection Mutants — 42.1m total**
- `Verify rejection-branch mutants` — 40.6m (mutant compilation + verification)

**Build RustFS Debug Binary — 14.4m total**
- `Build debug binary` — 7.6m
- `Archive E2E test binaries` — 4.1m
- `Setup Rust environment` — 1.6m

## What the data says

1. **Cache is healthy.** `Setup Rust environment` is a stable ~1.5m across every
   self-hosted job (0.6m on hosted fuzz runners) — no cold-cache penalty is being paid,
   and the `cache-warm.yml` sole-writer design is working. Changing cache keys would
   *introduce* minutes, not remove them.

2. **The wall-clock bottleneck is one serial chain**, not the scariest-looking numbers:
   `Quick Checks (~10m) → Workspace Lint and Build (~31m, mostly single-job-limit compile)
   → Workspace tests (~22m)`. The two 40m fuzz jobs and the 14m debug build finish in
   parallel and are invisible to total time.

3. **The dominant cost — compiling test binaries at `CARGO_BUILD_JOBS=2` — is intentional**
   and cannot be raised without risking OOM on the 28 GiB self-hosted pod. The design
   already avoids recompiling by building once and shipping an archive to consumers.

4. **The fuzz jobs' 40m is off the critical path.** Optimising them would not shorten
   CI wall-clock; it would only reduce self-hosted compute minutes (a cost, not a latency,
   concern).

## Recommendations (ordered by evidence strength)

These are **not applied** — they need an owner decision and, for the runner-size ones, a
budget/cost tradeoff. None violates the Core Storage Constitution or the cache-ownership
rule.

1. **Leave the compile parallelism at 2.** Raising `CARGO_BUILD_JOBS` on `sm-standard-4`
   is the single most tempting and most dangerous change: the workflow already documents
   OOM at >2 jobs. No measured win justifies it.

2. **If wall-clock must drop, attack `Quick Checks` (9.6m) — it is upstream of everything.**
   It is a single "Run shared quick checks" step. Profile which sub-check dominates and
   consider splitting the slow sub-check into a parallel job so the archive build can
   start sooner. This is the only change that shifts the entire chain left. Requires
   reading `scripts/ci_gate.py`/`quick-checks` internals first.

3. **If self-hosted *cost* (not latency) is the goal, target the fuzz gate.** The two
   ~40m `sm-standard-4` jobs are the largest CPU-minute consumers. Because they are
   already off the critical path, moving them to a cheaper/larger-parallelism runner
   (or caching their compiled harness artifacts like the test archive is cached) reduces
   spend without touching latency. Cache-key changes here must be isolated to the fuzz
   lane to avoid rotating `ci-dev`.

4. **Do not add `concurrency` to the slow jobs** to "save time" — the run already cancels
   superseded PR runs (`cancel-closed-pr-runs`), and these are `needs`-gated; an extra
   group risks cancelling a required merge-gate run.

5. **Track this benchmark over time.** Re-run the API aggregation weekly; a rising
   median on `Run nextest tests` or `Build selected fuzz targets` is an early signal of
   test-suite or dependency regression, which is more actionable than any one-off tweak.

## Reproducing

The analysis is read-only and can be reproduced with `gh` + `python3`:

```bash
gh api "repos/rustfs/rustfs/actions/workflows/ci.yml/runs?per_page=20&status=success" > runs.json
# for each run id: gh api "repos/rustfs/rustfs/actions/runs/$ID/jobs?per_page=100" > jobs-$ID.json
# aggregate (completed_at - started_at) per job name, median across full runs
```

Raw JSON snapshots were kept in a temporary directory outside the repo and are not committed.

## Follow-up: what was actually applied

After this benchmark, an owner-approved follow-up applied arbitre-driven fixes and
re-examined the performance question with direct evidence:

- **31 template-injection findings fixed** across 9 test workflows: untrusted
  `${{ inputs.* }}` values that were interpolated directly into shell scripts are now
  passed through step-level `env` variables. This is a security/correctness win, not a
  wall-clock win. `actionlint` still passes and `arbitre correctness` is unchanged.
  Total default-profile findings dropped from 167 to 135.
- **SC2016 false positive fixed** in `schedule-failure-issue/action.yml`: the jq
  `\(.name)` interpolation must stay in single quotes; a documented
  `# shellcheck disable=SC2016` annotation replaced the false error. Correctness
  findings went from 2 to 1 (the remaining `cla.yml` `app-id` is an owner decision).
- **Performance: no workflow change applied, deliberately.** Three direct checks
  confirmed there is no safe, evidence-backed speed edit left:
  1. The GitHub API exposes the composite `quick-checks` action as a single 9.4m step,
     so internal step-level timing is unavailable — any "optimisation" would be a guess.
  2. Locally timing the heaviest check scripts (`check_test_wiring`, `check_test_seams`,
     `check_embedded_secrets`, `check_layer_dependencies`) gave 5–13s each; their sum
     cannot explain 9.4m, so the cost is tool installation and the external gateway
     repo checkout, both already using the runner's tool cache / required by the gate.
  3. `ci.yml` already has workflow-level `concurrency` with `cancel-in-progress` on PRs
     plus a `cancel-closed-pr-runs` job, so duplicate runs are already cancelled.

  Changing compile parallelism (`CARGO_BUILD_JOBS=2`) would risk OOM on the 28 GiB
  self-hosted pod; rotating cache keys would cause cold builds across many lanes.
  Both are regressions, not gains. The recommendation stands: only a post-merge A/B
  run can quantify a latency change, and the first place to look is the tool-install
  phase of `quick-checks`, not the check scripts themselves.
