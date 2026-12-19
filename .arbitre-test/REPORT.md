# arbitre workflow validation report (rustfs)

Date: 2026-12-19
Base: `origin/main` @ `56d31cc18563f353308f65a1b2316b10569783a9`
Worktree: `worktrees/arbitre-workflow-validation`, branch `test/arbitre-workflow-validation`
Tool: arbitre v3.1.0 (`e96132ce6c8d7f0053b56b652f86d8b5ae3e8ef5`)

## Scope and constraints

This is a read-only evaluation plus an isolated validation kit. **No tracked file was
modified.** All new files live under `.arbitre-test/` in the worktree. `git status --short`
reports only `?? .arbitre-test/`. The repository's `.github/actionlint.yaml` and every
workflow under `.github/workflows/` are untouched. The candidate config is applied with
`arbitre -c .arbitre-test/config/arbitre.yaml`, never placed at `.github/arbitre.yaml`.

## What arbitre is

arbitre (by jdx, formerly jactionlint) is a fork of actionlint that also absorbs zizmor's
security audits. One binary does four things: check, fix, run locally, and update actions.
Profiles: `correctness` (actionlint-equivalent + bug detectors), `default` (+ security and
policy rules worth failing on), `pedantic` (+ opinionated rules). It reads
`.github/actionlint.yaml` when no `arbitre.yaml` exists, but then runs the `default`
profile — so pointing it at the current repo config silently enables many more rules.

## Baseline results

| Run | Result | Notes |
|---|---|---|
| `actionlint` (repo gate) | 0 findings | current workflows pass the required gate |
| `arbitre --profile correctness` | 2 findings | `deprecated-action-input` (cla.yml:90), `shellcheck` SC2016 (schedule-failure-issue/action.yml:110) |
| `arbitre` (default) | 168 findings in 34 of 88 files | 102 are `template-injection` |

The 2 correctness findings are differences from local actionlint 1.7.12: arbitre bundles
newer action metadata (flags `app-id` as deprecated) and its own shellcheck. They are real
and should be fixed by updating the two files, not by weakening the gate.

### Default profile breakdown (168)

| Rule | Count | Meaning |
|---|---:|---|
| template-injection | 102 | untrusted input interpolated directly into `run:` scripts |
| secrets-inherit | 13 | reusable workflows inherit all caller secrets |
| overprovisioned-secrets | 10 | more secrets passed to a job than it uses |
| obfuscation | 10 | computed property index hides which value is read |
| dangerous-triggers | 6 | `pull_request_target` / `issue_comment` with write token or secrets |
| unpinned-images | 5 | container images by tag, not digest |
| adhoc-packages | 3 | install without version pin |
| unused-job-output | 3 | output declared but never consumed |
| concurrency-limits | 3 | no concurrency group |
| excessive-permissions | 3 | token permissions broader than needed |
| pipeline-without-pipefail | 2 | pipeline without `set -o pipefail` |
| cache-poisoning | 2 | cache key derived from PR-controlled data |
| duplicate-triggers | 1 | push + pull_request runs the same commit twice |
| deprecated-action-input | 1 | see above |
| missing-permissions | 1 | no `permissions:` block |
| dependabot-cooldown | 1 | no cooldown on updates |
| github-env | 1 | writes to `$GITHUB_ENV` from untrusted data |
| shellcheck | 1 | see above |

Highest-value signal: the 102 `template-injection` findings. actionlint reports none of
them; they are genuine script-injection risks when a workflow_dispatch input or event
field is interpolated into a shell script. 31 of them have a **safe automatic fix**.

## Validation performed

1. **Candidate config** (`.arbitre-test/config/arbitre.yaml`): `profile: correctness` to
   keep the gate green, high-signal security rules lowered to `warn` so findings are
   visible without blocking, custom self-hosted labels declared (including the Ubicloud
   and macOS-xlarge labels missing from `actionlint.yaml`). Result: 158 findings, all
   `warn` except the 1 pre-existing `shellcheck` `error`. With `--strict-exit` it exits 1.

2. **Fix on a sample copy**: copied `rustfs-fault-tolerance-matrix.yml` into `samples/`,
   ran `arbitre --fix`. It fixed 2 injection findings by moving `${{ inputs.* }}` into
   `env:` and referencing `$INPUTS_*`. The other 5 (with `||` fallbacks) need manual
   fixes. Crucially, `actionlint` on the fixed sample still passes with 0 findings — the
   fix is compatible with the existing required gate.

3. **Baseline adoption**: wrote a baseline (158 entries) with `--baseline-write`, then
   `--baseline` hid all of them (exit 0). Injected a new injection finding into a sample
   file and confirmed `--baseline` surfaces it as new; `--strict-exit` then exits 1.
   This demonstrates the incremental-adoption path: baseline today's debt, block only
   new findings.

4. **CI workflow sample** (`.arbitre-test/samples/arbitre-ci.yaml`): uses the official
   `jdx/arbitre` action pinned to the v3.1.0 commit, `permissions: {}`, a concurrency
   group, a timeout, and `persist-credentials: false`. It passes both arbitre `default`
   and actionlint with 0 findings. A real adoption should set `config-file` to the
   then-real `.github/arbitre.yaml`.

5. **Reproducibility**: `run-validation.sh` reruns the baseline scans, the candidate
   config, and a dynamic baseline check. It downloads the pinned arbitre v3.1.0 binary
   into a temporary directory on demand and removes it on exit, and it writes the
   baseline to a temp file. It never modifies tracked files and prints
   `git status --short` at the end.

## Files committed

Only durable, self-contained artifacts are committed, all under `.arbitre-test/`:

- `REPORT.md` — this report
- `config/arbitre.yaml` — candidate incremental-adoption config
- `samples/arbitre-ci.yaml` — CI integration workflow sample
- `run-validation.sh` — reproducible validation script

Transient analysis artifacts (downloaded binary, third-party docs, JSON snapshots, and
temporary injected-finding samples) are intentionally excluded. `run-validation.sh`
reproduces the findings without them.

## Recommended adoption path (not executed — requires owner decision)

1. Fix the 2 correctness findings (cla.yml, schedule-failure-issue action) so the
   actionlint-equivalent gate is clean under arbitre too.
2. Add a real `.github/arbitre.yaml` based on `config/arbitre.yaml`, and the CI workflow
   based on `samples/arbitre-ci.yaml`, in a dedicated PR.
3. Decide the policy for the 102 template-injection findings: start with a baseline, then
   apply the 31 safe fixes and manually fix the remaining ones; promote the rule from
   `warn` to `error` once the backlog is cleared.
4. Review the 6 `dangerous-triggers` individually: several (notably CLA bot) are
   intentional and should get a documented durable ignore with a reason, others may be
   tighten-able.
5. Do not enable `unpinned-uses` as `error`: this repo pins actions by tag by policy, not
   by commit SHA, so enabling it would flag nearly every workflow.

## Workflow performance analysis

A follow-up request asked to improve CI speed across all workflows. A full inventory of
the 79 workflows was taken (triggers, concurrency, self-hosted placement, cache keys,
matrix, and the shared `./.github/actions/setup` used 60 times across 37 workflows),
cross-checked against arbitre's performance rules and `.github/workflows/README.md`.
The honest finding is that this repository's CI is already deeply optimized: dedicated
docs govern runner billing, cache ownership, and placement, and the setup action already
uses apt retries, pinned protoc/flatc, lld parallel linking with bounded threads, and a
tuned `cache-all-crates: false`. Most surface-level "optimizations" are false positives
or would violate an existing invariant:

- **19 workflows without `concurrency:`**: 17 are `workflow_dispatch`, `schedule`,
  `workflow_call`, or `workflow_run` triggers where a concurrency group adds no value or
  could cancel required work. The remaining two are a disabled workflow and a
  `workflow_run` monitor that must keep running when the self-hosted pool is down.
  Not changed.
- **7 workflows with both `push` and `pull_request`**: 6 already restrict `push` to
  `branches: [main]` and/or `paths`, so a PR commit does not run twice. Not changed.
- **`cache-poisoning` on tag pushes** (2): a security invariant, not a speed win; fixing
  it would disable caches on release legs. Left for an owner decision.
- **`obfuscation` / `unused-job-output`** (13): readability and hygiene, not runtime cost.

The one change with a clear, low-risk benefit was applied:

- **`agent-v1-protocol-regression.yml`**: the `push` trigger had a `paths` filter but no
  `branches` filter, so a commit pushed to any branch with an open PR ran the workflow
  twice (once on `push`, once on `pull_request`). Added `branches: [ main ]`, matching the
  other six dual-trigger workflows. This keeps post-merge validation on `main` and
  removes the duplicate run on PR branches.

No change was made to the shared setup action or cache keys: those are already tuned and
any edit rotates widely shared cache keys (see the cache rule in the workflow README),
which would cause cold builds across many lanes — a performance regression, not a gain.

## Verification status

Implemented and locally verified: tool download, baseline scans, candidate config, fix
on a sample, baseline adoption, CI sample lint, and the `agent-v1-protocol-regression.yml`
trigger change. `actionlint` and `arbitre --profile correctness` were rerun after the
change. Not done: running `arbitre run` (needs sandbox support and action inputs), any
online checks (GitHub API rate-limited in this environment), and measuring actual CI
minutes before/after (requires merged runs on GitHub). The "no change" decisions above
are based on repository rules and static analysis, not on measured run data.
