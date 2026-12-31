---
name: rustfs-release-version-bump
description: Prepare an exact RustFS Cargo version and its reviewed Console pin or align installation references after publication. Use for requested version bumps or the release workflow.
---
# Release Version Files

Require an exact target; ask if missing or ambiguous. An explicitly requested public `X.Y.Z-preview.N` is a product prerelease. Distinguish it from the additional `-preview.<run_number>` on an internal candidate ID; never use an internal candidate ID as a product version or public tag. Infer `post-release` only from an explicit request or parent workflow; otherwise use `prepare`. Delivery defaults to local edit/verify; commit, push, PR, and merge follow existing authorization and [Git rules](../../references/pull-requests.md).

| Stage | Files and constraints |
|---|---|
| `prepare` | Set workspace package, internal dependency, and member versions to `<target>` in `Cargo.toml` and `Cargo.lock`. Keep external Cargo dependencies unchanged. Include the verified `.config/console.lock.json` change in this PR when the Console pairing changes. |
| `post-release` | Only `README.md`, `README_ZH.md`, `helm/rustfs/Chart.yaml`, and `rustfs.spec`. Cargo may already target the next release; leave it untouched. The Nix package builds the checkout and inherits its workspace version. Leave `flake.nix` and the independent CLI pin unchanged. |

For `prepare`, use the [Phase 0 evidence](../rustfs-release-publish/references/console-gate.md) when available. A standalone version bump retains the target branch's Console pin unless a change was requested. Verify the selected tag and ZIP with the [pin command](../../../docs/operations/release-pipeline.md#pin-the-bundled-console). A version bump alone does not authorize Console publication.

Before installation edits, verify the exact non-preview Release, downloadable assets/source archive, pullable `rustfs/rustfs:<target>` image manifest, and published Helm chart. Block on missing artifacts. Do not downgrade defaults if a newer deliverable superseded the target. Candidate preparation retains the previous published installation references; follow-up commits never replace validated tags or sealed artifacts.

Packaging policy:

- Docker image tags have no `v` prefix. Derive chart/app versions with `scripts/helm_chart_version.sh <target>`; both equal the final product SemVer, including prerelease suffixes. Helm CI uses the frozen candidate version before sealing, so no early installation chart bump is required. Previously published chart versions remain unchanged.
- RPM `Version` is numeric; `Release` is the prerelease suffix or `1` for stable. Expanded `Source0` and the unpack directory must resolve to the exact target including its suffix. Add the changelog entry using current git identity, date, and target; never copy an example identity/date.
- Changing these mappings requires explicit confirmation.

Verification follows root tiers: `prepare` validates Cargo metadata with the updated lockfile and checks every workspace/internal version with no unrelated lockfile updates. Check the Console pin against the verified tag, ZIP name and SHA-256, and include that evidence in the preparation PR. `post-release` renders Helm with the verified image, runs `scripts/test_helm_chart_version.sh` for chart version edits, and checks README and RPM references. Run `git diff --check`; report unresolved required checks as `BLOCKED` without unrelated fixes.

For authorized commits, keep stages separate: `chore(release): prepare <target>` or `chore(release): align installation references for <target>`. Report target/stage, changed files, verification, material uncertainty, and actual commit/push/PR state.
