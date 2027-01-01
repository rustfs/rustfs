# Candidate acceptance and release publication

RustFS builds the final product version before publication. A candidate is identified by its Actions run and `<version>-preview.<run_number>`; this identifier is not a Git tag or the executable's displayed version. Failed candidates consume no public version. A public tag is created only after the complete artifact manifest is approved.

## Entry points

| Workflow | Input | Result | Public writes |
|---|---|---|---|
| `release-candidate.yml` | Exact final version and full source SHA | Four Linux archives, native checks, upgrade results, Linux manifest | None |
| `release-complete.yml` | Successful candidate run, accepted Linux manifest SHA-256, backlog acceptance report | Desktop archives for stable releases, DEB/RPM, OCI images, Helm chart, full certification, signed release assets and sealed manifest | None |
| `release-publish.yml` | Successful completion run and approved final manifest SHA-256 | Annotated tag, GitHub Release, R2 files, signed and attested registry images, stable pointers and Helm index | Explicit publication |

The builder workflows (`build.yml`, `package.yml`, `docker.yml`, `helm-package.yml`) are reusable stages. Only `release-publish.yml` writes public release destinations; `release-complete.yml` uses GitHub OIDC only to sign the sealed asset bundles. Development builds retain their artifact names and download channel. The daily schedule selects Linux only. The Sunday 16:17 UTC schedule selects macOS and Windows. Manual dispatch can still select any platform list, and both desktop targets remain mandatory for a stable release. Tag pushes no longer start a second compilation.

## Pin the bundled Console

The RustFS source commit selects the embedded Console through `.config/console.lock.json`. Each branch can retain its own compatible release. For a published release, the file contains `schema` (integer `1`), `tag` (including `v`), `asset` (`rustfs-console-<tag>.zip`) and `sha256` (64 lowercase hexadecimal characters without a prefix). The download URL is derived from the tag and filename in `rustfs/console`.

A development branch may instead pin `{"schema": 2, "commit": "<full Console commit>"}`. Development builds use Node.js 22 and the pinned pnpm version to build that revision once for the target matrix. The build rejects missing V5 entry points or legacy Admin calls in JavaScript. Before freezing a release, replace the development pin using the command below and check that both the Console and CLI releases include the required V5 clients. A source pin cannot be used for a frozen candidate.

To update a branch, review the Console changes and their server API requirements. From the RustFS repository root with authenticated `gh`, select the explicit published tag.

```bash
python3 scripts/release/candidate.py pin-console --tag '<console-tag>'
cat .config/console.lock.json
git diff -- .config/console.lock.json
```

The command verifies the downloaded ZIP against the release digest before writing the pin. Review the tag, asset name and digest in the RustFS PR. Include the change in the version preparation PR when preparing a release. A replacement ZIP for the same tag requires investigation. Never update a digest just to make a build pass.

New candidates read the pin from `source_sha`. Ordinary `build.yml` runs and manual Linux packaging use the commit being built, even if the packaging tools come from main. Each build verifies the downloaded ZIP against the committed digest. A missing or invalid pin, unavailable asset or digest mismatch stops the build without falling back to `latest`. To build a historical revision without a pin, prepare a reviewed commit on its maintenance branch. Keep existing tags intact.

Infrastructure retries reuse the frozen Console identity. A pin change requires a new candidate. The separate GNU and RDMA nightly integration workflows track `latest` independently.

## Freeze and build

Select a reviewed source commit whose Cargo version equals the intended final version. Finish exact-source CI before dispatching the candidate: a successful `push` or `workflow_dispatch` run of `ci.yml` for that commit on `main` or the release branch whose `Quick Checks`, `Test and Lint` and `End-to-End Tests (full merge gate)` all succeeded. A commit that landed through the merge queue has a push run whose validation jobs were skipped as proven; `Quick Checks` and `Test and Lint` must still succeed there, and the evidence recorded is the successful `merge_group` run of that branch's queue whose head commit has the same tree, which must itself have passed all three jobs. `scripts/ci_merge_group_proof.py` defines that match for both the push plan and the candidate. The candidate workflow itself must run from upstream main. Unrelated main commits do not require rebuilding an accepted source.

```bash
gh workflow run release-candidate.yml --ref main \
  -f version='<version>' -f source_sha='<full-source-sha>'
```

The initial job records the source and workflow SHAs, release recipe, dependency lock, exact stable Rust version, Console tag/asset/SHA-256, CLI assets, previous stable release and validation plan. All platforms consume that record; none independently follows `latest`. The source commit must contain the same reviewed release recipe as the dispatcher. Relevant recipe changes require a new candidate; unrelated source changes on main do not invalidate the frozen record.

Linux is built first. Each archived executable must display the final version, expected target, source commit and compiler version, then start natively, serve the Console, and pass an authenticated S3 bucket/object round trip. The upgrade lane runs the existing pinned compatibility matrix plus the stable version frozen at candidate creation. It compiles the harness and runs the accepted executable; it does not rebuild a substitute server. A zero-test invocation fails.

The Linux manifest is partial evidence and cannot authorize publication. Download the exact artifacts for field acceptance. Record the source, manifest digest, run URL and actual tested binary digests in backlog. Required field acceptance includes Scanner/Heal and multi-pool behavior, major features, memory, high-concurrency 503s, performance against the agreed baseline, previous-version data integrity and upgrade recovery. The agreed stability duration is a release-specific requirement, not an implicit workflow default.

## Complete the accepted candidate

After the Linux report passes, dispatch `release-complete.yml` with the exact digest printed by the candidate run. The `release-linux-acceptance` environment is the operator gate. Configure its protection and allowed main branch in repository settings; a typed digest and report identify what is being accepted, while the workflow independently revalidates automated evidence.

```bash
gh workflow run release-complete.yml --ref main \
  -f candidate_run_id='<run-id>' \
  -f linux_manifest_sha256='<accepted-linux-manifest-sha256>' \
  -f acceptance_report='https://github.com/rustfs/backlog/issues/<issue>#issuecomment-<comment>'
```

The frozen public version determines the archive set. Alpha, beta, RC and preview versions ship the four Linux archives and their matching aliases. Stable versions also build macOS and Windows and require their native checks. The internal candidate suffix never selects the platform set. A skipped desktop job only permits sealing for a prerelease after acceptance, packages, images and chart have succeeded.

Packages and images wrap the accepted Linux binaries. DEB/RPM extraction must reproduce the recorded binary digest. Both OCI variants are checked on amd64 and arm64 and scanned before sealing. Vulnerability scans retain the repository's report-only policy; scanner execution errors still fail the stage. Image OS packages are resolved during packaging, then the actual resulting OCI bytes are accepted and preserved; this is not a promise of reproducible package-manager output.

The Helm chart is tested and packaged before sealing, with chart and application versions equal to the final product version. Full certification requires every platform and upgrade case in the frozen plan for the public version. The initial Linux manifest cannot authorize publication, even for a prerelease. The seal includes artifact hashes, raw evidence, source/input identities, acceptance report, checksums, SBOM and provenance. The seal job keylessly signs `SHA256SUMS`, the provenance file and the SBOM file with Cosign using GitHub Actions OIDC, verifies each signature, and seals the resulting `.sigstore.json` bundles with the release. The seal job requests `id-token: write` only for this signing step and writes no release destination; the signatures are recorded in the public Sigstore transparency log, and signing occurs before the manifest is finalized so retries reuse the exact approved bundles. Successful Linux receipts remain valid while desktop results are added because each receipt binds its own exact archive and executable, the frozen plan, candidate identity and trusted producer.

Native smoke checks are not a substitute for Console UI and rc acceptance. Complete the release skill's UI/client checks against these exact artifacts, including desktop checks applicable to the release, before asking for final publication approval.

## Approve and publish

Review the complete run and final `release-manifest.json`. Human approval binds its SHA-256, source and version. A changed manifest requires renewed approval. No source version bump, compilation, package generation or image build occurs during publication.

```bash
gh workflow run release-publish.yml --ref main \
  -f complete_run_id='<successful-completion-run-id>' \
  -f manifest_sha256='<approved-final-manifest-sha256>'
```

The publisher downloads the artifact from the exact successful main workflow run, checks GitHub's artifact digest, recomputes file hashes and reruns complete certification. It creates an annotated tag whose message binds the source and manifest. An existing tag or asset with different bytes is a hard failure; tags are never moved and uploads never clobber assets.

Versioned GitHub assets, R2 objects and Docker Hub/GHCR/Quay manifests are uploaded and read back before the Release becomes public. OCI promotion uses `--preserve-digests`; registry conversion fails rather than silently accepting a new image. R2 creation uses atomic `If-None-Match: *`. The small evidence bundle persists with the public Release after Actions artifacts expire. The publisher verifies the sealed release asset signatures, signs each accepted musl and glibc image index digest in all three registries with Cosign keyless signing, attaches SLSA v1 provenance and CycloneDX SBOM attestations to those digests, and creates matching GitHub artifact attestations for both digests. This dual attestation path makes the same sealed provenance and SBOM predicates verifiable with both `cosign verify-attestation` (registry referrers) and `gh attestation verify` (GitHub attestations API). Every signature and attestation is verified before the draft Release is made public. The annotated tag is created through the GitHub Git API and is not GPG/SSH-signed; the signed assets and image attestations authenticate the sealed bytes.

Publication retries reuse matching signatures and attestations and run full verification again before finalization. Missing signatures, failed verification, or mismatched sealed bytes stop the job while the Release remains a draft.

## Verify a published release

Official releases published with this pipeline are signed by digest and carry SLSA v1 provenance and CycloneDX SBOM attestations. Verification needs Cosign v3 and network access to the Sigstore public-good infrastructure; releases published before this pipeline change do not have these signatures or attestations.

Find the image index digest in the GitHub Release notes or in `image-musl.json` and `image-gnu.json` inside `release-evidence.zip`. The musl (`<version>`) and glibc (`<version>-glibc`) tags use the same digest on Docker Hub, GHCR and Quay; replace `docker.io` with `ghcr.io` or `quay.io` to verify the other registries. Verify the exact digest rather than a mutable tag:

```bash
IMAGE="docker.io/rustfs/rustfs@sha256:<index-digest>"
IMAGE_IDENTITY="https://github.com/rustfs/rustfs/.github/workflows/release-publish.yml@refs/heads/main"
cosign verify --certificate-identity "$IMAGE_IDENTITY" --certificate-oidc-issuer https://token.actions.githubusercontent.com "$IMAGE"
cosign verify-attestation --type slsaprovenance1 --certificate-identity "$IMAGE_IDENTITY" --certificate-oidc-issuer https://token.actions.githubusercontent.com "$IMAGE"
cosign verify-attestation --type cyclonedx --certificate-identity "$IMAGE_IDENTITY" --certificate-oidc-issuer https://token.actions.githubusercontent.com "$IMAGE"
gh attestation verify "oci://$IMAGE" --repo rustfs/rustfs --cert-identity "$IMAGE_IDENTITY"
gh attestation verify "oci://$IMAGE" --repo rustfs/rustfs --cert-identity "$IMAGE_IDENTITY" --predicate-type https://cyclonedx.org/bom
```

Release asset signatures are produced by the sealing workflow, so verify them with the sealing workflow identity. Container download stages verify `SHA256SUMS.sigstore.json` and the signed checksum before extracting the binary, and the CLI download script verifies the CLI release's signed `SHA256SUMS` before extracting `rc`; releases without a bundle fail closed except for the exact artifacts of the pre-signing 1.1.0 and v0.1.40 releases, which are accepted only through digests pinned in the repository. Download `SHA256SUMS.sigstore.json`, `rustfs-<version>.provenance.json.sigstore.json` and `rustfs-<version>.sbom.cdx.json.sigstore.json` next to the signed release assets:

```bash
ASSET_IDENTITY="https://github.com/rustfs/rustfs/.github/workflows/release-complete.yml@refs/heads/main"
cosign verify-blob --bundle SHA256SUMS.sigstore.json --certificate-identity "$ASSET_IDENTITY" --certificate-oidc-issuer https://token.actions.githubusercontent.com SHA256SUMS
cosign verify-blob --bundle rustfs-<version>.provenance.json.sigstore.json --certificate-identity "$ASSET_IDENTITY" --certificate-oidc-issuer https://token.actions.githubusercontent.com rustfs-<version>.provenance.json
cosign verify-blob --bundle rustfs-<version>.sbom.cdx.json.sigstore.json --certificate-identity "$ASSET_IDENTITY" --certificate-oidc-issuer https://token.actions.githubusercontent.com rustfs-<version>.sbom.cdx.json
sha256sum --check SHA256SUMS
```

Publication uses a per-version lock and a shared channel lock, both without cancelling an active run. Stable channels advance only after versioned delivery succeeds. GitHub Latest acts as a monotonic marker during partial channel updates, so an older retry cannot downgrade Docker tags, R2 aliases or installer pointers. Prereleases do not advance stable channels. Helm publishes the already accepted chart after versioned images exist. GitHub's legacy `*-latest.zip` download names remain aliases of the accepted bytes; they become default downloads only when GitHub Latest advances.

Cross-registry publication is not atomic. A channel job can fail after some verified destinations advance. Resume the same run/seal: matching destinations are reused and conflicting ones stop the workflow. Retrying never recompiles. Do not claim complete publication until the channel receipt and all public endpoints are verified.

## Failure and retention

- Infrastructure failure: rerun failed jobs in the same run. Frozen inputs, successful platform/package/image artifacts, completed seals, and matching verified signatures or attestations are reused. Missing or expired artifacts fail closed.
- Product or build-input change before tagging: create a new candidate run and repeat affected acceptance. Do not mutate the old candidate.
- Failure after tagging: resume publication of exactly that seal. A code fix requires a new patch version; never move the tag.
- New main commits: retain evidence for unchanged source, recipe and inputs. Recheck only affected boundaries; do not restart the entire matrix because an unrelated PR merged.
- Artifacts are retained for 30 days while awaiting acceptance. Public-repository Actions artifacts and staging identifiers are not confidential storage. Preserve important failure evidence in task-owned storage and backlog.

## Migration and workflow maintenance

Finish any in-flight legacy tag release, including its downstream Docker/package/Helm jobs, before enabling this cutover on main. Existing tags and Releases retain their identities. Do not feed a legacy public preview binary into the new promotion path: it embeds a different version and was not built from the frozen-input contract.

All workflow responsibilities, triggers and schedule ownership remain registered in `.github/scheduled-validations.json`. The migration does not re-enable workflows disabled in GitHub. PR checks, cache warming, nightly development builds, functional chains, lab tests and monitoring retain their distinct purposes; shared source or cache does not make different feature/platform tests redundant. The watchdog allocates a runner only for relevant unsuccessful scheduled/chained runs, while its registry still determines ownership.

Run `actionlint`, the release contract suite and the workflow registry validator after changes. The Security Audit workflow also exercises actual GitHub artifact transport, DEB/RPM package extraction, both multi-platform OCI builders, local registry promotion and archive scanning. Native packaging jobs run only for relevant changes or a manual audit. Their payloads are explicit transport fixtures, not product release acceptance. See the [release skill](../../.agents/skills/rustfs-release-publish/SKILL.md) for field acceptance, human confirmation and post-release follow-up.
