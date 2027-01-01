# Console Release Gate

Complete Phase 0 before changing RustFS version files or creating a RustFS tag. Follow the [parent skill](../SKILL.md) for authorization. An infrastructure retry uses the accepted frozen inputs without selecting a new Console.

## Select the Console commit

Use the target RustFS release branch or historical source when one exists. Otherwise prepare on main. Read its `.config/console.lock.json` and record the exact Console tag as `CONSOLE_TAG`. For a legacy source without a pin, establish a reviewed compatible tag before preparing a new candidate. Never select a release via `latest`.

- For a maintenance branch or resumed release, retain that branch's pairing unless a reviewed change requires a different Console. Check the selected tag's commit and proceed to asset verification. Do not import a newer pairing from RustFS or Console main.
- For a new mainline release, compare the pinned tag with the exact Console main commit. Review the pending changes for API compatibility with the target RustFS source.

```bash
CONSOLE_REPO=rustfs/console
CONSOLE_HASH=$(gh api "repos/$CONSOLE_REPO/commits/main" --jq .sha)
gh api "repos/$CONSOLE_REPO/compare/$CONSOLE_TAG...$CONSOLE_HASH" \
  --jq '{status, ahead_by, behind_by, commits: [.commits[] | {sha, message: .commit.message}]}'
```

If the commits are identical, verify the existing asset. If main is strictly ahead, reuse or publish a release of the reviewed commit as described below. Stop on divergent or older main history, unresolved compatibility, or an ambiguous release baseline.

## Publish Console when needed

Set `CONSOLE_DIR` to a checkout of `rustfs/console` and fetch main and tags. Check for a tag or a [Release workflow](https://github.com/rustfs/console/blob/main/.github/workflows/release.yml) already associated with the reviewed commit. Reuse a matching release or wait for an existing run.

```bash
git -C "$CONSOLE_DIR" fetch origin main --tags
git -C "$CONSOLE_DIR" tag --points-at "$CONSOLE_HASH" 'v*'
gh run list -R "$CONSOLE_REPO" --workflow release.yml --commit "$CONSOLE_HASH" --limit 5
```

If a release is needed, report the pending changes and choose the next unused `vX.Y.Z` as `CONSOLE_TAG`. Default to a patch for fixes or backward-compatible UI work. Confirm a possible major or minor bump. Only with Console publication authority, push the annotated tag for the reviewed commit and wait for its exact run.

```bash
git -C "$CONSOLE_DIR" tag -a "$CONSOLE_TAG" -m "Release $CONSOLE_TAG" "$CONSOLE_HASH"
git -C "$CONSOLE_DIR" push origin "$CONSOLE_TAG"
gh run list -R "$CONSOLE_REPO" --workflow release.yml --branch "$CONSOLE_TAG" --limit 1
gh run watch -R "$CONSOLE_REPO" "<console-run-id>" --exit-status
```

## Verify the ZIP and prepare the pin

Verify that the tag resolves to the selected commit and the stable release contains one uploaded, nonempty `rustfs-console-<tag>.zip` with a SHA-256 digest. From the RustFS preparation checkout, run the [pin command](../../../../docs/operations/release-pipeline.md#pin-the-bundled-console) and inspect the resulting diff.

```bash
gh api "repos/rustfs/console/commits/$CONSOLE_TAG" --jq .sha
gh release view -R rustfs/console "$CONSOLE_TAG" --json isDraft,isPrerelease,assets,url
python3 scripts/release/candidate.py pin-console --tag "$CONSOLE_TAG"
cat .config/console.lock.json
git diff -- .config/console.lock.json
```

Block Phase 1 on a failed or cancelled release, missing ZIP, mismatched commit or digest, or changed bytes for an existing tag. Never refresh the digest to accept a replacement. Record the tag, commit, asset URL, verified SHA-256, workflow run and release URL. Include any pin change in the reviewed preparation PR for this branch.
