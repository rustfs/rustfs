# Test report delivery

**Use this when:** changing when DST, Jepsen, functional, or performance reports are published to `rustfs/performance`, or configuring nightly report email.

## Publication rule

A formal release is a published GitHub Release whose tag is exactly `x.y.z`, such as `1.0.7` or `1.1.0`. The tag must be bare. A leading `v`, a prerelease, a draft, or a suffix such as `alpha`, `beta`, `rc`, `preview`, or `nightly` is rejected.

`scripts/test_report_delivery.py classify` is the detector. The report workflow binds the downloaded `release-manifest.json` to the approved publication seal: the manifest SHA-256, the annotated tag message, the tag commit, and the manifest `product_commit` must agree. The Debian package SHA-256 comes from that manifest, and the downloaded package must match that digest.

`.github/workflows/release-publish.yml` calls `.github/workflows/release-test-reports.yml` after the version job succeeds for a formal release, and passes the approved source commit and manifest SHA-256. Manual recovery reads those values from the annotated publication tag when they are omitted.

The auto-testing dispatch `client_payload` contains exactly `event_type`, `source_repo`, `version`, `source_sha`, `package_url`, and `package_sha256`. A retry reuses an existing receiver run with the same identity when that run is still active or already succeeded. A failed matching run is dispatched again. HTTP 204 is not the receipt; the workflow records the receiver run URL and outcome.

DST for a formal release checks out the tagged source. It does not install the Debian package. Jepsen consumes the verified Debian package.

## Nightly behavior

Nightly and other non-release runs still execute the tests. Public publication to `rustfs/performance` stays in place until a live mailbox send and a test-only formal dispatch are proven. The same rendered English reports are also emailed:

- production DST reports from `ci.yml` on `main`
- nightly Jepsen reports from `nightly-jepsen.yml`
- the `rustfs/rustfs` performance suite report

The merged auto-testing publisher emails non-release reports, so nightly DST and Jepsen publication from this repository writes `rustfs/performance` directly. Email delivery does not change the test verdict.

## Configuration

Set the recipient list as the GitHub Actions repository variable `TEST_REPORT_EMAIL_RECIPIENTS`. Use a comma-separated list of addresses. Do not hardcode personal addresses in workflow files.

Configure these repository secrets before expecting nightly email:

| Name | Purpose |
| --- | --- |
| `TEST_REPORT_SMTP_HOST` | SMTP server hostname |
| `TEST_REPORT_SMTP_PORT` | Optional. Defaults to `587` with STARTTLS. Use `465` for SMTPS |
| `TEST_REPORT_SMTP_USERNAME` | SMTP username |
| `TEST_REPORT_SMTP_PASSWORD` | SMTP password |
| `TEST_REPORT_EMAIL_FROM` | Envelope sender address |

Formal release publication still uses `PF_TESTING_GH_TOKEN` for `rustfs/performance` and `AUTO_TESTING_DISPATCH_TOKEN` for the auto-testing dispatch. The dispatch token must be able to read auto-testing Actions runs and artifacts so the receiver receipt can be recorded.

## Unchanged paths

Fuzz does not publish a daily report. S3 Chaos has no workflow in this repository. Functional suite uploads from `rustfs/rustfs` to `rustfs/dashboard` are a separate dashboard path.
