# Test report delivery

**Use this when:** changing when DST, Jepsen, functional, or performance reports are published to `rustfs/performance`, or configuring nightly report email.

## Publication rule

A formal release is a published GitHub Release whose tag is exactly `x.y.z`, such as `1.0.7` or `1.1.0`. The tag must be bare. A leading `v`, a prerelease, a draft, or a suffix such as `alpha`, `beta`, `rc`, `preview`, or `nightly` is rejected. The same bare tag is used for the Git ref and the release download URL.

`scripts/test_report_delivery.py classify` is the detector. The package SHA-256 comes from the release `release-manifest.json`, and the downloaded Debian package must match that digest.

`.github/workflows/release-publish.yml` calls `.github/workflows/release-test-reports.yml` after the version job succeeds for a formal release. That call is required because `release-publish.yml` publishes with `GITHUB_TOKEN`, and GitHub does not start another workflow from a release event created by `GITHUB_TOKEN`. `workflow_dispatch` remains the manual recovery path.

The auto-testing dispatch payload is:

| Field | Value |
| --- | --- |
| `event_type` | `formal-release-ready` |
| `client_payload.event_type` | `formal-release-ready` |
| `client_payload.source_repo` | `rustfs/rustfs` |
| `client_payload.version` | bare `x.y.z` |
| `client_payload.tag` | the same bare tag |
| `client_payload.source_sha` | commit of that tag |
| `client_payload.package_url` | release download URL of `rustfs-linux-x86_64-gnu-v<version>.deb` |
| `client_payload.package_sha256` | digest from `release-manifest.json` |

HTTP 204 means the dispatch was accepted. It does not mean a suite ran. The companion `rustfs/auto-testing` receiver must validate this payload, run the suites against that package, and publish reports that carry the version, tag, source SHA, and package SHA-256. Until that receiver lands, nightly auto-testing publication is unchanged.

## Nightly behavior

Nightly and other non-release runs still execute the tests. Public publication to `rustfs/performance` stays in place until mailbox delivery is proven. The same rendered English reports are also emailed:

- production DST reports from `ci.yml` on `main`
- nightly Jepsen reports from `nightly-jepsen.yml`
- the `rustfs/rustfs` performance suite report

Email delivery does not change the test verdict. A missing recipient list skips the send. A configured recipient list with missing SMTP settings, or a send failure, fails only the report-delivery step.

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

Formal release publication still uses `PF_TESTING_GH_TOKEN` for `rustfs/performance` and `AUTO_TESTING_DISPATCH_TOKEN` for the auto-testing dispatch.

## Unchanged paths

Fuzz does not publish a daily report. S3 Chaos has no workflow in this repository. Functional suite uploads from `rustfs/rustfs` to `rustfs/dashboard` are a separate dashboard path. The live nightly functional and performance reports in `reports/ft`, `reports/pf`, and `reports/YYYY-MM-DD.md` are published by `rustfs/auto-testing`.
