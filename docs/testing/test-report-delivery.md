# Test report delivery

**Use this when:** changing when DST, Jepsen, functional, or performance reports are published to `rustfs/performance`, or configuring nightly report email.

## Publication rule

Reports are published to `rustfs/performance` only for a formal release. A formal release is a published GitHub Release whose tag is exactly `x.y.z`, such as `1.0.7` or `1.1.0`. A leading `v` is accepted and stripped. Prereleases, drafts, and tags with a suffix such as `alpha`, `beta`, `rc`, `preview`, or `nightly` are not formal releases.

`scripts/test_report_delivery.py classify` is the detector. `.github/workflows/release-test-reports.yml` runs after a published release, ignores non-formal tags, reruns production DST and the Jepsen expansion gate against that release, and publishes those reports. It also dispatches `formal-release-ready` to `rustfs/auto-testing` so the functional and performance suites can publish their release reports.

## Nightly behavior

Nightly and other non-release runs still execute the tests. They do not push those reports to `rustfs/performance`. The rendered English reports are emailed instead:

- production DST reports from `ci.yml` on `main`
- nightly Jepsen reports from `nightly-jepsen.yml`
- the `rustfs/rustfs` performance suite report
- functional and performance reports published by `rustfs/auto-testing`

Email delivery does not change the test verdict. A missing recipient list skips the send. A configured recipient list with missing SMTP settings fails only the report-delivery step.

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

Fuzz does not publish a daily report. S3 Chaos has no workflow in this repository. Functional suite uploads from `rustfs/rustfs` to `rustfs/dashboard` are a separate dashboard path and are not the `rustfs/performance` publication covered here. The live nightly functional and performance reports in `reports/ft`, `reports/pf`, and `reports/YYYY-MM-DD.md` are published by `rustfs/auto-testing`.
