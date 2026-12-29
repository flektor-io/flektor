# Security patching policy

The Security maintainer coordinates dependency advisories, assigns a technical owner, tracks the fix, and records the validation
results. Repository maintainers designate the person serving in this role; reports should not include credentials, customer
payloads, or other private data.

These windows are goals of a single maintainer, not guarantees. The response clock starts when the Security maintainer receives a credible advisory or a confirmed scanner finding.

| Severity | Triage | Patch merged |
| --- | --- | --- |
| Critical | Within one business day | Within 7 calendar days |
| High | Within one business day | Within 14 calendar days |
| Medium | Within 5 business days | Within 30 calendar days |
| Low | At the next scheduled dependency update | At the next scheduled dependency update |

For `wasmtime` and the cryptographic or TLS libraries `rustls`, `ring`, and `aws-lc-rs`, critical and high findings have a 72-hour
patch window. The shorter window reflects the plugin sandbox and transport trust boundaries. Native implementation crates
such as `openssl-src` and `rdkafka-sys` are included in the weekly and manifest-change audit; their advisories
use the severity windows above unless a security incident assigns a shorter deadline.

An exception belongs in `security/audit-exceptions.toml` and must identify the advisory and package, explain the reason, name its
owner, and expire within 90 days. The audit gate rejects missing reasons, malformed entries, expired exceptions, and exceptions
with a later expiry. Renewals require a new reason and review before the old exception expires.

Each exception is a TOML `[[exceptions]]` table with quoted string values:

```toml
[[exceptions]]
id = "GHSA-example"
package = "example-package"
reason = "The upstream fix is not yet compatible with the supported Python range."
expires = "2026-12-01"
owner = "Security maintainer"
```

Security audit output is produced by `scripts/internal/audit_ecosystems.py`. The
[weekly audit](../../.github/WORKFLOWS.md#weekly-dependency-audit) and dependency-manifest changes run
the same policy used before a release. See [the script guide](../../scripts/README.md#validation) for local reproduction.

## Security regression tests

The `sandbox-enforcement` job in `rust-quality.yml` records Linux kernel capabilities, runs the ignored sandbox tests on a
scheduled or manually dispatched run, and runs on pull requests that change the sandbox, plugin host, SDK fixture, or HTTP
ingress owners. Its multiuser tests run only with `FLEKTOR_SECURITY_MULTIUSER=1`, as a non-root user with passwordless
`sudo`; the fixture removes its temporary account and the job cleans up any account left by an interrupted test.

For each SEC finding, add a regression test first and run it against the baseline. If it passes on the baseline, record that the
finding did not reproduce and update the security review instead of changing product code. If it fails, record the failing
command and assertion before the separate fix commit. Confirmed vulnerabilities follow the triage and patch windows above.
