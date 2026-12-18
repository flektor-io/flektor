# Security policy and evidence

## Owns

Security policy, threat-model notes, and repository security evidence.

## Depends on

The product security boundary and release workflow.

## Does not own

Secrets, credentials, or runtime security implementations.

## Static security checks

`lockfiles.toml` is the complete inventory of tracked Cargo and Bun lockfiles. The existing weekly
OSV workflow scans `blocking` and `report-only` entries; only `blocking` findings at CVSS 7.0 or
higher fail the audit. `excluded` entries require a reason and remain visible in the report.

`static-baseline.json` stores finding fingerprints only. `static-exceptions.toml` is for exact
tool, rule, and path matches, each with a reason, owner, and expiry. Never add secret values or
unreviewed scan output to either file. The first Gitleaks run must be reviewed before an existing
finding is baselined or excepted. Tool versions and platform archive SHA-256 pins are recorded in
`scripts/toolchain/security-tools.json`.

The optional local `security-static --images` mode runs checksum-pinned Trivy against maintained
tracked Dockerfiles and local Flektor conformance and benchmark images. It stores only normalized
finding metadata in the report. Docker, an image in each category, and the required Trivy database
must be available; otherwise the scan reports an unavailable status and fails. Trivy does not
replace OSV-Scanner for lockfile dependency analysis.
