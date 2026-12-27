# Security policy

## Supported versions

Before the first stable release, we triage reports against main and release candidates on a
best-effort basis. Include the exact commit. Once available, the latest stable version in
[GitHub Releases](https://github.com/flektor-io/flektor/releases) receives security fixes.
Older releases and development snapshots require an explicit support notice.

## Report a vulnerability

Use [GitHub private vulnerability reporting](https://github.com/flektor-io/flektor/security/advisories/new)
when the Security tab offers **Report a vulnerability**. If disabled, unavailable or you
cannot sign in, email the security maintainer directly at
[flektorsupport@gmail.com](mailto:flektorsupport@gmail.com) with the subject `Flektor security report`.
Do not publish vulnerability details in a public issue, discussion, or pull request.

Include the version or commit, platform, affected component, impact and a minimal
sanitized reproduction. Omit credentials, customer records, production logs and private payloads.
If GitHub reporting is unavailable, use the email above even when the repository is public.

Flektor has one maintainer, so reports are acknowledged and assessed on a best-effort basis. No response time is guaranteed.

## Scope

Reports are in scope when they affect Flektor's supported releases, including the Rust or TypeScript SDK, native bridge, plugin sandbox and verification, authentication tokens, or engine transport. A workflow executing with permissions explicitly granted by its owner is not a vulnerability by itself.

A Flektor Host is a single trusted-tenant boundary. Possession of its bearer token grants full control of that Host across its workflow scopes and Host-wide operations; `ProductScope` values are selectors, not isolation controls. Workflow authors who can register or change workflows are trusted Host users. Deploy a separate Host for each tenant that needs security isolation. Optional OIDC verification or `AuthorizationPort` checks apply only to routes that explicitly use them and do not narrow the Host bearer.

When the environment secret adapter is enabled, it has no per-name allowlist: a valid `env:NAME` handle resolves any matching variable available to the Host process. A trusted workflow author can use supported connectors to send those values to destinations permitted by the Host egress policy. Do not place credentials for an untrusted tenant in that process environment; use a separate process and Host for tenant isolation.

## Fix and disclosure

Patch goals follow the [security patching policy](docs/security/patching.md). They are not guarantees:

| Severity | Triage | Patch merged |
| --- | --- | --- |
| Critical | Within one business day | Within 7 calendar days |
| High | Within one business day | Within 14 calendar days |
| Medium | Within 5 business days | Within 30 calendar days |
| Low | At the next scheduled dependency update | At the next scheduled dependency update |

For `wasmtime` and the cryptographic or TLS libraries `rustls`, `ring`, and `aws-lc-rs`, critical and high findings have a 72-hour patch window.

The Security maintainer coordinates a fix and disclosure timeline with the reporter. We will credit reporters who want attribution and will not disclose report details before an agreed fix is available, except where disclosure is required by law.

Release SBOM and artifact-attestation checks are documented in the [supply-chain verification guide](docs/security/supply-chain.md).
