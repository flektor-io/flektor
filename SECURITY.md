# Security policy

## Supported versions

The latest stable release listed in [RELEASE.md](RELEASE.md) is supported for security fixes. Older releases, development snapshots, and pre-releases are unsupported unless a release notice explicitly says otherwise.

## Report a vulnerability

This repository is private, so GitHub's private vulnerability reporting form is unavailable. Email
[dylanbarbona97@gmail.com](mailto:dylanbarbona97@gmail.com) with the subject `Flektor security report`.
Do not publish vulnerability details in a public issue, discussion, or pull request.

Include the affected version, impact, reproduction steps, and any proposed mitigation. Do not include credentials, customer data, or secret payloads.

The Security maintainer will acknowledge a credible report within 3 business days and provide an initial assessment within 10 business days.

## Scope

Reports are in scope when they affect Flektor's supported releases, including the Rust or TypeScript SDK, native bridge, plugin sandbox and verification, authentication tokens, or engine transport. A workflow executing with permissions explicitly granted by its owner is not a vulnerability by itself.

A Flektor 1.0 Host is a single trusted-tenant boundary. Possession of its bearer token grants full control of that Host across its workflow scopes and Host-wide operations; `ProductScope` values are selectors, not isolation controls. Workflow authors who can register or change workflows are trusted Host users. Deploy a separate Host for each tenant that needs security isolation. Optional OIDC verification or `AuthorizationPort` checks apply only to routes that explicitly use them and do not narrow the Host bearer.

When the environment secret adapter is enabled, it has no per-name allowlist: a valid `env:NAME` handle resolves any matching variable available to the Host process. A trusted workflow author can use supported connectors to send those values to destinations permitted by the Host egress policy. Do not place credentials for an untrusted tenant in that process environment; use a separate process and Host for tenant isolation.

## Fix and disclosure

Patch targets follow the [security patching policy](docs/security/patching.md):

| Severity | Triage | Patch merged |
| --- | --- | --- |
| Critical | Within one business day | Within 7 calendar days |
| High | Within one business day | Within 14 calendar days |
| Medium | Within 5 business days | Within 30 calendar days |
| Low | At the next scheduled dependency update | At the next scheduled dependency update |

For `wasmtime` and the cryptographic or TLS libraries `rustls`, `ring`, and `aws-lc-rs`, critical and high findings have a 72-hour patch window.

The Security maintainer coordinates a fix and disclosure timeline with the reporter. We will credit reporters who want attribution and will not disclose report details before an agreed fix is available, except where disclosure is required by law.

Release SBOM and artifact-attestation checks are documented in the [supply-chain verification guide](docs/security/supply-chain.md).
