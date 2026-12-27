# RFC OSS-02 · Describe Flektor accurately in GitHub search

**Implemented · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

A public repository without a description, topics or a verified homepage gives a developer little information in search results. The [root README](../../README.md), [architecture](../../ARCHITECTURE.md) and [license](../../LICENSE) are the evidence for public claims. Repository settings and package metadata can drift independently.

## Starting point

- **First task** — Draft the description and check every public link.
- **Required inputs** — [OSS-01](RFC-OSS-01-landing.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Draft a short description, for example “Embedded workflow engine for Rust and TypeScript with stateless execution and durable orchestration.” Keep the opening sentence consistent with the README and distinguish current availability from design goals.
2. Review a small set of searchable topics such as `workflow-engine`, `rust`, `typescript`, `bun`, `nodejs` and `postgresql`. Require a working example or guide for each technology. Avoid unsupported platform, performance or compliance claims.
3. Compare the public repository URL, homepage, license and issue links against the [SDK manifest](../../sdk/typescript/packages/sdk/package.json) and [Rust package](../../sdk/rust/Cargo.toml). Preserve the canonical source identity used for publishing. Point to working repository guides until Pages passes an anonymous check.
4. Record the current settings and proposed values for maintainer review. Handle settings separately from documentation edits and avoid creating a domain or requiring an external analytics account.

## Acceptance and evidence

Check the public repository metadata after an authorized update. Follow links without login, verify the correct owner and default branch and check a narrow screen. A person looking for Bun support or an offline installation should find the corresponding guide without knowing internal crate names.

## Failure and recovery

Restore the recorded metadata if a claim becomes inaccurate. Remove unavailable homepages and badges immediately. Discovery changes must never rename packages, branches or release URLs.

## Implementation record

Recorded on 2026-12-23. No public setting was changed.

### Current and proposed settings

| Setting | Current | Proposed |
| --- | --- | --- |
| Description | Empty | Embeddable workflow engine for Rust and TypeScript, with in-memory and PostgreSQL durable execution. |
| Topics | None | `workflow-engine`, `rust`, `typescript`, `bun`, `nodejs`, `postgresql` |
| Homepage | Empty | Leave empty until a documentation site answers without a login |
| Default branch, license | `main`, MIT | No change |

Each topic has a working example or guide: the [TypeScript guide](../getting-started/typescript.md) for
TypeScript, Bun, and Node.js, the [Rust guide](../getting-started/rust.md), and the
[production guide](../guides/production.md) for PostgreSQL. The description matches the first sentence of
the README and makes no claim about performance or platforms.

The repository URL is the same in the workspace manifest and in the npm manifest. The license is MIT in
both. The public links in the README, the policies, and both manifests answer without a login, except the
`docs.rs` page of the Rust SDK, which does not exist until the crate is published.

**Blocker.** Only the owner can change the repository settings. The default branch also still shows the
internal notes ([OSS-01](RFC-OSS-01-landing.md)), so apply them after the integration.

### Applied, 2026-12-27

The owner approved and applied the proposed description and the six topics. The public API reports both.
The homepage stays empty until a documentation site answers without a login.
