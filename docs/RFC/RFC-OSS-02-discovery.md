# RFC OSS-02 · Describe Flektor accurately in GitHub search

**Proposed · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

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
