# RFC OSS-05 · Deploy public guides without replacing the registry

**Proposed · P1 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

[docs-site.yml](../../.github/workflows/docs-site.yml) uploads an API preview. The [release workflow](../../.github/workflows/release.yml) deploys a site containing a signed plugin registry. A standalone documentation deployment could replace the registry or republish an older generation.

## Starting point

- **First task** — Map both producers of GitHub Pages content.
- **Required inputs** — [OSS-04](RFC-OSS-04-bun-node.md), [REL-04](RFC-REL-04-public-distribution.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Use the existing Markdown and generated API sources. Prototype a static build at the repository subpath `/flektor/` with guides for learning, building, deploying and reference. Keep Bun examples first, then Node.js and Rust. Prefer existing tooling and compare alternatives using build time, link correctness and maintenance cost.
2. Give one protected deployment step ownership of the complete Pages tree. Use a shared deployment lock for documentation edits, release promotion and index renewal. Load the last verified counterpart after acquiring the lock. Do not allow untrusted previews to publish.
3. Publish versioned references from an approved manifest. Keep current development and released pages visibly distinct. Supply an accessible navigation tree, keyboard focus, readable contrast, copyable code, local search and an offline export without a paid domain or analytics.
4. Verify the registry pair against the current floor immediately before deployment. Before initial bootstrap omit unavailable registry links. After bootstrap block deployment if either file is missing. Recheck public paths and content after promotion.

## Acceptance and evidence

Race documentation and registry changes in both orders. Assert the newest verified sequence survives, docs-only work preserves registry bytes, renewal preserves guides and broken navigation blocks promotion. Test relative assets and the index pair under the nested project path without credentials.

## Failure and recovery

Restore an earlier documentation build combined with the latest trusted registry. Never restore an entire stale Pages archive. Keep working repository links if Pages is unavailable and mark online registry discovery pending where applicable.
