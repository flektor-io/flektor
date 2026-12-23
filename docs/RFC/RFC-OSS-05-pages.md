# RFC OSS-05 · Deploy public guides without replacing the registry

**Partially implemented · P1 · [Open source and release roadmap](RFC-release-roadmap.md)**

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

## Implementation record (December 2026)

Initial state: the release workflow uploaded a Pages site that it had assembled before it took the
deployment lock. A concurrent index renewal could disappear. The API reference could not be built on a
clean checkout.

[`compose_pages_site.py`](../../scripts/internal/compose_pages_site.py) is now the only writer of the
site. The release job takes the `github-pages` lock, reads the public index again, and composes the site
from the documentation and every known index. The tool also writes the documentation as one reproducible
archive, so an index renewal can restore the same pages without a build.

### Defects found

- The kernel package needs `bun run generate` first, and the SDK build needs both WebAssembly outputs. The
  release validation, the size job, the consumer job, the preview workflow, and the manual runbook
  omitted these steps. They now have them, and a test keeps the order.
- An earlier cleanup removed TypeDoc from the dependencies, but the API reference still uses it. The
  dependency is back with its earlier lock entries.
- The first run on the real site rejected 1,516 links. Rustdoc copies one dead link from the `tracing`
  documentation and names optional scripts. The check now requires only that rustdoc pages stay below the
  project path.

### Evidence

| Check | Result |
| --- | --- |
| `test_compose_pages_site` | 7 passed: both orders of a documentation change and a renewal, incomplete or untrusted pairs, links, archive entries |
| `test_typescript_build_order` | 2 passed |
| API reference from a clean checkout on Linux | 0 errors, 20 TypeDoc warnings, 4,479 files, 140 MB |
| Compose the real site with a disposable key | 16 s, 158 MB with an 18 MB offline archive |
| Renew only the index of that site | Only the index, its signature, and `site.json` differ |

### Not covered

- The guides are still Markdown in the repository. There is no HTML guide site with navigation and search.
- Nothing was deployed. The public repository has no `github-pages` environment, and an owner must create it.
- The full `bun install` with the restored lock entries needs a registry. Only the frozen lock check ran.
