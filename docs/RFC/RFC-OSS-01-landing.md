# RFC OSS-01 · Show the product README on GitHub

**Partially implemented · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The public repository README endpoint selected `.github/README.md` during review. Its [maintenance notes](../../.github/WORKFLOWS.md) have since moved. [GitHub's precedence rules](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/customizing-your-repository/about-readmes) put that directory ahead of the [product README](../../README.md).

## Starting point

- **First task** — Resolve the implicit README through the public API.
- **Required inputs** — None.
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Record the implicit README path for the default branch using the repository README API. Rename the internal file to a descriptive name such as `WORKFLOWS.md`. Preserve its contents, update references and check any directory documentation rules.
2. Use one maintained introduction for developers and evaluators. Explain embedded execution, deterministic workflow logic, when PostgreSQL is needed, the role of plugins and the limits of the current release. Show the order example and expected JSON before advanced architecture.
3. Lead TypeScript readers to Bun, then offer Node.js with npm and a Rust route. While registry packages are absent, label the project pre-release and link only to verified source instructions or clearly state what is pending. Hide unsupported badges and untested install commands.
4. Link contribution, security, license and disconnected installation guidance. Use short headings, descriptive links, text alternatives and readable code without relying on screenshots. Follow [DOCS-01](RFC-DOCS-01-reader-paths.md) for deeper navigation.

## Acceptance and evidence

In a fixture reproduce both README files and check default selection after the rename. Check relative links on the branch. After integration confirm anonymously that the API returns the root README and a visitor can locate installation, supported targets and security reporting in one navigation step.

## Failure and recovery

If the internal notes must stay at their original path, make that file a short accurate entry page linking to the canonical guide. Keep the explicit project status and avoid duplicating version tables.

## Implementation record

Recorded on 2026-12-23. The rename and the README already existed on `dev`. This record verifies them.

| Request without a token | Selected file |
| --- | --- |
| README endpoint, default branch `main` | `.github/README.md`, the internal notes |
| README endpoint, `ref=dev` | `README.md`, the product page |

The README states what Flektor is, when PostgreSQL is needed, the order example with its expected JSON,
the pre-release state, and one table that leads with Bun, then Node.js and Rust. It links the license, the
target inventory, and the preparation for restricted networks. `./scripts/check.sh docs` checks its
relative links; they resolve on this branch.

`dev` is now integrated into `main`. On 2026-12-27, at `main` commit `c72001f`, the README endpoint without
a token returns `README.md`, blob `a56a3bd`, and `.github/README.md` no longer exists. The anonymous
selection is confirmed.

The same day the README was rewritten, and the description above no longer matches it. It links
[release availability](../reference/release-availability.md) and
[security reporting](../../SECURITY.md) directly.

**Pending.** The current [README](../../README.md) no longer meets these parts of the proposed work:

- It does not label the project as a pre-release (item 3).
- It has no Bun, Node.js with npm and Rust routes. It starts with a Rust test run from a checkout (item 3).
- It does not show the expected JSON of the order example (item 2).
