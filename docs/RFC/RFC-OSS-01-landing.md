# RFC OSS-01 · Show the product README on GitHub

**Proposed · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The public repository README endpoint selected [the GitHub maintenance notes](../../.github/README.md) during review. [GitHub's precedence rules](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/customizing-your-repository/about-readmes) put that directory ahead of the [product README](../../README.md). The latter links to registry-dependent examples without explaining pre-release availability.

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
