# RFC DOCS-03 · Verify live references, versions and accessibility

**Proposed · P1 · Documentation tooling and API site**

## Context and problem

[Documentation checks](../../scripts/check.sh) run language, link and Rust example
verification. A path written as inline code can age independently of Markdown links.
For example [the plugin guide](../features/17-plugins.md) cites old plugin source
directories while the current implementations include [Wasm hosting](../../hosting/src/plugin_host/wasm.rs)
and [verification](../../hosting/src/plugin_manager/verification.rs).
[The API site](../api/README.md) has versioned previews. The publication policy must
distinguish a preview from an available release.

## Starting point and prerequisites

**First task** — Reproduce stale inline references in a small fixture.

- Use the target-specific release and availability matrix from [RELEASE-01](RFC-RELEASE-01-version-availability.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Add fixture-driven checks for literal repository paths in live prose. Start with
   existing root prefixes and recognized file extensions. Resolve document-relative
   links separately. Classify historical RFCs, proposed files, placeholders, brace
   expressions, generated paths and shell examples. Avoid treating URLs as local files.
   Report ambiguous cases before introducing any blocking gate.
2. Fix verified stale references at their source. For generated pages update the
   generator or inventory. Report filename, line and reason with a narrowly scoped
   exception mechanism. Test case sensitivity outside Windows.
3. Review [the site workflow](../../.github/workflows/docs-site.yml) and preview build.
   Display selected version, support maturity and language in text. Preserve old deep
   links. Keep release promotion independent of preview generation.
4. Test keyboard focus and navigation, heading hierarchy, contrast, descriptive links,
   diagram alternatives, narrow-screen tables, code copying, search and status labels
   without color. Keep English canonical until translation drift can be checked.

## Acceptance criteria

Include missing and valid paths, old versions, placeholders, examples and intentionally
historical references. Record false positives and remediation for each existing finding.
Build a local preview and test one quickstart and one API page with keyboard and screen
reader. Automated link success alone does not establish accessibility.

## Scope and rollback

Start in reporting mode. Disable only an unreliable new rule while preserving current
checks. Never modify historical records merely to satisfy a scanner or publish a preview
as a release.

## Verification and handoff

Run focused tooling fixtures and `bash ./scripts/check.sh scripts` for script changes.
Check command help, inventory and selection behavior on supported platforms. Record
the actual test count and distinguish an unavailable platform from a passing run.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.
