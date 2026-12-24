# RFC DOCS-03 · Verify live references, versions and accessibility

**Implemented; reader checks pending · P1 · Documentation tooling and API site**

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

## Implementation (2026-12-23)

| Field | Result |
| --- | --- |
| Inline paths | `check_doc_links.py` lists code spans that name a missing repository file, with file, line, and reason. It accepts paths relative to the root or to a directory above the document, expands braces, and compares names with their case on every platform |
| Not reported | Links, commands, placeholders, patterns, generated directories, fenced examples, and lines marked `<!-- inline-path: reason -->` |
| Historical documents | `docs/RFC`, `docs/analysis`, and the retired rows of the hidden bridge inventory keep their old paths. The list and its reasons are in the script |
| Findings | 126 spans at the first run: 11 are historical, 5 were false positives solved by relative resolution, and the others were corrected in 24 guides. Two cited tests no longer existed, and the text now names the current ones |
| Mode | Advisory. The step prints findings and does not fail. There are none now, so the owner can make it blocking |
| API site | A build says it is a preview unless the release workflow passes `--release`. Index pages have a language, a viewport, one heading, descriptive links, and the status in text |
| Rust pages | The site copied only the crate directory, so the pages had no styles, scripts, or search. It now keeps the shared rustdoc files. No site was published, so no public link changes |
| Preview workflow | It installed packages in a directory without a manifest and asked for the Pages permission. Both are fixed |

Tests: `test_doc_links` covers missing and valid paths, wrong case, braces, line suffixes, placeholders,
examples, exceptions, and historical documents. `test_guides` builds a small crate with rustdoc and
checks that every file its page loads exists. It also checks the preview and release labels.

Not done: a session with a keyboard and a screen reader needs a person. Contrast, focus, and search
inside the reference pages belong to rustdoc and TypeDoc. No translation exists, so English stays
canonical.
