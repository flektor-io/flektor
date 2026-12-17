# DOC-01: Documentation consolidation and a contributor path

**Outcome:** Implemented.

**Context:** The repository holds about 2.9 MB of Markdown: 72 RFC files, 27 earlier analyses, 40 feature guides, guides, operations, and references, for about 745,000 lines of Rust and one maintainer. Earlier analyses already correct one another, which shows drift. Feature guides keep Spanish file names with English content, contrary to the English-only rule.

**Decision:** Complete 2026-12-12. WPs 1–4 are implemented. The approved English feature slugs, compatibility aliases, preserved RFC anchors, generated references, and contributor path pass the local documentation and generator checks. The workspace-wide generated check still reports the pre-existing stale output hosting/src/transport_impl/contract_bundle.rs; its contract inputs are unchanged in this RFC.

**Evidence:** PATH=/private/tmp/flektor-python312:$PATH ./scripts/check.sh docs passed: 3,166 local Markdown links, 11 Rust documentation snippets compiled, one ignored with a reason, and SDK/Plugin SDK doctests passed (3 and 2). Focused generator tests passed: decision records (4), references (3), feature aliases (2), and feature status (3). The generated-scope routing test passed 3 tests. ./scripts/sync_generated.sh --check --only decision-records,references,feature-guides,cli and git diff --check passed. PATH=/private/tmp/flektor-python312:$PATH ./scripts/check.sh generated reached the contract scope and failed because hosting/src/transport_impl/contract_bundle.rs is stale against unchanged contract sources; the path is clean in the worktree and is not part of this RFC's diff.

**Consequences:** Documentation only. GitHub does not redirect renamed files. The old paths remain as local compatibility pages with preserved anchors, and versioned contract documentation paths remain unchanged.

**Source:** [`docs/RFC/RFC-DOC-01-documentation-consolidation.md`](../../RFC/RFC-DOC-01-documentation-consolidation.md). **Related commit:** ["0fe1f6a5a960"](https://github.com/flektor-io/flektor/commit/0fe1f6a5a96086f4707dfe63581d521a6b91df8c).
