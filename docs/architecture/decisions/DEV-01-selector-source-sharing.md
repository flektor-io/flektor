# DEV-01: Make the change selector see shared source files

**Outcome:** Implemented.

**Context:** CI and ./scripts/check.sh affected choose which Cargo packages to validate from the changed paths and the Cargo dependency graph. Some packages compile source files that live in **another** package's directory through #[path = ".."]. Cargo does not record that relationship, so an edit to the shared file never selects the package that compiles it. This RFC adds the missing edges to the selector, fails closed when it cannot resolve one, and adds regression tests that run against the real workspace.

**Decision:** Complete (2026-12-04). Focused acceptance and real-workspace selection pass; repository-wide scripts and full-check validation remain pending for the final program SHA and CI. WP commits: 5b74377 (WP1), 9934547 (WP2), 119da14 (WP4). The selector derives cross-package #[path] edges, adds compiler packages before reverse-closure selection, and fails closed on unresolved source discovery. The stale postgres_capabilities.rs test inclusion was removed after confirming its target is absent and it has no consumers. Inline attributes now resolve against their enclosing inline module, with lexical normalization for virtual module directories.

**Evidence:** PERF-01 through PERF-05 listed cargo test -p flektor-domain ..., -p flektor-ports, and affected flektor-domain flektor-ports .... Those test commands ran zero tests because the sources are compiled by flektor-host-api. They have been corrected in the same revision that added this series; implementers must also pass flektor-host-api explicitly to affected until this RFC lands.

**Consequences:** Regex discovery misses an unusual attribute form: the guard test (WP3.6) fails the build when a cross-package #[path] is not represented; formatting is enforced by cargo fmt --check already. Discovery cost: it reads every *.rs file once. Cache nothing; measure ci_affected.py wall time before and after (expected well under 2 s for 71 packages) and record it in the pull request. Over-selection: acceptable; the existing rule is fail-closed.

**Source:** [`docs/RFC/RFC-DEV-01-selector-source-sharing.md`](../../RFC/RFC-DEV-01-selector-source-sharing.md). **Related commit:** ["5b74377035ef"](https://github.com/flektor-io/flektor/commit/5b74377035ef458f630f0b96951d187d207b8018).
