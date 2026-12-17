# DOC-00: Consumer API documentation for the published crates

**Outcome:** Implemented.

**Context:** At the code baseline, the published flektor-sdk had no crate-level documentation, so its docs.rs page would have been empty. Its crate README was the workspace README, written for contributors. About 26% of the SDK facade's public items and 4–7% of the domain, ports, and runtime items it re-exports carried a /// comment. One guide sample did not compile. This RFC makes the published surface self-explanatory.

**Decision:** Complete 2026-12-04. WPs 1–4 are implemented and validated.

**Evidence:** ./scripts/check.sh docs passed: 3,559 local links checked, 11 Rust snippets compiled, one explicitly ignored snippet with a reason, and consumer README doctests passed (SDK 1; Plugin SDK 3). ./scripts/check.sh api passed; ./scripts/check.sh sdk-features passed all feature profiles, including all-features and the native runtime. All-feature rustdoc builds for the assembled SDK and Plugin SDK passed with -D warnings; the SDK coverage report documented 99.2% of 3,181 items and the Plugin SDK documented 100.0% of 538. The full assembled SDK cargo test --doc run is not a consumer-doc acceptance check: 36 of its 43 doctests are examples from crate-private owner modules that…

**Consequences:** Documentation only; no behavior or contract change.

**Source:** [`docs/RFC/RFC-DOC-00-consumer-api-documentation.md`](../../RFC/RFC-DOC-00-consumer-api-documentation.md). **Related commit:** ["290977867895"](https://github.com/flektor-io/flektor/commit/290977867895f852fcba1dda6313860e8155f0bc).
