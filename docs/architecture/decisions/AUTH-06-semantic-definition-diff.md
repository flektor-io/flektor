# AUTH-06: Semantic definition diff for authoring tools

**Outcome:** Implemented.

**Context:** AUTH-06 exposes the existing semantic workflow diff to Rust, Wasm, TypeScript, and CLI authoring callers. The ARCH-01 package ownership migration removed the Wasm export, so the generated TypeScript utility no longer contained the comparison.

**Decision:** Keep Rust as the semantic owner. The private flektor-sdk-wasm-authoring package delegates to flektor_sdk::authoring::compare_definitions and shares its Wasm artifact with decision-table coverage. No endpoint, control operation, or wire message is added.

**Evidence:** ./scripts/check.sh api passed. cargo test -p flektor-sdk-wasm-authoring --lib --locked passed 7/7 tests. Generated and packaged Wasm matched all 13 definition-diff and 3 decision-table fixtures through the TypeScript compareDefinitions wrapper. The TypeScript authoring suite passed 15/15 tests; the SDK package typecheck passed; workspace typecheck passed all 23 Turbo tasks; ./scripts/check.sh docs passed with 3,155 links, 11 compiled Rust snippets (one ignored with a reason), and five SDK doctests. The SDK package test suite ran 188 tests: 125 passed, 13 skipped, and 50 Host/listener integrations failed because this sandbox denies loopback binds (PermissionError [Errno 1] Operation not permitted).

**Consequences:** Rust remains the only implementation of the semantic diff. Wasm callers retain the contractVersion 1.0.0 envelope, stable error codes, default redaction, and documented limits.

**Source:** [`docs/RFC/RFC-AUTH-06-semantic-definition-diff.md`](../../RFC/RFC-AUTH-06-semantic-definition-diff.md). **Related commit:** ["290977867895"](https://github.com/flektor-io/flektor/commit/290977867895f852fcba1dda6313860e8155f0bc).
