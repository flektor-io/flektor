# ARCH-03: Configuration read only at composition roots

**Outcome:** Implemented.

**Context:** Library crates read environment variables directly. engine/runtime/src/engine/wiring.rs reads FLEKTOR_ENGINE_MEMBERSHIP_SAFETY_MARGIN_PERCENT, FLEKTOR_ENGINE_CLUSTER_ID, FLEKTOR_ENGINE_POD_UID, and FLEKTOR_ENGINE_CONTRACT_DIGEST; outside binaries and tests the review counted 4 reads in engine/runtime, 4 in hosting, 4 in transport, and 9 in sdk/rust (FLEKTOR_WORKER_CONCURRENCY among them). Two Hosts in one process cannot receive different values, and embedders cannot discover the knobs from the API. The plugin sidecar bootstrap legitimately uses the environment as its parent-to-child channel and is out of scope.

**Decision:** Implemented 2026-12-04. Work packages WP1–WP3 are implemented; local architecture validation still reports unrelated repository findings, and the full suite is deferred until the RFC program closes.

**Evidence:** Focused identity tests passed: runtime (1) and hosting with the protocol feature (1). ./scripts/check.sh fast flektor-sdk, the PostgreSQL SDK compile, and focused Clippy for composition, runtime, hosting, transport, and SDK passed. Clippy emitted only unrelated existing warnings (an unused SDK import and two unfulfilled expectations); the focused command did not use -D warnings. cargo run -p flektor-assemble --locked -- --out target/assembled passed. The API snapshot was regenerated through ./scripts/sync_generated.sh --write --only api; the subsequent ./scripts/check.sh api passed. ./scripts/check.sh docs passed: 3,572 local links, 11 Rust snippets, one ignored snippet with a reason, and SDK/Plugin SDK README doctests (1 and 3).…

**Consequences:** Operators who set the variables see no change. New public options are additive under API-00 rules.

**Source:** [`docs/RFC/RFC-ARCH-03-configuration-boundary.md`](../../RFC/RFC-ARCH-03-configuration-boundary.md). **Related commit:** ["08d54cb98aae"](https://github.com/flektor-io/flektor/commit/08d54cb98aae1dbd85758de27da77a3747d4fdf3).
