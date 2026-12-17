# CAP-01: Bounded definition registry per Host

**Outcome:** Implemented.

**Context:** A Host keeps every registered definition in memory for its lifetime. Static registrations before the Host serves are bounded by the application, but register_dynamic_versioned accepts new versions while the Host runs, with no count or size limit and no way to remove one. A service that publishes versions over months, or that loads versions on request across many pods, grows without bound. The maps are also cloned into every read handle, so the cost of a lookup grows with the…

**Decision:** Implementation complete 2026-12-11. WPs 1–7 are implemented and the focused Rust and TypeScript functional suites pass. The B39 1,000-version run is available through FLEKTOR_BENCH_REGISTERED_WORKFLOW_VERSIONS, but the local Host composition returns FLEKTOR.CAPABILITY.MISSING before registration, so no lookup-performance claim is made. Repository-wide and exact-SHA CI evidence remain pending until the final program validation.

**Evidence:** Implementation complete 2026-12-11. WPs 1–7 are implemented and the focused Rust and TypeScript functional suites pass. The B39 1,000-version run is available through FLEKTOR_BENCH_REGISTERED_WORKFLOW_VERSIONS, but the local Host composition returns FLEKTOR.CAPABILITY.MISSING before registration, so no lookup-performance claim is made. Repository-wide and exact-SHA CI evidence remain pending until the final program validation.

**Consequences:** New options with defaults that keep current behavior for Hosts below 4,096 versions and 256 MiB. A Host above the defaults today would fail at the limit; release notes call this out and the limits are configurable. In-flight accounting adds one counter update at start and at terminal state per execution.

**Source:** [`docs/RFC/RFC-CAP-01-bounded-definition-registry.md`](../../RFC/RFC-CAP-01-bounded-definition-registry.md). **Related commit:** ["754266cf575f"](https://github.com/flektor-io/flektor/commit/754266cf575f9a87aa54d84fea641990bbb5b4bc).
