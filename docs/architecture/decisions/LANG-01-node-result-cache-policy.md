# LANG-01: Node result cache policy

**Outcome:** Implemented.

**Context:** policies.cache is part of the published authoring schema and its expressions are validated, but no runtime code reads it: a node with a cache policy runs every time. This RFC gives the policy its natural meaning. Before a node runs, the runtime evaluates condition; when it holds, it evaluates key, looks up the node's previous successful output in the Host's CacheProvider, and on a hit records that output as the node's result without invoking the operation. On a miss it…

**Decision:** Completed 2026-12-03. Runtime behavior, SDK compatibility options, contracts, and documentation are implemented. Cross-process Redis validation and the cache performance campaign remain deferred as recorded below; no performance claim is made.

**Evidence:** The focused runtime cache-policy suite passed with raw envelopes and with node-cache-compression enabled (16 tests in each run). The replay-after-cache-deletion test passed (1 test), the volatile-cache TTL test passed (1 test), the expression node_reference_ and cache filters passed (7 and 11 tests), Rust SDK cache tests passed (2 tests), and the TypeScript Host-option test passed (1 test). ./scripts/check.sh sdk-features passed, including dependency-profile checks and parity tests for both the authoring and graph profiles. ./scripts/check.sh generated and api passed. ./scripts/check.sh contracts is blocked by the existing file-size ratchet at sdk/typescript/packages/core/src/types/document.ts (322 lines; limit 300). Its schema, manifest, fixture, and architecture checks…

**Consequences:** Behavior changes for documents that already declare policies.cache: those nodes start reusing results. Feature 24 classifies activating an accepted but inactive field as a behavior change; the release notes call it out, and the Host option nodeCachePolicy: "off" keeps the old behavior for one release. The option is available in the Rust and TypeScript SDKs and defaults to "on". New fields are optional. A lookup adds one provider round trip per cached node; a hit…

**Source:** [`docs/RFC/RFC-LANG-01-node-result-cache-policy.md`](../../RFC/RFC-LANG-01-node-result-cache-policy.md). **Related commit:** ["290977867895"](https://github.com/flektor-io/flektor/commit/290977867895f852fcba1dda6313860e8155f0bc).
