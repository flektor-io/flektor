# SDK-00: SDK surface and first-run experience

**Outcome:** Implemented.

**Context:** The session shape is already the same in both SDKs, and both treat a failed workflow as an outcome. The differences are at the edges. Rust parses a document with Document::parse and returns a Report that the quickstart must stringify; TypeScript has Workflow.fromYAML, fromJSON, parse, and create. The two ExecutionResult types carry different fields and both use an untyped string for status. The error catalog has a recommendedAction for 312 codes that the TypeScript error object does not expose, and…

**Decision:** implemented 2026-11-21 (WPs 1–7). Both SDKs now share the Workflow entry points and result shape, generated closed execution statuses, actionable error accessors, and the native runtime preparation command. Rust and TypeScript external quickstarts pass; Rust API snapshots, the SDK feature matrix, 250 SDK library tests, 9 external session-consumer tests, and documentation checks pass locally. The assembled Rust consumer also compiles and runs with PROTOC=/nonexistent.

**Evidence:** switch (result.status) { case 'succeeded': console.log(result.output); break; case 'failed': console.error(result.error); break; default: console.error(unexpected status ${result.status}); } await app.close(); `

**Consequences:** Renames and removes public items in both SDKs, changes result types, adds error accessors and a details schema, changes the packaged crate contents, and updates the API baselines. All are acceptable before publication and impossible to do cleanly after it. Generated error text adds a static table to each SDK; measure its size against the footprint budget.

**Source:** [`docs/RFC/RFC-SDK-00-sdk-surface-and-first-run.md`](../../RFC/RFC-SDK-00-sdk-surface-and-first-run.md). **Related commit:** ["dee29610b693"](https://github.com/flektor-io/flektor/commit/dee29610b6935f590f6e91f407793ba8fbbdfd95).
