# EMB-01: In-process transport for embedded Hosts

**Outcome:** Implemented.

**Context:** Flektor::create in in_process mode starts a Host that the SDK reaches through an authenticated loopback protocol. Each call pays serialization, a socket round trip, and an authentication check, and the mode needs an environment that permits loopback listeners. Serving the same service implementation over an in-memory channel keeps one semantic path and removes the socket.

**Decision:** implemented 2026-12-13 (WP1–WP4). A Rust in_process session now serves its Host in memory by default through the same Connect-JSON gateway and gRPC services, with the same bearer-token authentication; SessionTransport::Loopback keeps the listeners. The measurement record shows about 0.27 ms and 29 KB to 35 KB saved per call. Exact-SHA CI evidence remains pending.

**Evidence:** Validation run locally: SDK lib, integration, and doctest targets with all features (488 passed, 3 ignored), including a parity test that compares results, snapshots, and event frames over both transports; flektor-host lib tests; clippy with -D warnings for the SDK, Host, and loopback packages. The out-of-workspace external-session-consumer smoke test was updated but already failed to compile before this change (StartOptions struct literals), so it was not run. The parity test first showed that both transports ended ExecutionHandle::events() with EVENT_STREAM_FAILED: the Host's SSE watch route serialized the Rust protobuf type with serde ({"event":{"Terminal":…}}) instead of the documented Connect JSON ({"terminal":…}), so…

**Consequences:** Additive option; default change for in_process documented in feature 28.

**Source:** [`docs/RFC/RFC-EMB-01-in-process-transport.md`](../../RFC/RFC-EMB-01-in-process-transport.md). **Related commit:** ["453ead07ce07"](https://github.com/flektor-io/flektor/commit/453ead07ce074e6dd9517fa37b0316c91217bcfd).
