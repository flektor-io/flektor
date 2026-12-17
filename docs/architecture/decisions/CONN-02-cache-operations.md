# CONN-02: Cache connector operations

**Outcome:** Implemented.

**Context:** The cache connector supports get, set, delete, exists, get_or_set, cache_aside, and cache over Redis string keys. This RFC adds bounded atomic counters, conditional writes, batch access, lifetime operations, namespace invalidation, negative caching, and stale-while-refresh.

**Decision:** Implemented (2026-11-24). Focused, standalone Redis, and Redis Cluster evidence is recorded below; the clean B35-B37 benchmark session is linked under WP8. Exact-SHA CI remains pending.

**Evidence:** PATH="/Users/dylanbarbona/.local/bin:$PATH" ./scripts/check.sh contracts passed bundle, fixture (32 tests), runtime (1 test), and C ABI documentation (11 tests) checks, then stopped at the existing TypeScript file-size guard: sdk/typescript/packages/authoring/src/harness.ts is 521 lines against the 300-line limit. ./scripts/check.sh dependencies is blocked by existing RustSec findings for unmaintained chrono (RUSTSEC-2026-0543) and vulnerable wasmtime (RUSTSEC-2026-0573); neither is introduced by CONN-02. ./scripts/check.sh msrv confirms Rust 1.95.0 and assembles both public SDKs, and its focused workspace compile reaches the Cache packages. The workspace tests stop on existing Host and SDK test type errors; the installed-consumer smoke stops on the existing hostConfig.queue.capacity configuration mismatch. python3 scripts/internal/check_error_messages.py reports existing…

**Consequences:** Additive operations and schema entries; existing operations and the stored format are unchanged. Counters use a separate key namespace. Batch operations reduce round trips and are bounded so they cannot occupy a binding.

**Source:** [`docs/RFC/RFC-CONN-02-cache-operations.md`](../../RFC/RFC-CONN-02-cache-operations.md). **Related commit:** ["81e7c8165dd2"](https://github.com/flektor-io/flektor/commit/81e7c8165dd21b917c89d9a48a205dbc25e5f532).
