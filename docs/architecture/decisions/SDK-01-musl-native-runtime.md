# SDK-01: Linux musl native runtime for the TypeScript SDK

**Outcome:** Implemented.

**Context:** Flektor.create loads a private Rust cdylib into the Node process through koffi. The support matrix lists six targets and none is musl. targetTripleForCurrentProcess returns NATIVE_BRIDGE_TARGET_UNSUPPORTED when Linux is not glibc, so a consumer on node:*-alpine cannot use the local Host.

**Decision:** Implementation complete (WPs 0–4; code commit 31701b3e; closed 2026-12-04). Local x86-64 and ARM64 Alpine builds, lifecycle suites, and installed-SDK smokes passed. Exact-SHA release-matrix validation for both targets remains pending. The owner explicitly deferred WP5's same-hardware PERF-00 comparison until performance work resumes; this RFC makes no performance-parity, capacity, or production-load recommendation.

**Evidence:** The ARM64 build and smoke ran natively on an ARM64 development host in Alpine with Rust 1.97.1. The bridge_lifecycle test binary linked successfully with FLEKTOR_CARGO_BUILD_JOBS=1 after the four-job attempt was OOM-killed; all 8 tests passed. The bridge release build took 13 min 9 s and produced a 42 MiB libflektor_host_loopback.so; the process Host build took 16 min 54 s and produced a 50 MiB flektor-engine-host. In node:22.17.0-alpine, ldd resolved both artifacts to /lib/ld-musl-aarch64.so.1 and /usr/lib/libgcc_s.so.1. The installed npm tarball loaded through koffi, registered and ran a core.end workflow, and reported target=aarch64-unknown-linux-musl, ABI 2, SDK 1.0.0, and bridge flektor.core-bridge.

**Consequences:** The bridge ABI and manifest schema do not change. The native-host support file gains two targets; review it under feature 24 as a published inventory. The npm package metadata lists two more runtime archives, which the SDK downloads only on a matching process. musl's allocator behaves differently under multithreaded allocation, so the runtime must be measured before it is recommended for production load.

**Source:** [`docs/RFC/RFC-SDK-01-musl-native-runtime.md`](../../RFC/RFC-SDK-01-musl-native-runtime.md). **Related commit:** ["31701b3e6de5"](https://github.com/flektor-io/flektor/commit/31701b3e6de50eb79ad0667eaa2a7dfc7dd62f6e).
