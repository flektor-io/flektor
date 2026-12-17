# SDK-08: Per-platform npm packages and a glibc 2.28 floor for the TypeScript runtime

**Outcome:** Implemented.

**Context:** **Owner decision (2026-11-29):** distribute the native runtime as per-platform npm packages selected through optionalDependencies, and build the Linux runtime against **glibc 2.28** instead of 2.39.

**Decision:** Complete 2026-12-04. WPs 1–5 are implemented and locally validated. Exact-SHA platform consumer evidence remains a release gate under REL-00 H30/V2. The per-platform npm distribution decision is superseded before first publication by SDK-11; SDK-08's glibc/macOS floors, target checks, bridge identity, and archive verification remain in force.

**Evidence:** **WP1:** GNU Linux release builds use the PyPA manylinux 2.28 images for x86_64 and aarch64. Release CI checks the required GLIBC_* symbol versions of both the bridge and process Host. The focused checker suite has four passing tests. **WP2:** Seven target packages are declared as optional SDK dependencies. The loader selects the installed target package first, verifies its archive against the manifest and SHA-256, then uses the existing verified download fallback unless FLEKTOR_DISABLE_NATIVE_RUNTIME_DOWNLOAD=1 is set. **WP3:** The SDK rejects glibc below 2.28 and macOS below 15 before runtime preparation with NATIVE_BRIDGE_UNSUPPORTED_PLATFORM and stable details.reason values. **WP4:** The support inventory, release…

**Consequences:** Install behavior changes before the first release. No runtime download on supported package managers.

**Source:** [`docs/RFC/RFC-SDK-08-typescript-native-runtime-packages.md`](../../RFC/RFC-SDK-08-typescript-native-runtime-packages.md). **Related commit:** ["dee29610b693"](https://github.com/flektor-io/flektor/commit/dee29610b6935f590f6e91f407793ba8fbbdfd95).
