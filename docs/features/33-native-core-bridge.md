<a id="bridge-nativo-del-core"></a>
# Native Core bridge

This chapter describes the native Core bridge and the managed Host process executable. TypeScript
`Flektor.create` loads a private Rust Core library into the current consumer process by default.
With `isolation: 'process'`, the TypeScript SDK starts the packaged `flektor-process-host` launcher;
`Flektor.connect` connects to a separately managed Host. Rust uses its native API through the
`Flektor` session and does not use the C ABI; its builder offers the same `in_process` default and
opt-in `Process` mode.

The TypeScript SDK uses the private bridge for in-process Host lifecycle. Rust consumers use the
native Rust API directly. Process mode uses the same private, versioned stdin/stdout bootstrap and
drain protocol; ABI 2.4 adds the bridge entry point used by the thin process launcher. Both modes
use the same authenticated loopback client for Host operations.

`Flektor.create({ hostOperators })` places descriptor-only host operator metadata in the existing
bounded `hostConfig` startup JSON. The handler stays in TypeScript and receives authenticated
invocations over the already-running PortBridge. This uses the existing startup-options and
PortBridge v1 contracts; it adds no C symbol, layout, or ABI version change. The SDK and Rust app
enforce the 32 KiB aggregate descriptor limit, 8 KiB per descriptor, and 32-operator cap before
registration.

The bridge can also return the opt-in Host administration endpoint and its separate bearer. The
admin listener is created only when `hostConfig.admin.enabled` is true; its endpoint and token are
available through the managed session's `admin` surface. Execution credentials do not authorize
administrative operations.

ABI 2.3 adds scoped workflow circuit-breaker control, and ABI 2.4 adds the managed process Host
entry point without changing the process protocol. ABI 2.2 added the test-session functions and accepted a top-level `bootstrap` JSON object alongside
`hostConfig`. The object contains an explicit `project` path and optional `componentCache` and
`offline` values; it is never nested in HostOptions. Rust validates the project before Host
composition and does not search parent directories. The TypeScript SDK resolves the `runtime`
profile for `Flektor.create` and the separate `testing` profile for `TestSession` from packaged
metadata before loading Core. Rust receives normalized bootstrap data and owns later component
resolution, activation, and shutdown. The top-level `bundledConnectors` array carries the names and
settings of the connectors that the application selected; the Host builds their profile and rejects
the array together with `hostConfig.connectorProfile`.

In TypeScript, importing the package root exports the `Flektor` facade without eagerly loading the
native bridge. The bridge loader is reached by managed `Flektor.create`; `Flektor.connect` uses
the remote client. The ESM and CommonJS root-import smoke runs with Node's native addons disabled,
and the production bundle graph checks eager imports for bridge modules.

## Host-free kernel feature

The kernel is a separate execution surface, not part of this native lifecycle bridge. Rust exposes
the host-free interpreter owned by `flektor-core` through the optional `flektor_sdk::kernel`
feature. There is no separate Rust `flektor-kernel` crate. Its TypeScript Wasm binding and internal
workspace package remain in the source tree. The public host-free API ships at
`@flektor-io/sdk/kernel`; the implementation package stays private.
It does not load the Core bridge, start a Host, or inherit Host persistence and connector behavior.

<a id="estado-y-propiedad"></a>
## Status and ownership

| Aspect | Value |
| --- | --- |
| Status | **Internal** (`publish = false`); not public API or a dependency installed by users. |
| Contract | `flektor.core-bridge`, ABI major 2, minor 4 (`flektor_loopback_host_abi_version`, `flektor_loopback_host_info`); its symbols and signatures are in the [native bridge ABI component](../../contracts/1.0.0/native-bridge-abi.json). |
| Rust source | `apps/loopback/src/{ffi.rs,lib.rs}`, `apps/process-launcher/src/loader.rs`, and canonical header `apps/loopback/include/flektor_loopback_host.h` (maintained by hand). |
| Artifact | `cdylib` from the `flektor-app-loopback` package: `libflektor_host_loopback.dylib`, `libflektor_host_loopback.so`, or `flektor_host_loopback.dll`. |
| Product profile | `runtime` includes Graph, Code, generic component management, PostgreSQL durability, and workflow circuit-breaker control. `testing` adds the engine-backed test-session API to that runtime. `conformance` remains a CI/test profile; the app's development default is `graph`. |
| Separation | The Core lifecycle ABI is independent of the retired, unpublished Code C ABI and the retained Code Wasm binding. |
| Matrix | [`sdk/metadata/inventory/native-host-support.json`](../../sdk/metadata/inventory/native-host-support.json) (bridge manifest schema 6), with payload paths and process launcher identity recorded per target/profile. Linux GNU artifacts require glibc 2.28 or newer; macOS publication supports Apple Silicon on macOS 15.0 or newer. |
| Shared fixtures | [`sdk/metadata/conformance/native-bridge-conformance.json`](../../sdk/metadata/conformance/native-bridge-conformance.json) and [`host-admin-conformance.json`](../../contracts/1.0.0/fixtures/host-admin-conformance.json). |

The in-process bridge **starts, exposes `endpoint`/`token`, cancels startup, and stops** a Rust Host. The
logical `testing` profile exposes the opt-in ABI that creates and drives an engine-backed session with
volatile stores and a manual clock; the logical `runtime` profile excludes that capability even
though the shared universal artifact compiles it. The SDK verifies the selected profile's capability
list, and the Host rejects service-only connectors, decimal expressions, and OTLP telemetry when the
runtime profile is selected. Durable semantics (replay, scheduling, persistence, idempotency, fencing,
durable cancellation, and canonical errors)
remain in the Rust Core. TypeScript communicates with a managed Host through the same remote client used by `connect/remote`, over a bearer-authenticated
`127.0.0.1` socket. The managed process executable returns the same endpoint and token to the SDK
over its private startup protocol, then uses the same client connection. TypeScript `create/local`
and `connect/remote` share the engine protocol; local process mode adds child supervision, and
application-defined handlers remain in the parent through PortBridge (see *Equivalence and evidence*).

<a id="contrato-abi-v2"></a>
## ABI v2 contract

All functions are safe to call from any thread; each contains panics at the boundary
(`ffi_guard` → status 4 and error buffer).

| Function | Summary |
| --- | --- |
| `uint32_t flektor_loopback_host_abi_version(void)` | ABI major version (2). |
| `int32_t …_info(out_info, out_error)` | Returns JSON containing `bridge`, `abiVersion`, `abiMinor`, `contractVersion`, `sdkVersion`, `hostVersion`, `sourceRevision`, `targetTriple`, compiled `profile` and `capabilities`, and `maxOptionsBytes`. The SDK checks this identity before startup. |
| `int32_t flektor_loopback_process_host_run(out_error)` | ABI 2.4 addition. Runs the managed process Host over inherited stdin and stdout using the unchanged `flektor.loopback-host.v1` protocol. The caller owns any returned error buffer until `buffer_free`. |
| `int32_t …_start(options, len, out_host, out_error)` | Starts a Host at `127.0.0.1:0`. `options` is UTF-8 JSON (≤ 64 KiB; `NULL` only when `len == 0`); unknown fields are rejected. Blocks until readiness, cancellation, or `startupTimeoutMs` (≤ 300,000 ms; default 30,000). |
| `int32_t …_cancel_start(startup_id, len, out_error)` | Signals an in-progress `startupId` (1–128 UTF-8 bytes); idempotent for unknown or finished IDs. The matching `start` waits for its worker before returning. |
| `int32_t …_endpoint(host, out, out_error)` / `…_token(host, out, out_error)` | Returns caller-owned copies of the endpoint (`http://127.0.0.1:<port>`) and bearer token. Fails if the handle is null or already stopped. |
| `int32_t …_admin_endpoint(host, out, out_error)` / `…_admin_token(host, out, out_error)` | ABI 2.1 additions. Return caller-owned copies of the opt-in admin listener endpoint and its distinct bearer when `hostConfig.admin.enabled` is true; otherwise return status 1. |
| `int32_t flektor_loopback_host_workflow_circuit_breaker(host, request, len, out_response, out_error)` | ABI 2.3 addition. Dispatches a scoped workflow circuit-breaker read or mutation using UTF-8 JSON (≤ 64 KiB); mutations require a principal and a configured Runtime event sink, and emit the principal with the change event. Returned buffers follow the caller-owned rule. |
| `int32_t flektor_loopback_process_host_run(out_error)` | ABI 2.4 addition. Runs the managed process Host over inherited stdin/stdout, contains panics, and returns any error in a caller-owned buffer released with `buffer_free`. |
| `int32_t …_stop(host, deadline_ms, out_error)` | Stops an in-process Host, waiting at most `deadline_ms`; 0 selects the Host's configured `closeTimeoutMs` (30,000 ms by default), and values above 300,000 are rejected. Idempotent. On timeout, returns status 5 while shutdown continues inside the consumer process; it never blocks the thread indefinitely. Process mode does not call this ABI: its supervisor drains the child and force-terminates it at the close deadline. |
| `void …_free(host)` | Stops if needed (using the default deadline) and frees the handle. `NULL` is a no-op. |
| `void …_buffer_free(buffer)` | Frees a returned buffer and sets it to `{NULL, 0}`. `NULL` is a no-op. |
| `int32_t flektor_loopback_test_session_create(options, len, out_session, out_error)` / `…_dispatch(session, request, len, out_response, out_error)` / `void …_free(session)` | ABI 2.2 test-session exports, available in the opt-in test-session build. The opaque session owns a Tokio runtime and volatile engine ports until freed; returned response and error buffers follow the same caller-owned rule. |

**Statuses**: 0 success, 1 invalid argument, 2 startup failure, 3 shutdown failure, 4 contained
panic, 5 timeout. Any nonzero status may include a UTF-8 error buffer. These codes, ABI 2.4, and
option/startup/shutdown limits come from `contracts/1.0.0/limits.json`
(`components.limits`); SDKs import them from the generated module, and Rust checks against the same
file.

**Ownership**: Rust allocates output buffers, which belong to the caller until `buffer_free` (exactly
once); the handle is opaque, unique, and caller-owned until `free`; no borrowed pointers outlive a
call. After `stop`, the handle remains valid for repeated `stop`/`free` calls, but reads fail with
status 1. A freed handle cannot be reused (SDK wrappers prevent this with a lock and a `stopped`
flag).

The doc-hidden Rust `BridgeSession` and `BridgeInfo` wrappers live in the FFI owner for integration
tests. They call the exported ABI functions directly, copy returned data, release each native buffer
once, and free the opaque handle when the session is dropped. The lifecycle integration target uses
only this safe API; invalid-pointer cases stay in `ffi.rs`. These wrappers do not alter the bridge ABI or
form part of the supported Rust SDK surface.

**Concurrency**: distinct handles are independent (tested with 3–4 simultaneous Hosts); operations
on one handle are serialized by a `Mutex`. `start` and `stop` block, so the TypeScript SDK runs them
outside the event loop with `koffi`'s asynchronous calls. Rust uses its native API directly.

**Cancellation and deadlines**: TypeScript startup uses `startupId`/`startupTimeoutMs`; the SDK
PortBridge remains responsive while the Host starts. Shutdown uses `deadline_ms`.

**Versioning**: any breaking change increments the ABI major; compatible additions increment the
minor. SDKs accept a library whose minor version is at least the minor they require and reject a
different ABI major (`NATIVE_BRIDGE_ABI_INCOMPATIBLE`). The shared native bridge fixture records
ABI 2.4 and the opt-in admin, test-session, workflow circuit-breaker, and managed process Host function names.

The bridge version is independent of Flektor's package version. This private bridge already used
major 2 before the first Flektor package; the first-party contract keeps that established ABI
line instead of renumbering it to match the product release. Minor 1 adds the optional admin
endpoint and token getters; minor 2 adds opt-in test-session functions; minor 3 adds workflow
circuit-breaker control; minor 4 adds the process Host entry point without changing existing Host
signatures or buffer layout.
`flektor-app-loopback` is not a separately published package, and the repository defines no public
ABI 1.x compatibility promise.

<a id="errores-tipados-sin-fallback"></a>
## Typed errors (no fallback)

The TypeScript SDK reports stable native bridge and managed-process errors. It does not silently
change the requested isolation mode or switch to remote execution. Rust uses its native API directly.

| Condition | Code |
| --- | --- |
| Linux glibc below 2.28 or macOS below 15.0 | `NATIVE_BRIDGE_UNSUPPORTED_PLATFORM` |
| Unsupported target (architecture, OS, or unrecognized Linux libc) | `NATIVE_BRIDGE_TARGET_UNSUPPORTED` |
| Missing, duplicated, or corrupt library (length/SHA-256), or invalid asset path | `NATIVE_BRIDGE_LIBRARY_MISSING` |
| Mismatched `bridge`/schema/ABI (manifest or library) | `NATIVE_BRIDGE_ABI_INCOMPATIBLE` |
| Mismatched runtime version, contract, target, profile, or runtime provenance | `NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE` |
| Invalid options, exceeded limit, or initialization failure | `HOST_START_FAILED` |
| Startup timeout | `HOST_START_TIMEOUT` |
| Startup cancellation | TypeScript `HOST_START_CANCELLED` |
| Requested process executable unavailable, invalid readiness, startup timeout, or exit before readiness | Rust: typed `FlektorError::Host`; TypeScript: `HOST_START_FAILED`. The SDK does not fall back to `in_process`. |
| In-process shutdown timeout/failure | `HOST_STOP_TIMEOUT` / `HOST_STOP_FAILED` (TypeScript: `EMBEDDED_SHUTDOWN_TIMEOUT` / `EMBEDDED_SHUTDOWN_FAILED`). |
| Process child exits after readiness | The existing managed-session client reports its typed transport error. |
| Process child exits unsuccessfully during close, or does not exit before the close deadline | Rust: typed `FlektorError::Host`; TypeScript: `HOST_START_FAILED`. The SDK force-terminates the child after the graceful deadline. |

`NATIVE_BRIDGE_LIBRARY_MISSING` is listed in `contracts/1.0.0/errors.json` with category
`unavailable`; this gives payload verification and cache failures a stable SDK category.
If the optional target runtime package was omitted at install, local startup reports
`NATIVE_BRIDGE_LIBRARY_MISSING` with `details.reason: runtime_package_missing`; reinstalling the
optional dependency or selecting a local staging directory resolves it.
`NATIVE_BRIDGE_UNSUPPORTED_PLATFORM` is listed with category `validation` and a stable `details.reason`
of `glibc_version` or `macos_version`. Other private `NATIVE_BRIDGE_*` and `HOST_START_*` codes remain
outside the shared error catalog.

<a id="distribucion-y-matriz-de-targets"></a>
<a id="distribución-y-matriz-de-targets"></a>
## Distribution and target matrix

The TypeScript SDK package embeds a compact manifest; six public target-specific runtime packages hold
the Brotli-compressed native payload files. The SDK manifest maps the six released targets to three
logical profiles (18 target/profile entries). Schema 7 records compressed and uncompressed lengths and
SHA-256 digests for each library and process Host file, plus digests for the bridge manifest and
provenance. The artifact identity also records the process Host filename, byte length, SHA-256, and
private protocol version. Each runtime package contains one target's payload and manifest. The release
still produces six verified schema 6 ZIP assets, each containing the library and process Host
executable, provenance, license, and third-party notices. All three profiles include
`workflow-circuit-breaker-control`; `testing` adds its test-session capability, while `service` adds
the in-process providers and OTLP. The `testing` profile does not expose the process Host to callers.
SDK startup resolves the exact optional runtime package for the current target, verifies its payload
against the SDK-pinned digests, and makes no runtime network request. An explicitly configured staging
directory takes precedence. The ZIP release assets and `native-host-manifest.json` remain unchanged.
The manual 0.1.0 release builds all four Linux targets in Docker on the M5: GNU artifacts use the
manylinux 2.28 images and musl artifacts use Alpine. It rejects GNU libraries or process Hosts that
require a newer `GLIBC_*` symbol version, verifies package digests against the runtime archive
manifest and signed release inventory, and smokes each Linux target in its matching container. That
procedure is the fallback of the [release workflow](../releasing/0.1.0-release-guide.md).
`scripts/release/package_native_hosts.py` creates the release assets, target runtime packages, and
SDK manifest from the release build matrix. The SDK manifest uses package-relative paths; a
separate release manifest may carry URLs for GitHub release assets. `generate_third_party_notices.py`
collects one notice set per target.

| SDK | Packaging | Loader |
| --- | --- | --- |
| Rust | `flektor-sdk`; the application supplies the target-specific `flektor-engine-host` alongside its executable or sets `FLEKTOR_ENGINE_HOST_BIN` for `Isolation::Process` | Native Rust API; no C ABI loader |
| TypeScript | The SDK tarball contains the native manifest; six public runtime packages are exact-version optional dependencies for 18 logical target/profile entries. | `koffi` for `in_process`; `flektor-process-host` loads the adjacent bridge library for `process` |

Imports and remote `connect` do not load Core. Local creation selects the current process target and
requested profile, then verifies compressed and uncompressed digests and caches the files before use.
An explicitly configured `FLEKTOR_NATIVE_RUNTIME_ASSET_DIR` selects local staged payload files on a cache miss; otherwise the SDK
resolves the target's installed runtime package. A selected staging failure returns a typed error without falling
back. Linux below glibc 2.28 and macOS below 15.0 are rejected before runtime preparation.
`TestSession` selects the `testing` profile. The SDK verifies compressed and uncompressed payload
digests before atomically publishing the library and process launcher to one digest-keyed cache
directory. A cold cache uses the installed runtime package without network access. The SDK source revision need not equal the compatible
runtime revision; each artifact must match its own release metadata before startup. An unavailable
requested process executable is a typed startup failure; the SDK never changes isolation mode
automatically.

| Target | Runner | Status |
| --- | --- | --- |
| `aarch64-apple-darwin` | `macos-15` | The release matrix builds the declared profiles; package-level smoke is subject to loopback permission in the test environment. |
| `x86_64-unknown-linux-gnu` | `quay.io/pypa/manylinux_2_28_x86_64` | Build and test in the glibc 2.28 Docker image; check symbol versions against the 2.28 floor. |
| `aarch64-unknown-linux-gnu` | `quay.io/pypa/manylinux_2_28_aarch64` | Build and test natively in the arm64 Docker image; check symbol versions against the 2.28 floor. |
| `x86_64-unknown-linux-musl` | `rust:1.100.1-alpine` (`linux/amd64`) | Build and test in Alpine Docker; smoke with Node Alpine. |
| `aarch64-unknown-linux-musl` | `rust:1.100.1-alpine` (`linux/arm64`) | Build and test natively in Alpine Docker; smoke with Node Alpine. |
| `x86_64-pc-windows-msvc` | Windows 11 x64 PC | Build and run the installed-package smoke on the owner's Windows PC. |

In `in_process` mode, packaging verifies the manifest once per process: the library is loaded once
and cannot be unloaded, so rereading it and recalculating SHA-256 on every `start` only added about
10 ms. `process` mode verifies and caches the executable by its release digest before spawning it.

<a id="prototipo-y-decisión-de-tecnología"></a>
## Native implementation and technology choice

The bridge uses one audited C ABI and native loaders. The selection criteria were safety (no
user-facing `unsafe`), tooling, async/concurrency, and maintenance and distribution cost.

| Option | Result |
| --- | --- |
| **Private C ABI + `koffi`** | One audited Rust boundary with `catch_unwind`; TypeScript calls blocking lifecycle functions asynchronously outside the event loop. |
| Node native addon | Rejected because it ties the package to a Node ABI and adds target-specific artifacts. |
| `bun:ffi` | Rejected: Bun only; the npm package targets Node ≥ 22.13. |

The header was not generated with `cbindgen`: the contract is eight stable functions with C and
lifecycle tests; adding a generator would not reduce risk.

<a id="medicion-frente-al-create-local-anterior"></a>
<a id="medición-frente-al-createlocal-anterior"></a>
## Validation

The Rust and TypeScript SDK tests verify process startup, operation through the authenticated
endpoint, graceful close, startup cancellation, invalid readiness, and typed child failure. A
loopback integration test verifies that closing the parent pipe drains the child. Native archive
tests verify the process executable's length, hash, protocol metadata, and executable permission.
The shared conformance fixture continues to record the unchanged C ABI. Release CI runs the full
target matrix; local validation is limited to the host runner. The Rust quality workflow also runs
the socket-free FFI buffer and handle tests under nightly Miri; tests that start sockets or threads
are excluded from that interpreter run. Rust benchmark binaries are manual diagnostics and do not
define a universal latency target.

<a id="equivalencia-y-evidencia"></a>
## Equivalence and evidence

Both managed modes use the same Host contract and the same SDK worker client. The TypeScript SDK and
process mode reach it through loopback listeners; a Rust `in_process` session reaches it in memory
unless the builder selects `SessionTransport::Loopback`.
The TypeScript process integration scenario registers and runs a workflow whose
`defineHostOperator` handler executes through the parent application's PortBridge. This verifies
the callback boundary as well as workflow equivalence. The Rust process integration test queries
runtime safety status before closing the child; the pipe-close test verifies the parent-lifetime
link. These focused tests do not establish performance guarantees or isolate application-owned
callbacks.

The managed Host retains the same `Graph`, `Code`, component-manager, and PostgreSQL capability
set in either mode. Graph and Code execution, Host-owned persistence, and package supervision run in
the Host process. Configured native plugin operators use their existing sidecar execution policy;
remote adapter services remain remote. Local adapter service processes are not supported. In
TypeScript process mode, `defineHostOperator` callbacks and their credentials remain in the parent
application.

The runtime profile dependency and unsafe-boundary inventory is
[`native-host-dependency-inventory.json`](../../sdk/metadata/inventory/native-host-dependency-inventory.json).
It records the locked Cargo graph command, first-party in-process owners, sidecar and callback
boundaries, and identified native/unsafe dependency packages. The inventory is not a source-level
unsafe audit of third-party crates.

One pre-universal-package warm-cache observation of a single macOS arm64 runtime archive on macOS
27.0.1, Rust 1.97.1, and Bun 1.4.0 measured four
serial create calls per mode. Median `Flektor.create` time was 44.7 ms in-process and 46.9 ms in
process mode. After one second idle, `ps` reported 392.7 MiB RSS for the in-process Bun parent; in
process mode it reported 222.8 MiB for the Bun parent and 23.8 MiB for the Host child (246.6 MiB
combined RSS). These values include the Bun process baseline and are one local observation, not a
release p50, physical-memory sum, or capacity guarantee. The measured arm64 runtime ZIP was
40,599,227 bytes and 40,489,889 bytes after gzip, below the existing 64 MiB gzip ceiling; it
contained a 52,731,664-byte bridge library and a 50,249,712-byte process Host executable.

<a id="limites-actuales"></a>
<a id="límites-actuales"></a>
## Current limits

- ABI v2 handles **lifecycle**: registration, execution start/query, durable cancellation, and
  events use the existing authenticated loopback endpoint, not direct FFI calls. The ABI has no
  `event stream`, so it defines no FFI backpressure (worker-stream credits remain part of the
  protocol).
- The process accepts at most four active or starting Hosts. Repeated startup cancellation is
  coalesced to one notification per registered startup ID; a fifth start fails with the existing
  invalid-argument status without blocking, and stop/cancellation releases capacity. The shared
  value is in [`limits.json`](../../contracts/1.0.0/limits.json).
- The 0.1.0 release matrix lists six publication targets: macOS arm64, Linux x64 and arm64 GNU,
  Linux x64 and arm64 musl, and Windows x64 MSVC. macOS Intel and Windows ARM64 local Host startup
  return `NATIVE_BRIDGE_TARGET_UNSUPPORTED`; remote `Flektor.connect` remains available. The
  release workflow collects the build and consumer-smoke evidence for each target. Linux target selection uses process
  architecture, libc, and loader and rejects an unrecognized Linux loader.
- Local package staging records the checked-out `HEAD`; it does not fingerprint unrelated dirty
  worktree changes. Release builds set the source revision from the release commit.
