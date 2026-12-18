<a id="bridge-nativo-del-core"></a>
# Native Core bridge

This chapter describes the native Core bridge and the managed Host process executable. TypeScript
`Flektor.create` loads a private Rust Core library into the current consumer process by default.
With `isolation: 'process'`, it starts the packaged `flektor-engine-host` executable instead;
`Flektor.connect` connects to a separately managed Host. Rust uses its native API through the
`Flektor` session and does not use the C ABI; its builder offers the same `in_process` default and
opt-in `Process` mode.

The TypeScript SDK uses the private bridge for in-process Host lifecycle. Rust consumers use the
native Rust API directly. Process mode uses a private, versioned stdin/stdout bootstrap and drain
protocol; it adds no C ABI symbol or ABI version change. Both modes use the same authenticated
loopback client for Host operations.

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

ABI 2.3 keeps the Host lifecycle signatures and adds scoped workflow circuit-breaker control. ABI
2.2 added the test-session functions and accepted a top-level `bootstrap` JSON object alongside
`hostConfig`. The object contains an explicit `project` path and optional `componentCache` and
`offline` values; it is never nested in HostOptions. Rust validates the project before Host
composition and does not search parent directories. The TypeScript SDK resolves the `runtime`
profile for `Flektor.create` and the separate `testing` profile for `TestSession` from packaged
metadata before loading Core. Rust receives normalized bootstrap data and owns later component
resolution.

In TypeScript, importing the package root exports the `Flektor` facade without eagerly loading the
native bridge. The bridge loader is reached by managed `Flektor.create`; `Flektor.connect` uses
the remote client. The ESM and CommonJS root-import smoke runs with Node's native addons disabled,
and the production bundle graph checks eager imports for bridge modules.

## Host-free kernel feature

The kernel is a separate execution surface, not part of this native lifecycle bridge. Rust exposes
the host-free interpreter owned by `flektor-core` through the optional `flektor_sdk::kernel`
feature. There is no separate Rust `flektor-kernel` crate. Its Wasm binding source and the
`@flektor-io/kernel` package source
are present, but the generated kernel Wasm artifact and cross-runtime release evidence are still
pending. It does not load the Core bridge, start a Host, or inherit Host persistence and connector
behavior.

<a id="estado-y-propiedad"></a>
## Status and ownership

| Aspect | Value |
| --- | --- |
| Status | **Internal** (`publish = false`); not public API or a dependency installed by users. |
| Contract | `flektor.core-bridge`, ABI major 2, minor 3 (`flektor_loopback_host_abi_version`, `flektor_loopback_host_info`); its symbols and signatures are in the [native bridge ABI component](../../contracts/1.0.0/native-bridge-abi.json). |
| Rust source | `apps/loopback/src/{ffi.rs,lib.rs}` and canonical header `apps/loopback/include/flektor_loopback_host.h` (maintained by hand). |
| Artifact | `cdylib` from the `flektor-app-loopback` package: `libflektor_host_loopback.dylib`, `libflektor_host_loopback.so`, or `flektor_host_loopback.dll`. |
| Product profile | `runtime` includes Graph, Code, generic component management, PostgreSQL durability, and workflow circuit-breaker control. `testing` adds the engine-backed test-session API to that runtime. `conformance` remains a CI/test profile; the app's development default is `graph`. |
| Separation | The Core lifecycle ABI is independent of the retired, unpublished Code C ABI and the retained Code Wasm binding. |
| Matrix | [`sdk/metadata/inventory/native-host-support.json`](../../sdk/metadata/inventory/native-host-support.json) (schema 6), with embedded archive paths and process executable identity recorded per target/profile. Linux GNU artifacts require glibc 2.28 or newer; macOS publication supports Apple Silicon on macOS 15.0 or newer. |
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
| `int32_t …_start(options, len, out_host, out_error)` | Starts a Host at `127.0.0.1:0`. `options` is UTF-8 JSON (≤ 64 KiB; `NULL` only when `len == 0`); unknown fields are rejected. Blocks until readiness, cancellation, or `startupTimeoutMs` (≤ 300,000 ms; default 30,000). |
| `int32_t …_cancel_start(startup_id, len, out_error)` | Signals an in-progress `startupId` (1–128 UTF-8 bytes); idempotent for unknown or finished IDs. The matching `start` waits for its worker before returning. |
| `int32_t …_endpoint(host, out, out_error)` / `…_token(host, out, out_error)` | Returns caller-owned copies of the endpoint (`http://127.0.0.1:<port>`) and bearer token. Fails if the handle is null or already stopped. |
| `int32_t …_admin_endpoint(host, out, out_error)` / `…_admin_token(host, out, out_error)` | ABI 2.1 additions. Return caller-owned copies of the opt-in admin listener endpoint and its distinct bearer when `hostConfig.admin.enabled` is true; otherwise return status 1. |
| `int32_t flektor_loopback_host_workflow_circuit_breaker(host, request, len, out_response, out_error)` | ABI 2.3 addition. Dispatches a scoped workflow circuit-breaker read or mutation using UTF-8 JSON (≤ 64 KiB); mutations require a principal and a configured Runtime event sink, and emit the principal with the change event. Returned buffers follow the caller-owned rule. |
| `int32_t …_stop(host, deadline_ms, out_error)` | Stops an in-process Host, waiting at most `deadline_ms`; 0 selects the Host's configured `closeTimeoutMs` (30,000 ms by default), and values above 300,000 are rejected. Idempotent. On timeout, returns status 5 while shutdown continues inside the consumer process; it never blocks the thread indefinitely. Process mode does not call this ABI: its supervisor drains the child and force-terminates it at the close deadline. |
| `void …_free(host)` | Stops if needed (using the default deadline) and frees the handle. `NULL` is a no-op. |
| `void …_buffer_free(buffer)` | Frees a returned buffer and sets it to `{NULL, 0}`. `NULL` is a no-op. |
| `int32_t flektor_loopback_test_session_create(options, len, out_session, out_error)` / `…_dispatch(session, request, len, out_response, out_error)` / `void …_free(session)` | ABI 2.2 test-session exports, available in the opt-in test-session build. The opaque session owns a Tokio runtime and volatile engine ports until freed; returned response and error buffers follow the same caller-owned rule. |

**Statuses**: 0 success, 1 invalid argument, 2 startup failure, 3 shutdown failure, 4 contained
panic, 5 timeout. Any nonzero status may include a UTF-8 error buffer. These codes, ABI 2.3, and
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
ABI 2.3 and the opt-in admin, test-session, and workflow circuit-breaker function names.

The bridge version is independent of Flektor's package version. This private bridge already used
major 2 before the first Flektor 1.0 package; the first-party contract keeps that established ABI
line instead of renumbering it to match the product release. Minor 1 adds the optional admin
endpoint and token getters; minor 2 adds opt-in test-session functions; minor 3 adds workflow
circuit-breaker control without changing existing Host signatures or buffer layout.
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
`unavailable`; this gives archive verification and cache failures a stable SDK category.
`NATIVE_BRIDGE_UNSUPPORTED_PLATFORM` is listed with category `validation` and a stable `details.reason`
of `glibc_version` or `macos_version`. Other private `NATIVE_BRIDGE_*` and `HOST_START_*` codes remain
outside the shared error catalog.

<a id="distribucion-y-matriz-de-targets"></a>
<a id="distribución-y-matriz-de-targets"></a>
## Distribution and target matrix

The universal TypeScript SDK includes one native archive for each of seven released targets. Its
manifest maps each archive to three logical profiles (21 target/profile entries). Schema 6 records
the target/profile pair, package-relative archive path, byte length, SHA-256 digest, runtime version,
source revision, library name, artifact capabilities, and selected-profile capabilities. The
artifact identity also records the process Host filename, byte length, SHA-256, and private protocol
version. The release produces seven verified ZIP assets, each containing the library and process
Host executable, provenance, license, and third-party notices. All three profiles include
`workflow-circuit-breaker-control`; `testing` adds its test-session capability, while `service` adds
the in-process providers and OTLP. The `testing` profile does not expose the process Host to callers.
SDK startup reads the embedded package archive and makes no runtime network request.
Release CI builds Linux GNU artifacts on a manylinux 2.28 baseline and rejects any library or process
Host that requires a newer `GLIBC_*` symbol version. It attests the executable and library separately,
verifies their digests against the runtime archive manifest, and attests the packaged release artifacts.
`scripts/release/package_native_hosts.py` creates the release assets, private build/staging packages,
and SDK manifest from the release build matrix. The SDK manifest uses package-relative paths; a
separate release manifest may carry URLs for GitHub release assets. `generate_third_party_notices.py`
collects one notice set per target.

| SDK | Packaging | Loader |
| --- | --- | --- |
| Rust | `flektor-sdk`; the application supplies the target-specific `flektor-engine-host` alongside its executable or sets `FLEKTOR_ENGINE_HOST_BIN` for `Isolation::Process` | Native Rust API; no C ABI loader |
| TypeScript | The universal SDK tarball embeds seven verified native archives and their notices, mapped to 21 logical target/profile entries; seven private runtime packages are build/staging inputs only. | `koffi` for `in_process`; Node child processes for `process` |

Imports and remote `connect` do not load Core. Local creation selects the current process target and
requested profile, then verifies and caches the archive before use. An explicitly configured
`FLEKTOR_NATIVE_RUNTIME_ASSET_DIR` selects local staged assets on a cache miss; otherwise the SDK
uses the embedded package archive. A selected staging failure returns a typed error without falling
back. Linux below glibc 2.28 and macOS below 15.0 are rejected before runtime preparation.
`TestSession` selects the `testing` profile. The SDK verifies the archive, library, and any process
executable before atomically publishing them to a digest-keyed cache. A cold offline cache works from
the embedded archive without network access. The SDK source revision need not equal the compatible
runtime revision; each artifact must match its own release metadata before startup. An unavailable
requested process executable is a typed startup failure; the SDK never changes isolation mode
automatically.

| Target | Runner | Status |
| --- | --- | --- |
| `aarch64-apple-darwin` | `macos-15` | The release matrix builds the declared profiles; package-level smoke is subject to loopback permission in the test environment. |
| `x86_64/aarch64-unknown-linux-gnu`, `x86_64/aarch64-pc-windows-msvc` | see matrix | GNU builds use the glibc 2.28 container and symbol-version gate; the workflow builds declared profiles and runs native lifecycle tests and package smoke. |
| `x86_64-unknown-linux-musl` | `ubuntu-24.04` with Alpine | CI is configured to build and run lifecycle tests in Alpine, then install the SDK in `node:22.17.0-alpine`. Local x86-64 build, lifecycle, and consumer smoke passed on 2026-12-03; exact-SHA CI remains pending. |
| `aarch64-unknown-linux-musl` | `ubuntu-24.04-arm` with Alpine | CI is configured to build and run lifecycle tests in Alpine, then install the SDK in `node:22.17.0-alpine`. Local ARM64 build, lifecycle, and consumer smoke passed on 2026-12-03; exact-SHA CI remains pending. |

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
- The release matrix lists seven publication targets: macOS 15 on Apple Silicon, Linux with glibc
  2.28 on x86_64 and aarch64, Alpine/musl on x86_64 and aarch64, Windows Server 2025 on x86_64, and
  Windows 11 ARM on aarch64. macOS Intel is excluded from the first registry release. Exact-SHA
  consumer evidence on the oldest Linux distributions remains a release CI gate.
  Linux target selection uses the process libc and rejects an unrecognized Linux loader.
- Local package staging records the checked-out `HEAD`; it does not fingerprint unrelated dirty
  worktree changes. Release builds set the source revision from the release commit.
