# Plugin host

`flektor-host` owns private support for running neutral connector packages in gRPC sidecars or
Wasmtime components. The `plugin-host` and `plugin-wasm` features enable these modules; provider-
specific operators and package installation remain separate responsibilities.

## Internal structure

- `protocol` defines bounded, transport-neutral request, response, event, and error forms used by
  the host adapters.
- `server` exposes package handlers through the sidecar gRPC service and launch helpers.
- `tonic_transport` implements the loopback sidecar client used by the plugin runtime.
- `supervisor` owns process configuration, checksum verification, restart policy, readiness,
  environment filtering, and host-side secret/capability mediation; Linux process enforcement
  lives in the private plugin SDK sandbox implementation at `plugins/api/src/sandbox_linux.rs`;
  `supervisor/authorization.rs` and `supervisor/files.rs` isolate callback authorization and
  verified executable staging.
- `host` and `host_client` implement host capability and secret services.
- optional feature `plugin-wasm` loads and executes components for WIT package `flektor:node@1.0.0`, with
  bounded fuel, memory, stack, instances, payload, deadline, and cancellation plus mediated HTTP and
  secret callbacks. Guests receive no ambient filesystem or network access; unsupported declared
  capabilities fail before readiness. `hosting/src/plugin_host/wasm/configuration.rs` owns manifest, capability, and limit
  contracts.

`hosting/src/plugin_runtime/` supplies generic runner traits and dispatch, while
`hosting/src/plugin_manager/` verifies and installs packages. Concrete connector code remains in `connectors/`.

## Security and lifecycle invariants

Preserve package identity and execution-mode agreement, checksums in production configuration,
loopback-only sidecar endpoints, filtered child environments, sensitive-name rejection, scoped
secret handles, active invocation checks, declared permissions, payload limits, and structured
errors. Each execute request carries an invocation token that sidecars must forward on host secret
and capability callbacks.

`ComponentExecutionPolicy` is the shared posture contract. A production configuration that omits
`PluginConfig.execution_policy` uses `isolated`; an explicit isolated native sidecar is admitted only
on Linux with a delegated cgroups v2 subtree and Landlock ABI 10 or newer. Set
`FLEKTOR_PLUGIN_CGROUP_ROOT` to the writable Flektor cgroup subtree, or provision
`/sys/fs/cgroup/flektor`. CPU and memory limits are applied to a per-generation cgroup;
`max_cpu_percent` uses a 100 ms period, where 100 is one CPU. The child may write only below its
working directory, while system runtime paths needed to start the executable are read-only.

`trusted-native` requires a manager-issued receipt for the signed package, executable digest,
operator descriptor digest, package ID, version, target, artifact digest, and explicit permission
consent. It runs with the Host user's OS privileges and does not claim filesystem, network, CPU, or
memory isolation. Linux, macOS, and Windows can admit this profile when the verified artifact target
matches the Host. macOS and Windows reject native `isolated`; `AllowUnverifiedInDevelopment` remains
a separate explicit mode and never weakens an explicit isolated policy. Wasm components stay inside
the Wasmtime runner's fuel, epoch, stack, memory, and capability limits regardless of native profile.

The public lifecycle projection is `prepared`, `starting`, `healthy`, `draining`, `stopped`, or
`failed`. Startup failure or cancellation rolls back every local child started by that operation,
revokes generation credentials, and removes launch directories. `PluginInstanceIdentity` binds
package ID, version, artifact digest, target triple, and Host instance. Two verified versions can
run side by side; callers use the returned opaque instance ID when a package ID is ambiguous. The
Host only terminates child processes it launched. A declared remote endpoint remains outside its
ownership.

Verified plugin activation checks the package's signed operating-system requirements before
starting a native sidecar or Wasm component. External service names and minimum versions are
declarative metadata; the Host does not install or probe those services.

The enforcement owner is `plugins/api/src/sandbox_linux.rs`, absorbed into the published SDK
as the private `plugin_sandbox_linux` module. `PreparedEnforcement` owns the temporary cgroup and
Landlock descriptors until the child is spawned; `commit` transfers cgroup cleanup to `Generation`.
The module documents descriptor lifetime, partial-failure cleanup, and the pre-exec syscall
constraints. Focused unit tests live in that source file; delegated cgroup and Landlock tests are
Linux-only and ignored unless the runner provides the required kernel support.

For local development, construct the supervisor with the existing
`PluginSecurityMode::AllowUnverifiedInDevelopment` mode. This is an explicit, cross-platform
development path: sidecars can run natively on macOS, Windows, and Linux without Docker, cgroups,
or Landlock. The reported resource fields remain `Unavailable`, so this mode must never be used for
production and should be selected only by a local development configuration. The default
`PluginSecurityMode::EnforceSha256` remains fail-closed and requires the production Linux backend.

Network access is denied by default. The host callback TCP port is allowed for `CONNECT_TCP`, and
the configured loopback plugin endpoint is allowed for `BIND_TCP`; all other TCP and UDP actions
are denied. Landlock rules are port-based, so this is not a complete destination-IP network
namespace. Hermetic invocations are also rejected at the supervisor, in-process capability, and
Wasm host boundaries; the shell connector uses a Linux network namespace for its child command and
fails closed on platforms without that enforcement. Non-hermetic network operations require the
host composition layer to inject an egress authorizer or capability provider carrying the tenant
policy; an unavailable provider is denied. Missing or failed process enforcement keeps a production
process unavailable and prevents execution. macOS and Windows do not claim process enforcement in
production.

Cancellation, deadlines, health, shutdown, restart limits, stream credits, acknowledgements, and
cursor ordering cross asynchronous boundaries and must remain coordinated. Tokio is used for
processes, networking, channels, and timeouts. Callback authorization is scoped to the active
invocation token; capability egress classification uses a provider descriptor before the exact
legacy identifier allowlist. Avoid blocking a runtime worker or introducing an unbounded channel.

At the Wasm boundary, preserve WIT versioning, resource handles, capability checks, fuel/memory
limits, and panic/error containment. Wasm startup and streaming are performance-sensitive; avoid
recompiling components or copying payloads without evidence that it is necessary.

## Extending and testing

Add provider-neutral host capabilities here only after defining their public contract in
`flektor_sdk::plugins::api`. Reuse the runtime runner interfaces for a new execution mechanism. Egress
governance remains host-injected: an in-process composition uses the `egress` connector port, and
sidecars receive the invocation posture and policy bytes through `HostCapabilityProvider`; no
concrete backend is required by this crate.

Unit tests live beside the host modules. `hosting/tests/plugin_neutral_interop.rs` covers API/host
interoperability; the Wasm guest fixture under `tests/wasm-guest-fixture/` exercises the component boundary. These
tests may open loopback sockets and spawn fixture processes.

```sh
cargo test -p flektor-host --features plugin-host --test plugin_neutral_interop --locked
cargo test -p flektor-host --features plugin-wasm --lib --locked
```

The isolated Wasm guest fixture validates the real `flektor:node@1.0.0` component boundary,
including async loading/execution, guest failures, and input/output limits. It requires the
`wasm32-unknown-unknown` Rust target and is intentionally opt-in:

```sh
sh scripts/tests/test_wasm_guest_fixture.sh
```

The Wasm host keeps a 10 ms system-thread epoch ticker beside its Wasmtime engine. Epoch deadlines
interrupt guests even when Tokio cannot poll the invocation future; typed errors distinguish fuel,
timeout, stack, and memory limits. The `PluginPidRegistry` sweep runs before configured sidecars
start and only terminates a process when the Host-owned, bounded record is inside a verified private
root and PID, start time, executable, supervisor identity, and working-directory ownership match.
Unix defaults to `$TMPDIR/flektor-sidecars-<euid>`; configured roots must be Host-owned and not
group/world writable. New launch directories use a separate instance ID, so the credential never
appears in filesystem paths or process arguments. The isolated `sidecar_crash` integration test
exercises recovery in native CI; Linux also applies parent-death signaling through the private plugin SDK sandbox module.

The `plugin-wasm` benchmark records cold compilation and cache behavior under
`target/profiling/core-benchmarks/`; its raw results are local campaign output.

The `streaming_benchmark` binary is a manual in-process diagnostic, not a stable benchmark gate.
It measures deterministic JSON provider work, Prost envelope round trips, JSON/string conversion,
and URL parsing in one warmed process; it does not claim to measure a gRPC sidecar, a Wasmtime
component, an HTTP server, or cold-start latency. Run it with:

```sh
cargo run -p flektor-app-benchmarks --bin streaming_benchmark --release --locked -- \
  --output target/streaming-results.json
```

Results remain under `target/`, include the workload revision and detected repository/compiler
metadata when available, and are informational until a dedicated stable runner has enough history
for a reviewed baseline.

## Related documentation

- [Plugin system](../README.md)
- [Plugin API](../api/README.md)
- [Plugin manager](../manager/README.md)
- [Compatibility](../../docs/features/24-versioning-compatibility-and-contracts.md)
- [Scripts](../../scripts/README.md)
