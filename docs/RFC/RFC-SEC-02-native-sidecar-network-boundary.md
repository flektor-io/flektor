# RFC SEC-02: Native sidecar network boundary on Linux

**Status:** Phases 1 and 2 are implemented (2026-12-16). Linux kernel and end-to-end Unix-socket
execution evidence awaits the SEC-00 security lane. Phase 2 uses a fresh user/network namespace,
version-negotiated Unix sockets, and peer-credential checks; namespace or transport failure refuses
an isolated sidecar without a TCP fallback.

**Priority:** **P4**, after every PERF and DEV RFC. The security review rates the finding High when
untrusted native plugins are accepted, so an owner who accepts such plugins should move Phase 1 earlier
([note on priority and patching deadlines](README.md#security-series-and-patching-deadlines)). See the
[combined priority table](README.md#combined-priority).

**Owners:** `flektor-plugin-sdk` (`plugins/api/src/sandbox_linux.rs`, the only production `unsafe`
owner for Linux enforcement), `flektor-host` (`hosting/src/plugin_host/supervisor.rs`, consumer),
`docs/features/23-security.md` and `docs/features/17-plugins.md` (documentation).

**Source analysis:** [Security review](../analysis/security-review.md), finding SEC-03.

**Code baseline:** commit `cab8fae1` (2026-11-15). Symbols were verified at that commit.

**Dependencies:** [SEC-00](RFC-SEC-00-security-verification-harness.md) (kernel probe, Linux lane and the
reproduce-first rule). Phase 2's protocol-owner gate was approved on 2026-12-16 and is recorded in WP5.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), the [security review](../analysis/security-review.md) finding SEC-03 and
[`docs/features/35-linux-plugin-sandbox.md`](../features/35-linux-plugin-sandbox.md). Production `unsafe` is
restricted to `plugins/api/src/sandbox_linux.rs`, `apps/loopback/src/ffi.rs` and one recorded fixture
(AGENTS.md); every `unsafe` addition here must stay in the first file and document its invariants.
Run `git status --short` first. Reproduce the finding on a kernel that meets the requirements **before**
changing code (SEC-00 WP5). The review did not test any kernel behavior; the rows marked "to be
verified" below are expectations from the code and kernel documentation, not measurements.

## Summary

A native sidecar started with the Linux `isolated` policy is confined by cgroups v2, Landlock and
`PR_SET_PDEATHSIG`. Landlock is configured with **filesystem** rights and two **TCP** rights, and the
TCP rights are keyed by **port number only**. Consequently, as the code is written:

- TCP `connect` to the host callback **port** is allowed to any IP address, not only `127.0.0.1`;
- TCP `bind` of the plugin's own endpoint port is allowed on any local address;
- UDP, raw, packet, netlink and other socket types are not handled by Landlock at all, and no seccomp
  filter is installed for sidecars (the filter exists, but only for the Shell connector);
- the Landlock `scoped` attribute is `0`, so abstract Unix sockets and signals are not scoped even though
  ABI 10 is required.

The security guide already says "Landlock is not an IP-destination network namespace" but also says
production sidecars run `isolated`, which a reader can take to mean no direct network. This RFC makes
the guarantee explicit, closes everything that can be closed without a network namespace (Phase 1), and
records the decided design for the part that needs one (Phase 2, gated).

## Evidence (verified at the baseline commit)

### E1: Landlock handles TCP bind and connect only

`plugins/sandbox-linux/src/lib.rs`:

```text
const NET_BIND_TCP: u64 = 1 << 0;
const NET_CONNECT_TCP: u64 = 1 << 1;
const HANDLED_NET_ACCESS: u64 = NET_BIND_TCP | NET_CONNECT_TCP;
```

`prepare_landlock_for_abi` adds `ruleset.add_network_rule(NET_CONNECT_TCP, host_callback_port)` and, when
the plugin has a configured endpoint, `add_network_rule(NET_BIND_TCP, port)`. The Landlock network rule
type takes a **port** (`landlock_net_port_attr`), so it cannot name an address.
`LandlockRulesetAttr` is created with `handled_access_net: HANDLED_NET_ACCESS` and `scoped: 0`.

### E2: no seccomp filter for sidecars

`PreparedEnforcement` has a field `deny_sockets: bool`. It is `true` only in the Shell preparation
(`prepare_shell_landlock`) and `false` in `prepare_landlock_for_abi` (sidecars). `ProcessSecurity::deny_sockets`
(the filter) denies `socket`, `socketpair` and `io_uring_setup` with `EPERM` on `x86_64` and `aarch64`
only, after checking the audit architecture. In `install_in_child` the `pre_exec` closure joins the
cgroup, calls `set_no_new_privs`, installs the socket filter when `deny_sockets` is set, and only then
applies the Landlock ruleset (`restrict_child`).

### E3: no network namespace for sidecars; precedent exists for Shell

The Shell connector's hermetic mode "uses a user and network namespace through the Host's absolute
`unshare` executable and fails closed when that namespace is unavailable"
(`docs/features/23-security.md`, `connectors/shell/provider/src/{profile,runner}.rs`). The CI helper
`.github/actions/allow-user-namespaces` exists for it. Native sidecars do not use this.

### E4: the sidecar needs both TCP directions on loopback

The Host binds `TcpListener::bind("127.0.0.1:0")` for the callback server and exports it as
`FLEKTOR_PLUGIN_HOST_ENDPOINT`; the plugin's own listener address comes from `FLEKTOR_PLUGIN_ENDPOINT`.
Both are parsed as `SocketAddr` (`plugins/host/src/plugin_host/server.rs`, lines that read
`FLEKTOR_PLUGIN_ENDPOINT`), and `validate_plugin_endpoint` requires a loopback address. The Host reaches
the sidecar over TCP loopback. Therefore Phase 1 cannot remove TCP entirely, and a network namespace
(Phase 2) breaks this wiring unless the transport changes.

### E5: documented guarantee and the existing tests

`docs/features/23-security.md` states that Landlock "is not an IP-destination network namespace" and
that macOS and Windows do not claim production sidecar isolation. The ignored Linux test
`landlock_applies_declared_filesystem_and_network_rules` asserts that a TCP connection to an allowed
local port succeeds and to a denied local port fails; it does not test UDP, a non-loopback address, or
other socket families. The Shell test `shell_landlock_confines_files_and_executable_allowlist` includes a
UDP attempt (`/dev/udp/127.0.0.1/9`) that must fail, because the Shell filter denies `socket`.

### E6: possible gaps in the existing seccomp filter (to be verified)

The filter compares `seccomp_data.nr` against `SYS_socket`, `SYS_socketpair` and `SYS_io_uring_setup`
after checking `arch == AUDIT_ARCH_X86_64`. On `x86_64` kernels built with `CONFIG_X86_X32_ABI`, a
process can issue the x32 variants of these calls, whose numbers have bit `0x40000000` set and report the
same audit architecture; such a call would not match and would fall through to `SECCOMP_RET_ALLOW`.
Many distributions disable the x32 ABI. Verify on the lane's kernel (`grep X32 /boot/config-*` or try the
call) before treating this as real, and cover it in WP1 either way by denying any `nr` with that bit set
on `x86_64`.

## Goals and non-goals

Goals (Phase 1):

- State precisely what an isolated native sidecar may and may not do on the network.
- Deny every socket family and type that is not needed for the TCP loopback transport and local stream
  or datagram Unix sockets: no UDP, raw, packet, netlink, vsock or other families.
- Scope abstract Unix sockets and signals with Landlock `scoped` rights.
- Keep legitimate sidecars working: TCP connect to the callback, TCP listen on the endpoint.

Goals (Phase 2, gated):

- No network reachability other than the Host's own channels, independent of the host firewall.

Non-goals:

- Filtering **which IP** a TCP `connect` to the callback port may reach in Phase 1. Neither Landlock nor a
  static seccomp filter can express it (see exclusions); this stays a documented residual risk until
  Phase 2.
- Egress mediation by the Host (workflow egress policy). The finding concerns the OS boundary, not
  cooperative plugin code.
- macOS and Windows: production isolation is not claimed there.
- Changing the Shell connector (it already denies sockets entirely).

## Decided exclusions

- **seccomp user-notification supervisor for `connect`.** It would let the Host inspect and mediate
  `connect(2)`, but the safe pattern requires the Host to perform the connection and inject the file
  descriptor (`SECCOMP_IOCTL_NOTIF_ADDFD`), because checking a user-memory `sockaddr` and then letting the
  kernel run the call is a time-of-check/time-of-use race. It adds a privileged supervisor thread, a
  larger `unsafe` surface in the one allowed file, and kernel-version coupling. Rejected for this series.
- **eBPF cgroup `connect` hooks.** They require capabilities the Host does not and should not hold.
- **Host firewall rules (`nftables`/`iptables` by cgroup or UID).** They need privileges and cannot be
  guaranteed by Flektor. They are the recommended **operator mitigation** until Phase 2 and are documented
  as such, not implemented.
- **A per-plugin opt-out of the new socket denial.** It would recreate the gap for exactly the plugins that
  matter. A plugin that needs another transport must not be installed with the `isolated` policy.
- **`SECCOMP_RET_KILL_PROCESS` for denied sockets.** Return `EPERM` (like the existing filter) so a sidecar
  that probes for a socket type fails the call, not the process, and the failure is visible in its own logs.

## Decided design (Phase 1)

### WP1. A stream-only socket filter for sidecars

In `plugins/api/src/sandbox_linux.rs` add `ProcessSecurity::deny_non_stream_sockets()` next to
`deny_sockets()` and replace the `bool` field `deny_sockets` of `PreparedEnforcement` by a small private
enum:

```rust
enum SocketPolicy { Unrestricted, DenyAll, StreamOnly }
```

`Shell` keeps `DenyAll`, sidecars use `StreamOnly`. The new filter, after the same architecture check and
`PR_SET_NO_NEW_PRIVS` (already set by the caller):

- `socket(domain, type, protocol)`:
  - allow when `domain == AF_UNIX`;
  - allow when `domain` is `AF_INET` or `AF_INET6` **and** `(type & 0xf) == SOCK_STREAM` (the low 4 bits;
    `SOCK_NONBLOCK` and `SOCK_CLOEXEC` live above them);
  - otherwise return `EPERM`. This denies UDP (`SOCK_DGRAM`), raw sockets, `AF_PACKET`, `AF_NETLINK`,
    `AF_VSOCK`, `AF_BLUETOOTH` and any other family.
- `socketpair(domain, ...)`: allow `AF_UNIX`; otherwise `EPERM`.
- `io_uring_setup`: `EPERM` (as today).
- On `x86_64`, return `EPERM` for any `nr` with bit `0x40000000` set (covers E6 whether or not the x32
  ABI is enabled).
- Everything else: `SECCOMP_RET_ALLOW`.

The BPF program loads `seccomp_data.args[0]` and `args[1]` (offsets 16 and 24, low 32 bits on
little-endian). Reuse `ProcessSecurity::filter` and the `audit_architecture` helper. The filter is
installed at the place the Shell filter is installed today: inside the existing `pre_exec` closure after
`set_no_new_privs` and **before** `LandlockRuleset::restrict_child`, so the filter must not block the
`landlock_restrict_self` call (it blocks only socket-related and `io_uring_setup` calls). It uses only
async-signal-safe operations on a fixed stack buffer, as `install_in_child` documents for the current
code. On an
unsupported architecture the function returns `Unsupported`, and the sidecar start fails closed with the
existing `CapabilityUnavailable` error (as it does for Shell).

`AF_UNIX` datagram and stream sockets stay allowed because runtimes use them for logging and local
wake-ups; their reachability is limited by Landlock filesystem rules for pathname sockets and by WP2 for
abstract sockets. `connect(2)` to a pathname socket outside the allowed directories must be tested (see
tests) rather than assumed.

### WP2. Landlock scopes

In `prepare_landlock_for_abi` create the ruleset with `scoped` set to
`LANDLOCK_SCOPE_ABSTRACT_UNIX_SOCKET | LANDLOCK_SCOPE_SIGNAL` (Landlock ABI 6 values `1 << 0` and `1 << 1`;
the sidecar path already requires ABI 10, so no new kernel requirement). Add the constants next to
`NET_BIND_TCP`. Effects to verify with tests: the sidecar cannot connect to an abstract Unix socket
created by a process outside its Landlock domain, and cannot send signals to processes outside it. The
Host's `PDEATHSIG` is unaffected because the kernel sends it. Do **not** apply this to the Shell
preparation in this RFC.

### WP3. Make the guarantee explicit

Edit `docs/features/23-security.md` (sections "Plugin sidecars by platform" and "Risks and limits") and
`docs/features/17-plugins.md` to state exactly:

- what `isolated` Linux sidecars can do: TCP on loopback to the Host callback port and on their own
  endpoint port, local Unix sockets, files under their working directory;
- what Phase 1 denies: UDP and every non-stream or non-local socket family, abstract Unix sockets outside
  the domain, signals to outside processes;
- the **residual risk until Phase 2**: a TCP connection to the callback **port** on any reachable address
  is permitted by Landlock; operators who accept untrusted native plugins must additionally drop traffic
  from the sidecar user or cgroup at the host firewall, and should treat `isolated` as filesystem and
  resource confinement plus the socket restrictions above, not as a network namespace;
- that the Shell connector's hermetic mode is the only mode that currently provides a network namespace.

### WP4. Tests (Linux lane, `#[ignore]`d where they need the kernel; AAA)

In `plugins/api/src/sandbox_linux.rs` (next to the existing Landlock tests) or a new
`plugins/api/tests/` file, run by the SEC-00 `sandbox-enforcement` lane. Each test launches a
shell or a tiny helper under `PreparedEnforcement::prepare` as the existing tests do:

1. `sidecar_cannot_create_a_udp_socket` (`/dev/udp/127.0.0.1/9` fails).
2. `sidecar_cannot_create_raw_packet_or_netlink_sockets` (a helper using `libc::socket` for `AF_PACKET`,
   `AF_NETLINK`, `SOCK_RAW`; each returns `EPERM`).
3. `sidecar_can_still_connect_to_the_callback_port_and_listen_on_its_endpoint_port` (regression for
   legitimate behavior; extends the existing test).
4. `sidecar_can_create_unix_stream_and_datagram_sockets_under_its_working_directory`.
5. `sidecar_cannot_connect_to_an_abstract_unix_socket_created_outside_its_domain`.
6. `sidecar_cannot_signal_a_process_outside_its_domain`.
7. `x32_socket_numbers_are_denied_on_x86_64` (only where the kernel allows x32; otherwise print a skip
   reason).
8. Characterization of the **residual**: `sidecar_can_connect_to_the_callback_port_on_a_non_loopback_address`
   starts a listener on the host's primary non-loopback IP at the same port number the sandbox allows
   (different address, so no bind conflict with the Host's `127.0.0.1` callback) and asserts that the
   connection **succeeds today**. The test is named and commented as a documented limit and is flipped to
   `..._is_denied` when Phase 2 lands, so the residual cannot change silently.

Unit tests without a kernel (always run): the BPF program builder produces the expected instruction
sequence for each policy (compare with a golden vector), and `SocketPolicy` selection is `StreamOnly` for
sidecars and `DenyAll` for Shell.

**Red-first evidence:** this implementation session ran on macOS, so the Linux-only tests could not
execute against the baseline kernel. The tests are included in the existing Linux security lane; its
baseline failure output and post-change result remain pending. Test 8 is explicitly a characterization
that is expected to succeed both before and after Phase 1.

## Decided design (Phase 2)

**Gate.** On 2026-11-29 the product owner selected the goal that an isolated native sidecar has no
network other than authorized Host channels. If the required namespace isolation is unavailable,
the isolated plugin must fail to start with an error rather than fall back to Phase 1. The SDK helper in
`hosting/src/plugin_host/server.rs` and every first-party sidecar parse `FLEKTOR_PLUGIN_ENDPOINT` as
a `SocketAddr`; third-party sidecars may do the same, so a transport change is a **plugin protocol
change** under [feature 24](../features/24-versioning-compatibility-and-contracts.md).

**Owner decision (2026-12-13).** Defer WP5 until the plugin protocol owner agrees to Unix-socket
transport and a versioned protocol addendum records the handshake declaration, versioning, and
compatibility behavior. This gate was pending at that time; the decision below supersedes the deferral.

**Owner decision (2026-12-16).** The protocol owner approved Unix-socket transport and the versioned
addendum. The additive `supportedTransports` handshake response uses `tcp.v1` and `unix.v1`; an
omitted field from an older peer means TCP-only. Isolated sidecars require `unix.v1` and never fall
back to TCP. The `flektor.plugin.v1` identity remains unchanged, and existing TCP deployments retain
their current endpoint contract.

**Decided direction (WP5).** Put the sidecar in a fresh user and network namespace so that no interface,
including loopback, is reachable, and move both directions of the Host-sidecar channel to Unix domain
sockets in the sidecar's private working directory:

- the Host creates and listens on `<workdir>/host.sock`; the sidecar creates and listens on
  `<workdir>/plugin.sock` (Landlock already grants `FS_MAKE_SOCK` in the working directory, and
  connecting to a pathname socket is a filesystem operation that crosses network namespaces);
- the Host launches the child through the Host's absolute `unshare --user --map-root-user --net`, with
  the launcher added to the Landlock executable allowlist;
- the environment gains `FLEKTOR_PLUGIN_TRANSPORT=unix` and endpoints of the form `unix:<path>`; a sidecar
  that does not declare support through the plugin handshake is refused with the existing
  `CapabilityUnavailable` error, never silently downgraded to TCP;
- peer credential checks (`SO_PEERCRED`) on both socket directions accept only the socket owner's UID,
  closing cross-user local endpoint access noted in [SEC-01](RFC-SEC-01-private-sidecar-lifecycle.md).

The protocol addendum requires no new crate: the Host already has optional Tokio, Tonic, Tower, and
Hyper Tokio adapters, which provide the Unix listener and connector. The Host probes namespace availability with the
absolute system `unshare --user --map-root-user --net` executable before starting an isolated sidecar;
the probe fails closed with `CapabilityUnavailable` when the kernel or AppArmor denies user/network
namespace creation. The transport is negotiated with the versioned handshake field above. Hosts
without the required namespace isolation refuse the isolated plugin, as decided above.

## Implementation plan

1. Add the Linux kernel probes and golden BPF-vector tests. Local baseline execution is unavailable
   on macOS; retain the red-first comparison as pending CI evidence instead of claiming it ran.
2. Replace the boolean socket switch with `SocketPolicy`: Shell uses `DenyAll`; isolated sidecars use
   `StreamOnly`. Reject x32 syscall numbers on x86_64 and install the filter before Landlock.
3. Scope abstract Unix sockets and signals for sidecars only. Keep Shell's Landlock scope unchanged.
4. Document exact guarantees, operator mitigation, and the callback-port residual in the feature
   guides and sandbox README.
5. Run focused compilation, package and repository checks; update this RFC and its index; close Phase 1
   in one commit before starting another RFC.
6. Add the versioned `supportedTransports` handshake field and compatibility fixture. Legacy peers
   with no field are TCP-only; isolated sidecars require `unix.v1` and never downgrade.
7. Launch isolated Linux sidecars through the absolute `unshare` executable, probe user/network
   namespace support first, and fail with `CapabilityUnavailable` when unavailable.
8. Move both Host-sidecar channels to pathname Unix sockets inside the private launch directory, check
   `SO_PEERCRED` against the socket owner's UID, and remove TCP Landlock port allowances for the
   namespaced process. Keep trusted TCP sidecars unchanged.
9. Record Phase 2 implementation and Linux-lane evidence in this RFC and the feature guides; commit
   the complete RFC before starting unrelated work.

## Test plan and commands

- Always-run: `./scripts/check.sh fast flektor-plugin-sdk --features sandbox-linux`. On Linux, run
  `cargo test -p flektor-plugin-sdk --locked --features sandbox-linux --lib` for the golden BPF
  vectors. On non-Linux development hosts, compile the Linux test targets with an installed Linux
  target; do not count a host build that excludes this module's Linux source as Linux test coverage.
  For example, run `cargo check -p flektor-plugin-sdk --locked --features sandbox-linux --tests --target x86_64-unknown-linux-musl`.
- Kernel tests on a Linux host with delegated cgroups v2 and the required Landlock ABI:
  `cargo test -p flektor-plugin-sdk --locked --features sandbox-linux --lib -- --ignored --nocapture`.
- Black-box check of a real sidecar start: `cargo test -p flektor-sdk --features plugin-host --locked --test sidecar_crash`
  (must stay green) on the Linux lane.
- Phase 2 transport smoke: `cargo test -p flektor-host --locked --features plugin-host,plugin-manager
  plugin_host::tonic_transport::tests::concrete_transport_authenticates_over_unix_socket --lib` on Linux.
- `./scripts/check.sh affected flektor-plugin-sdk flektor-host flektor-sdk`, then
  `./scripts/check.sh`, `./scripts/check.sh api`, `git diff --check`.
- The architecture guard must still pass: `unsafe` stays in `plugins/api/src/sandbox_linux.rs`.

The implementation evidence below records the pre-ARCH-01 package and source names used on
2026-11-22. The current owner paths and equivalent Linux commands are listed above; the historical
results remain attributed to the commands that actually ran at that time.

## Implementation evidence (2026-11-22)

- Passed: `./scripts/check.sh fast flektor-plugin-sandbox-linux` and
  `cargo check -p flektor-plugin-sandbox-linux --locked --tests --target x86_64-unknown-linux-musl`.
  The latter compiled the Linux library, unit tests, and ignored kernel tests on the macOS host.
- Passed: `./scripts/check.sh api`, `PATH=/tmp/flektor-python-bin:$PATH ./scripts/check.sh docs`,
  `rustfmt --edition 2024 --check plugins/sandbox-linux/src/lib.rs`, and `git diff --check`.
  API snapshots match; the docs check validated 2,483 local links.
- `./scripts/check.sh affected --docs` passed the disk guard and stopped in architecture validation
  after 86 seconds; `./scripts/check.sh` passed the disk guard and SDK assembly, then stopped in the
  same guard after 88 seconds. Findings are in runtime wiring/replay/registry/scheduler, benchmarks,
  CLI, decision-table, hosting tests, playground, Shell, and Redis; neither run reported a SEC-02 path.
  No package-level test phase ran after that guard.
- The first affected attempt stopped before validation because the system Python lacked `tomllib`;
  the retry used the repository-compatible interpreter path above. The fast host check compiles an
  empty Linux-only crate on macOS and is not kernel-source coverage. Linux unit and ignored tests
  could not execute locally, and no baseline failure output is claimed. The exact Linux security lane
  must run before its evidence is reported as passed.
- Local disk check reported 67 GB available; `cargo clean` was not needed.

## Acceptance criteria

- Tests 1, 2, 5, 6 are expected to fail on the baseline and pass after Phase 1; test 3 passes before
  and after. Baseline and post-change runtime output are pending the Linux security lane.
- Existing Shell enforcement tests and `sidecar_crash` remain unchanged; their Linux lane results are
  pending for this change.
- The guide states the exact guarantee and the residual risk; no sentence claims network isolation that the
  code does not provide.
- `./scripts/check.sh api` records the intentional pre-publication `flektor-host` additions to
  `HandshakeResponse` and `SidecarLaunchError`; the callback Unix listener stays crate-private.
  `./scripts/check.sh semver` verifies that no released Rust API baseline exists yet.
- The Phase 2 protocol-owner decision and compatibility behavior are recorded in WP5.
- Isolated sidecars have no TCP endpoints or TCP Landlock allowances; missing namespace support,
  transport connectivity, or `unix.v1` support fails closed.
- Host and sidecar accept Unix-socket peers only when `SO_PEERCRED` matches the socket owner's UID.
- Legacy TCP sidecars retain their endpoint contract; an absent `supportedTransports` field is
  interpreted as TCP-only.

## Compatibility and contract impact

- **Behavior.** A native sidecar that creates UDP, raw or netlink sockets, or uses `io_uring`, now gets
  `EPERM` under `isolated`. Such a sidecar already bypassed the Host's egress model; the release note
  states the change and the remedy (do not install it with the `isolated` policy, or remove the direct
  networking). A sidecar linked against a C library that probes netlink at startup (for example
  `getaddrinfo` with address-family configuration) fails that probe gracefully with `EPERM`; verify on the
  first-party sidecar fixtures before release.
- **Wire and protocol.** Phase 1 retains its TCP endpoint contract. Phase 2 adds the versioned
  `supportedTransports` handshake field at protobuf field 7; old peers omit it and remain TCP-only.
  This additive change is covered by the protocol fixture and feature-24 compatibility checks.
- **Kernel requirements.** Unchanged: ABI 10, delegated cgroups v2. No new fallback or downgrade.

## Risks and mitigations

- **Breaking a legitimate sidecar.** Mitigated by the allow-list of exactly the families the Host's own
  channels use, by `EPERM` instead of process kill, by test 3, and by running every first-party sidecar
  fixture in the lane. No opt-out switch (see exclusions).
- **BPF mistakes.** The golden-vector unit test pins the instruction sequence; kernel tests assert the
  behavior; the filter lives in the one reviewed `unsafe` owner and is async-signal-safe.
- **False sense of closure.** Phase 1 does not stop TCP to the callback port on another address; test 8 and
  the documentation say so explicitly.
- **Architecture coverage.** `x86_64` and `aarch64` only, as for Shell; other architectures fail closed.

## Rollback

Revert the commits. Sidecars return to the baseline enforcement (Landlock TCP port rules and cgroups
without socket denial or scopes), and the documentation reverts with them. No data or persisted state is
involved.

## References

- [Security review](../analysis/security-review.md)
- [`plugins/api/src/sandbox_linux.rs`](../../plugins/api/src/sandbox_linux.rs)
- [`docs/features/35-linux-plugin-sandbox.md`](../features/35-linux-plugin-sandbox.md)
- [`hosting/src/plugin_host/supervisor.rs`](../../hosting/src/plugin_host/supervisor.rs)
- [`hosting/src/plugin_host/server.rs`](../../hosting/src/plugin_host/server.rs)
- [`docs/features/23-security.md`](../features/23-security.md)
- [`.github/actions/allow-user-namespaces/action.yml`](../../.github/actions/allow-user-namespaces/action.yml)
- [Feature 24: compatibility, versioning and contracts](../features/24-versioning-compatibility-and-contracts.md)
