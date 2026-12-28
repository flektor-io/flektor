# Linux plugin sandbox

The opt-in `sandbox-linux` feature of `flektor-plugin-sdk` provides cgroups v2 and Landlock
enforcement primitives for native plugin sidecars. The module is available as
`flektor_plugin_sdk::sandbox_linux` on Linux. `flektor-host` enables it for `plugin-host`, and the
Shell provider enables the same feature for its command runner. The transport-neutral contract
modules do not depend on the sandbox implementation.

`PreparedEnforcement` creates per-generation CPU and memory limits, builds filesystem and network
rules, and keeps the kernel descriptors alive while the child pre-exec callback applies them.
Calling `commit` transfers cgroup cleanup responsibility to `Generation`. Preparation failures
close owned descriptors and remove any cgroup directory created before the failure.

Shell uses the `DenyAll` socket policy. Isolated sidecars use `StreamOnly`: seccomp allows
`AF_UNIX` sockets and `AF_INET`/`AF_INET6` stream sockets, while denying other socket families,
non-stream IP sockets, non-Unix socket pairs, and `io_uring_setup` with `EPERM`. On x86_64, the
filter also rejects syscall numbers with the x32 ABI bit set. Before a sidecar starts, the Host
probes `unshare --user --map-root-user --net` and launches it in a fresh user/network namespace;
failure is reported as `CapabilityUnavailable` without TCP fallback. The namespace has no network
interfaces. Landlock grants no TCP connect or bind ports for this mode, scopes abstract Unix sockets
and signals to the child domain, and confines pathname sockets to the working directory. Host and
sidecar channels use private Unix sockets and check `SO_PEERCRED` against the socket owner's UID.

`ParentDeathGuard` registers a pre-exec `PR_SET_PDEATHSIG` action and checks the captured parent
PID after the fork to close the startup race. It remains inside this authorized `unsafe` module and
is installed for every Linux sidecar launch. The cross-platform crash fixture is
`sdk/rust/tests/sidecar_crash.rs`; Linux CI verifies that the kernel terminates the child when its
Host is killed.

The module at `plugins/api/src/sandbox_linux.rs` is the Linux sandbox `unsafe` owner. Its module documentation describes descriptor
ownership, partial-failure cleanup, and the async-signal-safe operations used after `fork`. Unit
tests cover limits, descriptor closure, fixed-buffer PID formatting, and rollback. Linux integration
tests for delegated cgroups and Landlock require the matching kernel features and are ignored by
default.
