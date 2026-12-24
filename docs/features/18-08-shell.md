<a id="conector-shell"></a>
# Shell connector

<a id="resumen"></a>
## Summary

`flektor-shell` is an official connector. By default, its package forwards `FLEKTOR.SHELL:RUN` to
the Host capability `flektor.shell.run.v1`. An explicitly pinned `flektor-shell` package can opt
into the Rust Host runner through `ConnectorProfile.providerSettings["flektor-shell"]`. The runner
requires an absolute Host allowlist of executable files and accepts optional `sha256:<lowercase hex>`
digests. It passes `ShellConfig.args` as argv, starts with an empty child environment plus declared
values and secret handles, and redacts resolved secret values from bounded output.

In a Rust SDK Host, these settings take effect only through the provider that the caller registers
with `HostComposition::register_connector_provider`, which reads them with
`ConnectorProviderContext::provider_settings`; settings that no registered provider reads fail the
build with `INVALID_HOST_COMPOSITION`.

The v1 component metadata restricts Shell to Linux. On other targets the configured runner is
available only in the explicit Development runtime profile.

<a id="ejemplo-de-uso"></a>
## Usage example

Case: bounded command with a timeout and output limit (capability-forwarding profile).

```json
{
  "id": "printHello",
  "operation": "FLEKTOR.SHELL:RUN",
  "input": {
    "command": "/usr/bin/printf",
    "args": ["hello"],
    "timeoutMs": 1000,
    "maxOutputBytes": 32
  }
}
```

Evidence: `connectors/shell/src/lib.rs` for the workflow contract and
`connectors/shell/provider/src/{lib,profile,runner,bin}` for the forwarding handler, opt-in profile,
Host runner, and sidecar.

The opt-in provider settings are Host-owned:

```json
{
  "providerSettings": {
    "flektor-shell": {
      "allowedExecutables": [{"path": "/usr/bin/printf"}],
      "maxProcesses": 64,
      "maxMemoryMb": 512,
      "maxConcurrent": 1,
      "hermeticNetwork": true
    }
  }
}
```

`allowedExecutables` requires 1–128 canonical executable files. `maxProcesses` defaults to 64 and
allows 1–256; `maxMemoryMb` defaults to 512 and allows 1–16,384; `maxConcurrent` defaults to 1 and
allows 1–256. `hermeticNetwork` defaults to `true`. Profile parsing rejects unknown settings,
relative paths, duplicate canonical paths, invalid digests, and digest mismatches. A configured
digest is checked when the profile loads and again before each invocation.

The process runs the canonical file and receives the allowlisted `path` as its program name, so a
multi-call binary such as BusyBox behaves as the applet the operator declared. A request cannot choose
that name. Hermetic mode passes the canonical file to `unshare`, so it does not support multi-call
shells.

Secrets must use `@secret.NAME`; timeout ranges from 1 to 300,000 ms and output from 1 byte to
64 MiB. `workingDirectory` in the Host runner is limited to relative subdirectories of a private
0700 temporary directory; absolute paths, parent traversal, and symlinks are rejected. Mounts are
not supported by this profile. The temporary directory is removed after success, error, confirmed
cancellation, or timeout. A command that hit its memory or process limit reports
`EXTERNAL_LIMIT_EXCEEDED`, even when its deadline also expired. Linux Host execution requires
delegated cgroup v2 CPU, memory, and pids
controllers. `hermeticNetwork` uses the Host's absolute `unshare` binary to create a user and network
namespace; inability to create it returns a typed error and never falls back to the Host network.
On Linux, the runner installs a Landlock policy (ABI 5 or later) and a seccomp filter in the child
before it runs. The filter denies `socket`, `socketpair`, and `io_uring_setup` syscalls.
The invocation workspace is readable and writable but cannot execute newly created files; runtime
libraries are read-only, and executable files plus their interpreters must be in the Host allowlist.
The policy denies network socket access even when `hermeticNetwork` is false; that setting
additionally requests the user and network namespace. Missing Landlock or seccomp support fails the
invocation closed. The Linux data-plane test confirms access remains within the declared filesystem
and executable allowlist. This confines the child process tree and does not grant it access to other Host filesystem
paths. On other targets, the configured runner is available only in the Development runtime profile
and emits a warning; filesystem and network confinement are unavailable there. See
[`native-host-support.json`](../../sdk/metadata/inventory/native-host-support.json) for target support.

The Host builder registers the flow-control reservation adapter when `flektor-host/host` is
enabled and a flow-control port is configured. It registers the durable external execution journal
when the execution store is configured. The runner fails closed if either provider is unavailable.
The journal claims the invocation identity and fingerprints the Shell configuration and resolved
executable digest before launch. Retries adopt a completed, versioned receipt without running the
command again; an in-progress claim or incompatible receipt returns `EXTERNAL_OUTCOME_UNCERTAIN`
and retains the resource reservation.

<a id="riesgos-y-fuentes"></a>
## Risks and sources

Shell commands have external effects and are not idempotent by default. Linux process limits depend
on delegated cgroup v2 CPU, memory, and pids controllers. Sources:
`connectors/shell/provider/src/`, `connectors/shell/provider/tests/promotion.rs`, and
`plugins/api/src/sandbox_linux.rs`.
### Host capability contract

The connector validates its workflow input before crossing this host-owned boundary. Request and response examples are the linked JSON fixtures exercised by the Rust Host tests below.

**Host obligations.** See the [shared Host capability obligations](18-connectors.md#shared-host-capability-obligations) and the operation-specific limits below.

#### `flektor.shell.run.v1`

- **Request:** Required `command` is a string. Optional `args` is a string array, `workingDirectory` a string, `environment` and `secretEnvironment` string maps, and `timeoutMs`/`maxOutputBytes` positive integers. Timeout is at most 300,000 ms and output at most 64 MiB; secret values use `@secret.NAME` handles.
- **Response:** JSON object with optional integer `exitCode`, boolean `success`, string `stdout`/`stderr`, and boolean `stdoutTruncated`/`stderrTruncated`; the provider forwards host JSON.
- **Limits:** The host owns process isolation and egress. Resolve only `@secret.NAME` handles, redact resolved values, enforce timeout and output limits, and treat execution as non-idempotent unless the host supplies a dedupe policy.
- **Errors:** `CAPABILITY_UNAVAILABLE`, `FLEKTOR.SHELL.POLICY_DENIED`, `FLEKTOR.SHELL.SECRET_INVALID`, `FLEKTOR.OPERATOR.CANCELLED`; host failures remain typed `OperatorError` values and must not disclose secret or payload contents.
- **Fixtures:** [request](../../connectors/shell/tests/fixtures/capability-shell-run.request.json), [response](../../connectors/shell/tests/fixtures/capability-shell-run.response.json).
- **Example Host:** [`shell_host_example_executes_operator`](../../connectors/shell/provider/tests/promotion.rs).

## First-party release package

The private Cargo package `flektor-connector-shell-provider` builds `flektor-shell-sidecar` for the two Linux targets, as declared in [the v1 publication catalog](../../plugins/manager/publication-catalog.json). The release build uses `default features`. Its `--flektor-package-metadata` mode supplies the provider-owned manifest for packaging and does not change normal sidecar execution. The package matrix and release evidence are tracked in.
