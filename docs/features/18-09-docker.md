# Docker connector

## Summary

`flektor-docker` is a private connector package that declares `FLEKTOR.DOCKER:RUN`. Its Rust SDK
feature `docker` is opt-in. With no package-scoped `ConnectorProfile.provider_settings`, the package
keeps its host-capability forwarding route. A configured Rust Host profile selects the private
Docker provider and speaks Engine API over an allowlisted Unix socket; the socket is never mounted
into the container.

The v1 component metadata supports Linux and macOS for this provider. Windows cannot activate the
provider because its configured Docker Engine transport requires a Unix socket. The signed service
requirement records Docker Engine API 1.41, the lower bound accepted by the provider, while the
provider currently negotiates API versions through 1.54.

`DockerConfig` requires a digest-pinned `image` and positive `memoryBytes`, `cpuNanoCpus`,
`pidsLimit`, and `writableBytes`. `pullPolicy` supports `never`, `if_not_present`, and `always`.
The per-container defaults are `networkMode: none`, no user mounts, a 30-second timeout, and a
1 MiB output cap for each of stdout and stderr. The maximum timeout is 300 seconds and the maximum
output cap is 64 MiB per stream. `DockerMount.readOnly` defaults to true.

The Host profile accepts `allowedDaemonSockets`, `allowedMountSources`, `allowNetwork`,
`allowWritableMounts`, `maxMemoryBytes`, `maxCpuNanoCpus`, `maxPids`, `maxWritableBytes`, and
`maxConcurrent`. Socket and mount paths are canonicalized against the profile. Mount sources must
remain under an allowed root; system paths, Unix sockets, duplicate targets, and symlink escapes are
denied. Writable mounts require a separate profile grant.

Containers use a read-only root filesystem, drop all Linux capabilities, set
`no-new-privileges`, disable swap beyond the memory limit, and cap the writable layer and `/tmp`.
Because the container has no capabilities, file permissions apply to its root user too: on Linux, a
writable mount must grant write access to the container user. Each secret file is readable inside the
container, and a private directory protects it from other users of the Host.
The provider negotiates Docker Engine API versions 1.41 through 1.54. It verifies the requested
digest in the daemon's `RepoDigests` before creation, uses a deterministic invocation name, and
reconciles a matching container before starting another. Collected stdout and stderr are streamed
and bounded independently; truncation is reported. Nonzero exits return `EXTERNAL_REMOTE_FAILED`
with the exit code and redacted logs. Cancellation and timeout trigger forced removal and a
follow-up inspect. If termination or removal cannot be confirmed, the result is
`EXTERNAL_OUTCOME_UNCERTAIN` and the durable reservation remains held until reconciliation.

`networkMode: bridge` is rejected with `EXTERNAL_CAPABILITY_UNAVAILABLE` before any Docker API
request, even when both the Host profile's `allowNetwork` grant and tenant egress grants exist. The
daemon does not route container traffic through Flektor's destination filter, so grants alone cannot
enforce destination policy. The provider supports only `networkMode: none` until a trusted
destination-filtering boundary is available. A privileged Docker daemon remains a host-control
boundary, and this provider does not claim strong isolation for untrusted images.

## Example

```json
{
  "id": "runPinnedJob",
  "operation": "FLEKTOR.DOCKER:RUN",
  "input": {
    "image": "alpine@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "command": ["true"],
    "pullPolicy": "never",
    "daemonSocket": "/var/run/docker.sock",
    "memoryBytes": 134217728,
    "cpuNanoCpus": 500000000,
    "pidsLimit": 32,
    "writableBytes": 16777216,
    "mounts": [],
    "networkMode": "none",
    "timeoutMs": 1000,
    "maxOutputBytes": 32
  }
}
```

## Source and evidence

The neutral configuration, validation, and descriptor live in [`connectors/docker/src/lib.rs`](../../connectors/docker/src/lib.rs).
The private provider selects between capability forwarding and configured Engine API execution in
[`provider/src/lib.rs`](../../connectors/docker/provider/src/lib.rs); profile validation,
Engine API framing, container lifecycle, and secret delivery are owned by
[`profile.rs`](../../connectors/docker/provider/src/profile.rs),
[`engine.rs`](../../connectors/docker/provider/src/engine.rs),
[`runner.rs`](../../connectors/docker/provider/src/runner.rs), and
[`secrets.rs`](../../connectors/docker/provider/src/secrets.rs).

The provider enables `flektor-host/external-execution` rather than the embedded `host` feature.
Its normal Cargo graph excludes `flektor-runtime`, `flektor-core`, and `flektor-host`.

The provider is `operational` for explicitly configured Host profiles; the default package route
still forwards to the host capability. Unit tests cover path policy, Engine API parsing, log
bounds, and secret handling. The local-daemon promotion suite covers digest verification, resource
settings, network denial, mounts, redaction, typed failures, cleanup, cancellation, timeout,
reconciliation, and uncertain outcomes. It requires `FLEKTOR_TEST_SERVICES=1` and a local Docker
daemon. The fixture is the public image
`postgres@sha256:84962f84a57fd2e6333de040999ad81cb6497e10bbf428579955fec06c5db325`. The suite pulls it
by digest when it is not in the local store. The provider always limits the writable layer, so the
suite prints a skip message when the Docker storage driver does not support that limit.
The Docker sidecar entrypoint is a six-line wrapper around the generic plugin host and is excluded
from provider component coverage; the provider logic measures 87.60% line coverage (1,554 of 1,774
lines) in the recorded run.

```sh
DOCKER_HOST=unix:///path/to/docker.sock \
FLEKTOR_DOCKER_SOCKET=/path/to/docker.sock \
FLEKTOR_TEST_SERVICES=1 cargo test -p flektor-connector-docker-provider --offline -- --nocapture
```

The provider does not build images, manage registry credentials, or implement Compose. Private
image pulls use the Docker daemon's configured credentials.

### Host capability contract

The capability-forwarding route validates the same request schema before invoking the host-supplied
`flektor.docker.run.v1` capability. Configured profiles use the Host provider instead and do not
require that capability.

**Host obligations.** A daemon socket grant gives control over that daemon. The Host must keep the
socket in its profile allowlist, retain secret handles as opaque until provider resolution, and keep
Docker invocations on `networkMode: none` until a configured provider can enforce tenant egress
destinations. Treat the provider's resource ceilings and uncertain-outcome reservation as part of
execution policy.

#### `flektor.docker.run.v1`

- **Request:** `image` is `repository@sha256:` plus 64 lowercase hex digits. `memoryBytes`,
  `cpuNanoCpus`, `pidsLimit`, and `writableBytes` are required positive integers. Optional `args`,
  `command`, `environment`, `secretEnvironment`, `mounts`, `pullPolicy`, `daemonSocket`,
  `networkMode`, `timeoutMs`, and `maxOutputBytes` follow the limits above.
- **Response:** `exitCode`, `success`, `stdout`, `stderr`, `stdoutTruncated`, `stderrTruncated`,
  and `oomKilled`; `failureReason` is optional. Configured-provider errors preserve typed
  `EXTERNAL_*` codes and bounded redacted log details.
- **Limits:** The connector rejects missing or zero resource bounds and caps input collection
  sizes. The configured provider enforces profile ceilings, explicit mount grants, digest checks,
  output caps, cancellation, and cleanup.
- **Fixtures:** [request](../../connectors/docker/tests/fixtures/capability-docker-run.request.json),
  [response](../../connectors/docker/tests/fixtures/capability-docker-run.response.json).
- **Example Host:** [`docker_host_example_executes_operator`](../../connectors/docker/provider/tests/promotion.rs).

## First-party release package

The private Cargo package `flektor-connector-docker-provider` builds `flektor-docker-sidecar` for the four Linux and macOS targets, as declared in [the v1 publication catalog](../../plugins/manager/publication-catalog.json). The release build uses `default features`. Its `--flektor-package-metadata` mode supplies the provider-owned manifest for packaging and does not change normal sidecar execution. The package matrix and release evidence are tracked in.
