# RFC DEPLOY-02 · Package reproducible server images and Compose examples

**Partially implemented · P2 · Server packaging and deployment**

## Context and problem

Flektor can be embedded in an application. The existing
[TypeScript service example](../../examples/deployment/typescript-service/README.md)
packages a Node application with a managed process. A standalone server image has a
different entry point, lifecycle and support matrix. [The release guide](../../RELEASE.md)
already describes signed inventory evidence. A native SDK target does not automatically
qualify as a supported server image target.

## Starting point and prerequisites

**First task** — Stage a local image from verified server artifacts.

- Use the selected server binary and tested lifecycle from [DEPLOY-01](RFC-DEPLOY-01-server-product.md).
- Use the target-specific release and availability matrix from [RELEASE-01](RFC-RELEASE-01-version-availability.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Define the server image inputs, supported OS and architectures, minimal runtime
   libraries, writable paths and non-root identity. Pin base and server artifacts by
   digest. Verify provenance before staging. Do not download providers or native
   dependencies at startup. Keep build secrets out of build layers and metadata.
2. Build a local OCI image with the server as the signal-receiving process. Provide
   explicit startup, readiness and shutdown behavior, bounded logs and a read-only
   filesystem test. Include license notices, software bill of materials and checksums.
3. Add separate local Compose examples for volatile execution and a compatible
   PostgreSQL instance with persistent data. Run checksummed migrations explicitly
   as a one-shot operation before durable startup. Avoid public default port exposure.
4. Record per-architecture smoke evidence, image digest and release compatibility.
   Keep application-specific worker images separate from the server image.

## Acceptance criteria

Build twice from the same inputs and explain digest differences. Test offline startup,
secret injection, invalid artifact rejection, one order, SIGTERM and restart for each
advertised target. Verify volatile loss is documented and durable recovery preserves
identity. Measure image size, cold start and memory with a declared workload.

## Scope and rollback

Keep images local until signing, registry access and release promotion are authorized.
Retain the previous digest and a tested schema-compatible rollback. Do not replace the
existing TypeScript application example.

## Verification and handoff

Use isolated local environments and the owning application or Host tests. For Rust
edits run `bash ./scripts/check.sh fast <package>` and focused tests. Capture fixture
versions and cleanup outcomes. Rendered configuration alone cannot prove runtime behavior.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.

## Implementation record

Recorded on 2026-12-23. The [server image example](../../examples/deployment/server/README.md) is a local
evaluation. No image was pushed.

### Decisions

- The Dockerfile has no default base image. The build needs one pinned by digest.
- `stage-artifacts.sh` copies the binaries, license, and notices and records SHA-256 checksums. The image
  build verifies them and stops on a change.
- `flektor-server` is the first process and receives signals. The image runs as user 65532.
- In local mode, the server refuses a listener outside loopback, so the Compose client shares its network namespace
  and no port is published.

### Evidence

Linux x86-64, Docker Desktop, base image Debian 12 slim with glibc 2.36, release binaries:

| Check | Result |
| --- | --- |
| Image size | 187 MB, of which the binaries are 63 MB |
| Container start to listening | About 85 ms in 5 runs |
| Memory after 20 orders | 46 to 48 MB for the Host process and 3 MB for the server process |
| 20 sequential orders, one new CLI process each | 110 to 128 ms in total in 5 runs |
| Offline start, one order, volatile restart, `SIGTERM` | Passed. Exit status 0 within 1 s |
| Read-only root, no capabilities, no network | Passed |
| Token in the logs | Absent |
| Changed artifact | The build fails |
| Listener on `0.0.0.0` | Refused, exit status 1 |
| Compose | `/livez` and `/readyz` answer 200 and no port is published |

Two builds from the same inputs have the same files, modes, and owners. The digests differ because the
last two layers record the build time.

### Durable profile, 2026-12-23

[`durable/compose.yaml`](../../examples/deployment/server/durable/compose.yaml) runs PostgreSQL 16 over TLS, one
migration step, and servers with verified callers. `smoke-durable.sh` passed in 21 s on Linux x86-64 with
unoptimized binaries:

| Check | Result |
| --- | --- |
| Start before the migration | Refused |
| Kill one of two servers during an 8 s delay | The other server finished the same execution 8 s after the kill |
| `SIGTERM` | Exit status 0 within 1 s |
| Restart of PostgreSQL and the server | The execution kept its identity and status |
| Token and database password in the server log | Absent |

The profile needs CA certificates in the base image. Without them it stops and says so.

### linux/arm64, 2026-12-23

The image was built and tested at `3e4e73428` on an Apple Silicon Mac, in native arm64 containers. The base was
a local Debian 12 development image, and PostgreSQL was version 17.

| Check | Result |
| --- | --- |
| Changed artifact | The build fails |
| `smoke-container.sh`: offline start, orders, volatile restart, `SIGTERM` | Passed |
| `smoke-durable.sh`: migration, verified caller, `SIGTERM`, restart of PostgreSQL and the server | Passed |
| Kill one of two servers during an 8 s delay | The other server finished the same execution 8 s after the kill |

On 2026-12-24 the image was rebuilt from `f72a19ad1` with the plugin error fix. Both smoke scripts passed
again. The volatile Compose file also passed: a client that shares the network namespace ran one order
with the token file, and both containers exited with status 0. The token did not appear in the logs.

The image size is not comparable, because the base has the development tools.

The release profile needs more memory than the 8 GB of this Docker installation. The compiler was killed in
`flektor-host` in three attempts, the last one with one job and nothing else running. These binaries used
`CARGO_PROFILE_RELEASE_LTO=off` and `CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16`, which left at least 2.5 GB
free. Use a builder with 16 GB for a release build.

### linux/arm64 release build, 2026-12-26

The binaries were built with the unchanged release profile in an arm64 `rust:1.100.1-bookworm` container on an Apple
M5 Pro. They take 104 MB.

| Base image | Result |
| --- | --- |
| Debian 12 slim | The server stopped at startup, also in local mode, and hid the cause |
| Debian 12 slim with `ca-certificates` | `smoke-container.sh` passed |

The local Host creates its HTTP client at startup, and that client needs the CA certificates of the system. Local mode
now reports the cause as the profile does, and the [guide](../../examples/deployment/server/README.md) names the
requirement for both modes.

### Pending

- **Release measurements.** Size, start time, and memory of the durable profile with release binaries.
- **arm64 measurements.** Start time and memory with the release profile and a slim base image.
- **Bill of materials and signature.** The release tools make them for released packages; the server is
  not one.
