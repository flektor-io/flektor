# RFC REL-03 · Recover six target builds on two computers

**Blocked · P1 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [initial matrix](../releasing/0.1.0-manual-runbook.md) builds both Linux architectures on Apple Silicon. The existing x64 Windows machine can also build Linux x64 when a suitable local Linux environment is available. This optional recovery path automates the existing manual route when standard hosted runners are unavailable. Each builder receives the same frozen plan and a detached clean checkout of its source commit.

## Starting point

- **First task** — Rehearse a Windows handoff with fixture bytes.
- **Required inputs** — [REL-02](RFC-REL-02-release-state.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

| Builder | Native output | Linux containers | Connector variants |
|---|---|---|---|
| Apple Silicon Mac | macOS ARM64 (14) | ARM64 GNU and musl (15 each) | 44 |
| Windows x64 PC | Windows MSVC (13) | x64 GNU and musl (15 each) | 43 |

1. Probe actual CPU, compiler, available memory, disk, virtualization and licensing. Use existing eligible local tooling or a free Linux VM with an OCI engine. [Docker Desktop terms](https://docs.docker.com/subscription/desktop-license/) differ for personal and commercial use. Enterprise consumers must be able to use published binaries without Desktop.
2. Pin the GNU and Alpine environments by digest, bound parallelism and isolate target directories. If WSL2 is unavailable, schedule x64 Linux on the Mac under emulation and record that fact. Verify architecture and libc inside each environment.
3. Build the Host, CLI, runtime payloads and supported providers per target. Preserve both declared runtime profiles. Try grouped Cargo builds only after checking feature and output equivalence. Keep six targets until a separate compatibility decision changes the matrix.
4. Transfer the PC archive, inventory, logs and build records over existing media. Authenticate its digest independently with the builder. Reject traversal, links, collisions, mismatched targets and unexpected files before import. Keep logs private.
5. Assemble npm tarballs on the coordinator. Return the exact SDK and Windows runtime tarballs to the PC for consumer tests. Run Bun first and Node.js separately on Windows, macOS and four matching Linux environments, then collect receipts tied to those digests.

## Acceptance and evidence

Require six native build records, six CLI and Host distributions each, six runtime packages and 87 connectors. Compare cold and warm elapsed time, peak disk and memory. Parallel build time is approximately the slower builder duration plus handoff and final checks. Measure emulation and native runs before promising savings.

## Failure and recovery

Retry a failed target on another approved equivalent builder. Preserve verified siblings. If a claimed platform cannot be tested, block promotion and retain the existing documented matrix.

## Implementation record (December 2026)

Status: blocked. This work had one Windows PC with Docker and no Apple Silicon Mac.

| Builder | State |
| --- | --- |
| Windows x64 PC | 16 threads, WSL2, and Docker with 13 GB of memory. The Host, the CLI, and Linux x64 GNU containers build here |
| Apple Silicon Mac | macOS 27, 18 cores, and Docker with 8 GB of memory. The macOS native archive builds and its [consumer tests](RFC-OSS-04-bun-node.md) pass. The Linux arm64 release archives were not built, and the release profile of the server needs more memory than this Docker has |

[REL-08](RFC-REL-08-consumer-tests.md) lists the consumer results for Linux x64. `release_state.py` already
binds every imported file to one plan and rejects a changed, missing, or additional file.

### To unblock

1. Run `release_prepare.py` on both computers and record its output.
2. Build the six targets with sections 2 to 4 of the
   [manual runbook](../releasing/0.1.0-manual-runbook.md), and record time, memory, and disk.
3. Import the Windows archives on the Mac and freeze the plan. Then write the import tool from that experience.

### Local Linux builds, 2026-12-24

| Build (Apple silicon, Docker with 16 GB) | Result |
| --- | --- |
| Native Host `aarch64-unknown-linux-gnu`, profile `universal` | Passed, 1394 s, about 15 GiB of intermediate output |
| Provider packages `aarch64-unknown-linux-musl` | First run failed in the Shell tests. Shell tests now pass; the other packages were not rebuilt |
| Provider packages and CLI `aarch64-unknown-linux-gnu` | Not built: the two scripts did not pass standard input to the container and still exited 0. Fixed; not rerun |
| Every other musl output, and the server image | Not run |

The release workflow now delegates cgroups before the provider tests on Linux runners. The owner
approved a privileged container for the Shell tests only: the two provider scripts run them there and
build the release binaries in an unprivileged container. The first runs of those scripts found three more
defects, now fixed: the Shell connector lost the BusyBox program name, the Alpine builder had no `bash`,
and the GNU builder ran Python 3.6.

The `/bin/sh` of the `aarch64-unknown-linux-gnu` builder is bash, which retries a refused `fork` until the
deadline. The owner decided that the connector then reports `EXTERNAL_LIMIT_EXCEEDED`, not
`EXTERNAL_TIMEOUT`. The Shell tests pass 47 of 47 on the arm64 musl and GNU builders.
