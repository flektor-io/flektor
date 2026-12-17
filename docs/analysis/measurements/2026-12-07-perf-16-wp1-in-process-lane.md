# Measurement: PERF-16 WP1 in-process lane (B45) on the B39 graph

**Status:** Diagnostic, partial. The in-process lane runs the B39 graph at 40 and 120 nodes. The
paired Host lane could not be run on the same revision, so no Host-against-in-process comparison is
claimed.

## Source and environment

- Source commit: `72a498933` plus uncommitted lane edits (`dirty: true`), branch
  `perf/wp16-b45`, based on `dev` at `c8a3be7a1`.
- Native `aarch64-apple-darwin`, release profile, features
  `decision-workflow,stage-metrics,alloc-count`, system allocator behind the counting allocator.
- Lane `decision_inline_stages` (sequential, one execution at a time, `backend: in_process`), seed
  39, 10,240-byte responses, external latency 1 ms, 5 warmup and 50 measured executions per cell,
  two rounds per cell.

## What the lane needed beyond the Host-free kernel

`ExecutionKernel::in_process` accepts a registry and runtime ports. Running the B39 graph there
required, in order, each found by a failed run:

1. Converting the camelCase authoring document with `AuthoringConverter::convert`. Parsing it as a
   `WorkflowDocument` left `core.*` nodes as unknown custom operations, which validation reported as
   `extension_not_installed`.
2. A network egress policy. HTTP nodes failed with `AuthorizationUnavailable` and the message
   "network egress policy is unavailable" until an `EgressAuthorizer` with the fault server origin
   was added under `EgressAuthorizerConnectorKey`.
3. The `HttpProvider` registered as `CapabilityInvoker` under `CapabilityConnectorKey`, and the
   decision asset as `asset_registry`.

These are the feature gaps the RFC asks WP1 to inventory for the connector path. Gaps for audit,
events, result sessions, secrets and suspension were not examined.

## Results (in-process lane only)

| Nodes | Round | p50 end to end | Process CPU per execution | Bytes per execution | Blocks per execution | Peak live bytes |
|---:|---:|---:|---:|---:|---:|---:|
| 40 | 1 | 71.8 ms | 23.16 ms | 48.9 MB | 313,028 | 5.2 MB |
| 40 | 2 | 72.3 ms | 23.02 ms | 48.9 MB | 313,028 | 5.2 MB |
| 120 | 1 | 234.4 ms | 85.70 ms | 316.2 MB | 2,122,805 | 9.3 MB |
| 120 | 2 | 234.5 ms | 85.64 ms | 316.2 MB | 2,122,805 | 9.3 MB |

Block counts are identical between the two rounds of each cell, so allocation counts in this
sequential lane were reproducible to the block. Between 40 and 120 nodes, bytes grow by a factor
of 6.5 (exponent about 1.70 for a threefold node count) and CPU by 3.7.

## Why there is no comparison with the Host

The paired `decision_stages` lane failed to start on `dev` in this build: the Host composition
returned `CapabilityUnavailable` with origin `FLEKTOR.CAPABILITY.MISSING` while the lane built its
Host. The same lane ran before the ARCH-01 migration commits. It still failed the same way after
`dev` reached `efe0eb8f1` (the build-fallout and rustfmt commits), so the failure is not the
formatting change. The error says the capability is not bound to a provider. The benchmark builds
the Host profile from the provider catalog only and registers `ConnectorAdapter::new("http", ())`
as the port; whether the Host lost the way it resolved that binding is not established. A bisection with the same
benchmark source isolated the first failing commit: the lane starts at `fe244871d` and fails at
`cd63a1783` ("Complete ARCH-01 Cargo package ownership migration"), a single large commit of
mostly mechanical package renames. A source comparison points at the mechanism. At `fe244871d`,
`sdk/rust/src/runtime/builder.rs` added capability providers to `connector_providers` itself while
building the Host from a connector profile (the pushes at lines 1040, 1055, 1097 and 1133). On `dev`
those pushes are gone, `register_connector_provider` has no caller in `sdk/rust/src` or `hosting/src`,
and the client builder passes composition `profile_providers` only to a preflight check. The profile
binding therefore finds no provider for the HTTP capability. Whether this is an intended change that
the benchmark has to follow, or a regression of the connector-profile path of `Flektor::builder`, was
not decided; the benchmark was not changed. In `sdk/rust`, `hosting/src`, `apps/playground` and
`apps/benchmarks`, the benchmark is the only caller of the client `with_connectors` profile path, so
no test on `dev` covers it, and the client builder exposes no method that supplies a provider to a
profile. The
earlier Host figures in the
[allocated-bytes record](2026-12-06-perf-12-wp12-allocated-bytes.md) come from another revision and
are not comparable.

## Limits

- Two rounds, one seed, one machine, 40 and 120 nodes only (the RFC asks for 40, 80, 120 and 160,
  at 10 and 100 KiB, three runs per cell).
- The lane is sequential, not the open-loop admission model of B39, so it does not yet report the
  overhead metric the RFC requires.
- Only the terminal status was checked, not output equality with the Host.
- The lane clones the workflow document for each start, and that clone is inside the measured
  region.
- Uncommitted diagnostic edits remain in the lane: a validation preflight and verbose failure
  text.
