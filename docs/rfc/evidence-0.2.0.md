# Integrated evidence for 0.2.0 planning

The baseline is `main` at `3d247510ee7d2e2a9acd40f71f838963795f7eac`.
The branch name describes the release train. Cargo still reports 0.1.2 in this checkout.
Treat this as a candidate source snapshot. Use a released artifact when available for the
[implementation plan](implementation-0.2.0.md). Earlier pairwise merge conflicts do not measure
the integrated tree. No production implementation is part of these drafts.

The [expanded investigation log](0.2.0/investigations/README.md) and [inventories](0.2.0/README.md) preserve the detailed cases and follow-up experiments.

## Main reconciliation

The tree of 2caf75dfef64 equals the squash of #137 (6960c16c0). Earlier runtime observations
below were collected on that tree or the individual commits named in each investigation. The
following review compares source and contracts through #144. It does not rerun those probes.
The open #145 is release preparation. Re-pin published digests in 12A after publication.

| Change | Evidence on main | Binding disposition |
| --- | --- | --- |
| #138 | [Module selection](../../sdk/rust/src/host/config.rs), [task control](../../hosting/src/embedded_host/message_control/human_task.rs) and [Rust messages](../../sdk/rust/src/client/messages.rs) | 22C/H verify existing batch controls and decoded counters. 21A exercises per-execution task lists. 22A tests indexer recovery. |
| #143 | [Activation cases](../../apps/playground/tests/connector_activation.rs) and [sidecar](../../connectors/http/provider/src/bin/sidecar.rs) | 25A and 30I run both provider paths with signed packages. Preserve egress checks and secret boundaries. |
| #144 | [Host archive](../../hosting/src/host_archive.rs), [Rust](../../sdk/rust/src/client/archive.rs) and [TS](../../sdk/typescript/packages/sdk/src/archive.ts) | 22B/G verify the existing nine methods. 12B must test these directly because the session inventory delta only adds task methods. Archive history and artifact byte reads have separate contracts. |
| [Open #141](https://github.com/flektor-io/flektor/pull/141) | Its three remaining modules match the negative set in is_connected. Its draft number overlaps 0013 here. | Use [0022](0022-storage-modules.md) for the module design and ancillary checks. Reconcile numbering before merging either competing draft. Treat #140 as [0030](0030-connectors-from-package-registries.md). |

## Traceability to the original audit

The identifiers below belong to the first report. Use the RFC numbers in the
[PR dependency graph](implementation-0.2.0.md#pr-dependency-graph) to locate the work.
The follow-up investigation of human decisions, lost acknowledgements, PostgreSQL races and
external consumers also informs RFCs 0015, 0021, 0027 and 0029.

| Finding | Required outcome | RFCs |
| --- | --- | --- |
| 01 | Independent cancellation during registration | 0014 |
| 02 | Artifacts reachable through the TS session | 0012, 0016 |
| 03 | Exact length or typed read failure | 0016 |
| 04 | Preserve the admin count fix and check identities | 0012, 0023 |
| 05 | Exercise actual streaming transport and port policies | 0018 |
| 06 | Recover a committed start with durable dispatch | 0019 |
| 07 | Convert authored workflows into kernel input | 0017 |
| 08 | Reject unsupported operations before evaluation | 0017 |
| 09 | Catch invalid durability during authoring and preflight | 0013, 0026 |
| 10 | Diagnose misspelled and incomplete custom ports locally | 0018, 0026 |
| 11 | Select and verify Kafka support before startup | 0024 |
| 12 | Construct Rust sections without deserialization | 0013 |
| 13 | Align module, admin and session inventories with reachable behavior | 0012, 0022, 0023 |
| 14 | Exercise authorized and denied migration through Apply and receipt | 0020 |
| 15 | Check durable worker pins separately from handshake compatibility | 0012, 0029 |

## Findings and dispositions

| Question | Audit evidence and source review | Action |
| --- | --- | --- |
| Does a cancelled loader affect peers? | Two starts for one version invoked one pending loader. Aborting A gave CANCELLED to A and B with B's signal still live. The existing promise inherits its first consumer's lifetime. | [0014](0014-session-lifecycle.md) |
| Can a short read silently succeed? | A synthetic reply with one byte for four produced 97, 0, 0, 0 in TS. Rust advances by requested count even for short bytes. No claim of real S3 truncation. | [0016](0016-artifact-integrity.md) |
| Is the session family public? | ArtifactOperations exists on the TS Worker. The Flektor declaration lacks the member. Rust exposes artifacts on both session types. Inventory tests still pass. | [0012](0012-compatibility.md), [0016](0016-artifact-integrity.md) |
| Is the earlier Rust visibility break still present? | No. Visibility is a sibling section in the merged configuration. The previous Postgres literal remains valid. Lock this in a consumer test. | [0013](0013-host-composition.md), [0022](0022-storage-modules.md) |
| Which PostgreSQL modules are disconnected? | Deployments, queues and entities are outside is_connected. Batch and retention are connected. Artifacts, quarantine, human tasks, visibility and locks are connected despite the old table-only matrix row. Schema existence alone cannot show readiness. | [0022](0022-storage-modules.md) |
| Does the old admin inventory failure remain? | The length was corrected in the human-task branch. Verify rows by operation identity and public client reachability, including tag history, rollout and repin. | [0023](0023-admin-parity.md) |
| Can TS select all providers? | The service profile declares HTTP ingress, audit, Vault, OIDC, S3 and Redis adapters. Kafka is explicitly omitted from the universal build. Visibility has no separate binary capability. | [0024](0024-provider-profiles.md) |
| Do custom queues guarantee atomic writes? | The TS fallback separates start from enqueue. After an injected enqueue failure, retry returned duplicate with zero deliveries. | [0018](0018-remote-adapters.md), [0019](0019-durable-adapters.md) |
| Are control calls recoverable? | Earlier PostgreSQL testing on 3951aaed recovered a lost SubmitControl success, even after restart. Raw Rust request.action remains a string. ApplyMigration has a different fixture and an unresolved scope grant. | [0015](0015-control-recovery.md), [0020](0020-replay-migrations.md) |
| Which providers moved? | Redis, Vault, OIDC, Kafka, S3, HTTP and audit are now under hosting. Telemetry remains under infrastructure. Start searches from the actual owner. | [0024](0024-provider-profiles.md), [0026](0026-diagnostics.md) |
| Can old workers and clients share a rollout? | The Host has a list of peer digests for negotiation. Durable workers require its own exact digest. Replay compatibility is a separate check. | [0012](0012-compatibility.md), [0029](0029-installed-release.md) |

## Reproducing the session and artifact probes

Run from sdk/typescript after installing workspace dependencies. These probes load TS source with
workspace dependencies. They do not test a released package. Place the loader probe next to the
session tests and reuse the existing runtime double rather than connecting to a live server.

```ts
import { ArtifactOperations } from "./packages/sdk/src/artifacts.ts"
const stub = { invokeArtifact: async () => ({ data: "YQ==" }) }
const reader = new ArtifactOperations(stub as never, {
  organization: "test-org", project: "test-project", environment: "test"
}, 1000)
console.log(await reader.read({ byteSize: 4 } as never))
```

The narrow doubles omit unrelated metadata. Replace these casts with complete fixtures in the
regression suite. For the loader, return EXECUTION_NOT_FOUND from the fake remote start until
registration. Use a deferred loader, two controllers, one session and the same pinned target.
Wait for both calls to join, abort only the first, then release the loader. Assert one registration
and a successful second start. In the initial reproduction the loader stayed pending and both calls
rejected immediately on abort.

## Reproducing two adapter failures

Run this isolated Bun script from sdk/typescript with the workspace dependencies installed.
The doubles intentionally implement only the methods under test. Run with Bun's TS transpiler
and use complete typed fixtures for the permanent tests. No network or database is involved.

```ts
import {RustPortAdapters} from './packages/runtime/src/rust-port-adapters.ts'
import {PortDispatcher} from './packages/runtime/src/dispatcher.ts'
let saved=false,attempts=0,delivered=0
const adapter=RustPortAdapters.executionStore({
  async start(){const duplicate=saved; saved=true; return {duplicate}}
},{async enqueue(){if(++attempts===1)throw Error("queue down");delivered++}})
const request={execution:{},input:{},jobs:[{id:"j",payload:{}}]}
try{await adapter.start({},request)}catch(e){console.log(e.message)}
const retry=await adapter.start({},request)
console.log({saved,attempts,delivered,retry})
let calls=0
const provider={watch(){calls++;throw Error('open failed')}}
const dispatcher=new PortDispatcher(new Map([["source",provider]]))
for await(const frame of dispatcher.openStream({version:'1',callId:'probe',port:'source',operation:'watch',args:[],context:{signal:new AbortController().signal}}))console.log(frame.type,calls)
await dispatcher.close()
```

The first start failed with the injected queue error. The second succeeded as a duplicate.
The final observations were saved=true, attempts=1 and delivered=0. The dispatcher emitted
opened at zero provider calls and error at one call. This measures the dispatcher directly.
The effect on remote fallback follows from reading the overlay and needs a transport test.
The queue result applies to the adapter fallback with this duplicate contract. It does not
describe the built-in PostgreSQL transaction or a store implementing startWithJobs.

## Validation ledger

Focused baseline checks ran with the local toolchain. Python tests under scripts/tests passed for
contract_bundle (34), port_profile_inventory (9), session_inventory (16 with scripts/internal on
PYTHONPATH), sdk_product_profiles (5), package_native_hosts (27) and package_cli_npm (3).
Bun passed 18 cases across adapter-bundle, adapter-sections, session, session-surface and
public-adapter-contracts. These are tooling and source tests. They cannot certify real providers.

The earlier consumer and PostgreSQL campaigns used separate commits. Keep the 211 expression
examples, 19 restricted references, default-stack native failure, visibility paging, receipt
recovery and migration authorization findings as regression inputs. Require new candidate evidence
for the integrated build. Live provider rotations, simultaneous ownership races, restore from the
final 0.1.3 writer, cross-platform release installs and bounded performance comparisons remain
implementation acceptance work, not completed measurements. No prolonged load tests are planned.
