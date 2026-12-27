# RFC DEPLOY-05 · Prove recovery and rolling upgrade boundaries

**Partially implemented · P2 · Host, Runtime and PostgreSQL operations**

## Context and problem

Flektor durable execution relies on PostgreSQL, membership, claims, activation leases
and fencing. A fence rejects results from a superseded owner. A provider may already
have performed an external effect when a worker loses contact. [The worker guide](../features/20-host-workers-and-remote-execution.md)
describes stream sessions and drain. [Production guidance](../guides/production.md)
requires explicit migration and operator-owned recovery. An available process alone
does not prove safe takeover.

## Starting point and prerequisites

**First task** — Define failure oracles for a two-Host test.

- Use the selected server binary and tested lifecycle from [DEPLOY-01](RFC-DEPLOY-01-server-product.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Build a disposable two-Host fixture with shared durable activation storage and at
   least two workers. Use an instrumented provider that records idempotency keys and
   can pause between effect and receipt. Record committed revisions independently.
2. Establish healthy behavior, then inject Host death before and after commit, worker
   disconnect before acknowledgement and after the effect, expired lease, lost database
   connection and restore reconciliation. Assert stale completions cannot advance state.
3. Test supported old and new versions in both startup orders. Document schema,
   protocol, connector and workflow pin compatibility, admission pause, drain, readiness
   and resumption. Refuse unsupported pairs before traffic. Separate process downgrade
   from database restore. No automatic down migrations.
4. Record time to detect, reclaim, resume and clear backlog. Publish evidence with
   machine, versions and failure point. Define external reconciliation instructions
   for unknown outcomes. Do not promise universal availability or recovery times.

## Acceptance criteria

Compare ordered committed effects, final output, history and claim ownership to a
reference run. Prove no lost accepted durable start within the declared commit boundary.
Count attempted effects separately from provider-confirmed effects. Verify backup
restore on an isolated database and document the operator handoff. Include a volatile
control where process loss is expected.

## Scope and rollback

Keep failed combinations outside the supported matrix. Stop upgrade on compatibility
failure, drain safely and return to the last schema-compatible binary. This experiment
requires no production failure injection or release publication.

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

Recorded on 2026-12-23. All services were real and ran in local containers on Linux x64.

### Defect found

A Host whose membership lease expired never registered again. The heartbeat received `StaleEpoch` and only
marked the Host as not ready. A new registration needed a start or a new worker, and a Host that is not ready
receives none. It stayed out of service until a restart, although all dependencies were healthy again.

Commit `8e91914` corrects this. The heartbeat registers the Host with a new epoch after `StaleEpoch`. It does
not do so for an unreachable authority or for a Host that drains. The new epoch keeps the work of the old one
fenced. The in-memory authority now gives an expired member a new epoch too, as PostgreSQL did.

### Failure matrix

| Case | Result |
| --- | --- |
| Host A applies an effect and dies before the commit | Host B completes it. Two attempts, one applied effect |
| Host A is isolated, Host B takes over, then the late answer arrives | The late answer changes nothing. Host A becomes ready again |
| Network partition, clock skew, crash and reconnect | Passed |
| Restart of Kafka, PostgreSQL, and Redis | Passed |
| Drain with active work and with a timer | Passed |
| Lost answer to an accepted start | One execution |
| Redis unavailable | Fails closed |
| Backup and restore in an isolated database | `restore`: 2 passed |
| Volatile control | The server image without PostgreSQL loses its state on a restart, as documented |

The second attempt started 43.7 to 45.0 seconds after the failure in ten measurements. That is the default
Kafka session timeout. The terminal event followed 2 to 3 ms later. Attempted effects are counted apart from
effects that the provider confirmed.

| Command | Result |
| --- | --- |
| `cluster_harness`, complete | 22 passed, 0 failed, 3 ignored, 309 s |
| The two takeover tests, five repetitions | 10 passed, 0 failed |
| `flektor-runtime` library, all features | 1,252 passed, 0 failed, 4 ignored |
| Clippy for the runtime and the cluster tests | No warning |

### Known limit

A Host that loses only PostgreSQL keeps its Kafka partitions, so their jobs wait. The
[runbook](../operations/runbooks.md) has the operator action. Leaving the consumer group in that case is a
product decision, because it causes a rebalance for each short interruption.

### Not covered

- **Upgrade and rollback pairs.** 0.1.0 is the first release, so no earlier binary or schema exists. The
  [engine upgrade guide](../operations/engine-upgrades.md) stays without a rehearsal between versions.

### Owner decision, 2026-12-27

A Host that loses only PostgreSQL keeps its Kafka partitions. Leaving the consumer group would cause a
rebalance for each short interruption. The operator action in the
[runbook](../operations/runbooks.md) stays. No code changes.
