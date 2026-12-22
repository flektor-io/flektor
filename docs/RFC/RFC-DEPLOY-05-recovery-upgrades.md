# RFC DEPLOY-05 · Prove recovery and rolling upgrade boundaries

**Proposed · P2 · Host, Runtime and PostgreSQL operations**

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
