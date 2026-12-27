# Batch operations

Batch operations apply one previewed action to durable executions selected through the visibility
projection and recorded in the PostgreSQL batch ledger. Every apply is bound to an unexpired preview
ID and digest. Stateless runs are excluded. The preview records every selected execution, its pinned
workflow version and worker build, and any migration plan class or blocker.

The caller needs `execution.bulk` for preview, read, apply, pause, resume, and cancel. A batch
`terminate` action also requires `execution.terminate`. Startup recovery reauthorizes the persisted
principal before resuming a running batch. Individual execution-control permission does not grant
batch access.

## Preview and apply

Narrow the selector to the workflow, pinned workflow version or build, statuses, and any other
relevant fields. Rerun and restart default to failed executions. Migration, cancel, and terminate
default to running, waiting, and paused executions. Review every preview page and the projected
`byPlanClass` counts before applying. A migration preview also reports blocker codes and any
`unblocksAt` time.

```sh
flektorctl execution batch preview \
  --action migrate --target-version 2.0.0 \
  --workflow-id orders --pinned-version 1.4.0 \
  --status running --status waiting --status paused --limit 500

flektorctl execution batch apply \
  --preview-id preview-71 --preview-digest sha256:... \
  --command-id retire-orders-140

flektorctl execution batch status --command-id retire-orders-140 --limit 100
```

The actions are `rerun-from-failed-node`, `restart-as-new`, `migrate`, `cancel`, and `terminate`.
Migration requires `--target-version`; cancel and terminate require `--reason`. Reuse the same apply
command ID after an uncertain response and query `status` by that ID before retrying. Reusing an ID
with a different request conflicts.

Each item has its own outcome. A changed execution revision is a conflict and does not abort other
items. A migration is planned again at the current revision and applied only when its plan is
`compatible` or `requires_transform` with a registered map. A blocked item stores its blocker codes
and optional `unblocksAt`; active-lease-only blockers are retried until the batch deadline. Migration
receipts are available on the item result. Apply resolves an item once the Host accepts its command;
it does not wait for the workflow to finish.

## Pause, resume, and cancel

Control commands require the current batch receipt revision and a new command ID. Read the receipt
again after a revision conflict.

```sh
flektorctl execution batch pause batch-123 --expected-revision 4 --command-id batch-pause-1
flektorctl execution batch resume batch-123 --expected-revision 5 --command-id batch-resume-1
flektorctl execution batch cancel batch-123 --expected-revision 6 --command-id batch-cancel-1
```

The failure breaker observes errors while submitting item controls and trips after the configured
number of consecutive failures. Cancel marks pending items skipped and does not undo completed
actions. On startup, a bounded dispatcher discovers abandoned running batches and resumes them only
after reauthorizing the persisted principal in the stored scope. It stores verified principal fields,
never bearer credentials.

## Retire a workflow version

1. Count active executions by their pinned version and inspect their pinned build where relevant:
   `flektorctl execution count --workflow-id orders --pinned-version 1.4.0 --status running`.
2. Preview a migration to the replacement version, selecting the old pinned version and all active
   statuses. Review every item and the `byPlanClass` counts before Apply.
3. Apply with a stable command ID. Query batch status by that command ID after an uncertain response
   and retain the migration receipt IDs.
4. Resolve blocked plans, stale revisions, and long-lived leases. Preview and apply a cancel or
   terminate batch only for executions the migration policy says not to preserve.
5. Count the old pinned version again. Disable or retire the version only after its active execution
   count reaches zero and its operational owner approves retirement.

## Limits and evidence

`recovery.maxInFlight` defaults to 50 and is bounded at 1,024. `recovery.ratePerSecond` defaults to
20 and is bounded at 10,000. `recovery.consecutiveFailureThreshold` defaults to 20 and is bounded at
10,000. The Host uses the configured concurrency and rate while preserving per-execution fences.
The API does not guarantee exactly-once external effects; effect destinations must retain their
stable idempotency behavior.

Batch receipts and audit rows are scoped in PostgreSQL. Receipts follow the scope's receipt retention
policy: no configured TTL retains them; a configured TTL removes only terminal completed or
cancelled batches, while running, paused, and tripped batches remain recoverable. SDK metrics use
closed outcome and transition labels and omit batch IDs, execution IDs, principals, and selector
values. Integration evidence includes the 1,000-execution rate/concurrency soak, PostgreSQL restart
and reauthorization, per-item revision/purge/lease handling, and the common SDK corpus.
