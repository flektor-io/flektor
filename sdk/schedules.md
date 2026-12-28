# Durable schedules

Schedules are opt-in Host operations. Select the PostgreSQL
[`schedules` module](../hosting/postgres.md#schema-modules) in the durability options and in
`flektorctl storage migrate postgres --module schedules`. The Host then connects the schedule store and
runs its dispatcher until it closes. Any other Host reports `SCHEDULES_UNAVAILABLE`. The Host is the
authority for schedule validation, occurrence identity, and dispatch semantics.

## Definition

```json
{
  "expression": { "kind": "interval", "everyMs": 3600000 },
  "timezone": "UTC",
  "overlap": "skip",
  "skipIfSucceeded": true,
  "catchupWindowMs": 3600000,
  "maxBackfill": 24
}
```

Each schedule targets one workflow version selector. Use an exact version when the schedule must
stay pinned, or a tag when it should follow a controlled promotion:

```json
{ "version": "3.2.1" }
```

```json
{ "versionTag": "stable" }
```

Rust uses `ScheduleTarget::Version("3.2.1".into())` or
`ScheduleTarget::VersionTag("stable".into())`; TypeScript uses `{ version: "3.2.1" }` or
`{ versionTag: "stable" }`. A tag is resolved when each occurrence is dispatched. The schedule
record retains the selector, while the occurrence receipt records `resolvedVersion`. A later tag move
therefore affects future occurrences and does not change an occurrence already claimed or settled.
If the resolved target version is disabled, the occurrence is skipped with the stable code
`SCHEDULE_OCCURRENCE_SKIP_CODE_TARGET_DISABLED`; the schedule continues.

`expression.kind` is `cron` (with `expression`), `interval` (with `everyMs`), or `calendar` (with
`dates`). Overlap is `skip`, `allow`, `cancel_previous`, or `buffer_one`. Only `expression` is
required. The defaults are the `UTC` timezone, `skip`, no catch-up window, and no backfill.

## Operations and limits

The API supports `create`, `get`, `list`, `update`, `pause`, `resume`, `delete`, `trigger`, and
`backfill`. Mutations use command IDs and typed receipts; update, pause, resume, delete,
trigger, and backfill also need the current schedule revision and reject a stale one. Repeating a trigger ID returns the original receipt and does not advance the recurring
schedule.

Backfill covers `(from, to]`, requires a positive occurrence limit, and supports at most 31 days and
the lower of the schedule's `maxBackfill` and 100. Oversized requests fail rather than truncate.
Retried commands replay their durable receipt and resume pending dispatch.

Mutations require `schedule.control`; backfill also requires `schedule.backfill`. Runtime settings
`schedules.maxBackfillRangeMs`, `schedules.maxBackfillOccurrences`, and
`schedules.maxConcurrentBackfillsPerScope` are startup-only. Their defaults are respectively
31 days, 100, and 1; concurrent backfills accept values from 1 to 32.

Stable errors include `SCHEDULES_UNAVAILABLE`, `SCHEDULE_BACKFILL_TOO_LARGE`,
`SCHEDULE_TRIGGER_CONFLICT`, and retryable `SCHEDULE_BACKFILL_BUSY`. Error envelopes keep stable
codes and classifications and omit schedule payloads and user values.

## SDK entry points

Rust:

```rust
use flektor_sdk::client::{ScheduleDefinition, ScheduleSpec};
use flektor_sdk::{Flektor, WorkflowRegistration};

async fn report_every_morning(
    app: &Flektor,
    report: &WorkflowRegistration,
) -> Result<(), Box<dyn std::error::Error>> {
    let every_morning = ScheduleDefinition::for_registration(
        "daily-report",
        report,
        ScheduleSpec::cron("0 8 * * *").with_timezone("America/New_York"),
    );
    let schedules = app.workflows().schedules();
    schedules.create(&every_morning, "create-daily-report").await?;
    schedules
        .trigger("daily-report", "manual-1", "trigger-1", None)
        .await?;
    Ok(())
}
```

TypeScript:

```ts
await app.workflows.schedules.create({
  scheduleId: 'daily-report',
  workflow: { id: report.workflowId, version: report.workflowVersion },
  spec: {
    expression: { kind: 'cron', expression: '0 8 * * *' },
    timezone: 'America/New_York',
  },
});
await app.workflows.schedules.trigger('daily-report');
```

TypeScript creates `commandId` and `triggerId` when you omit them. Pass your own values when the
command must be safe to repeat after a restart.

See the [batch operations
guide](../docs/operations/batch-recovery.md) for pinned-version fleet migration and retirement. See the [scheduling
guide](../docs/features/14-scheduling-and-concurrent-execution.md), [Host guide](../docs/features/20-host-workers-and-remote-execution.md),
and [configuration guide](../docs/features/21-configuration-and-deployment.md) for composition and
deployment requirements.
