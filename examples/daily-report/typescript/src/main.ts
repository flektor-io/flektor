// Sends the sales report every day at 08:00 UTC. It also triggers one report
// right away, so you can see it work.
//
// Schedules need PostgreSQL: set FLEKTOR_DATABASE_URL.
import { readFile } from 'node:fs/promises';
import { setTimeout } from 'node:timers/promises';
import { defineHostOperator, Flektor, Workflow } from '@flektor-io/sdk';
import { sendReport, summarizeSales } from './operations.ts';

const app = await Flektor.create({
  scope: {
    organization: 'local',
    project: 'reports',
    environment: 'development',
  },
  hostOperators: [
    defineHostOperator({
      kind: 'APP.SALES:SUMMARIZE',
      effect: 'idempotent_by_key',
      run: summarizeSales,
    }),
    defineHostOperator({
      kind: 'APP.REPORT:SEND',
      effect: 'idempotent_by_key',
      run: sendReport,
    }),
  ],
  durability: {
    backend: 'postgres',
    connection: { type: 'secret_ref', ref: 'env:FLEKTOR_DATABASE_URL' },
    schema: 'flektor',
    modules: ['schedules'],
  },
});

try {
  const source = await readFile(
    new URL('../../workflow.yaml', import.meta.url),
    'utf8',
  );
  const registration = await app.register(Workflow.fromYAML(source));

  // The command id makes this safe to repeat every time the program starts.
  const { scheduleId } = await app.workflows.schedules.create({
    scheduleId: 'daily-sales-report',
    workflow: {
      id: registration.workflowId,
      version: registration.workflowVersion,
    },
    spec: { expression: { kind: 'cron', expression: '0 8 * * *' } },
    commandId: 'create-daily-sales-report',
  });

  await app.workflows.schedules.trigger(scheduleId);

  // Time for the report that was just triggered to finish.
  await setTimeout(3_000);
} finally {
  await app.close();
}
