import { randomUUID } from 'node:crypto';
import { existsSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { resolve } from 'node:path';
import { expect, test } from 'bun:test';
import { defineHostOperator, Flektor, Workflow } from '../index.js';
import type { HostDurabilityOptions } from '../runtime.js';

const repositoryRoot = resolve(import.meta.dirname, '../../../../../../');
const packageManifest = resolve(
  import.meta.dirname,
  '../../dist/bin/manifest.json',
);
const localAssets = process.env.FLEKTOR_NATIVE_RUNTIME_ASSET_DIR;
const durabilityConformanceEnabled =
  process.env.FLEKTOR_RUN_DURABLE_TYPESCRIPT_CONFORMANCE === '1' &&
  localAssets !== undefined &&
  existsSync(packageManifest) &&
  existsSync(localAssets);
const postgresTest =
  durabilityConformanceEnabled && process.env.FLEKTOR_DATABASE_URL !== undefined
    ? test
    : test.skip;

postgresTest(
  'PostgreSQL replay skips a completed host operator after Host restart',
  async () => {
    // Arrange
    const schema = `flektor_ts_${randomUUID().replaceAll('-', '')}`;
    const durability: HostDurabilityOptions = {
      backend: 'postgres',
      connection: { type: 'secret_ref', ref: 'env:FLEKTOR_DATABASE_URL' },
      schema,
    };

    // Act
    migrateStorage([
      'postgres',
      '--connection-ref',
      'env:FLEKTOR_DATABASE_URL',
      '--schema',
      schema,
    ]);
    await expectDurableRecovery('postgres', durability);

    // Assert
    expect(durability.schema).toBe(schema);
  },
  180_000,
);

async function expectDurableRecovery(
  backend: 'postgres',
  durability: HostDurabilityOptions,
): Promise<void> {
  const workflowId = `durable-recovery-${backend}-${randomUUID()}`;
  const eventName = `${workflowId}.released`;
  const correlationKey = randomUUID();
  const executionKey = randomUUID();
  let operatorInvocations = 0;
  const hostOperator = defineHostOperator({
    kind: 'APP.TEST:DURABLE_RECOVERY',
    version: '1.0.0',
    effect: 'idempotent',
    timeoutMs: 5_000,
    inputSchema: {
      type: 'object',
      required: ['value'],
      properties: { value: { type: 'integer' } },
      additionalProperties: false,
    },
    outputSchema: {
      type: 'object',
      required: ['value'],
      properties: { value: { type: 'integer' } },
      additionalProperties: false,
    },
    summary: 'Return a value for durable replay conformance',
    example: { value: 42 },
    run: async (input) => {
      operatorInvocations += 1;
      return input;
    },
  });
  const startOptions = {
    requestId: `${executionKey}-request`,
    idempotencyKey: `${executionKey}-idempotency`,
  };
  const workflow = Workflow.fromJSON({
    apiVersion: '1.0.0',
    workflow: { id: workflowId, entry: ['operator'] },
    nodes: [
      {
        id: 'operator',
        operation: 'APP.TEST:DURABLE_RECOVERY',
        input: { value: 42 },
      },
      {
        id: 'wait',
        operation: 'core.wait_event',
        input: { eventName, correlationKey, timeoutMs: 60_000 },
      },
      { id: 'finish', operation: 'core.end', input: { answer: 42 } },
    ],
    edges: [
      { from: 'operator', to: 'wait' },
      { from: 'wait', to: 'finish' },
    ],
    eventCatalog: {
      revision: '1',
      events: { [eventName]: { name: eventName, schema: { type: 'object' } } },
    },
  } as never);

  let beforeRestart: Flektor | undefined;
  let interrupted: Awaited<ReturnType<Flektor['start']>> | undefined;
  let afterRestart: Flektor | undefined;
  let recovered: Awaited<ReturnType<Flektor['start']>> | undefined;
  try {
    beforeRestart = await Flektor.create({
      scope: {
        organization: 'local',
        project: 'test-project',
        environment: 'test',
      },
      durability,
      worker: { concurrency: 2 },
      hostOperators: [hostOperator],
      startupTimeoutMs: 30_000,
    });
    const registration = await beforeRestart.register(workflow);
    interrupted = await beforeRestart.start(registration, {}, startOptions);
    const snapshot = await interrupted.snapshot();
    const executionId = snapshot.executionId;
    const runId = snapshot.runId;

    await waitForTimelineEntry(
      beforeRestart,
      executionId,
      runId,
      (entry) => entry.kind === 'node_finished' && entry.nodeId === 'operator',
    );
    expect(operatorInvocations).toBe(1);

    expect(['succeeded', 'completed', 'failed']).not.toContain(snapshot.status);
    await interrupted.close();
    interrupted = undefined;
    await beforeRestart.close();
    beforeRestart = undefined;

    afterRestart = await Flektor.create({
      scope: {
        organization: 'local',
        project: 'test-project',
        environment: 'test',
      },
      durability,
      worker: { concurrency: 2 },
      hostOperators: [hostOperator],
      startupTimeoutMs: 30_000,
    });
    const recoveredRegistration = await afterRestart.register(workflow);
    await afterRestart.events.publish({
      eventId: `${executionId}-release`,
      eventName,
      correlationKey,
      payload: { released: true },
    });
    recovered = await afterRestart.start(
      recoveredRegistration,
      {},
      { ...startOptions, executionId },
    );
    const result = await recovered.result();

    // Assert
    expect(result.executionId).toBe(executionId);
    expect(result.status).toBe('succeeded');
    expect(result.output).toEqual({ answer: 42 });
    expect(operatorInvocations).toBe(1);
  } finally {
    await recovered?.close();
    await afterRestart?.close();
    await interrupted?.close();
    await beforeRestart?.close();
  }
}

async function waitForTimelineEntry(
  host: Flektor,
  executionId: string,
  runId: string,
  matches: (entry: {
    readonly kind: string;
    readonly nodeId: string;
  }) => boolean,
): Promise<void> {
  const deadline = Date.now() + 30_000;
  let observedEntries: string[] = [];
  while (Date.now() < deadline) {
    const timeline = await host.executions.timeline({
      execution: { executionId, runId },
      pageSize: 100,
    });
    observedEntries = timeline.entries.map(
      (entry) => `${entry.kind}:${entry.nodeId}`,
    );
    if (timeline.entries.some(matches)) return;
    await new Promise((resolveDelay) => setTimeout(resolveDelay, 25));
  }
  throw new Error(
    `host operator did not complete for execution ${executionId}; timeline: ${observedEntries.join(', ')}`,
  );
}

function migrateStorage(arguments_: readonly string[]): void {
  const result = spawnSync(
    'cargo',
    [
      'run',
      '--locked',
      '-p',
      'flektor-app-cli',
      '--bin',
      'flektorctl',
      '--',
      'storage',
      'migrate',
      ...arguments_,
    ],
    { cwd: repositoryRoot, encoding: 'utf8', timeout: 300_000 },
  );
  if (result.error !== undefined || result.status !== 0)
    throw new Error(
      `flektorctl storage migrate failed with status ${result.status ?? 'unavailable'}`,
    );
}
