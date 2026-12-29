import { randomUUID } from 'node:crypto';
import { existsSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { resolve } from 'node:path';
import { expect, test } from 'bun:test';
import { defineCodeWorkflow } from '@flektor-io/code';
import { FlektorError } from '@flektor-io/core';
import type { JsonValue } from '@flektor-io/types';
import { Flektor, Workflow } from '../index.js';
import type { HostDurabilityOptions } from '../runtime.js';
import type { ExecutionReference } from '../runtime-api.js';

const repositoryRoot = resolve(import.meta.dirname, '../../../../../../');
const packageManifest = resolve(
  import.meta.dirname,
  '../../dist/bin/manifest.json',
);
const localAssets = process.env.FLEKTOR_NATIVE_RUNTIME_ASSET_DIR;
const postgresTest =
  process.env.FLEKTOR_RUN_DURABLE_TYPESCRIPT_CONFORMANCE === '1' &&
  localAssets !== undefined &&
  existsSync(packageManifest) &&
  existsSync(localAssets) &&
  process.env.FLEKTOR_DATABASE_URL !== undefined &&
  process.env.FLEKTOR_TEST_PROMISE_KEY !== undefined
    ? test
    : test.skip;

type StorageModule = NonNullable<HostDurabilityOptions['modules']>[number];

postgresTest(
  'a PostgreSQL Host settles a promise after a restart',
  async () => {
    // Arrange
    const durability: HostDurabilityOptions = {
      ...installModules(['promises']),
      promiseEscrowKey: {
        type: 'secret_ref',
        ref: 'env:FLEKTOR_TEST_PROMISE_KEY',
      },
    };
    let publishToken: (token: string) => void = () => {};
    const published = new Promise<string>((resolveToken) => {
      publishToken = resolveToken;
    });
    const workflow = () =>
      defineCodeWorkflow<Record<string, never>, { approved: boolean }>({
        id: 'durable-approval',
        version: '1.0.0',
        inputSchema: { type: 'object', additionalProperties: false },
        outputSchema: {
          type: 'object',
          required: ['approved'],
          properties: { approved: { type: 'boolean' } },
          additionalProperties: false,
        },
        run: async (context) => {
          const token: JsonValue = await context.promise.createAwakeable(
            'approval',
            600_000,
          );
          await context.boundary('publish-token', token, (value) => {
            publishToken(String(value));
            return true;
          });
          return context.promise.get<{ approved: boolean }>('approval');
        },
      });
    const settlement = { idempotencyKey: 'approve-order' };
    const start = { requestId: randomUUID(), idempotencyKey: randomUUID() };
    let host: Flektor | undefined = await openHost(durability);
    try {
      const execution = await host.start(
        await host.register(workflow()),
        {},
        start,
      );
      const { executionId, runId } = await execution.snapshot();
      const token = await published;
      await waitForSuspension(host, { executionId, runId });
      await execution.close();
      await host.close();
      host = undefined;

      // Act
      host = await openHost(durability);
      const registration = await host.register(workflow());
      const receipt = await host.events.promises.resolve(
        token,
        { approved: true },
        settlement,
      );
      const repeated = await host.events.promises.resolve(
        token,
        { approved: true },
        settlement,
      );
      const recovered = await host.start(
        registration,
        {},
        { ...start, executionId },
      );
      const result = await recovered.result();
      await recovered.close();

      // Assert
      expect(receipt.duplicate).toBe(false);
      expect(repeated.duplicate).toBe(true);
      expect(result.status).toBe('succeeded');
      expect(result.output).toEqual({ approved: true });
    } finally {
      await host?.close();
    }
  },
  180_000,
);

postgresTest(
  'a PostgreSQL Host runs its schedules after a restart',
  async () => {
    // Arrange
    const durability = installModules(['schedules']);
    let host: Flektor | undefined = await openHost(durability);
    try {
      const registration = await host.register(reportWorkflow());
      const created = await host.workflows.schedules.create({
        scheduleId: 'report',
        workflow: {
          id: 'scheduled-report',
          version: registration.workflowVersion,
        },
        spec: {
          expression: { kind: 'interval', everyMs: 1_000 },
          overlap: 'allow',
          maxBackfill: 2,
        },
      });
      await host.close();
      host = undefined;

      // Act
      host = await openHost(durability);
      await host.register(reportWorkflow());
      const schedules = host.workflows.schedules;
      const stored = await schedules.get('report');
      const triggered = await schedules.trigger('report', {
        triggerId: 'manual',
        expectedRevision: created.revision,
      });
      const triggeredNow = await schedules.trigger('report');
      const backfilled = await schedules.backfill('report', {
        from: '2026-12-24T00:00:00Z',
        to: '2026-12-24T00:00:02Z',
        maxOccurrences: 2,
        expectedRevision: created.revision,
      });

      // Assert
      expect(created.duplicate).toBe(false);
      expect(String(created.revision)).toBe('1');
      expect(stored.status).toBe('active');
      expect(triggered.occurrences).toHaveLength(1);
      expect(triggered.occurrences[0]?.outcome).toBe('created');
      expect(triggeredNow.occurrences).toHaveLength(1);
      expect(backfilled.occurrences).toHaveLength(2);
    } finally {
      await host?.close();
    }
  },
  180_000,
);

postgresTest(
  'a PostgreSQL Host without the modules reports the missing capability',
  async () => {
    // Arrange
    const host = await openHost(installModules([]));
    try {
      // Act
      const codes = await Promise.all([
        errorCode(host.workflows.schedules.get('report')),
        errorCode(host.workflows.schedules.trigger('report')),
        errorCode(host.events.promises.resolve('ab'.repeat(32), true)),
      ]);

      // Assert
      expect(codes).toEqual([
        'SCHEDULES_UNAVAILABLE',
        'SCHEDULES_UNAVAILABLE',
        'PROMISE_DURABILITY_UNAVAILABLE',
      ]);
    } finally {
      await host.close();
    }
  },
  180_000,
);

postgresTest(
  'a PostgreSQL Host rejects a workflow that declares an application function',
  async () => {
    // Arrange
    const host = await openHost(installModules([]));
    try {
      host.functions.register({
        name: 'app.double',
        version: '1',
        args: 1,
        fn: (value) => value,
      });

      // Act
      const code = await errorCode(host.register(functionWorkflow()));

      // Assert
      expect(code).toBe('INVALID_WORKFLOW');
    } finally {
      await host.close();
    }
  },
  180_000,
);

function functionWorkflow() {
  return Workflow.fromJSON({
    apiVersion: '1.0.0',
    workflow: { id: 'doubled-report', entry: ['finish'] },
    functions: [{ name: 'app.double', version: '1', args: 1 }],
    nodes: [
      {
        id: 'finish',
        operation: 'core.end',
        input: { doubled: '=app.double(2)' },
      },
    ],
    edges: [],
  } as never);
}

function reportWorkflow() {
  return Workflow.fromJSON({
    apiVersion: '1.0.0',
    workflow: { id: 'scheduled-report', entry: ['finish'] },
    nodes: [{ id: 'finish', operation: 'core.end', input: { reported: true } }],
    edges: [],
  } as never);
}

function openHost(durability: HostDurabilityOptions): Promise<Flektor> {
  return Flektor.create({
    scope: {
      organization: 'local',
      project: 'test-project',
      environment: 'test',
    },
    durability,
    worker: { concurrency: 2 },
    startupTimeoutMs: 30_000,
  });
}

async function waitForSuspension(
  host: Flektor,
  execution: ExecutionReference,
): Promise<void> {
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline) {
    const trace = await host.executions.trace(execution);
    if (JSON.stringify(trace).includes('"status":"waiting"')) return;
    await new Promise((resolveDelay) => setTimeout(resolveDelay, 25));
  }
  throw new Error('the workflow did not wait for its approval');
}

async function errorCode(call: Promise<unknown>): Promise<string> {
  try {
    await call;
    return 'accepted';
  } catch (error) {
    if (!(error instanceof FlektorError)) throw error;
    return error.code;
  }
}

function installModules(
  modules: readonly StorageModule[],
): HostDurabilityOptions {
  const schema = `flektor_ts_${randomUUID().replaceAll('-', '')}`;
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
      'postgres',
      '--connection-ref',
      'env:FLEKTOR_DATABASE_URL',
      '--schema',
      schema,
      ...modules.flatMap((module) => ['--module', module]),
    ],
    { cwd: repositoryRoot, encoding: 'utf8', timeout: 300_000 },
  );
  if (result.error !== undefined || result.status !== 0)
    throw new Error(
      `flektorctl storage migrate failed with status ${result.status ?? 'unavailable'}`,
    );
  return {
    backend: 'postgres',
    connection: { type: 'secret_ref', ref: 'env:FLEKTOR_DATABASE_URL' },
    schema,
    modules: [...modules],
  };
}
