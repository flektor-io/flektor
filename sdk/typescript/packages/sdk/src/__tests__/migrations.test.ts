import { expect, it } from 'bun:test';
import type { MigrationPlan } from '@flektor-io/client';
import { Migrations } from '../migrations.js';
import type { ExecutionReference, Worker } from '../runtime-api.js';

it('applies once with the caller command ID and recovers its receipt by command', async () => {
  // Arrange
  const calls: Array<{ method: string; request: unknown }> = [];
  const plan: MigrationPlan = {
    revision: 7,
    source: { workflowId: 'orders', version: '1.0.0', digest: 'sha256:source' },
    target: { workflowId: 'orders', version: '2.0.0', digest: 'sha256:target' },
    transformDigest: '',
    classification: 'compatible',
    steps: [],
    waits: [],
    timers: [],
    activations: [],
    requiredValues: [],
    blockers: [],
    pinDigestBefore: 'sha256:before',
    pinDigestAfter: 'sha256:after',
    expiresAt: '2026-10-24T00:00:30Z',
    planDigest: 'sha256:plan',
  };
  const execution: ExecutionReference = {
    executionId: 'execution-1',
    runId: 'run-1',
  };
  const runtime = {
    info: async () => ({
      descriptor: {
        capabilities: [
          {
            id: 'execution_migration.v1',
            state: 'HOST_CAPABILITY_STATE_AVAILABLE',
          },
        ],
      },
    }),
    planMigration: async (request: unknown) => {
      calls.push({ method: 'plan', request });
      return plan;
    },
    applyMigration: async (request: unknown) => {
      calls.push({ method: 'apply', request });
      return {
        migrationId: 'migration-assigned',
        execution,
        source: plan.source,
        target: plan.target,
        planDigest: plan.planDigest,
        pinDigestBefore: plan.pinDigestBefore,
        pinDigestAfter: plan.pinDigestAfter,
        transformId: 'identity',
        transformVersion: 1,
        duplicate: false,
        appliedAt: '2026-10-24T00:00:00Z',
        appliedRevision: 8,
        commandId: 'migration-command',
      };
    },
    getMigrationReceipt: async (request: unknown) => {
      calls.push({ method: 'receipt', request });
      return {
        migrationId: 'migration-assigned',
        execution,
        source: plan.source,
        target: plan.target,
        planDigest: plan.planDigest,
        pinDigestBefore: plan.pinDigestBefore,
        pinDigestAfter: plan.pinDigestAfter,
        transformId: 'identity',
        transformVersion: 1,
        duplicate: false,
        appliedAt: '2026-10-24T00:00:00Z',
        appliedRevision: 8,
        commandId: 'migration-command',
      };
    },
  } as unknown as Worker;
  const migrations = new Migrations(runtime);

  // Act
  const planned = await migrations.plan(execution, '2.0.0');
  const applied = await migrations.apply(execution, plan, {
    commandId: 'migration-command',
  });
  const recovered = await migrations.receipt(execution, 'migration-command');

  // Assert
  expect(planned.planDigest).toBe('sha256:plan');
  expect(applied.commandId).toBe('migration-command');
  expect(recovered.commandId).toBe('migration-command');
  expect(calls[1]?.request).toMatchObject({
    execution,
    planDigest: 'sha256:plan',
    expectedRevision: 7,
    commandId: 'migration-command',
  });
  expect(calls[2]?.request).toEqual({
    execution,
    commandId: 'migration-command',
  });
});

it('rejects unsupported hosts before sending a migration plan', async () => {
  // Arrange
  const calls: string[] = [];
  const runtime = {
    info: async () => ({
      descriptor: {
        capabilities: [{ id: 'execution_migration.v1', state: 3 }],
      },
    }),
    planMigration: async () => {
      calls.push('plan');
      throw new Error('plan must not be sent');
    },
  } as unknown as Worker;
  const migrations = new Migrations(runtime);

  // Act
  let error: unknown;
  try {
    await migrations.plan({ executionId: 'execution-1' }, '2.0.0');
  } catch (caught) {
    error = caught;
  }

  // Assert
  expect(error).toMatchObject({
    code: 'MIGRATION_UNSUPPORTED',
    scope: 'engine',
  });
  expect(calls).toEqual([]);
});

it('generates one command ID when apply options omit it', async () => {
  // Arrange
  const calls: Array<{ method: string; request: unknown }> = [];
  const runtime = {
    applyMigration: async (request: unknown) => {
      calls.push({ method: 'apply', request });
      return {};
    },
  } as unknown as Worker;
  const migrations = new Migrations(runtime);

  // Act
  await migrations.apply(
    { executionId: 'execution-1' },
    {
      revision: 7,
      source: {
        workflowId: 'orders',
        version: '1.0.0',
        digest: 'sha256:source',
      },
      target: {
        workflowId: 'orders',
        version: '2.0.0',
        digest: 'sha256:target',
      },
      transformDigest: '',
      classification: 'compatible',
      steps: [],
      waits: [],
      timers: [],
      activations: [],
      requiredValues: [],
      blockers: [],
      pinDigestBefore: 'sha256:before',
      pinDigestAfter: 'sha256:after',
      expiresAt: '2026-10-24T00:00:30Z',
      planDigest: 'sha256:plan',
    },
  );

  // Assert
  const request = calls[0]?.request as { commandId?: string } | undefined;
  expect(request?.commandId).toMatch(/^migration-[0-9a-f-]{36}$/);
});
