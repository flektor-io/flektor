import { randomUUID } from 'node:crypto';
import { FlektorError } from '@flektor-io/core';
import type { MigrationPlan, MigrationReceipt } from '@flektor-io/client';
import type { ExecutionReference, Worker } from './runtime-api.js';

export type {
  MigrationActivationSummary,
  MigrationBlocker,
  MigrationPlan,
  MigrationPlanStep,
  MigrationReceipt,
  MigrationVersionDigest,
  MigrationWaitSummary,
} from '@flektor-io/client';

const MIGRATION_CAPABILITY = 'execution_migration.v1';

export type MigrationApplyOptions = {
  readonly commandId?: string;
};

export class Migrations {
  constructor(private readonly runtime: Worker) {}

  async plan(
    execution: ExecutionReference,
    targetVersion: string,
    transformDigest = '',
  ): Promise<MigrationPlan> {
    await this.ensureSupported();
    return this.runtime.planMigration({
      execution: {
        executionId: execution.executionId,
        ...(execution.runId === undefined ? {} : { runId: execution.runId }),
      },
      targetVersion,
      transformDigest,
    });
  }

  private async ensureSupported(): Promise<void> {
    const info = await this.runtime.info();
    const capability = info.descriptor?.capabilities.find(
      (item) => item.id === MIGRATION_CAPABILITY,
    );
    const capabilityState: unknown = capability?.state;
    if (
      capabilityState !== 1 &&
      capabilityState !== 'HOST_CAPABILITY_STATE_AVAILABLE'
    ) {
      throw new FlektorError(
        'MIGRATION_UNSUPPORTED',
        'Host does not support durable execution migration',
        undefined,
        { scope: 'engine', phase: 'persistence' },
      );
    }
  }

  apply(
    execution: ExecutionReference,
    plan: MigrationPlan,
    options: MigrationApplyOptions = {},
  ): Promise<MigrationReceipt> {
    return this.runtime.applyMigration({
      execution: {
        executionId: execution.executionId,
        ...(execution.runId === undefined ? {} : { runId: execution.runId }),
      },
      planDigest: plan.planDigest,
      expectedRevision: plan.revision,
      commandId: options.commandId?.trim() || `migration-${randomUUID()}`,
      planExpiresAt: plan.expiresAt,
      targetVersion: plan.target?.version ?? '',
      transformDigest: plan.transformDigest,
    });
  }

  receipt(
    execution: ExecutionReference,
    commandId: string,
  ): Promise<MigrationReceipt> {
    return this.runtime.getMigrationReceipt({
      execution: {
        executionId: execution.executionId,
        ...(execution.runId === undefined ? {} : { runId: execution.runId }),
      },
      commandId,
    });
  }

  receiptByMigrationId(migrationId: string): Promise<MigrationReceipt> {
    return this.runtime.getMigrationReceipt({ migrationId });
  }
}
