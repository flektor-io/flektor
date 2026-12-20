import { expect, it } from 'bun:test';
import { Flektor } from '../index.js';

const endpoint = process.env.FLEKTOR_MIGRATION_LIVE_ENDPOINT;
const token = process.env.FLEKTOR_MIGRATION_LIVE_TOKEN;
const liveTest = endpoint && token ? it : it.skip;

liveTest(
  'migration lifecycle recovers after a live Host Apply response is lost',
  async () => {
    // Arrange
    if (!endpoint || !token) {
      throw new Error('live Host endpoint and token are required');
    }
    const session = await Flektor.connect({
      scope: {
        organization: 'test-org',
        project: 'test-project',
        environment: 'test',
      },
      endpoint,
      token,
    });
    try {
      const migrations = session.executions.migrations;
      const execution = {
        executionId: 'migration-typescript-stale',
        runId: 'run-0',
      };
      const blocked = await migrations.plan(
        { executionId: 'migration-typescript-leased', runId: 'run-0' },
        '2.0.0',
      );

      // Act
      const plan = await migrations.plan(execution, '2.0.0');
      const commandId = 'migration-typescript-lost-apply-2';
      let lost: unknown;
      try {
        await migrations.apply(execution, plan, { commandId });
      } catch (error) {
        lost = error;
      }
      const recovered = await migrations.receipt(execution, commandId);
      const duplicate = await migrations.apply(execution, plan, { commandId });
      if (!plan.target) {
        throw new Error(
          'migration plan target is required for the conflict scenario',
        );
      }
      const altered = {
        ...plan,
        target: { ...plan.target, version: '1.0.0' },
      };
      let conflict: unknown;
      try {
        await migrations.apply(execution, altered, { commandId });
      } catch (error) {
        conflict = error;
      }
      let stale: unknown;
      try {
        await migrations.apply(execution, plan, {
          commandId: 'migration-typescript-stale-apply',
        });
      } catch (error) {
        stale = error;
      }

      // Assert
      expect(
        blocked.blockers.some((blocker) => blocker.code === 'active_lease'),
      ).toBe(true);
      expect(plan.classification).toBe('compatible');
      expect(lost).toMatchObject({
        deliveryState: 'outcome_unknown',
        details: { commandId },
      });
      expect(recovered.commandId).toBe(commandId);
      expect(recovered.appliedRevision).toBe('2');
      expect(duplicate.duplicate).toBe(true);
      expect(conflict).toMatchObject({ code: 'MIGRATION_COMMAND_CONFLICT' });
      expect(stale).toMatchObject({ code: 'MIGRATION_PLAN_STALE' });
    } finally {
      await session.close();
    }
  },
);
