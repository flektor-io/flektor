import { expect, test } from 'bun:test';
import type {
  ArchiveCommandRequest,
  ArchiveScope,
  FlektorControlClient,
  GetArchivedExecutionResponse,
  QueryArchiveRequest,
  RestoreArchiveResponse,
} from '@flektor-io/client';
import {
  ArchiveOperations,
  type ArchiveExecution,
} from '../archive.js';

test('rfc020_12b exercises all archive operations through the SDK client', async () => {
  // Arrange
  const scope = {
    organization: 'test-org',
    project: 'test-project',
    environment: 'test',
  };
  const archiveScope: ArchiveScope = {
    organizationId: scope.organization,
    projectId: scope.project,
    environment: scope.environment,
  };
  const execution: ArchiveExecution = {
    executionId: 'execution-1',
    runId: 'run-1',
  };
  const event = { kind: 'finished', output: { accepted: true } };
  const archived = {
    archiveId: 'archive-1',
    execution,
    workflowId: 'orders',
    terminalStatus: 'succeeded',
    archivedAt: '2026-10-12T00:00:00Z',
    manifestDigest: 'sha256:archive',
    source: 'retention',
    ageSeconds: 10,
  };
  const history: GetArchivedExecutionResponse = {
    ...archived,
    readPoint: 7,
    eventsJson: [Buffer.from(JSON.stringify(event)).toString('base64')],
  };
  const outputs: Record<ArchiveCommandRequest['operation'], unknown> = {
    export: {
      archiveId: 'archive-1',
      manifestDigest: 'sha256:archive',
      readPoint: 7,
      archivedAt: '2026-10-12T00:00:00Z',
    },
    purge: {
      execution,
      archiveId: 'archive-1',
      commandId: 'purge-1',
      fingerprint: 'sha256:purge',
      verifiedAt: '2026-10-12T00:00:00Z',
      purgedAt: '2026-10-12T00:00:01Z',
      duplicate: false,
    },
    purgeBlockers: { blockers: [] },
    setHold: {
      execution,
      commandId: 'hold-1',
      fingerprint: 'sha256:hold',
      held: true,
      recordedAt: '2026-10-12T00:00:00Z',
      duplicate: false,
    },
    getPolicy: null,
    setPolicy: { revision: 1, policy: {} },
  };
  const invoked: ArchiveCommandRequest[] = [];
  const direct: string[] = [];
  const client = {
    invokeArchive: async (request: ArchiveCommandRequest) => {
      invoked.push(request);
      return { outputJson: JSON.stringify(outputs[request.operation]) };
    },
    queryArchive: async (request: QueryArchiveRequest) => {
      direct.push(`QueryArchive:${JSON.stringify(request.scope)}`);
      return { executions: [archived], nextCursor: 'page-2' };
    },
    getArchivedExecution: async (request: { scope: ArchiveScope }) => {
      direct.push(`GetArchivedExecution:${JSON.stringify(request.scope)}`);
      return history;
    },
    restoreArchive: async (request: { scope: ArchiveScope }) => {
      direct.push(`RestoreArchive:${JSON.stringify(request.scope)}`);
      return { execution: history } satisfies RestoreArchiveResponse;
    },
  } as unknown as FlektorControlClient;
  const archive = new ArchiveOperations(client, scope, 1_000);

  // Act
  const exported = await archive.export(execution);
  const purged = await archive.purge(execution, 'purge-1');
  const blockers = await archive.purgeBlockers(execution);
  const hold = await archive.setHold({
    execution,
    commandId: 'hold-1',
    held: true,
    reason: 'legal request',
  });
  const policy = await archive.policy();
  const updatedPolicy = await archive.setPolicy({
    policy: {},
    commandId: 'policy-1',
  });
  const page = await archive.query({ workflowId: 'orders' });
  const loaded = await archive.get(execution);
  const restored = await archive.restore(execution, 'restore-1');

  // Assert
  expect(exported.archiveId).toBe('archive-1');
  expect(purged.commandId).toBe('purge-1');
  expect(blockers).toEqual([]);
  expect(hold.held).toBe(true);
  expect(policy).toBeNull();
  expect(updatedPolicy.revision).toBe(1);
  expect(page.executions[0]?.execution).toEqual(execution);
  expect(loaded.events).toEqual([event]);
  expect(restored.events).toEqual([event]);
  expect(invoked.map((request) => request.operation)).toEqual([
    'export',
    'purge',
    'purgeBlockers',
    'setHold',
    'getPolicy',
    'setPolicy',
  ]);
  expect(invoked.map((request) => request.scope)).toEqual([
    archiveScope,
    archiveScope,
    archiveScope,
    archiveScope,
    archiveScope,
    archiveScope,
  ]);
  expect(direct).toEqual([
    `QueryArchive:${JSON.stringify(archiveScope)}`,
    `GetArchivedExecution:${JSON.stringify(archiveScope)}`,
    `RestoreArchive:${JSON.stringify(archiveScope)}`,
  ]);
});
