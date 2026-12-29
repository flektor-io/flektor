import { describe, expect, it } from 'bun:test';
import { createRouterTransport } from '@connectrpc/connect';
import { EngineService } from '../../.generated/proto/contracts/1.0.0/proto/flektor_engine_v1_pb.js';
import { ControlService } from '../../.generated/proto/transport/proto/flektor_control_v1_pb.js';
import { PortBridgeService } from '../../.generated/proto/transport/proto/flektor_port_bridge_v1_pb.js';
import {
  ConnectPortBridgeTransport,
  ConnectRpcTransport,
  FlektorPluginDataClient,
  FlektorPluginClient,
  FlektorPluginHostClient,
  FlektorControlClient,
  FlektorEngineClient,
  MemoryTransport,
  normalizeInt64,
} from '../index.js';

const defaultScope = {
  organization: 'test-org',
  project: 'default',
  environment: 'test',
} as const;

describe('client', () => {
  it('maps plugin client operations across unary and streaming services', async () => {
    // Arrange
    const transport = new MemoryTransport()
      .handle('/flektor.plugin.v1.PluginService/Handshake', () => ({
        protocol: 'flektor.plugin.v1',
      }))
      .handle('/flektor.plugin.v1.PluginService/Describe', () => ({
        pluginId: 'test.echo',
      }))
      .handle('/flektor.plugin.v1.PluginService/ResolveSecret', () => ({
        value: 'resolved',
      }))
      .handle('/flektor.plugin.v1.PluginService/Health', () => ({
        ready: true,
      }))
      .handle('/flektor.plugin.v1.PluginService/Shutdown', () => ({
        accepted: true,
      }))
      .handle('/flektor.plugin.v1.PluginHostService/InvokeCapability', () => ({
        output: { ok: true },
      }))
      .handleStream(
        '/flektor.plugin.v1.PluginService/Execute',
        async function* () {
          yield { output: { ok: true } };
        },
      )
      .handleStream(
        '/flektor.plugin.v1.PluginDataService/WriteArtifact',
        async function* () {
          yield { accepted: true };
        },
      )
      .handleStream(
        '/flektor.plugin.v1.PluginDataService/OpenArtifactRead',
        async function* () {
          yield { bytes: 'chunk' };
        },
      );
    const client = new FlektorPluginClient(transport);
    const hostClient = new FlektorPluginHostClient(transport);
    const dataClient = new FlektorPluginDataClient(transport);

    // Act
    const handshake = await client.handshake({});
    const description = await client.describe({});
    const streamedExecution = [];
    for await (const item of client.execute({})) streamedExecution.push(item);
    const secret = await client.resolveSecret({});
    const capability = await hostClient.invokeCapability({});
    const health = await client.health();
    const shutdown = await client.shutdown();
    const writeChunks = [];
    for await (const item of dataClient.writeArtifact({}))
      writeChunks.push(item);
    const artifactChunks = [];
    for await (const item of dataClient.openArtifactRead({}))
      artifactChunks.push(item);

    // Assert
    expect(handshake).toEqual({ protocol: 'flektor.plugin.v1' });
    expect(description).toEqual({ pluginId: 'test.echo' });
    expect(streamedExecution).toEqual([{ output: { ok: true } }]);
    expect(secret).toEqual({ value: 'resolved' });
    expect(capability).toEqual({ output: { ok: true } });
    expect(health).toEqual({ ready: true });
    expect(shutdown).toEqual({ accepted: true });
    expect(writeChunks).toEqual([{ accepted: true }]);
    expect(artifactChunks).toEqual([{ bytes: 'chunk' }]);
    expect(transport.calls.map((call) => call.path)).toEqual([
      '/flektor.plugin.v1.PluginService/Handshake',
      '/flektor.plugin.v1.PluginService/Describe',
      '/flektor.plugin.v1.PluginService/Execute',
      '/flektor.plugin.v1.PluginService/ResolveSecret',
      '/flektor.plugin.v1.PluginHostService/InvokeCapability',
      '/flektor.plugin.v1.PluginService/Health',
      '/flektor.plugin.v1.PluginService/Shutdown',
      '/flektor.plugin.v1.PluginDataService/WriteArtifact',
      '/flektor.plugin.v1.PluginDataService/OpenArtifactRead',
    ]);
  });

  it('maps client methods to service paths', async () => {
    const transport = new MemoryTransport().handle(
      '/flektor.control.v1.ControlService/GetInfo',
      () => ({ version: '1' }),
    );
    const client = new FlektorControlClient(transport);
    await expect(client.getInfo({ scope: defaultScope })).resolves.toEqual({
      version: '1',
    });
    expect(transport.calls[0]).toEqual({
      path: '/flektor.control.v1.ControlService/GetInfo',
      request: { scope: defaultScope },
    });
  });

  it('maps host status to the additive read-only control RPC', async () => {
    const transport = new MemoryTransport().handle(
      '/flektor.control.v1.ControlService/GetHostStatus',
      (request) => {
        expect(request).toEqual({ scope: defaultScope });
        return {
          lifecycle: 'started',
          readiness: { ready: true, reasons: [] },
        };
      },
    );
    const client = new FlektorControlClient(transport);

    await expect(
      client.getHostStatus({ scope: defaultScope }),
    ).resolves.toMatchObject({
      lifecycle: 'started',
      readiness: { ready: true, reasons: [] },
    });
    expect(transport.calls[0]?.path).toBe(
      '/flektor.control.v1.ControlService/GetHostStatus',
    );
  });

  it('queries live execution visibility with typed filters and cursor fields', async () => {
    // Arrange
    const scope = {
      organization: 'test-org',
      project: 'commerce',
      environment: 'staging',
    };
    const request = {
      scope,
      filter: { statuses: ['running'] },
      order: { key: 'updatedAt' as const, direction: 'descending' as const },
      pageSize: 25,
      cursor: 'opaque-cursor',
    };
    const transport = new MemoryTransport().handle(
      '/flektor.control.v1.ControlService/QueryExecutions',
      () => ({
        executions: [],
        nextCursor: 'next-cursor',
        consistency: {
          indexedThrough: 12,
          readAt: '2026-10-19T00:00:00Z',
          lagMs: 4,
        },
      }),
    );
    const client = new FlektorControlClient(transport);

    // Act
    const page = await client.queryExecutions(request);

    // Assert
    expect(transport.calls[0]).toEqual({
      path: '/flektor.control.v1.ControlService/QueryExecutions',
      request,
    });
    expect(page.nextCursor).toBe('next-cursor');
  });

  it('counts live execution visibility with the same typed filter contract', async () => {
    // Arrange
    const request = {
      scope: {
        organization: 'test-org',
        project: 'commerce',
        environment: 'staging',
      },
      filter: { workflowIds: ['orders'], statuses: ['completed'] },
    };
    const transport = new MemoryTransport().handle(
      '/flektor.control.v1.ControlService/CountExecutions',
      () => ({
        count: 10000,
        atLeast: true,
        consistency: {
          indexedThrough: 20,
          readAt: '2026-10-19T00:00:00Z',
          lagMs: 0,
        },
      }),
    );
    const client = new FlektorControlClient(transport);

    // Act
    const result = await client.countExecutions(request);

    // Assert
    expect(transport.calls[0]).toEqual({
      path: '/flektor.control.v1.ControlService/CountExecutions',
      request,
    });
    expect(result).toMatchObject({ count: 10000, atLeast: true });
  });

  it('maps batch operation RPCs through typed control requests', async () => {
    // Arrange
    const scope = {
      organization: 'test-org',
      project: 'commerce',
      environment: 'staging',
    };
    const transport = new MemoryTransport()
      .handle('/flektor.control.v1.ControlService/PreviewBatch', () => ({
        previewId: 'preview-1',
      }))
      .handle('/flektor.control.v1.ControlService/ApplyBatch', () => ({
        commandId: 'apply-1',
      }))
      .handle('/flektor.control.v1.ControlService/GetBatch', () => ({
        batch: { batchId: 'batch-1' },
        items: [],
      }))
      .handle('/flektor.control.v1.ControlService/PauseBatch', () => ({
        commandId: 'pause-1',
      }))
      .handle('/flektor.control.v1.ControlService/ResumeBatch', () => ({
        commandId: 'resume-1',
      }))
      .handle('/flektor.control.v1.ControlService/CancelBatch', () => ({
        commandId: 'cancel-1',
      }));
    const client = new FlektorControlClient(transport);

    // Act
    await client.previewBatch({
      scope,
      selector: {
        failedNode: 'charge',
        errorCodes: ['NODE_FAILED'],
        pinnedWorkflowVersion: '1.4.0',
        pinnedBuildId: 'build-17',
        statuses: ['RUNNING', 'WAITING'],
      },
      action: { type: 'migrate', targetVersion: '2.0.0' },
    });
    await client.applyBatch({
      scope,
      previewId: 'preview-1',
      previewDigest: `sha256:${'a'.repeat(64)}`,
      commandId: 'apply-1',
    });
    await client.getBatch({ scope, commandId: 'apply-1' });
    await client.pauseBatch({
      scope,
      batchId: 'batch-1',
      expectedRevision: 1,
      commandId: 'pause-1',
    });
    await client.resumeBatch({
      scope,
      batchId: 'batch-1',
      expectedRevision: 2,
      commandId: 'resume-1',
    });
    await client.cancelBatch({
      scope,
      batchId: 'batch-1',
      expectedRevision: 3,
      commandId: 'cancel-1',
    });

    // Assert
    expect(transport.calls.map((call) => call.path)).toEqual([
      '/flektor.control.v1.ControlService/PreviewBatch',
      '/flektor.control.v1.ControlService/ApplyBatch',
      '/flektor.control.v1.ControlService/GetBatch',
      '/flektor.control.v1.ControlService/PauseBatch',
      '/flektor.control.v1.ControlService/ResumeBatch',
      '/flektor.control.v1.ControlService/CancelBatch',
    ]);
    expect(transport.calls[1]?.request).toMatchObject({
      commandId: 'apply-1',
      previewId: 'preview-1',
    });
    expect(transport.calls[0]?.request).toMatchObject({
      action: { type: 'migrate', targetVersion: '2.0.0' },
      selector: {
        pinnedWorkflowVersion: '1.4.0',
        pinnedBuildId: 'build-17',
        statuses: ['RUNNING', 'WAITING'],
      },
    });
    expect(transport.calls[4]?.request).toMatchObject({
      expectedRevision: 2,
      batchId: 'batch-1',
    });
  });

  it('projects definition and runtime profile pins into typed execution details', async () => {
    // Arrange
    const transport = new MemoryTransport().handle(
      '/flektor.control.v1.ControlService/GetExecution',
      () => ({
        definition: {
          scope: 'commerce/staging',
          definitionId: 'orders',
          version: '2.0.0',
          digest: 'sha256:definition',
          versionTag: 'stable',
        },
        runtimeProfile: {
          profileId: 'payments',
          version: 3,
          scope: 'commerce/staging',
          fingerprint: 'sha256:profile',
          configFingerprint: 'sha256:config',
          secretTargets: ['payments/token'],
          resolvedAt: '2026-10-17T00:00:00Z',
        },
      }),
    );
    const client = new FlektorControlClient(transport);

    // Act
    const detail = await client.getExecution({
      scope: {
        organization: 'test-org',
        project: 'default',
        environment: 'test',
      },
      execution: { executionId: 'execution-1', runId: 'run-1' },
    });

    // Assert
    expect(detail.definition?.version).toBe('2.0.0');
    expect(detail.runtimeProfile?.secretTargets).toEqual(['payments/token']);
  });

  it('maps pending gate queries and fenced commands', async () => {
    const scope = {
      organization: 'test-org',
      project: 'default',
      environment: 'test',
    };
    const execution = { executionId: 'exec-1', runId: 'run-1' };
    const transport = new MemoryTransport()
      .handle(
        '/flektor.control.v1.ControlService/GetPendingExecutionStatus',
        (request) => {
          expect(request).toEqual({ scope, execution });
          return {
            execution,
            revision: '3',
            admission: 'held',
            blockedReason: 'pending_gate',
            queue: 'vqueue:default:test:exec-1',
          };
        },
      )
      .handle(
        '/flektor.control.v1.ControlService/HoldPendingGate',
        (request) => {
          expect(request).toMatchObject({
            scope,
            execution,
            gate_id: 'maintenance',
            reason: 'provider maintenance',
            expected_revision: 3n,
            idempotency_key: 'hold-1',
          });
          return { duplicate: false };
        },
      )
      .handle(
        '/flektor.control.v1.ControlService/ReleasePendingGate',
        (request) => {
          expect(request).toMatchObject({
            scope,
            execution,
            gate_id: 'maintenance',
            expected_revision: 4n,
            idempotency_key: 'release-1',
          });
          return { duplicate: false };
        },
      );
    const client = new FlektorControlClient(transport);

    await expect(
      client.getPendingExecutionStatus({ scope, execution }),
    ).resolves.toMatchObject({ admission: 'held', revision: '3' });
    await client.holdPendingGate({
      scope,
      execution,
      gateId: 'maintenance',
      reason: 'provider maintenance',
      expectedRevision: 3,
      idempotencyKey: 'hold-1',
    });
    await client.releasePendingGate({
      scope,
      execution,
      gateId: 'maintenance',
      expectedRevision: 4,
      idempotencyKey: 'release-1',
    });
    expect(transport.calls.map((call) => call.path)).toEqual([
      '/flektor.control.v1.ControlService/GetPendingExecutionStatus',
      '/flektor.control.v1.ControlService/HoldPendingGate',
      '/flektor.control.v1.ControlService/ReleasePendingGate',
    ]);
  });

  it('normalizes 64-bit inputs without rounding unsafe numbers', () => {
    expect(normalizeInt64(7)).toBe(7n);
    expect(normalizeInt64('9007199254740993')).toBe(9007199254740993n);
    expect(() => normalizeInt64(Number.MAX_SAFE_INTEGER + 1)).toThrow(
      'safe integers',
    );
  });

  it('uses generated protobuf descriptors for Connect calls', async () => {
    const transport = createRouterTransport(({ service }) =>
      service(ControlService, {
        registerGraphWorkflow(request) {
          expect(new TextDecoder().decode(request.documentJson)).toBe(
            '{"apiVersion":"1.0.0","eventCatalog":{"revision":"1","events":{"order.created":{"name":"order.created","schema":{"type":"object"}}}}}',
          );
          expect(request.eventCatalogDigest).toBe(
            'sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
          );
          return {
            workflowId: request.workflowId,
            workflowVersion: request.workflowVersion,
            digest: request.digest,
            status: 'registered',
            duplicate: true,
            outcome: 'Created',
          };
        },
      }),
    );
    const client = new FlektorControlClient(new ConnectRpcTransport(transport));

    // Act
    const registration = {
      scope: {
        organization: 'test-org',
        project: 'default',
        environment: 'test',
      },
      workflowId: 'orders',
      version: '1.0.0',
      document: { apiVersion: '1.0.0' },
      digest: 'sha256:digest',
      eventCatalog: {
        revision: '1',
        events: {
          'order.created': {
            name: 'order.created',
            schema: { type: 'object' },
          },
        },
      },
      eventCatalogDigest:
        'sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
    };

    const result = await client.registerGraphWorkflow(registration);

    expect(result).toEqual({
      workflowId: 'orders',
      workflowVersion: '1.0.0',
      digest: 'sha256:digest',
      status: 'registered',
      duplicate: true,
      outcome: 'Created',
    });
  });

  it('sends source-only graph registrations through the remote reference field', async () => {
    const transport = createRouterTransport(({ service }) =>
      service(ControlService, {
        registerGraphWorkflow(request) {
          expect(request.documentJson).toHaveLength(0);
          expect(request.digest).toBe('');
          expect(new TextDecoder().decode(request.sourceRefJson)).toBe(
            '{"referenceType":"git","sourceRef":"https://example.invalid/workflow","parameters":{"path":"workflow.json"},"expectedDigest":"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","revisionHint":"main","entrypoint":"workflow"}',
          );
          return {
            workflowId: request.workflowId,
            workflowVersion: request.workflowVersion,
            digest: 'sha256:resolved',
            status: 'registered',
            duplicate: false,
            outcome: 'Created',
          };
        },
      }),
    );
    const client = new FlektorControlClient(new ConnectRpcTransport(transport));

    await expect(
      client.registerGraphWorkflow({
        scope: {
          organization: 'test-org',
          project: 'default',
          environment: 'test',
        },
        workflowId: 'orders',
        version: '1.0.0',
        sourceRef: {
          referenceType: 'git',
          sourceRef: 'https://example.invalid/workflow',
          parameters: { path: 'workflow.json' },
          expectedDigest:
            'sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
          revisionHint: 'main',
          entrypoint: 'workflow',
        },
      }),
    ).resolves.toMatchObject({ digest: 'sha256:resolved' });
  });

  it('unregisters an exact workflow version through the control protocol', async () => {
    const transport = createRouterTransport(({ service }) =>
      service(ControlService, {
        unregisterWorkflow(request) {
          expect(request.workflowId).toBe('orders');
          expect(request.workflowVersion).toBe('2.0.0');
          expect(request.scope?.project).toBe('default');
          return { removed: true };
        },
      }),
    );
    const client = new FlektorControlClient(new ConnectRpcTransport(transport));

    await expect(
      client.unregisterWorkflow({
        scope: {
          organization: 'test-org',
          project: 'default',
          environment: 'test',
        },
        workflowId: 'orders',
        workflowVersion: '2.0.0',
      }),
    ).resolves.toEqual({ removed: true });
  });

  it('sends each one-of member that a request selects', async () => {
    // Arrange
    const targets: unknown[] = [];
    const outcomes: unknown[] = [];
    const transport = createRouterTransport(({ service }) =>
      service(ControlService, {
        createSchedule(request) {
          targets.push(request.target?.selector);
          return {};
        },
        settlePromise(request) {
          outcomes.push(request.outcome);
          return {};
        },
      }),
    );
    const client = new FlektorControlClient(new ConnectRpcTransport(transport));
    const scope = {
      organization: 'test-org',
      project: 'default',
      environment: 'test',
    };
    const schedule = {
      scope,
      scheduleId: 'report',
      workflowId: 'scheduled-report',
      spec: {
        expression: { kind: 'interval', everyMs: 1_000 },
        timezone: 'UTC',
      },
      commandId: 'create-report',
    } as const;
    const settlement = {
      scope,
      token: 'ab'.repeat(32),
      idempotencyKey: 'approve-order',
      contentDigest: `sha256:${'0'.repeat(64)}`,
    };
    const valueJson = new TextEncoder().encode('{"approved":true}');

    // Act
    await client.createSchedule({
      ...schedule,
      target: { version: '1.0.0' },
    } as never);
    await client.createSchedule({
      ...schedule,
      target: { versionTag: 'stable' },
    } as never);
    await client.settlePromise({ ...settlement, valueJson });
    await client.settlePromise({
      ...settlement,
      error: { code: 'REJECTED', message: 'The order was rejected' },
    } as never);

    // Assert
    expect(targets).toEqual([
      { case: 'version', value: '1.0.0' },
      { case: 'versionTag', value: 'stable' },
    ]);
    expect(outcomes).toEqual([
      { case: 'valueJson', value: valueJson },
      { case: 'error', value: expect.objectContaining({ code: 'REJECTED' }) },
    ]);
  });

  it('round-trips the engine-owned graph validation report', async () => {
    const transport = createRouterTransport(({ service }) =>
      service(ControlService, {
        validateGraphWorkflow(request) {
          expect(new TextDecoder().decode(request.documentJson)).toBe(
            '{"apiVersion":"1.0.0"}',
          );
          return {
            valid: false,
            structuralOnly: false,
            diagnostics: [
              {
                code: 'unknown_operation',
                message: 'operation is not installed',
                path: 'nodes[0].operation',
                severity: 'error',
                source: 'engine',
              },
            ],
          };
        },
      }),
    );
    const client = new FlektorControlClient(new ConnectRpcTransport(transport));
    await expect(
      client.validateGraphWorkflow({
        scope: {
          organization: 'test-org',
          project: 'default',
          environment: 'test',
        },
        document: { apiVersion: '1.0.0' },
      }),
    ).resolves.toMatchObject({
      diagnostics: [{ code: 'unknown_operation', source: 'engine' }],
    });
  });

  it('maps typed control actions, node tests, events, and restart previews', async () => {
    const encoder = new TextEncoder();
    const transport = createRouterTransport(({ service }) =>
      service(ControlService, {
        startNodeTest(request) {
          expect(request.expectedRevision).toBe(7n);
          expect(new TextDecoder().decode(request.eventJson)).toBe(
            '{"orderId":"1"}',
          );
          expect(request.timeoutMs).toBe(250n);
          return { status: 'started', submittedAt: 'now' };
        },
        submitControl(request) {
          if (!request.action) throw new Error('missing control action');
          const actionCase = request.action.action.case;
          if (
            actionCase !== 'completeHumanTask' &&
            actionCase !== 'resumeFromBreakpoint'
          )
            throw new Error('unexpected control action');
          expect(['completeHumanTask', 'resumeFromBreakpoint']).toContain(
            actionCase,
          );
          if (actionCase === 'completeHumanTask') {
            expect(request.expectedRevision).toBe(8n);
            expect(request.action.action.value.taskId).toBe('task-1');
            expect(
              new TextDecoder().decode(request.action.action.value.inputJson),
            ).toBe('{"approved":true}');
            expect(request.action.action.value.principal?.subjectDigest).toBe(
              'subject',
            );
          }
          if (actionCase === 'resumeFromBreakpoint') {
            expect(request.expectedRevision).toBe(9n);
            expect(request.action.action.value.executionId).toBe('exec-1');
            expect(request.action.action.value.nodeId).toBe('validate');
            expect(request.action.action.value.mode).toBe('node');
          }
          return { commandId: request.commandId, appliedRevision: 9n };
        },
        repinExecution(request) {
          expect(request.expectedRevision).toBe(10n);
          expect(request.commandId).toBe('repin-1');
          expect(request.reason).toBe('operator requested re-pin');
          return { commandId: request.commandId, appliedRevision: 11n };
        },
        publishEvent(request) {
          expect(request.eventName).toBe('order.updated');
          expect(new TextDecoder().decode(request.payloadJson)).toBe(
            '{"id":"1"}',
          );
          return {
            eventId: request.eventId,
            deliveredWaits: 1n,
            duplicate: false,
          };
        },
        previewRestart(request) {
          expect(request.upToSequence).toBe(12n);
          expect(new TextDecoder().decode(request.targetDefinitionJson)).toBe(
            '{"apiVersion":"1.0.0"}',
          );
          return { previewJson: encoder.encode('{"valid":true}') };
        },
        restartAsNew(request) {
          expect(request.commandId).toBe('restart-1');
          expect(request.derive?.stateKeys).toEqual(['customer']);
          expect(request.derive?.invocationOutputs).toEqual(['charge']);
          return {
            sourceExecution: execution,
            newExecution: { executionId: 'new-exec', runId: 'run-1' },
            outcome: 'created',
            dedupeKey: 'source#restart-as-new#digest',
          };
        },
        previewReset(request) {
          expect(request.upToSequence).toBe(4n);
          return { previewJson: encoder.encode('{"discardedSuffix":true}') };
        },
        resetToPoint(request) {
          expect(request.commandId).toBe('reset-1');
          expect(request.upToSequence).toBe(4n);
          expect(request.previewDigest).toBe('sha256:preview');
          return {
            sourceExecution: execution,
            newExecution: { executionId: 'reset-exec', runId: 'run-1' },
            outcome: 'created',
            dedupeKey: 'source#reset#digest',
          };
        },
        async *watchExecution(request) {
          expect(request.afterCursor).toBe(3n);
          yield {
            cursor: 4n,
            event: { case: 'terminal', value: { status: 'completed' } },
          };
        },
      }),
    );
    const client = new FlektorControlClient(new ConnectRpcTransport(transport));
    const scope = {
      organization: 'test-org',
      project: 'default',
      environment: 'test',
    };
    const execution = { executionId: 'exec-1', runId: 'run-1' };

    await client.startNodeTest({
      scope,
      draftId: 'draft-1',
      expectedRevision: 7,
      nodeId: 'validate',
      eventJson: { orderId: '1' },
      timeoutMs: 250,
    });
    await client.submitControl({
      scope,
      execution,
      commandId: 'cmd-1',
      expectedRevision: 8,
      reason: 'Approve the request',
      action: {
        action: 'completeHumanTask',
        taskId: 'task-1',
        inputJson: { approved: true },
        principal: {
          subjectDigest: 'subject',
          label: 'Alice',
          audience: 'ops',
        },
      },
    });
    await client.repinExecution({
      scope,
      execution,
      commandId: 'repin-1',
      expectedRevision: 10,
      reason: 'operator requested re-pin',
    });
    await client.submitControl({
      scope,
      execution,
      commandId: 'cmd-2',
      expectedRevision: 9,
      reason: 'Continue the run',
      action: {
        action: 'resumeFromBreakpoint',
        node: 'validate',
      },
    });
    await client.publishEvent({
      scope,
      eventName: 'order.updated',
      payload: { id: '1' },
    });
    await client.previewRestart({
      scope,
      execution,
      upToSequence: 12,
      targetDefinition: { apiVersion: '1.0.0' },
    });
    await expect(
      client.restartAsNew({
        scope,
        execution,
        commandId: 'restart-1',
        expectedRevision: 12,
        derive: {
          stateKeys: ['customer'],
          invocationOutputs: ['charge'],
        },
      }),
    ).resolves.toMatchObject({
      newExecution: { executionId: 'new-exec' },
    });
    await client.previewReset({
      scope,
      execution,
      upToSequence: 4,
    });
    await expect(
      client.resetToPoint({
        scope,
        execution,
        commandId: 'reset-1',
        expectedRevision: 12,
        upToSequence: 4,
        previewDigest: 'sha256:preview',
        previewExpiresAt: '2999-01-01T00:00:00Z',
      }),
    ).resolves.toMatchObject({
      outcome: 'created',
    });
    for await (const _event of client.watchExecution({
      scope: defaultScope,
      afterCursor: 3,
    }))
      break;
  });

  it('supports fake server streaming transports', async () => {
    const transport = new MemoryTransport().handleStream(
      '/flektor.control.v1.ControlService/WatchExecution',
      async function* () {
        yield { cursor: 1 };
        yield { cursor: 2 };
      },
    );
    const client = new FlektorControlClient(transport);
    const events = [];
    for await (const event of client.watchExecution({ scope: defaultScope }))
      events.push(event);
    expect(events).toEqual([{ cursor: 1 }, { cursor: 2 }]);
  });

  it('maps WorkerActivation oneof frames and binary payloads', async () => {
    const transport = createRouterTransport(({ service }) =>
      service(EngineService, {
        workerActivation: async function* (input) {
          for await (const frame of input) {
            if (frame.payload.case !== 'hello')
              throw new Error('expected hello');
            expect(frame.payload.value.workerId).toBe('worker-1');
          }
          yield {
            payload: {
              case: 'activation',
              value: {
                activationId: 'activation-1',
                deliveryAttempt: 1,
                idempotencyKey: 'activation-1',
                leaseToken: 'lease',
                task: new Uint8Array([1, 2]),
                fence: 4n,
                leaseExpiresAtMs: 10_000n,
              },
            },
          };
        },
      }),
    );
    const client = new FlektorEngineClient(new ConnectRpcTransport(transport));
    const events = [];
    for await (const event of client.workerActivation({
      hello: {
        workerId: 'worker-1',
        buildId: 'build-1',
        workerInstanceId: 'instance-1',
        sessionId: 'session-1',
        contractDigest: 'sha256:test',
        capabilities: [],
        availableSlots: 1,
        queues: ['default'],
        reconnectManifest: [],
      },
    }))
      events.push(event);
    expect(events).toEqual([
      {
        activation: {
          activationId: 'activation-1',
          deliveryAttempt: 1,
          idempotencyKey: 'activation-1',
          leaseToken: 'lease',
          task: new Uint8Array([1, 2]),
          fence: 4n,
          leaseExpiresAtMs: 10_000n,
        },
      },
    ]);
  });

  it('uses the port bridge protocol for unary calls and stream flow control', async () => {
    const encoder = new TextEncoder();
    const transport = createRouterTransport(({ service }) =>
      service(PortBridgeService, {
        invoke(request) {
          expect(new TextDecoder().decode(request.argsJson)).toBe('[]');
          return {
            outcome: {
              case: 'payloadJson',
              value: encoder.encode('{"value":1}'),
            },
          };
        },
        async *openStream(input) {
          for await (const command of input) {
            if (command.command?.case === 'open') {
              yield {
                event: {
                  case: 'opened',
                  value: { streamId: 'stream-1' },
                },
              };
              yield {
                event: {
                  case: 'item',
                  value: { sequence: 0n, payloadJson: encoder.encode('1') },
                },
              };
            }
            if (command.command?.case === 'ack') {
              expect(command.command.value.sequence).toBe(0n);
              yield {
                event: {
                  case: 'completed',
                  value: { sequence: 1n },
                },
              };
              return;
            }
            if (command.command?.case === 'credit')
              expect(command.command.value.amount).toBe(1);
          }
        },
      }),
    );
    const bridge = new ConnectPortBridgeTransport(transport);
    const request = {
      version: '1' as const,
      callId: 'call-1',
      port: 'clock',
      operation: 'now',
      args: [],
      context: { requestId: 'request-1', attempt: 1 },
    };

    await expect(bridge.invoke(request)).resolves.toEqual({
      ok: true,
      payload: { value: 1 },
    });
    const events = [];
    for await (const event of bridge.openStream(request)) events.push(event);

    expect(events).toEqual([
      { type: 'opened', streamId: 'stream-1' },
      { type: 'item', sequence: 0, payload: 1 },
      { type: 'completed', sequence: 1 },
    ]);
  });
});
