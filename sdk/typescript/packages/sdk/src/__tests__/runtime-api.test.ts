import { describe, expect, it } from 'bun:test';
import { create } from '@bufbuild/protobuf';
import { Code, ConnectError } from '@connectrpc/connect';
import { createServer } from 'node:http';
import { connectNodeAdapter } from '@connectrpc/connect-node';
import {
  CLIENT_CAPABILITIES,
  CLIENT_CONTRACT_DIGEST,
  CLIENT_ERROR_CONTRACT_VERSION,
  EMPTY_FEATURE_DECISION_SNAPSHOT,
} from '@flektor-io/client';
import type { ExecutionStore } from '@flektor-io/contracts';
import { FlektorError, WorkflowRef } from '@flektor-io/core';
import { AdapterComposer } from '@flektor-io/runtime/adapter-composition';
import { Workflow } from '../authoring.js';
import { ControlService } from '../../../client/.generated/proto/transport/proto/flektor_control_v1_pb.js';
import {
  CommandStatus,
  QueryConsistency,
  UpdateState,
} from '../../../client/.generated/proto/transport/proto/flektor_control_v1_pb.js';
import {
  EngineService,
  NegotiateResponseSchema,
} from '../../../client/.generated/proto/contracts/1.0.0/proto/flektor_engine_v1_pb.js';
import {
  ManagedHost,
  HostOptionsProjection,
  SessionRuntimeFactory,
  enforceNativeProfile,
  type HostOptions,
  type Worker,
} from '../runtime-api.js';
import { Executions } from '../families.js';

describe('public runtime facade', () => {
  it('rejects decimal expressions at runtime profile validation and registration', async () => {
    // Arrange
    const workflow = Workflow.fromJSON({
      apiVersion: '1.0.0',
      workflow: { id: 'runtime-decimal', entry: ['finish'] },
      nodes: [
        {
          id: 'finish',
          operation: 'core.end',
          input: { amount: { $decimal: { formula: '1 + 2' } } },
        },
      ],
    });
    const worker = {
      validate: async () => ({ valid: true, diagnostics: [] }),
      register: async () => ({ workflowId: 'runtime-decimal' }),
    } as unknown as Worker;
    const runtime = enforceNativeProfile(worker, 'runtime');

    // Act
    const report = await runtime.validate(workflow);
    const registration = runtime.register(workflow).then(
      () => undefined,
      (error: unknown) => error,
    );

    // Assert
    expect(report).toMatchObject({
      valid: false,
      diagnostics: [
        {
          code: 'expression_feature_unavailable',
          path: 'document.nodes[0].input.amount.$decimal',
        },
      ],
    });
    await expect(registration).resolves.toMatchObject({
      code: 'INVALID_WORKFLOW',
    });
    expect(
      await enforceNativeProfile(worker, 'service').validate(workflow),
    ).toMatchObject({
      valid: true,
      diagnostics: [],
    });
  });

  it('rejects a blank organization before opening a remote connection', async () => {
    // Arrange
    const connection = {
      endpoint: 'http://runtime.test',
      scope: {
        organization: ' ',
        project: 'billing',
        environment: 'production',
      },
    };

    // Act
    const failure = await SessionRuntimeFactory.connectRemote(connection).then(
      () => undefined,
      (error: unknown) => error,
    );

    // Assert
    expect(failure).toMatchObject({ code: 'INVALID_INPUT' });
  });

  it('omits unset HostOptions sections and projects only explicit typed sections', () => {
    // Arrange
    const emptyOptions = HostOptionsProjection.hostConfig({}, {}, undefined);
    const options = {
      hostProfile: { id: 'durable-production', version: 1 } as const,
      worker: { concurrency: 256 },
      queue: { capacity: 262_145 },
      sessions: { maxResultSessions: 8192 },
      capacity: {
        expectedStartsPerSecond: 10.5,
        meanServiceMs: 100.5,
        stdServiceMs: 10.5,
        serviceKind: 'blocking' as const,
      },
    };

    // Act
    const projected = HostOptionsProjection.hostConfig(options, {}, undefined);

    // Assert
    expect(emptyOptions).toBeUndefined();
    expect(projected).toEqual({
      hostProfile: { id: 'durable-production', version: 1 },
      worker: { concurrency: 256 },
      queue: { capacity: 262_145 },
      sessions: { maxResultSessions: 8192 },
      capacity: {
        expectedStartsPerSecond: 10.5,
        meanServiceMs: 100.5,
        stdServiceMs: 10.5,
        serviceKind: 'blocking',
      },
    });
  });

  it('rfc020_13a projects every adapter section for Rust constructor wire compatibility', () => {
    // Arrange
    const secret = { type: 'secret_ref', ref: 'env:FLEKTOR_TEST_SECRET' } as const;
    const sections = {
      secrets: {
        backend: 'vault',
        address: 'https://vault.example',
        authentication: { method: 'token', token: secret },
      },
      coordination: {
        backend: 'redis',
        endpoint: 'rediss://redis.example:6380',
        namespace: 'orders',
        password: secret,
      },
      jobQueue: {
        backend: 'kafka',
        bootstrapServers: 'broker.example:9093',
        topic: 'jobs',
        groupId: 'workers',
        security: { protocol: 'tls' },
      },
      eventSources: [
        {
          backend: 'kafka',
          name: 'orders',
          bootstrapServers: 'broker.example:9093',
          topic: 'orders',
          groupId: 'orders-workers',
          scope: {
            organization: 'acme',
            project: 'shop',
            environment: 'production',
          },
        },
      ],
      objectStorage: {
        backend: 's3',
        endpoint: 'https://objects.example',
        region: 'us-east-1',
        bucket: 'flektor-data',
        components: ['artifacts'],
      },
      httpIngress: {
        listen: '127.0.0.1:8080',
        routes: [
          {
            path: '/hooks/orders',
            scope: {
              organization: 'acme',
              project: 'shop',
              environment: 'production',
            },
            bindingId: 'orders-events',
            principal: { subject: 'orders-service', kind: 'service' },
            profile: { type: 'cloudEvents' },
          },
        ],
      },
      businessAudit: {
        backend: 'postgres',
        cursorKey: secret,
        producers: [
          { producerId: 'orders', attributesSchema: { type: 'object' } },
        ],
      },
      visibility: {
        cursorKey: secret,
        scopes: [
          {
            organization: 'acme',
            namespace: 'shop',
            environment: 'production',
          },
        ],
      },
      identity: {
        issuer: 'https://issuer.example',
        jwksUrl: 'https://issuer.example/jwks',
        callers: [
          {
            subject: 'orders-service',
            grants: [{ organization: 'acme', role: 'workflow_user' }],
          },
        ],
      },
    } satisfies HostOptions;

    // Act
    const projected = HostOptionsProjection.hostConfig(sections, {}, undefined);

    // Assert
    expect(projected).toEqual(sections);
  });

  it('projects the node-cache compatibility switch as a loopback startup option', () => {
    expect(
      HostOptionsProjection.nodeCachePolicy({ nodeCachePolicy: 'off' }),
    ).toEqual({
      nodeCachePolicy: 'off',
    });
    expect(HostOptionsProjection.nodeCachePolicy({})).toEqual({});
  });

  it('projects PostgreSQL durability settings to Host configuration', () => {
    // Arrange
    const postgres = {
      durability: {
        backend: 'postgres',
        connection: { type: 'secret_ref', ref: 'env:FLEKTOR_DATABASE_URL' },
        schema: 'flektor',
      },
    } as const;

    // Act
    const postgresConfig = HostOptionsProjection.hostConfig(
      postgres,
      {},
      undefined,
    );

    // Assert
    expect(postgresConfig).toEqual(postgres);
  });

  it('opens the function bridge only for a stateless Host without its own bridge', () => {
    // Arrange
    const connection = {
      type: 'secret_ref',
      ref: 'env:FLEKTOR_DATABASE_URL',
    } as const;

    // Act
    const decisions = [
      {},
      { durability: { backend: 'stateless' } },
      { durability: { backend: 'postgres', connection } },
      { portBridgeEndpoint: 'http://127.0.0.1:4318' },
    ].map((options) =>
      HostOptionsProjection.callsApplicationFunctions(
        options as Parameters<
          typeof HostOptionsProjection.callsApplicationFunctions
        >[0],
      ),
    );

    // Assert
    expect(decisions).toEqual([true, true, false, false]);
  });

  it('rejects an out-of-range section before managed startup', () => {
    // Arrange
    const options = { worker: { concurrency: 0 } };

    // Act
    let failure: unknown;
    try {
      HostOptionsProjection.validateSections(options);
    } catch (error) {
      failure = error;
    }

    // Assert
    expect(failure).toBeInstanceOf(FlektorError);
    expect(failure).toMatchObject({
      scope: 'engine',
      code: 'INVALID_INPUT',
      details: { field: 'hostConfig.worker.concurrency', minimum: 1 },
    });
  });

  it('projects signal, query, update, and update result through executions', async () => {
    // Arrange
    const observedRequests: Record<string, unknown> = {};
    const handler = connectNodeAdapter({
      routes: (router) => {
        router.service(EngineService, { negotiate });
        router.service(ControlService, {
          sendSignal: (request) => {
            observedRequests.signal = request;
            return {
              signalId: request.idempotencyKey,
              accepted: true,
              duplicate: false,
              sequence: 7n,
              acceptedAt: '2026-10-16T00:00:00Z',
              revision: 11n,
            };
          },
          queryExecution: (request) => {
            observedRequests.query = request;
            return {
              payload: new TextEncoder().encode('{"state":"ready"}'),
              contentType: 'application/json',
              observedRevision: 11n,
              consistency: QueryConsistency.SNAPSHOT_COMMITTED,
            };
          },
          submitUpdate: (request) => {
            observedRequests.update = request;
            return {
              updateId: request.idempotencyKey,
              state: UpdateState.ACCEPTED,
              duplicate: false,
              acceptedAt: '2026-10-16T00:00:00Z',
              revision: 12n,
            };
          },
          getUpdateResult: (request) => {
            observedRequests.updateResult = request;
            return {
              updateId: request.updateId,
              state: UpdateState.COMPLETED,
              payload: new TextEncoder().encode('{"changed":true}'),
              contentType: 'application/json',
              error: '',
            };
          },
        });
      },
    });
    const server = await listen(handler);
    try {
      const runtime = await SessionRuntimeFactory.connectRemote({
        endpoint: server.endpoint,
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
      });
      const scopedRuntime = runtime.withScope({
        organization: 'test-org',
        project: 'billing',
        environment: 'staging',
      });
      const executions = new Executions(scopedRuntime);
      const execution = { executionId: 'execution-1', runId: 'run-1' };

      // Act
      const signal = await executions.signal(execution, 'wake', { order: 8 });
      const query = await executions.query<
        { order: number },
        { state: string }
      >(execution, 'status', { order: 8 });
      const update = await executions.update(
        execution,
        'approve',
        { approved: true },
        {
          idempotencyKey: 'update-key-1',
        },
      );
      const result = await executions.updateResult<{ changed: boolean }>(
        execution,
        update.updateId,
      );

      // Assert
      expect(signal.signalId).toBe(
        (observedRequests.signal as { idempotencyKey: string }).idempotencyKey,
      );
      expect(observedRequests.signal).toMatchObject({
        scope: {
          organization: 'test-org',
          project: 'billing',
          environment: 'staging',
        },
      });
      expect(signal.idempotencyKey).toBe(
        (observedRequests.signal as { idempotencyKey: string }).idempotencyKey,
      );
      expect(signal.idempotencyKey).toBeTruthy();
      expect(query).toMatchObject({
        payload: { state: 'ready' },
        observedRevision: 11n,
        consistency: 'snapshot_committed',
      });
      expect(
        (observedRequests.query as { idempotencyKey?: string }).idempotencyKey,
      ).toBeUndefined();
      expect(
        (observedRequests.update as { idempotencyKey: string }).idempotencyKey,
      ).toBe('update-key-1');
      expect(update.idempotencyKey).toBe('update-key-1');
      expect(result).toEqual({
        updateId: 'update-key-1',
        state: 'completed',
        output: { changed: true },
      });
      await scopedRuntime.close();
    } finally {
      await server.close();
    }
  });

  it('closes the adapter composition when host setup rolls back', async () => {
    // Arrange
    let closeCalls = 0;
    const executionStore = {
      close: () => {
        closeCalls += 1;
      },
    } as unknown as ExecutionStore;
    const options = {
      adapters: { persistence: { executionStore } },
      operators: { missingEndpoint: { id: 'missingEndpoint' } },
    };

    // Act
    const failure = await SessionRuntimeFactory.createManaged(options, {
      organization: 'test-org',
      project: 'test-project',
      environment: 'test',
    }).then(
      () => undefined,
      (error: unknown) => error,
    );

    // Assert
    expect(failure).toMatchObject({ code: 'OPERATOR_NOT_CONFIGURED' });
    expect(closeCalls).toBe(1);
  });

  it.each([
    [{ connectors: ['github' as never] }, 'INVALID_INPUT'],
    [{ connectors: ['http', { name: 'http' }] }, 'INVALID_INPUT'],
    [{ connectors: ['http'], connectorProfile: {} }, 'INVALID_INPUT'],
  ] satisfies ReadonlyArray<readonly [HostOptions, string]>)(
    'rejects an invalid selection of bundled connectors %#',
    async (options, code) => {
      // Act
      const failure = await SessionRuntimeFactory.createManaged(options, {
        organization: 'test-org',
        project: 'test-project',
        environment: 'test',
      }).catch((error: unknown) => error);

      // Assert
      expect(failure).toMatchObject({ code });
    },
  );

  it('rejects bundled connectors in the runtime profile', async () => {
    // Act
    const failure = await SessionRuntimeFactory.createManaged(
      { connectors: ['data-validation'] },
      {
        organization: 'test-org',
        project: 'test-project',
        environment: 'test',
      },
      undefined,
      { profile: 'runtime' },
    ).catch((error: unknown) => error);

    // Assert
    expect(failure).toMatchObject({ code: 'CAPABILITY_UNAVAILABLE' });
  });

  it('closes a Host composition exactly once after repeated close calls', async () => {
    // Arrange
    let closeCalls = 0;
    const executionStore = {
      close: () => {
        closeCalls += 1;
      },
    } as unknown as ExecutionStore;
    const composition = AdapterComposer.compose({ executionStore });
    const runtime = { close: async () => undefined } as unknown as Worker;
    const endpoint = 'http://127.0.0.1:1';
    const host = new ManagedHost(
      runtime,
      {
        endpoint,
        token: 'host-token',
        connection: { endpoint, token: 'host-token' },
        workflowCircuitBreakerControl: async () => ({
          state: 'closed',
          failures: 0,
          successes: 0,
        }),
        stop: async () => undefined,
      },
      undefined,
      composition,
    );

    // Act
    await host.close();
    await host.close();

    // Assert
    expect(closeCalls).toBe(1);
  });

  it('returns structural preflight diagnostics without contacting the engine', async () => {
    const server = await startServer();
    try {
      const runtime = await SessionRuntimeFactory.connectRemote({
        endpoint: server.endpoint,
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
      });
      const report = await runtime.validate({ invalid: true } as never);
      expect(report.valid).toBe(false);
      expect(report.diagnostics[0]?.code).toBe('invalid_document');
      expect(report.diagnostics[0]?.source).toBe('sdk_preflight');
      await runtime.close();
    } finally {
      await server.close();
    }
  });

  it('requires the engine authoritative digest during registration', async () => {
    // Arrange
    const handler = connectNodeAdapter({
      routes: (router) => {
        router.service(EngineService, { negotiate });
        router.service(ControlService, {
          registerGraphWorkflow: (request) => {
            expect(request.digest).toBe('');
            return {
              workflowId: request.workflowId,
              workflowVersion: request.workflowVersion,
              digest: 'sha256:engine-authoritative',
              status: 'registered',
              duplicate: false,
              outcome: 'Created',
            };
          },
        });
      },
    });
    const server = await listen(handler);
    try {
      const runtime = await SessionRuntimeFactory.connectRemote({
        endpoint: server.endpoint,
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
      });

      // Act
      const registration = await runtime.register({
        apiVersion: '1.0.0',
        workflow: { id: 'orders', entry: ['start'] },
        nodes: [{ id: 'start', operation: 'core.end', input: {} }],
      });

      // Assert
      expect(registration).toEqual({
        workflowId: 'orders',
        workflowVersion: '1.0.0',
        reference: WorkflowRef.version(
          'orders',
          '1.0.0',
          'test-project',
          'test',
        ),
        digest: 'sha256:engine-authoritative',
        status: 'registered',
        duplicate: false,
        outcome: 'Created',
      });
      await runtime.close();
    } finally {
      await server.close();
    }
  });

  it('normalizes malformed remote execution references', async () => {
    const server = await startServer();
    try {
      const runtime = await SessionRuntimeFactory.connectRemote({
        endpoint: server.endpoint,
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
      });
      await expect(
        runtime.start({
          workflow: { id: '' },
          input: {},
          featureDecisionSnapshot: EMPTY_FEATURE_DECISION_SNAPSHOT,
        }),
      ).rejects.toMatchObject({
        code: 'EXECUTION_START_FAILED',
        category: 'internal',
      });
      await runtime.close();
    } finally {
      await server.close();
    }
  });

  it('starts a scoped workflow through its shared version tag reference', async () => {
    // Arrange
    const startRequests: Array<{
      registeredWorkflowId: string;
      registeredWorkflowVersionTag: string;
      requestId: string;
      scope?:
        | { organization: string; project: string; environment: string }
        | undefined;
      profile?:
        | { profileId: string; version: bigint; namespace: string }
        | undefined;
      featureDecisionSnapshotJson: Uint8Array;
    }> = [];
    const handler = connectNodeAdapter({
      routes: (router) => {
        router.service(EngineService, { negotiate });
        router.service(ControlService, {
          takeExecutionResult: () => ({ status: 'SUCCEEDED' }),
          startExecution: (request) => {
            startRequests.push(request);
            return {
              execution: {
                executionId: request.executionId,
                runId: request.runId,
              },
              status: 'submitted',
              submittedAt: '2026-09-18T00:00:00Z',
            };
          },
        });
      },
    });
    const server = await listen(handler);
    try {
      const runtime = await SessionRuntimeFactory.connectRemote({
        endpoint: server.endpoint,
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
      });
      const target = new WorkflowRef(
        'orders',
        { versionTag: 'production' },
        'commerce',
        'staging',
      );
      const latestTarget = WorkflowRef.latest('orders', 'commerce', 'staging');

      // Act
      const execution = await runtime.start({
        workflow: target,
        input: { id: 7 },
        requestId: 'client-request-7',
        featureDecisionSnapshot: EMPTY_FEATURE_DECISION_SNAPSHOT,
        profile: { profileId: 'payments', version: 4, namespace: 'commerce' },
      });
      await runtime.start({
        workflow: latestTarget,
        input: { id: 8 },
        requestId: 'client-request-latest',
        featureDecisionSnapshot: EMPTY_FEATURE_DECISION_SNAPSHOT,
      });

      // Assert
      expect(execution.executionId).toBeTruthy();
      expect(startRequests[0]).toMatchObject({
        registeredWorkflowId: 'orders',
        registeredWorkflowVersionTag: 'production',
        requestId: 'client-request-7',
        scope: {
          organization: 'test-org',
          project: 'commerce',
          environment: 'staging',
        },
        profile: { profileId: 'payments', version: 4n, namespace: 'commerce' },
      });
      expect(startRequests[1]).toMatchObject({
        registeredWorkflowId: 'orders',
        registeredWorkflowVersion: '',
        registeredWorkflowVersionTag: '',
        requestId: 'client-request-latest',
      });
      expect(
        JSON.parse(
          new TextDecoder().decode(
            startRequests[0]?.featureDecisionSnapshotJson,
          ),
        ),
      ).toEqual(EMPTY_FEATURE_DECISION_SNAPSHOT);
      await runtime.close();
    } finally {
      await server.close();
    }
  });

  it('reconnects a scoped execution event stream after transport loss', async () => {
    // Arrange
    const watchRequests: Array<{
      scope?:
        | { organization: string; project: string; environment: string }
        | undefined;
      execution?: { executionId: string; runId: string } | undefined;
      afterCursor: bigint;
      nodeIds: string[];
      eventKinds: string[];
    }> = [];
    let watchConnections = 0;
    const handler = connectNodeAdapter({
      routes: (router) => {
        router.service(EngineService, { negotiate });
        router.service(ControlService, {
          takeExecutionResult: () => ({ status: 'SUCCEEDED' }),
          startExecution: (request) => ({
            execution: {
              executionId: request.executionId,
              runId: request.runId,
            },
            status: 'submitted',
            submittedAt: '2026-09-18T00:00:00Z',
          }),
          getExecution: () => ({ summary: { status: 'RUNNING' } }),
          watchExecution: async function* (request) {
            watchRequests.push(
              request as unknown as (typeof watchRequests)[number],
            );
            watchConnections += 1;
            if (watchConnections === 1) {
              yield {
                cursor: 12n,
                event: { case: 'snapshot', value: {} as never },
              };
              throw new ConnectError(
                'temporary stream interruption',
                Code.Unavailable,
              );
            }
            yield {
              cursor: 12n,
              event: { case: 'snapshot', value: {} as never },
            };
            yield {
              cursor: 13n,
              observedAt: '2026-09-18T00:00:01Z',
              event: { case: 'terminal', value: { status: 'SUCCEEDED' } },
            };
          },
        });
      },
    });
    const server = await listen(handler);
    try {
      const runtime = await SessionRuntimeFactory.connectRemote({
        endpoint: server.endpoint,
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
      });
      const execution = await runtime.start({
        workflow: new WorkflowRef(
          'orders',
          { versionTag: 'production' },
          'commerce',
          'staging',
        ),
        input: {},
      });

      // Act
      const events: unknown[] = [];
      for await (const event of execution.events({
        afterCursor: 9n,
        nodeIds: ['charge'],
        eventKinds: ['timeline'],
      })) {
        events.push(event);
      }

      // Assert
      expect(watchRequests[0]).toMatchObject({
        scope: {
          organization: 'test-org',
          project: 'commerce',
          environment: 'staging',
        },
        execution: { executionId: execution.executionId },
        afterCursor: 9n,
        nodeIds: ['charge'],
        eventKinds: ['timeline'],
      });
      expect(watchRequests[1]?.afterCursor).toBe(12n);
      expect(events).toHaveLength(2);
      expect(events[0]).toMatchObject({ cursor: 12n });
      expect(events[1]).toMatchObject({
        cursor: 13n,
        observedAt: '2026-09-18T00:00:01Z',
        status: 'succeeded',
        terminal: { status: 'succeeded' },
      });
      await runtime.close();
    } finally {
      await server.close();
    }
  });

  it('negotiates a remote runtime before returning it', async () => {
    const server = await startServer();
    try {
      const runtime = await SessionRuntimeFactory.connectRemote({
        endpoint: server.endpoint,
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
      });
      expect(runtime.capabilities()).toMatchObject({
        contractVersion: '1.0.0',
        protocolVersion: 1,
        capabilities: ['streaming', 'deterministic-feature-decisions-v1'],
      });
      await runtime.close();
    } finally {
      await server.close();
    }
  });

  it('connects with the remote mode as the default', async () => {
    const server = await startServer();
    try {
      const runtime = await SessionRuntimeFactory.connectRemote({
        endpoint: server.endpoint,
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
      });
      expect(runtime.capabilities().contractVersion).toBe('1.0.0');
      await runtime.close();
    } finally {
      await server.close();
    }
  });

  it('subscribes before start and consumes the terminal result RPC once', async () => {
    // Arrange
    const order: string[] = [];
    const output = { statusCode: 200, body: { id: '1' } };
    const trace = {
      nodeOutputsStatus: 'complete',
      nodes: [
        { nodeId: 'fetch', outputs: output, outputCaptureStatus: 'included' },
      ],
    };
    const handler = connectNodeAdapter({
      routes: (router) => {
        router.service(EngineService, { negotiate });
        router.service(ControlService, {
          takeExecutionResult: (request) => {
            order.push('result');
            expect(request.execution?.executionId).toMatch(/^flektor-/);
            return {
              status: 'SUCCEEDED',
              resultJson: new TextEncoder().encode(JSON.stringify(output)),
              traceJson: JSON.stringify(trace),
              traceId: '4bf92f3577b34da6a3ce929d0e0e4736',
              errorMessage: '',
            };
          },
          startExecution: (request) => {
            order.push('start');
            expect(request.collectResult).toBe(true);
            expect(request.includeNodeOutputs).toBe(true);
            expect(request.timeoutMs).toBe(30_000n);
            expect(request.executionId).toMatch(/^flektor-/);
            expect(request.runId).toBe('run-0');
            return {
              execution: {
                executionId: request.executionId,
                runId: request.runId,
              },
              status: 'submitted',
              submittedAt: '2026-09-18T00:00:00Z',
            };
          },
        });
      },
    });
    const server = await listen(handler);
    try {
      const runtime = await SessionRuntimeFactory.connectRemote({
        endpoint: server.endpoint,
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
      });

      // Act
      const execution = await runtime.start({
        workflow: { id: 'fetch-user', version: '1.0.0' },
        input: { userId: '1' },
        featureDecisionSnapshot: EMPTY_FEATURE_DECISION_SNAPSHOT,
        includeNodeOutputs: true,
        timeoutMs: 30_000,
      });

      // Assert
      await expect(execution.result()).resolves.toMatchObject({
        executionId: execution.executionId,
        workflowId: 'fetch-user',
        workflowVersion: '1.0.0',
        status: 'succeeded',
        output,
        trace,
      });
      await expect(execution.result()).rejects.toMatchObject({
        code: 'EXECUTION_RESULT_CONSUMED',
      });
      expect(order).toEqual(['result', 'start']);
      await runtime.close();
    } finally {
      await server.close();
    }
  });

  it('returns a typed node-test handle with a one-shot terminal result and cancel control', async () => {
    // Arrange
    const order: string[] = [];
    const nodeResult = {
      nodeId: 'fetch',
      operation: 'http.request',
      status: 'succeeded',
      resolvedInput: { method: 'GET' },
      output: { id: 'order-1' },
      attempts: 1,
      durationMs: 4,
      error: null,
      redactedFields: [],
    };
    const handler = connectNodeAdapter({
      routes: (router) => {
        router.service(EngineService, { negotiate });
        router.service(ControlService, {
          startNodeTest: (request) => {
            order.push('start');
            expect(request.draftId).toBe('draft-1');
            expect(request.expectedRevision).toBe(7n);
            return {
              execution: { executionId: 'node-test-1', runId: 'run-0' },
              status: 'running',
              submittedAt: '2026-09-18T00:00:00Z',
            };
          },
          takeExecutionResult: (request) => {
            order.push('result');
            expect(request.execution?.executionId).toBe('node-test-1');
            return {
              status: 'SUCCEEDED',
              resultJson: new TextEncoder().encode(JSON.stringify(nodeResult)),
              errorMessage: '',
              traceJson: '',
            };
          },
          getExecution: () => ({
            summary: { status: 'RUNNING', revision: 0n },
            redactedViewJson: new Uint8Array(),
            outputJson: new Uint8Array(),
          }),
          submitControl: (request) => {
            expect(request.action?.action.case).toBe('cancel');
            return {
              commandId: request.commandId,
              status: CommandStatus.ACCEPTED,
              execution: request.execution,
              appliedRevision: 0n,
              actor: 'node-test',
              reason: request.reason,
              receivedAt: '2026-09-18T00:00:00Z',
              message: 'node test cancellation requested',
            };
          },
        });
      },
    });
    const server = await listen(handler);
    try {
      const runtime = await SessionRuntimeFactory.connectRemote({
        endpoint: server.endpoint,
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
      });

      // Act
      const handle = await runtime.startNodeTestHandle({
        draftId: 'draft-1',
        expectedRevision: 7n,
        nodeId: 'fetch',
        eventJson: {},
      });
      const status = await handle.status();
      const receipt = await handle.cancel('stop test');
      const result = await handle.result();

      // Assert
      expect(order).toEqual(['start', 'result']);
      expect(status).toMatchObject({
        executionId: 'node-test-1',
        status: 'running',
      });
      expect(handle.execution).toEqual({
        executionId: 'node-test-1',
        runId: 'run-0',
      });
      expect(receipt.message).toBe('node test cancellation requested');
      expect(result).toMatchObject(nodeResult);
      await expect(handle.result()).rejects.toMatchObject({
        code: 'EXECUTION_RESULT_CONSUMED',
      });
      await runtime.close();
    } finally {
      await server.close();
    }
  });

  it('resolves a failed durable execution with its engine envelope', async () => {
    // Arrange
    const envelope = {
      scope: 'engine',
      code: 'NODE_TIMEOUT',
      category: 'timeout',
      retryable: true,
      terminal: false,
      pausable: false,
      phase: 'node_run',
      message: 'provider timed out',
      contractVersion: '1.0.0',
      correlationId: 'corr-result-1',
    };
    const handler = connectNodeAdapter({
      routes: (router) => {
        router.service(EngineService, { negotiate });
        router.service(ControlService, {
          takeExecutionResult: () => ({
            status: 'FAILED',
            resultJson: new Uint8Array(),
            errorMessage: 'provider timed out',
            errorEnvelopeJson: new TextEncoder().encode(
              JSON.stringify(envelope),
            ),
          }),
          startExecution: (request) => ({
            execution: {
              executionId: request.executionId,
              runId: request.runId,
            },
            status: 'submitted',
            submittedAt: '2026-09-18T00:00:00Z',
          }),
        });
      },
    });
    const server = await listen(handler);
    try {
      const runtime = await SessionRuntimeFactory.connectRemote({
        endpoint: server.endpoint,
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
      });
      const execution = await runtime.start({
        workflow: { id: 'failing-workflow', version: '1.0.0' },
        input: {},
      });

      // Act
      const result = await execution.result();

      // Assert
      expect(result.status).toBe('failed');
      expect(result.output).toBeUndefined();
      expect(result.error).toMatchObject({
        scope: 'engine',
        code: 'NODE_TIMEOUT',
        category: 'timeout',
        retryable: true,
        correlationId: 'corr-result-1',
      });
      expect(result.error).toBeInstanceOf(FlektorError);
      await runtime.close();
    } finally {
      await server.close();
    }
  });

  it('rejects a paused snapshot returned as a terminal execution result', async () => {
    // Arrange
    const handler = connectNodeAdapter({
      routes: (router) => {
        router.service(EngineService, { negotiate });
        router.service(ControlService, {
          takeExecutionResult: () => ({ status: 'PAUSED' }),
          startExecution: (request) => ({
            execution: {
              executionId: request.executionId,
              runId: request.runId,
            },
            status: 'submitted',
            submittedAt: '2026-09-18T00:00:00Z',
          }),
        });
      },
    });
    const server = await listen(handler);
    try {
      const runtime = await SessionRuntimeFactory.connectRemote({
        endpoint: server.endpoint,
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
      });
      const execution = await runtime.start({
        workflow: { id: 'paused-workflow', version: '1.0.0' },
        input: {},
      });

      // Act
      const result = execution.result();

      // Assert
      await expect(result).rejects.toMatchObject({
        scope: 'sdk',
        code: 'ENGINE_INVALID_RESPONSE',
      });
      await runtime.close();
    } finally {
      await server.close();
    }
  });

  it('rejects malformed terminal error envelopes and traces as SDK response errors', async () => {
    // Arrange
    const cases = [
      {
        status: 'failed',
        resultJson: new Uint8Array(),
        errorEnvelopeJson: new TextEncoder().encode('{'),
      },
      {
        status: 'succeeded',
        resultJson: new TextEncoder().encode('null'),
        traceJson: '{',
      },
    ];

    // Act
    const results = [];
    for (const terminal of cases) {
      const handler = connectNodeAdapter({
        routes: (router) => {
          router.service(EngineService, { negotiate });
          router.service(ControlService, {
            takeExecutionResult: () => terminal,
            startExecution: (request) => ({
              execution: {
                executionId: request.executionId,
                runId: request.runId,
              },
              status: 'submitted',
              submittedAt: '2026-09-18T00:00:00Z',
            }),
          });
        },
      });
      const server = await listen(handler);
      try {
        const runtime = await SessionRuntimeFactory.connectRemote({
          endpoint: server.endpoint,
          scope: {
            organization: 'test-org',
            project: 'test-project',
            environment: 'test',
          },
        });
        const execution = await runtime.start({
          workflow: 'malformed-result',
          input: {},
        });
        try {
          await execution.result();
          results.push(undefined);
        } catch (error) {
          results.push(error);
        }
        await runtime.close();
      } finally {
        await server.close();
      }
    }

    // Assert
    expect(results).toHaveLength(2);
    for (const error of results)
      expect(error).toMatchObject({
        scope: 'sdk',
        code: 'ENGINE_INVALID_RESPONSE',
      });
  });
});

function negotiate(request: {
  handshake?: boolean;
  capabilities?: string[];
  contractDigest?: string;
  errorContractVersion?: string;
}) {
  // Assert
  expect(request.handshake).toBe(true);
  expect(request.capabilities).toEqual([...CLIENT_CAPABILITIES]);
  expect(request.contractDigest).toBe(CLIENT_CONTRACT_DIGEST);
  expect(request.errorContractVersion).toBe(CLIENT_ERROR_CONTRACT_VERSION);
  // Act
  return create(NegotiateResponseSchema, {
    version: 1,
    capabilities: ['streaming', 'deterministic-feature-decisions-v1'],
    protocol: 'flektor.engine.v1',
    contractDigest: CLIENT_CONTRACT_DIGEST,
    productVersion: '1.0.0',
    errorContractVersion: CLIENT_ERROR_CONTRACT_VERSION,
    featureDecisionCatalogDigest:
      'sha256:ad689c6b4befef9f813477235c622932bb2455720dad9542d311a66dded98055',
    featureDecisions: [],
  });
}

async function startServer(): Promise<{
  endpoint: string;
  close(): Promise<void>;
}> {
  const handler = connectNodeAdapter({
    routes: (router) => router.service(EngineService, { negotiate }),
  });
  return listen(handler);
}

async function listen(
  handler: ReturnType<typeof connectNodeAdapter>,
): Promise<{ endpoint: string; close(): Promise<void> }> {
  const server = createServer((request, response) =>
    handler(request, response),
  );
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const address = server.address();
  if (!address || typeof address === 'string')
    throw new Error('test server did not receive an address');
  return {
    endpoint: `http://127.0.0.1:${address.port}`,
    close: () =>
      new Promise<void>((resolve, reject) =>
        server.close((error) => (error ? reject(error) : resolve())),
      ),
  };
}
