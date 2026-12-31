import { describe, expect, it, setDefaultTimeout } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { create } from '@bufbuild/protobuf';
import {
  AdminCommandState,
  HostAdminScopeSchema,
  TenantScopeSchema,
  WorkflowScopeSchema,
  WorkflowVersionStatus,
} from '../../../client/.generated/proto/contracts/1.0.0/proto/flektor_admin_v1_pb.js';
import {
  ConnectRpcTransport,
  EMPTY_FEATURE_DECISION_SNAPSHOT,
  type RuntimeConfigSnapshot,
} from '@flektor-io/client';
import type { LogRecord } from '@flektor-io/contracts';
import { defineHostOperator, Flektor, Workflow } from '../index.js';

setDefaultTimeout(30_000);

describe('managed Host lifecycle', () => {
  it('registers workflows idempotently and manages version admission', async () => {
    const corpus = JSON.parse(
      readFileSync(
        new URL(
          '../../../../../../contracts/1.0.0/fixtures/workflow-registry-admin-conformance.json',
          import.meta.url,
        ),
        'utf8',
      ),
    ) as {
      scope: {
        organizationId: string;
        namespace: string;
        environment: string;
        workflowId: string;
      };
      commands: readonly {
        readonly operation: string;
        readonly commandId: string;
        readonly reason: string;
      }[];
      expected: {
        version: string;
        identicalRegistrationDuplicate: boolean;
        conflictingRegistrationErrorCode: string;
        disabledStartErrorCode: string;
      };
    };
    const scope = {
      organization: corpus.scope.organizationId,
      project: corpus.scope.namespace,
      environment: corpus.scope.environment,
    };
    const workflowId = corpus.scope.workflowId;
    const definition = (answer: string) => ({
      id: workflowId,
      version: corpus.expected.version,
      document: Workflow.fromJSON({
        apiVersion: '1.0.0',
        workflow: { id: workflowId, entry: ['finish'] },
        nodes: [
          {
            id: 'finish',
            operation: 'core.end',
            input: { answer },
          },
        ],
      }),
    });
    const adminScope = create(HostAdminScopeSchema, {
      selector: {
        case: 'workflow',
        value: create(WorkflowScopeSchema, {
          organizationId: scope.organization,
          namespace: scope.project,
          environment: scope.environment,
          workflowId,
        }),
      },
    });
    const host = await Flektor.create({
      scope,
      worker: { concurrency: 2 },
      admin: {
        enabled: true,
        policy: {
          token: 'a'.repeat(64),
          roles: { host: 'host_administrator' },
        },
      },
    });

    try {
      const original = definition('ready');
      const first = await host.workflows.register(original);
      const repeated = await host.workflows.register(original);
      expect(first.duplicate).toBe(false);
      expect(repeated.duplicate).toBe(
        corpus.expected.identicalRegistrationDuplicate,
      );
      await expect(
        host.workflows.register(definition('changed')),
      ).rejects.toMatchObject({
        code: corpus.expected.conflictingRegistrationErrorCode,
      });

      const admin = host.admin;
      if (admin === undefined)
        throw new Error('Host administration is disabled');
      const disable = corpus.commands.find(
        (command) => command.operation === 'disable',
      );
      const enable = corpus.commands.find(
        (command) => command.operation === 'enable',
      );
      if (disable === undefined || enable === undefined)
        throw new Error('workflow registry fixture is incomplete');
      const beforeDisable = await admin.workflowVersions({
        scope: adminScope,
        limit: 10,
      });
      await admin.disableWorkflowVersion(
        {
          commandId: disable.commandId,
          expectedRevision: beforeDisable.revision,
          reason: disable.reason,
        },
        { scope: adminScope, version: corpus.expected.version },
      );
      const disabledPage = await admin.workflowVersions({
        scope: adminScope,
        limit: 10,
      });
      expect(
        disabledPage.items.find(
          (item) => item.version === corpus.expected.version,
        )?.status,
      ).toBe(WorkflowVersionStatus.DISABLED);
      await expect(host.start(first, {})).rejects.toMatchObject({
        code: corpus.expected.disabledStartErrorCode,
      });

      await admin.enableWorkflowVersion(
        {
          commandId: enable.commandId,
          expectedRevision: disabledPage.revision,
          reason: enable.reason,
        },
        { scope: adminScope, version: corpus.expected.version },
      );
      expect((await host.run(first, {})).status).toBe('succeeded');
    } finally {
      await host.close();
    }
  });

  it('registerMany continues past the default workflow cache capacity', async () => {
    const host = await Flektor.create({
      scope: {
        organization: 'sdk-04-cache',
        project: 'workflow-registry',
        environment: 'test',
      },
      worker: { concurrency: 2 },
    });
    const definitions = Array.from({ length: 65 }, (_, index) => {
      const id = `sdk-04-cache-${index}`;
      return {
        id,
        version: '1.0.0',
        document: Workflow.fromJSON({
          apiVersion: '1.0.0',
          workflow: { id, entry: ['finish'] },
          nodes: [
            {
              id: 'finish',
              operation: 'core.end',
              input: { index },
            },
          ],
        }),
      };
    });

    try {
      const results = await host.workflows.registerMany(definitions, {
        concurrency: 4,
      });

      expect(results).toHaveLength(65);
      expect(results.every((item) => item.outcome === 'registered')).toBe(true);
      const first = results[0];
      if (first === undefined || first.outcome !== 'registered')
        throw new Error('first workflow registration was not returned');
      expect((await host.run(first.registration, {})).status).toBe('succeeded');
    } finally {
      await host.close();
    }
  });

  it('delivers the logs of a host operator to a local log sink', async () => {
    const records: LogRecord[] = [];
    const hostOperator = defineHostOperator({
      kind: 'APP.TEST:LOG',
      run: async (_input, context) => {
        await Promise.all([
          context.logger.info('received', { total: 2 }),
          context.logger.warn('delayed'),
        ]);
        return { ok: true };
      },
    });
    const host = await Flektor.create({
      scope: {
        organization: `test-org-${randomUUID()}`,
        project: 'host-operator-logs',
        environment: 'test',
      },
      hostOperators: [hostOperator],
      adapters: {
        observability: {
          logSink: {
            emit: async (_context, record) => {
              records.push(record);
            },
          },
        },
      },
    });
    const workflow = Workflow.fromJSON({
      apiVersion: '1.0.0',
      workflow: { id: `host-operator-logs-${randomUUID()}`, entry: ['log'] },
      nodes: [
        { id: 'log', operation: 'APP.TEST:LOG', input: {} },
        { id: 'finish', operation: 'core.end', input: { ok: true } },
      ],
      edges: [{ from: 'log', to: 'finish' }],
    } as never);

    let status: string;
    try {
      const registration = await host.register(workflow);
      status = (await host.run(registration, {})).status;
    } finally {
      await host.close();
    }

    expect(status).toBe('succeeded');
    expect(records.map(({ message }) => message).sort()).toEqual([
      'delayed',
      'received',
    ]);
    expect(records.map(({ origin }) => origin)).toEqual([
      'APP.TEST:LOG',
      'APP.TEST:LOG',
    ]);
  });

  it('runs a stateless host operator again after a Host restart', async () => {
    let invocations = 0;
    const hostOperator = defineHostOperator({
      kind: 'APP.TEST:RESTART',
      version: '1.0.0',
      effect: 'idempotent',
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
      summary: 'Count stateless Host invocations',
      example: { value: 42 },
      run: async (input) => {
        invocations += 1;
        return input;
      },
    });
    const workflow = Workflow.fromJSON({
      apiVersion: '1.0.0',
      workflow: {
        id: `sdk-03-stateless-restart-${randomUUID()}`,
        entry: ['operator'],
      },
      nodes: [
        { id: 'operator', operation: 'APP.TEST:RESTART', input: { value: 42 } },
        { id: 'finish', operation: 'core.end', input: { value: 42 } },
      ],
      edges: [{ from: 'operator', to: 'finish' }],
    } as never);
    const executionId = randomUUID();
    const scope = {
      organization: `test-org-${randomUUID()}`,
      project: 'sdk-03-stateless-restart',
      environment: 'test',
    };

    const firstHost = await Flektor.create({
      scope,
      worker: { concurrency: 2 },
      hostOperators: [hostOperator],
      admin: {
        enabled: true,
        policy: {
          token: 'a'.repeat(64),
          roles: { host: 'host_administrator' },
        },
      },
    });
    try {
      await allowHostOperator(
        firstHost,
        scope.organization,
        'APP.TEST:RESTART',
      );
      const registration = await firstHost.register(workflow);
      const result = await firstHost.run(registration, {}, { executionId });
      expect(result.status).toBe('succeeded');
      expect(invocations).toBe(1);
    } finally {
      await firstHost.close();
    }

    const restartedHost = await Flektor.create({
      scope,
      worker: { concurrency: 2 },
      hostOperators: [hostOperator],
      admin: {
        enabled: true,
        policy: {
          token: 'a'.repeat(64),
          roles: { host: 'host_administrator' },
        },
      },
    });
    try {
      await allowHostOperator(
        restartedHost,
        scope.organization,
        'APP.TEST:RESTART',
      );
      const registration = await restartedHost.register(workflow);
      const result = await restartedHost.run(registration, {}, { executionId });
      expect(result.status).toBe('succeeded');
      expect(invocations).toBe(2);
    } finally {
      await restartedHost.close();
    }
  });

  it('runs host operators through the PortBridge with process isolation', async () => {
    let invocations = 0;
    const hostOperator = defineHostOperator({
      kind: 'APP.TEST:PROCESS_ISOLATION',
      version: '1.0.0',
      effect: 'idempotent',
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
      summary:
        'Verify the process-isolated Host can call its application PortBridge',
      example: { value: 42 },
      run: async (input) => {
        invocations += 1;
        return input;
      },
    });
    const workflow = Workflow.fromJSON({
      apiVersion: '1.0.0',
      workflow: {
        id: `sdk-emb-00-process-${randomUUID()}`,
        entry: ['operator'],
      },
      nodes: [
        {
          id: 'operator',
          operation: 'APP.TEST:PROCESS_ISOLATION',
          input: { value: 42 },
        },
        { id: 'finish', operation: 'core.end', input: { value: 42 } },
      ],
      edges: [{ from: 'operator', to: 'finish' }],
    } as never);
    const host = await Flektor.create({
      scope: {
        organization: 'test-org',
        project: 'sdk-emb-00-process',
        environment: 'test',
      },
      isolation: 'process',
      worker: { concurrency: 2 },
      hostOperators: [hostOperator],
      admin: {
        enabled: true,
        policy: {
          token: 'a'.repeat(64),
          roles: { host: 'host_administrator' },
        },
      },
    });

    try {
      const admin = host.admin;
      if (admin === undefined)
        throw new Error('Host administration is disabled');
      await admin.setTenantOperatorAllowSet(
        {
          commandId: randomUUID(),
          expectedRevision: 0n,
          reason: 'Allow the process-isolated host operator test',
        },
        {
          scope: create(HostAdminScopeSchema, {
            selector: {
              case: 'tenant',
              value: create(TenantScopeSchema, { tenantId: 'test-org' }),
            },
          }),
          operators: [{ kind: 'APP.TEST:PROCESS_ISOLATION' }],
        },
      );
      const registration = await host.register(workflow);
      const result = await host.run(registration, {});
      expect(result.status).toBe('succeeded');
      expect(invocations).toBe(1);
    } finally {
      await host.close();
    }
  });

  it('applies and rolls back runtime config through Flektor.create admin', async () => {
    const corpus = runtimeConfigAdminCorpus();
    const pendingHost = await Flektor.create({
      scope: {
        organization: `test-org-${randomUUID()}`,
        project: `test-project-${randomUUID()}`,
        environment: 'test',
      },
      admin: {
        enabled: true,
        policy: {
          token: 'a'.repeat(64),
          roles: { host: 'host_administrator' },
        },
      },
    });
    try {
      const admin = pendingHost.admin;
      if (admin === undefined)
        throw new Error('Host administration is disabled');
      const pending = await admin.applyConfig(
        {
          commandId: corpus.pendingRestart.commandId,
          expectedRevision: BigInt(corpus.pendingRestart.expectedRevision),
          reason: corpus.pendingRestart.reason,
        },
        corpus.pendingRestart.snapshot,
      );
      expect(pending.state).toBe(6);
      expect(pending.pendingRestartPaths).toEqual(
        expect.arrayContaining([...corpus.expected.pendingRestartPaths]),
      );
    } finally {
      await pendingHost.close();
    }

    const host = await Flektor.create({
      scope: {
        organization: `test-org-${randomUUID()}`,
        project: `test-project-${randomUUID()}`,
        environment: 'test',
      },
      admin: {
        enabled: true,
        policy: {
          token: 'a'.repeat(64),
          roles: { host: 'host_administrator' },
        },
      },
    });

    try {
      const admin = host.admin;
      expect(admin).toBeDefined();
      if (admin === undefined)
        throw new Error('Host administration is disabled');

      const sensitive = corpus.sensitive;
      const rejected = await admin.applyConfig(
        {
          commandId: sensitive.commandId,
          expectedRevision: BigInt(sensitive.expectedRevision),
          reason: sensitive.reason,
        },
        sensitive.snapshot,
      );
      const applied = await admin.applyConfig(
        {
          commandId: corpus.apply.commandId,
          expectedRevision: BigInt(corpus.apply.expectedRevision),
          reason: corpus.apply.reason,
        },
        corpus.apply.snapshot,
      );
      const rolledBack = await admin.rollbackConfig(
        {
          commandId: corpus.rollback.commandId,
          expectedRevision: BigInt(corpus.rollback.expectedRevision),
          reason: corpus.rollback.reason,
        },
        corpus.rollback.revision,
      );
      expect(rejected.state).toBe(7);
      expect(rejected.rejection?.code).toBe(corpus.sensitive.expected.code);
      expect(rejected.rejection?.keys).toEqual([
        ...corpus.sensitive.expected.keys,
      ]);
      expect(JSON.stringify(rejected.rejection)).not.toContain(
        'must-not-appear-in-receipts',
      );
      expect([5, 6]).toContain(applied.state);
      expect(applied.appliedRevision).toBe(
        BigInt(corpus.expected.applyRevision),
      );
      expect(rolledBack.state).toBe(AdminCommandState.ROLLED_BACK);
      expect(rolledBack.appliedRevision).toBe(
        BigInt(corpus.expected.rollbackRevision),
      );
    } finally {
      await host.close();
    }
  });

  it('executes the shared administrative corpus against a managed Host', async () => {
    const corpus = hostAdminConformanceCorpus();
    const host = await Flektor.create({
      scope: {
        organization: 'test-org',
        project: 'test-project',
        environment: 'test',
      },
      admin: {
        enabled: true,
        policy: {
          token: 'a'.repeat(64),
          roles: { host: 'host_administrator' },
        },
      },
    });

    try {
      const admin = host.admin;
      expect(admin).toBeDefined();
      if (admin === undefined)
        throw new Error('Host administration is disabled');

      const initial = await admin.status();
      const pauseCommand = corpus.commands[corpus.retryCommandIndex];
      if (pauseCommand === undefined || pauseCommand.operation !== 'pause') {
        throw new Error('shared administrative corpus must begin with pause');
      }
      const pause = {
        commandId: pauseCommand.commandId,
        expectedRevision: BigInt(pauseCommand.expectedRevision),
        reason: pauseCommand.reason,
      };
      const appliedPause = await admin.pause(pause);
      const retriedPause = await admin.pause(pause);
      const recoveredPause = await admin.receipt(pauseCommand.commandId);
      const receipts = [appliedPause];

      for (const [index, command] of corpus.commands.entries()) {
        if (index === corpus.retryCommandIndex) continue;
        const metadata = {
          commandId: command.commandId,
          expectedRevision: BigInt(command.expectedRevision),
          reason: command.reason,
        };
        if (command.operation === 'resume') {
          receipts.push(await admin.resume(metadata));
        } else if (command.operation === 'drain') {
          receipts.push(
            await admin.drain(metadata, {
              deadlineMs: BigInt(command.deadlineMs ?? 0),
            }),
          );
        } else {
          throw new Error('unexpected operation in corpus');
        }
      }
      const final = await admin.status();

      expect(initial.admissionPaused).toBe(
        corpus.expected.initialAdmissionPaused,
      );
      expect(initial.admissionRevision).toBe(
        BigInt(corpus.expected.initialAdmissionRevision),
      );
      expect(initial.membershipActive).toBe(true);
      expect(appliedPause.state).toBe(5);
      expect(corpus.expected.appliedState).toBe('APPLIED');
      expect(retriedPause.appliedRevision).toBe(appliedPause.appliedRevision);
      expect(recoveredPause.fingerprint).toBe(appliedPause.fingerprint);
      expect(
        receipts.map((receipt) => Number(receipt.appliedRevision)),
      ).toEqual([...corpus.expected.appliedRevisions]);
      expect(final.admissionPaused).toBe(corpus.expected.finalAdmissionPaused);
      expect(final.admissionRevision).toBe(
        BigInt(corpus.expected.finalAdmissionRevision),
      );
    } finally {
      await host.close();
    }
  });

  it('preserves policy errors during profile startup', async () => {
    await expect(
      Flektor.create({
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
        connectorProfile: { allowEgress: true },
      }),
    ).rejects.toMatchObject({
      code: 'POLICY_REJECTED',
      scope: 'engine',
      phase: 'planning',
    });
  });

  it('rejects the shared invalid result reservation windows before startup', async () => {
    // Arrange
    const corpus = resultReservationCorpus();

    // Act
    const failures = await Promise.all(
      corpus.invalid.map((resultReservationMs) =>
        Flektor.create({
          scope: {
            organization: 'test-org',
            project: 'test-project',
            environment: 'test',
          },
          resultReservationMs,
        }).then(
          () => undefined,
          (error: unknown) => error,
        ),
      ),
    );

    // Assert
    for (const failure of failures) {
      expect(failure).toMatchObject({
        code: 'HOST_RESULT_RESERVATION_INVALID',
      });
    }
  });

  it('rejects close timeouts outside 1 to 300000 ms before startup', async () => {
    // Arrange
    const invalid = [0, 300_001, 1.5];

    // Act
    const failures = await Promise.all(
      invalid.map((closeTimeoutMs) =>
        Flektor.create({
          scope: {
            organization: 'test-org',
            project: 'test-project',
            environment: 'test',
          },
          closeTimeoutMs,
        }).then(
          () => undefined,
          (error: unknown) => error,
        ),
      ),
    );

    // Assert
    for (const failure of failures) {
      expect(failure).toMatchObject({ code: 'HOST_CLOSE_TIMEOUT_INVALID' });
    }
  });

  it('accepts the close timeout extremes and applies them when it closes', async () => {
    // Arrange
    const extremes = [1, 300_000];

    const hosts = await Promise.all(
      extremes.map((closeTimeoutMs) =>
        Flektor.create({
          scope: {
            organization: 'test-org',
            project: 'test-project',
            environment: 'test',
          },
          closeTimeoutMs,
        }),
      ),
    );

    // Act
    const [shortest, longest] = await Promise.all(
      hosts.map((host) =>
        host.close().then(
          () => 'closed',
          (error: unknown) => (error as { code?: string }).code,
        ),
      ),
    );

    // Assert
    expect(shortest).toMatch(/^(closed|EMBEDDED_SHUTDOWN_TIMEOUT)$/);
    expect(longest).toBe('closed');
  });

  it('rejects invalid response budgets before starting the managed Host', async () => {
    // Arrange
    const invalidOptions = {
      scope: {
        organization: 'test-org',
        project: 'test-project',
        environment: 'test',
      },
      responseMaxBytes: 1024,
    };

    // Act
    const failure = await Flektor.create(invalidOptions).then(
      () => undefined,
      (error: unknown) => error,
    );

    // Assert
    expect(failure).toMatchObject({
      code: 'INVALID_INPUT',
      scope: 'engine',
      details: { field: 'responseMaxBytes' },
    });
  });

  it('starts the native Host with every shared valid result reservation window', async () => {
    // Arrange
    const corpus = resultReservationCorpus();

    // Act
    const started: number[] = [];
    for (const resultReservationMs of corpus.valid) {
      const host = await Flektor.create({
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
        resultReservationMs,
      });
      started.push(resultReservationMs);
      await host.close();
    }

    // Assert
    expect(started).toEqual([...corpus.valid]);
  });

  it('fails closed when the runtime profile does not embed a requested connector', async () => {
    const profile = JSON.parse(
      readFileSync(
        new URL(
          '../../../../../../contracts/1.0.0/fixtures/connector-profile-validation.json',
          import.meta.url,
        ),
        'utf8',
      ),
    );
    await expect(
      Flektor.create({
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
        connectorProfile: profile,
      }),
    ).rejects.toMatchObject({
      code: 'OPERATOR_UNAVAILABLE',
    });
  });

  it('rejects OTLP configuration before starting the runtime profile', async () => {
    await expect(
      Flektor.create({
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
        observability: { otlp: { endpoint: 'https://otel.example.test' } },
      }),
    ).rejects.toMatchObject({
      code: 'CAPABILITY_UNAVAILABLE',
      details: { capability: 'telemetry-otlp' },
    });
  });

  it('rejects decimal expressions from runtime workflow validation and registration', async () => {
    const host = await Flektor.create({
      scope: {
        organization: 'sdk11',
        project: 'runtime-decimal',
        environment: 'test',
      },
    });
    const workflow = Workflow.fromJSON({
      apiVersion: '1.0.0',
      workflow: { id: 'runtime-decimal', entry: ['finish'] },
      nodes: [
        {
          id: 'finish',
          operation: 'core.end',
          input: {
            amount: {
              $decimal: {
                formula: 'principal + fee',
                vars: { principal: '1', fee: '2' },
                as: 'string',
              },
            },
          },
        },
      ],
    });
    try {
      const report = await host.workflows.validate(workflow);
      expect(report.valid).toBe(false);
      expect(report.diagnostics).toContainEqual(
        expect.objectContaining({
          code: 'expression_feature_unavailable',
          path: expect.stringContaining('$decimal'),
        }),
      );
      await expect(host.workflows.register(workflow)).rejects.toMatchObject({
        code: 'INVALID_WORKFLOW',
        details: {
          diagnostics: expect.arrayContaining([
            expect.objectContaining({ code: 'expression_feature_unavailable' }),
          ]),
        },
      });
    } finally {
      await host.close();
    }
  });

  it('does not install implicit HTTP when the profile is absent or empty', async () => {
    // Arrange
    const document = {
      apiVersion: '1.0.0' as const,
      workflow: { id: 'connector-profile', entry: ['request'] },
      nodes: [
        {
          id: 'request',
          operation: 'FLEKTOR.HTTP:REQUEST',
          input: { method: 'GET', url: 'https://example.test' },
        },
      ],
    };
    const absent = await Flektor.create({
      scope: {
        organization: 'test-org',
        project: 'test-project',
        environment: 'test',
      },
    });
    const empty = await Flektor.create({
      scope: {
        organization: 'test-org',
        project: 'test-project',
        environment: 'test',
      },
      connectorProfile: {},
    });
    try {
      // Act
      const unavailableByDefault = await absent.workflows.validate(document);
      const unavailable = await empty.workflows.validate(document);
      // Assert
      expect(unavailableByDefault.valid).toBe(false);
      expect(unavailable.valid).toBe(false);
      expect(
        unavailableByDefault.diagnostics.some(
          (diagnostic) => diagnostic.code === 'unknown_operation',
        ),
      ).toBe(true);
      expect(
        unavailable.diagnostics.some(
          (diagnostic) => diagnostic.code === 'unknown_operation',
        ),
      ).toBe(true);
    } finally {
      await empty.close();
      await absent.close();
    }
  });

  it('serves a local adapter through startup, execution, result, and repeated close', async () => {
    // Arrange
    const events: unknown[] = [];
    const workflow = Workflow.fromJSON({
      apiVersion: '1.0.0',
      workflow: { id: 'lifecycle', entry: ['finish'] },
      nodes: [{ id: 'finish', operation: 'core.end', input: { answer: 42 } }],
    });
    let host: Awaited<ReturnType<typeof Flektor.create>> | undefined;

    try {
      // Act
      host = await Flektor.create({
        scope: {
          organization: `test-org-${randomUUID()}`,
          project: `test-project-${randomUUID()}`,
          environment: 'test',
        },
        startupTimeoutMs: 20_000,
        adapters: {
          observability: {
            runtimeEventSink: {
              emit: (_context, event) => {
                events.push(event);
              },
            },
          },
        },
      });
      const registration = await host.register(workflow);
      const execution = await host.start(
        registration,
        {},
        {
          featureDecisionSnapshot: EMPTY_FEATURE_DECISION_SNAPSHOT,
        },
      );
      const result = await execution.result();
      const endpoint = host.endpoint;
      await host.close();
      await host.close();

      // Assert
      expect(registration.workflowId).toBe('lifecycle');
      expect(result.status).toBe('succeeded');
      expect(result.output).toEqual({ answer: 42 });
      expect(events.length).toBeGreaterThan(0);
      await expect(
        fetch(`${endpoint}/flektor.engine.v1.EngineService/Health`),
      ).rejects.toThrow();
    } finally {
      await host?.close();
    }
  });

  it('cancels a stalled bridge handshake and joins native startup before rejecting', async () => {
    // Arrange
    let receivedRequest: () => void = () => undefined;
    const requestReceived = new Promise<void>((resolveRequest) => {
      receivedRequest = resolveRequest;
    });
    const bridge = createServer((_request, _response) => receivedRequest());
    await new Promise<void>((resolveListen, rejectListen) => {
      bridge.once('error', rejectListen);
      bridge.listen(0, '127.0.0.1', resolveListen);
    });
    const address = bridge.address() as AddressInfo;
    const controller = new AbortController();

    try {
      // Act
      const creation = Flektor.create({
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
        portBridgeEndpoint: `http://127.0.0.1:${address.port}`,
        portBridgeProtocol: 'json',
        startupTimeoutMs: 20_000,
        signal: controller.signal,
      });
      await requestReceived;
      controller.abort();

      // Assert
      await expect(creation).rejects.toMatchObject({
        code: 'HOST_START_CANCELLED',
      });
    } finally {
      bridge.closeAllConnections();
      await new Promise<void>((resolveClose) =>
        bridge.close(() => resolveClose()),
      );
    }
  });

  it('cancels client negotiation after native readiness and closes the listener', async () => {
    // Arrange
    const controller = new AbortController();
    let endpoint: string | undefined;
    let observedSignal: AbortSignal | undefined;
    let notifyNegotiationStarted: () => void = () => undefined;
    const negotiationStarted = new Promise<void>((resolveNegotiation) => {
      notifyNegotiationStarted = resolveNegotiation;
    });
    const transportPrototype = ConnectRpcTransport.prototype as unknown as {
      unary(
        path: string,
        request: unknown,
        options?: { signal?: AbortSignal },
      ): Promise<unknown>;
    };
    const originalUnary = transportPrototype.unary;
    const originalFetch = globalThis.fetch;
    transportPrototype.unary = (_path, _request, options) => {
      observedSignal = options?.signal;
      notifyNegotiationStarted();
      return new Promise((_resolve, reject) => {
        const signal = options?.signal;
        if (signal === undefined) {
          reject(
            new Error(
              'managed Host negotiation did not receive its abort signal',
            ),
          );
          return;
        }
        const rejectCancelled = () =>
          reject(new Error('negotiation cancelled'));
        if (signal.aborted) rejectCancelled();
        else signal.addEventListener('abort', rejectCancelled, { once: true });
      });
    };
    globalThis.fetch = Object.assign(
      (...request: Parameters<typeof fetch>) => {
        const [target] = request;
        if (
          target instanceof URL &&
          target.pathname.startsWith('/.well-known/')
        )
          endpoint = target.origin;
        return originalFetch(...request);
      },
      { preconnect: originalFetch.preconnect },
    );

    let creation: Promise<unknown> | undefined;
    try {
      // Act
      creation = Flektor.create({
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
        startupTimeoutMs: 20_000,
        signal: controller.signal,
      });
      await negotiationStarted;
      controller.abort();
      await expect(creation).rejects.toMatchObject({
        code: 'HOST_START_CANCELLED',
      });

      // Assert
      expect(observedSignal?.aborted).toBe(true);
      expect(endpoint).toBeDefined();
      await expect(
        fetch(`${endpoint}/flektor.engine.v1.EngineService/Health`),
      ).rejects.toThrow();
    } finally {
      controller.abort();
      await creation?.catch(() => undefined);
      transportPrototype.unary = originalUnary;
      globalThis.fetch = originalFetch;
    }
  });
});

type ResultReservationCorpus = {
  readonly valid: readonly number[];
  readonly invalid: readonly number[];
};

type HostAdminConformanceFixture = {
  readonly commands: readonly {
    readonly operation: 'pause' | 'resume' | 'drain';
    readonly commandId: string;
    readonly expectedRevision: number;
    readonly deadlineMs?: number;
    readonly reason: string;
  }[];
  readonly retryCommandIndex: number;
  readonly expected: {
    readonly initialAdmissionPaused: boolean;
    readonly initialAdmissionRevision: number;
    readonly appliedState: string;
    readonly appliedRevisions: readonly number[];
    readonly finalAdmissionPaused: boolean;
    readonly finalAdmissionRevision: number;
  };
};

type RuntimeConfigAdminFixture = {
  readonly sensitive: {
    readonly commandId: string;
    readonly expectedRevision: number;
    readonly reason: string;
    readonly snapshot: RuntimeConfigSnapshot;
    readonly expected: {
      readonly state: string;
      readonly code: string;
      readonly keys: readonly string[];
    };
  };
  readonly apply: {
    readonly commandId: string;
    readonly expectedRevision: number;
    readonly reason: string;
    readonly snapshot: RuntimeConfigSnapshot;
  };
  readonly pendingRestart: {
    readonly commandId: string;
    readonly expectedRevision: number;
    readonly reason: string;
    readonly snapshot: RuntimeConfigSnapshot;
    readonly expected: {
      readonly state: string;
      readonly paths: readonly string[];
    };
  };
  readonly rollback: {
    readonly commandId: string;
    readonly expectedRevision: number;
    readonly reason: string;
    readonly revision: string;
  };
  readonly expected: {
    readonly applyRevision: number;
    readonly rollbackRevision: number;
    readonly pendingRestartState: string;
    readonly pendingRestartPaths: readonly string[];
  };
};

function runtimeConfigAdminCorpus(): RuntimeConfigAdminFixture {
  return JSON.parse(
    readFileSync(
      new URL(
        '../../../../../../contracts/1.0.0/fixtures/runtime-config-admin-conformance.json',
        import.meta.url,
      ),
      'utf8',
    ),
  ) as RuntimeConfigAdminFixture;
}

async function allowHostOperator(
  host: Awaited<ReturnType<typeof Flektor.create>>,
  organization: string,
  kind: string,
): Promise<void> {
  const admin = host.admin;
  if (admin === undefined) throw new Error('Host administration is disabled');
  const scope = create(HostAdminScopeSchema, {
    selector: {
      case: 'tenant',
      value: create(TenantScopeSchema, { tenantId: organization }),
    },
  });
  const current = await admin.tenantOperatorAllowSet(scope);
  const receipt = await admin.setTenantOperatorAllowSet(
    {
      commandId: randomUUID(),
      expectedRevision: current.revision,
      reason: 'Allow the Host lifecycle test operator',
    },
    { scope, operators: [{ kind }] },
  );
  expect(receipt.state).toBe(AdminCommandState.APPLIED);
  const updated = await admin.tenantOperatorAllowSet(scope);
  expect(updated.operators?.some((operator) => operator.kind === kind)).toBe(
    true,
  );
}

function hostAdminConformanceCorpus(): HostAdminConformanceFixture {
  return JSON.parse(
    readFileSync(
      new URL(
        '../../../../../../contracts/1.0.0/fixtures/host-admin-conformance.json',
        import.meta.url,
      ),
      'utf8',
    ),
  ) as HostAdminConformanceFixture;
}

function resultReservationCorpus(): ResultReservationCorpus {
  return JSON.parse(
    readFileSync(
      new URL(
        '../../../../../../contracts/1.0.0/fixtures/host-options-result-reservation.json',
        import.meta.url,
      ),
      'utf8',
    ),
  ) as ResultReservationCorpus;
}
