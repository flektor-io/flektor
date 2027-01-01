import { expect, test } from 'bun:test';
import type { Scope } from '@flektor-io/client';
import { FlektorError, WorkflowRef } from '@flektor-io/core';
import type { ArchiveOperations } from '../archive.js';
import { readFileSync } from 'node:fs';
import {
  Diagnostics,
  Events,
  Executions,
  Plugins,
  Workflows,
} from '../families.js';
import type {
  ExecutionHandle,
  ExecutionResult,
  FlektorConnection,
  StartExecutionRequest,
  Worker,
  WorkflowDefinition,
  WorkflowDefinitionLoader,
  WorkflowRegistration,
} from '../runtime-api.js';
import { Flektor, type FlektorConnectOptions } from '../session.js';
import { SessionRuntimeFactory } from '../runtime-api.js';

const registration: WorkflowRegistration = {
  workflowId: 'orders',
  workflowVersion: '1.0.0',
  reference: WorkflowRef.version('orders', '1.0.0'),
  digest: 'sha256:workflow',
  status: 'registered',
  duplicate: false,
  outcome: 'Created',
};

class RuntimeOverride {
  private readonly connectRemote = SessionRuntimeFactory.connectRemote;

  async open(
    runtime: Worker,
    options: FlektorConnectOptions = {},
  ): Promise<Flektor> {
    SessionRuntimeFactory.connectRemote = async (
      _connection: FlektorConnection,
    ) => runtime;
    return Flektor.connect(
      {
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
        endpoint: 'http://runtime.test',
      },
      options,
    );
  }

  restore(): void {
    SessionRuntimeFactory.connectRemote = this.connectRemote;
  }
}

test('loads the exact missing version once for 100 concurrent starts', async () => {
  const scope = {
    organization: 'test-org',
    project: 'test-project',
    environment: 'test',
  };
  const definition: WorkflowDefinition = {
    apiVersion: '1.0.0',
    workflow: { id: 'orders', entry: ['finish'] },
    nodes: [{ id: 'finish', operation: 'core.end', input: {} }],
  };
  const handle = {
    executionId: 'execution-loaded',
    result: async () => {
      throw new Error('result is not requested by start');
    },
    close: async () => undefined,
  } as unknown as ExecutionHandle;
  let startCalls = 0;
  let loaderCalls = 0;
  let registerCalls = 0;
  let registered = false;
  let registrationDefinition: unknown;
  let registrationDigest: string | undefined;
  const runtime = {
    start: async () => {
      startCalls += 1;
      if (!registered)
        throw new FlektorError(
          'EXECUTION_NOT_FOUND',
          'workflow version is missing',
        );
      return handle;
    },
    register: async (value: WorkflowDefinition, digest?: string) => {
      registerCalls += 1;
      registered = true;
      registrationDefinition = value;
      registrationDigest = digest;
      return {
        ...registration,
        workflowVersion: '2.0.0',
        reference: WorkflowRef.version('orders', '2.0.0'),
      };
    },
    close: async () => undefined,
  } as unknown as Worker;
  const definitionLoader: WorkflowDefinitionLoader = async (
    workflowId,
    version,
    requestedScope,
  ) => {
    loaderCalls += 1;
    expect([workflowId, version, requestedScope]).toEqual([
      'orders',
      '2.0.0',
      scope,
    ]);
    await new Promise((resolve) => setTimeout(resolve, 25));
    expect(startCalls).toBe(100);
    return { definition, expectedDigest: 'sha256:loaded' };
  };
  const override = new RuntimeOverride();
  const session = await override.open(runtime, { definitionLoader });

  try {
    const handles = await Promise.all(
      Array.from({ length: 100 }, () =>
        session.start(
          WorkflowRef.version(
            'orders',
            '2.0.0',
            scope.project,
            scope.environment,
          ),
          {},
        ),
      ),
    );

    expect(handles.every((item) => item === handle)).toBe(true);
    expect(startCalls).toBe(200);
    expect(loaderCalls).toBe(1);
    expect(registerCalls).toBe(1);
    expect(registrationDefinition).toEqual({
      id: 'orders',
      version: '2.0.0',
      document: definition,
    });
    expect(registrationDigest).toBe('sha256:loaded');
  } finally {
    await session.close();
    override.restore();
  }
});

test('register returns its reference and run starts once and closes its wait', async () => {
  // Arrange
  const result: ExecutionResult = {
    executionId: 'execution-1',
    runId: 'run-0',
    workflowId: 'orders',
    workflowVersion: '1.0.0',
    status: 'succeeded',
    requestId: 'request-1',
    idempotencyKey: 'key-1',
    output: { accepted: true },
  };
  let startCalls = 0;
  let handleCloseCalls = 0;
  let startRequest: StartExecutionRequest | undefined;
  const handle = {
    executionId: result.executionId,
    result: async () => result,
    close: async () => {
      handleCloseCalls += 1;
    },
  } as unknown as ExecutionHandle;
  const runtime = {
    register: async () => registration,
    start: async (request: StartExecutionRequest) => {
      startCalls += 1;
      startRequest = request;
      return handle;
    },
    close: async () => undefined,
  } as unknown as Worker;
  const override = new RuntimeOverride();
  const session = await override.open(runtime);

  try {
    // Act
    const registered = await session.register({
      apiVersion: '1.0.0',
      workflow: { id: 'orders', entry: ['finish'] },
      nodes: [{ id: 'finish', operation: 'core.end', input: {} }],
    });
    const actual = await session.run(
      registered,
      { orderId: 17 },
      {
        requestId: 'request-1',
        idempotencyKey: 'request-key-1',
      },
    );

    // Assert
    expect(registered.reference).toEqual(registration.reference);
    expect(actual).toBe(result);
    expect(startCalls).toBe(1);
    expect(startRequest).toMatchObject({
      workflow: registration.reference,
      input: { orderId: 17 },
      requestId: 'request-1',
      idempotencyKey: 'request-key-1',
    });
    expect(handleCloseCalls).toBe(1);
  } finally {
    await session.close();
    override.restore();
  }
});

test('aborting run stops only the wait and never cancels the execution', async () => {
  // Arrange
  const controller = new AbortController();
  let startRequest: StartExecutionRequest | undefined;
  let handleCloseCalls = 0;
  let cancelCalls = 0;
  const handle = {
    executionId: 'execution-2',
    result: () => new Promise<ExecutionResult>(() => undefined),
    close: async () => {
      handleCloseCalls += 1;
    },
    cancel: async () => {
      cancelCalls += 1;
      return { executionId: 'execution-2', status: 'cancelled' };
    },
  } as unknown as ExecutionHandle;
  const runtime = {
    start: async (request: StartExecutionRequest) => {
      startRequest = request;
      return handle;
    },
    close: async () => undefined,
  } as unknown as Worker;
  const override = new RuntimeOverride();
  const session = await override.open(runtime);
  const pending = session.run('orders', {}, { signal: controller.signal });

  try {
    // Act
    controller.abort();
    const failure = await pending.then(
      () => undefined,
      (error: unknown) => error,
    );

    // Assert
    expect(failure).toMatchObject({ code: 'CANCELLED' });
    expect(startRequest?.signal).toBeUndefined();
    expect(handleCloseCalls).toBe(1);
    expect(cancelCalls).toBe(0);
  } finally {
    await session.close();
    override.restore();
  }
});

test('workflow reference scope conflicts fail before starting execution', async () => {
  // Arrange
  const startCalls: StartExecutionRequest[] = [];
  const runtime = {
    start: async (request: StartExecutionRequest) => {
      startCalls.push(request);
      throw new Error('unexpected start');
    },
    close: async () => undefined,
  } as unknown as Worker;
  const override = new RuntimeOverride();
  const session = await override.open(runtime);
  const reference = WorkflowRef.version(
    'orders',
    '1.0.0',
    'commerce',
    'staging',
  );
  const conflictingScope: Scope = {
    organization: 'test-org',
    project: 'billing',
    environment: 'staging',
  };

  try {
    // Act
    const failure = await Promise.resolve()
      .then(() => session.start(reference, {}, { scope: conflictingScope }))
      .then(
        () => undefined,
        (error: unknown) => error,
      );

    // Assert
    expect(failure).toMatchObject({ code: 'WORKFLOW_REFERENCE_CONFLICT' });
    expect(startCalls).toHaveLength(0);
  } finally {
    await session.close();
    override.restore();
  }
});

test('withScope preserves the organization and routes operations with its project and environment', async () => {
  // Arrange
  const startRequests: StartExecutionRequest[] = [];
  let scopedRuntimeScope: Scope | undefined;
  const runtime = {
    withScope: (scope: Scope) => {
      scopedRuntimeScope = scope;
      return {
        start: async (request: StartExecutionRequest) => {
          startRequests.push(request);
          return {
            executionId: 'execution-scoped',
            result: async () => ({
              executionId: 'execution-scoped',
              runId: 'run-0',
              workflowId: 'orders',
              workflowVersion: '1.0.0',
              status: 'succeeded',
            }),
            close: async () => undefined,
          } as ExecutionHandle;
        },
        close: async () => undefined,
      } as unknown as Worker;
    },
    close: async () => undefined,
  } as unknown as Worker;
  const override = new RuntimeOverride();
  const session = await override.open(runtime);

  try {
    // Act
    const scoped = session.withScope({
      project: 'billing',
      environment: 'staging',
    });
    const handle = await scoped.start('orders', {});
    await handle.close();

    // Assert
    expect(session.scope).toEqual({
      organization: 'test-org',
      project: 'test-project',
      environment: 'test',
    });
    expect(scoped.scope).toEqual({
      organization: 'test-org',
      project: 'billing',
      environment: 'staging',
    });
    expect(scopedRuntimeScope).toEqual(scoped.scope);
    expect(startRequests[0]?.scope).toEqual(scoped.scope);
  } finally {
    await session.close();
    override.restore();
  }
});

test('remote close is idempotent and async disposal closes the session', async () => {
  // Arrange
  let closeCalls = 0;
  const runtime = {
    close: async () => {
      closeCalls += 1;
    },
  } as unknown as Worker;
  const override = new RuntimeOverride();
  let created = false;

  try {
    // Act
    {
      await using session = await override.open(runtime);
      created = session instanceof Flektor;
      await Promise.all([session.close(), session.close()]);
    }

    // Assert
    expect(created).toBe(true);
    expect(closeCalls).toBe(1);
  } finally {
    override.restore();
  }
});

test('session exposes all six family objects as stable properties', async () => {
  // Arrange
  const runtime = { close: async () => undefined } as unknown as Worker;
  const override = new RuntimeOverride();
  const session = await override.open(runtime);

  try {
    // Act
    const families = [
      session.workflows,
      session.executions,
      session.events,
      session.activations,
      session.plugins,
      session.diagnostics,
    ];

    // Assert
    expect(families.every((family) => family !== undefined)).toBe(true);
    expect(session.workflows).toBe(session.workflows);
    expect(session.executions).toBe(session.executions);
    expect(session.events).toBe(session.events);
    expect(session.activations).toBe(session.activations);
    expect(session.plugins).toBe(session.plugins);
    expect(session.diagnostics).toBe(session.diagnostics);
  } finally {
    await session.close();
    override.restore();
  }
});

test('rfc020_12b exposes the archive on the session and its scoped view', async () => {
  // Arrange
  const archive = {} as ArchiveOperations;
  const scopedArchive = {} as ArchiveOperations;
  const runtime = {
    archive,
    withScope: () => ({
      archive: scopedArchive,
      close: async () => undefined,
    }),
    close: async () => undefined,
  } as unknown as Worker;
  const override = new RuntimeOverride();
  const session = await override.open(runtime);

  try {
    // Act
    const scoped = session.withScope({
      project: 'billing',
      environment: 'staging',
    });

    // Assert
    expect(session.archive).toBe(archive);
    expect(scoped.archive).toBe(scopedArchive);
  } finally {
    await session.close();
    override.restore();
  }
});

test('every worker operation has a session or family route in the inventory', () => {
  // Arrange
  type InventoryRow = [
    string,
    string,
    string,
    string,
    string,
    string,
    string,
    string,
  ];
  const inventory = JSON.parse(
    readFileSync(
      new URL(
        '../../../../../metadata/inventory/session-inventory.json',
        import.meta.url,
      ),
      'utf8',
    ),
  ) as { rows: InventoryRow[] };
  const routes = new Map<string, ReadonlySet<string>>([
    ['core', new Set(Object.getOwnPropertyNames(Flektor.prototype))],
    ['workflows', new Set(Object.getOwnPropertyNames(Workflows.prototype))],
    ['executions', new Set(Object.getOwnPropertyNames(Executions.prototype))],
    ['executions.handle', new Set(['result', 'events', 'cancel'])],
    ['events', new Set(Object.getOwnPropertyNames(Events.prototype))],
    ['plugins', new Set(Object.getOwnPropertyNames(Plugins.prototype))],
    ['diagnostics', new Set(Object.getOwnPropertyNames(Diagnostics.prototype))],
  ]);
  const workerRows = inventory.rows.filter(
    (row) =>
      row[1] === 'typescript' && row[2] === 'method' && row[3] === 'Worker',
  );

  // Act
  const unmappedRows = workerRows.filter((row) => {
    const route = row[6];
    if (!route) return true;
    const segments = route.split('.');
    const routeOwner =
      segments[0] === 'executions' && segments[1] === 'handle'
        ? 'executions.handle'
        : (segments[0] ?? '');
    const operation = segments.at(-1);
    return operation === undefined || !routes.get(routeOwner)?.has(operation);
  });

  // Assert
  expect(workerRows.length).toBeGreaterThan(0);
  expect(unmappedRows.map((row) => row[0])).toEqual([]);
});
