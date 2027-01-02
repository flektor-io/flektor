import { expect, jest, test } from 'bun:test';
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
  LoadedWorkflowDefinition,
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

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise;
    reject = rejectPromise;
  });
  return { promise, resolve, reject };
}

function observedAbortSignal() {
  const controller = new AbortController();
  let resolveAttached!: () => void;
  const attached = new Promise<void>((resolve) => {
    resolveAttached = resolve;
  });
  let addCount = 0;
  let removeCount = 0;
  const nativeAdd = controller.signal.addEventListener.bind(controller.signal);
  const nativeRemove = controller.signal.removeEventListener.bind(
    controller.signal,
  );
  Object.defineProperty(controller.signal, 'addEventListener', {
    value: (
      type: string,
      listener: EventListenerOrEventListenerObject,
      options?: boolean | AddEventListenerOptions,
    ) => {
      if (type === 'abort') {
        addCount += 1;
        resolveAttached();
      }
      nativeAdd(type, listener, options);
    },
  });
  Object.defineProperty(controller.signal, 'removeEventListener', {
    value: (
      type: string,
      listener: EventListenerOrEventListenerObject,
      options?: boolean | EventListenerOptions,
    ) => {
      if (type === 'abort') removeCount += 1;
      nativeRemove(type, listener, options);
    },
  });
  return {
    signal: controller.signal,
    attached,
    abort: () => controller.abort(),
    counts: () => ({ addCount, removeCount }),
  };
}

function definitionLoadRuntime() {
  const scope: Scope = {
    organization: 'test-org',
    project: 'test-project',
    environment: 'test',
  };
  const definition: LoadedWorkflowDefinition['definition'] = {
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
  const startRequests: StartExecutionRequest[] = [];
  const registrations: Array<{
    scope: Scope;
    definition: WorkflowDefinition;
    digest: string | undefined;
  }> = [];
  let closeCalls = 0;
  let closed = false;

  const runtimeForScope = (runtimeScope: Scope): Worker =>
    ({
      withScope: (nextScope: Scope) => runtimeForScope(nextScope),
      start: async (request: StartExecutionRequest) => {
        startRequests.push(request);
        const target = request.workflow;
        if (
          target instanceof WorkflowRef &&
          registrations.some(
            (row) =>
              WorkflowTargetScope.same(
                row.scope,
                request.scope ?? runtimeScope,
              ) &&
              (row.definition as { readonly id?: string }).id ===
                target.workflowId &&
              (row.definition as { readonly version?: string }).version ===
                target.version,
          )
        )
          return handle;
        throw new FlektorError(
          'EXECUTION_NOT_FOUND',
          'workflow version is missing',
        );
      },
      register: async (value: WorkflowDefinition, digest?: string) => {
        registrations.push({ scope: runtimeScope, definition: value, digest });
        return {
          ...registration,
          workflowVersion: '2.0.0',
          reference: WorkflowRef.version(
            'orders',
            '2.0.0',
            runtimeScope.project,
            runtimeScope.environment,
          ),
        };
      },
      close: async () => {
        if (!closed) {
          closed = true;
          closeCalls += 1;
        }
      },
    }) as unknown as Worker;

  return {
    scope,
    definition,
    runtime: runtimeForScope(scope),
    startRequests,
    registrations,
    closeCalls: () => closeCalls,
  };
}

const WorkflowTargetScope = {
  same(first: Scope, second: Scope): boolean {
    return (
      first.organization === second.organization &&
      first.project === second.project &&
      first.environment === second.environment
    );
  },
};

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
  const allStartCalls = deferred<void>();
  let loaderCalls = 0;
  let registerCalls = 0;
  let registered = false;
  let registrationDefinition: unknown;
  let registrationDigest: string | undefined;
  const runtime = {
    start: async () => {
      startCalls += 1;
      if (startCalls === 100) allStartCalls.resolve();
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
    await allStartCalls.promise;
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

test('rfc020_14a isolates waiter deadlines and retires only after the last waiter', async () => {
  jest.useFakeTimers();
  const environment = definitionLoadRuntime();
  const loaded = deferred<LoadedWorkflowDefinition>();
  const loaderStarted = deferred<void>();
  const loaderSettled = deferred<void>();
  let loaderCalls = 0;
  let loaderSignal: AbortSignal | undefined;
  const override = new RuntimeOverride();
  const session = await override.open(environment.runtime, {
    definitionLoader: async (_id, _version, _scope, signal) => {
      loaderCalls += 1;
      loaderSignal = signal;
      loaderStarted.resolve();
      try {
        return await loaded.promise;
      } finally {
        loaderSettled.resolve();
      }
    },
  });
  const target = WorkflowRef.version(
    'orders',
    '2.0.0',
    environment.scope.project,
    environment.scope.environment,
  );

  try {
    const shortWait = session
      .start(
        target,
        {},
        {
          definitionLoadTimeoutMs: 5,
          timeoutMs: 1234,
        },
      )
      .then(
        () => undefined,
        (error: unknown) => error,
      );
    const followerSignal = observedAbortSignal();
    const remainingWait = session
      .start(
        target,
        {},
        {
          definitionLoadTimeoutMs: 30,
          signal: followerSignal.signal,
        },
      )
      .then(
        () => undefined,
        (error: unknown) => error,
      );
    await Promise.all([followerSignal.attached, loaderStarted.promise]);

    expect(loaderCalls).toBe(1);
    jest.advanceTimersByTime(5);
    await Promise.resolve();
    expect(await shortWait).toMatchObject({
      code: 'FLEKTOR.HOST.WORKFLOW_LOAD_FAILED',
      details: { classification: 'retryable' },
    });
    expect(loaderSignal?.aborted).toBe(false);
    expect(followerSignal.counts()).toEqual({ addCount: 1, removeCount: 0 });

    jest.advanceTimersByTime(25);
    await Promise.resolve();
    expect(await remainingWait).toMatchObject({
      code: 'FLEKTOR.HOST.WORKFLOW_LOAD_FAILED',
      details: { classification: 'retryable' },
    });
    expect(loaderSignal?.aborted).toBe(true);
    expect(followerSignal.counts()).toEqual({ addCount: 1, removeCount: 1 });

    loaded.resolve({
      definition: environment.definition,
      expectedDigest: 'sha256:late',
    });
    await loaderSettled.promise;
    await Promise.resolve();
    expect(environment.registrations).toHaveLength(0);
    expect(environment.startRequests[0]?.timeoutMs).toBe(1234);
    expect(environment.startRequests[0]).not.toHaveProperty(
      'definitionLoadTimeoutMs',
    );
  } finally {
    await session.close();
    override.restore();
    jest.useRealTimers();
  }
});

test('rfc020_14a cancels one waiter without cancelling its loader peers', async () => {
  const environment = definitionLoadRuntime();
  const loaded = deferred<LoadedWorkflowDefinition>();
  const loaderStarted = deferred<void>();
  let loaderSignal: AbortSignal | undefined;
  const override = new RuntimeOverride();
  const session = await override.open(environment.runtime, {
    definitionLoader: async (_id, _version, _scope, signal) => {
      loaderSignal = signal;
      loaderStarted.resolve();
      return loaded.promise;
    },
  });
  const target = WorkflowRef.version(
    'orders',
    '2.0.0',
    environment.scope.project,
    environment.scope.environment,
  );
  const departingSignal = observedAbortSignal();
  const remainingSignal = observedAbortSignal();

  try {
    const departing = session
      .start(
        target,
        {},
        {
          signal: departingSignal.signal,
        },
      )
      .then(
        () => undefined,
        (error: unknown) => error,
      );
    const remaining = session.start(
      target,
      {},
      {
        signal: remainingSignal.signal,
      },
    );
    await Promise.all([
      departingSignal.attached,
      remainingSignal.attached,
      loaderStarted.promise,
    ]);

    departingSignal.abort();
    expect(await departing).toMatchObject({ code: 'CANCELLED' });
    expect(loaderSignal?.aborted).toBe(false);
    expect(departingSignal.counts()).toEqual({ addCount: 1, removeCount: 1 });

    loaded.resolve({
      definition: environment.definition,
      expectedDigest: 'sha256:remaining',
    });
    await remaining;
    expect(environment.registrations).toHaveLength(1);
    expect(loaderSignal?.aborted).toBe(false);
    expect(remainingSignal.counts()).toEqual({ addCount: 1, removeCount: 1 });
  } finally {
    await session.close();
    override.restore();
  }
});

test('rfc020_14a enforces the shared generation ceiling for late followers', async () => {
  jest.useFakeTimers();
  const environment = definitionLoadRuntime();
  const loaded = deferred<LoadedWorkflowDefinition>();
  const loaderStarted = deferred<void>();
  let loaderSignal: AbortSignal | undefined;
  const override = new RuntimeOverride();
  const session = await override.open(environment.runtime, {
    definitionLoader: async (_id, _version, _scope, signal) => {
      loaderSignal = signal;
      loaderStarted.resolve();
      return loaded.promise;
    },
  });
  const target = WorkflowRef.version(
    'orders',
    '2.0.0',
    environment.scope.project,
    environment.scope.environment,
  );

  try {
    const first = session
      .start(target, {}, { definitionLoadTimeoutMs: 30_000 })
      .then(
        () => undefined,
        (error: unknown) => error,
      );
    await loaderStarted.promise;
    jest.advanceTimersByTime(10_000);
    await Promise.resolve();
    const followerSignal = observedAbortSignal();
    const follower = session
      .start(
        target,
        {},
        {
          definitionLoadTimeoutMs: 30_000,
          signal: followerSignal.signal,
        },
      )
      .then(
        () => undefined,
        (error: unknown) => error,
      );
    await followerSignal.attached;

    jest.advanceTimersByTime(20_000);
    await Promise.resolve();
    expect(await Promise.all([first, follower])).toEqual([
      expect.objectContaining({
        code: 'FLEKTOR.HOST.WORKFLOW_LOAD_FAILED',
        details: { classification: 'retryable' },
      }),
      expect.objectContaining({
        code: 'FLEKTOR.HOST.WORKFLOW_LOAD_FAILED',
        details: { classification: 'retryable' },
      }),
    ]);
    expect(loaderSignal?.aborted).toBe(true);
    expect(followerSignal.counts()).toEqual({ addCount: 1, removeCount: 1 });
  } finally {
    await session.close();
    override.restore();
    jest.useRealTimers();
  }
});

test('rfc020_14a validates load deadlines before runtime I/O and keeps workflow timeout separate', async () => {
  const requests: StartExecutionRequest[] = [];
  const handle = {
    executionId: 'execution-direct',
    result: async () => {
      throw new Error('result is not requested by start');
    },
    close: async () => undefined,
  } as unknown as ExecutionHandle;
  const runtime = {
    start: async (request: StartExecutionRequest) => {
      requests.push(request);
      return handle;
    },
    close: async () => undefined,
  } as unknown as Worker;
  let loaderCalls = 0;
  const override = new RuntimeOverride();
  const session = await override.open(runtime, {
    definitionLoader: async () => {
      loaderCalls += 1;
      throw new Error('unexpected loader call');
    },
  });

  try {
    for (const value of [
      0,
      -1,
      1.5,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      30_001,
    ]) {
      const failure = await session
        .start(
          'orders',
          {},
          {
            definitionLoadTimeoutMs: value,
          },
        )
        .then(
          () => undefined,
          (error: unknown) => error,
        );
      expect(failure).toMatchObject({ code: 'INVALID_INPUT' });
    }
    expect(requests).toHaveLength(0);
    expect(loaderCalls).toBe(0);

    await session.start(
      'orders',
      {},
      {
        definitionLoadTimeoutMs: 1,
        timeoutMs: 1500,
      },
    );
    await session.start('orders', {}, { definitionLoadTimeoutMs: 30_000 });
    expect(requests).toHaveLength(2);
    expect(requests[0]?.timeoutMs).toBe(1500);
    expect(requests[1]?.timeoutMs).toBeUndefined();
    expect(requests[0]).not.toHaveProperty('definitionLoadTimeoutMs');
    expect(requests[1]).not.toHaveProperty('definitionLoadTimeoutMs');
  } finally {
    await session.close();
    override.restore();
  }
});

test('rfc020_14a ignores retired generations while a replacement serves its followers', async () => {
  jest.useFakeTimers();
  const environment = definitionLoadRuntime();
  const generations = [
    deferred<LoadedWorkflowDefinition>(),
    deferred<LoadedWorkflowDefinition>(),
  ];
  const started = [deferred<void>(), deferred<void>()];
  const settled = [deferred<void>(), deferred<void>()];
  let loaderCalls = 0;
  const override = new RuntimeOverride();
  const session = await override.open(environment.runtime, {
    definitionLoader: async () => {
      const index = loaderCalls;
      loaderCalls += 1;
      started[index]?.resolve();
      try {
        const generation = generations[index];
        if (generation === undefined)
          throw new Error('unexpected definition load generation');
        return await generation.promise;
      } finally {
        settled[index]?.resolve();
      }
    },
  });
  const target = WorkflowRef.version(
    'orders',
    '2.0.0',
    environment.scope.project,
    environment.scope.environment,
  );

  try {
    const first = session
      .start(target, {}, { definitionLoadTimeoutMs: 5 })
      .then(
        () => undefined,
        (error: unknown) => error,
      );
    await started[0]?.promise;
    jest.advanceTimersByTime(5);
    await Promise.resolve();
    expect(await first).toMatchObject({
      code: 'FLEKTOR.HOST.WORKFLOW_LOAD_FAILED',
    });

    const secondSignal = observedAbortSignal();
    const second = session.start(
      target,
      {},
      {
        definitionLoadTimeoutMs: 30,
        signal: secondSignal.signal,
      },
    );
    await Promise.all([started[1]?.promise, secondSignal.attached]);
    const thirdSignal = observedAbortSignal();
    const third = session.start(
      target,
      {},
      {
        definitionLoadTimeoutMs: 30,
        signal: thirdSignal.signal,
      },
    );
    await thirdSignal.attached;
    expect(loaderCalls).toBe(2);

    generations[0]?.resolve({
      definition: environment.definition,
      expectedDigest: 'sha256:retired',
    });
    await settled[0]?.promise;
    await Promise.resolve();
    expect(environment.registrations).toHaveLength(0);
    generations[1]?.resolve({
      definition: environment.definition,
      expectedDigest: 'sha256:current',
    });
    await Promise.all([second, third]);
    await settled[1]?.promise;
    expect(loaderCalls).toBe(2);
    expect(environment.registrations).toHaveLength(1);
    expect(secondSignal.counts()).toEqual({ addCount: 1, removeCount: 1 });
    expect(thirdSignal.counts()).toEqual({ addCount: 1, removeCount: 1 });
  } finally {
    await session.close();
    override.restore();
    jest.useRealTimers();
  }
});

test('rfc020_14a separates scopes, retries loader failures, and closes every scoped view', async () => {
  const environment = definitionLoadRuntime();
  const scopeResults = new Map<
    string,
    ReturnType<typeof deferred<LoadedWorkflowDefinition>>
  >();
  const twoLoads = deferred<void>();
  let loaderCalls = 0;
  const override = new RuntimeOverride();
  const session = await override.open(environment.runtime, {
    definitionLoader: async (_id, _version, scope) => {
      loaderCalls += 1;
      if (loaderCalls === 2) twoLoads.resolve();
      const result = scopeResults.get(scope.project);
      if (result === undefined)
        throw new Error('unexpected definition load scope');
      return result.promise;
    },
  });
  const billingScope: Scope = { ...environment.scope, project: 'billing' };
  const shippingScope: Scope = { ...environment.scope, project: 'shipping' };
  const billing = session.withScope({ project: billingScope.project });
  const shipping = session.withScope({ project: shippingScope.project });

  try {
    const billingResult = deferred<LoadedWorkflowDefinition>();
    const shippingResult = deferred<LoadedWorkflowDefinition>();
    scopeResults.set('billing', billingResult);
    scopeResults.set('shipping', shippingResult);
    const billStart = billing.start(
      WorkflowRef.version('orders', '2.0.0', 'billing', 'test'),
      {},
    );
    const shipStart = shipping.start(
      WorkflowRef.version('orders', '2.0.0', 'shipping', 'test'),
      {},
    );
    await twoLoads.promise;
    billingResult.resolve({
      definition: environment.definition,
      expectedDigest: 'sha256:billing',
    });
    shippingResult.resolve({
      definition: environment.definition,
      expectedDigest: 'sha256:shipping',
    });
    await Promise.all([billStart, shipStart]);
    expect(
      environment.registrations.map((row) => row.scope.project).sort(),
    ).toEqual(['billing', 'shipping']);
    expect(loaderCalls).toBe(2);
  } finally {
    await session.close();
    override.restore();
  }

  let retryCalls = 0;
  const retryEnvironment = definitionLoadRuntime();
  const retryOverride = new RuntimeOverride();
  const retrySession = await retryOverride.open(retryEnvironment.runtime, {
    definitionLoader: async () => {
      retryCalls += 1;
      if (retryCalls === 1) throw new Error('temporary loader failure');
      return {
        definition: retryEnvironment.definition,
        expectedDigest: 'sha256:retry',
      };
    },
  });
  try {
    const target = WorkflowRef.version(
      'orders',
      '2.0.0',
      'test-project',
      'test',
    );
    const failure = await retrySession.start(target, {}).then(
      () => undefined,
      (error: unknown) => error,
    );
    expect(failure).toMatchObject({
      code: 'FLEKTOR.HOST.WORKFLOW_LOAD_FAILED',
      details: { classification: 'terminal' },
    });
    await retrySession.start(target, {});
    expect(retryCalls).toBe(2);
  } finally {
    await retrySession.close();
    retryOverride.restore();
  }

  const closeEnvironment = definitionLoadRuntime();
  const closeLoaded = deferred<LoadedWorkflowDefinition>();
  const closeLoaderStarted = deferred<void>();
  let closeLoaderSignal: AbortSignal | undefined;
  const closeOverride = new RuntimeOverride();
  const closeSession = await closeOverride.open(closeEnvironment.runtime, {
    definitionLoader: async (_id, _version, _scope, signal) => {
      closeLoaderSignal = signal;
      closeLoaderStarted.resolve();
      return closeLoaded.promise;
    },
  });
  const scoped = closeSession.withScope({ project: 'billing' });
  try {
    const pending = scoped
      .start(WorkflowRef.version('orders', '2.0.0', 'billing', 'test'), {})
      .then(
        () => undefined,
        (error: unknown) => error,
      );
    await closeLoaderStarted.promise;
    await scoped.close();
    expect(await pending).toMatchObject({ code: 'CANCELLED' });
    expect(closeLoaderSignal?.aborted).toBe(true);
    const startsBeforeClosedAttempt = closeEnvironment.startRequests.length;
    const closedFailure = await closeSession.start('orders', {}).then(
      () => undefined,
      (error: unknown) => error,
    );
    expect(closedFailure).toMatchObject({ code: 'RUNTIME_CLOSED' });
    expect(closeEnvironment.startRequests).toHaveLength(
      startsBeforeClosedAttempt,
    );
    await closeSession.close();
    expect(closeEnvironment.closeCalls()).toBe(1);

    closeLoaded.resolve({
      definition: closeEnvironment.definition,
      expectedDigest: 'sha256:closed-late',
    });
    await Promise.resolve();
    expect(closeEnvironment.registrations).toHaveLength(0);
  } finally {
    await closeSession.close();
    closeOverride.restore();
  }
});

test('rfc020_14a reserves close before abort listeners can reenter', async () => {
  const loaderStarted = deferred<void>();
  const reentrantCloseCalled = deferred<void>();
  let closeCalls = 0;
  let reentrantClose: Promise<void> | undefined;
  let session: Flektor;
  const scope: Scope = {
    organization: 'test-org',
    project: 'test-project',
    environment: 'test',
  };
  const runtime = {
    withScope: () => runtime,
    start: async () => {
      throw new FlektorError(
        'EXECUTION_NOT_FOUND',
        'workflow version is missing',
      );
    },
    close: async () => {
      closeCalls += 1;
    },
  } as unknown as Worker;
  const override = new RuntimeOverride();
  session = await override.open(runtime, {
    definitionLoader: async (_id, _version, _scope, signal) =>
      new Promise<LoadedWorkflowDefinition>((_resolve, reject) => {
        signal.addEventListener(
          'abort',
          () => {
            reentrantClose = session.close();
            reentrantCloseCalled.resolve();
            reject(new Error('definition load aborted'));
          },
          { once: true },
        );
        loaderStarted.resolve();
      }),
  });

  try {
    const pending = session
      .start(
        WorkflowRef.version(
          'orders',
          '2.0.0',
          scope.project,
          scope.environment,
        ),
        {},
      )
      .then(
        () => undefined,
        (error: unknown) => error,
      );
    await loaderStarted.promise;

    const closing = session.close();
    await reentrantCloseCalled.promise;
    expect(reentrantClose).toBe(closing);
    await closing;

    expect(await pending).toMatchObject({ code: 'CANCELLED' });
    expect(closeCalls).toBe(1);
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
