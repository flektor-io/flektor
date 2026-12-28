import { randomUUID } from 'node:crypto';
import { expect, test } from 'bun:test';
import { create } from '@bufbuild/protobuf';
import {
  AdminCommandState,
  HostAdminScopeSchema,
  TenantScopeSchema,
} from '../../../client/.generated/proto/contracts/1.0.0/proto/flektor_admin_v1_pb.js';
import {
  compileDefinition,
  runToCompletion,
} from '../../../kernel/dist/index.js';
import {
  defineHostOperator,
  Flektor,
  HostOperatorError,
  Workflow,
} from '../index.js';
import { createHostOperatorRuntime } from '../host.js';

test('matches Host and kernel behavior for the same operator and workflow', async () => {
  const workflowId = `sdk10-host-kernel-${randomUUID()}`;
  const kernelDocument = {
    api_version: '1.0.0',
    workflow: {
      id: workflowId,
      entry: ['lookup'],
      response_node: 'lookup',
    },
    nodes: [
      {
        id: 'lookup',
        operation: 'APP.TEST:SDK10_PARITY',
        input: { value: '@event.value' },
      },
    ],
  };
  const workflow = Workflow.fromJSON({
    apiVersion: '1.0.0',
    workflow: {
      id: workflowId,
      entry: ['lookup'],
      responseNode: 'lookup',
    },
    nodes: [
      {
        id: 'lookup',
        operation: 'APP.TEST:SDK10_PARITY',
        input: { value: '@event.value' },
      },
    ],
  });
  const observed = new Map<
    string,
    Array<{
      executionId: string;
      invocationId: string;
      nodeId: string;
      attempt: number;
      effectKey: string;
      secretHandles: readonly string[];
    }>
  >();
  const operator = defineHostOperator({
    kind: 'APP.TEST:SDK10_PARITY',
    version: '1.0.0',
    inputSchema: {
      type: 'object',
      required: ['value'],
      properties: { value: { type: 'string' } },
      additionalProperties: false,
    },
    outputSchema: {
      type: 'object',
      required: ['value'],
      properties: { value: { type: 'string' } },
      additionalProperties: false,
    },
    effect: 'at_least_once',
    summary: 'Compare the TypeScript Host and kernel operator contexts',
    example: { value: 'customer-42' },
    async run(input, context) {
      const executionCalls = observed.get(context.executionId) ?? [];
      executionCalls.push({
        executionId: context.executionId,
        invocationId: context.invocationId,
        nodeId: context.nodeId,
        attempt: context.attempt,
        effectKey: context.effectKey,
        secretHandles: [...context.secretHandles],
      });
      observed.set(context.executionId, executionCalls);
      const operationInput = input as { value: string };
      if (operationInput.value === 'fail')
        throw new HostOperatorError(
          'APP.SDK10.UNAVAILABLE',
          'the value cannot be processed',
        );
      return { value: operationInput.value.toUpperCase() };
    },
  });
  const definition = await compileDefinition(kernelDocument, {
    operators: [operator],
  });
  const host = await Flektor.create({
    scope: {
      organization: `sdk10-${randomUUID()}`,
      project: 'host-kernel-parity',
      environment: 'test',
    },
    worker: { concurrency: 1 },
    hostOperators: [operator],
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
    if (admin === undefined) throw new Error('Host administration is disabled');
    const tenantScope = create(HostAdminScopeSchema, {
      selector: {
        case: 'tenant',
        value: create(TenantScopeSchema, {
          tenantId: host.scope.organization,
        }),
      },
    });
    const currentAllowSet = await admin.tenantOperatorAllowSet(tenantScope);
    const allowSetUpdate = await admin.setTenantOperatorAllowSet(
      {
        commandId: randomUUID(),
        expectedRevision: currentAllowSet.revision,
        reason: 'Allow the SDK-10 Host and kernel conformance operator',
      },
      {
        scope: tenantScope,
        operators: [{ kind: 'APP.TEST:SDK10_PARITY' }],
      },
    );
    expect(allowSetUpdate.state).toBe(AdminCommandState.APPLIED);
    const registration = await host.register(workflow);
    const kernelSuccess = await runToCompletion(
      definition,
      { value: 'customer-42' },
      {
        executionId: 'sdk10-parity-success',
        now: new Date('2026-12-05T00:00:00.000Z'),
      },
    );
    const hostSuccess = await host.run(
      registration,
      { value: 'customer-42' },
      { executionId: 'sdk10-parity-success' },
    );

    expect(kernelSuccess).toMatchObject({
      type: 'completed',
      status: 'succeeded',
      output: { value: 'CUSTOMER-42' },
    });
    expect(hostSuccess).toMatchObject({
      status: 'succeeded',
      output: { value: 'CUSTOMER-42' },
    });

    const calls = observed.get('sdk10-parity-success');
    const hostCalls = [...observed.entries()]
      .filter(([executionId]) => executionId !== 'sdk10-parity-success')
      .flatMap(([, executionCalls]) => executionCalls);
    expect(calls).toHaveLength(1);
    expect(calls?.[0]).toMatchObject({
      executionId: 'sdk10-parity-success',
      invocationId: 'sdk10-parity-success:lookup:1',
      nodeId: 'lookup',
      attempt: 1,
      effectKey: 'sdk10-parity-success:lookup:1',
      secretHandles: [],
    });
    expect(hostCalls).toHaveLength(1);
    expect(hostCalls[0]).toMatchObject({
      executionId: hostSuccess.executionId,
      nodeId: 'lookup',
      attempt: 1,
      secretHandles: [],
    });
    expect(hostCalls[0]?.invocationId).not.toBe('');
    expect(hostCalls[0]?.nodeId).not.toBe('');
    expect(hostCalls[0]?.effectKey).not.toBe('');

    const kernelFailure = await runToCompletion(
      definition,
      { value: 'fail' },
      {
        executionId: 'sdk10-parity-failure',
        now: new Date('2026-12-05T00:00:00.000Z'),
      },
    );
    const hostFailure = await host.run(
      registration,
      { value: 'fail' },
      { executionId: 'sdk10-parity-failure' },
    );
    expect(kernelFailure).toMatchObject({
      type: 'failed',
      error: { code: 'APP.SDK10.UNAVAILABLE', retryable: false },
    });
    expect({
      status: hostFailure.status,
      code: hostFailure.error?.code,
    }).toEqual({
      status: 'failed',
      code: 'APP.SDK10.UNAVAILABLE',
    });
    expect(hostFailure.error).toMatchObject({
      scope: 'engine',
      category: 'unknown',
      retryable: false,
      terminal: false,
      pausable: false,
      node: 'lookup',
      details: { applicationCode: 'APP.SDK10.UNAVAILABLE' },
    });
  } finally {
    definition.dispose();
    await host.close();
  }
});

test('matches secret-handle authorization and resolution in Host and kernel adapters', async () => {
  const operator = defineHostOperator({
    kind: 'APP.TEST:SDK10_SECRET',
    version: '1.0.0',
    inputSchema: {
      type: 'object',
      required: ['handle'],
      properties: { handle: { type: 'string' } },
      additionalProperties: false,
    },
    outputSchema: {
      type: 'object',
      required: ['secret'],
      properties: { secret: { type: 'string' } },
      additionalProperties: false,
    },
    effect: 'at_least_once',
    summary: 'Exercise the shared secret-handle policy',
    example: { handle: 'vault/orders' },
    async run(input, context) {
      const operationInput = input as { handle: string };
      const secret = await context.resolveSecret(operationInput.handle);
      return { secret: new TextDecoder().decode(secret) };
    },
  });
  const hostResolutions: Array<{ executionId: string; invocationId: string }> =
    [];
  const kernelResolutions: Array<{
    executionId: string;
    invocationId: string;
  }> = [];
  const resolveHostSecret = async (
    handle: string,
    context: { executionId: string; invocationId: string },
  ) => {
    hostResolutions.push({
      executionId: context.executionId,
      invocationId: context.invocationId,
    });
    return handle === 'vault/orders'
      ? new TextEncoder().encode('resolved')
      : undefined;
  };
  const resolveKernelSecret = async (
    handle: string,
    context: { executionId: string; invocationId: string },
  ) => {
    kernelResolutions.push({
      executionId: context.executionId,
      invocationId: context.invocationId,
    });
    return handle === 'vault/orders'
      ? new TextEncoder().encode('resolved')
      : undefined;
  };
  const kernelDocument = {
    api_version: '1.0.0',
    workflow: {
      id: `sdk10-secret-${randomUUID()}`,
      entry: ['lookup'],
      response_node: 'lookup',
    },
    nodes: [
      {
        id: 'lookup',
        operation: 'APP.TEST:SDK10_SECRET',
        input: { handle: '@event.handle' },
      },
    ],
  };
  const definition = await compileDefinition(kernelDocument, {
    operators: [operator],
  });
  const hostRun = async (
    handle: string,
    secretHandles: readonly string[],
    resolver: typeof resolveHostSecret | null = resolveHostSecret,
  ) => {
    const runtime = createHostOperatorRuntime(
      [operator],
      resolver ?? undefined,
    );
    if (runtime === undefined)
      throw new Error('Host operator runtime was not created');
    return runtime.provider.invoke(
      {
        requestId: 'sdk10-secret-host',
        attempt: 1,
        deadlineAt: Date.now() + 5_000,
        signal: new AbortController().signal,
      },
      {
        kind: operator.kind,
        input: { handle },
        executionId: 'sdk10-secret-host',
        invocationId: 'sdk10-secret-host:lookup:1',
        nodeId: 'lookup',
        attempt: 1,
        effectKey: 'sdk10-secret-host:lookup:1',
        secretHandles,
      },
    );
  };
  const kernelRun = (
    handle: string,
    secretHandles: readonly string[],
    resolver: typeof resolveKernelSecret | null = resolveKernelSecret,
  ) =>
    runToCompletion(
      definition,
      { handle },
      {
        executionId: 'sdk10-secret-kernel',
        now: new Date('2026-12-05T00:00:00.000Z'),
        secretHandles: () => secretHandles,
        ...(resolver === null ? {} : { secretResolver: resolver }),
      },
    );

  try {
    const allowedHost = await hostRun('vault/orders', ['vault/orders']);
    const allowedKernel = await kernelRun('vault/orders', ['vault/orders']);
    expect(allowedHost).toEqual({
      ok: true,
      output: { secret: 'resolved' },
    });
    expect(allowedKernel).toEqual({
      type: 'completed',
      status: 'succeeded',
      output: { secret: 'resolved' },
    });
    expect(hostResolutions[0]).toEqual({
      executionId: 'sdk10-secret-host',
      invocationId: 'sdk10-secret-host:lookup:1',
    });
    expect(kernelResolutions[0]).toEqual({
      executionId: 'sdk10-secret-kernel',
      invocationId: 'sdk10-secret-kernel:lookup:1',
    });

    const deniedHost = await hostRun('vault/unlisted', ['vault/orders']);
    const deniedKernel = await kernelRun('vault/unlisted', ['vault/orders']);
    expect(deniedHost).toMatchObject({
      ok: false,
      error: {
        code: 'APP.HOST_OPERATOR.SECRET_UNAUTHORIZED',
        retryable: false,
      },
    });
    expect(deniedKernel).toEqual({
      type: 'failed',
      error: {
        code: 'APP.HOST_OPERATOR.SECRET_UNAUTHORIZED',
        message: 'the node does not declare the secret vault/unlisted',
        retryable: false,
      },
    });

    const unavailableHost = await hostRun(
      'vault/orders',
      ['vault/orders'],
      null,
    );
    const unavailableKernel = await kernelRun(
      'vault/orders',
      ['vault/orders'],
      null,
    );
    expect(unavailableHost).toMatchObject({
      ok: false,
      error: { code: 'APP.HOST_OPERATOR.SECRET_UNAVAILABLE', retryable: false },
    });
    expect(unavailableKernel).toEqual({
      type: 'failed',
      error: {
        message: 'the run has no secret resolver',
        code: 'APP.HOST_OPERATOR.SECRET_UNAVAILABLE',
        retryable: false,
      },
    });
  } finally {
    definition.dispose();
  }
});

test('enforces the same input and output byte limits in Host and kernel adapters', async () => {
  let handlerCalls = 0;
  const operator = defineHostOperator({
    kind: 'APP.TEST:SDK10_LIMITS',
    version: '1.0.0',
    inputSchema: {
      type: 'object',
      required: ['value'],
      properties: { value: { type: 'string' } },
      additionalProperties: false,
    },
    outputSchema: { type: 'object' },
    effect: 'at_least_once',
    maxInputBytes: 16,
    maxOutputBytes: 4,
    summary: 'Exercise equivalent operator byte limits',
    example: { value: 'ok' },
    async run(input) {
      handlerCalls += 1;
      return input as { value: string };
    },
  });
  const hostRuntime = createHostOperatorRuntime([operator]);
  if (hostRuntime === undefined)
    throw new Error('Host operator runtime was not created');
  const definition = await compileDefinition(
    {
      api_version: '1.0.0',
      workflow: {
        id: `sdk10-limits-${randomUUID()}`,
        entry: ['lookup'],
        response_node: 'lookup',
      },
      nodes: [
        {
          id: 'lookup',
          operation: 'APP.TEST:SDK10_LIMITS',
          input: { value: '@event.value' },
        },
      ],
    },
    { operators: [operator] },
  );
  const hostRun = (value: string) =>
    hostRuntime.provider.invoke(
      {
        requestId: 'sdk10-limits-host',
        attempt: 1,
        deadlineAt: Date.now() + 5_000,
        signal: new AbortController().signal,
      },
      {
        kind: operator.kind,
        input: { value },
        executionId: 'sdk10-limits-host',
        invocationId: 'sdk10-limits-host:lookup:1',
        nodeId: 'lookup',
        attempt: 1,
        effectKey: 'sdk10-limits-host:lookup:1',
        secretHandles: [],
      },
    );
  const kernelRun = (executionId: string, value: string) =>
    runToCompletion(
      definition,
      { value },
      {
        executionId,
        now: new Date('2026-12-05T00:00:00.000Z'),
      },
    );

  try {
    const oversizedInputHost = await hostRun('x'.repeat(128));
    const oversizedInputKernel = await kernelRun(
      'sdk10-limits-kernel-input',
      'x'.repeat(128),
    );
    expect(oversizedInputHost).toMatchObject({
      ok: false,
      error: { code: 'APP.HOST_OPERATOR.INPUT_TOO_LARGE', retryable: false },
    });
    expect(oversizedInputKernel).toEqual({
      type: 'failed',
      error: {
        code: 'APP.HOST_OPERATOR.INPUT_TOO_LARGE',
        message: 'APP.TEST:SDK10_LIMITS input exceeds 16 bytes',
        retryable: false,
      },
    });

    const oversizedOutputHost = await hostRun('x');
    const oversizedOutputKernel = await kernelRun(
      'sdk10-limits-kernel-output',
      'x',
    );
    expect(oversizedOutputHost).toMatchObject({
      ok: false,
      error: { code: 'APP.HOST_OPERATOR.OUTPUT_TOO_LARGE', retryable: false },
    });
    expect(oversizedOutputKernel).toEqual({
      type: 'failed',
      error: {
        message: 'APP.TEST:SDK10_LIMITS output exceeds 4 bytes',
        code: 'APP.HOST_OPERATOR.OUTPUT_TOO_LARGE',
        retryable: false,
      },
    });
    expect(handlerCalls).toBe(2);
  } finally {
    definition.dispose();
  }
});

test('cancels Host and kernel operators without accepting late results', async () => {
  let markHostStarted = () => {};
  let markKernelStarted = () => {};
  let releaseHost: (() => void) | undefined;
  let releaseKernel: (() => void) | undefined;
  let hostSignal: AbortSignal | undefined;
  let kernelSignal: AbortSignal | undefined;
  const hostStarted = new Promise<void>((resolve) => {
    markHostStarted = resolve;
  });
  const kernelStarted = new Promise<void>((resolve) => {
    markKernelStarted = resolve;
  });
  const operator = defineHostOperator({
    kind: 'APP.TEST:SDK10_CANCEL',
    version: '1.0.0',
    inputSchema: {
      type: 'object',
      required: ['source'],
      properties: { source: { type: 'string' } },
      additionalProperties: false,
    },
    outputSchema: { type: 'object' },
    effect: 'at_least_once',
    summary: 'Exercise operator cancellation and late-result handling',
    example: { source: 'host' },
    run(input, context) {
      const source = (input as { source: string }).source;
      if (source === 'host') {
        hostSignal = context.signal;
        markHostStarted();
        return new Promise<{ value: string }>((resolve) => {
          releaseHost = () => resolve({ value: 'late-host-result' });
        });
      }
      kernelSignal = context.signal;
      markKernelStarted();
      return new Promise<{ value: string }>((resolve) => {
        releaseKernel = () => resolve({ value: 'late-kernel-result' });
      });
    },
  });
  const hostRuntime = createHostOperatorRuntime([operator]);
  if (hostRuntime === undefined)
    throw new Error('Host operator runtime was not created');
  const definition = await compileDefinition(
    {
      api_version: '1.0.0',
      workflow: {
        id: `sdk10-cancel-${randomUUID()}`,
        entry: ['lookup'],
        response_node: 'lookup',
      },
      nodes: [
        {
          id: 'lookup',
          operation: 'APP.TEST:SDK10_CANCEL',
          input: { source: '@event.source' },
        },
      ],
    },
    { operators: [operator] },
  );
  const hostController = new AbortController();
  const kernelController = new AbortController();

  try {
    const hostPending = hostRuntime.provider.invoke(
      {
        requestId: 'sdk10-cancel-host',
        attempt: 1,
        deadlineAt: Date.now() + 5_000,
        signal: hostController.signal,
      },
      {
        kind: operator.kind,
        input: { source: 'host' },
        executionId: 'sdk10-cancel-host',
        invocationId: 'sdk10-cancel-host:lookup:1',
        nodeId: 'lookup',
        attempt: 1,
        effectKey: 'sdk10-cancel-host:lookup:1',
        secretHandles: [],
      },
    );
    await hostStarted;
    hostController.abort();
    releaseHost?.();
    const hostResult = await hostPending;

    const kernelPending = runToCompletion(
      definition,
      { source: 'kernel' },
      {
        executionId: 'sdk10-cancel-kernel',
        now: new Date('2026-12-05T00:00:00.000Z'),
        signal: kernelController.signal,
      },
    );
    await kernelStarted;
    kernelController.abort();
    releaseKernel?.();
    const kernelResult = await kernelPending;

    expect(hostResult).toMatchObject({
      ok: false,
      error: { code: 'APP.HOST_OPERATOR.CANCELLED', retryable: false },
    });
    expect(kernelResult).toEqual({ type: 'cancelled' });
    expect(hostSignal?.aborted).toBe(true);
    expect(kernelSignal?.aborted).toBe(true);
  } finally {
    definition.dispose();
  }
});

test('maps timeouts alike and ignores late Host and kernel operator results', async () => {
  let hostSignal: AbortSignal | undefined;
  let kernelSignal: AbortSignal | undefined;
  let lateResults = 0;
  const operator = defineHostOperator({
    kind: 'APP.TEST:SDK10_TIMEOUT',
    version: '1.0.0',
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
    effect: 'at_least_once',
    timeoutMs: 20,
    summary: 'Exercise equivalent operator timeout behavior',
    example: {},
    run(_input, context) {
      if (context.executionId === 'sdk10-timeout-host')
        hostSignal = context.signal;
      else kernelSignal = context.signal;
      return new Promise<{ value: string }>((resolve) => {
        setTimeout(() => {
          lateResults += 1;
          resolve({ value: 'late' });
        }, 60);
      });
    },
  });
  const hostRuntime = createHostOperatorRuntime([operator]);
  if (hostRuntime === undefined)
    throw new Error('Host operator runtime was not created');
  const definition = await compileDefinition(
    {
      api_version: '1.0.0',
      workflow: {
        id: `sdk10-timeout-${randomUUID()}`,
        entry: ['lookup'],
        response_node: 'lookup',
      },
      nodes: [
        {
          id: 'lookup',
          operation: 'APP.TEST:SDK10_TIMEOUT',
          input: {},
        },
      ],
    },
    { operators: [operator] },
  );

  try {
    const [hostResult, kernelResult] = await Promise.all([
      hostRuntime.provider.invoke(
        {
          requestId: 'sdk10-timeout-host',
          attempt: 1,
          deadlineAt: Date.now() + 5_000,
          signal: new AbortController().signal,
        },
        {
          kind: operator.kind,
          input: {},
          executionId: 'sdk10-timeout-host',
          invocationId: 'sdk10-timeout-host:lookup:1',
          nodeId: 'lookup',
          attempt: 1,
          effectKey: 'sdk10-timeout-host:lookup:1',
          secretHandles: [],
        },
      ),
      runToCompletion(
        definition,
        {},
        {
          executionId: 'sdk10-timeout-kernel',
          now: new Date('2026-12-05T00:00:00.000Z'),
        },
      ),
    ]);
    expect(hostResult).toMatchObject({
      ok: false,
      error: {
        code: 'APP.HOST_OPERATOR.TIMEOUT',
        message: 'APP.TEST:SDK10_TIMEOUT did not finish in 20 ms',
        retryable: true,
      },
    });
    expect(kernelResult).toEqual({
      type: 'failed',
      error: {
        message: 'APP.TEST:SDK10_TIMEOUT did not finish in 20 ms',
        code: 'APP.HOST_OPERATOR.TIMEOUT',
        retryable: true,
      },
    });
    expect(hostSignal?.aborted).toBe(true);
    expect(kernelSignal?.aborted).toBe(true);

    await new Promise<void>((resolve) => setTimeout(resolve, 60));
    expect(lateResults).toBe(2);
  } finally {
    definition.dispose();
  }
});

test('enforces the same per-operator concurrency limit in Host and kernel', async () => {
  let markHostStarted = () => {};
  let markKernelStarted = () => {};
  let releaseHost: (() => void) | undefined;
  let releaseKernel: (() => void) | undefined;
  let hostHandlerCalls = 0;
  let kernelHandlerCalls = 0;
  const hostStarted = new Promise<void>((resolve) => {
    markHostStarted = resolve;
  });
  const kernelStarted = new Promise<void>((resolve) => {
    markKernelStarted = resolve;
  });
  const operator = defineHostOperator({
    kind: 'APP.TEST:SDK10_BUSY',
    version: '1.0.0',
    inputSchema: {
      type: 'object',
      required: ['source'],
      properties: { source: { type: 'string' } },
      additionalProperties: false,
    },
    outputSchema: { type: 'object' },
    effect: 'at_least_once',
    concurrency: 1,
    summary: 'Exercise the per-operator concurrency limit',
    example: { source: 'first' },
    run(input, context) {
      const source = (input as { source: string }).source;
      if (context.executionId === 'sdk10-busy-host') {
        hostHandlerCalls += 1;
        markHostStarted();
        return new Promise<{ value: string }>((resolve) => {
          releaseHost = () => resolve({ value: source });
        });
      }
      kernelHandlerCalls += 1;
      markKernelStarted();
      return new Promise<{ value: string }>((resolve) => {
        releaseKernel = () => resolve({ value: source });
      });
    },
  });
  const hostRuntime = createHostOperatorRuntime([operator]);
  if (hostRuntime === undefined)
    throw new Error('Host operator runtime was not created');
  const definition = await compileDefinition(
    {
      api_version: '1.0.0',
      workflow: {
        id: `sdk10-busy-${randomUUID()}`,
        entry: ['first', 'second'],
        response_node: 'first',
      },
      nodes: [
        {
          id: 'first',
          operation: 'APP.TEST:SDK10_BUSY',
          input: { source: 'first' },
        },
        {
          id: 'second',
          operation: 'APP.TEST:SDK10_BUSY',
          input: { source: 'second' },
        },
      ],
    },
    { operators: [operator] },
  );

  try {
    const hostFirst = hostRuntime.provider.invoke(
      {
        requestId: 'sdk10-busy-host',
        attempt: 1,
        deadlineAt: Date.now() + 5_000,
        signal: new AbortController().signal,
      },
      {
        kind: operator.kind,
        input: { source: 'first' },
        executionId: 'sdk10-busy-host',
        invocationId: 'sdk10-busy-host:first:1',
        nodeId: 'first',
        attempt: 1,
        effectKey: 'sdk10-busy-host:first:1',
        secretHandles: [],
      },
    );
    await hostStarted;
    const hostBusy = await hostRuntime.provider.invoke(
      {
        requestId: 'sdk10-busy-host',
        attempt: 1,
        deadlineAt: Date.now() + 5_000,
        signal: new AbortController().signal,
      },
      {
        kind: operator.kind,
        input: { source: 'second' },
        executionId: 'sdk10-busy-host',
        invocationId: 'sdk10-busy-host:second:1',
        nodeId: 'second',
        attempt: 1,
        effectKey: 'sdk10-busy-host:second:1',
        secretHandles: [],
      },
    );
    releaseHost?.();
    const hostFirstResult = await hostFirst;

    const kernelPending = runToCompletion(
      definition,
      {},
      {
        executionId: 'sdk10-busy-kernel',
        now: new Date('2026-12-05T00:00:00.000Z'),
        maxConcurrency: 2,
      },
    );
    await kernelStarted;
    releaseKernel?.();
    const kernelResult = await kernelPending;

    expect(hostBusy).toMatchObject({
      ok: false,
      error: { code: 'APP.HOST_OPERATOR.BUSY', retryable: true },
    });
    expect(hostFirstResult).toEqual({
      ok: true,
      output: { value: 'first' },
    });
    expect(kernelResult).toMatchObject({
      type: 'failed',
      error: { code: 'APP.HOST_OPERATOR.BUSY', retryable: true },
    });
    expect(hostHandlerCalls).toBe(1);
    expect(kernelHandlerCalls).toBe(1);
  } finally {
    definition.dispose();
  }
});
