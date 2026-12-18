import { expect, test } from 'bun:test';
import {
  defineHostOperator,
  isHostOperatorError,
  validateHostOperators,
} from '../host-operators.js';
import { createHostOperatorRuntime, startPortBridge } from '../host.js';

const token = 'host-operator-test-token-'.padEnd(64, 'x');

test('recognizes the shared host operator error across bundled package copies', () => {
  const error = new Error('host operator failed');
  Object.defineProperties(error, {
    code: { value: 'APP.TEST:FAILED' },
    retryable: { value: true },
    [Symbol.for('flektor.hostOperatorError')]: { value: true },
  });

  expect(isHostOperatorError(error)).toBe(true);
});

test('validates reserved namespaces, duplicate kinds, bounds, and descriptors', async () => {
  expect(() =>
    defineHostOperator({ ...definition(), kind: 'CORE.HTTP:REQUEST' }),
  ).toThrow();
  expect(() =>
    defineHostOperator({ ...definition(), kind: 'APP..HTTP:REQUEST' }),
  ).toThrow();
  expect(() =>
    defineHostOperator({ ...definition(), timeoutMs: 30_001 }),
  ).toThrow();
  expect(() =>
    defineHostOperator({ ...definition(), version: '01.0.0' }),
  ).toThrow();
  expect(() =>
    defineHostOperator({ ...definition(), version: '1000.0.0' }),
  ).toThrow();
  expect(
    defineHostOperator({ ...definition(), version: '0.1.0' }).version,
  ).toBe('0.1.0');
  expect(() =>
    defineHostOperator({ ...definition(), version: '0.0.0' }),
  ).toThrow();
  expect(() =>
    defineHostOperator({
      ...definition(),
      sensitiveInputPaths: ['headers.token'],
    }),
  ).toThrow();
  expect(() => validateHostOperators([definition(), definition()])).toThrow(
    'registered more than once',
  );
  await expect(
    startPortBridge(
      new Map([['hostOperator', {}]]),
      token,
      undefined,
      [],
      [definition()],
    ),
  ).rejects.toThrow('reserved');
});

test('routes invocation context, resolves only listed handles, and reports descriptor metrics', async () => {
  let observedSignal: AbortSignal | undefined;
  const operator = definition({
    run: async (_input, context) => {
      observedSignal = context.signal;
      const secret = await context.resolveSecret('vault/orders');
      return { secret: [...(secret ?? [])].join(',') };
    },
    sensitiveInputPaths: ['/headers/0/private'],
  });
  const runtime = createHostOperatorRuntime([operator], async (handle) =>
    handle === 'vault/orders' ? new Uint8Array([1, 2, 3]) : undefined,
  );
  if (runtime === undefined) throw new Error('host operator runtime missing');

  const response = await runtime.provider.invoke(
    context(),
    invocation({ secretHandles: ['vault/orders'] }),
  );

  expect(response).toEqual({ ok: true, output: { secret: '1,2,3' } });
  expect(observedSignal?.aborted).toBe(false);
  expect(runtime.metrics()).toMatchObject([
    {
      kind: 'APP.TEST:RUN',
      version: '1.0.0',
      effect: 'idempotent',
      timeoutMs: 5_000,
      concurrency: 16,
      invocations: 1,
      failures: 0,
    },
  ]);
  expect(runtime.metrics()[0]?.totalMs).toBeGreaterThanOrEqual(0);
});

test('turns thrown values and unlisted secret handles into stable errors without messages', async () => {
  const operator = definition({
    run: async (_input, operationContext) => {
      if (operationContext.attempt === 1)
        throw new Error('private request payload');
      await operationContext.resolveSecret('not-listed');
      return { ok: true };
    },
  });
  const runtime = createHostOperatorRuntime([operator]);
  if (runtime === undefined) throw new Error('host operator runtime missing');

  const thrown = await runtime.provider.invoke(
    context(),
    invocation({ attempt: 1 }),
  );
  const unauthorized = await runtime.provider.invoke(
    context(),
    invocation({ attempt: 2 }),
  );

  expect(thrown).toEqual({
    ok: false,
    error: { code: 'APP.HOST_OPERATOR.THROWN', retryable: false },
  });
  expect(JSON.stringify(thrown)).not.toContain('private request payload');
  expect(unauthorized).toEqual({
    ok: false,
    error: { code: 'APP.HOST_OPERATOR.SECRET_UNAUTHORIZED', retryable: false },
  });
  expect(runtime.metrics()[0]?.failures).toBe(2);
});

test('aborts the handler at its configured timeout', async () => {
  let aborted = false;
  const operator = definition({
    timeoutMs: 10,
    run: async (_input, operationContext) => {
      operationContext.signal.addEventListener('abort', () => {
        aborted = true;
      });
      return new Promise((resolve) => {
        operationContext.signal.addEventListener(
          'abort',
          () => resolve({ ok: true }),
          {
            once: true,
          },
        );
      });
    },
  });
  const runtime = createHostOperatorRuntime([operator]);
  if (runtime === undefined) throw new Error('host operator runtime missing');

  const response = await runtime.provider.invoke(context(), invocation());

  expect(response).toEqual({
    ok: false,
    error: { code: 'APP.HOST_OPERATOR.TIMEOUT', retryable: true },
  });
  expect(aborted).toBe(true);
});

test('enforces per-operator concurrency and propagates cancellation', async () => {
  let markStarted: (() => void) | undefined;
  let observedSignal: AbortSignal | undefined;
  const started = new Promise<void>((resolve) => {
    markStarted = resolve;
  });
  const controller = new AbortController();
  const runtime = createHostOperatorRuntime([
    definition({
      concurrency: 1,
      run: async (_input, operationContext) => {
        observedSignal = operationContext.signal;
        markStarted?.();
        return new Promise((resolve) => {
          operationContext.signal.addEventListener(
            'abort',
            () => resolve({ ok: true }),
            { once: true },
          );
        });
      },
    }),
  ]);
  if (runtime === undefined) throw new Error('host operator runtime missing');

  const first = runtime.provider.invoke(
    context(controller.signal),
    invocation(),
  );
  await started;
  const busy = await runtime.provider.invoke(context(), invocation());
  controller.abort();

  expect(busy).toEqual({
    ok: false,
    error: { code: 'APP.HOST_OPERATOR.BUSY', retryable: true },
  });
  expect(await first).toEqual({
    ok: false,
    error: { code: 'APP.HOST_OPERATOR.CANCELLED', retryable: false },
  });
  expect(observedSignal?.aborted).toBe(true);
});

function definition(
  overrides: Partial<Parameters<typeof defineHostOperator>[0]> = {},
) {
  return defineHostOperator({
    kind: 'APP.TEST:RUN',
    version: '1.0.0',
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
    effect: 'idempotent',
    summary: 'Run a host operator',
    example: { value: 1 },
    run: async () => ({ ok: true }),
    ...overrides,
  });
}

function context(signal = new AbortController().signal) {
  return {
    requestId: 'host-operator-request',
    attempt: 1,
    deadlineAt: Date.now() + 2_000,
    signal,
  };
}

function invocation(
  overrides: {
    readonly attempt?: number;
    readonly secretHandles?: readonly string[];
  } = {},
) {
  return {
    kind: 'APP.TEST:RUN',
    input: { value: 1 },
    executionId: 'execution',
    invocationId: 'invocation',
    nodeId: 'node',
    attempt: overrides.attempt ?? 1,
    effectKey: 'effect-key',
    secretHandles: overrides.secretHandles ?? [],
  };
}
