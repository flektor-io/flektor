import { expect, test } from 'bun:test';
import { HostOperatorError, defineHostOperator } from '@flektor-io/core';
import {
  KernelDefinition,
  KernelError,
  resolveTemplate,
  runToCompletion,
} from '../index.js';
import {
  setKernelBindingsLoaderForTests,
  type WasmKernelBindings,
  type WasmKernelDefinitionBinding,
  type WasmKernelRunBinding,
} from '../bindings.js';

let starts = 0;
let receivedDescriptor: Record<string, unknown> | undefined;
let receivedFunctions: Record<
  string,
  {
    version: string;
    args: number;
    fn: (...args: unknown[]) => unknown;
  }
> = {};

test('runs the same defined host operator with bounded context and typed output', async () => {
  installBindings(['APP.TEST:RUN']);
  const operator = defineHostOperator({
    kind: 'APP.TEST:RUN',
    version: '1.2.3',
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
    effect: 'idempotent_by_key',
    summary: 'Run the test operation',
    example: { value: 'sample' },
    async run(input, context) {
      const operationInput = input as { value: string };
      expect(context.executionId).toBe('kernel-test-run');
      expect(context.nodeId).toBe('node');
      expect(context.attempt).toBe(1);
      expect(context.invocationId).toBe('kernel-test-run:node:1');
      expect(context.effectKey).toBe(context.invocationId);
      return { value: operationInput.value };
    },
  });
  const definition = await KernelDefinition.compile(
    {},
    { operators: [operator] },
  );

  const result = await runToCompletion(
    definition,
    { value: 'ok' },
    {
      executionId: 'kernel-test-run',
      now: new Date('2026-12-05T00:00:00.000Z'),
    },
  );

  expect(receivedDescriptor).toMatchObject({
    kind: 'APP.TEST:RUN',
    schemaVersion: 1_002_003,
    configSchema: { type: 'object' },
    outputSchema: { type: 'object' },
    effect: { class: 'idempotent_by_key' },
    graphRules: {
      role: 'task',
      inputs: { min: 1, max: 50 },
      outputs: { succeeded: { max: 50 }, failed: { max: 50 } },
      allowedSources: ['*'],
      allowedTargets: ['*'],
      allowedEdgeKinds: ['trigger'],
      canBeStart: false,
      canBeTerminal: false,
    },
  });
  expect(result).toEqual({
    type: 'completed',
    status: 'succeeded',
    output: { value: 'ok' },
  });
  definition.dispose();
});

test('preserves a typed HostOperatorError from the shared operator contract', async () => {
  installBindings(['APP.TEST:RUN']);
  const operator = defineHostOperator({
    kind: 'APP.TEST:RUN',
    version: '1.0.0',
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
    effect: 'at_least_once',
    summary: 'Run the test operation',
    example: {},
    async run() {
      throw new HostOperatorError(
        'APP.TEST.UNAVAILABLE',
        'the test service is down',
        { retryable: true },
      );
    },
  });
  const definition = await KernelDefinition.compile(
    {},
    { operators: [operator] },
  );

  const result = await runToCompletion(
    definition,
    {},
    {
      executionId: 'kernel-error-run',
      now: new Date('2026-12-05T00:00:00.000Z'),
    },
  );

  expect(result).toEqual({
    type: 'failed',
    error: {
      code: 'APP.TEST.UNAVAILABLE',
      message: 'the test service is down',
      retryable: true,
    },
  });
  definition.dispose();
});

test('checks all operation registrations before starting the Wasm run', async () => {
  installBindings(['APP.MISSING:RUN']);
  const definition = await KernelDefinition.compile({}, { operators: [] });

  await expect(
    runToCompletion(
      definition,
      {},
      {
        executionId: 'kernel-missing-run',
        now: new Date('2026-12-05T00:00:00.000Z'),
      },
    ),
  ).rejects.toMatchObject({ code: 'FLEKTOR.KERNEL.HANDLER_MISSING' });
  expect(starts).toBe(0);
  definition.dispose();
});

test('maps the shared operator timeout and aborts its handler signal', async () => {
  installBindings(['APP.TEST:RUN']);
  let handlerSignal: AbortSignal | undefined;
  const operator = defineHostOperator({
    kind: 'APP.TEST:RUN',
    version: '1.0.0',
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
    effect: 'idempotent',
    timeoutMs: 10,
    summary: 'Run the test operation',
    example: {},
    async run(_input, context) {
      handlerSignal = context.signal;
      await new Promise((resolve) => setTimeout(resolve, 50));
      return {};
    },
  });
  const definition = await KernelDefinition.compile(
    {},
    { operators: [operator] },
  );

  const result = await runToCompletion(
    definition,
    {},
    {
      executionId: 'kernel-timeout-run',
      now: new Date('2026-12-05T00:00:00.000Z'),
    },
  );

  expect(result).toEqual({
    type: 'failed',
    error: {
      code: 'APP.HOST_OPERATOR.TIMEOUT',
      message: 'APP.TEST:RUN did not finish in 10 ms',
      retryable: true,
    },
  });
  expect(handlerSignal?.aborted).toBe(true);
  definition.dispose();
});

test('rejects use after definition disposal', async () => {
  installBindings([]);
  const definition = await KernelDefinition.compile({});
  definition.dispose();

  expect(() => definition.start({}, { executionId: 'disposed-run' })).toThrow(
    KernelError,
  );
});

test('passes synchronous application functions through the Wasm definition binding', async () => {
  installBindings([]);
  const definition = await KernelDefinition.compile(
    {},
    {
      operators: [],
      functions: {
        'app.double': {
          version: '1',
          args: 1,
          fn: (value) => Number(value) * 2,
        },
      },
    },
  );

  expect(receivedFunctions['app.double']?.version).toBe('1');
  expect(receivedFunctions['app.double']?.args).toBe(1);
  expect(receivedFunctions['app.double']?.fn(21)).toBe(42);
  definition.dispose();
});

test('passes standalone expression functions through the Wasm binding', async () => {
  installBindings([]);
  await resolveTemplate(
    { $call: { fn: 'app.double', args: [21] } },
    {
      functions: {
        'app.double': {
          version: '1',
          args: 1,
          fn: (value) => Number(value) * 2,
        },
      },
    },
  );

  expect(receivedFunctions['app.double']?.fn(22)).toBe(44);
});

test('passes promise results to Wasm for synchronous-function rejection', async () => {
  installBindings([]);
  const definition = await KernelDefinition.compile(
    {},
    {
      operators: [],
      functions: {
        'app.async': {
          version: '1',
          args: 0,
          fn: () => Promise.resolve(1),
        },
      },
    },
  );

  expect(receivedFunctions['app.async']?.fn()).toBeInstanceOf(Promise);
  definition.dispose();
});

test('preserves stable synchronous application function error codes', async () => {
  installBindings([]);
  const definition = await KernelDefinition.compile(
    {},
    {
      operators: [],
      functions: {
        'app.fail': {
          version: '1',
          args: 0,
          fn: () => {
            throw Object.assign(new Error('redacted'), {
              code: 'APP.TEST.FAILED',
            });
          },
        },
      },
    },
  );

  try {
    receivedFunctions['app.fail']?.fn();
    throw new Error('expected the callback to fail');
  } catch (error) {
    expect(error).toMatchObject({ code: 'APP.TEST.FAILED' });
  }
  definition.dispose();
});

function installBindings(requiredOperations: string[]): void {
  starts = 0;
  receivedDescriptor = undefined;
  receivedFunctions = {};
  setKernelBindingsLoaderForTests(
    async () =>
      ({
        default: async () => undefined,
        WasmKernelDefinition: class implements WasmKernelDefinitionBinding {
          constructor(
            _document: string,
            operations: string,
            functions: typeof receivedFunctions,
          ) {
            receivedDescriptor = JSON.parse(operations)[0];
            receivedFunctions = functions;
          }

          dispose(): void {}

          required_operations(): string {
            return JSON.stringify(requiredOperations);
          }

          start(): WasmKernelRunBinding {
            starts += 1;
            return new FakeRun();
          }
        },
        WasmStandaloneExpression: class {
          dispose(): void {}
          evaluate(
            _environment: string,
            functions: typeof receivedFunctions,
          ): string {
            receivedFunctions = functions;
            return 'null';
          }
        },
        resolve_template(
          _template: string,
          _environment: string,
          functions: typeof receivedFunctions,
        ): string {
          receivedFunctions = functions;
          return 'null';
        },
      }) satisfies WasmKernelBindings,
  );
}

class FakeRun implements WasmKernelRunBinding {
  private result: Record<string, unknown> | undefined;

  advance_time(): string {
    return JSON.stringify({ ok: true, value: { advanced: true } });
  }

  cancel(): string {
    return JSON.stringify({ ok: true, value: { cancelled: true } });
  }

  complete(_callId: string, result: string): string {
    this.result = JSON.parse(result);
    return JSON.stringify({ ok: true, value: { completed: true } });
  }

  dispose(): void {}

  inspect(): string {
    return JSON.stringify({
      ok: true,
      value: { executionId: 'kernel-test-run' },
    });
  }

  next_step(): string {
    if (this.result?.status === 'failure')
      return JSON.stringify({
        ok: true,
        value: {
          type: 'failed',
          error: {
            code: this.result.code,
            message: this.result.message,
            retryable: this.result.retryable,
          },
        },
      });
    if (this.result?.status === 'success')
      return JSON.stringify({
        ok: true,
        value: {
          type: 'completed',
          status: 'succeeded',
          output: this.result.value,
        },
      });
    return JSON.stringify({
      ok: true,
      value: {
        type: 'pending',
        calls: [
          {
            callId: 'kernel-test-run:node:1',
            executionId: 'kernel-test-run',
            nodeId: 'node',
            operation: 'APP.TEST:RUN',
            input: { value: 'ok' },
            attempt: 1,
          },
        ],
      },
    });
  }
}
