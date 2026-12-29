import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { HostOperatorError } from '../packages/core/src/host-operator-errors.js';
import { defineHostOperator } from '../packages/core/src/host-operators.js';
import type { DefinedHostOperator } from '../packages/core/src/host-operators.js';

type JsonValue =
  null | boolean | number | string | JsonValue[] | { [key: string]: JsonValue };

type CompletionResult =
  | { status: 'success'; value: JsonValue }
  | { status: 'failure'; code: string; retryable: boolean };

type ConformanceCase = {
  id: string;
  document: unknown;
  input: Record<string, JsonValue>;
  operationCatalog?: string[];
  waves: Array<{
    calls: Array<{
      nodeId: string;
      operation: string;
      input: Record<string, JsonValue>;
      attempt: number;
    }>;
    completions: Array<{
      nodeId: string;
      result: CompletionResult;
      at: string;
    }>;
  }>;
  expected: {
    status: string;
    output: JsonValue;
    nodeStatuses: Record<string, string>;
    calls: Array<{
      nodeId: string;
      operation: string;
      input: Record<string, JsonValue>;
      attempt: number;
    }>;
    functionCalls?: Record<string, number>;
  };
};

type ConformanceFixture = {
  initialTime: string;
  sharedCases: ConformanceCase[];
  kernelOnlyCases: Array<{
    id: string;
    action: string;
    document: unknown;
    input?: JsonValue;
    expectedError: string;
  }>;
};

type KernelStep =
  | {
      type: 'pending';
      calls: KernelPendingCall[];
    }
  | { type: 'completed'; status: string; output: JsonValue }
  | { type: 'failed'; error: { code: string; retryable: boolean } }
  | { type: 'cancelled' };

type KernelPendingCall = {
  callId: string;
  executionId: string;
  nodeId: string;
  operation: string;
  input: Record<string, JsonValue>;
  attempt: number;
};

type KernelRun = {
  next(): KernelStep;
  complete(callId: string, result: CompletionResult, observedAt: Date): void;
  inspect(): {
    nodes: Record<string, JsonValue>;
    functionCalls: Record<string, number>;
  };
  dispose(): void;
};

type KernelDefinition = {
  start(
    input: JsonValue,
    options: { executionId: string; now: Date },
  ): KernelRun;
  dispose(): void;
};

type KernelPackage = {
  compileDefinition(
    document: unknown,
    options?: {
      operators: readonly DefinedHostOperator[];
      functions?: Readonly<
        Record<
          string,
          {
            version: string;
            args: number;
            fn: (...args: JsonValue[]) => JsonValue;
          }
        >
      >;
    },
  ): Promise<KernelDefinition>;
  runToCompletion(
    definition: KernelDefinition,
    input: JsonValue,
    options: { executionId: string; now: Date },
  ): Promise<KernelStep>;
};

const scriptDirectory = import.meta.dirname;
const repositoryRoot = resolve(scriptDirectory, '../../..');
const packageRoot = resolve(scriptDirectory, '../packages/kernel/dist');
const wasmDirectory = resolve(packageRoot, 'wasm');
const wasmFile = 'flektor_kernel_wasm_bg.wasm';
const moduleFile = 'flektor_kernel_wasm.js';
const fixturePath = resolve(
  repositoryRoot,
  'contracts/1.0.0/fixtures/kernel/kernel-v1.json',
);
const wasmBytes = await readFile(resolve(wasmDirectory, wasmFile));
const checksum = JSON.parse(
  await readFile(resolve(wasmDirectory, 'checksum.json'), 'utf8'),
) as { file?: string; sha256?: string };
const digest = createHash('sha256').update(wasmBytes).digest('hex');
assert.equal(checksum.file, wasmFile);
assert.equal(checksum.sha256, `sha256:${digest}`);

const bindings = (await import(
  pathToFileURL(resolve(wasmDirectory, moduleFile)).href
)) as Record<string, unknown> & {
  default(moduleOrPath?: unknown): Promise<unknown>;
};
await bindings.default(wasmBytes);
for (const exportName of [
  'WasmKernelDefinition',
  'WasmKernelRun',
  'WasmStandaloneExpression',
  'resolve_template',
])
  assert.ok(exportName in bindings, `missing Wasm export ${exportName}`);

const kernel = (await import(
  pathToFileURL(resolve(packageRoot, 'index.js')).href
)) as KernelPackage;
const fixture = JSON.parse(
  await readFile(fixturePath, 'utf8'),
) as ConformanceFixture;
assert.equal(fixture.sharedCases.length, 73);
for (const testCase of fixture.sharedCases)
  await runCase(kernel, fixture, testCase);
for (const testCase of fixture.kernelOnlyCases) {
  if (testCase.action === 'compile') {
    assert.equal(
      await errorCodeFrom(() => kernel.compileDefinition(testCase.document)),
      testCase.expectedError,
      `${testCase.id}: Wasm compile rejection`,
    );
  } else if (testCase.action === 'invalid-input') {
    const definition = await kernel.compileDefinition(testCase.document);
    try {
      assert.equal(
        await errorCodeFrom(() =>
          definition.start(testCase.input ?? {}, {
            executionId: `kernel-wasm-${testCase.id}`,
            now: new Date(fixture.initialTime),
          }),
        ),
        testCase.expectedError,
        `${testCase.id}: Wasm schema rejection`,
      );
    } finally {
      definition.dispose();
    }
  }
}

const externalCase = fixture.sharedCases.find(
  (testCase) => testCase.id === 'operation-01',
);
assert.ok(externalCase, 'missing external-handler convenience-runner case');
const convenienceDefinition = await kernel.compileDefinition(
  externalCase.document,
  { operators: operatorsForCase(externalCase) },
);
try {
  const result = await kernel.runToCompletion(
    convenienceDefinition,
    externalCase.input,
    {
      executionId: `kernel-wasm-runner-${externalCase.id}`,
      now: new Date(fixture.initialTime),
    },
  );
  assert.equal(result.type, 'completed');
  if (result.type !== 'completed')
    throw new Error('Wasm convenience runner did not complete the workflow');
  assert.equal(result.status, externalCase.expected.status);
  assert.deepEqual(result.output, externalCase.expected.output);
} finally {
  convenienceDefinition.dispose();
}

process.stdout.write(
  `Packaged kernel Wasm passed ${fixture.sharedCases.length} shared cases, 2 schema/profile gates, and an external-handler run\n`,
);

async function runCase(
  kernelPackage: KernelPackage,
  corpus: ConformanceFixture,
  testCase: ConformanceCase,
): Promise<void> {
  const resultsByNode = new Map(
    testCase.waves.flatMap((wave) =>
      wave.completions.map(
        (completion) => [completion.nodeId, completion.result] as const,
      ),
    ),
  );
  const operators = operatorsForCase(testCase, resultsByNode);
  const definition = await kernelPackage.compileDefinition(testCase.document, {
    operators,
    functions: functionsForCase(testCase),
  });
  const run = definition.start(testCase.input, {
    executionId: `kernel-wasm-conformance-${testCase.id}`,
    now: new Date(corpus.initialTime),
  });
  let waveIndex = 0;
  try {
    while (true) {
      const step: KernelStep = run.next();
      if (step.type !== 'pending') {
        assertTerminal(testCase, step);
        break;
      }

      const wave = testCase.waves[waveIndex];
      assert.ok(wave, `${testCase.id}: unexpected pending wave`);
      assert.deepEqual(
        step.calls.map(({ nodeId, operation, input, attempt }) => ({
          nodeId,
          operation,
          input,
          attempt,
        })),
        wave.calls,
        `${testCase.id}: emitted call wave`,
      );
      for (const completion of wave.completions) {
        const pendingCall: KernelPendingCall | undefined = step.calls.find(
          (candidate) => candidate.nodeId === completion.nodeId,
        );
        assert.ok(
          pendingCall,
          `${testCase.id}: completion has no pending call`,
        );
        run.complete(
          pendingCall.callId,
          completion.result,
          new Date(completion.at),
        );
      }
      waveIndex += 1;
    }
    assert.equal(
      waveIndex,
      testCase.waves.length,
      `${testCase.id}: consumed waves`,
    );
    assert.deepEqual(
      run.inspect().nodes,
      testCase.expected.nodeStatuses,
      `${testCase.id}: node statuses`,
    );
    if (testCase.expected.functionCalls !== undefined) {
      assert.deepEqual(
        run.inspect().functionCalls,
        testCase.expected.functionCalls,
        `${testCase.id}: function calls`,
      );
    }
  } finally {
    run.dispose();
    definition.dispose();
  }
}

function functionsForCase(testCase: ConformanceCase): Record<
  string,
  {
    version: string;
    args: number;
    fn: (...args: JsonValue[]) => JsonValue;
  }
> {
  const document = testCase.document as {
    functions?: Array<{ name: string; version: string; args: number }>;
  };
  return Object.fromEntries(
    (document.functions ?? []).map(({ name, version, args }) => {
      assert.equal(name, 'app.double', `${testCase.id}: unknown function`);
      return [
        name,
        {
          version,
          args,
          fn: (value: JsonValue) => {
            assert.equal(
              typeof value,
              'number',
              `${testCase.id}: app.double input`,
            );
            return Number(value) * 2;
          },
        },
      ];
    }),
  );
}

function operatorsForCase(
  testCase: ConformanceCase,
  knownResults = new Map(
    testCase.waves.flatMap((wave) =>
      wave.completions.map(
        (completion) => [completion.nodeId, completion.result] as const,
      ),
    ),
  ),
): DefinedHostOperator[] {
  return (testCase.operationCatalog ?? []).map((kind) =>
    defineHostOperator({
      kind,
      version: '1.0.0',
      inputSchema: { type: 'object' },
      outputSchema: { type: 'object' },
      effect: 'at_least_once',
      summary: 'Shared kernel conformance handler',
      example: {},
      async run(_input, context) {
        const result = knownResults.get(context.nodeId);
        assert.ok(
          result,
          `${testCase.id}: no handler result for ${context.nodeId}`,
        );
        if (result.status === 'success') {
          if (
            typeof result.value !== 'object' ||
            result.value === null ||
            Array.isArray(result.value)
          )
            throw new Error(
              `${testCase.id}: handler fixture output must be an object`,
            );
          return result.value;
        }
        throw new HostOperatorError(result.code, 'the fixture handler failed', {
          retryable: result.retryable,
        });
      },
    }),
  );
}

function assertTerminal(testCase: ConformanceCase, actual: KernelStep): void {
  assert.equal(
    actual.type === 'failed'
      ? 'failed'
      : actual.type === 'completed'
        ? actual.status
        : actual.type,
    testCase.expected.status,
    `${testCase.id}: terminal status`,
  );
  if (actual.type === 'completed') {
    assert.deepEqual(
      actual.output,
      testCase.expected.output,
      `${testCase.id}: output`,
    );
  } else if (actual.type === 'failed') {
    const expectedFailure = testCase.waves
      .flatMap((wave) => wave.completions)
      .map(({ result }) => result)
      .find((result) => result.status === 'failure');
    assert.ok(expectedFailure, `${testCase.id}: missing expected failure`);
    assert.deepEqual(actual.error, {
      code: expectedFailure.code,
      retryable: expectedFailure.retryable,
    });
  }
}

async function errorCodeFrom(
  action: () => unknown,
): Promise<string | undefined> {
  try {
    await action();
  } catch (error) {
    if (typeof error === 'object' && error !== null && 'code' in error) {
      const code = error.code;
      return typeof code === 'string' ? code : undefined;
    }
    throw error;
  }
  return undefined;
}
