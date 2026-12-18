import { existsSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { afterEach, expect, test } from 'bun:test';
import { defineCodeWorkflow } from '@flektor-io/code';
import type { JsonObject, JsonValue } from '@flektor-io/types';
import { Flektor, Workflow } from '../index.js';
import { TestSession } from '../testing.js';
import {
  defaultBridgeDependencies,
  startNativeBridgeHost,
  type NativeBridgeDependencies,
} from '../native-host.js';
import {
  NATIVE_BRIDGE_ARTIFACT_CAPABILITIES,
  NATIVE_BRIDGE_ARTIFACT_PROFILE,
  NATIVE_BRIDGE_ABI_MINOR,
  NATIVE_BRIDGE_ABI_VERSION,
  NATIVE_BRIDGE_SUPPORTED_TARGETS,
  selectBridgeLibrary,
} from '../native-host-package.js';
import {
  TARGET,
  cleanupRoots,
  codeOf,
  createPackage as trackedCreatePackage,
  dependencies as trackedDependencies,
  fakeBridge,
  matchingInfo,
  rejectionCode,
} from '../native-bridge-test-support.js';

const testRoots: string[] = [];
const createPackage = (overrides?: Parameters<typeof trackedCreatePackage>[0]) =>
  trackedCreatePackage(overrides, testRoots);
const dependencies = (
  bridge: Parameters<typeof trackedDependencies>[0],
  root?: string,
) => trackedDependencies(bridge, testRoots, root);

type Case = {
  id: string;
  code: string;
  override?: Record<string, unknown>;
  entry?: Record<string, unknown>;
  options?: Record<string, unknown>;
};
type HostOptionsCase = {
  id: string;
  hostConfig: Record<string, unknown>;
  inputs: Record<string, unknown>;
  expect: {
    code?: string;
    field?: string;
    secret?: string;
    startCode?: string;
  };
};
const fixture = JSON.parse(
  readFileSync(
    resolve(
      import.meta.dirname,
      '../../../../../metadata/conformance/native-bridge-conformance.json',
    ),
    'utf8',
  ),
) as {
  bridgeAbi: { major: number; minimumMinor: number };
  admin: {
    option: string;
    endpointFunction: string;
    tokenFunction: string;
    endpointField: string;
    tokenField: string;
    tokenSeparatedFromExecution: boolean;
  };
  errorCodes: Record<string, string>;
  manifestCases: Case[];
  assetCases: Case[];
  identityCases: Case[];
  optionCases: Case[];
  nativeRejections: Case[];
  unsupportedTargets: string[];
  supportedTargets: string[];
  limits: {
    maxOptionsBytes: number;
    maxStartupTimeoutMs: number;
    maxStartupIdLength: number;
  };
  workflow: {
    document: Record<string, unknown>;
    expectedStatus: string;
    expectedOutput: unknown;
  };
  codeWorkflow: {
    child: {
      id: string;
      version: string;
      inputSchema: JsonObject;
      outputSchema: JsonObject;
    };
    document: JsonObject;
    input: JsonObject;
    expectedOutput: JsonValue;
  };
  lifecycle: { concurrentHosts: number; repeatedStops: number };
};
const hostOptionsCorpus = JSON.parse(
  readFileSync(
    resolve(
      import.meta.dirname,
      '../../../../../../contracts/1.0.0/fixtures/host-options-corpus.json',
    ),
    'utf8',
  ),
) as { cases: HostOptionsCase[] };

afterEach(() => cleanupRoots(testRoots));

const packaged = (() => {
  try {
    const dependencies = defaultBridgeDependencies();
    return existsSync(resolve(dependencies.assetRoot, 'manifest.json'))
      ? dependencies
      : undefined;
  } catch {
    return undefined;
  }
})();
const nativeTest = packaged === undefined ? test.skip : test;

test('manifest cases report the shared error codes', () => {
  // Arrange
  const cases = fixture.manifestCases;

  // Act
  const results = cases.map((item) => {
    const root = createPackage({ manifest: item.override ?? {} });

    const code = codeOf(() => selectBridgeLibrary(root, TARGET, '1.0.0'));
    return { expected: expectedCode(item.code), actual: code };
  });

  // Assert
  expect(results.every(({ actual, expected }) => actual === expected)).toBe(
    true,
  );
});

test('asset cases report the shared error codes', () => {
  // Arrange
  const cases = fixture.assetCases;

  // Act
  const results = cases.map((item) => {
    const bytes = Buffer.from('bridge-library-test-binary');
    const root = createPackage({
      manifest: {
        entries: [
          {
            target: TARGET,
            profile: 'runtime',
            artifactProfile: NATIVE_BRIDGE_ARTIFACT_PROFILE,
            asset: `flektor-native-host-${TARGET}-universal.zip`,
            packagePath: `native-host/flektor-native-host-${TARGET}-universal.zip`,
            bytes: bytes.byteLength,
            sha256: 'a'.repeat(64),
            sourceRevision: 'abcdef0123456789',
            runtimeVersion: '1.0.0',
            library: 'libflektor_host_loopback.dylib',
            libraryBytes: bytes.byteLength,
            librarySha256: 'b'.repeat(64),
            artifactCapabilities: NATIVE_BRIDGE_ARTIFACT_CAPABILITIES,
            artifactProcessHost: 'flektor-engine-host',
            artifactProcessHostBytes: bytes.byteLength,
            artifactProcessHostSha256: 'c'.repeat(64),
            artifactProcessHostProtocol: 'flektor.loopback-host.v1',
            artifactProcessHostVersion: '1',
            processHost: 'flektor-engine-host',
            processHostBytes: bytes.byteLength,
            processHostSha256: 'c'.repeat(64),
            processHostProtocol: 'flektor.loopback-host.v1',
            processHostVersion: '1',
            capabilities: [
              'graph',
              'code',
              'component-manager',
              'postgres',
              'workflow-circuit-breaker-control',
            ],
            ...item.entry,
          },
        ],
      },
    });

    const code = codeOf(() => selectBridgeLibrary(root, TARGET, '1.0.0'));
    return { expected: expectedCode(item.code), actual: code };
  });

  // Assert
  expect(results.every(({ actual, expected }) => actual === expected)).toBe(
    true,
  );
});

test('identity cases report the shared error codes before starting', async () => {
  // Arrange
  const cases = fixture.identityCases;

  // Act
  const results = await Promise.all(
    cases.map(async (item) => {
      const override = { ...item.override };
      if (item.id === 'target' && override.targetTriple === TARGET)
        override.targetTriple = 'x86_64-apple-darwin';
      const bridge = fakeBridge(matchingInfo(override));

      const code = await rejectionCode(
        startNativeBridgeHost({}, undefined, dependencies(bridge)),
      );
      return {
        id: item.id,
        expected: expectedCode(item.code),
        actual: code,
        events: bridge.events,
      };
    }),
  );

  // Assert
  expect(
    results.filter(
      ({ actual, expected, events }) =>
        actual !== expected || events.length !== 0,
    ),
  ).toEqual([]);
});

test('option cases report the shared error codes before loading', async () => {
  // Arrange
  const cases = fixture.optionCases;

  // Act
  const results = await Promise.all(
    cases.map(async (item) => {
      const options = { ...item.options } as Record<string, unknown>;
      if (typeof options.startupIdLength === 'number')
        options.startupId = 'x'.repeat(options.startupIdLength);
      if (typeof options.paddingBytes === 'number')
        options.egressOrigins = ['x'.repeat(options.paddingBytes)];
      delete options.startupIdLength;
      delete options.paddingBytes;
      const bridge = fakeBridge();

      const code = await rejectionCode(
        startNativeBridgeHost(options, undefined, dependencies(bridge)),
      );
      return {
        expected: expectedCode(item.code),
        actual: code,
        events: bridge.events,
      };
    }),
  );

  // Assert
  expect(
    results.every(
      ({ actual, expected, events }) =>
        actual === expected && events.length === 0,
    ),
  ).toBe(true);
});

test('the supported target matrix and ABI match the shared fixture', () => {
  // Arrange
  const actualTargets = [...NATIVE_BRIDGE_SUPPORTED_TARGETS].sort() as string[];
  const expectedTargets = [...fixture.supportedTargets].sort();

  // Act
  const unsupportedCodes = fixture.unsupportedTargets.map((target) =>
    codeOf(() => selectBridgeLibrary(createPackage(), target, '1.0.0')),
  );

  // Assert
  expect(actualTargets).toEqual(expectedTargets);
  expect(
    unsupportedCodes.every(
      (code) => code === expectedCode('targetUnsupported'),
    ),
  ).toBe(true);
  expect(NATIVE_BRIDGE_ABI_VERSION).toBe(fixture.bridgeAbi.major);
  expect(NATIVE_BRIDGE_ABI_MINOR).toBeGreaterThanOrEqual(
    fixture.bridgeAbi.minimumMinor,
  );
  expect(fixture.admin.tokenSeparatedFromExecution).toBe(true);
});

nativeTest(
  'the native bridge rejects the shared native cases with a typed start failure',
  async () => {
    // Arrange
    const cases = fixture.nativeRejections;

    // Act
    const codes = await Promise.all(
      cases.map(async (item) => {
        const code = await rejectionCode(
          startNativeBridgeHost({ ...item.options }, undefined, packaged),
        );
        return { expected: expectedCode(item.code), actual: code };
      }),
    );

    // Assert
    expect(codes.every(({ actual, expected }) => actual === expected)).toBe(
      true,
    );
  },
);

nativeTest(
  'hostOptionsCorpus preserves normalized input errors across the TypeScript bridge',
  async () => {
    // Arrange
    const cases = hostOptionsCorpus.cases;

    // Act
    const results = await Promise.all(
      cases.map(async (item) => {
        const options = {
          ...item.inputs,
          hostConfig: item.hostConfig,
        } as Parameters<typeof startNativeBridgeHost>[0];
        return startNativeBridgeHost(
          options,
          undefined,
          packaged as NativeBridgeDependencies,
        ).then(
          (host) => ({ host }),
          (error: unknown) => ({ error }),
        );
      }),
    );

    // Assert
    for (const [index, item] of cases.entries()) {
      const result = results.at(index);
      if (result === undefined)
        throw new Error('host option corpus result is missing');
      if (item.expect.code !== undefined) {
        expect('error' in result, item.id).toBe(true);
        if ('error' in result) {
          const error = result.error as { code?: string; message?: string };
          expect(error.code, item.id).toBe(item.expect.code);
          if (item.expect.field !== undefined) {
            expect(error.message, item.id).toContain(item.expect.field);
          }
          if (item.expect.secret !== undefined)
            expect(error.message, item.id).not.toContain(item.expect.secret);
        }
      } else if (item.expect.startCode !== undefined) {
        expect('error' in result, item.id).toBe(true);
        if ('error' in result)
          expect((result.error as { code?: string }).code, item.id).toBe(
            item.expect.startCode,
          );
      } else {
        expect('host' in result, `${item.id}: ${JSON.stringify(result)}`).toBe(
          true,
        );
        if ('host' in result) await result.host.stop();
      }
    }
  },
);

nativeTest(
  'local and remote modes return the shared workflow result and close repeatably',
  async () => {
    // Arrange
    const workflow = Workflow.fromJSON(fixture.workflow.document as never);
    const host = await Flektor.create({ scope: { organization: 'test-org', project: 'test-project', environment: 'test' }, startupTimeoutMs: 20_000 });
    try {
      // Act
      const registration = await host.register(workflow);
      const local = await host.run(registration, {});
      const connection = host.connection();
      if (connection === undefined)
        throw new Error('managed session has no connection');
      const remote = await Flektor.connect(connection);
      const remoteRegistration = await remote.register(workflow);
      const remoteResult = await remote.run(remoteRegistration, {});
      await remote.close();

      // Assert
      for (const result of [local, remoteResult]) {
        expect(result.status).toBe(fixture.workflow.expectedStatus as typeof result.status);
        expect(result.output).toEqual(fixture.workflow.expectedOutput as never);
      }
    } finally {
      for (
        let attempt = 0;
        attempt < fixture.lifecycle.repeatedStops;
        attempt += 1
      )
        await host.close();
    }
  },
);

nativeTest('TestSession runs the managed-host conformance workflow', async () => {
  // Arrange
  const workflow = Workflow.fromJSON(fixture.workflow.document as never);
  const session = await TestSession.start();
  try {
    // Act
    const registration = await session.register(workflow);
    const execution = await session.start(registration, {});
    await session.runUntilIdle();
    const result = await execution.result();

    // Assert
    expect(registration.workflowId).toBe('bridge-conformance');
    expect(result.status).toBe(fixture.workflow.expectedStatus as typeof result.status);
    expect(result.output).toEqual(fixture.workflow.expectedOutput as never);
    expect(result.trace).toBeDefined();
  } finally {
    await session.close();
  }
});

nativeTest('TestSession runs the shared Code workflow conformance fixture', async () => {
  // Arrange
  const code = fixture.codeWorkflow;
  const session = await TestSession.start();
  try {
    await session.register(
      defineCodeWorkflow<{ value: number }, { value: number }>({
        id: code.child.id,
        version: code.child.version,
        inputSchema: code.child.inputSchema,
        outputSchema: code.child.outputSchema,
        run: async (_context, input: { value: number }) => input,
      }),
    );
    const registration = await session.register(code.document as never);
    const execution = await session.start(registration, code.input);

    // Act
    await session.runUntilIdle();
    if (session.clock.pendingTimers > 0)
      await session.clock.advanceToNextTimer();
    const result = await execution.result();

    // Assert
    expect(result.status).toBe('succeeded');
    expect(result.output).toEqual(code.expectedOutput);
    expect(result.trace).toBeDefined();
  } finally {
    await session.close();
  }
});

nativeTest('TestSession advances a TypeScript Code timer with its manual clock', async () => {
  // Arrange
  const session = await TestSession.start();
  try {
    const registration = await session.register(
      defineCodeWorkflow<{ delayMs: number }, { finishedAt: string }>({
        id: 'testing-code-timer',
        version: '1.0.0',
        inputSchema: {
          type: 'object',
          required: ['delayMs'],
          properties: { delayMs: { type: 'integer', minimum: 0 } },
          additionalProperties: false,
        },
        outputSchema: {
          type: 'object',
          required: ['finishedAt'],
          properties: { finishedAt: { type: 'string' } },
          additionalProperties: false,
        },
        run: async (context, input) => {
          await context.sleep(input.delayMs, 'pause');
          return { finishedAt: context.now() };
        },
      }),
    );
    const execution = await session.start(registration, { delayMs: 5_000 });

    // Act
    await session.runUntilIdle();

    // Assert
    expect(session.clock.pendingTimers).toBe(1);
    await session.clock.advanceToNextTimer();
    const result = await execution.result();
    expect(result.status).toBe('succeeded');
    expect(result.output).toEqual({ finishedAt: '2023-11-14T22:13:25Z' });
  } finally {
    await session.close();
  }
});

nativeTest('TestSession commits a TypeScript Code run boundary in the engine', async () => {
  // Arrange
  const session = await TestSession.start();
  try {
    const registration = await session.register(
      defineCodeWorkflow<{ value: number }, { charged: number }>({
        id: 'testing-code-boundary',
        version: '1.0.0',
        inputSchema: {
          type: 'object',
          required: ['value'],
          properties: { value: { type: 'integer' } },
          additionalProperties: false,
        },
        outputSchema: {
          type: 'object',
          required: ['charged'],
          properties: { charged: { type: 'integer' } },
          additionalProperties: false,
        },
        run: async (context, input) =>
          context.boundary('charge-card', input, async (value) => ({
            charged: (value as { value: number }).value,
          })),
      }),
    );
    const execution = await session.start(registration, { value: 42 });

    // Act
    await session.runUntilIdle();
    if (session.clock.pendingTimers > 0)
      await session.clock.advanceToNextTimer();
    const result = await execution.result();

    // Assert
    expect(result.status).toBe('succeeded');
    expect(result.output).toEqual({ charged: 42 });
  } finally {
    await session.close();
  }
});

nativeTest('TestSession runs Code to Graph calls in the same engine session', async () => {
  // Arrange
  const session = await TestSession.start();
  try {
    await session.register(
      Workflow.fromJSON({
        apiVersion: '1.0.0',
        workflow: {
          id: 'testing-graph-child',
          entry: ['finish'],
        },
        nodes: [
          {
            id: 'finish',
            operation: 'core.end',
            input: { value: '@event.value' },
          },
        ],
        edges: [],
      } as never),
    );
    const registration = await session.register(
      defineCodeWorkflow<{ value: number }, { value: number }>({
        id: 'testing-code-parent',
        version: '1.0.0',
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
        run: async (context, input) =>
          await context.call<{ value: number }>(
            {
              namespace: 'default',
              workflow: 'testing-graph-child',
              version: '1.0.0',
            },
            input,
          ),
      }),
    );
    const execution = await session.start(registration, { value: 42 });

    // Act
    await session.runUntilIdle();
    if (session.clock.pendingTimers > 0)
      await session.clock.advanceToNextTimer();
    const result = await execution.result();

    // Assert
    expect(result.status).toBe('succeeded');
    expect(result.output).toEqual({ value: 42 });
  } finally {
    await session.close();
  }
});

nativeTest('TestSession runs Code awakeables and promises through the engine', async () => {
  // Arrange
  const session = await TestSession.start();
  try {
    const registration = await session.register(
      defineCodeWorkflow<Record<string, never>, { approved: boolean }>({
        id: 'testing-code-awakeable',
        version: '1.0.0',
        inputSchema: { type: 'object', additionalProperties: false },
        outputSchema: {
          type: 'object',
          required: ['approved'],
          properties: { approved: { type: 'boolean' } },
          additionalProperties: false,
        },
        run: async (context) => {
          context.promise.createAwakeable('approval', 60_000);
          await context.promise.complete('approval', {
            kind: 'value',
            value: { approved: true },
          });
          return context.promise.get<{ approved: boolean }>('approval');
        },
      }),
    );
    const execution = await session.start(registration, {});

    // Act
    await session.runUntilIdle();
    if (session.clock.pendingTimers > 0)
      await session.clock.advanceToNextTimer();
    const result = await execution.result();

    // Assert
    expect(result.status).toBe('succeeded');
    expect(result.output).toEqual({ approved: true });
  } finally {
    await session.close();
  }
});

nativeTest('concurrent Hosts are independent', async () => {
  // Arrange
  const expectedHosts = fixture.lifecycle.concurrentHosts;

  // Act
  const hosts: Awaited<ReturnType<typeof startNativeBridgeHost>>[] =
    await Promise.all(
      Array.from({ length: expectedHosts }, () =>
        startNativeBridgeHost(
          {},
          undefined,
          packaged as NativeBridgeDependencies,
        ),
      ),
    );

  const endpoints = new Set(hosts.map((host) => host.endpoint));
  await Promise.all(hosts.map((host) => host.stop()));

  // Assert
  expect(endpoints.size).toBe(expectedHosts);
});

function expectedCode(name: string): string {
  const code = fixture.errorCodes[name];
  if (code === undefined)
    throw new Error(`Missing error code fixture: ${name}`);
  return code;
}
