import { describe, expect, it } from 'bun:test';
import { create } from '@bufbuild/protobuf';
import { createServer } from 'node:http';
import { connectNodeAdapter } from '@connectrpc/connect-node';
import {
  CLIENT_CAPABILITIES,
  CLIENT_CONTRACT_DIGEST,
  CLIENT_ERROR_CONTRACT_VERSION,
} from '@flektor-io/client';
import { ControlService } from '../../../client/.generated/proto/transport/proto/flektor_control_v1_pb.js';
import {
  EngineService,
  NegotiateResponseSchema,
} from '../../../client/.generated/proto/contracts/1.0.0/proto/flektor_engine_v1_pb.js';
import { SessionRuntimeFactory } from '../runtime-api.js';
import { ResultWaitRegistry } from '../result-wait-registry.js';

describe('result wait ownership', () => {
  it('unregisters an aborted wait exactly once', () => {
    // Arrange
    const registry = new ResultWaitRegistry();
    const abort = new AbortController();
    const promise = new Promise<void>(() => undefined);
    const unregister = registry.register({ abort, promise });

    // Act
    abort.abort();
    unregister();
    unregister();

    // Assert
    expect(registry.size).toBe(0);
  });

  it('worker close aborts active waits and remains idempotent', async () => {
    // Arrange
    let activeWaits = 0;
    let abortedWaits = 0;
    let controlCalls = 0;
    let resolveWaitsStarted: () => void = () => undefined;
    let resolveWaitsAborted: () => void = () => undefined;
    const waitsStarted = new Promise<void>((resolve) => {
      resolveWaitsStarted = resolve;
    });
    const handler = connectNodeAdapter({
      routes: (router) => {
        router.service(EngineService, { negotiate });
        router.service(ControlService, {
          startExecution: (request) => ({
            execution: {
              executionId: request.executionId,
              runId: request.runId,
            },
            status: 'submitted',
            submittedAt: '2026-10-03T00:00:00Z',
          }),
          takeExecutionResult: () => {
            activeWaits++;
            if (activeWaits === 2) resolveWaitsStarted();
            return new Promise(() => undefined);
          },
          submitControl: () => {
            controlCalls++;
            return {};
          },
        });
      },
    });
    const waitsAborted = new Promise<void>((resolve) => {
      resolveWaitsAborted = resolve;
    });
    const server = await listen(handler, () => {
      abortedWaits++;
      activeWaits--;
      if (abortedWaits === 2) resolveWaitsAborted();
    });
    const worker = await SessionRuntimeFactory.connectRemote({
      endpoint: server.endpoint,
      scope: {
        organization: 'test-org',
        project: 'test-project',
        environment: 'test',
      },
    });
    const first = await worker.start({ workflow: { id: 'orders' }, input: {} });
    const second = await worker.start({
      workflow: { id: 'orders' },
      input: {},
    });
    await waitsStarted;

    // Act
    await worker.close();
    await worker.close();
    const firstResult = expect(first.result()).rejects.toMatchObject({
      code: 'RUNTIME_CLOSED',
    });
    const secondResult = expect(second.result()).rejects.toMatchObject({
      code: 'RUNTIME_CLOSED',
    });
    const rejectedWork = expect(worker.health()).rejects.toMatchObject({
      code: 'RUNTIME_CLOSED',
    });

    // Assert
    await Promise.all([firstResult, secondResult, rejectedWork]);
    await waitsAborted;
    expect(activeWaits).toBe(0);
    expect(abortedWaits).toBe(2);
    expect(controlCalls).toBe(0);
    await server.close();
  });

  it('handle close aborts its node test result wait', async () => {
    // Arrange
    let abortedWaits = 0;
    let resolveWaitAborted: () => void = () => undefined;
    let resolveWaitStarted: () => void = () => undefined;
    const waitAborted = new Promise<void>((resolve) => {
      resolveWaitAborted = resolve;
    });
    const waitStarted = new Promise<void>((resolve) => {
      resolveWaitStarted = resolve;
    });
    const handler = connectNodeAdapter({
      routes: (router) => {
        router.service(EngineService, { negotiate });
        router.service(ControlService, {
          startNodeTest: () => ({
            execution: { executionId: 'node-test-1', runId: 'run-0' },
            status: 'running',
            submittedAt: '2026-10-03T00:00:00Z',
          }),
          takeExecutionResult: () => {
            resolveWaitStarted();
            return new Promise(() => undefined);
          },
        });
      },
    });
    const server = await listen(handler, () => {
      abortedWaits++;
      resolveWaitAborted();
    });
    const worker = await SessionRuntimeFactory.connectRemote({
      endpoint: server.endpoint,
      scope: {
        organization: 'test-org',
        project: 'test-project',
        environment: 'test',
      },
    });
    const handle = await worker.startNodeTestHandle({
      draftId: 'draft-1',
      expectedRevision: 1n,
      nodeId: 'fetch',
      eventJson: {},
    });
    await waitStarted;
    const resultTask = handle.result().catch((error: unknown) => error);

    // Act
    await handle.close();
    await handle.close();
    await waitAborted;
    await worker.close();
    const resultError = await resultTask;

    // Assert
    expect(resultError).toMatchObject({ code: 'EXECUTION_CLOSED' });
    expect(abortedWaits).toBe(1);
    await server.close();
  });

  it('execution handle close releases its own active result wait', async () => {
    // Arrange
    let resolveWaitStarted: () => void = () => undefined;
    let resolveWaitAborted: () => void = () => undefined;
    let abortedWaits = 0;
    const waitStarted = new Promise<void>((resolve) => {
      resolveWaitStarted = resolve;
    });
    const waitAborted = new Promise<void>((resolve) => {
      resolveWaitAborted = resolve;
    });
    const handler = connectNodeAdapter({
      routes: (router) => {
        router.service(EngineService, { negotiate });
        router.service(ControlService, {
          startExecution: (request) => ({
            execution: {
              executionId: request.executionId,
              runId: request.runId,
            },
            status: 'submitted',
            submittedAt: '2026-10-03T00:00:00Z',
          }),
          takeExecutionResult: () => {
            resolveWaitStarted();
            return new Promise(() => undefined);
          },
        });
      },
    });
    const server = await listen(handler, () => {
      abortedWaits++;
      resolveWaitAborted();
    });
    const worker = await SessionRuntimeFactory.connectRemote({
      endpoint: server.endpoint,
      scope: {
        organization: 'test-org',
        project: 'test-project',
        environment: 'test',
      },
    });
    const handle = await worker.start({
      workflow: { id: 'orders' },
      input: {},
    });
    await waitStarted;
    const resultTask = handle.result().catch((error: unknown) => error);

    // Act
    await handle.close();
    await waitAborted;
    await worker.close();
    const resultError = await resultTask;

    // Assert
    expect(resultError).toMatchObject({ code: 'EXECUTION_CLOSED' });
    expect(abortedWaits).toBe(1);
    await server.close();
  });

  it('start failure aborts the pre-registered result wait', async () => {
    // Arrange
    let resolveWaitStarted: () => void = () => undefined;
    let resolveWaitAborted: () => void = () => undefined;
    let abortedWaits = 0;
    const waitStarted = new Promise<void>((resolve) => {
      resolveWaitStarted = resolve;
    });
    const waitAborted = new Promise<void>((resolve) => {
      resolveWaitAborted = resolve;
    });
    const handler = connectNodeAdapter({
      routes: (router) => {
        router.service(EngineService, { negotiate });
        router.service(ControlService, {
          startExecution: () => {
            throw new Error('start failed');
          },
          takeExecutionResult: () => {
            resolveWaitStarted();
            return new Promise(() => undefined);
          },
        });
      },
    });
    const server = await listen(handler, () => {
      abortedWaits++;
      resolveWaitAborted();
    });
    const worker = await SessionRuntimeFactory.connectRemote({
      endpoint: server.endpoint,
      scope: {
        organization: 'test-org',
        project: 'test-project',
        environment: 'test',
      },
    });

    // Act
    const startTask = worker.start({ workflow: { id: 'orders' }, input: {} });
    await waitStarted;
    const startError = await startTask.catch((error: unknown) => error);
    await waitAborted;
    await worker.close();

    // Assert
    expect(startError).toBeInstanceOf(Error);
    expect(abortedWaits).toBe(1);
    await server.close();
  });

  it('consumed results preserve their trace and reject a second consumption', async () => {
    // Arrange
    const trace = { nodes: [{ nodeId: 'start' }] };
    const handler = connectNodeAdapter({
      routes: (router) => {
        router.service(EngineService, { negotiate });
        router.service(ControlService, {
          startExecution: (request) => ({
            execution: {
              executionId: request.executionId,
              runId: request.runId,
            },
            status: 'submitted',
            submittedAt: '2026-10-03T00:00:00Z',
          }),
          takeExecutionResult: () => ({
            status: 'SUCCEEDED',
            resultJson: new TextEncoder().encode('{"ok":true}'),
            traceJson: JSON.stringify(trace),
          }),
        });
      },
    });
    const server = await listen(handler);
    const worker = await SessionRuntimeFactory.connectRemote({
      endpoint: server.endpoint,
      scope: {
        organization: 'test-org',
        project: 'test-project',
        environment: 'test',
      },
    });
    const handle = await worker.start({
      workflow: { id: 'orders' },
      input: {},
    });

    // Act
    const result = await handle.result();
    const secondResult = handle.result();

    // Assert
    expect(result.trace).toEqual(trace);
    await expect(secondResult).rejects.toMatchObject({
      code: 'EXECUTION_RESULT_CONSUMED',
    });
    await worker.close();
    await server.close();
  });
});

function negotiate(request: {
  handshake?: boolean;
  capabilities?: string[];
  contractDigest?: string;
  errorContractVersion?: string;
}) {
  expect(request.handshake).toBe(true);
  expect(request.capabilities).toEqual([...CLIENT_CAPABILITIES]);
  expect(request.contractDigest).toBe(CLIENT_CONTRACT_DIGEST);
  expect(request.errorContractVersion).toBe(CLIENT_ERROR_CONTRACT_VERSION);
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

async function listen(
  handler: ReturnType<typeof connectNodeAdapter>,
  onAbort?: () => void,
): Promise<{ endpoint: string; close(): Promise<void> }> {
  const server = createServer((request, response) => {
    if (request.url?.endsWith('/TakeExecutionResult'))
      response.once('close', () => {
        if (!response.writableEnded) onAbort?.();
      });
    handler(request, response);
  });
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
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
