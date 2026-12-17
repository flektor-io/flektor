import { describe, expect, it } from 'bun:test';
import { WasmCodePortRouter, type WasmCodePortBridge } from '../code-ports.js';
import type { WasmVmSession } from '../vm.js';
import type { WasmPortCallback } from '../types.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder();

const activation = {
  scope: {
    organizationId: 'org-1',
    projectId: 'project-1',
    environment: 'test',
  },
  execution: { executionId: 'execution-1', runId: 'run-1' },
  nodeId: 'code-node',
  attempt: 2,
  activationId: 'activation-1',
  invocationId: 'invocation-1',
  idempotencyKey: 'invocation-1',
};

describe('Wasm Code port callback', () => {
  it('derives trusted call context from the activation', async () => {
    // Arrange
    let callback: WasmPortCallback | undefined;
    let received: unknown;
    let receivedSignal: AbortSignal | undefined;
    const bridge: WasmCodePortBridge = {
      invoke: async (request, signal) => {
        received = request;
        receivedSignal = signal;
        return { ok: true };
      },
      openStream: async function* () {},
    };
    const router = new WasmCodePortRouter(
      {
        setPortCallback: (value: WasmPortCallback | undefined) =>
          (callback = value),
      } as unknown as WasmVmSession,
      bridge,
      activation,
      new AbortController().signal,
      1024,
    );

    // Act
    router.install();
    const reply = await callback?.(
      encoder.encode(
        JSON.stringify({
          port: 'orders',
          operation: 'lookup',
          args: [{ id: 'order-42' }],
          context: { scope: { projectId: 'attacker' } },
        }),
      ),
    );

    // Assert
    expect(JSON.parse(decoder.decode(reply))).toMatchObject({
      ok: true,
      payload: { ok: true },
    });
    expect(received).toMatchObject({
      version: '1',
      port: 'orders',
      operation: 'lookup',
      args: [{ id: 'order-42' }],
      context: {
        scope: activation.scope,
        execution: activation.execution,
        nodeId: activation.nodeId,
        attempt: activation.attempt,
        activationId: activation.activationId,
        invocationId: activation.invocationId,
        idempotencyKey: 'invocation-1:port:0',
      },
    });
    expect(receivedSignal).toBeInstanceOf(AbortSignal);
  });

  it('returns the missing port name from an unmounted invocation', async () => {
    // Arrange
    let callback: WasmPortCallback | undefined;
    const router = new WasmCodePortRouter(
      {
        setPortCallback: (value: WasmPortCallback | undefined) =>
          (callback = value),
      } as unknown as WasmVmSession,
      undefined,
      activation,
      new AbortController().signal,
      1024,
    );
    router.install();

    // Act
    const reply = await callback?.(
      encoder.encode(
        JSON.stringify({ port: 'missing', operation: 'read', args: [] }),
      ),
    );

    // Assert
    expect(JSON.parse(decoder.decode(reply))).toMatchObject({
      ok: false,
      error: {
        code: 'PORT_NOT_CONFIGURED',
        details: { port: 'missing' },
      },
    });
  });

  it('applies credit, acknowledgement, item and byte limits to streams', async () => {
    // Arrange
    let callback: WasmPortCallback | undefined;
    let yielded = 0;
    const bridge: WasmCodePortBridge = {
      invoke: async () => null,
      openStream: async function* () {
        yielded += 1;
        yield { value: 'first' };
        yielded += 1;
        yield { value: 'second' };
      },
    };
    const router = new WasmCodePortRouter(
      {
        setPortCallback: (value: WasmPortCallback | undefined) =>
          (callback = value),
      } as unknown as WasmVmSession,
      bridge,
      activation,
      new AbortController().signal,
      256,
    );
    router.install();
    const command = async (value: unknown) =>
      JSON.parse(
        decoder.decode(await callback?.(encoder.encode(JSON.stringify(value)))),
      ) as Record<string, unknown>;
    const opened = await command({
      type: 'open',
      request: { port: 'orders', operation: 'watch', args: [] },
      initialCredit: 1,
      afterSequence: 0,
    });
    const streamId = opened.streamId as string;

    // Act
    const first = await command({ type: 'next', streamId });
    const blocked = await command({ type: 'next', streamId });
    await command({ type: 'ack', streamId, sequence: 0 });
    await command({ type: 'credit', streamId, amount: 1 });
    const second = await command({ type: 'next', streamId });
    await command({ type: 'ack', streamId, sequence: 1 });
    await command({ type: 'credit', streamId, amount: 1 });
    const completed = await command({ type: 'next', streamId });

    // Assert
    expect(first).toMatchObject({
      type: 'item',
      sequence: 0,
      payload: { value: 'first' },
    });
    expect(blocked).toMatchObject({
      type: 'error',
      error: { code: 'PORT_STREAM_BACKPRESSURE' },
    });
    expect(second).toMatchObject({
      type: 'item',
      sequence: 1,
      payload: { value: 'second' },
    });
    expect(completed).toEqual({ type: 'completed', sequence: 2 });
    expect(yielded).toBe(2);
  });

  it('cancels an open provider iterator when its stream closes', async () => {
    // Arrange
    let callback: WasmPortCallback | undefined;
    let cancelled = false;
    const bridge: WasmCodePortBridge = {
      invoke: async () => null,
      openStream: async function* () {
        try {
          yield 'item';
          yield 'next';
        } finally {
          cancelled = true;
        }
      },
    };
    const router = new WasmCodePortRouter(
      {
        setPortCallback: (value: WasmPortCallback | undefined) =>
          (callback = value),
      } as unknown as WasmVmSession,
      bridge,
      activation,
      new AbortController().signal,
      1024,
    );
    router.install();
    const command = async (value: unknown) =>
      JSON.parse(
        decoder.decode(await callback?.(encoder.encode(JSON.stringify(value)))),
      ) as Record<string, unknown>;
    const opened = await command({
      type: 'open',
      request: { port: 'orders', operation: 'watch', args: [] },
      initialCredit: 1,
      afterSequence: 0,
    });
    await command({ type: 'next', streamId: opened.streamId });

    // Act
    await command({
      type: 'cancel',
      streamId: opened.streamId,
      reason: 'consumer stopped',
    });

    // Assert
    expect(cancelled).toBe(true);
  });
});
