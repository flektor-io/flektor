import { describe, expect, it } from 'bun:test';
import { createPortCallContext, FlektorPortError } from '@flektor-io/contracts';
import {
  LocalPortBridge,
  type PortBridgeTransport,
  type PortRequest,
  RemotePortBridge,
} from '../bridge.js';
import { PortDispatcher } from '../dispatcher.js';
import { PortLifecycleManager } from '../lifecycle.js';
import { assertPortImplementation } from '../validation.js';

function request(operation: string, args: readonly never[] = []): PortRequest {
  return {
    version: '1',
    callId: 'call-1',
    port: 'testPort',
    operation,
    args,
    context: createPortCallContext(),
  };
}

describe('runtime bridge', () => {
  it('dispatches synchronous and asynchronous provider methods', async () => {
    const provider = {
      sync: () => 'sync',
      async asyncValue() {
        return 'async';
      },
    };
    const bridge = new LocalPortBridge(
      new PortDispatcher(new Map([['testPort', provider]])),
    );

    const sync = await bridge.invoke(request('sync'));
    const asynchronous = await bridge.invoke(request('asyncValue'));

    expect(sync).toEqual({ ok: true, payload: 'sync' });
    expect(asynchronous).toEqual({ ok: true, payload: 'async' });
  });

  it('dispatches request-based adapters with their wire operation and cancellation signal', async () => {
    const seen: unknown[] = [];
    const dispatcher = new PortDispatcher(
      new Map([
        [
          'testPort',
          {
            invoke: (value: unknown) => {
              seen.push(value);
              return 'ok';
            },
            async *openStream(value: unknown) {
              seen.push(value);
              yield 'event';
            },
          },
        ],
      ]),
      new Set(['testPort']),
    );
    const reply = await dispatcher.invoke(request('resolve'));
    const events = [];
    for await (const event of dispatcher.openStream(request('watch')))
      events.push(event);
    expect(reply).toEqual({ ok: true, payload: 'ok' });
    expect(events.map((event) => event.type)).toEqual([
      'opened',
      'item',
      'completed',
    ]);
    expect(
      seen.map((value) => (value as { operation: string }).operation),
    ).toEqual(['resolve', 'watch']);
    expect((seen[0] as { signal: unknown }).signal).toBeInstanceOf(AbortSignal);
  });

  it('restores a local cancellation signal for requests received without one', async () => {
    let receivedSignal: AbortSignal | undefined;
    const dispatcher = new PortDispatcher(
      new Map([
        [
          'testPort',
          {
            readContext: (context: { signal: AbortSignal }) => {
              receivedSignal = context.signal;
              return 'ok';
            },
          },
        ],
      ]),
    );
    const context = { ...createPortCallContext() };
    const { signal: _signal, ...wireContext } = context;

    const reply = await dispatcher.invoke({
      ...request('readContext'),
      context: wireContext,
    });

    expect(reply).toEqual({ ok: true, payload: 'ok' });
    expect(receivedSignal).toBeInstanceOf(AbortSignal);
  });

  it('propagates cancellation and timeout as typed errors', async () => {
    const controller = new AbortController();
    const provider = {
      wait: () => new Promise((resolve) => setTimeout(resolve, 50)),
    };
    const dispatcher = new PortDispatcher(new Map([['testPort', provider]]));
    const cancelled = dispatcher.invoke({
      ...request('wait'),
      context: { ...createPortCallContext({ signal: controller.signal }) },
    });
    controller.abort();
    const cancelledReply = await cancelled;
    const timeoutReply = await dispatcher.invoke({
      ...request('wait'),
      context: createPortCallContext({ deadlineAt: Date.now() + 1 }),
    });

    expect(cancelledReply.ok).toBe(false);
    if (!cancelledReply.ok) expect(cancelledReply.error.kind).toBe('cancelled');
    expect(timeoutReply.ok).toBe(false);
    if (!timeoutReply.ok) expect(timeoutReply.error.kind).toBe('timeout');
  });

  it('rejects an unsupported bridge version', async () => {
    const dispatcher = new PortDispatcher(new Map());
    const reply = await dispatcher.invoke({
      ...request('now'),
      version: '2' as '1',
    });

    expect(reply.ok).toBe(false);
    if (!reply.ok) expect(reply.error.code).toBe('BRIDGE_VERSION_UNSUPPORTED');
  });

  it('rejects bridge payloads over the configured limit', async () => {
    const bridge = new RemotePortBridge(
      {
        invoke: async () => ({ ok: true, payload: null }),
        async *openStream() {},
        async close() {},
      },
      { maxArgumentsBytes: 2 },
    );
    const reply = await bridge.invoke({
      ...request('value'),
      args: ['large'],
    });
    expect(reply.ok).toBe(false);
    if (!reply.ok) expect(reply.error.code).toBe('PORT_PAYLOAD_TOO_LARGE');
  });

  it('bounds replies and stream items', async () => {
    const transport: PortBridgeTransport = {
      async invoke() {
        return { ok: true as const, payload: 'reply' };
      },
      async *openStream() {
        yield { type: 'item' as const, sequence: 0, payload: 'stream-item' };
      },
      async close() {},
    };
    const bridge = new RemotePortBridge(transport, { maxReplyBytes: 2 });

    const reply = await bridge.invoke(request('value'));
    const events = [];
    for await (const event of bridge.openStream(request('stream')))
      events.push(event);

    expect(reply.ok).toBe(false);
    if (!reply.ok) expect(reply.error.code).toBe('PORT_PAYLOAD_TOO_LARGE');
    expect(events).toHaveLength(1);
    expect(events[0]?.type).toBe('error');
  });

  it('maps remote replies and stream errors', async () => {
    const transport: PortBridgeTransport = {
      async invoke() {
        return {
          ok: false as const,
          error: {
            code: 'UNAVAILABLE',
            message: 'offline',
            kind: 'unavailable' as const,
            retryable: true,
            terminal: false,
          },
        };
      },
      async *openStream() {
        yield {
          type: 'item' as const,
          sequence: 0,
          payload: 'value',
        };
        yield {
          type: 'completed' as const,
          sequence: 1,
        };
      },
      async close() {},
    };
    const bridge = new RemotePortBridge(transport);

    const reply = await bridge.invoke(request('value'));
    const events = [];
    for await (const event of bridge.openStream(request('stream')))
      events.push(event);

    expect(reply.ok).toBe(false);
    if (!reply.ok) expect(reply.error).toBeInstanceOf(FlektorPortError);
    expect(events).toEqual([
      { type: 'item', sequence: 0, payload: 'value' },
      { type: 'completed', sequence: 1 },
    ]);
  });

  it('opens, sequences and closes local async streams', async () => {
    let returned = false;
    const source = {
      async *[Symbol.asyncIterator]() {
        try {
          yield 'first';
          yield 'second';
        } finally {
          returned = true;
        }
      },
    };
    const dispatcher = new PortDispatcher(
      new Map([['testPort', { stream: () => source }]]),
    );
    const events = [];
    for await (const event of dispatcher.openStream(request('stream')))
      events.push(event);

    expect(events).toEqual([
      { type: 'opened', streamId: 'stream:call-1' },
      { type: 'item', sequence: 0, payload: 'first' },
      { type: 'item', sequence: 1, payload: 'second' },
      { type: 'completed', sequence: 2 },
    ]);
    expect(returned).toBe(true);
  });
});

describe('runtime validation and lifecycle', () => {
  it('validates required operations and capabilities', () => {
    expect(() =>
      assertPortImplementation('clock', { now: () => 1 }),
    ).not.toThrow();
    expect(() => assertPortImplementation('clock', {})).toThrow(
      'missing operations: now',
    );
    expect(() =>
      assertPortImplementation('executionStore', {
        load: () => undefined,
        start: () => ({
          execution: { executionId: 'e' },
          revision: 0,
          duplicate: false,
        }),
        commit: () => ({
          execution: { executionId: 'e' },
          revision: 1,
          duplicate: false,
        }),
        capabilities: () => ({ claims: true }),
      }),
    ).toThrow('Capability claims requires claim');
  });

  it('keeps observability failures best effort', async () => {
    const dispatcher = new PortDispatcher(
      new Map([
        [
          'logSink',
          {
            emit: () => {
              throw new Error('sink offline');
            },
          },
        ],
      ]),
    );

    await expect(
      dispatcher.invoke(requestWithPort('logSink', 'emit')),
    ).resolves.toEqual({
      ok: true,
      payload: undefined,
    });
  });

  it('aborts pending calls during dispatcher shutdown', async () => {
    const dispatcher = new PortDispatcher(
      new Map([
        [
          'testPort',
          {
            wait: () => new Promise(() => {}),
          },
        ],
      ]),
    );
    const call = dispatcher.invoke(request('wait'));

    await dispatcher.close(50);
    const reply = await call;

    expect(reply.ok).toBe(false);
    if (!reply.ok) expect(reply.error.kind).toBe('cancelled');
  });

  it('connects, checks health and disconnects resources', async () => {
    const calls: string[] = [];
    const resource = {
      now: () => 1,
      async connect() {
        calls.push('connect');
      },
      async health() {
        calls.push('health');
        return { status: 'healthy' as const, ok: true };
      },
      async disconnect() {
        calls.push('disconnect');
      },
    };
    const lifecycle = new PortLifecycleManager([
      { name: 'clock', provider: resource, required: true },
    ]);

    await lifecycle.start();
    await lifecycle.stop();

    expect(calls).toEqual(['connect', 'health', 'disconnect']);
    expect(lifecycle.readiness().phase).toBe('closed');
  });
});

function requestWithPort(port: string, operation: string): PortRequest {
  return { ...request(operation), port };
}
