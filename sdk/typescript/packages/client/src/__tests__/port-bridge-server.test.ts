import { create } from '@bufbuild/protobuf';
import {
  Code,
  ConnectError,
  createRouterTransport,
  type ConnectRouter,
} from '@connectrpc/connect';
import { describe, expect, it } from 'bun:test';
import type {
  PortWireRequest,
  PortWireStreamEvent,
} from '@flektor-io/contracts';
import {
  ConnectPortBridgeTransport,
  HealthRequestSchema,
  PortBridgeService,
  PortRequestSchema,
  type PortBridgeStream,
} from '../index.js';
import { BlobTransferStore } from '../blob-transfer.js';
import {
  registerPortBridgeServer,
  type PortBridgeServerHandler,
} from '../port-bridge-server.js';

describe('Connect port bridge server', () => {
  it('accepts Bearer auth and keeps the identity header authoritative', async () => {
    // Arrange
    const receivedTokens: Array<string | undefined> = [];
    const handler: PortBridgeServerHandler = {
      invoke: async () => ({ ok: true, payload: { value: 42 } }),
      authorize: async (token) => {
        receivedTokens.push(token);
        if (token !== 'port-token' && token !== 'identity-token')
          throw new ConnectError(
            'invalid port bridge token',
            Code.Unauthenticated,
          );
      },
      capabilities: () => ['clock'],
      durableCapabilities: () => [],
      health: () => ({ ok: true, status: 'ready' }),
      openStream: async function* (): AsyncIterable<PortWireStreamEvent> {},
    };
    const transport = PortBridgeTestHost.create(handler);
    const invoke = (callId: string, headers: Record<string, string>) =>
      transport.unary(
        PortBridgeService.method.invoke,
        undefined,
        undefined,
        headers,
        create(PortRequestSchema, {
          version: '1',
          callId,
          port: 'clock',
          operation: 'now',
          argsJson: new TextEncoder().encode('[]'),
          context: { requestId: callId, attempt: 1 },
        }),
      );

    // Act
    const bearerReply = await invoke('bearer-call', {
      authorization: 'Bearer port-token',
    });
    const rejectedReply = await invoke('invalid-bearer-call', {
      authorization: 'Bearer wrong-token',
    });
    const identityReply = await invoke('identity-call', {
      authorization: 'Bearer port-token',
      'x-flektor-identity-v1': 'identity-token',
    });

    // Assert
    expect(bearerReply.message.outcome.case).toBe('payloadJson');
    expect(rejectedReply.message.outcome.case).toBe('error');
    expect(identityReply.message.outcome.case).toBe('payloadJson');
    expect(receivedTokens).toEqual([
      'port-token',
      'wrong-token',
      'identity-token',
    ]);
  });

  it('authenticates health checks when the handler requires a token', async () => {
    // Arrange
    const handler: PortBridgeServerHandler = {
      authorize: (token) => {
        if (token !== 'health-token')
          throw new ConnectError(
            'invalid port bridge token',
            Code.Unauthenticated,
          );
      },
      invoke: async () => ({ ok: true, payload: null }),
      openStream: async function* (): AsyncIterable<PortWireStreamEvent> {},
      capabilities: () => [],
      durableCapabilities: () => [],
      health: () => ({ ok: true, status: 'ready' }),
    };
    const transport = PortBridgeTestHost.create(handler);
    const request = create(HealthRequestSchema, {});

    // Act
    const unauthenticated = await transport
      .unary(
        PortBridgeService.method.health,
        undefined,
        undefined,
        undefined,
        request,
      )
      .then(
        () => undefined,
        (error: unknown) => error,
      );
    const authenticated = await transport.unary(
      PortBridgeService.method.health,
      undefined,
      undefined,
      { authorization: 'Bearer health-token' },
      request,
    );

    // Assert
    expect(unauthenticated).toBeInstanceOf(ConnectError);
    expect((unauthenticated as ConnectError).code).toBe(Code.Unauthenticated);
    expect(authenticated.message.ok).toBe(true);
  });

  it('exposes invoke, capabilities, health and credit-controlled streams', async () => {
    // Arrange
    const handler: PortBridgeServerHandler = {
      invoke: async () => ({ ok: true, payload: { value: 42 } }),
      capabilities: () => ['clock', 'eventPort'],
      durableCapabilities: () => ['executionStore.atomic_commit.v1'],
      health: () => ({ ok: true, status: 'ready' }),
      blobTransfer: new BlobTransferStore(),
      openStream: async function* (
        _request: PortWireRequest,
      ): AsyncIterable<PortWireStreamEvent> {
        yield { type: 'opened', streamId: 'stream-1' };
        yield { type: 'item', sequence: 0, payload: { value: 0 } };
        yield { type: 'item', sequence: 1, payload: { value: 1 } };
        yield { type: 'item', sequence: 2, payload: { value: 2 } };
        yield { type: 'completed', sequence: 3 };
      },
    };
    const transport = PortBridgeTestHost.create(handler);
    const bridge = new ConnectPortBridgeTransport(transport);
    const request = {
      version: '1' as const,
      callId: 'call-1',
      port: 'clock',
      operation: 'now',
      args: [],
      context: { requestId: 'request-1', attempt: 1 },
    };

    // Act
    const reply = await bridge.invoke(request);
    const events = [];
    for await (const event of bridge.openStream(request)) events.push(event);
    const raw = await transport.unary(
      PortBridgeService.method.capabilities,
      undefined,
      undefined,
      undefined,
      {},
    );
    const health = await transport.unary(
      PortBridgeService.method.health,
      undefined,
      undefined,
      undefined,
      create(HealthRequestSchema, {}),
    );

    // Assert
    expect(reply).toEqual({ ok: true, payload: { value: 42 } });
    expect(events).toEqual([
      { type: 'opened', streamId: 'stream-1' },
      { type: 'item', sequence: 0, payload: { value: 0 } },
      { type: 'item', sequence: 1, payload: { value: 1 } },
      { type: 'item', sequence: 2, payload: { value: 2 } },
      { type: 'completed', sequence: 3 },
    ]);
    expect(raw.message.port).toEqual(['clock', 'eventPort']);
    expect(raw.message.capability).toEqual([
      'port-bridge.unary.v1',
      'port-bridge.stream.poll.v1',
      'blob.transfer.binary.v1',
      'executionStore.atomic_commit.v1',
    ]);
    expect(health.message.ok).toBe(true);
  });

  it('contains unexpected invocation errors and keeps serving requests', async () => {
    // Arrange
    let invocationCount = 0;
    const handler: PortBridgeServerHandler = {
      invoke: async () => {
        invocationCount += 1;
        if (invocationCount === 1)
          throw new Error('sensitive handler panic details');
        return { ok: true, payload: { recovered: true } };
      },
      capabilities: () => [],
      durableCapabilities: () => [],
      health: () => ({ ok: true, status: 'ready' }),
      openStream: async function* (): AsyncIterable<PortWireStreamEvent> {},
    };
    const transport = PortBridgeTestHost.create(handler);
    const request = create(PortRequestSchema, {
      version: '1',
      callId: 'panic-call',
      port: 'clock',
      operation: 'now',
      argsJson: new TextEncoder().encode('[]'),
      context: { requestId: 'panic-request', attempt: 1 },
    });

    // Act
    const failed = await transport.unary(
      PortBridgeService.method.invoke,
      undefined,
      undefined,
      undefined,
      request,
    );
    const recovered = await transport.unary(
      PortBridgeService.method.invoke,
      undefined,
      undefined,
      undefined,
      request,
    );

    // Assert
    expect(failed.message.outcome.case).toBe('error');
    if (failed.message.outcome.case !== 'error')
      throw new Error('error outcome expected');
    expect(failed.message.outcome.value.code).toBe('PORT_FAILED');
    expect(failed.message.outcome.value.message).toBe('internal error');
    expect(failed.message.outcome.value.message).not.toContain(
      'sensitive handler panic details',
    );
    expect(recovered.message.outcome.case).toBe('payloadJson');
  });

  it('contains health handler errors and keeps the service available', async () => {
    // Arrange
    let healthChecks = 0;
    const handler: PortBridgeServerHandler = {
      invoke: async () => ({ ok: true, payload: null }),
      capabilities: () => [],
      durableCapabilities: () => [],
      health: () => {
        healthChecks += 1;
        if (healthChecks === 1)
          throw new Error('sensitive health panic details');
        return { ok: true, status: 'ready' };
      },
      openStream: async function* (): AsyncIterable<PortWireStreamEvent> {},
    };
    const transport = PortBridgeTestHost.create(handler);
    const request = create(HealthRequestSchema, {});

    // Act
    const failed = await transport
      .unary(
        PortBridgeService.method.health,
        undefined,
        undefined,
        undefined,
        request,
      )
      .then(
        () => undefined,
        (error: unknown) => error,
      );
    const recovered = await transport.unary(
      PortBridgeService.method.health,
      undefined,
      undefined,
      undefined,
      request,
    );

    // Assert
    expect(failed).toBeInstanceOf(ConnectError);
    expect((failed as ConnectError).code).toBe(Code.Internal);
    expect((failed as ConnectError).message).toBe('[internal] internal error');
    expect((failed as ConnectError).message).not.toContain(
      'sensitive health panic details',
    );
    expect(recovered.message.ok).toBe(true);
  });

  it('contains stream errors and keeps unary requests available', async () => {
    // Arrange
    const handler: PortBridgeServerHandler = {
      invoke: async () => ({ ok: true, payload: null }),
      capabilities: () => [],
      durableCapabilities: () => [],
      health: () => ({ ok: true, status: 'ready' }),
      openStream: async function* (): AsyncIterable<PortWireStreamEvent> {
        yield { type: 'opened', streamId: 'panic-stream' };
        throw new Error('sensitive stream panic details');
      },
    };
    const transport = PortBridgeTestHost.create(handler);
    const bridge = new ConnectPortBridgeTransport(transport);
    const request = {
      version: '1' as const,
      callId: 'panic-stream-call',
      port: 'eventPort',
      operation: 'watch',
      args: [],
      context: { requestId: 'panic-stream-request', attempt: 1 },
    };

    // Act
    const events = [];
    for await (const event of bridge.openStream(request)) events.push(event);
    const health = await transport.unary(
      PortBridgeService.method.health,
      undefined,
      undefined,
      undefined,
      create(HealthRequestSchema, {}),
    );

    // Assert
    const errorEvent = events.at(-1);
    expect(errorEvent?.type).toBe('error');
    if (errorEvent?.type !== 'error') throw new Error('error event expected');
    expect(errorEvent.error.code).toBe('PORT_FAILED');
    expect(errorEvent.error.message).toBe('internal error');
    expect(errorEvent.error.message).not.toContain(
      'sensitive stream panic details',
    );
    expect(health.message.ok).toBe(true);
  });

  it('converts invalid JSON into a port error reply', async () => {
    // Arrange
    const handler: PortBridgeServerHandler = {
      invoke: async () => ({ ok: true, payload: {} }),
      capabilities: () => [],
      durableCapabilities: () => [],
      health: () => ({ ok: true, status: 'ready' }),
      openStream: async function* (): AsyncIterable<PortWireStreamEvent> {},
    };
    const transport = PortBridgeTestHost.create(handler);

    // Act
    const response = await transport.unary(
      PortBridgeService.method.invoke,
      undefined,
      undefined,
      undefined,
      create(PortRequestSchema, {
        version: '1',
        callId: 'invalid-json',
        port: 'clock',
        operation: 'now',
        argsJson: new TextEncoder().encode('{'),
        context: { requestId: 'request-1', attempt: 1 },
      }),
    );
    const outcome = response.message.outcome;

    // Assert
    expect(outcome.case).toBe('error');
    expect((outcome.value as { readonly code: string }).code).toBe(
      'PORT_ARGS_INVALID',
    );
  });

  it('allows manual stream credit, acknowledgement and cancellation', async () => {
    // Arrange
    const handler: PortBridgeServerHandler = {
      invoke: async () => ({ ok: true, payload: null }),
      capabilities: () => [],
      durableCapabilities: () => [],
      health: () => ({ ok: true, status: 'ready' }),
      openStream: async function* (): AsyncIterable<PortWireStreamEvent> {
        yield { type: 'opened', streamId: 'manual-stream' };
        yield { type: 'item', sequence: 0, payload: { value: 0 } };
        yield { type: 'item', sequence: 1, payload: { value: 1 } };
        yield { type: 'item', sequence: 2, payload: { value: 2 } };
      },
    };
    const transport = PortBridgeTestHost.create(handler);
    const bridge = new ConnectPortBridgeTransport(transport, {
      initialCredit: 0,
      autoCredit: false,
      autoAck: false,
    });
    const stream = bridge.openStream({
      version: '1',
      callId: 'manual-call',
      port: 'eventPort',
      operation: 'watch',
      args: [],
      context: { requestId: 'manual-request', attempt: 1 },
    }) as PortBridgeStream;
    const iterator = stream[Symbol.asyncIterator]();
    stream.credit(1);

    // Act
    const opened = await iterator.next();
    const first = await iterator.next();
    stream.ack(0);
    stream.credit(1);
    const second = await iterator.next();
    stream.cancel('test cancellation');
    const cancelled = await iterator.next();

    // Assert
    expect(opened.value).toEqual({ type: 'opened', streamId: 'manual-stream' });
    expect(first.value).toEqual({
      type: 'item',
      sequence: 0,
      payload: { value: 0 },
    });
    expect(second.value).toEqual({
      type: 'item',
      sequence: 1,
      payload: { value: 1 },
    });
    expect(cancelled.done).toBe(true);
  });

  it('cancels a producer while it is waiting for the next event', async () => {
    // Arrange
    let producerCancelled = false;
    const handler: PortBridgeServerHandler = {
      invoke: async () => ({ ok: true, payload: null }),
      capabilities: () => [],
      durableCapabilities: () => [],
      health: () => ({ ok: true, status: 'ready' }),
      openStream: async function* (
        request: PortWireRequest,
      ): AsyncIterable<PortWireStreamEvent> {
        yield { type: 'opened', streamId: 'blocked-stream' };
        await new Promise<void>((resolve) => {
          request.signal?.addEventListener(
            'abort',
            () => {
              producerCancelled = true;
              resolve();
            },
            { once: true },
          );
        });
      },
    };
    const transport = PortBridgeTestHost.create(handler);
    const bridge = new ConnectPortBridgeTransport(transport);
    const stream = bridge.openStream({
      version: '1',
      callId: 'blocked-call',
      port: 'eventPort',
      operation: 'watch',
      args: [],
      context: { requestId: 'blocked-request', attempt: 1 },
    });
    const iterator = stream[Symbol.asyncIterator]();

    // Act
    const opened = await iterator.next();
    stream.cancel('test cancellation');
    const cancelled = await iterator.next();

    // Assert
    expect(opened.value).toEqual({
      type: 'opened',
      streamId: 'blocked-stream',
    });
    expect(cancelled.done).toBe(true);
    expect(producerCancelled).toBe(true);
  });

  it('encodes void port results as JSON null', async () => {
    // Arrange
    const handler: PortBridgeServerHandler = {
      invoke: async () => ({ ok: true, payload: undefined }),
      capabilities: () => [],
      durableCapabilities: () => [],
      health: () => ({ ok: true, status: 'ready' }),
      openStream: async function* (): AsyncIterable<PortWireStreamEvent> {},
    };
    const transport = PortBridgeTestHost.create(handler);

    // Act
    const response = await transport.unary(
      PortBridgeService.method.invoke,
      undefined,
      undefined,
      undefined,
      create(PortRequestSchema, {
        version: '1',
        callId: 'void-result',
        port: 'logSink',
        operation: 'emit',
        argsJson: new TextEncoder().encode('[]'),
        context: { requestId: 'request-1', attempt: 1 },
      }),
    );
    const outcome = response.message.outcome;

    // Assert
    expect(outcome.case).toBe('payloadJson');
    if (outcome.case !== 'payloadJson')
      throw new Error('payload result expected');
    expect(new TextDecoder().decode(outcome.value)).toBe('null');
  });
});

namespace PortBridgeTestHost {
  export function create(handler: PortBridgeServerHandler) {
    return createRouterTransport(({ service }) =>
      registerPortBridgeServer(
        { service } as unknown as ConnectRouter,
        handler,
      ),
    );
  }
}
