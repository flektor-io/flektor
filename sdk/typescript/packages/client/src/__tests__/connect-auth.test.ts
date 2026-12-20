import { describe, expect, it } from 'bun:test';
import type { Transport } from '@connectrpc/connect';
import { CallbackBearerAuthProvider } from '../auth.js';
import { ConnectRpcTransport } from '../connect.js';

describe('Connect RPC authentication', () => {
  it('reads the current token each time a worker stream reconnects', async () => {
    // Arrange
    const headersSeen: Headers[] = [];
    let tokenReads = 0;
    const transport = {
      unary: async () => {
        throw new Error('unary calls are not used');
      },
      stream: async (
        _method: unknown,
        _signal: AbortSignal | undefined,
        _timeoutMs: number | undefined,
        headers: HeadersInit | undefined,
      ) => {
        headersSeen.push(new Headers(headers));
        throw new Error('stream disconnected');
      },
    } as unknown as Transport;
    const client = new ConnectRpcTransport(transport, {
      authProvider: new CallbackBearerAuthProvider(
        async () => `worker-token-${++tokenReads}`,
      ),
    });

    // Act
    for (let reconnect = 0; reconnect < 2; reconnect += 1) {
      try {
        for await (const _message of client.stream(
          '/flektor.control.v1.ControlService/WatchExecution',
          {
            executionId: 'execution-1',
            runId: 'run-1',
            scope: {
              organization: 'test-org',
              project: 'default',
              environment: 'default',
            },
          },
        ))
          void _message;
      } catch {}
    }

    // Assert
    expect(headersSeen.map((headers) => headers.get('authorization'))).toEqual([
      'Bearer worker-token-1',
      'Bearer worker-token-2',
    ]);
    expect(tokenReads).toBe(2);
  });
});
