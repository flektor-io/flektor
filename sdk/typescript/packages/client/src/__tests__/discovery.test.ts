import { describe, expect, it } from 'bun:test';
import {
  DiscoveredRpcTransport,
  MemoryTransport,
  RpcClientError,
} from '../index.js';

describe('discovered rpc transport', () => {
  it('distributes unary requests round-robin across ready endpoints', async () => {
    const first = new MemoryTransport().handle('/engine/Health', () => ({
      endpoint: 'first',
    }));
    const second = new MemoryTransport().handle('/engine/Health', () => ({
      endpoint: 'second',
    }));
    const pool = new DiscoveredRpcTransport(() => [first, second]);

    const results = await Promise.all([
      pool.unary('/engine/Health', {}),
      pool.unary('/engine/Health', {}),
      pool.unary('/engine/Health', {}),
    ]);

    expect(results).toEqual([
      { endpoint: 'first' },
      { endpoint: 'second' },
      { endpoint: 'first' },
    ]);
  });

  it('refreshes after a failed endpoint without retrying the failed operation', async () => {
    const failing = new MemoryTransport().handle('/engine/Health', () => {
      throw new RpcClientError('UNAVAILABLE', 'endpoint unavailable');
    });
    const healthy = new MemoryTransport().handle('/engine/Health', () => ({
      endpoint: 'healthy',
    }));
    let ready = [failing, healthy];
    let refreshes = 0;
    const pool = new DiscoveredRpcTransport(
      () => {
        refreshes += 1;
        return ready;
      },
      { refreshIntervalMs: 60_000 },
    );

    await expect(pool.unary('/engine/Health', {})).rejects.toThrow(
      'endpoint unavailable',
    );
    ready = [healthy];
    await expect(pool.unary('/engine/Health', {})).resolves.toEqual({
      endpoint: 'healthy',
    });

    expect(refreshes).toBe(2);
    expect(failing.calls).toHaveLength(1);
    expect(healthy.calls).toHaveLength(1);
  });

  it('keeps a stream pinned to the selected endpoint', async () => {
    const first = new MemoryTransport().handleStream(
      '/engine/Stream',
      async function* () {
        yield { endpoint: 'first', item: 1 };
        yield { endpoint: 'first', item: 2 };
      },
    );
    const second = new MemoryTransport().handleStream(
      '/engine/Stream',
      async function* () {
        yield { endpoint: 'second', item: 1 };
      },
    );
    let ready = [first, second];
    const pool = new DiscoveredRpcTransport(() => ready, {
      refreshIntervalMs: 60_000,
    });

    const iterator = pool.stream('/engine/Stream', {})[Symbol.asyncIterator]();
    const firstItem = await iterator.next();
    ready = [second];
    const secondItem = await iterator.next();

    expect(firstItem.value).toEqual({ endpoint: 'first', item: 1 });
    expect(secondItem.value).toEqual({ endpoint: 'first', item: 2 });
  });
});
