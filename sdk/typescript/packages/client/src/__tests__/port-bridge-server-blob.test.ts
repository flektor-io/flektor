import { createHash } from 'node:crypto';
import { createRouterTransport, type ConnectRouter } from '@connectrpc/connect';
import { describe, expect, it } from 'bun:test';
import type {
  PortWireRequest,
  PortWireStreamEvent,
} from '@flektor-io/contracts';
import { ConnectPortBridgeTransport, PortBridgeService } from '../index.js';
import { BlobTransferStore } from '../blob-transfer.js';
import {
  registerPortBridgeServer,
  type PortBridgeServerHandler,
} from '../port-bridge-server.js';

describe('Connect TypeScript blob bridge', () => {
  it('round-trips an upload and download through the registered service', async () => {
    // Arrange
    const handler: PortBridgeServerHandler = {
      invoke: async () => ({ ok: true, payload: null }),
      openStream: async function* (
        _request: PortWireRequest,
      ): AsyncIterable<PortWireStreamEvent> {},
      capabilities: () => [],
      durableCapabilities: () => [],
      health: () => ({ ok: true, status: 'ready' }),
      blobTransfer: new BlobTransferStore(),
    };
    const transport = createRouterTransport(({ service }) =>
      registerPortBridgeServer(
        { service } as unknown as ConnectRouter,
        handler,
      ),
    );
    const client = new ConnectPortBridgeTransport(transport);
    const bytes = new Uint8Array(70_000).fill(3);
    const hash = `sha256:${createHash('sha256').update(bytes).digest('hex')}`;

    // Act
    const uploaded = await client.putBlob({
      transferId: 'connect-upload',
      hash,
      totalSize: bytes.length,
      bytes,
      chunkSize: 64 * 1024,
    });
    const downloaded = await client.getBlob({
      transferId: 'connect-download',
      hash,
      totalSize: bytes.length,
      chunkSize: 64 * 1024,
    });

    // Assert
    expect(uploaded).toMatchObject({ hash, size: bytes.length });
    expect(downloaded).toMatchObject({ hash, size: bytes.length, bytes });
  });
});
