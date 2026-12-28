import { expect, it } from 'bun:test';
import { startPortBridge } from '../host.js';

it('starts and closes a local port bridge', async () => {
  // Arrange
  const token = 'local-port-bridge-test-token-'.padEnd(64, 'x');
  const bridge = await startPortBridge(new Map(), token, undefined, [
    'executionStore.atomic_commit.v1',
  ]);
  try {
    // Act
    expect(new URL(bridge.endpoint).port).not.toBe('0');

    const response = await fetch(
      `${bridge.endpoint}/flektor.port_bridge.v1.PortBridgeService/Capabilities`,
      {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'connect-protocol-version': '1',
          authorization: `Bearer ${token}`,
        },
        body: '{}',
      },
    );
    const capabilities = (await response.json()) as {
      capability?: string[];
    };

    // Assert
    expect(response.ok).toBe(true);
    expect(capabilities.capability).toContain(
      'executionStore.atomic_commit.v1',
    );
  } finally {
    await bridge.close();
  }
});

it('rejects unauthenticated local port-bridge requests', async () => {
  const token = 'local-port-bridge-test-token-'.padEnd(64, 'x');
  const bridge = await startPortBridge(new Map(), token);
  try {
    const response = await fetch(
      `${bridge.endpoint}/flektor.port_bridge.v1.PortBridgeService/Capabilities`,
      {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'connect-protocol-version': '1',
        },
        body: '{}',
      },
    );

    expect(response.ok).toBe(false);
  } finally {
    await bridge.close();
  }
});
