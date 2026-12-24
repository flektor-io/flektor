import { LOOPBACK_MAX_STARTUP_TIMEOUT_MS } from '@flektor-io/contracts';
import { expect, test } from 'bun:test';
import { startNativeBridgeHost } from '../native-host.js';

test('sdk option validation uses the generated ceiling', async () => {
  // Arrange
  const startupTimeoutMs = LOOPBACK_MAX_STARTUP_TIMEOUT_MS + 1;

  // Act
  const started = startNativeBridgeHost({ startupTimeoutMs });

  // Assert
  await expect(started).rejects.toThrow(
    String(LOOPBACK_MAX_STARTUP_TIMEOUT_MS),
  );
});
