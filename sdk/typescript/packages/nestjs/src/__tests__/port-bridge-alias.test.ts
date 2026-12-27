import { describe, expect, it } from 'bun:test';
import { registerPortBridgeServer } from '@flektor-io/client';
import { registerFlektorPortBridge } from '../port-bridge-connect.js';

describe('NestJS PortBridge registrar', () => {
  it('re-exports the client registrar unchanged', () => {
    // Arrange
    const clientRegistrar = registerPortBridgeServer;

    // Act
    const nestRegistrar = registerFlektorPortBridge;

    // Assert
    expect(nestRegistrar).toBe(clientRegistrar);
  });
});
