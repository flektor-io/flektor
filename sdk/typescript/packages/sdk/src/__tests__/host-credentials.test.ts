import { describe, expect, it } from 'bun:test';
import {
  createManagedHostToken,
  createManagedPortBridgeToken,
} from '../host-credentials.js';

describe('managed Host credentials', () => {
  it('generates a port-bridge token separately from the Host token', () => {
    const hostToken = 'host-token'.repeat(8);
    const portBridgeToken = createManagedPortBridgeToken(hostToken);

    expect(portBridgeToken).not.toBe(hostToken);
    expect(Buffer.byteLength(portBridgeToken, 'utf8')).toBe(128);
  });

  it('rejects an explicitly reused Host token', () => {
    const hostToken = 'same-token'.repeat(8);

    expect(() => createManagedPortBridgeToken(hostToken, hostToken)).toThrow(
      'Host and port bridge tokens must be different',
    );
  });

  it('generates a Host token when none is configured', () => {
    const token = createManagedHostToken();

    expect(Buffer.byteLength(token, 'utf8')).toBe(128);
  });
});
