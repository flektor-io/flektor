import { describe, expect, it } from 'bun:test';
import { matchesPortBridgeToken } from '../port-bridge-auth.js';

describe('local PortBridge authentication', () => {
  const expectedToken = Buffer.from('p'.repeat(64), 'utf8');

  it('matches the configured bearer token', () => {
    expect(matchesPortBridgeToken('p'.repeat(64), expectedToken)).toBe(true);
  });

  it('rejects absent, wrong, and differently sized tokens', () => {
    expect(matchesPortBridgeToken(undefined, expectedToken)).toBe(false);
    expect(matchesPortBridgeToken('q'.repeat(64), expectedToken)).toBe(false);
    expect(matchesPortBridgeToken('p'.repeat(63), expectedToken)).toBe(false);
    expect(matchesPortBridgeToken('p'.repeat(65), expectedToken)).toBe(false);
  });
});
