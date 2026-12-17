import { describe, expect, it } from 'bun:test';
import { FlektorPortError, type PortCallContext } from '@flektor-io/contracts';
import { FlektorPortBridgeHandler } from '../bridge-handler.js';

describe('FlektorPortBridgeHandler security', () => {
  it('rejects invalid identities and accepts verified bearer tokens', async () => {
    const arrange = {
      tokens: [] as string[],
      ports: {} as never,
      options: {
        security: {
          mode: 'authenticated' as const,
          verifier: async (token: string) => {
            arrange.tokens.push(token);
            return token === 'valid';
          },
        },
      },
      context: context(),
    };
    const handler = new FlektorPortBridgeHandler(
      arrange.ports,
      arrange.options,
    );

    const act = {
      invalid: handler.authorize('Bearer invalid', arrange.context),
      valid: handler.authorize('Bearer valid', arrange.context),
    };
    const invalid = act.invalid.catch((error: unknown) => error);

    await expect(invalid).resolves.toBeInstanceOf(FlektorPortError);
    await expect(act.valid).resolves.toBeUndefined();
    expect(arrange.tokens).toEqual(['invalid', 'valid']);
  });
});

function context(): PortCallContext {
  return {
    requestId: 'security-test',
    attempt: 1,
    signal: new AbortController().signal,
  };
}
