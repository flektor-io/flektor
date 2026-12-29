import { describe, expect, it } from 'bun:test';
import { Code, ConnectError, createRouterTransport } from '@connectrpc/connect';
import { EngineService } from '../../.generated/proto/contracts/1.0.0/proto/flektor_engine_v1_pb.js';
import {
  ApiKeyAuthProvider,
  ConnectRpcTransport,
  FlektorEngineClient,
  OidcPkceAuthProvider,
} from '../index.js';

describe('RPC authentication providers', () => {
  it('rotates an API key once and retries one unauthorized unary call', async () => {
    let key = 'old-key';
    let rotations = 0;
    const seen: string[] = [];
    const transport = createRouterTransport(({ service }) =>
      service(EngineService, {
        health(_request, context) {
          seen.push(context.requestHeader.get('authorization') ?? '');
          if (seen.length === 1)
            throw new ConnectError('expired', Code.Unauthenticated);
          return { protocol: 'flektor.engine.v1', version: 'v1', status: 'ok' };
        },
      }),
    );
    const provider = new ApiKeyAuthProvider({
      apiKey: () => key,
      rotate: () => {
        rotations += 1;
        key = 'new-key';
      },
    });

    const result = await new FlektorEngineClient(
      new ConnectRpcTransport(transport, { authProvider: provider }),
    ).health();

    expect(result).toMatchObject({ status: 'ok' });
    expect(seen).toEqual(['ApiKey old-key', 'ApiKey new-key']);
    expect(rotations).toBe(1);
  });

  it('surfaces the second unauthorized response without another rotation', async () => {
    let rotations = 0;
    let calls = 0;
    const transport = createRouterTransport(({ service }) =>
      service(EngineService, {
        health() {
          calls += 1;
          throw new ConnectError('expired', Code.Unauthenticated);
        },
      }),
    );
    const provider = new ApiKeyAuthProvider({
      apiKey: 'key',
      rotate: () => {
        rotations += 1;
      },
    });

    await expect(
      new FlektorEngineClient(
        new ConnectRpcTransport(transport, { authProvider: provider }),
      ).health(),
    ).rejects.toMatchObject({ code: '16' });

    expect(calls).toBe(2);
    expect(rotations).toBe(1);
  });

  it('performs an OIDC PKCE code exchange and invalidates its cached token', async () => {
    let now = 1_000;
    let authorizations = 0;
    let exchanges = 0;
    const provider = new OidcPkceAuthProvider({
      authorizationEndpoint: 'https://issuer.example/authorize',
      tokenEndpoint: 'https://issuer.example/token',
      clientId: 'flektor-client',
      redirectUri: 'https://app.example/callback',
      scope: 'workflow:run',
      now: () => now,
      authorize: async (url, context) => {
        authorizations += 1;
        expect(url.searchParams.get('response_type')).toBe('code');
        expect(url.searchParams.get('client_id')).toBe('flektor-client');
        expect(url.searchParams.get('code_challenge_method')).toBe('S256');
        expect(url.searchParams.get('state')).toBe(context.state);
        expect(url.searchParams.get('code_challenge')).not.toBe(
          context.codeVerifier,
        );
        return `code-${authorizations}`;
      },
      fetch: async (_input, init) => {
        exchanges += 1;
        expect(init?.method).toBe('POST');
        expect(init?.body).toBeInstanceOf(URLSearchParams);
        return new Response(
          JSON.stringify({
            access_token: `token-${exchanges}`,
            expires_in: 60,
          }),
          { status: 200, headers: { 'content-type': 'application/json' } },
        );
      },
      refreshSkewMs: 0,
    });

    const first = await provider.getToken();
    const cached = await provider.getToken();
    await provider.onUnauthorized();
    now += 1;
    const rotated = await provider.getToken();

    expect(first).toBe('token-1');
    expect(cached).toBe('token-1');
    expect(rotated).toBe('token-2');
    expect(authorizations).toBe(2);
    expect(exchanges).toBe(2);
  });
});
