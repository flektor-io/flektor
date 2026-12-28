import { describe, expect, it } from 'bun:test';
import {
  CLIENT_CAPABILITIES,
  CLIENT_CONTRACT_DIGEST,
  CLIENT_CONTRACT_VERSION,
  CLIENT_ERROR_CONTRACT_VERSION,
  CLIENT_PROTOCOL_RANGE,
  FlektorEngineClient,
  isCompatibleContractVersion,
  MemoryTransport,
  negotiateReadiness,
  negotiateSession,
  RpcClientError,
} from '../index.js';
import { isCompatibleContractDigest } from '../negotiation.js';

const serverDigest = `sha256:${'b'.repeat(64)}`;

describe('contract negotiation', () => {
  it('accepts the current digest and only explicitly listed earlier digests', () => {
    const listed = `sha256:${'c'.repeat(64)}`;
    const unlisted = `sha256:${'d'.repeat(64)}`;

    expect(
      isCompatibleContractDigest(
        CLIENT_CONTRACT_DIGEST,
        CLIENT_CONTRACT_DIGEST,
        [listed],
      ),
    ).toBe(true);
    expect(
      isCompatibleContractDigest(listed, CLIENT_CONTRACT_DIGEST, [listed]),
    ).toBe(true);
    expect(
      isCompatibleContractDigest(unlisted, CLIENT_CONTRACT_DIGEST, [listed]),
    ).toBe(false);
  });

  it('applies the exact-major and supported-minor policy', () => {
    const policy = {
      major: 4,
      minSupportedMinor: 2,
      maxSupportedMinor: 3,
      clientVersion: '4.3.0',
    } as const;

    const accepted = [
      isCompatibleContractVersion('4.2.0', policy),
      isCompatibleContractVersion('4.3.9', policy),
    ];
    const rejected = [
      isCompatibleContractVersion('3.3.0', policy),
      isCompatibleContractVersion('4.1.0', policy),
      isCompatibleContractVersion('4.4.0', policy),
    ];

    expect(accepted).toEqual([true, true]);
    expect(rejected).toEqual([false, false, false]);
  });

  it('sends the immutable handshake and exposes the negotiated session', async () => {
    const transport = new MemoryTransport().handle(
      '/flektor.engine.v1.EngineService/Negotiate',
      (request) => {
        expect(request).toMatchObject({
          clientMinVersion: CLIENT_PROTOCOL_RANGE.min,
          clientMaxVersion: CLIENT_PROTOCOL_RANGE.max,
          capabilities: [...CLIENT_CAPABILITIES],
          handshake: true,
          contractDigest: CLIENT_CONTRACT_DIGEST,
          productVersion: CLIENT_CONTRACT_VERSION,
          errorContractVersion: CLIENT_ERROR_CONTRACT_VERSION,
        });
        return {
          version: 1,
          capabilities: ['streaming', 'deterministic-feature-decisions-v1'],
          protocol: 'flektor.engine.v1',
          contractDigest: CLIENT_CONTRACT_DIGEST,
          productVersion: '1.0.0',
          errorContractVersion: CLIENT_ERROR_CONTRACT_VERSION,
          featureDecisionCatalogDigest:
            'sha256:ad689c6b4befef9f813477235c622932bb2455720dad9542d311a66dded98055',
          featureDecisions: [],
        };
      },
    );

    const session = await negotiateSession(new FlektorEngineClient(transport));

    expect(session).toEqual({
      contractVersion: '1.0.0',
      protocolVersion: 1,
      capabilities: ['streaming', 'deterministic-feature-decisions-v1'],
      contractDigest: CLIENT_CONTRACT_DIGEST,
      productVersion: '1.0.0',
      errorContractVersion: CLIENT_ERROR_CONTRACT_VERSION,
      featureDecisionCatalogDigest:
        'sha256:ad689c6b4befef9f813477235c622932bb2455720dad9542d311a66dded98055',
      featureDecisionCatalog: [],
    });
    expect(Object.isFrozen(session)).toBe(true);
  });

  it('turns a response digest mismatch into a typed error with both sides', async () => {
    const transport = new MemoryTransport().handle(
      '/flektor.engine.v1.EngineService/Negotiate',
      () => ({
        version: 1,
        capabilities: [],
        protocol: 'flektor.engine.v1',
        contractDigest: serverDigest,
        productVersion: '1.0.0',
        errorContractVersion: CLIENT_ERROR_CONTRACT_VERSION,
      }),
    );

    await expect(
      negotiateSession(new FlektorEngineClient(transport)),
    ).rejects.toMatchObject({
      code: 'CONTRACT_INCOMPATIBLE',
      details: {
        clientVersion: CLIENT_CONTRACT_VERSION,
        serverVersion: '1.0.0',
        clientDigest: CLIENT_CONTRACT_DIGEST,
        serverDigest,
      },
    });
  });

  it('turns error-contract and protocol-range failures into typed errors', async () => {
    const errorContractTransport = new MemoryTransport().handle(
      '/flektor.engine.v1.EngineService/Negotiate',
      () => ({
        version: 1,
        capabilities: [],
        protocol: 'flektor.engine.v1',
        contractDigest: CLIENT_CONTRACT_DIGEST,
        productVersion: '1.0.0',
        errorContractVersion: '0.9.0',
      }),
    );
    const protocolTransport = new MemoryTransport().handle(
      '/flektor.engine.v1.EngineService/Negotiate',
      () => {
        throw new RpcClientError(
          'FAILED_PRECONDITION',
          'protocol range is incompatible',
          { serverVersion: '1.0.0', serverDigest },
        );
      },
    );

    await expect(
      negotiateSession(new FlektorEngineClient(errorContractTransport)),
    ).rejects.toMatchObject({
      code: 'CONTRACT_INCOMPATIBLE',
      details: { serverVersion: '1.0.0', serverDigest: CLIENT_CONTRACT_DIGEST },
    });
    await expect(
      negotiateSession(new FlektorEngineClient(protocolTransport)),
    ).rejects.toMatchObject({
      code: 'CONTRACT_INCOMPATIBLE',
      details: { serverVersion: '1.0.0', serverDigest },
    });
  });

  it('negotiates embedded readiness with the same policy and preserves capabilities', () => {
    const session = negotiateReadiness({
      contractVersion: '1.0.0',
      capabilities: [
        'embedded',
        'control-grpc',
        'deterministic-feature-decisions-v1',
      ],
      digests: { contractDigest: CLIENT_CONTRACT_DIGEST },
    });

    expect(session).toMatchObject({
      contractVersion: '1.0.0',
      protocolVersion: 1,
      capabilities: [
        'embedded',
        'control-grpc',
        'deterministic-feature-decisions-v1',
      ],
      contractDigest: CLIENT_CONTRACT_DIGEST,
    });
    expect(() =>
      negotiateReadiness({
        contractVersion: '2.0.0',
        capabilities: [],
      }),
    ).toThrow(/Contract incompatible/);
  });
});
