import { describe, expect, it } from 'bun:test';
import { canonicalBytes, sha256Hex } from '@flektor-io/types';
import {
  Code,
  ConnectError,
  createRouterTransport,
  type Transport,
} from '@connectrpc/connect';
import { EngineService } from '../../.generated/proto/contracts/1.0.0/proto/flektor_engine_v1_pb.js';
import featureDecisionFixture from '../../../../../../contracts/1.0.0/fixtures/feature-decision-snapshot.json' with {
  type: 'json',
};
import {
  FlektorControlClient,
  FlektorEngineClient,
  MemoryTransport,
  ConnectRpcTransport,
  RetryingRpcTransport,
  RpcClientError,
  EMPTY_FEATURE_DECISION_SNAPSHOT,
  startExecutionWire,
  validateFeatureDecisionSnapshot,
} from '../index.js';

const getInfoPath = '/flektor.control.v1.ControlService/GetInfo';
const startExecutionPath = '/flektor.control.v1.ControlService/StartExecution';
const testScope = {
  organization: 'test-org',
  project: 'default',
  environment: 'test',
} as const;

describe('retrying RPC transport', () => {
  it('maps opt-in node output capture and omits the default', () => {
    // Arrange
    const request = {
      scope: {
        organization: 'test-org',
        project: 'default',
        environment: 'test',
      },
      input: {},
      featureDecisionCatalogDigest:
        'sha256:ad689c6b4befef9f813477235c622932bb2455720dad9542d311a66dded98055',
      featureDecisionSnapshot: EMPTY_FEATURE_DECISION_SNAPSHOT,
      workflowId: 'orders',
      workflowVersionTag: 'production',
    };

    // Act
    const enabled = startExecutionWire({
      ...request,
      includeNodeOutputs: true,
    });
    const defaulted = startExecutionWire(request);

    // Assert
    expect(enabled.include_node_outputs).toBe(true);
    expect(enabled.registered_workflow_version_tag).toBe('production');
    expect(defaulted).not.toHaveProperty('include_node_outputs');
  });

  it('validates the required deterministic feature decision snapshot', () => {
    expect(
      validateFeatureDecisionSnapshot(EMPTY_FEATURE_DECISION_SNAPSHOT),
    ).toEqual(EMPTY_FEATURE_DECISION_SNAPSHOT);
    expect(() =>
      startExecutionWire({
        scope: {
          organization: 'test-org',
          project: 'default',
          environment: 'test',
        },
        input: {},
        featureDecisionCatalogDigest:
          'sha256:ad689c6b4befef9f813477235c622932bb2455720dad9542d311a66dded98055',
        featureDecisionSnapshot: {
          ...EMPTY_FEATURE_DECISION_SNAPSHOT,
          fingerprint:
            'sha256:0000000000000000000000000000000000000000000000000000000000000000',
        },
      }),
    ).toThrow('snapshot fingerprint');
  });

  it('matches the shared Rust and TypeScript canonical snapshot fixture', () => {
    const snapshot = validateFeatureDecisionSnapshot(
      featureDecisionFixture.snapshot,
    );
    const { fingerprint, ...fingerprintInput } = snapshot;
    const canonicalSnapshot = new TextDecoder().decode(
      canonicalBytes(
        snapshot as unknown as import('@flektor-io/types').JsonValue,
      ),
    );
    const canonicalFingerprintInput = new TextDecoder().decode(
      canonicalBytes(
        fingerprintInput as unknown as import('@flektor-io/types').JsonValue,
      ),
    );

    expect(canonicalSnapshot).toBe(
      featureDecisionFixture.canonicalSnapshotUtf8,
    );
    expect(canonicalFingerprintInput).toBe(
      featureDecisionFixture.fingerprintInputCanonicalUtf8,
    );
    expect(
      `sha256:${sha256Hex(
        canonicalBytes(
          fingerprintInput as unknown as import('@flektor-io/types').JsonValue,
        ),
      )}`,
    ).toBe(fingerprint);
  });

  it('normalizes producer order and rejects unsupported or unsafe decision values', () => {
    const reordered = {
      ...featureDecisionFixture.snapshot,
      decisions: [...featureDecisionFixture.snapshot.decisions].reverse(),
    };
    const normalized = validateFeatureDecisionSnapshot(reordered);
    const unsupported = {
      ...EMPTY_FEATURE_DECISION_SNAPSHOT,
      decisions: [{ key: 'feature.enabled', type: 'unknown', value: true }],
    };
    const unsafeNestedInteger = {
      ...EMPTY_FEATURE_DECISION_SNAPSHOT,
      decisions: [
        {
          key: 'feature.settings',
          type: 'object',
          value: { nested: 9_007_199_254_740_992 },
        },
      ],
    };

    expect(normalized.decisions[0]?.key).toBe('checkout.fast-path');
    expect(() =>
      validateFeatureDecisionSnapshot(
        unsupported as unknown as typeof EMPTY_FEATURE_DECISION_SNAPSHOT,
      ),
    ).toThrow('decision type is unsupported');
    expect(() =>
      validateFeatureDecisionSnapshot(
        unsafeNestedInteger as unknown as typeof EMPTY_FEATURE_DECISION_SNAPSHOT,
      ),
    ).toThrow('safe-integer limit');
  });

  it('applies deterministic exponential backoff without jitter', async () => {
    // Arrange
    const transport = new MemoryTransport();
    let attempts = 0;
    transport.handle(getInfoPath, () => {
      attempts += 1;
      if (attempts < 3)
        throw new RpcClientError('DEADLINE_EXPIRED', 'temporary');
      return { version: '1' };
    });
    const waits: number[] = [];
    const retry = new RetryingRpcTransport(transport, {
      policy: {
        baseDelayMs: 10,
        maxDelayMs: 100,
        jitter: 'none',
      },
      clock: {
        now: () => 0,
        wait: async (delayMs) => {
          waits.push(delayMs);
        },
      },
    });

    // Act
    const result = await new FlektorControlClient(retry).getInfo({
      scope: testScope,
    });

    // Assert
    expect(result).toEqual({ version: '1' });
    expect(attempts).toBe(3);
    expect(waits).toEqual([10, 20]);
  });

  it('uses Retry-After details as the bounded delay override', async () => {
    // Arrange
    const transport = new MemoryTransport();
    let attempts = 0;
    transport.handle(getInfoPath, () => {
      attempts += 1;
      if (attempts === 1)
        throw new RpcClientError('DEADLINE_EXPIRED', 'temporary', {
          retryAfterMs: 55,
        });
      return { version: '1' };
    });
    const waits: number[] = [];
    const retry = new RetryingRpcTransport(transport, {
      policy: { baseDelayMs: 10, maxDelayMs: 100, jitter: 'none' },
      clock: {
        now: () => 0,
        wait: async (delayMs) => {
          waits.push(delayMs);
        },
      },
    });

    // Act
    await new FlektorControlClient(retry).getInfo({ scope: testScope });

    // Assert
    expect(waits).toEqual([55]);
  });

  it('does not infer retryability from a Connect transport status', async () => {
    // Arrange
    let attempts = 0;
    const transport = createRouterTransport(({ service }) =>
      service(EngineService, {
        health() {
          attempts += 1;
          if (attempts === 1)
            throw new ConnectError('temporary', Code.Unavailable);
          return { protocol: 'flektor.engine.v1', version: 'v1', status: 'ok' };
        },
      }),
    );

    const client = new FlektorEngineClient(
      new ConnectRpcTransport(transport, {
        retry: { maxAttempts: 2, baseDelayMs: 0, jitter: 'none' },
      }),
    );

    // Act
    await expect(client.health()).rejects.toMatchObject({ code: '14' });

    // Assert
    expect(attempts).toBe(1);
  });

  it('marks local method failures as not sent and transport failures as uncertain', async () => {
    // Arrange
    let attempts = 0;
    const transport = {
      unary: async () => {
        attempts += 1;
        throw new TypeError(
          'fetch https://user:password@host/path?token=private',
        );
      },
      stream: async function* () {},
    } as unknown as Transport;
    const client = new ConnectRpcTransport(transport);

    // Act
    const localFailure = await client
      .unary('/flektor.control.v1.ControlService/Missing', {})
      .then(
        () => undefined,
        (error: unknown) => error,
      );
    const transportFailure = await client.unary(getInfoPath, {}).then(
      () => undefined,
      (error: unknown) => error,
    );

    // Assert
    expect(localFailure).toMatchObject({
      deliveryState: 'not_sent',
    });
    expect(transportFailure).toMatchObject({
      deliveryState: 'outcome_unknown',
      message: 'RPC transport failed; delivery outcome is unknown',
      details: undefined,
    });
    expect(attempts).toBe(1);
  });

  it('does not repeat an uncertain mutation without its idempotency identity', async () => {
    // Arrange
    const base = new MemoryTransport();
    let attempts = 0;
    base.handle(startExecutionPath, () => {
      attempts += 1;
      throw new RpcClientError(
        'DEADLINE_EXPIRED',
        'response lost after dispatch',
        undefined,
        undefined,
        'outcome_unknown',
      );
    });
    const retry = new RetryingRpcTransport(base, {
      clock: { now: () => 0, wait: async () => {} },
    });

    // Act
    const result = retry.unary(startExecutionPath, { input: {} });

    // Assert
    await expect(result).rejects.toMatchObject({
      code: 'DEADLINE_EXPIRED',
      deliveryState: 'outcome_unknown',
    });
    expect(attempts).toBe(1);
  });

  it('does not trust retryable flags for an unknown error code', async () => {
    // Arrange
    const transport = new MemoryTransport();
    let attempts = 0;
    transport.handle(getInfoPath, () => {
      attempts += 1;
      throw new RpcClientError(
        'PROVIDER_TIMEOUT',
        'UNAVAILABLE: temporary timeout',
        {
          retryable: true,
        },
      );
    });
    const retry = new RetryingRpcTransport(transport, {
      clock: { now: () => 0, wait: async () => {} },
    });

    // Act
    await expect(
      new FlektorControlClient(retry).getInfo({ scope: testScope }),
    ).rejects.toMatchObject({ code: 'PROVIDER_TIMEOUT' });

    // Assert
    expect(attempts).toBe(1);
  });

  it('uses the scoped catalog entry for retry classification', async () => {
    // Arrange
    let calls = 0;
    const base = new MemoryTransport();
    base.handle(getInfoPath, () => {
      calls += 1;
      throw Object.assign(new Error('temporary'), {
        code: 'DEADLINE_EXPIRED',
        scope: 'engine',
        retryable: true,
      });
    });
    const retrying = new RetryingRpcTransport(base, {
      policy: { maxAttempts: 3, baseDelayMs: 0, maxDelayMs: 0, jitter: 'none' },
      random: () => 0,
    });

    // Act
    await expect(retrying.unary(getInfoPath, {})).rejects.toMatchObject({
      code: 'DEADLINE_EXPIRED',
      scope: 'engine',
    });

    // Assert
    expect(calls).toBe(1);
  });

  it('requires a semantic key before retrying receipt operations', async () => {
    // Arrange
    const transport = new MemoryTransport();
    let attempts = 0;
    transport.handle(startExecutionPath, () => {
      attempts += 1;
      throw new RpcClientError('DEADLINE_EXPIRED', 'temporary');
    });
    const retry = new RetryingRpcTransport(transport, {
      policy: { maxAttempts: 2, jitter: 'none' },
      clock: { now: () => 0, wait: async () => {} },
    });
    const client = new FlektorControlClient(retry);

    // Act
    await expect(
      client.startExecution({
        scope: {
          organization: 'test-org',
          project: 'default',
          environment: 'test',
        },
        workflow: { apiVersion: '1.0.0' },
        input: {},
        featureDecisionCatalogDigest:
          'sha256:ad689c6b4befef9f813477235c622932bb2455720dad9542d311a66dded98055',
        featureDecisionSnapshot: EMPTY_FEATURE_DECISION_SNAPSHOT,
      }),
    ).rejects.toMatchObject({ code: 'DEADLINE_EXPIRED' });
    expect(attempts).toBe(1);

    await expect(
      client.startExecution({
        scope: {
          organization: 'test-org',
          project: 'default',
          environment: 'test',
        },
        workflow: { apiVersion: '1.0.0' },
        input: {},
        featureDecisionCatalogDigest:
          'sha256:ad689c6b4befef9f813477235c622932bb2455720dad9542d311a66dded98055',
        featureDecisionSnapshot: EMPTY_FEATURE_DECISION_SNAPSHOT,
        idempotencyKey: 'request-1',
      }),
    ).rejects.toMatchObject({ code: 'DEADLINE_EXPIRED' });

    // Assert
    expect(attempts).toBe(3);
  });

  it('stops before another attempt when the signal is aborted', async () => {
    // Arrange
    const transport = new MemoryTransport();
    let attempts = 0;
    transport.handle(getInfoPath, () => {
      attempts += 1;
      throw new RpcClientError('DEADLINE_EXPIRED', 'temporary');
    });
    const controller = new AbortController();
    const retry = new RetryingRpcTransport(transport, {
      clock: {
        now: () => 0,
        wait: async () => {
          controller.abort();
        },
      },
    });

    // Act
    await expect(
      new FlektorControlClient(retry).getInfo(
        { scope: testScope },
        { signal: controller.signal },
      ),
    ).rejects.toMatchObject({ code: 'CANCELLED' });

    // Assert
    expect(attempts).toBe(1);
  });

  it('stops before another attempt when the deadline expires', async () => {
    // Arrange
    const transport = new MemoryTransport();
    let now = 0;
    transport.handle(getInfoPath, () => {
      throw new RpcClientError('DEADLINE_EXPIRED', 'temporary');
    });
    const retry = new RetryingRpcTransport(transport, {
      policy: { jitter: 'none', baseDelayMs: 100, maxDelayMs: 100 },
      clock: {
        now: () => now,
        wait: async () => {
          now = 20;
        },
      },
    });

    // Act
    await expect(
      new FlektorControlClient(retry).getInfo(
        { scope: testScope },
        { deadline: new Date(10) },
      ),
    ).rejects.toMatchObject({ code: 'DEADLINE_EXCEEDED' });

    // Assert
    expect(now).toBe(0);
  });

  it('keeps full jitter bounded by the computed exponential delay', async () => {
    // Arrange
    const delays: number[] = [];
    const randomValues = [0, 0.5, 1];
    let randomIndex = 0;
    const transport = new MemoryTransport();
    transport.handle(getInfoPath, () => {
      throw new RpcClientError('DEADLINE_EXPIRED', 'temporary');
    });
    const retry = new RetryingRpcTransport(transport, {
      policy: { maxAttempts: 4, baseDelayMs: 100, maxDelayMs: 100 },
      random: () => randomValues[randomIndex++] ?? 0,
      clock: {
        now: () => 0,
        wait: async (delayMs) => {
          delays.push(delayMs);
        },
      },
    });

    // Act
    await expect(
      new FlektorControlClient(retry).getInfo({ scope: testScope }),
    ).rejects.toMatchObject({ code: 'DEADLINE_EXPIRED' });

    // Assert
    expect(delays).toEqual([0, 50, 100]);
  });
});
