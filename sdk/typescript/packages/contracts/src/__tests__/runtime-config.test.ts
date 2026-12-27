import { expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import {
  createRuntimeConfigSnapshot,
  RuntimeConfigError,
  RuntimeConfigManager,
  runtimeConfigSchema,
} from '../runtime-config.js';

test('runtime config schema matches the versioned contract exactly', () => {
  // Arrange
  const contractPath = resolve(
    import.meta.dir,
    '../../../../../../contracts/1.0.0/schemas/runtime-config.schema.json',
  );
  const contractSchema = JSON.parse(readFileSync(contractPath, 'utf8'));

  // Act
  const matches = runtimeConfigSchema;

  // Assert
  expect(matches).toEqual(contractSchema);
});

test('runtime config manager accepts the shared canonical snapshot fixture', () => {
  // Arrange
  const fixturePath = resolve(
    import.meta.dir,
    '../../../../../../contracts/1.0.0/fixtures/runtime-config.snapshot.json',
  );
  const fixture = JSON.parse(readFileSync(fixturePath, 'utf8'));

  // Act
  const manager = RuntimeConfigManager.fromSnapshot(fixture);

  // Assert
  expect(manager.values).toEqual(fixture.values);
});

test('runtime config fingerprints are deterministic and validated', () => {
  // Arrange
  const first = createRuntimeConfigSnapshot('one', {
    worker: { concurrency: 2 },
    limits: {},
  });
  const second = createRuntimeConfigSnapshot('one', {
    limits: {},
    worker: { concurrency: 2 },
  });

  // Act
  const tampered = () =>
    RuntimeConfigManager.fromSnapshot({
      ...first,
      fingerprint: 'sha256:invalid',
    });

  // Assert
  expect(first.fingerprint).toBe(second.fingerprint);
  expect(tampered).toThrow(RuntimeConfigError);
});

test('runtime config applies dynamic updates and reloads from the provider', async () => {
  // Arrange
  let current = createRuntimeConfigSnapshot('one', {
    worker: { concurrency: 2, ownerId: 'worker' },
  });
  const manager = await RuntimeConfigManager.fromProvider({
    load: async () => current,
  });

  // Act
  const applied = manager.apply(
    createRuntimeConfigSnapshot('two', {
      worker: { concurrency: 8, ownerId: 'worker' },
    }),
  );
  current = createRuntimeConfigSnapshot('three', {
    worker: { concurrency: 32, ownerId: 'worker' },
  });
  const reloaded = await manager.reload();

  // Assert
  expect(applied).toBe(true);
  expect(reloaded).toBe(true);
  expect(manager.values.worker).toEqual({ concurrency: 32, ownerId: 'worker' });
  expect(manager.status.successfulReloads).toBe(2);
});

test('startup-only change applies dynamic keys and reports pending restart', () => {
  // Arrange
  const manager = RuntimeConfigManager.fromValues({
    worker: { concurrency: 2, ownerId: 'worker' },
  });

  // Act
  const changed = manager.apply(
    createRuntimeConfigSnapshot('two', {
      worker: { concurrency: 16, ownerId: 'other' },
    }),
  );

  // Assert
  expect(changed).toBe(true);
  expect(manager.values.worker).toEqual({ concurrency: 16, ownerId: 'worker' });
  expect(manager.status.pendingRestart).toEqual(['worker.ownerId']);
  expect(manager.status.desiredRevision).toBe('two');
  expect(manager.status.rejectedReloads).toBe(0);
  expect(manager.snapshot.fingerprint).toBe(
    createRuntimeConfigSnapshot('x', manager.values).fingerprint,
  );
});

test('pending restart is cleared when the snapshot returns to the active values', () => {
  // Arrange
  const manager = RuntimeConfigManager.fromValues({
    worker: { ownerId: 'worker' },
  });
  manager.apply(
    createRuntimeConfigSnapshot('two', { worker: { ownerId: 'other' } }),
  );

  // Act
  const changed = manager.apply(
    createRuntimeConfigSnapshot('three', { worker: { ownerId: 'worker' } }),
  );

  // Assert
  expect(changed).toBe(false);
  expect(manager.status.pendingRestart).toEqual([]);
  expect(manager.status.desiredRevision).toBeUndefined();
});

test('invalid value in one key applies nothing', () => {
  // Arrange
  const manager = RuntimeConfigManager.fromValues({
    worker: { concurrency: 2 },
  });
  const before = manager.snapshot;

  // Act
  const act = () =>
    manager.apply(
      createRuntimeConfigSnapshot('two', {
        worker: { concurrency: 8, ownerId: 'other' },
        workflowCompilerCapacity: 0,
      }),
    );

  // Assert
  expect(act).toThrow(/workflowCompilerCapacity/);
  expect(manager.snapshot).toBe(before);
  expect(manager.status.rejectedReloads).toBe(1);
  expect(manager.status.pendingRestart).toEqual([]);
});

test('runtime config rejects unknown fields and hard-limit violations', () => {
  // Arrange
  const unknown = createRuntimeConfigSnapshot('unknown', {
    worker: { unsupported: true },
  });
  const aboveLimit = createRuntimeConfigSnapshot('limit', {
    worker: { concurrency: 4097 },
  });
  const unknownSpan = createRuntimeConfigSnapshot('span', {
    telemetry: { spans: { unsupported: true } },
  });
  const belowRegistryMinimum = () =>
    RuntimeConfigManager.fromValues({ worker: { claimLeaseMs: 999 } });

  // Act
  const acts = [unknown, aboveLimit, unknownSpan].map(
    (snapshot) => () => RuntimeConfigManager.fromSnapshot(snapshot),
  );

  // Assert
  expect(acts[0]).toThrow(/unknown runtime config field: worker.unsupported/);
  expect(acts[1]).toThrow(/hard limit/);
  expect(acts[2]).toThrow(
    /unknown runtime config field: telemetry.spans.unsupported/,
  );
  expect(belowRegistryMinimum).toThrow(
    /claimLeaseMs is below the minimum 1000/,
  );
});

test('runtime config validates retry delay and telemetry bounds', () => {
  // Arrange
  const values = {
    worker: { deliveryRetryDelayMs: 1 },
    casRetryPolicy: { baseDelayMs: 1, maxDelayMs: 1 },
    telemetry: { spans: { enabled: true, sampleRateBasisPoints: 10_000 } },
  };

  // Act
  const manager = RuntimeConfigManager.fromValues(values);
  const belowRetryMinimum = () =>
    RuntimeConfigManager.fromValues({
      worker: { deliveryRetryDelayMs: 0 },
    });
  const aboveRate = () =>
    RuntimeConfigManager.fromValues({
      telemetry: { spans: { sampleRateBasisPoints: 10_001 } },
    });

  // Assert
  expect(manager.values).toEqual(values);
  expect(belowRetryMinimum).toThrow(
    /deliveryRetryDelayMs is below the minimum 1/,
  );
  expect(aboveRate).toThrow(/sampleRateBasisPoints exceeds hard limit 10000/);
});

test('ts runtime config declares telemetry', () => {
  // Arrange
  const values = runtimeConfigSchema.properties.values.properties;

  // Act
  const spans = values.telemetry.properties.spans.properties;

  // Assert
  expect(spans.enabled['x-flektor-mutability']).toBe('dynamic');
  expect(spans.sampleRateBasisPoints).toMatchObject({
    minimum: 0,
    maximum: 10_000,
    'x-flektor-mutability': 'dynamic',
  });
});

test('runtime config declares and validates observability bounds', () => {
  // Arrange
  const values = runtimeConfigSchema.properties.values.properties;

  // Act
  const valid = RuntimeConfigManager.fromValues({
    observability: { maxWorkflowLabels: 4096, sinkTimeoutMs: 60_000 },
  });
  const invalidLabels = () =>
    RuntimeConfigManager.fromValues({
      observability: { maxWorkflowLabels: 4097, sinkTimeoutMs: 5000 },
    });
  const invalidTimeout = () =>
    RuntimeConfigManager.fromValues({
      observability: { maxWorkflowLabels: 256, sinkTimeoutMs: 9 },
    });
  const policy = values.observability.properties;

  // Assert
  expect(valid.values.observability).toEqual({
    maxWorkflowLabels: 4096,
    sinkTimeoutMs: 60_000,
  });
  expect(invalidLabels).toThrow(/hard limit 4096/);
  expect(invalidTimeout).toThrow(/below the minimum 10/);
  expect(policy.maxWorkflowLabels).toMatchObject({
    minimum: 1,
    maximum: 4096,
    'x-flektor-mutability': 'startupOnly',
  });
  expect(policy.sinkTimeoutMs).toMatchObject({
    minimum: 10,
    maximum: 60_000,
    'x-flektor-mutability': 'startupOnly',
  });
});

test('visibility runtime config enforces bounds and reports startup-only changes', () => {
  // Arrange
  const manager = RuntimeConfigManager.fromValues({
    visibility: {
      enabled: false,
      lagThresholdMs: 30_000,
      rebuildRatePerSecond: 100,
      maxAttributes: 16,
      maxAttributeBytes: 256,
      maxCardinality: 1_000,
    },
  });

  // Act
  const changed = manager.apply(
    createRuntimeConfigSnapshot('visibility-enabled', {
      visibility: {
        enabled: true,
        lagThresholdMs: 30_000,
        rebuildRatePerSecond: 100,
        maxAttributes: 16,
        maxAttributeBytes: 256,
        maxCardinality: 10,
      },
    }),
  );
  const outOfRange = () =>
    RuntimeConfigManager.fromValues({ visibility: { maxCardinality: 1_001 } });

  // Assert
  expect(changed).toBe(false);
  expect(manager.values.visibility).toEqual({
    enabled: false,
    lagThresholdMs: 30_000,
    rebuildRatePerSecond: 100,
    maxAttributes: 16,
    maxAttributeBytes: 256,
    maxCardinality: 1_000,
  });
  expect(manager.status.pendingRestart).toEqual([
    'visibility.enabled',
    'visibility.maxCardinality',
  ]);
  expect(outOfRange).toThrow(/visibility.maxCardinality/);
  expect(
    runtimeConfigSchema.properties.values.properties.visibility.properties
      .maxCardinality,
  ).toMatchObject({ minimum: 1, maximum: 1_000 });
});

test('dataframe thread ceiling is bounded and startup-only', () => {
  // Arrange
  const valid = RuntimeConfigManager.fromValues({
    connectors: { 'flektor-dataframe': { maxThreads: 128 } },
  });
  const invalid = () =>
    RuntimeConfigManager.fromValues({
      connectors: { 'flektor-dataframe': { maxThreads: 257 } },
    });

  // Act
  const changed = valid.apply(
    createRuntimeConfigSnapshot('dataframe-thread-ceiling', {
      connectors: { 'flektor-dataframe': { maxThreads: 64 } },
    }),
  );

  // Assert
  expect(changed).toBe(false);
  expect(valid.status.pendingRestart).toEqual([
    'connectors.flektor-dataframe.maxThreads',
  ]);
  expect(invalid).toThrow(/connectors.flektor-dataframe.maxThreads/);
  expect(
    runtimeConfigSchema.properties.values.properties.connectors.properties[
      'flektor-dataframe'
    ].properties.maxThreads,
  ).toMatchObject({
    minimum: 1,
    maximum: 256,
    'x-flektor-mutability': 'startupOnly',
  });
});
