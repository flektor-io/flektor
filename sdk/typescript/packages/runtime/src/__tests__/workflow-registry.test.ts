import { expect, test } from 'bun:test';
import { unlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createPortCallContext, type JsonObject } from '@flektor-io/contracts';
import { FileExecutionStore } from '../local.js';

function record(
  version: string,
  digest: string,
  environment = 'prod',
  versionTag: string | null = version === '1.0.0' ? 'deployment' : null,
): JsonObject {
  return {
    schemaVersion: 1,
    registration: {
      scope: {
        organizationId: 'org',
        projectId: 'project',
        environment,
      },
      definitionId: 'orders',
      version,
      artifact: { digest },
      versionTag,
    },
  };
}

test('file execution store persists workflow registry records across instances', async () => {
  // Arrange
  const path = join(tmpdir(), `flektor-registry-${crypto.randomUUID()}.json`);
  const context = createPortCallContext();
  try {
    const first = new FileExecutionStore({ path });
    const created = await first.registerWorkflow(
      context,
      record('1.0.0', 'sha256:first'),
    );
    const duplicate = await first.registerWorkflow(
      context,
      record('1.0.0', 'sha256:first'),
    );
    const second = new FileExecutionStore({ path });
    const restored = await second.lookupWorkflow(
      context,
      { organizationId: 'org', projectId: 'project', environment: 'prod' },
      'orders',
      'latest',
    );

    // Act
    const registryOutcomes = [created.outcome, duplicate.outcome];

    // Assert
    expect(registryOutcomes).toEqual(['Created', 'Deduplicated']);
    expect(restored?.registration).toEqual(
      expect.objectContaining({ version: '1.0.0' }),
    );
  } finally {
    await unlink(path).catch(() => undefined);
  }
});

test('same-owner registration deduplicates and binds another selector tag', async () => {
  // Arrange
  const path = join(tmpdir(), `flektor-registry-${crypto.randomUUID()}.json`);
  const context = createPortCallContext();
  try {
    const store = new FileExecutionStore({ path });
    await store.registerWorkflow(context, record('1.0.0', 'sha256:first'));
    const alias = record('1.0.0', 'sha256:first', 'prod', 'canary');

    // Act
    const decision = await store.registerWorkflow(context, alias);
    const resolved = await store.lookupWorkflow(
      context,
      { organizationId: 'org', projectId: 'project', environment: 'prod' },
      'orders',
      { tag: 'canary' },
    );

    // Assert
    expect(decision.outcome).toBe('Deduplicated');
    expect(resolved?.registration).toEqual(
      expect.objectContaining({
        version: '1.0.0',
        artifact: { digest: 'sha256:first' },
      }),
    );
  } finally {
    await unlink(path).catch(() => undefined);
  }
});

test('file execution store rejects changed content at the same workflow identity', async () => {
  // Arrange
  const path = join(tmpdir(), `flektor-registry-${crypto.randomUUID()}.json`);
  const context = createPortCallContext();
  try {
    const store = new FileExecutionStore({ path });
    await store.registerWorkflow(context, record('1.0.0', 'sha256:first'));
    const changed = record('1.0.0', 'sha256:second', 'prod', null);

    // Act
    const result = store.registerWorkflow(context, changed);

    // Assert
    await expect(result).rejects.toThrow('conflicts');
    const latest = await store.lookupWorkflow(
      context,
      { organizationId: 'org', projectId: 'project', environment: 'prod' },
      'orders',
      'latest',
    );
    expect(latest?.registration).toEqual(
      expect.objectContaining({
        version: '1.0.0',
        artifact: { digest: 'sha256:first' },
      }),
    );
  } finally {
    await unlink(path).catch(() => undefined);
  }
});

test('registry rejects another owner at the same identity even when the digest matches', async () => {
  // Arrange
  const path = join(tmpdir(), `flektor-registry-${crypto.randomUUID()}.json`);
  const context = createPortCallContext();
  try {
    const store = new FileExecutionStore({ path });
    await store.registerWorkflow(context, record('1.0.0', 'sha256:first'));
    const otherOwner = record('1.0.0', 'sha256:first');
    const registration = otherOwner.registration as JsonObject;
    registration.ownerKey = 'code';

    // Act
    const result = store.registerWorkflow(context, otherOwner);

    // Assert
    await expect(result).rejects.toThrow('conflicts');
    const latest = await store.lookupWorkflow(
      context,
      { organizationId: 'org', projectId: 'project', environment: 'prod' },
      'orders',
      'latest',
    );
    expect(latest?.registration).toEqual(
      expect.objectContaining({
        version: '1.0.0',
        artifact: { digest: 'sha256:first' },
      }),
    );
  } finally {
    await unlink(path).catch(() => undefined);
  }
});
