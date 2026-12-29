import { describe, expect, it } from 'bun:test';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { sha256Hex } from '@flektor-io/types';
import {
  DescriptorDigest,
  manifestDigest,
  type OperatorManifest,
  validateManifest,
} from '../index.js';
import {
  PluginPackageManager,
  PluginPackageRegistry,
  pluginPermissionsDigest,
  validatePackage,
} from '../package.js';

describe('canonical descriptor digest', () => {
  it('matches the shared cross-language fixture vectors', () => {
    // Arrange
    const fixture = JSON.parse(
      readFileSync(
        join(
          dirname(fileURLToPath(import.meta.url)),
          '../../../../../../contracts/1.0.0/fixtures/plugin-protocol.json',
        ),
        'utf8',
      ),
    ) as {
      descriptorDigestVectors: {
        descriptors: unknown[];
        canonicalJson: string;
        sha256: string;
      }[];
    };

    // Act
    const results = fixture.descriptorDigestVectors.map((vector) => ({
      canonicalJson: DescriptorDigest.canonicalJson(vector.descriptors),
      sha256: DescriptorDigest.calculate(vector.descriptors),
    }));

    // Assert
    expect(results).toEqual(
      fixture.descriptorDigestVectors.map(({ canonicalJson, sha256 }) => ({
        canonicalJson,
        sha256,
      })),
    );
  });
});
describe('plugin manifest', () => {
  it('rejects incomplete manifests', () => {
    expect(validateManifest({} as never).valid).toBe(false);
  });

  it('validates complete manifests and computes a fingerprint', () => {
    const manifest: OperatorManifest = {
      name: 'acme.orders.fetch',
      version: '1.0.0',
      package: { name: '@acme/orders', version: '1.0.0' },
      inputSchema: { type: 'object' },
      outputSchema: { type: 'object' },
      capabilities: ['network'],
      resourceLimits: { executionMs: 1000 },
    };

    expect(validateManifest(manifest).valid).toBe(true);
    expect(manifestDigest(manifest)).toMatch(/^sha256:[0-9a-f]{64}$/);
  });

  it('verifies package artifacts before selecting an operator backend', () => {
    const bytes = new TextEncoder().encode('plugin');
    const manifest: OperatorManifest = {
      name: 'acme.orders.fetch',
      version: '1.0.0',
      package: { name: '@acme/orders', version: '1.0.0' },
      inputSchema: { type: 'object' },
      outputSchema: { type: 'object' },
      executionModes: ['wasm'],
      compatibleBackends: ['wasmtime'],
    };
    const plugin = {
      manifest: {
        schema: 'flektor.plugin-package/v1' as const,
        packageId: '@acme/orders',
        version: '1.0.0',
        targetTriple: 'wasm32-wasi',
        lane: 'wasm' as const,
        executable: 'plugin.wasm',
        engineCompatibility: '1',
        protocolCompatibility: '1',
        permissions: [],
        operators: [manifest],
        files: { 'plugin.wasm': `sha256:${sha256Hex(bytes)}` },
        provenance: {
          sourceRevision: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
          repository: 'https://github.com/flektor-io/flektor',
          builder: 'flektor-plugin-publication/1',
        },
      },
      files: { 'plugin.wasm': bytes },
    };
    validatePackage(plugin);
    const registry = new PluginPackageRegistry().install(plugin);
    expect(
      registry.select('acme.orders.fetch', {
        mode: 'wasm',
        backend: 'wasmtime',
      }),
    ).toBe(plugin);
    expect(() =>
      validatePackage({
        ...plugin,
        files: { 'plugin.wasm': new TextEncoder().encode('tampered') },
      }),
    ).toThrow();
  });

  it('installs a selected artifact from a verified plugin index', async () => {
    const bytes = new TextEncoder().encode('wasm-artifact');
    const digest = `sha256:${sha256Hex(bytes)}`;
    const operator: OperatorManifest = {
      name: 'acme.orders.fetch',
      version: '1.0.0',
      package: { name: '@acme/orders', version: '1.0.0' },
      inputSchema: { type: 'object' },
      outputSchema: { type: 'object' },
    };
    const plugin = {
      manifest: {
        schema: 'flektor.plugin-package/v1' as const,
        packageId: '@acme/orders',
        version: '1.0.0',
        targetTriple: 'wasm32-wasi',
        lane: 'wasm' as const,
        executable: 'plugin.wasm',
        engineCompatibility: '1',
        protocolCompatibility: '1',
        permissions: [],
        operators: [operator],
        files: { 'plugin.wasm': digest },
        provenance: {
          sourceRevision: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
          repository: 'https://github.com/flektor-io/flektor',
          builder: 'flektor-plugin-publication/1',
        },
      },
      files: { 'plugin.wasm': bytes },
    };
    const index = {
      schema: 'flektor.plugin-index/v1' as const,
      sequence: 1,
      generatedAt: '2026-01-01T00:00:00Z',
      expiresAt: '2027-01-01T00:00:00Z',
      release: '1.0.0',
      sourceRevision: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
      packages: [
        {
          packageId: '@acme/orders',
          version: '1.0.0',
          engineCompatibility: '1',
          protocolCompatibility: '1',
          permissionsHash: pluginPermissionsDigest([]),
          operatorDescriptorsDigest: DescriptorDigest.calculate([operator]),
          artifacts: [
            {
              lane: 'wasm' as const,
              assetName: 'plugin.wasm',
              downloadUrl: 'example.test/plugin.wasm',
              sha256: digest,
              compressedSize: bytes.length,
              unpackedSize: bytes.length,
            },
          ],
        },
      ],
    };
    const manager = new PluginPackageManager({
      fetcher: async () => bytes,
      decoder: async () => plugin,
    });
    await expect(
      manager.install({ index, packageId: '@acme/orders', lane: 'wasm' }),
    ).resolves.toBe(plugin);
    expect(manager.registry.get('@acme/orders', '1.0.0')).toBe(plugin);
  });
});
