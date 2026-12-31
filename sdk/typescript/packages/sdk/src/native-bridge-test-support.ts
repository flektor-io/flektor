import { createHash } from 'node:crypto';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { resolve } from 'node:path';
import { brotliCompressSync, constants } from 'node:zlib';
import type { NativeBridge } from './native-bridge.js';
import type { NativeBridgeDependencies } from './native-host.js';
import {
  NATIVE_BRIDGE_ABI_VERSION,
  NATIVE_BRIDGE_ABI_MINOR,
  NATIVE_BRIDGE_ARCHIVE_MANIFEST_SCHEMA_VERSION,
  NATIVE_BRIDGE_ARTIFACT_CAPABILITIES,
  NATIVE_BRIDGE_ARTIFACT_PROFILE,
  NATIVE_BRIDGE_CONTRACT_VERSION,
  NATIVE_BRIDGE_ID,
  NATIVE_BRIDGE_MANIFEST_SCHEMA_VERSION,
  NATIVE_BRIDGE_PROFILES,
  NATIVE_BRIDGE_SUPPORTED_TARGETS,
  libraryFileName,
  processHostFileName,
  selectBridgeLibrary,
} from './native-host-package.js';

export const TARGET = NATIVE_BRIDGE_SUPPORTED_TARGETS[0];
export const REVISION = 'abcdef0123456789';

export function cleanupRoots(roots: string[]): void {
  for (const root of roots.splice(0))
    rmSync(root, { recursive: true, force: true });
}

export type PackageOverrides = {
  target?: string;
  checksum?: string;
  manifest?: Record<string, unknown>;
  skipLibrary?: boolean;
};

export function createPackage(
  overrides: PackageOverrides = {},
  roots: string[],
): string {
  const root = mkdtempSync(resolve(tmpdir(), 'flektor-bridge-test-'));
  roots.push(root);
  const target = overrides.target ?? TARGET;
  const profiles = NATIVE_BRIDGE_PROFILES;
  const bytes = Buffer.from('bridge-library-test-binary');
  const processHost = Buffer.from('process-host-test-binary');
  const libraryHash = createHash('sha256').update(bytes).digest('hex');
  const processHostHash = createHash('sha256')
    .update(processHost)
    .digest('hex');
  const assetRoot = resolve(root, 'bin');
  const payloadRoot = resolve(root, 'native-host');
  mkdirSync(assetRoot, { recursive: true });
  mkdirSync(resolve(payloadRoot, 'payload', target), { recursive: true });
  const identity = {
    schemaVersion: NATIVE_BRIDGE_ARCHIVE_MANIFEST_SCHEMA_VERSION,
    bridge: NATIVE_BRIDGE_ID,
    sdkVersion: '1.0.0',
    runtimeVersion: '1.0.0',
    sourceRevision: REVISION,
    contractVersion: NATIVE_BRIDGE_CONTRACT_VERSION,
    abiVersion: NATIVE_BRIDGE_ABI_VERSION,
    abiMinor: NATIVE_BRIDGE_ABI_MINOR,
    target,
    profile: NATIVE_BRIDGE_ARTIFACT_PROFILE,
    artifactProfile: NATIVE_BRIDGE_ARTIFACT_PROFILE,
    capabilities: NATIVE_BRIDGE_ARTIFACT_CAPABILITIES,
    artifactCapabilities: NATIVE_BRIDGE_ARTIFACT_CAPABILITIES,
    library: libraryFileName(target),
    libraryBytes: bytes.byteLength,
    librarySha256: libraryHash,
    artifactProcessHost: processHostFileName(target),
    artifactProcessHostBytes: processHost.byteLength,
    artifactProcessHostSha256: processHostHash,
    artifactProcessHostProtocol: 'flektor.loopback-host.v1',
    artifactProcessHostVersion: '1',
  };
  const provenance = {
    sourceRevision: REVISION,
    target,
    profile: NATIVE_BRIDGE_ARTIFACT_PROFILE,
  };
  const compress = (filename: string, input: Buffer) => {
    const compressed = brotliCompressSync(input, {
      params: {
        [constants.BROTLI_PARAM_QUALITY]: 11,
        [constants.BROTLI_PARAM_LGWIN]: 24,
      },
    });
    const file = `payload/${target}/${filename}.br`;
    writeFileSync(resolve(payloadRoot, file), compressed);
    return {
      file,
      bytes: compressed.byteLength,
      sha256: createHash('sha256').update(compressed).digest('hex'),
      uncompressedBytes: input.byteLength,
      uncompressedSha256: createHash('sha256').update(input).digest('hex'),
    };
  };
  const writeMetadata = (filename: string, input: Buffer) => {
    const file = `payload/${target}/${filename}`;
    writeFileSync(resolve(payloadRoot, file), input);
    return {
      file,
      bytes: input.byteLength,
      sha256: createHash('sha256').update(input).digest('hex'),
    };
  };
  const bridgeManifestBytes = Buffer.from(JSON.stringify(identity));
  const provenanceBytes = Buffer.from(JSON.stringify(provenance));
  const payload = {
    library: compress(identity.library, bytes),
    processHost: compress(identity.artifactProcessHost, processHost),
    bridgeManifest: writeMetadata('bridge-manifest.json', bridgeManifestBytes),
    provenance: writeMetadata('provenance.json', provenanceBytes),
  };
  writeFileSync(
    resolve(assetRoot, 'manifest.json'),
    JSON.stringify({
      schemaVersion: NATIVE_BRIDGE_MANIFEST_SCHEMA_VERSION,
      bridge: NATIVE_BRIDGE_ID,
      sdkVersion: '1.0.0',
      compatibleSdkMajor: 1,
      contractVersion: NATIVE_BRIDGE_CONTRACT_VERSION,
      abiVersion: NATIVE_BRIDGE_ABI_VERSION,
      abiMinor: NATIVE_BRIDGE_ABI_MINOR,
      supportedTargets: [target],
      profiles,
      entries:
        overrides.skipLibrary === true
          ? []
          : profiles.map((profile) => ({
              target,
              profile,
              artifactProfile: NATIVE_BRIDGE_ARTIFACT_PROFILE,
              payload: {
                ...payload,
                library: {
                  ...payload.library,
                  sha256: overrides.checksum ?? payload.library.sha256,
                },
              },
              sourceRevision: REVISION,
              runtimeVersion: '1.0.0',
              library: identity.library,
              libraryBytes: identity.libraryBytes,
              librarySha256: identity.librarySha256,
              artifactCapabilities: NATIVE_BRIDGE_ARTIFACT_CAPABILITIES,
              artifactProcessHost: identity.artifactProcessHost,
              artifactProcessHostBytes: identity.artifactProcessHostBytes,
              artifactProcessHostSha256: identity.artifactProcessHostSha256,
              artifactProcessHostProtocol: identity.artifactProcessHostProtocol,
              artifactProcessHostVersion: identity.artifactProcessHostVersion,
              ...(profile === 'runtime' || profile === 'service'
                ? {
                    processHost: processHostFileName(target),
                    processHostBytes: processHost.byteLength,
                    processHostSha256: processHostHash,
                    processHostProtocol: 'flektor.loopback-host.v1',
                    processHostVersion: '1',
                  }
                : {}),
              capabilities:
                profile === 'testing'
                  ? [
                      'graph',
                      'code',
                      'component-manager',
                      'postgres',
                      'workflow-circuit-breaker-control',
                      'testing-session',
                    ]
                  : profile === 'service'
                    ? [
                        'graph',
                        'code',
                        'component-manager',
                        'postgres',
                        'workflow-circuit-breaker-control',
                        'http',
                        'adapter-http-ingress',
                        'cache-redis',
                        'data-validation',
                        'decision-table',
                        'decimal',
                        'telemetry-otlp',
                        'adapter-audit',
                        'adapter-vault',
                        'adapter-oidc',
                        'adapter-s3',
                        'adapter-redis',
                      ]
                    : [
                        'graph',
                        'code',
                        'component-manager',
                        'postgres',
                        'workflow-circuit-breaker-control',
                      ],
            })),
      ...overrides.manifest,
    }),
  );
  return assetRoot;
}

export function dependencies(
  bridge: NativeBridge,
  roots: string[],
  root?: string,
): NativeBridgeDependencies {
  const packageRoot = root ?? createPackage({}, roots);
  return {
    assetRoot: packageRoot,
    target: TARGET,
    sdkVersion: '1.0.0',
    loadBridge: () => bridge,
    prepareRuntime: async (_bootstrap, _signal, profile = 'runtime') => ({
      ...selectBridgeLibrary(packageRoot, TARGET, '1.0.0', profile),
      library: resolve(packageRoot, 'fake-native-bridge'),
    }),
  };
}
