import { createHash } from 'node:crypto';
import {
  existsSync,
  mkdirSync,
  readFileSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { dirname, resolve } from 'node:path';
import { afterEach, expect, test } from 'bun:test';
import { FlektorError } from '@flektor-io/core';
import {
  createPackage,
  cleanupRoots,
  REVISION,
  TARGET,
} from './native-bridge-test-support.js';
import {
  NATIVE_BRIDGE_ARTIFACT_CAPABILITIES,
  NATIVE_BRIDGE_ARTIFACT_PROFILE,
  NATIVE_BRIDGE_ABI_MINOR,
  NATIVE_BRIDGE_ABI_VERSION,
  NATIVE_BRIDGE_MANIFEST_SCHEMA_VERSION,
  NATIVE_BRIDGE_PROFILES,
  libraryFileName,
  processHostFileName,
} from './native-host-package.js';
import {
  prepareBridgeLibrary,
  type RuntimeAssetDependencies,
} from './native-runtime.js';

const testRoots: string[] = [];

function createIsolatedPackage(): string {
  return createPackage({}, testRoots);
}

afterEach(() => cleanupRoots(testRoots));

function stagedArchiveSources(
  directory: string,
): NonNullable<RuntimeAssetDependencies['archiveSources']> {
  return [async (entry) => {
    const archive = resolve(directory, entry.asset);
    return existsSync(archive) ? readFileSync(archive) : undefined;
  }];
}

function prepareIsolatedBridgeLibrary(
  dependencies: RuntimeAssetDependencies,
  bootstrap: Parameters<typeof prepareBridgeLibrary>[1] = {},
) {
  return prepareBridgeLibrary(
    {
      ...dependencies,
      archiveSources:
        dependencies.archiveSources ??
        [async (_entry, embeddedPath) =>
          existsSync(embeddedPath) ? readFileSync(embeddedPath) : undefined],
    },
    bootstrap,
  );
}

function zip(files: ReadonlyArray<readonly [string, Buffer]>): Buffer {
  const localHeaders: Buffer[] = [];
  for (const [name, contents] of files) {
    const encodedName = Buffer.from(name);
    const header = Buffer.alloc(30);
    header.writeUInt32LE(0x04034b50, 0);
    header.writeUInt16LE(20, 4);
    header.writeUInt16LE(0, 6);
    header.writeUInt16LE(0, 8);
    header.writeUInt32LE(contents.byteLength, 18);
    header.writeUInt32LE(contents.byteLength, 22);
    header.writeUInt16LE(encodedName.byteLength, 26);
    localHeaders.push(header, encodedName, contents);
  }
  const centralDirectory = Buffer.alloc(4);
  centralDirectory.writeUInt32LE(0x02014b50, 0);
  return Buffer.concat([...localHeaders, centralDirectory]);
}

function preparedArchive(
  assetRoot: string,
  profile: (typeof NATIVE_BRIDGE_PROFILES)[number],
  identityOverrides: { sourceRevision?: string } = {},
): Buffer {
  const manifestPath = resolve(assetRoot, 'manifest.json');
  const manifest = JSON.parse(readFileSync(manifestPath, 'utf8')) as {
    entries: Array<Record<string, unknown>>;
  };
  const library = Buffer.from('verified Flektor runtime');
  const processHost = Buffer.from('#!/bin/sh\nexit 0\n');
  const capabilities = [
    'graph',
    'code',
    'component-manager',
    'postgres',
    'workflow-circuit-breaker-control',
  ];
  if (profile === 'testing') capabilities.push('testing-session');
  if (profile === 'service')
    capabilities.push(
      'http',
      'cache-redis',
      'data-validation',
      'decision-table',
      'decimal',
      'telemetry-otlp',
    );
  const processHostIncluded = true;
  const identity = {
    schemaVersion: NATIVE_BRIDGE_MANIFEST_SCHEMA_VERSION,
    bridge: 'flektor.core-bridge',
    sdkVersion: '1.0.0',
    runtimeVersion: '1.0.0',
    sourceRevision: REVISION,
    contractVersion: '1.0.0',
    abiVersion: NATIVE_BRIDGE_ABI_VERSION,
    abiMinor: NATIVE_BRIDGE_ABI_MINOR,
    target: TARGET,
    profile: NATIVE_BRIDGE_ARTIFACT_PROFILE,
    artifactProfile: NATIVE_BRIDGE_ARTIFACT_PROFILE,
    capabilities: NATIVE_BRIDGE_ARTIFACT_CAPABILITIES,
    artifactCapabilities: NATIVE_BRIDGE_ARTIFACT_CAPABILITIES,
    library: libraryFileName(TARGET),
    libraryBytes: library.byteLength,
    librarySha256: createHash('sha256').update(library).digest('hex'),
    ...(processHostIncluded
      ? {
          artifactProcessHost: processHostFileName(TARGET),
          artifactProcessHostBytes: processHost.byteLength,
          artifactProcessHostSha256: createHash('sha256')
            .update(processHost)
            .digest('hex'),
          artifactProcessHostProtocol: 'flektor.loopback-host.v1',
          artifactProcessHostVersion: '1',
        }
      : {}),
    ...identityOverrides,
  };
  const files: Array<readonly [string, Buffer]> = [
    [identity.library, library],
    ['bridge-manifest.json', Buffer.from(JSON.stringify(identity))],
    [
      'provenance.json',
      Buffer.from(JSON.stringify({ sourceRevision: REVISION, target: TARGET, profile: NATIVE_BRIDGE_ARTIFACT_PROFILE })),
    ],
    ['THIRD-PARTY-NOTICES.txt', Buffer.from('MIT')],
    ['LICENSE', Buffer.from('MIT')],
  ];
  if (processHostIncluded)
    files.push([processHostFileName(TARGET), processHost]);
  const payload = zip(files);
  const entry = {
    target: TARGET,
    artifactProfile: NATIVE_BRIDGE_ARTIFACT_PROFILE,
    asset: `flektor-native-host-${TARGET}-${NATIVE_BRIDGE_ARTIFACT_PROFILE}.zip`,
    packagePath: `native-host/flektor-native-host-${TARGET}-${NATIVE_BRIDGE_ARTIFACT_PROFILE}.zip`,
    bytes: payload.byteLength,
    sha256: createHash('sha256').update(payload).digest('hex'),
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
    processHost: processHostFileName(TARGET),
    processHostBytes: processHost.byteLength,
    processHostSha256: identity.artifactProcessHostSha256,
    processHostProtocol: identity.artifactProcessHostProtocol,
    processHostVersion: identity.artifactProcessHostVersion,
    capabilities,
  };
  manifest.entries = manifest.entries.map((item) => ({
    ...item,
    ...entry,
    profile: item.profile,
    capabilities:
      item.profile === 'testing'
        ? [
            'graph',
            'code',
            'component-manager',
            'postgres',
            'workflow-circuit-breaker-control',
            'testing-session',
          ]
        : item.profile === 'service'
          ? [
              'graph', 'code', 'component-manager', 'postgres',
              'workflow-circuit-breaker-control', 'http', 'cache-redis',
              'data-validation', 'decision-table', 'decimal', 'telemetry-otlp',
            ]
          : [
              'graph',
              'code',
              'component-manager',
              'postgres',
              'workflow-circuit-breaker-control',
            ],
    ...(item.profile === 'testing'
      ? {
          processHost: undefined,
          processHostBytes: undefined,
          processHostSha256: undefined,
          processHostProtocol: undefined,
          processHostVersion: undefined,
        }
      : {}),
  }));
  writeFileSync(manifestPath, JSON.stringify(manifest));
  const archivePath = resolve(dirname(assetRoot), entry.packagePath);
  mkdirSync(dirname(archivePath), { recursive: true });
  writeFileSync(archivePath, payload);
  return payload;
}

test('loads the embedded runtime archive offline and reuses its verified cache', async () => {
  const assetRoot = createIsolatedPackage();
  preparedArchive(assetRoot, 'runtime');
  const cache = resolve(assetRoot, 'cache');

  const first = await prepareIsolatedBridgeLibrary(
    { assetRoot, target: TARGET, sdkVersion: '1.0.0' },
    { componentCache: cache, offline: true },
  );
  const offline = await prepareIsolatedBridgeLibrary(
    { assetRoot, target: TARGET, sdkVersion: '1.0.0' },
    { componentCache: cache, offline: true },
  );

  expect(first.entry.profile).toBe('runtime');
  expect(offline.library).toBe(first.library);
  expect(readFileSync(first.library)).toEqual(
    Buffer.from('verified Flektor runtime'),
  );
  expect(first.processHost).toBeDefined();
  expect(offline.processHost).toBe(first.processHost);
  expect(readFileSync(first.processHost!)).toEqual(Buffer.from('#!/bin/sh\nexit 0\n'));
  if (process.platform !== 'win32')
    expect(statSync(first.processHost!).mode & 0o111).not.toBe(0);
});

test('uses an explicitly configured staged archive before the embedded copy', async () => {
  const assetRoot = createIsolatedPackage();
  preparedArchive(assetRoot, 'service');
  const manifest = JSON.parse(
    readFileSync(resolve(assetRoot, 'manifest.json'), 'utf8'),
  ) as { entries: Array<{ asset: string; profile: string }> };
  const entry = manifest.entries.find(({ profile }) => profile === 'service');
  if (entry === undefined) throw new Error('service archive was not staged');
  const staged = resolve(assetRoot, 'staged');
  mkdirSync(staged);
  const embedded = resolve(dirname(assetRoot), 'native-host', entry.asset);
  const archive = readFileSync(embedded);
  writeFileSync(resolve(staged, entry.asset), archive);
  const prepared = await prepareIsolatedBridgeLibrary(
    {
      assetRoot,
      target: TARGET,
      sdkVersion: '1.0.0',
      archiveSources: stagedArchiveSources(staged),
    },
    { profile: 'service', componentCache: resolve(assetRoot, 'staged-cache'), offline: true },
  );

  expect(prepared.entry.profile).toBe('service');
  expect(readFileSync(prepared.library)).toEqual(
    Buffer.from('verified Flektor runtime'),
  );
});

test('rejects a corrupt explicitly configured staged archive without falling back to embedded', async () => {
  const assetRoot = createIsolatedPackage();
  const archive = preparedArchive(assetRoot, 'runtime');
  const entries = JSON.parse(
    readFileSync(resolve(assetRoot, 'manifest.json'), 'utf8'),
  ).entries as Array<{ asset: string; profile: string }>;
  const entry = entries.find(({ profile }) => profile === 'runtime');
  if (entry === undefined) throw new Error('runtime archive was not staged');
  const staged = resolve(assetRoot, 'staged');
  mkdirSync(staged);
  writeFileSync(resolve(staged, entry.asset), Buffer.concat([archive, Buffer.from('tampered')]));
  const failure = await prepareIsolatedBridgeLibrary(
    {
      assetRoot,
      target: TARGET,
      sdkVersion: '1.0.0',
      archiveSources: stagedArchiveSources(staged),
    },
    { componentCache: resolve(assetRoot, 'corrupt-cache') },
  ).then(
    () => undefined,
    (error: unknown) => error,
  );

  expect(failure).toBeInstanceOf(FlektorError);
  expect((failure as FlektorError).code).toBe('NATIVE_BRIDGE_LIBRARY_MISSING');
  expect((failure as FlektorError).details?.reason).toBe('archive_invalid');
});

test('does not fall back to the embedded archive when explicit staging is missing', async () => {
  const assetRoot = createIsolatedPackage();
  preparedArchive(assetRoot, 'runtime');
  const staged = resolve(assetRoot, 'missing-staged');
  const failure = await prepareIsolatedBridgeLibrary(
    {
      assetRoot,
      target: TARGET,
      sdkVersion: '1.0.0',
      archiveSources: stagedArchiveSources(staged),
    },
    { componentCache: resolve(assetRoot, 'missing-staged-cache') },
  ).then(
    () => undefined,
    (error: unknown) => error,
  );

  expect(failure).toBeInstanceOf(FlektorError);
  expect((failure as FlektorError).details?.reason).toBe('asset_missing');
});

test('reports a missing embedded archive without attempting a network request', async () => {
  const assetRoot = createIsolatedPackage();
  const manifest = JSON.parse(readFileSync(resolve(assetRoot, 'manifest.json'), 'utf8'))
    .entries[0] as { asset: string };
  const failure = await prepareIsolatedBridgeLibrary(
    { assetRoot, target: TARGET, sdkVersion: '1.0.0' },
    { componentCache: resolve(assetRoot, 'missing-cache'), offline: false },
  ).then(
    () => undefined,
    (error: unknown) => error,
  );

  expect(failure).toBeInstanceOf(FlektorError);
  expect((failure as FlektorError).details?.reason).toBe('asset_missing');
  expect((failure as Error).message).toContain(manifest.asset);
  expect((failure as Error).message).not.toContain('https://');
  expect(existsSync(resolve(assetRoot, 'missing-cache', 'native-runtimes'))).toBe(
    false,
  );
});

test('selects the service archive for the declared project profile', async () => {
  const assetRoot = createIsolatedPackage();
  preparedArchive(assetRoot, 'service');
  const project = resolve(assetRoot, 'flektor.json');
  writeFileSync(project, JSON.stringify({ runtime: { profile: 'service' } }));
  const dependencies = { assetRoot, target: TARGET, sdkVersion: '1.0.0' };

  const selected = await prepareIsolatedBridgeLibrary(dependencies, {
    project,
    profile: 'service',
    componentCache: resolve(assetRoot, 'service-cache'),
  });
  const conflict = await prepareIsolatedBridgeLibrary(dependencies, {
    project,
    profile: 'runtime',
  }).then(
    () => undefined,
    (error: unknown) => error,
  );

  expect(selected.entry.profile).toBe('service');
  expect(selected.processHost).toContain(processHostFileName(TARGET));
  expect(conflict).toBeInstanceOf(FlektorError);
  expect((conflict as FlektorError).code).toBe(
    'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
  );
});

test('rejects an archive identity that differs from its verified manifest', async () => {
  const assetRoot = createIsolatedPackage();
  preparedArchive(assetRoot, 'runtime', { sourceRevision: 'fedcba9876543210' });
  const failure = await prepareIsolatedBridgeLibrary(
    { assetRoot, target: TARGET, sdkVersion: '1.0.0' },
    { componentCache: resolve(assetRoot, 'identity-mismatch') },
  ).then(
    () => undefined,
    (error: unknown) => error,
  );

  expect(failure).toBeInstanceOf(FlektorError);
  expect((failure as FlektorError).code).toBe('NATIVE_BRIDGE_LIBRARY_MISSING');
  expect((failure as FlektorError).details?.reason).toBe('identity_mismatch');
});

test('wraps runtime cache publication failures without exposing the cache path', async () => {
  const assetRoot = createIsolatedPackage();
  preparedArchive(assetRoot, 'runtime');
  const blockedCache = resolve(assetRoot, 'cache-file');
  writeFileSync(blockedCache, 'not a directory');
  const failure = await prepareIsolatedBridgeLibrary(
    { assetRoot, target: TARGET, sdkVersion: '1.0.0' },
    { componentCache: blockedCache },
  ).then(
    () => undefined,
    (error: unknown) => error,
  );

  expect(failure).toBeInstanceOf(FlektorError);
  expect((failure as FlektorError).code).toBe('NATIVE_BRIDGE_LIBRARY_MISSING');
  expect((failure as Error).message).toContain('FLEKTOR_CACHE_DIR');
  expect((failure as Error).message).not.toContain(blockedCache);
  expect((failure as FlektorError).cause).toBeInstanceOf(Error);
  expect((failure as FlektorError).details?.reason).toBe('cache_unwritable');
});
