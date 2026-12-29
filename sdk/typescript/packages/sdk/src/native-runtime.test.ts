import { createHash } from 'node:crypto';
import {
  copyFileSync,
  existsSync,
  mkdirSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { dirname, resolve } from 'node:path';
import { afterEach, beforeEach, expect, test } from 'bun:test';
import { FlektorError } from '@flektor-io/core';
import {
  createPackage,
  cleanupRoots,
  TARGET,
} from './native-bridge-test-support.js';
import type {
  NativeBridgeAsset,
  NativeBridgeManifest,
  NativePayloadFile,
} from './native-host-package.js';
import {
  prepareBridgeLibrary,
  type RuntimeAssetDependencies,
} from './native-runtime.js';

const testRoots: string[] = [];
const originalAssetDirectory = process.env.FLEKTOR_NATIVE_RUNTIME_ASSET_DIR;

beforeEach(() => {
  delete process.env.FLEKTOR_NATIVE_RUNTIME_ASSET_DIR;
});

afterEach(() => {
  if (originalAssetDirectory === undefined)
    delete process.env.FLEKTOR_NATIVE_RUNTIME_ASSET_DIR;
  else process.env.FLEKTOR_NATIVE_RUNTIME_ASSET_DIR = originalAssetDirectory;
  cleanupRoots(testRoots);
});

function createIsolatedPackage(): string {
  return createPackage({}, testRoots);
}

function createRuntimePackageFixture(assetRoot: string): string {
  const sourceManifest = readManifest(assetRoot);
  const packageRoot = resolve(dirname(assetRoot), 'runtime-package');
  const runtimeRoot = resolve(packageRoot, 'runtime');
  const entries = sourceManifest.entries
    .filter((entry) => entry.target === TARGET)
    .map((entry) => {
      const payload = Object.fromEntries(
        Object.entries(entry.payload).map(([key, descriptor]) => {
          const filename = descriptor.file.slice(
            descriptor.file.lastIndexOf('/') + 1,
          );
          if (filename.length === 0)
            throw new Error(
              `Runtime payload path is missing a filename: ${descriptor.file}`,
            );
          const file = `payload/${filename}`;
          const destination = resolve(runtimeRoot, file);
          mkdirSync(dirname(destination), { recursive: true });
          copyFileSync(embeddedPayloadPath(assetRoot, descriptor), destination);
          return [key, { ...descriptor, file }];
        }),
      );
      return { ...entry, payload };
    });
  mkdirSync(runtimeRoot, { recursive: true });
  writeFileSync(
    resolve(runtimeRoot, 'manifest.json'),
    JSON.stringify({ ...sourceManifest, supportedTargets: [TARGET], entries }),
  );
  return packageRoot;
}

function runtimeManifest(packageRoot: string): NativeBridgeManifest {
  return JSON.parse(
    readFileSync(resolve(packageRoot, 'runtime/manifest.json'), 'utf8'),
  ) as NativeBridgeManifest;
}

function readManifest(assetRoot: string): NativeBridgeManifest {
  return JSON.parse(
    readFileSync(resolve(assetRoot, 'manifest.json'), 'utf8'),
  ) as NativeBridgeManifest;
}

function mutateManifest(
  assetRoot: string,
  mutate: (entry: NativeBridgeAsset) => NativeBridgeAsset,
): void {
  const manifest = readManifest(assetRoot);
  const entries = manifest.entries.map(mutate);
  writeFileSync(
    resolve(assetRoot, 'manifest.json'),
    JSON.stringify({ ...manifest, entries }),
  );
}

function selectedEntry(
  assetRoot: string,
  profile = 'runtime',
): NativeBridgeAsset {
  const entry = readManifest(assetRoot).entries.find(
    (candidate) => candidate.target === TARGET && candidate.profile === profile,
  );
  if (entry === undefined) throw new Error(`missing ${profile} fixture entry`);
  return entry;
}

function embeddedPayloadPath(
  assetRoot: string,
  file: NativePayloadFile,
): string {
  return resolve(dirname(assetRoot), 'native-host', file.file);
}

function copyEntryPayload(
  assetRoot: string,
  stagingDirectory: string,
  entry: NativeBridgeAsset,
): void {
  for (const descriptor of Object.values(entry.payload)) {
    const source = embeddedPayloadPath(assetRoot, descriptor);
    const destination = resolve(stagingDirectory, descriptor.file);
    mkdirSync(dirname(destination), { recursive: true });
    copyFileSync(source, destination);
  }
}

function prepare(
  assetRoot: string,
  bootstrap: Parameters<typeof prepareBridgeLibrary>[1] = {},
  dependencies: Partial<RuntimeAssetDependencies> = {},
) {
  return prepareBridgeLibrary(
    {
      assetRoot,
      target: TARGET,
      sdkVersion: '1.0.0',
      runtimePackageResolver: () => createRuntimePackageFixture(assetRoot),
      ...dependencies,
    },
    bootstrap,
  );
}

test('loads verified runtime package payload files offline into one shared digest cache directory', async () => {
  const assetRoot = createIsolatedPackage();
  const first = await prepare(assetRoot, {
    componentCache: resolve(assetRoot, 'cache'),
    offline: true,
  });
  const cached = await prepare(assetRoot, {
    componentCache: resolve(assetRoot, 'cache'),
    offline: true,
  });
  const processHost = first.processHost;
  if (processHost === undefined)
    throw new Error('test fixture has no process Host');

  expect(readFileSync(first.library)).toEqual(
    Buffer.from('bridge-library-test-binary'),
  );
  expect(readFileSync(processHost)).toEqual(
    Buffer.from('process-host-test-binary'),
  );
  expect(dirname(first.library)).toBe(dirname(processHost));
  expect(cached.library).toBe(first.library);
  expect(cached.processHost).toBe(processHost);
  if (process.platform !== 'win32')
    expect(statSync(processHost).mode & 0o111).not.toBe(0);
});

test('uses an explicitly configured payload directory before the installed package', async () => {
  const assetRoot = createIsolatedPackage();
  const entry = selectedEntry(assetRoot, 'service');
  const staged = resolve(assetRoot, 'staged');
  copyEntryPayload(assetRoot, staged, entry);
  process.env.FLEKTOR_NATIVE_RUNTIME_ASSET_DIR = staged;

  const selected = await prepare(assetRoot, {
    profile: 'service',
    componentCache: resolve(assetRoot, 'staged-cache'),
  });

  expect(selected.entry.profile).toBe('service');
  expect(readFileSync(selected.library)).toEqual(
    Buffer.from('bridge-library-test-binary'),
  );
});

test('rejects a corrupt staged payload without falling back to the installed package', async () => {
  const assetRoot = createIsolatedPackage();
  const entry = selectedEntry(assetRoot);
  const staged = resolve(assetRoot, 'corrupt-staging');
  copyEntryPayload(assetRoot, staged, entry);
  const libraryPath = resolve(staged, entry.payload.library.file);
  const compressed = readFileSync(libraryPath);
  writeFileSync(
    libraryPath,
    Buffer.concat([compressed, Buffer.from('tampered')]),
  );
  process.env.FLEKTOR_NATIVE_RUNTIME_ASSET_DIR = staged;

  const failure = await prepare(assetRoot, {
    componentCache: resolve(assetRoot, 'corrupt-cache'),
  }).then(
    () => undefined,
    (error: unknown) => error,
  );

  expect(failure).toBeInstanceOf(FlektorError);
  expect((failure as FlektorError).code).toBe('NATIVE_BRIDGE_LIBRARY_MISSING');
  expect((failure as FlektorError).details?.reason).toBe('payload_invalid');
});

test('does not fall back when the explicitly selected payload directory is missing', async () => {
  const assetRoot = createIsolatedPackage();
  process.env.FLEKTOR_NATIVE_RUNTIME_ASSET_DIR = resolve(
    assetRoot,
    'missing-staging',
  );

  const failure = await prepare(assetRoot, {
    componentCache: resolve(assetRoot, 'missing-cache'),
  }).then(
    () => undefined,
    (error: unknown) => error,
  );

  expect(failure).toBeInstanceOf(FlektorError);
  expect((failure as FlektorError).details?.reason).toBe('asset_missing');
});

test('reports missing installed package payload without network access', async () => {
  const assetRoot = createIsolatedPackage();
  const packageRoot = createRuntimePackageFixture(assetRoot);
  const entry = runtimeManifest(packageRoot).entries.find(
    (candidate) =>
      candidate.target === TARGET && candidate.profile === 'runtime',
  );
  if (entry === undefined)
    throw new Error('runtime package fixture has no runtime entry');
  for (const descriptor of Object.values(entry.payload))
    rmSync(resolve(packageRoot, 'runtime', descriptor.file), { force: true });

  const failure = await prepare(
    assetRoot,
    {
      componentCache: resolve(assetRoot, 'missing-cache'),
      offline: false,
    },
    { runtimePackageResolver: () => packageRoot },
  ).then(
    () => undefined,
    (error: unknown) => error,
  );

  expect(failure).toBeInstanceOf(FlektorError);
  expect((failure as FlektorError).details?.reason).toBe('asset_missing');
  expect((failure as Error).message).toContain(entry.payload.library.file);
  expect((failure as Error).message).not.toContain('https://');
  expect(
    existsSync(resolve(assetRoot, 'missing-cache', 'native-runtimes')),
  ).toBe(false);
});

test('reports a missing optional runtime package with install guidance', async () => {
  const assetRoot = createIsolatedPackage();
  const failure = await prepare(
    assetRoot,
    { componentCache: resolve(assetRoot, 'missing-package-cache') },
    { runtimePackageResolver: () => undefined },
  ).then(
    () => undefined,
    (error: unknown) => error,
  );

  expect(failure).toBeInstanceOf(FlektorError);
  expect((failure as FlektorError).code).toBe('NATIVE_BRIDGE_LIBRARY_MISSING');
  expect((failure as FlektorError).details?.reason).toBe(
    'runtime_package_missing',
  );
  expect((failure as Error).message).toContain('--omit=optional');
  expect((failure as Error).message).toContain(
    'FLEKTOR_NATIVE_RUNTIME_ASSET_DIR',
  );
});

test('rejects an installed runtime package that differs from the SDK-pinned artifact', async () => {
  const assetRoot = createIsolatedPackage();
  const packageRoot = createRuntimePackageFixture(assetRoot);
  const manifest = runtimeManifest(packageRoot);
  const entries = manifest.entries.map((entry) => ({
    ...entry,
    sourceRevision: 'fedcba9876543210',
  }));
  writeFileSync(
    resolve(packageRoot, 'runtime/manifest.json'),
    JSON.stringify({ ...manifest, entries }),
  );

  const failure = await prepare(
    assetRoot,
    { componentCache: resolve(assetRoot, 'wrong-package-cache') },
    { runtimePackageResolver: () => packageRoot },
  ).then(
    () => undefined,
    (error: unknown) => error,
  );

  expect(failure).toBeInstanceOf(FlektorError);
  expect((failure as FlektorError).details?.reason).toBe('identity_mismatch');
});

test('selects service profile and rejects a project profile conflict', async () => {
  const assetRoot = createIsolatedPackage();
  const project = resolve(assetRoot, 'flektor.json');
  writeFileSync(project, JSON.stringify({ runtime: { profile: 'service' } }));
  const selected = await prepare(assetRoot, {
    project,
    profile: 'service',
    componentCache: resolve(assetRoot, 'service-cache'),
  });
  const conflict = await prepare(assetRoot, {
    project,
    profile: 'runtime',
  }).then(
    () => undefined,
    (error: unknown) => error,
  );

  expect(selected.entry.profile).toBe('service');
  expect(selected.processHost).toContain('flektor-process-host');
  expect(conflict).toBeInstanceOf(FlektorError);
  expect((conflict as FlektorError).code).toBe(
    'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
  );
});

test('rejects truncated Brotli payload bytes', async () => {
  const assetRoot = createIsolatedPackage();
  const entry = selectedEntry(assetRoot);
  const compressedPath = embeddedPayloadPath(assetRoot, entry.payload.library);
  const compressed = readFileSync(compressedPath).subarray(0, -1);
  writeFileSync(compressedPath, compressed);
  mutateManifest(assetRoot, (candidate) => ({
    ...candidate,
    payload: {
      ...candidate.payload,
      library: {
        ...candidate.payload.library,
        bytes: compressed.byteLength,
        sha256: createHash('sha256').update(compressed).digest('hex'),
      },
    },
  }));

  const failure = await prepare(assetRoot, {
    componentCache: resolve(assetRoot, 'truncate-cache'),
  }).then(
    () => undefined,
    (error: unknown) => error,
  );

  expect(failure).toBeInstanceOf(FlektorError);
  expect((failure as FlektorError).details?.reason).toBe('payload_invalid');
});

test('bounds Brotli output to the declared uncompressed length', async () => {
  const assetRoot = createIsolatedPackage();
  mutateManifest(assetRoot, (entry) => ({
    ...entry,
    libraryBytes: 1,
    payload: {
      ...entry.payload,
      library: { ...entry.payload.library, uncompressedBytes: 1 },
    },
  }));

  const failure = await prepare(assetRoot, {
    componentCache: resolve(assetRoot, 'oversize-cache'),
  }).then(
    () => undefined,
    (error: unknown) => error,
  );

  expect(failure).toBeInstanceOf(FlektorError);
  expect((failure as FlektorError).details?.reason).toBe('payload_invalid');
});

test('rejects an uncompressed digest mismatch after Brotli decoding', async () => {
  const assetRoot = createIsolatedPackage();
  mutateManifest(assetRoot, (entry) => ({
    ...entry,
    librarySha256: 'a'.repeat(64),
    payload: {
      ...entry.payload,
      library: { ...entry.payload.library, uncompressedSha256: 'a'.repeat(64) },
    },
  }));

  const failure = await prepare(assetRoot, {
    componentCache: resolve(assetRoot, 'digest-cache'),
  }).then(
    () => undefined,
    (error: unknown) => error,
  );

  expect(failure).toBeInstanceOf(FlektorError);
  expect((failure as FlektorError).details?.reason).toBe('payload_invalid');
});

test('rejects payload identity metadata that differs from the verified package manifest', async () => {
  const assetRoot = createIsolatedPackage();
  const entry = selectedEntry(assetRoot);
  const metadataPath = embeddedPayloadPath(
    assetRoot,
    entry.payload.bridgeManifest,
  );
  const identity = JSON.parse(readFileSync(metadataPath, 'utf8')) as Record<
    string,
    unknown
  >;
  identity.sourceRevision = 'fedcba9876543210';
  const metadata = Buffer.from(JSON.stringify(identity));
  writeFileSync(metadataPath, metadata);
  mutateManifest(assetRoot, (candidate) => ({
    ...candidate,
    payload: {
      ...candidate.payload,
      bridgeManifest: {
        ...candidate.payload.bridgeManifest,
        bytes: metadata.byteLength,
        sha256: createHash('sha256').update(metadata).digest('hex'),
      },
    },
  }));

  const failure = await prepare(assetRoot, {
    componentCache: resolve(assetRoot, 'identity-cache'),
  }).then(
    () => undefined,
    (error: unknown) => error,
  );

  expect(failure).toBeInstanceOf(FlektorError);
  expect((failure as FlektorError).details?.reason).toBe('identity_mismatch');
});

test('wraps runtime cache publication failures without exposing the cache path', async () => {
  const assetRoot = createIsolatedPackage();
  const blockedCache = resolve(assetRoot, 'cache-file');
  writeFileSync(blockedCache, 'not a directory');
  const failure = await prepare(assetRoot, {
    componentCache: blockedCache,
  }).then(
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
