import { createHash } from 'node:crypto';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { afterEach, expect, test } from 'bun:test';
import {
  TARGET,
  cleanupRoots,
  createPackage,
} from '../native-bridge-test-support.js';
import {
  NATIVE_BRIDGE_ARTIFACT_CAPABILITIES,
  NATIVE_BRIDGE_ARTIFACT_PROFILE,
  NATIVE_BRIDGE_ABI_MINOR,
  NATIVE_BRIDGE_ABI_VERSION,
  NATIVE_BRIDGE_MANIFEST_SCHEMA_VERSION,
  processHostFileName,
} from '../native-host-package.js';
import { runCli } from './flektor.js';

const testRoots: string[] = [];

afterEach(() => cleanupRoots(testRoots));

function zip(files: ReadonlyArray<readonly [string, Buffer]>): Buffer {
  const localHeaders: Buffer[] = [];
  for (const [name, contents] of files) {
    const encodedName = Buffer.from(name);
    const header = Buffer.alloc(30);
    header.writeUInt32LE(0x04034b50, 0);
    header.writeUInt16LE(20, 4);
    header.writeUInt16LE(contents.byteLength, 18);
    header.writeUInt32LE(contents.byteLength, 22);
    header.writeUInt16LE(encodedName.byteLength, 26);
    localHeaders.push(header, encodedName, contents);
  }
  const centralDirectory = Buffer.alloc(4);
  centralDirectory.writeUInt32LE(0x02014b50, 0);
  return Buffer.concat([...localHeaders, centralDirectory]);
}

test('runtime prepare writes a verified target archive to the requested output', async () => {
  const root = createPackage({}, testRoots);
  const manifestPath = resolve(root, 'manifest.json');
  const manifest = JSON.parse(readFileSync(manifestPath, 'utf8')) as {
    entries: Array<Record<string, unknown>>;
  };
  const library = Buffer.from('verified Flektor runtime');
  const processHost = Buffer.from('#!/bin/sh\nexit 0\n');
  const sourceRevision = 'abcdef0123456789';
  const capabilities = [
    'graph',
    'code',
    'component-manager',
    'postgres',
    'workflow-circuit-breaker-control',
  ];
  const identity = {
    schemaVersion: NATIVE_BRIDGE_MANIFEST_SCHEMA_VERSION,
    bridge: 'flektor.core-bridge',
    sdkVersion: '1.0.0',
    runtimeVersion: '1.0.0',
    sourceRevision,
    contractVersion: '1.0.0',
    abiVersion: NATIVE_BRIDGE_ABI_VERSION,
    abiMinor: NATIVE_BRIDGE_ABI_MINOR,
    target: TARGET,
    profile: NATIVE_BRIDGE_ARTIFACT_PROFILE,
    artifactProfile: NATIVE_BRIDGE_ARTIFACT_PROFILE,
    capabilities: NATIVE_BRIDGE_ARTIFACT_CAPABILITIES,
    artifactCapabilities: NATIVE_BRIDGE_ARTIFACT_CAPABILITIES,
    library: 'libflektor_host_loopback.dylib',
    libraryBytes: library.byteLength,
    librarySha256: createHash('sha256').update(library).digest('hex'),
    artifactProcessHost: processHostFileName(TARGET),
    artifactProcessHostBytes: processHost.byteLength,
    artifactProcessHostSha256: createHash('sha256').update(processHost).digest('hex'),
    artifactProcessHostProtocol: 'flektor.loopback-host.v1',
    artifactProcessHostVersion: '1',
  };
  const archive = zip([
    [identity.library, library],
    [identity.artifactProcessHost, processHost],
    ['bridge-manifest.json', Buffer.from(JSON.stringify(identity))],
    [
      'provenance.json',
      Buffer.from(JSON.stringify({ sourceRevision, target: TARGET, profile: NATIVE_BRIDGE_ARTIFACT_PROFILE })),
    ],
    ['THIRD-PARTY-NOTICES.txt', Buffer.from('MIT')],
    ['LICENSE', Buffer.from('MIT')],
  ]);
  const runtimeEntry = {
    ...manifest.entries[0],
    artifactProfile: NATIVE_BRIDGE_ARTIFACT_PROFILE,
    asset: `flektor-native-host-${TARGET}-${NATIVE_BRIDGE_ARTIFACT_PROFILE}.zip`,
    packagePath: `native-host/flektor-native-host-${TARGET}-${NATIVE_BRIDGE_ARTIFACT_PROFILE}.zip`,
    bytes: archive.byteLength,
    sha256: createHash('sha256').update(archive).digest('hex'),
    sourceRevision,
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
    processHost: identity.artifactProcessHost,
    processHostBytes: identity.artifactProcessHostBytes,
    processHostSha256: identity.artifactProcessHostSha256,
    processHostProtocol: identity.artifactProcessHostProtocol,
    processHostVersion: identity.artifactProcessHostVersion,
    capabilities,
  };
  manifest.entries = manifest.entries.map((entry) => ({
    ...entry,
    ...runtimeEntry,
    profile: entry.profile,
    capabilities:
      entry.profile === 'testing'
        ? [...capabilities, 'testing-session']
        : entry.profile === 'service'
          ? NATIVE_BRIDGE_ARTIFACT_CAPABILITIES.filter((item) => item !== 'testing-session')
          : capabilities,
    ...(entry.profile === 'testing'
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
  const archivePath = resolve(root, '..', String(manifest.entries[0]?.packagePath));
  mkdirSync(dirname(archivePath), { recursive: true });
  writeFileSync(archivePath, archive);
  const output = resolve(root, 'image-runtime');
  const messages: string[] = [];

  const exitCode = await runCli(
    ['runtime', 'prepare', '--target', TARGET, '--output', output],
    {
      assetRoot: root,
      sdkVersion: '1.0.0',
      targetForCurrentProcess: () => TARGET,
      environment: {},
    },
    (message) => messages.push(message),
  );

  const assetPath = resolve(output, String(manifest.entries[0]?.asset));
  expect(exitCode).toBe(0);
  expect(readFileSync(assetPath).equals(archive)).toBe(true);
  expect(messages[0]).toContain(`Prepared Flektor runtime asset for ${TARGET}`);
});

test('runtime prepare rejects unknown flags with a command usage error', async () => {
  const messages: string[] = [];
  const exitCode = await runCli(
    ['runtime', 'prepare', '--output'],
    { assetRoot: '.', sdkVersion: '1.0.0', environment: {} },
    (message) => messages.push(message),
  );

  expect(exitCode).toBe(1);
  expect(messages[0]).toContain('Option --output requires a value');
});

test('runtime prepare fails closed when explicitly selected staging is missing', async () => {
  const root = createPackage({}, testRoots);
  const manifest = JSON.parse(
    readFileSync(resolve(root, 'manifest.json'), 'utf8'),
  ) as { entries: Array<{ asset: string; packagePath: string; profile: string }> };
  const entry = manifest.entries.find(({ profile }) => profile === 'runtime');
  if (entry === undefined) throw new Error('runtime archive was not staged');
  const embeddedArchive = resolve(root, '..', entry.packagePath);
  mkdirSync(dirname(embeddedArchive), { recursive: true });
  writeFileSync(embeddedArchive, Buffer.from('embedded candidate is present'));
  const staged = resolve(root, 'selected-staging');
  mkdirSync(staged);
  const messages: string[] = [];

  const exitCode = await runCli(
    ['runtime', 'prepare', '--target', TARGET, '--output', resolve(root, 'output')],
    {
      assetRoot: root,
      sdkVersion: '1.0.0',
      targetForCurrentProcess: () => TARGET,
      environment: { FLEKTOR_NATIVE_RUNTIME_ASSET_DIR: staged },
    },
    (message) => messages.push(message),
  );

  expect(exitCode).toBe(1);
  expect(messages[0]).toContain('configured local staging directory');
});
