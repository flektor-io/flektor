import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { afterEach, expect, test } from 'bun:test';
import {
  TARGET,
  cleanupRoots,
  createPackage,
} from '../native-bridge-test-support.js';
import type { NativeBridgeManifest } from '../native-host-package.js';
import { runCli } from './flektor.js';

const testRoots: string[] = [];

afterEach(() => cleanupRoots(testRoots));

test('runtime prepare writes the verified payload layout to the requested output', async () => {
  const root = createPackage({}, testRoots);
  const manifest = JSON.parse(
    readFileSync(resolve(root, 'manifest.json'), 'utf8'),
  ) as NativeBridgeManifest;
  const runtimeEntry = manifest.entries.find(
    (entry) => entry.target === TARGET && entry.profile === 'runtime',
  );
  if (runtimeEntry === undefined)
    throw new Error('runtime payload was not staged');
  const embeddedRoot = resolve(root, '..', 'native-host');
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

  expect(exitCode).toBe(0);
  for (const descriptor of Object.values(runtimeEntry.payload))
    expect(readFileSync(resolve(output, descriptor.file))).toEqual(
      readFileSync(resolve(embeddedRoot, descriptor.file)),
    );
  const stagedManifest = JSON.parse(
    readFileSync(resolve(output, 'manifest.json'), 'utf8'),
  ) as NativeBridgeManifest;
  expect(stagedManifest.supportedTargets).toEqual([TARGET]);
  expect(stagedManifest.entries).toHaveLength(manifest.profiles.length);
  expect(messages[0]).toContain(
    `Prepared Flektor runtime payload for ${TARGET}`,
  );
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
  const staged = resolve(root, 'selected-staging');
  const messages: string[] = [];

  const exitCode = await runCli(
    [
      'runtime',
      'prepare',
      '--target',
      TARGET,
      '--output',
      resolve(root, 'output'),
    ],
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
