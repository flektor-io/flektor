import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { arch, platform } from 'node:process';
import { Flektor, Workflow } from '@flektor-io/sdk';
import { TestSession } from '@flektor-io/sdk/testing';

const require = createRequire(resolve(process.cwd(), 'package.json'));
const packageEntry = fileURLToPath(import.meta.resolve('@flektor-io/sdk'));
const commonJsSdk = require('@flektor-io/sdk');
assert.equal(typeof commonJsSdk.Flektor, 'function');
assert.equal(typeof commonJsSdk.Workflow, 'function');
const sdkDist = dirname(packageEntry);
const sdkRoot = dirname(sdkDist);
execFileSync(
  process.execPath,
  [resolve(sdkRoot, 'dist/bin/flektor.js'), '--help'],
  { cwd: process.cwd(), stdio: 'inherit' },
);
const noticesPath = resolve(sdkRoot, 'THIRD-PARTY-NOTICES.txt');
assert.ok(
  existsSync(noticesPath),
  'installed npm SDK is missing third-party notices',
);
assert.ok(
  readFileSync(noticesPath, 'utf8').length > 0,
  'installed npm SDK has empty third-party notices',
);
const targetArchitecture =
  arch === 'x64' ? 'x86_64' : arch === 'arm64' ? 'aarch64' : undefined;
const linuxLibc = (() => {
  const report = process.report?.getReport();
  if (typeof report?.header?.glibcVersionRuntime === 'string')
    return 'unknown-linux-gnu';
  if (
    targetArchitecture &&
    existsSync(`/lib/ld-musl-${targetArchitecture}.so.1`)
  )
    return 'unknown-linux-musl';
  return undefined;
})();
const targetSuffix = {
  darwin: 'apple-darwin',
  linux: linuxLibc,
  win32: 'pc-windows-msvc',
}[platform];
assert.ok(
  targetArchitecture && targetSuffix,
  `unsupported installed-smoke target ${platform}-${arch}`,
);
const target = `${targetArchitecture}-${targetSuffix}`;
const profile = process.env.FLEKTOR_SMOKE_PROFILE ?? 'runtime';
assert.ok(
  ['runtime', 'service', 'testing'].includes(profile),
  `unsupported smoke profile ${profile}`,
);

// Arrange
const workflow = Workflow.fromJSON({
  apiVersion: '1.0.0',
  workflow: { id: 'installed-npm', entry: ['finish'] },
  nodes: [{ id: 'finish', operation: 'core.end', input: { answer: 42 } }],
});
let session;
let remote;
let testSession;
try {
  // Act
  const manifest = JSON.parse(
    readFileSync(resolve(sdkDist, 'bin/manifest.json'), 'utf8'),
  );
  const targetEntries = manifest.entries.filter(
    (entry) => entry.target === target,
  );
  const selectedEntry = manifest.entries.find(
    (entry) => entry.target === target && entry.profile === profile,
  );

  // Assert
  assert.equal(
    targetEntries.length,
    3,
    'universal SDK must package every native profile for this target',
  );
  assert.ok(
    selectedEntry,
    `installed npm SDK is missing the ${profile} entry for ${target}`,
  );
  if (profile === 'testing') {
    testSession = await TestSession.start({ bootstrap: { offline: true } });
    const registration = await testSession.register(workflow);
    const execution = await testSession.start(registration, {});
    await testSession.runUntilIdle();
    const result = await execution.result();
    assert.equal(registration.workflowId, 'installed-npm');
    assert.equal(result.status, 'succeeded');
    assert.deepEqual(result.output, { answer: 42 });
  } else {
    session = await Flektor.create({
      scope: {
        organization: 'test-org',
        project: 'test-project',
        environment: 'test',
      },
      bootstrap: {
        offline: true,
        ...(profile === 'service' ? { profile } : {}),
      },
      startupTimeoutMs: 20_000,
    });
    const registration = await session.register(workflow);
    const result = await session.run(registration, {});
    const connection = session.connection();
    assert.ok(connection, 'managed Flektor session is missing its connection');
    remote = await Flektor.connect(connection);
    const remoteRegistration = await remote.register(workflow);
    const remoteResult = await remote.run(remoteRegistration, {});
    await remote.close();
    const afterRemoteClose = await session.run(registration, {});
    assert.equal(registration.workflowId, 'installed-npm');
    assert.equal(result.status, 'succeeded');
    assert.deepEqual(result.output, { answer: 42 });
    assert.equal(remoteResult.status, 'succeeded');
    assert.deepEqual(remoteResult.output, { answer: 42 });
    assert.equal(afterRemoteClose.status, 'succeeded');
  }
  console.log(
    `loaded installed Flektor bridge sdk=${manifest.sdkVersion} bridge=${manifest.bridge} ` +
      `target=${target} profile=${profile} abi=${manifest.abiVersion} source=${selectedEntry.sourceRevision}`,
  );
} finally {
  await remote?.close();
  await session?.close();
  await testSession?.close();
}
