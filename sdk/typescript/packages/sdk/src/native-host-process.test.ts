import { mkdtempSync, chmodSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { afterEach, expect, test } from 'bun:test';
import { FlektorError } from '@flektor-io/core';
import { startProcessLoopbackHost } from './native-host-process.js';

const testProcess = process.platform === 'win32' ? test.skip : test;
const roots: string[] = [];

afterEach(() => {
  for (const root of roots.splice(0))
    rmSync(root, { recursive: true, force: true });
});

function fakeHost(mode: 'ready' | 'invalid' | 'timeout' | 'crash'): string {
  const root = mkdtempSync(join(tmpdir(), 'flektor-process-host-test-'));
  roots.push(root);
  const executable = resolve(root, 'fake-engine-host');
  const script = `#!/usr/bin/env node
let buffer = '';
let started = false;
process.stdin.setEncoding('utf8');
process.stdin.on('data', (chunk) => {
  buffer += chunk;
  for (;;) {
    const newline = buffer.indexOf('\\n');
    if (newline < 0) break;
    const line = buffer.slice(0, newline);
    buffer = buffer.slice(newline + 1);
    if (!started) {
      started = true;
      if (${JSON.stringify(mode)} === 'timeout') continue;
      const readiness = ${JSON.stringify(mode)} === 'invalid'
        ? { protocol: 'wrong', version: '1', endpoint: 'http://127.0.0.1:1', token: 'token' }
        : { protocol: 'flektor.loopback-host.v1', version: '1', endpoint: 'http://127.0.0.1:1', token: 'token' };
      process.stdout.write(JSON.stringify(readiness) + '\\n');
      if (${JSON.stringify(mode)} === 'crash') setTimeout(() => process.exit(23), 10);
      continue;
    }
    if (JSON.parse(line).command === 'shutdown') process.exit(0);
  }
});
`;
  writeFileSync(executable, script);
  chmodSync(executable, 0o755);
  return executable;
}

testProcess(
  'uses the bounded readiness frame and drains the child on close',
  async () => {
    const host = await startProcessLoopbackHost(
      { startupTimeoutMs: 10_000, closeTimeoutMs: 1000 },
      undefined,
      fakeHost('ready'),
    );

    expect(host.endpoint).toBe('http://127.0.0.1:1');
    expect(host.connection.token).toBe('token');
    await host.stop();
    await host.stop();
  },
);

testProcess(
  'rejects an incompatible child readiness protocol and kills the child',
  async () => {
    await expect(
      startProcessLoopbackHost(
        { startupTimeoutMs: 1000 },
        undefined,
        fakeHost('invalid'),
      ),
    ).rejects.toBeInstanceOf(FlektorError);
  },
);

testProcess('cancels a child that misses its startup deadline', async () => {
  await expect(
    startProcessLoopbackHost(
      { startupTimeoutMs: 10 },
      undefined,
      fakeHost('timeout'),
    ),
  ).rejects.toMatchObject({ code: 'HOST_START_FAILED' });
});

testProcess('cancels process startup when its caller aborts', async () => {
  const controller = new AbortController();
  const startup = startProcessLoopbackHost(
    { startupTimeoutMs: 1000 },
    controller.signal,
    fakeHost('timeout'),
  );
  controller.abort(new Error('test startup cancellation'));

  await expect(startup).rejects.toThrow('test startup cancellation');
});

testProcess('reports a child crash as a typed managed Host error', async () => {
  const host = await startProcessLoopbackHost(
    { startupTimeoutMs: 1000, closeTimeoutMs: 1000 },
    undefined,
    fakeHost('crash'),
  );
  await new Promise((resolve) => setTimeout(resolve, 50));

  await expect(host.stop()).rejects.toMatchObject({
    code: 'HOST_START_FAILED',
  });
});
