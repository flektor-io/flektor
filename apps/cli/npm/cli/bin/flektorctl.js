#!/usr/bin/env node
'use strict';

const { spawn } = require('node:child_process');
const path = require('node:path');

function platformPackage() {
  const base = `@flektor-io/cli-${process.platform}-${process.arch}`;
  if (process.platform === 'win32') return `${base}-msvc`;
  if (process.platform !== 'linux') return base;
  const { header } = process.report.getReport();
  return `${base}-${header.glibcVersionRuntime ? 'gnu' : 'musl'}`;
}

function binaryPath() {
  const name = platformPackage();
  try {
    const manifest = require.resolve(`${name}/package.json`);
    const file = process.platform === 'win32' ? 'flektorctl.exe' : 'flektorctl';
    return path.join(path.dirname(manifest), 'bin', file);
  } catch {
    console.error(
      `flektorctl: the package ${name} is not installed. It is an optional dependency of ` +
        '@flektor-io/cli: reinstall without --omit=optional on a supported platform.',
    );
    process.exit(1);
  }
}

const child = spawn(binaryPath(), process.argv.slice(2), { stdio: 'inherit' });
const forwarded = ['SIGINT', 'SIGTERM', 'SIGHUP'];
const forward = (signal) => child.kill(signal);
for (const signal of forwarded) process.on(signal, forward);

child.on('error', (error) => {
  console.error(`flektorctl: could not start the native binary: ${error.message}`);
  process.exit(1);
});
child.on('exit', (code, signal) => {
  for (const name of forwarded) process.removeListener(name, forward);
  if (signal) process.kill(process.pid, signal);
  else process.exit(code);
});
