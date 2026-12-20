import { spawnSync } from 'node:child_process';
import { resolve } from 'node:path';

const workspace = resolve(import.meta.dirname, '..');
const repositoryRoot = resolve(workspace, '../..');
const python = process.platform === 'win32' ? 'python' : 'python3';
const result = spawnSync(
  python,
  [resolve(repositoryRoot, 'scripts/release/package_native_hosts.py')],
  { cwd: repositoryRoot, stdio: 'inherit' },
);
if (result.status !== 0)
  throw new Error('Unable to stage the embedded Flektor Host SDK assets');
