import { spawnSync } from 'node:child_process';
import { resolve } from 'node:path';

const root = resolve(import.meta.dirname, '../../..');
const pythonExecutable = process.platform === 'win32' ? 'python' : 'python3';
const result = spawnSync(
  pythonExecutable,
  [resolve(root, 'scripts/internal/check_generated_manifest.py')],
  { cwd: root, stdio: 'inherit' },
);
if (result.status !== 0)
  throw new Error('Generated manifest validation failed');
