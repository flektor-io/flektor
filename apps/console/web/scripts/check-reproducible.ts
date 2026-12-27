import { createHash } from 'node:crypto';
import { readdir, readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { spawnSync } from 'node:child_process';

const root = new URL('../', import.meta.url).pathname;

function build(): void {
  const result = spawnSync('bun', ['run', 'build'], { cwd: root, stdio: 'inherit' });
  if (result.status !== 0) process.exit(result.status ?? 1);
}

async function digestDirectory(path: string): Promise<string> {
  const names = (await readdir(path, { withFileTypes: true })).sort((left, right) => left.name.localeCompare(right.name));
  const hash = createHash('sha256');
  for (const entry of names) {
    const fullPath = join(path, entry.name);
    hash.update(entry.name);
    if (entry.isDirectory()) hash.update(await digestDirectory(fullPath));
    else hash.update(await readFile(fullPath));
  }
  return hash.digest('hex');
}

build();
const first = await digestDirectory(join(root, 'dist'));
build();
const second = await digestDirectory(join(root, 'dist'));
if (first !== second) {
  console.error(`Console build is not reproducible: ${first} != ${second}`);
  process.exit(1);
}
console.log(`Reproducible console asset digest: ${first}`);
