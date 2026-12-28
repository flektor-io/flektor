import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';

const entries = [
  'index',
  'code',
  'kernel',
  'runtime',
  'connect',
  'plugins',
  'nestjs',
  'testing',
  'unstable/authoring',
];
const packageRoot = resolve(import.meta.dirname, '../packages/sdk');
const baselineRoot = resolve(import.meta.dirname, '../api/typescript');
mkdirSync(baselineRoot, { recursive: true });

for (const entry of entries) {
  const source = resolve(packageRoot, 'dist', `${entry}.d.ts`);
  const baseline = resolve(baselineRoot, `${entry}.d.ts`);
  mkdirSync(dirname(baseline), { recursive: true });
  writeFileSync(baseline, normalize(readFileSync(source, 'utf8')));
}

function normalize(value: string): string {
  return value
    .replace(/\n?\/\/# sourceMappingURL=.*$/gm, '')
    .replace(/(\.\/[^"']+?)-[A-Za-z0-9_-]{6,}(\.d?\.ts|\.js)/g, '$1-<chunk>$2')
    .replace(/(\.\/[^"']+?)-[A-Za-z0-9_-]{6,}(\.cjs)/g, '$1-<chunk>$2');
}
