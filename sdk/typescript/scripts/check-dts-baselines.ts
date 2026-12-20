import { existsSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';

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

for (const entry of entries) {
  const generated = resolve(packageRoot, 'dist', `${entry}.d.ts`);
  const baseline = resolve(baselineRoot, `${entry}.d.ts`);
  if (!existsSync(generated) || !existsSync(baseline))
    throw new Error(`Missing declaration baseline for ${entry}`);
  const actual = normalize(readFileSync(generated, 'utf8'));
  const expected = readFileSync(baseline, 'utf8');
  if (actual !== expected)
    throw new Error(
      `Declaration baseline mismatch for ${entry}; run update-dts-baselines.ts after review`,
    );
}

process.stdout.write('TypeScript declaration baselines match\n');

function normalize(value: string): string {
  return value
    .replace(/\n?\/\/# sourceMappingURL=.*$/gm, '')
    .replace(/(\.\/[^"']+?)-[A-Za-z0-9_-]{6,}(\.d?\.ts|\.js)/g, '$1-<chunk>$2')
    .replace(/(\.\/[^"']+?)-[A-Za-z0-9_-]{6,}(\.cjs)/g, '$1-<chunk>$2');
}
