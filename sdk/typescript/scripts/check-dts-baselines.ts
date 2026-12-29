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
      `Declaration baseline mismatch for ${entry}; run update-dts-baselines.ts after review\n${firstDifference(expected, actual)}`,
    );
}

process.stdout.write('TypeScript declaration baselines match\n');

function firstDifference(expected: string, actual: string): string {
  const expectedLines = expected.split('\n');
  const actualLines = actual.split('\n');
  const index = expectedLines.findIndex(
    (line, position) => line !== actualLines[position],
  );
  const position = index === -1 ? expectedLines.length : index;
  return [
    `first difference at line ${position + 1}`,
    `- ${expectedLines[position] ?? '<end of file>'}`,
    `+ ${actualLines[position] ?? '<end of file>'}`,
  ].join('\n');
}

function normalize(value: string): string {
  return value
    .replace(/\n?\/\/# sourceMappingURL=.*$/gm, '')
    .replace(/(\.\/[^"']+?)-[A-Za-z0-9_-]{6,}(\.d?\.ts|\.js)/g, '$1-<chunk>$2')
    .replace(/(\.\/[^"']+?)-[A-Za-z0-9_-]{6,}(\.cjs)/g, '$1-<chunk>$2');
}
