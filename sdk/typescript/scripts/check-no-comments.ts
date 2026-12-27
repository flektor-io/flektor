import { readdirSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';

const root = resolve(import.meta.dirname, '../packages');
const bundlerIgnoreDirective =
  /^\/\* @vite-ignore \*\/ \/\* webpackIgnore: true \*\/ [A-Za-z_$][\w$]*(?:\.[A-Za-z_$][\w$]*)*$/u;

function files(directory: string): string[] {
  return readdirSync(directory, { withFileTypes: true }).flatMap((entry) => {
    const path = resolve(directory, entry.name);
    if (entry.isDirectory()) {
      if (
        entry.name === 'dist' ||
        entry.name === 'node_modules' ||
        entry.name === '.generated'
      )
        return [];
      return files(path);
    }
    return path.endsWith('.ts') || path.endsWith('.tsx') ? [path] : [];
  });
}

for (const path of files(root)) {
  const source = readFileSync(path, 'utf8');
  const lines = source.split('\n');
  let documentation = false;
  for (const [index, line] of lines.entries()) {
    const trimmed = line.trim();
    if (documentation) {
      if (trimmed.includes('*/')) documentation = false;
      continue;
    }
    if (trimmed.startsWith('/**')) {
      if (!trimmed.includes('*/')) documentation = true;
      continue;
    }
    if (trimmed.startsWith('// @ts-expect-error') && path.includes('__tests__'))
      continue;
    if (
      (path.includes('__tests__') ||
        path.includes('.test.') ||
        (path.includes('/fixtures/consumers/tests/') &&
          (path.endsWith('.spec.ts') || path.endsWith('.playwright.ts')))) &&
      (trimmed === '// Arrange' ||
        trimmed === '// Act' ||
        trimmed === '// Assert')
    )
      continue;
    if (trimmed.startsWith('// INVARIANT:')) continue;
    if (bundlerIgnoreDirective.test(trimmed)) continue;
    if (trimmed.startsWith('//') || trimmed.startsWith('/*'))
      throw new Error(
        `Only TSDoc and INVARIANT comments are allowed: ${path}:${index + 1}`,
      );
  }
}

process.stdout.write('TypeScript source comment policy passed\n');
