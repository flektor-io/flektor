import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';

const workspace = resolve(import.meta.dirname, '..');
const root = resolve(workspace, '../..');
const operations = JSON.parse(
  readFileSync(resolve(root, 'contracts/1.0.0/operations.json'), 'utf8'),
) as { operations?: unknown };
const outputDirectory = resolve(workspace, 'packages/core/.generated/catalog');
mkdirSync(outputDirectory, { recursive: true });
writeFileSync(
  resolve(outputDirectory, 'operations.json'),
  `${JSON.stringify(operations.operations ?? operations, null, 2)}\n`,
);
