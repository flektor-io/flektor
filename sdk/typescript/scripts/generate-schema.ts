import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { spawnSync } from 'node:child_process';
import { compile } from 'json-schema-to-typescript';

const workspace = resolve(import.meta.dirname, '..');
const root = resolve(workspace, '../..');
const outputDirectory = resolve(workspace, 'packages/core/.generated/schema');
mkdirSync(outputDirectory, { recursive: true });
for (const [name, source] of [
  ['authoring', 'contracts/1.0.0/schemas/authoring.schema.json'],
] as const) {
  const schema = JSON.parse(
    readFileSync(resolve(root, source), 'utf8'),
  ) as Record<string, unknown>;
  const declarations = await compile(schema, 'AuthoringDocumentGenerated', {
    bannerComment: '',
  });
  writeFileSync(
    resolve(outputDirectory, `${name}.schema.json`),
    `${JSON.stringify(schema, null, 2)}\n`,
  );
  writeFileSync(resolve(outputDirectory, `${name}.generated.ts`), declarations);
}
{
  const schema = JSON.parse(
    readFileSync(
      resolve(root, 'contracts/1.0.0/schemas/runtime-config.schema.json'),
      'utf8',
    ),
  ) as Record<string, unknown>;
  const outputPath = resolve(
    workspace,
    'packages/contracts/src/runtime-config-schema.generated.ts',
  );
  writeFileSync(
    outputPath,
    `export const runtimeConfigSchema = ${JSON.stringify(schema, null, 2)} as const;\n`,
  );
  const format = spawnSync(
    resolve(workspace, 'node_modules/.bin/biome'),
    ['format', '--write', outputPath],
    { cwd: workspace, stdio: 'inherit' },
  );
  if (format.status !== 0) process.exit(format.status ?? 1);
}
