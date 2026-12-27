import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import {
  expressionCatalogVersion,
  operatorCatalog,
} from '../packages/core/src/expressions.generated.js';
import { referencePrefixes } from '../packages/core/src/references.js';

type JsonObject = Record<string, unknown>;

const workspace = resolve(import.meta.dirname, '..');
const repository = resolve(workspace, '../..');
const output = resolve(workspace, 'packages/authoring/src/generated');
const operationCatalog = readJson(
  resolve(repository, 'contracts/1.0.0/operation-catalog.json'),
) as JsonObject & {
  contractVersion: string;
  digest: string;
  operations: (JsonObject & {
    name: string;
    area: string;
    description: string;
    summary: string;
    inputSchema: JsonObject;
    outputSchema: JsonObject;
    limits: JsonObject;
    effect: JsonObject;
    examples: (JsonObject & { node: JsonObject })[];
  })[];
  patterns: (JsonObject & { pattern: string; document: JsonObject })[];
};
const operationSchema = readJson(
  resolve(
    repository,
    'contracts/1.0.0/schemas/authoring-operations.schema.json',
  ),
);
const authoringProfileSchema = readJson(
  resolve(repository, 'contracts/1.0.0/schemas/authoring-profile.schema.json'),
);

const generatedOperations: JsonObject[] = operationCatalog.operations.map(
  (operation) => {
    const example = object(operation.examples[0]?.node.input);
    if (example === undefined)
      throw new Error(`missing generated input example for ${operation.name}`);
    return {
      area: operation.area,
      description: operation.description || operation.summary,
      effectClass: operation.effect.class ?? null,
      example,
      inputSchema: operation.inputSchema,
      limits: operation.limits,
      name: operation.name,
      outputShape: operation.outputSchema,
      schemaSource: 'contracts/1.0.0/operation-catalog.json',
    };
  },
);
const generatedPatterns = operationCatalog.patterns.map((pattern) => ({
  pattern: pattern.pattern,
  document: pattern.document,
}));
const unavailableInputSchemas: string[] = [];

const operatorData = operatorCatalog.map((operator) => ({
  argumentKinds: operator.argumentKinds,
  name: operator.name,
  result: operator.result,
  shape: operator.shape,
  summary: operator.summary,
}));
const references = referencePrefixes.map((prefix) => prefix);
const payload = {
  contractVersion: operationCatalog.contractVersion,
  expressionCatalogVersion,
  operations: generatedOperations,
  references,
  operators: operatorData,
};
const metadata = {
  authoringApiVersion: '1.0.0',
  catalogDigest: `sha256:${createHash('sha256').update(stableJson(payload)).digest('hex')}`,
  contractVersion: operationCatalog.contractVersion,
  engineVersion: '1.0.0',
  expressionCatalogVersion,
  operationCatalogDigest: operationCatalog.digest,
  schemaVersion: 1,
};

if (!process.argv.includes('--check')) mkdirSync(output, { recursive: true });
writeJson('operations.json', generatedOperations);
writeJson('pattern-examples.json', generatedPatterns);
writeJson('expression-operators.json', operatorData);
writeJson('reference-prefixes.json', references);
writeJson('unavailable-input-schemas.json', unavailableInputSchemas);
writeJson('authoring-operations.schema.json', operationSchema);
writeJson('authoring-profile.schema.json', authoringProfileSchema);
writeJson('catalog-metadata.json', metadata);
process.stdout.write(
  `${process.argv.includes('--check') ? 'Checked' : 'Generated'} ${generatedOperations.length} authoring operations, ${operatorData.length} expression operators, and ${unavailableInputSchemas.length} operations without an input schema\n`,
);

function readJson(path: string): unknown {
  return JSON.parse(readFileSync(path, 'utf8')) as unknown;
}

function writeJson(name: string, value: unknown): void {
  const path = resolve(output, name);
  const serialized = `${JSON.stringify(value, null, 2)}\n`;
  if (process.argv.includes('--check')) {
    if (!existsSync(path) || readFileSync(path, 'utf8') !== serialized) {
      process.stderr.write(`Stale authoring data: ${path}\n`);
      process.exitCode = 1;
    }
    return;
  }
  writeFileSync(path, serialized);
}

function object(value: unknown): JsonObject | undefined {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? (value as JsonObject)
    : undefined;
}

function stableJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(stableJson).join(',')}]`;
  const current = object(value);
  if (current === undefined) return JSON.stringify(value);
  return `{${Object.keys(current)
    .sort()
    .map((key) => `${JSON.stringify(key)}:${stableJson(current[key])}`)
    .join(',')}}`;
}
