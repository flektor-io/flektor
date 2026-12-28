import { readdirSync, readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { resolve } from 'node:path';

import { fromJson, type DescMessage } from '@bufbuild/protobuf';
import {
  ListTimelineRequestSchema,
  WatchExecutionRequestSchema,
} from '../packages/client/.generated/proto/transport/proto/flektor_control_v1_pb.ts';
import { ContractFormats } from './contract-formats';

const root = resolve(import.meta.dirname, '../../..');
const Ajv2020 = createRequire(
  resolve(import.meta.dirname, '../packages/core/package.json'),
)('ajv/dist/2020.js');
const schemaDirectories = [resolve(root, 'contracts/1.0.0/schemas')];
const fixtureDirectory = resolve(root, 'contracts/1.0.0/fixtures');
const ajv = new Ajv2020({
  allErrors: true,
  allowUnionTypes: true,
  strict: false,
  validateFormats: true,
  logger: ContractFormats.logger(),
});
const schemas = new Map<string, Record<string, unknown>>();

for (const schemaDirectory of schemaDirectories)
  for (const file of readdirSync(schemaDirectory).filter((value) =>
    value.endsWith('.json'),
  )) {
    const source = JSON.parse(
      readFileSync(resolve(schemaDirectory, file), 'utf8'),
    ) as Record<string, unknown>;
    const schema = normalizeRefs(source) as Record<string, unknown>;
    schemas.set(`${schemaDirectory}/${file}`, schema);
  }

ContractFormats.assertKnown(schemas.values());
ContractFormats.register(ajv);

for (const schema of schemas.values()) ajv.addSchema(schema);

for (const [file, schema] of schemas) {
  if (!schema.$id) throw new Error(`Schema is missing $id: ${file}`);
  ajv.compile(schema);
}

const node = readFixture('node-manifest.json');
const nodeValidator = ajv.getSchema(
  'https://flektor.io/contracts/1.0.0/node-manifest.schema.json',
);
if (!nodeValidator?.(node)) throw new Error('Node manifest fixture is invalid');
if (nodeValidator({ ...node, unknown: true }))
  throw new Error('Node manifest accepts an unknown field');

const runtimeConfig = readFixture('runtime-config.snapshot.json');
const runtimeValidator = ajv.getSchema(
  'https://flektor.io/contracts/1.0.0/schemas/runtime-config.schema.json',
);
if (!runtimeValidator?.(runtimeConfig))
  throw new Error('Runtime config fixture is invalid');

const sourceBinding = readFixture('source-binding.json');
const sourceBindingValidator = ajv.getSchema(
  'https://flektor.dev/contracts/1.0.0/schemas/source-binding.schema.json',
);
if (!sourceBindingValidator?.(sourceBinding.record))
  throw new Error('Source binding fixture is invalid');

const errorEnvelopeFixture = readFixture('error-envelopes.json');
const errorEnvelopeValidator = ajv.getSchema(
  'https://flektor.io/contracts/1.0.0/error-envelopes.schema.json',
);
if (!errorEnvelopeValidator?.(errorEnvelopeFixture))
  throw new Error('Shared error envelope fixture is invalid');
const errorRegistry = JSON.parse(
  readFileSync(resolve(root, 'contracts/1.0.0/errors.json'), 'utf8'),
) as {
  errors: Array<{
    scope: string;
    code: string;
    category: string;
    retryable: boolean;
    terminal: boolean;
    pausable: boolean;
  }>;
};
for (const entry of errorEnvelopeFixture.cases as Array<{
  id: string;
  envelope: { scope: string; code: string; contractVersion: string };
  expected: {
    category: string;
    retryable: boolean;
    terminal: boolean;
    pausable: boolean;
  };
}>) {
  const descriptor =
    entry.envelope.contractVersion === '1.0.0'
      ? errorRegistry.errors.find(
          (candidate) =>
            candidate.scope === entry.envelope.scope &&
            candidate.code === entry.envelope.code,
        )
      : undefined;
  const expected = descriptor ?? {
    category: 'unknown',
    retryable: false,
    terminal: false,
    pausable: false,
  };
  if (
    entry.expected.category !== expected.category ||
    entry.expected.retryable !== expected.retryable ||
    entry.expected.terminal !== expected.terminal ||
    entry.expected.pausable !== expected.pausable
  )
    throw new Error(
      `Error fixture classification disagrees with catalog: ${entry.id}`,
    );
}

const authoringCorpus = readFixture('authoring-structural.json') as {
  documents?: unknown;
};
const authoringValidator = ajv.getSchema(
  'https://flektor.dev/contracts/1.0.0/schemas/authoring.schema.json',
);
if (!authoringValidator)
  throw new Error('Authoring schema validator is missing');
const authoringDocuments = authoringCorpus.documents;
if (!Array.isArray(authoringDocuments))
  throw new Error('Authoring structural fixture is missing documents');
for (const entry of authoringDocuments) {
  if (typeof entry !== 'object' || entry === null)
    throw new Error('Authoring structural fixture has a malformed case');
  const caseEntry = entry as Record<string, unknown>;
  const document = caseEntry.document;
  const expected = caseEntry.structurallyValid;
  if (typeof document !== 'object' || document === null)
    throw new Error(
      `Authoring fixture case is missing a document: ${String(caseEntry.name)}`,
    );
  if (typeof expected !== 'boolean')
    throw new Error(
      `Authoring fixture case is missing structural validity: ${String(caseEntry.name)}`,
    );
  const actual = authoringValidator(document);
  if (actual !== expected)
    throw new Error(
      `Authoring fixture mismatch for ${String(caseEntry.name)}: expected ${expected}, got ${actual}`,
    );
}

const connectMappingFixture = readFixture('connect-json-mapping.json') as {
  accepted: Array<{
    id: string;
    method: string;
    request: Record<string, unknown>;
  }>;
  rejected: Array<{
    id: string;
    method: string;
    request: Record<string, unknown>;
  }>;
};
const connectRequestSchemas: Record<string, DescMessage> = {
  '/flektor.control.v1.ControlService/ListTimeline': ListTimelineRequestSchema,
  '/flektor.control.v1.ControlService/WatchExecution':
    WatchExecutionRequestSchema,
};
for (const [accepted, cases] of [
  [true, connectMappingFixture.accepted],
  [false, connectMappingFixture.rejected],
] as const) {
  for (const entry of cases) {
    const schema = connectRequestSchemas[entry.method];
    if (!schema)
      throw new Error(
        `Connect JSON fixture has an unknown method: ${entry.id}`,
      );
    const actual = acceptsCanonicalConnectRequest(schema, entry.request);
    if (actual !== accepted)
      throw new Error(
        `Connect JSON fixture mismatch for ${entry.id}: expected ${accepted}, got ${actual}`,
      );
  }
}

process.stdout.write(
  `Validated ${schemas.size} schemas and shared JSON fixtures\n`,
);

function acceptsCanonicalConnectRequest(
  schema: DescMessage,
  request: Record<string, unknown>,
): boolean {
  try {
    if (!hasCanonicalFields(schema, request)) return false;
    const scopeField = schema.field.scope;
    const scope = request.scope;
    if (
      scopeField?.fieldKind !== 'message' ||
      !isRecord(scope) ||
      Object.keys(scopeField.message.field).some(
        (key) =>
          typeof scope[key] !== 'string' || !(scope[key] as string).length,
      )
    )
      return false;
    fromJson(schema, request);
    return true;
  } catch {
    return false;
  }
}

function hasCanonicalFields(
  descriptor: DescMessage,
  value: Record<string, unknown>,
): boolean {
  for (const [key, entry] of Object.entries(value)) {
    const field = descriptor.field[key];
    if (!field) return false;
    if (field.fieldKind === 'message' && isRecord(entry)) {
      if (!hasCanonicalFields(field.message, entry)) return false;
    } else if (field.fieldKind === 'list' && Array.isArray(entry)) {
      if (
        field.listKind === 'message' &&
        !entry.every(
          (item) => isRecord(item) && hasCanonicalFields(field.message, item),
        )
      )
        return false;
    } else if (field.fieldKind === 'map' && isRecord(entry)) {
      if (
        field.mapKind === 'message' &&
        !Object.values(entry).every(
          (item) => isRecord(item) && hasCanonicalFields(field.message, item),
        )
      )
        return false;
    }
  }
  return true;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function readFixture(file: string): Record<string, unknown> {
  return JSON.parse(
    readFileSync(resolve(fixtureDirectory, file), 'utf8'),
  ) as Record<string, unknown>;
}

function normalizeRefs(value: unknown, base?: string): unknown {
  if (Array.isArray(value))
    return value.map((entry) => normalizeRefs(entry, base));
  if (typeof value !== 'object' || value === null) return value;
  const object = value as Record<string, unknown>;
  const currentBase = typeof object.$id === 'string' ? object.$id : base;
  return Object.fromEntries(
    Object.entries(object).map(([key, entry]) => {
      if (key === '$ref' && typeof entry === 'string' && !entry.startsWith('#'))
        return [key, new URL(entry, currentBase).href];
      return [key, normalizeRefs(entry, currentBase)];
    }),
  );
}
