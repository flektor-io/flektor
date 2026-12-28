import Ajv2020 from 'ajv/dist/2020.js';
import { describe, expect, test } from 'bun:test';
import { buildAuthoringSchema } from '../schema.js';
import { operationCatalog } from '../catalog.js';
import type { JsonObject } from '../types.js';

describe('operation-specific authoring schemas', () => {
  const operations = operationCatalog.names();
  const schema = buildAuthoringSchema(operations);
  const validate = new Ajv2020({
    allErrors: true,
    strict: false,
    validateFormats: false,
  }).compile(schema);

  test('agrees with the catalog validator for all operation examples and mutations', () => {
    let strictUnknownFieldCases = 0;
    for (const name of operations) {
      const details = operationCatalog.get(name, new Set());
      expect(details, name).toBeDefined();
      const input = details?.example ?? {};
      expect(operationCatalog.validateInput(name, input).valid, name).toBe(
        true,
      );
      const node: JsonObject = { id: 'schema-example', operation: name, input };
      expect(validate(document(node)), name).toBe(true);
      expect(
        validate(document({ ...node, __authoring_schema_probe: true })),
        `${name}: unknown node field`,
      ).toBe(false);

      const wrongType = { ...node, input: 'invalid-input-type' };
      expect(validate(document(wrongType)), `${name}: schema wrong type`).toBe(
        false,
      );
      expect(
        operationCatalog.validateInput(name, wrongType.input).valid,
        `${name}: catalog wrong type`,
      ).toBe(false);

      const inputSchema = details?.inputSchema;
      const required = inputSchema?.required;
      const missingRequired =
        Array.isArray(required) && typeof required[0] === 'string'
          ? omit(input, required[0])
          : null;
      const missingNode = { ...node, input: missingRequired };
      expect(
        validate(document(missingNode)),
        `${name}: schema missing required`,
      ).toBe(false);
      expect(
        operationCatalog.validateInput(name, missingRequired).valid,
        `${name}: catalog missing required`,
      ).toBe(false);

      const unknownFieldInput = {
        ...object(input),
        __authoring_schema_probe: true,
      };
      const unknownFieldNode = { ...node, input: unknownFieldInput };
      const schemaResult = validate(document(unknownFieldNode));
      const catalogResult = operationCatalog.validateInput(
        name,
        unknownFieldInput,
      ).valid;
      expect(schemaResult, `${name}: unknown field agreement`).toBe(
        catalogResult,
      );
      if (inputSchema?.additionalProperties === false) {
        strictUnknownFieldCases += 1;
        expect(schemaResult, `${name}: strict unknown field`).toBe(false);
      }
    }
    expect(strictUnknownFieldCases).toBeGreaterThan(0);
  });

  test('rejects unknown operation names', () => {
    expect(
      validate(
        document({ id: 'unknown', operation: 'unknown.operation', input: {} }),
      ),
    ).toBe(false);
  });

  test('subset output is sorted, compact, and deterministic', () => {
    const first = buildAuthoringSchema(['core.mapping', 'core.end']);
    const second = buildAuthoringSchema(['core.end', 'core.mapping']);
    expect(JSON.stringify(first)).toBe(JSON.stringify(second));
    expect((object(first.$defs).node as JsonObject).oneOf).toHaveLength(2);
    const base = object(object(first.$defs).authoringNodeBase);
    const operation = object(object(base.properties).operation);
    expect(operation['x-flektor-operation-kinds']).toEqual(['end', 'mapping']);
  });

  test('decoder-compatible profile removes references and preserves selected examples', () => {
    const compatible = buildAuthoringSchema(['core.mapping'], {
      decoderCompatible: true,
      maxDepth: 64,
      maxRefDepth: 8,
    });
    expect(containsReference(compatible)).toBe(false);
    expect(compatible.$defs).toBeUndefined();
    const compatibleValidate = new Ajv2020({ strict: false }).compile(
      compatible,
    );
    expect(
      compatibleValidate(
        document({
          id: 'decoder-example',
          operation: 'core.mapping',
          input: {},
        }),
      ),
    ).toBe(true);
  });

  test('decoder-compatible profile rejects schema branches beyond the depth bound', () => {
    const bounded = buildAuthoringSchema(['core.mapping'], {
      decoderCompatible: true,
      maxDepth: 1,
    });
    const boundedValidate = new Ajv2020({ strict: false }).compile(bounded);
    expect(
      boundedValidate(
        document({
          id: 'bounded-example',
          operation: 'core.mapping',
          input: {},
        }),
      ),
    ).toBe(false);
  });
});

function omit(value: JsonObject | undefined, key: string): JsonObject {
  const result = { ...object(value) };
  delete result[key];
  return result;
}

function document(node: JsonObject): JsonObject {
  const id = node.id;
  if (typeof id !== 'string')
    throw new TypeError('schema test node must have an id');
  return {
    apiVersion: '1.0.0',
    workflow: { id: 'authoring-schema-test', entry: [id] },
    nodes: [node],
  };
}

function object(value: unknown): JsonObject {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? (value as JsonObject)
    : {};
}

function containsReference(value: unknown): boolean {
  if (Array.isArray(value)) return value.some(containsReference);
  if (value === null || typeof value !== 'object') return false;
  return (
    ('$ref' in value && typeof value.$ref === 'string') ||
    Object.values(value).some(containsReference)
  );
}
