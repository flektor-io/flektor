import generatedSchema from './generated/authoring-operations.schema.json' with {
  type: 'json',
};
import type { JsonObject, JsonValue } from './types.js';

export type AuthoringSchemaOptions = {
  readonly coreKinds?: readonly string[];
  readonly decoderCompatible?: boolean;
  readonly maxDepth?: number;
  readonly maxRefDepth?: number;
};

const fullSchema = generatedSchema as JsonObject;
const maximumSchemaDepth = 128;
const maximumReferenceDepth = 16;

/** Builds a deterministic authoring schema for a selected operation subset. */
export function buildAuthoringSchema(
  operations: readonly string[],
  options: AuthoringSchemaOptions = {},
): JsonObject {
  const selectedNames = new Set(operations);
  if (selectedNames.size === 0)
    throw new TypeError('at least one operation is required');

  const schema = structuredClone(fullSchema);
  const definitions = schema.$defs as JsonObject;
  const node = definitions.node as JsonObject;
  const branches = node.oneOf as JsonObject[];
  const branchesByName = new Map(
    branches.map((branch) => [operationName(branch), branch]),
  );
  const unknown = [...selectedNames].filter(
    (name) => !branchesByName.has(name),
  );
  if (unknown.length > 0)
    throw new TypeError(`unknown catalog operation: ${unknown.join(', ')}`);

  const selectedBranches = branches.filter((branch) =>
    selectedNames.has(operationName(branch)),
  );
  if (selectedBranches.length === 0)
    throw new TypeError('at least one catalog operation is required');
  node.oneOf = selectedBranches;

  const inputDefinitions = definitions.authoringOperationInputs as JsonObject;
  const selectedInputDefinitions = new Set(
    selectedBranches.flatMap((branch) => {
      const properties = asObject(branch.properties);
      const input = asObject(properties.input);
      const reference = input.$ref;
      if (typeof reference !== 'string') return [];
      return [reference.split('/').at(-2) ?? ''];
    }),
  );
  definitions.authoringOperationInputs = Object.fromEntries(
    Object.entries(inputDefinitions).filter(([name]) =>
      selectedInputDefinitions.has(name),
    ),
  );

  const baseNode = definitions.authoringNodeBase as JsonObject;
  const baseProperties = asObject(baseNode.properties);
  const operationProperty = asObject(baseProperties.operation);
  const allCoreKinds = operationProperty['x-flektor-operation-kinds'];
  if (!Array.isArray(allCoreKinds))
    throw new TypeError('generated schema has no core operation kinds');
  const allowedCoreKinds = allCoreKinds.filter(
    (kind): kind is string => typeof kind === 'string',
  );
  const requestedCoreKinds =
    options.coreKinds ??
    [...selectedNames]
      .map(coreKindForOperation)
      .filter((kind): kind is string => kind !== undefined);
  const requestedCoreKindSet = new Set(requestedCoreKinds);
  const unknownCoreKinds = requestedCoreKinds.filter(
    (kind) => !allowedCoreKinds.includes(kind),
  );
  if (unknownCoreKinds.length > 0)
    throw new TypeError(
      `unknown core operation kind: ${unknownCoreKinds.join(', ')}`,
    );
  operationProperty['x-flektor-operation-kinds'] = allowedCoreKinds.filter(
    (kind) => requestedCoreKindSet.has(kind),
  );

  schema['x-flektor-missing-input-schema-count'] = selectedBranches.filter(
    (branch) => branch['x-flektor-input-schema-missing'] === true,
  ).length;

  if (options.decoderCompatible !== true) return schema;
  const maxRefDepth = options.maxRefDepth ?? 8;
  if (
    !Number.isInteger(maxRefDepth) ||
    maxRefDepth < 1 ||
    maxRefDepth > maximumReferenceDepth
  )
    throw new RangeError(
      `maxRefDepth must be an integer from 1 to ${maximumReferenceDepth}`,
    );
  const inlined = inlineReferences(schema, maxRefDepth);
  if (isObject(inlined)) delete inlined.$defs;
  const maxDepth = options.maxDepth ?? 64;
  if (
    !Number.isInteger(maxDepth) ||
    maxDepth < 1 ||
    maxDepth > maximumSchemaDepth
  )
    throw new RangeError(
      `maxDepth must be an integer from 1 to ${maximumSchemaDepth}`,
    );
  return limitSchemaNesting(asObject(inlined), maxDepth);
}

function operationName(branch: JsonObject): string {
  const properties = asObject(branch.properties);
  const operation = asObject(properties.operation);
  if (typeof operation.const !== 'string')
    throw new TypeError(
      'generated schema contains a branch without an operation',
    );
  return operation.const;
}

function coreKindForOperation(name: string): string | undefined {
  if (!name.startsWith('core.')) return undefined;
  const kind = name.slice('core.'.length);
  return kind === 'state' ? 'STATE' : kind;
}

function inlineReferences(schema: JsonObject, maxRefDepth: number): JsonValue {
  function resolveReference(reference: string): JsonValue {
    if (!reference.startsWith('#/'))
      throw new TypeError(
        'decoder-compatible schemas require local references',
      );
    let value: JsonValue = schema;
    for (const encodedPart of reference.slice(2).split('/')) {
      const part = encodedPart.replaceAll('~1', '/').replaceAll('~0', '~');
      if (!isObject(value) || !(part in value))
        throw new TypeError(
          'generated schema contains an unresolved local reference',
        );
      const nextValue: JsonValue | undefined = value[part];
      if (nextValue === undefined)
        throw new TypeError(
          'generated schema contains an unresolved local reference',
        );
      value = nextValue;
    }
    return value;
  }

  function visit(value: JsonValue, depth: number): JsonValue {
    if (Array.isArray(value)) return value.map((item) => visit(item, depth));
    if (!isObject(value)) return value;
    const reference = value.$ref;
    if (typeof reference === 'string') {
      if (depth >= maxRefDepth) return false;
      const target = visit(resolveReference(reference), depth + 1);
      const siblings = Object.fromEntries(
        Object.entries(value)
          .filter(([key]) => key !== '$ref')
          .map(([key, child]) => [key, visit(child, depth)]),
      );
      if (Object.keys(siblings).length === 0) return target;
      if (target === false) return false;
      if (target === true) return siblings;
      return { allOf: [target, siblings] };
    }
    return Object.fromEntries(
      Object.entries(value).map(([key, child]) => [key, visit(child, depth)]),
    );
  }

  return visit(schema, 0);
}

function limitSchemaNesting(schema: JsonObject, maxDepth: number): JsonObject {
  function visit(value: JsonValue, depth: number): JsonValue {
    if (depth >= maxDepth) return false;
    if (!isObject(value)) return value;
    const result = structuredClone(value);
    for (const keyword of [
      '$defs',
      'dependentSchemas',
      'patternProperties',
      'properties',
    ]) {
      const definitions = result[keyword];
      if (definitions === undefined || !isObject(definitions)) continue;
      result[keyword] = Object.fromEntries(
        Object.entries(definitions).map(([name, child]) => [
          name,
          visit(child, depth + 1),
        ]),
      );
    }
    for (const keyword of [
      'additionalProperties',
      'contains',
      'else',
      'if',
      'items',
      'not',
      'propertyNames',
      'then',
      'unevaluatedItems',
      'unevaluatedProperties',
    ]) {
      const child = result[keyword];
      if (child !== undefined) result[keyword] = visit(child, depth + 1);
    }
    for (const keyword of ['allOf', 'anyOf', 'oneOf', 'prefixItems']) {
      const children = result[keyword];
      if (Array.isArray(children))
        result[keyword] = children.map((child) => visit(child, depth + 1));
    }
    return result;
  }

  return asObject(visit(schema, 0));
}

function asObject(value: JsonValue | undefined): JsonObject {
  if (value === null || typeof value !== 'object' || Array.isArray(value))
    throw new TypeError('generated schema contains an invalid object');
  return value;
}

function isObject(value: JsonValue): value is JsonObject {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}
