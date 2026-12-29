import generatedOperations from '../.generated/catalog/operations.json' with {
  type: 'json',
};
import { digestJsonWithPrefix } from './digest.js';
import type { JsonObject } from './types/json.js';

export type OperationDefinition = {
  name: string;
  capabilities: string[];
  inputSchema?: JsonObject;
  outputSchema?: JsonObject;
  limits?: JsonObject;
  effect?: {
    class?: EffectClass;
    effectFrom?: string;
    keyPlacement?: string;
    dedupWindowMs?: number;
  };
  effectVariants?: Record<
    string,
    { class: EffectClass; keyPlacement?: string; dedupWindowMs?: number }
  >;
};

export type EffectClass =
  'pure' | 'idempotent' | 'idempotent_by_key' | 'at_least_once';

const coreOperations = generatedOperations as OperationDefinition[];

export class OperationCatalog {
  private readonly operations = new Map<string, OperationDefinition>();
  readonly version: string;

  constructor(
    definitions: OperationDefinition[] = coreOperations,
    version = '1.0.0',
  ) {
    this.version = version;
    for (const definition of definitions)
      this.operations.set(definition.name, definition);
  }

  add(definition: OperationDefinition): this {
    this.operations.set(definition.name, definition);
    return this;
  }

  get(name: string): OperationDefinition | undefined {
    return this.operations.get(name);
  }

  has(name: string): boolean {
    return this.operations.has(name);
  }

  effectClass(name: string, input: JsonObject): EffectClass | undefined {
    const operation = this.get(name);
    if (operation === undefined) return undefined;
    const declaration = operation.effect;
    if (declaration === undefined) return undefined;
    if (declaration.class !== undefined) return declaration.class;
    if (declaration.effectFrom === undefined) return undefined;
    const value =
      stringAtPath(input, declaration.effectFrom) ??
      defaultAtPath(operation.inputSchema, declaration.effectFrom);
    return value === undefined
      ? undefined
      : operation.effectVariants?.[value]?.class;
  }

  values(): OperationDefinition[] {
    return [...this.operations.values()];
  }

  toJSON(): JsonObject {
    return {
      version: this.version,
      operations: this.values().map((operation) => operationJson(operation)),
      digest: this.digest(),
    };
  }

  payloadJSON(): JsonObject {
    return {
      version: this.version,
      operations: this.values().map((operation) => operationJson(operation)),
    };
  }

  digest(): string {
    return digestJsonWithPrefix(
      this.payloadJSON(),
      'flektor.operation-catalog.v1\0',
    );
  }
}

function stringAtPath(value: JsonObject, path: string): string | undefined {
  let current: unknown = value;
  for (const segment of path.split('.')) {
    if (
      current === null ||
      typeof current !== 'object' ||
      Array.isArray(current)
    )
      return undefined;
    current = (current as Record<string, unknown>)[segment];
  }
  return typeof current === 'string' ? current : undefined;
}

function defaultAtPath(
  schema: JsonObject | undefined,
  path: string,
): string | undefined {
  let current: unknown = schema;
  for (const segment of path.split('.')) {
    if (
      current === null ||
      typeof current !== 'object' ||
      Array.isArray(current)
    )
      return undefined;
    const properties = (current as Record<string, unknown>).properties;
    if (
      properties === null ||
      typeof properties !== 'object' ||
      Array.isArray(properties)
    )
      return undefined;
    current = (properties as Record<string, unknown>)[segment];
  }
  if (current === null || typeof current !== 'object' || Array.isArray(current))
    return undefined;
  const value = (current as Record<string, unknown>).default;
  return typeof value === 'string' ? value : undefined;
}

function operationJson(definition: OperationDefinition): JsonObject {
  const value: JsonObject = {
    name: definition.name,
    capabilities: definition.capabilities,
    inputSchema: definition.inputSchema ?? {},
    outputSchema: definition.outputSchema ?? {},
    limits: definition.limits ?? {},
    ...(definition.effect === undefined ? {} : { effect: definition.effect }),
    ...(definition.effectVariants === undefined
      ? {}
      : { effectVariants: definition.effectVariants }),
  };
  return value;
}
