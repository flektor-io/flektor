import Ajv2020, { type ValidateFunction } from 'ajv/dist/2020.js';
import generatedMetadata from './generated/catalog-metadata.json' with {
  type: 'json',
};
import generatedOperations from './generated/operations.json' with {
  type: 'json',
};
import generatedOperators from './generated/expression-operators.json' with {
  type: 'json',
};
import generatedPrefixes from './generated/reference-prefixes.json' with {
  type: 'json',
};
import generatedUnavailableSchemas from './generated/unavailable-input-schemas.json' with {
  type: 'json',
};
import type { JsonObject } from './types.js';
import type { OperationDetails, OperationSummary } from './types.js';

export type OperationDefinition = {
  readonly name: string;
  readonly area: string;
  readonly description: string;
  readonly effectClass: string | null;
  readonly inputSchema: JsonObject;
  readonly outputShape: JsonObject;
  readonly limits: JsonObject;
  readonly example: JsonObject;
  readonly schemaSource: string;
};

export type ExpressionOperatorDefinition = {
  readonly name: string;
  readonly argumentKinds: readonly string[];
  readonly result: string;
  readonly shape: JsonObject;
  readonly summary: string;
};

export const authoringCatalogMetadata = generatedMetadata as {
  readonly authoringApiVersion: string;
  readonly catalogDigest: string;
  readonly contractVersion: string;
  readonly engineVersion: string;
  readonly expressionCatalogVersion: number;
  readonly operationCatalogDigest: string;
  readonly schemaVersion: number;
};

const operations = generatedOperations as OperationDefinition[];
const operators = generatedOperators as ExpressionOperatorDefinition[];
const prefixes = generatedPrefixes as string[];
const unavailableInputSchemas = generatedUnavailableSchemas as string[];
const operationByName = new Map(
  operations.map((operation) => [operation.name, operation]),
);
const validator = createValidator();
const validators = new Map<string, ValidateFunction>();

export const catalogCoverage = {
  cataloguedOperations: operations.length,
  operationsWithoutInputSchema: unavailableInputSchemas,
};

export class OperationCatalog {
  list(allowed: ReadonlySet<string>, filter?: string): OperationSummary[] {
    const normalized = filter?.trim().toLowerCase();
    return operations
      .filter(
        (operation) =>
          normalized === undefined ||
          normalized.length === 0 ||
          operation.name.toLowerCase().includes(normalized) ||
          operation.area.toLowerCase().includes(normalized) ||
          operation.description.toLowerCase().includes(normalized),
      )
      .map((operation) => ({
        name: operation.name,
        area: operation.area,
        description: operation.description,
        ...(operation.effectClass === null
          ? {}
          : { effectClass: operation.effectClass }),
        allowed: allowed.has(operation.name),
      }));
  }

  get(
    name: string,
    allowed: ReadonlySet<string>,
  ): OperationDetails | undefined {
    const operation = operationByName.get(name);
    if (operation === undefined) return undefined;
    return {
      name: operation.name,
      area: operation.area,
      description: operation.description,
      ...(operation.effectClass === null
        ? {}
        : { effectClass: operation.effectClass }),
      allowed: allowed.has(operation.name),
      inputSchema: operation.inputSchema,
      outputShape: operation.outputShape,
      limits: operation.limits,
      example: operation.example,
      schemaAvailable: true,
      schemaSource: operation.schemaSource,
    };
  }

  has(name: string): boolean {
    return operationByName.has(name);
  }

  names(): string[] {
    return operations.map((operation) => operation.name);
  }

  expressionOperators(): readonly ExpressionOperatorDefinition[] {
    return operators;
  }

  referencePrefixes(): readonly string[] {
    return prefixes;
  }

  unavailableSchemas(): readonly string[] {
    return unavailableInputSchemas;
  }

  validateInput(
    operationName: string,
    input: unknown,
  ): {
    readonly valid: boolean;
    readonly errors: readonly { path: string; keyword: string }[];
  } {
    const operation = operationByName.get(operationName);
    if (operation === undefined)
      return {
        valid: false,
        errors: [{ path: '/operation', keyword: 'unknown_operation' }],
      };
    let operationValidator = validators.get(operationName);
    if (operationValidator === undefined) {
      try {
        const schemaId = operation.inputSchema.$id;
        operationValidator =
          (typeof schemaId === 'string'
            ? validator.getSchema(schemaId)
            : undefined) ?? validator.compile(operation.inputSchema);
      } catch {
        return {
          valid: false,
          errors: [{ path: '/input', keyword: 'schema_unavailable' }],
        };
      }
      validators.set(operationName, operationValidator);
    }
    const valid = operationValidator(input);
    return {
      valid: valid === true,
      errors: (operationValidator.errors ?? []).map((error) => ({
        path: error.instancePath || '/input',
        keyword: error.keyword,
      })),
    };
  }
}

export const operationCatalog = new OperationCatalog();

function createValidator(): Ajv2020 {
  const instance = new Ajv2020({
    allErrors: true,
    strict: false,
    validateFormats: false,
  });
  const schemas = new Map<string, Record<string, unknown>>();
  for (const operation of operations)
    for (const schema of [operation.inputSchema, operation.outputShape]) {
      const id = schema.$id;
      if (typeof id === 'string') schemas.set(id, schema);
    }
  for (const schema of schemas.values()) instance.addSchema(schema);
  return instance;
}
