import { isJsonValue } from '@flektor-io/core';
import type { JsonObject, JsonValue } from '@flektor-io/types';

const MAX_FUNCTION_ARGUMENTS = 16;
const MAX_FUNCTION_RESULT_BYTES = 256 * 1024;
const DEFAULT_FUNCTION_TIMEOUT_MS = 100;

export type ApplicationExpressionFunction = {
  readonly name: string;
  readonly version: string;
  readonly args: number;
  readonly argsSchema?: readonly JsonObject[];
  readonly resultSchema?: JsonObject;
  readonly fn: (...args: JsonValue[]) => JsonValue | Promise<JsonValue>;
};

export type ExpressionFunctionInvocation = {
  readonly callKey: string;
  readonly name: string;
  readonly version: string;
  readonly args: readonly JsonValue[];
};

export type ExpressionFunctionResult =
  | { readonly callKey: string; readonly value: JsonValue }
  | { readonly callKey: string; readonly errorCode: string };

type RegisteredFunction = {
  readonly definition: ApplicationExpressionFunction;
};

/** Mutable application registry shared with the managed Host's PortBridge. */
export class ApplicationExpressionFunctionRegistry {
  private readonly functions = new Map<string, RegisteredFunction>();

  register(definition: ApplicationExpressionFunction): void {
    validateDefinition(definition);
    const key = functionKey(definition.name, definition.version);
    if (this.functions.has(key))
      throw new TypeError(
        'expression function name and version are already registered',
      );
    this.functions.set(key, { definition });
  }

  supports(declaration: unknown): boolean {
    if (!isRecord(declaration)) return false;
    const name = declaration.name;
    const version = declaration.version;
    const args = declaration.args;
    if (typeof name !== 'string' || typeof version !== 'string') return false;
    const registered = this.functions.get(functionKey(name, version));
    return registered?.definition.args === args;
  }

  validateWorkflow(definition: unknown): void {
    const document = workflowDocument(definition);
    if (!isRecord(document) || !Array.isArray(document.functions)) return;
    for (const declaration of document.functions) {
      if (!this.supports(declaration))
        throw new TypeError(
          'FLEKTOR.EXPR.FUNCTION_UNREGISTERED: the application has no matching function registration',
        );
    }
  }

  async resolveBatch(calls: unknown): Promise<ExpressionFunctionResult[]> {
    if (!Array.isArray(calls) || calls.length > 64)
      throw new TypeError('expression function batch is invalid');
    return Promise.all(calls.map((call) => this.resolveOne(call)));
  }

  private async resolveOne(value: unknown): Promise<ExpressionFunctionResult> {
    if (
      !isRecord(value) ||
      typeof value.callKey !== 'string' ||
      typeof value.name !== 'string' ||
      typeof value.version !== 'string' ||
      !Array.isArray(value.args) ||
      !value.args.every(isJsonValue)
    )
      throw new TypeError('expression function invocation is invalid');
    const call = value as unknown as ExpressionFunctionInvocation;
    const registered = this.functions.get(functionKey(call.name, call.version));
    if (
      registered === undefined ||
      registered.definition.args !== call.args.length
    )
      return { callKey: call.callKey, errorCode: 'FUNCTION_UNREGISTERED' };
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const result = await Promise.race([
        Promise.resolve(registered.definition.fn(...call.args)),
        new Promise<never>((_resolve, reject) => {
          timer = setTimeout(
            () => reject(new ExpressionFunctionError('FUNCTION_TIMEOUT')),
            DEFAULT_FUNCTION_TIMEOUT_MS,
          );
        }),
      ]);
      if (!isJsonValue(result))
        return { callKey: call.callKey, errorCode: 'FUNCTION_RESULT_INVALID' };
      const encoded = JSON.stringify(result);
      if (
        encoded === undefined ||
        Buffer.byteLength(encoded, 'utf8') > MAX_FUNCTION_RESULT_BYTES
      )
        return {
          callKey: call.callKey,
          errorCode: 'FUNCTION_RESULT_TOO_LARGE',
        };
      return { callKey: call.callKey, value: result };
    } catch (error) {
      return {
        callKey: call.callKey,
        errorCode:
          error instanceof ExpressionFunctionError
            ? error.code
            : 'FUNCTION_FAILED',
      };
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }
}

/** Public registration facade exposed as `app.functions`. */
export class ApplicationFunctions {
  constructor(
    private readonly registry: ApplicationExpressionFunctionRegistry,
    private readonly enabled: boolean,
  ) {}

  register(definition: ApplicationExpressionFunction): void {
    if (!this.enabled)
      throw new TypeError(
        'expression functions can only be registered on a managed Host',
      );
    this.registry.register(definition);
  }
}

export class ExpressionFunctionError extends Error {
  constructor(readonly code: string) {
    super(code);
    this.name = 'ExpressionFunctionError';
  }
}

function validateDefinition(definition: ApplicationExpressionFunction): void {
  if (!isRecord(definition))
    throw new TypeError('expression function registration is invalid');
  if (
    !/^[a-z][a-z0-9_]*(\.[a-zA-Z][a-zA-Z0-9_]*)+$/.test(definition.name) ||
    definition.name.startsWith('flektor.') ||
    definition.name.startsWith('core.')
  )
    throw new TypeError(
      'expression function name must be a qualified application name',
    );
  if (definition.version.trim() === '')
    throw new TypeError('expression function version must not be empty');
  if (
    !Number.isInteger(definition.args) ||
    definition.args < 0 ||
    definition.args > MAX_FUNCTION_ARGUMENTS
  )
    throw new RangeError('expression function arity must be between 0 and 16');
  if (
    definition.argsSchema !== undefined &&
    definition.argsSchema.length !== definition.args
  )
    throw new RangeError(
      'expression function argument schemas must match its arity',
    );
  if (typeof definition.fn !== 'function')
    throw new TypeError(
      'expression function implementation must be a function',
    );
}

function workflowDocument(definition: unknown): unknown {
  return isRecord(definition) && 'document' in definition
    ? definition.document
    : definition;
}

function functionKey(name: string, version: string): string {
  return `${name}\0${version}`;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}
