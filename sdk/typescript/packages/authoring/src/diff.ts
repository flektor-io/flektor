import {
  engineValue,
  RustEngineUtilityError,
  rustEngineUtilities,
} from '@flektor-io/types';
import type { JsonObject, StructuralDifference } from './types.js';
import { serializedByteLength } from './validate.js';

const MAX_DIFFERENCES = 100;
const MAX_DEPTH = 32;
const MAX_COMPARISON_DOCUMENT_BYTES = 1_048_576;
const MAX_COMPARISON_CHANGES = 10_000;
const visibleKeys = new Set([
  'apiVersion',
  'workflow',
  'entry',
  'nodes',
  'edges',
  'id',
  'operation',
  'input',
  'output',
  'kind',
  'payload',
  'eventName',
  'correlationKey',
  'timeoutMs',
  'retries',
  'maxAttempts',
  'backoffMs',
  'defers',
  'target',
  'workflowId',
  'version',
  'runOn',
  'idempotency',
  'expression',
  'value',
  'from',
  'to',
  'on',
  'when',
  'all',
  'any',
  'set',
  'scope',
  'op',
  'key',
  'durationMs',
]);

export type DefinitionComparisonOptions = {
  readonly detectRenames?: boolean;
  readonly includeValues?: boolean;
  readonly sensitivePaths?: readonly string[];
  readonly maxChanges?: number;
};

export type DefinitionComparison = {
  readonly schemaVersion: '1';
  readonly truncated: boolean;
  readonly diff: JsonObject;
};

export function compareDefinitions(
  base: unknown,
  target: unknown,
  options: DefinitionComparisonOptions = {},
): DefinitionComparison {
  const baseJson = comparisonDocumentJson(base);
  const targetJson = comparisonDocumentJson(target);
  if (
    options.maxChanges !== undefined &&
    (!Number.isInteger(options.maxChanges) ||
      options.maxChanges < 0 ||
      options.maxChanges > MAX_COMPARISON_CHANGES)
  )
    throw new RustEngineUtilityError(
      'INVALID_INPUT',
      'Workflow comparison options are invalid',
    );
  const compare = rustEngineUtilities().compare_definitions;
  if (typeof compare !== 'function')
    throw new RustEngineUtilityError(
      'WASM_COMPARISON_UNAVAILABLE',
      'The Rust Wasm build does not expose semantic definition comparison',
    );
  return engineValue<DefinitionComparison>(
    compare(baseJson, targetJson, JSON.stringify(options)),
  );
}

function comparisonDocumentJson(document: unknown): string {
  const size = serializedByteLength(document, MAX_COMPARISON_DOCUMENT_BYTES);
  if (size === undefined)
    throw new RustEngineUtilityError(
      'INVALID_WORKFLOW',
      'Workflow comparison input is not a bounded JSON document',
    );
  if (size > MAX_COMPARISON_DOCUMENT_BYTES)
    throw new RustEngineUtilityError(
      'RESOURCE_LIMIT_EXCEEDED',
      'Workflow comparison input exceeds the configured size limit',
    );
  const serialized = JSON.stringify(document);
  if (serialized === undefined)
    throw new RustEngineUtilityError(
      'INVALID_WORKFLOW',
      'Workflow comparison input is not a JSON document',
    );
  if (
    serialized.length > MAX_COMPARISON_DOCUMENT_BYTES ||
    serializedUtf8ByteLength(serialized, MAX_COMPARISON_DOCUMENT_BYTES) >
      MAX_COMPARISON_DOCUMENT_BYTES
  )
    throw new RustEngineUtilityError(
      'RESOURCE_LIMIT_EXCEEDED',
      'Workflow comparison input exceeds the configured size limit',
    );
  return serialized;
}

function serializedUtf8ByteLength(value: string, maxBytes: number): number {
  let bytes = 0;
  for (const character of value) {
    const codePoint = character.codePointAt(0) ?? 0;
    bytes +=
      codePoint <= 0x7f
        ? 1
        : codePoint <= 0x7ff
          ? 2
          : codePoint <= 0xffff
            ? 3
            : 4;
    if (bytes > maxBytes) return maxBytes + 1;
  }
  return bytes;
}

export function structuralDiff(
  before: unknown,
  after: unknown,
  maxBytes = 1_048_576,
): StructuralDifference[] {
  const beforeBytes = serializedByteLength(before, maxBytes);
  const afterBytes = serializedByteLength(after, maxBytes);
  if (beforeBytes === undefined || afterBytes === undefined)
    return [
      {
        path: '/',
        change: 'changed',
        beforeType: valueType(before),
        afterType: valueType(after),
        reason: 'invalid_document',
      },
    ];
  if (beforeBytes > maxBytes || afterBytes > maxBytes)
    return [
      {
        path: '/',
        change: 'changed',
        beforeType: valueType(before),
        afterType: valueType(after),
        reason: 'limit_exceeded',
      },
    ];
  const differences: StructuralDifference[] = [];
  compare(before, after, '', 0, differences);
  return differences;
}

function compare(
  before: unknown,
  after: unknown,
  path: string,
  depth: number,
  output: StructuralDifference[],
): void {
  if (output.length >= MAX_DIFFERENCES || depth > MAX_DEPTH) return;
  if (Object.is(before, after)) return;
  const beforeType = valueType(before);
  const afterType = valueType(after);
  if (beforeType !== afterType) {
    output.push({
      path: path || '/',
      change: 'changed',
      beforeType,
      afterType,
    });
    return;
  }
  if (Array.isArray(before) && Array.isArray(after)) {
    const size = Math.min(
      Math.max(before.length, after.length),
      MAX_DIFFERENCES,
    );
    for (let index = 0; index < size; index += 1) {
      const childPath = `${path}/${index}`;
      if (index >= before.length)
        output.push({
          path: childPath,
          change: 'added',
          afterType: valueType(after[index]),
        });
      else if (index >= after.length)
        output.push({
          path: childPath,
          change: 'removed',
          beforeType: valueType(before[index]),
        });
      else compare(before[index], after[index], childPath, depth + 1, output);
      if (output.length >= MAX_DIFFERENCES) return;
    }
    return;
  }
  if (isRecord(before) && isRecord(after)) {
    const keys = new Set([...Object.keys(before), ...Object.keys(after)]);
    for (const key of [...keys].sort()) {
      const segment = visibleKeys.has(key) ? key : 'field';
      const childPath = `${path}/${segment}`;
      if (!Object.hasOwn(before, key))
        output.push({
          path: childPath,
          change: 'added',
          afterType: valueType(after[key]),
        });
      else if (!Object.hasOwn(after, key))
        output.push({
          path: childPath,
          change: 'removed',
          beforeType: valueType(before[key]),
        });
      else compare(before[key], after[key], childPath, depth + 1, output);
      if (output.length >= MAX_DIFFERENCES) return;
    }
    return;
  }
  output.push({ path: path || '/', change: 'changed', beforeType, afterType });
}

function valueType(value: unknown): string {
  if (value === null) return 'null';
  if (Array.isArray(value)) return 'array';
  return typeof value;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}
