import { isJsonValue, type JsonValue } from '@flektor-io/types';

export type PortCall = {
  readonly port: string;
  readonly operation: string;
  readonly args: readonly JsonValue[];
};

export function parsePortCall(value: unknown): PortCall | undefined {
  if (
    !isRecord(value) ||
    typeof value.port !== 'string' ||
    typeof value.operation !== 'string' ||
    !Array.isArray(value.args) ||
    !value.args.every(isJsonValue)
  )
    return undefined;
  return {
    port: value.port,
    operation: value.operation,
    args: value.args,
  };
}

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function encodePortValue(
  encoder: TextEncoder,
  value: unknown,
): Uint8Array {
  return encoder.encode(JSON.stringify(value));
}
