import {
  type DescMessage,
  type DescMethod,
  type DescService,
  ScalarType,
} from '@bufbuild/protobuf';
import { EngineService } from '../.generated/proto/contracts/1.0.0/proto/flektor_engine_v1_pb.js';
import { ExecutionService } from '../.generated/proto/contracts/1.0.0/proto/flektor_execution_v1_pb.js';
import {
  PluginDataService,
  PluginHostService,
  PluginService,
} from '../.generated/proto/plugins/host/proto/flektor_plugin_v1_pb.js';
import { ControlService } from '../.generated/proto/transport/proto/flektor_control_v1_pb.js';
import { CodeService } from '../.generated/proto/extensions/code/contracts/proto/flektor_code_v1_pb.js';
import { CapabilityProviderService } from '../.generated/proto/transport/proto/flektor_capability_v1_pb.js';
import { RuntimeControlService } from '../.generated/proto/transport/proto/flektor_runtime_control_v1_pb.js';
import { normalizeInt64 } from './contracts.js';

const services: DescService[] = [
  EngineService,
  ExecutionService,
  ControlService,
  CodeService,
  CapabilityProviderService,
  RuntimeControlService,
  PluginService,
  PluginHostService,
  PluginDataService,
];

export const methods = new Map<string, DescMethod>();
for (const service of services)
  for (const method of Object.values(service.method))
    methods.set(`/${service.typeName}/${method.name}`, method);

function inputValue(
  key: string,
  value: unknown,
  field: import('@bufbuild/protobuf').DescField | undefined,
): unknown {
  if (field?.fieldKind === 'scalar' && isInt64Scalar(field.scalar))
    return normalizeProtoInt64(value as bigint | string | number, field.scalar);
  if (field?.fieldKind === 'scalar' && field.scalar === ScalarType.BYTES) {
    if (!(value instanceof Uint8Array))
      throw new TypeError(`protobuf bytes field ${key} requires Uint8Array`);
    return value;
  }
  if (field?.fieldKind === 'message' && isRecord(value))
    return inputMessage(value, field.message);
  if (field?.fieldKind === 'list' && Array.isArray(value)) {
    if (field.listKind === 'scalar' && field.scalar === ScalarType.BYTES) {
      if (!value.every((item) => item instanceof Uint8Array))
        throw new TypeError(
          `protobuf bytes field ${key} requires Uint8Array values`,
        );
      return value;
    }
    if (field.listKind === 'scalar' && isInt64Scalar(field.scalar))
      return value.map((item) =>
        normalizeProtoInt64(item as bigint | string | number, field.scalar),
      );
    if (field.listKind === 'message')
      return value.map((item) =>
        isRecord(item) ? inputMessage(item, field.message) : item,
      );
  }
  if (field?.fieldKind === 'map' && isRecord(value)) {
    return Object.fromEntries(
      Object.entries(value).map(([mapKey, mapValue]) => [
        mapKey,
        field.mapKind === 'scalar' && isInt64Scalar(field.scalar)
          ? normalizeProtoInt64(
              mapValue as bigint | string | number,
              field.scalar,
            )
          : field.mapKind === 'message' && isRecord(mapValue)
            ? inputMessage(mapValue, field.message)
            : mapValue,
      ]),
    );
  }
  return value;
}

export function inputMessage(
  value: unknown,
  descriptor: DescMessage,
): Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value))
    return {};
  return Object.fromEntries(
    Object.entries(value).map(([key, entry]) => {
      const name = camelCase(key);
      const field = descriptor.field[name];
      const input = inputValue(key, entry, field);
      return field?.oneof === undefined || input === undefined
        ? [name, input]
        : [field.oneof.localName, { case: name, value: input }];
    }),
  );
}

function isInt64Scalar(scalar: ScalarType): boolean {
  return (
    scalar === ScalarType.INT64 ||
    scalar === ScalarType.UINT64 ||
    scalar === ScalarType.SFIXED64 ||
    scalar === ScalarType.FIXED64 ||
    scalar === ScalarType.SINT64
  );
}

function normalizeProtoInt64(
  value: bigint | string | number,
  scalar: ScalarType,
): bigint {
  const normalized = normalizeInt64(value);
  const unsigned =
    scalar === ScalarType.UINT64 || scalar === ScalarType.FIXED64;
  if (!unsigned && normalized > (1n << 63n) - 1n)
    throw new RangeError('signed protobuf 64-bit values exceed the range');
  if (unsigned && normalized < 0n)
    throw new RangeError('unsigned protobuf 64-bit values cannot be negative');
  return normalized;
}

function camelCase(value: string): string {
  return value.replace(/_([a-z])/g, (_, character: string) =>
    character.toUpperCase(),
  );
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function isIterable<T>(
  value: T | AsyncIterable<T>,
): value is AsyncIterable<T> {
  return (
    typeof value === 'object' && value !== null && Symbol.asyncIterator in value
  );
}
