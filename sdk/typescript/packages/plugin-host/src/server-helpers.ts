import { create } from '@bufbuild/protobuf';
import type { ConnectError } from '@connectrpc/connect';
import {
  Code as ConnectCode,
  ConnectError as RpcError,
} from '@connectrpc/connect';
import type {
  ArtifactContext,
  Invocation,
  CapabilityInvocation as LocalCapabilityInvocation,
  CapabilityResult as LocalCapabilityResult,
  OperatorResult,
} from '@flektor-io/plugins';
import { isOperatorError } from '@flektor-io/plugins';
import type { JsonValue } from '@flektor-io/types';
import type {
  ArtifactChunk,
  CapabilityInvocation,
  ExecuteRequest,
  CapabilityResult as WireCapabilityResult,
} from '../.generated/proto/plugins/host/proto/flektor_plugin_v1_pb.js';
import {
  CapabilityErrorSchema,
  CapabilityResultSchema,
} from '../.generated/proto/plugins/host/proto/flektor_plugin_v1_pb.js';
import { PluginHostError } from './host.js';

export function decode(bytes: Uint8Array): JsonValue {
  if (bytes.length === 0) return null;
  return JSON.parse(new TextDecoder().decode(bytes)) as JsonValue;
}

export function encode(value: JsonValue): Uint8Array {
  return new TextEncoder().encode(JSON.stringify(value));
}

export function connectError(error: unknown): ConnectError {
  const value = error instanceof PluginHostError ? error : undefined;
  const code =
    value?.code === 'UNAUTHENTICATED'
      ? ConnectCode.Unauthenticated
      : value?.code === 'SECRET_UNAVAILABLE' ||
          value?.code === 'ARTIFACT_UNAVAILABLE'
        ? ConnectCode.NotFound
        : value?.code === 'DEADLINE_EXCEEDED'
          ? ConnectCode.DeadlineExceeded
          : ConnectCode.Internal;
  return new RpcError(
    value?.message ?? (error instanceof Error ? error.message : String(error)),
    code,
  );
}

export function contextOf(request: {
  invocationId?: string;
  pluginId?: string;
  scopeNamespace?: string;
  scopeTenant?: string;
  deadlineMs?: number | bigint;
}): ArtifactContext {
  const context: ArtifactContext = {};
  if (request.invocationId) context.invocationId = request.invocationId;
  if (request.pluginId) context.pluginId = request.pluginId;
  if (request.scopeNamespace) context.namespace = request.scopeNamespace;
  if (request.scopeTenant) context.tenant = request.scopeTenant;
  if (request.deadlineMs && Number(request.deadlineMs) > 0)
    context.deadline = Date.now() + Number(request.deadlineMs);
  return context;
}

export function invocation(request: ExecuteRequest): Invocation {
  const value: Invocation = {
    invocationId: request.invocationId,
    operator: request.extensionId || request.operatorKind,
    input: decode(request.resolvedInput),
    metadata: {
      executionId: request.executionId,
      nodeId: request.nodeId,
      attempt: request.attempt,
    },
  };
  if (request.deadlineMs > 0)
    value.deadline = Date.now() + Number(request.deadlineMs);
  return value;
}

export function capabilityInvocation(
  request: CapabilityInvocation,
): LocalCapabilityInvocation {
  const invocation: LocalCapabilityInvocation = {
    pluginId: request.pluginId,
    invocationId: request.invocationId,
    capability: request.capability,
    operation: request.operation,
    contentType: request.contentType,
    payload: request.payload,
  };
  if (request.deadlineMs > 0)
    invocation.deadline = Date.now() + Number(request.deadlineMs);
  if (request.idempotencyKey)
    invocation.idempotencyKey = request.idempotencyKey;
  return invocation;
}

export function capabilityResult(
  result: LocalCapabilityResult,
): WireCapabilityResult {
  if ('error' in result)
    return create(CapabilityResultSchema, {
      contentType: '',
      payload: new Uint8Array(),
      error: create(CapabilityErrorSchema, {
        code: result.error.code,
        message: result.error.message,
        retryable: result.error.retryable ?? false,
        terminal: result.error.terminal ?? false,
      }),
    });
  return create(CapabilityResultSchema, {
    contentType: result.contentType,
    payload: result.payload,
  });
}

export function resultEvent(
  result: OperatorResult,
):
  | { event: { case: 'fail'; value: Uint8Array } }
  | { event: { case: 'complete'; value: Uint8Array } } {
  if (isOperatorError(result))
    return { event: { case: 'fail', value: encode(result.details ?? result) } };
  return { event: { case: 'complete', value: encode(result.output) } };
}

export function artifactReference(chunk: ArtifactChunk | undefined): string {
  return chunk?.handleId || 'default';
}
