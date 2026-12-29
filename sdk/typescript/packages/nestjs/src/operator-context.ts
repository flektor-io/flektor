import { createConnectPortBridgeTransport } from '@flektor-io/client';
import {
  createPortCallContext,
  FlektorPortError,
  type JsonObject,
  type JsonValue,
  type PortCallContext,
} from '@flektor-io/contracts';
import type { OperatorContext } from '@flektor-io/plugins';
import type {
  PortBridge,
  PortBridgeTransport,
  PortReply,
  PortRequest,
} from '@flektor-io/runtime/bridge';
import { RemotePortBridge } from '@flektor-io/runtime/bridge';
import { Inject, Injectable, Optional } from '@nestjs/common';
import { FlektorPortManager } from './port-manager.js';
import type { FlektorModuleOptions } from './ports.js';
import { FLEKTOR_OPTIONS } from './tokens.js';

@Injectable()
export class FlektorOperatorContextFactory {
  private remoteBridge: PortBridge | undefined;
  private remoteTransport: PortBridgeTransport | undefined;
  private readonly options: FlektorModuleOptions;
  private readonly portManager: FlektorPortManager | undefined;

  constructor(
    @Inject(FLEKTOR_OPTIONS)
    options: FlektorModuleOptions,
    @Optional()
    @Inject(FlektorPortManager)
    portManager: FlektorPortManager | undefined,
  ) {
    this.options = options;
    this.portManager = portManager;
  }

  create(task: JsonObject, signal: AbortSignal): OperatorContext {
    const callId =
      stringField(task, 'callId', 'call_id') ?? crypto.randomUUID();
    const requestId = stringField(task, 'requestId', 'request_id') ?? callId;
    const correlationId = stringField(task, 'correlationId', 'correlation_id');
    const idempotencyKey = stringField(
      task,
      'idempotencyKey',
      'idempotency_key',
    );
    const deadlineAt = numberField(task, 'deadlineAt', 'deadline_at');
    const metadata = objectField(task, 'metadata');
    const contextValues = {
      requestId,
      attempt: numberField(task, 'attempt') ?? 1,
      signal,
      ...(correlationId === undefined ? {} : { correlationId }),
      ...(idempotencyKey === undefined ? {} : { idempotencyKey }),
      ...(deadlineAt === undefined ? {} : { deadlineAt }),
      ...(metadata === undefined ? {} : { metadata }),
    };
    const context = createPortCallContext(contextValues);
    const invoke = (
      port: string,
      operation: string,
      args: readonly JsonValue[],
    ) => this.invoke(port, operation, args, context);
    const workflowId = stringField(task, 'workflowId', 'workflow_id');
    const executionId = stringField(task, 'executionId', 'execution_id');
    const workflowVersion =
      stringField(task, 'workflowVersion', 'workflow_version') ?? '1.0.0';
    const runId = stringField(task, 'runId', 'run_id');
    return {
      invocation: {
        callId,
        attempt: context.attempt,
        ...(context.idempotencyKey === undefined
          ? {}
          : { idempotencyKey: context.idempotencyKey }),
      },
      ...(workflowId === undefined
        ? {}
        : { workflow: { id: workflowId, version: workflowVersion } }),
      ...(executionId === undefined
        ? {}
        : {
            execution: {
              executionId,
              ...(runId === undefined ? {} : { runId }),
            },
          }),
      ...(context.deadlineAt === undefined
        ? {}
        : { deadlineAt: context.deadlineAt }),
      signal,
      metadata: context.metadata ?? {},
      logger: this.logger(invoke),
      secrets: {
        resolve: async (reference: string) => {
          const value = await invoke('secretProvider', 'resolve', [
            { name: reference },
          ]);
          return typeof value === 'string' ? value : undefined;
        },
      },
      state: {
        get: async <T extends JsonValue = JsonValue>(key: string) => {
          const value = await invoke('stateStore', 'get', [
            { kind: 'execution', id: executionId ?? callId },
            key,
          ]);
          return value as T | undefined;
        },
        set: async (key: string, value: JsonValue) => {
          await invoke('stateStore', 'apply', [
            {
              scope: { kind: 'execution', id: executionId ?? callId },
              operations: [{ kind: 'set', key, value }],
            },
          ]);
        },
        delete: async (key: string) => {
          await invoke('stateStore', 'apply', [
            {
              scope: { kind: 'execution', id: executionId ?? callId },
              operations: [{ kind: 'delete', key }],
            },
          ]);
        },
      },
      capabilities: {
        has: (capability: string) => this.capabilities().includes(capability),
        invoke: (name: string, input: JsonValue) =>
          invoke('capability', name, [input]),
      },
    };
  }

  private logger(
    invoke: (
      port: string,
      operation: string,
      args: readonly JsonValue[],
    ) => Promise<JsonValue>,
  ): OperatorContext['logger'] {
    const emit = (
      level: 'debug' | 'info' | 'warn' | 'error',
      message: string,
      fields?: JsonObject,
    ) =>
      invoke('logSink', 'emit', [
        {
          level,
          message,
          ...(fields === undefined ? {} : { fields }),
          timestamp: Date.now(),
        },
      ]).then(() => undefined);
    return {
      debug: (message, fields) => emit('debug', message, fields),
      info: (message, fields) => emit('info', message, fields),
      warn: (message, fields) => emit('warn', message, fields),
      error: (message, fields) => emit('error', message, fields),
    };
  }

  private async invoke(
    port: string,
    operation: string,
    args: readonly JsonValue[],
    context: PortCallContext,
  ): Promise<JsonValue> {
    const token = await this.options.security?.signer?.(context);
    const request: PortRequest = {
      version: '1',
      callId: `${context.requestId}:${port}:${operation}`,
      port,
      operation,
      args,
      context,
      ...(token === undefined
        ? {}
        : { metadata: { 'x-flektor-identity-v1': token } }),
    };
    return replyValue(await this.bridge().invoke(request));
  }

  private bridge(): PortBridge {
    if (this.portManager) return this.portManager.bridge();
    if (this.remoteBridge) return this.remoteBridge;
    const endpoint =
      this.options.portBridgeUrl ?? process.env.FLEKTOR_PORT_BRIDGE_URL;
    if (!endpoint) throw new Error('Flektor port bridge is not configured');
    this.remoteTransport = createConnectPortBridgeTransport({
      baseUrl: endpoint,
      defaultTimeoutMs:
        this.options.portBridgeTimeoutMs ??
        Number(process.env.FLEKTOR_PORT_BRIDGE_TIMEOUT_MS ?? 10_000),
    });
    this.remoteBridge = new RemotePortBridge(this.remoteTransport);
    return this.remoteBridge;
  }

  private capabilities(): readonly string[] {
    return this.portManager?.capabilities() ?? [];
  }
}

function replyValue(reply: PortReply): JsonValue {
  if (!reply.ok) throw reply.error;
  if (reply.payload === undefined) return null;
  if (!isJsonValue(reply.payload))
    throw new FlektorPortError({
      code: 'PORT_PAYLOAD_INVALID',
      message: 'Port response is not JSON serializable',
      kind: 'terminal',
      terminal: true,
    });
  return reply.payload;
}

function stringField(value: JsonObject, ...keys: string[]): string | undefined {
  for (const key of keys) {
    const candidate = value[key];
    if (typeof candidate === 'string' && candidate) return candidate;
  }
  return undefined;
}

function numberField(value: JsonObject, ...keys: string[]): number | undefined {
  for (const key of keys) {
    const candidate = value[key];
    if (typeof candidate === 'number' && Number.isFinite(candidate))
      return candidate;
  }
  return undefined;
}

function objectField(value: JsonObject, key: string): JsonObject | undefined {
  const candidate = value[key];
  return candidate !== null &&
    typeof candidate === 'object' &&
    !Array.isArray(candidate)
    ? candidate
    : undefined;
}

function isJsonValue(value: unknown): value is JsonValue {
  if (value === null) return true;
  if (typeof value === 'string' || typeof value === 'boolean') return true;
  if (typeof value === 'number') return Number.isFinite(value);
  if (Array.isArray(value)) return value.every(isJsonValue);
  if (typeof value === 'object' && value !== null)
    return Object.values(value).every(isJsonValue);
  return false;
}
