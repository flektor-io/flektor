import './install-engine.js';

import { createServer, type Server } from 'node:http';
import { randomInt, randomUUID } from 'node:crypto';
import { Code, ConnectError } from '@connectrpc/connect';
import { versions } from 'node:process';
import type { ConnectRouter } from '@connectrpc/connect';
import { connectNodeAdapter } from '@connectrpc/connect-node';
import {
  BlobTransferStore,
  createConnectPortBridgeTransport,
  registerPortBridgeServer,
  type PortBridgeServerHandler,
  type Scope,
} from '@flektor-io/client';
import {
  FlektorPortError,
  type JsonValue,
  type LogLevel,
  type LogSink,
  type PortCallContext,
  type PortWireError,
  type PortWireReply,
  type PortWireRequest,
  type PortWireStreamEvent,
} from '@flektor-io/contracts';
import type {
  ComponentBootstrapOptions,
  FlektorConnection,
} from './runtime-api.js';
import type { JsonObject } from '@flektor-io/types';
import {
  LocalPortBridge,
  type PortBridge,
  type PortRequest,
  type PortStreamEvent,
} from '@flektor-io/runtime/bridge';
import { PortDispatcher } from '@flektor-io/runtime/dispatcher';
import { startNativeBridgeHost } from './native-host.js';
import { startProcessLoopbackHost } from './native-host-process.js';
import { matchesPortBridgeToken } from './port-bridge-auth.js';
import type { ApplicationExpressionFunctionRegistry } from './expression-functions.js';
import {
  HostOperatorError,
  hostOperatorFailure,
  thrownHostOperatorFailure,
  type DefinedHostOperator,
  type HostOperatorContext,
  type HostOperatorLogger,
  type HostOperatorInvocation,
  type HostOperatorLogPolicy,
  type HostOperatorMetric,
  type HostOperatorReply,
  type HostOperatorSecretResolver,
} from './host-operators.js';

export interface LoopbackHostOptions {
  bootstrap?: ComponentBootstrapOptions;
  egressOrigins?: string[];
  allowPrivateNetworks?: boolean;
  token?: string;
  managedScope?: Scope;
  hostConfig?: JsonObject;
  bundledConnectors?: JsonObject[];
  listener?: JsonObject;
  portBridgeEndpoint?: string;
  portBridgeToken?: string;
  portBridgeProtocol?: 'connect' | 'json';
  startupTimeoutMs?: number;
  startupId?: string;
  resultReservationMs?: number;
  responseMaxBytes?: number;
  errorResponseMaxBytes?: number;
  closeTimeoutMs?: number;
  nodeCachePolicy?: 'on' | 'off';
}

export interface LoopbackHost {
  readonly endpoint: string;
  readonly token: string;
  readonly adminEndpoint?: string;
  readonly adminToken?: string;
  readonly connection: Pick<FlektorConnection, 'endpoint' | 'token'>;
  workflowCircuitBreakerControl(request: unknown): Promise<unknown>;
  stop(): Promise<void>;
}

export interface ManagedPortBridge {
  readonly endpoint: string;
  readonly logSink?: LogSink;
  hostOperatorMetrics?(): readonly HostOperatorMetric[];
  close(): Promise<void>;
}

class LocalPortBridgeServerHandler implements PortBridgeServerHandler {
  readonly blobTransfer = new BlobTransferStore();

  constructor(
    private readonly bridge: PortBridge,
    private readonly token: Buffer,
    private readonly adapters: ReadonlyMap<string, unknown>,
    private readonly declaredCapabilities: readonly string[],
    private readonly fallbackCapabilities: readonly string[],
  ) {}

  async authorize(value: string | undefined): Promise<void> {
    if (!matchesPortBridgeToken(value, this.token))
      throw new ConnectError(
        'port bridge authentication failed',
        Code.Unauthenticated,
      );
  }

  async invoke(request: PortWireRequest): Promise<PortWireReply> {
    perf11Trace('port_bridge_server_entry');
    const reply = await this.bridge.invoke(this.localRequest(request));
    perf11Trace('port_bridge_server_exit');
    return reply.ok ? reply : { ok: false, error: this.wireError(reply.error) };
  }

  openStream(request: PortWireRequest): AsyncIterable<PortWireStreamEvent> {
    return this.wireStream(this.bridge.openStream(this.localRequest(request)));
  }

  capabilities(): readonly string[] {
    return [
      ...new Set([...this.adapters.keys(), ...this.fallbackCapabilities]),
    ];
  }

  durableCapabilities(): readonly string[] {
    return this.declaredCapabilities;
  }

  health(): { readonly ok: boolean; readonly status: string } {
    return { ok: true, status: 'SERVING' };
  }

  private localRequest(request: PortWireRequest): PortRequest {
    return {
      ...request,
      context: {
        ...request.context,
        ...(request.signal === undefined ? {} : { signal: request.signal }),
      },
    };
  }

  private async *wireStream(
    events: AsyncIterable<PortStreamEvent>,
  ): AsyncIterable<PortWireStreamEvent> {
    for await (const event of events) {
      yield event.type === 'error'
        ? { type: 'error', error: this.wireError(event.error) }
        : event;
    }
  }

  private wireError(error: FlektorPortError): PortWireError {
    return {
      code: error.code,
      message: error.message,
      kind: error.kind,
      retryable: error.retryable,
      terminal: error.terminal,
      ...(error.details === undefined ? {} : { details: error.details }),
      ...(error.correlationId === undefined
        ? {}
        : { correlationId: error.correlationId }),
    };
  }
}

class PortBridgeLogSink implements LogSink {
  constructor(private readonly bridge: () => PortBridge) {}

  async emit(...[context, record]: Parameters<LogSink['emit']>): Promise<void> {
    const reply = await this.bridge().invoke({
      version: '1',
      callId: randomUUID(),
      port: 'logSink',
      operation: 'emit',
      args: [record],
      context,
    });
    if (!reply.ok) throw reply.error;
  }
}

function perf11Trace(stage: string): void {
  if (process.env.FLEKTOR_BENCH_ATTRIBUTION !== '1') return;
  const timestampNanos = Math.round(
    (performance.timeOrigin + performance.now()) * 1_000_000,
  );
  process.stderr.write(
    `FLEKTOR_PERF11_TRACE ${JSON.stringify({ timestampNanos, stage })}\n`,
  );
}

/**
 * Starts the SDK-side Connect PortBridge used by `Flektor.create` for local adapters.
 * The service registration is shared with the NestJS integration, but the dispatcher itself is
 * the neutral runtime implementation and accepts the same port catalog in every host.
 */
export async function startPortBridge(
  adapters: ReadonlyMap<string, unknown>,
  token: string,
  fallback?: PortBridge,
  declaredCapabilities: readonly string[] = [],
  hostOperators: readonly DefinedHostOperator[] = [],
  secretResolver?: HostOperatorSecretResolver,
  expressionFunctions?: ApplicationExpressionFunctionRegistry,
): Promise<ManagedPortBridge> {
  const tokenBytes = Buffer.from(token, 'utf8');
  if (tokenBytes.length < 64)
    throw new TypeError('port bridge token must contain at least 64 bytes');
  const remoteTransports = new Set<{ close(): Promise<void> }>();
  const providers = new Map<string, unknown>();
  const fallbackOnError = new Set<string>();
  for (const [name, value] of adapters) {
    if (isRemoteAdapter(value)) {
      const transport = createConnectPortBridgeTransport({
        baseUrl: value.remote.endpoint,
        ...(value.remote.timeoutMs === undefined
          ? {}
          : { defaultTimeoutMs: value.remote.timeoutMs }),
        ...(value.remote.token === undefined
          ? {}
          : { signer: () => value.remote.token }),
      });
      remoteTransports.add(transport);
      providers.set(name, remoteProvider(name, transport));
      if (value.remote.failurePolicy === 'useDefault')
        fallbackOnError.add(name);
    } else {
      providers.set(name, value);
    }
  }
  const logSink =
    providers.has('logSink') || fallback?.ports?.includes('logSink')
      ? new PortBridgeLogSink(() => bridge)
      : undefined;
  const operatorRuntime = createHostOperatorRuntime(
    hostOperators,
    secretResolver,
    logSink,
  );
  if (operatorRuntime !== undefined) {
    if (providers.has('hostOperator'))
      throw new TypeError(
        'adapter port hostOperator is reserved for host operators',
      );
    providers.set('hostOperator', operatorRuntime.provider);
  }
  if (expressionFunctions !== undefined) {
    if (providers.has('expressionFunctions'))
      throw new TypeError(
        'adapter port expressionFunctions is reserved for application functions',
      );
    providers.set('expressionFunctions', {
      resolveBatch: (
        _context: unknown,
        request: { readonly calls?: unknown },
      ) => expressionFunctions.resolveBatch(request?.calls),
    });
  }
  const configured = new LocalPortBridge(new PortDispatcher(providers));
  const bridge: PortBridge =
    fallback === undefined
      ? configured
      : new OverlayPortBridge(
          configured,
          fallback,
          new Set(providers.keys()),
          fallbackOnError,
        );
  const handler = new LocalPortBridgeServerHandler(
    bridge,
    tokenBytes,
    adapters,
    declaredCapabilities,
    [
      ...(fallback?.ports ?? []),
      ...(operatorRuntime === undefined ? [] : ['hostOperator']),
      ...(expressionFunctions === undefined ? [] : ['expressionFunctions']),
    ],
  );
  const connectHandler = connectNodeAdapter({
    routes: (router: ConnectRouter) =>
      registerPortBridgeServer(router, handler),
  });
  // INVARIANT: Bun 1.4 reports EADDRINUSE for port 0, so it binds retried local candidates.
  const bunRuntime = versions.bun !== undefined;
  const attempts = bunRuntime ? 16 : 1;
  let server: Server | undefined;
  let lastListenError: unknown;
  for (let attempt = 0; attempt < attempts; attempt += 1) {
    server = createServer();
    server.on('request', connectHandler);
    try {
      await listen(server, bunRuntime ? 30_000 + randomInt(10_000) : 0);
      lastListenError = undefined;
      break;
    } catch (error) {
      lastListenError = error;
      if (!bunRuntime || !isAddressInUse(error) || attempt === attempts - 1)
        throw error;
    }
  }
  if (server === undefined || lastListenError !== undefined)
    throw new Error('could not bind the local port bridge', {
      cause: lastListenError,
    });
  const address = server.address();
  if (address === null || typeof address === 'string') {
    await closeServer(server);
    throw new Error('port bridge did not expose a TCP address');
  }
  const activeServer = server;
  let closePromise: Promise<void> | undefined;
  return {
    endpoint: `http://127.0.0.1:${address.port}`,
    ...(logSink === undefined ? {} : { logSink }),
    ...(operatorRuntime === undefined
      ? {}
      : { hostOperatorMetrics: operatorRuntime.metrics }),
    close() {
      closePromise ??= (async () => {
        await bridge.close();
        await Promise.all(
          [...remoteTransports].map((transport) => transport.close()),
        );
        await closeServer(activeServer);
      })();
      return closePromise;
    },
  };
}

type HostOperatorMetricState = {
  invocations: number;
  failures: number;
  totalMs: number;
  maxMs: number;
};

function hostOperatorLogger(
  sink: LogSink | undefined,
  context: PortCallContext,
  { kind, ...attributes }: HostOperatorLogOrigin,
  policy?: HostOperatorLogPolicy,
): HostOperatorLogger {
  const write = async (
    level: LogLevel,
    message: string,
    fields?: JsonObject,
  ) => {
    if (belowMinimumLevel(level, policy)) return;
    try {
      await sink?.emit(context, {
        level,
        message,
        ...(fields === undefined
          ? {}
          : { fields: redactLogFields(fields, policy) }),
        timestamp: Date.now(),
        origin: kind,
        attributes,
      });
    } catch {
      return;
    }
  };
  return {
    debug: (message, fields) => write('debug', message, fields),
    info: (message, fields) => write('info', message, fields),
    warn: (message, fields) => write('warn', message, fields),
    error: (message, fields) => write('error', message, fields),
  };
}

const LOG_LEVELS = ['TRACE', 'DEBUG', 'INFO', 'WARN', 'ERROR'];
const REDACTED_LOG_VALUE = '••••';

function belowMinimumLevel(
  level: LogLevel,
  policy: HostOperatorLogPolicy | undefined,
): boolean {
  return (
    policy?.minimumLevel !== undefined &&
    LOG_LEVELS.indexOf(level.toUpperCase()) <
      LOG_LEVELS.indexOf(policy.minimumLevel)
  );
}

/** Applies the redaction of the workflow the way the engine does: names, then paths. */
function redactLogFields(
  fields: JsonObject,
  policy: HostOperatorLogPolicy | undefined,
): JsonObject {
  if (policy === undefined) return fields;
  const names = new Set(policy.redactedFields);
  const paths = policy.redactedPaths.map((path) =>
    path.toLowerCase().split('.'),
  );
  const redact = (value: unknown, open: readonly string[][]): unknown => {
    if (value === null || typeof value !== 'object') return value;
    const entries = Object.entries(value).map(([key, child]) => {
      const name = key.toLowerCase();
      const matched = open.filter((path) => path[0] === name);
      if (
        (!Array.isArray(value) && names.has(name)) ||
        matched.some((path) => path.length === 1)
      )
        return [key, REDACTED_LOG_VALUE] as const;
      return [
        key,
        redact(
          child,
          matched.map((path) => path.slice(1)),
        ),
      ] as const;
    });
    return Array.isArray(value)
      ? entries.map(([, child]) => child)
      : Object.fromEntries(entries);
  };
  return redact(fields, paths) as JsonObject;
}

type HostOperatorLogOrigin = {
  readonly kind: string;
  readonly executionId: string;
  readonly invocationId: string;
  readonly nodeId: string;
  readonly attempt: number;
};

export function createHostOperatorRuntime(
  operators: readonly DefinedHostOperator[],
  secretResolver?: HostOperatorSecretResolver,
  logSink?: LogSink,
):
  | {
      provider: {
        invoke(
          context: PortCallContext,
          invocation: HostOperatorInvocation,
        ): Promise<HostOperatorReply>;
      };
      metrics(): readonly HostOperatorMetric[];
    }
  | undefined {
  if (operators.length === 0) return undefined;
  const byKind = new Map(
    operators.map((operator) => [operator.kind, operator]),
  );
  const active = new Map<string, number>();
  const stats = new Map<string, HostOperatorMetricState>(
    operators.map((operator) => [
      operator.kind,
      { invocations: 0, failures: 0, totalMs: 0, maxMs: 0 },
    ]),
  );
  return {
    provider: {
      async invoke(portContext, invocation) {
        if (
          invocation === null ||
          typeof invocation !== 'object' ||
          typeof invocation.input === 'undefined' ||
          !Array.isArray(invocation.secretHandles) ||
          invocation.secretHandles.some((handle) => typeof handle !== 'string')
        )
          return failedReply(
            'APP.HOST_OPERATOR.INVALID_INVOCATION',
            'the Host sent an invalid operation call',
          );
        const definition = byKind.get(invocation.kind);
        if (definition === undefined)
          return failedReply(
            'APP.HOST_OPERATOR.UNKNOWN',
            `no handler is registered for ${invocation.kind}`,
          );
        if (portContext.signal.aborted)
          return failedReply(
            'APP.HOST_OPERATOR.CANCELLED',
            `${definition.kind} was cancelled`,
          );
        const inputBytes = Buffer.byteLength(
          JSON.stringify(invocation.input),
          'utf8',
        );
        if (inputBytes > definition.maxInputBytes)
          return failedReply(
            'APP.HOST_OPERATOR.INPUT_TOO_LARGE',
            `${definition.kind} input exceeds ${definition.maxInputBytes} bytes`,
          );
        const activeCount = active.get(definition.kind) ?? 0;
        if (activeCount >= definition.concurrency)
          return failedReply(
            'APP.HOST_OPERATOR.BUSY',
            `${definition.kind} is already running ${definition.concurrency} calls`,
            true,
          );
        active.set(definition.kind, activeCount + 1);
        const startedAt = globalThis.performance.now();
        const timeoutController = new AbortController();
        let timedOut = false;
        const timeout = setTimeout(() => {
          timedOut = true;
          timeoutController.abort();
        }, definition.timeoutMs);
        const signal = AbortSignal.any([
          portContext.signal,
          timeoutController.signal,
        ]);
        let onAbort: (() => void) | undefined;
        let failed = false;
        try {
          const context: HostOperatorContext = {
            executionId: invocation.executionId,
            invocationId: invocation.invocationId,
            nodeId: invocation.nodeId,
            attempt: invocation.attempt,
            effectKey: invocation.effectKey,
            ...(portContext.deadlineAt === undefined
              ? {}
              : { deadlineAt: portContext.deadlineAt }),
            signal,
            secretHandles: [...invocation.secretHandles],
            logger: hostOperatorLogger(
              logSink,
              portContext,
              {
                kind: definition.kind,
                executionId: invocation.executionId,
                invocationId: invocation.invocationId,
                nodeId: invocation.nodeId,
                attempt: invocation.attempt,
              },
              invocation.logPolicy ?? undefined,
            ),
            async resolveSecret(handle) {
              if (!invocation.secretHandles.includes(handle))
                throw new HostOperatorError(
                  'APP.HOST_OPERATOR.SECRET_UNAUTHORIZED',
                  `the node does not declare the secret ${handle}`,
                );
              if (secretResolver === undefined)
                throw new HostOperatorError(
                  'APP.HOST_OPERATOR.SECRET_UNAVAILABLE',
                  'the session has no secret resolver',
                );
              return secretResolver(handle, {
                executionId: invocation.executionId,
                invocationId: invocation.invocationId,
                signal,
              });
            },
          };
          const output = await Promise.race([
            (async () => {
              perf11Trace('handler_entry');
              try {
                return await definition.run(invocation.input, context);
              } finally {
                perf11Trace('handler_exit');
              }
            })(),
            new Promise<never>((_resolve, reject) => {
              onAbort = () =>
                reject(
                  new HostOperatorError(
                    timedOut
                      ? 'APP.HOST_OPERATOR.TIMEOUT'
                      : 'APP.HOST_OPERATOR.CANCELLED',
                    timedOut
                      ? `${definition.kind} did not finish in ${definition.timeoutMs} ms`
                      : `${definition.kind} was cancelled`,
                    { retryable: timedOut },
                  ),
                );
              signal.addEventListener('abort', onAbort, { once: true });
            }),
          ]);
          const outputBytes = Buffer.byteLength(JSON.stringify(output), 'utf8');
          if (outputBytes > definition.maxOutputBytes) {
            failed = true;
            return failedReply(
              'APP.HOST_OPERATOR.OUTPUT_TOO_LARGE',
              `${definition.kind} output exceeds ${definition.maxOutputBytes} bytes`,
            );
          }
          return { ok: true, output };
        } catch (error) {
          failed = true;
          return { ok: false, error: thrownHostOperatorFailure(error) };
        } finally {
          clearTimeout(timeout);
          if (onAbort !== undefined)
            signal.removeEventListener('abort', onAbort);
          active.set(
            definition.kind,
            Math.max(0, (active.get(definition.kind) ?? 1) - 1),
          );
          const elapsedMs = Math.max(
            0,
            globalThis.performance.now() - startedAt,
          );
          const state = stats.get(definition.kind);
          if (state !== undefined) {
            state.invocations += 1;
            if (failed) state.failures += 1;
            state.totalMs += elapsedMs;
            state.maxMs = Math.max(state.maxMs, elapsedMs);
          }
        }
      },
    },
    metrics() {
      return [...stats]
        .map(([kind, state]) => {
          const definition = byKind.get(kind);
          return {
            kind,
            version: definition?.version ?? '',
            effect: definition?.effect ?? 'idempotent',
            timeoutMs: definition?.timeoutMs ?? 0,
            concurrency: definition?.concurrency ?? 0,
            ...state,
          };
        })
        .sort((left, right) => left.kind.localeCompare(right.kind));
    },
  };
}

function failedReply(
  code: string,
  message: string,
  retryable = false,
): HostOperatorReply {
  return { ok: false, error: hostOperatorFailure(code, message, retryable) };
}

function listen(server: Server, port: number): Promise<void> {
  return new Promise<void>((resolveListen, reject) => {
    const onError = (error: Error) => {
      server.off('listening', onListening);
      reject(error);
    };
    const onListening = () => {
      server.off('error', onError);
      resolveListen();
    };
    server.once('error', onError);
    server.once('listening', onListening);
    server.listen(port, '127.0.0.1');
  });
}

function isAddressInUse(error: unknown): boolean {
  return (
    typeof error === 'object' &&
    error !== null &&
    'code' in error &&
    (error as { code?: unknown }).code === 'EADDRINUSE'
  );
}

function closeServer(server: Server): Promise<void> {
  if (!server.listening) return Promise.resolve();
  return new Promise<void>((resolveClose, reject) =>
    server.close((error) => (error ? reject(error) : resolveClose())),
  );
}

class OverlayPortBridge implements PortBridge {
  constructor(
    private readonly configured: PortBridge,
    private readonly fallback: PortBridge,
    private readonly configuredPorts: ReadonlySet<string>,
    private readonly fallbackOnError: ReadonlySet<string>,
  ) {}

  async invoke(
    request: Parameters<PortBridge['invoke']>[0],
  ): ReturnType<PortBridge['invoke']> {
    if (!this.configuredPorts.has(request.port))
      return this.fallback.invoke(request);
    const reply = await this.configured.invoke(request);
    if (reply.ok || !this.fallbackOnError.has(request.port)) return reply;
    return this.fallback.invoke(request);
  }

  openStream(
    request: Parameters<PortBridge['openStream']>[0],
  ): ReturnType<PortBridge['openStream']> {
    if (!this.configuredPorts.has(request.port))
      return this.fallback.openStream(request);
    if (!this.fallbackOnError.has(request.port))
      return this.configured.openStream(request);
    return this.streamWithFallback(request);
  }

  private async *streamWithFallback(
    request: Parameters<PortBridge['openStream']>[0],
  ): AsyncIterable<
    Awaited<
      ReturnType<PortBridge['openStream']> extends AsyncIterable<infer T>
        ? T
        : never
    >
  > {
    let opened = false;
    for await (const event of this.configured.openStream(request)) {
      if (event.type === 'error' && !opened) {
        yield* this.fallback.openStream(request);
        return;
      }
      if (event.type === 'opened') opened = true;
      yield event;
    }
  }

  async close(): Promise<void> {
    await Promise.all([this.configured.close(), this.fallback.close()]);
  }
}

type RemoteAdapterValue = {
  readonly remote: {
    readonly endpoint: string;
    readonly token?: string;
    readonly timeoutMs?: number;
    readonly failurePolicy?: 'failHost' | 'rejectAdmission' | 'useDefault';
  };
};

function isRemoteAdapter(value: unknown): value is RemoteAdapterValue {
  if (typeof value !== 'object' || value === null) return false;
  const remote = (value as { remote?: unknown }).remote;
  return (
    typeof remote === 'object' &&
    remote !== null &&
    typeof (remote as { endpoint?: unknown }).endpoint === 'string'
  );
}

function remoteProvider(
  port: string,
  transport: {
    invoke(request: {
      version: '1';
      callId: string;
      port: string;
      operation: string;
      args: readonly JsonValue[];
      context: PortCallContext;
    }): Promise<
      | { readonly ok: true; readonly payload: unknown }
      | {
          readonly ok: false;
          readonly error: {
            readonly code: string;
            readonly message: string;
            readonly kind:
              | 'retryable'
              | 'terminal'
              | 'cancelled'
              | 'timeout'
              | 'conflict'
              | 'unavailable';
            readonly retryable: boolean;
            readonly terminal: boolean;
            readonly details?: JsonValue;
            readonly correlationId?: string;
          };
        }
    >;
    openStream(request: {
      version: '1';
      callId: string;
      port: string;
      operation: string;
      args: readonly JsonValue[];
      context: PortCallContext;
    }): AsyncIterable<unknown>;
  },
): unknown {
  return new Proxy(
    {},
    {
      get(_target, operation: string | symbol) {
        if (operation === 'then') return undefined;
        return (context: PortCallContext, ...args: JsonValue[]) => {
          const request = {
            version: '1' as const,
            callId: randomUUID(),
            port,
            operation: String(operation),
            args,
            context,
          };
          return transport.invoke(request).then((reply) => {
            if (reply.ok) return reply.payload;
            throw new FlektorPortError(reply.error);
          });
        };
      },
    },
  );
}

export async function startLoopbackHost(
  options: LoopbackHostOptions = {},
  signal?: AbortSignal,
  isolation: 'in_process' | 'process' = 'in_process',
  processHostPath?: string,
): Promise<LoopbackHost> {
  if (isolation === 'process')
    return startProcessLoopbackHost(options, signal, processHostPath);
  return startNativeBridgeHost(options, signal);
}
