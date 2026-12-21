import { create } from '@bufbuild/protobuf';
import { EmptySchema } from '@bufbuild/protobuf/wkt';
import {
  Code,
  ConnectError,
  type ConnectRouter,
  type HandlerContext,
} from '@connectrpc/connect';
import type {
  BlobTransferAbort,
  BlobTransferChunk,
  BlobTransferChunkRequest,
  BlobTransferCommand,
  BlobTransferComplete,
  BlobTransferEvent,
  BlobTransferStart,
  PortError,
  PortReply,
  PortRequest,
  PortStreamCommand,
  PortStreamEvent,
} from '../.generated/proto/transport/proto/flektor_port_bridge_v1_pb.js';
import {
  CapabilitiesResponseSchema,
  BlobTransferEventSchema,
  HealthResponseSchema,
  PortBridgeService,
  PortErrorSchema,
  PortReplySchema,
  PortStreamEventSchema,
  StreamCompletedSchema,
  StreamItemSchema,
  StreamOpenedSchema,
} from '../.generated/proto/transport/proto/flektor_port_bridge_v1_pb.js';
import type {
  JsonValue,
  PortCallContext,
  PortWireError,
  PortWireReply,
  PortWireRequest,
  PortWireStreamEvent,
} from '@flektor-io/contracts';
import {
  DEFAULT_PORT_BRIDGE_LIMITS,
  FlektorPortError,
  normalizePortError,
} from '@flektor-io/contracts';
import type { BlobTransferHandler } from './blob-transfer.js';

const REQUEST_IDENTITY_HEADER = 'x-flektor-identity-v1';

export interface PortBridgeServerHandler {
  authorize?(
    token: string | undefined,
    context: PortCallContext,
  ): void | Promise<void>;
  invoke(request: PortWireRequest): Promise<PortWireReply>;
  openStream(request: PortWireRequest): AsyncIterable<PortWireStreamEvent>;
  capabilities(): readonly string[];
  durableCapabilities(): readonly string[];
  health(): {
    readonly ok: boolean;
    readonly status: string;
    readonly reason?: string | undefined;
  };
  blobTransfer?: BlobTransferHandler;
}

/** Registers an authenticated Connect service for SDK-managed port handlers. */
export function registerPortBridgeServer(
  router: ConnectRouter,
  handler: PortBridgeServerHandler,
): void {
  register(router, handler);
}

function register(
  router: ConnectRouter,
  handler: PortBridgeServerHandler,
): void {
  router.service(PortBridgeService, {
    invoke: async (request: PortRequest, context: HandlerContext) => {
      try {
        const wireRequest = toWireRequest(request, context.signal);
        await callHandler(() =>
          authorizeHandler(handler, requestToken(context), {
            ...wireRequest.context,
            signal: context.signal,
          }),
        );
        const requestError = validateArguments(wireRequest);
        if (requestError)
          return create(PortReplySchema, {
            outcome: {
              case: 'error',
              value: toProtoError(requestError),
            },
          });
        const reply = await callHandler(() =>
          handler.invoke(wireRequest),
        );
        return create(
          PortReplySchema,
          toProtoReply(
            validateReplyPayload(
              reply,
              wireRequest.context.correlationId,
            ),
          ),
        );
      } catch (error) {
        return create(
          PortReplySchema,
          toProtoReply({
            ok: false,
            error: toWireError(
              normalizePortError(error, request.context?.correlationId),
            ),
          }),
        );
      }
    },
    transferBlob: (
      commands: AsyncIterable<BlobTransferCommand>,
      context: HandlerContext,
    ) =>
      blobStream(
        handler,
        commands,
        context.signal,
        requestToken(context),
      ),
    beginBlobTransfer: async (
      request: BlobTransferStart,
      context: HandlerContext,
    ) => {
      return callHandler(async () => {
        await authorizeRpcHandler(
          handler,
          requestToken(context),
          blobContext(
            request.context,
            context.signal,
            request.transferId,
          ),
        );
        return requireBlobTransferHandler(handler).begin(request);
      });
    },
    uploadBlobChunk: async (
      request: BlobTransferChunk,
      context: HandlerContext,
    ) => {
      return callHandler(async () => {
        await authorizeRpcHandler(
          handler,
          requestToken(context),
          securityContext(
            `blob-upload:${request.transferId}`,
            context.signal,
          ),
        );
        return requireBlobTransferHandler(handler).upload(request);
      });
    },
    downloadBlobChunk: async (
      request: BlobTransferChunkRequest,
      context: HandlerContext,
    ) => {
      return callHandler(async () => {
        await authorizeRpcHandler(
          handler,
          requestToken(context),
          securityContext(
            `blob-download:${request.transferId}`,
            context.signal,
          ),
        );
        return requireBlobTransferHandler(handler).download(request);
      });
    },
    completeBlobTransfer: async (
      request: BlobTransferComplete,
      context: HandlerContext,
    ) => {
      return callHandler(async () => {
        await authorizeRpcHandler(
          handler,
          requestToken(context),
          securityContext(
            `blob-complete:${request.transferId}`,
            context.signal,
          ),
        );
        return requireBlobTransferHandler(handler).complete(request);
      });
    },
    abortBlobTransfer: async (
      request: BlobTransferAbort,
      context: HandlerContext,
    ) => {
      return callHandler(async () => {
        await authorizeRpcHandler(
          handler,
          requestToken(context),
          securityContext(
            `blob-abort:${request.transferId}`,
            context.signal,
          ),
        );
        requireBlobTransferHandler(handler).abort(request);
        return create(EmptySchema, {});
      });
    },
    capabilities: async (_request, context) => {
      return callHandler(async () => {
        await authorizeRpcHandler(
          handler,
          requestToken(context),
          securityContext('bridge-capabilities', context.signal),
        );
        const ports = await callHandler(() => handler.capabilities());
        const durableCapabilities = await callHandler(() =>
          handler.durableCapabilities(),
        );
        return create(CapabilitiesResponseSchema, {
          port: [...ports],
          capability: [
            'port-bridge.unary.v1',
            'port-bridge.stream.poll.v1',
            ...(handler.blobTransfer === undefined
              ? []
              : ['blob.transfer.binary.v1']),
            ...durableCapabilities,
          ],
        });
      });
    },
    health: async (_request, context) => {
      return callHandler(async () => {
        await authorizeRpcHandler(
          handler,
          requestToken(context),
          securityContext('bridge-health', context.signal),
        );
        const health = await callHandler(() => handler.health());
        return create(HealthResponseSchema, {
          ok: health.ok,
          status: health.status,
          reason: health.reason ?? '',
        });
      });
    },
    openStream: (
      commands: AsyncIterable<PortStreamCommand>,
      context: HandlerContext,
    ) =>
      stream(
        handler,
        commands,
        context.signal,
        requestToken(context),
      ),
  });
}

function requireBlobTransferHandler(
  handler: PortBridgeServerHandler,
): BlobTransferHandler {
  if (handler.blobTransfer === undefined)
    throw new FlektorPortError({
      code: 'BLOB_TRANSFER_UNAVAILABLE',
      message: 'Blob transfer is not available',
      kind: 'unavailable',
      retryable: true,
    });
  return handler.blobTransfer;
}

async function callHandler<T>(
  operation: () => T | Promise<T>,
): Promise<T> {
  try {
    return await operation();
  } catch (error) {
    if (
      error instanceof FlektorPortError ||
      error instanceof ConnectError ||
      (error instanceof Error && error.name === 'AbortError')
    )
      throw error;
    throw toHandlerPortError(error);
  }
}

function toHandlerPortError(
  error: unknown,
  correlationId?: string,
): FlektorPortError {
  if (
    error instanceof FlektorPortError ||
    error instanceof ConnectError ||
    (error instanceof Error && error.name === 'AbortError')
  )
    return normalizePortError(error, correlationId);
  return new FlektorPortError({
    code: 'PORT_FAILED',
    message: 'internal error',
    kind: 'terminal',
    terminal: true,
    correlationId,
    cause: error,
  });
}

async function* blobStream(
  handler: PortBridgeServerHandler,
  commands: AsyncIterable<BlobTransferCommand>,
  signal: AbortSignal,
  token: string | undefined,
): AsyncIterable<BlobTransferEvent> {
  const controller = new AbortController();
  const abort = () => controller.abort(signal.reason);
  if (signal.aborted) abort();
  else signal.addEventListener('abort', abort, { once: true });
  try {
    await callHandler(() =>
      authorizeHandler(
        handler,
        token,
        securityContext('blob-transfer', controller.signal),
      ),
    );
    const transfer = await callHandler(() =>
      requireBlobTransferHandler(handler).transfer(
        commands,
        controller.signal,
      ),
    );
    for await (const event of transfer) yield event;
  } catch (error) {
    yield create(BlobTransferEventSchema, {
      event: {
        case: 'error',
        value: toProtoError(toHandlerPortError(error)),
      },
    });
  } finally {
    signal.removeEventListener('abort', abort);
    controller.abort();
  }
}

async function* stream(
  handler: PortBridgeServerHandler,
  commands: AsyncIterable<PortStreamCommand>,
  signal: AbortSignal,
  token: string | undefined,
): AsyncIterable<PortStreamEvent> {
  const controller = new AbortController();
  const abort = () => controller.abort(signal.reason);
  if (signal.aborted) abort();
  else signal.addEventListener('abort', abort, { once: true });
  const commandIterator = commands[Symbol.asyncIterator]();
  let source: AsyncIterator<PortWireStreamEvent> | undefined;

  try {
    const first = await commandIterator.next();
    if (first.done) {
      yield streamError(
        'PORT_STREAM_NOT_OPEN',
        'A stream open command is required',
      );
      return;
    }
    const firstCommand = first.value.command;
    if (firstCommand.case !== 'open') {
      yield streamError(
        'PORT_STREAM_NOT_OPEN',
        'A stream open command is required',
      );
      return;
    }
    if (!firstCommand.value.request) {
      yield streamError(
        'PORT_STREAM_REQUEST_MISSING',
        'Port stream open request is missing',
      );
      return;
    }
    let request: PortWireRequest;
    try {
      request = toWireRequest(
        firstCommand.value.request,
        controller.signal,
      );
    } catch (error) {
      yield streamError(
        'PORT_ARGS_INVALID',
        normalizePortError(error).message,
      );
      return;
    }
    try {
      await callHandler(() =>
        authorizeHandler(handler, token, {
          ...request.context,
          signal: controller.signal,
        }),
      );
    } catch (error) {
      yield streamError(toWireError(normalizePortError(error)));
      return;
    }
    const requestError = validateArguments(request);
    if (requestError) {
      yield streamError(requestError);
      return;
    }
    const stream = await callHandler(() => handler.openStream(request));
    source = stream[Symbol.asyncIterator]();
    const activeSource = source;
    let credit = firstCommand.value.initialCredit;
    if (credit > 1_000_000) {
      yield streamError(
        'PORT_STREAM_CREDIT_INVALID',
        'Stream credit is outside the allowed range',
      );
      return;
    }
    let emittedSequence = -1;
    let acknowledgedSequence = -1;
    let sourceSequence = -1;
    let pendingSource:
      | Promise<IteratorResult<PortWireStreamEvent>>
      | undefined;
    let pendingCommand:
      | Promise<IteratorResult<PortStreamCommand>>
      | undefined;
    let pendingEvent: IteratorResult<PortWireStreamEvent> | undefined;

    while (!controller.signal.aborted) {
      if (pendingEvent === undefined) {
        if (pendingSource === undefined)
          pendingSource = callHandler(() => activeSource.next());
        const sourcePromise = pendingSource;
        const sourceNext = sourcePromise.then((value) => ({
          kind: 'source' as const,
          value,
        }));
        let timer: ReturnType<typeof setTimeout> | undefined;
        const sourceOrTimer = await Promise.race([
          sourceNext,
          new Promise<{ readonly kind: 'timer' }>((resolve) => {
            timer = setTimeout(() => resolve({ kind: 'timer' }), 0);
          }),
        ]);
        if (timer !== undefined) clearTimeout(timer);
        if (sourceOrTimer.kind === 'timer') {
          if (pendingCommand === undefined)
            pendingCommand = commandIterator.next();
          const commandPromise = pendingCommand;
          const commandOrSource = await Promise.race([
            sourcePromise.then((value) => ({
              kind: 'source' as const,
              value,
            })),
            commandPromise.then((value) => ({
              kind: 'command' as const,
              value,
            })),
          ]);
          if (commandOrSource.kind === 'command') {
            pendingCommand = undefined;
            if (commandOrSource.value.done) return;
            const result = handleStreamCommand(
              commandOrSource.value.value,
              controller,
              emittedSequence,
              acknowledgedSequence,
            );
            if (result.kind === 'error') {
              yield streamError(result.code, result.message);
              return;
            }
            acknowledgedSequence = result.acknowledgedSequence;
            credit += result.credit;
            if (result.closed) return;
            continue;
          }
          pendingSource = undefined;
          pendingEvent = commandOrSource.value;
        } else {
          pendingSource = undefined;
          pendingEvent = sourceOrTimer.value;
        }
      }
      const nextEvent = pendingEvent;
      if (nextEvent === undefined || nextEvent.done) return;
      const event = nextEvent.value;
      pendingEvent = undefined;
      if (event.type === 'item') {
        if (
          !Number.isSafeInteger(event.sequence) ||
          event.sequence <= sourceSequence
        ) {
          yield streamError(
            'PORT_STREAM_SEQUENCE_INVALID',
            'Stream item sequences must be strictly monotonic',
          );
          return;
        }
        sourceSequence = event.sequence;
        const eventError = validateStreamPayload(
          event.payload,
          request.context.correlationId,
        );
        if (eventError) {
          yield streamError(eventError);
          return;
        }
        while (credit === 0 && !controller.signal.aborted) {
          const command = await (pendingCommand ?? commandIterator.next());
          pendingCommand = undefined;
          if (command.done) return;
          const result = handleStreamCommand(
            command.value,
            controller,
            emittedSequence,
            acknowledgedSequence,
          );
          if (result.kind === 'error') {
            yield streamError(result.code, result.message);
            return;
          }
          acknowledgedSequence = result.acknowledgedSequence;
          credit += result.credit;
          if (result.closed) return;
        }
        if (controller.signal.aborted) return;
        credit -= 1;
        emittedSequence = event.sequence;
      }
      yield create(PortStreamEventSchema, toProtoStreamEvent(event));
    }
  } catch (error) {
    yield streamError(toWireError(toHandlerPortError(error)));
  } finally {
    signal.removeEventListener('abort', abort);
    controller.abort();
    const closingSource = source?.return?.();
    if (closingSource) void closingSource.catch(() => undefined);
    const closing = commandIterator.return?.();
    if (closing) void closing.catch(() => undefined);
  }
}

function handleStreamCommand(
  command: PortStreamCommand,
  controller: AbortController,
  emittedSequence: number,
  acknowledgedSequence: number,
):
  | {
      readonly kind: 'ok';
      readonly credit: number;
      readonly acknowledgedSequence: number;
      readonly closed?: boolean;
    }
  | {
      readonly kind: 'error';
      readonly code: string;
      readonly message: string;
    } {
  const value = command.command;
  if (value.case === 'credit') {
    if (value.value.amount === 0 || value.value.amount > 1_000_000)
      return {
        kind: 'error',
        code: 'PORT_STREAM_CREDIT_INVALID',
        message: 'Stream credit is outside the allowed range',
      };
    return {
      kind: 'ok',
      credit: value.value.amount,
      acknowledgedSequence,
    };
  }
  if (value.case === 'ack') {
    const sequence = Number(value.value.sequence);
    if (
      !Number.isSafeInteger(sequence) ||
      sequence < acknowledgedSequence ||
      sequence > emittedSequence
    )
      return {
        kind: 'error',
        code: 'PORT_STREAM_ACK_INVALID',
        message: `Stream acknowledgement is outside the emitted sequence range: ${sequence}`,
      };
    return { kind: 'ok', credit: 0, acknowledgedSequence: sequence };
  }
  if (value.case === 'cancel' || value.case === 'close') {
    controller.abort(value.case === 'cancel' ? value.value.reason : 'closed');
    return { kind: 'ok', credit: 0, acknowledgedSequence, closed: true };
  }
  if (value.case === 'open')
    return {
      kind: 'error',
      code: 'PORT_STREAM_ALREADY_OPEN',
      message: 'A port stream can only be opened once',
    };
  return {
    kind: 'error',
    code: 'PORT_STREAM_COMMAND_INVALID',
    message: 'Unsupported port stream command',
  };
}

function streamError(
  error: string | PortWireError,
  message?: string,
): PortStreamEvent {
  const normalized =
    typeof error === 'string'
      ? new FlektorPortError({
          code: error,
          message: message ?? error,
          kind: 'terminal',
          terminal: true,
        })
      : error;
  return create(PortStreamEventSchema, {
    event: {
      case: 'error',
      value: toProtoError(normalized),
    },
  });
}

function toWireRequest(
  request: PortRequest,
  signal: AbortSignal,
): PortWireRequest {
  const args = decodeJsonArray(request.argsJson);
  const context = request.context;
  return {
    version: request.version as '1',
    callId: request.callId,
    port: request.port,
    operation: request.operation,
    args,
    context: {
      requestId: context?.requestId ?? request.callId,
      attempt: context?.attempt || 1,
      ...(context?.correlationId
        ? { correlationId: context.correlationId }
        : {}),
      ...(context?.idempotencyKey
        ? { idempotencyKey: context.idempotencyKey }
        : {}),
      ...(context?.deadlineAt
        ? { deadlineAt: Number(context.deadlineAt) }
        : {}),
      ...(context?.traceContextJson?.length
        ? { traceContext: decodeStringRecord(context.traceContextJson) }
        : {}),
      ...(context?.principalJson?.length
        ? { principal: decodeStringRecord(context.principalJson) }
        : {}),
      ...(context?.baggageJson?.length
        ? { baggage: decodeStringRecord(context.baggageJson) }
        : {}),
      ...(context?.metadataJson?.length
        ? { metadata: decodeJsonObject(context.metadataJson) }
        : {}),
    },
    signal,
  };
}

async function authorizeHandler(
  handler: PortBridgeServerHandler,
  token: string | undefined,
  context: PortCallContext,
): Promise<void> {
  await handler.authorize?.(token, context);
}

async function authorizeRpcHandler(
  handler: PortBridgeServerHandler,
  token: string | undefined,
  context: PortCallContext,
): Promise<void> {
  try {
    await callHandler(() =>
      authorizeHandler(handler, token, context),
    );
  } catch (error) {
    if (error instanceof ConnectError) throw error;
    const normalized = normalizePortError(error, context.correlationId);
    const code =
      normalized.code === 'PORT_UNAUTHENTICATED'
        ? Code.Unauthenticated
        : Code.Internal;
    throw new ConnectError(normalized.message, code);
  }
}

function requestToken(context: HandlerContext): string | undefined {
  const identity = context.requestHeader.get(REQUEST_IDENTITY_HEADER);
  if (identity !== null) return identity;

  const authorization = context.requestHeader.get('authorization');
  if (authorization === null) return undefined;
  const bearer = /^Bearer\s+(\S+)$/i.exec(authorization);
  return bearer?.[1] ?? authorization;
}

function securityContext(
  requestId: string,
  signal: AbortSignal,
): PortCallContext {
  return { requestId, attempt: 1, signal };
}

function blobContext(
  context: BlobTransferStart['context'],
  signal: AbortSignal,
  fallbackRequestId: string,
): PortCallContext {
  return {
    requestId: context?.requestId || fallbackRequestId,
    attempt: context?.attempt || 1,
    signal,
    ...(context?.correlationId
      ? { correlationId: context.correlationId }
      : {}),
    ...(context?.idempotencyKey
      ? { idempotencyKey: context.idempotencyKey }
      : {}),
    ...(context?.deadlineAt
      ? { deadlineAt: Number(context.deadlineAt) }
      : {}),
    ...(context?.metadataJson?.length
      ? { metadata: decodeJsonObject(context.metadataJson) }
      : {}),
  };
}

function decodeJsonArray(bytes: Uint8Array): readonly JsonValue[] {
  let value: unknown;
  try {
    value = JSON.parse(new TextDecoder().decode(bytes));
  } catch (error) {
    throw new FlektorPortError({
      code: 'PORT_ARGS_INVALID',
      message: 'Port args must be valid JSON',
      kind: 'terminal',
      terminal: true,
      cause: error,
    });
  }
  if (!Array.isArray(value))
    throw new Error('Port args must be a JSON array');
  return value as readonly JsonValue[];
}

function decodeJsonObject(
  bytes: Uint8Array,
): Record<string, JsonValue> {
  let value: unknown;
  try {
    value = JSON.parse(new TextDecoder().decode(bytes));
  } catch (error) {
    throw new FlektorPortError({
      code: 'PORT_CONTEXT_INVALID',
      message: 'Port context metadata must be valid JSON',
      kind: 'terminal',
      terminal: true,
      cause: error,
    });
  }
  if (value === null || Array.isArray(value) || typeof value !== 'object')
    throw new FlektorPortError({
      code: 'PORT_CONTEXT_INVALID',
      message: 'Port context metadata must be a JSON object',
      kind: 'terminal',
      terminal: true,
    });
  return value as Record<string, JsonValue>;
}

function decodeStringRecord(bytes: Uint8Array): Record<string, string> {
  const value = decodeJsonObject(bytes);
  const entries = Object.entries(value);
  if (entries.some(([, entry]) => typeof entry !== 'string'))
    throw new FlektorPortError({
      code: 'PORT_CONTEXT_INVALID',
      message: 'Port context string metadata must contain only strings',
      kind: 'terminal',
      terminal: true,
    });
  return Object.fromEntries(entries) as Record<string, string>;
}

function toProtoReply(
  reply: Awaited<ReturnType<PortBridgeServerHandler['invoke']>>,
): { outcome: PortReply['outcome'] } {
  if (reply.ok)
    try {
      return {
        outcome: {
          case: 'payloadJson',
          value: new TextEncoder().encode(
            JSON.stringify(
              reply.payload === undefined ? null : reply.payload,
            ),
          ),
        },
      };
    } catch (error) {
      return {
        outcome: {
          case: 'error',
          value: toProtoError(normalizePortError(error)),
        },
      };
    }
  return {
    outcome: { case: 'error', value: toProtoError(reply.error) },
  };
}

function validateArguments(
  request: PortWireRequest,
): PortWireError | undefined {
  try {
    const bytes = new TextEncoder().encode(
      JSON.stringify(request.args),
    ).byteLength;
    if (bytes <= DEFAULT_PORT_BRIDGE_LIMITS.maxArgumentsBytes)
      return undefined;
    return toWireError(
      new FlektorPortError({
        code: 'PORT_PAYLOAD_TOO_LARGE',
        message: `Port arguments exceed the ${DEFAULT_PORT_BRIDGE_LIMITS.maxArgumentsBytes}-byte limit`,
        kind: 'terminal',
        terminal: true,
        correlationId: request.context.correlationId,
      }),
    );
  } catch (error) {
    return toWireError(
      normalizePortError(error, request.context.correlationId),
    );
  }
}

function validateReplyPayload(
  reply: Awaited<ReturnType<PortBridgeServerHandler['invoke']>>,
  correlationId?: string,
): Awaited<ReturnType<PortBridgeServerHandler['invoke']>> {
  if (!reply.ok) return reply;
  try {
    const bytes = new TextEncoder().encode(
      JSON.stringify(reply.payload === undefined ? null : reply.payload),
    ).byteLength;
    if (bytes <= DEFAULT_PORT_BRIDGE_LIMITS.maxReplyBytes) return reply;
    return {
      ok: false,
      error: toWireError(
        new FlektorPortError({
          code: 'PORT_PAYLOAD_TOO_LARGE',
          message: `Port reply exceeds the ${DEFAULT_PORT_BRIDGE_LIMITS.maxReplyBytes}-byte limit`,
          kind: 'terminal',
          terminal: true,
          correlationId,
        }),
      ),
    };
  } catch (error) {
    return {
      ok: false,
      error: toWireError(normalizePortError(error, correlationId)),
    };
  }
}

function validateStreamPayload(
  payload: unknown,
  correlationId?: string,
): PortWireError | undefined {
  try {
    const bytes = new TextEncoder().encode(
      JSON.stringify(payload === undefined ? null : payload),
    ).byteLength;
    if (bytes <= DEFAULT_PORT_BRIDGE_LIMITS.maxReplyBytes) return undefined;
    return toWireError(
      new FlektorPortError({
        code: 'PORT_PAYLOAD_TOO_LARGE',
        message: `Port stream item exceeds the ${DEFAULT_PORT_BRIDGE_LIMITS.maxReplyBytes}-byte limit`,
        kind: 'terminal',
        terminal: true,
        correlationId,
      }),
    );
  } catch (error) {
    return toWireError(normalizePortError(error, correlationId));
  }
}

function toProtoError(error: {
  readonly code: string;
  readonly message: string;
  readonly kind: string;
  readonly retryable: boolean;
  readonly terminal: boolean;
  readonly details?: unknown | undefined;
  readonly correlationId?: string | undefined;
}): PortError {
  return create(PortErrorSchema, {
    code: error.code,
    message: error.message,
    kind: error.kind,
    retryable: error.retryable,
    terminal: error.terminal,
    ...(error.details === undefined
      ? {}
      : {
          detailsJson: new TextEncoder().encode(
            JSON.stringify(error.details),
          ),
        }),
    ...(error.correlationId === undefined
      ? {}
      : { correlationId: error.correlationId }),
  });
}

function toWireError(
  error: ReturnType<typeof normalizePortError>,
): PortWireError {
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

function toProtoStreamEvent(event: PortWireStreamEvent): {
  event: PortStreamEvent['event'];
} {
  if (event.type === 'opened')
    return {
      event: {
        case: 'opened',
        value: create(StreamOpenedSchema, { streamId: event.streamId }),
      },
    };
  if (event.type === 'item')
    return {
      event: {
        case: 'item',
        value: create(StreamItemSchema, {
          sequence: BigInt(event.sequence),
          payloadJson: new TextEncoder().encode(
            JSON.stringify(event.payload),
          ),
        }),
      },
    };
  if (event.type === 'completed')
    return {
      event: {
        case: 'completed',
        value: create(StreamCompletedSchema, {
          sequence: BigInt(event.sequence),
        }),
      },
    };
  return { event: { case: 'error', value: toProtoError(event.error) } };
}
