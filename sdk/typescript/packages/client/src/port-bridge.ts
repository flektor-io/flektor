import {
  create,
  type DescMethodStreaming,
  type DescMethodUnary,
} from '@bufbuild/protobuf';
import { createHash } from 'node:crypto';
import type { Transport } from '@connectrpc/connect';
import { createConnectTransport } from '@connectrpc/connect-node';
import {
  BLOB_DEFAULT_CHUNK_BYTES,
  BLOB_MAX_CHUNK_BYTES,
  BLOB_MIN_CHUNK_BYTES,
} from '@flektor-io/contracts';
import type {
  JsonValue,
  PortBlobDownload,
  PortBlobResult,
  PortBlobTransport,
  PortBlobUpload,
  PortBridgeTransport,
  PortCallContext,
  PortWireError,
  PortWireReply,
  PortWireRequest,
  PortWireStreamEvent,
} from '@flektor-io/contracts';
import type {
  BlobTransferCommand,
  BlobTransferEvent,
  BlobTransferResult,
  BlobTransferStart,
  PortStreamCommand,
} from '../.generated/proto/transport/proto/flektor_port_bridge_v1_pb.js';
import {
  BlobTransferAbortSchema,
  BlobTransferChunkSchema,
  BlobTransferCommandSchema,
  BlobTransferCompleteSchema,
  BlobTransferCreditSchema,
  BlobTransferDirection,
  BlobTransferEventSchema,
  BlobTransferStartSchema,
  CallContextSchema,
  PortBridgeService,
  PortRequestSchema,
  PortStreamCommandSchema,
  StreamAckSchema,
  StreamCreditSchema,
  StreamOpenSchema,
} from '../.generated/proto/transport/proto/flektor_port_bridge_v1_pb.js';

const invokeMethod = PortBridgeService.method
  .invoke as unknown as DescMethodUnary;
const streamMethod = PortBridgeService.method
  .openStream as unknown as DescMethodStreaming;
const transferBlobMethod = PortBridgeService.method
  .transferBlob as unknown as DescMethodStreaming;

export class ConnectPortBridgeTransport
  implements PortBridgeTransport, PortBlobTransport
{
  constructor(
    private readonly transport: Transport,
    private readonly policy: PortBridgeStreamPolicy = {},
  ) {}

  async invoke(request: PortWireRequest): Promise<PortWireReply> {
    const metadata = await this.metadataFor(request);
    const response = await this.transport.unary(
      invokeMethod,
      request.signal,
      timeout(request),
      metadata,
      create(PortRequestSchema, toRequest(request)),
    );
    return fromReply(response.message as never);
  }

  openStream(request: PortWireRequest): PortBridgeStream {
    const commands = new CommandQueue<StreamCommand>();
    const stream = this.readStream(
      {
        ...request,
        ...(request.metadata === undefined && this.policy.metadata === undefined
          ? {}
          : { metadata: request.metadata ?? this.policy.metadata }),
      },
      commands,
    );
    return {
      [Symbol.asyncIterator]: () => stream[Symbol.asyncIterator](),
      credit: (amount) => commands.push(createStreamCommand('credit', amount)),
      ack: (sequence) => commands.push(createStreamCommand('ack', sequence)),
      cancel: (reason) =>
        commands.push(createStreamCommand('cancel', reason ?? 'cancelled')),
      close: () => commands.push(createStreamCommand('close')),
    };
  }

  async close(): Promise<void> {}

  async putBlob(request: PortBlobUpload): Promise<PortBlobResult> {
    const expectedHash = contentHash(request.bytes);
    if (request.hash !== expectedHash)
      throw new BlobTransferClientError(
        'BLOB_HASH_MISMATCH',
        'Blob upload hash does not match its bytes',
      );
    const chunkSize = normalizeBlobChunkSize(request.chunkSize);
    const queue = new CommandQueue<BlobTransferCommand>();
    const response = await this.transport.stream(
      transferBlobMethod,
      request.signal,
      timeoutForBlob(request),
      await this.metadataForBlob(request),
      blobCommands(
        blobStart(request, BlobTransferDirection.UPLOAD, chunkSize),
        queue,
        request.signal,
      ),
    );
    const iterator = (response.message as AsyncIterable<BlobTransferEvent>)[
      Symbol.asyncIterator
    ]();
    try {
      const session = expectBlobSession(await nextBlobEvent(iterator));
      if (!session.accepted)
        throw new BlobTransferClientError('BLOB_REJECTED', session.message);
      let sequence = session.nextSequence;
      let offset = Number(session.receivedBytes);
      if (
        !Number.isSafeInteger(offset) ||
        offset < 0 ||
        offset > request.bytes.length
      )
        throw new BlobTransferClientError(
          'BLOB_RESUME_INVALID',
          'Blob resume offset is invalid',
        );
      while (offset < request.bytes.length) {
        const payload = request.bytes.slice(offset, offset + chunkSize);
        queue.push(
          create(BlobTransferCommandSchema, {
            command: {
              case: 'chunk',
              value: create(BlobTransferChunkSchema, {
                transferId: request.transferId,
                sequence,
                offset: BigInt(offset),
                payload,
                chunkHash: contentHash(payload),
              }),
            },
          }),
        );
        const ack = expectBlobAck(await nextBlobEvent(iterator));
        if (
          ack.transferId !== request.transferId ||
          ack.highestContiguousSequence < sequence
        )
          throw new BlobTransferClientError(
            'BLOB_ACK_INVALID',
            'Blob acknowledgement is invalid',
          );
        sequence += 1n;
        offset += payload.length;
      }
      queue.push(
        create(BlobTransferCommandSchema, {
          command: {
            case: 'complete',
            value: {
              transferId: request.transferId,
              finalSize: BigInt(request.bytes.length),
              finalHash: request.hash,
            },
          },
        }),
      );
      return toBlobResult(expectBlobCompleted(await nextBlobEvent(iterator)));
    } finally {
      queue.close();
      await iterator.return?.();
    }
  }

  async getBlob(request: PortBlobDownload): Promise<PortBlobResult> {
    const chunkSize = normalizeBlobChunkSize(request.chunkSize);
    const queue = new CommandQueue<BlobTransferCommand>();
    const response = await this.transport.stream(
      transferBlobMethod,
      request.signal,
      timeoutForBlob(request),
      await this.metadataForBlob(request),
      blobCommands(
        blobStart(request, BlobTransferDirection.DOWNLOAD, chunkSize),
        queue,
        request.signal,
      ),
    );
    const iterator = (response.message as AsyncIterable<BlobTransferEvent>)[
      Symbol.asyncIterator
    ]();
    try {
      const session = expectBlobSession(await nextBlobEvent(iterator));
      if (!session.accepted)
        throw new BlobTransferClientError('BLOB_REJECTED', session.message);
      const chunks: Uint8Array[] = [];
      let received = 0;
      let sequence = session.nextSequence;
      queue.push(
        create(BlobTransferCommandSchema, {
          command: {
            case: 'credit',
            value: create(BlobTransferCreditSchema, {
              creditBytes: BigInt(request.totalSize),
            }),
          },
        }),
      );
      while (received < request.totalSize) {
        const chunk = expectBlobChunk(await nextBlobEvent(iterator));
        if (
          chunk.transferId !== request.transferId ||
          chunk.sequence !== sequence
        )
          throw new BlobTransferClientError(
            'BLOB_SEQUENCE_INVALID',
            'Blob chunk sequence is invalid',
          );
        if (
          Number(chunk.offset) !== received ||
          contentHash(chunk.payload) !== chunk.chunkHash
        )
          throw new BlobTransferClientError(
            'BLOB_CHUNK_INVALID',
            'Blob chunk offset or hash is invalid',
          );
        chunks.push(chunk.payload);
        received += chunk.payload.length;
        sequence += 1n;
        queue.push(
          create(BlobTransferCommandSchema, {
            command: {
              case: 'ack',
              value: { sequence: chunk.sequence },
            },
          }),
        );
      }
      queue.push(
        create(BlobTransferCommandSchema, {
          command: {
            case: 'complete',
            value: {
              transferId: request.transferId,
              finalSize: BigInt(received),
              finalHash: request.hash,
            },
          },
        }),
      );
      const result = toBlobResult(
        expectBlobCompleted(await nextBlobEvent(iterator)),
      );
      const bytes = concatBlob(chunks);
      if (
        result.hash !== request.hash ||
        result.size !== request.totalSize ||
        contentHash(bytes) !== result.hash
      )
        throw new BlobTransferClientError(
          'BLOB_INTEGRITY_FAILED',
          'Blob download integrity check failed',
        );
      return { ...result, bytes };
    } finally {
      queue.close();
      await iterator.return?.();
    }
  }

  private async *readStream(
    request: PortWireRequest,
    commands: CommandQueue<StreamCommand>,
  ): AsyncIterable<PortWireStreamEvent> {
    const input = this.commands(request, commands);
    const metadata = await this.metadataFor(request);
    try {
      const response = await this.transport.stream(
        streamMethod,
        request.signal,
        timeout(request),
        metadata,
        input,
      );
      for await (const message of response.message) {
        const event = (
          message as never as { event: { case?: string; value?: never } }
        ).event;
        if (event.case === 'opened') {
          const opened = event.value as never as { streamId: string };
          yield { type: 'opened', streamId: opened.streamId };
        } else if (event.case === 'item') {
          const item = event.value as never as {
            sequence: bigint;
            payloadJson: Uint8Array;
          };
          if (this.policy.autoCredit ?? true)
            commands.push(createStreamCommand('credit', 1));
          if (this.policy.autoAck ?? true)
            commands.push(createStreamCommand('ack', Number(item.sequence)));
          yield {
            type: 'item',
            sequence: Number(item.sequence),
            payload: decodeJson(item.payloadJson),
          };
        } else if (event.case === 'completed') {
          const completed = event.value as never as { sequence: bigint };
          yield { type: 'completed', sequence: Number(completed.sequence) };
        } else if (event.case === 'error') {
          yield {
            type: 'error',
            error: fromError(event.value as never),
          };
        }
      }
    } finally {
      commands.close();
    }
  }

  private async *commands(
    request: PortWireRequest,
    commands: CommandQueue<ReturnType<typeof createStreamCommand>>,
  ): AsyncIterable<StreamCommand> {
    const cancel = () =>
      commands.push(createStreamCommand('cancel', 'aborted'));
    if (request.signal) {
      if (request.signal.aborted) cancel();
      else request.signal.addEventListener('abort', cancel, { once: true });
    }
    try {
      yield createStreamCommand(
        'open',
        request,
        this.policy.initialCredit ?? 1,
      );
      for await (const command of commands) yield command;
    } finally {
      request.signal?.removeEventListener('abort', cancel);
    }
  }

  private async metadataFor(
    request: PortWireRequest,
  ): Promise<Readonly<Record<string, string>> | undefined> {
    const context: PortCallContext = {
      ...request.context,
      signal: request.signal ?? new AbortController().signal,
    };
    const token = await this.policy.signer?.(context);
    if (token === undefined) return request.metadata ?? this.policy.metadata;
    return {
      ...(this.policy.metadata ?? {}),
      ...(request.metadata ?? {}),
      'x-flektor-identity-v1': token,
    };
  }

  private async metadataForBlob(
    request: PortBlobTransferOptionsLike,
  ): Promise<Readonly<Record<string, string>> | undefined> {
    const token = await this.policy.signer?.(blobCallContext(request));
    if (token === undefined) return this.policy.metadata;
    return { ...(this.policy.metadata ?? {}), 'x-flektor-identity-v1': token };
  }
}

type PortBlobTransferOptionsLike = PortBlobUpload | PortBlobDownload;

export class BlobTransferClientError extends Error {
  constructor(
    readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = 'BlobTransferClientError';
  }
}

export type ConnectPortBridgeTransportOptions = {
  baseUrl: string;
  httpVersion?: '1.1' | '2';
  defaultTimeoutMs?: number;
  initialCredit?: number;
  autoCredit?: boolean;
  autoAck?: boolean;
  metadata?: Readonly<Record<string, string>>;
  signer?: (
    context: PortCallContext,
  ) => string | undefined | Promise<string | undefined>;
};

export type PortBridgeStreamPolicy = {
  initialCredit?: number;
  autoCredit?: boolean;
  autoAck?: boolean;
  metadata?: Readonly<Record<string, string>>;
  signer?: (
    context: PortCallContext,
  ) => string | undefined | Promise<string | undefined>;
};

export type PortBridgeStream = AsyncIterable<PortWireStreamEvent> & {
  credit(amount: number): void;
  ack(sequence: number): void;
  cancel(reason?: string): void;
  close(): void;
};

export function createConnectPortBridgeTransport(
  options: ConnectPortBridgeTransportOptions,
): ConnectPortBridgeTransport {
  const transportOptions = {
    baseUrl: options.baseUrl,
    ...(options.httpVersion === undefined
      ? {}
      : { httpVersion: options.httpVersion }),
    ...(options.defaultTimeoutMs === undefined
      ? {}
      : { defaultTimeoutMs: options.defaultTimeoutMs }),
  };
  return new ConnectPortBridgeTransport(
    createConnectTransport(transportOptions),
    {
      ...(options.initialCredit === undefined
        ? {}
        : { initialCredit: options.initialCredit }),
      ...(options.autoCredit === undefined
        ? {}
        : { autoCredit: options.autoCredit }),
      ...(options.autoAck === undefined ? {} : { autoAck: options.autoAck }),
      ...(options.metadata === undefined ? {} : { metadata: options.metadata }),
      ...(options.signer === undefined ? {} : { signer: options.signer }),
    },
  );
}

type StreamCommand = PortStreamCommand;

class CommandQueue<T> implements AsyncIterable<T> {
  private readonly items: T[] = [];
  private readonly waiters: Array<(result: IteratorResult<T>) => void> = [];
  private closed = false;

  push(item: T): void {
    if (this.closed) return;
    const waiter = this.waiters.shift();
    if (waiter) waiter({ done: false, value: item });
    else this.items.push(item);
  }

  close(): void {
    this.closed = true;
    while (this.waiters.length > 0)
      this.waiters.shift()?.({ done: true, value: undefined });
  }

  async *[Symbol.asyncIterator](): AsyncIterator<T> {
    while (this.items.length > 0) yield this.items.shift() as T;
    while (!this.closed) {
      const next = await new Promise<IteratorResult<T>>((resolve) =>
        this.waiters.push(resolve),
      );
      if (next.done) return;
      yield next.value;
    }
  }
}

function createStreamCommand(
  kind: 'open',
  request: PortWireRequest,
  initialCredit?: number,
): PortStreamCommand;
function createStreamCommand(kind: 'credit', value: number): PortStreamCommand;
function createStreamCommand(kind: 'ack', value: number): PortStreamCommand;
function createStreamCommand(kind: 'cancel', value: string): PortStreamCommand;
function createStreamCommand(kind: 'close'): PortStreamCommand;
function createStreamCommand(
  kind: 'open' | 'credit' | 'ack' | 'cancel' | 'close',
  value?: PortWireRequest | number | string,
  initialCredit = 1,
): PortStreamCommand {
  if (kind === 'open')
    return create(PortStreamCommandSchema, {
      command: {
        case: 'open',
        value: create(StreamOpenSchema, {
          request: create(
            PortRequestSchema,
            toRequest(value as PortWireRequest),
          ),
          initialCredit: Math.max(0, initialCredit),
        }),
      },
    });
  if (kind === 'credit')
    return create(PortStreamCommandSchema, {
      command: {
        case: 'credit',
        value: create(StreamCreditSchema, { amount: value as number }),
      },
    });
  if (kind === 'cancel')
    return create(PortStreamCommandSchema, {
      command: {
        case: 'cancel',
        value: { reason: value as string },
      },
    });
  if (kind === 'close')
    return {
      command: {
        case: 'close',
        value: {},
      },
    } as PortStreamCommand;
  return create(PortStreamCommandSchema, {
    command: {
      case: 'ack',
      value: create(StreamAckSchema, { sequence: BigInt(value as number) }),
    },
  });
}

function toRequest(request: PortWireRequest) {
  return {
    version: request.version,
    callId: request.callId,
    port: request.port,
    operation: request.operation,
    argsJson: new TextEncoder().encode(JSON.stringify(request.args)),
    context: create(CallContextSchema, {
      requestId: request.context.requestId,
      attempt: request.context.attempt,
      deadlineAt: BigInt(request.context.deadlineAt ?? 0),
      ...(request.context.correlationId === undefined
        ? {}
        : { correlationId: request.context.correlationId }),
      ...(request.context.idempotencyKey === undefined
        ? {}
        : { idempotencyKey: request.context.idempotencyKey }),
      ...(request.context.traceContext === undefined
        ? {}
        : { traceContextJson: encodeJson(request.context.traceContext) }),
      ...(request.context.principal === undefined
        ? {}
        : { principalJson: encodeJson(request.context.principal) }),
      ...(request.context.baggage === undefined
        ? {}
        : { baggageJson: encodeJson(request.context.baggage) }),
      ...(request.context.metadata === undefined
        ? {}
        : { metadataJson: encodeJson(request.context.metadata) }),
    }),
  };
}

function fromReply(message: never): PortWireReply {
  const reply = message as never as {
    outcome: { case?: string; value?: never };
  };
  if (reply.outcome.case === 'payloadJson')
    return {
      ok: true,
      payload: decodeJson(reply.outcome.value as never as Uint8Array),
    };
  if (reply.outcome.case === 'error')
    return { ok: false, error: fromError(reply.outcome.value as never) };
  return {
    ok: false,
    error: {
      code: 'PORT_EMPTY_REPLY',
      message: 'Port bridge returned an empty reply',
      kind: 'terminal',
      retryable: false,
      terminal: true,
    },
  };
}

function fromError(message: never): PortWireError {
  const error = message as never as {
    code: string;
    message: string;
    kind: string;
    retryable: boolean;
    terminal: boolean;
    detailsJson: Uint8Array;
    correlationId: string;
  };
  const kind = isErrorKind(error.kind) ? error.kind : 'terminal';
  return {
    code: error.code,
    message: error.message,
    kind,
    retryable: error.retryable,
    terminal: error.terminal,
    ...(error.detailsJson.length === 0
      ? {}
      : { details: decodeJson(error.detailsJson) as JsonValue }),
    ...(error.correlationId ? { correlationId: error.correlationId } : {}),
  };
}

function decodeJson(bytes: Uint8Array): unknown {
  return JSON.parse(new TextDecoder().decode(bytes));
}

function encodeJson(value: unknown): Uint8Array {
  return new TextEncoder().encode(JSON.stringify(value));
}

function isErrorKind(value: string): value is PortWireError['kind'] {
  return [
    'retryable',
    'terminal',
    'cancelled',
    'timeout',
    'conflict',
    'unavailable',
  ].includes(value as PortWireError['kind']);
}

function timeout(request: PortWireRequest): number | undefined {
  if (request.context.deadlineAt === undefined) return undefined;
  return Math.max(1, request.context.deadlineAt - Date.now());
}

function timeoutForBlob(
  request: PortBlobTransferOptionsLike,
): number | undefined {
  const deadlineAt = request.context?.deadlineAt;
  return deadlineAt === undefined
    ? undefined
    : Math.max(1, deadlineAt - Date.now());
}

function blobCallContext(
  request: PortBlobTransferOptionsLike,
): PortCallContext {
  return {
    requestId: request.context?.requestId ?? request.transferId,
    attempt: request.context?.attempt ?? 1,
    signal: request.signal ?? new AbortController().signal,
    ...(request.context?.correlationId === undefined
      ? {}
      : { correlationId: request.context.correlationId }),
    ...(request.context?.idempotencyKey === undefined
      ? {}
      : { idempotencyKey: request.context.idempotencyKey }),
    ...(request.context?.deadlineAt === undefined
      ? {}
      : { deadlineAt: request.context.deadlineAt }),
  };
}

function blobStart(
  request: PortBlobTransferOptionsLike,
  direction: BlobTransferDirection,
  chunkSize: number,
): BlobTransferStart {
  return create(BlobTransferStartSchema, {
    context: create(CallContextSchema, {
      requestId: request.context?.requestId ?? request.transferId,
      attempt: request.context?.attempt ?? 1,
      deadlineAt: BigInt(request.context?.deadlineAt ?? 0),
      ...(request.context?.correlationId === undefined
        ? {}
        : { correlationId: request.context.correlationId }),
      ...(request.context?.idempotencyKey === undefined
        ? {}
        : { idempotencyKey: request.context.idempotencyKey }),
    }),
    transferId: request.transferId,
    direction,
    hash: request.hash,
    totalSize: BigInt(request.totalSize),
    location: request.location ?? '',
    contentType: request.contentType ?? 'application/octet-stream',
    schemaVersion: request.schemaVersion ?? 1,
    chunkSize,
    afterSequence: 0n,
  });
}

async function* blobCommands(
  start: BlobTransferStart,
  queue: CommandQueue<BlobTransferCommand>,
  signal: AbortSignal | undefined,
): AsyncIterable<BlobTransferCommand> {
  yield create(BlobTransferCommandSchema, {
    command: { case: 'start', value: start },
  });
  const cancel = () =>
    queue.push(
      create(BlobTransferCommandSchema, {
        command: {
          case: 'abort',
          value: create(BlobTransferAbortSchema, {
            transferId: start.transferId,
            reason: 'cancelled',
            retryable: true,
          }),
        },
      }),
    );
  if (signal) {
    if (signal.aborted) cancel();
    else signal.addEventListener('abort', cancel, { once: true });
  }
  try {
    for await (const command of queue) yield command;
  } finally {
    signal?.removeEventListener('abort', cancel);
  }
}

async function nextBlobEvent(
  iterator: AsyncIterator<BlobTransferEvent>,
): Promise<BlobTransferEvent> {
  const next = await iterator.next();
  if (next.done)
    throw new BlobTransferClientError(
      'BLOB_STREAM_CLOSED',
      'Blob transfer stream closed unexpectedly',
    );
  if (next.value.event.case === 'error') {
    const error = next.value.event.value;
    throw new BlobTransferClientError(error.code, error.message);
  }
  return next.value;
}

function expectBlobSession(event: BlobTransferEvent) {
  if (event.event.case !== 'session')
    throw new BlobTransferClientError(
      'BLOB_SESSION_MISSING',
      'Blob transfer session was not returned',
    );
  return event.event.value;
}

function expectBlobAck(event: BlobTransferEvent) {
  if (event.event.case !== 'ack')
    throw new BlobTransferClientError(
      'BLOB_ACK_MISSING',
      'Blob transfer acknowledgement was not returned',
    );
  return event.event.value;
}

function expectBlobChunk(event: BlobTransferEvent) {
  if (event.event.case !== 'chunk')
    throw new BlobTransferClientError(
      'BLOB_CHUNK_MISSING',
      'Blob transfer chunk was not returned',
    );
  return event.event.value;
}

function expectBlobCompleted(event: BlobTransferEvent): BlobTransferResult {
  if (event.event.case !== 'completed')
    throw new BlobTransferClientError(
      'BLOB_COMPLETION_MISSING',
      'Blob transfer completion was not returned',
    );
  return event.event.value;
}

function toBlobResult(result: BlobTransferResult): PortBlobResult {
  return {
    transferId: result.transferId,
    hash: result.hash,
    size: Number(result.size),
    location: result.location,
    contentType: result.contentType,
    schemaVersion: result.schemaVersion,
  };
}

function normalizeBlobChunkSize(value: number | undefined): number {
  const chunkSize = value ?? BLOB_DEFAULT_CHUNK_BYTES;
  if (chunkSize < BLOB_MIN_CHUNK_BYTES || chunkSize > BLOB_MAX_CHUNK_BYTES)
    throw new BlobTransferClientError(
      'BLOB_CHUNK_SIZE_INVALID',
      'Blob chunk size is outside the allowed range',
    );
  return chunkSize;
}

function contentHash(bytes: Uint8Array): string {
  return `sha256:${createHash('sha256').update(bytes).digest('hex')}`;
}

function concatBlob(chunks: readonly Uint8Array[]): Uint8Array {
  const output = new Uint8Array(
    chunks.reduce((size, chunk) => size + chunk.length, 0),
  );
  let offset = 0;
  for (const chunk of chunks) {
    output.set(chunk, offset);
    offset += chunk.length;
  }
  return output;
}
