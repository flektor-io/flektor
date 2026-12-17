import {
  BLOB_DEFAULT_CHUNK_BYTES as GENERATED_DEFAULT_BLOB_CHUNK_BYTES,
  BLOB_MAX_CHUNK_BYTES as GENERATED_MAX_BLOB_CHUNK_BYTES,
  BLOB_MIN_CHUNK_BYTES as GENERATED_MIN_BLOB_CHUNK_BYTES,
  PORT_BRIDGE_MAX_BODY_BYTES,
} from '@flektor-io/contracts';
import { create } from '@bufbuild/protobuf';
import { createHash } from 'node:crypto';
import type {
  BlobTransferAbort,
  BlobTransferAck,
  BlobTransferChunk,
  BlobTransferChunkRequest,
  BlobTransferCommand,
  BlobTransferComplete,
  BlobTransferEvent,
  BlobTransferResult,
  BlobTransferSession,
  BlobTransferStart,
} from '../.generated/proto/transport/proto/flektor_port_bridge_v1_pb.js';
import {
  BlobTransferAckSchema,
  BlobTransferAbortSchema,
  BlobTransferChunkSchema,
  BlobTransferChunkRequestSchema,
  BlobTransferEventSchema,
  BlobTransferResultSchema,
  BlobTransferSessionSchema,
  PortErrorSchema,
} from '../.generated/proto/transport/proto/flektor_port_bridge_v1_pb.js';

export const BLOB_SCHEMA_VERSION = 1;
export const MIN_BLOB_CHUNK_BYTES = GENERATED_MIN_BLOB_CHUNK_BYTES;
export const MAX_BLOB_CHUNK_BYTES = GENERATED_MAX_BLOB_CHUNK_BYTES;
export const DEFAULT_BLOB_CHUNK_BYTES = GENERATED_DEFAULT_BLOB_CHUNK_BYTES;
export const MAX_BLOB_TRANSFER_BYTES = PORT_BRIDGE_MAX_BODY_BYTES;

type StoredBlob = {
  readonly bytes: Uint8Array;
  readonly hash: string;
  readonly contentType: string;
  readonly schemaVersion: number;
  readonly location: string;
};

type Transfer = {
  readonly start: BlobTransferStart;
  readonly direction: 'upload' | 'download';
  readonly blob?: StoredBlob;
  readonly chunks: Uint8Array[];
  readonly chunkHashes: Map<bigint, string>;
  nextSequence: bigint;
  receivedBytes: bigint;
  sentSequence: bigint;
  creditBytes: bigint;
};

export interface BlobTransferHandler {
  begin(start: BlobTransferStart): BlobTransferSession;
  upload(chunk: BlobTransferChunk): BlobTransferAck;
  download(request: BlobTransferChunkRequest): BlobTransferChunk;
  complete(request: BlobTransferComplete): BlobTransferResult;
  abort(request: BlobTransferAbort): void;
  transfer(
    commands: AsyncIterable<BlobTransferCommand>,
    signal: AbortSignal,
  ): AsyncIterable<BlobTransferEvent>;
}

export class BlobTransferError extends Error {
  constructor(
    readonly code: string,
    message: string,
    readonly retryable = false,
  ) {
    super(message);
    this.name = 'BlobTransferError';
  }
}

export class BlobTransferStore implements BlobTransferHandler {
  private readonly blobs = new Map<string, StoredBlob>();
  private readonly transfers = new Map<string, Transfer>();

  begin(start: BlobTransferStart): BlobTransferSession {
    const chunkSize = BlobTransferStore.normalizeChunkSize(start.chunkSize);
    const totalSize = BlobTransferStore.toSafeNumber(
      start.totalSize,
      'total_size',
    );
    if (totalSize > MAX_BLOB_TRANSFER_BYTES)
      throw new BlobTransferError(
        'BLOB_TRANSFER_LIMIT',
        `Blob transfer exceeds the ${MAX_BLOB_TRANSFER_BYTES}-byte limit`,
      );
    if (
      start.schemaVersion !== 0 &&
      start.schemaVersion !== BLOB_SCHEMA_VERSION
    )
      throw new BlobTransferError(
        'BLOB_SCHEMA_UNSUPPORTED',
        `Unsupported blob schema version: ${start.schemaVersion}`,
      );
    if (!start.transferId.trim())
      throw new BlobTransferError(
        'BLOB_TRANSFER_ID_REQUIRED',
        'Transfer id is required',
      );

    const existing = this.transfers.get(start.transferId);
    if (existing) {
      if (
        existing.start.hash !== start.hash ||
        existing.direction !== BlobTransferStore.directionOf(start) ||
        Number(existing.start.totalSize) !== totalSize
      )
        throw new BlobTransferError(
          'BLOB_TRANSFER_CONFLICT',
          'Transfer id is already bound to a different blob',
        );
      return this.session(existing, true);
    }

    const direction = BlobTransferStore.directionOf(start);
    const blob =
      direction === 'download' ? this.blobs.get(start.hash) : undefined;
    if (direction === 'download' && !blob)
      throw new BlobTransferError(
        'BLOB_NOT_FOUND',
        `Blob is not available: ${start.hash}`,
      );
    const transfer: Transfer = {
      start: {
        ...start,
        chunkSize,
        schemaVersion: start.schemaVersion || BLOB_SCHEMA_VERSION,
      },
      direction,
      ...(blob === undefined ? {} : { blob }),
      chunks: [],
      chunkHashes: new Map(),
      nextSequence: 0n,
      receivedBytes: 0n,
      sentSequence: 0n,
      creditBytes: 0n,
    };
    this.transfers.set(start.transferId, transfer);
    return this.session(transfer, false);
  }

  upload(chunk: BlobTransferChunk): BlobTransferAck {
    const transfer = this.requireTransfer(chunk.transferId, 'upload');
    const payload = new Uint8Array(chunk.payload);
    const expectedHash = BlobTransferStore.contentHash(payload);
    if (chunk.chunkHash !== expectedHash)
      throw new BlobTransferError(
        'BLOB_CHUNK_HASH_MISMATCH',
        'Blob chunk hash does not match its payload',
      );
    if (
      payload.length === 0 ||
      payload.length > Number(transfer.start.chunkSize)
    )
      throw new BlobTransferError(
        'BLOB_CHUNK_INVALID',
        'Blob chunk size is outside the allowed range',
      );
    if (chunk.sequence < transfer.nextSequence) {
      const known = transfer.chunkHashes.get(chunk.sequence);
      if (known === chunk.chunkHash)
        return this.ack(transfer, false, 'duplicate chunk');
      throw new BlobTransferError(
        'BLOB_CHUNK_CONFLICT',
        'Duplicate blob chunk conflicts with the acknowledged chunk',
      );
    }
    if (chunk.sequence !== transfer.nextSequence)
      throw new BlobTransferError(
        'BLOB_SEQUENCE_INVALID',
        'Blob chunks must be contiguous',
      );
    if (chunk.offset !== transfer.receivedBytes)
      throw new BlobTransferError(
        'BLOB_OFFSET_INVALID',
        'Blob chunk offset does not match received bytes',
      );
    const nextBytes = Number(transfer.receivedBytes) + payload.length;
    if (
      nextBytes > Number(transfer.start.totalSize) ||
      nextBytes > MAX_BLOB_TRANSFER_BYTES
    )
      throw new BlobTransferError(
        'BLOB_TRANSFER_LIMIT',
        'Blob transfer exceeds its declared size',
      );
    transfer.chunks.push(payload);
    transfer.chunkHashes.set(chunk.sequence, chunk.chunkHash);
    transfer.nextSequence += 1n;
    transfer.receivedBytes = BigInt(nextBytes);
    return this.ack(transfer, false, '');
  }

  download(request: BlobTransferChunkRequest): BlobTransferChunk {
    const transfer = this.requireTransfer(request.transferId, 'download');
    const blob = transfer.blob;
    if (!blob)
      throw new BlobTransferError(
        'BLOB_NOT_FOUND',
        'Blob download has no source',
      );
    if (request.sequence < 0n)
      throw new BlobTransferError(
        'BLOB_SEQUENCE_INVALID',
        'Blob sequence is invalid',
      );
    const chunkSize = Math.min(
      Number(transfer.start.chunkSize),
      request.maxBytes > 0
        ? request.maxBytes
        : Number(transfer.start.chunkSize),
    );
    const offset = Number(request.sequence) * Number(transfer.start.chunkSize);
    if (offset >= blob.bytes.length)
      throw new BlobTransferError(
        'BLOB_SEQUENCE_COMPLETE',
        'Blob download is complete',
      );
    const payload = blob.bytes.slice(offset, offset + chunkSize);
    transfer.sentSequence = request.sequence + 1n;
    return create(BlobTransferChunkSchema, {
      transferId: request.transferId,
      sequence: request.sequence,
      offset: BigInt(offset),
      payload,
      chunkHash: BlobTransferStore.contentHash(payload),
    });
  }

  complete(request: BlobTransferComplete) {
    const transfer = this.transfers.get(request.transferId);
    if (!transfer)
      throw new BlobTransferError(
        'BLOB_TRANSFER_NOT_FOUND',
        'Blob transfer is not available',
      );
    if (transfer.direction === 'download') {
      const blob = transfer.blob;
      if (
        !blob ||
        blob.hash !== request.finalHash ||
        blob.bytes.length !== Number(request.finalSize)
      )
        throw new BlobTransferError(
          'BLOB_INTEGRITY_FAILED',
          'Blob download completion does not match the source',
        );
      this.transfers.delete(request.transferId);
      return create(
        BlobTransferResultSchema,
        BlobTransferStore.resultFor(transfer, blob, request.transferId),
      );
    }
    const bytes = BlobTransferStore.concat(transfer.chunks);
    const hash = BlobTransferStore.contentHash(bytes);
    if (
      bytes.length !== Number(request.finalSize) ||
      hash !== request.finalHash ||
      hash !== transfer.start.hash
    )
      throw new BlobTransferError(
        'BLOB_INTEGRITY_FAILED',
        'Blob completion hash or size does not match the upload',
      );
    const blob: StoredBlob = {
      bytes,
      hash,
      contentType: transfer.start.contentType || 'application/octet-stream',
      schemaVersion: transfer.start.schemaVersion || BLOB_SCHEMA_VERSION,
      location: transfer.start.location || `bridge://blob/${hash}`,
    };
    this.blobs.set(hash, blob);
    this.transfers.delete(request.transferId);
    return create(
      BlobTransferResultSchema,
      BlobTransferStore.resultFor(transfer, blob, request.transferId),
    );
  }

  abort(request: BlobTransferAbort): void {
    this.transfers.delete(request.transferId);
  }

  async *transfer(
    commands: AsyncIterable<BlobTransferCommand>,
    signal: AbortSignal,
  ): AsyncIterable<BlobTransferEvent> {
    const iterator = commands[Symbol.asyncIterator]();
    let transfer: Transfer | undefined;
    try {
      const first = await iterator.next();
      if (first.done || first.value.command.case !== 'start') {
        yield BlobTransferStore.errorEvent(
          'BLOB_TRANSFER_NOT_STARTED',
          'A blob transfer start command is required',
        );
        return;
      }
      try {
        const session = this.begin(first.value.command.value);
        transfer = this.transfers.get(session.transferId);
        yield create(BlobTransferEventSchema, {
          event: { case: 'session', value: session },
        });
      } catch (error) {
        yield BlobTransferStore.errorEvent(
          BlobTransferStore.errorCode(error),
          BlobTransferStore.errorMessage(error),
        );
        return;
      }
      while (!signal.aborted) {
        const next = await iterator.next();
        if (next.done) return;
        const command = next.value.command;
        try {
          if (command.case === 'chunk') {
            const ack = this.upload(command.value);
            yield create(BlobTransferEventSchema, {
              event: { case: 'ack', value: ack },
            });
          } else if (command.case === 'credit') {
            if (!transfer || transfer.direction !== 'download') continue;
            transfer.creditBytes += command.value.creditBytes;
            while (transfer.creditBytes > 0n) {
              const blob = transfer.blob;
              if (!blob) break;
              const offset =
                Number(transfer.sentSequence) *
                Number(transfer.start.chunkSize);
              if (offset >= blob.bytes.length) break;
              const chunk = this.download(
                create(BlobTransferChunkRequestSchema, {
                  transferId: transfer.start.transferId,
                  sequence: transfer.sentSequence,
                  maxBytes: Number(transfer.start.chunkSize),
                }),
              );
              transfer.creditBytes -= BigInt(chunk.payload.length);
              yield create(BlobTransferEventSchema, {
                event: { case: 'chunk', value: chunk },
              });
            }
          } else if (command.case === 'ack') {
            continue;
          } else if (command.case === 'complete') {
            const result = this.complete(command.value);
            yield create(BlobTransferEventSchema, {
              event: { case: 'completed', value: result },
            });
            return;
          } else if (command.case === 'abort') {
            this.abort(command.value);
            return;
          }
        } catch (error) {
          yield BlobTransferStore.errorEvent(
            BlobTransferStore.errorCode(error),
            BlobTransferStore.errorMessage(error),
          );
          return;
        }
      }
    } finally {
      if (signal.aborted && transfer)
        this.abort(
          create(BlobTransferAbortSchema, {
            transferId: transfer.start.transferId,
            reason: 'cancelled',
            retryable: true,
          }),
        );
      const closing = iterator.return?.();
      if (closing) void closing.catch(() => undefined);
    }
  }

  private requireTransfer(
    id: string,
    direction: Transfer['direction'],
  ): Transfer {
    const transfer = this.transfers.get(id);
    if (!transfer || transfer.direction !== direction)
      throw new BlobTransferError(
        'BLOB_TRANSFER_NOT_FOUND',
        `Blob ${direction} transfer is not available`,
      );
    return transfer;
  }

  private session(transfer: Transfer, existing: boolean): BlobTransferSession {
    return create(BlobTransferSessionSchema, {
      transferId: transfer.start.transferId,
      accepted: true,
      hash: transfer.start.hash,
      totalSize: transfer.start.totalSize,
      location: transfer.blob?.location ?? transfer.start.location,
      contentType: transfer.blob?.contentType ?? transfer.start.contentType,
      schemaVersion: transfer.start.schemaVersion || BLOB_SCHEMA_VERSION,
      chunkSize: transfer.start.chunkSize,
      creditBytes: BigInt(MAX_BLOB_TRANSFER_BYTES),
      message: existing ? 'resumed' : '',
      nextSequence:
        transfer.direction === 'upload'
          ? transfer.nextSequence
          : transfer.sentSequence,
      receivedBytes:
        transfer.direction === 'upload'
          ? transfer.receivedBytes
          : BigInt(Number(transfer.sentSequence) * transfer.start.chunkSize),
    });
  }

  private ack(
    transfer: Transfer,
    complete: boolean,
    message: string,
  ): BlobTransferAck {
    return create(BlobTransferAckSchema, {
      transferId: transfer.start.transferId,
      highestContiguousSequence:
        transfer.nextSequence === 0n ? 0n : transfer.nextSequence - 1n,
      receivedBytes: transfer.receivedBytes,
      creditBytes: BigInt(MAX_BLOB_TRANSFER_BYTES),
      complete,
      message,
    });
  }

  private static directionOf(start: BlobTransferStart): Transfer['direction'] {
    return start.direction === 0 ? 'upload' : 'download';
  }

  private static normalizeChunkSize(value: number): number {
    const candidate = value || DEFAULT_BLOB_CHUNK_BYTES;
    if (candidate < MIN_BLOB_CHUNK_BYTES || candidate > MAX_BLOB_CHUNK_BYTES)
      throw new BlobTransferError(
        'BLOB_CHUNK_SIZE_INVALID',
        'Blob chunk size is outside the allowed range',
      );
    return candidate;
  }

  private static toSafeNumber(value: bigint, field: string): number {
    const number = Number(value);
    if (!Number.isSafeInteger(number) || number < 0)
      throw new BlobTransferError(
        'BLOB_VALUE_INVALID',
        `${field} is outside the supported range`,
      );
    return number;
  }

  private static contentHash(bytes: Uint8Array): string {
    return `sha256:${createHash('sha256').update(bytes).digest('hex')}`;
  }

  private static concat(chunks: readonly Uint8Array[]): Uint8Array {
    const total = chunks.reduce((sum, chunk) => sum + chunk.length, 0);
    const bytes = new Uint8Array(total);
    let offset = 0;
    for (const chunk of chunks) {
      bytes.set(chunk, offset);
      offset += chunk.length;
    }
    return bytes;
  }

  private static resultFor(
    transfer: Transfer,
    blob: StoredBlob,
    transferId: string,
  ) {
    return {
      accepted: true,
      hash: blob.hash,
      size: BigInt(blob.bytes.length),
      location: blob.location,
      contentType: blob.contentType,
      schemaVersion: blob.schemaVersion,
      transferId,
      message: transfer.direction === 'upload' ? 'stored' : 'read',
    };
  }

  private static errorEvent(code: string, message: string): BlobTransferEvent {
    const error = create(PortErrorSchema, {
      code,
      message,
      kind: 'terminal',
      retryable: false,
      terminal: true,
      detailsJson: new Uint8Array(),
      correlationId: '',
    });
    return create(BlobTransferEventSchema, {
      event: { case: 'error', value: error },
    });
  }

  private static errorCode(error: unknown): string {
    return error instanceof BlobTransferError
      ? error.code
      : 'BLOB_TRANSFER_FAILED';
  }

  private static errorMessage(error: unknown): string {
    return error instanceof Error ? error.message : String(error);
  }
}
