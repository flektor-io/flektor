import { create } from '@bufbuild/protobuf';
import { createHash } from 'node:crypto';
import { describe, expect, it } from 'bun:test';
import {
  BlobTransferChunkRequestSchema,
  BlobTransferChunkSchema,
  BlobTransferCompleteSchema,
  BlobTransferDirection,
  BlobTransferStartSchema,
} from '../index.js';
import { BlobTransferStore } from '../blob-transfer.js';

describe('TypeScript blob transfer store', () => {
  it('uploads, validates, stores and downloads a blob', () => {
    // Arrange
    const bytes = new Uint8Array(64 * 1024).fill(7);
    const hash = BlobTransferTestData.contentHash(bytes);
    const store = new BlobTransferStore();
    const uploadStart = create(BlobTransferStartSchema, {
      transferId: 'upload-1',
      direction: BlobTransferDirection.UPLOAD,
      hash,
      totalSize: BigInt(bytes.length),
      contentType: 'application/octet-stream',
      schemaVersion: 1,
      chunkSize: 64 * 1024,
    });
    const uploadChunk = create(BlobTransferChunkSchema, {
      transferId: 'upload-1',
      sequence: 0n,
      offset: 0n,
      payload: bytes,
      chunkHash: hash,
    });
    const uploadComplete = create(BlobTransferCompleteSchema, {
      transferId: 'upload-1',
      finalSize: BigInt(bytes.length),
      finalHash: hash,
    });
    const downloadStart = create(BlobTransferStartSchema, {
      transferId: 'download-1',
      direction: BlobTransferDirection.DOWNLOAD,
      hash,
      totalSize: BigInt(bytes.length),
      schemaVersion: 1,
      chunkSize: 64 * 1024,
    });
    const downloadChunkRequest = create(BlobTransferChunkRequestSchema, {
      transferId: 'download-1',
      sequence: 0n,
      maxBytes: 64 * 1024,
    });
    const downloadComplete = create(BlobTransferCompleteSchema, {
      transferId: 'download-1',
      finalSize: BigInt(bytes.length),
      finalHash: hash,
    });

    // Act
    const uploadSession = store.begin(uploadStart);
    const ack = store.upload(uploadChunk);
    const uploaded = store.complete(uploadComplete);
    const downloadSession = store.begin(downloadStart);
    const chunk = store.download(downloadChunkRequest);
    const downloaded = store.complete(downloadComplete);

    // Assert
    expect(uploadSession.accepted).toBe(true);
    expect(ack.receivedBytes).toBe(BigInt(bytes.length));
    expect(uploaded.hash).toBe(hash);
    expect(downloadSession.nextSequence).toBe(0n);
    expect(chunk.chunkHash).toBe(hash);
    expect(downloaded.size).toBe(BigInt(bytes.length));
  });
});

namespace BlobTransferTestData {
  export function contentHash(bytes: Uint8Array): string {
    return `sha256:${createHash('sha256').update(bytes).digest('hex')}`;
  }
}
