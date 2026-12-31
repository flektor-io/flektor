import type {
  ArtifactCommandRequest,
  FlektorControlClient,
  Scope,
} from '@flektor-io/client';
import { FlektorError } from '@flektor-io/core';
import { createHash } from 'node:crypto';

/** The bytes of one request or response. */
const CHUNK_BYTES = 1024 * 1024;

export type ArtifactScope = {
  readonly tenant: string;
  readonly namespace: string;
};

export type ArtifactProducer = {
  readonly workflowId: string;
  readonly version: string;
  readonly executionId: string;
  readonly nodeId: string;
  readonly attempt: number;
};

export type ArtifactRetention = {
  readonly class: string;
  readonly expiresAt?: string;
};

export type ArtifactWriteMetadata = {
  readonly contentType: string;
  readonly format: 'parquet' | 'arrow_ipc' | 'snapshot_json';
  readonly schemaFingerprint: string;
  readonly producer: ArtifactProducer;
  readonly retention: ArtifactRetention;
  readonly idempotencyKey: string;
  readonly maxBytes: number;
  readonly maxParts: number;
};

export type ArtifactWriteHandle = {
  readonly handleId: string;
  readonly scope: ArtifactScope;
};

export type ArtifactPart = {
  readonly digest: string;
  readonly byteSize: number;
  readonly ordinal: number;
};

export type ArtifactPartition = {
  readonly digest: string;
  readonly byteSize: number;
  readonly format: string;
  readonly statistics?: Readonly<Record<string, string>>;
};

export type ArtifactManifest = {
  readonly schemaVersion: number;
  readonly contentType: string;
  readonly format: string;
  readonly schemaFingerprint: string;
  readonly partitions: readonly ArtifactPartition[];
};

export type ArtifactRef = {
  readonly schemaVersion: number;
  readonly artifactId: string;
  readonly scope: ArtifactScope;
  readonly digest: string;
  readonly byteSize: number;
  readonly contentType: string;
  readonly format: string;
  readonly schemaFingerprint: string;
  readonly partitions: {
    readonly count: number;
    readonly manifestDigest: string;
  };
  readonly producer: ArtifactProducer;
  readonly retention: ArtifactRetention;
};

export type ArtifactOwner = {
  readonly kind: string;
  readonly id: string;
};

/**
 * Writes, reads, and retains artifacts of the application scope.
 *
 * The Host needs an artifact store, for example the `objectStorage` option.
 */
export class ArtifactOperations {
  constructor(
    private readonly client: FlektorControlClient,
    private readonly scope: Scope,
    private readonly timeoutMs: number | undefined,
  ) {}

  /**
   * Writes `bytes` as one artifact, in partitions of 1 MiB. The write is cancelled when a partition
   * fails.
   */
  async write(
    metadata: ArtifactWriteMetadata,
    bytes: Uint8Array,
  ): Promise<ArtifactRef> {
    const handle = await this.beginWrite(metadata);
    const partitions: ArtifactPartition[] = [];
    try {
      for (let offset = 0; offset < bytes.length; offset += CHUNK_BYTES) {
        const chunk = bytes.subarray(offset, offset + CHUNK_BYTES);
        await this.writePart(handle, chunk);
        partitions.push({
          digest: `sha256:${createHash('sha256').update(chunk).digest('hex')}`,
          byteSize: chunk.length,
          format: metadata.format,
        });
      }
    } catch (error) {
      // INVARIANT: the first error is reported; the store also removes abandoned writes.
      await this.cancelWrite(handle).catch(() => undefined);
      throw error;
    }
    return this.finishWrite(handle, {
      schemaVersion: 1,
      contentType: metadata.contentType,
      format: metadata.format,
      schemaFingerprint: metadata.schemaFingerprint,
      partitions,
    });
  }

  beginWrite(metadata: ArtifactWriteMetadata): Promise<ArtifactWriteHandle> {
    return this.output('beginWrite', {
      metadata: { ...metadata, scope: this.artifactScope() },
    });
  }

  writePart(
    handle: ArtifactWriteHandle,
    bytes: Uint8Array,
  ): Promise<ArtifactPart> {
    return this.output('writePart', { handle }, bytes);
  }

  finishWrite(
    handle: ArtifactWriteHandle,
    manifest: ArtifactManifest,
  ): Promise<ArtifactRef> {
    return this.output('finishWrite', { handle, manifest });
  }

  async cancelWrite(handle: ArtifactWriteHandle): Promise<void> {
    await this.invoke('cancelWrite', { handle });
  }

  describe(reference: ArtifactRef): Promise<ArtifactRef> {
    return this.output('describe', { reference });
  }

  /** Reads `byteCount` bytes from `offset`, at most 8 MiB in one call. */
  async readRange(
    reference: ArtifactRef,
    offset: number,
    byteCount: number,
  ): Promise<Uint8Array> {
    const response = await this.invoke('read', {
      reference,
      offset,
      byteCount,
    });
    return Buffer.from(response.data ?? '', 'base64');
  }

  /** Reads the whole artifact into memory. */
  async read(reference: ArtifactRef): Promise<Uint8Array> {
    const bytes = new Uint8Array(reference.byteSize);
    for (let offset = 0; offset < reference.byteSize; offset += CHUNK_BYTES) {
      const count = Math.min(CHUNK_BYTES, reference.byteSize - offset);
      bytes.set(await this.readRange(reference, offset, count), offset);
    }
    return bytes;
  }

  async pin(reference: ArtifactRef, owner: ArtifactOwner): Promise<void> {
    await this.invoke('pin', { reference, owner });
  }

  async release(reference: ArtifactRef, owner: ArtifactOwner): Promise<void> {
    await this.invoke('release', { reference, owner });
  }

  private artifactScope(): ArtifactScope {
    return {
      tenant: this.scope.organization,
      namespace: this.scope.project,
    };
  }

  private async output<T>(
    operation: ArtifactCommandRequest['operation'],
    input: unknown,
    data?: Uint8Array,
  ): Promise<T> {
    const response = await this.invoke(operation, input, data);
    if (response.outputJson === undefined)
      throw new FlektorError(
        'INTERNAL',
        'the Host returned no artifact result',
      );
    return JSON.parse(response.outputJson) as T;
  }

  private invoke(
    operation: ArtifactCommandRequest['operation'],
    input: unknown,
    data: Uint8Array = new Uint8Array(),
  ) {
    return this.client.invokeArtifact(
      {
        scope: this.scope,
        operation,
        inputJson: JSON.stringify(input),
        data,
      },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }
}
