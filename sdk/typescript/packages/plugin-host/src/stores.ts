import type {
  ArtifactContext,
  ArtifactStore,
  SecretProvider,
} from '@flektor-io/plugins';
import type { JsonValue } from '@flektor-io/types';

function keyOf(reference: JsonValue): string {
  return typeof reference === 'string' ? reference : JSON.stringify(reference);
}

export class InMemorySecretProvider implements SecretProvider {
  private readonly values = new Map<string, Uint8Array>();

  constructor(entries: Iterable<readonly [string, string | Uint8Array]> = []) {
    for (const [key, value] of entries)
      this.values.set(
        key,
        typeof value === 'string'
          ? new TextEncoder().encode(value)
          : new Uint8Array(value),
      );
  }

  set(handle: string, value: string | Uint8Array): this {
    this.values.set(
      handle,
      typeof value === 'string'
        ? new TextEncoder().encode(value)
        : new Uint8Array(value),
    );
    return this;
  }

  resolve(handle: string): Uint8Array {
    const value = this.values.get(handle);
    if (!value) throw new Error(`Secret handle not found: ${handle}`);
    return new Uint8Array(value);
  }

  delete(handle: string): boolean {
    return this.values.delete(handle);
  }

  has(handle: string): boolean {
    return this.values.has(handle);
  }
}

export class InMemoryArtifactStore implements ArtifactStore {
  private readonly values = new Map<string, Uint8Array>();

  constructor(entries: Iterable<readonly [JsonValue, Uint8Array]> = []) {
    for (const [reference, value] of entries)
      this.values.set(keyOf(reference), new Uint8Array(value));
  }

  set(reference: JsonValue, value: Uint8Array): this {
    this.values.set(keyOf(reference), new Uint8Array(value));
    return this;
  }

  has(reference: JsonValue): boolean {
    return this.values.has(keyOf(reference));
  }

  delete(reference: JsonValue): boolean {
    return this.values.delete(keyOf(reference));
  }

  async *read(
    reference: JsonValue,
    _context: ArtifactContext,
  ): AsyncIterable<Uint8Array> {
    const value = this.values.get(keyOf(reference));
    if (!value) throw new Error('Artifact reference not found');
    yield new Uint8Array(value);
  }

  async write(
    reference: JsonValue,
    chunks: AsyncIterable<Uint8Array>,
    _context: ArtifactContext,
  ): Promise<JsonValue> {
    const parts: Uint8Array[] = [];
    let size = 0;
    for await (const chunk of chunks) {
      const value = new Uint8Array(chunk);
      parts.push(value);
      size += value.byteLength;
    }
    const result = new Uint8Array(size);
    let offset = 0;
    for (const part of parts) {
      result.set(part, offset);
      offset += part.byteLength;
    }
    this.values.set(keyOf(reference), result);
    return { reference, size };
  }
}
