import { createHash } from 'node:crypto';

export class DescriptorDigest {
  static canonicalJson(descriptors: readonly unknown[]): string {
    const ordered = [...descriptors].sort((left, right) => {
      const identity = this.compareUtf8(
        this.identity(left),
        this.identity(right),
      );
      return (
        identity ||
        this.compareUtf8(this.stringify(left), this.stringify(right))
      );
    });
    return this.stringify(ordered);
  }

  static calculate(descriptors: readonly unknown[]): string {
    return `sha256:${createHash('sha256').update(this.canonicalJson(descriptors)).digest('hex')}`;
  }

  private static identity(value: unknown): string {
    if (typeof value !== 'object' || value === null || Array.isArray(value))
      return '';
    const item = value as Record<string, unknown>;
    for (const key of ['kind', 'name', 'id'])
      if (typeof item[key] === 'string') return item[key];
    return '';
  }

  private static stringify(value: unknown): string {
    if (Array.isArray(value))
      return `[${value.map((item) => this.stringify(item)).join(',')}]`;
    if (typeof value === 'object' && value !== null) {
      const entries = Object.entries(value).sort(([left], [right]) =>
        this.compareUtf8(left, right),
      );
      return `{${entries.map(([key, item]) => `${JSON.stringify(key)}:${this.stringify(item)}`).join(',')}}`;
    }
    return JSON.stringify(value);
  }

  private static compareUtf8(left: string, right: string): number {
    const encoder = new TextEncoder();
    const leftBytes = encoder.encode(left);
    const rightBytes = encoder.encode(right);
    for (const [index, leftByte] of leftBytes.entries()) {
      const rightByte = rightBytes[index];
      if (rightByte === undefined) return 1;
      const difference = leftByte - rightByte;
      if (difference !== 0) return difference;
    }
    return leftBytes.length - rightBytes.length;
  }
}
