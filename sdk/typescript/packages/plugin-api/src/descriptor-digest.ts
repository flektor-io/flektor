import { createHash } from 'node:crypto';

function compareUtf8(left: string, right: string): number {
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

function identity(value: unknown): string {
  if (typeof value !== 'object' || value === null || Array.isArray(value))
    return '';
  const item = value as Record<string, unknown>;
  for (const key of ['kind', 'name', 'id'])
    if (typeof item[key] === 'string') return item[key];
  return '';
}

function stringify(value: unknown): string {
  if (Array.isArray(value))
    return `[${value.map((item) => stringify(item)).join(',')}]`;
  if (typeof value === 'object' && value !== null) {
    const entries = Object.entries(value).sort(([left], [right]) =>
      compareUtf8(left, right),
    );
    return `{${entries.map(([key, item]) => `${JSON.stringify(key)}:${stringify(item)}`).join(',')}}`;
  }
  return JSON.stringify(value);
}

function canonicalJson(descriptors: readonly unknown[]): string {
  const ordered = [...descriptors].sort((left, right) => {
    const identityOrder = compareUtf8(identity(left), identity(right));
    return identityOrder || compareUtf8(stringify(left), stringify(right));
  });
  return stringify(ordered);
}

function calculate(descriptors: readonly unknown[]): string {
  return `sha256:${createHash('sha256').update(canonicalJson(descriptors)).digest('hex')}`;
}

export const DescriptorDigest = { canonicalJson, calculate };
