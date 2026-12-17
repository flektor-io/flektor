import {
  canonicalBytes,
  sha256Hex,
  type JsonValue,
} from '@flektor-io/types';

export function promiseContentDigest(
  kind: 'resolve' | 'reject',
  outcome: JsonValue,
): string {
  const material = {
    kind,
    ...(outcome as Record<string, JsonValue>),
  } as JsonValue;
  return `sha256:${sha256Hex(canonicalBytes(material))}`;
}
