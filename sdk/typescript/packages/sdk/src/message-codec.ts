import { FlektorError } from '@flektor-io/core';
import type { JsonValue } from '@flektor-io/types';

import type { PromiseStatus } from './promise-messages.js';
import type { QueryConsistency, UpdateState } from './messages.js';

export namespace MessageCodec {
  export function encode(value: JsonValue): Uint8Array {
    return new TextEncoder().encode(JSON.stringify(value));
  }

  export function decode<T extends JsonValue>(value: string): T {
    try {
      return JSON.parse(
        new TextDecoder().decode(
          Uint8Array.from(atob(value), (byte) => byte.charCodeAt(0)),
        ),
      ) as T;
    } catch (cause) {
      throw new FlektorError(
        'ENGINE_INVALID_RESPONSE',
        'Engine returned an invalid message payload',
        undefined,
        { cause },
      );
    }
  }

  export function encodeBase64(value: JsonValue): string {
    const bytes = encode(value);
    let binary = '';
    for (let offset = 0; offset < bytes.length; offset += 0x8000) {
      const chunk = bytes.subarray(
        offset,
        Math.min(offset + 0x8000, bytes.length),
      );
      binary += String.fromCharCode(...chunk);
    }
    return btoa(binary);
  }

  export function updateState(value: number | string): UpdateState {
    const normalized =
      typeof value === 'number'
        ? ['unspecified', 'accepted', 'completed', 'failed', 'rejected'][value]
        : value.toLowerCase().replace(/^update_state_/, '');
    if (
      normalized === 'unspecified' ||
      normalized === 'accepted' ||
      normalized === 'completed' ||
      normalized === 'failed' ||
      normalized === 'rejected'
    )
      return normalized;
    throw new FlektorError(
      'ENGINE_INVALID_RESPONSE',
      'Engine returned an unknown update state',
    );
  }

  export function queryConsistency(value: number | string): QueryConsistency {
    const normalized =
      typeof value === 'number'
        ? ['unspecified', 'snapshot_committed'][value]
        : value.toLowerCase().replace(/^query_consistency_/, '');
    if (normalized === 'unspecified' || normalized === 'snapshot_committed')
      return normalized;
    throw new FlektorError(
      'ENGINE_INVALID_RESPONSE',
      'Engine returned an unknown query consistency',
    );
  }

  export function promiseStatus(value: number | string): PromiseStatus {
    const normalized =
      typeof value === 'number'
        ? [
            'unspecified',
            'pending',
            'resolved',
            'rejected',
            'expired',
            'cancelled',
          ][value]
        : value.toLowerCase().replace(/^promise_status_/, '');
    if (
      normalized === 'unspecified' ||
      normalized === 'pending' ||
      normalized === 'resolved' ||
      normalized === 'rejected' ||
      normalized === 'expired' ||
      normalized === 'cancelled'
    )
      return normalized;
    throw new FlektorError(
      'ENGINE_INVALID_RESPONSE',
      'Engine returned an unknown promise state',
    );
  }
}
