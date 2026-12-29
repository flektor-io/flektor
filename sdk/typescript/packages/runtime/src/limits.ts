import {
  DEFAULT_PORT_BRIDGE_LIMITS,
  FlektorPortError,
  type PortBridgeLimits,
} from '@flektor-io/contracts';
import type { PortReply, PortRequest, PortStreamEvent } from './bridge.js';

export type { PortBridgeLimits } from '@flektor-io/contracts';

export function validateRequest(
  request: PortRequest,
  limits: PortBridgeLimits,
): PortReply | undefined {
  if (request.version !== '1')
    return {
      ok: false,
      error: new FlektorPortError({
        code: 'BRIDGE_VERSION_UNSUPPORTED',
        message: `Unsupported port bridge version: ${request.version}`,
        kind: 'terminal',
        terminal: true,
        correlationId: request.context.correlationId,
      }),
    };
  const max =
    limits.maxArgumentsBytes ?? DEFAULT_PORT_BRIDGE_LIMITS.maxArgumentsBytes;
  const bytes = new TextEncoder().encode(
    JSON.stringify(request.args),
  ).byteLength;
  if (bytes <= max) return undefined;
  return {
    ok: false,
    error: new FlektorPortError({
      code: 'PORT_PAYLOAD_TOO_LARGE',
      message: `Port arguments exceed the ${max}-byte limit`,
      kind: 'terminal',
      terminal: true,
      correlationId: request.context.correlationId,
    }),
  };
}

export function validateReply(
  reply: PortReply,
  limits: PortBridgeLimits,
  correlationId?: string,
): PortReply {
  if (!reply.ok) return reply;
  const max = limits.maxReplyBytes ?? DEFAULT_PORT_BRIDGE_LIMITS.maxReplyBytes;
  const encoded = encodePayload(reply.payload);
  if (encoded.error) return { ok: false, error: encoded.error };
  if (encoded.bytes <= max) return reply;
  return {
    ok: false,
    error: new FlektorPortError({
      code: 'PORT_PAYLOAD_TOO_LARGE',
      message: `Port reply exceeds the ${max}-byte limit`,
      kind: 'terminal',
      terminal: true,
      correlationId,
    }),
  };
}

export function validateStreamEvent(
  event: PortStreamEvent,
  max: number,
  correlationId?: string,
): PortStreamEvent {
  if (event.type !== 'item') return event;
  const encoded = encodePayload(event.payload);
  if (!encoded.error && encoded.bytes <= max) return event;
  return {
    type: 'error',
    error:
      encoded.error ??
      new FlektorPortError({
        code: 'PORT_PAYLOAD_TOO_LARGE',
        message: `Port stream item exceeds the ${max}-byte limit`,
        kind: 'terminal',
        terminal: true,
        correlationId,
      }),
  };
}

export function boundedStream(
  source: AsyncIterable<PortStreamEvent>,
  max: number,
  correlationId?: string,
): AsyncIterable<PortStreamEvent> {
  return (async function* () {
    for await (const event of source) {
      const bounded = validateStreamEvent(event, max, correlationId);
      yield bounded;
      if (bounded.type === 'error') return;
    }
  })();
}

function encodePayload(
  payload: unknown,
):
  | { readonly bytes: number; readonly error?: never }
  | { readonly bytes: 0; readonly error: FlektorPortError } {
  try {
    const encoded = JSON.stringify(payload);
    return {
      bytes: new TextEncoder().encode(encoded ?? 'null').byteLength,
    };
  } catch (error) {
    return {
      bytes: 0,
      error: new FlektorPortError({
        code: 'PORT_PAYLOAD_INVALID',
        message: 'Port payload is not JSON serializable',
        kind: 'terminal',
        terminal: true,
        cause: error,
      }),
    };
  }
}
