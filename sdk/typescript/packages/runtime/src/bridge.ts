import type {
  JsonValue,
  PortCallContext,
  PortBridgeTransport,
  PortBridgeLimits,
  PortWireError,
  PortWireReply,
  PortWireRequest,
} from '@flektor-io/contracts';
import {
  DEFAULT_PORT_BRIDGE_LIMITS,
  FlektorPortError,
  normalizePortError,
} from '@flektor-io/contracts';
import type { PortDispatcher } from './dispatcher.js';
import {
  boundedStream,
  validateReply,
  validateRequest,
  validateStreamEvent,
} from './limits.js';

export type { PortBridgeLimits } from '@flektor-io/contracts';
export { DEFAULT_PORT_BRIDGE_LIMITS } from '@flektor-io/contracts';

export type PortRequest = {
  readonly version: '1';
  readonly callId: string;
  readonly port: string;
  readonly operation: string;
  readonly args: readonly JsonValue[];
  readonly context: Omit<PortCallContext, 'signal'> & {
    readonly signal?: AbortSignal;
  };
  readonly metadata?: Readonly<Record<string, string>>;
};

export type PortReply =
  | { readonly ok: true; readonly payload: unknown }
  | { readonly ok: false; readonly error: FlektorPortError };

export type PortStreamEvent =
  | { readonly type: 'opened'; readonly streamId: string }
  | {
      readonly type: 'item';
      readonly sequence: number;
      readonly payload: unknown;
    }
  | { readonly type: 'completed'; readonly sequence: number }
  | { readonly type: 'error'; readonly error: FlektorPortError };

export type {
  PortBridgeTransport,
  PortWireContext,
  PortWireError,
  PortWireReply,
  PortWireRequest,
  PortWireStreamEvent,
} from '@flektor-io/contracts';

export interface PortBridge {
  readonly ports?: readonly string[];
  invoke(request: PortRequest): Promise<PortReply>;
  openStream(request: PortRequest): AsyncIterable<PortStreamEvent>;
  close(): Promise<void>;
}

export class LocalPortBridge implements PortBridge {
  private closed = false;

  constructor(
    private readonly dispatcher: PortDispatcher,
    private readonly limits: PortBridgeLimits = DEFAULT_PORT_BRIDGE_LIMITS,
  ) {}

  get ports(): readonly string[] {
    return this.dispatcher.ports;
  }

  invoke(request: PortRequest): Promise<PortReply> {
    if (this.closed)
      return Promise.resolve({
        ok: false,
        error: new FlektorPortError({
          code: 'BRIDGE_CLOSED',
          message: 'Port bridge is closed',
          kind: 'unavailable',
          retryable: true,
        }),
      });
    const invalid = validateRequest(request, this.limits);
    if (invalid) return Promise.resolve(invalid);
    return this.dispatcher
      .invoke(request)
      .then((reply) =>
        validateReply(reply, this.limits, request.context.correlationId),
      );
  }

  openStream(request: PortRequest): AsyncIterable<PortStreamEvent> {
    if (this.closed)
      return (async function* () {
        yield {
          type: 'error' as const,
          error: new FlektorPortError({
            code: 'BRIDGE_CLOSED',
            message: 'Port bridge is closed',
            kind: 'unavailable',
            retryable: true,
          }),
        };
      })();
    return boundedStream(
      this.dispatcher.openStream(request),
      this.limits.maxReplyBytes ?? DEFAULT_PORT_BRIDGE_LIMITS.maxReplyBytes,
      request.context.correlationId,
    );
  }

  async close(): Promise<void> {
    this.closed = true;
    await this.dispatcher.close();
  }
}

export class RemotePortBridge implements PortBridge {
  constructor(
    private readonly transport: PortBridgeTransport,
    private readonly limits: PortBridgeLimits = DEFAULT_PORT_BRIDGE_LIMITS,
  ) {}

  async invoke(request: PortRequest): Promise<PortReply> {
    const invalid = validateRequest(request, this.limits);
    if (invalid) return invalid;
    try {
      const reply = await this.transport.invoke(toWireRequest(request));
      return validateReply(
        fromWireReply(reply, request.context.correlationId),
        this.limits,
        request.context.correlationId,
      );
    } catch (error) {
      return {
        ok: false,
        error: normalizePortError(error, request.context.correlationId),
      };
    }
  }

  openStream(request: PortRequest): AsyncIterable<PortStreamEvent> {
    return this.mapStream(request);
  }

  close(): Promise<void> {
    return this.transport.close();
  }

  private async *mapStream(
    request: PortRequest,
  ): AsyncIterable<PortStreamEvent> {
    try {
      for await (const event of this.transport.openStream(
        toWireRequest(request),
      )) {
        if (
          event.type === 'opened' ||
          event.type === 'item' ||
          event.type === 'completed'
        ) {
          yield validateStreamEvent(
            event,
            this.limits.maxReplyBytes ??
              DEFAULT_PORT_BRIDGE_LIMITS.maxReplyBytes,
            request.context.correlationId,
          );
          continue;
        }
        yield {
          type: 'error',
          error: normalizeWireError(event.error, request.context.correlationId),
        };
      }
    } catch (error) {
      yield {
        type: 'error',
        error: normalizePortError(error, request.context.correlationId),
      };
    }
  }
}

export function replyFromUnknown(
  value: unknown,
  context: PortCallContext,
): PortReply {
  try {
    return { ok: true, payload: value };
  } catch (error) {
    return {
      ok: false,
      error: normalizePortError(error, context.correlationId),
    };
  }
}

function toWireRequest(request: PortRequest): PortWireRequest {
  const { signal, ...context } = request.context;
  return { ...request, context, ...(signal === undefined ? {} : { signal }) };
}

function fromWireReply(
  reply: PortWireReply,
  correlationId?: string,
): PortReply {
  if (reply.ok) return reply;
  return {
    ok: false,
    error: normalizeWireError(reply.error, correlationId),
  };
}

function normalizeWireError(
  error: PortWireError,
  correlationId?: string,
): FlektorPortError {
  return new FlektorPortError({
    code: error.code,
    message: error.message,
    kind: error.kind,
    retryable: error.retryable,
    terminal: error.terminal,
    details: error.details,
    correlationId: error.correlationId ?? correlationId,
  });
}
