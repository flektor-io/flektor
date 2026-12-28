import type { PortCallContext } from '@flektor-io/contracts';
import { FlektorPortError, normalizePortError } from '@flektor-io/contracts';
import type {
  PortBridge,
  PortReply,
  PortRequest,
  PortStreamEvent,
} from './bridge.js';
import { invokeWithDeadline } from './invocation.js';

type Callable = (...args: unknown[]) => unknown;

export class PortDispatcher implements PortBridge {
  private closed = false;
  private readonly pending = new Set<PendingCall>();

  constructor(
    private readonly providers: ReadonlyMap<string, unknown>,
    private readonly requestAdapters: ReadonlySet<string> = new Set(),
  ) {}

  get ports(): readonly string[] {
    return [...this.providers.keys()].sort();
  }

  async invoke(request: PortRequest): Promise<PortReply> {
    if (this.closed)
      return this.failure(
        'BRIDGE_CLOSED',
        'Port bridge is closed',
        request.context,
      );
    if (request.version !== '1')
      return this.failure(
        'BRIDGE_VERSION_UNSUPPORTED',
        `Unsupported port bridge version: ${request.version}`,
        request.context,
      );
    const pending = this.track(request.context);
    try {
      const value = await this.call({ ...request, context: pending.context });
      return { ok: true, payload: value };
    } catch (error) {
      if (BEST_EFFORT_PORTS.has(request.port))
        return { ok: true, payload: undefined };
      return {
        ok: false,
        error: normalizePortError(error, request.context.correlationId),
      };
    } finally {
      pending.finish();
    }
  }

  openStream(request: PortRequest): AsyncIterable<PortStreamEvent> {
    if (this.closed)
      return errorStream(
        new FlektorPortError({
          code: 'BRIDGE_CLOSED',
          message: 'Port bridge is closed',
          kind: 'unavailable',
          retryable: true,
        }),
      );
    if (request.version !== '1')
      return errorStream(
        new FlektorPortError({
          code: 'BRIDGE_VERSION_UNSUPPORTED',
          message: `Unsupported port bridge version: ${request.version}`,
          kind: 'terminal',
          terminal: true,
        }),
      );
    return this.stream(request);
  }

  async close(timeoutMs = 5000): Promise<void> {
    this.closed = true;
    for (const pending of this.pending) {
      pending.controller.abort();
      void Promise.resolve(pending.iterator?.return?.()).catch(() => undefined);
    }
    const pendingWork = [...this.pending].map((pending) => pending.done);
    if (pendingWork.length === 0) return;
    let timer: ReturnType<typeof setTimeout> | undefined;
    await Promise.race([
      Promise.allSettled(pendingWork).then(() => undefined),
      new Promise<void>((resolve) => {
        timer = setTimeout(resolve, timeoutMs);
      }),
    ]);
    if (timer) clearTimeout(timer);
  }

  private async call(
    request: Omit<PortRequest, 'context'> & {
      readonly context: PortCallContext;
    },
    stream = false,
  ): Promise<unknown> {
    const provider = this.providers.get(request.port);
    if (!provider)
      throw new FlektorPortError({
        code: 'PORT_NOT_CONFIGURED',
        message: `Port is not configured: ${request.port}`,
        kind: 'unavailable',
        retryable: true,
      });
    const requestAdapter = this.requestAdapters.has(request.port);
    const method = (provider as Record<string, unknown>)[
      requestAdapter ? (stream ? 'openStream' : 'invoke') : request.operation
    ];
    if (typeof method !== 'function')
      throw new FlektorPortError({
        code: 'PORT_OPERATION_NOT_FOUND',
        message: `Port operation is not implemented: ${request.port}.${request.operation}`,
        kind: 'terminal',
        terminal: true,
      });
    return invokeWithDeadline(
      () =>
        requestAdapter
          ? (method as Callable).call(provider, {
              ...request,
              signal: request.context.signal,
            })
          : (method as Callable).call(
              provider,
              request.context,
              ...request.args,
            ),
      request.context,
    );
  }

  private async *stream(request: PortRequest): AsyncIterable<PortStreamEvent> {
    let sequence = 0;
    const pending = this.track(request.context);
    let iterator: AsyncIterator<unknown> | undefined;
    try {
      yield { type: 'opened', streamId: `stream:${request.callId}` };
      const value = await this.call(
        { ...request, context: pending.context },
        true,
      );
      if (!isAsyncIterable(value))
        throw new FlektorPortError({
          code: 'PORT_STREAM_NOT_SUPPORTED',
          message: `Port operation did not return an AsyncIterable: ${request.port}.${request.operation}`,
          kind: 'terminal',
          terminal: true,
        });
      iterator = value[Symbol.asyncIterator]();
      pending.iterator = iterator;
      for await (const payload of {
        [Symbol.asyncIterator]: () => iterator as AsyncIterator<unknown>,
      }) {
        if (pending.context.signal.aborted) return;
        yield { type: 'item', sequence, payload };
        sequence += 1;
      }
      yield { type: 'completed', sequence };
    } catch (error) {
      yield {
        type: 'error',
        error: normalizePortError(error, request.context.correlationId),
      };
    } finally {
      pending.finish();
    }
  }

  private track(context: PortRequest['context']): PendingCall {
    const controller = new AbortController();
    const pending = new PendingCall(controller, {
      ...context,
      signal: controller.signal,
    });
    const abort = () => controller.abort();
    if (context.signal?.aborted) controller.abort();
    else context.signal?.addEventListener('abort', abort, { once: true });
    pending.onFinish = () => {
      context.signal?.removeEventListener('abort', abort);
      this.pending.delete(pending);
    };
    this.pending.add(pending);
    return pending;
  }

  private failure(
    code: string,
    message: string,
    context: PortRequest['context'],
  ): PortReply {
    return {
      ok: false,
      error: new FlektorPortError({
        code,
        message,
        kind: 'unavailable',
        retryable: true,
        correlationId: context.correlationId,
      }),
    };
  }
}

class PendingCall {
  readonly done: Promise<void>;
  iterator: AsyncIterator<unknown> | undefined;
  onFinish: () => void = () => {};
  private resolveDone!: () => void;

  constructor(
    readonly controller: AbortController,
    readonly context: PortCallContext,
  ) {
    this.done = new Promise((resolve) => {
      this.resolveDone = resolve;
    });
  }

  finish(): void {
    this.onFinish();
    this.resolveDone();
  }
}

const BEST_EFFORT_PORTS = new Set([
  'logSink',
  'metricsSink',
  'runtimeEventSink',
]);

function isAsyncIterable(value: unknown): value is AsyncIterable<unknown> {
  return (
    typeof value === 'object' && value !== null && Symbol.asyncIterator in value
  );
}

function errorStream(error: FlektorPortError): AsyncIterable<PortStreamEvent> {
  return (async function* () {
    yield { type: 'error' as const, error };
  })();
}
