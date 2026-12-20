import type {
  CodeExecutionRef,
  CodeFuture,
  CodeRuntimeAdapter,
  CodeWorkflowDefinition,
  ServiceInvocationTarget,
  ValueOrFailure,
} from '@flektor-io/code';
import {
  CodeContext,
  CodeFuture as Future,
  CodePortError,
} from '@flektor-io/code';
import {
  canonicalize,
  digestJson,
  isJsonValue,
  type JsonValue,
} from '@flektor-io/types';
import { fieldTag, notifyFieldTag, primitiveId } from './abi-catalog.js';
import { type EnvelopeField, encodeEnvelope } from './envelope.js';
import { WasmVmError } from './errors.js';
import type { WasmCodePortActivationContext } from './code-ports.js';
import type { WasmVmSession } from './vm.js';

export type WasmCodeRuntimeAdapterOptions = {
  readonly awaitFuture: <T extends import('@flektor-io/types').JsonValue>(
    future: CodeFuture,
  ) => Promise<T>;
  readonly onFrame?: (frame: Uint8Array) => void | Promise<void>;
  readonly now?: () => string;
  readonly invocationId?: () => string | undefined;
  readonly version?: CodeRuntimeAdapter['version'];
  readonly boundary?: <T extends JsonValue>(
    name: string,
    input: JsonValue,
    handler: (input: JsonValue) => T | Promise<T>,
    run: (name: string) => CodeFuture | Promise<CodeFuture>,
  ) => T | Promise<T>;
  readonly portInvoke?: (
    port: string,
    operation: string,
    args: readonly JsonValue[],
  ) => Promise<JsonValue>;
  readonly portStream?: (
    port: string,
    operation: string,
    args: readonly JsonValue[],
  ) => AsyncIterable<JsonValue>;
};

export function wasmCodeContext(
  session: WasmVmSession,
  options: WasmCodeRuntimeAdapterOptions,
): CodeContext {
  return new CodeContext({ adapter: wasmCodeRuntimeAdapter(session, options) });
}

export function wasmCodeRuntimeAdapter(
  session: WasmVmSession,
  options: WasmCodeRuntimeAdapterOptions,
): CodeRuntimeAdapter {
  const invoke = <T extends JsonValue = JsonValue>(
    primitive: number,
    fields: readonly EnvelopeField[],
  ): CodeFuture<T> => {
    const handle = session.invokeBytes(
      primitive,
      encodeEnvelope(primitive, fields),
    );
    if (handle === undefined)
      throw new Error(`WASM primitive ${primitive} did not return a handle`);
    emitFrames(session, options.onFrame);
    const raw = Future.completion<T>(handle);
    return new Future<T>(raw.tree, raw.deadlines, () =>
      options.awaitFuture<T>(raw),
    );
  };
  const command = (
    primitive: number,
    fields: readonly EnvelopeField[],
  ): void | Promise<void> => {
    session.invokeBytes(primitive, encodeEnvelope(primitive, fields));
    return emitFrames(session, options.onFrame);
  };
  const targetFields = (
    primitive: string,
    value: ServiceInvocationTarget,
  ): EnvelopeField[] => [
    abiField(primitive, 'target.namespace', 'utf8', value.namespace),
    abiField(primitive, 'target.workflow', 'utf8', value.workflow),
    abiField(primitive, 'target.version', 'utf8', value.version),
    abiField(primitive, 'target.key', 'utf8', value.key ?? ''),
    ...(value.handler === undefined
      ? []
      : [abiField(primitive, 'target.handler', 'utf8', value.handler)]),
  ];
  const executionFields = (
    primitive: string,
    execution: CodeExecutionRef,
  ): EnvelopeField[] => [
    abiField(primitive, 'execution.executionId', 'utf8', execution.executionId),
    abiField(primitive, 'execution.runId', 'utf8', execution.runId),
  ];
  const jsonBytes = (value: unknown): Uint8Array =>
    new TextEncoder().encode(JSON.stringify(value));
  const awaitResult = <T extends import('@flektor-io/types').JsonValue>(
    future: CodeFuture,
  ) => options.awaitFuture<T>(future);
  const run = (name: string) =>
    invoke(primitiveId('run'), [abiField('run', 'name', 'utf8', name)]);
  const boundary = options.boundary;
  let portCallIndex = 0;
  const portInvoke = async (
    port: string,
    operation: string,
    args: readonly JsonValue[],
  ): Promise<JsonValue> => {
    const index = portCallIndex;
    portCallIndex += 1;
    const request = { port, operation, args: [...args] } as JsonValue;
    const execute = async () => {
      const mounted = await invokeMountedPort(
        port,
        operation,
        args,
        index,
        options,
        invoke,
        command,
        targetFields,
        awaitResult,
      );
      if (mounted.matched) return mounted.value;
      return unwrapPortReply(
        await session.invokePort<JsonValue>(request),
        port,
      );
    };
    return boundary === undefined
      ? execute()
      : boundary(`code-port-invoke-${index}`, request, execute, run);
  };
  const portStream = (
    port: string,
    operation: string,
    args: readonly JsonValue[],
  ): AsyncIterable<JsonValue> => {
    const streamIndex = portCallIndex;
    portCallIndex += 1;
    if (isBuiltinCodePort(port))
      return unsupportedCodePortStream(port, operation);
    return durablePortStream(
      session,
      boundary,
      run,
      streamIndex,
      port,
      operation,
      args,
    );
  };

  return {
    phase: () => session.phase(),
    ...(options.invocationId === undefined
      ? {}
      : { invocationId: options.invocationId }),
    ...(options.now === undefined ? {} : { now: options.now }),
    ...(options.version === undefined ? {} : { version: options.version }),
    portInvoke,
    portStream,
    ...(boundary === undefined
      ? {}
      : {
          boundary: <T extends JsonValue>(
            name: string,
            input: JsonValue,
            handler: (input: JsonValue) => T | Promise<T>,
          ) => boundary(name, input, handler, run),
        }),
    ...(options.portInvoke === undefined
      ? {}
      : { portInvoke: options.portInvoke }),
    ...(options.portStream === undefined
      ? {}
      : { portStream: options.portStream }),
    run,
    sleep: (durationMs, name) =>
      invoke(primitiveId('sleep'), [
        abiField('sleep', 'duration_ms', 'i64', durationMs),
        ...(name === undefined
          ? []
          : [abiField('sleep', 'name', 'utf8', name)]),
      ]),
    call: <T extends import('@flektor-io/types').JsonValue>(
      targetValue: ServiceInvocationTarget,
      payload: import('@flektor-io/types').JsonValue,
      contentType = 'application/json',
    ) =>
      invoke(primitiveId('call'), [
        ...targetFields('call', targetValue),
        abiField('call', 'payload', 'bytes', jsonBytes(payload)),
        abiField('call', 'content_type', 'utf8', contentType),
      ]) as CodeFuture<T>,
    stateGet: async <T extends import('@flektor-io/types').JsonValue>(
      key: string,
    ) =>
      (await awaitResult<T>(
        invoke(primitiveId('stateGet'), [
          abiField('stateGet', 'key', 'bytes', new TextEncoder().encode(key)),
        ]),
      )) as T | undefined,
    stateSet: (key, value, contentType = 'application/json') =>
      command(primitiveId('stateSet'), [
        abiField('stateSet', 'key', 'bytes', new TextEncoder().encode(key)),
        abiField('stateSet', 'value', 'bytes', jsonBytes(value)),
        abiField('stateSet', 'content_type', 'utf8', contentType),
      ]),
    stateClear: (key) =>
      command(primitiveId('stateClear'), [
        abiField('stateClear', 'key', 'bytes', new TextEncoder().encode(key)),
      ]),
    send: (
      targetValue,
      payload,
      contentType = 'application/json',
      idempotencyKey = '',
    ) =>
      command(primitiveId('send'), [
        ...targetFields('send', targetValue),
        abiField('send', 'payload', 'bytes', jsonBytes(payload)),
        abiField('send', 'content_type', 'utf8', contentType),
        abiField('send', 'idempotency_key', 'utf8', idempotencyKey),
      ]),
    promiseGet: <T extends import('@flektor-io/types').JsonValue>(
      name: string,
    ) =>
      awaitResult<T>(
        invoke(primitiveId('promiseGet'), [
          abiField('promiseGet', 'name', 'utf8', name),
        ]),
      ),
    promiseCreateAwakeable: (name, ttlMs) =>
      invoke(primitiveId('createAwakeable'), [
        abiField('createAwakeable', 'name', 'utf8', name),
        ...(ttlMs === undefined
          ? []
          : [abiField('createAwakeable', 'ttl_ms', 'i64', ttlMs)]),
      ]) as CodeFuture<string>,
    promiseComplete: (name, value) =>
      command(primitiveId('promiseComplete'), [
        abiField('promiseComplete', 'name', 'utf8', name),
        ...valueFields('promiseComplete', value),
      ]),
    attach: (execution) =>
      invoke<CodeExecutionRef>(
        primitiveId('attach'),
        executionFields('attach', execution),
      ),
    outputOf: <T extends import('@flektor-io/types').JsonValue>(
      execution: CodeExecutionRef,
    ) =>
      awaitResult<T>(
        invoke(primitiveId('outputOf'), executionFields('outputOf', execution)),
      ),
    output: (value) =>
      command(primitiveId('output'), valueFields('output', value)),
    end: () => command(primitiveId('end'), []),
    cancel: (reason) =>
      command(primitiveId('cancel'), [
        abiField('cancel', 'reason', 'utf8', reason),
      ]),
  };
}

function emitFrames(
  session: WasmVmSession,
  onFrame: WasmCodeRuntimeAdapterOptions['onFrame'],
): void | Promise<void> {
  if (onFrame === undefined) return;
  const frames: Uint8Array[] = [];
  let frame = session.takeOutputBytes();
  while (frame !== undefined) {
    frames.push(frame);
    frame = session.takeOutputBytes();
  }
  if (frames.length === 0) return;
  return Promise.all(frames.map((item) => onFrame(item))).then(() => undefined);
}

function durablePortStream(
  session: WasmVmSession,
  boundary: WasmCodeRuntimeAdapterOptions['boundary'],
  run: (name: string) => CodeFuture | Promise<CodeFuture>,
  streamIndex: number,
  port: string,
  operation: string,
  args: readonly JsonValue[],
): AsyncIterable<JsonValue> {
  return (async function* () {
    let stream:
      | Awaited<ReturnType<WasmVmSession['openPortStream']>>
      | undefined;
    let sequence = 0;
    try {
      while (true) {
        const currentSequence = sequence;
        const input = {
          port,
          operation,
          args: [...args],
          sequence: currentSequence,
        } as JsonValue;
        const readItem = async (): Promise<JsonValue> => {
          stream ??= await session.openPortStream(
            { port, operation, args: [...args] },
            { initialCredit: 1 },
          );
          const event = await stream.next();
          if (event.type === 'completed') return { type: 'completed' };
          if (event.type === 'error')
            throw new CodePortError({
              code: event.error.code,
              message: event.error.message,
              ...(event.error.details === undefined
                ? { details: { port } }
                : { details: event.error.details }),
              ...(event.error.retryable === undefined
                ? {}
                : { retryable: event.error.retryable }),
              ...(event.error.terminal === undefined
                ? {}
                : { terminal: event.error.terminal }),
            });
          if (event.type !== 'item')
            throw new WasmVmError({
              code: 'PORT_STREAM_INVALID_EVENT',
              message: 'Port callback returned an invalid stream event',
            });
          await stream.ack(event.sequence);
          await stream.credit(1);
          return { type: 'item', value: event.payload };
        };
        const name = `code-port-stream-${streamIndex}-${currentSequence}`;
        const outcome =
          boundary === undefined
            ? await readItem()
            : await boundary(name, input, readItem, run);
        if (!isJsonRecord(outcome) || typeof outcome.type !== 'string')
          throw new WasmVmError({
            code: 'PORT_STREAM_INVALID_EVENT',
            message: 'Durable Code port stream replay is invalid',
          });
        if (outcome.type === 'completed') return;
        if (outcome.type !== 'item' || !isJsonValue(outcome.value))
          throw new WasmVmError({
            code: 'PORT_STREAM_INVALID_EVENT',
            message: 'Durable Code port stream replay is invalid',
          });
        sequence += 1;
        yield outcome.value;
      }
    } finally {
      if (stream !== undefined) await stream.cancel('Code port stream closed');
    }
  })();
}

async function invokeMountedPort(
  port: string,
  operation: string,
  args: readonly JsonValue[],
  callIndex: number,
  options: WasmCodeRuntimeAdapterOptions,
  invoke: <T extends JsonValue = JsonValue>(
    primitive: number,
    fields: readonly EnvelopeField[],
  ) => CodeFuture<T>,
  command: (
    primitive: number,
    fields: readonly EnvelopeField[],
  ) => void | Promise<void>,
  targetFields: (
    primitive: string,
    value: ServiceInvocationTarget,
  ) => EnvelopeField[],
  awaitResult: <T extends JsonValue>(future: CodeFuture) => Promise<T>,
): Promise<{ readonly matched: boolean; readonly value: JsonValue }> {
  if (!isBuiltinCodePort(port)) return { matched: false, value: null };
  if (port === 'clock' && operation === 'now' && args.length === 0) {
    const now = options.now?.();
    if (now === undefined)
      throw new CodePortError({
        code: 'PORT_CONTEXT_UNAVAILABLE',
        message: 'Code activation clock is unavailable',
        details: { port },
        terminal: true,
      });
    return { matched: true, value: now };
  }
  if (port === 'idGenerator' && operation === 'next' && args.length === 0) {
    const invocationId = options.invocationId?.();
    if (invocationId === undefined)
      throw new CodePortError({
        code: 'PORT_CONTEXT_UNAVAILABLE',
        message: 'Code activation identity is unavailable',
        details: { port },
        terminal: true,
      });
    return {
      matched: true,
      value: `code:${digestJson({ invocation_id: invocationId, call_index: callIndex })}`,
    };
  }
  if (port === 'stateStore') {
    if (
      operation === 'get' &&
      args.length === 1 &&
      typeof args[0] === 'string'
    ) {
      const value = await awaitResult<JsonValue>(
        invoke(primitiveId('stateGet'), [
          abiField(
            'stateGet',
            'key',
            'bytes',
            new TextEncoder().encode(args[0]),
          ),
        ]),
      );
      return { matched: true, value: value ?? null };
    }
    if (
      operation === 'set' &&
      args.length >= 2 &&
      typeof args[0] === 'string' &&
      isJsonValue(args[1])
    ) {
      await command(primitiveId('stateSet'), [
        abiField('stateSet', 'key', 'bytes', new TextEncoder().encode(args[0])),
        abiField(
          'stateSet',
          'value',
          'bytes',
          new TextEncoder().encode(JSON.stringify(args[1])),
        ),
        abiField(
          'stateSet',
          'content_type',
          'utf8',
          typeof args[2] === 'string' ? args[2] : 'application/json',
        ),
      ]);
      return { matched: true, value: null };
    }
    if (
      operation === 'clear' &&
      args.length === 1 &&
      typeof args[0] === 'string'
    ) {
      await command(primitiveId('stateClear'), [
        abiField(
          'stateClear',
          'key',
          'bytes',
          new TextEncoder().encode(args[0]),
        ),
      ]);
      return { matched: true, value: null };
    }
  }
  if (port === 'workflow' && operation === 'call' && args.length >= 2) {
    const targetValue = args[0];
    const payload = args[1];
    const target =
      targetValue === undefined ? undefined : serviceTarget(targetValue);
    if (target !== undefined && payload !== undefined && isJsonValue(payload)) {
      const contentType =
        typeof args[2] === 'string' ? args[2] : 'application/json';
      const value = await awaitResult<JsonValue>(
        invoke(primitiveId('call'), [
          ...targetFields('call', target),
          abiField(
            'call',
            'payload',
            'bytes',
            new TextEncoder().encode(JSON.stringify(payload)),
          ),
          abiField('call', 'content_type', 'utf8', contentType),
        ]),
      );
      return { matched: true, value };
    }
  }
  throw new CodePortError({
    code: 'PORT_OPERATION_NOT_FOUND',
    message: `Port operation is not configured: ${port}.${operation}`,
    details: { port },
    terminal: true,
  });
}

function isBuiltinCodePort(port: string): boolean {
  return ['clock', 'idGenerator', 'stateStore', 'workflow'].includes(port);
}

function unsupportedCodePortStream(
  port: string,
  operation: string,
): AsyncIterable<JsonValue> {
  return {
    [Symbol.asyncIterator](): AsyncIterator<JsonValue> {
      return {
        next: () =>
          Promise.reject(
            new CodePortError({
              code: 'PORT_STREAM_NOT_SUPPORTED',
              message: `Port stream is not supported: ${port}.${operation}`,
              details: { port },
              terminal: true,
            }),
          ),
      };
    },
  };
}

function serviceTarget(value: JsonValue): ServiceInvocationTarget | undefined {
  if (
    !isJsonRecord(value) ||
    typeof value.namespace !== 'string' ||
    typeof value.workflow !== 'string'
  )
    return undefined;
  return {
    namespace: value.namespace,
    workflow: value.workflow,
    ...(typeof value.environment === 'string'
      ? { environment: value.environment }
      : {}),
    ...(typeof value.version === 'string' ? { version: value.version } : {}),
    ...(typeof value.versionTag === 'string'
      ? { versionTag: value.versionTag }
      : {}),
    ...(typeof value.key === 'string' ? { key: value.key } : {}),
    ...(typeof value.handler === 'string' ? { handler: value.handler } : {}),
  };
}

function unwrapPortReply(value: unknown, port: string): JsonValue {
  if (!isJsonRecord(value) || typeof value.ok !== 'boolean')
    throw new WasmVmError({
      code: 'PORT_CALLBACK_INVALID_REPLY',
      message: 'Port callback returned an invalid reply',
    });
  if (value.ok && isJsonValue(value.payload)) return value.payload;
  const error = isJsonRecord(value.error) ? value.error : {};
  const code = typeof error.code === 'string' ? error.code : 'PORT_FAILED';
  throw new CodePortError({
    code,
    message:
      code === 'PORT_NOT_CONFIGURED'
        ? `Port is not configured: ${port}`
        : `Port operation failed: ${port}`,
    details: isJsonValue(error.details) ? error.details : { port },
    retryable: error.retryable === true,
    terminal: error.terminal !== false,
  });
}

export type WasmCodeWorkerOptions = {
  readonly onFrame?: (
    frame: Uint8Array,
  ) =>
    | Uint8Array
    | readonly Uint8Array[]
    | void
    | Promise<Uint8Array | readonly Uint8Array[] | void>;
  readonly autoEnd?: boolean;
  readonly now?: () => string;
  readonly invocationId?: string;
  readonly signal?: AbortSignal;
};

export type WasmCodeNotification = {
  readonly completionId: number;
  readonly result:
    | {
        readonly type: 'value';
        readonly bytes: number[];
        readonly contentType: string;
      }
    | { readonly type: 'void' }
    | {
        readonly type: 'failure';
        readonly code: string;
        readonly message: string;
        readonly retryable: boolean;
      };
};

export type WasmPreparedCodeActivation = {
  readonly workflowId: string;
  readonly workflowVersion: string;
  readonly input: JsonValue;
  readonly start: JsonValue;
  readonly journal: JsonValue[];
  readonly notifications: WasmCodeNotification[];
  readonly baseCommandIndex: number;
  readonly observedCursor: number;
  readonly boundaryHistory: JsonValue[];
  readonly portContext?: WasmCodePortActivationContext;
};

type CodeCommandBatchDraft = {
  readonly baseCommandIndex: number;
  readonly commands: JsonValue[];
  readonly boundaries: JsonValue[];
  readonly progress: {
    readonly state: 'suspended' | 'completed';
    readonly nextCommandIndex: number;
    readonly waitKey: string | null;
    readonly output: JsonValue | null;
    readonly error: JsonValue | null;
  };
  readonly observedCursor: number;
};

class PendingWasmCodeFuture extends Error {
  constructor(readonly future: CodeFuture) {
    super('Code activation is waiting for an engine completion');
  }
}

class WasmCodeBoundaryAdapter {
  private readonly known = new Map<string, JsonValue>();
  private readonly added: JsonValue[] = [];

  constructor(private readonly activation: WasmPreparedCodeActivation) {
    for (const outcome of activation.boundaryHistory) {
      if (!isJsonRecord(outcome) || typeof outcome.boundaryId !== 'string')
        throw new TypeError('Code boundary history is invalid');
      this.known.set(outcome.boundaryId, outcome);
    }
  }

  readonly execute: NonNullable<WasmCodeRuntimeAdapterOptions['boundary']> =
    async <T extends JsonValue>(
      name: string,
      input: JsonValue,
      handler: (input: JsonValue) => T | Promise<T>,
      run: (name: string) => CodeFuture | Promise<CodeFuture>,
    ): Promise<T> => {
      if (!name.trim() || name.trim() !== name || !isJsonValue(input))
        throw new TypeError('Code boundary input is invalid');
      const command = run(name);
      if (command instanceof Promise) await command;

      const invocationId = activationInvocationId(this.activation.start);
      if (invocationId === undefined)
        throw new TypeError(
          'Code activation start is missing its invocation identity',
        );
      const boundaryInvocationId = `boundary:${digestJson({
        invocation_id: invocationId,
        boundary_id: name,
        input_digest: digestJson(input),
      })}`;
      const previous = this.known.get(name);
      if (previous !== undefined) {
        if (
          !isJsonRecord(previous) ||
          previous.invocationId !== boundaryInvocationId
        )
          throw new TypeError(
            'Code boundary invocation identity changed during replay',
          );
        if (previous.result === null)
          throw replayBoundaryError(previous, input);
        return decodeBoundaryResult(previous.result) as T;
      }

      try {
        const handlerValue = await handler(input);
        if (!isJsonValue(handlerValue))
          throw new TypeError('Code boundary result is not JSON');
        const value = handlerValue as T;
        this.addOutcome(
          name,
          boundaryInvocationId,
          encodeCodePayload(value),
          null,
        );
        return value;
      } catch (error) {
        if (error instanceof PendingWasmCodeFuture || isAbortError(error))
          throw error;
        const failure = boundaryFailure(error, input);
        this.addOutcome(name, boundaryInvocationId, null, failure);
        throw replayBoundaryError({ error: failure }, input);
      }
    };

  private addOutcome(
    name: string,
    invocationId: string,
    result: JsonValue | null,
    error: JsonValue | null,
  ): void {
    const digestMaterial = {
      boundary_id: name,
      invocation_id: invocationId,
      result,
      error,
    } as JsonValue;
    const outcome = {
      boundaryId: name,
      invocationId,
      result,
      error,
      resultDigest: digestJson(digestMaterial),
    } as JsonValue;
    this.known.set(name, outcome);
    this.added.push(outcome);
  }

  outcomes(): JsonValue[] {
    return [...this.added];
  }
}

export class WasmCodeWorker<
  Input extends JsonValue = JsonValue,
  Output extends JsonValue = JsonValue,
> {
  private readonly pending = new Set<Promise<void>>();
  private readonly autoEnd: boolean;

  constructor(
    readonly session: WasmVmSession,
    readonly workflow: CodeWorkflowDefinition<Input, Output>,
    private readonly options: WasmCodeWorkerOptions = {},
  ) {
    this.autoEnd = options.autoEnd ?? true;
  }

  async run(input: Input): Promise<Output> {
    return this.execute(input);
  }

  private async execute(
    input: Input,
    boundary?: WasmCodeRuntimeAdapterOptions['boundary'],
  ): Promise<Output> {
    this.throwIfAborted();
    const context = new CodeContext({
      adapter: wasmCodeRuntimeAdapter(this.session, {
        awaitFuture: <T extends JsonValue>(future: CodeFuture) =>
          this.awaitFuture<T>(future as CodeFuture<T>),
        onFrame: (frame) => this.dispatch(frame),
        ...(this.options.now === undefined ? {} : { now: this.options.now }),
        ...(this.options.invocationId === undefined
          ? {}
          : { invocationId: () => this.options.invocationId }),
        ...(boundary === undefined ? {} : { boundary }),
      }),
    });
    const output = await this.workflow.run(context, input);
    this.throwIfAborted();
    if (this.autoEnd) {
      await context.output({ kind: 'value', value: output });
      await context.end();
    }
    await this.flush();
    return output;
  }

  async runActivation(
    activation: WasmPreparedCodeActivation,
  ): Promise<CodeCommandBatchDraft> {
    for (const notification of activation.notifications)
      this.deliverNotification(notification);

    const boundaries = new WasmCodeBoundaryAdapter(activation);
    let output: Output | undefined;
    let suspended = false;
    let failure: JsonValue | null = null;
    try {
      output = await this.execute(
        activation.input as Input,
        boundaries.execute,
      );
    } catch (error) {
      if (error instanceof PendingWasmCodeFuture) {
        suspended = true;
      } else {
        this.throwIfAborted();
        failure = codeActivationFailure(error);
      }
    }
    this.throwIfAborted();

    const commands =
      failure === null
        ? this.activationCommands(
            this.session.journal<JsonValue>(),
            activation.baseCommandIndex,
          )
        : [];
    const payload =
      suspended || failure !== null ? null : encodeCodePayload(output);
    return {
      baseCommandIndex: activation.baseCommandIndex,
      commands,
      boundaries: boundaries.outcomes(),
      progress: {
        state: suspended ? 'suspended' : 'completed',
        nextCommandIndex: activation.baseCommandIndex + commands.length,
        waitKey: suspended ? 'awaiting-completion' : null,
        output: payload,
        error: failure,
      },
      observedCursor: activation.observedCursor,
    };
  }

  deliver(frame: Uint8Array): void {
    this.session.notifyInputBytes(frame);
    this.drain();
  }

  journal<T extends JsonValue = JsonValue>(): T[] {
    return this.session.journal<T>();
  }

  private async awaitFuture<T extends JsonValue>(
    future: CodeFuture<T>,
  ): Promise<T> {
    if (future.tree.kind !== 'completion')
      throw new Error(
        'WASM completion adapter only accepts completion futures',
      );
    for (;;) {
      this.throwIfAborted();
      const completion = this.session.completion<ValueOrFailureWire>(
        future.tree.id,
      );
      if (completion !== undefined) return decodeCompletion<T>(completion);
      this.drain();
      if (this.pending.size === 0) throw new PendingWasmCodeFuture(future);
      await this.awaitWithAbort(this.flush());
      const retry = this.session.completion<ValueOrFailureWire>(future.tree.id);
      if (retry !== undefined) return decodeCompletion<T>(retry);
    }
  }

  private deliverNotification(notification: WasmCodeNotification): void {
    const fields: EnvelopeField[] = [
      abiNotifyField('kind', 'utf8', notification.result.type),
    ];
    if (notification.result.type === 'value') {
      fields.push(
        abiNotifyField(
          'bytes',
          'bytes',
          Uint8Array.from(notification.result.bytes),
        ),
        abiNotifyField('content_type', 'utf8', notification.result.contentType),
      );
    } else if (notification.result.type === 'failure') {
      fields.push(
        abiNotifyField('code', 'utf8', notification.result.code),
        abiNotifyField('message', 'utf8', notification.result.message),
        abiNotifyField('retryable', 'bool', notification.result.retryable),
      );
    }
    this.session.notifyBytes(
      notification.completionId,
      encodeEnvelope(0, fields),
    );
  }

  private activationCommands(
    journal: readonly JsonValue[],
    baseCommandIndex: number,
  ): JsonValue[] {
    if (!Number.isSafeInteger(baseCommandIndex) || baseCommandIndex < 0)
      throw new TypeError('Code activation base command index is invalid');
    const commands: JsonValue[] = [];
    for (const value of journal.slice(baseCommandIndex)) {
      if (!isJsonRecord(value))
        throw new TypeError('WASM Code journal entry is invalid');
      const command = value.command;
      const fingerprint = value.fingerprint;
      if (
        value.index !== baseCommandIndex + commands.length ||
        !isJsonValue(command) ||
        !isJsonRecord(fingerprint) ||
        typeof fingerprint.name !== 'string'
      )
        throw new TypeError('WASM Code journal entry is invalid');
      commands.push({
        index: value.index as number,
        name: fingerprint.name,
        boundaryId: null,
        payload: command,
        requiredCapabilities: [],
      });
    }
    return commands;
  }

  private throwIfAborted(): void {
    if (this.options.signal?.aborted) throw createAbortError();
  }

  private async awaitWithAbort<T>(operation: Promise<T>): Promise<T> {
    const signal = this.options.signal;
    if (signal === undefined) return operation;
    if (signal.aborted) throw createAbortError();
    return new Promise<T>((resolve, reject) => {
      const onAbort = () => {
        signal.removeEventListener('abort', onAbort);
        reject(createAbortError());
      };
      signal.addEventListener('abort', onAbort, { once: true });
      operation.then(
        (value) => {
          signal.removeEventListener('abort', onAbort);
          resolve(value);
        },
        (error: unknown) => {
          signal.removeEventListener('abort', onAbort);
          reject(error);
        },
      );
    });
  }

  private dispatch(frame: Uint8Array): Promise<void> {
    const task = Promise.resolve(this.options.onFrame?.(frame)).then(
      (reply) => {
        if (reply === undefined) return;
        for (const item of Array.isArray(reply) ? reply : [reply])
          this.deliver(item);
      },
    );
    this.pending.add(task);
    task.then(
      () => this.pending.delete(task),
      () => this.pending.delete(task),
    );
    return task;
  }

  private drain(): void {
    let frame = this.session.takeOutputBytes();
    while (frame !== undefined) {
      this.dispatch(frame);
      frame = this.session.takeOutputBytes();
    }
  }

  private async flush(): Promise<void> {
    while (this.pending.size > 0) await Promise.all([...this.pending]);
    this.drain();
  }
}

type ValueOrFailureWire =
  | {
      readonly type: 'value';
      readonly bytes: number[];
      readonly contentType: string;
    }
  | { readonly type: 'void' }
  | {
      readonly type: 'failure';
      readonly code: string;
      readonly message: string;
      readonly retryable?: boolean;
    };

function decodeCompletion<T extends JsonValue>(
  completion: ValueOrFailureWire,
): T {
  if (completion.type === 'void') return null as T;
  if (completion.type === 'failure')
    throw new Error(`${completion.code}: ${completion.message}`);
  const bytes = new Uint8Array(completion.bytes);
  const text = new TextDecoder().decode(bytes);
  if (completion.contentType === 'application/json')
    return JSON.parse(text) as T;
  return text as T;
}

function encodeCodePayload(value: JsonValue | undefined): JsonValue {
  if (value === undefined || !isJsonValue(value))
    throw new TypeError('Code workflow returned a non-JSON value');
  return {
    kind: 'inline',
    bytes: Array.from(new TextEncoder().encode(canonicalize(value))),
    contentType: 'application/json',
  };
}

function boundaryFailure(error: unknown, input: JsonValue): JsonValue {
  const port =
    isJsonRecord(input) && typeof input.port === 'string'
      ? input.port
      : undefined;
  const portError = error instanceof CodePortError;
  const code =
    portError || error instanceof WasmVmError
      ? error.code
      : 'CODE_BOUNDARY_FAILED';
  const retryable = portError && error.retryable === true;
  const category = retryable ? 'retryable' : 'terminal';
  const message = boundaryErrorMessage(code, port);
  return {
    code,
    category,
    message,
    retryable,
    terminal: !retryable,
  };
}

function replayBoundaryError(outcome: unknown, input: JsonValue): Error {
  const error =
    isJsonRecord(outcome) && isJsonRecord(outcome.error) ? outcome.error : {};
  const port =
    isJsonRecord(input) && typeof input.port === 'string'
      ? input.port
      : undefined;
  const code =
    typeof error.code === 'string' ? error.code : 'CODE_BOUNDARY_FAILED';
  const message = boundaryErrorMessage(code, port);
  if (code.startsWith('PORT_'))
    return new CodePortError({
      code,
      message,
      ...(code === 'PORT_NOT_CONFIGURED' && port !== undefined
        ? { details: { port } }
        : {}),
      retryable: error.retryable === true,
      terminal: error.terminal !== false,
    });
  return new WasmVmError({
    code,
    message,
    retryable: error.retryable === true,
    terminal: error.terminal !== false,
  });
}

function boundaryErrorMessage(code: string, port: string | undefined): string {
  if (code === 'PORT_NOT_CONFIGURED' && port !== undefined)
    return `Port is not configured: ${port}`;
  if (code.startsWith('PORT_')) return 'Code port operation failed';
  return 'Code boundary operation failed';
}

function isAbortError(error: unknown): boolean {
  return error instanceof Error && error.name === 'AbortError';
}

function codeActivationFailure(error: unknown): JsonValue {
  const code =
    error instanceof CodePortError || error instanceof WasmVmError
      ? error.code
      : 'CODE_WORKER_INVALID';
  const isPortFailure = error instanceof CodePortError;
  const retryable = isPortFailure && error.retryable === true;
  return {
    code,
    category: isPortFailure
      ? retryable
        ? 'retryable'
        : 'terminal'
      : 'invalid',
    message:
      code === 'PORT_NOT_CONFIGURED' && error instanceof CodePortError
        ? error.message
        : 'Code workflow execution failed',
    retryable,
    terminal: !retryable,
  };
}

function decodeBoundaryResult(value: unknown): JsonValue {
  if (
    !isJsonRecord(value) ||
    value.kind !== 'inline' ||
    value.contentType !== 'application/json' ||
    !Array.isArray(value.bytes) ||
    !value.bytes.every(isByte)
  )
    throw new TypeError('Code boundary result is not inline JSON');
  const decoded: unknown = JSON.parse(
    new TextDecoder().decode(Uint8Array.from(value.bytes)),
  );
  if (!isJsonValue(decoded))
    throw new TypeError('Code boundary result is not valid JSON');
  return decoded;
}

function isJsonRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isByte(value: unknown): value is number {
  return (
    Number.isSafeInteger(value) &&
    (value as number) >= 0 &&
    (value as number) <= 255
  );
}

function activationInvocationId(start: JsonValue): string | undefined {
  if (!isJsonRecord(start) || typeof start.invocationId !== 'string')
    return undefined;
  return start.invocationId;
}

function createAbortError(): Error {
  const error = new Error('Code activation was cancelled');
  error.name = 'AbortError';
  return error;
}

function field(
  tag: number,
  kind: EnvelopeField['kind'],
  value: EnvelopeField['value'],
): EnvelopeField {
  return { tag, kind, value };
}

function abiField(
  primitive: string,
  name: string,
  kind: EnvelopeField['kind'],
  value: EnvelopeField['value'],
): EnvelopeField {
  return field(fieldTag(primitive, name), kind, value);
}

function abiNotifyField(
  name: string,
  kind: EnvelopeField['kind'],
  value: EnvelopeField['value'],
): EnvelopeField {
  return field(notifyFieldTag(name), kind, value);
}

function valueFields(
  primitive: string,
  value: ValueOrFailure,
): EnvelopeField[] {
  if (value.kind === 'void')
    return [abiField(primitive, 'value.kind', 'utf8', 'void')];
  if (value.kind === 'value')
    return [
      abiField(primitive, 'value.kind', 'utf8', 'value'),
      abiField(
        primitive,
        'value.bytes',
        'bytes',
        new TextEncoder().encode(JSON.stringify(value.value)),
      ),
      ...(value.contentType === undefined
        ? []
        : [
            abiField(
              primitive,
              'value.content_type',
              'utf8',
              value.contentType,
            ),
          ]),
    ];
  return [
    abiField(primitive, 'value.kind', 'utf8', 'failure'),
    abiField(primitive, 'value.code', 'utf8', value.code),
    abiField(primitive, 'value.message', 'utf8', value.message),
  ];
}
