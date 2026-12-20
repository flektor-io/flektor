import type {
  CodeFuture,
  CodeExecutionRef,
  CodeLogRecord,
  CodePortLimits,
  CodeRuntimeAdapter,
  ServiceInvocationTarget,
  ValueOrFailure,
} from './code.js';
import {
  type CodeFutureLimits,
  defaultCodeFutureLimits,
} from './code-limits.js';
import {
  isJsonValue,
  type JsonObject,
  type JsonValue,
} from '@flektor-io/types';
import type { WorkflowRef } from '@flektor-io/core';
import { createPromiseApi } from './promise-api.js';
import { WorkflowClient } from './workflow-client.js';
import {
  allCodeFutures,
  anyCodeFuture,
  quorumCodeFutures,
  raceCodeFutures,
  timeoutCodeFuture,
} from './code-context-futures.js';
import { normalizeTarget, redactFields } from './code-context-utils.js';
import { validateCodeVersionRange } from './code-version.js';
import {
  boundedPortStream,
  DEFAULT_CODE_PORT_LIMITS,
  validatePortCall,
} from './code-port-utils.js';

export type CodeContextOptions = {
  readonly adapter: CodeRuntimeAdapter;
  readonly sensitiveData?: readonly string[];
  readonly onLog?: (record: CodeLogRecord) => void;
  readonly futureLimits?: Partial<CodeFutureLimits>;
};

export type WorkflowContextOptions = CodeContextOptions;

export type CodeTarget = ServiceInvocationTarget | WorkflowRef | string;

export type WorkflowTarget = CodeTarget;

export class CodeContext {
  private readonly adapter: CodeRuntimeAdapter;
  private readonly sensitiveData: readonly string[];
  private readonly onLog: ((record: CodeLogRecord) => void) | undefined;
  private readonly futureLimits: CodeFutureLimits;
  private readonly portLimits: CodePortLimits;
  readonly promise: ReturnType<typeof createPromiseApi>;
  readonly port: {
    invoke<T extends JsonValue = JsonValue>(
      port: string,
      operation: string,
      args?: readonly JsonValue[],
    ): Promise<T>;
    stream<T extends JsonValue = JsonValue>(
      port: string,
      operation: string,
      args?: readonly JsonValue[],
    ): AsyncIterable<T>;
  };

  constructor(options: CodeContextOptions) {
    this.adapter = options.adapter;
    this.sensitiveData = options.sensitiveData ?? [];
    this.onLog = options.onLog;
    this.futureLimits = { ...defaultCodeFutureLimits, ...options.futureLimits };
    this.portLimits = DEFAULT_CODE_PORT_LIMITS;
    this.port = {
      invoke: <T extends JsonValue>(
        port: string,
        operation: string,
        args: readonly JsonValue[] = [],
      ) => this.invokePort<T>(port, operation, args),
      stream: <T extends JsonValue>(
        port: string,
        operation: string,
        args: readonly JsonValue[] = [],
      ) => this.streamPort<T>(port, operation, args),
    };
    this.promise = createPromiseApi(options.adapter, (name, value) =>
      this.required(name, value),
    );
  }

  phase(): string {
    return this.adapter.phase?.() ?? 'executing';
  }
  invocationId(): string | undefined {
    return this.adapter.invocationId?.();
  }

  workflow(target: WorkflowRef): WorkflowClient {
    return new WorkflowClient(this, target.toInvocationTarget());
  }
  workflowRef(target: WorkflowRef): WorkflowClient {
    return this.workflow(target);
  }
  now(): string {
    return this.required('now', this.adapter.now)();
  }
  run(name: string): CodeFuture | Promise<CodeFuture> {
    return this.required('run', this.adapter.run)(name);
  }
  boundary<T extends JsonValue>(
    name: string,
    input: JsonValue,
    handler: (input: JsonValue) => T | Promise<T>,
  ): T | Promise<T> {
    if (!name.trim() || name.trim() !== name)
      throw new TypeError('boundary name must be non-empty and trimmed');
    return this.required('boundary', this.adapter.boundary)(
      name,
      input,
      handler,
    );
  }
  sleep(durationMs: number, name?: string): CodeFuture | Promise<CodeFuture> {
    if (!Number.isSafeInteger(durationMs) || durationMs < 0)
      throw new RangeError(
        'sleep duration must be a non-negative safe integer',
      );
    return this.required('sleep', this.adapter.sleep)(durationMs, name);
  }
  version(
    changeId: string,
    minSupported: number,
    maxSupported: number,
  ): Promise<number> {
    validateCodeVersionRange(changeId, minSupported, maxSupported);
    return this.required('version', this.adapter.version)(
      changeId,
      minSupported,
      maxSupported,
    );
  }

  call<T extends JsonValue>(
    target: CodeTarget,
    payload: JsonValue,
    contentType = 'application/json',
  ): CodeFuture<T> | Promise<T> {
    return this.required('call', this.adapter.call)(
      normalizeTarget(target),
      payload,
      contentType,
    );
  }
  state = {
    get: <T extends JsonValue>(key: string) =>
      this.required('state.get', this.adapter.stateGet)<T>(key),
    set: (key: string, value: JsonValue, contentType = 'application/json') =>
      this.required('state.set', this.adapter.stateSet)(
        key,
        value,
        contentType,
      ),
    clear: (key: string) =>
      this.required('state.clear', this.adapter.stateClear)(key),
  };
  send(
    target: CodeTarget,
    payload: JsonValue,
    contentType = 'application/json',
    idempotencyKey = '',
  ): void | Promise<void> {
    return this.required('send', this.adapter.send)(
      normalizeTarget(target),
      payload,
      contentType,
      idempotencyKey,
    );
  }
  attach(
    execution: CodeExecutionRef,
  ): CodeFuture<CodeExecutionRef> | Promise<CodeFuture<CodeExecutionRef>> {
    return this.required('attach', this.adapter.attach)(execution);
  }
  outputOf<T extends JsonValue>(
    execution: CodeExecutionRef,
  ): CodeFuture<T> | Promise<T> {
    return this.required('outputOf', this.adapter.outputOf)<T>(execution);
  }
  output(value: ValueOrFailure): void | Promise<void> {
    return this.required('output', this.adapter.output)(value);
  }
  end(): void | Promise<void> {
    return this.required('end', this.adapter.end)();
  }
  cancel(reason: string): void | Promise<void> {
    return this.required('cancel', this.adapter.cancel)(reason);
  }

  private async invokePort<T extends JsonValue>(
    port: string,
    operation: string,
    args: readonly JsonValue[],
  ): Promise<T> {
    validatePortCall(port, operation, args);
    const result = await this.required('port.invoke', this.adapter.portInvoke)(
      port,
      operation,
      args,
    );
    if (!isJsonValue(result))
      throw new TypeError('port result is not a JSON value');
    return result as T;
  }

  private streamPort<T extends JsonValue>(
    port: string,
    operation: string,
    args: readonly JsonValue[],
  ): AsyncIterable<T> {
    validatePortCall(port, operation, args);
    const source = this.required('port.stream', this.adapter.portStream)(
      port,
      operation,
      args,
    );
    const limits = this.portLimits;
    return boundedPortStream<T>(source, limits);
  }

  log(
    level: CodeLogRecord['level'],
    message: string,
    fields: JsonObject = {},
    onReplay = false,
  ): void | Promise<void> {
    const replaying = this.phase() === 'replaying' || this.phase() === 'replay';
    if (replaying && !onReplay) return;
    const invocationId = this.invocationId();
    const record: CodeLogRecord = {
      level,
      message,
      fields: redactFields(fields, this.sensitiveData),
      emittedDuringReplay: replaying,
      ...(invocationId === undefined ? {} : { invocationId }),
    };
    this.onLog?.(record);
    return this.adapter.log?.(record);
  }

  all(futures: readonly CodeFuture[]): CodeFuture {
    return allCodeFutures(futures, this.futureLimits);
  }
  any(futures: readonly CodeFuture[]): CodeFuture {
    return anyCodeFuture(futures, this.futureLimits);
  }
  race(futures: readonly CodeFuture[]): CodeFuture {
    return raceCodeFutures(futures, this.futureLimits);
  }

  quorum(required: number, futures: readonly CodeFuture[]): CodeFuture {
    return quorumCodeFutures(required, futures, this.futureLimits);
  }

  timeout(future: CodeFuture, durationMs: number): CodeFuture {
    return timeoutCodeFuture(
      future,
      durationMs,
      this.futureLimits,
      (duration) => this.sleep(duration),
    );
  }

  private required<T>(name: string, value: T | undefined): T {
    if (value === undefined)
      throw new Error(`durable code operation is unavailable: ${name}`);
    return value;
  }
}

export { CodeContext as WorkflowContext };
export { CodePortError, DEFAULT_CODE_PORT_LIMITS } from './code-port-utils.js';
