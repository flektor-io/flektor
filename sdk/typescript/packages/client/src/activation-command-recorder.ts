import { createHash } from 'node:crypto';
import {
  CodeFuture,
  MAX_AWAKEABLE_TTL_MS,
  type ServiceInvocationTarget,
  type ValueOrFailure,
} from '@flektor-io/code';
import type { JsonObject, JsonValue } from '@flektor-io/types';
import {
  CODE_WORKER_LIMITS,
  codeInlineJson,
  type CodeCommand,
  type CodeNotification,
} from './code-worker.js';

type ActivationCommandRecorderOptions = {
  readonly replayCommands: readonly CodeCommand[];
  readonly invocationId: string;
  readonly notifications: readonly CodeNotification[];
};

export class PendingCodeCall extends Error {}

class CodeCallFailure extends Error {
  constructor(
    readonly code: string,
    message: string,
    readonly retryable: boolean,
  ) {
    super(message);
  }
}

export class ActivationCommandRecorder {
  private readonly commands: CodeCommand[] = [];
  private readonly notificationById: Map<number, CodeNotification>;
  private cursor = 0;
  private completionId = 1;
  private shouldSuspend = false;

  constructor(private readonly options: ActivationCommandRecorderOptions) {
    this.notificationById = new Map(
      options.notifications.map((notification) => [
        notification.completionId,
        notification,
      ]),
    );
  }

  recordedCommands(): readonly CodeCommand[] {
    return this.commands;
  }

  commandIndex(): number {
    return this.cursor;
  }

  isReplaying(): boolean {
    return this.cursor < this.options.replayCommands.length;
  }

  async record(
    key: string,
    value: JsonValue,
    contentType = 'application/json',
  ): Promise<void> {
    if (typeof key !== 'string' || key.trim().length === 0)
      throw new TypeError('Code state key must be non-empty');
    if (!ActivationCommandRecorder.isJsonValue(value))
      throw new TypeError('Code state value must be JSON');
    if (typeof contentType !== 'string' || contentType.trim().length === 0)
      throw new TypeError('Code state content type must be non-empty');
    this.append('SetState', {
      command: 'set_state',
      key: Array.from(new TextEncoder().encode(key)),
      value: ActivationCommandRecorder.codeJsonBytes(value),
      content_type: contentType,
    });
  }

  async clear(key: string): Promise<void> {
    if (typeof key !== 'string' || key.trim().length === 0)
      throw new TypeError('Code state key must be non-empty');
    this.append('ClearState', {
      command: 'clear_state',
      key: Array.from(new TextEncoder().encode(key)),
    });
  }

  async send(
    target: ServiceInvocationTarget,
    value: JsonValue,
    contentType = 'application/json',
    idempotencyKey = '',
  ): Promise<void> {
    if (!ActivationCommandRecorder.isJsonValue(value))
      throw new TypeError('Code send payload must be JSON');
    if (
      typeof contentType !== 'string' ||
      contentType.trim().length === 0 ||
      contentType.trim() !== contentType
    )
      throw new TypeError(
        'Code send content type must be non-empty and trimmed',
      );
    if (typeof idempotencyKey !== 'string')
      throw new TypeError('Code send idempotency key must be a string');
    const stableIdempotencyKey =
      idempotencyKey || `code-send/${this.options.invocationId}/${this.cursor}`;
    this.append('Send', {
      command: 'send',
      target: ActivationCommandRecorder.wireTarget(target),
      payload: ActivationCommandRecorder.codeJsonBytes(value),
      content_type: contentType,
      idempotency_key: stableIdempotencyKey,
    });
  }

  call<T extends JsonValue>(
    target: ServiceInvocationTarget,
    value: JsonValue,
    contentType = 'application/json',
  ): CodeFuture<T> {
    if (!ActivationCommandRecorder.isJsonValue(value))
      throw new TypeError('Code call payload must be JSON');
    if (
      typeof contentType !== 'string' ||
      contentType.trim().length === 0 ||
      contentType.trim() !== contentType
    )
      throw new TypeError(
        'Code call content type must be non-empty and trimmed',
      );
    const id = this.completionId;
    this.completionId += 1;
    this.append('Call', {
      command: 'call',
      target: ActivationCommandRecorder.wireTarget(target),
      payload: ActivationCommandRecorder.codeJsonBytes(value),
      content_type: contentType,
      completion_id: id,
    });
    return this.completion<T>(id);
  }

  run(name: string): CodeFuture {
    if (
      typeof name !== 'string' ||
      name.trim().length === 0 ||
      name.trim() !== name
    )
      throw new TypeError('Code run name must be non-empty and trimmed');
    const id = this.completionId++;
    const commandIndex = this.cursor;
    this.append('Run', {
      command: 'run',
      name,
      completion_id: id,
      effect_id: this.effectId(commandIndex),
    });
    return this.completion(id);
  }

  sleep(durationMs: number, name?: string): CodeFuture {
    if (!Number.isSafeInteger(durationMs) || durationMs < 0)
      throw new RangeError(
        'Code sleep duration must be a non-negative safe integer',
      );
    if (
      name !== undefined &&
      (name.trim().length === 0 || name.trim() !== name)
    )
      throw new TypeError('Code sleep name must be non-empty and trimmed');
    const id = this.completionId++;
    this.append('Sleep', {
      command: 'sleep',
      duration_ms: durationMs,
      completion_id: id,
      name: name ?? null,
    });
    return this.completion(id);
  }

  promiseGet<T extends JsonValue>(name: string): CodeFuture<T> {
    ActivationCommandRecorder.validatePromiseName(name);
    const id = this.completionId++;
    this.append('GetPromise', {
      command: 'get_promise',
      name,
      completion_id: id,
    });
    return this.completion<T>(id);
  }

  promiseCreateAwakeable(name: string, ttlMs?: number): CodeFuture<string> {
    ActivationCommandRecorder.validatePromiseName(name);
    if (
      ttlMs !== undefined &&
      (!Number.isSafeInteger(ttlMs) ||
        ttlMs < 1 ||
        ttlMs > MAX_AWAKEABLE_TTL_MS)
    )
      throw new RangeError('Code awakeable ttl is outside the supported range');
    const id = this.completionId++;
    this.append('CreateAwakeable', {
      command: 'create_awakeable',
      name,
      ttl_ms: ttlMs ?? null,
      completion_id: id,
    });
    return this.completion<string>(id);
  }

  async promiseComplete(name: string, value: ValueOrFailure): Promise<void> {
    ActivationCommandRecorder.validatePromiseName(name);
    this.append('CompletePromise', {
      command: 'complete_promise',
      name,
      value: ActivationCommandRecorder.wireValueOrFailure(value),
    });
  }

  suspensionRequested(): boolean {
    return this.shouldSuspend;
  }

  validateReplayComplete(): void {
    if (this.cursor < this.options.replayCommands.length)
      throw new TypeError(`Code replay ended before command ${this.cursor}`);
  }

  private append(name: string, payload: JsonValue): void {
    if (this.cursor >= CODE_WORKER_LIMITS.maxCommands)
      throw new TypeError('Code invocation exceeds the command limit');
    const replayed = this.options.replayCommands[this.cursor];
    if (replayed !== undefined) {
      if (
        replayed.index !== this.cursor ||
        replayed.name !== name ||
        replayed.boundaryId !== null ||
        !ActivationCommandRecorder.sameCodeJson(replayed.payload, payload)
      )
        throw new TypeError(`Code replay mismatch at command ${this.cursor}`);
    } else {
      this.commands.push({
        index: this.cursor,
        name,
        boundaryId: null,
        payload,
        requiredCapabilities: [],
      });
    }
    this.cursor += 1;
  }

  private completion<T extends JsonValue = JsonValue>(
    id: number,
  ): CodeFuture<T> {
    return new CodeFuture<T>({ kind: 'completion', id }, [], async () => {
      const notification = this.notificationById.get(id);
      if (notification === undefined) {
        this.shouldSuspend = true;
        throw new PendingCodeCall('Code workflow is awaiting a durable result');
      }
      if (notification.result.type === 'failure')
        throw new CodeCallFailure(
          notification.result.code,
          notification.result.message,
          notification.result.retryable,
        );
      if (notification.result.type === 'void') return null as T;
      if (notification.result.contentType !== 'application/json')
        throw new TypeError('Code completion result must use application/json');
      return JSON.parse(
        new TextDecoder().decode(Uint8Array.from(notification.result.bytes)),
      ) as T;
    });
  }

  private effectId(commandIndex: number): string {
    const indexBytes = Uint8Array.of(
      (commandIndex >>> 24) & 0xff,
      (commandIndex >>> 16) & 0xff,
      (commandIndex >>> 8) & 0xff,
      commandIndex & 0xff,
    );
    const digest = createHash('sha256')
      .update(this.options.invocationId)
      .update(Uint8Array.of(0))
      .update(indexBytes)
      .digest('hex');
    return `effect:${digest}`;
  }

  private static wireTarget(target: ServiceInvocationTarget): JsonObject {
    return {
      namespace: target.namespace,
      ...(target.environment === undefined
        ? {}
        : { environment: target.environment }),
      workflow: target.workflow,
      version: target.version ?? '',
      key: target.key ?? '',
      handler: target.handler ?? 'run',
      ...(target.versionTag === undefined
        ? {}
        : { versionTag: target.versionTag }),
    };
  }

  static isJsonValue(value: unknown): value is JsonValue {
    if (value === null) return true;
    if (typeof value === 'string' || typeof value === 'boolean') return true;
    if (typeof value === 'number') return Number.isFinite(value);
    if (Array.isArray(value))
      return value.every((item) => ActivationCommandRecorder.isJsonValue(item));
    if (typeof value === 'object' && value !== null)
      return Object.values(value).every((item) =>
        ActivationCommandRecorder.isJsonValue(item),
      );
    return false;
  }

  private static sameCodeJson(left: JsonValue, right: JsonValue): boolean {
    const leftBytes = ActivationCommandRecorder.codeJsonBytes(left);
    const rightBytes = ActivationCommandRecorder.codeJsonBytes(right);
    return (
      leftBytes.length === rightBytes.length &&
      leftBytes.every((byte, index) => byte === rightBytes[index])
    );
  }

  private static codeJsonBytes(value: JsonValue): number[] {
    const payload = codeInlineJson(value);
    if (payload.kind !== 'inline')
      throw new TypeError('Code JSON value must use the inline codec');
    return payload.bytes;
  }

  private static validatePromiseName(name: string): void {
    if (
      typeof name !== 'string' ||
      name.trim().length === 0 ||
      name.trim() !== name
    )
      throw new TypeError('Code promise name must be non-empty and trimmed');
  }

  private static wireValueOrFailure(value: ValueOrFailure): JsonObject {
    if (value.kind === 'void') return { type: 'void' };
    if (value.kind === 'value') {
      if (!ActivationCommandRecorder.isJsonValue(value.value))
        throw new TypeError('Code promise value must be JSON');
      const contentType = value.contentType ?? 'application/json';
      if (contentType.trim().length === 0 || contentType.trim() !== contentType)
        throw new TypeError(
          'Code promise content type must be non-empty and trimmed',
        );
      return {
        type: 'value',
        bytes: ActivationCommandRecorder.codeJsonBytes(value.value),
        content_type: contentType,
      };
    }
    if (value.code.trim().length === 0 || value.code.trim() !== value.code)
      throw new TypeError(
        'Code promise failure code must be non-empty and trimmed',
      );
    return {
      type: 'failure',
      code: value.code,
      message: value.message,
      retryable: false,
    };
  }
}
