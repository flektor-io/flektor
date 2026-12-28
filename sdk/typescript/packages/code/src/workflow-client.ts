import type { CodeFuture, ServiceInvocationTarget } from './code.js';
import type { CodeExecutionRef } from './code-types.js';
import type { CodeContext } from './code-context.js';
import type { JsonValue } from '@flektor-io/types';

export class WorkflowClient {
  constructor(
    private readonly context: CodeContext,
    private readonly target: ServiceInvocationTarget,
  ) {}

  run<T extends JsonValue>(
    payload: JsonValue,
    contentType = 'application/json',
  ): CodeFuture<T> | Promise<T> {
    return this.context.call<T>(this.target, payload, contentType);
  }

  callAsync(
    payload: JsonValue,
    contentType = 'application/json',
    idempotencyKey = '',
  ): void | Promise<void> {
    const key =
      idempotencyKey ||
      `workflow-call/${this.context.invocationId() ?? 'unknown'}/${this.target.workflow}/${this.target.version ?? this.target.versionTag}`;
    return this.context.send(this.target, payload, contentType, key);
  }

  attach(
    execution: CodeExecutionRef,
  ): CodeFuture<CodeExecutionRef> | Promise<CodeFuture<CodeExecutionRef>> {
    return this.context.attach(execution);
  }

  output<T extends JsonValue>(
    execution: CodeExecutionRef,
  ): CodeFuture<T> | Promise<T> {
    return this.context.outputOf<T>(execution);
  }
}
