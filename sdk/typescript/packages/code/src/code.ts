import type { CodeContext } from './code-context.js';
import { futureTreeToWire } from './code-limits.js';
import type { JsonObject, JsonValue } from '@flektor-io/types';
import type { WorkflowExtensionRegistration } from '@flektor-io/core';
import type {
  ActivityDefinition,
  CodeWorkflowDefinition,
  CodeWorkflowManifest,
  CodeWorkflowRun,
  DurableFutureTree,
  ValueOrFailure,
} from './code-types.js';

export * from './code-types.js';

export const MAX_AWAKEABLE_TTL_MS = 86_400_000;

export class CodeFuture<T extends JsonValue = JsonValue> {
  readonly tree: DurableFutureTree;
  readonly deadlines: readonly number[];
  private readonly waiter: (() => Promise<T>) | undefined;

  constructor(
    tree: DurableFutureTree,
    deadlines: readonly number[] = [],
    waiter?: () => Promise<T>,
  ) {
    this.tree = tree;
    this.deadlines = deadlines;
    this.waiter = waiter;
  }

  static completion<T extends JsonValue = JsonValue>(
    id: number,
  ): CodeFuture<T> {
    return new CodeFuture<T>({ kind: 'completion', id });
  }

  wait(): Promise<T> {
    return this.waiter
      ? this.waiter()
      : Promise.reject(
          new Error('durable future has no local completion adapter'),
        );
  }

  then<TResult1 = T, TResult2 = never>(
    onfulfilled?: ((value: T) => TResult1 | PromiseLike<TResult1>) | null,
    onrejected?: ((reason: unknown) => TResult2 | PromiseLike<TResult2>) | null,
  ): PromiseLike<TResult1 | TResult2> {
    return this.wait().then(onfulfilled, onrejected);
  }

  toJSON(): JsonObject {
    return {
      future: futureTreeToWire(this.tree),
      deadlines: [...this.deadlines],
    };
  }
}

export type {
  CodeContextOptions,
  CodeTarget,
  WorkflowContextOptions,
  WorkflowTarget,
} from './code-context.js';
export {
  CodeContext,
  WorkflowContext,
} from './code-context.js';
export { CodeVersionUnsupportedError } from './code-version.js';
export { WorkflowClient } from './workflow-client.js';

export function defineCodeWorkflow<
  Input extends JsonValue = JsonValue,
  Output extends JsonValue = JsonValue,
>(options: {
  readonly id: string;
  readonly version?: string;
  readonly inputSchema?: JsonObject;
  readonly outputSchema?: JsonObject;
  readonly capabilities?: readonly string[];
  readonly sdkVersion?: string;
  readonly run: CodeWorkflowRun<Input, Output>;
}): CodeWorkflowDefinition<Input, Output> {
  const version = options.version ?? '1.0.0';
  const definition = {
    id: options.id,
    version,
    run: options.run,
    manifest: {
      protocol: { min: 1, max: 1 },
      sdk: { language: 'typescript', version: options.sdkVersion ?? '1.0.0' },
      codeVersion: version,
      commands: ['version'],
      capabilities: [...(options.capabilities ?? [])],
      handlers: [
        {
          name: 'run',
          kind: 'workflow_main',
          input: {
            contentType: 'application/json',
            ...(options.inputSchema === undefined
              ? {}
              : { schema: options.inputSchema }),
          },
          output: {
            contentType: 'application/json',
            ...(options.outputSchema === undefined
              ? {}
              : { schema: options.outputSchema }),
          },
          concurrency: 'per_key',
        },
      ],
    } as CodeWorkflowManifest,
  };
  return {
    ...definition,
    registrationRequest(context): WorkflowExtensionRegistration {
      if (!context.workerId.trim())
        throw new TypeError('worker id must not be empty');
      const manifestBytes = new TextEncoder().encode(JSON.stringify(definition.manifest));
      return {
        ownerKey: 'code',
        methodPath: '/flektor.code.v1.CodeService/RegisterWorkflow',
        request: {
          scope: context.scope,
          request_id: context.requestId,
          idempotency_key: context.idempotencyKey,
          workflow_id: definition.id,
          workflow_version: definition.version,
          manifest_json: manifestBytes as unknown as JsonValue,
          worker_id: context.workerId,
        } as JsonObject,
      };
    },
  };
}

export const workflow = defineCodeWorkflow;

export function activity<
  Input extends JsonValue = JsonValue,
  Output extends JsonValue = JsonValue,
>(
  id: string,
  run: (input: Input) => Output | Promise<Output>,
): ActivityDefinition<Input, Output> {
  if (!id.trim()) throw new TypeError('activity id must not be empty');
  return { id: id.trim(), version: '1.0.0', run };
}
