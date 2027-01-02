import type { Scope } from '@flektor-io/client';
import type { HostAdminClient } from '@flektor-io/client';
import { FlektorError, WorkflowRef } from '@flektor-io/core';
import type { JsonValue } from '@flektor-io/types';
import type { HostOperatorMetric } from './host-operators.js';
import type { DefinedHostOperator } from './host-operators.js';
import { WorkflowCircuitBreakers } from './circuit-breakers.js';
import {
  ApplicationExpressionFunctionRegistry,
  ApplicationFunctions,
} from './expression-functions.js';
import {
  type FlektorConnection,
  type ComponentBootstrapOptions,
  type HostOptions,
  type StartExecutionRequest,
  type Worker,
  type WorkflowDefinition,
  type WorkflowRegistration,
  type ExecutionHandle,
  type ExecutionResult,
  type ManagedHost,
  type HostIsolation,
  type LoadedWorkflowDefinition,
  type WorkflowDefinitionLoader,
  WorkflowDefinitionLoadError,
  SessionRuntimeFactory,
} from './runtime-api.js';
import {
  WorkflowTargetResolver,
  type StartOptions,
  type WorkflowTarget,
} from './workflow-target-resolver.js';
import {
  Activations,
  Diagnostics,
  Events,
  Executions,
  Plugins,
  Workflows,
} from './families.js';
import type { ArchiveOperations } from './archive.js';

const DEFAULT_DEFINITION_LOAD_TIMEOUT_MS = 30_000;

type DefinitionLoadWaiter = {
  readonly resolve: () => void;
  readonly reject: (error: unknown) => void;
  readonly signal?: AbortSignal;
  readonly onAbort?: () => void;
  timer?: ReturnType<typeof setTimeout>;
  settled: boolean;
};

type DefinitionLoadEntry = {
  readonly key: string;
  readonly generation: number;
  readonly controller: AbortController;
  readonly waiters: Set<DefinitionLoadWaiter>;
  sharedTimer: ReturnType<typeof setTimeout> | undefined;
  retired: boolean;
  settled: boolean;
};

type SessionLifecycle = {
  readonly definitionLoads: Map<string, DefinitionLoadEntry>;
  nextGeneration: number;
  closed: boolean;
  closePromise: Promise<void> | undefined;
};

function createSessionLifecycle(): SessionLifecycle {
  return {
    definitionLoads: new Map(),
    nextGeneration: 1,
    closed: false,
    closePromise: undefined,
  };
}

export type FlektorCreateOptions = HostOptions & {
  readonly scope: Scope;
  readonly bootstrap?: ComponentBootstrapOptions;
  readonly signal?: AbortSignal;
  readonly isolation?: HostIsolation;
  readonly definitionLoader?: WorkflowDefinitionLoader;
};

export type FlektorConnectOptions = {
  readonly definitionLoader?: WorkflowDefinitionLoader;
};

export type {
  StartOptions,
  WorkflowTarget,
} from './workflow-target-resolver.js';

type ManagedBackend = {
  readonly kind: 'managed';
  readonly owner: ManagedHost;
  readonly runtime: Worker;
  readonly scope: Scope;
  readonly hostOperators: readonly DefinedHostOperator[];
  readonly definitionLoader?: WorkflowDefinitionLoader;
  readonly lifecycle: SessionLifecycle;
};

type RemoteBackend = {
  readonly kind: 'remote';
  readonly runtime: Worker;
  readonly scope: Scope;
  readonly definitionLoader?: WorkflowDefinitionLoader;
  readonly lifecycle: SessionLifecycle;
};

type SessionBackend = ManagedBackend | RemoteBackend;

/** A managed or remote application session with one owner for its client lifecycle. */
export class Flektor implements AsyncDisposable {
  readonly archive: ArchiveOperations;
  readonly workflows: Workflows;
  readonly executions: Executions;
  readonly events: Events;
  readonly activations: Activations;
  readonly plugins: Plugins;
  readonly diagnostics: Diagnostics;
  readonly functions: ApplicationFunctions;
  readonly circuitBreakers: WorkflowCircuitBreakers;
  readonly admin: HostAdminClient | undefined;

  private readonly targetResolver = new WorkflowTargetResolver();

  private constructor(
    private readonly backend: SessionBackend,
    private readonly expressionFunctionRegistry: ApplicationExpressionFunctionRegistry,
  ) {
    this.archive = backend.runtime.archive;
    this.functions = new ApplicationFunctions(
      expressionFunctionRegistry,
      backend.kind === 'managed',
    );
    this.circuitBreakers = new WorkflowCircuitBreakers(
      backend.scope,
      (request) => {
        if (backend.kind !== 'managed')
          throw new FlektorError(
            'APP.SDK.CIRCUIT_BREAKER_CONTROL_UNAVAILABLE',
            'workflow circuit-breaker control requires a managed in-process Host',
            undefined,
          );
        return backend.owner.workflowCircuitBreakerControl(request);
      },
    );
    this.workflows = new Workflows(
      backend.runtime,
      (definition) =>
        backend.kind === 'managed'
          ? applyHostOperatorSensitivity(definition, backend.hostOperators)
          : definition,
      (definition) => {
        if (backend.kind === 'managed')
          expressionFunctionRegistry.validateWorkflow(definition);
      },
    );
    this.executions = new Executions(backend.runtime);
    this.events = new Events(backend.runtime);
    this.activations = new Activations();
    this.plugins = new Plugins(backend.runtime);
    this.diagnostics = new Diagnostics(backend.runtime);
    this.admin = backend.kind === 'managed' ? backend.owner.admin : undefined;
  }

  static async create(options: FlektorCreateOptions): Promise<Flektor> {
    const {
      scope,
      signal,
      bootstrap,
      isolation,
      definitionLoader,
      ...hostOptions
    } = options;
    const expressionFunctionRegistry =
      new ApplicationExpressionFunctionRegistry();
    const owner = await SessionRuntimeFactory.createManaged(
      hostOptions,
      scope,
      signal,
      bootstrap,
      isolation,
      expressionFunctionRegistry,
    );
    return new Flektor(
      {
        kind: 'managed',
        owner,
        runtime: owner.worker(),
        scope,
        hostOperators: options.hostOperators ?? [],
        ...(definitionLoader === undefined ? {} : { definitionLoader }),
        lifecycle: createSessionLifecycle(),
      },
      expressionFunctionRegistry,
    );
  }

  static async connect(
    connection: FlektorConnection,
    options: FlektorConnectOptions = {},
  ): Promise<Flektor> {
    const runtime = await SessionRuntimeFactory.connectRemote(connection);
    return new Flektor(
      {
        kind: 'remote',
        runtime,
        scope: connection.scope,
        ...(options.definitionLoader === undefined
          ? {}
          : { definitionLoader: options.definitionLoader }),
        lifecycle: createSessionLifecycle(),
      },
      new ApplicationExpressionFunctionRegistry(),
    );
  }

  withScope(scope: Partial<Pick<Scope, 'project' | 'environment'>>): Flektor {
    const nextScope: Scope = {
      ...this.backend.scope,
      ...scope,
    };
    const runtime = this.backend.runtime.withScope(nextScope);
    const backend: SessionBackend =
      this.backend.kind === 'managed'
        ? { ...this.backend, runtime, scope: nextScope }
        : { ...this.backend, runtime, scope: nextScope };
    return new Flektor(backend, this.expressionFunctionRegistry);
  }

  get scope(): Scope {
    return this.backend.scope;
  }

  hostOperatorMetrics(): readonly HostOperatorMetric[] {
    return this.backend.kind === 'managed'
      ? this.backend.owner.hostOperatorMetrics()
      : [];
  }

  async register(
    definition: WorkflowDefinition,
  ): Promise<WorkflowRegistration> {
    return this.workflows.register(definition);
  }

  async run(
    target: WorkflowTarget,
    input: JsonValue,
    options: StartOptions = {},
  ): Promise<ExecutionResult> {
    if (options.signal?.aborted) throw Flektor.cancellationError();
    const { signal, ...startOptions } = options;
    const handle = await this.start(target, input, startOptions);
    return this.awaitResult(handle, signal);
  }

  async start(
    target: WorkflowTarget,
    input: JsonValue,
    options: StartOptions = {},
  ): Promise<ExecutionHandle> {
    this.ensureOpen();
    const resolved = this.targetResolver.resolve(
      target,
      options,
      this.backend.scope,
    );
    const request: StartExecutionRequest = {
      workflow: resolved.workflow,
      input,
      scope: resolved.scope ?? this.backend.scope,
      ...(options.profile === undefined ? {} : { profile: options.profile }),
      ...(options.featureDecisionSnapshot === undefined
        ? {}
        : { featureDecisionSnapshot: options.featureDecisionSnapshot }),
      ...(options.executionId === undefined
        ? {}
        : { executionId: options.executionId }),
      ...(options.runId === undefined ? {} : { runId: options.runId }),
      ...(options.requestId === undefined
        ? {}
        : { requestId: options.requestId }),
      ...(options.idempotencyKey === undefined
        ? {}
        : { idempotencyKey: options.idempotencyKey }),
      ...(options.includeNodeOutputs === undefined
        ? {}
        : { includeNodeOutputs: options.includeNodeOutputs }),
      ...(options.timeoutMs === undefined
        ? {}
        : { timeoutMs: options.timeoutMs }),
      ...(options.signal === undefined ? {} : { signal: options.signal }),
    };
    try {
      return await this.backend.runtime.start(request);
    } catch (error) {
      const loader = this.backend.definitionLoader;
      if (!loader || !isWorkflowVersionMiss(error)) throw error;
      let workflow: ReturnType<typeof selectWorkflow>;
      try {
        workflow = selectWorkflow(request.workflow);
      } catch {
        throw error;
      }
      if (workflow.versionTag !== undefined) throw error;
      const version = workflow.version ?? '1.0.0';
      await this.loadMissingDefinition(
        loader,
        workflow.id,
        version,
        request.scope ?? this.backend.scope,
        options.signal,
        options.definitionLoadTimeoutMs,
      );
      this.ensureOpen();
      return this.backend.runtime.start(request);
    }
  }

  private async loadMissingDefinition(
    loader: WorkflowDefinitionLoader,
    workflowId: string,
    version: string,
    scope: Scope,
    signal: AbortSignal | undefined,
    timeoutMs: number | undefined,
  ): Promise<void> {
    this.ensureOpen();
    const key = JSON.stringify([
      scope.organization,
      scope.project,
      scope.environment,
      workflowId,
      version,
    ]);
    let entry = this.backend.lifecycle.definitionLoads.get(key);
    const isNew = entry === undefined;
    if (entry === undefined) {
      const createdEntry: DefinitionLoadEntry = {
        key,
        generation: this.backend.lifecycle.nextGeneration,
        controller: new AbortController(),
        waiters: new Set(),
        sharedTimer: undefined,
        retired: false,
        settled: false,
      };
      this.backend.lifecycle.nextGeneration += 1;
      entry = createdEntry;
      this.backend.lifecycle.definitionLoads.set(key, createdEntry);
      createdEntry.sharedTimer = setTimeout(() => {
        this.finishDefinitionLoad(
          createdEntry,
          {
            ok: false,
            error: workflowLoadFailure(
              new WorkflowDefinitionLoadError('retryable'),
              'retryable',
            ),
          },
          true,
        );
      }, DEFAULT_DEFINITION_LOAD_TIMEOUT_MS);
    }
    const currentEntry = entry;
    const waiterPromise = this.waitForDefinitionLoad(
      currentEntry,
      signal,
      timeoutMs ?? DEFAULT_DEFINITION_LOAD_TIMEOUT_MS,
    );
    if (isNew && currentEntry.waiters.size > 0)
      void this.fetchAndRegisterDefinition(
        currentEntry,
        loader,
        workflowId,
        version,
        scope,
      );
    return waiterPromise;
  }

  private async fetchAndRegisterDefinition(
    entry: DefinitionLoadEntry,
    loader: WorkflowDefinitionLoader,
    workflowId: string,
    version: string,
    scope: Scope,
  ): Promise<void> {
    try {
      const loaded = await loader(
        workflowId,
        version,
        scope,
        entry.controller.signal,
      );
      if (!this.isActiveDefinitionLoad(entry)) return;
      const identity = workflowDefinitionId(loaded.definition);
      if (
        identity !== workflowId ||
        typeof loaded.expectedDigest !== 'string' ||
        !loaded.expectedDigest.trim()
      ) {
        throw new FlektorError(
          'FLEKTOR.HOST.WORKFLOW_LOAD_FAILED',
          'workflow definition loader returned an invalid definition',
          { classification: 'terminal' },
          {
            scope: 'sdk',
            origin: {
              namespace: 'FLEKTOR.HOST',
              code: 'WORKFLOW_LOAD_FAILED',
            },
          },
        );
      }
      try {
        await this.workflowsForScope(scope).register(
          { id: workflowId, version, document: loaded.definition },
          loaded.expectedDigest,
        );
      } catch (error) {
        if (isWorkflowDigestMismatch(error))
          throw new FlektorError(
            'FLEKTOR.HOST.WORKFLOW_DIGEST_MISMATCH',
            'workflow definition digest does not match the loaded definition',
            undefined,
            {
              scope: 'sdk',
              origin: {
                namespace: 'FLEKTOR.HOST',
                code: 'WORKFLOW_DIGEST_MISMATCH',
              },
            },
          );
        throw error;
      }
      this.finishDefinitionLoad(entry, { ok: true }, false);
    } catch (error) {
      if (!this.isActiveDefinitionLoad(entry)) return;
      if (
        error instanceof FlektorError &&
        error.code.startsWith('FLEKTOR.HOST.')
      ) {
        this.finishDefinitionLoad(entry, { ok: false, error }, false);
        return;
      }
      if (isWorkflowRegistryFull(error))
        this.finishDefinitionLoad(
          entry,
          {
            ok: false,
            error: new FlektorError(
              'FLEKTOR.HOST.WORKFLOW_REGISTRY_FULL',
              'workflow definition registry reached its configured limit',
              undefined,
              {
                scope: 'sdk',
                origin: {
                  namespace: 'FLEKTOR.HOST',
                  code: 'WORKFLOW_REGISTRY_FULL',
                },
              },
            ),
          },
          false,
        );
      else
        this.finishDefinitionLoad(
          entry,
          {
            ok: false,
            error: workflowLoadFailure(
              error,
              error instanceof WorkflowDefinitionLoadError
                ? error.classification
                : 'terminal',
            ),
          },
          false,
        );
    }
  }

  private waitForDefinitionLoad(
    entry: DefinitionLoadEntry,
    signal: AbortSignal | undefined,
    timeoutMs: number,
  ): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      let waiter!: DefinitionLoadWaiter;
      waiter = {
        resolve,
        reject,
        ...(signal === undefined
          ? {}
          : {
              signal,
              onAbort: () =>
                this.finishDefinitionWaiter(entry, waiter, {
                  ok: false,
                  error: Flektor.cancellationError(),
                }),
            }),
        settled: false,
      };
      entry.waiters.add(waiter);
      waiter.timer = setTimeout(() => {
        this.finishDefinitionWaiter(entry, waiter, {
          ok: false,
          error: workflowLoadFailure(
            new WorkflowDefinitionLoadError('retryable'),
            'retryable',
          ),
        });
      }, timeoutMs);
      if (signal !== undefined && waiter.onAbort !== undefined) {
        if (signal.aborted) waiter.onAbort();
        else signal.addEventListener('abort', waiter.onAbort, { once: true });
      }
    });
  }

  private finishDefinitionWaiter(
    entry: DefinitionLoadEntry,
    waiter: DefinitionLoadWaiter,
    outcome:
      | { readonly ok: true }
      | { readonly ok: false; readonly error: unknown },
  ): void {
    if (waiter.settled) return;
    waiter.settled = true;
    if (waiter.timer !== undefined) clearTimeout(waiter.timer);
    if (waiter.signal !== undefined && waiter.onAbort !== undefined)
      waiter.signal.removeEventListener('abort', waiter.onAbort);
    entry.waiters.delete(waiter);
    if (outcome.ok) waiter.resolve();
    else waiter.reject(outcome.error);
    if (!entry.retired && entry.waiters.size === 0)
      this.finishDefinitionLoad(
        entry,
        { ok: false, error: Flektor.cancellationError() },
        true,
      );
  }

  private finishDefinitionLoad(
    entry: DefinitionLoadEntry,
    outcome:
      | { readonly ok: true }
      | { readonly ok: false; readonly error: unknown },
    abortLoader: boolean,
  ): void {
    if (entry.retired) return;
    entry.retired = true;
    entry.settled = true;
    if (this.backend.lifecycle.definitionLoads.get(entry.key) === entry)
      this.backend.lifecycle.definitionLoads.delete(entry.key);
    if (entry.sharedTimer !== undefined) clearTimeout(entry.sharedTimer);
    if (abortLoader && !entry.controller.signal.aborted)
      entry.controller.abort();
    for (const waiter of [...entry.waiters])
      this.finishDefinitionWaiter(entry, waiter, outcome);
  }

  private isActiveDefinitionLoad(entry: DefinitionLoadEntry): boolean {
    return (
      !this.backend.lifecycle.closed &&
      !entry.retired &&
      this.backend.lifecycle.definitionLoads.get(entry.key) === entry
    );
  }

  private workflowsForScope(scope: Scope): Workflows {
    if (WorkflowTargetResolver.sameScope(scope, this.backend.scope))
      return this.workflows;
    const runtime = this.backend.runtime.withScope(scope);
    return new Workflows(
      runtime,
      (definition) =>
        this.backend.kind === 'managed'
          ? applyHostOperatorSensitivity(definition, this.backend.hostOperators)
          : definition,
      (definition) => {
        if (this.backend.kind === 'managed')
          this.expressionFunctionRegistry.validateWorkflow(definition);
      },
    );
  }

  get endpoint(): string | undefined {
    return this.backend.kind === 'managed'
      ? this.backend.owner.endpoint
      : undefined;
  }

  get token(): string | undefined {
    return this.backend.kind === 'managed'
      ? this.backend.owner.token
      : undefined;
  }

  connection(): FlektorConnection | undefined {
    if (this.backend.kind !== 'managed') return undefined;
    return {
      endpoint: this.backend.owner.endpoint,
      ...(this.backend.owner.token === undefined
        ? {}
        : { token: this.backend.owner.token }),
      scope: this.backend.scope,
    };
  }

  close(): Promise<void> {
    const lifecycle = this.backend.lifecycle;
    if (lifecycle.closePromise !== undefined) return lifecycle.closePromise;
    lifecycle.closed = true;
    lifecycle.closePromise = Promise.resolve().then(() => {
      for (const entry of [...lifecycle.definitionLoads.values()])
        this.finishDefinitionLoad(
          entry,
          { ok: false, error: Flektor.cancellationError() },
          true,
        );
      return this.closeBackend();
    });
    return lifecycle.closePromise;
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private async awaitResult(
    handle: ExecutionHandle,
    signal?: AbortSignal,
  ): Promise<ExecutionResult> {
    if (signal === undefined) {
      try {
        return await handle.result();
      } finally {
        await handle.close();
      }
    }
    if (signal.aborted) {
      await handle.close();
      throw Flektor.cancellationError();
    }

    let rejectCancellation: (error: FlektorError) => void = () => undefined;
    const cancellation = new Promise<never>((_resolve, reject) => {
      rejectCancellation = reject;
    });
    const onAbort = (): void => rejectCancellation(Flektor.cancellationError());
    signal.addEventListener('abort', onAbort, { once: true });
    try {
      if (signal.aborted) onAbort();
      return await Promise.race([handle.result(), cancellation]);
    } finally {
      signal.removeEventListener('abort', onAbort);
      await handle.close();
    }
  }

  private async closeBackend(): Promise<void> {
    if (this.backend.kind === 'managed') await this.backend.owner.close();
    else await this.backend.runtime.close();
  }

  private ensureOpen(): void {
    if (this.backend.lifecycle.closed)
      throw new FlektorError('RUNTIME_CLOSED', 'Runtime is closed');
  }

  private static cancellationError(): FlektorError {
    return new FlektorError('CANCELLED', 'Operation was cancelled');
  }
}

export function applyHostOperatorSensitivity(
  definition: WorkflowDefinition,
  operators: readonly DefinedHostOperator[],
): WorkflowDefinition {
  if (operators.length === 0) return definition;
  const sensitivePaths = new Map(
    operators.map((operator) => [operator.kind.toUpperCase(), operator]),
  );
  const prepare = (input: unknown): unknown => {
    if (isRecord(input) && 'document' in input)
      return { ...input, document: prepare(input.document) };
    if (isRecord(input) && typeof input.toJSON === 'function')
      return prepare(input.toJSON());
    const document = input;
    if (
      !isRecord(document) ||
      !isRecord(document.workflow) ||
      !Array.isArray(document.nodes)
    )
      return document;
    const paths = new Set<string>(
      Array.isArray(document.workflow.sensitiveData)
        ? document.workflow.sensitiveData.filter(
            (path): path is string => typeof path === 'string',
          )
        : [],
    );
    collectHostOperatorPaths(document.nodes, 'nodes', sensitivePaths, paths);
    if (isRecord(document.fragments)) {
      for (const [fragmentId, fragment] of Object.entries(document.fragments))
        if (isRecord(fragment) && Array.isArray(fragment.nodes))
          collectHostOperatorPaths(
            fragment.nodes,
            `fragments.${fragmentId}.nodes`,
            sensitivePaths,
            paths,
          );
    }
    return {
      ...document,
      workflow: {
        ...document.workflow,
        ...(paths.size === 0 ? {} : { sensitiveData: [...paths].sort() }),
      },
    };
  };
  return prepare(definition) as WorkflowDefinition;
}

function collectHostOperatorPaths(
  nodes: readonly unknown[],
  prefix: string,
  operators: ReadonlyMap<string, DefinedHostOperator>,
  paths: Set<string>,
): void {
  for (const node of nodes) {
    if (
      !isRecord(node) ||
      typeof node.id !== 'string' ||
      typeof node.operation !== 'string'
    )
      continue;
    const operator = operators.get(node.operation.toUpperCase());
    if (operator === undefined) continue;
    for (const path of operator.sensitiveInputPaths ?? [])
      paths.add(`${prefix}.${node.id}.input.${jsonPointerToDotPath(path)}`);
    for (const path of operator.sensitiveOutputPaths ?? [])
      paths.add(`${prefix}.${node.id}.output.${jsonPointerToDotPath(path)}`);
  }
}

function jsonPointerToDotPath(pointer: string): string {
  return pointer
    .slice(1)
    .split('/')
    .map((part) => part.replaceAll('~1', '/').replaceAll('~0', '~'))
    .join('.');
}

function workflowDefinitionId(
  definition: LoadedWorkflowDefinition['definition'],
): string | undefined {
  const candidate = definition as unknown as {
    readonly apiVersion?: unknown;
    readonly workflow?: { readonly id?: unknown };
    readonly toJSON?: () => unknown;
  };
  const document =
    typeof candidate.toJSON === 'function'
      ? (candidate.toJSON() as typeof candidate)
      : candidate;
  const workflowId = document.workflow?.id;
  if (typeof workflowId !== 'string') return undefined;
  return workflowId;
}

function isWorkflowVersionMiss(error: unknown): boolean {
  return (
    error instanceof FlektorError &&
    (error.code === 'EXECUTION_NOT_FOUND' ||
      (error.origin?.namespace === 'FLEKTOR.HOST' &&
        error.origin.code === 'WORKFLOW_VERSION_NOT_FOUND'))
  );
}

function selectWorkflow(value: StartExecutionRequest['workflow']): {
  id: string;
  version?: string;
  versionTag?: string;
} {
  if (typeof value === 'string') return { id: value };
  if (value instanceof WorkflowRef)
    return {
      id: value.workflowId,
      ...(value.version === undefined ? {} : { version: value.version }),
      ...(value.versionTag === undefined
        ? {}
        : { versionTag: value.versionTag }),
    };
  if ('workflowId' in value)
    return {
      id: value.workflowId,
      version: value.workflowVersion,
    };
  return {
    id: value.id,
    ...(value.version === undefined ? {} : { version: value.version }),
  };
}

function isWorkflowDigestMismatch(error: unknown): boolean {
  return (
    error instanceof FlektorError &&
    (error.code === 'FLEKTOR.HOST.WORKFLOW_DIGEST_MISMATCH' ||
      (error.origin?.namespace === 'FLEKTOR.HOST' &&
        error.origin.code === 'WORKFLOW_DIGEST_MISMATCH'))
  );
}

function isWorkflowRegistryFull(error: unknown): boolean {
  return (
    error instanceof FlektorError &&
    (error.code === 'FLEKTOR.HOST.WORKFLOW_REGISTRY_FULL' ||
      (error.origin?.namespace === 'FLEKTOR.HOST' &&
        error.origin.code === 'WORKFLOW_REGISTRY_FULL'))
  );
}

function workflowLoadFailure(
  cause: unknown,
  classification: 'retryable' | 'terminal' | 'pausable',
): FlektorError {
  return new FlektorError(
    'FLEKTOR.HOST.WORKFLOW_LOAD_FAILED',
    'workflow definition could not be loaded',
    { classification },
    {
      scope: 'sdk',
      origin: {
        namespace: 'FLEKTOR.HOST',
        code: 'WORKFLOW_LOAD_FAILED',
      },
      cause,
    },
  );
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
