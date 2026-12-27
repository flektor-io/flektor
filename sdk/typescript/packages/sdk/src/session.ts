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

const DEFAULT_DEFINITION_LOAD_TIMEOUT_MS = 30_000;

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
  readonly definitionLoads: Map<string, Promise<void>>;
};

type RemoteBackend = {
  readonly kind: 'remote';
  readonly runtime: Worker;
  readonly scope: Scope;
  readonly definitionLoader?: WorkflowDefinitionLoader;
  readonly definitionLoads: Map<string, Promise<void>>;
};

type SessionBackend = ManagedBackend | RemoteBackend;

/** A managed or remote application session with one owner for its client lifecycle. */
export class Flektor implements AsyncDisposable {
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
  private closePromise: Promise<void> | undefined;

  private constructor(
    private readonly backend: SessionBackend,
    private readonly expressionFunctionRegistry: ApplicationExpressionFunctionRegistry,
  ) {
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
        definitionLoads: new Map(),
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
        definitionLoads: new Map(),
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

  run(
    target: WorkflowTarget,
    input: JsonValue,
    options: StartOptions = {},
  ): Promise<ExecutionResult> {
    return this.runWithOptions(target, input, options);
  }

  async runWithOptions(
    target: WorkflowTarget,
    input: JsonValue,
    options: StartOptions = {},
  ): Promise<ExecutionResult> {
    if (options.signal?.aborted) throw Flektor.cancellationError();
    const { signal, ...startOptions } = options;
    const handle = await this.startWithOptions(target, input, startOptions);
    return this.awaitResult(handle, signal);
  }

  start(
    target: WorkflowTarget,
    input: JsonValue,
    options: StartOptions = {},
  ): Promise<ExecutionHandle> {
    return this.startWithOptions(target, input, options);
  }

  async startWithOptions(
    target: WorkflowTarget,
    input: JsonValue,
    options: StartOptions = {},
  ): Promise<ExecutionHandle> {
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
        request.signal,
        request.timeoutMs,
      );
      return this.backend.runtime.start(request);
    }
  }

  private async loadMissingDefinition(
    loader: WorkflowDefinitionLoader,
    workflowId: string,
    version: string,
    scope: Scope,
    parentSignal: AbortSignal | undefined,
    timeoutMs: number | undefined,
  ): Promise<void> {
    const key = JSON.stringify([
      scope.organization,
      scope.project,
      scope.environment,
      workflowId,
      version,
    ]);
    const existing = this.backend.definitionLoads.get(key);
    if (existing !== undefined) {
      await awaitWithAbort(existing, parentSignal);
      return;
    }
    const pending = this.fetchAndRegisterDefinition(
      loader,
      workflowId,
      version,
      scope,
      parentSignal,
      timeoutMs,
    );
    this.backend.definitionLoads.set(key, pending);
    try {
      await pending;
    } finally {
      if (this.backend.definitionLoads.get(key) === pending)
        this.backend.definitionLoads.delete(key);
    }
  }

  private async fetchAndRegisterDefinition(
    loader: WorkflowDefinitionLoader,
    workflowId: string,
    version: string,
    scope: Scope,
    parentSignal: AbortSignal | undefined,
    timeoutMs: number | undefined,
  ): Promise<void> {
    if (parentSignal?.aborted) throw Flektor.cancellationError();
    const timeoutController = new AbortController();
    const signal =
      parentSignal === undefined
        ? timeoutController.signal
        : AbortSignal.any([parentSignal, timeoutController.signal]);
    const deadlineMs = timeoutMs ?? DEFAULT_DEFINITION_LOAD_TIMEOUT_MS;
    if (!Number.isInteger(deadlineMs) || deadlineMs < 1)
      throw new FlektorError(
        'INVALID_INPUT',
        'workflow definition load timeout must be a positive integer',
      );
    let timer: ReturnType<typeof setTimeout> | undefined;
    let timedOut = false;
    const timeoutPromise = new Promise<never>((_resolve, reject) => {
      timer = setTimeout(() => {
        timedOut = true;
        timeoutController.abort();
        reject(new WorkflowDefinitionLoadError('retryable'));
      }, deadlineMs);
    });
    try {
      const loaded = await Promise.race([
        loader(workflowId, version, scope, signal),
        timeoutPromise,
        abortSignalPromise(signal),
      ]);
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
        await this.workflows.register(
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
    } catch (error) {
      if (signal.aborted && parentSignal?.aborted)
        throw Flektor.cancellationError();
      if (
        error instanceof FlektorError &&
        error.code.startsWith('FLEKTOR.HOST.')
      )
        throw error;
      if (isWorkflowRegistryFull(error))
        throw new FlektorError(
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
        );
      const classification = timedOut
        ? 'retryable'
        : error instanceof WorkflowDefinitionLoadError
          ? error.classification
          : 'terminal';
      throw new FlektorError(
        'FLEKTOR.HOST.WORKFLOW_LOAD_FAILED',
        'workflow definition could not be loaded',
        { classification },
        {
          scope: 'sdk',
          origin: {
            namespace: 'FLEKTOR.HOST',
            code: 'WORKFLOW_LOAD_FAILED',
          },
          cause: error,
        },
      );
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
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
    this.closePromise ??= this.closeBackend();
    return this.closePromise;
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

function abortSignalPromise(signal: AbortSignal): Promise<never> {
  return new Promise((_resolve, reject) => {
    if (signal.aborted) {
      reject(new FlektorError('CANCELLED', 'workflow start was cancelled'));
      return;
    }
    signal.addEventListener(
      'abort',
      () =>
        reject(new FlektorError('CANCELLED', 'workflow start was cancelled')),
      { once: true },
    );
  });
}

function awaitWithAbort<T>(
  promise: Promise<T>,
  signal: AbortSignal | undefined,
): Promise<T> {
  if (signal === undefined) return promise;
  if (signal.aborted)
    return Promise.reject(
      new FlektorError('CANCELLED', 'workflow start was cancelled'),
    );
  return Promise.race([promise, abortSignalPromise(signal)]);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
