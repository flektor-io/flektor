import type {
  NegotiatedSession,
  Scope,
  StartNodeTestResponse,
  HumanTaskView,
} from '@flektor-io/client';
import type { JsonObject, JsonValue } from '@flektor-io/types';
import type {
  ControlInfo,
  EffectiveConfig,
  HostStatus,
  CommandReceiptResult,
  ExecutionPage,
  ExecutionQuery,
  ExecutionVisibilityCount,
  ExecutionVisibilityCountRequest,
  ExecutionVisibilityPage,
  ExecutionVisibilityQuery,
  ExecutionReference,
  ExecutionSnapshot,
  EventPublishOptions,
  SourceBindingOptions,
  NodeTestHandle,
  OperatorDefinition,
  OperatorRegistration,
  PendingGateReceipt,
  PendingStatus,
  PromiseError,
  PromiseReceipt,
  PromiseRef,
  PromiseView,
  MessageOptions,
  QueryOptions,
  QueryResult,
  ReplayExport,
  SignalReceipt,
  StartNodeTestOptions,
  TimelinePage,
  TimelineQuery,
  UpdateReceipt,
  UpdateResult,
  Worker,
} from './runtime-api.js';
import { Migrations } from './migrations.js';
import { BatchOperations } from './batch.js';
export { BatchOperations } from './batch.js';
export { Workflows } from './workflows.js';
export type {
  WorkflowRegistrationBatchItem,
  WorkflowRegistrationBatchOptions,
} from './workflows.js';

export class Executions {
  readonly migrations: Migrations;
  readonly batch: BatchOperations;

  constructor(private readonly runtime: Worker) {
    this.migrations = new Migrations(runtime);
    this.batch = new BatchOperations(runtime);
  }

  list(query?: ExecutionQuery): Promise<ExecutionPage> {
    return this.runtime.listExecutions(query);
  }

  search(query?: ExecutionVisibilityQuery): Promise<ExecutionVisibilityPage> {
    return this.runtime.searchExecutions(query);
  }

  count(
    query?: ExecutionVisibilityCountRequest,
  ): Promise<ExecutionVisibilityCount> {
    return this.runtime.countExecutions(query);
  }

  get(
    execution: ExecutionReference,
    scope?: Scope,
  ): Promise<ExecutionSnapshot> {
    return this.runtime.getExecution(execution, scope);
  }

  signal<T extends JsonValue>(
    execution: ExecutionReference,
    name: string,
    payload: T,
    options?: MessageOptions,
  ): Promise<SignalReceipt> {
    return this.runtime.signal(execution, name, payload, options);
  }

  query<T extends JsonValue, R extends JsonValue = JsonValue>(
    execution: ExecutionReference,
    name: string,
    payload: T,
    options?: QueryOptions,
  ): Promise<QueryResult<R>> {
    return this.runtime.query<T, R>(execution, name, payload, options);
  }

  update<T extends JsonValue>(
    execution: ExecutionReference,
    name: string,
    payload: T,
    options?: MessageOptions,
  ): Promise<UpdateReceipt> {
    return this.runtime.update(execution, name, payload, options);
  }

  updateResult<R extends JsonValue = JsonValue>(
    execution: ExecutionReference,
    updateId: string,
    options?: QueryOptions,
  ): Promise<UpdateResult<R>> {
    return this.runtime.updateResult<R>(execution, updateId, options);
  }

  /** Returns every human task of an execution, ordered by task ID. */
  humanTasks(
    execution: ExecutionReference,
    scope?: Scope,
  ): Promise<readonly HumanTaskView[]> {
    return this.runtime.humanTasks(execution, scope);
  }

  pendingStatus(
    execution: ExecutionReference,
    scope?: Scope,
  ): Promise<PendingStatus> {
    return this.runtime.pendingStatus(execution, scope);
  }

  holdPendingGate(
    options: Parameters<Worker['holdPendingGate']>[0],
  ): Promise<PendingGateReceipt> {
    return this.runtime.holdPendingGate(options);
  }

  releasePendingGate(
    options: Parameters<Worker['releasePendingGate']>[0],
  ): Promise<PendingGateReceipt> {
    return this.runtime.releasePendingGate(options);
  }

  timeline(query: TimelineQuery): Promise<TimelinePage> {
    return this.runtime.timeline(query);
  }

  trace(execution: ExecutionReference, scope?: Scope): Promise<JsonValue> {
    return this.runtime.executionTrace(execution, scope);
  }

  explainReadiness(
    execution: ExecutionReference,
    options?: { readonly node?: string; readonly scope?: Scope },
  ): Promise<JsonValue> {
    return this.runtime.explainReadiness(execution, options);
  }

  setCapture(options: Parameters<Worker['setCapture']>[0]) {
    return this.runtime.setCapture(options);
  }

  controlReceipt(
    execution: ExecutionReference,
    commandId: string,
    scope?: Scope,
  ): Promise<CommandReceiptResult> {
    return this.runtime.controlReceipt(execution, commandId, scope);
  }

  exportReplay(
    execution: ExecutionReference,
    scope?: Scope,
  ): Promise<ReplayExport> {
    return this.runtime.exportReplay(execution, scope);
  }

  previewRestart(options: Parameters<Worker['previewRestart']>[0]) {
    return this.runtime.previewRestart(options);
  }

  restartAsNew(options: Parameters<Worker['restartAsNew']>[0]) {
    return this.runtime.restartAsNew(options);
  }

  previewReset(options: Parameters<Worker['previewReset']>[0]) {
    return this.runtime.previewReset(options);
  }

  resetToPoint(options: Parameters<Worker['resetToPoint']>[0]) {
    return this.runtime.resetToPoint(options);
  }
}

export class Events {
  readonly promises: PromiseOperations;

  constructor(private readonly runtime: Worker) {
    this.promises = new PromiseOperations(runtime);
  }

  publish(options: EventPublishOptions) {
    return this.runtime.publishEvent(options);
  }

  /** Registers the source binding that an HTTP ingress route delivers to. */
  registerSourceBinding(options: SourceBindingOptions) {
    return this.runtime.registerSourceBinding(options);
  }
}

export class PromiseOperations {
  constructor(private readonly runtime: Worker) {}

  resolve(
    token: string,
    value: JsonValue,
    options?: MessageOptions,
  ): Promise<PromiseReceipt> {
    return this.runtime.settlePromise(token, { value }, options);
  }

  reject(
    token: string,
    error: PromiseError,
    options?: MessageOptions,
  ): Promise<PromiseReceipt> {
    return this.runtime.settlePromise(token, { error }, options);
  }

  get<T extends JsonValue = JsonValue>(
    promise: PromiseRef,
    options?: QueryOptions,
  ): Promise<PromiseView<T>> {
    return this.runtime.getPromise<T>(promise, options);
  }
}

export class Activations {}

export class Plugins {
  constructor(private readonly runtime: Worker) {}

  registerOperator(
    definition: OperatorDefinition,
  ): Promise<OperatorRegistration> {
    return this.runtime.registerOperator(definition);
  }
}

export class Diagnostics {
  constructor(private readonly runtime: Worker) {}

  capabilities(): NegotiatedSession {
    return this.runtime.capabilities();
  }

  health(): Promise<JsonObject> {
    return this.runtime.health();
  }

  info(scope?: Scope): Promise<ControlInfo> {
    return this.runtime.info(scope);
  }

  effectiveConfig(scope?: Scope): Promise<EffectiveConfig> {
    return this.runtime.effectiveConfig(scope);
  }

  hostStatus(scope?: Scope): Promise<HostStatus> {
    return this.runtime.hostStatus(scope);
  }

  negotiate(required?: readonly string[]): Promise<NegotiatedSession> {
    return this.runtime.negotiate(required);
  }

  startNodeTest(options: StartNodeTestOptions): Promise<StartNodeTestResponse> {
    return this.runtime.startNodeTest(options);
  }

  startNodeTestHandle(options: StartNodeTestOptions): Promise<NodeTestHandle> {
    return this.runtime.startNodeTestHandle(options);
  }

  evaluatePolicyBatch(request: JsonObject & { readonly scope?: Scope }) {
    return this.runtime.evaluatePolicyBatch(request);
  }
}
