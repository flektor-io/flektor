import type {
  AuthoringDocument,
  CompletionPolicy,
  DeferDocument,
  EdgeErrorFilter,
  NodeRef,
  OnBudgetExhausted,
  MetricsPolicy,
  ProfileSelector,
  TraceSpec,
  WorkflowTracePolicy,
  WorkerSelector,
  WorkflowCallOptions,
  IncludeSection,
} from '@flektor-io/core';
import {
  type NodeBuilder,
  PublicWorkflow as CoreWorkflow,
  condition,
} from '@flektor-io/core';
import type { JsonObject, JsonValue } from '@flektor-io/types';


export class Workflow {
  private constructor(private readonly value: CoreWorkflow) {}

  static create(id: string, name?: string): Workflow {
    return new Workflow(CoreWorkflow.create(id, name));
  }

  static fromJSON(document: AuthoringDocument): Workflow {
    return new Workflow(CoreWorkflow.fromJSON(document));
  }

  static parse(value: string | JsonObject): Workflow {
    return new Workflow(CoreWorkflow.parse(value));
  }

  static fromYAML(value: string): Workflow {
    return new Workflow(CoreWorkflow.fromYAML(value));
  }

  input() {
    return this.value.input();
  }

  node(operation: string): NodeBuilder;
  node(id: string, operation: string): NodeBuilder;
  node(first: string, second?: string): NodeBuilder {
    return second === undefined
      ? this.value.node(first)
      : this.value.node(first, second);
  }

  workflowCall(id: string, options: WorkflowCallOptions): NodeBuilder {
    return this.value.workflowCall(id, options);
  }

  entry(...nodeIds: NodeRef[]): this {
    this.value.entry(...nodeIds);
    return this;
  }

  edge(from: Parameters<CoreWorkflow['edge']>[0], to: NodeRef): this {
    this.value.edge(from, to);
    return this;
  }

  edgeOnError(from: NodeRef, to: NodeRef, error: EdgeErrorFilter): this {
    this.value.edgeOnError(from, to, error);
    return this;
  }

  edgeAll(
    from: Parameters<CoreWorkflow['edgeAll']>[0],
    targets: readonly NodeRef[],
  ): this {
    this.value.edgeAll(from, targets);
    return this;
  }

  edgeAny(
    from: Parameters<CoreWorkflow['edgeAny']>[0],
    targets: readonly NodeRef[],
  ): this {
    this.value.edgeAny(from, targets);
    return this;
  }

  edgeWeighted(
    from: Parameters<CoreWorkflow['edgeWeighted']>[0],
    targets: readonly (readonly [NodeRef, number])[],
  ): this {
    this.value.edgeWeighted(from, targets);
    return this;
  }

  const(name: string, value: JsonValue): this {
    this.value.const(name, value);
    return this;
  }

  let(name: string, value: JsonValue): this {
    this.value.let(name, value);
    return this;
  }

  include(ref: string, bring: readonly IncludeSection[]): this {
    this.value.include(ref, bring);
    return this;
  }

  tool(name: string, pin: string): this {
    this.value.tool(name, pin);
    return this;
  }

  inputSchema(schema: JsonObject): this {
    this.value.inputSchema(schema);
    return this;
  }

  outputSchema(schema: JsonObject): this {
    this.value.outputSchema(schema);
    return this;
  }

  sensitiveData(fields: readonly string[]): this {
    this.value.sensitiveData(fields);
    return this;
  }

  completionPolicy(policy: CompletionPolicy): this {
    this.value.completionPolicy(policy);
    return this;
  }

  responseNode(node: NodeRef): this {
    this.value.responseNode(node);
    return this;
  }

  outputMode(mode: string): this {
    this.value.outputMode(mode);
    return this;
  }

  metrics(policy: MetricsPolicy): this {
    this.value.metrics(policy);
    return this;
  }

  runtimeProfile(profile: ProfileSelector): this {
    this.value.runtimeProfile(profile);
    return this;
  }

  placement(selector: WorkerSelector): this {
    this.value.placement(selector);
    return this;
  }

  queue(queue: string): this {
    this.value.queue(queue);
    return this;
  }

  defer(declaration: DeferDocument): this {
    this.value.defer(declaration);
    return this;
  }

  decisionBudgetMs(budget: number): this {
    this.value.decisionBudgetMs(budget);
    return this;
  }

  timeoutMs(timeoutMs: number): this {
    this.value.timeoutMs(timeoutMs);
    return this;
  }

  onBudgetExhausted(policy: OnBudgetExhausted): this {
    this.value.onBudgetExhausted(policy);
    return this;
  }

  trace(value: WorkflowTracePolicy | TraceSpec): this {
    this.value.trace(value);
    return this;
  }

  workflowSettings(settings: JsonObject): this {
    this.value.workflowSettings(settings);
    return this;
  }

  validate(
    ...args: Parameters<CoreWorkflow['validate']>
  ): ReturnType<CoreWorkflow['validate']> {
    return this.value.validate(...args);
  }

  toJSON(): AuthoringDocument {
    return this.value.toJSON();
  }

  toYaml(): string {
    return this.value.toYaml();
  }
}

export { condition };
