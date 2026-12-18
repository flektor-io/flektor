import type { MetricsPolicy } from './types/metric-policy.js';
import { canonicalize } from './canonical.js';
import type { OperationCatalog } from './catalog.js';
import { digestAuthoringDocument } from './digest.js';
import type {
  AuthoringValidationOptions,
  PreflightReport,
  Report,
} from './diagnostics.js';
import { FlektorError } from './errors.js';
import { explain } from './explain.js';
import { type Condition, condition, type ValueExpr } from './expressions.js';
import { type NodeRef, nodeId } from './handles.js';
import { defaultResourceLimits, type ResourceLimits } from './limits.js';
import { NodeBuilder } from './node-builder.js';
import { type Reference, refs } from './references.js';
import type {
  AuthoringDocument,
  CompletionPolicy,
  DeferDocument,
  Edge,
  EdgeErrorFilter,
  EdgeEndpoint,
  IncludeSection,
  EventCatalog,
  NodeDocument,
  OnBudgetExhausted,
  ProfileSelector,
  WorkerSelector,
  WorkflowMetadata,
  WorkflowTracePolicy,
  WorkflowCircuitBreakerPolicy,
} from './types/document.js';
import type { JsonObject, JsonValue } from './types/json.js';
import { preflightDocument } from './preflight.js';
import { emitStrictYaml, parseStrictYaml } from './strict-yaml.js';
import { validateDocument } from './validate.js';

export type TraceSpec = {
  readonly attributes?: JsonObject;
};

export type WorkflowCallBinding = {
  readonly map: JsonObject;
};

export type WorkflowCallOptions = {
  readonly workflowId: string;
  readonly resource?: string;
  readonly version?: string;
  readonly versionTag?: string;
  readonly context?: JsonObject;
  readonly event?: JsonObject;
  readonly input?: WorkflowCallBinding;
  readonly output?: WorkflowCallBinding;
  readonly bindVariables?: boolean;
  readonly async?: boolean;
};

export class Workflow {
  private document: AuthoringDocument;
  private readonly builders = new Map<string, NodeBuilder>();

  constructor(id: string, name?: string) {
    const workflow: WorkflowMetadata = { id, entry: [] };
    if (name !== undefined) workflow.name = name;
    this.document = { apiVersion: '1.0.0', workflow, nodes: [] };
  }

  static create(id: string, name?: string): Workflow {
    return new Workflow(id, name);
  }

  static fromJSON(document: AuthoringDocument): Workflow {
    const report = preflightDocument(document);
    if (!report.valid)
      throw new FlektorError(
        'INVALID_WORKFLOW',
        report.diagnostics.map((item) => item.message).join('; '),
        { diagnostics: report.diagnostics },
      );
    const workflow = new Workflow(
      document.workflow.id,
      document.workflow.name ?? undefined,
    );
    workflow.document = structuredClone(document);
    return workflow;
  }

  static parse(value: string | JsonObject): Workflow {
    let document: AuthoringDocument;
    try {
      document =
        typeof value === 'string'
          ? (JSON.parse(value) as AuthoringDocument)
          : (structuredClone(value) as AuthoringDocument);
    } catch (error) {
      if (error instanceof FlektorError) throw error;
      throw new FlektorError(
        'INVALID_WORKFLOW',
        'Invalid workflow JSON',
        undefined,
        {
          cause: error,
        },
      );
    }
    return Workflow.fromJSON(document);
  }

  static fromYAML(value: string): Workflow {
    try {
      return Workflow.fromJSON(parseStrictYaml(value) as AuthoringDocument);
    } catch (error) {
      if (error instanceof FlektorError) throw error;
      throw new FlektorError(
        'INVALID_WORKFLOW',
        'Invalid workflow YAML',
        undefined,
        {
          cause: error,
        },
      );
    }
  }

  input(): Reference {
    return refs.event();
  }

  node(operation: string): NodeBuilder;
  node(id: string, operation: string): NodeBuilder;
  node(first: string, second?: string): NodeBuilder {
    const operation = second ?? first;
    const id =
      second === undefined ? (first.split('.').at(-1) ?? first) : first;
    const node: NodeDocument = { id, operation, input: {} };
    const builder = new NodeBuilder(node);
    this.document.nodes.push(node);
    this.builders.set(id, builder);
    return builder;
  }

  workflowCall(id: string, options: WorkflowCallOptions): NodeBuilder {
    const input: JsonObject = {
      workflowId: options.workflowId,
      ...(options.resource === undefined ? {} : { resource: options.resource }),
      ...(options.version === undefined ? {} : { version: options.version }),
      ...(options.versionTag === undefined
        ? {}
        : { versionTag: options.versionTag }),
      ...(options.context === undefined ? {} : { context: options.context }),
      ...(options.event === undefined ? {} : { event: options.event }),
      ...(options.input === undefined ? {} : { input: options.input }),
      ...(options.output === undefined ? {} : { output: options.output }),
      ...(options.bindVariables === undefined
        ? {}
        : { bindVariables: options.bindVariables }),
      ...(options.async === undefined ? {} : { async: options.async }),
    };
    return this.node(id, 'core.workflow_call').input(input);
  }

  entry(...nodeIds: NodeRef[]): this {
    this.document.workflow.entry = nodeIds.map(nodeId);
    return this;
  }

  edge(from: Condition, to: NodeRef): this {
    return this.addEdge({ from: endpointFromCondition(from), to: nodeId(to) });
  }

  edgeOnError(from: NodeRef, to: NodeRef, error: EdgeErrorFilter): this {
    return this.addEdge({
      from: { node: nodeId(from), on: 'failed' },
      to: nodeId(to),
      error: structuredClone(error),
    });
  }

  edgeAll(from: Condition, targets: readonly NodeRef[]): this {
    return this.addEdge({
      from: endpointFromCondition(from),
      to: { all: targets.map(nodeId) },
    });
  }

  edgeAny(from: Condition, targets: readonly NodeRef[]): this {
    return this.addEdge({
      from: endpointFromCondition(from),
      to: { any: targets.map(nodeId) },
    });
  }

  edgeWeighted(
    from: Condition,
    targets: readonly (readonly [NodeRef, number])[],
  ): this {
    return this.addEdge({
      from: endpointFromCondition(from),
      to: {
        any: targets.map(([target, weight]) => ({
          node: nodeId(target),
          weight,
        })),
        select: 'weighted',
      },
    });
  }

  const(name: string, value: JsonValue): this {
    const consts = (this.document.consts ?? []) as JsonObject[];
    consts.push({ [name]: value });
    this.document.consts = consts;
    return this;
  }

  let(name: string, value: JsonValue): this {
    const lets = (this.document.lets ?? []) as JsonObject[];
    lets.push({ [name]: value });
    this.document.lets = lets;
    return this;
  }

  include(ref: string, bring: readonly IncludeSection[]): this {
    const includes = this.document.includes ?? [];
    includes.push({ ref, bring: [...bring] });
    this.document.includes = includes;
    return this;
  }

  tool(name: string, pin: string): this {
    const tools = this.document.tools ?? {};
    tools[name] = pin;
    this.document.tools = tools;
    return this;
  }

  event(name: string, schema: JsonObject): this {
    const eventCatalog: EventCatalog = this.document.eventCatalog ?? {
      revision: '1',
      events: {},
    };
    eventCatalog.events[name] = { name, schema: structuredClone(schema) };
    this.document.eventCatalog = eventCatalog;
    return this;
  }

  waitFor(
    eventName: string,
    correlationKey: string,
    timeoutMs: number,
    id = `wait_${this.document.nodes.length}`,
  ): NodeBuilder {
    return this.node(id, 'core.wait_event').input({
      eventName,
      correlationKey,
      timeoutMs,
    });
  }

  inputSchema(schema: JsonObject): this {
    return this.workflowSettings({ inputSchema: schema });
  }

  outputSchema(schema: JsonObject): this {
    return this.workflowSettings({ outputSchema: schema });
  }

  sensitiveData(fields: readonly string[]): this {
    return this.workflowSettings({ sensitiveData: [...fields] });
  }

  completionPolicy(policy: CompletionPolicy): this {
    return this.workflowSettings({ completionPolicy: policy });
  }

  responseNode(node: NodeRef): this {
    return this.workflowSettings({ responseNode: nodeId(node) });
  }

  outputMode(mode: string): this {
    return this.workflowSettings({ outputMode: mode });
  }

  metrics(policy: MetricsPolicy): this {
    return this.workflowSettings({ metricsPolicy: structuredClone(policy) });
  }

  workflowCircuitBreaker(policy: WorkflowCircuitBreakerPolicy): this {
    return this.workflowSettings({
      policies: {
        ...this.document.workflow.policies,
        circuitBreaker: structuredClone(policy),
      },
    });
  }

  runtimeProfile(profile: ProfileSelector): this {
    return this.workflowSettings({ runtimeProfile: profile });
  }

  placement(selector: WorkerSelector): this {
    return this.workflowSettings({ placement: selector });
  }

  queue(queue: string): this {
    return this.workflowSettings({ queue });
  }

  defer(declaration: DeferDocument): this {
    const defers = this.document.defers ?? [];
    defers.push(structuredClone(declaration));
    this.document.defers = defers;
    return this;
  }

  decisionBudgetMs(budget: number): this {
    return this.workflowSettings({ decisionBudgetMs: budget });
  }

  timeoutMs(timeoutMs: number): this {
    return this.workflowSettings({ timeoutMs });
  }

  onBudgetExhausted(policy: OnBudgetExhausted): this {
    return this.workflowSettings({ onBudgetExhausted: policy });
  }

  trace(value: WorkflowTracePolicy | TraceSpec): this {
    return this.workflowSettings({ trace: value });
  }

  workflowSettings(settings: JsonObject): this {
    Object.assign(this.document.workflow, settings);
    return this;
  }

  private addEdge(edge: Edge): this {
    this.document.edges = [...(this.document.edges ?? []), edge];
    return this;
  }

  toJSON(): AuthoringDocument {
    const document = structuredClone(this.document);
    const order: Record<DeferDocument['runOn'][number], number> = {
      success: 0,
      failure: 1,
      cancelled: 2,
    };
    for (const defer of document.defers ?? [])
      defer.runOn.sort((left, right) => order[left] - order[right]);
    return document;
  }

  toCanonicalJson(): string {
    return canonicalize(this.toJSON() as unknown as JsonValue);
  }

  digest(): string {
    return digestAuthoringDocument(this.toJSON() as unknown as JsonValue);
  }

  validate(
    catalog?: OperationCatalog,
    limits: ResourceLimits = defaultResourceLimits,
    options: AuthoringValidationOptions = {},
  ): Report<AuthoringDocument> {
    return validateDocument(this.toJSON(), catalog, limits, options);
  }

  preflight(): PreflightReport<AuthoringDocument> {
    return preflightDocument(this.toJSON());
  }

  explain(
    catalog?: OperationCatalog,
    limits: ResourceLimits = defaultResourceLimits,
  ) {
    return explain(this.toJSON(), catalog, limits);
  }

  toYaml(): string {
    return emitStrictYaml(this.toJSON() as unknown as JsonValue);
  }

  toMermaid(): string {
    const lines = ['flowchart TD'];
    for (const node of this.document.nodes)
      lines.push(`  ${node.id}[${node.operation}]`);
    for (const edge of this.explain().edges)
      lines.push(`  ${edge.from} --> ${edge.to}`);
    return lines.join('\n');
  }

  toDot(): string {
    const lines = ['digraph workflow {'];
    for (const node of this.document.nodes)
      lines.push(`  "${node.id}" [label="${node.operation}"];`);
    for (const edge of this.explain().edges)
      lines.push(`  "${edge.from}" -> "${edge.to}";`);
    return `${lines.join('\n')}\n}`;
  }
}

function endpointFromCondition(conditionValue: Condition): EdgeEndpoint {
  if ('node' in conditionValue) return conditionValue;
  if ('all' in conditionValue)
    return { all: conditionValue.all.map(endpointFromCondition) };
  return { any: conditionValue.any.map(endpointFromCondition) };
}

export { condition };
