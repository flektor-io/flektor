import type { MetricsPolicy } from './types/metric-policy.js';
import type {
  AuthoringDocument,
  CompletionPolicy,
  DeferDocument,
  EdgeErrorFilter,
  NodeDocument,
  OnBudgetExhausted,
  ProfileSelector,
  WorkerSelector,
  WorkflowTracePolicy,
  Edge,
  EdgeEndpoint,
  IncludeSection,
} from './types/document.js';
import type { JsonObject, JsonValue } from './types/json.js';
import type { AuthoringValidationOptions, Report } from './diagnostics.js';
import { defaultResourceLimits, type ResourceLimits } from './limits.js';
import type { NodeRef } from './handles.js';
import { nodeId } from './handles.js';
import { refs, type Reference } from './references.js';
import { NodeBuilder } from './node-builder.js';
import { preflightDocument } from './preflight.js';
import { FlektorError } from './errors.js';
import type {
  TraceSpec,
  WorkflowCallOptions,
} from './workflow.js';
import type { Condition, ValueExpr } from './expressions.js';
import { emitStrictYaml, parseStrictYaml } from './strict-yaml.js';
import { validateDocument } from './validate.js';

export class PublicWorkflow {
  private document: AuthoringDocument;
  private readonly builders = new Map<string, NodeBuilder>();

  constructor(id: string, name?: string) {
    const workflow = {
      id,
      entry: [],
    } as AuthoringDocument['workflow'];
    if (name !== undefined) workflow.name = name;
    this.document = { apiVersion: '1.0.0', workflow, nodes: [] };
  }

  static create(id: string, name?: string): PublicWorkflow {
    return new PublicWorkflow(id, name);
  }

  static fromJSON(document: AuthoringDocument): PublicWorkflow {
    const report = preflightDocument(document);
    if (!report.valid)
      throw new FlektorError(
        'INVALID_WORKFLOW',
        report.diagnostics.map((item) => item.message).join('; '),
        { diagnostics: report.diagnostics },
      );
    const workflow = new PublicWorkflow(
      document.workflow.id,
      document.workflow.name ?? undefined,
    );
    workflow.document = structuredClone(document);
    return workflow;
  }

  static parse(value: string | JsonObject): PublicWorkflow {
    let document: AuthoringDocument;
    try {
      document =
        typeof value === 'string'
          ? (JSON.parse(value) as AuthoringDocument)
          : (structuredClone(value) as AuthoringDocument);
    } catch (error) {
      throw new FlektorError(
        'INVALID_WORKFLOW',
        'Invalid workflow JSON',
        undefined,
        {
          cause: error,
        },
      );
    }
    return PublicWorkflow.fromJSON(document);
  }

  static fromYAML(value: string): PublicWorkflow {
    try {
      return PublicWorkflow.fromJSON(
        parseStrictYaml(value) as AuthoringDocument,
      );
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
    const values = (this.document.consts ?? []) as JsonObject[];
    values.push({ [name]: value });
    this.document.consts = values;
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

  validate(
    limits: ResourceLimits = defaultResourceLimits,
    options: AuthoringValidationOptions = {},
  ): Report<AuthoringDocument> {
    return validateDocument(this.toJSON(), undefined, limits, options);
  }

  toYaml(): string {
    return emitStrictYaml(this.toJSON() as unknown as JsonValue);
  }
}

function endpointFromCondition(condition: Condition): EdgeEndpoint {
  if ('node' in condition) return condition;
  if ('all' in condition)
    return { all: condition.all.map(endpointFromCondition) };
  return { any: condition.any.map(endpointFromCondition) };
}
