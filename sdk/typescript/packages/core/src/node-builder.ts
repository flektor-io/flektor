import type { Condition, ValueExpr } from './expressions.js';
import { NodeHandle, type NodeRef, nodeId } from './handles.js';
import type {
  CachePolicy,
  BreakpointMode,
  CancelOn,
  CircuitBreakerPolicy,
  NodeDocument,
  NodeTracePolicy,
  OnFailure,
  OnSkip,
  FlowControl,
  WorkerSelector,
  NodeDispatch,
  RepeatPolicy,
  RetryPolicy,
  SimulationConfig,
} from './types/document.js';
import type { JsonObject, JsonValue } from './types/json.js';
import type { NodeMetricsPolicy } from './types/metric-policy.js';

export type SpanSpec = {
  readonly name: string;
  readonly recordInput?: boolean;
  readonly attributes?: JsonObject;
};

export class NodeBuilder {
  private readonly document: NodeDocument;

  constructor(document: NodeDocument) {
    this.document = document;
  }

  input(values: JsonObject): this {
    this.document.input = values;
    return this;
  }

  hermetic(enabled = true): this {
    this.document.hermetic = enabled;
    return this;
  }

  get id(): string {
    return this.document.id;
  }

  cancelOn(policy: CancelOn): this {
    this.document.cancelOn = policy;
    return this;
  }

  flowControl(policy: FlowControl): this {
    this.document.flowControl = policy;
    return this;
  }

  breakpoint(mode: BreakpointMode = 'failure'): this {
    this.document.breakpoint = { on: mode };
    return this;
  }

  precondition(value: ValueExpr): this {
    this.document.precondition = value;
    return this;
  }

  timeout(timeoutMs: number): this {
    this.document.timeout = timeoutMs;
    return this;
  }

  retries(policy: RetryPolicy): this {
    this.document.retries = policy;
    return this;
  }

  cache(policy: CachePolicy): this {
    this.document.cache = policy;
    return this;
  }

  circuitBreaker(policy: CircuitBreakerPolicy): this {
    this.document.circuitBreaker = policy;
    return this;
  }

  repeat(policy: RepeatPolicy): this {
    this.document.repeat = policy;
    return this;
  }

  outputSchema(schema: JsonObject): this {
    this.document.outputSchema = schema;
    return this;
  }

  compensateWith(node: NodeRef): this {
    this.document.compensateWith = nodeId(node);
    return this;
  }

  onFailure(policy: OnFailure): this {
    this.document.onFailure = policy;
    return this;
  }

  onSkip(policy: OnSkip): this {
    this.document.onSkip = policy;
    return this;
  }

  placement(selector: WorkerSelector): this {
    this.document.placement = selector;
    return this;
  }

  dispatch(dispatch: NodeDispatch): this {
    this.document.dispatch = dispatch;
    return this;
  }

  local(): this {
    this.document.dispatch = { mode: 'local' };
    return this;
  }

  remote(): this {
    this.document.dispatch = { mode: 'remote' };
    return this;
  }

  requires(...capabilities: string[]): this {
    this.document.dispatch = {
      mode: 'remote',
      capabilities,
    };
    return this;
  }

  metrics(value: NodeMetricsPolicy): this {
    this.document.metrics = structuredClone(value);
    return this;
  }

  trace(value: NodeTracePolicy): this {
    this.document.trace = value;
    return this;
  }

  span(value: SpanSpec): this {
    this.document.trace = {
      name: value.name,
      recordInput: value.recordInput ?? false,
      attributes: value.attributes ?? {},
    };
    return this;
  }

  simulation(value: SimulationConfig): this {
    this.document.simulation = value;
    return this;
  }

  handle(): NodeHandle {
    return new NodeHandle(this.document.id);
  }

  output(path?: string): string {
    return this.handle().output(path);
  }

  succeeded(): Condition {
    return this.handle().succeeded();
  }

  failed(): Condition {
    return this.handle().failed();
  }

  skipped(): Condition {
    return this.handle().skipped();
  }

  set(key: string, value: JsonValue): this {
    (this.document as unknown as JsonObject)[key] = value;
    return this;
  }

  toJSON(): NodeDocument {
    return structuredClone(this.document);
  }
}
