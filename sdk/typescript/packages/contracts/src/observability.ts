import type { JsonObject, MaybePromise, PortCallContext } from './common.js';

export type LogLevel = 'debug' | 'info' | 'warn' | 'error';

export type LogRecord = {
  readonly level: LogLevel;
  readonly message: string;
  readonly fields?: JsonObject;
  readonly timestamp?: number;
  readonly category?: string;
  readonly origin?: string;
  readonly environment?: string;
  readonly workflowId?: string;
  readonly eventType?: string;
  readonly attributes?: JsonObject;
};

export type MetricRecord = {
  readonly name: string;
  readonly value: number;
  readonly unit?: string;
  readonly labels?: Readonly<Record<string, string>>;
  readonly fields?: JsonObject;
};

export type RuntimeEventType =
  | 'workflow_started'
  | 'workflow_finished'
  | 'workflow_paused'
  | 'workflow_resumed'
  | 'workflow_rerun'
  | 'node_started'
  | 'node_finished'
  | 'node_skipped'
  | 'node_retrying'
  | 'node_waiting'
  | 'node_compensating'
  | 'node_compensated'
  | 'wait_wake_requested'
  | 'wait_timed_out'
  | 'wait_woken'
  | 'error_raised'
  | 'execution_suspended'
  | 'execution_cancelled'
  | 'execution_terminated'
  | 'execution_paused'
  | 'node_failed_terminal'
  | 'execution_restarted'
  | 'human_task_created'
  | 'human_task_completed'
  | 'human_task_rejected'
  | 'human_task_expired'
  | 'human_task_cancelled'
  | 'defer_requested'
  | 'defer_scheduled'
  | 'defer_failed'
  | 'pending_gate_held'
  | 'pending_gate_released'
  | 'pins.refreshed'
  | 'history.limit_warning'
  | 'expression_function_results_recorded'
  | 'workflow_circuit_breaker_changed';

/** One execution or node transition, as the engine sends it. */
export type RuntimeEvent = {
  readonly eventSchemaVersion: number;
  readonly eventId: string;
  readonly eventType: RuntimeEventType;
  readonly execution: {
    readonly executionId: string;
    readonly runId: string;
  };
  readonly nodeId: string | null;
  readonly invocationId: string | null;
  /** RFC 3339. */
  readonly occurredAt: string;
  readonly traceId?: string;
  readonly spanId?: string;
  /**
   * Facts of the transition. `node_finished` adds `input` and `output` when the trace policy of
   * the node captures them, with `inputCaptureStatus` and `outputCaptureStatus`.
   */
  readonly attributes: JsonObject;
};

export interface LogSink {
  emit(context: PortCallContext, record: LogRecord): MaybePromise<void>;
}

export interface MetricsSink {
  emit(context: PortCallContext, record: MetricRecord): MaybePromise<void>;
}

export interface RuntimeEventSink {
  emit(context: PortCallContext, event: RuntimeEvent): MaybePromise<void>;
}
