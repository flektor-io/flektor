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

export type RuntimeEvent = {
  readonly type: string;
  readonly payload: JsonObject;
  readonly timestamp?: number;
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
