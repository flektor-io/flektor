import type { CodeContext, CodeWorkflowManifest } from '@flektor-io/code';
import type { AuthoringDocument } from '@flektor-io/core';
import type { OperatorHandler } from '@flektor-io/plugins';
import type { JsonObject, JsonValue } from '@flektor-io/types';
import type { Type } from '@nestjs/common';

export const workflowMetadata = Symbol('flektor:workflow');
export const activityMetadata = Symbol('flektor:activity');
export const operatorMetadata = Symbol('flektor:operator');
export const signalMetadata = Symbol('flektor:signal');
export const queryMetadata = Symbol('flektor:query');
export const updateMetadata = Symbol('flektor:update');

export type WorkflowOptions = {
  id: string;
  version?: string;
  queue?: string;
};

export interface WorkflowRunner<
  Input extends JsonValue = JsonValue,
  Output extends JsonValue = JsonValue,
> {
  run(context: WorkflowRunContext, input: Input): Output | Promise<Output>;
}

export type WorkflowRunHandler<
  Input extends JsonValue = JsonValue,
  Output extends JsonValue = JsonValue,
> = WorkflowRunner<Input, Output>['run'];

export type WorkflowDefinition<
  Input extends JsonValue = JsonValue,
  Output extends JsonValue = JsonValue,
> = {
  id: string;
  version: string;
  type: 'graph' | 'code';
  definition?: () => AuthoringDocument | JsonObject;
  run?: WorkflowRunHandler<Input, Output>;
  manifest?: CodeWorkflowManifest;
  target: Type<unknown>;
};

export type WorkflowRunContext = {
  workflowId: string;
  workflowVersion: string;
  signal: AbortSignal;
  durable?: CodeContext;
};

export type ActivityDefinition = {
  kind: string;
  target: Type<unknown>;
  method: string;
  execute?: (
    input: Record<string, JsonValue>,
    context: {
      readonly workflowId: string;
      readonly nodeId: string;
      readonly now: () => number;
      readonly state: {
        get(key: string): JsonValue | undefined;
        set(key: string, value: JsonValue): void;
        delete(key: string): boolean;
      };
      readonly event: JsonValue;
    },
  ) => JsonValue | Promise<JsonValue>;
};
export type HandlerDefinition = {
  target: Type<unknown>;
  method: string;
  name?: string;
};

export type FlektorMetadata = {
  workflows: WorkflowDefinition[];
  activities: ActivityDefinition[];
  operators: Array<OperatorHandler & { target: Type<unknown> }>;
  signals: HandlerDefinition[];
  queries: HandlerDefinition[];
  updates: HandlerDefinition[];
};
