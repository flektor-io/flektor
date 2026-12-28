import type { TriggerValueExpression } from './trigger-value.js';

export type MessageHandlerDefinition =
  | {
      kind: 'signal';
      name: string;
      node: string;
      payload: TriggerValueExpression;
    }
  | {
      kind: 'query';
      name: string;
      result: TriggerValueExpression;
    }
  | {
      kind: 'update';
      name: string;
      result: TriggerValueExpression;
      event?: TriggerValueExpression;
      context?: TriggerValueExpression;
      variables?: TriggerValueExpression;
      metadata?: TriggerValueExpression;
    };
