import type { Condition } from './expressions.js';
import { NodeBuilder } from './node-builder.js';
import type { WorkflowCallOptions } from './workflow.js';
import type {
  AuthoringDocument,
  Edge,
  EdgeEndpoint,
  NodeDocument,
} from './types/document.js';
import type { JsonObject } from './types/json.js';

export function workflowCallInput(options: WorkflowCallOptions): JsonObject {
  return {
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
}

export function addWorkflowNode(
  document: AuthoringDocument,
  builders: Map<string, NodeBuilder>,
  first: string,
  second?: string,
): NodeBuilder {
  const operation = second ?? first;
  const id = second === undefined ? (first.split('.').at(-1) ?? first) : first;
  const node: NodeDocument = { id, operation, input: {} };
  const builder = new NodeBuilder(node);
  document.nodes.push(node);
  builders.set(id, builder);
  return builder;
}

export function appendWorkflowEdge(
  document: AuthoringDocument,
  edge: Edge,
): void {
  document.edges = [...(document.edges ?? []), edge];
}

export function endpointFromCondition(condition: Condition): EdgeEndpoint {
  if ('node' in condition) return condition;
  if ('all' in condition)
    return { all: condition.all.map(endpointFromCondition) };
  return { any: condition.any.map(endpointFromCondition) };
}

