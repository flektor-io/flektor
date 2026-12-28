import type { JsonObject } from '@flektor-io/types';
import type { WorkflowRef } from '@flektor-io/core';
import type { ServiceInvocationTarget } from './code.js';
import type { CodeTarget } from './code-context.js';

export function redactFields(
  fields: JsonObject,
  sensitiveData: readonly string[],
): JsonObject {
  if (sensitiveData.length === 0) return fields;
  const sensitive = new Set(sensitiveData);
  return Object.fromEntries(
    Object.entries(fields).map(([key, value]) => [
      key,
      sensitive.has(key) ? '*****' : value,
    ]),
  );
}

export function normalizeTarget(target: CodeTarget): ServiceInvocationTarget {
  if (typeof target !== 'string' && 'workflowId' in target)
    return (target as WorkflowRef).toInvocationTarget();
  if (typeof target !== 'string') return target;
  const [first, second] = target.split('.', 2);
  const namespace = second === undefined ? 'default' : (first ?? 'default');
  return { namespace, workflow: second ?? target, version: '1' };
}
