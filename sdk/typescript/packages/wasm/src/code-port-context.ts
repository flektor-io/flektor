import type { WasmCodePortActivationContext } from './code-ports.js';

export function parsePortContext(
  value: unknown,
): WasmCodePortActivationContext | undefined {
  if (
    !isJsonRecord(value) ||
    !isJsonRecord(value.scope) ||
    !isJsonRecord(value.execution) ||
    typeof value.scope.organizationId !== 'string' ||
    typeof value.scope.projectId !== 'string' ||
    typeof value.scope.environment !== 'string' ||
    typeof value.execution.executionId !== 'string' ||
    typeof value.execution.runId !== 'string' ||
    typeof value.nodeId !== 'string' ||
    !isPositiveInteger(value.attempt) ||
    typeof value.activationId !== 'string' ||
    typeof value.invocationId !== 'string' ||
    typeof value.idempotencyKey !== 'string' ||
    (value.deadlineAt !== null && !isNonNegativeInteger(value.deadlineAt)) ||
    (value.traceContext !== null && !isJsonRecord(value.traceContext))
  )
    return undefined;
  const traceContext =
    value.traceContext === null
      ? undefined
      : Object.fromEntries(
          Object.entries(value.traceContext).filter(
            (entry): entry is [string, string] => typeof entry[1] === 'string',
          ),
        );
  return {
    scope: {
      organizationId: value.scope.organizationId,
      projectId: value.scope.projectId,
      environment: value.scope.environment,
    },
    execution: {
      executionId: value.execution.executionId,
      runId: value.execution.runId,
    },
    nodeId: value.nodeId,
    attempt: value.attempt,
    activationId: value.activationId,
    invocationId: value.invocationId,
    idempotencyKey: value.idempotencyKey,
    ...(value.deadlineAt === null ? {} : { deadlineAt: value.deadlineAt }),
    ...(traceContext === undefined ? {} : { traceContext }),
  };
}

function isJsonRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isPositiveInteger(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) > 0;
}

function isNonNegativeInteger(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) >= 0;
}
