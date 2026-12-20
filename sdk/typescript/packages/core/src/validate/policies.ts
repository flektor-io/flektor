import { type Diagnostic, errorDiagnostic } from '../diagnostics.js';
import errorRegistry from '../../.generated/contracts/errors.json' with {
  type: 'json',
};
import type {
  AuthoringDocument,
  WorkflowCircuitBreakerPolicy,
} from '../types/document.js';

const retryErrorCodes = new Set(
  errorRegistry.errors.map((entry) => entry.code),
);
const retryErrorCategories = new Set(
  errorRegistry.errors.map((entry) => entry.category),
);

type Node = AuthoringDocument['nodes'][number];

function invalid(
  diagnostics: Diagnostic[],
  message: string,
  path: string,
): void {
  diagnostics.push(errorDiagnostic('invalid_document', message, path));
}

export function validatePolicies(
  node: Node,
  path: string,
  diagnostics: Diagnostic[],
): void {
  if (node.timeout != null && node.timeout <= 0)
    invalid(diagnostics, 'Timeout must be positive', `${path}/timeout`);
  if (node.retries) {
    if (node.retries.maxAttempts <= 0)
      invalid(
        diagnostics,
        'Retry attempts must be positive',
        `${path}/retries/maxAttempts`,
      );
    if (node.retries.backoffMs < 0)
      invalid(
        diagnostics,
        'Retry backoff cannot be negative',
        `${path}/retries/backoffMs`,
      );
    if (
      node.retries.backoffMultiplier != null &&
      node.retries.backoffMultiplier < 1
    )
      invalid(
        diagnostics,
        'Retry multiplier must be at least one',
        `${path}/retries/backoffMultiplier`,
      );
    if (
      node.retries.expirationMs != null &&
      (!Number.isInteger(node.retries.expirationMs) ||
        node.retries.expirationMs < 0)
    )
      invalid(
        diagnostics,
        'Retry expiration must be a non-negative integer',
        `${path}/retries/expirationMs`,
      );
    for (const [index, entry] of (node.retries.nonRetryable ?? []).entries()) {
      const value = entry.trim();
      const category = value.startsWith('category:')
        ? value.slice('category:'.length)
        : undefined;
      const valid = category
        ? retryErrorCategories.has(category)
        : retryErrorCodes.has(value);
      if (!valid)
        invalid(
          diagnostics,
          `Unknown retry exclusion: ${value}`,
          `${path}/retries/nonRetryable/${index}`,
        );
    }
    if (
      node.retries.retryIf != null &&
      (Array.isArray(node.retries.retryIf) ||
        Object.keys(node.retries.retryIf).some((key) => !key.startsWith('$')))
    )
      invalid(
        diagnostics,
        'Retry predicate must be an expression object',
        `${path}/retries/retryIf`,
      );
  }
  if (node.cache && node.cache.key.trim().length === 0)
    invalid(diagnostics, 'Cache key is required', `${path}/cache/key`);
  if (node.circuitBreaker) {
    if (node.circuitBreaker.group.trim().length === 0)
      invalid(
        diagnostics,
        'Circuit breaker group is required',
        `${path}/circuitBreaker/group`,
      );
    if (
      node.circuitBreaker.threshold !== undefined &&
      node.circuitBreaker.threshold <= 0
    )
      invalid(
        diagnostics,
        'Circuit breaker threshold must be positive',
        `${path}/circuitBreaker/threshold`,
      );
    if (
      node.circuitBreaker.openForMs !== undefined &&
      node.circuitBreaker.openForMs <= 0
    )
      invalid(
        diagnostics,
        'Circuit breaker window must be positive',
        `${path}/circuitBreaker/openForMs`,
      );
  }
  if (node.repeat) {
    if (node.repeat.limit <= 0)
      invalid(
        diagnostics,
        'Repeat limit must be positive',
        `${path}/repeat/limit`,
      );
    if (node.repeat.limit > 1 && node.repeat.intervalMs <= 0)
      invalid(
        diagnostics,
        'Repeat interval must be positive',
        `${path}/repeat/intervalMs`,
      );
    if (
      node.repeat.backoffMultiplier != null &&
      node.repeat.backoffMultiplier < 1
    )
      invalid(
        diagnostics,
        'Repeat multiplier must be at least one',
        `${path}/repeat/backoffMultiplier`,
      );
    if (
      node.repeat.maxIntervalMs != null &&
      node.repeat.maxIntervalMs < node.repeat.intervalMs
    )
      invalid(
        diagnostics,
        'Repeat maximum interval is too small',
        `${path}/repeat/maxIntervalMs`,
      );
    if (
      node.repeat.jitter != null &&
      (node.repeat.jitter < 0 || node.repeat.jitter > 1)
    )
      invalid(
        diagnostics,
        'Repeat jitter must be between zero and one',
        `${path}/repeat/jitter`,
      );
  }
}

export function validateWorkflowPolicies(
  document: AuthoringDocument,
  diagnostics: Diagnostic[],
): void {
  const policy = document.workflow.policies?.circuitBreaker;
  if (policy == null) return;
  const path = '/workflow/policies/circuitBreaker';
  const validateThreshold = (
    value: number | undefined,
    field: string,
  ): void => {
    if (
      value !== undefined &&
      (!Number.isInteger(value) || value < 0 || value > 1_000_000)
    )
      invalid(
        diagnostics,
        'Workflow breaker threshold must be an integer from 0 to 1000000',
        `${path}/${field}`,
      );
  };
  const validateWindow = (value: number | undefined, field: string): void => {
    if (
      value !== undefined &&
      (!Number.isInteger(value) || value < 1_000 || value > 604_800_000)
    )
      invalid(
        diagnostics,
        'Workflow breaker duration must be from 1000 to 604800000 milliseconds',
        `${path}/${field}`,
      );
  };
  const validateExpression = (value: unknown, field: string): void => {
    if (
      value !== undefined &&
      value !== null &&
      (typeof value !== 'object' || Array.isArray(value))
    )
      invalid(
        diagnostics,
        'Workflow breaker expressions must be expression objects',
        `${path}/${field}`,
      );
  };
  const validatePolicy = (value: WorkflowCircuitBreakerPolicy): void => {
    validateThreshold(value.failure?.threshold, 'failure/threshold');
    validateWindow(value.failure?.counterWindowMs, 'failure/counterWindowMs');
    validateWindow(value.failure?.openForMs, 'failure/openForMs');
    validateThreshold(value.recovery?.threshold, 'recovery/threshold');
    validateWindow(value.recovery?.counterWindowMs, 'recovery/counterWindowMs');
    validateExpression(value.key, 'key');
    validateExpression(value.failureWhen, 'failureWhen');
    const output: unknown = value.onOpen?.output;
    if (
      output !== undefined &&
      (typeof output !== 'object' || output === null || Array.isArray(output))
    )
      invalid(
        diagnostics,
        'Workflow breaker open output must be an object',
        `${path}/onOpen/output`,
      );
    if (
      value.onStoreError !== undefined &&
      !['allow', 'reject'].includes(value.onStoreError)
    )
      invalid(
        diagnostics,
        'Workflow breaker store-error policy is invalid',
        `${path}/onStoreError`,
      );
  };
  validatePolicy(policy);
}
