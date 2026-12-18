import type { JsonObject, JsonValue } from './json.js';

export type RetryOn = {
  httpStatuses?: number[] | null;
  errorCodes?: string[] | null;
};

export type RetryPolicy = {
  maxAttempts: number;
  backoffMs: number;
  maxBackoffMs?: number | null;
  backoffMultiplier?: number | null;
  retryOn?: RetryOn | null;
  onMaxAttempts?: 'fail' | 'pause';
  maxNextDelayMs?: number | null;
  expirationMs?: number | null;
  nonRetryable?: string[] | null;
  retryIf?: JsonObject | null;
};

export type TimeoutPolicy = {
  timeoutMs: number;
};

export type CachePolicy = {
  key: string;
  ttlSeconds?: number | null;
  condition?: string | null;
};

export type CircuitBreakerPolicy = {
  group: string;
  threshold?: number;
  openForMs?: number;
};

export type RepeatPolicy = {
  mode: 'while' | 'until';
  condition: JsonObject;
  intervalMs: number;
  backoffMultiplier?: number | null;
  maxIntervalMs?: number | null;
  limit: number;
  onLimit?: 'fail' | 'complete' | 'pause';
  jitter?: number | null;
};

export type WorkerSelector = {
  requiredLabels?: Record<string, string>;
  requiredCapabilities?: string[];
  requiredPorts?: string[];
  forbiddenLabels?: Record<string, string> | null;
  scope?: string | null;
  locality?: 'local' | 'remote' | 'any';
};
export type NodeDispatch = {
  mode?: 'local' | 'remote';
  capabilities?: string[];
};
export type ProfileVersionSelector =
  | { kind: 'latestAtAdmission' }
  | { kind: 'pinned'; value: number };

export type ProfileSelector = {
  profileId: string;
  version?: ProfileVersionSelector;
  namespace?: string | null;
};

export type OnBudgetExhausted =
  | { mode: 'FAIL' }
  | { mode: 'DEGRADE'; node: string }
  | { mode: 'TERMINATE'; output?: JsonObject };

export type OnFailure = 'fail' | 'continue' | 'pause';
export type OnSkip = 'propagate' | 'continue' | 'mark_success';
export type CompletionPolicy =
  | 'first_terminal'
  | 'all_active_terminals'
  | 'all_completed'
  | 'none';

export type SimulationConfig = {
  forceFailure: boolean;
  failureMessage?: string | null;
  latencyMs?: number | null;
};

export type EventSchema = JsonObject;

export type EventDefinition = {
  name: string;
  schema: EventSchema;
};

export type EventCatalog = {
  revision: string;
  events: Record<string, EventDefinition>;
};

export type TraceCaptureSelection = 'none' | 'declared' | 'all';

export type WorkflowTraceCapture = {
  inputs?: TraceCaptureSelection;
  outputs?: TraceCaptureSelection;
};

export type WorkflowTracePolicy = {
  captureFailedAttemptInputs?: boolean;
  capture?: WorkflowTraceCapture | null;
  attributes?: JsonObject;
};

export type WorkflowCircuitBreakerFailurePolicy = {
  threshold?: number;
  counterWindowMs?: number;
  openForMs?: number;
};

export type WorkflowCircuitBreakerRecoveryPolicy = {
  threshold?: number;
  counterWindowMs?: number;
};

export type WorkflowCircuitBreakerOpenPolicy = {
  output?: JsonObject;
};

export type WorkflowCircuitBreakerPolicy = {
  key?: JsonValue | null;
  failure?: WorkflowCircuitBreakerFailurePolicy;
  recovery?: WorkflowCircuitBreakerRecoveryPolicy;
  failureWhen?: JsonValue | null;
  onOpen?: WorkflowCircuitBreakerOpenPolicy | null;
  onStoreError?: 'allow' | 'reject';
};

export type WorkflowPolicies = {
  circuitBreaker?: WorkflowCircuitBreakerPolicy | null;
};

export type TraceValuePolicy = {
  enabled?: boolean;
  fields?: string[];
  mask?: string[];
};

export type NodeTracePolicy = {
  name?: string;
  recordInput?: boolean;
  record_input?: boolean;
  attributes?: JsonObject;
  input?: TraceValuePolicy | null;
  output?: TraceValuePolicy | null;
};
