export const FLEKTOR_OPTIONS = Symbol('@flektor-io:options');
export const FLEKTOR_RPC_TRANSPORT = Symbol('@flektor-io:rpc-transport');
export const FLEKTOR_CONTROL_RPC_TRANSPORT = Symbol(
  '@flektor-io:control-rpc-transport',
);
export const FLEKTOR_OPERATOR_CONTEXT_FACTORY = Symbol(
  '@flektor-io:operator-context-factory',
);

const FLEKTOR_EXECUTION_STORE = Symbol('@flektor-io:execution-store');
const FLEKTOR_STATE_STORE = Symbol('@flektor-io:state-store');
const FLEKTOR_JOB_QUEUE = Symbol('@flektor-io:job-queue');
const FLEKTOR_JOB_CONSUMER = Symbol('@flektor-io:job-consumer');
const FLEKTOR_JOB_CONTROL = Symbol('@flektor-io:job-control');
const FLEKTOR_EVENT_PORT = Symbol('@flektor-io:event-port');
export const FLEKTOR_LOG_SINK = Symbol('@flektor-io:log-sink');
export const FLEKTOR_LOG_SINKS = Symbol('@flektor-io:log-sinks');
export const FLEKTOR_LOG_POLICY = Symbol('@flektor-io:log-policy');
const FLEKTOR_METRICS_SINK = Symbol('@flektor-io:metrics-sink');
const FLEKTOR_RUNTIME_EVENT_SINK = Symbol('@flektor-io:runtime-event-sink');
const FLEKTOR_QUEUE_OBSERVATION = Symbol('@flektor-io:queue-observation');
const FLEKTOR_SECRET_PROVIDER = Symbol('@flektor-io:secret-provider');
export const FLEKTOR_CLOCK = Symbol('@flektor-io:clock');

export const FLEKTOR_PORT_TOKENS = {
  executionStore: FLEKTOR_EXECUTION_STORE,
  stateStore: FLEKTOR_STATE_STORE,
  jobQueue: FLEKTOR_JOB_QUEUE,
  jobConsumer: FLEKTOR_JOB_CONSUMER,
  jobControl: FLEKTOR_JOB_CONTROL,
  eventPort: FLEKTOR_EVENT_PORT,
  logSink: FLEKTOR_LOG_SINK,
  metricsSink: FLEKTOR_METRICS_SINK,
  runtimeEventSink: FLEKTOR_RUNTIME_EVENT_SINK,
  queueObservation: FLEKTOR_QUEUE_OBSERVATION,
  secretProvider: FLEKTOR_SECRET_PROVIDER,
  clock: FLEKTOR_CLOCK,
  idGenerator: Symbol('@flektor-io:id-generator'),
  lockPort: Symbol('@flektor-io:lock-port'),
  executionCommandPort: Symbol('@flektor-io:execution-command-port'),
  invocationPort: Symbol('@flektor-io:invocation-port'),
  workflowCallPort: Symbol('@flektor-io:workflow-call-port'),
  timerPort: Symbol('@flektor-io:timer-port'),
  schedulerAdapter: Symbol('@flektor-io:scheduler-adapter'),
  durablePromisePort: Symbol('@flektor-io:durable-promise-port'),
  humanTaskPort: Symbol('@flektor-io:human-task-port'),
  runtimeProfilePort: Symbol('@flektor-io:runtime-profile-port'),
  placementPort: Symbol('@flektor-io:placement-port'),
  authorizationPort: Symbol('@flektor-io:authorization-port'),
  definitionTrustRootPort: Symbol('@flektor-io:definition-trust-root-port'),
  secretStorePort: Symbol('@flektor-io:secret-store-port'),
  configProvider: Symbol('@flektor-io:config-provider'),
  requestIdentitySigner: Symbol('@flektor-io:request-identity-signer'),
  requestIdentityVerifier: Symbol('@flektor-io:request-identity-verifier'),
  blobStorePort: Symbol('@flektor-io:blob-store-port'),
  artifactStorePort: Symbol('@flektor-io:artifact-store-port'),
  cacheProvider: Symbol('@flektor-io:cache-provider'),
  cacheControlPort: Symbol('@flektor-io:cache-control-port'),
  circuitBreakerStore: Symbol('@flektor-io:circuit-breaker-store'),
  schemaResolverPort: Symbol('@flektor-io:schema-resolver-port'),
  assetResolverPort: Symbol('@flektor-io:asset-resolver-port'),
  entityStorePort: Symbol('@flektor-io:entity-store-port'),
  entityInboxPort: Symbol('@flektor-io:entity-inbox-port'),
  entityInvocationPort: Symbol('@flektor-io:entity-invocation-port'),
  entityCommandOutboxPort: Symbol('@flektor-io:entity-command-outbox-port'),
  entityHandlerPort: Symbol('@flektor-io:entity-handler-port'),
  decisionTracePort: Symbol('@flektor-io:decision-trace-port'),
  vQueuePort: Symbol('@flektor-io:v-queue-port'),
  limitPort: Symbol('@flektor-io:limit-port'),
  snapshotRepositoryPort: Symbol('@flektor-io:snapshot-repository-port'),
  egressResolver: Symbol('@flektor-io:egress-resolver'),
  egressAuthorizer: Symbol('@flektor-io:egress-authorizer'),
} as const;
