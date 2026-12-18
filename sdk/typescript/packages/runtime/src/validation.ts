import {
  FLEKTOR_PORT_CATALOG,
  type RequiredCapability,
} from '@flektor-io/contracts';
import {
  FlektorPortError,
  type PersistenceCapabilities,
} from '@flektor-io/contracts';

export const PORT_OPERATIONS: Readonly<Record<string, readonly string[]>> = {
  executionStore: [
    'load',
    'start',
    'commit',
    'commitDelta',
    'lastSuccessfulExecution',
    'replayEvents',
    'replayEventsPage',
    'commitBatch',
    'claim',
    'renewClaim',
    'releaseClaim',
    'sweepOutbox',
    'retentionMarks',
    'compactJournal',
    'purgeExecution',
    'registerWorkflow',
    'lookupWorkflow',
  ],
  stateStore: [
    'loadState',
    'fetch',
    'get',
    'diff',
    'getMany',
    'listKeys',
    'apply',
  ],
  jobQueue: ['enqueue', 'enqueueAfter', 'control'],
  jobConsumer: ['receiveBatch'],
  jobControl: ['ack', 'retry'],
  eventPort: ['wait', 'registerWait', 'cancelWait', 'publish', 'recover'],
  logSink: ['emit'],
  metricsSink: ['emit'],
  runtimeEventSink: ['emit'],
  queueObservation: ['observeQueue', 'deepHealth'],
  secretProvider: ['resolve'],
  clock: ['now'],
  ...Object.fromEntries(
    FLEKTOR_PORT_CATALOG.map((manifest) => [
      manifest.name,
      manifest.operations,
    ]),
  ),
} as Readonly<Record<string, readonly string[]>>;

const OPTIONAL_OPERATIONS: Readonly<Record<string, readonly string[]>> = {
  executionStore: [
    'commitDelta',
    'lastSuccessfulExecution',
    'replayEvents',
    'replayEventsPage',
    'commitBatch',
    'sweepOutbox',
    'retentionMarks',
    'compactJournal',
    'purgeExecution',
    'registerWorkflow',
    'lookupWorkflow',
  ],
  jobQueue: ['control'],
};

const CAPABILITY_OPERATIONS: Readonly<
  Record<keyof PersistenceCapabilities, readonly string[]>
> = {
  atomicCommit: [],
  idempotentCommit: [],
  claims: ['claim', 'renewClaim', 'releaseClaim'],
  eventDelivery: ['replayEvents'],
  maintenance: [
    'sweepOutbox',
    'retentionMarks',
    'compactJournal',
    'purgeExecution',
  ],
};

export type PortValidationResult = {
  readonly port: string;
  readonly valid: boolean;
  readonly missingOperations: readonly string[];
  readonly capabilityErrors: readonly string[];
};

export function validatePortImplementation(
  port: string,
  provider: unknown,
  requiredCapabilities: readonly RequiredCapability[] = [],
): PortValidationResult {
  const optional = OPTIONAL_OPERATIONS[port] ?? [];
  const operations = (PORT_OPERATIONS[port] ?? []).filter(
    (operation) => !optional.includes(operation),
  );
  const missingOperations =
    provider === null || typeof provider !== 'object'
      ? [...operations]
      : operations.filter(
          (operation) =>
            typeof (provider as Record<string, unknown>)[operation] !==
            'function',
        );
  const capabilities = getCapabilities(provider);
  const capabilityErrors = requiredCapabilities.flatMap((name) => {
    if (capabilities?.[name] !== true) return [`Missing capability: ${name}`];
    return [];
  });
  if (capabilities) {
    for (const [name, required] of Object.entries(capabilities)) {
      if (required !== true) continue;
      for (const operation of CAPABILITY_OPERATIONS[
        name as keyof PersistenceCapabilities
      ] ?? [])
        if (
          provider === null ||
          typeof provider !== 'object' ||
          typeof (provider as Record<string, unknown>)[operation] !== 'function'
        )
          capabilityErrors.push(`Capability ${name} requires ${operation}`);
    }
  }
  return {
    port,
    valid: missingOperations.length === 0 && capabilityErrors.length === 0,
    missingOperations,
    capabilityErrors,
  };
}

export function assertPortImplementation(
  port: string,
  provider: unknown,
  requiredCapabilities: readonly RequiredCapability[] = [],
): void {
  const result = validatePortImplementation(
    port,
    provider,
    requiredCapabilities,
  );
  if (result.valid) return;
  throw new FlektorPortError({
    code: 'PORT_CONTRACT_INVALID',
    message: [
      `Invalid implementation for ${port}`,
      result.missingOperations.length > 0
        ? `missing operations: ${result.missingOperations.join(', ')}`
        : '',
      ...result.capabilityErrors,
    ]
      .filter(Boolean)
      .join('; '),
    kind: 'terminal',
    terminal: true,
  });
}

function getCapabilities(
  provider: unknown,
): PersistenceCapabilities | undefined {
  if (provider === null || typeof provider !== 'object') return undefined;
  const method = (provider as Record<string, unknown>).capabilities;
  if (typeof method !== 'function') return undefined;
  const value = method.call(provider);
  return value && typeof value === 'object'
    ? (value as PersistenceCapabilities)
    : undefined;
}
