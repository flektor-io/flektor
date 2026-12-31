import type { AuthoringDocument, EventCatalog } from '@flektor-io/core';
import {
  canonicalBytes,
  isJsonValue,
  sha256Hex,
  type JsonObject,
  type JsonValue,
} from '@flektor-io/types';
import { FEATURE_DECISION_LIMITS } from '../.generated/contracts/bundle.js';

export type Int64Input = bigint | string | number;

const MIN_INT64 = -(1n << 63n);
const MAX_UINT64 = (1n << 64n) - 1n;

export function normalizeInt64(
  value: Int64Input | undefined,
  fallback = 0n,
): bigint {
  if (value === undefined) return fallback;
  if (typeof value === 'bigint') return checkedInt64(value);
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value))
      throw new RangeError('64-bit integer numbers must be safe integers');
    return checkedInt64(BigInt(value));
  }
  if (!/^[+-]?\d+$/.test(value.trim()))
    throw new TypeError('64-bit integer strings must be decimal integers');
  return checkedInt64(BigInt(value));
}

function checkedInt64(value: bigint): bigint {
  if (value < MIN_INT64 || value > MAX_UINT64)
    throw new RangeError('64-bit integer is outside the supported range');
  return value;
}

export type Scope = {
  organization: string;
  project: string;
  environment: string;
} & JsonObject;

export type ScheduleStatus =
  | 1
  | 2
  | 3
  | 'SCHEDULE_STATUS_ACTIVE'
  | 'SCHEDULE_STATUS_PAUSED'
  | 'SCHEDULE_STATUS_DELETED';
export type ScheduleOccurrenceOutcome =
  | 1
  | 2
  | 3
  | 4
  | 5
  | 'SCHEDULE_OCCURRENCE_OUTCOME_CREATED'
  | 'SCHEDULE_OCCURRENCE_OUTCOME_DUPLICATE'
  | 'SCHEDULE_OCCURRENCE_OUTCOME_SKIPPED'
  | 'SCHEDULE_OCCURRENCE_OUTCOME_BUFFERED'
  | 'SCHEDULE_OCCURRENCE_OUTCOME_PENDING';
export type ScheduleOccurrenceSkipCode =
  | 1
  | 2
  | 3
  | 4
  | 5
  | 6
  | 'SCHEDULE_OCCURRENCE_SKIP_CODE_OVERLAP'
  | 'SCHEDULE_OCCURRENCE_SKIP_CODE_BUFFERED'
  | 'SCHEDULE_OCCURRENCE_SKIP_CODE_CATCHUP_WINDOW_EXPIRED'
  | 'SCHEDULE_OCCURRENCE_SKIP_CODE_ALREADY_SUCCEEDED'
  | 'SCHEDULE_OCCURRENCE_SKIP_CODE_SKIPPED_BY_ADMISSION'
  | 'SCHEDULE_OCCURRENCE_SKIP_CODE_TARGET_DISABLED';

export type ScheduleTarget =
  { readonly version: string } | { readonly versionTag: string };

export type ScheduleRecord = {
  readonly scope?: Scope;
  readonly scheduleId: string;
  readonly workflowId: string;
  readonly target: ScheduleTarget;
  readonly specJson: string;
  readonly revision: string | number;
  readonly status: ScheduleStatus;
  readonly nextRunAt?: string;
  readonly lastOccurrenceAt?: string;
  readonly createdAt: string;
  readonly updatedAt: string;
};

export type ScheduleWriteReceipt = {
  readonly scheduleId: string;
  readonly revision: string | number;
  readonly status: ScheduleStatus;
  readonly duplicate: boolean;
};

export type ScheduleOccurrenceSkipReason = {
  readonly code: ScheduleOccurrenceSkipCode;
  readonly execution?: ControlExecutionRef;
  readonly replacedOccurrenceAt?: string;
  readonly finishedAt?: string;
  readonly resolvedVersion?: string;
};

export type ScheduleOccurrenceResult = {
  readonly occurrenceAt: string;
  readonly outcome: ScheduleOccurrenceOutcome;
  readonly skipReason?: ScheduleOccurrenceSkipReason;
  readonly execution?: ControlExecutionRef;
  readonly resolvedVersion?: string;
};

export type ScheduleOccurrencesReceipt = {
  readonly scheduleId: string;
  readonly commandId: string;
  readonly occurrences: readonly ScheduleOccurrenceResult[];
  readonly duplicate: boolean;
};

export type SchedulePage = {
  readonly schedules: readonly ScheduleRecord[];
  readonly nextCursor?: string;
};

export type MigrationVersionDigest = {
  readonly workflowId: string;
  readonly version: string;
  readonly digest: string;
};

export type MigrationPlanStep = {
  readonly node: string;
  readonly sourceNode: string;
  readonly status: string;
  readonly classification: string;
  readonly code: string;
  readonly explanation: string;
};

export type MigrationWaitSummary = {
  readonly node: string;
  readonly kind: string;
  readonly deadline: string;
  readonly preserved: boolean;
  readonly code: string;
};

export type MigrationActivationSummary = {
  readonly node: string;
  readonly leaseExpiresAt: string;
};

export type MigrationBlocker = {
  readonly code: string;
  readonly node: string;
  readonly unblocksAt: string;
  readonly explanation: string;
};

export type MigrationPlan = {
  readonly revision: string | number;
  readonly source?: MigrationVersionDigest;
  readonly target?: MigrationVersionDigest;
  readonly transformDigest: string;
  readonly classification: string;
  readonly steps: readonly MigrationPlanStep[];
  readonly waits: readonly MigrationWaitSummary[];
  readonly timers: readonly MigrationWaitSummary[];
  readonly activations: readonly MigrationActivationSummary[];
  readonly requiredValues: readonly string[];
  readonly blockers: readonly MigrationBlocker[];
  readonly pinDigestBefore: string;
  readonly pinDigestAfter: string;
  readonly expiresAt: string;
  readonly planDigest: string;
};

export type MigrationReceipt = {
  readonly migrationId: string;
  readonly execution?: ControlExecutionRef;
  readonly source?: MigrationVersionDigest;
  readonly target?: MigrationVersionDigest;
  readonly planDigest: string;
  readonly pinDigestBefore: string;
  readonly pinDigestAfter: string;
  readonly transformId: string;
  readonly transformVersion: number;
  readonly duplicate: boolean;
  readonly appliedAt: string;
  readonly appliedRevision: string | number;
  readonly commandId: string;
};

export type PlanMigrationRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
  readonly targetVersion: string;
  readonly transformDigest?: string;
};

export type ApplyMigrationRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
  readonly planDigest: string;
  readonly expectedRevision: Int64Input;
  readonly commandId: string;
  readonly planExpiresAt: string;
  readonly targetVersion: string;
  readonly transformDigest?: string;
};

export type GetMigrationReceiptRequest = {
  readonly scope: Scope;
  readonly migrationId?: string;
  readonly execution?: ControlExecutionRef;
  readonly commandId?: string;
};

export type RepinExecutionRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
  readonly commandId: string;
  readonly expectedRevision: Int64Input;
  readonly reason: string;
};

export function repinExecutionWire(request: RepinExecutionRequest): JsonObject {
  return {
    scope: request.scope,
    execution: request.execution,
    command_id: request.commandId,
    expected_revision: normalizeInt64(
      request.expectedRevision,
    ) as unknown as JsonValue,
    reason: request.reason,
  };
}

export type CreateScheduleRequest = {
  readonly scope: Scope;
  readonly scheduleId: string;
  readonly workflowId: string;
  readonly target: ScheduleTarget;
  readonly specJson: Uint8Array;
  readonly commandId: string;
};

export type UpdateScheduleRequest = {
  readonly scope: Scope;
  readonly scheduleId: string;
  readonly expectedRevision: string | number;
  readonly workflowId: string;
  readonly target: ScheduleTarget;
  readonly specJson: Uint8Array;
  readonly commandId: string;
};

export type ChangeScheduleStateRequest = {
  readonly scope: Scope;
  readonly scheduleId: string;
  readonly expectedRevision: string | number;
  readonly commandId: string;
  readonly catchUpMode?: 0 | 1;
  readonly catchUpCount?: number;
};

export type GetScheduleRequest = {
  readonly scope: Scope;
  readonly scheduleId: string;
};

export type ListSchedulesRequest = {
  readonly scope: Scope;
  readonly pageSize?: number;
  readonly cursor?: string;
  readonly status?: ScheduleStatus;
};

export type ListSchedulesResponse = {
  readonly schedules?: readonly ScheduleRecord[];
  readonly nextCursor?: string;
};

export type TriggerScheduleRequest = {
  readonly scope: Scope;
  readonly scheduleId: string;
  readonly triggerId: string;
  readonly commandId: string;
  readonly expectedRevision?: string | number;
};

export type BackfillScheduleRequest = {
  readonly scope: Scope;
  readonly scheduleId: string;
  readonly from: string;
  readonly to: string;
  readonly maxOccurrences: number;
  readonly commandId: string;
  readonly expectedRevision: string | number;
};

export type ControlExecutionRef = {
  readonly executionId: string;
  readonly runId?: string;
} & JsonObject;
export type FeatureDecisionType =
  'boolean' | 'string' | 'integer' | 'number' | 'object';
export type ResolvedFeatureDecision = {
  readonly key: string;
  readonly type: FeatureDecisionType;
  readonly value: JsonValue;
  readonly variant?: string;
  readonly reason?: string;
  readonly provider?: string;
  readonly sourceRevision?: string;
};
export type FeatureDecisionDescriptor = {
  readonly key: string;
  readonly valueType: FeatureDecisionType;
};
export type FeatureDecisionSnapshot = {
  readonly schemaVersion: 1;
  readonly contextFingerprint: string;
  readonly resolvedAt: string;
  readonly decisions: readonly ResolvedFeatureDecision[];
  readonly fingerprint: string;
};
export const EMPTY_FEATURE_DECISION_SNAPSHOT: FeatureDecisionSnapshot = {
  schemaVersion: 1,
  contextFingerprint:
    'sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a',
  resolvedAt: '1970-01-01T00:00:00Z',
  decisions: [],
  fingerprint:
    'sha256:524b084ddd237c33b2b5a303e240bc7bba3ec87edda842d3010935c7be5cd94a',
};

export class FeatureDecisionValidationError extends Error {
  readonly code: 'invalid' | 'incompatible';

  constructor(
    message: string,
    code: FeatureDecisionValidationError['code'] = 'invalid',
  ) {
    super(message);
    this.name = 'FeatureDecisionValidationError';
    this.code = code;
  }
}

export function validateFeatureDecisionSnapshot(
  snapshot: unknown,
): FeatureDecisionSnapshot {
  if (!isJsonValue(snapshot) || Array.isArray(snapshot))
    throw new FeatureDecisionValidationError(
      'feature decision snapshot must be an object',
    );
  const fields = snapshot as JsonObject;
  const names = Object.keys(fields).sort();
  const expected = [
    'contextFingerprint',
    'decisions',
    'fingerprint',
    'resolvedAt',
    'schemaVersion',
  ];
  if (
    names.length !== expected.length ||
    names.some((field, index) => field !== expected[index])
  )
    throw new FeatureDecisionValidationError(
      'feature decision snapshot has unknown fields',
    );
  if (fields.schemaVersion !== 1)
    throw new FeatureDecisionValidationError(
      'unsupported feature decision snapshot schema',
    );
  validateDigest(fields.contextFingerprint, 'context fingerprint');
  validateDigest(fields.fingerprint, 'snapshot fingerprint');
  if (
    typeof fields.resolvedAt !== 'string' ||
    !isCanonicalRfc3339Timestamp(fields.resolvedAt)
  )
    throw new FeatureDecisionValidationError(
      'resolvedAt must be a canonical UTC RFC3339 timestamp',
    );
  if (
    !Array.isArray(fields.decisions) ||
    fields.decisions.length > FEATURE_DECISION_LIMITS.maxDecisions
  )
    throw new FeatureDecisionValidationError(
      'snapshot contains too many decisions',
    );
  const decisions = fields.decisions.map((decision) => {
    if (!isJsonValue(decision) || Array.isArray(decision))
      throw new FeatureDecisionValidationError('decision must be an object');
    validateDecision(decision as JsonObject);
    return decision as ResolvedFeatureDecision;
  });
  decisions.sort((left, right) => compareUtf8(left.key, right.key));
  for (let index = 1; index < decisions.length; index += 1) {
    if (decisions[index - 1]?.key === decisions[index]?.key)
      throw new FeatureDecisionValidationError(
        'snapshot contains duplicate decision keys',
      );
  }
  const normalizedSnapshot: FeatureDecisionSnapshot = {
    schemaVersion: fields.schemaVersion,
    contextFingerprint: fields.contextFingerprint,
    resolvedAt: fields.resolvedAt,
    decisions,
    fingerprint: fields.fingerprint,
  };
  const fingerprintInput = {
    contextFingerprint: normalizedSnapshot.contextFingerprint,
    decisions,
    resolvedAt: normalizedSnapshot.resolvedAt,
    schemaVersion: normalizedSnapshot.schemaVersion,
  } as unknown as JsonValue;
  const expectedFingerprint = `sha256:${sha256Hex(canonicalBytes(fingerprintInput))}`;
  if (normalizedSnapshot.fingerprint !== expectedFingerprint)
    throw new FeatureDecisionValidationError(
      'snapshot fingerprint does not match canonical data',
    );
  if (
    canonicalBytes(normalizedSnapshot as unknown as JsonValue).byteLength >
    FEATURE_DECISION_LIMITS.maxSnapshotBytes
  )
    throw new FeatureDecisionValidationError(
      'canonical snapshot exceeds the byte limit',
    );
  return normalizedSnapshot;
}

function validateDecision(decision: JsonObject): void {
  const fields = Object.keys(decision).sort();
  const allowed = [
    'key',
    'provider',
    'reason',
    'sourceRevision',
    'type',
    'value',
    'variant',
  ];
  if (fields.some((field) => !allowed.includes(field)))
    throw new FeatureDecisionValidationError('decision has unknown fields');
  if (
    typeof decision.key !== 'string' ||
    !/^[a-z][a-z0-9]*(?:[._-][a-z0-9]+)*$/.test(decision.key)
  )
    throw new FeatureDecisionValidationError(
      'decision key does not use the supported form',
    );
  if (utf8Length(decision.key) > FEATURE_DECISION_LIMITS.maxKeyBytes)
    throw new FeatureDecisionValidationError(
      'decision key exceeds the supported byte limit',
    );
  if (
    decision.type !== 'boolean' &&
    decision.type !== 'string' &&
    decision.type !== 'integer' &&
    decision.type !== 'number' &&
    decision.type !== 'object'
  )
    throw new FeatureDecisionValidationError(
      'decision type is unsupported',
      'incompatible',
    );
  const value = decision.value;
  const validType =
    (decision.type === 'boolean' && typeof value === 'boolean') ||
    (decision.type === 'string' && typeof value === 'string') ||
    (decision.type === 'integer' &&
      typeof value === 'number' &&
      Number.isSafeInteger(value)) ||
    (decision.type === 'number' &&
      typeof value === 'number' &&
      Number.isFinite(value)) ||
    (decision.type === 'object' &&
      isJsonValue(value) &&
      typeof value === 'object' &&
      value !== null &&
      !Array.isArray(value));
  if (!validType)
    throw new FeatureDecisionValidationError(
      'decision value does not match its declared type',
    );
  validateJsonLimits(value, 1, { count: 0 });
  if (
    decision.type === 'object' &&
    canonicalBytes(value as JsonValue).byteLength >
      FEATURE_DECISION_LIMITS.maxObjectBytes
  )
    throw new FeatureDecisionValidationError(
      'decision object exceeds the byte limit',
    );
  validateOptionalString(
    decision.variant,
    FEATURE_DECISION_LIMITS.maxVariantBytes,
    'variant',
  );
  validateOptionalString(
    decision.reason,
    FEATURE_DECISION_LIMITS.maxReasonBytes,
    'reason',
  );
  validateOptionalString(
    decision.provider,
    FEATURE_DECISION_LIMITS.maxProviderBytes,
    'provider',
  );
  validateOptionalString(
    decision.sourceRevision,
    FEATURE_DECISION_LIMITS.maxSourceRevisionBytes,
    'source revision',
  );
}

function validateJsonLimits(
  value: JsonValue,
  depth: number,
  state: { count: number },
): void {
  if (depth > FEATURE_DECISION_LIMITS.maxDepth)
    throw new FeatureDecisionValidationError(
      'decision value exceeds the depth limit',
    );
  if (
    typeof value === 'number' &&
    Number.isInteger(value) &&
    !Number.isSafeInteger(value)
  )
    throw new FeatureDecisionValidationError(
      'JSON integer exceeds the JavaScript safe-integer limit',
    );
  if (Array.isArray(value)) {
    state.count += value.length;
    if (state.count > FEATURE_DECISION_LIMITS.maxItems)
      throw new FeatureDecisionValidationError(
        'decision value exceeds the item limit',
      );
    value.forEach((entry) => {
      validateJsonLimits(entry, depth + 1, state);
    });
    return;
  }
  if (value !== null && typeof value === 'object') {
    state.count += Object.keys(value).length;
    if (state.count > FEATURE_DECISION_LIMITS.maxItems)
      throw new FeatureDecisionValidationError(
        'decision value exceeds the item limit',
      );
    Object.entries(value).forEach(([_key, entry]) => {
      validateJsonLimits(entry, depth + 1, state);
    });
  }
}

function validateOptionalString(
  value: JsonValue | undefined,
  maximum: number,
  field: string,
): void {
  if (
    value !== undefined &&
    (typeof value !== 'string' || utf8Length(value) > maximum)
  )
    throw new FeatureDecisionValidationError(
      `${field} exceeds the supported byte limit`,
    );
}

function validateDigest(
  value: unknown,
  field: string,
): asserts value is string {
  if (typeof value !== 'string' || !/^sha256:[0-9a-f]{64}$/.test(value))
    throw new FeatureDecisionValidationError(
      `${field} must be a lowercase SHA-256 identifier`,
    );
}

function utf8Length(value: string): number {
  return new TextEncoder().encode(value).byteLength;
}

function compareUtf8(left: string, right: string): number {
  const leftBytes = new TextEncoder().encode(left);
  const rightBytes = new TextEncoder().encode(right);
  const length = Math.min(leftBytes.length, rightBytes.length);
  for (let index = 0; index < length; index += 1) {
    const difference = (leftBytes[index] ?? 0) - (rightBytes[index] ?? 0);
    if (difference !== 0) return difference;
  }
  return leftBytes.length - rightBytes.length;
}

function isCanonicalRfc3339Timestamp(value: string): boolean {
  const match =
    /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?Z$/.exec(
      value,
    );
  if (!match) return false;
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const hour = Number(match[4]);
  const minute = Number(match[5]);
  const second = Number(match[6]);
  const fraction = match[7];
  if (
    month < 1 ||
    month > 12 ||
    day < 1 ||
    hour > 23 ||
    minute > 59 ||
    second > 59 ||
    fraction?.endsWith('0')
  )
    return false;
  const leapYear = year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
  const monthDays = [
    31,
    leapYear ? 29 : 28,
    31,
    30,
    31,
    30,
    31,
    31,
    30,
    31,
    30,
    31,
  ];
  return day <= (monthDays[month - 1] ?? 0);
}
export type ControlInfoRequest = { readonly scope: Scope } & JsonObject;
export type EffectiveConfigEntry = {
  readonly path: string;
  readonly valueJson: string;
  readonly origin: string;
  readonly mutability: string;
  readonly pendingRestart?: boolean;
  readonly desiredValueJson?: string;
} & JsonObject;
type RuntimeConfigRejection = {
  readonly code: string;
  readonly keys: readonly string[];
};
export type EffectiveConfig = {
  readonly revision: string;
  readonly fingerprint: string;
  readonly entries: readonly EffectiveConfigEntry[];
  readonly pendingRestartPaths?: readonly string[];
  readonly desiredRevision?: string;
  readonly reloadsApplied?: number;
  readonly reloadsRejected?: number;
  readonly lastError?: string;
  readonly lastRejection?: RuntimeConfigRejection;
} & JsonObject;
export type GetEffectiveConfigRequest = { readonly scope: Scope } & JsonObject;
export type GetHostStatusRequest = { readonly scope: Scope } & JsonObject;
export type HostLifecycle =
  'built' | 'started' | 'draining' | 'shutdown' | 'unknown';
export type HostAdmission = 'open' | 'paused' | 'unknown';
export type WorkerLifecycle =
  'starting' | 'running' | 'draining' | 'stopped' | 'failed' | 'not_started';
export type MembershipState =
  | 'starting'
  | 'active'
  | 'draining'
  | 'terminated'
  | 'stale'
  | 'unconfigured'
  | 'unknown';
export type HostStatus = {
  readonly lifecycle: HostLifecycle;
  readonly admission: HostAdmission;
  readonly config: {
    readonly revision: string;
    readonly fingerprint: string;
    readonly loadedAt: string;
    readonly desiredRevision: string;
    readonly pendingRestartPaths: readonly string[];
    readonly dynamicPaths: readonly string[];
    readonly afterDrainPaths: readonly string[];
    readonly restartPaths: readonly string[];
    readonly reloadsApplied: number;
    readonly reloadsRejected: number;
    readonly lastErrorCode: string;
    readonly lastErrorField: string;
    readonly applyFailedReloads: number;
    readonly configurationRevision: number;
    readonly lastRejection?: RuntimeConfigRejection;
  };
  readonly registry: {
    readonly catalogFingerprint: string;
    readonly workflowTags: readonly {
      readonly registryKey: string;
      readonly tag: string;
      readonly version: string;
    }[];
    readonly workflowTagsTruncated: boolean;
    readonly workflowUsage: readonly {
      readonly workflowId: string;
      readonly version: string;
      readonly activeExecutions: number;
    }[];
    readonly packageUsage: readonly {
      readonly packageId: string;
      readonly version: string;
      readonly activeExecutions: number;
    }[];
    readonly usageApproximate: boolean;
    readonly usageTruncated: boolean;
  };
  readonly worker: {
    readonly lifecycle: WorkerLifecycle;
    readonly inFlight: number;
    readonly concurrencyEffective: number;
    readonly concurrencyAvailable: boolean;
  };
  readonly membership: {
    readonly configured: boolean;
    readonly state: MembershipState;
    readonly epoch: number;
    readonly epochAvailable: boolean;
  };
  readonly cluster?: {
    readonly membershipAvailable: boolean;
    readonly activeHosts: number;
    readonly startingHosts: number;
    readonly drainingHosts: number;
    readonly terminatedHosts: number;
    readonly staleHosts: number;
    readonly selfOwnerFingerprint: string;
    readonly selfMembershipState: MembershipState;
    readonly selfEpoch: number;
    readonly selfEpochAvailable: boolean;
    readonly hostsTruncated: boolean;
    readonly staleClaimsRecent: number;
    readonly staleClaimsRecentAvailable: boolean;
  };
  readonly readiness: {
    readonly ready: boolean;
    readonly reasons: readonly string[];
  };
  readonly packages: readonly {
    readonly packageId: string;
    readonly version: string;
    readonly state: 'composed_in_process' | 'unknown';
  }[];
  readonly processScopedKeys: readonly string[];
  readonly packagesTruncated: boolean;
  readonly auditMode?: 'none' | 'required' | 'completion_only' | (string & {});
  readonly retainedPayloads?: {
    readonly currentBytes: number;
    readonly limitBytes?: number;
  };
} & JsonObject;
export type PluginPackageSummary = {
  readonly packageId: string;
  readonly version: string;
  readonly targetTriple: string;
  readonly state: string;
  readonly active: boolean;
  readonly pinned: boolean;
  readonly installedAt: string;
} & JsonObject;
export type HostCapabilityState = 0 | 1 | 2 | 3;
export type HostCapabilityDescriptor = {
  readonly id: string;
  readonly version: string;
  readonly state: HostCapabilityState;
  readonly evidenceDigest: string;
  readonly diagnostics: readonly string[];
} & JsonObject;
export type HostDescriptor = {
  readonly version: string;
  readonly capabilities: readonly HostCapabilityDescriptor[];
  readonly ready: boolean;
  readonly requiredCapabilities: readonly string[];
  readonly diagnostics: readonly string[];
} & JsonObject;
export type ControlInfoResponse = {
  readonly protocol?: string;
  readonly version?: string;
  readonly status?: string;
  readonly capabilities?: readonly string[];
  readonly requiredActions?: readonly string[];
  readonly maxPageSize?: number;
  readonly maxWakePayloadBytes?: string;
  readonly eventRetentionSeconds?: string;
  readonly pluginPackages?: readonly PluginPackageSummary[];
  readonly descriptor?: HostDescriptor;
} & JsonObject;
export type ExecutionSummary = {
  readonly execution?: ControlExecutionRef;
  readonly workflowId: string;
  readonly workflowVersion: string;
  readonly status: string;
  readonly revision: string;
  readonly generation: string;
  readonly startedAt: string;
  readonly finishedAt: string;
  readonly updatedAt: string;
} & JsonObject;
export type ListExecutionsRequest = {
  readonly scope: Scope;
  readonly pageSize?: number;
  readonly pageToken?: string;
  readonly workflowId?: string;
  readonly statuses?: readonly string[];
} & JsonObject;
export type ListExecutionsResponse = {
  readonly executions: readonly ExecutionSummary[];
  readonly nextPageToken: string;
  readonly readAt: string;
} & JsonObject;
export type VisibilityTimeRange = {
  readonly from?: string;
  readonly to?: string;
};
export type VisibilityAttributeTerm = {
  readonly name: string;
  readonly operator:
    | 'equal'
    | 'lessThan'
    | 'lessThanOrEqual'
    | 'greaterThan'
    | 'greaterThanOrEqual';
  readonly keyword?: string;
  readonly integer?: number | string;
  readonly boolean?: boolean;
  readonly datetime?: string;
};
export type ExecutionFilter = {
  readonly workflowIds?: readonly string[];
  readonly workflowVersions?: readonly string[];
  readonly workflowDigests?: readonly string[];
  readonly statuses?: readonly string[];
  readonly startedAt?: VisibilityTimeRange;
  readonly updatedAt?: VisibilityTimeRange;
  readonly finishedAt?: VisibilityTimeRange;
  readonly parent?: ControlExecutionRef;
  readonly errorClasses?: readonly string[];
  readonly errorCodes?: readonly string[];
  readonly attributes?: readonly VisibilityAttributeTerm[];
};
export type ExecutionOrder = {
  readonly key?: 'updatedAt' | 'startedAt';
  readonly direction?: 'ascending' | 'descending';
};
export type QueryExecutionsRequest = {
  readonly scope: Scope;
  readonly filter?: ExecutionFilter;
  readonly order?: ExecutionOrder;
  readonly pageSize?: number;
  readonly cursor?: string;
};
export type CountExecutionsRequest = {
  readonly scope: Scope;
  readonly filter?: ExecutionFilter;
};
export type IndexedExecutionSummary = {
  readonly execution?: ControlExecutionRef;
  readonly workflowId: string;
  readonly workflowVersion: string;
  readonly workflowDigest: string;
  readonly status: string;
  readonly revision: string;
  readonly startedAt: string;
  readonly finishedAt: string;
  readonly updatedAt: string;
  readonly parent?: ControlExecutionRef;
  readonly errorClass: string;
  readonly errorCode: string;
  readonly redactedAttributesJson: string;
};
export type VisibilityConsistency = {
  readonly indexedThrough: number | string;
  readonly readAt: string;
  readonly lagMs: number | string;
};
export type QueryExecutionsResponse = {
  readonly executions: readonly IndexedExecutionSummary[];
  readonly nextCursor: string;
  readonly consistency?: VisibilityConsistency;
};
export type CountExecutionsResponse = {
  readonly count: number | string;
  readonly atLeast: boolean;
  readonly consistency?: VisibilityConsistency;
};
export type BatchAction =
  | { readonly type: 'rerun_from_failed_node' }
  | { readonly type: 'restart_as_new' }
  | { readonly type: 'migrate'; readonly targetVersion: string }
  | { readonly type: 'cancel'; readonly reason: string }
  | { readonly type: 'terminate'; readonly reason: string };
export type BatchState =
  'running' | 'paused' | 'tripped' | 'completed' | 'cancelled';
export type BatchItemOutcome =
  | 'pending'
  | 'processing'
  | 'restarted'
  | 'migrated'
  | 'cancelled'
  | 'terminated'
  | 'blocked'
  | 'skipped'
  | 'conflict'
  | 'ineligible'
  | 'failed';
export type BatchSelector = {
  readonly workflowId?: string;
  readonly pinnedWorkflowVersion?: string;
  readonly pinnedBuildId?: string;
  readonly statuses?: readonly string[];
  readonly errorCodes?: readonly string[];
  readonly errorClasses?: readonly string[];
  readonly failedNode?: string;
  readonly window?: VisibilityTimeRange;
};
export type BatchWarning = {
  readonly kind: string;
  readonly path: string;
  readonly node: string;
};
export type BatchItem = {
  readonly execution: ControlExecutionRef;
  readonly observedRevision: number | string;
  readonly eligible: boolean;
  readonly reason: string;
  readonly action: string;
  readonly warnings: readonly BatchWarning[];
  readonly migrationReceiptId?: string;
  readonly planClass?: string;
  readonly blockers?: readonly MigrationBlocker[];
  readonly unblocksAt?: string;
};
export type PreviewBatchRequest = {
  readonly scope: Scope;
  readonly selector: BatchSelector;
  readonly action: BatchAction;
  readonly cursor?: string;
  readonly pageSize?: number;
  readonly commandId?: string;
};
export type PreviewBatchResponse = {
  readonly previewId: string;
  readonly previewDigest: string;
  readonly expiresAt: string;
  readonly total: number | string;
  readonly eligible: number | string;
  readonly ineligible: number | string;
  readonly items: readonly BatchItem[];
  readonly nextCursor: string;
  readonly consistency?: VisibilityConsistency;
  readonly visibilityLagExceeded: boolean;
  readonly byPlanClass?: Readonly<Record<string, number | string>>;
};
export type ApplyBatchRequest = {
  readonly scope: Scope;
  readonly previewId: string;
  readonly previewDigest: string;
  readonly commandId: string;
};
export type GetBatchRequest = {
  readonly scope: Scope;
  readonly batchId?: string;
  readonly commandId?: string;
  readonly cursor?: string;
  readonly pageSize?: number;
};
export type BatchControlRequest = {
  readonly scope: Scope;
  readonly batchId: string;
  readonly commandId: string;
  readonly expectedRevision: number | string;
};
export type BatchReceipt = {
  readonly scope: Scope;
  readonly batchId: string;
  readonly commandId: string;
  readonly principal: string;
  readonly selector: BatchSelector;
  readonly previewId: string;
  readonly previewDigest: string;
  readonly action: BatchAction;
  readonly state: BatchState;
  readonly total: number | string;
  readonly eligible: number | string;
  readonly restarted: number | string;
  readonly skipped: number | string;
  readonly conflicts: number | string;
  readonly ineligible: number | string;
  readonly failed: number | string;
  readonly consecutiveFailures: number | string;
  readonly revision: number | string;
  readonly createdAt: string;
  readonly updatedAt: string;
  readonly deadlineAt?: string;
};
export type BatchCommandReceipt = {
  readonly commandId: string;
  readonly batch: BatchReceipt;
  readonly duplicate: boolean;
};
export type BatchResultItem = {
  readonly preview: BatchItem;
  readonly commandId: string;
  readonly outcome: BatchItemOutcome;
  readonly errorCode: string;
  readonly migrationReceiptId?: string;
  readonly blockerCodes?: readonly string[];
  readonly unblocksAt?: string;
};
export type GetBatchResponse = {
  readonly batch: BatchReceipt;
  readonly items: readonly BatchResultItem[];
  readonly nextCursor: string;
  readonly commandReceipt?: BatchCommandReceipt;
};
export type GetExecutionRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
} & JsonObject;
export type SendSignalRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
  readonly idempotencyKey: string;
  readonly name: string;
  readonly payload: Uint8Array;
  readonly contentType: string;
  readonly deadlineMs?: number;
};
export type SignalReceipt = {
  readonly signalId: string;
  readonly accepted: boolean;
  readonly duplicate: boolean;
  readonly sequence: string;
  readonly acceptedAt: string;
  readonly revision: string;
} & JsonObject;
export type QueryExecutionRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
  readonly operation: string;
  readonly payload: Uint8Array;
  readonly contentType: string;
  readonly deadlineMs?: number;
};
export type QueryExecutionResponse = {
  readonly payload?: string;
  readonly contentType: string;
  readonly observedRevision: string;
  readonly consistency: number | string;
} & JsonObject;
export type SubmitUpdateRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
  readonly idempotencyKey: string;
  readonly operation: string;
  readonly payload: Uint8Array;
  readonly contentType: string;
  readonly deadlineMs?: number;
};
export type UpdateReceipt = {
  readonly updateId: string;
  readonly state: number | string;
  readonly duplicate: boolean;
  readonly acceptedAt: string;
  readonly revision: string;
} & JsonObject;
export type GetUpdateResultRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
  readonly updateId: string;
  readonly deadlineMs?: number;
} & JsonObject;
export type UpdateResultResponse = {
  readonly updateId: string;
  readonly state: number | string;
  readonly payload?: string;
  readonly contentType: string;
  readonly error?: string;
} & JsonObject;
export type PromiseStatus =
  'unspecified' | 'pending' | 'resolved' | 'rejected' | 'expired' | 'cancelled';
export type PromiseError = { readonly code: string; readonly message: string };
export type PromiseReference = {
  readonly execution: ControlExecutionRef;
  readonly name: string;
} & JsonObject;
export type SettlePromiseRequest = {
  readonly scope: Scope;
  readonly token: string;
  readonly idempotencyKey: string;
  readonly valueJson?: Uint8Array;
  readonly error?: PromiseError;
  readonly contentDigest: string;
  readonly deadlineMs?: number;
};
export type SettlePromiseResponse = {
  readonly promise?: PromiseReference;
  readonly duplicate?: boolean;
  readonly state: number | string;
  readonly waiterCount?: number | string;
} & JsonObject;
export type ArtifactCommandRequest = {
  readonly scope: Scope;
  readonly operation:
    | 'beginWrite'
    | 'writePart'
    | 'finishWrite'
    | 'cancelWrite'
    | 'describe'
    | 'read'
    | 'pin'
    | 'release';
  readonly inputJson: string;
  readonly data?: Uint8Array;
  readonly deadlineMs?: number;
};
export type ArtifactCommandResponse = {
  readonly outputJson?: string;
  /** Base64, the JSON form of a protobuf bytes field. */
  readonly data?: string;
} & JsonObject;
/** The scope of an archive request, which the service names with other fields. */
export type ArchiveScope = {
  readonly organizationId: string;
  readonly projectId: string;
  readonly environment: string;
};
export type ArchiveCommandRequest = {
  readonly scope: ArchiveScope;
  readonly operation:
    | 'export'
    | 'purge'
    | 'purgeBlockers'
    | 'setHold'
    | 'getPolicy'
    | 'setPolicy';
  readonly inputJson: string;
};
export type ArchiveCommandResponse = {
  readonly outputJson?: string;
} & JsonObject;
export type QueryArchiveRequest = {
  readonly scope: ArchiveScope;
  readonly workflowId?: string;
  readonly archivedAfter?: string;
  readonly archivedBefore?: string;
  readonly terminalStatus?: string;
  readonly archiveId?: string;
  readonly pageSize?: number;
  readonly cursor?: string;
};
export type ArchivedExecutionWire = {
  readonly archiveId: string;
  readonly execution: ControlExecutionRef;
  readonly workflowId: string;
  readonly terminalStatus: string;
  readonly archivedAt: string;
  readonly restoredAt?: string;
  readonly manifestDigest: string;
  readonly source?: string;
  readonly ageSeconds?: number | string;
} & JsonObject;
export type QueryArchiveResponse = {
  readonly executions?: readonly ArchivedExecutionWire[];
  readonly nextCursor?: string;
} & JsonObject;
export type GetArchivedExecutionRequest = {
  readonly scope: ArchiveScope;
  readonly execution: ControlExecutionRef;
};
export type GetArchivedExecutionResponse = ArchivedExecutionWire & {
  readonly readPoint?: number | string;
  /** Base64 JSON documents, one per journal event. */
  readonly eventsJson?: readonly string[];
};
export type RestoreArchiveRequest = GetArchivedExecutionRequest & {
  readonly commandId: string;
};
export type RestoreArchiveResponse = {
  readonly execution: GetArchivedExecutionResponse;
} & JsonObject;
export type GetPromiseRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
  readonly name: string;
  readonly deadlineMs?: number;
} & JsonObject;
export type GetPromiseResponse = {
  readonly promise?: PromiseReference;
  readonly state: number | string;
  readonly createdAt: string;
  readonly expiresAt?: string;
  readonly valueJson?: string;
  readonly error?: PromiseError;
} & JsonObject;
export type ListHumanTasksRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
} & JsonObject;
export type ListHumanTasksResponse = {
  readonly tasksJson?: string;
} & JsonObject;
/** A human task of an execution. `state` is `pending`, `completed`, `rejected`, or another final state. */
export type HumanTaskView = {
  readonly execution: ControlExecutionRef;
  readonly nodeId: string;
  readonly taskId: string;
  readonly title: string;
  readonly description?: string;
  readonly formSchema: JsonObject;
  readonly assignee?: JsonValue;
  readonly reminder?: JsonValue;
  readonly formFingerprint: string;
  readonly state: string;
  readonly createdAt: string;
  readonly deadlineAt?: string;
  readonly completionDigest?: string;
  readonly completedBy?: JsonValue;
  readonly completedAt?: string;
};
export type ExecutionDetail = {
  readonly summary?: ExecutionSummary;
  readonly redactedViewJson?: string;
  readonly definition?: {
    readonly scope: string;
    readonly definitionId: string;
    readonly version: string;
    readonly digest: string;
    readonly versionTag: string;
  };
  readonly runtimeProfile?: {
    readonly profileId: string;
    readonly version: number;
    readonly scope: string;
    readonly fingerprint: string;
    readonly configFingerprint: string;
    readonly secretTargets: readonly string[];
    readonly resolvedAt: string;
  };
  readonly outputJson?: string;
} & JsonObject;
export type GetPendingExecutionStatusRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
} & JsonObject;
export type PendingGate = {
  readonly gateId: string;
  readonly execution?: ControlExecutionRef;
  readonly scope?: Scope;
  readonly state: string;
  readonly reason: string;
  readonly revision: string;
  readonly createdAt: string;
  readonly releasedAt: string;
} & JsonObject;
export type PendingExecutionStatus = {
  readonly execution?: ControlExecutionRef;
  readonly revision: string;
  readonly gate?: PendingGate;
  readonly admission: string;
  readonly blockedReason: string;
  readonly queue: string;
} & JsonObject;
export type PendingGateReceipt = {
  readonly gate?: PendingGate;
  readonly duplicate: boolean;
} & JsonObject;
export type HoldPendingGateRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
  readonly gateId: string;
  readonly reason: string;
  readonly expectedRevision: Int64Input;
  readonly idempotencyKey: string;
} & JsonObject;
export type ReleasePendingGateRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
  readonly gateId: string;
  readonly expectedRevision: Int64Input;
  readonly idempotencyKey: string;
} & JsonObject;
export type ListTimelineRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
  readonly pageSize?: number;
  readonly pageToken?: string;
  readonly nodeIds?: readonly string[];
  readonly eventKinds?: readonly string[];
} & JsonObject;
export type TimelineEntry = {
  readonly sequence: string;
  readonly kind: string;
  readonly nodeId: string;
  readonly at: string;
  readonly terminalStatus: string;
  readonly errorMessage: string;
  readonly redactedDetailsJson?: string;
} & JsonObject;
export type ListTimelineResponse = {
  readonly entries: readonly TimelineEntry[];
  readonly nextPageToken: string;
  readonly availableFrom: string;
} & JsonObject;
export type WatchExecutionRequest = {
  readonly scope: Scope;
  readonly execution?: ControlExecutionRef;
  readonly afterCursor?: Int64Input;
  readonly nodeIds?: readonly string[];
  readonly eventKinds?: readonly string[];
};
export type ExecutionEvent = {
  readonly cursor?: number | string;
  readonly observedAt?: string;
  readonly snapshot?: ExecutionDetail;
  readonly timeline?: TimelineEntry;
  readonly command?: CommandReceipt;
  readonly terminal?: { readonly status: string } & JsonObject;
} & JsonObject;
export type StartExecutionResponse = {
  readonly execution?: ControlExecutionRef;
  readonly status: string;
  readonly submittedAt: string;
} & JsonObject;
export type WorkflowRegistrationResponse = {
  readonly workflowId?: string;
  readonly workflowVersion?: string;
  readonly digest?: string;
  readonly status?: string;
  readonly duplicate?: boolean;
  readonly outcome?: string;
} & JsonObject;
export type StartNodeTestRequest = CallContext & {
  readonly scope: Scope;
  readonly draftId: string;
  readonly expectedRevision: Int64Input;
  readonly nodeId: string;
  readonly eventJson?: JsonValue;
  readonly contextJson?: JsonValue;
  readonly configOverrideJson?: JsonValue;
  readonly variablesJson?: JsonValue;
  readonly upstreamOutputsJson?: JsonValue;
  readonly timeoutMs?: Int64Input;
  readonly useNodePolicy?: boolean;
};
export type StartNodeTestResponse = {
  readonly execution?: ControlExecutionRef;
  readonly status: string;
  readonly submittedAt: string;
} & JsonObject;
export type HumanPrincipal = {
  readonly subjectDigest: string;
  readonly label: string;
  readonly audience: string;
} & JsonObject;
export type ControlAction = {
  readonly action:
    | 'pause'
    | 'resume'
    | 'cancel'
    | 'terminate'
    | 'rerunFrom'
    | 'resumeFromBreakpoint'
    | 'resumeSaga'
    | 'wakeWait'
    | 'completeHumanTask'
    | 'rejectHumanTask'
    | 'cancelHumanTask'
    | 'restartFromPrefix'
    | 'restartAsNew'
    | 'resetToPoint'
    | 'reschedule'
    | 'dequeue';
  readonly node?: string;
  readonly mode?: 'node' | 'prefix';
  readonly upToSequence?: Int64Input;
  readonly expectedRevision?: Int64Input;
  readonly payloadJson?: JsonValue;
  readonly targetDefinition?: JsonValue;
  readonly targetVersion?: string;
  readonly derive?: RestartDeriveSelector;
  readonly previewDigest?: string;
  readonly previewExpiresAt?: string;
  readonly taskId?: string;
  readonly inputJson?: JsonValue;
  readonly principal?: HumanPrincipal;
  readonly formFingerprint?: string;
  readonly itemId?: string;
  readonly runAt?: string;
  readonly reason?: string;
  readonly actor?: string;
  readonly idempotencyKey?: string;
};
export type SubmitControlRequest = CallContext & {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
  readonly commandId: string;
  readonly expectedRevision: Int64Input;
  readonly reason: string;
  readonly action: ControlAction;
};
export type CommandReceipt = {
  readonly commandId: string;
  readonly status: string;
  readonly execution?: ControlExecutionRef;
  readonly appliedRevision: string;
  readonly actor: string;
  readonly reason: string;
  readonly receivedAt: string;
  readonly appliedAt: string;
  readonly message: string;
};
export type GetControlReceiptRequest = {
  readonly scope: Scope;
  readonly execution?: ControlExecutionRef;
  readonly commandId: string;
} & JsonObject;
export type PublishEventRequest = CallContext & {
  readonly scope: Scope;
  readonly eventId?: string;
  readonly eventName: string;
  readonly correlationKey?: string;
  readonly payload?: JsonValue;
  readonly occurredAt?: string;
};
export type PublishEventResponse = {
  readonly eventId?: string;
  readonly deliveredWaits?: string;
  readonly duplicate?: boolean;
} & JsonObject;
export type SourceBindingTarget =
  | {
      readonly kind: 'workflow_trigger';
      readonly triggerId: string;
    }
  | {
      readonly kind: 'event_wait';
      readonly eventName: string;
      readonly correlationKey: string;
      readonly catalogDigest: string;
    }
  | {
      readonly kind: 'entity_command';
      readonly organizationId: string;
      readonly projectId: string;
      readonly namespace: string;
      readonly environment: string;
      readonly service: string;
      readonly handler: string;
      readonly key: JsonValue;
    };
export type SourceBinding = {
  readonly bindingId: string;
  readonly sourceKind: string;
  readonly topic: string;
  readonly revision: number;
  readonly target: SourceBindingTarget;
  readonly enabled: boolean;
};
export type RegisterSourceBindingRequest = CallContext & {
  readonly scope: Scope;
  readonly binding: SourceBinding;
};
export type RegisterSourceBindingResponse = {
  readonly bindingId?: string;
  readonly revision?: string;
} & JsonObject;
export type ExportReplayRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
} & JsonObject;
export type ExportReplayResponse = {
  readonly replayJson?: string;
  readonly historyComplete?: boolean;
  readonly exportedAt?: string;
} & JsonObject;
export type PreviewRestartRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
  readonly upToSequence?: Int64Input;
  readonly targetDefinition?: JsonValue;
  readonly targetVersion?: string;
};
export type PreviewRestartResponse = {
  readonly previewJson?: string;
} & JsonObject;
export type RestartDeriveSelector = {
  readonly stateKeys?: readonly string[];
  readonly invocationOutputs?: readonly string[];
  readonly promiseViews?: readonly string[];
} & JsonObject;
export type RestartAsNewRequest = CallContext & {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
  readonly commandId: string;
  readonly expectedRevision: Int64Input;
  readonly reason?: string;
  readonly derive?: RestartDeriveSelector;
  readonly targetDefinition?: JsonValue;
  readonly targetVersion?: string;
};
export type RestartReceipt = {
  readonly sourceExecution?: ControlExecutionRef;
  readonly newExecution?: ControlExecutionRef;
  readonly outcome: string;
  readonly dedupeKey: string;
} & JsonObject;
export type PreviewResetRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
  readonly upToSequence?: Int64Input;
} & JsonObject;
export type PreviewResetResponse = {
  readonly previewJson?: string;
} & JsonObject;
export type ResetToPointRequest = CallContext & {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
  readonly commandId: string;
  readonly expectedRevision: Int64Input;
  readonly reason?: string;
  readonly upToSequence: Int64Input;
  readonly previewDigest: string;
  readonly previewExpiresAt: string;
};

export type CallContext = {
  requestId?: string;
  idempotencyKey?: string;
};

export type RemoteReference = {
  referenceType: 'git' | 'oci' | 'http';
  sourceRef: string;
  parameters?: Record<string, string>;
  expectedDigest?: string;
  revisionHint?: string;
  entrypoint?: string;
} & JsonObject;

export type GraphWorkflowRegistration = CallContext & {
  scope: Scope;
  workflowId: string;
  version: string;
  document?: AuthoringDocument | JsonObject;
  digest?: string;
  sourceRef?: RemoteReference;
  eventCatalog?: EventCatalog;
  eventCatalogDigest?: string;
};

export type UnregisterWorkflowRequest = {
  readonly scope: Scope;
  readonly workflowId: string;
  readonly workflowVersion: string;
};

export type UnregisterWorkflowResponse = {
  readonly removed: boolean;
};

export type ValidateGraphWorkflowRequest = CallContext & {
  scope: Scope;
  document: AuthoringDocument | JsonObject;
};

export type ValidationDiagnostic = {
  readonly code: string;
  readonly message: string;
  readonly path?: string;
  readonly subject?: string;
  readonly severity?: string;
  readonly source?: string;
} & JsonObject;

export type ValidationReportResponse = {
  readonly valid?: boolean;
  readonly diagnostics?: readonly ValidationDiagnostic[];
  readonly structuralOnly?: boolean;
} & JsonObject;

export type StartExecutionRequest = CallContext & {
  scope: Scope;
  input: JsonValue;
  featureDecisionCatalogDigest: string;
  featureDecisionSnapshot: FeatureDecisionSnapshot;
  workflow?: AuthoringDocument | JsonObject;
  workflowId?: string;
  workflowVersion?: string;
  workflowVersionTag?: string;
  idempotencyKey?: string;
  executionId?: string;
  runId?: string;
  collectResult?: boolean;
  includeNodeOutputs?: boolean;
  timeoutMs?: number;
  profile?: JsonObject;
};

export type TakeExecutionResultRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
} & JsonObject;

export type TakeExecutionResultResponse = {
  readonly status: string;
  readonly resultJson?: string;
  readonly errorMessage?: string;
  readonly traceJson?: string;
  readonly traceId?: string;
} & JsonObject;

export type GetExecutionTraceRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
} & JsonObject;

export type GetExecutionTraceResponse = {
  readonly traceJson: string;
} & JsonObject;

export type SetCaptureRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
  readonly outputsEnabled: boolean;
  readonly expectedRevision: Int64Input;
  readonly commandId: string;
} & JsonObject;

export type SetCaptureResponse = {
  readonly execution?: ControlExecutionRef;
  readonly revision: Int64Input;
  readonly outputsEnabled: boolean;
} & JsonObject;

export type ExplainReadinessRequest = {
  readonly scope: Scope;
  readonly execution: ControlExecutionRef;
  readonly nodeId?: string;
} & JsonObject;

export type ExplainReadinessResponse = {
  readonly readinessJson: string;
} & JsonObject;

export function graphRegistrationWire(
  request: GraphWorkflowRegistration,
): JsonObject {
  const document =
    request.document === undefined
      ? undefined
      : structuredClone(request.document);
  if (
    request.eventCatalog !== undefined &&
    document !== undefined &&
    typeof document === 'object' &&
    !Array.isArray(document)
  ) {
    (document as JsonObject).eventCatalog = structuredClone(
      request.eventCatalog,
    );
  }
  return {
    scope: request.scope,
    request_id: request.requestId ?? '',
    idempotency_key: request.idempotencyKey ?? '',
    workflow_id: request.workflowId,
    workflow_version: request.version,
    ...(document === undefined ? {} : { document_json: jsonBytes(document) }),
    ...(request.digest === undefined ? {} : { digest: request.digest }),
    ...(request.sourceRef === undefined
      ? {}
      : { source_ref_json: jsonBytes(request.sourceRef) }),
    ...(request.eventCatalogDigest === undefined
      ? {}
      : { event_catalog_digest: request.eventCatalogDigest }),
  };
}

export function validateGraphWorkflowWire(
  request: ValidateGraphWorkflowRequest,
): JsonObject {
  return {
    scope: request.scope,
    request_id: request.requestId ?? '',
    document_json: jsonBytes(request.document),
  };
}

export function startExecutionWire(request: StartExecutionRequest): JsonObject {
  validateDigest(
    request.featureDecisionCatalogDigest,
    'feature decision catalog digest',
  );
  const featureDecisionSnapshot = validateFeatureDecisionSnapshot(
    request.featureDecisionSnapshot,
  );
  const wire: JsonObject = {
    scope: request.scope,
    request_id: request.requestId ?? '',
    input_json: jsonBytes(request.input),
    feature_decision_catalog_digest: request.featureDecisionCatalogDigest,
    feature_decision_snapshot_json: jsonBytes(
      featureDecisionSnapshot as unknown as JsonValue,
    ),
  };
  if (request.workflow !== undefined)
    wire.workflow_json = jsonBytes(request.workflow);
  if (request.workflowId !== undefined)
    wire.registered_workflow_id = request.workflowId;
  if (request.workflowVersion !== undefined)
    wire.registered_workflow_version = request.workflowVersion;
  if (request.workflowVersionTag !== undefined)
    wire.registered_workflow_version_tag = request.workflowVersionTag;
  if (request.idempotencyKey !== undefined)
    wire.idempotency_key = request.idempotencyKey;
  if (request.executionId !== undefined)
    wire.execution_id = request.executionId;
  if (request.runId !== undefined) wire.run_id = request.runId;
  if (request.collectResult !== undefined)
    wire.collect_result = request.collectResult;
  if (request.includeNodeOutputs === true) wire.include_node_outputs = true;
  if (request.timeoutMs !== undefined) wire.timeout_ms = request.timeoutMs;
  if (request.profile !== undefined) wire.profile = request.profile;
  return wire;
}

export function holdPendingGateWire(
  request: HoldPendingGateRequest,
): JsonObject {
  return {
    scope: request.scope,
    execution: request.execution,
    gate_id: request.gateId,
    reason: request.reason,
    expected_revision: normalizeInt64(
      request.expectedRevision,
    ) as unknown as JsonValue,
    idempotency_key: request.idempotencyKey,
  };
}

export function releasePendingGateWire(
  request: ReleasePendingGateRequest,
): JsonObject {
  return {
    scope: request.scope,
    execution: request.execution,
    gate_id: request.gateId,
    expected_revision: normalizeInt64(
      request.expectedRevision,
    ) as unknown as JsonValue,
    idempotency_key: request.idempotencyKey,
  };
}

export function startNodeTestWire(request: StartNodeTestRequest): JsonObject {
  const wire: JsonObject = {
    scope: request.scope,
    request_id: request.requestId ?? '',
    draft_id: request.draftId,
    expected_revision: normalizeInt64(
      request.expectedRevision,
    ) as unknown as JsonValue,
    node_id: request.nodeId,
    timeout_ms: normalizeInt64(request.timeoutMs) as unknown as JsonValue,
    use_node_policy: request.useNodePolicy ?? false,
  };
  for (const [key, value] of Object.entries({
    event_json: request.eventJson,
    context_json: request.contextJson,
    config_override_json: request.configOverrideJson,
    variables_json: request.variablesJson,
    upstream_outputs_json: request.upstreamOutputsJson,
  }))
    if (value !== undefined) wire[key] = jsonBytes(value);
  return wire;
}

export function submitControlWire(request: SubmitControlRequest): JsonObject {
  return {
    scope: request.scope,
    execution: request.execution,
    command_id: request.commandId,
    expected_revision: normalizeInt64(
      request.expectedRevision,
    ) as unknown as JsonValue,
    reason: request.reason ?? '',
    ...controlActionWire(request.action, request.execution.executionId),
  };
}

export function publishEventWire(request: PublishEventRequest): JsonObject {
  return {
    scope: request.scope,
    event_id: request.eventId ?? '',
    event_name: request.eventName,
    correlation_key: request.correlationKey ?? '',
    payload_json: (request.payload === undefined
      ? new TextEncoder().encode('{}')
      : new TextEncoder().encode(
          JSON.stringify(request.payload),
        )) as unknown as JsonValue,
    occurred_at: request.occurredAt ?? '',
  };
}

export function registerSourceBindingWire(
  request: RegisterSourceBindingRequest,
): JsonObject {
  return {
    scope: request.scope,
    binding_json: new TextEncoder().encode(
      JSON.stringify({
        ...request.binding,
        scope: {
          organizationId: request.scope.organization,
          projectId: request.scope.project,
          environment: request.scope.environment,
        },
      }),
    ) as unknown as JsonValue,
  };
}

export function previewRestartWire(request: PreviewRestartRequest): JsonObject {
  const wire: JsonObject = {
    scope: request.scope,
    execution: request.execution,
    up_to_sequence: normalizeInt64(
      request.upToSequence,
    ) as unknown as JsonValue,
    target_version: request.targetVersion ?? '',
  };
  if (request.targetDefinition !== undefined)
    wire.target_definition_json = jsonBytes(request.targetDefinition);
  return wire;
}

export function restartAsNewWire(request: RestartAsNewRequest): JsonObject {
  const wire: JsonObject = {
    scope: request.scope,
    execution: request.execution,
    command_id: request.commandId,
    expected_revision: normalizeInt64(
      request.expectedRevision,
    ) as unknown as JsonValue,
    reason: request.reason ?? '',
    target_version: request.targetVersion ?? '',
  };
  if (request.derive !== undefined)
    wire.derive = {
      state_keys: [...(request.derive.stateKeys ?? [])],
      invocation_outputs: [...(request.derive.invocationOutputs ?? [])],
      promise_views: [...(request.derive.promiseViews ?? [])],
    };
  if (request.targetDefinition !== undefined)
    wire.target_definition_json = jsonBytes(request.targetDefinition);
  return wire;
}

export function previewResetWire(request: PreviewResetRequest): JsonObject {
  return {
    scope: request.scope,
    execution: request.execution,
    up_to_sequence: normalizeInt64(
      request.upToSequence,
    ) as unknown as JsonValue,
  };
}

export function resetToPointWire(request: ResetToPointRequest): JsonObject {
  return {
    scope: request.scope,
    execution: request.execution,
    command_id: request.commandId,
    expected_revision: normalizeInt64(
      request.expectedRevision,
    ) as unknown as JsonValue,
    reason: request.reason ?? '',
    up_to_sequence: normalizeInt64(
      request.upToSequence,
    ) as unknown as JsonValue,
    preview_digest: request.previewDigest,
    preview_expires_at: request.previewExpiresAt,
  };
}

export function watchExecutionWire(request: WatchExecutionRequest): JsonObject {
  const { afterCursor, execution, eventKinds, nodeIds, scope } = request;
  return {
    scope,
    ...(execution === undefined ? {} : { execution }),
    ...(nodeIds === undefined ? {} : { node_ids: [...nodeIds] }),
    ...(eventKinds === undefined ? {} : { event_kinds: [...eventKinds] }),
    ...(afterCursor === undefined
      ? {}
      : { after_cursor: normalizeInt64(afterCursor) as unknown as JsonValue }),
  };
}

function controlActionWire(
  action: ControlAction,
  requestExecutionId: string,
): JsonObject {
  if (['pause', 'resume', 'cancel', 'terminate'].includes(action.action))
    return actionWire(action.action, {});
  if (action.action === 'resumeSaga') return actionWire('resumeSaga', {});
  if (action.action === 'rerunFrom')
    return actionWire('rerunFrom', { node: action.node ?? '' });
  if (action.action === 'resumeFromBreakpoint')
    return actionWire('resumeFromBreakpoint', {
      executionId: requestExecutionId,
      nodeId: action.node ?? '',
      mode: action.mode ?? 'node',
    });
  if (action.action === 'wakeWait')
    return actionWire('wakeWait', {
      node: action.node ?? '',
      payloadJson: jsonBytes(action.payloadJson ?? null),
    });
  if (action.action === 'completeHumanTask')
    return actionWire('completeHumanTask', {
      taskId: action.taskId ?? '',
      inputJson: jsonBytes(action.inputJson ?? null),
      principal: action.principal,
      formFingerprint: action.formFingerprint ?? '',
    });
  if (action.action === 'rejectHumanTask')
    return actionWire('rejectHumanTask', {
      taskId: action.taskId ?? '',
      inputJson: jsonBytes(action.inputJson ?? null),
      reason: action.reason ?? '',
      principal: action.principal,
    });
  if (action.action === 'cancelHumanTask')
    return actionWire('cancelHumanTask', {
      taskId: action.taskId ?? '',
      reason: action.reason ?? '',
    });
  if (action.action === 'restartFromPrefix')
    return actionWire('restartFromPrefix', {
      upToSequence: normalizeInt64(action.upToSequence),
      targetDefinitionJson: jsonBytes(action.targetDefinition ?? null),
      targetVersion: action.targetVersion ?? '',
    });
  if (action.action === 'restartAsNew') {
    const value: Record<string, unknown> = {
      derive:
        action.derive === undefined
          ? undefined
          : {
              stateKeys: [...(action.derive.stateKeys ?? [])],
              invocationOutputs: [...(action.derive.invocationOutputs ?? [])],
              promiseViews: [...(action.derive.promiseViews ?? [])],
            },
      targetVersion: action.targetVersion ?? '',
    };
    if (action.targetDefinition !== undefined)
      value.targetDefinitionJson = jsonBytes(action.targetDefinition);
    return actionWire('restartAsNew', value);
  }
  if (action.action === 'resetToPoint')
    return actionWire('resetToPoint', {
      upToSequence: normalizeInt64(action.upToSequence),
      previewDigest: action.previewDigest ?? '',
      previewExpiresAt: action.previewExpiresAt ?? '',
    });
  if (action.action === 'reschedule')
    return actionWire('reschedule', {
      itemId: action.itemId ?? '',
      expectedRevision: normalizeInt64(action.expectedRevision),
      runAt: action.runAt ?? '',
      reason: action.reason ?? '',
      actor: action.actor ?? '',
      idempotencyKey: action.idempotencyKey ?? '',
    });
  return actionWire('dequeue', {
    itemId: action.itemId ?? '',
    expectedRevision: normalizeInt64(action.expectedRevision),
    reason: action.reason ?? '',
    actor: action.actor ?? '',
    idempotencyKey: action.idempotencyKey ?? '',
  });
}

function jsonBytes(value: JsonValue | AuthoringDocument): JsonValue {
  return new TextEncoder().encode(
    JSON.stringify(value),
  ) as unknown as JsonValue;
}

function actionWire(caseName: string, value: unknown): JsonObject {
  return {
    action: { action: { case: caseName, value } },
  } as unknown as JsonObject;
}
