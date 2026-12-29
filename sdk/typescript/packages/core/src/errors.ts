import { isJsonValue, type JsonValue } from '@flektor-io/types';
import errorRegistry from '../.generated/contracts/errors.json' with {
  type: 'json',
};
import { redactErrorText, safeErrorDetails } from './error-redaction.js';

export type FlektorErrorCategory =
  | 'validation'
  | 'conflict'
  | 'unavailable'
  | 'timeout'
  | 'retry'
  | 'cancelled'
  | 'internal'
  | 'unknown';

export type FlektorErrorScope = 'engine' | 'sdk' | (string & {});

export type FlektorErrorOrigin = {
  readonly namespace: string;
  readonly code: string;
};

export type FlektorErrorCode =
  | 'INVALID_WORKFLOW'
  | 'EXECUTION_NOT_FOUND'
  | 'EXECUTION_CONFLICT'
  | 'DEADLINE_EXPIRED'
  | 'CANCELLED'
  | 'INTERNAL'
  | 'EMBEDDED_STARTUP_FAILED'
  | 'EMBEDDED_SHUTDOWN_TIMEOUT'
  | 'RUNTIME_CLOSED'
  | 'RUNTIME_NOT_READY'
  | 'INVALID_OPERATOR'
  | 'OPERATOR_REGISTRATION_UNAVAILABLE'
  | 'OPERATOR_UNAVAILABLE'
  | 'CAPABILITY_UNAVAILABLE'
  | 'ENGINE_INVALID_RESPONSE'
  | 'EVENT_STREAM_FAILED'
  | 'EXECUTION_START_FAILED'
  | 'EXECUTION_CONTROL_FAILED'
  | 'WORKFLOW_REGISTRATION_FAILED'
  | 'CONTRACT_INCOMPATIBLE'
  | 'FEATURE_DECISION_INVALID'
  | 'FEATURE_DECISION_INCOMPATIBLE'
  | 'FEATURE_DECISION_CONFLICT'
  | 'ADMIN_COMMAND_CONFLICT'
  | 'ADMIN_REVISION_CONFLICT'
  | 'ADMIN_RATE_LIMITED'
  | 'ADMIN_AUDIT_UNAVAILABLE'
  | 'ADMIN_UNAVAILABLE'
  | 'WORKFLOW_VERSION_DISABLED'
  | (string & {});

export type FlektorErrorEnvelope = {
  scope: FlektorErrorScope;
  code: string;
  category: FlektorErrorCategory;
  retryable: boolean;
  terminal: boolean;
  pausable: boolean;
  message: string;
  contractVersion: string;
  phase?: string;
  node?: string;
  details?: Readonly<Record<string, JsonValue>>;
  correlationId?: string;
  origin?: FlektorErrorOrigin;
};

export class FlektorError extends Error {
  readonly scope: FlektorErrorScope;
  readonly code: FlektorErrorCode;
  readonly category: FlektorErrorCategory;
  readonly retryable: boolean;
  readonly terminal: boolean;
  readonly pausable: boolean;
  readonly details?: Readonly<Record<string, JsonValue>>;
  readonly contractVersion: string;
  readonly phase: string | undefined;
  readonly node: string | undefined;
  readonly correlationId: string | undefined;
  readonly origin: FlektorErrorOrigin | undefined;
  readonly transportStatus: number | undefined;
  readonly deliveryState?: 'not_sent' | 'outcome_unknown';
  readonly cause?: unknown;
  private readonly catalogDescription: string | undefined;
  private readonly catalogRecommendedAction: string | undefined;

  constructor(
    code: FlektorErrorCode,
    message: string,
    details?: unknown,
    options: {
      cause?: unknown;
      scope?: FlektorErrorScope;
      contractVersion?: string;
      phase?: string;
      node?: string;
      correlationId?: string;
      origin?: FlektorErrorOrigin;
      transportStatus?: number;
      deliveryState?: 'not_sent' | 'outcome_unknown';
    } = {},
  ) {
    super(redactErrorText(message));
    this.name = 'FlektorError';
    this.scope = options.scope ?? 'sdk';
    this.code = code;
    this.contractVersion = options.contractVersion ?? errorRegistry.version;
    this.phase = options.phase;
    this.node = options.node;
    this.correlationId = options.correlationId;
    this.origin = isSafeOrigin(options.origin) ? options.origin : undefined;
    this.transportStatus = options.transportStatus;
    const registered =
      this.contractVersion === errorRegistry.version
        ? errorRegistry.errors.find(
            (entry) => entry.scope === this.scope && entry.code === code,
          )
        : undefined;
    this.category =
      (registered?.category as FlektorErrorCategory | undefined) ?? 'unknown';
    this.catalogDescription = registered?.description;
    this.catalogRecommendedAction = registered?.recommendedAction;
    this.retryable = registered?.retryable ?? false;
    this.terminal = registered?.terminal ?? false;
    this.pausable = registered?.pausable ?? false;
    if (
      typeof details === 'object' &&
      details !== null &&
      !Array.isArray(details) &&
      isJsonValue(details)
    ) {
      const normalizedDetails = safeErrorDetails(details);
      if (normalizedDetails !== undefined) this.details = normalizedDetails;
    }
    const detailDeliveryState =
      typeof details === 'object' && details !== null && !Array.isArray(details)
        ? (details as Record<string, unknown>).deliveryState
        : undefined;
    const deliveryState = options.deliveryState ?? detailDeliveryState;
    if (deliveryState === 'not_sent' || deliveryState === 'outcome_unknown') {
      this.deliveryState = deliveryState;
    }
    if (options.cause !== undefined) this.cause = options.cause;
  }

  /** Explanatory text from the versioned error catalog. */
  get description(): string | undefined {
    return this.catalogDescription;
  }

  /** Recommended next step from the versioned error catalog. */
  get recommendedAction(): string | undefined {
    return this.catalogRecommendedAction;
  }

  static fromEnvelope(
    value: unknown,
    options: { transportStatus?: number; cause?: unknown } = {},
  ): FlektorError {
    if (typeof value !== 'object' || value === null || Array.isArray(value))
      throw new FlektorError(
        'ENGINE_INVALID_RESPONSE',
        'remote error envelope is malformed',
        undefined,
        options,
      );
    const envelope = value as Record<string, unknown>;
    if (
      (envelope.scope !== 'engine' && envelope.scope !== 'sdk') ||
      typeof envelope.code !== 'string' ||
      envelope.code.length === 0 ||
      typeof envelope.message !== 'string' ||
      typeof envelope.contractVersion !== 'string' ||
      envelope.contractVersion.length === 0
    )
      throw new FlektorError(
        'ENGINE_INVALID_RESPONSE',
        'remote error envelope is incomplete',
        undefined,
        options,
      );

    const error = new FlektorError(
      envelope.code,
      envelope.message,
      envelope.details,
      {
        ...options,
        scope: envelope.scope,
        contractVersion: envelope.contractVersion,
        ...(typeof envelope.phase === 'string'
          ? { phase: envelope.phase }
          : {}),
        ...(typeof envelope.node === 'string' ? { node: envelope.node } : {}),
        ...(typeof envelope.correlationId === 'string'
          ? { correlationId: envelope.correlationId }
          : {}),
        ...(isSafeOrigin(envelope.origin as FlektorErrorOrigin | undefined)
          ? { origin: envelope.origin as FlektorErrorOrigin }
          : {}),
      },
    );
    return error;
  }

  toJSON(): FlektorErrorEnvelope {
    return {
      scope: this.scope,
      code: this.code,
      category: this.category,
      retryable: this.retryable,
      terminal: this.terminal,
      pausable: this.pausable,
      message: redactErrorText(this.message),
      contractVersion: this.contractVersion,
      ...(this.phase === undefined ? {} : { phase: this.phase }),
      ...(this.node === undefined ? {} : { node: this.node }),
      ...(this.details === undefined ? {} : { details: this.details }),
      ...(this.correlationId === undefined
        ? {}
        : { correlationId: this.correlationId }),
      ...(this.origin === undefined ? {} : { origin: this.origin }),
    };
  }
}

function isSafeOrigin(
  origin: FlektorErrorOrigin | undefined,
): origin is FlektorErrorOrigin {
  const component = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;
  return (
    origin !== undefined &&
    component.test(origin.namespace) &&
    component.test(origin.code)
  );
}
