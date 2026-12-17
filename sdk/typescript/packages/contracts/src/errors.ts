import type { JsonValue } from './common.js';

export type PortErrorKind =
  | 'retryable'
  | 'terminal'
  | 'cancelled'
  | 'timeout'
  | 'conflict'
  | 'unavailable';

export type PortErrorInit = {
  readonly code: string;
  readonly message: string;
  readonly kind?: PortErrorKind | undefined;
  readonly retryable?: boolean | undefined;
  readonly terminal?: boolean | undefined;
  readonly details?: JsonValue | undefined;
  readonly correlationId?: string | undefined;
  readonly cause?: unknown;
};

export class FlektorPortError extends Error {
  readonly code: string;
  readonly kind: PortErrorKind;
  readonly retryable: boolean;
  readonly terminal: boolean;
  readonly details: JsonValue | undefined;
  readonly correlationId: string | undefined;

  constructor(init: PortErrorInit) {
    super(init.message, { cause: init.cause });
    this.name = 'FlektorPortError';
    this.code = init.code;
    this.kind = init.kind ?? defaultKind(init);
    this.retryable = init.retryable ?? this.kind === 'retryable';
    this.terminal = init.terminal ?? this.kind === 'terminal';
    this.details = init.details;
    this.correlationId = init.correlationId;
  }
}

export function normalizePortError(
  error: unknown,
  correlationId?: string,
): FlektorPortError {
  if (error instanceof FlektorPortError) {
    if (error.correlationId || !correlationId) return error;
    return new FlektorPortError({
      code: error.code,
      message: error.message,
      kind: error.kind,
      retryable: error.retryable,
      terminal: error.terminal,
      details: error.details,
      correlationId,
      cause: error,
    });
  }
  if (isAbortError(error))
    return new FlektorPortError({
      code: 'PORT_CANCELLED',
      message: 'Port operation was cancelled',
      kind: 'cancelled',
      correlationId,
      cause: error,
    });
  return new FlektorPortError({
    code: 'PORT_FAILED',
    message: error instanceof Error ? error.message : String(error),
    kind: 'terminal',
    terminal: true,
    correlationId,
    cause: error,
  });
}

function defaultKind(init: PortErrorInit): PortErrorKind {
  if (init.terminal) return 'terminal';
  if (init.retryable) return 'retryable';
  return 'terminal';
}

function isAbortError(error: unknown): boolean {
  return error instanceof Error && error.name === 'AbortError';
}
