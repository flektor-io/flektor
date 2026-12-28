export type HostOperatorFailure = {
  readonly code: string;
  readonly message: string;
  readonly retryable: boolean;
};

export type HostOperatorErrorOptions = ErrorOptions & {
  /** Whether the declared `retries` of the node can run the operation again. */
  readonly retryable?: boolean;
};

const ERROR_CODE = /^APP\.[A-Z0-9_-]+(?:\.[A-Z0-9_-]+)*$/;
const MAX_ERROR_MESSAGE_LENGTH = 4_096;

export class HostOperatorError extends Error {
  readonly retryable: boolean;

  constructor(
    readonly code: string,
    message: string,
    options: HostOperatorErrorOptions = {},
  ) {
    if (!ERROR_CODE.test(code) || code.length > 128)
      throw new TypeError(
        `HostOperatorError code must look like APP.PAYMENTS.DECLINED, received ${code}`,
      );
    super(message, options);
    this.name = 'HostOperatorError';
    this.retryable = options.retryable ?? false;
    Object.defineProperty(this, Symbol.for('flektor.hostOperatorError'), {
      value: true,
    });
  }
}

export function isHostOperatorError(
  error: unknown,
): error is HostOperatorError {
  if (error instanceof HostOperatorError) return true;
  if (typeof error !== 'object' || error === null) return false;
  const branded = error as {
    readonly [key: symbol]: unknown;
    readonly code?: unknown;
    readonly retryable?: unknown;
  };
  return (
    branded[Symbol.for('flektor.hostOperatorError')] === true &&
    typeof branded.code === 'string' &&
    (branded.retryable === undefined || typeof branded.retryable === 'boolean')
  );
}

export function hostOperatorFailure(
  code: string,
  message: string,
  retryable: boolean,
): HostOperatorFailure {
  return {
    code,
    message: message.slice(0, MAX_ERROR_MESSAGE_LENGTH),
    retryable,
  };
}

/**
 * Describes a value thrown by a handler. An ordinary error can be retried, because nothing says
 * that the operation cannot succeed later; the node still decides through its `retries`.
 */
export function thrownHostOperatorFailure(error: unknown): HostOperatorFailure {
  if (isHostOperatorError(error))
    return hostOperatorFailure(
      error.code,
      error.message,
      error.retryable ?? false,
    );
  return hostOperatorFailure(
    'APP.HOST_OPERATOR.THROWN',
    error instanceof Error ? error.message || error.name : String(error),
    true,
  );
}
