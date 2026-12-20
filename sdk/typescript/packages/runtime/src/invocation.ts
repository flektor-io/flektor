import {
  FlektorPortError,
  normalizePortError,
  type PortCallContext,
} from '@flektor-io/contracts';

export async function invokeWithDeadline<T>(
  operation: () => T | PromiseLike<T>,
  context: PortCallContext,
): Promise<T> {
  if (context.signal.aborted)
    throw new FlektorPortError({
      code: 'PORT_CANCELLED',
      message: 'Port operation was cancelled',
      kind: 'cancelled',
      correlationId: context.correlationId,
    });

  const deadline = context.deadlineAt;
  const remaining = deadline === undefined ? undefined : deadline - Date.now();
  if (remaining !== undefined && remaining <= 0)
    throw new FlektorPortError({
      code: 'PORT_TIMEOUT',
      message: 'Port operation exceeded its deadline',
      kind: 'timeout',
      retryable: true,
      correlationId: context.correlationId,
    });
  const value = Promise.resolve().then(operation);

  return new Promise<T>((resolve, reject) => {
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const cleanup = () => {
      if (timer) clearTimeout(timer);
      context.signal.removeEventListener('abort', cancel);
    };
    const timeoutError = () =>
      new FlektorPortError({
        code: 'PORT_TIMEOUT',
        message: 'Port operation exceeded its deadline',
        kind: 'timeout',
        retryable: true,
        correlationId: context.correlationId,
      });
    const cancel = () => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(
        new FlektorPortError({
          code: 'PORT_CANCELLED',
          message: 'Port operation was cancelled',
          kind: 'cancelled',
          correlationId: context.correlationId,
        }),
      );
    };
    timer =
      remaining === undefined
        ? undefined
        : setTimeout(() => {
            if (settled) return;
            settled = true;
            cleanup();
            reject(timeoutError());
          }, remaining);
    context.signal.addEventListener('abort', cancel, { once: true });
    value.then(
      (result) => {
        if (settled) return;
        settled = true;
        cleanup();
        resolve(result);
      },
      (error) => {
        if (settled) return;
        settled = true;
        cleanup();
        reject(normalizePortError(error, context.correlationId));
      },
    );
  });
}
