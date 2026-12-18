import { FlektorError } from '@flektor-io/core';

export type ResultWait = Readonly<{
  abort: AbortController;
  promise: Promise<unknown>;
}>;

export class ResultWaitRegistry {
  private readonly waits = new Set<ResultWait>();
  private closed = false;

  get size(): number {
    return this.waits.size;
  }

  register(wait: ResultWait): () => void {
    if (this.closed)
      throw new FlektorError(
        'RUNTIME_CLOSED',
        'Flektor runtime is closed',
        undefined,
      );

    this.waits.add(wait);
    let registered = true;
    const unregister = (): void => {
      if (!registered) return;
      registered = false;
      this.waits.delete(wait);
      wait.abort.signal.removeEventListener('abort', unregister);
    };
    wait.abort.signal.addEventListener('abort', unregister, { once: true });
    wait.promise.then(unregister, unregister);
    if (wait.abort.signal.aborted) unregister();
    return unregister;
  }

  abortAll(reason: unknown): Promise<unknown>[] {
    this.closed = true;
    const waits = [...this.waits];
    for (const wait of waits) wait.abort.abort(reason);
    return waits.map((wait) => wait.promise);
  }

  async settle(
    timeoutMs: number,
    pending: readonly Promise<unknown>[],
  ): Promise<void> {
    if (pending.length === 0) return;

    let timeout: ReturnType<typeof setTimeout> | undefined;
    await Promise.race([
      Promise.allSettled(pending).then(() => undefined),
      new Promise<void>((resolve) => {
        timeout = setTimeout(resolve, timeoutMs);
      }),
    ]);
    if (timeout !== undefined) clearTimeout(timeout);
  }
}
