import { randomUUID } from 'node:crypto';
import type { LogSink } from '@flektor-io/contracts';
import type { CodeLogWriter } from '../../client/src/code-activation-executor.js';

const DELIVERY_TIMEOUT_MS = 5_000;

export class CodeLogDelivery {
  private readonly pending = new Set<Promise<void>>();

  constructor(
    private readonly sink: LogSink,
    private readonly timeoutMs = DELIVERY_TIMEOUT_MS,
  ) {}

  readonly write: CodeLogWriter = (record, invocation) => {
    const delivery = this.deliver(record, invocation).finally(() => {
      this.pending.delete(delivery);
    });
    this.pending.add(delivery);
    return delivery;
  };

  async settle(): Promise<void> {
    await Promise.all(this.pending);
  }

  private async deliver(
    ...[record, invocation]: Parameters<CodeLogWriter>
  ): Promise<void> {
    const { identity } = invocation;
    const timeout = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    const expired = new Promise<void>((resolve) => {
      timer = setTimeout(() => {
        timeout.abort();
        resolve();
      }, this.timeoutMs);
    });
    const emit = async () =>
      this.sink.emit(
        {
          requestId: randomUUID(),
          attempt: identity.attempt,
          signal: timeout.signal,
        },
        {
          level: record.level,
          message: record.message,
          fields: record.fields,
          timestamp: Date.now(),
          workflowId: invocation.workflowId,
          attributes: {
            workflowVersion: invocation.workflowVersion,
            executionId: identity.execution.executionId,
            invocationId: identity.invocationId,
            nodeId: identity.nodeId,
            attempt: identity.attempt,
          },
        },
      );
    try {
      await Promise.race([emit(), expired]);
    } catch {
      return;
    } finally {
      clearTimeout(timer);
    }
  }
}
