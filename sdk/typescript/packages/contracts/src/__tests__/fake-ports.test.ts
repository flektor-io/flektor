import { describe, expect, it } from 'bun:test';
import type {
  ExecutionRef,
  ExecutionStore,
  ExecutionView,
  InvocationReceipt,
  Job,
  JobConsumer,
  JobControl,
  JobDelivery,
  JobQueue,
  LogRecord,
  LogSink,
  NormalizedTransition,
  PortCallContext,
  StartRequest,
  TransitionCommit,
} from '../index.js';
import {
  assertIdempotent,
  collectAsyncIterable,
  createPortCallContext,
} from '../testing.js';

class CustomExecutionStore implements ExecutionStore {
  private readonly executions = new Map<string, ExecutionView>();
  private readonly commits = new Map<string, TransitionCommit>();

  load(
    _context: PortCallContext,
    execution: ExecutionRef,
  ): ExecutionView | undefined {
    return this.executions.get(execution.executionId);
  }

  start(_context: PortCallContext, request: StartRequest): InvocationReceipt {
    const execution: ExecutionView = {
      execution: request.execution,
      revision: 0,
      status: 'running',
      data: {},
    };
    this.executions.set(request.execution.executionId, execution);
    return { execution: request.execution, revision: 0, duplicate: false };
  }

  commit(
    context: PortCallContext,
    transition: NormalizedTransition<void>,
  ): TransitionCommit {
    const key = context.idempotencyKey ?? transition.transitionId;
    const previous = this.commits.get(key);
    if (previous) return { ...previous, duplicate: true };
    const current = this.executions.get(transition.execution.executionId);
    if (!current || current.revision !== transition.expectedRevision)
      throw new Error('revision conflict');
    const result = {
      execution: transition.execution,
      revision: current.revision + 1,
      duplicate: false,
    };
    this.executions.set(transition.execution.executionId, {
      ...transition.view,
      revision: result.revision,
    });
    this.commits.set(key, result);
    return result;
  }
}

class CustomQueue implements JobQueue, JobConsumer {
  readonly jobs: Job[] = [];
  readonly acknowledgements: string[] = [];

  enqueue(_context: PortCallContext, job: Job): void {
    this.jobs.push(job);
  }

  enqueueAfter(_context: PortCallContext, job: Job, delayMs: number): void {
    this.jobs.push({ ...job, scheduledAt: Date.now() + delayMs });
  }

  receiveBatch(_context: PortCallContext, limit: number): JobDelivery[] {
    return this.jobs.splice(0, limit).map((job) => ({
      deliveryId: `delivery:${job.id}`,
      job,
      control: this.jobControl,
    }));
  }

  readonly jobControl: JobControl = {
    ack: async (context) => {
      this.acknowledgements.push(context.deliveryId);
    },
    retry: async (context) => {
      this.acknowledgements.push(`retry:${context.deliveryId}`);
    },
  };
}

class CustomLogSink implements LogSink {
  readonly records: LogRecord[] = [];

  emit(context: PortCallContext, record: LogRecord): void {
    this.records.push({
      ...record,
      fields: { ...record.fields, correlationId: context.correlationId ?? '' },
    });
  }
}

describe('contract fakes', () => {
  it('supports an idempotent custom execution store', () => {
    const store = new CustomExecutionStore();
    const context = createPortCallContext({ idempotencyKey: 'commit-1' });
    const execution = { executionId: 'execution-1' };
    store.start(context, { execution, input: {} });
    const transition = {
      transitionId: 'transition-1',
      execution,
      expectedRevision: 0,
      view: { execution, revision: 0, status: 'completed', data: {} },
      value: undefined,
    } satisfies NormalizedTransition<void>;

    const first = store.commit(context, transition);
    const second = store.commit(context, transition);

    expect(first.revision).toBe(1);
    expect(second).toEqual({ ...first, duplicate: true });
  });

  it('supports enqueue, delayed delivery and ack through a custom queue', async () => {
    const queue = new CustomQueue();
    const context = createPortCallContext();
    const job = {
      id: 'job-1',
      queue: 'orders',
      payload: { value: 1 },
    } satisfies Job;

    queue.enqueue(context, job);
    queue.enqueueAfter(context, { ...job, id: 'job-2' }, 1000);
    const deliveries = queue.receiveBatch(context, 2);
    await deliveries[0]?.control.ack({
      ...context,
      deliveryId: deliveries[0].deliveryId,
    });

    expect(deliveries).toHaveLength(2);
    expect(queue.acknowledgements).toEqual(['delivery:job-1']);
  });

  it('preserves correlation data in a custom log sink', () => {
    const sink = new CustomLogSink();
    sink.emit(createPortCallContext({ correlationId: 'correlation-1' }), {
      level: 'info',
      message: 'ready',
    });

    expect(sink.records[0]?.fields?.correlationId).toBe('correlation-1');
  });

  it('provides technology-neutral conformance helpers', async () => {
    let calls = 0;
    const stableResult = { revision: 1 };
    const result = await assertIdempotent(async () => {
      calls += 1;
      return stableResult;
    }, 'key-1');
    const values = await collectAsyncIterable(
      (async function* () {
        yield result.revision;
        yield calls;
      })(),
    );

    expect(values).toEqual([1, 2]);
  });
});
