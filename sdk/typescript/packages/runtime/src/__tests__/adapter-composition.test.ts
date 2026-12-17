import { describe, expect, it } from 'bun:test';
import {
  createPortCallContext,
  type ExecutionStore,
  type Job,
  type JobConsumer,
  type JobDelivery,
  type JobQueue,
  type PortCallContext,
  type StateStorePort,
} from '@flektor-io/contracts';
import type { PortRequest } from '../bridge.js';
import { AdapterComposer } from '../adapter-composition.js';
import { InMemoryExecutionStore } from '../local.js';
import { InMemoryDurableStateStore } from '../memory-state.js';

class TrackingQueueAdapter implements JobQueue, JobConsumer {
  private readonly jobs = new Map<string, Job>();
  private readonly delivered = new Set<string>();
  private deliveryCounter = 0;
  readonly acknowledgements: string[] = [];

  async enqueue(_context: PortCallContext, job: Job): Promise<void> {
    this.jobs.set(job.id, job);
  }

  async enqueueAfter(
    context: PortCallContext,
    job: Job,
    delayMs: number,
  ): Promise<void> {
    await this.enqueue(context, {
      ...job,
      scheduledAt: Date.now() + delayMs,
    });
  }

  async receiveBatch(
    _context: PortCallContext,
    limit: number,
  ): Promise<readonly JobDelivery[]> {
    return [...this.jobs.values()]
      .filter((job) => !this.delivered.has(job.id))
      .slice(0, limit)
      .map((job) => {
        const deliveryId = `delivery-${++this.deliveryCounter}`;
        this.delivered.add(job.id);
        return {
          deliveryId,
          job,
          control: {
            ack: async () => {
              this.acknowledgements.push(deliveryId);
              this.jobs.delete(job.id);
              this.delivered.delete(job.id);
            },
            retry: async () => {
              this.delivered.delete(job.id);
            },
          },
        };
      });
  }
}

class CloseTrackingExecutionStore extends InMemoryExecutionStore {
  closeCalls = 0;

  close(): void {
    this.closeCalls += 1;
  }
}

class CloseTrackingStateStore extends InMemoryDurableStateStore {
  closeCalls = 0;

  close(): void {
    this.closeCalls += 1;
  }
}

describe('AdapterComposer', () => {
  it('keeps Rust defaults when only log and metrics adapters are configured', async () => {
    // Arrange
    const composition = AdapterComposer.compose({
      overrides: new Map([
        ['logSink', { emit: async () => undefined }],
        ['metricsSink', { record: async () => undefined }],
      ]),
    });
    const loadRequest: PortRequest = {
      version: '1',
      callId: 'default-load',
      port: 'executionStore',
      operation: 'load',
      args: [{ executionId: 'missing', runId: '1' }],
      context: createPortCallContext(),
    };

    // Act
    const ports = composition.bridge.ports;
    const loadReply = await composition.bridge.invoke(loadRequest);

    // Assert
    expect(ports).toEqual([
      'clock',
      'configProvider',
      'eventPort',
      'executionStore',
      'jobConsumer',
      'jobControl',
      'jobQueue',
      'logSink',
      'metricsSink',
      'placementPort',
      'runtimeProfilePort',
      'stateStore',
    ]);
    expect(loadReply).toEqual({ ok: true, payload: null });
    composition.close();
  });

  it('preserves queue conversions and isolates deliveries per composition', async () => {
    // Arrange
    const queue = new TrackingQueueAdapter();
    const options = { queue, jobConsumer: queue };
    const first = AdapterComposer.compose(options);
    const second = AdapterComposer.compose(options);
    const context = createPortCallContext();
    const enqueueRequest = (jobId: string): PortRequest => ({
      version: '1',
      callId: `enqueue-${jobId}`,
      port: 'jobQueue',
      operation: 'enqueue',
      args: [{ id: jobId, queue: 'mail', payload: { id: jobId } }],
      context,
    });
    const receiveRequest: PortRequest = {
      version: '1',
      callId: 'receive',
      port: 'jobConsumer',
      operation: 'receiveBatch',
      args: [1],
      context,
    };
    const acknowledgeRequest = (deliveryId: string): PortRequest => ({
      version: '1',
      callId: `ack-${deliveryId}`,
      port: 'jobControl',
      operation: 'ack',
      args: [{ deliveryId }],
      context,
    });

    // Act
    await first.bridge.invoke(enqueueRequest('job-a'));
    await second.bridge.invoke(enqueueRequest('job-b'));
    const firstBatch = await first.bridge.invoke(receiveRequest);
    const secondBatch = await second.bridge.invoke(receiveRequest);
    await first.bridge.invoke(acknowledgeRequest('delivery-1'));
    await second.bridge.invoke(acknowledgeRequest('delivery-1'));
    await second.bridge.invoke(acknowledgeRequest('delivery-2'));

    // Assert
    expect(firstBatch).toEqual({
      ok: true,
      payload: [
        { deliveryId: 'delivery-1', job: { payload: { id: 'job-a' } } },
      ],
    });
    expect(secondBatch).toEqual({
      ok: true,
      payload: [
        { deliveryId: 'delivery-2', job: { payload: { id: 'job-b' } } },
      ],
    });
    expect(queue.acknowledgements).toEqual(['delivery-1', 'delivery-2']);
    first.close();
    second.close();
  });

  it('closes custom stores at most once', () => {
    // Arrange
    const executionStore = new CloseTrackingExecutionStore();
    const stateStore = new CloseTrackingStateStore();
    const options: {
      executionStore: ExecutionStore;
      stateStore: StateStorePort;
    } = { executionStore, stateStore };
    const composition = AdapterComposer.compose(options);

    // Act
    composition.close();
    composition.close();

    // Assert
    expect(executionStore.closeCalls).toBe(1);
    expect(stateStore.closeCalls).toBe(1);
  });

  it('closes a store shared by execution and state ports once', () => {
    // Arrange
    const shared = {
      closeCalls: 0,
      close() {
        this.closeCalls += 1;
      },
    };
    const sharedStore = shared as unknown as ExecutionStore & StateStorePort;
    const composition = AdapterComposer.compose({
      executionStore: sharedStore,
      stateStore: sharedStore,
    });

    // Act
    composition.close();

    // Assert
    expect(shared.closeCalls).toBe(1);
  });
});
