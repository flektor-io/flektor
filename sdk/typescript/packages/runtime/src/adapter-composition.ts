import type {
  Clock,
  ExecutionStore,
  JobConsumer,
  JobDelivery,
  JobQueue,
  StateStorePort,
} from '@flektor-io/contracts';
import { InMemoryExecutionStore } from './local.js';
import { InMemoryDurableStateStore } from './memory-state.js';
import { InMemoryJobQueue } from './queue.js';
import { LocalEventPort } from './event-port.js';
import { LocalPortBridge } from './bridge.js';
import { PortDispatcher } from './dispatcher.js';
import { RustPortAdapters } from './rust-port-adapters.js';

export type LocalAdapterOptions = {
  readonly executionStore?: ExecutionStore;
  readonly stateStore?: StateStorePort;
  readonly queue?: JobQueue;
  readonly jobConsumer?: JobConsumer;
  readonly overrides?: ReadonlyMap<string, unknown>;
  readonly requestAdapters?: ReadonlySet<string>;
};

export class AdapterComposition {
  private closed = false;

  constructor(
    readonly bridge: LocalPortBridge,
    private readonly executionStore: ExecutionStore,
    private readonly stateStore: StateStorePort,
  ) {}

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.closeAdapter(this.executionStore);
    if ((this.stateStore as unknown) !== this.executionStore)
      this.closeAdapter(this.stateStore);
  }

  private closeAdapter(adapter: unknown): void {
    if (
      typeof adapter === 'object' &&
      adapter !== null &&
      'close' in adapter &&
      typeof adapter.close === 'function'
    )
      adapter.close();
  }
}

export class AdapterComposer {
  static compose(options: LocalAdapterOptions = {}): AdapterComposition {
    const executionStore: ExecutionStore =
      options.executionStore ?? new InMemoryExecutionStore();
    const stateStore = options.stateStore ?? new InMemoryDurableStateStore();
    const queue = options.queue ?? new InMemoryJobQueue();
    const jobConsumer =
      options.jobConsumer ??
      (AdapterComposer.isJobConsumer(queue) ? queue : undefined);
    if (jobConsumer === undefined)
      throw new Error(
        'A custom JobQueue must be paired with a JobConsumer adapter',
      );

    const deliveries = new Map<string, JobDelivery>();
    const overrides = options.overrides;
    const defaultClock: Clock = { now: () => Date.now() };
    const clock = overrides?.has('clock')
      ? (overrides.get('clock') as Clock)
      : defaultClock;
    const providers = new Map<string, unknown>();
    providers.set(
      'executionStore',
      RustPortAdapters.executionStore(executionStore, queue),
    );
    providers.set('stateStore', stateStore);
    providers.set('jobQueue', RustPortAdapters.jobQueue(queue));
    providers.set(
      'jobConsumer',
      RustPortAdapters.jobConsumer(jobConsumer, deliveries),
    );
    providers.set('jobControl', RustPortAdapters.jobControl(deliveries));
    providers.set('clock', clock);
    providers.set(
      'eventPort',
      overrides?.has('eventPort')
        ? overrides.get('eventPort')
        : new LocalEventPort(executionStore, queue, clock),
    );
    providers.set('configProvider', { load: () => ({}) });
    providers.set('runtimeProfilePort', {
      resolve: () => ({
        selector: {},
        tenant: '',
        namespace: '',
        workflowId: '',
      }),
      config: () => ({}),
      openSecrets: () => [],
    });
    providers.set('placementPort', {
      register: () => undefined,
      observe: () => undefined,
      observeCapacity: () => undefined,
      setDraining: () => undefined,
      candidates: () => [],
      descriptor: () => null,
      workers: () => [],
      scanStale: () => [],
      recoverStale: () => null,
      notifyOnCompatible: () => undefined,
    });
    for (const [name, provider] of overrides ?? [])
      providers.set(name, provider);

    return new AdapterComposition(
      new LocalPortBridge(
        new PortDispatcher(providers, options.requestAdapters),
      ),
      executionStore,
      stateStore,
    );
  }

  private static isJobConsumer(value: unknown): value is JobConsumer {
    return (
      typeof value === 'object' &&
      value !== null &&
      'receiveBatch' in value &&
      typeof value.receiveBatch === 'function'
    );
  }
}
