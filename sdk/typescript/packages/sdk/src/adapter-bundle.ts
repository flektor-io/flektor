import type {
  ExecutionStore,
  JobConsumer,
  JobQueue,
  LogSink,
  MetricsSink,
  RuntimeEventSink,
  StateStorePort,
} from '@flektor-io/contracts';
import type { PortWireRequest } from '@flektor-io/contracts';

/** Low-level request-based adapter for custom ports and operation dispatch. */
export interface PortAdapter {
  invoke(request: PortWireRequest): unknown | Promise<unknown>;
}

/** Low-level streaming adapter for custom ports and bridge-managed streams. */
export interface PortStreamAdapter {
  openStream(
    request: PortWireRequest,
  ): AsyncIterable<unknown> | Promise<AsyncIterable<unknown>>;
}

export type RemoteAdapter = {
  readonly endpoint: string;
  readonly token?: string;
  readonly timeoutMs?: number;
  readonly failurePolicy?: 'failHost' | 'rejectAdmission' | 'useDefault';
};

export type AdapterSource<T> = T | { readonly remote: RemoteAdapter };

export type PersistenceAdapters = {
  readonly executionStore?: AdapterSource<ExecutionStore>;
  readonly stateStore?: AdapterSource<StateStorePort>;
};

export type QueueAdapters = {
  readonly jobQueue?: AdapterSource<JobQueue>;
  readonly jobConsumer?: AdapterSource<JobConsumer>;
};

export type ObservabilityAdapters = {
  readonly logSink?: AdapterSource<LogSink>;
  readonly metricsSink?: AdapterSource<MetricsSink>;
  readonly runtimeEventSink?: AdapterSource<RuntimeEventSink>;
};

export type AdapterBundle = {
  readonly persistence?: PersistenceAdapters;
  readonly queue?: QueueAdapters;
  readonly observability?: ObservabilityAdapters;
  /** Versioned durable guarantees advertised by this bundle's adapters. */
  readonly capabilities?: readonly string[];
  /** Additional named ports using the request based or streaming low-level contract. */
  readonly ports?: Readonly<
    Record<string, AdapterSource<PortAdapter | PortStreamAdapter> | undefined>
  >;
};

/** @deprecated Use AdapterBundle. */
export type FlektorAdapters = AdapterBundle;

export function flattenAdapterBundle(
  bundle: AdapterBundle | undefined,
): Record<string, AdapterSource<unknown>> {
  const adapters: Record<string, AdapterSource<unknown>> = {};
  const families: readonly Readonly<
    Record<string, AdapterSource<unknown> | undefined>
  >[] = [
    bundle?.persistence ?? {},
    bundle?.queue ?? {},
    bundle?.observability ?? {},
    bundle?.ports ?? {},
  ];
  for (const family of families) {
    for (const [name, adapter] of Object.entries(family)) {
      if (adapter === undefined) continue;
      if (Object.hasOwn(adapters, name)) {
        throw new TypeError(
          `adapter port ${name} is configured more than once`,
        );
      }
      adapters[name] = adapter;
    }
  }
  return adapters;
}

export function adapterCapabilities(
  bundle: AdapterBundle | undefined,
): readonly string[] {
  const capabilities = bundle?.capabilities ?? [];
  const unique = new Set<string>();
  for (const capability of capabilities) {
    if (capability.trim() === '')
      throw new TypeError('adapter capability names must not be empty');
    if (unique.has(capability))
      throw new TypeError(
        `adapter capability ${capability} is declared more than once`,
      );
    unique.add(capability);
  }
  return [...unique];
}
