import { describe, expect, it } from 'bun:test';
import type {
  AdapterBundle,
  ExecutionRef,
  ExecutionStore,
  InvocationReceipt,
  Job,
  JobConsumer,
  JobDelivery,
  JobQueue,
  LogRecord,
  LogSink,
  MetricsSink,
  MetricRecord,
  NormalizedTransition,
  PortAdapter,
  PortCallContext,
  PortStreamAdapter,
  RuntimeEvent,
  RuntimeEventSink,
  StateStorePort,
  TransitionCommit,
} from '../runtime.js';
// @ts-expect-error low-level adapter contracts belong to the explicit runtime subpath.
import type { AdapterBundle as RootAdapterBundle } from '../index.js';

class ExampleExecutionStore implements ExecutionStore {
  load(_context: PortCallContext, _execution: ExecutionRef): undefined {
    return undefined;
  }

  start(_context: PortCallContext): InvocationReceipt {
    return {
      execution: { executionId: 'example' },
      revision: 0,
      duplicate: false,
    };
  }

  commit(
    _context: PortCallContext,
    transition: NormalizedTransition<void>,
  ): TransitionCommit {
    return {
      execution: transition.execution,
      revision: transition.expectedRevision + 1,
      duplicate: false,
    };
  }
}

class ExampleStateStore implements StateStorePort {
  loadState(
    _context: PortCallContext,
    scope: { kind: 'execution' | 'workflow' | 'tenant'; id: string },
  ) {
    return { scope, entries: [], revision: 0 };
  }
  fetch() {
    return undefined;
  }
  get() {
    return undefined;
  }
  diff() {
    return { changed: false, revision: 0 };
  }
  getMany() {
    return [];
  }
  listKeys() {
    return { keys: [] };
  }
  apply() {
    return { revision: 1, duplicate: false };
  }
}

class ExampleJobQueue implements JobQueue {
  enqueue(_context: PortCallContext, _job: Job): void {}
  enqueueAfter(_context: PortCallContext, _job: Job, _delayMs: number): void {}
}

class ExampleJobConsumer implements JobConsumer {
  receiveBatch(
    _context: PortCallContext,
    _limit: number,
  ): readonly JobDelivery[] {
    return [];
  }
}

class ExampleLogSink implements LogSink {
  emit(_context: PortCallContext, _record: LogRecord): void {}
}

class ExampleMetricsSink implements MetricsSink {
  emit(_context: PortCallContext, _record: MetricRecord): void {}
}

class ExampleRuntimeEventSink implements RuntimeEventSink {
  emit(_context: PortCallContext, _event: RuntimeEvent): void {}
}

const publicAdapterBundle = {
  persistence: {
    executionStore: new ExampleExecutionStore(),
    stateStore: new ExampleStateStore(),
  },
  queue: {
    jobQueue: new ExampleJobQueue(),
    jobConsumer: new ExampleJobConsumer(),
  },
  observability: {
    logSink: new ExampleLogSink(),
    metricsSink: new ExampleMetricsSink(),
    runtimeEventSink: new ExampleRuntimeEventSink(),
  },
  ports: {
    custom: { invoke: (request) => request.operation } satisfies PortAdapter,
    stream: {
      openStream: async function* () {
        yield 'item';
      },
    } satisfies PortStreamAdapter,
  },
} satisfies AdapterBundle;

describe('public adapter contracts', () => {
  it('allows standard and low-level adapters to use only SDK entrypoint types', () => {
    expect(Object.keys(publicAdapterBundle.persistence)).toEqual([
      'executionStore',
      'stateStore',
    ]);
    expect(publicAdapterBundle.ports.custom.invoke).toBeTypeOf('function');
    expect(publicAdapterBundle.ports.stream.openStream).toBeTypeOf('function');
  });
});
