import { describe, expect, it } from 'bun:test';
import {
  createPortCallContext,
  type ExecutionStore,
  type JsonObject,
} from '@flektor-io/contracts';
import { InMemoryExecutionStore } from '../local.js';
import { RustPortAdapters } from '../rust-port-adapters.js';

describe('RustPortAdapters execution store', () => {
  it('forwards the fencing token after the Rust claim identity fields', async () => {
    const calls: unknown[][] = [];
    const store = Object.assign(new InMemoryExecutionStore(), {
      releaseClaim: async (...args: unknown[]) => {
        calls.push(args);
      },
    }) satisfies ExecutionStore;
    const adapter = RustPortAdapters.executionStore(store, undefined);
    const context = createPortCallContext();
    const execution = { executionId: 'execution', runId: 'run-0' };

    await adapter.releaseClaim(
      context,
      execution,
      'invocation',
      'owner',
      'engine-instance',
      4,
      'fence-7',
    );

    expect(calls).toEqual([
      [context, execution, 'invocation', 'owner', 'fence-7'],
    ]);
  });

  it('uses lifecycle-aware lookup for new starts when the store provides it', async () => {
    const expected: JsonObject = { version: '2.0.0' };
    const store = Object.assign(new InMemoryExecutionStore(), {
      lookupWorkflowForStart: async () => expected,
    }) satisfies ExecutionStore;
    const adapter = RustPortAdapters.executionStore(store, undefined);

    const result = await adapter.lookupWorkflowForStart(
      createPortCallContext(),
      { organizationId: 'acme' },
      'orders',
      'latest',
    );

    expect(result).toEqual(expected);
  });

  it('keeps registry-only stores usable for starts', async () => {
    const expected: JsonObject = { version: '1.0.0' };
    const store = Object.assign(new InMemoryExecutionStore(), {
      lookupWorkflow: async () => expected,
    }) satisfies ExecutionStore;
    const adapter = RustPortAdapters.executionStore(store, undefined);

    const result = await adapter.lookupWorkflowForStart(
      createPortCallContext(),
      { organizationId: 'acme' },
      'orders',
      'latest',
    );

    expect(result).toEqual(expected);
  });

  it('fails closed when lifecycle mutations lack a checked start lookup', async () => {
    const store = Object.assign(new InMemoryExecutionStore(), {
      updateWorkflowTag: async () => ({}),
    }) satisfies ExecutionStore;
    const adapter = RustPortAdapters.executionStore(store, undefined);

    const result = adapter.lookupWorkflowForStart(
      createPortCallContext(),
      { organizationId: 'acme' },
      'orders',
      'latest',
    );

    await expect(result).rejects.toThrow(
      'ExecutionStore does not implement workflow registry persistence',
    );
  });

  it('rejects unsupported workflow lifecycle mutations', async () => {
    const store = new InMemoryExecutionStore();
    const adapter = RustPortAdapters.executionStore(store, undefined);

    const result = adapter.updateWorkflowTag(
      createPortCallContext(),
      { organizationId: 'acme' },
      { tag: 'production' },
    );

    await expect(result).rejects.toThrow(
      'ExecutionStore does not implement workflow lifecycle persistence',
    );
  });
});
