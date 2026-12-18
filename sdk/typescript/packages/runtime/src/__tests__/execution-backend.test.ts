import { describe, expect, it } from 'bun:test';
import type { WorkloadInvocation, WorkloadResult } from '@flektor-io/contracts';
import {
  DirectExecutionBackend,
  TransportExecutionBackend,
  WorkerActivationExecutionTransport,
} from '../execution-backend.js';

const request: WorkloadInvocation = {
  version: '1',
  callId: 'call-1',
  kind: 'operator',
  operatorKind: 'example.operator',
  operatorVersion: '1.0.0',
  input: { value: 'input' },
  context: {
    invocation: { callId: 'call-1', attempt: 1 },
    signal: new AbortController().signal,
    metadata: {},
    logger: { debug() {}, info() {}, warn() {}, error() {} },
    secrets: { resolve: async () => undefined },
    state: {
      get: async () => undefined,
      set: async () => undefined,
      delete: async () => undefined,
    },
    capabilities: { has: () => false, invoke: async () => null },
  },
};

describe('execution backends', () => {
  it('delegates local invocations and exposes the direct stream fallback', async () => {
    const result: WorkloadResult = { output: { value: 'local' } };
    const calls: WorkloadInvocation[] = [];
    const arrange = new DirectExecutionBackend({
      invoke: async (input) => {
        calls.push(input);
        return result;
      },
    });

    const act = [];
    for await (const event of arrange.openStream(request)) act.push(event);

    expect(calls).toEqual([request]);
    expect(act).toEqual([
      { type: 'started', callId: 'call-1' },
      { type: 'completed', result },
    ]);
  });

  it('preserves transport capabilities, health and close lifecycle', async () => {
    const closed = { value: false };
    const result: WorkloadResult = { output: { value: 'remote' } };
    const transport = new TransportExecutionBackend({
      invoke: async () => result,
      capabilities: async () => ({
        protocolVersion: '1',
        ports: [],
        operators: [],
        features: ['transport'],
      }),
      health: async () => ({
        status: 'healthy',
        ok: true,
        provider: 'test-transport',
      }),
      close: async () => {
        closed.value = true;
      },
    });

    const invoked = await transport.invoke(request);
    const capabilities = await transport.capabilities();
    const health = await transport.health();
    await transport.close();

    expect(invoked).toBe(result);
    expect(capabilities.features).toEqual(['transport']);
    expect(health.provider).toBe('test-transport');
    expect(closed.value).toBe(true);
  });

  it('serializes workload context and validates worker receipts and fences', async () => {
    const arrange = {
      task: undefined as string | undefined,
      endpoint: {
        activate: async (request: {
          task: Uint8Array;
          invocation: WorkloadInvocation;
          signal: AbortSignal;
        }) => {
          arrange.task = new TextDecoder().decode(request.task);
          return {
            receipt: {
              activationId: 'call-1',
              accepted: true,
              leaseToken: 'lease-1',
              fence: 4n,
            },
            completion: {
              activationId: 'call-1',
              leaseToken: 'lease-1',
              fence: 4n,
              result: new TextEncoder().encode(
                JSON.stringify({ value: 'remote' }),
              ),
            },
          };
        },
      },
    };
    const transport = new WorkerActivationExecutionTransport(arrange.endpoint);

    const act = await transport.invoke({
      ...request,
      context: {
        ...request.context,
        invocation: { callId: 'call-1', attempt: 3, idempotencyKey: 'idem-1' },
        workflow: { id: 'workflow-1', version: '1.0.0' },
        execution: { executionId: 'execution-1', runId: 'run-1' },
        deadlineAt: Date.now() + 10_000,
        metadata: { tenant: 'tenant-1' },
      },
    });

    expect(JSON.parse(arrange.task ?? '')).toMatchObject({
      workloadKind: 'operator',
      callId: 'call-1',
      operatorKind: 'example.operator',
      operatorVersion: '1.0.0',
      idempotencyKey: 'idem-1',
      attempt: 3,
      metadata: { tenant: 'tenant-1' },
      operatorContext: {
        workflow: { id: 'workflow-1', version: '1.0.0' },
        execution: { executionId: 'execution-1', runId: 'run-1' },
      },
    });
    expect(act).toEqual({ output: { value: 'remote' } });
  });

  it('returns typed errors for rejected and fenced worker completions', async () => {
    const arrange = {
      accepted: false,
      endpoint: {
        activate: async () =>
          arrange.accepted
            ? {
                receipt: {
                  activationId: 'call-1',
                  accepted: true,
                  leaseToken: 'lease-1',
                  fence: 1n,
                },
                completion: {
                  activationId: 'call-1',
                  leaseToken: 'lease-1',
                  fence: 2n,
                  result: new TextEncoder().encode(JSON.stringify(null)),
                },
              }
            : {
                receipt: {
                  activationId: 'call-1',
                  accepted: false,
                  leaseToken: 'lease-1',
                  fence: 1n,
                  error: { code: 'NO_WORKER', message: 'No eligible worker' },
                },
              },
      },
    };
    const transport = new WorkerActivationExecutionTransport(arrange.endpoint);

    const act = {
      rejected: await transport.invoke(request),
      fenced: undefined as WorkloadResult | undefined,
    };
    arrange.accepted = true;
    act.fenced = await transport.invoke(request);

    expect(act.rejected).toEqual({
      error: { code: 'NO_WORKER', message: 'No eligible worker' },
    });
    expect(act.fenced).toEqual({
      error: {
        code: 'WORKER_FENCE_MISMATCH',
        message: 'Worker completion fence is invalid',
        retryable: false,
        terminal: true,
      },
    });
  });
});
