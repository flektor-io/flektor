import { describe, expect, it } from 'bun:test';
import { readFileSync } from 'node:fs';
import { WorkflowRef } from '@flektor-io/core';
import {
  CodeCombinatorError,
  CodeContext,
  type CodeExecutionRef,
  CodeFuture,
  defineCodeWorkflow,
} from '../index.js';

describe('durable code contracts', () => {
  it('uses a version or tag through the shared workflow reference', () => {
    // Arrange
    const version = WorkflowRef.version('normalize', '1.0.0');
    const scopedTag = WorkflowRef.tag(
      'normalize',
      'production',
      'billing',
      'staging',
    );

    // Act
    const versionTarget = version.toInvocationTarget();
    const tagJson = scopedTag.toJSON();
    let invalid = false;
    try {
      new WorkflowRef('normalize', {
        version: '1.0.0',
        versionTag: 'production',
      } as never);
    } catch {
      invalid = true;
    }

    // Assert
    expect(versionTarget).toEqual({
      namespace: 'default',
      environment: 'default',
      workflow: 'normalize',
      version: '1.0.0',
      handler: 'run',
    });
    expect(tagJson).toEqual({
      namespace: 'billing',
      workflowId: 'normalize',
      environment: 'staging',
      versionTag: 'production',
    });
    expect(invalid).toBe(true);
  });

  it('matches the shared WorkflowRef fixture', () => {
    // Arrange
    const fixture = JSON.parse(
      readFileSync(
        new URL(
          '../../../../../../contracts/1.0.0/fixtures/workflow-ref.json',
          import.meta.url,
        ),
        'utf8',
      ),
    ) as {
      version: {
        namespace: string;
        environment: string;
        workflowId: string;
        version: string;
      };
      tag: {
        namespace: string;
        environment: string;
        workflowId: string;
        versionTag: string;
      };
    };
    const version = WorkflowRef.version(
      'normalize',
      '2.0.0',
      'billing',
      'staging',
    );
    const tag = WorkflowRef.tag('normalize', 'stable', 'billing', 'staging');

    // Act
    const versionJson = version.toJSON();
    const tagJson = tag.toJSON();

    // Assert
    expect(versionJson).toEqual(fixture.version);
    expect(tagJson).toEqual(fixture.tag);
  });

  it('creates a Rust-compatible TypeScript manifest', () => {
    const workflow = defineCodeWorkflow({
      id: 'orders',
      version: '2.0.0',
      run: async (_context, input) => input,
    });
    expect(workflow.manifest).toMatchObject({
      protocol: { min: 1, max: 1 },
      sdk: { language: 'typescript' },
      codeVersion: '2.0.0',
    });
    expect(workflow.manifest.handlers[0]?.name).toBe('run');
  });

  it('builds and validates durable future combinators', () => {
    const context = new CodeContext({
      adapter: {
        sleep: (duration) => CodeFuture.completion(duration),
      },
    });
    const first = CodeFuture.completion(1);
    expect(context.all([first]).tree).toEqual({
      kind: 'all',
      children: [{ kind: 'completion', id: 1 }],
    });
    expect(context.quorum(1, [first]).tree.kind).toBe('quorum');
    expect(() => context.any([])).toThrow();
  });

  it('exposes the durable transition time from the runtime adapter', () => {
    const context = new CodeContext({
      adapter: {
        now: () => '2026-01-02T03:04:05.000Z',
      },
    });

    const now = context.now();

    expect(now).toBe('2026-01-02T03:04:05.000Z');
  });

  it('invokes a mounted Code port with JSON arguments', async () => {
    // Arrange
    const calls: unknown[] = [];
    const context = new CodeContext({
      adapter: {
        portInvoke: async (port, operation, args) => {
          calls.push({ port, operation, args });
          return { orderId: 'order-42' };
        },
      },
    });

    // Act
    const result = await context.port.invoke<{ orderId: string }>(
      'app.orders',
      'lookup',
      [{ id: 'order-42' }],
    );

    // Assert
    expect(result).toEqual({ orderId: 'order-42' });
    expect(calls).toEqual([
      {
        port: 'app.orders',
        operation: 'lookup',
        args: [{ id: 'order-42' }],
      },
    ]);
  });

  it('cancels a Code port stream when its consumer stops early', async () => {
    // Arrange
    let cancelled = false;
    const context = new CodeContext({
      adapter: {
        portStream: () =>
          (async function* () {
            try {
              yield 'first';
              yield 'second';
            } finally {
              cancelled = true;
            }
          })(),
      },
    });

    // Act
    for await (const value of context.port.stream<string>(
      'app.orders',
      'watch',
    )) {
      expect(value).toBe('first');
      break;
    }

    // Assert
    expect(cancelled).toBe(true);
  });

  it('enforces the Code port stream item limit', async () => {
    // Arrange
    const context = new CodeContext({
      adapter: {
        portStream: () =>
          (async function* () {
            for (let index = 0; index < 33; index += 1) yield index;
          })(),
      },
    });

    // Act
    const consume = async () => {
      for await (const _value of context.port.stream('orders', 'watch')) {
      }
    };

    // Assert
    await expect(consume()).rejects.toThrow('item limit');
  });

  it('creates awakeables with validated durable TTLs', () => {
    const calls: unknown[] = [];
    const context = new CodeContext({
      adapter: {
        promiseCreateAwakeable: (name, ttlMs) => {
          calls.push({ name, ttlMs });
          return CodeFuture.completion(1);
        },
      },
    });

    const future = context.promise.createAwakeable('approval', 60_000);

    expect(future).toBeInstanceOf(CodeFuture);
    if (future instanceof CodeFuture)
      expect(future.tree).toEqual({ kind: 'completion', id: 1 });
    expect(calls).toEqual([{ name: 'approval', ttlMs: 60_000 }]);
    expect(() => context.promise.createAwakeable('', 60_000)).toThrow();
    expect(() => context.promise.createAwakeable('approval', 0)).toThrow();
    expect(() =>
      context.promise.createAwakeable('approval', 86_400_001),
    ).toThrow();
  });

  it('routes named boundary execution through the runtime adapter', async () => {
    // Arrange
    const context = new CodeContext({
      adapter: {
        boundary: async (_name, input, handler) => handler(input),
      },
    });

    // Act
    const result = await context.boundary(
      'charge-card',
      { order: 7 },
      (input) => ({ input, charged: true }),
    );

    // Assert
    expect(result).toEqual({ input: { order: 7 }, charged: true });
    expect(() =>
      context.boundary(' charge-card', { order: 7 }, (input) => input),
    ).toThrow();
  });

  it('routes workflow clients through the durable invocation primitives', () => {
    // Arrange
    const calls: unknown[] = [];
    const sends: unknown[] = [];
    const attachments: unknown[] = [];
    const outputs: unknown[] = [];
    const context = new CodeContext({
      adapter: {
        invocationId: () => 'invocation-1',
        call: (target, payload) => {
          calls.push({ target, payload });
          return CodeFuture.completion(1);
        },
        send: (target, payload, contentType, idempotencyKey) => {
          sends.push({ target, payload, contentType, idempotencyKey });
        },
        attach: (execution) => {
          attachments.push(execution);
          return CodeFuture.completion<CodeExecutionRef>(2);
        },
        outputOf: (execution) => {
          outputs.push(execution);
          return CodeFuture.completion(3);
        },
      },
    });

    const workflow = context.workflow(
      WorkflowRef.version('orders', '2.0.0', 'prod', 'staging'),
    );
    const execution = { executionId: 'execution-7', runId: 'run-1' };

    // Act
    workflow.run({ id: 7 });
    workflow.callAsync({ id: 8 });
    workflow.attach(execution);
    workflow.output(execution);

    // Assert
    expect(calls).toEqual([
      {
        target: {
          namespace: 'prod',
          environment: 'staging',
          workflow: 'orders',
          version: '2.0.0',
          handler: 'run',
        },
        payload: { id: 7 },
      },
    ]);
    expect(attachments).toEqual([execution]);
    expect(outputs).toEqual([execution]);
    expect(sends).toEqual([
      {
        target: {
          namespace: 'prod',
          environment: 'staging',
          workflow: 'orders',
          version: '2.0.0',
          handler: 'run',
        },
        payload: { id: 8 },
        contentType: 'application/json',
        idempotencyKey: 'workflow-call/invocation-1/orders/2.0.0',
      },
    ]);
  });

  it('enforces Rust-compatible future depth and fan-out limits', () => {
    const context = new CodeContext({
      adapter: { sleep: (duration) => CodeFuture.completion(duration) },
      futureLimits: { maxDepth: 1, maxFanout: 1 },
    });
    const first = CodeFuture.completion(1);
    expect(() => context.all([first, first])).toThrow(CodeCombinatorError);
    const nested = context.all([first]);
    expect(() => context.all([nested])).toThrow(/future_depth_exceeded/);
    expect(() => context.quorum(0, [first])).toThrow(/invalid_quorum/);
    expect(CodeFuture.completion(4).toJSON()).toEqual({
      future: { future: 'completion', id: 4 },
      deadlines: [],
    });
  });
});
