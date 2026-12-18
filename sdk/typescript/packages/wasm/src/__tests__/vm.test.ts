import { describe, expect, it } from 'bun:test';
import { defineCodeWorkflow } from '@flektor-io/code';
import type { JsonValue } from '@flektor-io/types';
import {
  abiDescriptor,
  abiVersion,
  loadWasm,
  WasmCodeWorker,
  WasmVmSession,
} from '../index.js';
import { WasmCodePortRouter } from '../code-ports.js';
import type {
  WasmBinding,
  WasmPortCallback,
} from '../types.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder();

function binding(): WasmBinding {
  class Instance {
    private portCallback: WasmPortCallback | undefined;
    private outputAvailable = true;

    notify_input(): void {}
    close_input(): void {}
    take_output(): Uint8Array {
      if (!this.outputAvailable) return new Uint8Array();
      this.outputAvailable = false;
      return new TextEncoder().encode('{"ok":true}');
    }
    journal(): Uint8Array {
      return encoder.encode('[]');
    }
    completion(): Uint8Array {
      return encoder.encode('null');
    }
    phase(): string {
      return 'PROCESSING';
    }
    invoke(): Uint8Array {
      return new Uint8Array([7, 0, 0, 0]);
    }
    notify(): void {}
    progress(): Uint8Array {
      return encoder.encode('{"status":"ready"}');
    }

    port_callback_abi_version(): string {
      return 'flektor.port-callback.v1';
    }

    set_port_callback(callback: WasmPortCallback | undefined): void {
      this.portCallback = callback;
    }

    async invoke_port(request: Uint8Array): Promise<Uint8Array> {
      return (await this.portCallback?.(request)) ?? new Uint8Array();
    }

    async port_stream_command(command: Uint8Array): Promise<Uint8Array> {
      return (await this.portCallback?.(command)) ?? new Uint8Array();
    }
  }
  return {
    WasmVm: Instance,
    abi_version: () => '1.0.0',
    abi_descriptor: () => '{"abiVersion":"1.0.0"}',
    port_callback_abi_version: () => 'flektor.port-callback.v1',
  };
}

describe('wasm facade', () => {
  it('normalizes the low-level byte ABI into typed methods', () => {
    const loaded = binding();
    const session = new WasmVmSession(loaded, { start: true });
    expect(abiVersion(loaded)).toBe('1.0.0');
    expect(abiDescriptor(loaded)).toEqual({ abiVersion: '1.0.0' });
    expect(session.phase()).toBe('PROCESSING');
    expect(session.takeOutput()).toEqual({ ok: true });
    expect(session.invokeBytes(1, new Uint8Array([123, 125]))).toBe(7);
  });

  it('initializes a generated module before returning its binding', async () => {
    let initialized = false;
    const loaded = await loadWasm({
      ...binding(),
      default: async () => {
        initialized = true;
      },
    });
    expect(initialized).toBe(true);
    expect(abiVersion(loaded)).toBe('1.0.0');
  });

  it('exposes the asynchronous port callback ABI', async () => {
    const session = new WasmVmSession(binding(), {}, []);
    expect(session.portCallbackAbiVersion()).toBe('flektor.port-callback.v1');
    session.setPortCallback(async (request) =>
      encoder.encode(
        JSON.stringify({
          request: decoder.decode(request),
        }),
      ),
    );
    await expect(
      session.invokePort<{ request: string }>({ kind: 'clock' }),
    ).resolves.toEqual({
      request: '{"kind":"clock"}',
    });
  });

  it('supports flow-controlled port streams through the callback ABI', async () => {
    const commands: string[] = [];
    const session = new WasmVmSession(binding(), {}, []);
    session.setPortCallback(async (request) => {
      const encoded = decoder.decode(request);
      commands.push(encoded);
      const command = JSON.parse(encoded) as { readonly type: string };
      if (command.type === 'open')
        return encoder.encode(
          JSON.stringify({ type: 'opened', streamId: 'stream-1' }),
        );
      if (command.type === 'next')
        return encoder.encode(
          JSON.stringify({ type: 'item', sequence: 1, payload: { ok: true } }),
        );
      return encoder.encode(JSON.stringify({ ok: true }));
    });

    const stream = await session.openPortStream({ port: 'queue' });
    expect(stream.streamId).toBe('stream-1');
    await stream.credit(2);
    await expect(stream.next()).resolves.toEqual({
      type: 'item',
      sequence: 1,
      payload: { ok: true },
    });
    await stream.ack(1);
    await stream.send({ value: 1 });
    await stream.closeInput();
    await stream.close();

    expect(commands.map((command) => JSON.parse(command).type)).toEqual([
      'open',
      'credit',
      'next',
      'ack',
      'send',
      'closeInput',
      'close',
    ]);
  });

  it('runs a durable code definition through the worker facade', async () => {
    const workflow = defineCodeWorkflow({
      id: 'worker',
      run: async (_context, input) => ({ received: input }),
    });
    const frames: Uint8Array[] = [];
    const worker = new WasmCodeWorker(
      new WasmVmSession(binding(), {}, []),
      workflow,
      {
        onFrame: (frame) => {
          frames.push(frame);
        },
      },
    );
    await expect(worker.run({ ok: true })).resolves.toEqual({
      received: { ok: true },
    });
    expect(frames.length).toBeGreaterThan(0);
    expect(worker.journal()).toEqual([]);
  });

  it('seeds activation notifications and returns a completed command batch', async () => {
    // Arrange
    const notifications: { handle: number; envelope: Uint8Array }[] = [];
    const workflow = defineCodeWorkflow({
      id: 'activation',
      run: async (_context, input) => input,
    });
    class ActivationVm {
      notify_input(): void {}
      close_input(): void {}
      take_output(): Uint8Array {
        return new Uint8Array();
      }
      journal(): Uint8Array {
        return encoder.encode('[]');
      }
      completion(): Uint8Array {
        return encoder.encode('null');
      }
      phase(): string {
        return 'PROCESSING';
      }
      invoke(): Uint8Array {
        return new Uint8Array();
      }
      notify(handle: number, envelope: Uint8Array): void {
        notifications.push({ handle, envelope });
      }
      progress(): Uint8Array {
        return encoder.encode('{}');
      }
      async invoke_port(): Promise<Uint8Array> {
        return new Uint8Array();
      }
      async port_stream_command(): Promise<Uint8Array> {
        return new Uint8Array();
      }
    }
    const vmBinding: WasmBinding = { WasmVm: ActivationVm };
    const worker = new WasmCodeWorker(
      new WasmVmSession(vmBinding, {}, []),
      workflow,
      { autoEnd: false },
    );

    // Act
    const batch = await worker.runActivation({
      workflowId: workflow.id,
      workflowVersion: workflow.version,
      input: { ok: true },
      start: {},
      journal: [],
      notifications: [
        {
          completionId: 7,
          result: {
            type: 'value',
            bytes: Array.from(encoder.encode('{"result":true}')),
            contentType: 'application/json',
          },
        },
      ],
      baseCommandIndex: 0,
      observedCursor: 0,
      boundaryHistory: [],
    });

    // Assert
    expect(notifications).toHaveLength(1);
    expect(notifications[0]?.handle).toBe(7);
    expect(batch.progress.state).toBe('completed');
    expect(batch.progress.output).toEqual({
      kind: 'inline',
      bytes: Array.from(encoder.encode('{"ok":true}')),
      contentType: 'application/json',
    });
  });

  it('replays Code boundary outcomes without invoking their handlers again', async () => {
    // Arrange
    const journal = [
      {
        index: 0,
        command: {
          command: 'run',
          name: 'charge-card',
          completionId: 1,
          effectId: 'effect-1',
        },
        fingerprint: { commandId: 2, name: 'Run', semanticPayloadSha256: [] },
      },
    ];
    const start = {
      invocationId: 'code:invocation-1',
      now: '2026-01-02T03:04:05Z',
    };
    let handlerCalls = 0;
    const workflow = defineCodeWorkflow({
      id: 'boundary-activation',
      run: async (context, input) =>
        await context.boundary('charge-card', input, (value) => {
          handlerCalls += 1;
          return { accepted: true, input: value };
        }),
    });
    class JournalVm {
      notify_input(): void {}
      close_input(): void {}
      take_output(): Uint8Array {
        return new Uint8Array();
      }
      journal(): Uint8Array {
        return encoder.encode(JSON.stringify(journal));
      }
      completion(): Uint8Array {
        return encoder.encode('null');
      }
      phase(): string {
        return 'PROCESSING';
      }
      invoke(): Uint8Array {
        return Uint8Array.of(1, 0, 0, 0);
      }
      notify(): void {}
      progress(): Uint8Array {
        return encoder.encode('{}');
      }
      async invoke_port(): Promise<Uint8Array> {
        return new Uint8Array();
      }
      async port_stream_command(): Promise<Uint8Array> {
        return new Uint8Array();
      }
    }
    const vmBinding: WasmBinding = { WasmVm: JournalVm };
    const firstWorker = new WasmCodeWorker(
      new WasmVmSession(vmBinding, start, []),
      workflow,
      { autoEnd: false },
    );

    // Act
    const firstBatch = await firstWorker.runActivation({
      workflowId: workflow.id,
      workflowVersion: workflow.version,
      input: { order: 7 },
      start,
      journal: [],
      notifications: [],
      baseCommandIndex: 0,
      observedCursor: 0,
      boundaryHistory: [],
    });
    const replayWorker = new WasmCodeWorker(
      new WasmVmSession(vmBinding, start, journal),
      workflow,
      { autoEnd: false },
    );
    const replayBatch = await replayWorker.runActivation({
      workflowId: workflow.id,
      workflowVersion: workflow.version,
      input: { order: 7 },
      start,
      journal,
      notifications: [],
      baseCommandIndex: 1,
      observedCursor: 0,
      boundaryHistory: firstBatch.boundaries,
    });

    // Assert
    expect(handlerCalls).toBe(1);
    expect(firstBatch.commands).toHaveLength(1);
    expect(firstBatch.boundaries).toHaveLength(1);
    expect(replayBatch.commands).toEqual([]);
    expect(replayBatch.boundaries).toEqual([]);
    expect(replayBatch.progress.output).toEqual(firstBatch.progress.output);
  });

  it('replays Code port results and rejects changed port arguments', async () => {
    // Arrange
    let providerCalls = 0;
    const workflow = defineCodeWorkflow({
      id: 'port-replay',
      run: async (context, input: { readonly orderId: string }) =>
        context.port.invoke('orders', 'lookup', [{ id: input.orderId }]),
    });
    const start = { invocationId: 'invocation-port-1' };
    const invoke = async (request: Uint8Array) => {
      const value = JSON.parse(decoder.decode(request)) as {
        readonly args: readonly unknown[];
      };
      providerCalls += 1;
      return encoder.encode(
        JSON.stringify({
          ok: true,
          payload: { order: value.args[0] },
        }),
      );
    };
    class PortVm {
      static callback: WasmPortCallback | undefined;
      notify_input(): void {}
      close_input(): void {}
      take_output(): Uint8Array {
        return new Uint8Array();
      }
      journal(): Uint8Array {
        return encoder.encode('[]');
      }
      completion(): Uint8Array {
        return encoder.encode('null');
      }
      phase(): string {
        return 'PROCESSING';
      }
      invoke(): Uint8Array {
        return Uint8Array.of(1, 0, 0, 0);
      }
      notify(): void {}
      progress(): Uint8Array {
        return encoder.encode('{}');
      }
      set_port_callback(callback: WasmPortCallback | undefined): void {
        PortVm.callback = callback;
      }
      async invoke_port(request: Uint8Array): Promise<Uint8Array> {
        return (await PortVm.callback?.(request)) ?? new Uint8Array();
      }
      async port_stream_command(command: Uint8Array): Promise<Uint8Array> {
        return (await PortVm.callback?.(command)) ?? new Uint8Array();
      }
    }
    const run = async (
      input: { readonly orderId: string },
      history: JsonValue[] = [],
    ) => {
      const worker = new WasmCodeWorker(
        new WasmVmSession({ WasmVm: PortVm }, start, []),
        workflow,
        { autoEnd: false },
      );
      return worker.runActivation({
        workflowId: workflow.id,
        workflowVersion: workflow.version,
        input,
        start,
        journal: [],
        notifications: [],
        baseCommandIndex: 0,
        observedCursor: 0,
        boundaryHistory: history,
      });
    };

    // Act
    PortVm.callback = invoke;
    const first = await run({ orderId: 'order-42' });
    const replay = await run({ orderId: 'order-42' }, first.boundaries);
    const changed = await run({ orderId: 'order-43' }, first.boundaries);

    // Assert
    expect(providerCalls).toBe(1);
    expect(first.boundaries).toHaveLength(1);
    expect(replay.boundaries).toEqual([]);
    expect(replay.progress.output).toEqual(first.progress.output);
    expect(changed.progress.error).not.toBeNull();
  });

  it('replays streamed Code port items without reopening the provider', async () => {
    // Arrange
    let providerReads = 0;
    const workflow = defineCodeWorkflow({
      id: 'port-stream-replay',
      run: async (context) => {
        const items: JsonValue[] = [];
        for await (const item of context.port.stream('orders', 'watch'))
          items.push(item);
        return items;
      },
    });
    const start = { invocationId: 'invocation-port-stream-1' };
    const activationContext = {
      scope: {
        organizationId: 'org-1',
        projectId: 'project-1',
        environment: 'test',
      },
      execution: { executionId: 'execution-1', runId: 'run-1' },
      nodeId: 'code-node',
      attempt: 1,
      activationId: 'activation-port-stream-1',
      invocationId: start.invocationId,
      idempotencyKey: 'invocation-port-stream-1',
    };
    const bridge = {
      invoke: async () => null,
      openStream: async function* () {
        providerReads += 1;
        yield { sequence: 1 };
        providerReads += 1;
        yield { sequence: 2 };
      },
    };
    class PortVm {
      static callback: WasmPortCallback | undefined;
      notify_input(): void {}
      close_input(): void {}
      take_output(): Uint8Array {
        return new Uint8Array();
      }
      journal(): Uint8Array {
        return encoder.encode('[]');
      }
      completion(): Uint8Array {
        return encoder.encode('null');
      }
      phase(): string {
        return 'PROCESSING';
      }
      invoke(): Uint8Array {
        return Uint8Array.of(1, 0, 0, 0);
      }
      notify(): void {}
      progress(): Uint8Array {
        return encoder.encode('{}');
      }
      set_port_callback(callback: WasmPortCallback | undefined): void {
        PortVm.callback = callback;
      }
      async invoke_port(request: Uint8Array): Promise<Uint8Array> {
        return (await PortVm.callback?.(request)) ?? new Uint8Array();
      }
      async port_stream_command(command: Uint8Array): Promise<Uint8Array> {
        return (await PortVm.callback?.(command)) ?? new Uint8Array();
      }
    }
    const run = async (history: JsonValue[] = []) => {
      const session = new WasmVmSession({ WasmVm: PortVm }, start, []);
      new WasmCodePortRouter(
        session,
        bridge,
        activationContext,
        new AbortController().signal,
        1024,
      ).install();
      const worker = new WasmCodeWorker(session, workflow, { autoEnd: false });
      return worker.runActivation({
        workflowId: workflow.id,
        workflowVersion: workflow.version,
        input: null,
        start,
        journal: [],
        notifications: [],
        baseCommandIndex: 0,
        observedCursor: 0,
        boundaryHistory: history,
      });
    };

    // Act
    const first = await run();
    const replay = await run(first.boundaries);

    // Assert
    expect(providerReads).toBe(2);
    expect(first.boundaries.length).toBeGreaterThanOrEqual(3);
    expect(replay.boundaries).toEqual([]);
    expect(replay.progress.output).toEqual(first.progress.output);
  });

  it('returns a sanitized terminal batch when a Code workflow throws', async () => {
    // Arrange
    const workflow = defineCodeWorkflow({
      id: 'failing-activation',
      run: async () => {
        throw new Error('input contains sensitive values');
      },
    });
    class FailureVm {
      notify_input(): void {}
      close_input(): void {}
      take_output(): Uint8Array {
        return new Uint8Array();
      }
      journal(): Uint8Array {
        return encoder.encode('[]');
      }
      completion(): Uint8Array {
        return encoder.encode('null');
      }
      phase(): string {
        return 'PROCESSING';
      }
      invoke(): Uint8Array {
        return new Uint8Array();
      }
      notify(): void {}
      progress(): Uint8Array {
        return encoder.encode('{}');
      }
      async invoke_port(): Promise<Uint8Array> {
        return new Uint8Array();
      }
      async port_stream_command(): Promise<Uint8Array> {
        return new Uint8Array();
      }
    }
    const worker = new WasmCodeWorker(
      new WasmVmSession({ WasmVm: FailureVm }, {}, []),
      workflow,
      { autoEnd: false },
    );

    // Act
    const batch = await worker.runActivation({
      workflowId: workflow.id,
      workflowVersion: workflow.version,
      input: null,
      start: {},
      journal: [],
      notifications: [],
      baseCommandIndex: 0,
      observedCursor: 0,
      boundaryHistory: [],
    });

    // Assert
    expect(batch.commands).toEqual([]);
    expect(batch.progress).toMatchObject({
      state: 'completed',
      output: null,
      error: {
        code: 'CODE_WORKER_INVALID',
        category: 'invalid',
        message: 'Code workflow execution failed',
        retryable: false,
        terminal: true,
      },
    });
    expect(JSON.stringify(batch)).not.toContain('sensitive values');
  });
});
