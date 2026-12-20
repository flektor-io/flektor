import { describe, expect, it } from 'bun:test';
import {
  InMemoryArtifactStore,
  InMemorySecretProvider,
  PluginHost,
} from '../index.js';

describe('plugin host', () => {
  it('executes registered operators in process', async () => {
    const host = new PluginHost().register({
      manifest: {
        name: 'demo.echo',
        version: '1',
        package: { name: 'demo', version: '1' },
        inputSchema: {},
        outputSchema: {},
      },
      execute: ({ input }) => ({ output: input }),
    });
    await expect(
      host.execute({
        invocationId: '1',
        operator: 'demo.echo',
        input: { ok: true },
      }),
    ).resolves.toEqual({ output: { ok: true } });
  });

  it('executes the versioned operator wire contract', async () => {
    const host = new PluginHost().register({
      manifest: {
        name: 'demo.echo',
        version: '1',
        schemaVersion: '1',
        package: { name: 'demo', version: '1' },
        inputSchema: {},
        outputSchema: {},
      },
      execute: ({ input }) => ({ output: input }),
    });
    await expect(
      host.executeWire({
        protocol: 'flektor.operator.v1',
        protocolVersion: 1,
        operatorKind: 'DEMO.ECHO',
        operatorVersion: 1,
        invocationId: 'wire-1',
        input: { ok: true },
      }),
    ).resolves.toEqual({ output: { ok: true } });
    await expect(
      host.executeWire({
        protocol: 'flektor.operator.v2',
        operatorKind: 'demo.echo',
        input: {},
      }),
    ).resolves.toEqual({
      code: 'PROTOCOL_UNSUPPORTED',
      message: 'Unsupported operator protocol: flektor.operator.v2',
    });
  });

  it('enforces authentication and cancellation', async () => {
    const controller = new AbortController();
    controller.abort();
    const host = new PluginHost({ token: 'secret' }).register({
      manifest: {
        name: 'demo.echo',
        version: '1',
        package: { name: 'demo', version: '1' },
        inputSchema: {},
        outputSchema: {},
      },
      execute: ({ input }) => ({ output: input }),
    });
    await expect(
      host.execute(
        {
          invocationId: '1',
          operator: 'demo.echo',
          input: {},
          signal: controller.signal,
        },
        'wrong',
      ),
    ).resolves.toEqual({
      code: 'UNAUTHENTICATED',
      message: 'Invalid plugin host token',
    });
    await expect(
      host.execute(
        {
          invocationId: '1',
          operator: 'demo.echo',
          input: {},
          signal: controller.signal,
        },
        'secret',
      ),
    ).resolves.toEqual({
      code: 'CANCELLED',
      message: 'Plugin invocation was cancelled',
    });
  });

  it('resolves secrets and persists artifact chunks', async () => {
    const secrets = new InMemorySecretProvider().set('api-key', 'secret');
    const artifacts = new InMemoryArtifactStore();
    const host = new PluginHost({
      token: 'token',
      secretProvider: secrets,
      artifactStore: artifacts,
    });

    await expect(
      host.resolveSecret('api-key', undefined, 'token'),
    ).resolves.toEqual(new TextEncoder().encode('secret'));

    const result = await host.writeArtifact(
      'report',
      (async function* () {
        yield new Uint8Array([1]);
        yield new Uint8Array([2, 3]);
      })(),
      {},
      'token',
    );
    expect(result).toEqual({ reference: 'report', size: 3 });

    const received: number[] = [];
    for await (const chunk of host.readArtifact('report', {}, 'token'))
      received.push(...chunk);
    expect(received).toEqual([1, 2, 3]);
  });

  it('invokes configured capabilities and reports missing handlers', async () => {
    const host = new PluginHost({
      capabilityHandlers: {
        'network.fetch': ({ payload }) => ({
          contentType: 'application/json',
          payload: new Uint8Array([...payload, 1]),
        }),
      },
    });
    await expect(
      host.invokeCapability({
        pluginId: 'demo',
        invocationId: '1',
        capability: 'network',
        operation: 'fetch',
        contentType: 'application/json',
        payload: new Uint8Array([2]),
      }),
    ).resolves.toEqual({
      contentType: 'application/json',
      payload: new Uint8Array([2, 1]),
    });
    await expect(
      host.invokeCapability({
        pluginId: 'demo',
        invocationId: '1',
        capability: 'state',
        operation: 'read',
        contentType: '',
        payload: new Uint8Array(),
      }),
    ).resolves.toMatchObject({ error: { code: 'NOT_FOUND' } });
  });

  it('consumes the shared plugin protocol fixture without a second invoke', async () => {
    const { readFileSync } = await import('node:fs');
    const { dirname, join } = await import('node:path');
    const { fileURLToPath } = await import('node:url');
    const fixture = JSON.parse(
      readFileSync(
        join(
          dirname(fileURLToPath(import.meta.url)),
          '../../../../../../contracts/1.0.0/fixtures/plugin-protocol.json',
        ),
        'utf8',
      ),
    ) as {
      operator: { kind: string };
      cases: {
        execute: {
          request: { invocationId: string; resolvedInput: { value: string } };
          output: { value: string };
        };
        replay: {
          request: { invocationId: string; resolvedInput: { value: string } };
          output: { value: string };
        };
        cancellation: { errorCode: string };
        deadline: { errorCode: string };
      };
    };
    let calls = 0;
    const host = new PluginHost().register({
      manifest: {
        name: fixture.operator.kind,
        version: '1',
        package: { name: 'example.echo', version: '1.0.0' },
        inputSchema: {},
        outputSchema: {},
      },
      execute: ({ input }) => {
        calls += 1;
        return { output: input };
      },
    });
    const first = await host.execute({
      invocationId: fixture.cases.replay.request.invocationId,
      operator: fixture.operator.kind,
      input: fixture.cases.replay.request.resolvedInput,
    });
    const second = await host.execute({
      invocationId: fixture.cases.replay.request.invocationId,
      operator: fixture.operator.kind,
      input: fixture.cases.replay.request.resolvedInput,
    });
    const cancelled = await host.execute({
      invocationId: 'cancel',
      operator: fixture.operator.kind,
      input: {},
      signal: AbortSignal.abort(),
    });
    const deadline = await host.execute({
      invocationId: 'deadline',
      operator: fixture.operator.kind,
      input: {},
      deadline: 1,
    });
    expect(first).toEqual({ output: fixture.cases.replay.output });
    expect(second).toEqual(first);
    expect(calls).toBe(1);
    expect(cancelled).toMatchObject({
      code: fixture.cases.cancellation.errorCode,
    });
    expect(deadline).toMatchObject({ code: fixture.cases.deadline.errorCode });
  });
});
