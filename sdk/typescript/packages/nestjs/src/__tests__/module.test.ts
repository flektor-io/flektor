import 'reflect-metadata';
import { describe, expect, it } from 'bun:test';
import {
  ConnectRpcTransport,
  FlektorControlClient,
  FlektorEngineClient,
  FlektorExecutionClient,
  FlektorPluginClient,
  FlektorPluginDataClient,
  FlektorPluginHostClient,
  FlektorRuntimeControlClient,
  MemoryTransport,
} from '@flektor-io/client';
import { Test } from '@nestjs/testing';
import { FlektorModule, FlektorRuntimeService } from '../module.js';
import { FlektorRuntimeConfigService } from '../runtime-config.js';
import {
  FLEKTOR_CONTROL_RPC_TRANSPORT,
  FLEKTOR_OPTIONS,
  FLEKTOR_RPC_TRANSPORT,
} from '../tokens.js';
import type { FlektorModuleOptions } from '../ports.js';

describe('nestjs module', () => {
  it('keeps a control node from starting a worker without an engine client', async () => {
    const module = await Test.createTestingModule({
      imports: [FlektorModule.forRoot({ transport: new MemoryTransport() })],
    }).compile();
    expect(module.get(FLEKTOR_OPTIONS)).toBeDefined();
    const runtime = module.get(FlektorRuntimeService);

    expect(runtime.isWorkerRunning()).toBe(false);
    expect(() => runtime.startWorker()).toThrow(
      'Flektor transport is not configured',
    );
    await module.close();
    expect(runtime.isWorkerRunning()).toBe(false);
  });

  it('resolves asynchronous options', async () => {
    const module = await Test.createTestingModule({
      imports: [
        FlektorModule.forRootAsync({
          useFactory: async () => ({ transport: new MemoryTransport() }),
        }),
      ],
    }).compile();

    expect(module.get(FlektorRuntimeService)).toBeInstanceOf(
      FlektorRuntimeService,
    );
    await module.close();
  });

  it('requires an explicit scope before synchronizing workflows', async () => {
    const transport = new MemoryTransport();
    const module = await Test.createTestingModule({
      imports: [FlektorModule.forRoot({ transport })],
    }).compile();

    expect(() => module.get(FlektorRuntimeService).sync()).toThrow(
      'Flektor scope is required to sync workflows',
    );
    expect(transport.calls).toHaveLength(0);
    await module.close();
  });

  it('configures all remote clients over one shared transport', async () => {
    const transport = new MemoryTransport();
    const module = await Test.createTestingModule({
      imports: [
        FlektorModule.forRemote({
          transport,
          workerId: 'remote-worker',
          queue: 'remote-queue',
        }),
      ],
    }).compile();

    try {
      expect(module.get<MemoryTransport>(FLEKTOR_RPC_TRANSPORT)).toBe(
        transport,
      );
      for (const client of [
        FlektorControlClient,
        FlektorEngineClient,
        FlektorExecutionClient,
        FlektorRuntimeControlClient,
        FlektorPluginClient,
        FlektorPluginHostClient,
        FlektorPluginDataClient,
      ])
        expect(module.get(client)).toBeInstanceOf(client);
    } finally {
      await module.close();
    }
  });

  it('creates a Connect transport from remote environment defaults', async () => {
    const previousBaseUrl = process.env.FLEKTOR_RPC_BASE_URL;
    const previousTimeout = process.env.FLEKTOR_RPC_TIMEOUT_MS;
    process.env.FLEKTOR_RPC_BASE_URL = 'http://127.0.0.1:50052';
    process.env.FLEKTOR_RPC_TIMEOUT_MS = '2500';

    try {
      const module = await Test.createTestingModule({
        imports: [FlektorModule.forRemote()],
      }).compile();

      expect(
        module.get<ConnectRpcTransport>(FLEKTOR_RPC_TRANSPORT),
      ).toBeInstanceOf(ConnectRpcTransport);
      await module.close();
    } finally {
      restoreEnvironment('FLEKTOR_RPC_BASE_URL', previousBaseUrl);
      restoreEnvironment('FLEKTOR_RPC_TIMEOUT_MS', previousTimeout);
    }
  });

  it('resolves asynchronous remote options without contacting the endpoint', async () => {
    const transport = new MemoryTransport();
    const module = await Test.createTestingModule({
      imports: [
        FlektorModule.forRemoteAsync({
          useFactory: async () => ({ transport }),
        }),
      ],
    }).compile();

    expect(module.get<MemoryTransport>(FLEKTOR_RPC_TRANSPORT)).toBe(transport);
    await module.close();
  });

  it('routes control calls through the dedicated control transport', async () => {
    const arrange = {
      transport: new MemoryTransport(),
      controlTransport: new MemoryTransport(),
    };
    arrange.controlTransport.handle(
      '/flektor.control.v1.ControlService/GetInfo',
      () => ({ status: 'ready' }),
    );
    arrange.transport.handle('/flektor.engine.v1.EngineService/Health', () => ({
      status: 'healthy',
    }));
    const module = await Test.createTestingModule({
      imports: [
        FlektorModule.forRemote({
          transport: arrange.transport,
          controlTransport: arrange.controlTransport,
        }),
      ],
    }).compile();

    const act = {
      control: await module.get(FlektorControlClient).getInfo({
        scope: {
          organization: 'test-org',
          project: 'default',
          environment: 'test',
        },
      }),
      engine: await module.get(FlektorEngineClient).health(),
      controlToken: module.get(FLEKTOR_CONTROL_RPC_TRANSPORT),
      transportToken: module.get(FLEKTOR_RPC_TRANSPORT),
    };

    const assert = {
      controlStatus: act.control.status,
      engineStatus: (act.engine as { readonly status?: string }).status,
      controlCalls: arrange.controlTransport.calls.length,
      engineCalls: arrange.transport.calls.length,
      controlIdentity: act.controlToken === arrange.controlTransport,
      transportIdentity: act.transportToken === arrange.transport,
    };
    expect(assert).toEqual({
      controlStatus: 'ready',
      engineStatus: 'healthy',
      controlCalls: 1,
      engineCalls: 1,
      controlIdentity: true,
      transportIdentity: true,
    });
    await module.close();
  });

  it('loads runtime configuration before module initialization', async () => {
    let loads = 0;
    const testingModule = await Test.createTestingModule({
      imports: [
        FlektorModule.forRoot({
          runtimeConfig: {
            load: async () => {
              loads += 1;
              return {
                schemaVersion: 1,
                revision: 'one',
                values: { worker: { concurrency: 2 } },
              };
            },
          },
        }),
      ],
    }).compile();
    const options = testingModule.get<FlektorModuleOptions>(FLEKTOR_OPTIONS);
    expect(options.runtimeConfig).toBeDefined();
    expect(
      typeof (options.runtimeConfig as { readonly load?: unknown }).load,
    ).toBe('function');
    const config = testingModule.get(FlektorRuntimeConfigService);
    await config.start();

    expect(loads).toBe(1);
    expect(config.snapshot?.revision).toBe('one');
    await testingModule.close();
  });
});

function restoreEnvironment(name: string, value: string | undefined): void {
  if (value === undefined) delete process.env[name];
  else process.env[name] = value;
}
