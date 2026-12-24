import type { Scope } from '@flektor-io/client';
import {
  ConnectRpcTransport,
  FlektorControlClient,
  FlektorEngineClient,
  FlektorExecutionClient,
  FlektorPluginClient,
  FlektorPluginDataClient,
  FlektorPluginHostClient,
  FlektorRuntimeControlClient,
  type RpcTransport,
} from '@flektor-io/client';
import type {
  DynamicModule,
  OnApplicationShutdown,
  Provider,
} from '@nestjs/common';
import { Global, Inject, Injectable, Module, Optional } from '@nestjs/common';
import { DiscoveryModule, DiscoveryService, ModuleRef } from '@nestjs/core';
import { FlektorPortBridgeHandler } from './bridge-handler.js';
import { FlektorDiscoveryService } from './discovery.js';
import { FlektorOperatorContextFactory } from './operator-context.js';
import { FlektorPortManager } from './port-manager.js';
import {
  createAsyncPortProviders,
  createPortProviders,
  type FlektorModuleAsyncOptions,
  type FlektorModuleOptions,
  type FlektorModuleValueOptions,
  type FlektorNodeModuleAsyncOptions,
  type FlektorNodeModuleOptions,
  type FlektorNodeModuleValueOptions,
  type FlektorRemoteModuleAsyncOptions,
  type FlektorRemoteModuleOptions,
  type FlektorRemoteModuleValueOptions,
} from './ports.js';
import { FlektorRegistry } from './registry.js';
import { FlektorRuntimeConfigService } from './runtime-config.js';
import {
  FLEKTOR_OPERATOR_CONTEXT_FACTORY,
  FLEKTOR_CONTROL_RPC_TRANSPORT,
  FLEKTOR_OPTIONS,
  FLEKTOR_RPC_TRANSPORT,
} from './tokens.js';
import { FlektorWorker } from './worker.js';
import {
  TransportExecutionBackend,
  WorkerActivationExecutionTransport,
} from '@flektor-io/runtime/execution-backend';
import { FlektorEngineWorkloadEndpoint } from './engine-execution.js';

const defaultBaseUrl = 'http://127.0.0.1:50051';
const defaultTimeoutMs = 10_000;
const defaultWorkerId = 'flektor-worker';
const defaultQueue = 'default';

const RPC_CLIENTS = [
  FlektorControlClient,
  FlektorEngineClient,
  FlektorExecutionClient,
  FlektorRuntimeControlClient,
  FlektorPluginClient,
  FlektorPluginHostClient,
  FlektorPluginDataClient,
] as const;

@Injectable()
export class FlektorRuntimeService implements OnApplicationShutdown {
  private discovered = false;
  private readonly registry: FlektorRegistry;
  private readonly client: FlektorControlClient | undefined;
  private readonly discovery: FlektorDiscoveryService | undefined;
  private readonly options: FlektorModuleOptions;
  private readonly portManager: FlektorPortManager | undefined;

  constructor(
    @Inject(FlektorRegistry)
    registry: FlektorRegistry,
    @Optional()
    @Inject(FlektorEngineClient)
    engine: FlektorEngineClient | undefined,
    @Optional()
    @Inject(FlektorControlClient)
    client: FlektorControlClient | undefined,
    @Optional()
    @Inject(FlektorDiscoveryService)
    discovery: FlektorDiscoveryService | undefined,
    @Inject(FLEKTOR_OPTIONS)
    options: FlektorModuleOptions,
    @Optional()
    @Inject(FlektorPortManager)
    portManager: FlektorPortManager | undefined,
  ) {
    this.registry = registry;
    this.client = client;
    this.discovery = discovery;
    this.options = options;
    this.portManager = portManager;
    this.worker =
      engine && options.role === 'worker'
        ? new FlektorWorker(engine, registry, {
            ...options.worker,
            ...(options.workerId && !options.worker?.workerId
              ? { workerId: options.workerId }
              : {}),
          })
        : undefined;
    this.remoteExecution = engine
      ? new TransportExecutionBackend(
          new WorkerActivationExecutionTransport(
            new FlektorEngineWorkloadEndpoint(engine),
          ),
        )
      : undefined;
  }

  private readonly worker: FlektorWorker | undefined;
  private readonly remoteExecution: TransportExecutionBackend | undefined;

  sync(): Promise<void> {
    this.discover();
    if (!this.client) throw new Error('Flektor transport is not configured');
    if (!this.options.scope)
      throw new Error('Flektor scope is required to sync workflows');
    const syncOptions: { scope: Scope; workerId?: string } = {
      scope: this.options.scope,
    };
    if (this.options?.workerId) syncOptions.workerId = this.options.workerId;
    return this.registry.sync(this.client, syncOptions);
  }

  startWorker(): void {
    this.discover();
    if (!this.worker) throw new Error('Flektor transport is not configured');
    this.worker.start();
  }

  stopWorker(): Promise<void> {
    return this.worker?.stop() ?? Promise.resolve();
  }

  quiesceWorker(): void {
    this.worker?.quiesce();
  }

  drainWorker(deadlineMs = 30_000): Promise<boolean> {
    return this.worker?.drain(deadlineMs) ?? Promise.resolve(true);
  }

  async waitWorker(signal?: AbortSignal): Promise<void> {
    if (!this.worker) return;
    if (signal?.aborted) {
      await this.stopWorker();
      return;
    }
    if (!signal) {
      await this.worker.wait();
      return;
    }
    let abortListener!: () => void;
    const aborted = new Promise<void>((resolve) => {
      abortListener = resolve;
      signal.addEventListener('abort', abortListener, { once: true });
    });
    try {
      await Promise.race([this.worker.wait(), aborted]);
      if (signal.aborted) await this.stopWorker();
    } finally {
      signal.removeEventListener('abort', abortListener);
    }
  }

  isWorkerRunning(): boolean {
    return this.worker?.isRunning() ?? false;
  }

  inFlightWorker(): number {
    return this.worker?.inFlight() ?? 0;
  }

  remoteBackend(): TransportExecutionBackend {
    if (!this.remoteExecution)
      throw new Error('Remote Flektor runtime is not configured');
    return this.remoteExecution;
  }

  async onApplicationShutdown(): Promise<void> {
    await this.stopWorker();
    await this.remoteExecution?.close();
    await this.portManager?.stop();
  }

  private discover(): void {
    if (this.discovered || !this.discovery) return;
    this.registry.register(this.discovery.discover());
    this.discovered = true;
  }
}

@Global()
@Module({})
export class FlektorModule {}

export namespace FlektorModule {
  export function forRoot(options: FlektorModuleOptions): DynamicModule {
    return FlektorModule.forNode({
      ...options,
      role: 'control',
      execution: 'remote',
    });
  }

  export function forRootAsync(
    options: FlektorModuleAsyncOptions,
  ): DynamicModule {
    return FlektorModule.forNodeAsync({
      ...options,
      role: 'control',
      execution: 'remote',
    });
  }

  export function forNode(options: FlektorNodeModuleOptions): DynamicModule {
    assertNodeOptions(options.role, options.execution);
    return createModule(options);
  }

  export function forNodeAsync(
    options: FlektorNodeModuleAsyncOptions,
  ): DynamicModule {
    assertNodeOptions(options.role, options.execution);
    return createAsyncModule({
      ...(options.imports === undefined ? {} : { imports: options.imports }),
      ...(options.inject === undefined ? {} : { inject: options.inject }),
      useFactory: async (...args) => {
        const value = await options.useFactory(...args);
        return {
          ...value,
          role: options.role,
          execution: options.execution,
        } satisfies FlektorNodeModuleValueOptions;
      },
    });
  }

  export function forRemote(
    options: FlektorRemoteModuleOptions = {},
  ): DynamicModule {
    return FlektorModule.forNode({
      ...toModuleOptions(options),
      role: 'worker',
      execution: 'remote',
    });
  }

  export function forRemoteAsync(
    options: FlektorRemoteModuleAsyncOptions,
  ): DynamicModule {
    return FlektorModule.forNodeAsync({
      ...(options.imports === undefined ? {} : { imports: options.imports }),
      ...(options.inject === undefined ? {} : { inject: options.inject }),
      useFactory: async (...args) =>
        toModuleValueOptions(await options.useFactory(...args)),
      role: 'worker',
      execution: 'remote',
    });
  }
}

function assertNodeOptions(
  role: FlektorNodeModuleOptions['role'],
  execution: FlektorNodeModuleOptions['execution'],
): void {
  if (execution !== 'remote')
    throw new Error('Flektor nodes only support remote Rust engine execution');
  if (role !== 'control' && role !== 'worker')
    throw new Error('Flektor node role is invalid');
}

function createModule(options: FlektorModuleOptions): DynamicModule {
  return {
    module: FlektorModule,
    imports: [DiscoveryModule, ...(options.imports ?? [])],
    providers: [
      { provide: FLEKTOR_OPTIONS, useValue: options },
      { provide: FLEKTOR_RPC_TRANSPORT, useValue: options.transport },
      {
        provide: FLEKTOR_CONTROL_RPC_TRANSPORT,
        useValue: options.controlTransport ?? options.transport,
      },
      ...createClientProviders(),
      ...createPortProviders(options),
      ...createInfrastructureProviders(),
      ...createRuntimeProviders(),
    ],
    exports: [
      FLEKTOR_RPC_TRANSPORT,
      ...RPC_CLIENTS,
      FlektorRegistry,
      FlektorPortManager,
      FlektorPortBridgeHandler,
      FlektorRuntimeConfigService,
      FlektorRuntimeService,
    ],
  };
}

function createAsyncModule(options: FlektorModuleAsyncOptions): DynamicModule {
  return {
    module: FlektorModule,
    imports: [DiscoveryModule, ...(options.imports ?? [])],
    providers: [
      {
        provide: FLEKTOR_OPTIONS,
        useFactory: options.useFactory,
        inject: options.inject ?? [],
      },
      {
        provide: FLEKTOR_RPC_TRANSPORT,
        inject: [FLEKTOR_OPTIONS],
        useFactory: (value: FlektorModuleOptions) => value.transport,
      },
      {
        provide: FLEKTOR_CONTROL_RPC_TRANSPORT,
        inject: [FLEKTOR_OPTIONS],
        useFactory: (value: FlektorModuleOptions) =>
          value.controlTransport ?? value.transport,
      },
      ...createClientProviders(),
      ...createAsyncPortProviders(),
      ...createInfrastructureProviders(),
      ...createRuntimeProviders(),
    ],
    exports: [
      FLEKTOR_RPC_TRANSPORT,
      ...RPC_CLIENTS,
      FlektorRegistry,
      FlektorPortManager,
      FlektorPortBridgeHandler,
      FlektorRuntimeConfigService,
      FlektorRuntimeService,
    ],
  };
}

function createClientProviders(): Provider[] {
  return RPC_CLIENTS.map((client) => {
    const control = client === FlektorControlClient;
    return {
      provide: client,
      inject: [control ? FLEKTOR_CONTROL_RPC_TRANSPORT : FLEKTOR_RPC_TRANSPORT],
      useFactory: (transport?: RpcTransport) =>
        transport ? new client(transport) : undefined,
    };
  });
}

function createInfrastructureProviders(): Provider[] {
  return [
    {
      provide: FlektorPortManager,
      inject: [ModuleRef, FLEKTOR_OPTIONS],
      useFactory: (
        moduleRef: ModuleRef,
        options: FlektorModuleOptions | undefined,
      ) => new FlektorPortManager(moduleRef, options),
    },
    {
      provide: FlektorPortBridgeHandler,
      inject: [FlektorPortManager, FLEKTOR_OPTIONS],
      useFactory: (ports: FlektorPortManager, options: FlektorModuleOptions) =>
        new FlektorPortBridgeHandler(ports, options),
    },
    {
      provide: FlektorDiscoveryService,
      inject: [DiscoveryService],
      useFactory: (discovery: DiscoveryService) =>
        new FlektorDiscoveryService(discovery),
    },
    {
      provide: FLEKTOR_OPERATOR_CONTEXT_FACTORY,
      inject: [FLEKTOR_OPTIONS, FlektorPortManager],
      useFactory: (
        options: FlektorModuleOptions,
        portManager: FlektorPortManager,
      ) => new FlektorOperatorContextFactory(options, portManager),
    },
    {
      provide: FlektorRegistry,
      inject: [FLEKTOR_OPERATOR_CONTEXT_FACTORY],
      useFactory: (operatorContextFactory: FlektorOperatorContextFactory) =>
        new FlektorRegistry(operatorContextFactory),
    },
  ];
}

function createRuntimeProviders(): Provider[] {
  return [
    {
      provide: FlektorRuntimeConfigService,
      inject: [FLEKTOR_OPTIONS],
      useFactory: (options: FlektorModuleOptions) =>
        new FlektorRuntimeConfigService(options),
    },
    {
      provide: FlektorRuntimeService,
      inject: [
        FlektorRegistry,
        FlektorEngineClient,
        FlektorControlClient,
        FlektorDiscoveryService,
        FLEKTOR_OPTIONS,
        FlektorPortManager,
      ],
      useFactory: (
        registry: FlektorRegistry,
        engine: FlektorEngineClient | undefined,
        client: FlektorControlClient | undefined,
        discovery: FlektorDiscoveryService | undefined,
        options: FlektorModuleOptions,
        portManager: FlektorPortManager | undefined,
      ) =>
        new FlektorRuntimeService(
          registry,
          engine,
          client,
          discovery,
          options,
          portManager,
        ),
    },
  ];
}

function toModuleOptions(
  options: FlektorRemoteModuleOptions,
): FlektorModuleOptions {
  const {
    baseUrl,
    timeoutMs,
    httpVersion,
    transport,
    queue,
    workerId,
    worker,
    authorizationToken,
    controlBaseUrl,
    controlTransport,
    controlHttpVersion,
    ...moduleOptions
  } = options;
  const resolvedWorkerId =
    workerId ?? process.env.FLEKTOR_WORKER_ID ?? defaultWorkerId;
  const resolvedQueue =
    queue ?? process.env.FLEKTOR_WORKER_QUEUE ?? defaultQueue;

  return {
    ...moduleOptions,
    ...(authorizationToken === undefined ? {} : { authorizationToken }),
    ...(controlTransport === undefined && controlBaseUrl === undefined
      ? {}
      : {
          controlTransport:
            controlTransport ??
            createRemoteTransport({
              baseUrl: controlBaseUrl,
              timeoutMs,
              httpVersion: controlHttpVersion ?? '1.1',
              authorizationToken,
            }),
        }),
    transport:
      transport ??
      createRemoteTransport({
        baseUrl,
        timeoutMs,
        httpVersion,
        authorizationToken,
      }),
    workerId: resolvedWorkerId,
    worker: {
      ...(worker ?? {}),
      ...(worker?.workerId === undefined ? { workerId: resolvedWorkerId } : {}),
      ...(worker?.queues === undefined ? { queues: [resolvedQueue] } : {}),
    },
  };
}

function toModuleValueOptions(
  options: FlektorRemoteModuleValueOptions,
): FlektorModuleValueOptions {
  const {
    baseUrl,
    timeoutMs,
    httpVersion,
    transport,
    queue,
    workerId,
    worker,
    authorizationToken,
    controlBaseUrl,
    controlTransport,
    controlHttpVersion,
    ...moduleOptions
  } = options;
  const resolvedWorkerId =
    workerId ?? process.env.FLEKTOR_WORKER_ID ?? defaultWorkerId;
  const resolvedQueue =
    queue ?? process.env.FLEKTOR_WORKER_QUEUE ?? defaultQueue;

  return {
    ...moduleOptions,
    ...(authorizationToken === undefined ? {} : { authorizationToken }),
    ...(controlTransport === undefined && controlBaseUrl === undefined
      ? {}
      : {
          controlTransport:
            controlTransport ??
            createRemoteTransport({
              baseUrl: controlBaseUrl,
              timeoutMs,
              httpVersion: controlHttpVersion ?? '1.1',
              authorizationToken,
            }),
        }),
    transport:
      transport ??
      createRemoteTransport({
        baseUrl,
        timeoutMs,
        httpVersion,
        authorizationToken,
      }),
    workerId: resolvedWorkerId,
    worker: {
      ...(worker ?? {}),
      ...(worker?.workerId === undefined ? { workerId: resolvedWorkerId } : {}),
      ...(worker?.queues === undefined ? { queues: [resolvedQueue] } : {}),
    },
  };
}

function createRemoteTransport(options: {
  readonly baseUrl: string | undefined;
  readonly timeoutMs: number | undefined;
  readonly httpVersion: '1.1' | '2' | undefined;
  readonly authorizationToken: string | undefined;
}): RpcTransport {
  const baseUrl =
    options.baseUrl ?? process.env.FLEKTOR_RPC_BASE_URL ?? defaultBaseUrl;
  return new ConnectRpcTransport({
    baseUrl,
    httpVersion: options.httpVersion ?? '2',
    defaultTimeoutMs: resolveTimeout(options.timeoutMs),
    ...(options.authorizationToken === undefined
      ? {}
      : { authorizationToken: options.authorizationToken }),
  });
}

function resolveTimeout(value?: number): number {
  const configured =
    value ?? Number(process.env.FLEKTOR_RPC_TIMEOUT_MS ?? defaultTimeoutMs);
  return Number.isFinite(configured) && configured > 0
    ? configured
    : defaultTimeoutMs;
}
