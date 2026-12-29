import type { RpcTransport, Scope } from '@flektor-io/client';
import type {
  Clock,
  EventPort,
  ExecutionStore,
  JobConsumer,
  JobControl,
  JobQueue,
  LogPolicy,
  LogSink,
  MetricsSink,
  QueueObservationPort,
  RequiredCapability,
  RuntimeConfigProvider,
  RuntimeConfigReloadOptions,
  RuntimeConfigSnapshot,
  RuntimeConfigValues,
  RuntimeEventSink,
  SecurityOptions,
  SecretProvider,
  StateStorePort,
  WorkloadRegistry,
} from '@flektor-io/contracts';
import type {
  FlektorPortName,
  NodeRole,
  NodeOwnership,
} from '@flektor-io/contracts';
import type {
  DynamicModule,
  InjectionToken,
  Provider,
  Type,
} from '@nestjs/common';
import { ModuleRef } from '@nestjs/core';
import {
  createLogPolicyProviders,
  createLogSinkProviders,
  resolveAsyncBinding,
} from './binding-providers.js';
import {
  FLEKTOR_LOG_POLICY,
  FLEKTOR_LOG_SINKS,
  FLEKTOR_OPTIONS,
  FLEKTOR_PORT_TOKENS,
} from './tokens.js';
import type { FlektorWorkerOptions } from './worker.js';

export type PortBinding<T> =
  | { readonly useClass: Type<T> }
  | { readonly useExisting: InjectionToken<T> }
  | {
      readonly useFactory: (...args: never[]) => T | Promise<T>;
      readonly inject?: InjectionToken[];
    };

export type FlektorObservabilityOptions = {
  readonly logSink?: PortBinding<LogSink>;
  readonly metricsSink?: PortBinding<MetricsSink>;
  readonly runtimeEventSink?: PortBinding<RuntimeEventSink>;
  readonly logs?: {
    readonly policy?: LogPolicy | PortBinding<LogPolicy>;
    readonly sinks?: readonly (PortBinding<LogSink> & {
      readonly policy?: LogPolicy;
    })[];
  };
};

export type LogSinkBinding = PortBinding<LogSink> & {
  readonly policy?: LogPolicy;
};

export type FlektorLifecycleOptions = {
  readonly mode?: 'durable';
  readonly healthTimeoutMs?: number;
  readonly shutdownTimeoutMs?: number;
  readonly requiredCapabilities?: readonly RequiredCapability[];
};

export type FlektorModuleOptions = {
  readonly role?: NodeRole;
  readonly execution?: 'remote';
  readonly ownership?: NodeOwnership;
  readonly portBridgeUrl?: string;
  readonly portBridgeTimeoutMs?: number;
  readonly authorizationToken?: string;
  readonly controlBaseUrl?: string;
  readonly controlTransport?: RpcTransport;
  readonly workloads?: WorkloadRegistry;
  readonly security?: SecurityOptions;
  readonly imports?: DynamicModule['imports'];
  readonly transport?: RpcTransport;
  readonly autoSync?: boolean;
  readonly scope?: Scope;
  readonly workerId?: string;
  readonly worker?: FlektorWorkerOptions;
  readonly runtimeConfig?:
    | RuntimeConfigValues
    | RuntimeConfigSnapshot
    | RuntimeConfigProvider;
  readonly runtimeConfigReload?: RuntimeConfigReloadOptions;
  readonly executionStore?: PortBinding<ExecutionStore>;
  readonly stateStore?: PortBinding<StateStorePort>;
  readonly jobQueue?: PortBinding<JobQueue>;
  readonly jobConsumer?: PortBinding<JobConsumer>;
  readonly jobControl?: PortBinding<JobControl>;
  readonly eventPort?: PortBinding<EventPort>;
  readonly logSink?: PortBinding<LogSink>;
  readonly metricsSink?: PortBinding<MetricsSink>;
  readonly runtimeEventSink?: PortBinding<RuntimeEventSink>;
  readonly queueObservation?: PortBinding<QueueObservationPort>;
  readonly secretProvider?: PortBinding<SecretProvider>;
  readonly clock?: PortBinding<Clock>;
  readonly observability?: FlektorObservabilityOptions;
  readonly lifecycle?: FlektorLifecycleOptions;
  readonly ports?: Partial<
    Readonly<Record<FlektorPortName, PortBinding<unknown> | object>>
  >;
};

export type FlektorRemoteModuleOptions = Omit<
  FlektorModuleOptions,
  'transport'
> & {
  readonly baseUrl?: string;
  readonly timeoutMs?: number;
  readonly httpVersion?: '1.1' | '2';
  readonly controlHttpVersion?: '1.1' | '2';
  readonly transport?: RpcTransport;
  readonly queue?: string;
  readonly authorizationToken?: string;
};

export type FlektorModuleValueOptions = Omit<
  FlektorModuleOptions,
  | 'executionStore'
  | 'stateStore'
  | 'jobQueue'
  | 'jobConsumer'
  | 'jobControl'
  | 'eventPort'
  | 'logSink'
  | 'metricsSink'
  | 'runtimeEventSink'
  | 'queueObservation'
  | 'secretProvider'
  | 'clock'
  | 'observability'
  | 'ports'
> & {
  readonly role?: NodeRole;
  readonly execution?: 'remote';
  readonly ownership?: NodeOwnership;
  readonly executionStore?: ExecutionStore | PortBinding<ExecutionStore>;
  readonly stateStore?: StateStorePort | PortBinding<StateStorePort>;
  readonly jobQueue?: JobQueue | PortBinding<JobQueue>;
  readonly jobConsumer?: JobConsumer | PortBinding<JobConsumer>;
  readonly jobControl?: JobControl | PortBinding<JobControl>;
  readonly eventPort?: EventPort | PortBinding<EventPort>;
  readonly logSink?: LogSink | PortBinding<LogSink>;
  readonly metricsSink?: MetricsSink | PortBinding<MetricsSink>;
  readonly runtimeEventSink?: RuntimeEventSink | PortBinding<RuntimeEventSink>;
  readonly queueObservation?:
    | QueueObservationPort
    | PortBinding<QueueObservationPort>;
  readonly secretProvider?: SecretProvider | PortBinding<SecretProvider>;
  readonly clock?: Clock | PortBinding<Clock>;
  readonly observability?: {
    readonly logSink?: LogSink | PortBinding<LogSink>;
    readonly metricsSink?: MetricsSink | PortBinding<MetricsSink>;
    readonly runtimeEventSink?:
      | RuntimeEventSink
      | PortBinding<RuntimeEventSink>;
    readonly logs?: {
      readonly policy?: LogPolicy | PortBinding<LogPolicy>;
      readonly sinks?: readonly (PortBinding<LogSink> & {
        readonly policy?: LogPolicy;
      })[];
    };
  };
  readonly ports?: Partial<
    Readonly<Record<FlektorPortName, unknown | PortBinding<unknown>>>
  >;
};

export type FlektorRemoteModuleValueOptions = Omit<
  FlektorModuleValueOptions,
  'transport'
> & {
  readonly baseUrl?: string;
  readonly timeoutMs?: number;
  readonly httpVersion?: '1.1' | '2';
  readonly controlHttpVersion?: '1.1' | '2';
  readonly transport?: RpcTransport;
  readonly queue?: string;
  readonly authorizationToken?: string;
};

export type FlektorModuleAsyncOptions = {
  readonly imports?: DynamicModule['imports'];
  readonly inject?: InjectionToken[];
  readonly useFactory: (
    ...args: never[]
  ) => FlektorModuleValueOptions | Promise<FlektorModuleValueOptions>;
};

export type FlektorNodeModuleOptions = FlektorModuleOptions & {
  readonly role: NodeRole;
  readonly execution: 'remote';
};

export type FlektorNodeModuleValueOptions = FlektorModuleValueOptions & {
  readonly role?: NodeRole;
  readonly execution?: 'remote';
};

export type FlektorNodeModuleAsyncOptions = {
  readonly role: NodeRole;
  readonly execution: 'remote';
  readonly imports?: DynamicModule['imports'];
  readonly inject?: InjectionToken[];
  readonly useFactory: (
    ...args: never[]
  ) => FlektorNodeModuleValueOptions | Promise<FlektorNodeModuleValueOptions>;
};

export type FlektorRemoteModuleAsyncOptions = {
  readonly imports?: DynamicModule['imports'];
  readonly inject?: InjectionToken[];
  readonly useFactory: (
    ...args: never[]
  ) =>
    | FlektorRemoteModuleValueOptions
    | Promise<FlektorRemoteModuleValueOptions>;
};

type BindingEntry = {
  readonly name: keyof typeof FLEKTOR_PORT_TOKENS;
  readonly binding: PortBinding<unknown> | object | undefined;
};

export function createPortProviders(options: FlektorModuleOptions): Provider[] {
  const entries: BindingEntry[] = [
    { name: 'executionStore', binding: options.executionStore },
    { name: 'stateStore', binding: options.stateStore },
    { name: 'jobQueue', binding: options.jobQueue },
    { name: 'jobConsumer', binding: options.jobConsumer },
    { name: 'jobControl', binding: options.jobControl },
    { name: 'eventPort', binding: options.eventPort },
    {
      name: 'logSink',
      binding: options.logSink ?? options.observability?.logSink,
    },
    {
      name: 'metricsSink',
      binding: options.metricsSink ?? options.observability?.metricsSink,
    },
    {
      name: 'runtimeEventSink',
      binding:
        options.runtimeEventSink ?? options.observability?.runtimeEventSink,
    },
    { name: 'queueObservation', binding: options.queueObservation },
    { name: 'secretProvider', binding: options.secretProvider },
    { name: 'clock', binding: options.clock },
    ...Object.entries(options.ports ?? {}).map(([name, binding]) => ({
      name: name as keyof typeof FLEKTOR_PORT_TOKENS,
      binding: binding as PortBinding<unknown> | object,
    })),
  ];
  const uniqueEntries = [
    ...new Map(entries.map((entry) => [entry.name, entry])).values(),
  ];
  const providers = uniqueEntries.flatMap<Provider>(({ name, binding }) => {
    if (!binding) return [];
    const token = FLEKTOR_PORT_TOKENS[name];
    if (!isPortBinding(binding)) return [{ provide: token, useValue: binding }];
    if ('useClass' in binding) {
      const providers: Provider[] = [
        binding.useClass,
        { provide: token, useExisting: binding.useClass },
      ];
      return providers;
    }
    if ('useFactory' in binding)
      return [
        {
          provide: token,
          useFactory: binding.useFactory,
          inject: binding.inject ?? [],
        },
      ];
    return [{ provide: token, useExisting: binding.useExisting }];
  });
  return [
    ...providers,
    ...createLogPolicyProviders(options.observability?.logs?.policy),
    ...createLogSinkProviders(options.observability?.logs?.sinks),
  ];
}

export function createAsyncPortProviders(): Provider[] {
  const entries: Array<{
    readonly name: keyof typeof FLEKTOR_PORT_TOKENS;
    readonly read: (options: FlektorModuleValueOptions) => unknown;
  }> = [
    { name: 'executionStore', read: (options) => options.executionStore },
    { name: 'stateStore', read: (options) => options.stateStore },
    { name: 'jobQueue', read: (options) => options.jobQueue },
    { name: 'jobConsumer', read: (options) => options.jobConsumer },
    { name: 'jobControl', read: (options) => options.jobControl },
    { name: 'eventPort', read: (options) => options.eventPort },
    {
      name: 'logSink',
      read: (options) => options.logSink ?? options.observability?.logSink,
    },
    {
      name: 'metricsSink',
      read: (options) =>
        options.metricsSink ?? options.observability?.metricsSink,
    },
    {
      name: 'runtimeEventSink',
      read: (options) =>
        options.runtimeEventSink ?? options.observability?.runtimeEventSink,
    },
    { name: 'queueObservation', read: (options) => options.queueObservation },
    { name: 'secretProvider', read: (options) => options.secretProvider },
    { name: 'clock', read: (options) => options.clock },
    ...Object.keys(FLEKTOR_PORT_TOKENS)
      .filter((name) => !CORE_PORT_NAMES.includes(name as CorePortName))
      .map((name) => ({
        name: name as keyof typeof FLEKTOR_PORT_TOKENS,
        read: (options: FlektorModuleValueOptions) =>
          options.ports?.[name as FlektorPortName],
      })),
  ];
  const uniqueEntries = [
    ...new Map(entries.map((entry) => [entry.name, entry])).values(),
  ];
  return [
    ...uniqueEntries.map(({ name, read }) => ({
      provide: FLEKTOR_PORT_TOKENS[name],
      inject: [FLEKTOR_OPTIONS, ModuleRef],
      useFactory: (options: FlektorModuleValueOptions, moduleRef: ModuleRef) =>
        resolveAsyncBinding(read(options), moduleRef),
    })),
    {
      provide: FLEKTOR_LOG_POLICY,
      inject: [FLEKTOR_OPTIONS, ModuleRef],
      useFactory: (options: FlektorModuleValueOptions, moduleRef: ModuleRef) =>
        resolveAsyncBinding(options.observability?.logs?.policy, moduleRef),
    },
    {
      provide: FLEKTOR_LOG_SINKS,
      inject: [FLEKTOR_OPTIONS, ModuleRef],
      useFactory: async (
        options: FlektorModuleValueOptions,
        moduleRef: ModuleRef,
      ) =>
        Promise.all(
          (options.observability?.logs?.sinks ?? []).map(async (binding) => ({
            sink: (await resolveAsyncBinding(binding, moduleRef)) as LogSink,
            policy: binding.policy,
          })),
        ),
    },
  ];
}

export type ConfiguredLogSink = {
  readonly sink: LogSink;
  readonly policy?: LogPolicy;
};

const CORE_PORT_NAMES = [
  'executionStore',
  'stateStore',
  'jobQueue',
  'jobConsumer',
  'jobControl',
  'eventPort',
  'logSink',
  'metricsSink',
  'runtimeEventSink',
  'queueObservation',
  'secretProvider',
  'clock',
] as const;

type CorePortName = (typeof CORE_PORT_NAMES)[number];

function isPortBinding(value: unknown): value is PortBinding<unknown> {
  return (
    typeof value === 'object' &&
    value !== null &&
    ('useClass' in value || 'useExisting' in value || 'useFactory' in value)
  );
}
