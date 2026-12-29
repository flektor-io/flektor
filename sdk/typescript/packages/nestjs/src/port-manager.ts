import type {
  Clock,
  EventPort,
  ExecutionStore,
  FlektorManagedResource,
  HealthReport,
  JobConsumer,
  JobControl,
  JobQueue,
  LifecycleContext,
  LogSink,
  MetricsSink,
  PortReadiness,
  QueueObservationPort,
  RuntimeEventSink,
  SecretProvider,
  StateStorePort,
} from '@flektor-io/contracts';
import { applyLogPolicy, type LogPolicy } from '@flektor-io/contracts';
import type { ManagedPortEntry } from '@flektor-io/runtime/lifecycle';
import type { PortBridge } from '@flektor-io/runtime/bridge';
import { PortDispatcher } from '@flektor-io/runtime/dispatcher';
import { PortLifecycleManager } from '@flektor-io/runtime/lifecycle';
import type { InjectionToken } from '@nestjs/common';
import { Inject, Injectable } from '@nestjs/common';
import { ModuleRef } from '@nestjs/core';
import type {
  ConfiguredLogSink,
  FlektorModuleOptions,
  PortBinding,
} from './ports.js';
import {
  FLEKTOR_LOG_POLICY,
  FLEKTOR_LOG_SINKS,
  FLEKTOR_OPTIONS,
  FLEKTOR_PORT_TOKENS,
} from './tokens.js';

type PortMap = {
  readonly executionStore?: ExecutionStore;
  readonly stateStore?: StateStorePort;
  readonly jobQueue?: JobQueue;
  readonly jobConsumer?: JobConsumer;
  readonly jobControl?: JobControl;
  readonly eventPort?: EventPort;
  readonly logSink?: LogSink;
  readonly metricsSink?: MetricsSink;
  readonly runtimeEventSink?: RuntimeEventSink;
  readonly queueObservation?: QueueObservationPort;
  readonly secretProvider?: SecretProvider;
  readonly clock?: Clock;
  readonly [name: string]: unknown;
};

@Injectable()
export class FlektorPortManager {
  private lifecycle: PortLifecycleManager | undefined;
  private dispatcher: PortDispatcher | undefined;
  private ports: PortMap = {};
  private readonly moduleRef: ModuleRef;
  private readonly options: FlektorModuleOptions | undefined;

  constructor(
    @Inject(ModuleRef)
    moduleRef: ModuleRef,
    @Inject(FLEKTOR_OPTIONS)
    options: FlektorModuleOptions | undefined,
  ) {
    this.moduleRef = moduleRef;
    this.options = options;
  }

  async onApplicationBootstrap(): Promise<void> {
    await this.start();
  }

  async start(): Promise<void> {
    if (this.lifecycle?.readiness().phase === 'ready') return;
    this.ports = this.resolvePorts();
    const durable = this.isDurableMode();
    const entries: ManagedPortEntry[] = Object.entries(this.ports).map(
      ([name, provider]) => ({
        name,
        provider,
        required:
          durable &&
          (REQUIRED_DURABLE_PORTS as readonly string[]).includes(name),
        ...(name === 'executionStore' &&
        this.options?.lifecycle?.requiredCapabilities
          ? { capabilities: this.options.lifecycle.requiredCapabilities }
          : {}),
      }),
    );
    if (durable)
      for (const name of REQUIRED_DURABLE_PORTS)
        if (!(name in this.ports))
          entries.push({ name, provider: undefined, required: true });
    this.lifecycle = new PortLifecycleManager(
      entries,
      this.options?.lifecycle?.healthTimeoutMs ?? 5000,
    );
    await this.lifecycle.start();
    this.dispatcher = new PortDispatcher(
      new Map(Object.entries(this.ports).filter(([, provider]) => provider)),
    );
  }

  async stop(): Promise<void> {
    const timeoutMs = this.options?.lifecycle?.shutdownTimeoutMs ?? 5000;
    await this.dispatcher?.close(timeoutMs);
    await this.lifecycle?.stop(timeoutMs);
    this.dispatcher = undefined;
  }

  readiness(): PortReadiness {
    return (
      this.lifecycle?.readiness() ?? {
        ready: false,
        phase: 'created' as const,
        reports: {},
        errors: [],
      }
    );
  }

  capabilities(): readonly string[] {
    return Object.keys(this.ports);
  }

  port<T>(name: keyof PortMap): T | undefined {
    return this.ports[name] as T | undefined;
  }

  bridge(): PortBridge {
    if (!this.dispatcher) throw new Error('Flektor ports are not ready');
    return this.dispatcher;
  }

  private resolvePorts(): PortMap {
    const result: Record<string, unknown> = {};
    for (const [name, token] of Object.entries(FLEKTOR_PORT_TOKENS)) {
      const value = this.getOptional(token);
      if (value) result[name] = value;
    }
    const configured = this.getOptional(FLEKTOR_LOG_SINKS) as
      | readonly ConfiguredLogSink[]
      | undefined;
    if (configured?.length)
      result.logSink = new FlektorLogRouter(
        configured,
        (this.getOptional(FLEKTOR_LOG_POLICY) as LogPolicy | undefined) ??
          directLogPolicy(this.options?.observability?.logs?.policy),
      );
    return result as PortMap;
  }

  private getOptional(token: InjectionToken): unknown {
    try {
      return this.moduleRef.get(token, { strict: false });
    } catch {
      return undefined;
    }
  }

  private isDurableMode(): boolean {
    if (this.options?.lifecycle?.mode === 'durable') return true;
    return REQUIRED_DURABLE_PORTS.some(
      (name) => !!this.options && name in this.options,
    );
  }
}

class FlektorLogRouter implements LogSink, FlektorManagedResource {
  constructor(
    private readonly entries: readonly ConfiguredLogSink[],
    private readonly policy?: LogPolicy,
  ) {}

  async connect(context: LifecycleContext): Promise<void> {
    await settleLifecycle(
      this.entries.map(({ sink }) => asResource(sink).connect?.(context)),
    );
  }

  async disconnect(context: LifecycleContext): Promise<void> {
    await settleLifecycle(
      [...this.entries]
        .reverse()
        .map(({ sink }) => asResource(sink).disconnect?.(context)),
    );
  }

  async health(context: LifecycleContext): Promise<HealthReport> {
    const reports = await Promise.all(
      this.entries.map(async ({ sink }) => {
        const health = asResource(sink).health;
        if (!health) return { status: 'healthy' as const, ok: true };
        return (
          (await health.call(sink, context)) ?? {
            status: 'unknown' as const,
            ok: false,
          }
        );
      }),
    );
    const unhealthy = reports.find((report) => !report.ok);
    return unhealthy
      ? { ...unhealthy, provider: 'logSink' }
      : { status: 'healthy', ok: true, provider: 'logSink' };
  }

  async emit(
    context: Parameters<LogSink['emit']>[0],
    record: Parameters<LogSink['emit']>[1],
  ): Promise<void> {
    const deliveries = this.entries.map(async ({ sink, policy }) => {
      const globallyFiltered = this.policy
        ? applyLogPolicy(record, this.policy)
        : record;
      if (!globallyFiltered) return;
      const filtered = applyLogPolicy(
        globallyFiltered,
        policy,
        record.environment === undefined
          ? {}
          : { environment: record.environment },
      );
      if (filtered) await sink.emit(context, filtered);
    });
    await Promise.allSettled(deliveries);
  }
}

function asResource(provider: unknown): FlektorManagedResource {
  return provider as FlektorManagedResource;
}

async function settleLifecycle(
  operations: readonly (PromiseLike<void> | void | undefined)[],
): Promise<void> {
  const results = await Promise.allSettled(operations);
  const failure = results.find(
    (result): result is PromiseRejectedResult => result.status === 'rejected',
  );
  if (failure) throw failure.reason;
}

function directLogPolicy(
  policy: LogPolicy | PortBinding<LogPolicy> | undefined,
): LogPolicy | undefined {
  if (!policy || isPortBinding(policy)) return undefined;
  return policy;
}

function isPortBinding(value: unknown): value is PortBinding<unknown> {
  return (
    typeof value === 'object' &&
    value !== null &&
    ('useClass' in value || 'useExisting' in value || 'useFactory' in value)
  );
}

const REQUIRED_DURABLE_PORTS = [
  'executionStore',
  'jobQueue',
  'jobConsumer',
] as const;
