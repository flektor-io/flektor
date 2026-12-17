import type {
  FlektorManagedResource,
  HealthReport,
  LifecycleContext,
  PortReadiness,
  RequiredCapability,
} from '@flektor-io/contracts';
import { FlektorPortError, normalizePortError } from '@flektor-io/contracts';
import { invokeWithDeadline } from './invocation.js';
import { assertPortImplementation } from './validation.js';

export type ManagedPortEntry = {
  readonly name: string;
  readonly provider: unknown;
  readonly required?: boolean;
  readonly capabilities?: readonly RequiredCapability[];
};

export class PortLifecycleManager {
  private phase: PortReadiness['phase'] = 'created';
  private readonly reports: Record<string, HealthReport> = {};
  private readonly errors: string[] = [];
  private readonly connected: ManagedPortEntry[] = [];

  constructor(
    private readonly entries: readonly ManagedPortEntry[],
    private readonly healthTimeoutMs = 5000,
  ) {}

  async start(): Promise<PortReadiness> {
    if (this.phase === 'ready') return this.readiness();
    if (this.phase === 'closed') throw new Error('Port lifecycle is closed');
    this.phase = 'connecting';
    this.errors.length = 0;
    try {
      for (const entry of this.entries) {
        if (!entry.provider) {
          if (entry.required)
            throw new FlektorPortError({
              code: 'PORT_REQUIRED',
              message: `Required port is not configured: ${entry.name}`,
              kind: 'terminal',
              terminal: true,
            });
          continue;
        }
        assertPortImplementation(
          entry.name,
          entry.provider,
          entry.capabilities ?? [],
        );
        const resource = asResource(entry.provider);
        if (resource?.connect) {
          await invokeWithDeadline(
            () => resource.connect?.(this.context()),
            this.callContext(),
          );
        }
        this.connected.push(entry);
      }
      await this.checkHealth();
      this.phase = 'ready';
      return this.readiness();
    } catch (error) {
      this.errors.push(normalizePortError(error).message);
      await this.disconnectConnected();
      this.phase = 'created';
      throw error;
    }
  }

  async stop(timeoutMs = 5000): Promise<void> {
    if (this.phase === 'closed') return;
    this.phase = 'draining';
    await this.disconnectConnected(timeoutMs);
    this.phase = 'closed';
  }

  async refreshHealth(): Promise<PortReadiness> {
    await this.checkHealth();
    return this.readiness();
  }

  readiness(): PortReadiness {
    return {
      ready:
        this.phase === 'ready' &&
        this.errors.length === 0 &&
        this.entries
          .filter((entry) => entry.required)
          .every((entry) => this.reports[entry.name]?.ok === true),
      phase: this.phase,
      reports: { ...this.reports },
      errors: [...this.errors],
    };
  }

  private async checkHealth(): Promise<void> {
    for (const entry of this.entries) {
      if (!entry.provider) continue;
      const resource = asResource(entry.provider);
      if (!resource?.health) {
        this.reports[entry.name] = {
          status: 'healthy',
          ok: true,
          provider: entry.name,
        };
        continue;
      }
      try {
        const report = await invokeWithDeadline(
          () => resource.health?.(this.context()),
          this.callContext(),
        );
        const health = report ?? {
          status: 'unknown',
          ok: false,
          provider: entry.name,
        };
        this.reports[entry.name] = health;
        if (entry.required && !health.ok)
          throw new FlektorPortError({
            code: 'PORT_UNHEALTHY',
            message: `Required port is unhealthy: ${entry.name}`,
            kind: 'unavailable',
            retryable: true,
          });
      } catch (error) {
        const normalized = normalizePortError(error);
        this.reports[entry.name] = {
          status: normalized.kind === 'timeout' ? 'stale' : 'unavailable',
          ok: false,
          provider: entry.name,
          reason: normalized.message,
        };
        if (entry.required) throw error;
      }
    }
  }

  private async disconnectConnected(
    timeoutMs = this.healthTimeoutMs,
  ): Promise<void> {
    for (const entry of [...this.connected].reverse()) {
      const resource = asResource(entry.provider);
      if (!resource?.disconnect) continue;
      try {
        await invokeWithDeadline(
          () => resource.disconnect?.(this.context()),
          this.callContext(timeoutMs),
        );
      } catch (error) {
        this.errors.push(normalizePortError(error).message);
      }
    }
    this.connected.length = 0;
  }

  private context(): LifecycleContext {
    return {
      signal: new AbortController().signal,
      deadlineAt: Date.now() + this.healthTimeoutMs,
    };
  }

  private callContext(timeoutMs = this.healthTimeoutMs) {
    return {
      requestId: `lifecycle:${Date.now()}`,
      attempt: 1,
      signal: new AbortController().signal,
      deadlineAt: Date.now() + timeoutMs,
    };
  }
}

function asResource(provider: unknown): FlektorManagedResource | undefined {
  return provider && typeof provider === 'object'
    ? (provider as FlektorManagedResource)
    : undefined;
}
