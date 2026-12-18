export type PersistenceCapabilities = {
  readonly atomicCommit?: boolean;
  readonly idempotentCommit?: boolean;
  readonly claims?: boolean;
  readonly eventDelivery?: boolean;
  readonly maintenance?: boolean;
};

export type PortCapabilities = {
  readonly [name: string]: boolean | number | string | undefined;
};

export type RequiredCapability = keyof PersistenceCapabilities;

export type HealthStatus = 'healthy' | 'stale' | 'unavailable' | 'unknown';

export type HealthReport = {
  readonly status: HealthStatus;
  readonly ok: boolean;
  readonly provider?: string;
  readonly latencyMs?: number;
  readonly checkedAt?: number;
  readonly reason?: string;
};
