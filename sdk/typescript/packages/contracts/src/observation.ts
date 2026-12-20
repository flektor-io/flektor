import type { HealthReport } from './capabilities.js';
import type { MaybePromise, PortCallContext } from './common.js';

export type QueueState = 'ready' | 'delayed' | 'claimed';

export type QueueMetric<T> = {
  readonly supported: boolean;
  readonly value?: T;
};

export type QueueStateObservation = {
  readonly state: QueueState;
  readonly depth: number;
  readonly bytes: QueueMetric<number>;
  readonly oldestAgeSeconds: QueueMetric<number>;
};

export type QueueObservationSnapshot = {
  readonly queue: string;
  readonly provider: string;
  readonly observedAt: number;
  readonly freshnessSeconds: number;
  readonly states: readonly QueueStateObservation[];
  readonly health: HealthReport;
  readonly labels: Readonly<Record<string, string>>;
};

export interface QueueObservationPort {
  observeQueue(
    context: PortCallContext,
    queue: string,
  ): MaybePromise<QueueObservationSnapshot>;
  deepHealth(
    context: PortCallContext,
    queue: string,
  ): MaybePromise<HealthReport>;
}
