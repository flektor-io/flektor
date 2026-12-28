import type { HealthReport } from './capabilities.js';
import type {
  HealthContext,
  LifecycleContext,
  MaybePromise,
} from './common.js';

export interface FlektorManagedResource {
  connect?(context: LifecycleContext): MaybePromise<void>;
  disconnect?(context: LifecycleContext): MaybePromise<void>;
  health?(context: HealthContext): MaybePromise<HealthReport>;
}

export type PortReadiness = {
  readonly ready: boolean;
  readonly phase: 'created' | 'connecting' | 'ready' | 'draining' | 'closed';
  readonly reports: Readonly<Record<string, HealthReport>>;
  readonly errors: readonly string[];
};
