import type { Scope } from '@flektor-io/client';

export type WorkflowCircuitBreakerState = 'closed' | 'recovering' | 'open';

export type WorkflowCircuitBreakerSnapshot = {
  readonly state: WorkflowCircuitBreakerState;
  readonly openUntilMs: number | null;
  readonly failures: number;
  readonly successes: number;
};

export type WorkflowCircuitBreakerPrincipal = {
  readonly subject: string;
  readonly kind: 'system' | 'user' | 'service' | 'delegated';
  readonly onBehalfOf?: string;
};

export type WorkflowCircuitBreakerSelector = {
  readonly workflowId: string;
  readonly version: string;
  readonly key?: string;
};

export type WorkflowCircuitBreakerMutation = WorkflowCircuitBreakerSelector & {
  readonly principal: WorkflowCircuitBreakerPrincipal;
};

/** Manual controls for the shared breaker attached to one managed workflow scope. */
export class WorkflowCircuitBreakers {
  constructor(
    private readonly scope: Scope,
    private readonly dispatch: (request: unknown) => Promise<unknown>,
  ) {}

  get(
    selector: WorkflowCircuitBreakerSelector,
  ): Promise<WorkflowCircuitBreakerSnapshot> {
    return this.call('get', selector);
  }

  enable(
    mutation: WorkflowCircuitBreakerMutation,
  ): Promise<WorkflowCircuitBreakerSnapshot> {
    return this.call('enable', mutation);
  }

  partiallyEnable(
    mutation: WorkflowCircuitBreakerMutation,
  ): Promise<WorkflowCircuitBreakerSnapshot> {
    return this.call('partially_enable', mutation);
  }

  disable(
    mutation: WorkflowCircuitBreakerMutation & { readonly untilMs?: number },
  ): Promise<WorkflowCircuitBreakerSnapshot> {
    return this.call('disable', mutation);
  }

  resetFailures(
    mutation: WorkflowCircuitBreakerMutation,
  ): Promise<WorkflowCircuitBreakerSnapshot> {
    return this.call('reset_failures', mutation);
  }

  resetSuccesses(
    mutation: WorkflowCircuitBreakerMutation,
  ): Promise<WorkflowCircuitBreakerSnapshot> {
    return this.call('reset_successes', mutation);
  }

  private async call(
    operation: string,
    values: WorkflowCircuitBreakerSelector | WorkflowCircuitBreakerMutation,
  ): Promise<WorkflowCircuitBreakerSnapshot> {
    return (await this.dispatch({
      operation,
      scope: this.scope,
      ...values,
    })) as WorkflowCircuitBreakerSnapshot;
  }
}
