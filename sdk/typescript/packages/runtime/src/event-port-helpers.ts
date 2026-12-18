import { createHash } from 'node:crypto';
import type { ExecutionView, Job, JsonObject } from '@flektor-io/contracts';

export type RustEventIngressRequest = {
  readonly scope: { readonly namespace: string; readonly environment: string };
  readonly event: {
    readonly eventType: string;
    readonly payload: JsonObject;
    readonly eventId: string;
    readonly correlationKey: string;
  };
};

export type RustEventWaitRequest = {
  readonly executionId: string;
  readonly invocationId: string;
  readonly nodeId: string;
  readonly node: JsonObject;
  readonly eventName: string;
  readonly correlationKey: string;
};

export const CANCEL_ON_MARKER = '__flektor_cancel_on';
export const CANCEL_ON_MATCH_MARKER = '__flektor_cancel_on_match';
export const CANCEL_ON_NODE_MARKER = '__flektor_cancel_on_node';

export type RustView = {
  readonly metadata?: {
    readonly namespace?: string;
    readonly environment?: string;
  };
  readonly state?: { readonly subscriptions?: readonly RustSubscription[] };
  readonly generation?: number;
  readonly definition_hash?: string;
};

type RustSubscription = {
  readonly node?: string;
  readonly invocationId?: string;
  readonly kind?: {
    readonly type?: string;
    readonly eventName?: string;
    readonly correlationDigest?: string;
  };
  readonly expiresAt?: string;
  readonly state?: string;
  readonly registration?: {
    readonly waitId?: string;
    readonly kind?: string;
    readonly nodeId?: string;
  };
};

export type BufferedEvent = {
  readonly request: RustEventIngressRequest;
  readonly expiresAt: number;
  buffered: boolean;
};

export type StoredWake = {
  readonly job: Job;
  state: 'pending' | 'leased' | 'delivered';
  leasedUntil?: number;
};

export type RegisteredWait = RustEventWaitRequest & { readonly waitId: string };

export function matchingWakes(
  view: ExecutionView,
  request: RustEventIngressRequest,
  now: number,
  waits: ReadonlyMap<string, RegisteredWait>,
): Array<{
  view: ExecutionView;
  invocationId: string;
  waitId: string;
  node: JsonObject;
}> {
  const raw = rustView(view);
  const scope = viewScope(view);
  if (
    scope.namespace !== request.scope.namespace ||
    scope.environment !== request.scope.environment
  )
    return [];
  return (raw.state?.subscriptions ?? []).flatMap((subscription) => {
    const expiry =
      subscription.expiresAt === undefined
        ? undefined
        : Date.parse(subscription.expiresAt);
    if (subscription.state !== 'pending' && subscription.state !== 'enqueued')
      return [];
    if (expiry !== undefined && Number.isFinite(expiry) && expiry <= now)
      return [];
    if (
      subscription.kind?.type !== 'event' ||
      subscription.kind.eventName !== request.event.eventType ||
      (subscription.kind.correlationDigest !== '*' &&
        subscription.kind.correlationDigest !==
          correlationDigest(request.event.correlationKey))
    )
      return [];
    const invocationId = subscription.invocationId;
    const nodeId = subscription.node;
    if (!invocationId || !nodeId) return [];
    const registered = waits.get(
      waitKey(view.execution.executionId, invocationId),
    );
    const cancelOn = subscription.registration?.kind === 'cancel_on';
    const node = registered?.node ?? {
      id: cancelOn ? (subscription.registration?.nodeId ?? nodeId) : nodeId,
      operation: 'mapping',
      input: cancelOn ? { [CANCEL_ON_MARKER]: true } : {},
    };
    return [
      {
        view,
        invocationId,
        waitId: subscription.registration?.waitId ?? invocationId,
        node,
      },
    ];
  });
}

export function wakeJob(
  request: RustEventIngressRequest,
  view: ExecutionView,
  node: JsonObject,
  invocationId: string,
  deliveryId: string,
  now: number,
  cancelOn = false,
): Job {
  const raw = rustView(view);
  const correlation = correlationDigest(request.event.correlationKey);
  return {
    id: deliveryId,
    queue: 'default',
    payload: {
      schema_version: 1,
      execution: { ...view.execution } as JsonObject,
      invocation_id: invocationId,
      namespace: request.scope.namespace,
      environment: request.scope.environment,
      enqueued_at: new Date(now).toISOString(),
      generation: raw.generation ?? 0,
      definition_hash: raw.definition_hash ?? '',
      transition_id: deliveryId,
      node,
      kind: {
        type: cancelOn ? 'cancel_on' : 'wake',
        ...(cancelOn ? {} : { reason: 'event' }),
        payload: {
          eventName: request.event.eventType,
          correlationDigest: correlation,
          event: request.event.payload,
        },
      },
    },
  };
}

export function rustView(view: ExecutionView): RustView {
  const candidate = view.data.__flektorRustView;
  return candidate && typeof candidate === 'object' && !Array.isArray(candidate)
    ? (candidate as RustView)
    : {};
}

export function viewScope(view: ExecutionView): {
  namespace: string;
  environment: string;
} {
  const raw = rustView(view);
  return {
    namespace: raw.metadata?.namespace ?? 'default',
    environment: raw.metadata?.environment ?? 'default',
  };
}

export function eventKey(request: RustEventIngressRequest): string {
  return `${request.scope.namespace}\0${request.scope.environment}\0${request.event.eventId}`;
}

export function waitKey(executionId: string, invocationId: string): string {
  return `${executionId}\0${invocationId}`;
}

export function deliveryIdFor(
  request: RustEventIngressRequest,
  executionId: string,
  invocationId: string,
  waitId: string,
): string {
  const value = [
    request.scope.namespace,
    request.scope.environment,
    request.event.eventId,
    executionId,
    invocationId,
    waitId,
  ].join('\0');
  return `event-wake-${createHash('sha256').update(value).digest('hex')}`;
}

export function correlationDigest(value: string): string {
  return createHash('sha256').update(value).digest('hex');
}
