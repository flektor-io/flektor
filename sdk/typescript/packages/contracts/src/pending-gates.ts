import type { ExecutionRef } from './execution.js';
import type { TimestampMs } from './common.js';

export type PendingGateScope = {
  readonly namespace: string;
  readonly environment: string;
};

export type PendingGate = {
  readonly gateId: string;
  readonly execution: ExecutionRef;
  readonly scope: PendingGateScope;
  readonly state: 'held' | 'released';
  readonly reason: string;
  readonly revision: number;
  readonly createdAt: TimestampMs;
  readonly releasedAt?: TimestampMs;
};

export type PendingGateReceipt = {
  readonly gate: PendingGate;
  readonly duplicate: boolean;
};

export type PendingGateHoldRequest = {
  readonly execution: ExecutionRef;
  readonly scope: PendingGateScope;
  readonly gateId: string;
  readonly reason: string;
  readonly expectedRevision: number;
  readonly idempotencyKey: string;
  readonly now: TimestampMs;
};

export type PendingGateReleaseRequest = {
  readonly execution: ExecutionRef;
  readonly scope: PendingGateScope;
  readonly gateId: string;
  readonly expectedRevision: number;
  readonly idempotencyKey: string;
  readonly now: TimestampMs;
};
