import type { ExecutionRef } from './execution.js';

export type ControlReceiptIdentity = {
  readonly scope: {
    readonly organizationId: string;
    readonly projectId: string;
    readonly environment: string;
  };
  readonly execution: ExecutionRef;
  readonly commandId: string;
};

export type ControlReceiptClaimRequest = {
  readonly identity: ControlReceiptIdentity;
  readonly fingerprint: string;
  readonly ownerId: string;
  readonly leaseMs: number;
};

export type ControlReceiptClaim = {
  readonly identity: ControlReceiptIdentity;
  readonly fingerprint: string;
  readonly ownerId: string;
  readonly fence: number;
  readonly expiresAt: string;
};

export type ControlReceiptRecord = {
  readonly fingerprint: string;
  readonly receipt: readonly number[];
  readonly appliedRevision?: number;
  readonly appliedAt?: string;
};

export type ControlReceiptClaimOutcome =
  | { readonly status: 'claimed'; readonly claim: ControlReceiptClaim }
  | { readonly status: 'existing'; readonly record: ControlReceiptRecord }
  | { readonly status: 'conflict'; readonly fingerprint: string }
  | {
      readonly status: 'in_progress';
      readonly fingerprint: string;
      readonly expiresAt: string;
    };

export type ControlReceiptCommit = {
  readonly claim: ControlReceiptClaim;
  readonly receiptTemplate: readonly number[];
};
