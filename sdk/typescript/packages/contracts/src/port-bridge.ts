import type { JsonValue } from './common.js';
import type { FlektorPortError } from './errors.js';
import { PORT_BRIDGE_MAX_BODY_BYTES } from './limits.js';

export type PortBridgeLimits = {
  readonly maxArgumentsBytes?: number;
  readonly maxReplyBytes?: number;
};

export const DEFAULT_PORT_BRIDGE_LIMITS: Required<PortBridgeLimits> = {
  maxArgumentsBytes: PORT_BRIDGE_MAX_BODY_BYTES,
  maxReplyBytes: PORT_BRIDGE_MAX_BODY_BYTES,
};

export type PortWireContext = {
  readonly requestId: string;
  readonly correlationId?: string;
  readonly idempotencyKey?: string;
  readonly attempt: number;
  readonly deadlineAt?: number;
  readonly traceContext?: Readonly<Record<string, string>>;
  readonly principal?: Readonly<Record<string, string>>;
  readonly baggage?: Readonly<Record<string, string>>;
  readonly metadata?: Readonly<Record<string, JsonValue>>;
};

export type PortWireRequest = {
  readonly version: '1';
  readonly callId: string;
  readonly port: string;
  readonly operation: string;
  readonly args: readonly JsonValue[];
  readonly context: PortWireContext;
  readonly metadata?: Readonly<Record<string, string>>;
  readonly signal?: AbortSignal;
};

export type PortWireError = {
  readonly code: string;
  readonly message: string;
  readonly kind: FlektorPortError['kind'];
  readonly retryable: boolean;
  readonly terminal: boolean;
  readonly details?: JsonValue;
  readonly correlationId?: string;
};

export type PortWireReply =
  | { readonly ok: true; readonly payload: unknown }
  | { readonly ok: false; readonly error: PortWireError };

export type PortWireStreamEvent =
  | { readonly type: 'opened'; readonly streamId: string }
  | {
      readonly type: 'item';
      readonly sequence: number;
      readonly payload: unknown;
    }
  | { readonly type: 'completed'; readonly sequence: number }
  | { readonly type: 'error'; readonly error: PortWireError };

export type PortBlobTransferOptions = {
  readonly transferId: string;
  readonly hash: string;
  readonly totalSize: number;
  readonly location?: string;
  readonly contentType?: string;
  readonly schemaVersion?: number;
  readonly chunkSize?: number;
  readonly context?: Omit<PortWireContext, 'requestId'> & {
    readonly requestId?: string;
  };
  readonly signal?: AbortSignal;
};

export type PortBlobUpload = PortBlobTransferOptions & {
  readonly bytes: Uint8Array;
};

export type PortBlobDownload = PortBlobTransferOptions;

export type PortBlobResult = {
  readonly transferId: string;
  readonly hash: string;
  readonly size: number;
  readonly location: string;
  readonly contentType: string;
  readonly schemaVersion: number;
  readonly bytes?: Uint8Array;
};

export interface PortBlobTransport {
  putBlob(request: PortBlobUpload): Promise<PortBlobResult>;
  getBlob(request: PortBlobDownload): Promise<PortBlobResult>;
}

export interface PortBridgeTransport {
  invoke(request: PortWireRequest): Promise<PortWireReply>;
  openStream(request: PortWireRequest): AsyncIterable<PortWireStreamEvent>;
  close(): Promise<void>;
}
