import type { WasmError } from './types.js';
import { redactErrorText } from '@flektor-io/core';

export class WasmVmError extends Error {
  readonly error: WasmError;
  readonly code: string;
  readonly scope: string | undefined;
  readonly category: string | undefined;
  readonly retryable: boolean | undefined;
  readonly terminal: boolean | undefined;
  readonly pausable: boolean | undefined;
  readonly contractVersion: string | undefined;
  readonly phase: string | undefined;
  readonly node: string | undefined;
  readonly correlationId: string | undefined;
  readonly origin: WasmError['origin'];
  readonly details: WasmError['details'];

  constructor(error: WasmError, cause?: unknown) {
    super(
      redactErrorText(error.message),
      cause === undefined ? undefined : { cause },
    );
    this.name = 'WasmVmError';
    this.error = error;
    this.code = error.code;
    this.scope = error.scope;
    this.category = error.category;
    this.retryable = error.retryable;
    this.terminal = error.terminal;
    this.pausable = error.pausable;
    this.contractVersion = error.contractVersion;
    this.phase = error.phase;
    this.node = error.node;
    this.correlationId = error.correlationId;
    this.origin = error.origin;
    this.details = error.details;
  }
}
