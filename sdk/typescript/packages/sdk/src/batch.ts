import type {
  ApplyBatchRequest,
  BatchCommandReceipt,
  BatchControlRequest,
  GetBatchRequest,
  GetBatchResponse,
  PreviewBatchRequest,
  PreviewBatchResponse,
  Scope,
} from '@flektor-io/client';
import type { Worker } from './runtime-api.js';

export class BatchOperations {
  constructor(private readonly runtime: Worker) {}

  preview(
    request: Omit<PreviewBatchRequest, 'scope'> & {
      readonly scope?: Scope;
    },
  ): Promise<PreviewBatchResponse> {
    return this.runtime.previewBatch(request);
  }

  apply(
    request: Omit<ApplyBatchRequest, 'scope'> & {
      readonly scope?: Scope;
    },
  ): Promise<BatchCommandReceipt> {
    return this.runtime.applyBatch(request);
  }

  get(
    request: Omit<GetBatchRequest, 'scope'> & {
      readonly scope?: Scope;
    },
  ): Promise<GetBatchResponse> {
    return this.runtime.getBatch(request);
  }

  pause(
    request: Omit<BatchControlRequest, 'scope'> & {
      readonly scope?: Scope;
    },
  ): Promise<BatchCommandReceipt> {
    return this.runtime.pauseBatch(request);
  }

  resume(
    request: Omit<BatchControlRequest, 'scope'> & {
      readonly scope?: Scope;
    },
  ): Promise<BatchCommandReceipt> {
    return this.runtime.resumeBatch(request);
  }

  cancel(
    request: Omit<BatchControlRequest, 'scope'> & {
      readonly scope?: Scope;
    },
  ): Promise<BatchCommandReceipt> {
    return this.runtime.cancelBatch(request);
  }
}
