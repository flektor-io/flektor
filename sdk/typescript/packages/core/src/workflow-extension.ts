import type { JsonObject } from './types/json.js';

/** Generic registration request emitted by an optional workflow module. */
export type WorkflowExtensionRegistration = {
  readonly ownerKey: string;
  readonly methodPath: string;
  readonly request: JsonObject;
};

/** Generic workflow definition supplied by a host mounted workflow module. */
export type WorkflowExtensionDefinition = {
  readonly id: string;
  readonly version: string;
  registrationRequest(context: {
    readonly scope: JsonObject;
    readonly workerId: string;
    readonly requestId: string;
    readonly idempotencyKey: string;
  }): WorkflowExtensionRegistration;
};
