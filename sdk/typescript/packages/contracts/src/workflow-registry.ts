import type {
  JsonObject,
  JsonValue,
  MaybePromise,
  PortCallContext,
} from './common.js';

export interface WorkflowRegistryStoreOperations {
  lookupWorkflowForStart?(
    context: PortCallContext,
    scope: JsonObject,
    definitionId: string,
    selector: JsonValue,
  ): MaybePromise<JsonObject | undefined>;
  updateWorkflowTag?(
    context: PortCallContext,
    scope: JsonObject,
    mutation: JsonObject,
  ): MaybePromise<JsonObject>;
  setWorkflowVersionDisabled?(
    context: PortCallContext,
    scope: JsonObject,
    mutation: JsonObject,
  ): MaybePromise<JsonObject>;
  workflowTagHistory?(
    context: PortCallContext,
    scope: JsonObject,
    workflowId: string,
    tag: string,
  ): MaybePromise<readonly JsonObject[]>;
  listWorkflowVersions?(
    context: PortCallContext,
    scope: JsonObject,
    query: JsonObject,
  ): MaybePromise<JsonObject>;
}
