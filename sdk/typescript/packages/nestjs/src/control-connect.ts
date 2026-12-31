import { fromJson, toJson } from '@bufbuild/protobuf';
import type { HandlerContext, ConnectRouter } from '@connectrpc/connect';
import type { JsonObject, JsonValue } from '@flektor-io/types';
import {
  ControlService,
  ControlInfoRequestSchema,
  ControlInfoResponseSchema,
  ListExecutionsRequestSchema,
  ListExecutionsResponseSchema,
  GetExecutionRequestSchema,
  GetPendingExecutionStatusRequestSchema,
  HoldPendingGateRequestSchema,
  PendingExecutionStatusSchema,
  PendingGateReceiptSchema,
  ExecutionDetailSchema,
  ListTimelineRequestSchema,
  ListTimelineResponseSchema,
  ReleasePendingGateRequestSchema,
  WatchExecutionRequestSchema,
  ExecutionEventSchema,
  StartExecutionRequestSchema,
  StartExecutionResponseSchema,
  RegisterGraphWorkflowRequestSchema,
  UnregisterWorkflowRequestSchema,
  UnregisterWorkflowResponseSchema,
  WorkflowRegistrationResponseSchema,
  StartNodeTestRequestSchema,
  StartNodeTestResponseSchema,
  SubmitControlRequestSchema,
  CommandReceiptSchema,
  GetControlReceiptRequestSchema,
  PublishEventRequestSchema,
  PublishEventResponseSchema,
  RegisterSourceBindingRequestSchema,
  RegisterSourceBindingResponseSchema,
  ExportReplayRequestSchema,
  ExportReplayResponseSchema,
  EvaluatePolicyBatchRequestSchema,
  EvaluatePolicyBatchResponseSchema,
  RuntimeControlService,
  JsonRequestSchema,
  JsonReplySchema,
} from '@flektor-io/client';
import {
  CodeService,
  RegisterWorkflowRequestSchema,
} from '@flektor-io/client/code';
import type { Message } from '@bufbuild/protobuf';

export type FlektorControlConnectHandler = {
  control(
    method: string,
    request: JsonObject,
    context: HandlerContext,
  ): JsonValue | Promise<JsonValue>;
  controlStream?(
    method: string,
    request: JsonObject,
    context: HandlerContext,
  ): AsyncIterable<JsonObject>;
  runtime(
    method: string,
    request: JsonObject,
    context: HandlerContext,
  ): JsonValue | Promise<JsonValue>;
};

export function registerFlektorControlServices(
  router: ConnectRouter,
  handler: FlektorControlConnectHandler,
): void {
  router.service(ControlService, {
    getInfo: unary(
      handler,
      'GetInfo',
      ControlInfoRequestSchema,
      ControlInfoResponseSchema,
    ),
    listExecutions: unary(
      handler,
      'ListExecutions',
      ListExecutionsRequestSchema,
      ListExecutionsResponseSchema,
    ),
    getExecution: unary(
      handler,
      'GetExecution',
      GetExecutionRequestSchema,
      ExecutionDetailSchema,
    ),
    getPendingExecutionStatus: unary(
      handler,
      'GetPendingExecutionStatus',
      GetPendingExecutionStatusRequestSchema,
      PendingExecutionStatusSchema,
    ),
    holdPendingGate: unary(
      handler,
      'HoldPendingGate',
      HoldPendingGateRequestSchema,
      PendingGateReceiptSchema,
    ),
    releasePendingGate: unary(
      handler,
      'ReleasePendingGate',
      ReleasePendingGateRequestSchema,
      PendingGateReceiptSchema,
    ),
    listTimeline: unary(
      handler,
      'ListTimeline',
      ListTimelineRequestSchema,
      ListTimelineResponseSchema,
    ),
    watchExecution: stream(
      handler,
      'WatchExecution',
      WatchExecutionRequestSchema,
      ExecutionEventSchema,
    ),
    startExecution: unary(
      handler,
      'StartExecution',
      StartExecutionRequestSchema,
      StartExecutionResponseSchema,
    ),
    registerGraphWorkflow: unary(
      handler,
      'RegisterGraphWorkflow',
      RegisterGraphWorkflowRequestSchema,
      WorkflowRegistrationResponseSchema,
    ),
    unregisterWorkflow: unary(
      handler,
      'UnregisterWorkflow',
      UnregisterWorkflowRequestSchema,
      UnregisterWorkflowResponseSchema,
    ),
    startNodeTest: unary(
      handler,
      'StartNodeTest',
      StartNodeTestRequestSchema,
      StartNodeTestResponseSchema,
    ),
    submitControl: unary(
      handler,
      'SubmitControl',
      SubmitControlRequestSchema,
      CommandReceiptSchema,
    ),
    getControlReceipt: unary(
      handler,
      'GetControlReceipt',
      GetControlReceiptRequestSchema,
      CommandReceiptSchema,
    ),
    publishEvent: unary(
      handler,
      'PublishEvent',
      PublishEventRequestSchema,
      PublishEventResponseSchema,
    ),
    registerSourceBinding: unary(
      handler,
      'RegisterSourceBinding',
      RegisterSourceBindingRequestSchema,
      RegisterSourceBindingResponseSchema,
    ),
    exportReplay: unary(
      handler,
      'ExportReplay',
      ExportReplayRequestSchema,
      ExportReplayResponseSchema,
    ),
    evaluatePolicyBatch: unary(
      handler,
      'EvaluatePolicyBatch',
      EvaluatePolicyBatchRequestSchema,
      EvaluatePolicyBatchResponseSchema,
    ),
  } as never);
  router.service(CodeService, {
    registerWorkflow: unary(
      handler,
      'RegisterWorkflow',
      RegisterWorkflowRequestSchema,
      WorkflowRegistrationResponseSchema,
    ),
  } as never);
  router.service(RuntimeControlService, {
    drainWorker: runtimeUnary(handler, 'DrainWorker'),
    getWorker: runtimeUnary(handler, 'GetWorker'),
    heartbeatWorker: runtimeUnary(handler, 'HeartbeatWorker'),
    listPlacements: runtimeUnary(handler, 'ListPlacements'),
    listWorkers: runtimeUnary(handler, 'ListWorkers'),
    recoverStaleWorker: runtimeUnary(handler, 'RecoverStaleWorker'),
    registerWorker: runtimeUnary(handler, 'RegisterWorker'),
    resumeWorker: runtimeUnary(handler, 'ResumeWorker'),
  } as never);
}

function unary(
  handler: FlektorControlConnectHandler,
  method: string,
  inputSchema: unknown,
  outputSchema: unknown,
) {
  return async (request: Message, context: HandlerContext) => {
    const value = await handler.control(
      method,
      jsonValue(inputSchema, request),
      context,
    );
    return fromJson(outputSchema as never, encodeJsonFields(value) as never);
  };
}

function stream(
  handler: FlektorControlConnectHandler,
  method: string,
  inputSchema: unknown,
  outputSchema: unknown,
) {
  return async function* (request: Message, context: HandlerContext) {
    const source = handler.controlStream?.(
      method,
      jsonValue(inputSchema, request),
      context,
    );
    if (!source) return;
    for await (const value of source)
      yield fromJson(outputSchema as never, value as never);
  };
}

function runtimeUnary(handler: FlektorControlConnectHandler, method: string) {
  return async (request: Message, context: HandlerContext) => {
    try {
      const value = await handler.runtime(
        method,
        jsonValue(JsonRequestSchema, request),
        context,
      );
      return fromJson(JsonReplySchema, { payload: value as never });
    } catch (error) {
      const value = error as { code?: unknown; message?: unknown };
      return fromJson(JsonReplySchema, {
        errorCode:
          typeof value.code === 'string' ? value.code : 'CONTROL_INTERNAL',
        errorMessage:
          typeof value.message === 'string'
            ? value.message
            : 'Control operation failed',
      });
    }
  };
}

function jsonValue(schema: unknown, value: Message): JsonObject {
  const result = toJson(schema as never, value as never) as unknown;
  if (result === null || typeof result !== 'object' || Array.isArray(result))
    return {};
  return result as JsonObject;
}

function encodeJsonFields(value: unknown, key?: string): unknown {
  if (key?.endsWith('Json') && value !== undefined) {
    if (value instanceof Uint8Array) return value;
    const text = typeof value === 'string' ? value : JSON.stringify(value);
    return Buffer.from(text, 'utf8').toString('base64');
  }
  if (Array.isArray(value)) return value.map((item) => encodeJsonFields(item));
  if (value !== null && typeof value === 'object')
    return Object.fromEntries(
      Object.entries(value).map(([entryKey, entryValue]) => [
        entryKey,
        encodeJsonFields(entryValue, entryKey),
      ]),
    );
  return value;
}
