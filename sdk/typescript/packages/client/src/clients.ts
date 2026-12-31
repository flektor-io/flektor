import type { JsonObject, JsonValue } from '@flektor-io/types';
import {
  type CommandReceipt,
  type CreateScheduleRequest,
  type BackfillScheduleRequest,
  type ChangeScheduleStateRequest,
  type ControlInfoRequest,
  type ControlInfoResponse,
  type EffectiveConfig,
  type GetEffectiveConfigRequest,
  type GetHostStatusRequest,
  type GetScheduleRequest,
  type HostStatus,
  type ListSchedulesRequest,
  type ListSchedulesResponse,
  type ApplyMigrationRequest,
  type GetMigrationReceiptRequest,
  type MigrationPlan,
  type MigrationReceipt,
  type PlanMigrationRequest,
  type ScheduleOccurrencesReceipt,
  type ScheduleRecord,
  type ScheduleWriteReceipt,
  type ExecutionDetail,
  type ExecutionEvent,
  type ExportReplayRequest,
  type ExportReplayResponse,
  type GetControlReceiptRequest,
  type RepinExecutionRequest,
  type GetExecutionRequest,
  type GetExecutionTraceRequest,
  type GetExecutionTraceResponse,
  type SetCaptureRequest,
  type SetCaptureResponse,
  type ExplainReadinessRequest,
  type ExplainReadinessResponse,
  type GetUpdateResultRequest,
  type ArchiveCommandRequest,
  type ArchiveCommandResponse,
  type QueryArchiveRequest,
  type QueryArchiveResponse,
  type GetArchivedExecutionRequest,
  type GetArchivedExecutionResponse,
  type RestoreArchiveRequest,
  type RestoreArchiveResponse,
  type ArtifactCommandRequest,
  type ArtifactCommandResponse,
  type GetPromiseRequest,
  type ListHumanTasksRequest,
  type ListHumanTasksResponse,
  type GetPromiseResponse,
  type QueryExecutionRequest,
  type QueryExecutionResponse,
  type SendSignalRequest,
  type SignalReceipt,
  type GetPendingExecutionStatusRequest,
  type GraphWorkflowRegistration,
  type UnregisterWorkflowRequest,
  type UnregisterWorkflowResponse,
  type HoldPendingGateRequest,
  holdPendingGateWire,
  graphRegistrationWire,
  type ValidateGraphWorkflowRequest,
  validateGraphWorkflowWire,
  type ValidationReportResponse,
  type ListExecutionsRequest,
  type ListExecutionsResponse,
  type QueryExecutionsRequest,
  type QueryExecutionsResponse,
  type CountExecutionsRequest,
  type CountExecutionsResponse,
  type PreviewBatchRequest,
  type PreviewBatchResponse,
  type ApplyBatchRequest,
  type GetBatchRequest,
  type GetBatchResponse,
  type BatchControlRequest,
  type BatchCommandReceipt,
  type ListTimelineRequest,
  type ListTimelineResponse,
  type PreviewRestartRequest,
  type PreviewRestartResponse,
  type PreviewResetRequest,
  type PreviewResetResponse,
  previewResetWire,
  type PublishEventRequest,
  type PublishEventResponse,
  type RegisterSourceBindingRequest,
  type RegisterSourceBindingResponse,
  registerSourceBindingWire,
  type PendingExecutionStatus,
  type PendingGateReceipt,
  previewRestartWire,
  publishEventWire,
  type StartExecutionRequest,
  type StartExecutionResponse,
  type TakeExecutionResultRequest,
  type TakeExecutionResultResponse,
  type StartNodeTestRequest,
  type StartNodeTestResponse,
  type SubmitUpdateRequest,
  type SettlePromiseRequest,
  type SettlePromiseResponse,
  type UpdateReceipt,
  type UpdateResultResponse,
  type RestartAsNewRequest,
  type RestartReceipt,
  type ReleasePendingGateRequest,
  releasePendingGateWire,
  repinExecutionWire,
  restartAsNewWire,
  type ResetToPointRequest,
  resetToPointWire,
  type SubmitControlRequest,
  type TriggerScheduleRequest,
  type UpdateScheduleRequest,
  startExecutionWire,
  startNodeTestWire,
  submitControlWire,
  type WatchExecutionRequest,
  type WorkflowRegistrationResponse,
  watchExecutionWire,
} from './contracts.js';
import type { CallOptions, RpcInput, RpcTransport } from './transport.js';
import {
  type WorkerActivationFrame,
  workerFrameInput,
  workerFrameOutput,
  workerFrameWire,
} from './worker.js';

type Request = JsonObject;

export type ActivateWorkloadRequest = {
  readonly task: Uint8Array;
  readonly activationId?: string;
  readonly queue?: string;
  readonly workerId?: string;
  readonly deadlineMs?: number | string;
  readonly requestId?: string;
  readonly correlationId?: string;
  readonly idempotencyKey?: string;
  readonly attempt?: number;
  readonly manifestDigest?: string;
  readonly requiredCapabilities?: readonly string[];
  readonly requiredPorts?: readonly string[];
};

class ServiceClient {
  constructor(
    protected readonly transport: RpcTransport,
    protected readonly service: string,
  ) {}

  protected unary<T extends JsonValue>(
    method: string,
    request: Request,
    options?: CallOptions,
  ): Promise<T> {
    return this.transport.unary<Request, T>(
      `/${this.service}/${method}`,
      request,
      options,
    );
  }

  protected stream<T extends JsonValue>(
    method: string,
    request: RpcInput | AsyncIterable<RpcInput>,
    options?: CallOptions,
  ): AsyncIterable<T> {
    return this.transport.stream<T>(
      `/${this.service}/${method}`,
      request,
      options,
    );
  }
}

export class FlektorEngineClient extends ServiceClient {
  constructor(transport: RpcTransport) {
    super(transport, 'flektor.engine.v1.EngineService');
  }

  invoke(request: Request, options?: CallOptions) {
    return this.unary('Invoke', request, options);
  }
  invokeBatch(request: Request, options?: CallOptions) {
    return this.unary('InvokeBatch', request, options);
  }
  streamInvocations(request: Request, options?: CallOptions) {
    return this.stream('Stream', request, options);
  }
  duplexStream(
    request: Request | AsyncIterable<Request>,
    options?: CallOptions,
  ) {
    return this.stream('DuplexStream', request, options);
  }
  workerActivation(
    request: WorkerActivationFrame | AsyncIterable<WorkerActivationFrame>,
    options?: CallOptions,
  ): AsyncIterable<WorkerActivationFrame> {
    const input = isWorkerFrames(request)
      ? workerFrameInput(request)
      : workerFrameWireInput(request);
    return workerFrameOutput(this.stream('WorkerActivation', input, options));
  }
  activateWorkload(request: ActivateWorkloadRequest, options?: CallOptions) {
    return this.unary(
      'ActivateWorkload',
      request as unknown as Request,
      options,
    );
  }
  capabilities(request: Request = {}, options?: CallOptions) {
    return this.unary('Capabilities', request, options);
  }
  negotiate(request: Request, options?: CallOptions) {
    return this.unary('Negotiate', request, options);
  }
  health(request: Request = {}, options?: CallOptions) {
    return this.unary('Health', request, options);
  }
}

function isWorkerFrames(
  value: WorkerActivationFrame | AsyncIterable<WorkerActivationFrame>,
): value is AsyncIterable<WorkerActivationFrame> {
  return typeof value === 'object' && Symbol.asyncIterator in value;
}

function workerFrameWireInput(
  frame: WorkerActivationFrame,
): AsyncIterable<RpcInput> {
  return (async function* () {
    yield workerFrameWire(frame);
  })();
}

export class FlektorExecutionClient extends ServiceClient {
  constructor(transport: RpcTransport) {
    super(transport, 'flektor.execution.v1.ExecutionService');
  }

  negotiate(request: Request, options?: CallOptions) {
    return this.unary('Negotiate', request, options);
  }
  append(request: Request, options?: CallOptions) {
    return this.unary('Append', request, options);
  }
}

export class FlektorControlClient extends ServiceClient {
  constructor(transport: RpcTransport) {
    super(transport, 'flektor.control.v1.ControlService');
  }

  getInfo(
    request: ControlInfoRequest,
    options?: CallOptions,
  ): Promise<ControlInfoResponse> {
    return this.unary('GetInfo', request, options);
  }
  getEffectiveConfig(
    request: GetEffectiveConfigRequest,
    options?: CallOptions,
  ): Promise<EffectiveConfig> {
    return this.unary('GetEffectiveConfig', request, options);
  }
  getHostStatus(
    request: GetHostStatusRequest,
    options?: CallOptions,
  ): Promise<HostStatus> {
    return this.unary('GetHostStatus', request, options);
  }
  createSchedule(
    request: CreateScheduleRequest,
    options?: CallOptions,
  ): Promise<ScheduleWriteReceipt> {
    return this.unary(
      'CreateSchedule',
      request as unknown as Request,
      options,
    ) as Promise<ScheduleWriteReceipt>;
  }
  getSchedule(
    request: GetScheduleRequest,
    options?: CallOptions,
  ): Promise<ScheduleRecord> {
    return this.unary(
      'GetSchedule',
      request,
      options,
    ) as Promise<ScheduleRecord>;
  }
  listSchedules(
    request: ListSchedulesRequest,
    options?: CallOptions,
  ): Promise<ListSchedulesResponse> {
    return this.unary(
      'ListSchedules',
      request,
      options,
    ) as unknown as Promise<ListSchedulesResponse>;
  }
  updateSchedule(
    request: UpdateScheduleRequest,
    options?: CallOptions,
  ): Promise<ScheduleWriteReceipt> {
    return this.unary(
      'UpdateSchedule',
      request as unknown as Request,
      options,
    ) as Promise<ScheduleWriteReceipt>;
  }
  pauseSchedule(
    request: ChangeScheduleStateRequest,
    options?: CallOptions,
  ): Promise<ScheduleWriteReceipt> {
    return this.unary(
      'PauseSchedule',
      request,
      options,
    ) as Promise<ScheduleWriteReceipt>;
  }
  resumeSchedule(
    request: ChangeScheduleStateRequest,
    options?: CallOptions,
  ): Promise<ScheduleWriteReceipt> {
    return this.unary(
      'ResumeSchedule',
      request,
      options,
    ) as Promise<ScheduleWriteReceipt>;
  }
  deleteSchedule(
    request: ChangeScheduleStateRequest,
    options?: CallOptions,
  ): Promise<ScheduleWriteReceipt> {
    return this.unary(
      'DeleteSchedule',
      request,
      options,
    ) as Promise<ScheduleWriteReceipt>;
  }
  triggerSchedule(
    request: TriggerScheduleRequest,
    options?: CallOptions,
  ): Promise<ScheduleOccurrencesReceipt> {
    return this.unary(
      'TriggerSchedule',
      request as unknown as Request,
      options,
    ) as unknown as Promise<ScheduleOccurrencesReceipt>;
  }
  backfillSchedule(
    request: BackfillScheduleRequest,
    options?: CallOptions,
  ): Promise<ScheduleOccurrencesReceipt> {
    return this.unary(
      'BackfillSchedule',
      request,
      options,
    ) as unknown as Promise<ScheduleOccurrencesReceipt>;
  }
  planMigration(
    request: PlanMigrationRequest,
    options?: CallOptions,
  ): Promise<MigrationPlan> {
    return this.unary(
      'PlanMigration',
      request as unknown as Request,
      options,
    ) as unknown as Promise<MigrationPlan>;
  }
  applyMigration(
    request: ApplyMigrationRequest,
    options?: CallOptions,
  ): Promise<MigrationReceipt> {
    return this.unary(
      'ApplyMigration',
      request as unknown as Request,
      options,
    ) as unknown as Promise<MigrationReceipt>;
  }
  getMigrationReceipt(
    request: GetMigrationReceiptRequest,
    options?: CallOptions,
  ): Promise<MigrationReceipt> {
    return this.unary(
      'GetMigrationReceipt',
      request as unknown as Request,
      options,
    ) as unknown as Promise<MigrationReceipt>;
  }
  listExecutions(
    request: ListExecutionsRequest,
    options?: CallOptions,
  ): Promise<ListExecutionsResponse> {
    return this.unary('ListExecutions', request, options);
  }
  queryExecutions(
    request: QueryExecutionsRequest,
    options?: CallOptions,
  ): Promise<QueryExecutionsResponse> {
    return this.unary(
      'QueryExecutions',
      request as unknown as Request,
      options,
    ) as unknown as Promise<QueryExecutionsResponse>;
  }
  countExecutions(
    request: CountExecutionsRequest,
    options?: CallOptions,
  ): Promise<CountExecutionsResponse> {
    return this.unary(
      'CountExecutions',
      request as unknown as Request,
      options,
    ) as Promise<CountExecutionsResponse>;
  }
  previewBatch(
    request: PreviewBatchRequest,
    options?: CallOptions,
  ): Promise<PreviewBatchResponse> {
    return this.unary(
      'PreviewBatch',
      request as unknown as Request,
      options,
    ) as unknown as Promise<PreviewBatchResponse>;
  }
  applyBatch(
    request: ApplyBatchRequest,
    options?: CallOptions,
  ): Promise<BatchCommandReceipt> {
    return this.unary(
      'ApplyBatch',
      request as unknown as Request,
      options,
    ) as unknown as Promise<BatchCommandReceipt>;
  }
  getBatch(
    request: GetBatchRequest,
    options?: CallOptions,
  ): Promise<GetBatchResponse> {
    return this.unary(
      'GetBatch',
      request as unknown as Request,
      options,
    ) as unknown as Promise<GetBatchResponse>;
  }
  pauseBatch(
    request: BatchControlRequest,
    options?: CallOptions,
  ): Promise<BatchCommandReceipt> {
    return this.unary(
      'PauseBatch',
      request as unknown as Request,
      options,
    ) as unknown as Promise<BatchCommandReceipt>;
  }
  resumeBatch(
    request: BatchControlRequest,
    options?: CallOptions,
  ): Promise<BatchCommandReceipt> {
    return this.unary(
      'ResumeBatch',
      request as unknown as Request,
      options,
    ) as unknown as Promise<BatchCommandReceipt>;
  }
  cancelBatch(
    request: BatchControlRequest,
    options?: CallOptions,
  ): Promise<BatchCommandReceipt> {
    return this.unary(
      'CancelBatch',
      request as unknown as Request,
      options,
    ) as unknown as Promise<BatchCommandReceipt>;
  }
  getExecution(
    request: GetExecutionRequest,
    options?: CallOptions,
  ): Promise<ExecutionDetail> {
    return this.unary('GetExecution', request, options);
  }
  sendSignal(
    request: SendSignalRequest,
    options?: CallOptions,
  ): Promise<SignalReceipt> {
    return this.unary('SendSignal', request as unknown as Request, options);
  }
  queryExecution(
    request: QueryExecutionRequest,
    options?: CallOptions,
  ): Promise<QueryExecutionResponse> {
    return this.unary('QueryExecution', request as unknown as Request, options);
  }
  submitUpdate(
    request: SubmitUpdateRequest,
    options?: CallOptions,
  ): Promise<UpdateReceipt> {
    return this.unary('SubmitUpdate', request as unknown as Request, options);
  }
  getUpdateResult(
    request: GetUpdateResultRequest,
    options?: CallOptions,
  ): Promise<UpdateResultResponse> {
    return this.unary('GetUpdateResult', request, options);
  }
  getPendingExecutionStatus(
    request: GetPendingExecutionStatusRequest,
    options?: CallOptions,
  ): Promise<PendingExecutionStatus> {
    return this.unary('GetPendingExecutionStatus', request, options);
  }
  holdPendingGate(
    request: HoldPendingGateRequest,
    options?: CallOptions,
  ): Promise<PendingGateReceipt> {
    return this.unary('HoldPendingGate', holdPendingGateWire(request), options);
  }
  releasePendingGate(
    request: ReleasePendingGateRequest,
    options?: CallOptions,
  ): Promise<PendingGateReceipt> {
    return this.unary(
      'ReleasePendingGate',
      releasePendingGateWire(request),
      options,
    );
  }
  listTimeline(
    request: ListTimelineRequest,
    options?: CallOptions,
  ): Promise<ListTimelineResponse> {
    return this.unary('ListTimeline', request, options);
  }
  getExecutionTrace(
    request: GetExecutionTraceRequest,
    options?: CallOptions,
  ): Promise<GetExecutionTraceResponse> {
    return this.unary('GetExecutionTrace', request, options);
  }
  setCapture(
    request: SetCaptureRequest,
    options?: CallOptions,
  ): Promise<SetCaptureResponse> {
    return this.unary('SetCapture', request, options);
  }
  explainReadiness(
    request: ExplainReadinessRequest,
    options?: CallOptions,
  ): Promise<ExplainReadinessResponse> {
    return this.unary('ExplainReadiness', request, options);
  }
  startExecution(
    request: StartExecutionRequest,
    options?: CallOptions,
  ): Promise<StartExecutionResponse> {
    return this.unary('StartExecution', startExecutionWire(request), options);
  }
  takeExecutionResult(
    request: TakeExecutionResultRequest,
    options?: CallOptions,
  ): Promise<TakeExecutionResultResponse> {
    return this.unary('TakeExecutionResult', request, options);
  }
  registerGraphWorkflow(
    request: GraphWorkflowRegistration,
    options?: CallOptions,
  ): Promise<WorkflowRegistrationResponse> {
    return this.unary(
      'RegisterGraphWorkflow',
      graphRegistrationWire(request),
      options,
    );
  }
  unregisterWorkflow(
    request: UnregisterWorkflowRequest,
    options?: CallOptions,
  ): Promise<UnregisterWorkflowResponse> {
    return this.unary('UnregisterWorkflow', request, options);
  }
  validateGraphWorkflow(
    request: ValidateGraphWorkflowRequest,
    options?: CallOptions,
  ): Promise<ValidationReportResponse> {
    return this.unary(
      'ValidateGraphWorkflow',
      validateGraphWorkflowWire(request),
      options,
    );
  }
  registerExtensionWorkflow(
    registration: { readonly methodPath: string; readonly request: Request },
    options?: CallOptions,
  ): Promise<WorkflowRegistrationResponse> {
    return this.transport.unary<Request, WorkflowRegistrationResponse>(
      registration.methodPath,
      registration.request,
      options,
    );
  }
  startNodeTest(
    request: StartNodeTestRequest,
    options?: CallOptions,
  ): Promise<StartNodeTestResponse> {
    return this.unary('StartNodeTest', startNodeTestWire(request), options);
  }
  submitControl(
    request: SubmitControlRequest,
    options?: CallOptions,
  ): Promise<CommandReceipt> {
    return this.unary('SubmitControl', submitControlWire(request), options);
  }
  getControlReceipt(
    request: GetControlReceiptRequest,
    options?: CallOptions,
  ): Promise<CommandReceipt> {
    return this.unary('GetControlReceipt', request, options);
  }
  repinExecution(
    request: RepinExecutionRequest,
    options?: CallOptions,
  ): Promise<CommandReceipt> {
    return this.unary('RepinExecution', repinExecutionWire(request), options);
  }
  publishEvent(
    request: PublishEventRequest,
    options?: CallOptions,
  ): Promise<PublishEventResponse> {
    return this.unary('PublishEvent', publishEventWire(request), options);
  }
  registerSourceBinding(
    request: RegisterSourceBindingRequest,
    options?: CallOptions,
  ): Promise<RegisterSourceBindingResponse> {
    return this.unary(
      'RegisterSourceBinding',
      registerSourceBindingWire(request),
      options,
    );
  }
  settlePromise(
    request: SettlePromiseRequest,
    options?: CallOptions,
  ): Promise<SettlePromiseResponse> {
    return this.unary('SettlePromise', request as unknown as Request, options);
  }
  invokeArtifact(
    request: ArtifactCommandRequest,
    options?: CallOptions,
  ): Promise<ArtifactCommandResponse> {
    return this.unary('InvokeArtifact', request as unknown as Request, options);
  }
  invokeArchive(
    request: ArchiveCommandRequest,
    options?: CallOptions,
  ): Promise<ArchiveCommandResponse> {
    return this.unary('InvokeArchive', request as unknown as Request, options);
  }
  queryArchive(
    request: QueryArchiveRequest,
    options?: CallOptions,
  ): Promise<QueryArchiveResponse> {
    return this.unary('QueryArchive', request as unknown as Request, options);
  }
  getArchivedExecution(
    request: GetArchivedExecutionRequest,
    options?: CallOptions,
  ): Promise<GetArchivedExecutionResponse> {
    return this.unary(
      'GetArchivedExecution',
      request as unknown as Request,
      options,
    );
  }
  restoreArchive(
    request: RestoreArchiveRequest,
    options?: CallOptions,
  ): Promise<RestoreArchiveResponse> {
    return this.unary('RestoreArchive', request as unknown as Request, options);
  }
  getPromise(
    request: GetPromiseRequest,
    options?: CallOptions,
  ): Promise<GetPromiseResponse> {
    return this.unary('GetPromise', request, options);
  }
  listHumanTasks(
    request: ListHumanTasksRequest,
    options?: CallOptions,
  ): Promise<ListHumanTasksResponse> {
    return this.unary('ListHumanTasks', request, options);
  }
  exportReplay(
    request: ExportReplayRequest,
    options?: CallOptions,
  ): Promise<ExportReplayResponse> {
    return this.unary('ExportReplay', request, options);
  }
  previewRestart(
    request: PreviewRestartRequest,
    options?: CallOptions,
  ): Promise<PreviewRestartResponse> {
    return this.unary('PreviewRestart', previewRestartWire(request), options);
  }
  restartAsNew(
    request: RestartAsNewRequest,
    options?: CallOptions,
  ): Promise<RestartReceipt> {
    return this.unary('RestartAsNew', restartAsNewWire(request), options);
  }
  previewReset(
    request: PreviewResetRequest,
    options?: CallOptions,
  ): Promise<PreviewResetResponse> {
    return this.unary('PreviewReset', previewResetWire(request), options);
  }
  resetToPoint(
    request: ResetToPointRequest,
    options?: CallOptions,
  ): Promise<RestartReceipt> {
    return this.unary('ResetToPoint', resetToPointWire(request), options);
  }
  evaluatePolicyBatch(request: Request, options?: CallOptions) {
    return this.unary('EvaluatePolicyBatch', request, options);
  }
  watchExecution(
    request: WatchExecutionRequest,
    options?: CallOptions,
  ): AsyncIterable<ExecutionEvent> {
    return this.stream('WatchExecution', watchExecutionWire(request), options);
  }
}

export class FlektorRuntimeControlClient extends ServiceClient {
  constructor(transport: RpcTransport) {
    super(transport, 'flektor.workflow.v1.RuntimeControlService');
  }

  registerWorker(request: Request, options?: CallOptions) {
    return this.unary('RegisterWorker', request, options);
  }
  heartbeatWorker(request: Request, options?: CallOptions) {
    return this.unary('HeartbeatWorker', request, options);
  }
  getWorker(request: Request, options?: CallOptions) {
    return this.unary('GetWorker', request, options);
  }
  listWorkers(request: Request, options?: CallOptions) {
    return this.unary('ListWorkers', request, options);
  }
  drainWorker(request: Request, options?: CallOptions) {
    return this.unary('DrainWorker', request, options);
  }
  listPlacements(request: Request, options?: CallOptions) {
    return this.unary('ListPlacements', request, options);
  }
  recoverStaleWorker(request: Request, options?: CallOptions) {
    return this.unary('RecoverStaleWorker', request, options);
  }
  resumeWorker(request: Request, options?: CallOptions) {
    return this.unary('ResumeWorker', request, options);
  }
}

export class FlektorPluginClient extends ServiceClient {
  constructor(transport: RpcTransport) {
    super(transport, 'flektor.plugin.v1.PluginService');
  }

  handshake(request: Request, options?: CallOptions) {
    return this.unary('Handshake', request, options);
  }
  describe(request: Request, options?: CallOptions) {
    return this.unary('Describe', request, options);
  }
  execute(request: Request, options?: CallOptions) {
    return this.stream('Execute', request, options);
  }
  resolveSecret(request: Request, options?: CallOptions) {
    return this.unary('ResolveSecret', request, options);
  }
  health(request: Request = {}, options?: CallOptions) {
    return this.unary('Health', request, options);
  }
  shutdown(request: Request = {}, options?: CallOptions) {
    return this.unary('Shutdown', request, options);
  }
}

export class FlektorPluginHostClient extends ServiceClient {
  constructor(transport: RpcTransport) {
    super(transport, 'flektor.plugin.v1.PluginHostService');
  }

  resolveSecret(request: Request, options?: CallOptions) {
    return this.unary('ResolveSecret', request, options);
  }

  invokeCapability(request: Request, options?: CallOptions) {
    return this.unary('InvokeCapability', request, options);
  }
}

export class FlektorPluginDataClient extends ServiceClient {
  constructor(transport: RpcTransport) {
    super(transport, 'flektor.plugin.v1.PluginDataService');
  }

  openArtifactRead(request: Request, options?: CallOptions) {
    return this.stream('OpenArtifactRead', request, options);
  }

  writeArtifact(
    request: Request | AsyncIterable<Request>,
    options?: CallOptions,
  ) {
    return this.stream('WriteArtifact', request, options);
  }
}
