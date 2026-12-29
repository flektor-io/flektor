import type * as ControlJson from '../contracts.js';
import type * as ControlProto from '../../.generated/proto/transport/proto/flektor_control_v1_pb.js';

type ProtoJsonInput<Value> = Value extends Uint8Array
  ? string | Uint8Array
  : Value extends bigint
    ? string | number | bigint
    : Value extends number
      ? string | number
      : Value extends string | boolean | null
        ? Value
        : Value extends readonly (infer Item)[]
          ? readonly ProtoJsonInput<Item>[]
          : Value extends object
            ? {
                readonly [Key in keyof Value as Key extends '$typeName'
                  ? never
                  : Key]?: ProtoJsonInput<Value[Key]>;
              }
            : never;

type Assert<Condition extends true> = Condition;
type Assignable<Request, Message> =
  Request extends ProtoJsonInput<Message> ? true : false;

type ControlRequestsMatchGeneratedMessages = [
  Assert<
    Assignable<ControlJson.ControlInfoRequest, ControlProto.ControlInfoRequest>
  >,
  Assert<
    Assignable<
      ControlJson.GetEffectiveConfigRequest,
      ControlProto.GetEffectiveConfigRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.GetHostStatusRequest,
      ControlProto.GetHostStatusRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.PreviewBatchRequest,
      ControlProto.PreviewBatchRequest
    >
  >,
  Assert<
    Assignable<ControlJson.ApplyBatchRequest, ControlProto.ApplyBatchRequest>
  >,
  Assert<Assignable<ControlJson.GetBatchRequest, ControlProto.GetBatchRequest>>,
  Assert<
    Assignable<
      ControlJson.BatchControlRequest,
      ControlProto.BatchControlRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.ListExecutionsRequest,
      ControlProto.ListExecutionsRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.QueryExecutionsRequest,
      ControlProto.QueryExecutionsRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.CountExecutionsRequest,
      ControlProto.CountExecutionsRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.GetExecutionRequest,
      ControlProto.GetExecutionRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.GetPendingExecutionStatusRequest,
      ControlProto.GetPendingExecutionStatusRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.HoldPendingGateRequest,
      ControlProto.HoldPendingGateRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.ReleasePendingGateRequest,
      ControlProto.ReleasePendingGateRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.ListTimelineRequest,
      ControlProto.ListTimelineRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.WatchExecutionRequest,
      ControlProto.WatchExecutionRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.GetControlReceiptRequest,
      ControlProto.GetControlReceiptRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.RepinExecutionRequest,
      ControlProto.RepinExecutionRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.ExportReplayRequest,
      ControlProto.ExportReplayRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.PreviewRestartRequest,
      ControlProto.PreviewRestartRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.PreviewResetRequest,
      ControlProto.PreviewResetRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.GetExecutionTraceRequest,
      ControlProto.GetExecutionTraceRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.QueryExecutionRequest,
      ControlProto.QueryExecutionRequest
    >
  >,
  Assert<
    Assignable<ControlJson.SendSignalRequest, ControlProto.SendSignalRequest>
  >,
  Assert<
    Assignable<ControlJson.GetPromiseRequest, ControlProto.GetPromiseRequest>
  >,
  Assert<
    Assignable<
      ControlJson.GetUpdateResultRequest,
      ControlProto.GetUpdateResultRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.SettlePromiseRequest,
      ControlProto.SettlePromiseRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.PublishEventRequest,
      ControlProto.PublishEventRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.PlanMigrationRequest,
      ControlProto.PlanMigrationRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.ApplyMigrationRequest,
      ControlProto.ApplyMigrationRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.GetMigrationReceiptRequest,
      ControlProto.GetMigrationReceiptRequest
    >
  >,
  Assert<
    Assignable<ControlJson.GetScheduleRequest, ControlProto.GetScheduleRequest>
  >,
  Assert<
    Assignable<
      ControlJson.ListSchedulesRequest,
      ControlProto.ListSchedulesRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.TriggerScheduleRequest,
      ControlProto.TriggerScheduleRequest
    >
  >,
  Assert<
    Assignable<
      ControlJson.BackfillScheduleRequest,
      ControlProto.BackfillScheduleRequest
    >
  >,
];

export type { ControlRequestsMatchGeneratedMessages };
