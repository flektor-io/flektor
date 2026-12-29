import type { JsonObject } from '@flektor-io/types';
import type { ScheduleTarget as ClientScheduleTarget } from '@flektor-io/client';
import type { ExecutionReference, Worker } from './runtime-api.js';
import {
  mapScheduleOccurrencesReceipt,
  mapScheduleRecord,
  scheduleStatusNumber,
  mapScheduleWriteReceipt,
} from './schedule-mapping.js';

export type ScheduleStatus = 'active' | 'paused' | 'deleted';
export type ScheduleOccurrenceOutcome =
  'created' | 'duplicate' | 'skipped' | 'buffered' | 'pending';
export type ScheduleOccurrenceSkipCode =
  | 'overlap'
  | 'buffered'
  | 'catchup_window_expired'
  | 'skipped_by_admission'
  | 'already_succeeded'
  | 'target_disabled';
export type ScheduleTarget = ClientScheduleTarget;

export type ScheduleRecord = {
  readonly scheduleId: string;
  readonly workflowId: string;
  readonly target: ScheduleTarget;
  readonly spec: JsonObject;
  readonly revision: string | number;
  readonly status: ScheduleStatus;
  readonly nextRunAt?: string;
  readonly lastOccurrenceAt?: string;
  readonly createdAt: string;
  readonly updatedAt: string;
};

export type ScheduleWriteReceipt = {
  readonly scheduleId: string;
  readonly revision: string | number;
  readonly status: ScheduleStatus;
  readonly duplicate: boolean;
};

export type ScheduleOccurrenceSkipReason = {
  readonly code: ScheduleOccurrenceSkipCode;
  readonly execution?: ExecutionReference;
  readonly replacedOccurrenceAt?: string;
  readonly finishedAt?: string;
  readonly resolvedVersion?: string;
};

export type ScheduleOccurrenceResult = {
  readonly occurrenceAt: string;
  readonly outcome: ScheduleOccurrenceOutcome;
  readonly skipReason?: ScheduleOccurrenceSkipReason;
  readonly execution?: ExecutionReference;
  readonly resolvedVersion?: string;
};

export type ScheduleOccurrencesReceipt = {
  readonly scheduleId: string;
  readonly commandId: string;
  readonly occurrences: readonly ScheduleOccurrenceResult[];
  readonly duplicate: boolean;
};

export type SchedulePage = {
  readonly schedules: readonly ScheduleRecord[];
  readonly nextCursor?: string;
};

export type ScheduleExpression =
  | { readonly kind: 'cron'; readonly expression: string }
  | { readonly kind: 'interval'; readonly everyMs: number }
  | { readonly kind: 'calendar'; readonly dates: readonly string[] };

export type ScheduleOverlap =
  'skip' | 'allow' | 'cancel_previous' | 'buffer_one';

/** Timing rules of a schedule. */
export type ScheduleSpec = {
  readonly expression: ScheduleExpression;
  /** IANA timezone of the expression. The default is `UTC`. */
  readonly timezone?: string;
  /** What happens when the previous occurrence still runs. The default is `skip`. */
  readonly overlap?: ScheduleOverlap;
  readonly skipIfSucceeded?: boolean;
  /** How late a missed occurrence can still start. */
  readonly catchupWindowMs?: number;
  /** Most occurrences that one backfill can start. */
  readonly maxBackfill?: number;
};

/** The workflow version or tag that each occurrence starts. */
export type ScheduledWorkflow = { readonly id: string } & ScheduleTarget;

export type ScheduleCommandOptions = {
  /** Makes a retried command safe. The SDK creates one when it is absent. */
  readonly commandId?: string;
};

export type ScheduleRevisionOptions = ScheduleCommandOptions & {
  readonly expectedRevision: string | number;
};

export type CreateScheduleOptions = ScheduleCommandOptions & {
  readonly scheduleId: string;
  readonly workflow: ScheduledWorkflow;
  readonly spec: ScheduleSpec;
};

export type UpdateScheduleOptions = CreateScheduleOptions &
  ScheduleRevisionOptions;

export type TriggerScheduleOptions = ScheduleCommandOptions & {
  /** Identifies this manual run. The SDK creates one when it is absent. */
  readonly triggerId?: string;
  readonly expectedRevision?: string | number;
};

export type BackfillScheduleOptions = ScheduleRevisionOptions & {
  readonly from: string;
  readonly to: string;
  readonly maxOccurrences: number;
};

export class Schedules {
  constructor(private readonly runtime: Worker) {}

  async create(options: CreateScheduleOptions): Promise<ScheduleWriteReceipt> {
    return mapScheduleWriteReceipt(
      await this.runtime.createSchedule(scheduleRequest(options)),
    );
  }

  async get(scheduleId: string): Promise<ScheduleRecord> {
    return mapScheduleRecord(await this.runtime.getSchedule({ scheduleId }));
  }

  async list(
    options: {
      readonly pageSize?: number;
      readonly cursor?: string;
      readonly status?: ScheduleStatus;
    } = {},
  ): Promise<SchedulePage> {
    const response = await this.runtime.listSchedules({
      ...(options.pageSize === undefined ? {} : { pageSize: options.pageSize }),
      ...(options.cursor === undefined ? {} : { cursor: options.cursor }),
      ...(options.status === undefined
        ? {}
        : { status: scheduleStatusNumber(options.status) }),
    });
    return {
      schedules: (response.schedules ?? []).map(mapScheduleRecord),
      ...(response.nextCursor ? { nextCursor: response.nextCursor } : {}),
    };
  }

  async update(options: UpdateScheduleOptions): Promise<ScheduleWriteReceipt> {
    return mapScheduleWriteReceipt(
      await this.runtime.updateSchedule({
        ...scheduleRequest(options),
        expectedRevision: options.expectedRevision,
      }),
    );
  }

  async pause(
    scheduleId: string,
    options: ScheduleRevisionOptions,
  ): Promise<ScheduleWriteReceipt> {
    return mapScheduleWriteReceipt(
      await this.runtime.pauseSchedule(stateRequest(scheduleId, options)),
    );
  }

  async resume(
    scheduleId: string,
    options: ScheduleRevisionOptions & {
      /** Most missed occurrences to start after the schedule resumes. */
      readonly maxMissedOccurrences?: number;
    },
  ): Promise<ScheduleWriteReceipt> {
    return mapScheduleWriteReceipt(
      await this.runtime.resumeSchedule({
        ...stateRequest(scheduleId, options),
        ...(options.maxMissedOccurrences === undefined
          ? {}
          : { catchUpMode: 1, catchUpCount: options.maxMissedOccurrences }),
      }),
    );
  }

  async delete(
    scheduleId: string,
    options: ScheduleRevisionOptions,
  ): Promise<ScheduleWriteReceipt> {
    return mapScheduleWriteReceipt(
      await this.runtime.deleteSchedule(stateRequest(scheduleId, options)),
    );
  }

  /** Starts one occurrence now. */
  async trigger(
    scheduleId: string,
    options: TriggerScheduleOptions = {},
  ): Promise<ScheduleOccurrencesReceipt> {
    const triggerId = options.triggerId ?? crypto.randomUUID();
    return mapScheduleOccurrencesReceipt(
      await this.runtime.triggerSchedule({
        scheduleId,
        triggerId,
        commandId: options.commandId ?? triggerId,
        ...(options.expectedRevision === undefined
          ? {}
          : { expectedRevision: options.expectedRevision }),
      }),
    );
  }

  /** Starts the occurrences of a past time range. */
  async backfill(
    scheduleId: string,
    options: BackfillScheduleOptions,
  ): Promise<ScheduleOccurrencesReceipt> {
    return mapScheduleOccurrencesReceipt(
      await this.runtime.backfillSchedule({
        ...stateRequest(scheduleId, options),
        from: options.from,
        to: options.to,
        maxOccurrences: options.maxOccurrences,
      }),
    );
  }
}

function stateRequest(scheduleId: string, options: ScheduleRevisionOptions) {
  return {
    scheduleId,
    expectedRevision: options.expectedRevision,
    commandId: options.commandId ?? crypto.randomUUID(),
  };
}

function scheduleRequest(options: CreateScheduleOptions) {
  const { id: workflowId, ...target } = options.workflow;
  return {
    scheduleId: options.scheduleId,
    workflowId,
    target,
    specJson: new TextEncoder().encode(JSON.stringify(options.spec)),
    commandId: options.commandId ?? crypto.randomUUID(),
  };
}
