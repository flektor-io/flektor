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

export class Schedules {
  constructor(private readonly runtime: Worker) {}

  async create(
    scheduleId: string,
    workflowId: string,
    target: ScheduleTarget,
    spec: JsonObject,
    commandId: string,
  ): Promise<ScheduleWriteReceipt> {
    const receipt = await this.runtime.createSchedule({
      scheduleId,
      workflowId,
      target,
      specJson: new TextEncoder().encode(JSON.stringify(spec)),
      commandId,
    });
    return mapScheduleWriteReceipt(receipt);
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

  async update(
    scheduleId: string,
    expectedRevision: string | number,
    workflowId: string,
    target: ScheduleTarget,
    spec: JsonObject,
    commandId: string,
  ): Promise<ScheduleWriteReceipt> {
    return mapScheduleWriteReceipt(
      await this.runtime.updateSchedule({
        scheduleId,
        expectedRevision,
        workflowId,
        target,
        specJson: new TextEncoder().encode(JSON.stringify(spec)),
        commandId,
      }),
    );
  }

  async pause(
    scheduleId: string,
    expectedRevision: string | number,
    commandId: string,
  ): Promise<ScheduleWriteReceipt> {
    return mapScheduleWriteReceipt(
      await this.runtime.pauseSchedule({
        scheduleId,
        expectedRevision,
        commandId,
      }),
    );
  }

  async resume(
    scheduleId: string,
    expectedRevision: string | number,
    commandId: string,
    maxMissedOccurrences?: number,
  ): Promise<ScheduleWriteReceipt> {
    return mapScheduleWriteReceipt(
      await this.runtime.resumeSchedule({
        scheduleId,
        expectedRevision,
        commandId,
        ...(maxMissedOccurrences === undefined
          ? {}
          : { catchUpMode: 1, catchUpCount: maxMissedOccurrences }),
      }),
    );
  }

  async delete(
    scheduleId: string,
    expectedRevision: string | number,
    commandId: string,
  ): Promise<ScheduleWriteReceipt> {
    return mapScheduleWriteReceipt(
      await this.runtime.deleteSchedule({
        scheduleId,
        expectedRevision,
        commandId,
      }),
    );
  }

  async trigger(
    scheduleId: string,
    triggerId: string,
    commandId: string,
    expectedRevision?: string | number,
  ): Promise<ScheduleOccurrencesReceipt> {
    return mapScheduleOccurrencesReceipt(
      await this.runtime.triggerSchedule({
        scheduleId,
        triggerId,
        commandId,
        ...(expectedRevision === undefined ? {} : { expectedRevision }),
      }),
    );
  }

  async backfill(
    scheduleId: string,
    from: string,
    to: string,
    maxOccurrences: number,
    commandId: string,
    expectedRevision: string | number,
  ): Promise<ScheduleOccurrencesReceipt> {
    return mapScheduleOccurrencesReceipt(
      await this.runtime.backfillSchedule({
        scheduleId,
        from,
        to,
        maxOccurrences,
        commandId,
        expectedRevision,
      }),
    );
  }
}
