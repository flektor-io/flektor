import type {
  ScheduleOccurrencesReceipt as ClientScheduleOccurrencesReceipt,
  ScheduleRecord as ClientScheduleRecord,
  ScheduleWriteReceipt as ClientScheduleWriteReceipt,
} from '@flektor-io/client';
import type { JsonObject } from '@flektor-io/types';
import type {
  ScheduleOccurrenceOutcome,
  ScheduleOccurrenceSkipCode,
  ScheduleOccurrencesReceipt,
  ScheduleRecord,
  ScheduleStatus,
  ScheduleWriteReceipt,
} from './schedules.js';

export function scheduleStatusNumber(status: ScheduleStatus): 1 | 2 | 3 {
  return status === 'active' ? 1 : status === 'paused' ? 2 : 3;
}

function mapScheduleStatus(value: number | string): ScheduleStatus {
  if (value === 1 || value === 'SCHEDULE_STATUS_ACTIVE') return 'active';
  if (value === 2 || value === 'SCHEDULE_STATUS_PAUSED') return 'paused';
  if (value === 3 || value === 'SCHEDULE_STATUS_DELETED') return 'deleted';
  throw new TypeError('schedule status is invalid');
}

export function mapScheduleRecord(value: ClientScheduleRecord): ScheduleRecord {
  const decoded = JSON.parse(decodeBytes(value.specJson)) as unknown;
  if (decoded === null || typeof decoded !== 'object' || Array.isArray(decoded))
    throw new TypeError('schedule specification must be an object');
  return {
    scheduleId: value.scheduleId,
    workflowId: value.workflowId,
    target: value.target,
    spec: decoded as JsonObject,
    revision: value.revision,
    status: mapScheduleStatus(value.status),
    ...(value.nextRunAt ? { nextRunAt: value.nextRunAt } : {}),
    ...(value.lastOccurrenceAt
      ? { lastOccurrenceAt: value.lastOccurrenceAt }
      : {}),
    createdAt: value.createdAt,
    updatedAt: value.updatedAt,
  };
}

export function mapScheduleWriteReceipt(
  value: ClientScheduleWriteReceipt,
): ScheduleWriteReceipt {
  return {
    scheduleId: value.scheduleId,
    revision: value.revision,
    status: mapScheduleStatus(value.status),
    duplicate: value.duplicate === true,
  };
}

export function mapScheduleOccurrencesReceipt(
  value: ClientScheduleOccurrencesReceipt,
): ScheduleOccurrencesReceipt {
  const outcomes: Record<string | number, ScheduleOccurrenceOutcome> = {
    1: 'created',
    2: 'duplicate',
    3: 'skipped',
    4: 'buffered',
    5: 'pending',
    SCHEDULE_OCCURRENCE_OUTCOME_CREATED: 'created',
    SCHEDULE_OCCURRENCE_OUTCOME_DUPLICATE: 'duplicate',
    SCHEDULE_OCCURRENCE_OUTCOME_SKIPPED: 'skipped',
    SCHEDULE_OCCURRENCE_OUTCOME_BUFFERED: 'buffered',
    SCHEDULE_OCCURRENCE_OUTCOME_PENDING: 'pending',
  };
  const skipCodes: Record<string | number, ScheduleOccurrenceSkipCode> = {
    1: 'overlap',
    2: 'buffered',
    3: 'catchup_window_expired',
    4: 'already_succeeded',
    5: 'skipped_by_admission',
    6: 'target_disabled',
    SCHEDULE_OCCURRENCE_SKIP_CODE_OVERLAP: 'overlap',
    SCHEDULE_OCCURRENCE_SKIP_CODE_BUFFERED: 'buffered',
    SCHEDULE_OCCURRENCE_SKIP_CODE_CATCHUP_WINDOW_EXPIRED:
      'catchup_window_expired',
    SCHEDULE_OCCURRENCE_SKIP_CODE_ALREADY_SUCCEEDED: 'already_succeeded',
    SCHEDULE_OCCURRENCE_SKIP_CODE_SKIPPED_BY_ADMISSION: 'skipped_by_admission',
    SCHEDULE_OCCURRENCE_SKIP_CODE_TARGET_DISABLED: 'target_disabled',
  };
  return {
    scheduleId: value.scheduleId,
    commandId: value.commandId,
    duplicate: value.duplicate === true,
    occurrences: (value.occurrences ?? []).map((occurrence) => {
      const outcome = outcomes[occurrence.outcome];
      if (!outcome)
        throw new TypeError('schedule occurrence outcome is invalid');
      let mappedSkipReason:
        | NonNullable<
            ScheduleOccurrencesReceipt['occurrences'][number]['skipReason']
          >
        | undefined;
      if (occurrence.skipReason) {
        const code = skipCodes[occurrence.skipReason.code];
        if (code === undefined)
          throw new TypeError('schedule occurrence skip code is invalid');
        mappedSkipReason = {
          code,
          ...(occurrence.skipReason.execution
            ? { execution: occurrence.skipReason.execution }
            : {}),
          ...(occurrence.skipReason.replacedOccurrenceAt
            ? {
                replacedOccurrenceAt:
                  occurrence.skipReason.replacedOccurrenceAt,
              }
            : {}),
          ...(occurrence.skipReason.finishedAt
            ? { finishedAt: occurrence.skipReason.finishedAt }
            : {}),
          ...(occurrence.skipReason.resolvedVersion
            ? { resolvedVersion: occurrence.skipReason.resolvedVersion }
            : {}),
        };
      }
      return {
        occurrenceAt: occurrence.occurrenceAt,
        outcome,
        ...(occurrence.execution ? { execution: occurrence.execution } : {}),
        ...(occurrence.resolvedVersion
          ? { resolvedVersion: occurrence.resolvedVersion }
          : {}),
        ...(mappedSkipReason ? { skipReason: mappedSkipReason } : {}),
      };
    }),
  };
}

function decodeBytes(value: string): string {
  const binary = atob(value);
  const bytes = Uint8Array.from(binary, (character) => character.charCodeAt(0));
  return new TextDecoder().decode(bytes);
}
