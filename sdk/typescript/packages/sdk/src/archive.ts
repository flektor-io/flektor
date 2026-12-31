import type {
  ArchiveCommandRequest,
  ArchivedExecutionWire,
  ArchiveScope,
  FlektorControlClient,
  GetArchivedExecutionResponse,
  Scope,
} from '@flektor-io/client';
import { FlektorError } from '@flektor-io/core';

/** An execution and its run. */
export type ArchiveExecution = {
  readonly executionId: string;
  readonly runId: string;
};

export type ArchiveExport = {
  readonly archiveId: string;
  readonly manifestDigest: string;
  /** The last journal sequence that the archive holds. */
  readonly readPoint: number;
  readonly archivedAt: string;
};

export type ArchivePurgeBlocker =
  | 'outbox_unconfirmed'
  | 'activation_required'
  | 'receipt_required'
  | 'live_reference'
  | 'replay_pending'
  | 'read_in_progress'
  | 'hold';

export type ArchivePurgeReceipt = {
  readonly execution: ArchiveExecution;
  readonly archiveId: string;
  readonly commandId: string;
  readonly fingerprint: string;
  readonly verifiedAt: string;
  readonly purgedAt: string;
  readonly duplicate: boolean;
};

export type ArchiveHoldReceipt = {
  readonly execution?: ArchiveExecution | null;
  readonly commandId: string;
  readonly fingerprint: string;
  readonly held: boolean;
  readonly recordedAt: string;
  readonly duplicate: boolean;
};

/** The retention of the application scope. An absent value keeps the Host default. */
export type ArchivePolicySettings = {
  readonly base?: Readonly<Record<string, unknown>> | null;
  /** The age from which a finished execution can be exported. */
  readonly archiveAfterSeconds?: number | null;
  readonly archiveKeepSeconds?: number | null;
  readonly receiptsSeconds?: number | null;
  readonly indexSeconds?: number | null;
  readonly artifactsSeconds?: number | null;
};

export type ArchivePolicy = {
  /** The value that the next write has to expect. */
  readonly revision: number;
  readonly policy: ArchivePolicySettings;
};

export type ArchiveQuery = {
  readonly workflowId?: string;
  /** An RFC 3339 time. */
  readonly archivedAfter?: string;
  /** An RFC 3339 time. */
  readonly archivedBefore?: string;
  readonly terminalStatus?: string;
  readonly archiveId?: string;
  readonly pageSize?: number;
  readonly cursor?: string;
};

export type ArchivedExecutionInfo = {
  readonly archiveId: string;
  readonly execution: ArchiveExecution;
  readonly workflowId: string;
  readonly terminalStatus: string;
  readonly archivedAt: string;
  readonly restoredAt?: string;
  readonly manifestDigest: string;
  readonly source: string;
  readonly ageSeconds: number;
};

export type ArchivePage = {
  readonly executions: readonly ArchivedExecutionInfo[];
  /** Absent on the last page. */
  readonly nextCursor?: string;
};

export type ArchivedHistory = ArchivedExecutionInfo & {
  readonly readPoint: number;
  /** The redacted journal events, in sequence order. */
  readonly events: readonly unknown[];
};

/**
 * Exports, reads, holds, and purges the archive of the application scope.
 *
 * The Host needs the `retention` and `artifacts` modules, S3 artifacts, and business audit.
 */
export class ArchiveOperations {
  constructor(
    private readonly client: FlektorControlClient,
    private readonly scope: Scope,
    private readonly timeoutMs: number | undefined,
  ) {}

  /** Exports a finished execution. The Host has to enable `retention.archive`. */
  async export(execution: ArchiveExecution): Promise<ArchiveExport> {
    return this.invoke('export', { execution });
  }

  /** Removes the database history of an archived execution. */
  async purge(
    execution: ArchiveExecution,
    commandId: string,
  ): Promise<ArchivePurgeReceipt> {
    return this.invoke('purge', { execution, commandId });
  }

  /** Returns what stops the purge of an execution. An empty list means that it can run. */
  async purgeBlockers(
    execution: ArchiveExecution,
  ): Promise<readonly ArchivePurgeBlocker[]> {
    const result = await this.invoke<{ blockers: ArchivePurgeBlocker[] }>(
      'purgeBlockers',
      { execution },
    );
    return result.blockers;
  }

  /** Sets or releases a retention hold on one execution, or on the whole scope without one. */
  async setHold(hold: {
    readonly execution?: ArchiveExecution;
    readonly commandId: string;
    readonly held: boolean;
    /** Required to set a hold. */
    readonly reason?: string;
  }): Promise<ArchiveHoldReceipt> {
    return this.invoke('setHold', hold);
  }

  /** Returns the policy of the scope, or `null` when it uses the Host retention. */
  async policy(): Promise<ArchivePolicy | null> {
    return this.invoke('getPolicy', {});
  }

  /** Writes the policy of the scope. Omit `expectedRevision` for the first write. */
  async setPolicy(write: {
    readonly policy: ArchivePolicySettings;
    readonly expectedRevision?: number;
    readonly commandId: string;
  }): Promise<ArchivePolicy> {
    return this.invoke('setPolicy', write);
  }

  /** Searches the archived executions. */
  async query(query: ArchiveQuery = {}): Promise<ArchivePage> {
    const response = await this.client.queryArchive(
      { ...query, scope: this.archiveScope() },
      this.callOptions(),
    );
    return {
      executions: (response.executions ?? []).map((entry) => this.info(entry)),
      ...(response.nextCursor ? { nextCursor: response.nextCursor } : {}),
    };
  }

  /** Reads an archived execution with its history. */
  async get(execution: ArchiveExecution): Promise<ArchivedHistory> {
    return this.history(
      await this.client.getArchivedExecution(
        { scope: this.archiveScope(), execution },
        this.callOptions(),
      ),
    );
  }

  /** Makes the archived history of an execution readable again. */
  async restore(
    execution: ArchiveExecution,
    commandId: string,
  ): Promise<ArchivedHistory> {
    const response = await this.client.restoreArchive(
      { scope: this.archiveScope(), execution, commandId },
      this.callOptions(),
    );
    return this.history(response.execution);
  }

  private info(entry: ArchivedExecutionWire): ArchivedExecutionInfo {
    return {
      archiveId: entry.archiveId,
      execution: {
        executionId: entry.execution.executionId,
        runId: entry.execution.runId ?? '',
      },
      workflowId: entry.workflowId,
      terminalStatus: entry.terminalStatus,
      archivedAt: entry.archivedAt,
      ...(entry.restoredAt ? { restoredAt: entry.restoredAt } : {}),
      manifestDigest: entry.manifestDigest,
      source: entry.source ?? '',
      ageSeconds: Number(entry.ageSeconds ?? 0),
    };
  }

  private history(response: GetArchivedExecutionResponse): ArchivedHistory {
    return {
      ...this.info(response),
      readPoint: Number(response.readPoint ?? 0),
      events: (response.eventsJson ?? []).map(
        (event) =>
          JSON.parse(Buffer.from(event, 'base64').toString('utf8')) as unknown,
      ),
    };
  }

  private archiveScope(): ArchiveScope {
    return {
      organizationId: this.scope.organization,
      projectId: this.scope.project,
      environment: this.scope.environment,
    };
  }

  private callOptions() {
    return this.timeoutMs === undefined
      ? undefined
      : { timeoutMs: this.timeoutMs };
  }

  private async invoke<T>(
    operation: ArchiveCommandRequest['operation'],
    input: unknown,
  ): Promise<T> {
    const response = await this.client.invokeArchive(
      {
        scope: this.archiveScope(),
        operation,
        inputJson: JSON.stringify(input),
      },
      this.callOptions(),
    );
    if (response.outputJson === undefined)
      throw new FlektorError('INTERNAL', 'the Host returned no archive result');
    return JSON.parse(response.outputJson) as T;
  }
}
