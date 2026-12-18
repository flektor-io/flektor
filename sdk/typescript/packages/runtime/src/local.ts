import { randomUUID } from 'node:crypto';
import { mkdir, readFile, rename, writeFile } from 'node:fs/promises';
import { dirname } from 'node:path';
import type { JsonObject, JsonValue } from '@flektor-io/contracts';
import {
  type ExecutionEvent,
  type ExecutionEventPage,
  type ExecutionRef,
  type ExecutionStore,
  type ExecutionView,
  FlektorPortError,
  type InvocationReceipt,
  type NodeClaim,
  type NodeClaimRenewal,
  type NodeClaimRequest,
  type NormalizedTransition,
  type PendingGate,
  type PendingGateHoldRequest,
  type PendingGateReceipt,
  type PendingGateReleaseRequest,
  type PendingGateScope,
  type PortCallContext,
  type RetentionMarks,
  type StartRequest,
  type SuccessfulExecutionRef,
  type TimestampMs,
  type TransitionCommit,
} from '@flektor-io/contracts';
import {
  lookupWorkflowRecord,
  registerWorkflowRecord,
} from './workflow-registry.js';
import { nextFencingToken } from './fencing-token.js';

export type LocalStoreOptions = {
  readonly path?: string;
};

type ExecutionRecord = {
  view: ExecutionView;
  scope?: PendingGateScope;
  pendingGate?: PendingGate;
  pendingGateCommands?: Record<string, PendingGateCommandRecord>;
  transitions: Array<{
    transitionId: string;
    revision: number;
    value: JsonValue;
  }>;
  events: ExecutionEvent[];
  claims: Record<string, NodeClaim>;
  nextSequence: number;
};

type PendingGateCommandRecord = {
  readonly kind: 'hold' | 'release';
  readonly gateId: string;
  readonly receipt: PendingGateReceipt;
};

type ExecutionFile = {
  executions: Record<string, ExecutionRecord>;
  workflowRegistry?: Record<string, JsonObject>;
};

export class FileExecutionStore implements ExecutionStore {
  private readonly path: string | undefined;
  private readonly ready: Promise<void>;
  private writeTail: Promise<void> = Promise.resolve();
  private data: ExecutionFile = { executions: {} };

  constructor(options: LocalStoreOptions) {
    this.path = options.path;
    this.ready = this.loadFile();
  }

  capabilities() {
    return {
      atomicCommit: true,
      idempotentCommit: true,
      claims: true,
      eventDelivery: true,
      maintenance: true,
    } as const;
  }

  async registerWorkflow(_context: PortCallContext, record: JsonObject) {
    await this.ready;
    const records = new Map(Object.entries(this.data.workflowRegistry ?? {}));
    const decision = registerWorkflowRecord(records, record);
    this.data.workflowRegistry = Object.fromEntries(records);
    await this.flush();
    return decision;
  }

  async lookupWorkflow(
    _context: PortCallContext,
    scope: JsonObject,
    definitionId: string,
    selector: JsonValue,
  ) {
    await this.ready;
    return lookupWorkflowRecord(
      new Map(Object.entries(this.data.workflowRegistry ?? {})),
      scope,
      definitionId,
      selector,
    );
  }

  async load(
    _context: PortCallContext,
    execution: ExecutionRef,
  ): Promise<ExecutionView | undefined> {
    await this.ready;
    const record = this.data.executions[keyOf(execution)];
    return record ? clone(record.view) : undefined;
  }

  async start(
    _context: PortCallContext,
    request: StartRequest,
  ): Promise<InvocationReceipt> {
    await this.ready;
    const key = keyOf(request.execution);
    const existing = this.data.executions[key];
    if (existing)
      return {
        execution: existing.view.execution,
        revision: existing.view.revision,
        duplicate: true,
      };
    const rustRevision = request.rustView?.revision;
    const revision =
      typeof rustRevision === 'number' &&
      Number.isSafeInteger(rustRevision) &&
      rustRevision >= 0
        ? rustRevision
        : 0;
    const view: ExecutionView = {
      execution: request.execution,
      revision,
      status: 'running',
      data: {
        input: request.input,
        ...(request.workflowId === undefined
          ? {}
          : { workflowId: request.workflowId }),
        ...(request.workflowVersion === undefined
          ? {}
          : { workflowVersion: request.workflowVersion }),
        ...(request.rustView === undefined
          ? {}
          : { __flektorRustView: request.rustView }),
      },
      timeline: [],
    };
    this.data.executions[key] = {
      view,
      scope: scopeFromContext(_context),
      transitions: [],
      events: [],
      claims: {},
      nextSequence: 1,
    };
    await this.flush();
    return { execution: request.execution, revision, duplicate: false };
  }

  async commit(
    _context: PortCallContext,
    transition: NormalizedTransition<void>,
  ): Promise<TransitionCommit> {
    await this.ready;
    const key = keyOf(transition.execution);
    const record = this.data.executions[key];
    if (!record) throw unavailable('execution does not exist');
    const result = applyTransition(record, transition);
    if (result.changed) await this.flush();
    return result.commit;
  }

  async replayEvents(
    _context: PortCallContext,
    execution: ExecutionRef,
  ): Promise<readonly ExecutionEvent[]> {
    await this.ready;
    const record = this.data.executions[keyOf(execution)];
    return clone(record?.events ?? []);
  }

  async commitBatch(
    _context: PortCallContext,
    transitions: readonly NormalizedTransition<void>[],
  ): Promise<readonly TransitionCommit[]> {
    await this.ready;
    const working = new Map<string, ExecutionRecord>();
    const results: TransitionCommit[] = [];
    for (const transition of transitions) {
      const key = keyOf(transition.execution);
      const source = working.get(key) ?? this.data.executions[key];
      if (!source) throw unavailable('execution does not exist');
      const record = clone(source);
      const result = applyTransition(record, transition);
      results.push(result.commit);
      if (result.changed) working.set(key, record);
    }
    for (const [key, record] of working) this.data.executions[key] = record;
    if (working.size > 0) await this.flush();
    return results;
  }

  async lastSuccessfulExecution(
    _context: PortCallContext,
    workflowId: string,
    from: TimestampMs,
    until: TimestampMs,
  ): Promise<SuccessfulExecutionRef | undefined> {
    await this.ready;
    const item = Object.values(this.data.executions)
      .filter(
        (record) =>
          record.view.execution.workflowId === workflowId &&
          record.view.status === 'completed',
      )
      .map((record) => ({ record, finishedAt: finishedAt(record.view) }))
      .filter(
        (item): item is { record: ExecutionRecord; finishedAt: number } =>
          item.finishedAt !== undefined &&
          item.finishedAt >= from &&
          item.finishedAt <= until,
      )
      .sort((left, right) => right.finishedAt - left.finishedAt)[0];
    return item === undefined
      ? undefined
      : { execution: item.record.view.execution, finishedAt: item.finishedAt };
  }

  async sweepOutbox(_context: PortCallContext): Promise<number> {
    return 0;
  }

  async pendingGate(
    context: PortCallContext,
    execution: ExecutionRef,
  ): Promise<PendingGate | undefined> {
    await this.ready;
    const record = this.data.executions[keyOf(execution)];
    if (
      record !== undefined &&
      !sameScope(
        record.scope ?? scopeFromContext(context),
        scopeFromContext(context),
      )
    )
      throw conflict('execution is not visible in the requested scope');
    const gate = record?.pendingGate;
    return gate === undefined ? undefined : clone(gate);
  }

  async holdPendingGate(
    context: PortCallContext,
    request: PendingGateHoldRequest,
  ): Promise<PendingGateReceipt> {
    await this.ready;
    const record = this.data.executions[keyOf(request.execution)];
    if (!record) throw unavailable('execution does not exist');
    const duplicate = previousPendingGateCommand(record, 'hold', request);
    if (duplicate !== undefined) return duplicate;
    if (!sameScope(record.scope ?? scopeFromContext(context), request.scope))
      throw conflict('execution is not visible in the requested scope');
    if (record.pendingGate?.state === 'held')
      throw conflict('pending gate is already held');
    if (
      Object.values(record.claims).some(
        (claim) => claim.expiresAt > request.now,
      )
    )
      throw gateNotAdmissible();
    if (record.view.revision !== request.expectedRevision)
      throw conflict('execution revision does not match the expected revision');
    const gate: PendingGate = {
      gateId: request.gateId,
      execution: clone(request.execution),
      scope: clone(request.scope),
      state: 'held',
      reason: request.reason,
      revision: request.expectedRevision + 1,
      createdAt: request.now,
    };
    const receipt: PendingGateReceipt = { gate, duplicate: false };
    record.pendingGate = clone(gate);
    record.view = appendPendingGateEvent(
      record.view,
      'pending_gate.held',
      gate,
      request.now,
      gate.revision,
    );
    record.pendingGateCommands = {
      ...(record.pendingGateCommands ?? {}),
      [request.idempotencyKey]: {
        kind: 'hold',
        gateId: request.gateId,
        receipt,
      },
    };
    await this.flush();
    return clone(receipt);
  }

  async releasePendingGate(
    context: PortCallContext,
    request: PendingGateReleaseRequest,
  ): Promise<PendingGateReceipt> {
    await this.ready;
    const record = this.data.executions[keyOf(request.execution)];
    if (!record) throw unavailable('execution does not exist');
    const duplicate = previousPendingGateCommand(record, 'release', request);
    if (duplicate !== undefined) return duplicate;
    if (!sameScope(record.scope ?? scopeFromContext(context), request.scope))
      throw conflict('execution is not visible in the requested scope');
    const current = record.pendingGate;
    if (
      current === undefined ||
      current.state !== 'held' ||
      current.gateId !== request.gateId ||
      !sameScope(current.scope, request.scope) ||
      current.revision !== request.expectedRevision ||
      record.view.revision !== request.expectedRevision
    )
      throw conflict(
        'pending gate revision does not match the expected revision',
      );
    const gate: PendingGate = {
      ...clone(current),
      state: 'released',
      revision: request.expectedRevision + 1,
      releasedAt: request.now,
    };
    const receipt: PendingGateReceipt = { gate, duplicate: false };
    record.pendingGate = clone(gate);
    record.view = appendPendingGateEvent(
      record.view,
      'pending_gate.released',
      gate,
      request.now,
      gate.revision,
    );
    record.pendingGateCommands = {
      ...(record.pendingGateCommands ?? {}),
      [request.idempotencyKey]: {
        kind: 'release',
        gateId: request.gateId,
        receipt,
      },
    };
    await this.flush();
    return clone(receipt);
  }

  async claim(
    _context: PortCallContext,
    request: NodeClaimRequest,
  ): Promise<NodeClaim | undefined> {
    await this.ready;
    const record = this.data.executions[keyOf(request.execution)];
    if (!record) throw unavailable('execution does not exist');
    if (record.pendingGate?.state === 'held') throw gateNotAdmissible();
    const current = record.claims[request.node];
    if (current && current.expiresAt > request.now) return undefined;
    const claim: NodeClaim = {
      ...request,
      fencingToken: nextFencingToken(
        current?.fencingToken,
        request.fencingToken,
      ),
      expiresAt: request.now + request.leaseDurationMs,
    };
    record.claims[request.node] = claim;
    await this.flush();
    return clone(claim);
  }

  async renewClaim(
    _context: PortCallContext,
    request: NodeClaimRenewal,
  ): Promise<NodeClaim | undefined> {
    await this.ready;
    const record = this.data.executions[keyOf(request.execution)];
    if (!record) throw unavailable('execution does not exist');
    const found = Object.entries(record.claims).find(
      ([, claim]) => claim.invocationId === request.invocationId,
    );
    const [claimKey, current] = found ?? [];
    if (
      !claimKey ||
      !current ||
      current.ownerId !== request.ownerId ||
      current.fencingToken !== request.fencingToken
    )
      return undefined;
    const claim = {
      ...current,
      now: request.now,
      leaseDurationMs: request.leaseDurationMs,
      expiresAt: request.now + request.leaseDurationMs,
    };
    record.claims[claimKey] = claim;
    await this.flush();
    return clone(claim);
  }

  async releaseClaim(
    _context: PortCallContext,
    execution: ExecutionRef,
    invocationId: string,
    ownerId: string,
    fencingToken: string,
  ): Promise<void> {
    await this.ready;
    const record = this.data.executions[keyOf(execution)];
    if (!record) return;
    const claimKey = Object.entries(record.claims).find(
      ([, claim]) => claim.invocationId === invocationId,
    )?.[0];
    const current =
      claimKey === undefined ? undefined : record.claims[claimKey];
    if (
      claimKey !== undefined &&
      current?.ownerId === ownerId &&
      current.fencingToken === fencingToken
    ) {
      record.claims[claimKey] = { ...current, expiresAt: 0 };
      await this.flush();
    }
  }

  async replayEventsPage(
    _context: PortCallContext,
    execution: ExecutionRef,
    afterSequence = 0,
    limit: number,
  ): Promise<ExecutionEventPage> {
    const events = await this.replayEvents(_context, execution);
    const page = events
      .filter((event) => event.sequence > afterSequence)
      .slice(0, limit);
    const nextSequence = page.at(-1)?.sequence;
    return {
      events: page,
      ...(page.length === limit && nextSequence !== undefined
        ? { nextSequence }
        : {}),
    };
  }

  async retentionMarks(
    _context: PortCallContext,
    execution: ExecutionRef,
  ): Promise<RetentionMarks | undefined> {
    await this.ready;
    const events = this.data.executions[keyOf(execution)]?.events ?? [];
    return { safeSequence: events.at(0)?.sequence ?? 0 };
  }

  async compactJournal(
    _context: PortCallContext,
    execution: ExecutionRef,
    safeSequence: number,
  ): Promise<number> {
    await this.ready;
    const record = this.data.executions[keyOf(execution)];
    if (!record) return 0;
    const before = record.events.length;
    record.events = record.events.filter(
      (event) => event.sequence > safeSequence,
    );
    record.view = {
      ...record.view,
      timeline: record.events.map((event) => ({ event: event.event })),
    };
    if (record.events.length !== before) await this.flush();
    return before - record.events.length;
  }

  async purgeExecution(
    _context: PortCallContext,
    execution: ExecutionRef,
    scope: 'journalOnly' | 'resultAndJournal' | 'everything',
  ) {
    await this.ready;
    const key = keyOf(execution);
    const record = this.data.executions[key];
    const absent = record === undefined;
    if (!record) return { scope, alreadyAbsent: true, removed: 0 };
    if (scope === 'everything') delete this.data.executions[key];
    else {
      record.events = [];
      record.transitions = [];
      record.view = {
        ...record.view,
        timeline: [],
        data:
          scope === 'journalOnly'
            ? record.view.data
            : withoutResult(record.view.data),
      };
    }
    await this.flush();
    return { scope, alreadyAbsent: absent, removed: 1 };
  }

  private async loadFile(): Promise<void> {
    if (this.path === undefined) return;
    try {
      this.data = JSON.parse(
        await readFile(this.path, 'utf8'),
      ) as ExecutionFile;
      this.data.workflowRegistry ??= {};
      for (const record of Object.values(this.data.executions)) {
        record.events ??= [];
        record.claims ??= {};
        record.pendingGateCommands ??= {};
        record.scope ??= { namespace: 'default', environment: 'default' };
        record.nextSequence ??= (record.events.at(-1)?.sequence ?? 0) + 1;
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
      await this.flush();
    }
  }

  private async flush(): Promise<void> {
    const path = this.path;
    if (path === undefined) return;
    const write = this.writeTail.then(() =>
      atomicWrite(path, JSON.stringify(this.data)),
    );
    this.writeTail = write.catch(() => undefined);
    await write;
  }
}

/** Volatile ExecutionStore used when no persistence adapter is configured. */
export class InMemoryExecutionStore extends FileExecutionStore {
  constructor() {
    super({});
  }
}

function keyOf(execution: ExecutionRef): string {
  return `${execution.workflowId ?? ''}:${execution.executionId}:${execution.runId ?? ''}`;
}
function clone<T>(value: T): T {
  return structuredClone(value);
}

function applyTransition(
  record: ExecutionRecord,
  transition: NormalizedTransition<void>,
): { commit: TransitionCommit; changed: boolean } {
  const duplicate = record.transitions.find(
    (item) => item.transitionId === transition.transitionId,
  );
  if (duplicate)
    return {
      commit: {
        execution: transition.execution,
        revision: duplicate.revision,
        duplicate: true,
      },
      changed: false,
    };
  if (record.view.revision !== transition.expectedRevision)
    throw new FlektorPortError({
      code: 'EXECUTION_REVISION_CONFLICT',
      message: `Expected revision ${transition.expectedRevision}, found ${record.view.revision}`,
      kind: 'conflict',
      retryable: true,
    });
  const revision = record.view.revision + 1;
  const events = (transition.events ?? []).map((event, index) => ({
    sequence: record.nextSequence + index,
    event: clone(event),
  }));
  record.view = {
    ...clone(transition.view),
    revision,
    timeline: [
      ...(record.view.timeline ?? []),
      ...events.map(({ event }) => ({ event })),
    ],
  };
  record.events.push(...events);
  record.nextSequence += events.length;
  record.transitions.push({
    transitionId: transition.transitionId,
    revision,
    value: null,
  });
  return {
    commit: { execution: transition.execution, revision, duplicate: false },
    changed: true,
  };
}

function finishedAt(view: ExecutionView): number | undefined {
  const value = view.data.finishedAt;
  return typeof value === 'number' ? value : undefined;
}

function withoutResult(data: JsonObject): JsonObject {
  const retained = { ...data };
  delete retained.output;
  delete retained.error;
  return retained;
}

async function atomicWrite(path: string, content: string): Promise<void> {
  await mkdir(dirname(path), { recursive: true });
  const temporary = `${path}.${randomUUID()}.tmp`;
  await writeFile(temporary, content, 'utf8');
  await rename(temporary, path);
}

function unavailable(message: string): FlektorPortError {
  return new FlektorPortError({
    code: 'EXECUTION_NOT_FOUND',
    message,
    kind: 'unavailable',
    retryable: true,
  });
}

function scopeFromContext(context: PortCallContext): PendingGateScope {
  const metadata = context.metadata;
  return {
    namespace:
      typeof metadata?.namespace === 'string' ? metadata.namespace : 'default',
    environment:
      typeof metadata?.environment === 'string'
        ? metadata.environment
        : 'default',
  };
}

function sameScope(
  left: PendingGateScope | undefined,
  right: PendingGateScope,
): boolean {
  return (
    left?.namespace === right.namespace &&
    left?.environment === right.environment
  );
}

function previousPendingGateCommand(
  record: ExecutionRecord,
  kind: PendingGateCommandRecord['kind'],
  request: PendingGateHoldRequest | PendingGateReleaseRequest,
): PendingGateReceipt | undefined {
  if (request.idempotencyKey.trim().length === 0)
    throw new FlektorPortError({
      code: 'IDEMPOTENCY_KEY_REQUIRED',
      message: 'idempotencyKey is required',
      kind: 'conflict',
      retryable: true,
    });
  const previous = record.pendingGateCommands?.[request.idempotencyKey];
  if (previous === undefined) return undefined;
  if (previous.kind !== kind || previous.gateId !== request.gateId)
    throw conflict(
      'idempotency key conflicts with an existing pending gate command',
    );
  return { ...clone(previous.receipt), duplicate: true };
}

function appendPendingGateEvent(
  view: ExecutionView,
  eventType: string,
  gate: PendingGate,
  now: TimestampMs,
  revision: number,
): ExecutionView {
  return {
    ...view,
    revision,
    timeline: [
      ...(view.timeline ?? []),
      {
        event: {
          eventType,
          payload: {
            gateId: gate.gateId,
            state: gate.state,
            reason: gate.reason,
            revision: gate.revision,
          },
          occurredAt: now,
        },
      },
    ],
  };
}

function conflict(message: string): FlektorPortError {
  return new FlektorPortError({
    code: 'EXECUTION_REVISION_CONFLICT',
    message,
    kind: 'conflict',
    retryable: true,
  });
}

function gateNotAdmissible(): FlektorPortError {
  return new FlektorPortError({
    code: 'PENDING_GATE_NOT_ADMISSIBLE',
    message: 'pending gate cannot be applied to an already-running execution',
    kind: 'retryable',
    retryable: true,
  });
}
