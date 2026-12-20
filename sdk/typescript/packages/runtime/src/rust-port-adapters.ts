import type {
  ExecutionStore,
  ExecutionView,
  Job,
  JobConsumer,
  JobDelivery,
  JobQueue,
  JsonObject,
  JsonValue,
  PortCallContext,
} from '@flektor-io/contracts';

export class RustPortAdapters {
  static executionStore(store: ExecutionStore, queue: JobQueue | undefined) {
    return {
      registerWorkflow: async (context: PortCallContext, record: unknown) => {
        const register = store.registerWorkflow;
        if (typeof register !== 'function')
          throw new Error(
            'ExecutionStore does not implement workflow registry persistence',
          );
        return register.call(store, context, record as JsonObject);
      },
      lookupWorkflow: async (
        context: PortCallContext,
        scope: unknown,
        definitionId: unknown,
        selector: unknown,
      ) => {
        const lookup = store.lookupWorkflow;
        if (typeof lookup === 'function')
          return lookup.call(
            store,
            context,
            scope as JsonObject,
            String(definitionId),
            selector as JsonValue,
          );
        throw new Error(
          'ExecutionStore does not implement workflow registry persistence',
        );
      },
      lookupWorkflowForStart: async (
        context: PortCallContext,
        scope: unknown,
        definitionId: unknown,
        selector: unknown,
      ) => {
        const hasLifecycleMutations =
          typeof store.updateWorkflowTag === 'function' ||
          typeof store.setWorkflowVersionDisabled === 'function';
        const lookup =
          store.lookupWorkflowForStart ??
          (hasLifecycleMutations ? undefined : store.lookupWorkflow);
        if (typeof lookup === 'function')
          return lookup.call(
            store,
            context,
            scope as JsonObject,
            String(definitionId),
            selector as JsonValue,
          );
        throw new Error(
          'ExecutionStore does not implement workflow registry persistence',
        );
      },
      updateWorkflowTag: async (
        context: PortCallContext,
        scope: unknown,
        mutation: unknown,
      ) => {
        const update = store.updateWorkflowTag;
        if (typeof update !== 'function')
          throw new Error(
            'ExecutionStore does not implement workflow lifecycle persistence',
          );
        return update.call(
          store,
          context,
          scope as JsonObject,
          mutation as JsonObject,
        );
      },
      setWorkflowVersionDisabled: async (
        context: PortCallContext,
        scope: unknown,
        mutation: unknown,
      ) => {
        const setDisabled = store.setWorkflowVersionDisabled;
        if (typeof setDisabled !== 'function')
          throw new Error(
            'ExecutionStore does not implement workflow lifecycle persistence',
          );
        return setDisabled.call(
          store,
          context,
          scope as JsonObject,
          mutation as JsonObject,
        );
      },
      workflowTagHistory: async (
        context: PortCallContext,
        scope: unknown,
        workflowId: unknown,
        tag: unknown,
      ) => {
        const history = store.workflowTagHistory;
        if (typeof history !== 'function')
          throw new Error(
            'ExecutionStore does not implement workflow lifecycle persistence',
          );
        return history.call(
          store,
          context,
          scope as JsonObject,
          String(workflowId),
          String(tag),
        );
      },
      listWorkflowVersions: async (
        context: PortCallContext,
        scope: unknown,
        query: unknown,
      ) => {
        const list = store.listWorkflowVersions;
        if (typeof list !== 'function')
          throw new Error(
            'ExecutionStore does not implement workflow lifecycle persistence',
          );
        return list.call(
          store,
          context,
          scope as JsonObject,
          query as JsonObject,
        );
      },
      load: async (context: PortCallContext, execution: unknown) => {
        const view = await store.load(
          context,
          execution as Parameters<ExecutionStore['load']>[1],
        );
        return view === undefined
          ? null
          : {
              data: {
                __flektorRustView: RustPortAdapters.viewFromLocal(view),
              },
            };
      },
      pendingGate: async (context: PortCallContext, execution: unknown) => {
        const pendingGate = store.pendingGate;
        if (typeof pendingGate !== 'function') return undefined;
        return pendingGate.call(
          store,
          context,
          execution as Parameters<
            NonNullable<ExecutionStore['pendingGate']>
          >[1],
        );
      },
      holdPendingGate: async (context: PortCallContext, request: unknown) => {
        const holdPendingGate = store.holdPendingGate;
        if (typeof holdPendingGate !== 'function')
          throw new Error(
            'ExecutionStore does not implement pending gate persistence',
          );
        return holdPendingGate.call(
          store,
          context,
          request as Parameters<
            NonNullable<ExecutionStore['holdPendingGate']>
          >[1],
        );
      },
      releasePendingGate: async (
        context: PortCallContext,
        request: unknown,
      ) => {
        const releasePendingGate = store.releasePendingGate;
        if (typeof releasePendingGate !== 'function')
          throw new Error(
            'ExecutionStore does not implement pending gate persistence',
          );
        return releasePendingGate.call(
          store,
          context,
          request as Parameters<
            NonNullable<ExecutionStore['releasePendingGate']>
          >[1],
        );
      },
      listExecutions: async (
        context: PortCallContext,
        workflowId: unknown,
        statuses: unknown,
        limit: unknown,
      ) => {
        const views = await store.listExecutions?.(
          context,
          typeof workflowId === 'string' ? workflowId : undefined,
          Array.isArray(statuses) ? statuses.map(String) : [],
          typeof limit === 'number' ? limit : 100,
        );
        return (views ?? []).map((view) => ({
          data: {
            __flektorRustView: RustPortAdapters.viewFromLocal(view),
          },
        }));
      },
      start: async (
        context: PortCallContext,
        request: Record<string, unknown>,
      ) => {
        const startRequest = {
          execution: request.execution as Parameters<
            ExecutionStore['start']
          >[1]['execution'],
          input: request.input as Parameters<
            ExecutionStore['start']
          >[1]['input'],
          ...(typeof request.workflowId === 'string'
            ? { workflowId: request.workflowId }
            : {}),
          ...(typeof request.workflowVersion === 'string'
            ? { workflowVersion: request.workflowVersion }
            : {}),
          ...(request.rustView && typeof request.rustView === 'object'
            ? { rustView: request.rustView as JsonObject }
            : {}),
        };
        const jobs = Array.isArray(request.jobs)
          ? request.jobs.map((value) =>
              RustPortAdapters.unwrapJob(value as Record<string, unknown>),
            )
          : [];
        const atomicStart = (
          store as ExecutionStore & {
            startWithJobs?: (
              context: PortCallContext,
              request: typeof startRequest,
              jobs: readonly Job[],
            ) => ReturnType<ExecutionStore['start']>;
          }
        ).startWithJobs;
        const receipt =
          typeof atomicStart === 'function'
            ? await atomicStart.call(store, context, startRequest, jobs)
            : await store.start(context, startRequest);
        if (
          !receipt.duplicate &&
          typeof atomicStart !== 'function' &&
          queue !== undefined &&
          jobs.length > 0
        ) {
          for (const job of jobs) await queue.enqueue(context, job);
        }
        return receipt;
      },
      commit: async (
        context: PortCallContext,
        request: Record<string, unknown>,
      ) => {
        const events = RustPortAdapters.events(request.events);
        const transition = {
          ...(request as unknown as Parameters<ExecutionStore['commit']>[1]),
          view: request.view as ExecutionView,
          ...(events === undefined ? {} : { events }),
          value: undefined as void,
        };
        const atomicCommit = (
          store as ExecutionStore & {
            commitWithJobs?: (
              context: PortCallContext,
              transition: Parameters<ExecutionStore['commit']>[1],
              jobs: readonly Job[],
            ) => ReturnType<ExecutionStore['commit']>;
          }
        ).commitWithJobs;
        if (typeof atomicCommit === 'function') {
          const jobs = Array.isArray(request.jobs)
            ? request.jobs.map((value) =>
                RustPortAdapters.unwrapJob(value as Record<string, unknown>),
              )
            : [];
          return atomicCommit.call(store, context, transition, jobs);
        }
        return store.commit(context, transition);
      },
      commitBatch: async (context: PortCallContext, requests: unknown) => {
        if (!Array.isArray(requests))
          throw new TypeError('ExecutionStore commitBatch request is invalid');
        const commitBatch = store.commitBatch;
        if (typeof commitBatch !== 'function')
          throw new Error(
            'ExecutionStore does not implement atomic batch commit',
          );
        const transitions = requests.map((value) => {
          if (
            value === null ||
            typeof value !== 'object' ||
            Array.isArray(value)
          )
            throw new TypeError('ExecutionStore batch transition is invalid');
          const request = value as Record<string, unknown>;
          const events = RustPortAdapters.events(request.events);
          return {
            ...(request as unknown as Parameters<
              NonNullable<ExecutionStore['commitBatch']>
            >[1][number]),
            view: request.view as ExecutionView,
            ...(events === undefined ? {} : { events }),
            value: undefined as void,
          };
        });
        return commitBatch.call(store, context, transitions);
      },
      replayEvents: (context: PortCallContext, execution: unknown) =>
        store.replayEvents?.(
          context,
          execution as Parameters<
            NonNullable<ExecutionStore['replayEvents']>
          >[1],
        ) ?? [],
      replayEventsPage: (
        context: PortCallContext,
        execution: unknown,
        after: unknown,
        limit: number,
      ) =>
        store.replayEventsPage?.(
          context,
          execution as Parameters<
            NonNullable<ExecutionStore['replayEventsPage']>
          >[1],
          typeof after === 'number' ? after : undefined,
          limit,
        ) ?? { events: [] },
      claim: (context: PortCallContext, request: unknown) =>
        store.claim?.(
          context,
          request as Parameters<NonNullable<ExecutionStore['claim']>>[1],
        ),
      renewClaim: (context: PortCallContext, request: unknown) =>
        store.renewClaim?.(
          context,
          request as Parameters<NonNullable<ExecutionStore['renewClaim']>>[1],
        ),
      releaseClaim: (
        context: PortCallContext,
        execution: unknown,
        invocationId: string,
        ownerId: string,
        _engineInstanceId: unknown,
        _engineEpoch: unknown,
        fencingToken: string,
      ) =>
        store.releaseClaim?.(
          context,
          execution as Parameters<
            NonNullable<ExecutionStore['releaseClaim']>
          >[1],
          invocationId,
          ownerId,
          fencingToken,
        ),
      sweepOutbox: (context: PortCallContext) =>
        store.sweepOutbox?.(context) ?? 0,
      retentionMarks: (context: PortCallContext, execution: unknown) =>
        store.retentionMarks?.(
          context,
          execution as Parameters<
            NonNullable<ExecutionStore['retentionMarks']>
          >[1],
        ) ?? undefined,
      compactJournal: (
        context: PortCallContext,
        execution: unknown,
        safeSequence: number,
      ) =>
        store.compactJournal?.(
          context,
          execution as Parameters<
            NonNullable<ExecutionStore['compactJournal']>
          >[1],
          safeSequence,
        ) ?? 0,
      purgeExecution: (
        context: PortCallContext,
        execution: unknown,
        scope: unknown,
      ) =>
        store.purgeExecution?.(
          context,
          execution as Parameters<
            NonNullable<ExecutionStore['purgeExecution']>
          >[1],
          scope as Parameters<NonNullable<ExecutionStore['purgeExecution']>>[2],
        ) ?? { scope, alreadyAbsent: true, removed: 0 },
    };
  }

  private static viewFromLocal(view: ExecutionView): Record<string, unknown> {
    const raw = view as unknown as Record<string, unknown>;
    if (raw.pins && raw.metadata && raw.event && raw.context) return raw;
    const stored = view.data.__flektorRustView;
    if (stored && typeof stored === 'object' && !Array.isArray(stored))
      return {
        ...(stored as Record<string, unknown>),
        revision: view.revision,
      };
    const workflowId =
      view.execution.workflowId ?? String(view.data.workflowId ?? '');
    const version = String(view.data.workflowVersion ?? '1.0.0');
    return {
      execution: view.execution,
      event:
        view.data.input &&
        typeof view.data.input === 'object' &&
        !Array.isArray(view.data.input)
          ? view.data.input
          : {},
      context: {},
      state: {},
      status: view.status,
      revision: view.revision,
      pending_invocations: {},
      metadata: {
        workflowId,
        version,
        namespace: 'default',
        environment: 'default',
      },
      timeline: [],
    };
  }

  private static events(
    value: unknown,
  ): NonNullable<Parameters<ExecutionStore['commit']>[1]['events']> {
    if (!Array.isArray(value)) return [];
    return value.map((event) => {
      const candidate = event as Record<string, unknown>;
      return (candidate.__flektorRustEventEnvelope ?? {
        eventType: String(candidate.kind ?? 'runtime.event'),
        payload: candidate,
      }) as NonNullable<
        Parameters<ExecutionStore['commit']>[1]['events']
      >[number];
    });
  }

  static jobQueue(queue: JobQueue) {
    return {
      enqueue: (context: PortCallContext, value: Record<string, unknown>) =>
        queue.enqueue(context, RustPortAdapters.unwrapJob(value)),
      enqueueAfter: (
        context: PortCallContext,
        value: Record<string, unknown>,
        delayMs: number,
      ) =>
        queue.enqueueAfter(context, RustPortAdapters.unwrapJob(value), delayMs),
    };
  }

  static jobConsumer(queue: JobConsumer, deliveries: Map<string, JobDelivery>) {
    return {
      receiveBatch: async (context: PortCallContext, limit: number) => {
        const items = await queue.receiveBatch(context, limit);
        for (const item of items) deliveries.set(item.deliveryId, item);
        return items.map((item) => ({
          deliveryId: item.deliveryId,
          job: { payload: item.job.payload },
        }));
      },
    };
  }

  static jobControl(deliveries: Map<string, JobDelivery>) {
    return {
      ack: async (
        _context: PortCallContext,
        value: { deliveryId?: string },
      ) => {
        const delivery = value?.deliveryId
          ? deliveries.get(value.deliveryId)
          : undefined;
        if (delivery)
          await delivery.control.ack({
            ..._context,
            deliveryId: delivery.deliveryId,
          });
        if (value?.deliveryId) deliveries.delete(value.deliveryId);
      },
      retry: async (
        context: PortCallContext,
        value: { deliveryId?: string },
        error: Error,
        delayMs: number,
      ) => {
        const delivery = value?.deliveryId
          ? deliveries.get(value.deliveryId)
          : undefined;
        if (delivery)
          await delivery.control.retry(
            { ...context, deliveryId: delivery.deliveryId },
            error,
            delayMs,
          );
      },
    };
  }

  private static unwrapJob(value: Record<string, unknown>): Job {
    const payload = value.payload;
    if (payload && typeof payload === 'object' && !Array.isArray(payload))
      return {
        id: String(value.id ?? `${Date.now()}-${Math.random()}`),
        queue: String(value.queue ?? 'default'),
        payload: payload as JsonObject,
        ...(typeof value.scheduledAt === 'number'
          ? { scheduledAt: value.scheduledAt }
          : {}),
        ...(value.metadata &&
        typeof value.metadata === 'object' &&
        !Array.isArray(value.metadata)
          ? { metadata: value.metadata as JsonObject }
          : {}),
      };
    return value as unknown as Job;
  }
}
