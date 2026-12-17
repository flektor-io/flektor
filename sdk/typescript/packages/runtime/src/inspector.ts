import type { JsonObject } from '@flektor-io/contracts';
import {
  createPortCallContext,
  type ExecutionEvent,
  type ExecutionEventPage,
  type ExecutionRef,
  type ExecutionStore,
} from '@flektor-io/contracts';

export type RestartPreview = {
  readonly execution: ExecutionRef;
  readonly status: string;
  readonly revision: number;
  readonly replayable: boolean;
  readonly eventCount: number;
};

export class LocalExecutionInspector {
  private readonly store: ExecutionStore;

  constructor(store: ExecutionStore) {
    this.store = store;
  }

  async timeline(
    execution: ExecutionRef,
    afterSequence = 0,
    limit = 100,
  ): Promise<ExecutionEventPage> {
    const context = createPortCallContext({
      requestId: `timeline:${execution.executionId}`,
    });
    if (this.store.replayEventsPage)
      return this.store.replayEventsPage(
        context,
        execution,
        afterSequence,
        limit,
      );
    const events = ((await this.store.replayEvents?.(context, execution)) ?? [])
      .filter((event) => event.sequence > afterSequence)
      .slice(0, limit);
    const nextSequence = events.at(-1)?.sequence;
    return {
      events,
      ...(events.length === limit && nextSequence !== undefined
        ? { nextSequence }
        : {}),
    };
  }

  async exportReplay(execution: ExecutionRef): Promise<JsonObject> {
    const events =
      (await this.store.replayEvents?.(createPortCallContext(), execution)) ??
      [];
    return {
      schema: 'flektor.replay/v1',
      execution,
      events: events as unknown as JsonObject[],
    };
  }

  async previewRestart(execution: ExecutionRef): Promise<RestartPreview> {
    const view = await this.store.load(createPortCallContext(), execution);
    if (!view)
      throw new Error(`Execution is not found: ${execution.executionId}`);
    const events =
      (await this.store.replayEvents?.(createPortCallContext(), execution)) ??
      [];
    return {
      execution,
      status: view.status,
      revision: view.revision,
      replayable: events.length > 0,
      eventCount: events.length,
    };
  }
}

export function cloneEvents(
  events: readonly ExecutionEvent[],
): readonly ExecutionEvent[] {
  return structuredClone(events);
}
