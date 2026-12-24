import type {
  HydratedState,
  JsonValue,
  PortCallContext,
  StateCommit,
  StateDiff,
  StateHydration,
  StateKey,
  StateKeyPage,
  StateLookup,
  StateMutation,
  StateScope,
  StateStorePort,
} from '@flektor-io/contracts';
import {
  cloneStateValue,
  diffState,
  getManyStates,
  pageStateKeys,
} from './state-store-helpers.js';

export class InMemoryDurableStateStore implements StateStorePort {
  private readonly values = new Map<
    string,
    Map<StateKey, { value: JsonValue; revision: number }>
  >();

  async loadState(
    _context: PortCallContext,
    scope: StateScope,
    _hydration: StateHydration,
  ): Promise<HydratedState> {
    const entries = [...(this.values.get(scopeKey(scope)) ?? new Map())].map(
      ([key, item]) => ({ key, ...cloneStateValue(item) }),
    );
    return {
      scope,
      entries,
      revision: entries.reduce((max, item) => Math.max(max, item.revision), 0),
    };
  }

  async get(
    _context: PortCallContext,
    scope: StateScope,
    key: StateKey,
  ): Promise<StateLookup> {
    const item = this.values.get(scopeKey(scope))?.get(key);
    return item ? { key, ...cloneStateValue(item) } : undefined;
  }

  async fetch(
    context: PortCallContext,
    scope: StateScope,
    key: StateKey,
  ): Promise<StateLookup> {
    return this.get(context, scope, key);
  }
  async diff(
    context: PortCallContext,
    scope: StateScope,
    key: StateKey,
    candidate: JsonValue,
  ): Promise<StateDiff> {
    const current = await this.get(context, scope, key);
    return diffState(current, candidate);
  }
  async getMany(
    context: PortCallContext,
    scope: StateScope,
    keys: readonly StateKey[],
  ) {
    return getManyStates((key) => this.get(context, scope, key), keys);
  }
  async listKeys(
    _context: PortCallContext,
    scope: StateScope,
    after: StateKey | undefined,
    limit: number,
  ): Promise<StateKeyPage> {
    return pageStateKeys(
      this.values.get(scopeKey(scope))?.keys() ?? [],
      after,
      limit,
    );
  }
  async apply(
    _context: PortCallContext,
    mutation: StateMutation,
  ): Promise<StateCommit> {
    const values = this.values.get(scopeKey(mutation.scope)) ?? new Map();
    for (const operation of mutation.operations) {
      if (operation.kind === 'delete') values.delete(operation.key);
      else
        values.set(operation.key, {
          value: cloneStateValue(operation.value ?? null),
          revision: (values.get(operation.key)?.revision ?? 0) + 1,
        });
    }
    this.values.set(scopeKey(mutation.scope), values);
    return {
      revision: Math.max(
        0,
        ...[...values.values()].map((item) => item.revision),
      ),
      duplicate: false,
    };
  }
}

function scopeKey(scope: StateScope): string {
  return `${scope.kind}:${scope.id}`;
}
