import type { JsonValue, MaybePromise, PortCallContext } from './common.js';

export type StateScope = {
  readonly kind: 'execution' | 'workflow' | 'tenant';
  readonly id: string;
};

export type StateHydration = 'eager' | 'lazy';

export type StateKey = string;

export type StateEntry = {
  readonly key: StateKey;
  readonly value: JsonValue;
  readonly revision: number;
};

export type StateLookup = StateEntry | undefined;

export type StateDiff = {
  readonly changed: boolean;
  readonly previous?: JsonValue;
  readonly revision: number;
};

export type StateOperation = {
  readonly kind: 'set' | 'delete';
  readonly key: StateKey;
  readonly value?: JsonValue;
};

export type StateMutation = {
  readonly scope: StateScope;
  readonly operations: readonly StateOperation[];
  readonly fencingToken?: string;
};

export type StateCommit = {
  readonly revision: number;
  readonly duplicate: boolean;
};

export type HydratedState = {
  readonly scope: StateScope;
  readonly entries: readonly StateEntry[];
  readonly revision: number;
};

export type StateKeyPage = {
  readonly keys: readonly StateKey[];
  readonly nextKey?: StateKey;
};

export interface StateStorePort {
  loadState(
    context: PortCallContext,
    scope: StateScope,
    hydration: StateHydration,
  ): MaybePromise<HydratedState>;
  fetch(
    context: PortCallContext,
    scope: StateScope,
    key: StateKey,
    revision: number,
  ): MaybePromise<StateLookup>;
  get(
    context: PortCallContext,
    scope: StateScope,
    key: StateKey,
  ): MaybePromise<StateLookup>;
  diff(
    context: PortCallContext,
    scope: StateScope,
    key: StateKey,
    candidate: JsonValue,
  ): MaybePromise<StateDiff>;
  getMany(
    context: PortCallContext,
    scope: StateScope,
    keys: readonly StateKey[],
  ): MaybePromise<readonly StateEntry[]>;
  listKeys(
    context: PortCallContext,
    scope: StateScope,
    after: StateKey | undefined,
    limit: number,
  ): MaybePromise<StateKeyPage>;
  apply(
    context: PortCallContext,
    mutation: StateMutation,
  ): MaybePromise<StateCommit>;
}
