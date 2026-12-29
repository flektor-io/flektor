import type {
  JsonValue,
  StateDiff,
  StateKey,
  StateKeyPage,
  StateLookup,
} from '@flektor-io/contracts';

export function cloneStateValue<T>(value: T): T {
  return structuredClone(value);
}

export function diffState(
  current: StateLookup,
  candidate: JsonValue,
): StateDiff {
  const previous = current?.value;
  return {
    changed: JSON.stringify(previous) !== JSON.stringify(candidate),
    ...(previous === undefined ? {} : { previous }),
    revision: current?.revision ?? 0,
  };
}

export async function getManyStates(
  get: (key: StateKey) => Promise<StateLookup>,
  keys: readonly StateKey[],
): Promise<NonNullable<StateLookup>[]> {
  const values = await Promise.all(keys.map((key) => get(key)));
  return values.filter(
    (value): value is NonNullable<StateLookup> => value !== undefined,
  );
}

export function pageStateKeys(
  available: Iterable<StateKey>,
  after: StateKey | undefined,
  limit: number,
): StateKeyPage {
  const keys = [...available]
    .filter((key) => !after || key > after)
    .slice(0, limit);
  const lastKey = keys.at(-1);
  return {
    keys,
    ...(keys.length === limit && lastKey !== undefined
      ? { nextKey: lastKey }
      : {}),
  };
}
