import { expect, test } from 'bun:test';
import {
  cloneStateValue,
  diffState,
  getManyStates,
  pageStateKeys,
} from '../state-store-helpers.js';

test('cloneStateValue isolates nested values', () => {
  const original = { nested: { count: 1 } };
  const copy = cloneStateValue(original);
  copy.nested.count = 2;
  expect(original.nested.count).toBe(1);
});

test('diffState keeps the previous value and revision when unchanged', () => {
  expect(
    diffState({ key: 'count', value: { total: 2 }, revision: 4 }, { total: 2 }),
  ).toEqual({ changed: false, previous: { total: 2 }, revision: 4 });
  expect(diffState(undefined, null)).toEqual({ changed: true, revision: 0 });
});

test('getManyStates keeps order and skips missing values', async () => {
  const values = new Map([
    ['first', { key: 'first', value: 1, revision: 1 }],
    ['third', { key: 'third', value: 3, revision: 1 }],
  ]);

  await expect(
    getManyStates(
      async (key) => values.get(key),
      ['third', 'missing', 'first'],
    ),
  ).resolves.toEqual([
    { key: 'third', value: 3, revision: 1 },
    { key: 'first', value: 1, revision: 1 },
  ]);
});

test('pageStateKeys filters the cursor and reports full pages', () => {
  expect(pageStateKeys(['a', 'b', 'c'], 'a', 2)).toEqual({
    keys: ['b', 'c'],
    nextKey: 'c',
  });
  expect(pageStateKeys(['a', 'b', 'c'], 'a', 3)).toEqual({ keys: ['b', 'c'] });
});
