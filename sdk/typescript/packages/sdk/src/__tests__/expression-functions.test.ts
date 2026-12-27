import { expect, test } from 'bun:test';
import {
  ApplicationExpressionFunctionRegistry,
  ExpressionFunctionError,
} from '../expression-functions.js';

test('batches registered pure functions and returns one result per call key', async () => {
  const registry = new ApplicationExpressionFunctionRegistry();
  registry.register({
    name: 'app.add',
    version: '1',
    args: 2,
    fn: (left, right) => Number(left) + Number(right),
  });

  expect(
    await registry.resolveBatch([
      { callKey: 'key-a', name: 'app.add', version: '1', args: [2, 3] },
      { callKey: 'key-b', name: 'app.add', version: '1', args: [4, 5] },
    ]),
  ).toEqual([
    { callKey: 'key-a', value: 5 },
    { callKey: 'key-b', value: 9 },
  ]);
});

test('validates declarations before workflow registration', () => {
  const registry = new ApplicationExpressionFunctionRegistry();
  const workflow = {
    functions: [{ name: 'app.double', version: '1', args: 1 }],
  };
  expect(() => registry.validateWorkflow(workflow)).toThrow(
    'FLEKTOR.EXPR.FUNCTION_UNREGISTERED',
  );
  registry.register({
    name: 'app.double',
    version: '1',
    args: 1,
    fn: (value) => Number(value) * 2,
  });
  expect(() => registry.validateWorkflow(workflow)).not.toThrow();
});

test('returns stable failures for missing, thrown, and timed out functions', async () => {
  const registry = new ApplicationExpressionFunctionRegistry();
  registry.register({
    name: 'app.fail',
    version: '1',
    args: 0,
    fn: () => {
      throw new ExpressionFunctionError('APP.FAILURE');
    },
  });
  registry.register({
    name: 'app.timeout',
    version: '1',
    args: 0,
    fn: () => new Promise(() => undefined),
  });

  const results = await registry.resolveBatch([
    { callKey: 'missing', name: 'app.missing', version: '1', args: [] },
    { callKey: 'failed', name: 'app.fail', version: '1', args: [] },
    { callKey: 'timeout', name: 'app.timeout', version: '1', args: [] },
  ]);
  expect(results).toEqual([
    { callKey: 'missing', errorCode: 'FUNCTION_UNREGISTERED' },
    { callKey: 'failed', errorCode: 'APP.FAILURE' },
    { callKey: 'timeout', errorCode: 'FUNCTION_TIMEOUT' },
  ]);
});
