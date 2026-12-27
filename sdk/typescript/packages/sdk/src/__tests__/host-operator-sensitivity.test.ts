import { expect, test } from 'bun:test';
import { defineHostOperator } from '../host-operators.js';
import { applyHostOperatorSensitivity } from '../session.js';

test('host operator sensitive paths join workflow redaction paths, including fragments and arrays', () => {
  const operator = defineHostOperator({
    kind: 'APP.TEST:RUN',
    version: '1.0.0',
    effect: 'idempotent',
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
    summary: 'Run a test operation',
    example: {},
    sensitiveInputPaths: ['/headers/0/private'],
    sensitiveOutputPaths: ['/tokens/1'],
    run: async () => ({}),
  });
  const definition = {
    apiVersion: '1.0.0' as const,
    workflow: {
      id: 'redaction',
      entry: ['main'],
      sensitiveData: ['existing.keep'],
    },
    nodes: [{ id: 'main', operation: 'APP.TEST:RUN', input: {} }],
    fragments: {
      child: {
        nodes: [{ id: 'nested', operation: 'APP.TEST:RUN', input: {} }],
      },
    },
  };

  const prepared = applyHostOperatorSensitivity(definition, [
    operator,
  ]) as typeof definition;

  expect(prepared.workflow.sensitiveData).toEqual([
    'existing.keep',
    'fragments.child.nodes.nested.input.headers.0.private',
    'fragments.child.nodes.nested.output.tokens.1',
    'nodes.main.input.headers.0.private',
    'nodes.main.output.tokens.1',
  ]);
});
