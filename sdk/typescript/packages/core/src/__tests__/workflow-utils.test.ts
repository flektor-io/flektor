import { describe, expect, it } from 'bun:test';
import { condition } from '../expressions.js';
import type { NodeBuilder } from '../node-builder.js';
import {
  addWorkflowNode,
  appendWorkflowEdge,
  endpointFromCondition,
  workflowCallInput,
} from '../workflow-utils.js';
import type { AuthoringDocument } from '../types/document.js';

describe('workflow builder helpers', () => {
  it('builds nodes and appends edges to an authoring document', () => {
    const document: AuthoringDocument = {
      apiVersion: '1.0.0',
      workflow: { id: 'orders', entry: [] },
      nodes: [],
    };
    const builders = new Map<string, NodeBuilder>();

    const inferred = addWorkflowNode(document, builders, 'core.mapping');
    const explicit = addWorkflowNode(document, builders, 'finish', 'core.end');
    appendWorkflowEdge(document, {
      from: { node: 'core', on: 'succeeded' },
      to: 'finish',
    });

    expect(document.nodes.map(({ id, operation }) => [id, operation])).toEqual([
      ['mapping', 'core.mapping'],
      ['finish', 'core.end'],
    ]);
    expect(builders.get('mapping')).toBe(inferred);
    expect(builders.get('finish')).toBe(explicit);
    expect(document.edges).toEqual([
      { from: { node: 'core', on: 'succeeded' }, to: 'finish' },
    ]);
  });

  it('omits absent workflow call values and preserves explicit false', () => {
    expect(
      workflowCallInput({
        workflowId: 'invoice',
        bindVariables: false,
      }),
    ).toEqual({ workflowId: 'invoice', bindVariables: false });
  });

  it('converts nested conditions to edge endpoints recursively', () => {
    expect(
      endpointFromCondition(
        condition.all(
          condition.status('charge', 'succeeded'),
          condition.any(
            condition.status('retry', 'failed'),
            condition.status('review', 'skipped'),
          ),
        ),
      ),
    ).toEqual({
      all: [
        { node: 'charge', on: 'succeeded' },
        {
          any: [
            { node: 'retry', on: 'failed' },
            { node: 'review', on: 'skipped' },
          ],
        },
      ],
    });
  });
});
