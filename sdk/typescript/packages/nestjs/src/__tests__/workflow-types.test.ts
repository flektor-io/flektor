import 'reflect-metadata';
import { describe, expect, it } from 'bun:test';
import { Workflow } from '../decorators.js';
import type { WorkflowRunContext, WorkflowRunner } from '../metadata.js';
import type { JsonObject } from '@flektor-io/types';

interface TypedInput extends JsonObject {
  readonly value: string;
}

interface TypedOutput extends JsonObject {
  readonly value: string;
}

@Workflow<TypedInput, TypedOutput>({
  id: 'typed-workflow',
  version: '1.0.0',
})
class TypedWorkflow implements WorkflowRunner<TypedInput, TypedOutput> {
  run(_context: WorkflowRunContext, input: TypedInput): TypedOutput {
    return { value: input.value.toUpperCase() };
  }
}

// @ts-expect-error A typed workflow decorator requires a run handler.
@Workflow<TypedInput, TypedOutput>({
  id: 'invalid-typed-workflow',
  version: '1.0.0',
})
class InvalidTypedWorkflow {}

// @ts-expect-error The runner input must match the decorator input type.
@Workflow<TypedInput, TypedOutput>({
  id: 'invalid-input-workflow',
  version: '1.0.0',
})
class InvalidInputWorkflow {
  run(_context: WorkflowRunContext, input: string): TypedOutput {
    return { value: input };
  }
}

void InvalidTypedWorkflow;
void InvalidInputWorkflow;

describe('typed NestJS workflows', () => {
  it('accepts typed runners through the public decorator contract', () => {
    const context: WorkflowRunContext = {
      workflowId: 'typed-workflow',
      workflowVersion: '1.0.0',
      signal: new AbortController().signal,
    };

    expect(new TypedWorkflow().run(context, { value: 'flektor' })).toEqual({
      value: 'FLEKTOR',
    });
  });
});
