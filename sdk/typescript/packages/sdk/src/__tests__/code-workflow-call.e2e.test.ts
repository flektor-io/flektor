import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { describe, expect, it, setDefaultTimeout } from 'bun:test';
import { defineCodeWorkflow } from '@flektor-io/code';
import type { LogRecord } from '@flektor-io/contracts';
import type { JsonObject } from '@flektor-io/types';
import { Workflow } from '../authoring.js';
import { Flektor } from '../session.js';

setDefaultTimeout(30_000);

const scope = {
  organization: 'test-org',
  project: 'sdk-02-code-workflow-call',
  environment: 'test',
};
const codeVersion = '1.0.0';
const conformance = JSON.parse(
  readFileSync(
    resolve(
      import.meta.dirname,
      '../../../../../metadata/conformance/native-bridge-conformance.json',
    ),
    'utf8',
  ),
) as {
  codeWorkflow: {
    child: {
      id: string;
      version: string;
      inputSchema: JsonObject;
      outputSchema: JsonObject;
    };
    document: unknown;
    input: { value: number };
    expectedOutput: { value: number };
  };
};

function managedHost(): Promise<Flektor> {
  return Flektor.create({ scope, startupTimeoutMs: 20_000 });
}

function deferred(): { promise: Promise<void>; resolve: () => void } {
  let resolve!: () => void;
  const promise = new Promise<void>((resolvePromise) => {
    resolve = resolvePromise;
  });
  return { promise, resolve };
}

async function waitFor(
  promise: Promise<void>,
  message: string,
  timeoutMs = 10_000,
): Promise<void> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    await Promise.race([
      promise,
      new Promise<never>((_resolve, reject) => {
        timer = setTimeout(() => reject(new Error(message)), timeoutMs);
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

describe('TypeScript Code workflows called from a managed Host Graph', () => {
  it('matches the shared Code workflow conformance fixture', async () => {
    const host = await managedHost();
    try {
      const child = conformance.codeWorkflow.child;
      await host.register(
        defineCodeWorkflow<{ value: number }, { value: number }>({
          id: child.id,
          version: child.version,
          inputSchema: child.inputSchema,
          outputSchema: child.outputSchema,
          run: async (_context, input) => input,
        }),
      );
      const registration = await host.register(
        Workflow.fromJSON(conformance.codeWorkflow.document as never),
      );
      const result = await host.run(
        registration,
        conformance.codeWorkflow.input,
      );

      expect(result.status).toBe('succeeded');
      expect(result.output).toEqual(conformance.codeWorkflow.expectedOutput);
    } finally {
      await host.close();
    }
  });

  it('delivers each workflow log once to a lone log sink', async () => {
    // Arrange
    const records: LogRecord[] = [];
    const host = await Flektor.create({
      scope,
      startupTimeoutMs: 20_000,
      adapters: {
        observability: {
          logSink: {
            emit: (_context, record) => {
              records.push(record);
            },
          },
        },
      },
    });
    const registration = await host.register(
      defineCodeWorkflow<JsonObject, { done: boolean }>({
        id: 'logged-order',
        version: codeVersion,
        run: async (context) => {
          await context.log('info', 'received', { total: 2 });
          await context.sleep(10);
          await context.log('warn', 'resumed');
          return { done: true };
        },
      }),
    );

    // Act
    const result = await host.run(registration, {});
    await host.close();

    // Assert
    expect(result.status).toBe('succeeded');
    expect(records).toMatchObject([
      {
        level: 'info',
        message: 'received',
        fields: { total: 2 },
        workflowId: 'logged-order',
        attributes: { executionId: result.executionId },
      },
      { level: 'warn', message: 'resumed', workflowId: 'logged-order' },
    ]);
  });

  it('maps a registered child by workflow ID and version with terminal metadata', async () => {
    const host = await managedHost();
    try {
      const childId = 'sdk-02-mapped-code-child';
      const child = defineCodeWorkflow<{ amount: number }, { total: number }>({
        id: childId,
        version: codeVersion,
        inputSchema: {
          type: 'object',
          required: ['amount'],
          properties: { amount: { type: 'number' } },
          additionalProperties: false,
        },
        outputSchema: {
          type: 'object',
          required: ['total'],
          properties: { total: { type: 'number' } },
          additionalProperties: false,
        },
        run: async (_context, input) => ({ total: input.amount * 2 }),
      });
      await host.register(child);

      const parent = Workflow.create('sdk-02-mapped-code-parent').entry('call');
      const call = parent
        .workflowCall('call', {
          workflowId: childId,
          version: codeVersion,
          input: { map: { amount: '@event.amount' } },
          output: {
            map: {
              total: '@node.call.output.total',
              childWorkflowId: '@node.call.output.workflowId',
              childExecutionId: '@node.call.output.executionId',
              childRunId: '@node.call.output.runId',
              childVersion: '@node.call.output.version',
              childStatus: '@node.call.output.workflowStatus',
              receiptOutcome: '@node.call.output.receiptOutcome',
            },
          },
        })
        .handle();
      const finish = parent
        .node('finish', 'core.end')
        .input({
          total: call.output('total'),
          childWorkflowId: call.output('childWorkflowId'),
          childExecutionId: call.output('childExecutionId'),
          childRunId: call.output('childRunId'),
          childVersion: call.output('childVersion'),
          childStatus: call.output('childStatus'),
          receiptOutcome: call.output('receiptOutcome'),
        })
        .handle();
      parent.edge(call.succeeded(), finish);

      const registration = await host.register(parent);
      const result = await host.run(registration, { amount: 21 });

      expect(result.status).toBe('succeeded');
      expect(result.output).toMatchObject({
        total: 42,
        childWorkflowId: childId,
        childVersion: codeVersion,
        childStatus: 'succeeded',
      });
      expect(result.output).toMatchObject({
        childExecutionId: expect.any(String),
        childRunId: expect.any(String),
        receiptOutcome: expect.any(String),
      });
    } finally {
      await host.close();
    }
  });

  it('routes a failed Code child by its terminal status metadata', async () => {
    const host = await managedHost();
    try {
      const childId = 'sdk-02-failing-code-child';
      await host.register(
        defineCodeWorkflow<Record<string, never>, { done: boolean }>({
          id: childId,
          version: codeVersion,
          inputSchema: { type: 'object', additionalProperties: false },
          outputSchema: {
            type: 'object',
            required: ['done'],
            properties: { done: { type: 'boolean' } },
            additionalProperties: false,
          },
          run: async () => {
            throw new Error('expected Code child failure');
          },
        }),
      );

      const parent = Workflow.create('sdk-02-failing-code-parent').entry(
        'call',
      );
      const call = parent
        .workflowCall('call', {
          workflowId: childId,
          version: codeVersion,
          input: { map: {} },
        })
        .handle();
      const routed = parent
        .node('child-failed', 'core.end')
        .input({
          route: 'child-failed',
          childStatus: call.output('workflowStatus'),
        })
        .handle();
      const unexpectedSuccess = parent
        .node('child-succeeded', 'core.end')
        .input({ route: 'unexpected-success' })
        .handle();
      parent.edge(
        {
          node: 'call',
          on: 'succeeded',
          when: { $eq: ['@node.call.output.workflowStatus', 'failed'] },
        },
        routed,
      );
      parent.edge(
        {
          node: 'call',
          on: 'succeeded',
          when: { $eq: ['@node.call.output.workflowStatus', 'succeeded'] },
        },
        unexpectedSuccess,
      );

      const registration = await host.register(parent);
      const result = await host.run(registration, {});

      expect(result.status).toBe('succeeded');
      expect(result.output).toEqual({
        route: 'child-failed',
        childStatus: 'failed',
      });
    } finally {
      await host.close();
    }
  });

  it('cancels the active Code child when its parent execution is cancelled', async () => {
    const host = await managedHost();
    const childStarted = deferred();
    const childRelease = deferred();
    try {
      const childId = 'sdk-02-cancellable-code-child';
      await host.register(
        defineCodeWorkflow<Record<string, never>, { done: boolean }>({
          id: childId,
          version: codeVersion,
          inputSchema: { type: 'object', additionalProperties: false },
          outputSchema: {
            type: 'object',
            required: ['done'],
            properties: { done: { type: 'boolean' } },
            additionalProperties: false,
          },
          run: async () => {
            childStarted.resolve();
            await childRelease.promise;
            return { done: true };
          },
        }),
      );

      const parent = Workflow.create('sdk-02-cancel-code-parent').entry('call');
      parent.workflowCall('call', {
        workflowId: childId,
        version: codeVersion,
        input: { map: {} },
      });
      const registration = await host.register(parent);
      const execution = await host.start(registration, {});

      await waitFor(childStarted.promise, 'Code child did not start');
      await execution.cancel('SDK-02 parent cancellation');
      const result = await execution.result();

      expect(result.status).toBe('cancelled');
    } finally {
      childRelease.resolve();
      await host.close();
    }
  });

  it('rejects an invalid child input before invoking its Code callback', async () => {
    const host = await managedHost();
    let callbackCalls = 0;
    try {
      const childId = 'sdk-02-schema-code-child';
      await host.register(
        defineCodeWorkflow<{ value: string }, { accepted: boolean }>({
          id: childId,
          version: codeVersion,
          inputSchema: {
            type: 'object',
            required: ['value'],
            properties: { value: { type: 'string' } },
            additionalProperties: false,
          },
          outputSchema: {
            type: 'object',
            required: ['accepted'],
            properties: { accepted: { type: 'boolean' } },
            additionalProperties: false,
          },
          run: async () => {
            callbackCalls += 1;
            return { accepted: true };
          },
        }),
      );

      const parent = Workflow.create('sdk-02-invalid-code-input-parent').entry(
        'call',
      );
      const call = parent
        .workflowCall('call', {
          workflowId: childId,
          version: codeVersion,
          input: { map: { value: 42 } },
        })
        .handle();
      const finish = parent
        .node('finish', 'core.end')
        .input({ childStatus: call.output('workflowStatus') })
        .handle();
      parent.edge(call.succeeded(), finish);

      const registration = await host.register(parent);
      const result = await host.run(registration, {});

      expect(callbackCalls).toBe(0);
      expect(result.output).toEqual({ childStatus: 'failed' });
    } finally {
      await host.close();
    }
  });

  it('bounds a child call by the calling node timeout', async () => {
    const host = await Flektor.create({
      scope,
      startupTimeoutMs: 20_000,
      worker: { concurrency: 2 },
    });
    const childStarted = deferred();
    const childRelease = deferred();
    try {
      const childId = 'sdk-02-timeout-code-child';
      await host.register(
        defineCodeWorkflow<Record<string, never>, { done: boolean }>({
          id: childId,
          version: codeVersion,
          inputSchema: { type: 'object', additionalProperties: false },
          outputSchema: {
            type: 'object',
            required: ['done'],
            properties: { done: { type: 'boolean' } },
            additionalProperties: false,
          },
          run: async () => {
            childStarted.resolve();
            await childRelease.promise;
            return { done: true };
          },
        }),
      );

      const parent = Workflow.create('sdk-02-timeout-code-parent').entry(
        'call',
      );
      parent
        .workflowCall('call', {
          workflowId: childId,
          version: codeVersion,
          input: { map: {} },
        })
        .timeout(100);
      const registration = await host.register(parent);
      const execution = await host.start(registration, {});

      await waitFor(childStarted.promise, 'Code child did not start');
      const result = await execution.result();

      expect(result.status).toBe('failed');
      expect(result.error?.code).toBe('NODE_TIMEOUT');
    } finally {
      childRelease.resolve();
      await host.close();
    }
  });
});
