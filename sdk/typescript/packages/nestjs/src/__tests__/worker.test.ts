import { describe, expect, it } from 'bun:test';
import { readFile } from 'node:fs/promises';
import { resolve } from 'node:path';
import { FlektorEngineClient, MemoryTransport } from '@flektor-io/client';
import type { FlektorControlClient } from '@flektor-io/client';
import {
  CODE_WORKER_CAPABILITY,
  codeInlineJson,
  createCodeCommandBatch,
  createCodeInvocationIdentity,
  createCompletedCodeProgress,
  decodeCodeCommandBatch,
  encodeCodeInvocation,
  type CodeInvocationRequest,
} from '@flektor-io/client/code';
import { FlektorRegistry, workflowManifestWire } from '../registry.js';
import { FlektorWorker } from '../worker.js';
import { CodeContext } from '@flektor-io/code';
import { WorkflowRef } from '@flektor-io/core';

describe('nestjs worker', () => {
  it('reserves the version command in custom Code workflow manifests', () => {
    const manifest = workflowManifestWire({
      id: 'custom',
      version: '1.0.0',
      type: 'code',
      manifest: {
        protocol: { min: 1, max: 1 },
        sdk: { language: 'typescript', version: '1.0.0' },
        codeVersion: '1.0.0',
        handlers: [
          {
            name: 'run',
            kind: 'workflow_main',
            input: { contentType: 'application/json' },
            output: { contentType: 'application/json' },
          },
        ],
      },
      target: class Custom {},
    });

    expect(manifest.commands).toEqual(['version']);
  });

  it('records and replays durable State.set and State.clear commands in Code activations', async () => {
    const manifestDigest = `sha256:${'1'.repeat(64)}`;
    const invocationIdentity = createCodeInvocationIdentity(
      {
        organizationId: 'org',
        projectId: 'project',
        environment: 'test',
      },
      { executionId: 'execution-state', runId: 'run-state' },
      '__main__',
      1,
    );
    const registry = new FlektorRegistry().register({
      workflows: [
        {
          id: 'state-demo',
          version: '1.0.0',
          type: 'code',
          run: async (context) => {
            if (context.durable === undefined)
              throw new Error('NestJS Code context was not provided');
            await context.durable.state.set('greeting', 'hello');
            await context.durable.state.clear('greeting');
            return { saved: 'hello' };
          },
          target: class StateDemo {},
        },
      ],
      activities: [],
      operators: [],
      signals: [],
      queries: [],
      updates: [],
    });
    const stateWrites: unknown[] = [];
    const durable = new CodeContext({
      adapter: {
        stateSet: async (...args) => {
          stateWrites.push(args);
        },
      },
    });
    const request: CodeInvocationRequest = {
      identity: invocationIdentity,
      activationId: invocationIdentity.invocationId,
      workflowId: 'state-demo',
      workflowVersion: '1.0.0',
      documentDigest: `sha256:${'0'.repeat(64)}`,
      manifestDigest,
      entrypoint: 'run',
      language: 'typescript',
      now: '2026-09-25T00:00:00Z',
      input: codeInlineJson({}),
      replayCommands: [],
      notifications: [],
      boundaryHistory: [],
      versionHistory: [],
      observedCursor: 0,
      deadlineAt: null,
      traceContext: null,
      cancellationRequested: false,
    };

    const firstResult = await registry.executeWorkerTask(
      JSON.parse(new TextDecoder().decode(encodeCodeInvocation(request))),
      new AbortController().signal,
      durable,
    );
    expect(firstResult).toBeInstanceOf(Uint8Array);
    const firstBatch = decodeCodeCommandBatch(firstResult as Uint8Array);

    expect(firstBatch.commands).toHaveLength(2);
    expect(firstBatch.commands[0]).toMatchObject({
      index: 0,
      name: 'SetState',
      boundaryId: null,
      payload: {
        command: 'set_state',
        key: [103, 114, 101, 101, 116, 105, 110, 103],
        value: [34, 104, 101, 108, 108, 111, 34],
        content_type: 'application/json',
      },
    });
    expect(firstBatch.commands[1]).toMatchObject({
      index: 1,
      name: 'ClearState',
      boundaryId: null,
      payload: {
        command: 'clear_state',
        key: [103, 114, 101, 101, 116, 105, 110, 103],
      },
    });
    expect(firstBatch.resultDigest).toBe(
      'sha256:e36e8f3e8832f5ea7f042c6cc1a16dd48633d93fdc4d4caac3d88e8390f8e91b',
    );
    expect(stateWrites).toEqual([]);

    const replayRequest = {
      ...request,
      replayCommands: firstBatch.commands,
    };
    const replayResult = await registry.executeWorkerTask(
      JSON.parse(new TextDecoder().decode(encodeCodeInvocation(replayRequest))),
      new AbortController().signal,
      durable,
    );
    expect(replayResult).toBeInstanceOf(Uint8Array);
    const replayBatch = decodeCodeCommandBatch(replayResult as Uint8Array);

    expect(replayBatch.commands).toEqual([]);
    expect(replayBatch.progress.nextCommandIndex).toBe(2);
    expect(stateWrites).toEqual([]);
  });

  it('records and replays durable Code workflow sends', async () => {
    const manifestDigest = `sha256:${'1'.repeat(64)}`;
    const invocationIdentity = createCodeInvocationIdentity(
      { organizationId: 'org', projectId: 'project', environment: 'test' },
      { executionId: 'execution-send', runId: 'run-send' },
      '__main__',
      1,
    );
    const registry = new FlektorRegistry().register({
      workflows: [
        {
          id: 'send-demo',
          version: '1.0.0',
          type: 'code',
          run: async (context) => {
            if (context.durable === undefined)
              throw new Error('NestJS Code context was not provided');
            await context.durable.send(
              WorkflowRef.version('notify', '1.0.0'),
              { message: 'hello' },
              'application/json',
            );
            return { sent: true };
          },
          target: class SendDemo {},
        },
      ],
      activities: [],
      operators: [],
      signals: [],
      queries: [],
      updates: [],
    });
    const request: CodeInvocationRequest = {
      identity: invocationIdentity,
      activationId: invocationIdentity.invocationId,
      workflowId: 'send-demo',
      workflowVersion: '1.0.0',
      documentDigest: `sha256:${'0'.repeat(64)}`,
      manifestDigest,
      entrypoint: 'run',
      language: 'typescript',
      now: '2026-09-25T00:00:00Z',
      input: codeInlineJson({}),
      replayCommands: [],
      notifications: [],
      boundaryHistory: [],
      versionHistory: [],
      observedCursor: 0,
      deadlineAt: null,
      traceContext: null,
      cancellationRequested: false,
    };

    const firstResult = await registry.executeWorkerTask(
      JSON.parse(new TextDecoder().decode(encodeCodeInvocation(request))),
      new AbortController().signal,
    );
    const firstBatch = decodeCodeCommandBatch(firstResult as Uint8Array);

    expect(firstBatch.commands).toHaveLength(1);
    expect(firstBatch.commands[0]).toEqual({
      index: 0,
      name: 'Send',
      boundaryId: null,
      payload: {
        command: 'send',
        target: {
          namespace: 'default',
          environment: 'default',
          workflow: 'notify',
          version: '1.0.0',
          key: '',
          handler: 'run',
        },
        payload: [
          123, 34, 109, 101, 115, 115, 97, 103, 101, 34, 58, 34, 104, 101, 108,
          108, 111, 34, 125,
        ],
        content_type: 'application/json',
        idempotency_key: `code-send/${invocationIdentity.invocationId}/0`,
      },
      requiredCapabilities: [],
    });

    const replayResult = await registry.executeWorkerTask(
      JSON.parse(
        new TextDecoder().decode(
          encodeCodeInvocation({
            ...request,
            replayCommands: firstBatch.commands,
          }),
        ),
      ),
      new AbortController().signal,
    );
    const replayBatch = decodeCodeCommandBatch(replayResult as Uint8Array);
    expect(replayBatch.commands).toEqual([]);
    expect(replayBatch.progress.nextCommandIndex).toBe(1);
  });

  it('suspends Code to Graph calls and resumes from the durable notification', async () => {
    // Arrange
    const fixture = JSON.parse(
      await readFile(
        resolve(
          import.meta.dir,
          '../../../../../../hosting/code-contracts/fixtures/workflow-call.json',
        ),
        'utf8',
      ),
    ) as {
      call: {
        target: {
          workflow: string;
          version: string;
          namespace: string;
          environment: string;
          key: string;
          handler: string;
        };
        input: { name: string };
        completionId: number;
        success: {
          notification: {
            value: { greeting: string };
            contentType: string;
          };
          output: { result: string };
        };
        failure: {
          notification: {
            code: string;
            message: string;
            retryable: boolean;
          };
          output: { error: string; retryable: boolean };
        };
        suspended: {
          state: string;
          waitKey: string;
          nextCommandIndex: number;
        };
      };
    };
    const manifestDigest = `sha256:${'1'.repeat(64)}`;
    const invocationIdentity = createCodeInvocationIdentity(
      { organizationId: 'org', projectId: 'project', environment: 'test' },
      { executionId: 'execution-call', runId: 'run-call' },
      '__main__',
      1,
    );
    const registry = new FlektorRegistry().register({
      workflows: [
        {
          id: 'call-demo',
          version: '1.0.0',
          type: 'code',
          run: async (context) => {
            if (context.durable === undefined)
              throw new Error('NestJS Code context was not provided');
            try {
              const child = await context.durable.call(
                WorkflowRef.version(
                  fixture.call.target.workflow,
                  fixture.call.target.version,
                  fixture.call.target.namespace,
                  fixture.call.target.environment,
                ),
                fixture.call.input,
              );
              return { result: (child as { greeting: string }).greeting };
            } catch (error) {
              return {
                error: (error as { code?: string }).code ?? 'UNKNOWN',
                retryable:
                  (error as { retryable?: boolean }).retryable ?? false,
              };
            }
          },
          target: class CallDemo {},
        },
      ],
      activities: [],
      operators: [],
      signals: [],
      queries: [],
      updates: [],
    });
    const request: CodeInvocationRequest = {
      identity: invocationIdentity,
      activationId: invocationIdentity.invocationId,
      workflowId: 'call-demo',
      workflowVersion: '1.0.0',
      documentDigest: `sha256:${'0'.repeat(64)}`,
      manifestDigest,
      entrypoint: 'run',
      language: 'typescript',
      now: '2026-09-25T00:00:00Z',
      input: codeInlineJson({}),
      replayCommands: [],
      notifications: [],
      boundaryHistory: [],
      versionHistory: [],
      observedCursor: 0,
      deadlineAt: null,
      traceContext: null,
      cancellationRequested: false,
    };

    // Act
    const firstResult = await registry.executeWorkerTask(
      JSON.parse(new TextDecoder().decode(encodeCodeInvocation(request))),
      new AbortController().signal,
    );
    const firstBatch = decodeCodeCommandBatch(firstResult as Uint8Array);
    const childBytes = Array.from(
      new TextEncoder().encode(
        JSON.stringify(fixture.call.success.notification.value),
      ),
    );
    const resumedResult = await registry.executeWorkerTask(
      JSON.parse(
        new TextDecoder().decode(
          encodeCodeInvocation({
            ...request,
            replayCommands: firstBatch.commands,
            notifications: [
              {
                completionId: fixture.call.completionId,
                result: {
                  type: 'value',
                  bytes: childBytes,
                  contentType: fixture.call.success.notification.contentType,
                },
              },
            ],
            observedCursor: 1,
          }),
        ),
      ),
      new AbortController().signal,
    );
    const resumedBatch = decodeCodeCommandBatch(resumedResult as Uint8Array);
    const failureResult = await registry.executeWorkerTask(
      JSON.parse(
        new TextDecoder().decode(
          encodeCodeInvocation({
            ...request,
            replayCommands: firstBatch.commands,
            notifications: [
              {
                completionId: fixture.call.completionId,
                result: {
                  type: 'failure',
                  ...fixture.call.failure.notification,
                },
              },
            ],
            observedCursor: 1,
          }),
        ),
      ),
      new AbortController().signal,
    );
    const failureBatch = decodeCodeCommandBatch(failureResult as Uint8Array);

    // Assert
    expect(firstBatch.progress).toMatchObject({
      state: fixture.call.suspended.state,
      nextCommandIndex: fixture.call.suspended.nextCommandIndex,
      waitKey: fixture.call.suspended.waitKey,
      output: null,
    });
    expect(firstBatch.commands[0]).toMatchObject({
      name: 'Call',
      payload: {
        command: 'call',
        target: {
          workflow: fixture.call.target.workflow,
          version: fixture.call.target.version,
          namespace: fixture.call.target.namespace,
          environment: fixture.call.target.environment,
          key: fixture.call.target.key,
          handler: fixture.call.target.handler,
        },
        payload: Array.from(
          new TextEncoder().encode(JSON.stringify(fixture.call.input)),
        ),
        content_type: 'application/json',
        completion_id: fixture.call.completionId,
      },
    });
    expect(resumedBatch.commands).toEqual([]);
    expect(resumedBatch.progress.state).toBe('completed');
    expect(resumedBatch.progress.output).toEqual(
      codeInlineJson(fixture.call.success.output),
    );
    expect(failureBatch.commands).toEqual([]);
    expect(failureBatch.progress.output).toEqual(
      codeInlineJson(fixture.call.failure.output),
    );
  });

  it('advertises the worker and completes code workflow activations', async () => {
    let resolveCompletion!: () => void;
    const manifestDigest = `sha256:${'1'.repeat(64)}`;
    const completion = new Promise<void>((resolve) => {
      resolveCompletion = resolve;
    });
    const transport = new MemoryTransport().handleStream(
      '/flektor.engine.v1.EngineService/WorkerActivation',
      async function* (request) {
        const iterator = (request as AsyncIterable<Record<string, unknown>>)[
          Symbol.asyncIterator
        ]();
        const hello = await iterator.next();
        const helloPayload = hello.value as {
          payload: {
            case: string;
            value: {
              capabilities: string[];
              workflowManifestsJson: Uint8Array;
            };
          };
        };
        expect(helloPayload.payload.case).toBe('hello');
        expect(helloPayload.payload.value.capabilities).toContain(
          CODE_WORKER_CAPABILITY,
        );
        const workflowManifests = JSON.parse(
          new TextDecoder().decode(
            helloPayload.payload.value.workflowManifestsJson,
          ),
        ) as Array<Record<string, unknown>>;
        expect(workflowManifests).toContainEqual(
          expect.objectContaining({
            id: 'demo',
            version: '1.0.0',
            digest: manifestDigest,
          }),
        );
        const identity = createCodeInvocationIdentity(
          {
            organizationId: 'org',
            projectId: 'project',
            environment: 'test',
          },
          { executionId: 'execution-1', runId: 'run-1' },
          '__main__',
          1,
        );
        const task = encodeCodeInvocation({
          identity,
          activationId: identity.invocationId,
          workflowId: 'demo',
          workflowVersion: '1.0.0',
          documentDigest: `sha256:${'0'.repeat(64)}`,
          manifestDigest,
          entrypoint: 'run',
          language: 'typescript',
          now: new Date().toISOString(),
          input: codeInlineJson({ value: 3 }),
          replayCommands: [],
          notifications: [],
          boundaryHistory: [],
          versionHistory: [],
          observedCursor: 0,
          deadlineAt: null,
          traceContext: null,
          cancellationRequested: false,
        });
        yield {
          activation: {
            activationId: identity.invocationId,
            deliveryAttempt: 1,
            idempotencyKey: identity.idempotencyKey,
            leaseToken: 'lease-1',
            task: btoa(String.fromCharCode(...task)),
            fence: '1',
            leaseExpiresAtMs: String(Date.now() + 30_000),
          },
        };
        let payload:
          | {
              payload: { case: string; value: { result: Uint8Array } };
            }
          | undefined;
        while (payload === undefined) {
          const frame = await iterator.next();
          if (frame.done)
            throw new Error('Worker stream closed before completion');
          const candidate = frame.value as {
            payload: { case: string; value: { result: Uint8Array } };
          };
          if (candidate.payload.case === 'completion') payload = candidate;
        }
        expect(payload.payload.case).toBe('completion');
        expect(decodeCodeCommandBatch(payload.payload.value.result)).toEqual(
          createCodeCommandBatch(
            0,
            [],
            [],
            createCompletedCodeProgress(
              codeInlineJson({ value: { value: 3 } }),
            ),
            0,
          ),
        );
        resolveCompletion();
        yield {
          receipt: {
            activationId: identity.invocationId,
            sessionId: 'session-1',
            leaseToken: 'lease-1',
            fence: '1',
            accepted: true,
          },
        };
      },
    );
    const registry = new FlektorRegistry().register({
      workflows: [
        {
          id: 'demo',
          version: '1.0.0',
          type: 'code',
          run: async (_context, input) => ({ value: input }),
          target: class Demo {},
        },
      ],
      activities: [],
      operators: [],
      signals: [],
      queries: [],
      updates: [],
    });
    await registry.sync(
      {
        registerExtensionWorkflow: async () => ({ digest: manifestDigest }),
      } as unknown as FlektorControlClient,
      {
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
      },
    );
    let codeContextFactoryCalls = 0;
    const worker = new FlektorWorker(
      new FlektorEngineClient(transport),
      registry,
      {
        reconnectMs: 0,
        createCodeContext: () => {
          codeContextFactoryCalls += 1;
          return new CodeContext({ adapter: {} });
        },
      },
    );

    worker.start();
    await completion;
    await worker.stop();
    expect(worker.isRunning()).toBe(false);
    expect(codeContextFactoryCalls).toBe(0);
  });
});
