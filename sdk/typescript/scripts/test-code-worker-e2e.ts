import {
  ConnectRpcTransport,
  FlektorControlClient,
  FlektorEngineClient,
} from '../packages/client/src/index.ts';
import { Flektor } from '../packages/sdk/src/session.ts';
import { Workflow as GraphWorkflow } from '../packages/sdk/src/authoring.ts';
import { WorkflowRef } from '../packages/core/src/index.ts';
import { FlektorRegistry } from '../packages/nestjs/src/registry.ts';
import { FlektorWorker } from '../packages/nestjs/src/worker.ts';
import { createServer } from 'node:net';
import { resolve } from 'node:path';
import { isDeepStrictEqual } from 'node:util';

const workflowId = 'code-worker-e2e';
const workflowVersion = '1.0.0';
const scope = {
  organization: 'test-org',
  project: 'test-project',
  environment: 'test',
};
const graphChildId = 'graph-child-e2e';
const codeChildId = 'code-child-e2e';
const timeoutMs = 30_000;
const hostToken =
  'flektor-typescript-code-e2e-token-000000000000000000000000000000000000000000000000';
async function main(): Promise<void> {
  const root = resolve(import.meta.dir, '../../..');
  let executable: string | undefined;
  {
    const build = Bun.spawn(
      [
        'cargo',
        'build',
        '--locked',
        '--offline',
        '-p',
        'flektor-app-loopback',
        '--no-default-features',
        '--features',
        'conformance',
        '--bin',
        'flektor-conformance-runtime-host',
        '--message-format=json-render-diagnostics',
      ],
      { cwd: root, stdout: 'pipe', stderr: 'inherit' },
    );
    const artifacts = await new Response(build.stdout).text();
    if ((await build.exited) !== 0)
      throw new Error('Could not build the local Rust Host');
    for (const line of artifacts.split('\n')) {
      if (line.length === 0) continue;
      const artifact = JSON.parse(line) as {
        reason?: string;
        target?: { name?: string };
        executable?: string | null;
      };
      if (
        artifact.reason === 'compiler-artifact' &&
        artifact.target?.name === 'flektor-conformance-runtime-host' &&
        typeof artifact.executable === 'string'
      )
        executable = artifact.executable;
    }
    if (executable === undefined)
      throw new Error('Rust Host executable was not built');
  }
  const grpcPort = await freePort();
  const httpPort = await freePort();
  const conformanceHost = Bun.spawn([executable], {
    cwd: root,
    env: {
      ...process.env,
      FLEKTOR_CONFORMANCE_GRPC_BIND: `127.0.0.1:${grpcPort}`,
      FLEKTOR_CONFORMANCE_HTTP_BIND: `127.0.0.1:${httpPort}`,
      FLEKTOR_CONFORMANCE_TOKEN: hostToken,
    },
    stdout: 'inherit',
    stderr: 'pipe',
  });
  let runtime: Awaited<ReturnType<typeof Flektor.connect>> | undefined;
  let worker: FlektorWorker | undefined;
  try {
    const endpoints = await withTimeout(
      waitForConnectEndpoint(conformanceHost),
      120_000,
      'local Rust Host startup',
    );
    runtime = await Flektor.connect({
      scope,
      endpoint: endpoints.connect,
      token: hostToken,
    });
    const transport = new ConnectRpcTransport({
      baseUrl: endpoints.grpc,
      httpVersion: '2',
      authorizationToken: hostToken,
    });
    const control = new FlektorControlClient(transport);
    const engine = new FlektorEngineClient(transport);
    // Arrange
    const graphCaller =
      GraphWorkflow.create('graph-code-caller').entry('invoke-code');
    const graphCodeCall = graphCaller
      .workflowCall('invoke-code', {
        workflowId,
        version: workflowVersion,
        input: { map: { message: '@event.message' } },
      })
      .handle();
    const graphCodeFinish = graphCaller
      .node('finish', 'core.end')
      .input({ saved: '@node.invoke-code.output.saved' })
      .handle();
    graphCaller.edge(graphCodeCall.succeeded(), graphCodeFinish);
    const graphChild = GraphWorkflow.create(graphChildId).entry('finish');
    graphChild.node('finish', 'core.end').input({
      caller: 'graph',
      message: '@event.message',
    });
    const graphToGraphCaller =
      GraphWorkflow.create('graph-graph-caller').entry('invoke-graph');
    const graphGraphCall = graphToGraphCaller
      .workflowCall('invoke-graph', {
        workflowId: graphChildId,
        version: workflowVersion,
        input: { map: { message: '@event.message' } },
      })
      .handle();
    const graphGraphFinish = graphToGraphCaller
      .node('finish', 'core.end')
      .input({
        caller: '@node.invoke-graph.output.caller',
        message: '@node.invoke-graph.output.message',
      })
      .handle();
    graphToGraphCaller.edge(graphGraphCall.succeeded(), graphGraphFinish);
    const graphDeferredCode = GraphWorkflow.create('graph-deferred-code').entry(
      'finish',
    );
    graphDeferredCode.node('finish', 'core.end').input({ accepted: true });
    graphDeferredCode.defer({
      id: 'deferred-code-child',
      target: {
        type: 'workflowRun',
        workflowId,
        version: workflowVersion,
      },
      runOn: ['success'],
      input: { expression: 'literal', value: { message: 'from-defer' } },
      idempotency: { expression: 'literal', value: 'deferred-code-child' },
      maxDepth: 3,
    });
    const observedMessages: string[] = [];
    const codeCallerActivations: string[] = [];
    const registry = new FlektorRegistry().register({
      workflows: [
        {
          id: 'graph-code-caller',
          version: workflowVersion,
          type: 'graph',
          target: class GraphCodeCaller {},
          definition: () => graphCaller.toJSON(),
        },
        {
          id: graphChildId,
          version: workflowVersion,
          type: 'graph',
          target: class GraphChildE2E {},
          definition: () => graphChild.toJSON(),
        },
        {
          id: 'graph-graph-caller',
          version: workflowVersion,
          type: 'graph',
          target: class GraphGraphCaller {},
          definition: () => graphToGraphCaller.toJSON(),
        },
        {
          id: 'graph-deferred-code',
          version: workflowVersion,
          type: 'graph',
          target: class GraphDeferredCode {},
          definition: () => graphDeferredCode.toJSON(),
        },
        {
          id: codeChildId,
          version: workflowVersion,
          type: 'code',
          target: class CodeChildE2E {},
          run: async (_context, input) => ({ child: input }),
        },
        {
          id: 'code-graph-caller',
          version: workflowVersion,
          type: 'code',
          target: class CodeGraphCaller {},
          run: async (context, input) => {
            codeCallerActivations.push('code-graph-caller');
            if (context.durable === undefined)
              throw new Error('durable Code context was not provided');
            const graph = await context.durable.call(
              WorkflowRef.version(
                graphChildId,
                workflowVersion,
                scope.project,
                scope.environment,
              ),
              input,
            );
            const code = await context.durable.call(
              WorkflowRef.version(
                codeChildId,
                workflowVersion,
                scope.project,
                scope.environment,
              ),
              { message: 'from-code' },
            );
            return { graph, code };
          },
        },
        {
          id: workflowId,
          version: workflowVersion,
          type: 'code',
          target: class CodeWorkerE2EWorkflow {},
          run: async (context, input) => {
            const message = (input as { message: string }).message;
            observedMessages.push(message);
            if (context.durable === undefined)
              throw new Error('durable Code context was not provided');
            await context.durable.state.set('e2e', { message });
            await context.durable.state.clear('e2e');
            return { saved: message };
          },
        },
      ],
      activities: [],
      operators: [],
      signals: [],
      queries: [],
      updates: [],
    });
    worker = new FlektorWorker(engine, registry, {
      workerId: 'code-worker-e2e',
      buildId: 'typescript-code-e2e',
    });

    await registry.sync(control, {
      scope,
      workerId: 'code-worker-e2e',
    });
    worker.start();

    // Act
    const execution = await runtime.start(
      WorkflowRef.version(
        workflowId,
        workflowVersion,
        scope.project,
        scope.environment,
      ),
      { message: 'committed-by-common-scheduler' },
      {
        executionId: 'code-worker-e2e',
        runId: 'run-1',
      },
    );
    const result = await withTimeout(
      execution.result(),
      timeoutMs,
      'direct Code workflow',
    );
    const replay = await runtime.executions.exportReplay({
      executionId: result.executionId,
      runId: result.runId,
    });
    const events = replay.replayJson
      ? (JSON.parse(
          Buffer.from(replay.replayJson, 'base64').toString('utf8'),
        ) as unknown)
      : null;
    const commands = collectStateCommands(events);

    const graphExecution = await runtime.start(
      WorkflowRef.version(
        'graph-code-caller',
        workflowVersion,
        scope.project,
        scope.environment,
      ),
      { message: 'invoked-from-graph' },
      {
        executionId: 'graph-code-caller-e2e',
        runId: 'run-1',
      },
    );
    const graphResult = await withTimeout(
      graphExecution.result(),
      timeoutMs,
      'Graph→Code parent',
    );
    const graphToGraphExecution = await runtime.start(
      WorkflowRef.version(
        'graph-graph-caller',
        workflowVersion,
        scope.project,
        scope.environment,
      ),
      { message: 'graph-to-graph' },
      {
        executionId: 'graph-to-graph-e2e',
        runId: 'run-1',
      },
    );
    const graphToGraphResult = await withTimeout(
      graphToGraphExecution.result(),
      timeoutMs,
      'Graph→Graph parent',
    );

    const codeToGraphExecution = await runtime.start(
      WorkflowRef.version(
        'code-graph-caller',
        workflowVersion,
        scope.project,
        scope.environment,
      ),
      { message: 'code-to-graph' },
      {
        executionId: 'code-to-graph-e2e',
        runId: 'run-1',
      },
    );
    const codeToGraphResult = await withTimeout(
      codeToGraphExecution.result(),
      timeoutMs,
      'Code→Graph parent',
    );

    const deferredExecution = await runtime.start(
      WorkflowRef.version(
        'graph-deferred-code',
        workflowVersion,
        scope.project,
        scope.environment,
      ),
      {},
      {
        executionId: 'graph-deferred-code-e2e',
        runId: 'run-1',
      },
    );
    const deferredResult = await withTimeout(
      deferredExecution.result(),
      timeoutMs,
      'Graph defer→Code parent',
    );
    await withTimeout(
      waitForMessages(observedMessages, [
        'committed-by-common-scheduler',
        'invoked-from-graph',
        'from-defer',
      ]),
      timeoutMs,
      'deferred Code activation',
    );

    // Assert
    if (result.status !== 'succeeded')
      throw new Error(`expected succeeded result, got ${result.status}`);
    if (
      !isDeepStrictEqual(result.output, {
        saved: 'committed-by-common-scheduler',
      })
    )
      throw new Error(
        `unexpected Code output: ${JSON.stringify(result.output)}`,
      );
    if (!replay.replayJson)
      throw new Error('Host omitted durable execution replay');
    const expected = ['set_state', 'clear_state'];
    if (JSON.stringify(commands) !== JSON.stringify(expected))
      throw new Error(
        `expected journal ${expected.join(', ')}, got ${commands.join(', ')}`,
      );
    if (graphResult.status !== 'succeeded')
      throw new Error(
        `expected Graph→Code succeeded result, got ${JSON.stringify(graphResult)}`,
      );
    if (!isDeepStrictEqual(graphResult.output, { saved: 'invoked-from-graph' }))
      throw new Error(
        `unexpected Graph→Code output: ${JSON.stringify(graphResult.output)}`,
      );
    if (graphToGraphResult.status !== 'succeeded')
      throw new Error(
        `expected Graph→Graph succeeded result, got ${graphToGraphResult.status}`,
      );
    if (
      !isDeepStrictEqual(graphToGraphResult.output, {
        caller: 'graph',
        message: 'graph-to-graph',
      })
    )
      throw new Error(
        `unexpected Graph→Graph output: ${JSON.stringify(graphToGraphResult.output)}`,
      );
    if (codeToGraphResult.status !== 'succeeded')
      throw new Error(
        `expected Code→Graph succeeded result, got ${codeToGraphResult.status}`,
      );
    const expectedCodeToGraphOutput = {
      graph: { caller: 'graph', message: 'code-to-graph' },
      code: { child: { message: 'from-code' } },
    };
    if (!isDeepStrictEqual(codeToGraphResult.output, expectedCodeToGraphOutput))
      throw new Error(
        'unexpected Code→Graph output: ' +
          JSON.stringify(codeToGraphResult.output),
      );
    if (deferredResult.status !== 'succeeded')
      throw new Error(
        `expected Graph defer succeeded result, got ${deferredResult.status}`,
      );
    if (!isDeepStrictEqual(deferredResult.output, { accepted: true }))
      throw new Error(
        `unexpected Graph defer output: ${JSON.stringify(deferredResult.output)}`,
      );
    if (codeCallerActivations.length !== 3)
      throw new Error(
        `expected Code→Graph caller to replay three activations, got ${codeCallerActivations.length}`,
      );

    const expectedMessages = [
      'committed-by-common-scheduler',
      'invoked-from-graph',
      'from-defer',
    ];
    if (JSON.stringify(observedMessages) !== JSON.stringify(expectedMessages))
      throw new Error(
        `expected Code Worker inputs ${expectedMessages.join(', ')}, got ${observedMessages.join(', ')}`,
      );

    process.stdout.write(
      `${JSON.stringify({ workflowId, executionId: result.executionId, status: result.status, commands, graphToCodeStatus: graphResult.status, graphToGraphStatus: graphToGraphResult.status, codeToGraphStatus: codeToGraphResult.status, deferredCodeStatus: deferredResult.status, codeCallerActivations: codeCallerActivations.length })}\n`,
    );
  } finally {
    await worker?.stop();
    await runtime?.close();
    conformanceHost.kill();
    await conformanceHost.exited;
  }
}

await main();

async function waitForMessages(
  actual: readonly string[],
  expected: readonly string[],
): Promise<void> {
  while (expected.some((message) => !actual.includes(message)))
    await new Promise((resolveWait) => setTimeout(resolveWait, 10));
}

async function withTimeout<T>(
  value: Promise<T>,
  durationMs: number,
  label = 'Code Worker conformance',
): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      value,
      new Promise<never>((_resolve, reject) => {
        timer = setTimeout(
          () => reject(new Error(`${label} timed out after ${durationMs}ms`)),
          durationMs,
        );
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

function collectStateCommands(value: unknown): string[] {
  const record = (item: unknown): Record<string, unknown> | undefined =>
    typeof item === 'object' && item !== null
      ? (item as Record<string, unknown>)
      : undefined;
  const events = record(value)?.events;
  if (!Array.isArray(events)) return [];
  for (let index = events.length - 1; index >= 0; index--) {
    const after = record(record(events[index])?.after);
    const extensions = record(after?.workflowExtensionState);
    const journal = record(extensions?.code)?.commands;
    if (!Array.isArray(journal)) continue;
    return journal.flatMap((entry: unknown) => {
      const name = record(record(entry)?.command)?.command;
      return typeof name === 'string' ? [name] : [];
    });
  }
  return [];
}

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolveListen, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolveListen);
  });
  const address = server.address();
  if (address === null || typeof address === 'string') {
    server.close();
    throw new Error('could not reserve a loopback port');
  }
  const { port } = address;
  await new Promise<void>((resolveClose, reject) =>
    server.close((error) => (error ? reject(error) : resolveClose())),
  );
  return port;
}

async function waitForConnectEndpoint(
  child: ReturnType<typeof Bun.spawn>,
): Promise<{ grpc: string; connect: string }> {
  const reader = child.stderr.getReader();
  const decoder = new TextDecoder();
  let output = '';
  while (true) {
    const { value, done } = await reader.read();
    if (done) {
      const status = await child.exited;
      throw new Error(
        `conformance Host exited with status ${status}: ${output.trim()}`,
      );
    }
    const chunk = decoder.decode(value, { stream: true });
    output += chunk;
    process.stderr.write(chunk);
    const match = output.match(
      /listening on (https?:\/\/[^\s]+) \(connect (https?:\/\/[^)\s]+)\)/,
    );
    if (match?.[1] && match[2]) {
      void drainStderr(reader, decoder);
      return { grpc: match[1], connect: match[2] };
    }
  }
}

async function drainStderr(
  reader: ReadableStreamDefaultReader<Uint8Array>,
  decoder: TextDecoder,
): Promise<void> {
  while (true) {
    const { value, done } = await reader.read();
    if (done) {
      const final = decoder.decode();
      if (final) process.stderr.write(final);
      return;
    }
    process.stderr.write(decoder.decode(value, { stream: true }));
  }
}
