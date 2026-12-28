import { Code, ConnectError, createClient } from '@connectrpc/connect';
import { createConnectTransport } from '@connectrpc/connect-node';
import { readFile } from 'node:fs/promises';
import { isDeepStrictEqual } from 'node:util';
import { WorkflowService } from '../.generated/proto/contracts/1.0.0/proto/flektor_workflow_api_v1_pb.js';

type Scope = { organization: string; project: string; environment: string };
type Execution = { executionId: string; runId: string };
type Method =
  'Negotiate' | 'StartWorkflow' | 'GetWorkflowStatus' | 'TakeWorkflowResult';
type Step = {
  call: Method;
  workflow?: string;
  key?: string;
  input?: unknown;
  execution?: string;
  request?: Record<string, unknown>;
  scope?: Partial<Scope>;
  token?: string;
  expect?: Record<string, unknown>;
  error?: { code: string; grpc?: number };
  save?: string;
  same?: string;
  dropResponse?: boolean;
  retryBusy?: boolean;
  waitPastRetention?: boolean;
  cancelAfterMs?: number;
};
type Fixture = {
  workflows: Record<string, { workflow: { id: string } }>;
  scenarios: { id: string; transports?: string[]; steps: Step[] }[];
};
type Answer = Record<string, unknown>;

const BUSY_RETRIES = 100;
const BUSY_DELAY_MS = 20;

function required(name: string): string {
  const value = process.env[name];
  if (value === undefined) throw new Error(`${name} is required`);
  return value;
}

const endpoint = required('FLEKTOR_ENDPOINT');
const token = required('FLEKTOR_TOKEN');
const runId = crypto.randomUUID();
const saved = new Map<string, Execution>();
const text = await readFile(
  new URL(
    '../../../../../contracts/1.0.0/fixtures/workflow-api-conformance.json',
    import.meta.url,
  ),
  'utf8',
);
// INVARIANT: JSON.parse loses digits above 2^53, so such integers stay in a string.
const exactIntegers = (json: string): string =>
  json.replace(/(:\s*)(\d{16,})/g, '$1"$2"');
const fixture = JSON.parse(exactIntegers(text)) as Fixture;

const client = createClient(
  WorkflowService,
  createConnectTransport({
    baseUrl: endpoint,
    httpVersion: '1.1',
    useBinaryFormat: false,
  }),
);

function inputJson(input: unknown): string {
  return JSON.stringify(input).replace(/"(\d{16,})"/g, '$1');
}

function execution(name: string): Execution {
  const value = saved.get(name);
  if (value === undefined) throw new Error(`${name} has no execution`);
  return value;
}

function buildRequest(step: Step): Record<string, unknown> {
  const request: Record<string, unknown> = {};
  if (step.call !== 'Negotiate')
    request.scope = {
      organization: 'acme',
      project: 'orders',
      environment: 'test',
      ...step.scope,
    };
  if (step.workflow !== undefined) {
    request.workflowId = fixture.workflows[step.workflow]?.workflow.id;
    request.workflowVersion = '1.0.0';
  }
  if (step.input !== undefined) request.inputJson = inputJson(step.input);
  if (step.key !== undefined) request.idempotencyKey = `${runId}-${step.key}`;
  if (step.execution !== undefined)
    request.execution = execution(step.execution);
  Object.assign(request, step.request);
  if (typeof request.waitMs === 'number')
    request.waitMs = BigInt(request.waitMs);
  return request;
}

async function call(
  method: Method,
  request: Record<string, unknown>,
  bearer = token,
  signal?: AbortSignal,
): Promise<Answer> {
  const options = {
    headers: { authorization: `Bearer ${bearer}` },
    ...(signal === undefined ? {} : { signal }),
  };
  switch (method) {
    case 'Negotiate':
      return client.negotiate(request, options);
    case 'StartWorkflow':
      return client.startWorkflow(request, options);
    case 'GetWorkflowStatus':
      return client.getWorkflowStatus(request, options);
    case 'TakeWorkflowResult':
      return client.takeWorkflowResult(request, options);
  }
}

function errorCode(error: unknown): string {
  if (!(error instanceof ConnectError)) throw error;
  const envelope = error.metadata.get('flektor-error-bin');
  if (envelope === null) throw error;
  return (JSON.parse(atob(envelope)) as { code: string }).code;
}

const delay = (milliseconds: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, milliseconds));

async function waitPastRetention(request: Answer): Promise<void> {
  const limits = await client.negotiate(
    { clientMinVersion: 1, clientMaxVersion: 1 },
    { headers: { authorization: `Bearer ${token}` } },
  );
  const status = { scope: request.scope, execution: request.execution };
  for (let attempt = 0; attempt < BUSY_RETRIES; attempt += 1) {
    if ((await call('GetWorkflowStatus', status)).terminal === true) break;
    await delay(BUSY_DELAY_MS);
  }
  await delay(Number(limits.resultRetentionMs) + 500);
}

function accept(step: Step, answer: Answer): void {
  for (const [field, expected] of Object.entries(step.expect ?? {})) {
    let actual = answer[field];
    if (field === 'output')
      actual = JSON.parse(exactIntegers(String(answer.outputJson)));
    else if (field === 'errorCode')
      actual = (JSON.parse(String(answer.errorJson)) as { code: string }).code;
    else if (typeof actual === 'bigint') actual = Number(actual);
    if (!isDeepStrictEqual(actual, expected))
      throw new Error(`${field} is not ${JSON.stringify(expected)}`);
  }
  const started = answer.execution as Execution | undefined;
  if (step.same !== undefined) {
    if (started?.executionId !== execution(step.same).executionId)
      throw new Error('the retry returned another execution');
  }
  if (step.save !== undefined && started !== undefined)
    saved.set(step.save, {
      executionId: started.executionId,
      runId: started.runId,
    });
}

async function run(step: Step): Promise<void> {
  const request = buildRequest(step);
  if (step.waitPastRetention === true) await waitPastRetention(request);
  if (step.cancelAfterMs !== undefined) {
    const signal = AbortSignal.timeout(step.cancelAfterMs);
    const ended = await call(step.call, request, token, signal).then(
      () => true,
      () => false,
    );
    if (ended) throw new Error('the call ended before it was cancelled');
    return;
  }
  for (let attempt = 1; ; attempt += 1) {
    let answer: Answer;
    try {
      answer = await call(step.call, request, step.token);
    } catch (error) {
      const code = errorCode(error);
      if (
        step.retryBusy === true &&
        code === 'EXECUTION_CONFLICT' &&
        attempt < BUSY_RETRIES
      ) {
        await delay(BUSY_DELAY_MS);
        continue;
      }
      const transportCode = error instanceof ConnectError ? error.code : 0;
      if (code !== step.error?.code || transportCode !== step.error.grpc)
        throw new Error(`received ${code} (${Code[transportCode]})`);
      return;
    }
    if (step.dropResponse === true) return;
    if (step.error !== undefined)
      throw new Error(`expected ${step.error.code}`);
    accept(step, answer);
    return;
  }
}

let passed = 0;
let failed = 0;
for (const scenario of fixture.scenarios) {
  // INVARIANT: a typed client cannot send an unknown field, so it skips the HTTP-only scenario.
  if (scenario.transports !== undefined) continue;
  try {
    for (const step of scenario.steps) await run(step);
    passed += 1;
    console.log(`ok   ${scenario.id}`);
  } catch (error) {
    failed += 1;
    console.log(`FAIL ${scenario.id}: ${String(error)}`);
  }
}
console.log(`TypeScript: ${passed} scenarios passed, ${failed} failed`);
process.exitCode = failed === 0 ? 0 : 1;
