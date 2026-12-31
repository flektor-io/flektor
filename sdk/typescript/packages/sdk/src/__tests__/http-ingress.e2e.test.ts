import { expect, setDefaultTimeout, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { createHmac, randomUUID } from 'node:crypto';
import { createServer } from 'node:net';
import type { AddressInfo } from 'node:net';
import { resolve as resolvePath } from 'node:path';
import { defineHostOperator, Flektor, Workflow } from '../index.js';

setDefaultTimeout(1_200_000);

// The native Host reads the environment of the process start, so the caller sets the secrets.
const postgresTest = [
  'FLEKTOR_DATABASE_URL',
  'INGRESS_CURRENT',
  'INGRESS_NEXT',
  'INGRESS_GITHUB',
].every((name) => process.env[name] !== undefined)
  ? test
  : test.skip;

const scope = {
  organization: 'acme',
  project: 'payments',
  environment: 'test',
};

function migrate(schema: string): void {
  const result = spawnSync(
    'cargo',
    [
      ...'run --locked -p flektor-app-cli --bin flektorctl --'.split(' '),
      ...'storage migrate postgres --connection-ref'.split(' '),
      'env:FLEKTOR_DATABASE_URL',
      '--schema',
      schema,
    ],
    {
      cwd: resolvePath(import.meta.dirname, '../../../../../../'),
      encoding: 'utf8',
      timeout: 900_000,
    },
  );
  if (result.status !== 0)
    throw new Error(`migration failed: ${result.stderr}`);
}

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) =>
    server.listen(0, '127.0.0.1', () => resolve()),
  );
  const { port } = server.address() as AddressInfo;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

const window = (name: string) => ({
  secret: { type: 'secret_ref' as const, ref: `env:${name}` },
  notBefore: '2020-01-01T00:00:00Z',
  notAfter: '2099-01-01T00:00:00Z',
});

postgresTest('HTTP ingress starts workflows from posted events', async () => {
  // Arrange
  const current = process.env.INGRESS_CURRENT ?? '';
  const next = process.env.INGRESS_NEXT ?? '';
  const signing = process.env.INGRESS_GITHUB ?? '';
  const schema = `flektor_ingress_${randomUUID().replaceAll('-', '')}`;
  migrate(schema);
  const port = await freePort();
  const started: string[] = [];
  const record = defineHostOperator({
    kind: 'APP.TEST:INGRESS_STARTED',
    version: '1.0.0',
    effect: 'idempotent',
    timeoutMs: 5_000,
    inputSchema: { type: 'object', additionalProperties: true },
    outputSchema: { type: 'object', additionalProperties: true },
    summary: 'Record a workflow that an event started',
    example: {},
    run: async (input) => {
      started.push('started');
      return input;
    },
  });
  const create = () =>
    Flektor.create({
      scope,
      durability: {
        backend: 'postgres',
        connection: { type: 'secret_ref', ref: 'env:FLEKTOR_DATABASE_URL' },
        schema,
      },
      httpIngress: {
        listen: `127.0.0.1:${port}`,
        routes: [
          {
            path: '/events/payments',
            scope,
            bindingId: 'payments',
            principal: { subject: 'payment-provider', kind: 'service' },
            bearer: {
              current: window('INGRESS_CURRENT'),
              next: window('INGRESS_NEXT'),
            },
            limits: { maxBodyBytes: 4096 },
          },
          {
            path: '/events/github',
            scope,
            bindingId: 'github',
            principal: { subject: 'github', kind: 'service' },
            profile: {
              type: 'github',
              secrets: {
                current: {
                  ...window('INGRESS_GITHUB'),
                  notAfter: '2099-01-01T00:00:00Z',
                },
              },
              source: 'github',
              events: { push: { required: ['/ref'] } },
            },
          },
        ],
      },
      hostOperators: [record],
      startupTimeoutMs: 60_000,
    });
  const workflowId = `ingress-${randomUUID()}`;
  const trigger = (id: string, name: string) => ({
    id,
    source: { source: 'event', name },
    target: { type: 'workflowRun', workflowId, version: '1.0.0' },
    input: { expression: 'literal', value: {} },
    idempotency: { expression: 'literal', value: id },
  });
  const workflow = Workflow.fromJSON({
    apiVersion: '1.0.0',
    workflow: {
      id: workflowId,
      entry: ['record'],
      invocationTriggers: [
        trigger('payment-trigger', 'payment.created'),
        trigger('push-trigger', 'push'),
      ],
    },
    nodes: [
      { id: 'record', operation: 'APP.TEST:INGRESS_STARTED', input: {} },
      { id: 'finish', operation: 'core.end', input: { answer: 42 } },
    ],
    edges: [{ from: 'record', to: 'finish' }],
    eventCatalog: {
      revision: '1',
      events: {
        'payment.created': {
          name: 'payment.created',
          schema: { type: 'object' },
        },
        push: { name: 'push', schema: { type: 'object' } },
      },
    },
  } as never);
  const url = `http://127.0.0.1:${port}`;
  const post = (token: string, id: string, data: object) =>
    fetch(`${url}/events/payments`, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${token}`,
        'content-type': 'application/cloudevents+json',
      },
      body: JSON.stringify({
        specversion: '1.0',
        id,
        source: '/provider',
        type: 'payment.created',
        data,
      }),
    });
  const register = async (host: Flektor) => {
    await host.register(workflow);
    for (const [bindingId, topic, triggerId] of [
      ['payments', 'payment.created', 'payment-trigger'],
      ['github', 'push', 'push-trigger'],
    ] as const) {
      await host.events.registerSourceBinding({
        bindingId,
        topic,
        target: { kind: 'workflow_trigger', triggerId },
      });
    }
  };

  let host: Flektor | undefined;
  try {
    host = await create();
    await register(host);

    // Act and assert
    expect((await post(`${current}x`, 'one', { amount: 1 })).status).toBe(401);
    expect((await post(current, 'one', { amount: 1 })).status).toBe(202);
    expect((await post(current, 'one', { amount: 1 })).status).toBe(200);
    expect((await post(current, 'one', { amount: 2 })).status).toBe(409);
    expect((await post(next, 'two', { amount: 2 })).status).toBe(202);
    expect((await post(next, 'big', { blob: 'x'.repeat(8192) })).status).toBe(
      413,
    );
    const body = JSON.stringify({ ref: 'refs/heads/main' });
    const push = (key: string) =>
      fetch(`${url}/events/github`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-github-event': 'push',
          'x-github-delivery': randomUUID(),
          'x-hub-signature-256': `sha256=${createHmac('sha256', key).update(body).digest('hex')}`,
        },
        body,
      });
    expect((await push('wrong-signing-secret-0123456789abcdef')).status).toBe(
      401,
    );
    expect((await push(signing)).status).toBe(202);
    const deadline = Date.now() + 60_000;
    while (started.length < 2 && Date.now() < deadline)
      await new Promise((resolve) => setTimeout(resolve, 100));
    expect(started).toHaveLength(2);

    await host.close();
    host = undefined;
    await expect(post(current, 'three', { amount: 3 })).rejects.toThrow();
    host = await create();
    await register(host);
    expect((await post(current, 'one', { amount: 1 })).status).toBe(200);
  } finally {
    await host?.close();
  }
});
