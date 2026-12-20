import { describe, expect, it } from 'bun:test';
import { readFileSync, readdirSync } from 'node:fs';
import {
  condition,
  defaultResourceLimits,
  expr,
  FlektorError,
  PublicWorkflow,
  refs,
  WorkflowRef,
} from '../index.js';
import { OperationCatalog, Workflow } from '../testing.js';

const invalidYamlDirectory = new URL(
  '../../../../../../contracts/1.0.0/fixtures/authoring-invalid-yaml/',
  import.meta.url,
);
const workflowRefFixture = JSON.parse(
  readFileSync(
    new URL(
      '../../../../../../contracts/1.0.0/fixtures/workflow-ref.json',
      import.meta.url,
    ),
    'utf8',
  ),
) as {
  latest: {
    namespace: string;
    environment: string;
    workflowId: string;
    version?: string;
    versionTag?: string;
  };
};

function reverseObjectKeys(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(reverseObjectKeys);
  if (typeof value !== 'object' || value === null) return value;
  return Object.fromEntries(
    Object.entries(value)
      .reverse()
      .map(([key, nested]) => [key, reverseObjectKeys(nested)]),
  );
}

describe('authoring', () => {
  it('serializes latest workflow references using the shared fixture', () => {
    // Arrange
    const latest = WorkflowRef.latest('normalize', 'billing', 'staging');

    // Act
    const serialized = latest.toJSON();

    // Assert
    expect(serialized).toEqual(workflowRefFixture.latest);
    expect(latest.toInvocationTarget()).not.toHaveProperty('version');
    expect(latest.toInvocationTarget()).not.toHaveProperty('versionTag');
  });

  it('builds, validates, canonicalizes and explains a workflow', () => {
    // Arrange
    const workflow = Workflow.create('orders', 'Orders')
      .entry('fetch')
      .const('region', 'ar');
    workflow.node('fetch', 'core.mapping').input({ id: refs.event('id') });
    const finish = workflow
      .node('finish', 'core.end')
      .input({ kind: 'none' })
      .handle();
    workflow.edge(
      { node: 'fetch', on: 'succeeded', when: expr.eq(1, 1) as never },
      finish,
    );
    const document = workflow.toJSON();

    // Act
    const report = workflow.validate(new OperationCatalog());
    const digest = workflow.digest();
    const explanation = workflow.explain();
    const canonicalJson = workflow.toCanonicalJson();

    // Assert
    expect(report.valid).toBe(true);
    expect(digest).toMatch(/^sha256:[0-9a-f]{64}$/);
    expect(explanation.edges).toHaveLength(1);
    expect(canonicalJson).toContain('apiVersion');
    expect('triggers' in (document.nodes[1] ?? {})).toBe(false);
    expect(document.edges).toEqual([
      {
        from: { node: 'fetch', on: 'succeeded', when: { $eq: [1, 1] } },
        to: 'finish',
      },
    ]);
  });

  it('authors execution deadlines and filtered failure routes through both builders', () => {
    const graphWorkflow = Workflow.create('deadline-graph').timeoutMs(60_000);
    const charge = graphWorkflow.node('charge', 'core.mapping').handle();
    const review = graphWorkflow.node('review', 'core.end').handle();
    graphWorkflow.entry(charge).edgeOnError(charge, review, {
      domainCodes: ['CARD_DECLINED'],
      errorCodes: ['PAYMENT_REJECTED'],
    });

    const publicWorkflow =
      PublicWorkflow.create('deadline-public').timeoutMs(30_000);
    const publicCharge = publicWorkflow.node('charge', 'core.mapping').handle();
    const publicReview = publicWorkflow.node('review', 'core.end').handle();
    publicWorkflow
      .entry(publicCharge)
      .edgeOnError(publicCharge, publicReview, { httpStatuses: [503] });

    expect(graphWorkflow.toJSON().workflow.timeoutMs).toBe(60_000);
    expect(graphWorkflow.toJSON().edges?.[0]).toMatchObject({
      from: { node: 'charge', on: 'failed' },
      to: 'review',
      error: {
        domainCodes: ['CARD_DECLINED'],
        errorCodes: ['PAYMENT_REJECTED'],
      },
    });
    expect(publicWorkflow.toJSON().workflow.timeoutMs).toBe(30_000);
    expect(publicWorkflow.toJSON().edges?.[0]).toMatchObject({
      from: { node: 'charge', on: 'failed' },
      to: 'review',
      error: { httpStatuses: [503] },
    });
  });

  it('authors and validates workflow circuit-breaker policies', () => {
    const policy = {
      failure: { threshold: 1, counterWindowMs: 1_000, openForMs: 5_000 },
      recovery: { threshold: 2, counterWindowMs: 2_000 },
      onOpen: { output: { statusCode: 409, body: { error: 'disabled' } } },
    } as const;
    const workflow = Workflow.create('versioned').entry('start');
    workflow.node('start', 'core.mapping');
    workflow.workflowCircuitBreaker(policy);

    expect(workflow.toJSON().workflow.policies).toEqual({
      circuitBreaker: policy,
    });
    expect(workflow.validate().valid).toBe(true);

    expect(() =>
      Workflow.fromJSON({
        ...workflow.toJSON(),
        workflow: {
          ...workflow.toJSON().workflow,
          policies: { circuitBreaker: { failure: { threshold: 1_000_001 } } },
        },
      }),
    ).toThrow();
  });

  it('matches the Rust digest fixture for a two-entry workflow', () => {
    // Arrange
    const workflow = Workflow.create('etl-dos-entradas').entry(
      'orders',
      'customers',
    );
    workflow.node('orders', 'acme.orders.fetch');
    workflow.node('customers', 'acme.customers.fetch');

    // Act
    const digest = workflow.digest();

    // Assert
    expect(digest).toBe(
      'sha256:8be39531275e6a98d2aa7617801bb8db893f3d5be0edcbdf6e8230505d03715e',
    );
  });

  it('ignores JSON key order and whitespace when computing Graph identity', () => {
    // Arrange
    const workflow = Workflow.create('canonical-order').entry('start');
    workflow.node('start', 'core.mapping').input({ z: 1, a: 2 });
    const compact = JSON.stringify(workflow.toJSON());
    const reordered = JSON.stringify(
      reverseObjectKeys(workflow.toJSON()),
      null,
      2,
    );

    // Act
    const compactWorkflow = Workflow.parse(compact);
    const reorderedWorkflow = Workflow.parse(reordered);

    // Assert
    expect(reordered).not.toBe(compact);
    expect(reorderedWorkflow.toJSON()).toEqual(compactWorkflow.toJSON());
    expect(reorderedWorkflow.toCanonicalJson()).toBe(
      compactWorkflow.toCanonicalJson(),
    );
    expect(reorderedWorkflow.digest()).toBe(compactWorkflow.digest());
  });

  it('supports node handles and conditional diagram edges', () => {
    const workflow = Workflow.create('orders');
    const fetch = workflow.node('acme.orders.fetch').input({
      orderId: workflow.input(),
    });
    const finish = workflow.node('core.end').handle();
    workflow.edge(fetch.succeeded(), finish);
    workflow.entry(fetch);

    expect(finish.id).toBe('end');
    expect(workflow.toJSON().nodes[0]?.input).toEqual({ orderId: '@event' });
    expect(workflow.toMermaid()).toContain('fetch --> end');
    expect(workflow.toDot()).toContain('"fetch" -> "end"');
  });

  it('authors weighted any menus without changing the public edge IR', () => {
    const workflow = Workflow.create('weighted').entry('start');
    const start = workflow.node('start', 'core.mapping').handle();
    const canary = workflow.node('canary', 'core.mapping').handle();
    const standard = workflow.node('standard', 'core.mapping').handle();
    workflow.edgeWeighted(start.succeeded(), [
      [canary, 10],
      [standard, 90],
    ]);

    expect(workflow.toJSON().edges).toEqual([
      {
        from: { node: 'start', on: 'succeeded' },
        to: {
          any: [
            { node: 'canary', weight: 10 },
            { node: 'standard', weight: 90 },
          ],
          select: 'weighted',
        },
      },
    ]);
    expect(workflow.validate().valid).toBe(true);
  });

  it('authors workflow call input and variable bindings under the operation input', () => {
    const workflow = Workflow.create('parent').entry('call');
    workflow.workflowCall('call', {
      workflowId: 'child',
      version: '1.0.0',
      bindVariables: true,
      input: {
        map: {
          found: '@node.check.output.found',
          params: { id: '@event.id' },
        },
      },
    });

    expect(workflow.toJSON().nodes[0]?.input).toEqual({
      workflowId: 'child',
      version: '1.0.0',
      input: {
        map: {
          found: '@node.check.output.found',
          params: { id: '@event.id' },
        },
      },
      bindVariables: true,
    });
  });

  it('authors continue-as-new through the generic Graph node builder', () => {
    // Arrange
    const workflow = Workflow.create('continue-as-new').entry('restart');
    workflow.node('restart', 'core.continue_as_new').input({
      event: { name: 'next-batch' },
      carry_state: ['cursor'],
    });

    // Act
    const node = workflow.toJSON().nodes[0];

    // Assert
    expect(node?.operation).toBe('core.continue_as_new');
    expect(node?.input).toEqual({
      event: { name: 'next-batch' },
      carry_state: ['cursor'],
    });
  });

  it('authors a typed event catalog and durable wait binding', () => {
    const workflow = Workflow.create('typed-orders');
    workflow.event('order.created', {
      type: 'object',
      properties: { orderId: { type: 'string' } },
      required: ['orderId'],
      additionalProperties: false,
    });
    const wait = workflow.waitFor('order.created', 'order-42', 5_000, 'wait');
    workflow.entry(wait);

    const document = workflow.toJSON();

    expect(document.eventCatalog).toEqual({
      revision: '1',
      events: {
        'order.created': {
          name: 'order.created',
          schema: {
            type: 'object',
            properties: { orderId: { type: 'string' } },
            required: ['orderId'],
            additionalProperties: false,
          },
        },
      },
    });
    expect(document.nodes[0]?.input).toEqual({
      eventName: 'order.created',
      correlationKey: 'order-42',
      timeoutMs: 5_000,
    });
  });

  it('parses JSON and YAML without losing canonical identity', () => {
    // Arrange
    const workflow = Workflow.create('parse').inputSchema({ type: 'object' });
    workflow.node('start', 'core.mapping');
    const json = workflow.toJSON();

    // Act
    const fromObject = Workflow.fromJSON(json);
    const fromJson = Workflow.parse(JSON.stringify(json));
    const fromYaml = Workflow.fromYAML(workflow.toYaml());
    const roundTripped = Workflow.parse(
      JSON.stringify(Workflow.parse(JSON.stringify(json)).toJSON()),
    ).toJSON();

    // Assert
    expect(fromObject.digest()).toBe(workflow.digest());
    expect(fromJson.digest()).toBe(workflow.digest());
    expect(fromYaml.digest()).toBe(workflow.digest());
    expect(roundTripped).toEqual(json);
  });

  it('rejects YAML outside the JSON subset in both document APIs', () => {
    // Arrange
    const invalidDocuments = readdirSync(invalidYamlDirectory).map((file) =>
      readFileSync(new URL(file, invalidYamlDirectory), 'utf8'),
    );

    // Act
    const rejectedByBoth = invalidDocuments.map((source) => {
      let workflowCode: string | undefined;
      let publicWorkflowCode: string | undefined;
      let workflowMessage: string | undefined;
      let publicWorkflowMessage: string | undefined;
      let workflowRejected = false;
      let publicWorkflowRejected = false;
      try {
        Workflow.fromYAML(source);
      } catch (error) {
        workflowRejected = true;
        if (error instanceof FlektorError) {
          workflowCode = error.code;
          workflowMessage = error.message;
        }
      }
      try {
        PublicWorkflow.fromYAML(source);
      } catch (error) {
        publicWorkflowRejected = true;
        if (error instanceof FlektorError) {
          publicWorkflowCode = error.code;
          publicWorkflowMessage = error.message;
        }
      }
      return {
        workflowRejected,
        publicWorkflowRejected,
        workflowCode,
        publicWorkflowCode,
        workflowMessage,
        publicWorkflowMessage,
      };
    });

    // Assert
    expect(rejectedByBoth).toEqual(
      invalidDocuments.map(() => ({
        workflowRejected: true,
        publicWorkflowRejected: true,
        workflowCode: 'INVALID_WORKFLOW',
        publicWorkflowCode: 'INVALID_WORKFLOW',
        workflowMessage: expect.stringContaining('YAML'),
        publicWorkflowMessage: expect.stringContaining('YAML'),
      })),
    );
  });

  it('produces the shared graph from the TypeScript builder', () => {
    // Arrange
    const expected = JSON.parse(
      readFileSync(
        new URL(
          '../../../../../../contracts/1.0.0/fixtures/authoring-builder-parity.json',
          import.meta.url,
        ),
        'utf8',
      ),
    );
    const yaml = readFileSync(
      new URL(
        '../../../../../../contracts/1.0.0/fixtures/authoring-builder-parity.yaml',
        import.meta.url,
      ),
      'utf8',
    );
    const workflow = Workflow.create('builder-parity').entry('start');
    const start = workflow
      .node('start', 'core.mapping')
      .input({ value: '@event.value' })
      .handle();
    const fork = workflow.node('fork', 'core.mapping').input({}).handle();
    const left = workflow.node('left', 'core.mapping').input({}).handle();
    const right = workflow.node('right', 'core.mapping').input({}).handle();
    const join = workflow.node('join', 'core.mapping').input({}).handle();
    const wait = workflow
      .waitFor('orders.ready', '@event.orderId', 5_000, 'wait')
      .handle();
    const call = workflow
      .workflowCall('call', { workflowId: 'child', version: '1.0.0' })
      .handle();
    workflow.edge(start.succeeded(), fork);
    workflow.edgeAll(fork.succeeded(), [left, right]);
    workflow.edge(condition.all(left.succeeded(), right.succeeded()), join);
    workflow.edge(join.succeeded(), wait);
    workflow.edge(wait.succeeded(), call);

    // Act
    const actual = workflow.toJSON();
    const fromYaml = Workflow.fromYAML(yaml).toJSON();
    const roundTripped = Workflow.parse(JSON.stringify(actual)).toJSON();

    // Assert
    expect(actual).toEqual(expected);
    expect(fromYaml).toEqual(expected);
    expect(roundTripped).toEqual(expected);
  });

  it('exposes semantic explain metadata', () => {
    const workflow = Workflow.create('explain').entry('start');
    workflow.node('start', 'core.mapping');
    const result = workflow.explain(new OperationCatalog());
    expect(result.schemaVersion).toBe(1);
    expect(result.level).toBe('semantic');
    expect(result.valid).toBe(true);
    expect(result.entry).toEqual(['start']);
    expect(result.nodes[0]?.dependsOn).toEqual([]);
    expect(result.nodes[0]?.effectClass).toBe('pure');
  });

  it('serializes Rust-compatible trace spans', () => {
    const workflow = Workflow.create('traced').entry('start');
    workflow
      .node('start', 'core.mapping')
      .span({ name: 'orders', recordInput: true });
    expect(workflow.toJSON().nodes[0]?.trace).toEqual({
      name: 'orders',
      recordInput: true,
      attributes: {},
    });
  });

  it('serializes workflow and node metric policies', () => {
    const workflow = Workflow.create('billing').entry('charge');
    workflow.metrics({
      builtIn: { 'node.duration': true },
      metrics: {
        charges: {
          kind: 'histogram',
          unit: 'By',
          value: '@event.amount',
          dimensions: { tier: { from: '@event.tier', values: ['gold'] } },
        },
      },
    });
    workflow
      .node('charge', 'core.mapping')
      .metrics({ label: 'charge', use: ['charges'] });
    const document = workflow.toJSON();
    expect(document.workflow.metricsPolicy?.metrics?.charges?.unit).toBe('By');
    expect(document.nodes[0]?.metrics).toEqual({
      label: 'charge',
      use: ['charges'],
    });
  });

  it('serializes typed per-node trace capture policies', () => {
    const workflow = Workflow.create('trace-policy').entry('start');
    workflow.trace({ capture: { inputs: 'declared', outputs: 'all' } });
    workflow.node('start', 'core.mapping').trace({
      input: {
        fields: ['customer.type', 'rows.0.id'],
        mask: ['customer.number'],
      },
      output: { fields: ['score', 'band'] },
    });

    const document = workflow.toJSON();

    expect(document.workflow.trace).toEqual({
      capture: { inputs: 'declared', outputs: 'all' },
    });
    expect(document.nodes[0]?.trace).toEqual({
      input: {
        fields: ['customer.type', 'rows.0.id'],
        mask: ['customer.number'],
      },
      output: { fields: ['score', 'band'] },
    });
    expect(workflow.validate().valid).toBe(true);
  });

  it('serializes declarative cancellation from the authoring builder', () => {
    const workflow = Workflow.create('cancellable').entry('start');
    workflow.node('start', 'core.mapping').cancelOn({
      event: 'order.cancelled',
      match: { $eq: ['@event.state', 'cancelled'] },
      timeoutMs: 60_000,
    });

    const document = workflow.toJSON();

    expect(document.nodes[0]?.cancelOn).toEqual({
      event: 'order.cancelled',
      match: { $eq: ['@event.state', 'cancelled'] },
      timeoutMs: 60_000,
    });
  });

  it('serializes terminal defers in the Rust canonical order', () => {
    const workflow = Workflow.create('orders').entry('start');
    workflow.node('start', 'core.mapping');
    workflow.defer({
      id: 'notify-finished',
      target: {
        type: 'workflowRun',
        workflowId: 'notifications',
        version: '1.0.0',
      },
      runOn: ['cancelled', 'success', 'failure'],
      input: { expression: 'path', value: '$.execution' },
      idempotency: { expression: 'literal', value: 'notify-finished' },
      maxDepth: 3,
    });

    const document = workflow.toJSON();

    expect(document.defers?.[0]?.runOn).toEqual([
      'success',
      'failure',
      'cancelled',
    ]);
    expect(workflow.validate().valid).toBe(true);
  });

  it('serializes hermetic activity posture from the authoring builder', () => {
    const workflow = Workflow.create('hermetic').entry('start');
    workflow.node('start', 'core.mapping').hermetic();

    expect(workflow.toJSON().nodes[0]?.hermetic).toBe(true);
  });

  it('serializes pinned tools and includes them in the workflow digest', () => {
    const workflow = Workflow.create('tools')
      .entry('start')
      .tool(
        'jq',
        'jq@1.7.1#sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef',
      );
    workflow.node('start', 'core.mapping');

    const document = workflow.toJSON();

    expect(document.tools?.jq).toBe(
      'jq@1.7.1#sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef',
    );
    expect(workflow.validate().valid).toBe(true);
  });

  it('serializes declarative flow control from the authoring builder', () => {
    const workflow = Workflow.create('flow-controlled').entry('start');
    workflow.node('start', 'core.mapping').flowControl({
      concurrency: {
        key: '@event.userId',
        limit: 10,
        scope: 'trigger',
      },
    });

    const document = workflow.toJSON();

    expect(document.nodes[0]?.flowControl).toEqual({
      concurrency: {
        key: '@event.userId',
        limit: 10,
        scope: 'trigger',
      },
    });
    expect(workflow.preflight().valid).toBe(true);
  });

  it('serializes failure breakpoints from the authoring builder', () => {
    const workflow = Workflow.create('debuggable').entry('start');
    workflow.node('start', 'core.mapping').breakpoint('exhausted');

    expect(workflow.toJSON().nodes[0]?.breakpoint).toEqual({
      on: 'exhausted',
    });
  });

  it('enforces Rust-compatible authoring resource limits', () => {
    const workflow = Workflow.create('limited').entry('start');
    workflow.node('start', 'core.mapping').input({ value: '@event' });
    const report = workflow.validate(undefined, {
      ...defaultResourceLimits,
      maxNodes: 0,
      maxDiagnostics: 10,
    });
    expect(
      report.diagnostics.some((item) => item.code === 'too_many_nodes'),
    ).toBe(true);
  });
});
