import { describe, expect, it } from 'bun:test';
import { readFileSync } from 'node:fs';
import {
  type AuthoringDocument,
  FlektorError,
  preflightDocument,
} from '../index.js';
import { OperationCatalog, validateDocument } from '../testing.js';

describe('document validation', () => {
  it('reports unknown entries, duplicate nodes and unresolved references', () => {
    const document = {
      apiVersion: '1.0.0',
      workflow: { id: 'demo', entry: ['missing'] },
      nodes: [
        {
          id: 'start',
          operation: 'custom.start',
          input: { value: '@node.end.output' },
        },
        { id: 'start', operation: 'custom.start', input: {} },
      ],
    } as never;

    const report = validateDocument(document);
    expect(report.valid).toBe(false);
    expect(report.diagnostics.map((item) => item.code)).toEqual(
      expect.arrayContaining([
        'duplicate_node_id',
        'unresolved_reference',
        'unknown_entry',
      ]),
    );
  });

  it('validates operation input against the generated catalog', () => {
    const document = {
      apiVersion: '1.0.0',
      workflow: { id: 'demo', entry: ['delay'] },
      nodes: [{ id: 'delay', operation: 'core.delay', input: {} }],
    } as never;

    const report = validateDocument(document, new OperationCatalog());
    expect(report.valid).toBe(false);
    expect(
      report.diagnostics.some(
        (item) => item.code === 'operation_input_mismatch',
      ),
    ).toBe(true);
  });

  it('keeps preflight levels honest when the Wasm semantic utility is unavailable', () => {
    const document: AuthoringDocument = {
      apiVersion: '1.0.0',
      workflow: { id: 'semantic-level', entry: ['start'] },
      nodes: [{ id: 'start', operation: 'core.mapping', input: {} }],
    };

    const report = validateDocument(document, undefined, undefined, {
      level: 'semantic',
    });

    expect(report.valid).toBe(false);
    expect(report.structuralOnly).toBe(true);
    expect(report.levelsRun).toEqual(['structural']);
    expect(report.diagnostics).toContainEqual(
      expect.objectContaining({
        code: 'invalid_document',
        message: 'Offline semantic validation could not run',
      }),
    );
  });

  it('rejects retries for at-least-once effects unless duplicates are acknowledged', () => {
    const catalog = new OperationCatalog([
      {
        name: 'custom.write',
        capabilities: [],
        effect: { class: 'at_least_once' },
      },
    ]);
    const document: AuthoringDocument = {
      apiVersion: '1.0.0',
      workflow: { id: 'effect-retry', entry: ['write'] },
      nodes: [
        {
          id: 'write',
          operation: 'custom.write',
          input: {},
          retries: { maxAttempts: 2, backoffMs: 10 },
          compensateWith: 'undo',
        },
      ],
    };

    const rejected = validateDocument(document, catalog);
    expect(rejected.diagnostics).toContainEqual(
      expect.objectContaining({
        code: 'EFFECT_RETRY_UNSAFE',
        path: '/nodes/0/retries',
        severity: 'error',
      }),
    );

    const firstNode = document.nodes.at(0);
    if (firstNode === undefined) throw new Error('Expected one workflow node');

    const accepted = validateDocument(
      {
        ...document,
        nodes: [{ ...firstNode, acknowledgeDuplicateEffects: true }],
      },
      catalog,
    );
    expect(accepted.diagnostics.map((item) => item.code)).not.toContain(
      'EFFECT_RETRY_UNSAFE',
    );
  });

  it('warns that an at-least-once effect without retries may be redelivered', () => {
    const catalog = new OperationCatalog([
      {
        name: 'custom.write',
        capabilities: [],
        effect: { class: 'at_least_once' },
      },
    ]);
    const report = validateDocument(
      {
        apiVersion: '1.0.0',
        workflow: { id: 'effect-redelivery', entry: ['write'] },
        nodes: [{ id: 'write', operation: 'custom.write', input: {} }],
      },
      catalog,
    );

    expect(report.valid).toBe(true);
    expect(report.diagnostics).toContainEqual(
      expect.objectContaining({
        code: 'EFFECT_REDELIVERY_POSSIBLE',
        severity: 'warning',
      }),
    );
  });

  it('accepts patch versions in the supported 1.0.x authoring series', () => {
    const document: AuthoringDocument = {
      apiVersion: '1.0.42',
      workflow: { id: 'patch-version', entry: ['start'] },
      nodes: [{ id: 'start', operation: 'core.mapping', input: {} }],
    };

    const report = validateDocument(document);

    expect(report.diagnostics.map((item) => item.code)).not.toContain(
      'unsupported_api_version',
    );
  });

  it('rejects authoring API versions outside 1.0.x', () => {
    const document = {
      apiVersion: '1.1.0',
      workflow: { id: 'unsupported-version', entry: ['start'] },
      nodes: [{ id: 'start', operation: 'core.mapping', input: {} }],
    } as never;

    const report = validateDocument(document);

    expect(report.diagnostics).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          code: 'unsupported_api_version',
          path: '/apiVersion',
        }),
      ]),
    );
  });

  it('validates the shared authoring parity fixture with its patch version', () => {
    const document = JSON.parse(
      readFileSync(
        new URL(
          '../../../../../../contracts/1.0.0/fixtures/authoring-parity.json',
          import.meta.url,
        ),
        'utf8',
      ),
    ) as AuthoringDocument;

    const report = validateDocument(document);

    expect(document.apiVersion).toBe('1.0.42');
    expect(report.diagnostics.map((item) => item.code)).not.toContain(
      'unsupported_api_version',
    );
  });

  it('requires an event catalog for application event bindings', () => {
    const document: AuthoringDocument = {
      apiVersion: '1.0.0',
      workflow: {
        id: 'typed-orders',
        entry: ['start'],
        invocationTriggers: [
          {
            id: 'orders',
            source: { source: 'event', name: 'order.created' },
            target: {},
            input: { expression: 'literal', value: {} },
            idempotency: { expression: 'literal', value: 'order' },
          },
        ],
      },
      nodes: [{ id: 'start', operation: 'core.mapping', input: {} }],
    };

    const report = validateDocument(document);

    expect(report.valid).toBe(false);
    expect(report.diagnostics).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          code: 'missing_event_catalog',
          path: '/workflow/invocationTriggers/0/source/name',
        }),
      ]),
    );
  });

  it('rejects cyclic unknown input during preflight without overflowing', () => {
    const value: Record<string, unknown> = {};
    value.self = value;
    const report = preflightDocument(value);
    expect(report.valid).toBe(false);
    expect(report.diagnostics).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          code: 'document_too_deep',
          source: 'sdk_preflight',
        }),
      ]),
    );
  });

  it('derives public error classification from the neutral registry', () => {
    const error = new FlektorError('EXECUTION_CONFLICT', 'digest conflict');
    expect(error.category).toBe('conflict');
    expect(error.retryable).toBe(true);
    expect(error.terminal).toBe(false);
  });

  it('validates retry exclusions and predicates against the contract', () => {
    const document: AuthoringDocument = {
      apiVersion: '1.0.0',
      workflow: { id: 'retry', entry: ['start'] },
      nodes: [
        {
          id: 'start',
          operation: 'custom.start',
          retries: {
            maxAttempts: 2,
            backoffMs: 1,
            nonRetryable: ['UNKNOWN_CODE'],
            retryIf: { plain: true },
          },
        },
      ],
    };

    const report = validateDocument(document);

    expect(report.diagnostics.map((item) => item.code)).toEqual(
      expect.arrayContaining(['invalid_document']),
    );
    expect(report.diagnostics).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ path: '/nodes/0/retries/nonRetryable/0' }),
        expect.objectContaining({ path: '/nodes/0/retries/retryIf' }),
      ]),
    );
  });

  it('validates the 1.0 batch trigger contract without changing existing documents', () => {
    const document: AuthoringDocument = {
      apiVersion: '1.0.0',
      workflow: {
        id: 'batched-orders',
        entry: ['start'],
        invocationTriggers: [
          {
            id: 'orders',
            source: { source: 'event', name: 'order.created' },
            target: {},
            input: { expression: 'path', value: '$.payload' },
            idempotency: { expression: 'path', value: '$.request_id' },
            batch: { maxSize: 10, timeoutMs: 5_000 },
          },
        ],
      },
      eventCatalog: {
        revision: '1',
        events: {
          'order.created': {
            name: 'order.created',
            schema: { type: 'object' },
          },
        },
      },
      nodes: [{ id: 'start', operation: 'custom.start', input: {} }],
    };

    const report = validateDocument(document);

    expect(report.valid).toBe(true);
  });

  it('validates defer fan-out, unique ids and expression semantics', () => {
    const document: AuthoringDocument = {
      apiVersion: '1.0.0',
      workflow: { id: 'deferred', entry: ['start'], maxFanOut: 1 },
      defers: [
        {
          id: 'notify',
          target: {
            type: 'workflowRun',
            workflowId: 'notifications',
            version: '1.0.0',
          },
          runOn: ['success'],
          input: { expression: 'path', value: '$' },
          idempotency: { expression: 'literal', value: 'notify' },
          maxDepth: 3,
        },
        {
          id: 'notify',
          target: {
            type: 'workflowRun',
            workflowId: 'notifications',
            version: '1.0.0',
          },
          runOn: ['failure'],
          input: { expression: 'literal', value: {} },
          idempotency: { expression: 'literal', value: 1 },
          maxDepth: 3,
        },
      ],
      nodes: [{ id: 'start', operation: 'core.mapping', input: {} }],
    };

    const report = validateDocument(document);

    expect(report.valid).toBe(false);
    expect(report.diagnostics).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          code: 'fan_out_limit_exceeded',
          path: '/defers',
        }),
        expect.objectContaining({
          code: 'invalid_document',
          path: '/defers/1/id',
        }),
        expect.objectContaining({
          code: 'invalid_document',
          path: '/defers/0/input/value',
        }),
        expect.objectContaining({
          code: 'invalid_document',
          path: '/defers/1/idempotency/value',
        }),
      ]),
    );
  });

  it('rejects unpinned tools before semantic compilation', () => {
    const document: AuthoringDocument = {
      apiVersion: '1.0.0',
      workflow: { id: 'tools', entry: ['start'] },
      tools: { jq: 'jq@latest' },
      nodes: [{ id: 'start', operation: 'core.mapping', input: {} }],
    };

    const report = validateDocument(document);

    expect(report.valid).toBe(false);
    expect(report.diagnostics).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          code: 'invalid_tool_pin',
          path: '/tools/jq',
        }),
      ]),
    );
  });

  it('rejects batch triggers combined with cancellation', () => {
    const document: AuthoringDocument = {
      apiVersion: '1.0.0',
      workflow: {
        id: 'invalid-batch',
        entry: ['start'],
        invocationTriggers: [
          {
            id: 'orders',
            source: { source: 'event', name: 'order.created' },
            target: {},
            input: { expression: 'literal', value: {} },
            idempotency: { expression: 'literal', value: 'run' },
            cancelOn: { event: 'order.cancelled', timeoutMs: 1_000 },
            batch: { maxSize: 2, timeoutMs: 1_000 },
          },
        ],
      },
      nodes: [{ id: 'start', operation: 'custom.start', input: {} }],
    };

    const report = validateDocument(document);

    expect(report.valid).toBe(false);
    expect(report.diagnostics).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          path: '/workflow/invocationTriggers/0/cancelOn',
        }),
      ]),
    );
  });

  it('rejects legacy node triggers and forbidden weighted edge keys', () => {
    // Arrange
    const legacy = {
      apiVersion: '1.0.0',
      workflow: { id: 'legacy', entry: ['start'] },
      nodes: [
        {
          id: 'start',
          operation: 'core.mapping',
          input: {},
          triggers: { event: { name: 'node.other.succeeded' } },
        },
      ],
    } as never;
    const forbidden = {
      apiVersion: '1.0.0',
      workflow: { id: 'weighted', entry: ['source'] },
      nodes: [
        { id: 'source', operation: 'core.mapping', input: {} },
        { id: 'canary', operation: 'core.mapping', input: {} },
        { id: 'standard', operation: 'core.mapping', input: {} },
      ],
      edges: [
        {
          from: 'source',
          to: {
            any: [
              { node: 'canary', weight: 10, percent: 10 },
              { node: 'standard', weight: 90 },
            ],
            select: 'hash',
          },
        },
      ],
    } as never;

    // Act
    const legacyReport = validateDocument(legacy);
    const forbiddenReport = validateDocument(forbidden);

    // Assert
    expect(legacyReport.diagnostics).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          code: 'triggers_removed',
          path: '/nodes/0/triggers',
        }),
      ]),
    );
    expect(forbiddenReport.valid).toBe(false);
    expect(
      forbiddenReport.diagnostics.some(
        (item) =>
          item.code === 'edge_leaf_invalid' || item.code === 'invalid_document',
      ),
    ).toBe(true);
  });

  it('rejects batch triggers with non-event sources and debounce', () => {
    const document: AuthoringDocument = {
      apiVersion: '1.0.0',
      workflow: {
        id: 'invalid-batch-policy',
        entry: ['start'],
        invocationTriggers: [
          {
            id: 'nightly',
            source: { source: 'schedule', scheduleId: 'nightly' },
            target: {},
            input: { expression: 'literal', value: {} },
            idempotency: { expression: 'literal', value: 'run' },
            flowControl: { debounce: { periodMs: 1, timeoutMs: 1 } },
            batch: { maxSize: 2, timeoutMs: 1_000 },
          },
        ],
      },
      nodes: [{ id: 'start', operation: 'custom.start', input: {} }],
    };

    const report = validateDocument(document);

    expect(report.valid).toBe(false);
    expect(
      report.diagnostics.filter((item) => item.code === 'invalid_document'),
    ).toHaveLength(2);
  });
});
