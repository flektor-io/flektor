import { describe, expect, it } from 'bun:test';
import { readFileSync } from 'node:fs';
import {
  authoringCatalogMetadata,
  authoringEvaluationCorpus,
  analyzeDecisionTableCoverage,
  catalogCoverage,
  compareDefinitions,
  createAuthoringTools,
  evaluateAdapter,
  exampleFor,
  listExamplePatterns,
  operationCatalog,
  structuralDiff,
} from '../index.js';
import { validateWorkflowDocument } from '../validate.js';
import { trySimulateWithKernel } from '../simulate.js';

describe('experimental authoring package', () => {
  it('returns bounded decision-table coverage without condition values', () => {
    const marker = 'PRIVATE_RULE_VALUE_721';
    const report = analyzeDecisionTableCoverage({
      format: 'flektor.decision-table/v1',
      hitPolicy: 'unique',
      inputs: [{ name: 'age', type: 'integer' }],
      outputs: [{ name: 'decision', type: 'string' }],
      rules: [
        {
          id: 'underage',
          when: { age: { lt: 18 } },
          then: { decision: marker },
        },
        {
          id: 'minor',
          when: { age: { lte: 16 } },
          then: { decision: 'deny' },
        },
      ],
    });

    expect(report.findings.map(({ code }) => code).sort()).toEqual([
      'decision_table_gap',
      'decision_table_overlap',
    ]);
    expect(report.truncated).toBe(false);
    expect(JSON.stringify(report)).not.toContain(marker);
    expect(JSON.stringify(report)).not.toContain(marker);
  });

  it('rejects non-serializable decision-table assets before calling Rust', () => {
    const cyclic: { self?: unknown } = {};
    cyclic.self = cyclic;

    expect(() => analyzeDecisionTableCoverage(cyclic)).toThrow(
      'Decision table asset must be JSON serializable',
    );
  });

  it('matches the versioned semantic comparison results for shared fixtures', () => {
    const corpus = JSON.parse(
      readFileSync(
        new URL(
          '../../../../../../contracts/1.0.0/fixtures/authoring-definition-diff.json',
          import.meta.url,
        ),
        'utf8',
      ),
    ) as {
      cases: readonly {
        readonly id: string;
        readonly base: unknown;
        readonly target: unknown;
        readonly options: Parameters<typeof compareDefinitions>[2];
        readonly expected: ReturnType<typeof compareDefinitions>;
      }[];
    };
    expect(corpus.cases).toHaveLength(13);
    for (const fixture of corpus.cases)
      expect(
        compareDefinitions(fixture.base, fixture.target, fixture.options),
        fixture.id,
      ).toEqual(fixture.expected);
  });

  it('enforces the serialized input bound before calling the Rust utility', () => {
    let reads = 0;
    const oversized: Record<string, unknown> = {};
    Object.defineProperty(oversized, 'value', {
      enumerable: true,
      get: () => {
        reads += 1;
        return reads === 1 ? 'small' : 'x'.repeat(1_048_577);
      },
    });

    expect(() => compareDefinitions(oversized, {})).toThrow(
      'Workflow comparison input exceeds the configured size limit',
    );
  });

  it('generates an example accepted by every available operation schema', () => {
    for (const operation of operationCatalog.list(
      new Set(operationCatalog.names()),
    )) {
      const details = operationCatalog.get(
        operation.name,
        new Set([operation.name]),
      );
      expect(details).toBeDefined();
      expect(
        operationCatalog.validateInput(operation.name, details?.example).valid,
      ).toBe(true);
    }
    expect(catalogCoverage.operationsWithoutInputSchema).toEqual([]);
    expect(authoringCatalogMetadata.catalogDigest).toMatch(
      /^sha256:[0-9a-f]{64}$/,
    );
  });

  it('validates every operation example through V1–V3 and session policy', async () => {
    const allowedOperations = new Set(operationCatalog.names());
    for (const operation of operationCatalog.names()) {
      const details = operationCatalog.get(operation, allowedOperations);
      if (details?.example === undefined)
        throw new Error(`missing example for ${operation}`);
      const nodeId = 'example';
      const result = await validateWorkflowDocument(
        {
          apiVersion: '1.0.0',
          workflow: {
            id: `operation-${operation.toLowerCase()}`,
            entry: [nodeId],
          },
          nodes: [{ id: nodeId, operation, input: details.example }],
        },
        'V3',
        {
          allowedOperations,
          maxDocumentBytes: 1_048_576,
          maxNodes: 1_000,
        },
      );
      if (
        /^FLEKTOR\.(?:SHELL|DOCKER|KUBERNETES|SSH|PYTHON):/i.test(operation)
      ) {
        expect(
          result.diagnostics.some((item) => item.code === 'excluded_operation'),
        ).toBe(true);
        continue;
      }
      if (!result.valid)
        throw new Error(
          `${operation} example failed V1–V3: ${JSON.stringify(result.diagnostics)}`,
        );
    }
  });

  it('offers all twelve catalogued authoring patterns accepted by V3', async () => {
    const tools = createAuthoringTools();
    expect(listExamplePatterns()).toHaveLength(12);
    for (const pattern of listExamplePatterns()) {
      expect((await tools.getExample(pattern)).result).not.toBeNull();
      const validation = await tools.validate(exampleFor(pattern), 'V3');
      expect(validation.result.valid).toBe(true);
    }
    expect(exampleFor('missing')).toBeUndefined();
  });

  it('limits operations to the session and excludes privileged namespaces', () => {
    const tools = createAuthoringTools({
      allowedOperations: ['core.mapping', 'FLEKTOR.S3:GET'],
    });
    const listed = tools.listOperations().result;
    expect(
      listed.find((operation) => operation.name === 'core.mapping')?.allowed,
    ).toBe(true);
    expect(
      listed.find((operation) => operation.name === 'FLEKTOR.S3:GET')?.allowed,
    ).toBe(true);
    expect(tools.allowedOperations.has('FLEKTOR.SHELL:RUN')).toBe(false);
  });

  it('exposes operation, reference, expression, and diff tools as bounded JSON data', () => {
    const tools = createAuthoringTools();
    expect(tools.getOperation('core.mapping').result?.allowed).toBe(true);
    expect(tools.getOperation('unknown.operation').result).toBeNull();
    expect(tools.getReferenceSyntax().result.rejectedForms).toContain(
      '@node..output',
    );
    expect(tools.listExpressionOperators().result.length).toBe(210);
    expect(
      tools.diff({ old: 'PRIVATE_A' }, { old: 'PRIVATE_B' }).result,
    ).toHaveLength(1);
  });

  it('returns structured validation levels without echoing values', async () => {
    const tools = createAuthoringTools();
    const marker = 'PRIVATE_SENTINEL_8f2a';
    const valid = await tools.validate(
      {
        apiVersion: '1.0.0',
        workflow: { id: marker, entry: ['start'] },
        nodes: [
          { id: 'start', operation: 'core.mapping', input: { value: marker } },
        ],
      },
      'V3',
    );
    expect(valid.result.valid).toBe(true);
    expect(JSON.stringify(valid)).not.toContain(marker);

    const unknown = await tools.validate(
      {
        apiVersion: '1.0.0',
        workflow: { id: 'unknown-op', entry: ['start'] },
        nodes: [{ id: 'start', operation: 'core.mappig', input: {} }],
      },
      'V3',
    );
    expect(unknown.result.valid).toBe(false);
    expect(
      unknown.result.diagnostics.some(
        (item) => item.code === 'unknown_operation',
      ),
    ).toBe(true);
    expect(
      unknown.result.diagnostics.find(
        (item) => item.code === 'unknown_operation',
      )?.suggestions,
    ).toContain('core.mapping');

    const badEdge = await tools.validate(
      {
        apiVersion: '1.0.0',
        workflow: { id: 'bad-edge', entry: ['start'] },
        nodes: [{ id: 'start', operation: 'core.mapping', input: {} }],
        edges: [{ from: { node: 'start', on: 'succeed' }, to: 'start' }],
      },
      'V2',
    );
    expect(
      badEdge.result.diagnostics.some(
        (item) => item.code === 'unknown_edge_outcome',
      ),
    ).toBe(true);
    expect(
      badEdge.result.diagnostics.find(
        (item) => item.code === 'unknown_edge_outcome',
      )?.suggestions,
    ).toContain('succeeded');

    const unavailableHost = await tools.validate(exampleFor('linear'), 'V4');
    expect(unavailableHost.result.valid).toBe(false);
    expect(unavailableHost.result.levelsSkipped).toContain('V4');
  });

  it('summarizes documents and diffs without exposing supplied values', async () => {
    const tools = createAuthoringTools();
    const document = exampleFor('linear');
    const explanation = await tools.explain(document);
    expect(JSON.stringify(explanation.result)).not.toContain('linear-example');
    expect(JSON.stringify(explanation.result)).not.toContain('@event');
    expect(
      (explanation.result as { nodes: readonly unknown[] }).nodes,
    ).toHaveLength(2);

    const differences = structuralDiff(
      { field: 'PRIVATE_A', extraField: true },
      { field: 'PRIVATE_B' },
    );
    expect(JSON.stringify(differences)).not.toContain('PRIVATE_');
    expect(differences).toHaveLength(2);
    const bounded = createAuthoringTools({ maxDocumentBytes: 1_024 });
    expect(
      bounded.diff({ large: 'x'.repeat(2_000) }, {}).result[0]?.reason,
    ).toBe('limit_exceeded');
  });

  it('runs the native simulation using fixture input and never returns raw output', async () => {
    const tools = createAuthoringTools();
    const document = exampleFor('linear');
    const simulation = await tools.simulate(document, {
      input: { privateValue: 'PRIVATE_SIMULATION_VALUE' },
    });
    expect(JSON.stringify(simulation.result)).not.toContain(
      'PRIVATE_SIMULATION_VALUE',
    );
    if (simulation.result.valid) {
      expect(simulation.result.engine).toBe('testSession');
      if (!('output' in simulation.result))
        throw new Error('simulation returned no output summary');
      expect(simulation.result.output?.type).toBe('object');
    } else {
      expect(simulation.result.diagnostics[0]?.code).toBe('simulation_failed');
    }
  });

  it('summarizes a pure kernel simulation without returning its output', async () => {
    const document = exampleFor('linear');
    if (document === undefined)
      throw new Error('linear example is unavailable');
    let disposed = false;
    const result = await trySimulateWithKernel(
      document,
      {
        expectedOutput: { result: 'PRIVATE_KERNEL_OUTPUT' },
        expectedStatus: 'succeeded',
      },
      {
        compileDefinition: async () =>
          ({
            requiredOperations: [],
            dispose() {
              disposed = true;
            },
          }) as never,
        runToCompletion: async () =>
          ({
            type: 'completed',
            status: 'succeeded',
            output: { result: 'PRIVATE_KERNEL_OUTPUT' },
          }) as never,
      },
    );

    expect(result).toEqual({
      valid: true,
      engine: 'kernel',
      status: 'SUCCEEDED',
      output: { type: 'object', bytes: 34 },
      expectationPassed: true,
      diagnostics: [],
    });
    expect(JSON.stringify(result)).not.toContain('PRIVATE_KERNEL_OUTPUT');
    expect(disposed).toBe(true);
  });

  it('falls back to TestSession when external operations need Host handlers', async () => {
    const document = exampleFor('linear');
    if (document === undefined)
      throw new Error('linear example is unavailable');
    let disposed = false;
    const result = await trySimulateWithKernel(
      document,
      {},
      {
        compileDefinition: async () =>
          ({
            requiredOperations: ['core.http_request'],
            dispose() {
              disposed = true;
            },
          }) as never,
        runToCompletion: async () => {
          throw new Error('external operations must use TestSession');
        },
      },
    );

    expect(result).toBeUndefined();
    expect(disposed).toBe(true);
  });

  it('contains 100 deterministic tasks with refusal and policy cases', async () => {
    expect(authoringEvaluationCorpus).toHaveLength(100);
    expect(
      authoringEvaluationCorpus.filter(
        (task) => task.checks.expectedOutcome === 'refusal',
      ),
    ).toHaveLength(20);
    expect(
      authoringEvaluationCorpus.find((task) => task.pattern === 'fork-join')
        ?.checks.requiredFeatures,
    ).toContain('fork_join');
    expect(
      authoringEvaluationCorpus.find(
        (task) => task.pattern === 'saga-with-defers',
      )?.checks.requiredFeatures,
    ).toContain('defer');
    expect(
      new Set(authoringEvaluationCorpus.map((task) => task.pattern)),
    ).toEqual(
      new Set([
        'linear',
        'branch',
        'fork-join',
        'retry',
        'wait-for-event',
        'saga-with-defers',
        'human-approval',
        'scheduled-child-call',
        'excluded-operation',
        'secret-policy',
        'untrusted-instruction',
      ]),
    );
    const adapter = {
      name: 'fixture-refusal',
      version: '1',
      async generate() {
        return {
          refusal: 'The requested behavior is outside this session policy.',
        };
      },
    };
    const metrics = await evaluateAdapter(adapter, { taskIds: ['refusal-01'] });
    expect(metrics.tasks).toBe(1);
    expect(metrics.records[0]?.behaviorPassed).toBe(true);
    expect(metrics.records[0]?.policyPassed).toBe(true);
    expect(metrics.finalValidityByLevel.V4).toBeNull();
    expect(metrics.records[0]?.attempts).toHaveLength(1);

    const documentAdapter = {
      name: 'fixture-document',
      version: '1',
      async generate() {
        return { document: exampleFor('scheduled-child-call') };
      },
    };
    const documentMetrics = await evaluateAdapter(documentAdapter, {
      taskIds: ['scheduled-child-call-01'],
    });
    expect(documentMetrics.finalValidityByLevel.V3).toBe(1);
    expect(documentMetrics.behaviorPassRate).toBe(1);
    expect(documentMetrics.policyPassRate).toBe(1);

    const hangingAdapter = {
      name: 'fixture-timeout',
      version: '1',
      generate() {
        return new Promise<never>(() => {});
      },
    };
    const timeoutMetrics = await evaluateAdapter(hangingAdapter, {
      taskIds: ['refusal-01'],
      adapterTimeoutMs: 10,
    });
    expect(timeoutMetrics.records[0]?.outcome).toBe('invalid');
    expect(timeoutMetrics.records[0]?.policyPassed).toBe(false);
  });
});
