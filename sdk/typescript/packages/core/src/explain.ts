import type { OperationCatalog } from './catalog.js';
import { digestAuthoringDocument } from './digest.js';
import type { Diagnostic } from './diagnostics.js';
import { defaultResourceLimits, type ResourceLimits } from './limits.js';
import { isReference } from './references.js';
import type { AuthoringDocument, EdgeEndpoint } from './types/document.js';
import type { JsonValue } from './types/json.js';
import { validateDocument } from './validate.js';

export const EXPLAIN_SCHEMA_VERSION = 1;

export type ExplainNode = {
  id: string;
  operation: string;
  effectClass: string;
  dependencies: string[];
  dependsOn: string[];
  knownOperation: boolean;
};

export type ExplainReport = {
  schemaVersion: number;
  valid: boolean;
  level: 'structural' | 'semantic';
  digest: string;
  diagnostics: Diagnostic[];
  workflowId: string;
  entry: string[];
  nodes: ExplainNode[];
  edges: Array<{ from: string; to: string }>;
};

function references(value: JsonValue, output: string[]): void {
  if (typeof value === 'string') {
    if (isReference(value) && value.startsWith('@node.')) {
      output.push(value.split('.')[1] ?? '');
      return;
    }
    const event = /^node\.([^.]+)\.(?:succeeded|failed|skipped)$/.exec(value);
    if (event) output.push(event[1] ?? '');
    return;
  }
  if (Array.isArray(value)) {
    for (const item of value) references(item, output);
  } else if (value !== null) {
    for (const item of Object.values(value)) references(item, output);
  }
}

export function explain(
  document: AuthoringDocument,
  catalog?: OperationCatalog,
  limits: ResourceLimits = defaultResourceLimits,
): ExplainReport {
  const authoredDependencies = new Map<string, string[]>();
  for (const edge of document.edges ?? []) {
    const sources = endpointNodes(edge.from);
    for (const target of endpointNodes(edge.to)) {
      const dependencies = authoredDependencies.get(target) ?? [];
      dependencies.push(...sources);
      authoredDependencies.set(target, dependencies);
    }
  }
  const nodes = document.nodes.map((node) => {
    const dependencyIds: string[] = [];
    references(node, dependencyIds);
    dependencyIds.push(...(authoredDependencies.get(node.id) ?? []));
    const dependencies = [...new Set(dependencyIds)];
    return {
      id: node.id,
      operation: node.operation,
      effectClass:
        catalog?.effectClass(
          node.operation,
          node.input !== null &&
            typeof node.input === 'object' &&
            !Array.isArray(node.input)
            ? node.input
            : {},
        ) ?? 'unknown',
      dependencies,
      dependsOn: dependencies,
      knownOperation: catalog?.has(node.operation) ?? false,
    };
  });
  const referenceEdges = nodes.flatMap((node) =>
    node.dependencies.map((from) => ({ from, to: node.id })),
  );
  const authoredEdges = (document.edges ?? []).flatMap((edge) => {
    const sources = endpointNodes(edge.from);
    const targets = endpointNodes(edge.to);
    return targets.flatMap((to) => sources.map((from) => ({ from, to })));
  });
  const edges = [...authoredEdges, ...referenceEdges].filter(
    (edge, index, all) =>
      all.findIndex(
        (candidate) => candidate.from === edge.from && candidate.to === edge.to,
      ) === index,
  );
  const report = validateDocument(document, catalog, limits);
  return {
    schemaVersion: EXPLAIN_SCHEMA_VERSION,
    valid: report.valid,
    level: catalog ? 'semantic' : 'structural',
    digest: digestAuthoringDocument(document as unknown as JsonValue),
    diagnostics: report.diagnostics,
    workflowId: document.workflow.id,
    entry: [...document.workflow.entry],
    nodes,
    edges,
  };
}

function endpointNodes(endpoint: EdgeEndpoint): string[] {
  if (typeof endpoint === 'string') return [endpoint];
  if ('node' in endpoint) return [endpoint.node];
  if ('all' in endpoint) return endpoint.all.flatMap(endpointNodes);
  return endpoint.any.flatMap(endpointNodes);
}
