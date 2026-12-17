import { validateWorkflowDocument } from './validate.js';
import type {
  AuthoringDocument,
  SafeDiagnostic,
  ValidationLevel,
} from './types.js';

export type SafeExplanation = {
  readonly valid: boolean;
  readonly levelsRun: readonly ValidationLevel[];
  readonly diagnostics: readonly SafeDiagnostic[];
  readonly nodes: readonly {
    readonly ref: string;
    readonly operation: string;
    readonly dependsOn: readonly string[];
  }[];
  readonly edges: readonly { readonly from: string; readonly to: string }[];
};

export async function explainWorkflowDocument(
  document: AuthoringDocument,
  context: {
    readonly allowedOperations: ReadonlySet<string>;
    readonly maxDocumentBytes: number;
    readonly maxNodes: number;
  },
): Promise<SafeExplanation> {
  const validation = await validateWorkflowDocument(document, 'V3', context);
  if (!validation.valid)
    return {
      valid: false,
      levelsRun: validation.levelsRun,
      diagnostics: validation.diagnostics,
      nodes: [],
      edges: [],
    };

  const aliases = new Map(
    document.nodes.map((node, index) => [node.id, `node-${index + 1}`]),
  );
  const dependencies = new Map<string, Set<string>>();
  const edges: { from: string; to: string }[] = [];
  for (const edge of document.edges ?? []) {
    const sources = endpointNodes(edge.from);
    const targets = endpointNodes(edge.to);
    for (const source of sources) {
      for (const target of targets) {
        const from = aliases.get(source);
        const to = aliases.get(target);
        if (from === undefined || to === undefined) continue;
        const current = dependencies.get(to) ?? new Set<string>();
        current.add(from);
        dependencies.set(to, current);
        if (!edges.some((item) => item.from === from && item.to === to))
          edges.push({ from, to });
      }
    }
  }
  for (const node of document.nodes) {
    const from = aliases.get(node.id);
    if (from === undefined) continue;
    for (const reference of collectNodeReferences(node.input)) {
      const to = aliases.get(reference);
      if (to === undefined || to === from) continue;
      const current = dependencies.get(from) ?? new Set<string>();
      current.add(to);
      dependencies.set(from, current);
      if (!edges.some((item) => item.from === to && item.to === from))
        edges.push({ from: to, to: from });
    }
  }
  return {
    valid: true,
    levelsRun: validation.levelsRun,
    diagnostics: [],
    nodes: document.nodes.map((node, index) => ({
      ref: `node-${index + 1}`,
      operation: node.operation,
      dependsOn: [...(dependencies.get(`node-${index + 1}`) ?? [])].sort(),
    })),
    edges: edges.slice(0, 4_000),
  };
}

function endpointNodes(value: unknown): string[] {
  if (typeof value === 'string') return [value];
  if (!isRecord(value)) return [];
  if (typeof value.node === 'string') return [value.node];
  if (Array.isArray(value.all)) return value.all.flatMap(endpointNodes);
  if (Array.isArray(value.any)) return value.any.flatMap(endpointNodes);
  return [];
}

function collectNodeReferences(
  value: unknown,
  found: string[] = [],
  depth = 0,
): string[] {
  if (depth > 32 || found.length >= 1_000) return found;
  if (typeof value === 'string') {
    const match = /^@node\.([^.]+)/.exec(value);
    if (match?.[1] !== undefined) found.push(match[1]);
  } else if (Array.isArray(value)) {
    for (const item of value) collectNodeReferences(item, found, depth + 1);
  } else if (isRecord(value)) {
    for (const item of Object.values(value))
      collectNodeReferences(item, found, depth + 1);
  }
  return found;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}
