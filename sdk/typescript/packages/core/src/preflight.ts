import { rustAuthoringDiagnostics } from '@flektor-io/types';
import {
  type DiagnosticOrigin,
  type Diagnostic,
  errorDiagnostic,
  limitDiagnostic,
  type PreflightReport,
} from './diagnostics.js';
import { defaultResourceLimits } from './limits.js';
import type { AuthoringDocument } from './types/document.js';
import type { JsonValue } from './types/json.js';

export function structuralDiagnostics(input: unknown): Diagnostic[] {
  let documentJson: string | undefined;
  try {
    documentJson = JSON.stringify(withAuthoringDefaults(input));
  } catch {
    return [];
  }
  if (documentJson === undefined) return [];
  const result = rustAuthoringDiagnostics(documentJson);
  return result.diagnostics.map((item) => {
    const code = 'invalid_document';
    const path = readString(item.path);
    const message =
      readString(item.message) ?? readString(item.reference) ?? code;
    return {
      code,
      message,
      ...(path === undefined ? {} : { path }),
      ...readOptionalString('subject', item.subject),
      ...readOptionalString('expected', item.expected),
      ...readOptionalString('actual', item.actual),
      ...readOptionalString('reference', item.reference),
      ...readOptionalOrigin(item.origin),
      severity: 'error',
      source: 'sdk_preflight',
    };
  });
}

function readString(value: unknown): string | undefined {
  return typeof value === 'string' ? value : undefined;
}

function readOptionalString(
  key: 'subject' | 'expected' | 'actual' | 'reference',
  value: unknown,
): Partial<Diagnostic> {
  return typeof value === 'string' ? { [key]: value } : {};
}

function readOptionalOrigin(value: unknown): Partial<Diagnostic> {
  if (value === null || typeof value !== 'object' || Array.isArray(value))
    return {};
  const origin = value as Record<string, unknown>;
  if (typeof origin.file !== 'string' || typeof origin.line !== 'number')
    return {};
  return { origin: origin as unknown as DiagnosticOrigin };
}

function withAuthoringDefaults(input: unknown): unknown {
  if (input === null || typeof input !== 'object' || Array.isArray(input))
    return input;
  return input;
}

export function preflightDocument(
  input: unknown,
): PreflightReport<AuthoringDocument> {
  const diagnostics: Diagnostic[] = [];
  if (input === null || typeof input !== 'object' || Array.isArray(input)) {
    diagnostics.push(
      errorDiagnostic(
        'invalid_document',
        'Workflow document must be a JSON object',
        '/',
      ),
    );
    return {
      diagnostics: diagnostics.map((diagnostic) => ({
        ...diagnostic,
        source: 'sdk_preflight' as const,
      })),
      valid: false,
      structuralOnly: true,
      levelsRun: ['structural'],
    };
  }
  const normalizedInput = withAuthoringDefaults(input) as AuthoringDocument;
  const document = normalizedInput as Partial<AuthoringDocument>;
  let bytes = 0;
  let serializable = true;
  try {
    const encoded = JSON.stringify(input);
    if (encoded === undefined) serializable = false;
    else bytes = new TextEncoder().encode(encoded).length;
  } catch {
    serializable = false;
  }
  if (!serializable)
    diagnostics.push(
      errorDiagnostic(
        'invalid_document',
        'Workflow document is not JSON serializable',
        '/',
      ),
    );
  if (bytes > defaultResourceLimits.maxDocumentBytes)
    diagnostics.push(
      limitDiagnostic(
        'document_too_large',
        bytes,
        defaultResourceLimits.maxDocumentBytes,
        '/',
      ),
    );
  const depth = jsonDepth(normalizedInput as JsonValue);
  if (depth > defaultResourceLimits.maxJsonDepth)
    diagnostics.push(
      limitDiagnostic(
        'document_too_deep',
        depth,
        defaultResourceLimits.maxJsonDepth,
        '/',
      ),
    );
  try {
    diagnostics.push(...legacyTriggerDiagnostics(normalizedInput));
    diagnostics.push(...structuralDiagnostics(normalizedInput));
    validateDeferConstraints(document, diagnostics);
  } catch {
    diagnostics.push(
      errorDiagnostic('invalid_document', 'Workflow document is invalid', '/'),
    );
  }
  if (
    Array.isArray(document.nodes) &&
    document.nodes.length > defaultResourceLimits.maxNodes
  )
    diagnostics.push(
      limitDiagnostic(
        'too_many_nodes',
        document.nodes.length,
        defaultResourceLimits.maxNodes,
        '/nodes',
      ),
    );
  return {
    value: document as AuthoringDocument,
    diagnostics: diagnostics
      .slice(0, defaultResourceLimits.maxDiagnostics)
      .map((diagnostic) => ({
        ...diagnostic,
        source: 'sdk_preflight' as const,
      })),
    valid: diagnostics.every((diagnostic) => diagnostic.severity !== 'error'),
    structuralOnly: true,
    levelsRun: ['structural'],
  };
}

function legacyTriggerDiagnostics(input: unknown): Diagnostic[] {
  if (input === null || typeof input !== 'object' || Array.isArray(input))
    return [];
  const nodes = (input as Record<string, unknown>).nodes;
  if (!Array.isArray(nodes)) return [];
  return nodes.flatMap((node, index) => {
    if (
      node === null ||
      typeof node !== 'object' ||
      Array.isArray(node) ||
      !Object.hasOwn(node, 'triggers')
    )
      return [];
    return [
      errorDiagnostic(
        'triggers_removed',
        'nodes[].triggers was removed; author control-flow with top-level edges',
        `/nodes/${index}/triggers`,
      ),
    ];
  });
}

export function preflight(input: unknown): PreflightReport<AuthoringDocument> {
  return preflightDocument(input);
}

export function validateDeferConstraints(
  document: Partial<AuthoringDocument>,
  diagnostics: Diagnostic[],
): void {
  if (!Array.isArray(document.defers)) return;
  const configuredLimit = document.workflow?.maxFanOut;
  const maxFanOut = typeof configuredLimit === 'number' ? configuredLimit : 64;
  if (document.defers.length > maxFanOut)
    diagnostics.push(
      limitDiagnostic(
        'fan_out_limit_exceeded',
        document.defers.length,
        maxFanOut,
        '/defers',
      ),
    );
  const ids = new Set<string>();
  for (const [index, defer] of document.defers.entries()) {
    if (defer === null || typeof defer !== 'object' || Array.isArray(defer))
      continue;
    if (typeof defer.id === 'string' && ids.has(defer.id))
      diagnostics.push(
        errorDiagnostic(
          'invalid_document',
          `Duplicate defer id: ${defer.id}`,
          `/defers/${index}/id`,
        ),
      );
    if (typeof defer.id === 'string') ids.add(defer.id);
    validateDeferExpression(
      defer.input,
      `/defers/${index}/input`,
      false,
      diagnostics,
    );
    validateDeferExpression(
      defer.idempotency,
      `/defers/${index}/idempotency`,
      true,
      diagnostics,
    );
  }
}

function validateDeferExpression(
  expression: unknown,
  path: string,
  requireString: boolean,
  diagnostics: Diagnostic[],
): void {
  if (
    expression === null ||
    typeof expression !== 'object' ||
    Array.isArray(expression)
  )
    return;
  const candidate = expression as { expression?: unknown; value?: unknown };
  if (
    candidate.expression === 'path' &&
    (typeof candidate.value !== 'string' ||
      candidate.value === '$' ||
      !candidate.value.startsWith('$'))
  )
    diagnostics.push(
      errorDiagnostic(
        'invalid_document',
        'Defer path expressions must select a value below $.',
        `${path}/value`,
      ),
    );
  if (
    requireString &&
    candidate.expression === 'literal' &&
    typeof candidate.value !== 'string'
  )
    diagnostics.push(
      errorDiagnostic(
        'invalid_document',
        'Defer idempotency literals must be strings.',
        `${path}/value`,
      ),
    );
}

export function jsonDepth(
  value: unknown,
  depth = 0,
  seen: WeakSet<object> = new WeakSet(),
): number {
  if (value === null || typeof value !== 'object') return depth;
  if (seen.has(value)) return Number.POSITIVE_INFINITY;
  seen.add(value);
  const children = Array.isArray(value) ? value : Object.values(value);
  const maximum = Math.max(
    depth,
    ...children.map((item) => jsonDepth(item, depth + 1, seen)),
  );
  seen.delete(value);
  return maximum;
}
