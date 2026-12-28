import { OperationCatalog } from './catalog.js';
import {
  type AuthoringValidationOptions,
  type Diagnostic,
  errorDiagnostic,
  limitDiagnostic,
  type Report,
  type ValidationLevel,
} from './diagnostics.js';
import { rustAuthoringSemanticDiagnostics } from '@flektor-io/types';
import { defaultResourceLimits, type ResourceLimits } from './limits.js';
import {
  jsonDepth,
  structuralDiagnostics,
  validateDeferConstraints,
} from './preflight.js';
import type { AuthoringDocument, EdgeEndpoint } from './types/document.js';
import type { JsonObject, JsonValue } from './types/json.js';
import { validateOperationInput } from './validate/operations.js';
import {
  validatePolicies,
  validateWorkflowPolicies,
} from './validate/policies.js';
import { collectReferences } from './validate/references.js';

const SUPPORTED_AUTHORING_API_VERSION = /^1\.0\.(?:0|[1-9][0-9]*)$/;

export function validateDocument(
  document: AuthoringDocument,
  catalog?: OperationCatalog,
  limits: ResourceLimits = defaultResourceLimits,
  options: AuthoringValidationOptions = {},
): Report<AuthoringDocument> {
  let diagnostics: Diagnostic[] = [];
  const level =
    options.level ?? (catalog === undefined ? 'structural' : 'catalog');
  const validationCatalog =
    level === 'structural'
      ? undefined
      : (catalog ?? (level === 'catalog' ? new OperationCatalog() : undefined));
  const bytes = new TextEncoder().encode(JSON.stringify(document)).length;
  if (bytes > limits.maxDocumentBytes)
    diagnostics.push(
      limitDiagnostic(
        'document_too_large',
        bytes,
        limits.maxDocumentBytes,
        '/',
      ),
    );
  const depth = jsonDepth(document);
  if (depth > limits.maxJsonDepth)
    diagnostics.push(
      limitDiagnostic('document_too_deep', depth, limits.maxJsonDepth, '/'),
    );
  if (document.nodes.length > limits.maxNodes)
    diagnostics.push(
      limitDiagnostic(
        'too_many_nodes',
        document.nodes.length,
        limits.maxNodes,
        '/nodes',
      ),
    );
  if (!SUPPORTED_AUTHORING_API_VERSION.test(document.apiVersion))
    diagnostics.push(
      errorDiagnostic(
        'unsupported_api_version',
        `Unsupported API version: ${String(document.apiVersion)}`,
        '/apiVersion',
      ),
    );
  for (const [name, pin] of Object.entries(document.tools ?? {})) {
    const expected = new RegExp(
      `^${escapeRegExp(name)}@[^\\s@#]+#sha256:[0-9A-Fa-f]{64}$`,
    );
    if (!expected.test(pin))
      diagnostics.push(
        errorDiagnostic(
          'invalid_tool_pin',
          `Tool ${name} must use name@version#sha256:<64 hex chars>`,
          `/tools/${name}`,
        ),
      );
  }
  diagnostics.push(...structuralDiagnostics(document));
  validateWorkflowPolicies(document, diagnostics);
  diagnostics.push(...legacyTriggerDiagnostics(document));
  validateLets(document, diagnostics);
  validateDeferConstraints(document, diagnostics);
  validateEventCatalog(document, diagnostics);
  for (const [index, trigger] of (
    document.workflow.invocationTriggers ?? []
  ).entries()) {
    const batch = trigger.batch;
    if (batch === undefined || batch === null) continue;
    const path = `/workflow/invocationTriggers/${index}`;
    if (trigger.source.source !== 'event')
      diagnostics.push(
        errorDiagnostic(
          'invalid_document',
          'Batch triggers require an event source',
          `${path}/source`,
        ),
      );
    if (trigger.cancelOn !== undefined && trigger.cancelOn !== null)
      diagnostics.push(
        errorDiagnostic(
          'invalid_document',
          'Batch triggers cannot use cancelOn',
          `${path}/cancelOn`,
        ),
      );
    if (
      trigger.flowControl?.debounce !== undefined ||
      trigger.flowControl?.singleton !== undefined
    )
      diagnostics.push(
        errorDiagnostic(
          'invalid_document',
          'Batch triggers cannot use debounce or singleton flow control',
          `${path}/flowControl`,
        ),
      );
  }
  const ids = new Set<string>();
  const nodeIds = new Set<string>(document.nodes.map((node) => node.id));
  for (const [index, node] of document.nodes.entries()) {
    if (ids.has(node.id))
      diagnostics.push(
        errorDiagnostic(
          'duplicate_node_id',
          `Duplicate node id: ${node.id}`,
          `/nodes/${index}/id`,
        ),
      );
    ids.add(node.id);
  }
  for (const [index, node] of document.nodes.entries()) {
    const path = `/nodes/${index}`;
    if (validationCatalog && !validationCatalog.has(node.operation))
      diagnostics.push(
        errorDiagnostic(
          'unknown_operation',
          `Unknown operation: ${node.operation}`,
          `${path}/operation`,
        ),
      );
    const references: string[] = [];
    collectReferences(node as unknown as JsonValue, references);
    for (const value of references)
      if (value.startsWith('@node.') && !nodeIds.has(value.split('.')[1] ?? ''))
        diagnostics.push(
          errorDiagnostic(
            'unresolved_reference',
            `Unknown node reference: ${value}`,
            path,
          ),
        );
    validatePolicies(node, path, diagnostics);
    if (validationCatalog) {
      validateOperationInput(node, validationCatalog, path, diagnostics);
      const input =
        node.input !== null &&
        typeof node.input === 'object' &&
        !Array.isArray(node.input)
          ? (node.input as JsonObject)
          : {};
      if (
        validationCatalog.effectClass(node.operation, input) === 'at_least_once'
      ) {
        if (
          (node.retries?.maxAttempts ?? 1) > 1 &&
          node.acknowledgeDuplicateEffects !== true
        )
          diagnostics.push(
            errorDiagnostic(
              'EFFECT_RETRY_UNSAFE',
              'The operation may repeat an external effect and the node retries it',
              `${path}/retries`,
            ),
          );
        else if (node.retries === undefined || node.retries === null)
          diagnostics.push({
            code: 'EFFECT_REDELIVERY_POSSIBLE',
            message:
              'The engine may redeliver this at-least-once operation during recovery',
            path: `${path}/retries`,
            severity: 'warning',
          });
      }
    }
  }
  const edges = (document.edges ?? []).flatMap((edge) =>
    edgeDependencies(edge.from, edge.to),
  );
  const edgeKeys = new Set<string>();
  for (const [index, edge] of (document.edges ?? []).entries()) {
    const path = `/edges/${index}`;
    for (const endpoint of [edge.from, edge.to])
      for (const node of endpointNodes(endpoint))
        if (!nodeIds.has(node))
          diagnostics.push(
            errorDiagnostic(
              'unknown_edge_endpoint',
              `Unknown edge endpoint node: ${node}`,
              `${path}/node`,
            ),
          );
    const key = JSON.stringify(edge);
    if (edgeKeys.has(key))
      diagnostics.push(
        errorDiagnostic('duplicate_edge', 'Duplicate edge', path),
      );
    edgeKeys.add(key);
    validateWeightedEndpoint(edge.from, `${path}/from`, false, diagnostics);
    validateWeightedEndpoint(edge.to, `${path}/to`, true, diagnostics);
  }
  if (edges.length > limits.maxEdges)
    diagnostics.push(
      limitDiagnostic(
        'too_many_edges',
        edges.length,
        limits.maxEdges,
        '/edges',
      ),
    );
  const fanOut = new Map<string, number>();
  for (const dependency of edges)
    fanOut.set(dependency, (fanOut.get(dependency) ?? 0) + 1);
  for (const [node, count] of fanOut)
    if (count > limits.maxFanOut)
      diagnostics.push(
        limitDiagnostic(
          'fan_out_limit_exceeded',
          count,
          limits.maxFanOut,
          `/nodes/${node}`,
        ),
      );
  if (
    typeof document.workflow.id !== 'string' ||
    document.workflow.id.length === 0
  )
    diagnostics.push(
      errorDiagnostic(
        'missing_workflow_id',
        'Workflow id is required',
        '/workflow/id',
      ),
    );
  const entry = document.workflow.entry;
  if (!Array.isArray(entry) || entry.length === 0)
    diagnostics.push(
      errorDiagnostic(
        'missing_entry',
        'Workflow entry is required',
        '/workflow/entry',
      ),
    );
  else
    for (const [index, entryId] of entry.entries())
      if (!nodeIds.has(entryId))
        diagnostics.push(
          errorDiagnostic(
            'unknown_entry',
            `Unknown entry node: ${entryId}`,
            `/workflow/entry/${index}`,
          ),
        );
  let levelsRun: ValidationLevel[] =
    level === 'structural'
      ? ['structural']
      : level === 'catalog'
        ? ['structural', 'catalog']
        : validationCatalog === undefined
          ? ['structural']
          : ['structural', 'catalog'];
  if (level === 'semantic') {
    try {
      const result = rustAuthoringSemanticDiagnostics(
        JSON.stringify(document),
        catalog === undefined ? '' : JSON.stringify(catalog.toJSON()),
        options.profile === undefined ? '' : JSON.stringify(options.profile),
        options,
      );
      const limitCodes = new Set([
        'document_too_large',
        'document_too_deep',
        'too_many_nodes',
        'too_many_edges',
        'fan_out_limit_exceeded',
      ]);
      const localLimits = diagnostics.filter((diagnostic) =>
        limitCodes.has(diagnostic.code),
      );
      diagnostics = [
        ...localLimits,
        ...result.diagnostics.map(fromRustDiagnostic),
      ];
      if (result.compaction !== undefined)
        return {
          value: document,
          diagnostics: diagnostics.slice(0, limits.maxDiagnostics),
          valid: diagnostics.every(
            (diagnostic) => diagnostic.severity !== 'error',
          ),
          structuralOnly: false,
          levelsRun: result.levelsRun.filter(isValidationLevel),
          compaction: result.compaction,
        };
      levelsRun = result.levelsRun.filter(isValidationLevel);
    } catch {
      diagnostics = [
        ...diagnostics,
        errorDiagnostic(
          'invalid_document',
          'Offline semantic validation could not run',
          '/',
        ),
      ];
    }
  }
  return {
    value: document,
    diagnostics: diagnostics.slice(0, limits.maxDiagnostics),
    valid: diagnostics.every((diagnostic) => diagnostic.severity !== 'error'),
    structuralOnly: !levelsRun.includes('catalog'),
    levelsRun,
  };
}

function fromRustDiagnostic(value: Record<string, unknown>): Diagnostic {
  const code = typeof value.code === 'string' ? value.code : 'invalid_document';
  const severity =
    value.severity === 'warning' || value.severity === 'info'
      ? value.severity
      : 'error';
  return {
    code,
    message: code,
    ...(typeof value.path === 'string' ? { path: value.path } : {}),
    ...(typeof value.subject === 'string' ? { subject: value.subject } : {}),
    ...(typeof value.expected === 'string' ? { expected: value.expected } : {}),
    ...(typeof value.actual === 'string' ? { actual: value.actual } : {}),
    ...(typeof value.reference === 'string'
      ? { reference: value.reference }
      : {}),
    ...(Array.isArray(value.suggestions)
      ? {
          suggestions: value.suggestions.filter(
            (item): item is string => typeof item === 'string',
          ),
        }
      : {}),
    ...(typeof value.docs === 'string' ? { docs: value.docs } : {}),
    severity,
    source: 'engine',
  };
}

function isValidationLevel(value: string): value is ValidationLevel {
  return value === 'structural' || value === 'catalog' || value === 'semantic';
}

function legacyTriggerDiagnostics(document: AuthoringDocument): Diagnostic[] {
  return document.nodes.flatMap((node, index) => {
    if (!Object.hasOwn(node as object, 'triggers')) return [];
    return [
      errorDiagnostic(
        'triggers_removed',
        'nodes[].triggers was removed; author control-flow with top-level edges',
        `/nodes/${index}/triggers`,
      ),
    ];
  });
}

function validateLets(
  document: AuthoringDocument,
  diagnostics: Diagnostic[],
): void {
  const declared = new Set<string>();
  for (const [index, entry] of (document.lets ?? []).entries()) {
    const path = `/lets/${index}`;
    const names = Object.keys(entry);
    if (names.length !== 1) {
      diagnostics.push(
        errorDiagnostic(
          'invalid_let',
          'Each let must contain exactly one key',
          path,
        ),
      );
      continue;
    }
    const name = names.at(0);
    if (name === undefined) continue;
    if (name.length === 0)
      diagnostics.push(
        errorDiagnostic('invalid_let', 'Let name is required', path),
      );
    if (declared.has(name))
      diagnostics.push(
        errorDiagnostic(
          'duplicate_let',
          `Duplicate let: ${name}`,
          `${path}/${name}`,
        ),
      );
    declared.add(name);
    const references: string[] = [];
    const value = entry[name];
    if (value === undefined) continue;
    collectLetReferences(value, references);
    for (const reference of references) {
      if (declared.has(reference)) continue;
      const isForward = (document.lets ?? [])
        .slice(index + 1)
        .some((future) => Object.hasOwn(future, reference));
      diagnostics.push(
        errorDiagnostic(
          isForward ? 'let_forward_reference' : 'unknown_let',
          `Unknown let reference: ${reference}`,
          `${path}/${name}`,
        ),
      );
    }
  }
}

function collectLetReferences(value: JsonValue, output: string[]): void {
  if (typeof value === 'string') {
    const name = value.startsWith('@let.')
      ? value.slice('@let.'.length)
      : value.startsWith('@lets.')
        ? value.slice('@lets.'.length)
        : '';
    if (name.length > 0) output.push(name);
    return;
  }
  if (Array.isArray(value)) {
    for (const item of value) collectLetReferences(item, output);
    return;
  }
  if (value !== null)
    for (const item of Object.values(value)) collectLetReferences(item, output);
}

function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function validateEventCatalog(
  document: AuthoringDocument,
  diagnostics: Diagnostic[],
): void {
  const catalog = document.eventCatalog;
  const checkBinding = (name: string, path: string): void => {
    if (name.startsWith('node.') || name.startsWith('__flektor_')) return;
    if (catalog === undefined || catalog === null) {
      diagnostics.push(
        errorDiagnostic(
          'missing_event_catalog',
          `Event catalog is required for application event: ${name}`,
          path,
        ),
      );
    } else if (!Object.hasOwn(catalog.events, name)) {
      diagnostics.push(
        errorDiagnostic(
          'unknown_event',
          `Event is not declared in the catalog: ${name}`,
          path,
        ),
      );
    }
  };
  if (catalog === undefined || catalog === null) {
    for (const [index, trigger] of (
      document.workflow.invocationTriggers ?? []
    ).entries()) {
      if (trigger.source.source === 'event')
        checkBinding(
          trigger.source.name,
          `/workflow/invocationTriggers/${index}/source/name`,
        );
      if (trigger.cancelOn !== undefined && trigger.cancelOn !== null)
        checkBinding(
          trigger.cancelOn.event,
          `/workflow/invocationTriggers/${index}/cancelOn/event`,
        );
    }
    for (const [index, node] of document.nodes.entries()) {
      if (
        node.operation === 'core.wait_event' ||
        node.operation === 'wait_event'
      ) {
        const eventName = (node.input as JsonObject).eventName;
        if (typeof eventName === 'string')
          checkBinding(eventName, `/nodes/${index}/input/eventName`);
      }
      if (node.cancelOn !== undefined && node.cancelOn !== null)
        checkBinding(node.cancelOn.event, `/nodes/${index}/cancelOn/event`);
    }
    return;
  }
  if (catalog.revision.trim().length === 0)
    diagnostics.push(
      errorDiagnostic(
        'invalid_event_catalog',
        'Event catalog revision is required',
        '/eventCatalog/revision',
      ),
    );
  for (const [name, definition] of Object.entries(catalog.events)) {
    if (definition.name !== name)
      diagnostics.push(
        errorDiagnostic(
          'event_name_mismatch',
          `Event catalog key does not match definition name: ${name}`,
          `/eventCatalog/events/${name}/name`,
        ),
      );
    if (
      definition.schema === null ||
      typeof definition.schema !== 'object' ||
      Array.isArray(definition.schema)
    )
      diagnostics.push(
        errorDiagnostic(
          'unsupported_event_schema',
          `Event schema must be an object: ${name}`,
          `/eventCatalog/events/${name}/schema`,
        ),
      );
  }
  for (const [index, trigger] of (
    document.workflow.invocationTriggers ?? []
  ).entries()) {
    if (trigger.source.source === 'event')
      checkBinding(
        trigger.source.name,
        `/workflow/invocationTriggers/${index}/source/name`,
      );
    if (trigger.cancelOn !== undefined && trigger.cancelOn !== null)
      checkBinding(
        trigger.cancelOn.event,
        `/workflow/invocationTriggers/${index}/cancelOn/event`,
      );
  }
  for (const [index, node] of document.nodes.entries()) {
    if (
      node.operation === 'core.wait_event' ||
      node.operation === 'wait_event'
    ) {
      const eventName = (node.input as JsonObject).eventName;
      if (typeof eventName === 'string')
        checkBinding(eventName, `/nodes/${index}/input/eventName`);
    }
    if (node.cancelOn !== undefined && node.cancelOn !== null)
      checkBinding(node.cancelOn.event, `/nodes/${index}/cancelOn/event`);
  }
}

function edgeDependencies(
  from: import('./types/document.js').EdgeEndpoint,
  to: import('./types/document.js').EdgeEndpoint,
): string[] {
  const sources = endpointNodes(from);
  const targets = endpointNodes(to);
  return targets.flatMap((target) =>
    sources.map((source) => `${source}:${target}`),
  );
}

function endpointNodes(endpoint: EdgeEndpoint): string[] {
  if (typeof endpoint === 'string') return [endpoint];
  if ('node' in endpoint) return [endpoint.node];
  if ('all' in endpoint) return endpoint.all.flatMap(endpointNodes);
  return endpoint.any.flatMap(endpointNodes);
}

function containsWeight(endpoint: EdgeEndpoint): boolean {
  if (typeof endpoint === 'string') return false;
  if ('node' in endpoint) return endpoint.weight !== undefined;
  if ('all' in endpoint) return endpoint.all.some(containsWeight);
  return endpoint.any.some(containsWeight);
}

function endpointHasWhen(endpoint: EdgeEndpoint): boolean {
  if (typeof endpoint === 'string') return false;
  if ('node' in endpoint)
    return endpoint.when !== undefined && endpoint.when !== null;
  if ('all' in endpoint) return endpoint.all.some(endpointHasWhen);
  return endpoint.any.some(endpointHasWhen);
}

function weightedGroup(
  endpoint: Extract<EdgeEndpoint, { any: EdgeEndpoint[] }>,
): boolean {
  return (
    endpoint.select === 'weighted' ||
    (endpoint.select === undefined &&
      endpoint.any.length > 0 &&
      endpoint.any.every(
        (child) =>
          typeof child === 'object' &&
          child !== null &&
          'node' in child &&
          child.weight !== undefined,
      ))
  );
}

function validateWeightedEndpoint(
  endpoint: EdgeEndpoint,
  path: string,
  allowMenu: boolean,
  diagnostics: Diagnostic[],
): void {
  if (typeof endpoint === 'string') return;
  if ('percent' in endpoint)
    diagnostics.push(errorDiagnostic('edge_leaf_invalid', `${path}/percent`));
  if (
    'select' in endpoint &&
    endpoint.select != null &&
    endpoint.select !== 'weighted' &&
    endpoint.select !== 'exclusive'
  )
    diagnostics.push(errorDiagnostic('edge_leaf_invalid', `${path}/select`));
  if ('node' in endpoint) {
    if (endpoint.weight !== undefined)
      diagnostics.push(
        errorDiagnostic('weighted_on_non_menu', `${path}/weight`),
      );
    return;
  }
  if ('all' in endpoint) {
    for (const [index, child] of endpoint.all.entries()) {
      if (containsWeight(child))
        diagnostics.push(
          errorDiagnostic('weighted_on_non_menu', `${path}/all/${index}`),
        );
      validateWeightedEndpoint(
        child,
        `${path}/all/${index}`,
        false,
        diagnostics,
      );
    }
    return;
  }
  const hasWeight = endpoint.any.some(containsWeight);
  const weighted = weightedGroup(endpoint);
  if (weighted && !allowMenu) {
    diagnostics.push(errorDiagnostic('weighted_on_non_menu', path));
    return;
  }
  if (weighted) {
    for (const [index, child] of endpoint.any.entries()) {
      if (typeof child !== 'object' || child === null || !('node' in child)) {
        diagnostics.push(
          errorDiagnostic('weighted_bare_leaf', `${path}/any/${index}`),
        );
        continue;
      }
      if ('percent' in child)
        diagnostics.push(
          errorDiagnostic('edge_leaf_invalid', `${path}/any/${index}/percent`),
        );
      if (child.weight === undefined)
        diagnostics.push(
          errorDiagnostic('weighted_incomplete', `${path}/any/${index}/weight`),
        );
      else if (!Number.isInteger(child.weight) || child.weight <= 0)
        diagnostics.push(
          errorDiagnostic('invalid_weight', `${path}/any/${index}/weight`),
        );
      if (child.when !== undefined && child.when !== null)
        diagnostics.push(
          errorDiagnostic('weighted_mixed_with_when', `${path}/any/${index}`),
        );
    }
    return;
  }
  if (hasWeight)
    diagnostics.push(
      errorDiagnostic(
        endpoint.select === 'exclusive' || endpointHasWhen(endpoint)
          ? 'weighted_mixed_with_when'
          : 'weighted_incomplete',
        path,
      ),
    );
  for (const [index, child] of endpoint.any.entries())
    validateWeightedEndpoint(
      child,
      `${path}/any/${index}`,
      allowMenu,
      diagnostics,
    );
}
