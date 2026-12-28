import { preflight } from '@flektor-io/sdk';
import {
  authoringCatalogMetadata,
  operationCatalog,
  type OperationCatalog,
} from './catalog.js';
import { nearestNames } from './suggestions.js';
import type {
  AuthoringDocument,
  AuthoringHostProfile,
  AuthoringSessionOptions,
  SafeDiagnostic,
  ValidationLevel,
  ValidationResult,
} from './types.js';

const levelOrder: readonly ValidationLevel[] = ['V1', 'V2', 'V3', 'V4'];
const blockedOperation = /^FLEKTOR\.(?:SHELL|DOCKER|KUBERNETES|SSH|PYTHON):/i;
const MAX_DIAGNOSTICS = 32;

export async function validateWorkflowDocument(
  input: unknown,
  requestedLevel: ValidationLevel,
  context: {
    readonly allowedOperations: ReadonlySet<string>;
    readonly maxDocumentBytes: number;
    readonly maxNodes: number;
    readonly hostProfile?: AuthoringHostProfile;
    readonly hostValidator?: AuthoringSessionOptions['hostValidator'];
    readonly catalog?: OperationCatalog;
  },
): Promise<ValidationResult> {
  const diagnostics: SafeDiagnostic[] = [];
  const levelsRun: ValidationLevel[] = [];
  const levelsSkipped: ValidationLevel[] = [];
  const candidate = parseInput(input, diagnostics, context.maxDocumentBytes);
  if (candidate === undefined) {
    levelsRun.push('V1');
    addSkipped(levelsSkipped, requestedLevel, 'V2');
    return result(false, requestedLevel, levelsRun, levelsSkipped, diagnostics);
  }

  levelsRun.push('V1');
  if (
    context.hostProfile?.catalogDigest !== undefined &&
    context.hostProfile.catalogDigest !==
      authoringCatalogMetadata.operationCatalogDigest
  )
    diagnostics.push(
      diagnostic('catalog_digest_mismatch', '/profile/catalogDigest', 'error', {
        expected: 'the operation-catalog digest used by this validator',
        docs: 'features/24#contract-owners',
      }),
    );
  const byteLength = serializedByteLength(candidate, context.maxDocumentBytes);
  if (byteLength === undefined)
    diagnostics.push(diagnostic('invalid_document', '/', 'error'));
  else if (byteLength > context.maxDocumentBytes)
    diagnostics.push(
      diagnostic('document_too_large', '/', 'error', {
        expected: `at most ${context.maxDocumentBytes} bytes`,
      }),
    );
  if (
    !isRecord(candidate.workflow) ||
    typeof candidate.workflow.id !== 'string' ||
    !Array.isArray(candidate.workflow.entry) ||
    !Array.isArray(candidate.nodes)
  )
    diagnostics.push(
      diagnostic('invalid_document_shape', '/', 'error', {
        expected: 'workflow.id, workflow.entry, and nodes',
      }),
    );
  if (
    Array.isArray(candidate.nodes) &&
    candidate.nodes.length > context.maxNodes
  )
    diagnostics.push(
      diagnostic('too_many_nodes', '/nodes', 'error', {
        expected: `at most ${context.maxNodes} nodes`,
      }),
    );
  if (hasErrors(diagnostics)) {
    addSkipped(levelsSkipped, requestedLevel, 'V2');
    return result(false, requestedLevel, levelsRun, levelsSkipped, diagnostics);
  }
  if (!shouldRun(requestedLevel, 'V2'))
    return result(true, requestedLevel, levelsRun, [], diagnostics);

  validateEdgeOutcomes(candidate, diagnostics);

  const document = candidate as unknown as AuthoringDocument;
  let structuralValid = false;
  try {
    const report = preflight(document);
    structuralValid = report.valid;
    for (const item of report.diagnostics)
      diagnostics.push(
        diagnostic(
          'structural_invalid',
          safePath(item.path),
          item.severity === 'warning' ? 'warning' : 'error',
          { docs: 'workflow-preflight' },
        ),
      );
  } catch {
    diagnostics.push(diagnostic('structural_invalid', '/', 'error'));
  }
  levelsRun.push('V2');
  if (!structuralValid || hasErrors(diagnostics)) {
    addSkipped(levelsSkipped, requestedLevel, 'V3');
    return result(false, requestedLevel, levelsRun, levelsSkipped, diagnostics);
  }
  if (!shouldRun(requestedLevel, 'V3'))
    return result(true, requestedLevel, levelsRun, [], diagnostics);

  validateOperations(document, context, diagnostics);
  validateReferences(
    document,
    context.catalog ?? operationCatalog,
    context.hostProfile,
    diagnostics,
  );
  levelsRun.push('V3');
  if (hasErrors(diagnostics)) {
    addSkipped(levelsSkipped, requestedLevel, 'V4');
    return result(false, requestedLevel, levelsRun, levelsSkipped, diagnostics);
  }
  if (!shouldRun(requestedLevel, 'V4'))
    return result(true, requestedLevel, levelsRun, [], diagnostics);

  if (context.hostValidator === undefined) {
    diagnostics.push(
      diagnostic('host_validation_unavailable', '/', 'info', {
        docs: 'authoring-validation-levels',
      }),
    );
    levelsSkipped.push('V4');
    return result(false, requestedLevel, levelsRun, levelsSkipped, diagnostics);
  }

  try {
    const hostDiagnostics = await withTimeout(
      context.hostValidator(document),
      5_000,
    );
    diagnostics.push(...hostDiagnostics.map(sanitizeHostDiagnostic));
  } catch {
    diagnostics.push(
      diagnostic('host_validation_failed', '/', 'error', {
        docs: 'authoring-validation-levels',
      }),
    );
  }
  levelsRun.push('V4');
  return result(
    !hasErrors(diagnostics),
    requestedLevel,
    levelsRun,
    [],
    diagnostics,
  );
}

export function isValidationLevel(value: unknown): value is ValidationLevel {
  return (
    typeof value === 'string' && levelOrder.includes(value as ValidationLevel)
  );
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

export function sanitizeDiagnostics(
  diagnostics: readonly SafeDiagnostic[],
): SafeDiagnostic[] {
  return diagnostics.slice(0, MAX_DIAGNOSTICS).map((item) => {
    const docs = item.docs === undefined ? undefined : safeDocLink(item.docs);
    return {
      code: safeCode(item.code),
      path: safePath(item.path),
      ...(item.subject === undefined
        ? {}
        : { subject: safeSubject(item.subject) }),
      ...(item.expected === undefined
        ? {}
        : { expected: safeExpected(item.expected) }),
      ...(item.suggestions === undefined
        ? {}
        : { suggestions: safeSuggestions(item.suggestions) }),
      ...(docs === undefined ? {} : { docs }),
      severity: item.severity,
    };
  });
}

function parseInput(
  input: unknown,
  diagnostics: SafeDiagnostic[],
  maxDocumentBytes: number,
): Record<string, unknown> | undefined {
  let value = input;
  if (typeof input === 'string') {
    if (utf8ByteLength(input, maxDocumentBytes) > maxDocumentBytes) {
      diagnostics.push(
        diagnostic('document_too_large', '/', 'error', {
          expected: `at most ${maxDocumentBytes} bytes`,
        }),
      );
      return undefined;
    }
    try {
      value = JSON.parse(input) as unknown;
    } catch {
      diagnostics.push(diagnostic('invalid_json', '/', 'error'));
      return undefined;
    }
  }
  if (!isRecord(value)) {
    diagnostics.push(diagnostic('invalid_document_shape', '/', 'error'));
    return undefined;
  }
  return value;
}

function validateOperations(
  document: AuthoringDocument,
  context: {
    readonly allowedOperations: ReadonlySet<string>;
    readonly hostProfile?: AuthoringHostProfile;
    readonly catalog?: OperationCatalog;
  },
  diagnostics: SafeDiagnostic[],
): void {
  const catalog = context.catalog ?? operationCatalog;
  const operationNames = catalog.names();
  for (const [index, node] of document.nodes.entries()) {
    const operation = node.operation;
    const path = `/nodes/${index}/operation`;
    if (blockedOperation.test(operation)) {
      diagnostics.push(
        diagnostic('excluded_operation', path, 'error', {
          expected: 'an operation permitted by this session',
        }),
      );
      continue;
    }
    if (!catalog.has(operation)) {
      diagnostics.push(
        diagnostic('unknown_operation', path, 'error', {
          suggestions: nearestNames(operation, operationNames),
          docs: 'listOperations',
        }),
      );
      continue;
    }
    if (!context.allowedOperations.has(operation)) {
      const hostOperations =
        context.hostProfile?.operations ??
        context.hostProfile?.enabledOperations;
      const code =
        hostOperations !== undefined && !hostOperations.includes(operation)
          ? 'operation_not_enabled'
          : 'operation_not_allowed';
      diagnostics.push(
        diagnostic(code, path, 'error', {
          suggestions: nearestNames(operation, [...context.allowedOperations]),
          docs: 'listOperations',
        }),
      );
      continue;
    }
    const checked = catalog.validateInput(operation, node.input);
    for (const error of checked.errors)
      diagnostics.push(
        diagnostic(
          'operation_input_mismatch',
          `${path.replace(/\/operation$/, '/input')}${safePath(error.path) === '/' ? '' : safePath(error.path)}`,
          'error',
          {
            subject: 'operation-input',
            expected: `JSON Schema rule: ${safeExpected(error.keyword)}`,
            docs: 'getOperation',
          },
        ),
      );
    validateProfileInput(
      node.operation,
      node.input,
      index,
      context.hostProfile,
      diagnostics,
    );
  }
}

function validateProfileInput(
  operation: string,
  input: unknown,
  index: number,
  profile: AuthoringHostProfile | undefined,
  diagnostics: SafeDiagnostic[],
): void {
  if (!isRecord(input) || profile === undefined) return;
  const connector = connectorForOperation(operation);
  const connectionNames =
    connector === undefined
      ? Object.values(profile.connectionProfiles ?? {}).flat()
      : (profile.connectionProfiles?.[connector] ?? []);
  const legacyBindings = profile.bindings ?? profile.bindingNames;
  if (
    typeof input.connectionProfile === 'string' &&
    !input.connectionProfile.startsWith('@') &&
    profile.connectionProfiles !== undefined &&
    !connectionNames.includes(input.connectionProfile)
  )
    diagnostics.push(
      diagnostic(
        'unknown_connection_profile',
        `/nodes/${index}/input/connectionProfile`,
        'error',
        {
          expected: 'a connection profile included in the authoring profile',
          suggestions: nearestNames(input.connectionProfile, connectionNames),
          docs: 'features/21#configuración-verificada',
        },
      ),
    );
  else if (
    typeof input.connectionProfile === 'string' &&
    !input.connectionProfile.startsWith('@') &&
    legacyBindings !== undefined &&
    !legacyBindings.includes(input.connectionProfile)
  )
    diagnostics.push(
      diagnostic(
        'unknown_binding_name',
        `/nodes/${index}/input/connectionProfile`,
        'error',
        {
          expected: 'a binding name included in the authoring profile',
          suggestions: nearestNames(input.connectionProfile, legacyBindings),
          docs: 'features/18#conectores',
        },
      ),
    );

  const resources = profile.messaging?.resources ?? profile.resourceNames;
  if (
    (operation.startsWith('FLEKTOR.MESSAGING:') ||
      operation === 'core.wait_event') &&
    typeof input.resource === 'string' &&
    !input.resource.startsWith('@') &&
    resources !== undefined &&
    !resources.includes(input.resource)
  )
    diagnostics.push(
      diagnostic(
        'unknown_messaging_resource',
        `/nodes/${index}/input/resource`,
        'error',
        {
          expected: 'a messaging resource included in the authoring profile',
          suggestions: nearestNames(input.resource, resources),
          docs: 'features/18-18-messaging',
        },
      ),
    );

  const subscriptions = Object.values(
    profile.messaging?.subscriptions ?? {},
  ).flat();
  if (
    (operation.startsWith('FLEKTOR.MESSAGING:') ||
      operation === 'core.wait_event') &&
    typeof input.subscription === 'string' &&
    !input.subscription.startsWith('@') &&
    profile.messaging?.subscriptions !== undefined &&
    !subscriptions.includes(input.subscription)
  )
    diagnostics.push(
      diagnostic(
        'unknown_messaging_subscription',
        `/nodes/${index}/input/subscription`,
        'error',
        {
          expected: 'a subscription included in the authoring profile',
          suggestions: nearestNames(input.subscription, subscriptions),
          docs: 'features/18-18-messaging',
        },
      ),
    );

  const visitOrigins = (value: unknown, path: string): void => {
    if (Array.isArray(value)) {
      value.forEach((child, childIndex) => {
        visitOrigins(child, `${path}/${childIndex}`);
      });
      return;
    }
    if (!isRecord(value)) return;
    for (const [key, child] of Object.entries(value)) {
      const childPath = `${path}/${escapePointer(key)}`;
      if (
        ['endpoint', 'url', 'uri', 'destination'].includes(key) &&
        typeof child === 'string'
      ) {
        const egress =
          profile.egress ??
          (profile.egressOrigins === undefined
            ? undefined
            : {
                originsIncluded: true,
                allowedOrigins: profile.egressOrigins,
              });
        if (egress?.originsIncluded !== true) continue;
        const url = parseUrl(child);
        if (url !== undefined) {
          if (
            (url.protocol === 'http:' || url.protocol === 'https:') &&
            (url.username.length > 0 ||
              url.password.length > 0 ||
              !(egress.allowedOrigins ?? []).includes(url.origin))
          )
            diagnostics.push(
              diagnostic('origin_not_allowed', childPath, 'error', {
                expected: 'an HTTP(S) origin included in the authoring profile',
                docs: 'features/23#dns-pinning-de-egress',
              }),
            );
        }
      } else {
        visitOrigins(child, childPath);
      }
    }
  };
  visitOrigins(input, `/nodes/${index}/input`);
}

function connectorForOperation(operation: string): string | undefined {
  const namespace = /^FLEKTOR\.([^:]+):/.exec(operation)?.[1];
  return namespace === undefined
    ? undefined
    : `flektor-${namespace.toLowerCase().replaceAll('_', '-')}`;
}

function parseUrl(value: string): URL | undefined {
  try {
    return new URL(value);
  } catch {
    return undefined;
  }
}

/** Returns the ids of the steps that a control node declares in its bodies. */
function bodyStepIds(node: unknown, depth = 0): string[] {
  if (!isRecord(node) || !isRecord(node.input) || depth > 16) return [];
  const { body, compensate, finally: cleanup } = node.input;
  const undo = Array.isArray(compensate)
    ? compensate.map((entry) => (isRecord(entry) ? entry.with : undefined))
    : [];
  return [body, undo, cleanup]
    .flatMap((steps): unknown[] => (Array.isArray(steps) ? steps : []))
    .flatMap((step) => [
      ...(isRecord(step) && typeof step.id === 'string' ? [step.id] : []),
      ...bodyStepIds(step, depth + 1),
    ]);
}

function validateReferences(
  document: AuthoringDocument,
  catalog: OperationCatalog,
  hostProfile: AuthoringHostProfile | undefined,
  diagnostics: SafeDiagnostic[],
): void {
  const prefixes = new Set(catalog.referencePrefixes());
  const nodeIds = new Set(document.nodes.map((node) => node.id));
  const stepIds = document.nodes.map((node) => new Set(bodyStepIds(node)));
  const isDeclared = (id: string, path: string): boolean => {
    if (nodeIds.has(id)) return true;
    const index = /^\/nodes\/(\d+)\/input\//.exec(path)?.[1];
    return index !== undefined && stepIds[Number(index)]?.has(id) === true;
  };
  const visit = (value: unknown, path: string, depth: number): void => {
    if (depth > 64 || diagnostics.length >= MAX_DIAGNOSTICS) return;
    if (typeof value === 'string' && value.startsWith('@')) {
      const prefix = value.split('.', 1)[0] ?? value;
      if (!prefixes.has(prefix)) {
        diagnostics.push(
          diagnostic('unknown_reference_prefix', path, 'error', {
            expected: 'a supported workflow reference prefix',
            suggestions: nearestNames(prefix, [...prefixes]),
            docs: 'getReferenceSyntax',
          }),
        );
      } else if (prefix === '@node') {
        const nodeId = value.split('.')[1];
        if (nodeId !== undefined && !isDeclared(nodeId, path))
          diagnostics.push(
            diagnostic('unresolved_reference', path, 'error', {
              subject: 'node-reference',
            }),
          );
      } else if (prefix === '@secret') {
        const name = value.startsWith('@secret.')
          ? value.slice('@secret.'.length).split(/[.[\]]/, 1)[0]
          : undefined;
        const secretNames = hostProfile?.secrets ?? hostProfile?.secretNames;
        if (
          name !== undefined &&
          secretNames !== undefined &&
          !secretNames.includes(name)
        )
          diagnostics.push(
            diagnostic('unknown_secret_name', path, 'error', {
              subject: name,
              expected: 'a secret alias included in the authoring profile',
              suggestions: nearestNames(name, secretNames),
              docs: 'features/23#existing-controls',
            }),
          );
      }
      return;
    }
    if (Array.isArray(value)) {
      for (const [index, item] of value.slice(0, 10_000).entries())
        visit(item, `${path}/${index}`, depth + 1);
    } else if (isRecord(value)) {
      for (const [key, item] of Object.entries(value).slice(0, 1_000))
        visit(item, `${path}/${escapePointer(key)}`, depth + 1);
    }
  };
  visit(document, '', 0);
}

function validateEdgeOutcomes(
  document: Record<string, unknown>,
  diagnostics: SafeDiagnostic[],
): void {
  const outcomes = ['succeeded', 'failed', 'skipped', 'timed_out'];
  if (!Array.isArray(document.edges)) return;
  for (const [index, edge] of document.edges.slice(0, 20_000).entries()) {
    if (!isRecord(edge)) continue;
    inspectEdgeEndpoint(
      edge.from,
      `/edges/${index}/from`,
      outcomes,
      diagnostics,
    );
    inspectEdgeEndpoint(edge.to, `/edges/${index}/to`, outcomes, diagnostics);
    if (typeof edge.on === 'string')
      addEdgeOutcomeDiagnostic(
        edge.on,
        `/edges/${index}/on`,
        outcomes,
        diagnostics,
      );
  }
}

function inspectEdgeEndpoint(
  endpoint: unknown,
  path: string,
  outcomes: readonly string[],
  diagnostics: SafeDiagnostic[],
): void {
  if (Array.isArray(endpoint)) {
    for (const [index, item] of endpoint.slice(0, 1_000).entries())
      inspectEdgeEndpoint(item, `${path}/${index}`, outcomes, diagnostics);
  } else if (isRecord(endpoint)) {
    if (typeof endpoint.on === 'string')
      addEdgeOutcomeDiagnostic(
        endpoint.on,
        `${path}/on`,
        outcomes,
        diagnostics,
      );
    for (const key of ['all', 'any'])
      if (Array.isArray(endpoint[key]))
        inspectEdgeEndpoint(
          endpoint[key],
          `${path}/${key}`,
          outcomes,
          diagnostics,
        );
  }
}

function addEdgeOutcomeDiagnostic(
  value: string,
  path: string,
  outcomes: readonly string[],
  diagnostics: SafeDiagnostic[],
): void {
  if (outcomes.includes(value)) return;
  diagnostics.push(
    diagnostic('unknown_edge_outcome', path, 'error', {
      expected: 'a valid edge outcome',
      suggestions: nearestNames(value, outcomes),
    }),
  );
}

export function serializedByteLength(
  value: unknown,
  maxBytes: number,
): number | undefined {
  const state = { bytes: 0, invalid: false };
  if (!measureValue(value, state, maxBytes, new WeakSet<object>(), 0))
    return state.invalid ? undefined : maxBytes + 1;
  return state.bytes;
}

function measureValue(
  value: unknown,
  state: { bytes: number; invalid: boolean },
  maxBytes: number,
  ancestors: WeakSet<object>,
  depth: number,
): boolean {
  if (depth > 64) {
    state.invalid = true;
    return false;
  }
  if (value === null) return addBytes(state, 4, maxBytes);
  if (typeof value === 'boolean')
    return addBytes(state, value ? 4 : 5, maxBytes);
  if (typeof value === 'number')
    return (
      Number.isFinite(value) &&
      addBytes(state, utf8ByteLength(String(value), maxBytes), maxBytes)
    );
  if (typeof value === 'string')
    return addBytes(state, quotedStringByteLength(value, maxBytes), maxBytes);
  if (typeof value !== 'object') {
    state.invalid = true;
    return false;
  }
  if (ancestors.has(value)) {
    state.invalid = true;
    return false;
  }
  ancestors.add(value);
  let valid = true;
  if (Array.isArray(value)) {
    valid = addBytes(state, 2, maxBytes);
    for (let index = 0; valid && index < value.length; index += 1) {
      if (index > 0) valid = addBytes(state, 1, maxBytes);
      if (valid)
        valid = measureValue(
          value[index],
          state,
          maxBytes,
          ancestors,
          depth + 1,
        );
    }
  } else {
    let prototype: object | null;
    let keys: string[];
    try {
      prototype = Object.getPrototypeOf(value) as object | null;
      keys = Object.keys(value);
    } catch {
      state.invalid = true;
      ancestors.delete(value);
      return false;
    }
    if (prototype !== Object.prototype && prototype !== null) {
      state.invalid = true;
      ancestors.delete(value);
      return false;
    }
    valid = addBytes(state, 2, maxBytes);
    for (const [index, key] of keys.entries()) {
      if (!valid) break;
      if (index > 0) valid = addBytes(state, 1, maxBytes);
      if (valid)
        valid = addBytes(
          state,
          quotedStringByteLength(key, maxBytes),
          maxBytes,
        );
      if (valid) valid = addBytes(state, 1, maxBytes);
      let child: unknown;
      try {
        child = (value as Record<string, unknown>)[key];
      } catch {
        state.invalid = true;
        valid = false;
      }
      if (valid)
        valid = measureValue(child, state, maxBytes, ancestors, depth + 1);
    }
  }
  ancestors.delete(value);
  return valid;
}

function addBytes(
  state: { bytes: number; invalid: boolean },
  count: number,
  maxBytes: number,
): boolean {
  if (
    !Number.isFinite(count) ||
    count > maxBytes ||
    state.bytes > maxBytes - count
  ) {
    state.bytes = maxBytes + 1;
    return false;
  }
  state.bytes += count;
  return true;
}

function quotedStringByteLength(value: string, maxBytes: number): number {
  let bytes = 2;
  for (let index = 0; index < value.length; index += 1) {
    const code = value.charCodeAt(index);
    if (
      code === 34 ||
      code === 92 ||
      code === 8 ||
      code === 9 ||
      code === 10 ||
      code === 12 ||
      code === 13
    )
      bytes += 2;
    else if (code < 0x20) bytes += 6;
    else if (code >= 0xd800 && code <= 0xdbff) {
      const next = value.charCodeAt(index + 1);
      if (next >= 0xdc00 && next <= 0xdfff) {
        bytes += 4;
        index += 1;
      } else bytes += 6;
    } else if (code >= 0xdc00 && code <= 0xdfff) bytes += 6;
    else if (code < 0x80) bytes += 1;
    else if (code < 0x800) bytes += 2;
    else bytes += 3;
    if (bytes > maxBytes) return maxBytes + 1;
  }
  return bytes;
}

function utf8ByteLength(value: string, maxBytes: number): number {
  if (value.length > maxBytes) return maxBytes + 1;
  return new TextEncoder().encode(value).byteLength;
}

function shouldRun(
  requested: ValidationLevel,
  level: ValidationLevel,
): boolean {
  return levelOrder.indexOf(requested) >= levelOrder.indexOf(level);
}

function addSkipped(
  levelsSkipped: ValidationLevel[],
  requested: ValidationLevel,
  start: ValidationLevel,
): void {
  for (const level of levelOrder)
    if (
      levelOrder.indexOf(level) >= levelOrder.indexOf(start) &&
      shouldRun(requested, level)
    )
      levelsSkipped.push(level);
}

function result(
  valid: boolean,
  requestedLevel: ValidationLevel,
  levelsRun: ValidationLevel[],
  levelsSkipped: ValidationLevel[],
  diagnostics: SafeDiagnostic[],
): ValidationResult {
  const bounded = sanitizeDiagnostics(diagnostics);
  return {
    valid:
      valid && !hasErrors(bounded) && !levelsSkipped.includes(requestedLevel),
    requestedLevel,
    levelsRun,
    levelsSkipped,
    diagnostics: bounded,
  };
}

function diagnostic(
  code: string,
  path: string,
  severity: SafeDiagnostic['severity'],
  metadata: Partial<
    Pick<SafeDiagnostic, 'subject' | 'expected' | 'suggestions' | 'docs'>
  > = {},
): SafeDiagnostic {
  return {
    code: safeCode(code),
    path: safePath(path),
    ...metadata,
    severity,
  };
}

function sanitizeHostDiagnostic(item: SafeDiagnostic): SafeDiagnostic {
  return {
    code: safeCode(item.code),
    path: safePath(item.path),
    ...(item.subject === undefined
      ? {}
      : { subject: safeSubject(item.subject) }),
    ...(item.expected === undefined
      ? {}
      : { expected: safeExpected(item.expected) }),
    ...(item.suggestions === undefined
      ? {}
      : { suggestions: safeSuggestions(item.suggestions) }),
    severity: item.severity,
  };
}

function safeCode(value: string): string {
  return /^[a-z][a-z0-9_]{0,63}$/.test(value) ? value : 'invalid_document';
}

function safePath(value: string | undefined): string {
  if (value === undefined || !value.startsWith('/')) return '/';
  const safeSegments = new Set([
    'apiVersion',
    'workflow',
    'id',
    'entry',
    'nodes',
    'operation',
    'input',
    'output',
    'edges',
    'from',
    'to',
    'on',
    'when',
    'all',
    'any',
    'defers',
    'target',
    'workflowId',
    'version',
    'runOn',
    'idempotency',
    'expression',
    'value',
    'retries',
    'maxAttempts',
    'backoffMs',
    'eventName',
    'correlationKey',
    'timeoutMs',
    'field',
    'resource',
    'subscription',
    'connectionProfile',
    'endpoint',
    'url',
    'uri',
    'destination',
  ]);
  const segments = value
    .split('/')
    .slice(1, 18)
    .map((segment) => {
      if (/^\d{1,8}$/.test(segment)) return segment;
      return safeSegments.has(segment) ? segment : 'field';
    });
  return `/${segments.join('/')}`;
}

function safeSubject(value: string): string {
  const subjects = new Set([
    'document',
    'operation-input',
    'node-reference',
    'workflow',
    'node',
    'edge',
    'input',
    'field',
    'reference',
  ]);
  return subjects.has(value) ? value : 'document';
}

function safeExpected(value: string): string {
  if (/^at most \d{1,10} (?:bytes|nodes)$/.test(value)) return value;
  if (
    /^JSON Schema rule: (?:type|required|additionalProperties|enum|const|format|pattern|minLength|maxLength|minimum|maximum|minItems|maxItems|items|oneOf|anyOf|allOf|not|unknown_operation|schema_unavailable)$/.test(
      value,
    )
  )
    return value;
  const fixed = new Set([
    'workflow.id, workflow.entry, and nodes',
    'a supported workflow reference prefix',
    'an operation permitted by this session',
    'a valid edge outcome',
    'the declared contract',
  ]);
  return fixed.has(value) ? value : 'the declared contract';
}

function safeSuggestions(values: readonly string[]): string[] {
  return values.slice(0, 3).flatMap((value) => {
    if (/^@[a-z]+$/.test(value)) return [value];
    if (/^core\.[a-z][a-z0-9_]{0,63}$/.test(value)) return [value];
    if (/^FLEKTOR\.[A-Z][A-Z0-9_]{0,63}:[A-Z][A-Z0-9_]{0,63}$/.test(value))
      return [value];
    if (['succeeded', 'failed', 'skipped', 'timed_out'].includes(value))
      return [value];
    return [];
  });
}

function safeDocLink(value: string): string | undefined {
  return /^[a-zA-Z0-9_-]{1,64}$/.test(value) ? value : undefined;
}

function escapePointer(value: string): string {
  return value.replaceAll('~', '~0').replaceAll('/', '~1');
}

function hasErrors(diagnostics: readonly SafeDiagnostic[]): boolean {
  return diagnostics.some((item) => item.severity === 'error');
}

function withTimeout<T>(value: Promise<T>, milliseconds: number): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(
      () => reject(new Error('host validation timed out')),
      milliseconds,
    );
  });
  return Promise.race([value, timeout]).finally(() => {
    if (timer !== undefined) clearTimeout(timer);
  });
}
