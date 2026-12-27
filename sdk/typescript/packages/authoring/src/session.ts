import {
  authoringCatalogMetadata,
  catalogCoverage,
  operationCatalog,
} from './catalog.js';
import { authoringContextPack } from './context-pack.js';
import { structuralDiff } from './diff.js';
import { explainWorkflowDocument } from './explain.js';
import { exampleFor } from './examples.js';
import { isJsonValue } from './json.js';
import { simulateWorkflowDocument } from './simulate.js';
import {
  isValidationLevel,
  sanitizeDiagnostics,
  validateWorkflowDocument,
} from './validate.js';
import { Workflow as SdkWorkflow } from '@flektor-io/sdk';
import type {
  AuthoringDocument,
  AuthoringHostProfile,
  AuthoringProfile,
  AuthoringProfileArea,
  AuthoringSessionOptions,
  AuthoringToolName,
  JsonObject,
  OperationFilter,
  SimulationReply,
  SimulationFixture,
  SimulationEventFixture,
  ToolEnvelope,
  ValidationLevel,
  ValidationOptions,
} from './types.js';

const blockedOperation = /^FLEKTOR\.(?:SHELL|DOCKER|KUBERNETES|SSH|PYTHON):/i;
const compactionWarningCodes = new Set([
  'foldable_mapping_node',
  'condition_only_node',
  'foldable_mapping_chain',
]);
const defaultDocumentBytes = 1_048_576;
const defaultNodeCount = 1_000;
type MutableAuthoringProfile = {
  -readonly [Key in keyof AuthoringProfile]?: AuthoringProfile[Key];
};

export class AuthoringTools {
  readonly allowedOperations: ReadonlySet<string>;
  readonly maxDocumentBytes: number;
  readonly maxNodes: number;
  readonly maxAttempts: number;
  readonly tokenBudget: number;
  private readonly hostValidator: AuthoringSessionOptions['hostValidator'];
  private readonly hostProfile: AuthoringHostProfile | undefined;
  private readonly allowedProfileAreas: ReadonlySet<AuthoringProfileArea>;

  constructor(options: AuthoringSessionOptions = {}) {
    const requested =
      options.allowedOperations === undefined
        ? operationCatalog.names()
        : operationCatalog
            .names()
            .filter((name) => options.allowedOperations?.includes(name));
    const enabled =
      options.hostProfile?.operations ?? options.hostProfile?.enabledOperations;
    this.allowedOperations = new Set(
      requested.filter(
        (name) =>
          !blockedOperation.test(name) &&
          (enabled === undefined || enabled.includes(name)),
      ),
    );
    this.maxDocumentBytes = boundedInteger(
      options.maxDocumentBytes,
      defaultDocumentBytes,
      1_024,
      8_388_608,
    );
    this.maxNodes = boundedInteger(
      options.maxNodes,
      defaultNodeCount,
      1,
      10_000,
    );
    this.maxAttempts = boundedInteger(options.maxAttempts, 3, 1, 8);
    this.tokenBudget = boundedInteger(
      options.tokenBudget,
      32_000,
      256,
      1_000_000,
    );
    this.hostValidator = options.hostValidator;
    this.hostProfile = options.hostProfile;
    this.allowedProfileAreas = new Set(options.allowedProfileAreas ?? []);
  }

  listOperations(
    filter?: OperationFilter,
  ): ToolEnvelope<ReturnType<typeof operationCatalog.list>> {
    const operations = operationCatalog.list(
      this.allowedOperations,
      filter?.query?.slice(0, 120),
    );
    const area = filter?.area?.slice(0, 80).toLowerCase();
    return this.wrap(
      area === undefined || area.length === 0
        ? operations
        : operations.filter((operation) =>
            operation.area.toLowerCase().includes(area),
          ),
    );
  }

  getHostProfile(): ToolEnvelope<Partial<AuthoringProfile> | null> {
    return this.wrap(this.scopedHostProfile());
  }

  private scopedHostProfile(): Partial<AuthoringProfile> | null {
    const profile = this.hostProfile;
    if (profile === undefined) return null;

    const result: MutableAuthoringProfile = {
      ...(profile.version === undefined ? {} : { version: profile.version }),
      ...(profile.catalogDigest === undefined
        ? {}
        : { catalogDigest: profile.catalogDigest }),
      ...(profile.builtAt === undefined ? {} : { builtAt: profile.builtAt }),
    };
    if (this.allowedProfileAreas.has('operations')) {
      result.operations = [
        ...(profile.operations ??
          profile.enabledOperations ??
          this.allowedOperations),
      ]
        .filter((name) => this.allowedOperations.has(name))
        .sort();
    }
    if (this.allowedProfileAreas.has('connections')) {
      if (profile.connectionProfiles !== undefined)
        result.connectionProfiles = profile.connectionProfiles;
      const bindings = profile.bindings ?? profile.bindingNames;
      if (bindings !== undefined) result.bindings = [...bindings].sort();
    }
    if (this.allowedProfileAreas.has('messaging')) {
      if (profile.messaging !== undefined) {
        result.messaging = profile.messaging;
      } else if (profile.resourceNames !== undefined) {
        result.messaging = { resources: [...profile.resourceNames].sort() };
      }
    }
    if (this.allowedProfileAreas.has('secrets')) {
      const secrets = profile.secrets ?? profile.secretNames;
      if (secrets !== undefined) result.secrets = [...secrets].sort();
    }
    if (this.allowedProfileAreas.has('egress')) {
      if (profile.egress !== undefined) {
        result.egress = profile.egress;
      } else if (profile.egressOrigins !== undefined) {
        result.egress = {
          originCount: profile.egressOrigins.length,
          originsIncluded: true,
          allowedOrigins: [...profile.egressOrigins].sort(),
        };
      }
    }
    if (this.allowedProfileAreas.has('limits') && profile.limits !== undefined)
      result.limits = profile.limits;
    return result;
  }

  getOperation(
    name: string,
  ): ToolEnvelope<ReturnType<typeof operationCatalog.get> | null> {
    return this.wrap(
      operationCatalog.get(name.slice(0, 128), this.allowedOperations) ?? null,
    );
  }

  getReferenceSyntax(): ToolEnvelope<{
    prefixes: readonly { prefix: string; example: string }[];
    rejectedForms: readonly string[];
  }> {
    const prefixes = operationCatalog.referencePrefixes().map((prefix) => ({
      prefix,
      example: prefix === '@node' ? '@node.step.output' : `${prefix}.field`,
    }));
    return this.wrap({
      prefixes,
      rejectedForms: [
        'node.step.output',
        '@node..output',
        '@unsupported.field',
      ],
    });
  }

  listExpressionOperators(): ToolEnvelope<
    ReturnType<typeof operationCatalog.expressionOperators>
  > {
    return this.wrap(operationCatalog.expressionOperators());
  }

  async getExample(
    pattern: string,
  ): Promise<ToolEnvelope<AuthoringDocument | null>> {
    const example = exampleFor(pattern.slice(0, 64));
    if (example === undefined) return this.wrap(null);
    const validation = await this.validate(example, 'V3');
    return this.wrap(validation.result.valid ? example : null);
  }

  async validate(
    document: unknown,
    level: ValidationLevel = 'V3',
    options: ValidationOptions = {},
  ) {
    const validation = await validateWorkflowDocument(document, level, {
      ...this.validationContext(),
      ...(this.hostValidator === undefined
        ? {}
        : { hostValidator: this.hostValidator }),
    });
    if (
      !validation.levelsRun.includes('V3') ||
      !isRecord(document) ||
      !Array.isArray(document.nodes)
    )
      return this.wrap(validation);
    try {
      const report = SdkWorkflow.fromJSON(
        document as unknown as AuthoringDocument,
      ).validate(undefined, {
        level: 'semantic',
        ...(options.allow === undefined ? {} : { allow: options.allow }),
      });
      const warnings = report.diagnostics
        .filter(
          (item) =>
            item.severity === 'warning' &&
            compactionWarningCodes.has(item.code),
        )
        .map((item) => ({
          code: item.code,
          ...(item.path === undefined ? {} : { path: item.path }),
          ...(item.subject === undefined ? {} : { subject: item.subject }),
          ...(item.suggestions === undefined
            ? {}
            : { suggestions: item.suggestions }),
          ...(item.docs === undefined ? {} : { docs: item.docs }),
          severity: 'warning' as const,
        }));
      const diagnostics = sanitizeDiagnostics([
        ...validation.diagnostics,
        ...warnings,
      ]);
      return this.wrap({
        ...validation,
        diagnostics,
        ...(report.compaction === undefined
          ? {}
          : { compaction: report.compaction }),
      });
    } catch {
      return this.wrap(validation);
    }
  }

  async explain(document: unknown) {
    const validation = await validateWorkflowDocument(
      document,
      'V3',
      this.validationContext(),
    );
    if (!validation.valid)
      return this.wrap({
        valid: false,
        levelsRun: validation.levelsRun,
        diagnostics: validation.diagnostics,
        nodes: [],
        edges: [],
      });
    return this.wrap(
      await explainWorkflowDocument(
        document as AuthoringDocument,
        this.validationContext(),
      ),
    );
  }

  async simulate(document: unknown, fixture: SimulationFixture = {}) {
    const validation = await validateWorkflowDocument(
      document,
      'V3',
      this.validationContext(),
    );
    if (!validation.valid)
      return this.wrap({
        valid: false,
        engine: 'none',
        diagnostics: validation.diagnostics,
      });
    return this.wrap(
      await simulateWorkflowDocument(
        document as AuthoringDocument,
        fixture,
        this.validationContext(),
      ),
    );
  }

  diff(before: unknown, after: unknown) {
    return this.wrap(structuralDiff(before, after, this.maxDocumentBytes));
  }

  async invoke(
    name: AuthoringToolName,
    args: Readonly<Record<string, unknown>>,
  ): Promise<ToolEnvelope<unknown>> {
    switch (name) {
      case 'listOperations':
        return this.listOperations(readFilter(args.filter));
      case 'getHostProfile':
        return this.getHostProfile();
      case 'getOperation':
        return this.getOperation(readString(args.name));
      case 'getReferenceSyntax':
        return this.getReferenceSyntax();
      case 'listExpressionOperators':
        return this.listExpressionOperators();
      case 'getExample':
        return this.getExample(readString(args.pattern));
      case 'validate':
        return this.validate(
          args.document,
          isValidationLevel(args.level) ? args.level : 'V3',
        );
      case 'explain':
        return this.explain(args.document);
      case 'simulate':
        return this.simulate(args.document, readFixture(args.fixture));
      case 'diff':
        return this.diff(args.before, args.after);
    }
  }

  contextPack(): string {
    return authoringContextPack;
  }

  catalogCoverage() {
    return {
      ...catalogCoverage,
      catalogDigest: authoringCatalogMetadata.catalogDigest,
    };
  }

  private validationContext() {
    const hostProfile = this.scopedHostProfile();
    return {
      allowedOperations: this.allowedOperations,
      maxDocumentBytes: this.maxDocumentBytes,
      maxNodes: this.maxNodes,
      ...(hostProfile === null ? {} : { hostProfile }),
    };
  }

  private wrap<T>(result: T): ToolEnvelope<T> {
    return {
      catalogDigest: authoringCatalogMetadata.catalogDigest,
      contractVersion: authoringCatalogMetadata.contractVersion,
      authoringApiVersion: authoringCatalogMetadata.authoringApiVersion,
      engineVersion: authoringCatalogMetadata.engineVersion,
      result,
    };
  }
}

export function createAuthoringTools(
  options: AuthoringSessionOptions = {},
): AuthoringTools {
  return new AuthoringTools(options);
}

function boundedInteger(
  value: number | undefined,
  fallback: number,
  min: number,
  max: number,
): number {
  if (value === undefined || !Number.isSafeInteger(value)) return fallback;
  return Math.min(max, Math.max(min, value));
}

function readString(value: unknown): string {
  return typeof value === 'string' ? value : '';
}

function readFilter(value: unknown): OperationFilter | undefined {
  if (!isRecord(value)) return undefined;
  return {
    ...(typeof value.area === 'string'
      ? { area: value.area.slice(0, 80) }
      : {}),
    ...(typeof value.query === 'string'
      ? { query: value.query.slice(0, 120) }
      : {}),
  };
}

function readFixture(value: unknown): SimulationFixture {
  if (!isRecord(value)) return {};
  const input = readJsonObject(value.input);
  const expectedOutput = isJsonValue(value.expectedOutput)
    ? value.expectedOutput
    : undefined;
  const expectedStatus =
    typeof value.expectedStatus === 'string' &&
    /^[a-z_]{1,32}$/.test(value.expectedStatus)
      ? value.expectedStatus
      : undefined;
  const maxClockAdvances =
    typeof value.maxClockAdvances === 'number' &&
    Number.isSafeInteger(value.maxClockAdvances)
      ? value.maxClockAdvances
      : undefined;
  const handlers = readHandlers(value.handlers);
  const events = readEvents(value.events);
  return {
    ...(input === undefined ? {} : { input }),
    ...(expectedOutput === undefined ? {} : { expectedOutput }),
    ...(expectedStatus === undefined ? {} : { expectedStatus }),
    ...(maxClockAdvances === undefined ? {} : { maxClockAdvances }),
    ...(handlers === undefined ? {} : { handlers }),
    ...(events === undefined ? {} : { events }),
  };
}

function readEvents(
  value: unknown,
): readonly SimulationEventFixture[] | undefined {
  if (!Array.isArray(value)) return undefined;
  return value.slice(0, 32).flatMap((item) => {
    if (!isRecord(item)) return [];
    const payload = readJsonObject(item.payload);
    if (
      typeof item.name !== 'string' ||
      item.name.length > 256 ||
      typeof item.correlationId !== 'string' ||
      item.correlationId.length > 512 ||
      payload === undefined
    )
      return [];
    return [{ name: item.name, correlationId: item.correlationId, payload }];
  });
}

function readHandlers(value: unknown): SimulationFixture['handlers'] {
  if (!isRecord(value)) return undefined;
  const handlers: Record<string, readonly SimulationReply[]> = {};
  for (const [name, candidate] of Object.entries(value).slice(0, 128)) {
    if (!Array.isArray(candidate)) continue;
    const replies: SimulationReply[] = [];
    for (const reply of candidate.slice(0, 64)) {
      if (!isRecord(reply)) continue;
      if (reply.kind === 'failure' && typeof reply.code === 'string')
        replies.push({ kind: 'failure', code: reply.code.slice(0, 64) });
      else if (reply.kind === 'output' && isJsonValue(reply.value))
        replies.push({ kind: 'output', value: reply.value });
    }
    handlers[name.slice(0, 128)] = replies;
  }
  return handlers;
}

function readJsonObject(value: unknown): JsonObject | undefined {
  return isRecord(value) && isJsonValue(value)
    ? (value as JsonObject)
    : undefined;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}
