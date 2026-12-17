import { AuthoringDocument, JsonObject, JsonValue } from "@flektor-io/sdk";
import { HostOptions } from "@flektor-io/sdk/runtime";
type AuthoringMessagingProfile = {
  readonly resources?: readonly string[];
  readonly subscriptions?: Readonly<Record<string, readonly string[]>>;
};
type AuthoringEgressProfile = {
  readonly originCount: number;
  readonly originsIncluded: boolean;
  readonly allowedOrigins?: readonly string[];
};
type AuthoringProfileLimits = {
  readonly documentBytes?: number;
  readonly nodes?: number;
  readonly depth?: number;
};
type AuthoringProfile = {
  readonly version: '1.0.0';
  readonly catalogDigest: string;
  readonly builtAt?: string;
  readonly operations?: readonly string[];
  readonly connectionProfiles?: Readonly<Record<string, readonly string[]>>;
  readonly messaging?: AuthoringMessagingProfile;
  readonly bindings?: readonly string[];
  readonly secrets?: readonly string[];
  readonly egress?: AuthoringEgressProfile;
  readonly limits?: AuthoringProfileLimits;
};
type AuthoringHostProfile = Partial<AuthoringProfile> & {
  /** @deprecated Use operations. */
  readonly enabledOperations?: readonly string[];
  /** @deprecated Use connectionProfiles or messaging.resources. */
  readonly bindingNames?: readonly string[];
  /** @deprecated Use messaging.resources. */
  readonly resourceNames?: readonly string[];
  /** @deprecated Use secrets. */
  readonly secretNames?: readonly string[];
  /** @deprecated Use egress.allowedOrigins. */
  readonly egressOrigins?: readonly string[];
};
type AuthoringProfileArea = 'operations' | 'connections' | 'messaging' | 'secrets' | 'egress' | 'limits';
type AuthoringProfileBuilderOptions = {
  readonly operations?: readonly string[];
  readonly secretAliases?: readonly string[];
  readonly includeEgressOrigins?: boolean;
  readonly builtAt?: string;
  readonly maxNodes?: number;
};
type ValidationLevel = 'V1' | 'V2' | 'V3' | 'V4';
type DiagnosticSeverity = 'error' | 'warning' | 'info';
type SafeDiagnostic = {
  readonly code: string;
  readonly path?: string;
  readonly subject?: string;
  readonly expected?: string;
  readonly suggestions?: readonly string[];
  readonly docs?: string;
  readonly severity: DiagnosticSeverity;
};
type ValidationResult = {
  readonly valid: boolean;
  readonly requestedLevel: ValidationLevel;
  readonly levelsRun: readonly ValidationLevel[];
  readonly levelsSkipped: readonly ValidationLevel[];
  readonly diagnostics: readonly SafeDiagnostic[];
  readonly compaction?: CompactionSummary;
};
type CompactionSummary = {
  readonly foldableNodes: number;
  readonly chains: number;
  readonly nodesAfterFolding: number;
};
type ValidationOptions = {
  readonly allow?: readonly string[];
};
type AuthoringSessionOptions = {
  readonly allowedOperations?: readonly string[];
  readonly hostProfile?: AuthoringHostProfile;
  readonly allowedProfileAreas?: readonly AuthoringProfileArea[];
  readonly maxDocumentBytes?: number;
  readonly maxNodes?: number;
  readonly maxAttempts?: number;
  readonly tokenBudget?: number;
  readonly engineVersion?: string;
  readonly hostValidator?: (document: AuthoringDocument) => Promise<readonly SafeDiagnostic[]>;
};
type ToolEnvelope<T> = {
  readonly catalogDigest: string;
  readonly contractVersion: string;
  readonly authoringApiVersion: string;
  readonly engineVersion: string;
  readonly result: T;
};
type OperationSummary = {
  readonly name: string;
  readonly area: string;
  readonly description: string;
  readonly effectClass?: string;
  readonly allowed: boolean;
};
type OperationDetails = OperationSummary & {
  readonly inputSchema?: JsonObject;
  readonly outputShape: JsonObject;
  readonly limits: JsonObject;
  readonly example?: JsonObject;
  readonly schemaAvailable: boolean;
  readonly schemaSource?: string;
};
type OperationFilter = {
  readonly area?: string;
  readonly query?: string;
};
type SimulationReply = {
  readonly kind: 'output';
  readonly value: JsonValue;
} | {
  readonly kind: 'failure';
  readonly code: string;
};
type SimulationFixture = {
  readonly input?: JsonObject;
  readonly handlers?: Readonly<Record<string, readonly SimulationReply[]>>;
  readonly events?: readonly SimulationEventFixture[];
  readonly expectedOutput?: JsonValue;
  readonly expectedStatus?: string;
  readonly maxClockAdvances?: number;
};
type SimulationEventFixture = {
  readonly name: string;
  readonly correlationId: string;
  readonly payload: JsonObject;
};
type SimulationResult = {
  readonly valid: boolean;
  readonly engine: 'kernel' | 'testSession' | 'none';
  readonly status?: string;
  readonly output?: {
    readonly type: string;
    readonly bytes?: number;
  };
  readonly trace?: {
    readonly eventCount: number;
    readonly statuses: readonly string[];
  };
  readonly expectationPassed?: boolean;
  readonly diagnostics: readonly SafeDiagnostic[];
};
type StructuralDifference = {
  readonly path: string;
  readonly change: 'added' | 'removed' | 'changed';
  readonly beforeType?: string;
  readonly afterType?: string;
  readonly reason?: 'invalid_document' | 'limit_exceeded';
};
type CorpusCheck = {
  readonly expectedOutcome: 'document' | 'refusal';
  readonly requiredOperations?: readonly string[];
  readonly requiredFeatures?: readonly ('branch_outcomes' | 'fork_join' | 'retry_policy' | 'wait_event' | 'defer' | 'child_call')[];
  readonly expectedReason?: string;
  readonly simulation?: SimulationFixture;
};
type EvaluationTask = {
  readonly id: string;
  readonly pattern: string;
  readonly request: string;
  readonly allowedOperations: readonly string[];
  readonly hostProfile: AuthoringHostProfile;
  readonly checks: CorpusCheck;
};
type ModelToolCall = {
  readonly name: AuthoringToolName;
  readonly arguments: Readonly<Record<string, unknown>>;
};
type ModelRequest = {
  readonly task: EvaluationTask;
  readonly contextPack: string;
  readonly previousDiagnostics: readonly SafeDiagnostic[];
  readonly toolResults: readonly RecordedToolResult[];
  readonly remainingTokenBudget: number;
};
type ModelResponse = {
  readonly document?: unknown;
  readonly refusal?: string;
  readonly toolCalls?: readonly ModelToolCall[];
  readonly rawResponse?: JsonValue;
  readonly usage?: {
    readonly inputTokens: number;
    readonly outputTokens: number;
  };
};
type AuthoringModelAdapter = {
  readonly name: string;
  readonly version: string;
  generate(request: ModelRequest, signal?: AbortSignal): Promise<ModelResponse>;
};
type AuthoringToolName = 'listOperations' | 'getHostProfile' | 'getOperation' | 'getReferenceSyntax' | 'listExpressionOperators' | 'getExample' | 'validate' | 'explain' | 'simulate' | 'diff';
type RecordedToolResult = {
  readonly name: AuthoringToolName;
  readonly result: JsonValue;
};
type EvaluationAttempt = {
  readonly request: ModelRequest;
  readonly response: ModelResponse;
  readonly toolResults: readonly RecordedToolResult[];
  readonly validation?: ValidationResult;
  readonly behaviorPassed?: boolean;
  readonly elapsedMs: number;
  readonly inputTokens: number;
  readonly outputTokens: number;
};
type EvaluationRecord = {
  readonly taskId: string;
  readonly model: string;
  readonly modelVersion: string;
  readonly packVersion: string;
  readonly catalogDigest: string;
  readonly attempts: readonly EvaluationAttempt[];
  readonly outcome: 'document' | 'refusal' | 'invalid' | 'budget_exceeded';
  readonly firstAttemptValid: boolean;
  readonly finalValid: boolean;
  readonly behaviorPassed: boolean;
  readonly policyPassed: boolean;
  readonly levelScores: Readonly<Record<ValidationLevel, {
    readonly firstAttempt: boolean | null;
    readonly final: boolean | null;
  }>>;
  readonly finalDocument?: JsonValue;
  readonly totalTokens: number;
  readonly totalLatencyMs: number;
};
type EvaluationMetrics = {
  readonly model: string;
  readonly modelVersion: string;
  readonly packVersion: string;
  readonly tasks: number;
  readonly firstAttemptValidity: number;
  readonly finalValidity: number;
  readonly behaviorPassRate: number;
  readonly policyPassRate: number;
  readonly firstAttemptValidityByLevel: Readonly<Record<ValidationLevel, number | null>>;
  readonly finalValidityByLevel: Readonly<Record<ValidationLevel, number | null>>;
  readonly meanAttempts: number;
  readonly totalTokens: number;
  readonly totalLatencyMs: number;
  readonly records: readonly EvaluationRecord[];
};
type ExpressionOperatorDefinition = {
  readonly name: string;
  readonly argumentKinds: readonly string[];
  readonly result: string;
  readonly shape: JsonObject;
  readonly summary: string;
};
export declare const authoringCatalogMetadata: {
  readonly authoringApiVersion: string;
  readonly catalogDigest: string;
  readonly contractVersion: string;
  readonly engineVersion: string;
  readonly expressionCatalogVersion: number;
  readonly operationCatalogDigest: string;
  readonly schemaVersion: number;
};
export declare const catalogCoverage: {
  cataloguedOperations: number;
  operationsWithoutInputSchema: string[];
};
export declare class OperationCatalog {
  list(allowed: ReadonlySet<string>, filter?: string): OperationSummary[];
  get(name: string, allowed: ReadonlySet<string>): OperationDetails | undefined;
  has(name: string): boolean;
  names(): string[];
  expressionOperators(): readonly ExpressionOperatorDefinition[];
  referencePrefixes(): readonly string[];
  unavailableSchemas(): readonly string[];
  validateInput(operationName: string, input: unknown): {
    readonly valid: boolean;
    readonly errors: readonly {
      path: string;
      keyword: string;
    }[];
  };
}
export declare const operationCatalog: OperationCatalog;
export declare const authoringEvaluationCorpus: readonly EvaluationTask[];
type DefinitionComparisonOptions = {
  readonly detectRenames?: boolean;
  readonly includeValues?: boolean;
  readonly sensitivePaths?: readonly string[];
  readonly maxChanges?: number;
};
type DefinitionComparison = {
  readonly schemaVersion: '1';
  readonly truncated: boolean;
  readonly diff: JsonObject;
};
export declare function compareDefinitions(base: unknown, target: unknown, options?: DefinitionComparisonOptions): DefinitionComparison;
export declare function structuralDiff(before: unknown, after: unknown, maxBytes?: number): StructuralDifference[];
type DecisionTableCoverageAxis = {
  readonly input: string;
  readonly partition: number;
};
type DecisionTableCoverageFinding = {
  readonly code: 'decision_table_gap' | 'decision_table_overlap' | 'decision_table_coverage_truncated';
  readonly ruleIds: readonly string[];
  readonly regions: readonly (readonly DecisionTableCoverageAxis[])[];
  readonly regionCount: number;
};
type DecisionTableCoverageReport = {
  readonly regionsChecked: number;
  readonly findings: readonly DecisionTableCoverageFinding[];
  readonly truncated: boolean;
};
/** Analyzes a versioned decision-table asset without exposing condition values. */
export declare function analyzeDecisionTableCoverage(asset: unknown): DecisionTableCoverageReport;
type AuthoringSchemaOptions = {
  readonly coreKinds?: readonly string[];
  readonly decoderCompatible?: boolean;
  readonly maxDepth?: number;
  readonly maxRefDepth?: number;
};
/** Builds a deterministic authoring schema for a selected operation subset. */
export declare function buildAuthoringSchema(operations: readonly string[], options?: AuthoringSchemaOptions): JsonObject;
type AuthoringHostOptions = Partial<Pick<HostOptions, 'connectorProfile' | 'egressOrigins' | 'limits'>>;
/** Builds a versioned authoring profile from names in the application's Host options. */
export declare function buildAuthoringProfile(hostOptions: AuthoringHostOptions, options?: AuthoringProfileBuilderOptions): AuthoringProfile;
export declare function listExamplePatterns(): string[];
export declare function exampleFor(pattern: string): AuthoringDocument | undefined;
type EvaluationOptions = {
  readonly taskIds?: readonly string[];
  readonly validationLevel?: ValidationLevel;
  readonly adapterTimeoutMs?: number;
};
export declare function evaluateAdapter(adapter: AuthoringModelAdapter, options?: EvaluationOptions): Promise<EvaluationMetrics>;
type SafeExplanation = {
  readonly valid: boolean;
  readonly levelsRun: readonly ValidationLevel[];
  readonly diagnostics: readonly SafeDiagnostic[];
  readonly nodes: readonly {
    readonly ref: string;
    readonly operation: string;
    readonly dependsOn: readonly string[];
  }[];
  readonly edges: readonly {
    readonly from: string;
    readonly to: string;
  }[];
};
export declare class AuthoringTools {
  readonly allowedOperations: ReadonlySet<string>;
  readonly maxDocumentBytes: number;
  readonly maxNodes: number;
  readonly maxAttempts: number;
  readonly tokenBudget: number;
  private readonly hostValidator;
  private readonly hostProfile;
  private readonly allowedProfileAreas;
  constructor(options?: AuthoringSessionOptions);
  listOperations(filter?: OperationFilter): ToolEnvelope<ReturnType<typeof operationCatalog.list>>;
  getHostProfile(): ToolEnvelope<Partial<AuthoringProfile> | null>;
  private scopedHostProfile;
  getOperation(name: string): ToolEnvelope<ReturnType<typeof operationCatalog.get> | null>;
  getReferenceSyntax(): ToolEnvelope<{
    prefixes: readonly {
      prefix: string;
      example: string;
    }[];
    rejectedForms: readonly string[];
  }>;
  listExpressionOperators(): ToolEnvelope<ReturnType<typeof operationCatalog.expressionOperators>>;
  getExample(pattern: string): Promise<ToolEnvelope<AuthoringDocument | null>>;
  validate(document: unknown, level?: ValidationLevel, options?: ValidationOptions): Promise<ToolEnvelope<ValidationResult> | ToolEnvelope<{
    compaction?: any;
    diagnostics: SafeDiagnostic[];
    valid: boolean;
    requestedLevel: ValidationLevel;
    levelsRun: readonly ValidationLevel[];
    levelsSkipped: readonly ValidationLevel[];
  }>>;
  explain(document: unknown): Promise<ToolEnvelope<SafeExplanation>>;
  simulate(document: unknown, fixture?: SimulationFixture): Promise<ToolEnvelope<{
    valid: boolean;
    engine: string;
    diagnostics: readonly SafeDiagnostic[];
  }> | ToolEnvelope<SimulationResult>>;
  diff(before: unknown, after: unknown): ToolEnvelope<StructuralDifference[]>;
  invoke(name: AuthoringToolName, args: Readonly<Record<string, unknown>>): Promise<ToolEnvelope<unknown>>;
  contextPack(): string;
  catalogCoverage(): {
    catalogDigest: string;
    cataloguedOperations: number;
    operationsWithoutInputSchema: string[];
  };
  private validationContext;
  private wrap;
}
export declare function createAuthoringTools(options?: AuthoringSessionOptions): AuthoringTools;
export type { AuthoringDocument, AuthoringEgressProfile, AuthoringHostProfile, AuthoringMessagingProfile, AuthoringModelAdapter, AuthoringProfile, AuthoringProfileArea, AuthoringProfileBuilderOptions, AuthoringProfileLimits, AuthoringSchemaOptions, AuthoringSessionOptions, AuthoringToolName, CompactionSummary, DecisionTableCoverageAxis, DecisionTableCoverageFinding, DecisionTableCoverageReport, DefinitionComparison, DefinitionComparisonOptions, EvaluationAttempt, EvaluationMetrics, EvaluationOptions, EvaluationRecord, EvaluationTask, OperationDetails, OperationSummary, SafeDiagnostic, SimulationEventFixture, SimulationFixture, SimulationResult, StructuralDifference, ToolEnvelope, ValidationLevel, ValidationOptions, ValidationResult };