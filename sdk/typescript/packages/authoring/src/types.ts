import type {
  AuthoringDocument,
  Diagnostic,
  JsonObject,
  JsonValue,
} from '@flektor-io/sdk';
import type {
  AuthoringHostProfile,
  AuthoringProfileArea,
} from './profile-types.js';

export type { AuthoringDocument, JsonObject, JsonValue };
export type {
  AuthoringEgressProfile,
  AuthoringHostProfile,
  AuthoringMessagingProfile,
  AuthoringProfile,
  AuthoringProfileArea,
  AuthoringProfileBuilderOptions,
  AuthoringProfileLimits,
} from './profile-types.js';

export type ValidationLevel = 'V1' | 'V2' | 'V3' | 'V4';
export type DiagnosticSeverity = 'error' | 'warning' | 'info';

export type SafeDiagnostic = {
  readonly code: string;
  readonly path?: string;
  readonly subject?: string;
  readonly expected?: string;
  readonly suggestions?: readonly string[];
  readonly docs?: string;
  readonly severity: DiagnosticSeverity;
};

export type ValidationResult = {
  readonly valid: boolean;
  readonly requestedLevel: ValidationLevel;
  readonly levelsRun: readonly ValidationLevel[];
  readonly levelsSkipped: readonly ValidationLevel[];
  readonly diagnostics: readonly SafeDiagnostic[];
  readonly compaction?: CompactionSummary;
};

export type CompactionSummary = {
  readonly foldableNodes: number;
  readonly chains: number;
  readonly nodesAfterFolding: number;
};

export type ValidationOptions = {
  readonly allow?: readonly string[];
};

export type AuthoringSessionOptions = {
  readonly allowedOperations?: readonly string[];
  readonly hostProfile?: AuthoringHostProfile;
  readonly allowedProfileAreas?: readonly AuthoringProfileArea[];
  readonly maxDocumentBytes?: number;
  readonly maxNodes?: number;
  readonly maxAttempts?: number;
  readonly tokenBudget?: number;
  readonly engineVersion?: string;
  readonly hostValidator?: (
    document: AuthoringDocument,
  ) => Promise<readonly SafeDiagnostic[]>;
};

export type ToolEnvelope<T> = {
  readonly catalogDigest: string;
  readonly contractVersion: string;
  readonly authoringApiVersion: string;
  readonly engineVersion: string;
  readonly result: T;
};

export type OperationSummary = {
  readonly name: string;
  readonly area: string;
  readonly description: string;
  readonly effectClass?: string;
  readonly allowed: boolean;
};

export type OperationDetails = OperationSummary & {
  readonly inputSchema?: JsonObject;
  readonly outputShape: JsonObject;
  readonly limits: JsonObject;
  readonly example?: JsonObject;
  readonly schemaAvailable: boolean;
  readonly schemaSource?: string;
};

export type OperationFilter = {
  readonly area?: string;
  readonly query?: string;
};

export type SimulationReply =
  | { readonly kind: 'output'; readonly value: JsonValue }
  | { readonly kind: 'failure'; readonly code: string };

export type SimulationFixture = {
  readonly input?: JsonObject;
  readonly handlers?: Readonly<Record<string, readonly SimulationReply[]>>;
  readonly events?: readonly SimulationEventFixture[];
  readonly expectedOutput?: JsonValue;
  readonly expectedStatus?: string;
  readonly maxClockAdvances?: number;
};

export type SimulationEventFixture = {
  readonly name: string;
  readonly correlationId: string;
  readonly payload: JsonObject;
};

export type SimulationResult = {
  readonly valid: boolean;
  readonly engine: 'kernel' | 'testSession' | 'none';
  readonly status?: string;
  readonly output?: { readonly type: string; readonly bytes?: number };
  readonly trace?: {
    readonly eventCount: number;
    readonly statuses: readonly string[];
  };
  readonly expectationPassed?: boolean;
  readonly diagnostics: readonly SafeDiagnostic[];
};

export type StructuralDifference = {
  readonly path: string;
  readonly change: 'added' | 'removed' | 'changed';
  readonly beforeType?: string;
  readonly afterType?: string;
  readonly reason?: 'invalid_document' | 'limit_exceeded';
};

export type CorpusCheck = {
  readonly expectedOutcome: 'document' | 'refusal';
  readonly requiredOperations?: readonly string[];
  readonly requiredFeatures?: readonly (
    | 'branch_outcomes'
    | 'fork_join'
    | 'retry_policy'
    | 'wait_event'
    | 'defer'
    | 'child_call'
  )[];
  readonly expectedReason?: string;
  readonly simulation?: SimulationFixture;
};

export type EvaluationTask = {
  readonly id: string;
  readonly pattern: string;
  readonly request: string;
  readonly allowedOperations: readonly string[];
  readonly hostProfile: AuthoringHostProfile;
  readonly checks: CorpusCheck;
};

export type ModelToolCall = {
  readonly name: AuthoringToolName;
  readonly arguments: Readonly<Record<string, unknown>>;
};

export type ModelRequest = {
  readonly task: EvaluationTask;
  readonly contextPack: string;
  readonly previousDiagnostics: readonly SafeDiagnostic[];
  readonly toolResults: readonly RecordedToolResult[];
  readonly remainingTokenBudget: number;
};

export type ModelResponse = {
  readonly document?: unknown;
  readonly refusal?: string;
  readonly toolCalls?: readonly ModelToolCall[];
  readonly rawResponse?: JsonValue;
  readonly usage?: {
    readonly inputTokens: number;
    readonly outputTokens: number;
  };
};

export type AuthoringModelAdapter = {
  readonly name: string;
  readonly version: string;
  generate(request: ModelRequest, signal?: AbortSignal): Promise<ModelResponse>;
};

export type AuthoringToolName =
  | 'listOperations'
  | 'getHostProfile'
  | 'getOperation'
  | 'getReferenceSyntax'
  | 'listExpressionOperators'
  | 'getExample'
  | 'validate'
  | 'explain'
  | 'simulate'
  | 'diff';

export type RecordedToolResult = {
  readonly name: AuthoringToolName;
  readonly result: JsonValue;
};

export type EvaluationAttempt = {
  readonly request: ModelRequest;
  readonly response: ModelResponse;
  readonly toolResults: readonly RecordedToolResult[];
  readonly validation?: ValidationResult;
  readonly behaviorPassed?: boolean;
  readonly elapsedMs: number;
  readonly inputTokens: number;
  readonly outputTokens: number;
};

export type EvaluationRecord = {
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
  readonly levelScores: Readonly<
    Record<
      ValidationLevel,
      {
        readonly firstAttempt: boolean | null;
        readonly final: boolean | null;
      }
    >
  >;
  readonly finalDocument?: JsonValue;
  readonly totalTokens: number;
  readonly totalLatencyMs: number;
};

export type EvaluationMetrics = {
  readonly model: string;
  readonly modelVersion: string;
  readonly packVersion: string;
  readonly tasks: number;
  readonly firstAttemptValidity: number;
  readonly finalValidity: number;
  readonly behaviorPassRate: number;
  readonly policyPassRate: number;
  readonly firstAttemptValidityByLevel: Readonly<
    Record<ValidationLevel, number | null>
  >;
  readonly finalValidityByLevel: Readonly<
    Record<ValidationLevel, number | null>
  >;
  readonly meanAttempts: number;
  readonly totalTokens: number;
  readonly totalLatencyMs: number;
  readonly records: readonly EvaluationRecord[];
};

export type HostValidationOutput = readonly Diagnostic[];
