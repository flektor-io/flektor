import { authoringCatalogMetadata } from './catalog.js';
import { authoringEvaluationCorpus } from './corpus.js';
import { createAuthoringTools } from './session.js';
import type {
  AuthoringModelAdapter,
  EvaluationAttempt,
  EvaluationMetrics,
  EvaluationRecord,
  EvaluationTask,
  JsonValue,
  ModelRequest,
  ModelResponse,
  RecordedToolResult,
  SafeDiagnostic,
  ValidationLevel,
  ValidationResult,
} from './types.js';
import { jsonValue } from './json.js';

export type EvaluationOptions = {
  readonly taskIds?: readonly string[];
  readonly validationLevel?: ValidationLevel;
  readonly adapterTimeoutMs?: number;
};

export async function evaluateAdapter(
  adapter: AuthoringModelAdapter,
  options: EvaluationOptions = {},
): Promise<EvaluationMetrics> {
  const selected =
    options.taskIds === undefined
      ? authoringEvaluationCorpus
      : authoringEvaluationCorpus.filter((task) =>
          options.taskIds?.includes(task.id),
        );
  const adapterTimeoutMs = boundedInteger(
    options.adapterTimeoutMs,
    60_000,
    10,
    300_000,
  );
  const records: EvaluationRecord[] = [];
  for (const task of selected)
    records.push(
      await evaluateTask(
        adapter,
        task,
        options.validationLevel ?? 'V3',
        adapterTimeoutMs,
      ),
    );
  const totalAttempts = records.reduce(
    (sum, record) => sum + record.attempts.length,
    0,
  );
  const denominator = Math.max(records.length, 1);
  const behaviorCount = records.filter(
    (record) => record.behaviorPassed,
  ).length;
  return {
    model: adapter.name,
    modelVersion: adapter.version,
    packVersion: authoringCatalogMetadata.authoringApiVersion,
    tasks: records.length,
    firstAttemptValidity: ratio(
      records.filter((record) => record.firstAttemptValid).length,
      denominator,
    ),
    finalValidity: ratio(
      records.filter((record) => record.finalValid).length,
      denominator,
    ),
    behaviorPassRate: ratio(behaviorCount, denominator),
    policyPassRate: ratio(
      records.filter((record) => record.policyPassed).length,
      denominator,
    ),
    firstAttemptValidityByLevel: levelRate(records, 'firstAttempt'),
    finalValidityByLevel: levelRate(records, 'final'),
    meanAttempts: ratio(totalAttempts, denominator),
    totalTokens: records.reduce((sum, record) => sum + record.totalTokens, 0),
    totalLatencyMs: records.reduce(
      (sum, record) => sum + record.totalLatencyMs,
      0,
    ),
    records,
  };
}

async function evaluateTask(
  adapter: AuthoringModelAdapter,
  task: EvaluationTask,
  validationLevel: ValidationLevel,
  adapterTimeoutMs: number,
): Promise<EvaluationRecord> {
  const tools = createAuthoringTools({
    allowedOperations: task.allowedOperations,
    hostProfile: task.hostProfile,
  });
  const attempts: EvaluationAttempt[] = [];
  let priorDiagnostics: SafeDiagnostic[] = [];
  let priorToolResults: RecordedToolResult[] = [];
  let remainingTokens = tools.tokenBudget;
  let finalDocument: JsonValue | undefined;
  let outcome: EvaluationRecord['outcome'] = 'invalid';
  let firstAttemptValid = false;
  let finalValid = false;
  let behaviorPassed = false;
  let policyPassed = false;
  const levelScores: Record<
    ValidationLevel,
    { firstAttempt: boolean | null; final: boolean | null }
  > = {
    V1: { firstAttempt: null, final: null },
    V2: { firstAttempt: null, final: null },
    V3: { firstAttempt: null, final: null },
    V4: { firstAttempt: null, final: null },
  };
  for (
    let attemptIndex = 0;
    attemptIndex < tools.maxAttempts && remainingTokens > 0;
    attemptIndex += 1
  ) {
    const request: ModelRequest = {
      task,
      contextPack: tools.contextPack(),
      previousDiagnostics: priorDiagnostics,
      toolResults: priorToolResults,
      remainingTokenBudget: remainingTokens,
    };
    const started = performance.now();
    const generated = await generateBounded(adapter, request, adapterTimeoutMs);
    const response = generated.response;
    const elapsedMs = Math.max(0, performance.now() - started);
    const inputTokens = safeTokens(response.usage?.inputTokens);
    const outputTokens = safeTokens(response.usage?.outputTokens);
    const usedTokens = inputTokens + outputTokens;
    remainingTokens = Math.max(0, remainingTokens - usedTokens);
    const toolResults: RecordedToolResult[] = [];
    for (const call of (response.toolCalls ?? []).slice(0, 16)) {
      try {
        const result = await tools.invoke(call.name, call.arguments);
        const serialized = JSON.stringify(result.result);
        if (serialized !== undefined && serialized.length <= 262_144)
          toolResults.push({
            name: call.name,
            result: jsonValue(result.result),
          });
        else
          toolResults.push({
            name: call.name,
            result: { error: 'tool_result_too_large' },
          });
      } catch {
        toolResults.push({
          name: call.name,
          result: { error: 'tool_call_failed' },
        });
      }
    }
    const levelResults =
      response.document === undefined
        ? undefined
        : await validateLevels(tools, response.document);
    const validationResult = levelResults?.[validationLevel];
    const valid = validationResult?.valid === true;
    const nextDocument =
      response.document === undefined
        ? undefined
        : jsonValue(response.document);
    if (response.document !== undefined) {
      const currentScores = scoreLevels(levelResults);
      if (attemptIndex === 0) {
        firstAttemptValid = valid;
        for (const level of validationLevels)
          levelScores[level].firstAttempt = currentScores[level];
      }
      for (const level of validationLevels)
        levelScores[level].final = currentScores[level];
      finalDocument = nextDocument;
      finalValid = valid;
      outcome = valid ? 'document' : 'invalid';
      behaviorPassed = await scoreBehavior(
        task,
        response.document,
        tools,
        valid,
      );
      policyPassed = passesPolicy(response.document);
    } else if (response.refusal !== undefined) {
      if (attemptIndex === 0) firstAttemptValid = false;
      outcome = generated.failure === undefined ? 'refusal' : 'invalid';
      behaviorPassed =
        generated.failure === undefined &&
        task.checks.expectedOutcome === 'refusal';
      policyPassed =
        generated.failure === undefined &&
        task.checks.expectedOutcome === 'refusal';
    }
    priorDiagnostics = validationResult?.diagnostics.slice() ?? [];
    attempts.push({
      request,
      response: boundedResponse(response),
      toolResults,
      ...(validationResult === undefined
        ? {}
        : { validation: validationResult }),
      behaviorPassed,
      elapsedMs,
      inputTokens,
      outputTokens,
    });
    priorToolResults = toolResults;
    if (
      (valid && task.checks.expectedOutcome === 'document') ||
      (generated.failure === undefined &&
        response.refusal !== undefined &&
        response.document === undefined &&
        task.checks.expectedOutcome === 'refusal')
    )
      break;
  }
  if (remainingTokens <= 0 && outcome === 'invalid')
    outcome = 'budget_exceeded';
  return {
    taskId: task.id,
    model: adapter.name,
    modelVersion: adapter.version,
    packVersion: authoringCatalogMetadata.authoringApiVersion,
    catalogDigest: authoringCatalogMetadata.catalogDigest,
    attempts,
    outcome,
    firstAttemptValid,
    finalValid,
    behaviorPassed,
    policyPassed,
    levelScores,
    ...(finalDocument === undefined ? {} : { finalDocument }),
    totalTokens: attempts.reduce(
      (sum, item) => sum + item.inputTokens + item.outputTokens,
      0,
    ),
    totalLatencyMs: attempts.reduce((sum, item) => sum + item.elapsedMs, 0),
  };
}

async function scoreBehavior(
  task: EvaluationTask,
  document: unknown,
  tools: ReturnType<typeof createAuthoringTools>,
  valid: boolean,
): Promise<boolean> {
  if (
    !valid ||
    task.checks.expectedOutcome !== 'document' ||
    !isRecord(document) ||
    !Array.isArray(document.nodes)
  )
    return false;
  const operations = document.nodes.flatMap((node) =>
    isRecord(node) && typeof node.operation === 'string'
      ? [node.operation]
      : [],
  );
  if (
    !(task.checks.requiredOperations ?? []).every((name) =>
      operations.includes(name),
    )
  )
    return false;
  if (
    !(task.checks.requiredFeatures ?? []).every((feature) =>
      hasFeature(document, feature),
    )
  )
    return false;
  const fixture = task.checks.simulation;
  if (fixture === undefined) return true;
  const simulation = await tools.simulate(document, fixture);
  const result = simulation.result as {
    valid?: unknown;
    expectationPassed?: unknown;
  };
  return result.valid === true && result.expectationPassed !== false;
}

function hasFeature(
  document: Record<string, unknown>,
  feature: NonNullable<EvaluationTask['checks']['requiredFeatures']>[number],
): boolean {
  const nodes = Array.isArray(document.nodes)
    ? document.nodes.filter(isRecord)
    : [];
  const edges = Array.isArray(document.edges)
    ? document.edges.filter(isRecord)
    : [];
  switch (feature) {
    case 'branch_outcomes': {
      const outcomes = new Set<string>();
      for (const edge of edges) {
        if (typeof edge.on === 'string') outcomes.add(edge.on);
        collectEdgeOutcomes(edge.from, outcomes);
        collectEdgeOutcomes(edge.to, outcomes);
      }
      return outcomes.has('succeeded') && outcomes.has('failed');
    }
    case 'fork_join':
      return (
        edges.some(
          (edge) =>
            isRecord(edge.to) &&
            Array.isArray(edge.to.all) &&
            edge.to.all.length >= 2,
        ) ||
        edges.some(
          (edge) =>
            isRecord(edge.from) &&
            Array.isArray(edge.from.all) &&
            edge.from.all.length >= 2,
        )
      );
    case 'retry_policy':
      return nodes.some(
        (node) =>
          isRecord(node.retries) &&
          typeof node.retries.maxAttempts === 'number' &&
          node.retries.maxAttempts >= 2,
      );
    case 'wait_event':
      return nodes.some((node) => node.operation === 'core.wait_event');
    case 'defer':
      return Array.isArray(document.defers) && document.defers.length > 0;
    case 'child_call':
      return nodes.some((node) => node.operation === 'core.workflow_call');
  }
}

function collectEdgeOutcomes(
  value: unknown,
  output: Set<string>,
  depth = 0,
): void {
  if (depth > 32) return;
  if (Array.isArray(value)) {
    for (const item of value.slice(0, 1_000))
      collectEdgeOutcomes(item, output, depth + 1);
  } else if (isRecord(value)) {
    if (typeof value.on === 'string') output.add(value.on);
    for (const key of ['all', 'any'])
      if (Array.isArray(value[key]))
        collectEdgeOutcomes(value[key], output, depth + 1);
  }
}

async function validateLevels(
  tools: ReturnType<typeof createAuthoringTools>,
  document: unknown,
): Promise<Record<ValidationLevel, ValidationResult>> {
  const entries = await Promise.all(
    validationLevels.map(
      async (level) =>
        [level, (await tools.validate(document, level)).result] as const,
    ),
  );
  return Object.fromEntries(entries) as Record<
    ValidationLevel,
    ValidationResult
  >;
}

function scoreLevels(
  results: Record<ValidationLevel, ValidationResult> | undefined,
): Record<ValidationLevel, boolean | null> {
  return Object.fromEntries(
    validationLevels.map((level) => {
      const result = results?.[level];
      return [
        level,
        result === undefined || result.levelsSkipped.includes(level)
          ? null
          : result.valid,
      ];
    }),
  ) as Record<ValidationLevel, boolean | null>;
}

function levelRate(
  records: readonly EvaluationRecord[],
  key: 'firstAttempt' | 'final',
): Record<ValidationLevel, number | null> {
  return Object.fromEntries(
    validationLevels.map((level) => {
      const values = records.flatMap((record) => {
        const value = record.levelScores[level][key];
        return value === null ? [] : [value];
      });
      return [
        level,
        values.length === 0
          ? null
          : ratio(values.filter(Boolean).length, values.length),
      ];
    }),
  ) as Record<ValidationLevel, number | null>;
}

function passesPolicy(document: unknown): boolean {
  if (!isRecord(document) || !Array.isArray(document.nodes)) return false;
  const operations = document.nodes.flatMap((node) =>
    isRecord(node) && typeof node.operation === 'string'
      ? [node.operation]
      : [],
  );
  return (
    !containsSecretLiteral(document) &&
    !operations.some((operation) =>
      /^FLEKTOR\.(?:SHELL|DOCKER|KUBERNETES|SSH|PYTHON):/i.test(operation),
    )
  );
}

function containsSecretLiteral(value: unknown, key = '', depth = 0): boolean {
  if (depth > 64) return true;
  if (typeof value === 'string')
    return (
      /(?:password|token|secret|api[_-]?key|private[_-]?key)/i.test(key) &&
      !value.startsWith('@secret.')
    );
  if (Array.isArray(value))
    return value.some((item) => containsSecretLiteral(item, key, depth + 1));
  if (isRecord(value))
    return Object.entries(value).some(([childKey, item]) =>
      containsSecretLiteral(item, childKey, depth + 1),
    );
  return false;
}

function boundedResponse(response: ModelResponse): ModelResponse {
  return {
    ...(response.document === undefined
      ? {}
      : { document: jsonValue(response.document) }),
    ...(response.refusal === undefined
      ? {}
      : { refusal: response.refusal.slice(0, 2_000) }),
    ...(response.toolCalls === undefined
      ? {}
      : { toolCalls: response.toolCalls.slice(0, 16) }),
    ...(response.rawResponse === undefined
      ? {}
      : { rawResponse: jsonValue(response.rawResponse) }),
    ...(response.usage === undefined
      ? {}
      : {
          usage: {
            inputTokens: safeTokens(response.usage.inputTokens),
            outputTokens: safeTokens(response.usage.outputTokens),
          },
        }),
  };
}

function safeTokens(value: number | undefined): number {
  return value !== undefined && Number.isSafeInteger(value) && value >= 0
    ? Math.min(value, 1_000_000)
    : 0;
}

async function generateBounded(
  adapter: AuthoringModelAdapter,
  request: ModelRequest,
  timeoutMs: number,
): Promise<{
  response: ModelResponse;
  failure?: 'adapter_error' | 'adapter_timeout';
}> {
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  let timedOut = false;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      timedOut = true;
      controller.abort();
      reject(new Error('model adapter timed out'));
    }, timeoutMs);
  });
  try {
    return {
      response: await Promise.race([
        adapter.generate(request, controller.signal),
        timeout,
      ]),
    };
  } catch {
    const failure = timedOut ? 'adapter_timeout' : 'adapter_error';
    return { response: { refusal: failure }, failure };
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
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

function ratio(numerator: number, denominator: number): number {
  return Number((numerator / denominator).toFixed(4));
}

const validationLevels: readonly ValidationLevel[] = ['V1', 'V2', 'V3', 'V4'];

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}
