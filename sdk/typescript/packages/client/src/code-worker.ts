import {
  canonicalize,
  digestJson,
  isJsonValue,
  type JsonObject,
  type JsonValue,
} from '@flektor-io/types';
import type { CodeExecutionRef, CodeFuture } from '@flektor-io/code';
import type { WorkerActivation } from './worker.js';
export type { CodeExecutionRef } from '@flektor-io/code';

export const CODE_WORKER_PROTOCOL = 'durable-code-worker-v3';
export const CODE_WORKER_CAPABILITY = 'durable-code-worker-v3';
export const CODE_WORKER_LIMITS = {
  maxCommands: 256,
  maxBoundaries: 64,
  maxHistory: 100_000,
  maxInlineBytes: 4 * 1024 * 1024,
  maxBatchBytes: 8 * 1024 * 1024,
  maxIdentifierBytes: 256,
  maxVersionChangeIdBytes: 128,
} as const;

export type CodeScope = {
  organizationId: string;
  projectId: string;
  environment: string;
};

export type CodeInvocationIdentity = {
  scope: CodeScope;
  execution: CodeExecutionRef;
  nodeId: string;
  attempt: number;
  invocationId: string;
  idempotencyKey: string;
};

export type CodePayload =
  | { kind: 'inline'; bytes: number[]; contentType: string }
  | { kind: 'blob'; reference: JsonObject };

export type CodeBoundaryInvocation = {
  boundaryId: string;
  invocationId: string;
  handler: string;
  input: CodePayload;
};

export type CodeWorkerErrorCategory =
  | 'retryable'
  | 'terminal'
  | 'cancelled'
  | 'deadline'
  | 'size'
  | 'digest'
  | 'stale_fence'
  | 'unavailable'
  | 'pausable'
  | 'invalid';

export type CodeWorkerError = {
  code: string;
  category: CodeWorkerErrorCategory;
  message: string;
  retryable: boolean;
  terminal: boolean;
  details?: JsonObject;
};

export type CodeVersionDecision = {
  changeId: string;
  version: number;
  commandIndex: number;
};

export type CodeBoundaryOutcome = {
  boundaryId: string;
  invocationId: string;
  result: CodePayload | null;
  error: CodeWorkerError | null;
  resultDigest: string;
};

export type CodeProgressState = 'running' | 'suspended' | 'completed';

export type CodeProgress = {
  state: CodeProgressState;
  nextCommandIndex: number;
  waitKey: string | null;
  output: CodePayload | null;
  error: CodeWorkerError | null;
};

export type CodeCommand = {
  index: number;
  name: string;
  boundaryId: string | null;
  payload: JsonValue;
  requiredCapabilities: string[];
};

export type CodeCommandBatch = {
  baseCommandIndex: number;
  commands: CodeCommand[];
  boundaries: CodeBoundaryOutcome[];
  versionDecisions: CodeVersionDecision[];
  progress: CodeProgress;
  observedCursor: number;
  resultDigest: string;
};

export type CodeNotificationResult =
  | { type: 'value'; bytes: number[]; contentType: string }
  | { type: 'void' }
  | { type: 'failure'; code: string; message: string; retryable: boolean };

export type CodeNotification = {
  completionId: number;
  result: CodeNotificationResult;
};

export type CodeInvocationRequest = {
  identity: CodeInvocationIdentity;
  activationId: string;
  workflowId: string;
  workflowVersion: string;
  documentDigest: string;
  manifestDigest: string;
  entrypoint: string;
  language: string;
  now: string;
  input: CodePayload;
  replayCommands: CodeCommand[];
  notifications: CodeNotification[];
  boundaryHistory: CodeBoundaryOutcome[];
  versionHistory: CodeVersionDecision[];
  observedCursor: number;
  deadlineAt: string | null;
  traceContext: JsonObject | null;
  cancellationRequested: boolean;
};

export type CodeWorkerBoundaryAdapter = {
  boundary: <T extends JsonValue>(
    name: string,
    input: JsonValue,
    handler: (input: JsonValue) => T | Promise<T>,
  ) => Promise<T>;
  outcomes: () => readonly CodeBoundaryOutcome[];
};

const IDENTIFIER_PATTERN = /^\S(?:.*\S)?$/u;
const DIGEST_PATTERN = /^sha256:[0-9a-f]{64}$/u;

export function codeInlineJson(value: JsonValue): CodePayload {
  return {
    kind: 'inline',
    bytes: Array.from(new TextEncoder().encode(canonicalize(value))),
    contentType: 'application/json',
  };
}

export function createCodeInvocationIdentity(
  scope: CodeScope,
  execution: CodeExecutionRef,
  nodeId: string,
  attempt: number,
): CodeInvocationIdentity {
  const invocationId = digestJson({
    scope,
    execution,
    node_id: nodeId,
    attempt,
  });
  return {
    scope,
    execution,
    nodeId,
    attempt,
    invocationId: `code:${invocationId}`,
    idempotencyKey: `code:${invocationId}`,
  };
}

export function createCodeBoundaryId(
  identity: CodeInvocationIdentity,
  boundaryId: string,
): string {
  return `boundary:${digestJson({
    invocation_id: identity.invocationId,
    boundary_id: boundaryId,
  })}`;
}

export function createCodeBoundaryOutcome(
  boundaryId: string,
  invocationId: string,
  result: CodePayload,
): CodeBoundaryOutcome {
  const outcome = {
    boundaryId,
    invocationId,
    result,
    error: null,
  } satisfies Omit<CodeBoundaryOutcome, 'resultDigest'>;
  return {
    ...outcome,
    resultDigest: digestJson(toOutcomeDigestMaterial(outcome)),
  };
}

export function createCompletedCodeProgress(output: CodePayload): CodeProgress {
  return {
    state: 'completed',
    nextCommandIndex: 0,
    waitKey: null,
    output,
    error: null,
  };
}

export function createCodeWorkerBoundaryAdapter(
  identity: CodeInvocationIdentity,
  history: readonly CodeBoundaryOutcome[],
  run: (name: string) => CodeFuture | Promise<CodeFuture>,
): CodeWorkerBoundaryAdapter {
  validateCodeInvocationIdentity(identity);
  const known = new Map(
    history.map((outcome) => [outcome.boundaryId, outcome]),
  );
  history.forEach((outcome) => {
    validateCodeBoundaryOutcome(outcome);
  });
  const newOutcomes: CodeBoundaryOutcome[] = [];
  return {
    async boundary<T extends JsonValue>(
      name: string,
      input: JsonValue,
      handler: (input: JsonValue) => T | Promise<T>,
    ): Promise<T> {
      validateIdentifier(name, 'boundaryId');
      if (!isJsonValue(input))
        throw new TypeError('boundary input must be JSON');
      const command = run(name);
      if (command instanceof Promise) await command;
      const invocationId = createCodeBoundaryId(identity, name);
      const previous = known.get(name);
      if (previous !== undefined) {
        if (previous.invocationId !== invocationId)
          throw new TypeError(
            'boundary invocation identity changed during replay',
          );
        if (previous.result === null)
          throw new Error(
            previous.error?.message ?? 'replayed boundary failed',
          );
        return decodeInlineJson(previous.result) as T;
      }
      const value = await handler(input);
      if (!isJsonValue(value))
        throw new TypeError('boundary result must be JSON');
      const outcome = createCodeBoundaryOutcome(
        name,
        invocationId,
        codeInlineJson(value),
      );
      newOutcomes.push(outcome);
      return value;
    },
    outcomes: () => [...newOutcomes],
  };
}

export function createCodeCommandBatch(
  baseCommandIndex: number,
  commands: CodeCommand[],
  boundaries: CodeBoundaryOutcome[],
  progress: CodeProgress,
  observedCursor: number,
  versionDecisions: CodeVersionDecision[] = [],
): CodeCommandBatch {
  const batch = {
    baseCommandIndex,
    commands,
    boundaries,
    versionDecisions,
    progress,
    observedCursor,
  };
  return { ...batch, resultDigest: digestJson(toBatchDigestMaterial(batch)) };
}

export function encodeCodeInvocation(
  request: CodeInvocationRequest,
): Uint8Array {
  validateCodeInvocationRequest(request);
  return new TextEncoder().encode(canonicalize(request));
}

export function decodeCodeInvocation(bytes: Uint8Array): CodeInvocationRequest {
  const value: unknown = JSON.parse(new TextDecoder().decode(bytes));
  validateCodeInvocationRequest(value);
  return value;
}

/** Decode a Code task carried by a common Worker activation. */
export function decodeCodeActivation(
  activation: Pick<WorkerActivation, 'activationId' | 'task'>,
): CodeInvocationRequest {
  validateIdentifier(activation.activationId, 'activationId');
  const request = decodeCodeInvocation(activation.task);
  return request;
}

export function encodeCodeCommandBatch(batch: CodeCommandBatch): Uint8Array {
  validateCodeCommandBatch(batch);
  return new TextEncoder().encode(canonicalize(batch));
}

export function decodeCodeCommandBatch(bytes: Uint8Array): CodeCommandBatch {
  const value: unknown = JSON.parse(new TextDecoder().decode(bytes));
  validateCodeCommandBatch(value);
  return value;
}

export function validateCodeInvocationRequest(
  value: unknown,
): asserts value is CodeInvocationRequest {
  assertObject(value, 'code invocation request');
  assertExactFields(value, [
    'identity',
    'activationId',
    'workflowId',
    'workflowVersion',
    'documentDigest',
    'manifestDigest',
    'entrypoint',
    'language',
    'now',
    'input',
    'replayCommands',
    'notifications',
    'boundaryHistory',
    'versionHistory',
    'observedCursor',
    'deadlineAt',
    'traceContext',
    'cancellationRequested',
  ]);
  const request = value as unknown as CodeInvocationRequest;
  validateCodeInvocationIdentity(request.identity);
  validateIdentifier(request.activationId, 'activationId');
  if (request.activationId !== request.identity.invocationId)
    throw new TypeError(
      'code activation id must match its invocation identity',
    );
  validateIdentifier(request.workflowId, 'workflowId');
  validateIdentifier(request.workflowVersion, 'workflowVersion');
  validateDigest(request.documentDigest, 'documentDigest');
  validateDigest(request.manifestDigest, 'manifestDigest');
  validateIdentifier(request.entrypoint, 'entrypoint');
  validateIdentifier(request.language, 'language');
  validateIdentifier(request.now, 'now');
  validateCodePayload(request.input);
  assertArray(request.replayCommands, 'replayCommands');
  if (request.replayCommands.length > CODE_WORKER_LIMITS.maxHistory)
    throw new RangeError('replayCommands exceeds the code worker limit');
  request.replayCommands.forEach((command, index) => {
    validateCodeCommand(command);
    if (command.index !== index)
      throw new TypeError('replay command indexes must be contiguous');
  });
  assertArray(request.notifications, 'notifications');
  if (request.notifications.length > CODE_WORKER_LIMITS.maxHistory)
    throw new RangeError('notifications exceeds the code worker limit');
  const completionIds = new Set<number>();
  request.notifications.forEach((notification) => {
    assertObject(notification, 'code notification');
    assertExactFields(notification, ['completionId', 'result']);
    validatePositiveInteger(notification.completionId, 'completionId');
    if (completionIds.has(notification.completionId))
      throw new TypeError('notification completion ids must be unique');
    completionIds.add(notification.completionId);
    validateCodeNotificationResult(notification.result);
  });
  assertArray(request.boundaryHistory, 'boundaryHistory');
  if (request.boundaryHistory.length > CODE_WORKER_LIMITS.maxHistory)
    throw new RangeError('boundaryHistory exceeds the code worker limit');
  validateUniqueBoundaries(request.boundaryHistory);
  assertArray(request.versionHistory, 'versionHistory');
  if (request.versionHistory.length > CODE_WORKER_LIMITS.maxHistory)
    throw new RangeError('versionHistory exceeds the code worker limit');
  validateUniqueVersionDecisions(request.versionHistory);
  validateNonNegativeInteger(request.observedCursor, 'observedCursor');
  if (request.deadlineAt !== null)
    validateIdentifier(request.deadlineAt, 'deadlineAt');
  if (request.traceContext !== null)
    assertObject(request.traceContext, 'traceContext');
  if (typeof request.cancellationRequested !== 'boolean')
    throw new TypeError('cancellationRequested must be boolean');
}

function validateCodeNotificationResult(value: unknown): void {
  assertObject(value, 'notification result');
  switch (value.type) {
    case 'value':
      assertExactFields(value, ['type', 'bytes', 'contentType']);
      assertArray(value.bytes, 'notification bytes');
      if (value.bytes.length > CODE_WORKER_LIMITS.maxInlineBytes)
        throw new RangeError('notification bytes exceed the code worker limit');
      value.bytes.forEach((byte) => {
        if (
          typeof byte !== 'number' ||
          !Number.isInteger(byte) ||
          byte < 0 ||
          byte > 255
        )
          throw new TypeError(
            'notification bytes must contain unsigned byte values',
          );
      });
      validateIdentifier(value.contentType, 'notification contentType');
      break;
    case 'void':
      assertExactFields(value, ['type']);
      break;
    case 'failure':
      assertExactFields(value, ['type', 'code', 'message', 'retryable']);
      validateIdentifier(value.code, 'notification failure code');
      if (
        typeof value.message !== 'string' ||
        typeof value.retryable !== 'boolean'
      )
        throw new TypeError('notification failure is invalid');
      break;
    default:
      throw new TypeError('notification result type is invalid');
  }
}

export function validateCodeInvocationIdentity(
  value: unknown,
): asserts value is CodeInvocationIdentity {
  assertObject(value, 'code invocation identity');
  assertExactFields(value, [
    'scope',
    'execution',
    'nodeId',
    'attempt',
    'invocationId',
    'idempotencyKey',
  ]);
  const identity = value as unknown as CodeInvocationIdentity;
  validateScope(identity.scope);
  validateExecution(identity.execution);
  validateIdentifier(identity.nodeId, 'nodeId');
  validatePositiveInteger(identity.attempt, 'attempt');
  validateIdentifier(identity.invocationId, 'invocationId');
  validateIdentifier(identity.idempotencyKey, 'idempotencyKey');
  if (identity.invocationId !== identity.idempotencyKey)
    throw new TypeError('invocationId and idempotencyKey must match');
  const expected = createCodeInvocationIdentity(
    identity.scope,
    identity.execution,
    identity.nodeId,
    identity.attempt,
  );
  if (expected.invocationId !== identity.invocationId)
    throw new TypeError('invocation identity digest does not match its fields');
}

export function validateCodeCommandBatch(
  value: unknown,
): asserts value is CodeCommandBatch {
  assertObject(value, 'code command batch');
  assertExactFields(value, [
    'baseCommandIndex',
    'commands',
    'boundaries',
    'versionDecisions',
    'progress',
    'observedCursor',
    'resultDigest',
  ]);
  const batch = value as unknown as CodeCommandBatch;
  validateNonNegativeInteger(batch.baseCommandIndex, 'baseCommandIndex');
  assertArray(batch.commands, 'commands');
  if (batch.commands.length > CODE_WORKER_LIMITS.maxCommands)
    throw new RangeError('commands exceeds the code worker limit');
  batch.commands.forEach((command, offset) => {
    validateCodeCommand(command);
    if (command.index !== batch.baseCommandIndex + offset)
      throw new TypeError('command indexes must be contiguous');
  });
  assertArray(batch.boundaries, 'boundaries');
  if (batch.boundaries.length > CODE_WORKER_LIMITS.maxBoundaries)
    throw new RangeError('boundaries exceeds the code worker limit');
  validateUniqueBoundaries(batch.boundaries);
  assertArray(batch.versionDecisions, 'versionDecisions');
  validateUniqueVersionDecisions(batch.versionDecisions);
  validateCodeProgress(batch.progress);
  validateNonNegativeInteger(batch.observedCursor, 'observedCursor');
  if (batch.observedCursor > batch.baseCommandIndex)
    throw new TypeError('observedCursor cannot be ahead of baseCommandIndex');
  validateDigest(batch.resultDigest, 'resultDigest');
  if (digestJson(toBatchDigestMaterial(batch)) !== batch.resultDigest)
    throw new TypeError(
      'code command batch digest does not match its contents',
    );
  if (
    new TextEncoder().encode(canonicalize(value)).byteLength >
    CODE_WORKER_LIMITS.maxBatchBytes
  )
    throw new RangeError('code command batch exceeds the byte limit');
}

function validateCodeCommand(value: unknown): asserts value is CodeCommand {
  assertObject(value, 'code command');
  assertExactFields(value, [
    'index',
    'name',
    'boundaryId',
    'payload',
    'requiredCapabilities',
  ]);
  const command = value as unknown as CodeCommand;
  validateNonNegativeInteger(command.index, 'command index');
  validateIdentifier(command.name, 'command name');
  if (command.boundaryId !== null)
    validateIdentifier(command.boundaryId, 'boundaryId');
  if (!isJsonValue(command.payload))
    throw new TypeError('command payload must be JSON');
  assertArray(command.requiredCapabilities, 'requiredCapabilities');
  if (command.requiredCapabilities.length > 64)
    throw new RangeError('too many capabilities');
  const sorted = [...command.requiredCapabilities].sort((left, right) =>
    compareUtf8(left, right),
  );
  if (
    sorted.some(
      (capability, index) => capability !== command.requiredCapabilities[index],
    )
  )
    throw new TypeError('requiredCapabilities must be sorted');
  command.requiredCapabilities.forEach((capability) => {
    validateIdentifier(capability, 'capability');
  });
}

function validateCodePayload(value: unknown): asserts value is CodePayload {
  assertObject(value, 'code payload');
  const payload = value as unknown as CodePayload;
  if (payload.kind === 'inline') {
    assertExactFields(payload, ['kind', 'bytes', 'contentType']);
    assertArray(payload.bytes, 'payload bytes');
    if (payload.bytes.length > CODE_WORKER_LIMITS.maxInlineBytes)
      throw new RangeError('inline payload exceeds the byte limit');
    payload.bytes.forEach((byte) => {
      if (!Number.isInteger(byte) || byte < 0 || byte > 255)
        throw new TypeError('payload bytes must be octets');
    });
    validateIdentifier(payload.contentType, 'contentType');
    return;
  }
  if (payload.kind === 'blob') {
    assertExactFields(payload, ['kind', 'reference']);
    assertObject(payload.reference, 'blob reference');
    return;
  }
  throw new TypeError('unknown code payload kind');
}

function decodeInlineJson(payload: CodePayload): JsonValue {
  validateCodePayload(payload);
  if (payload.kind !== 'inline')
    throw new TypeError('blob payload needs hydration');
  return JSON.parse(
    new TextDecoder().decode(new Uint8Array(payload.bytes)),
  ) as JsonValue;
}

function validateCodeProgress(value: unknown): asserts value is CodeProgress {
  assertObject(value, 'code progress');
  assertExactFields(value, [
    'state',
    'nextCommandIndex',
    'waitKey',
    'output',
    'error',
  ]);
  const progress = value as unknown as CodeProgress;
  if (!['running', 'suspended', 'completed'].includes(progress.state))
    throw new TypeError('unknown code progress state');
  validateNonNegativeInteger(progress.nextCommandIndex, 'nextCommandIndex');
  if (progress.waitKey !== null)
    validateIdentifier(progress.waitKey, 'waitKey');
  if (progress.state !== 'suspended' && progress.waitKey !== null)
    throw new TypeError('waitKey is only valid for suspended progress');
  if (progress.output !== null) validateCodePayload(progress.output);
  if (progress.error !== null) validateCodeWorkerError(progress.error);
  if (
    progress.state === 'completed' &&
    (progress.output === null) === (progress.error === null)
  )
    throw new TypeError(
      'completed progress requires exactly one output or error',
    );
}

function validateCodeWorkerError(
  value: unknown,
): asserts value is CodeWorkerError {
  assertObject(value, 'code worker error');
  assertExactFields(
    value,
    ['code', 'category', 'message', 'retryable', 'terminal'],
    ['details'],
  );
  const error = value as unknown as CodeWorkerError;
  validateIdentifier(error.code, 'error code');
  if (
    ![
      'retryable',
      'terminal',
      'cancelled',
      'deadline',
      'size',
      'digest',
      'stale_fence',
      'unavailable',
      'pausable',
      'invalid',
    ].includes(error.category)
  )
    throw new TypeError('unknown code worker error category');
  validateIdentifier(error.message, 'error message');
  if (new TextEncoder().encode(error.message).byteLength > 64 * 1024)
    throw new RangeError('error message exceeds the byte limit');
  const flags =
    error.category === 'retryable' || error.category === 'unavailable';
  if (error.retryable !== flags || error.terminal !== !flags)
    throw new TypeError('error flags do not match the category');
  if (error.details !== undefined) assertObject(error.details, 'error details');
  if (
    error.category === 'pausable' &&
    (error.code !== 'CODE_VERSION_UNSUPPORTED' || error.details === undefined)
  )
    throw new TypeError('pausable Code errors require version details');
}

function validateUniqueBoundaries(values: CodeBoundaryOutcome[]): void {
  const boundaryIds = new Set<string>();
  const invocationIds = new Set<string>();
  values.forEach((value) => {
    validateCodeBoundaryOutcome(value);
    if (
      boundaryIds.has(value.boundaryId) ||
      invocationIds.has(value.invocationId)
    )
      throw new TypeError('boundary outcomes must be unique');
    boundaryIds.add(value.boundaryId);
    invocationIds.add(value.invocationId);
  });
}

function validateUniqueVersionDecisions(values: CodeVersionDecision[]): void {
  const changeIds = new Set<string>();
  values.forEach((value) => {
    assertObject(value, 'Code version decision');
    assertExactFields(value, ['changeId', 'version', 'commandIndex']);
    const decision = value as unknown as CodeVersionDecision;
    if (
      decision.changeId.trim().length === 0 ||
      decision.changeId.trim() !== decision.changeId ||
      new TextEncoder().encode(decision.changeId).byteLength >
        CODE_WORKER_LIMITS.maxVersionChangeIdBytes
    )
      throw new TypeError(
        'Code version change ID must be 1–128 trimmed UTF-8 bytes',
      );
    validateU32(decision.version, 'version');
    validateU32(decision.commandIndex, 'commandIndex');
    if (changeIds.has(decision.changeId))
      throw new TypeError('Code version decisions must have unique change IDs');
    changeIds.add(decision.changeId);
  });
}

function validateU32(value: number, name: string): void {
  if (!Number.isInteger(value) || value < 0 || value > 0xffff_ffff)
    throw new TypeError(`${name} must be a u32`);
}

function validateCodeBoundaryOutcome(
  value: unknown,
): asserts value is CodeBoundaryOutcome {
  assertObject(value, 'boundary outcome');
  assertExactFields(value, [
    'boundaryId',
    'invocationId',
    'result',
    'error',
    'resultDigest',
  ]);
  const outcome = value as unknown as CodeBoundaryOutcome;
  validateIdentifier(outcome.boundaryId, 'boundaryId');
  validateIdentifier(outcome.invocationId, 'boundary invocationId');
  if ((outcome.result === null) === (outcome.error === null))
    throw new TypeError(
      'boundary outcome requires exactly one result or error',
    );
  if (outcome.result !== null) validateCodePayload(outcome.result);
  if (outcome.error !== null) validateCodeWorkerError(outcome.error);
  validateDigest(outcome.resultDigest, 'resultDigest');
  if (digestJson(toOutcomeDigestMaterial(outcome)) !== outcome.resultDigest)
    throw new TypeError('boundary result digest does not match its contents');
}

function validateScope(value: unknown): asserts value is CodeScope {
  assertObject(value, 'scope');
  assertExactFields(value, ['organizationId', 'projectId', 'environment']);
  const scope = value as unknown as CodeScope;
  validateIdentifier(scope.organizationId, 'organizationId');
  validateIdentifier(scope.projectId, 'projectId');
  validateIdentifier(scope.environment, 'environment');
}

function validateExecution(value: unknown): asserts value is CodeExecutionRef {
  assertObject(value, 'execution');
  assertExactFields(value, ['executionId', 'runId']);
  const execution = value as unknown as CodeExecutionRef;
  validateIdentifier(execution.executionId, 'executionId');
  validateIdentifier(execution.runId, 'runId');
}

function validateIdentifier(
  value: unknown,
  name: string,
): asserts value is string {
  if (typeof value !== 'string' || !IDENTIFIER_PATTERN.test(value))
    throw new TypeError(`${name} must be non-empty and trimmed`);
  if (
    new TextEncoder().encode(value).byteLength >
    CODE_WORKER_LIMITS.maxIdentifierBytes
  )
    throw new RangeError(`${name} exceeds the byte limit`);
}

function validateDigest(value: unknown, name: string): asserts value is string {
  if (typeof value !== 'string' || !DIGEST_PATTERN.test(value))
    throw new TypeError(`${name} must be sha256:<64 hex chars>`);
}

function validatePositiveInteger(
  value: unknown,
  name: string,
): asserts value is number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value <= 0)
    throw new TypeError(`${name} must be positive`);
}

function validateNonNegativeInteger(
  value: unknown,
  name: string,
): asserts value is number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0)
    throw new TypeError(`${name} must be non-negative`);
}

function assertObject(
  value: unknown,
  name: string,
): asserts value is JsonObject {
  if (!isJsonValue(value) || value === null || Array.isArray(value))
    throw new TypeError(`${name} must be an object`);
}

function assertArray(
  value: unknown,
  name: string,
): asserts value is JsonValue[] {
  if (!Array.isArray(value)) throw new TypeError(`${name} must be an array`);
}

function assertExactFields(
  value: JsonObject,
  expected: string[],
  optional: string[] = [],
): void {
  const actual = Object.keys(value).sort(compareUtf8);
  const fields = [...expected].sort(compareUtf8);
  const allowed = new Set([...expected, ...optional]);
  if (
    actual.length < fields.length ||
    actual.some((field) => !allowed.has(field))
  )
    throw new TypeError('object contains unknown or missing fields');
  if (fields.some((field) => !actual.includes(field)))
    throw new TypeError('object contains unknown or missing fields');
}

function toOutcomeDigestMaterial(
  outcome: Omit<CodeBoundaryOutcome, 'resultDigest'>,
): JsonObject {
  return {
    boundary_id: outcome.boundaryId,
    invocation_id: outcome.invocationId,
    result: outcome.result,
    error: outcome.error,
  } as unknown as JsonObject;
}

function toBatchDigestMaterial(
  batch: Omit<CodeCommandBatch, 'resultDigest'>,
): JsonObject {
  return {
    base_command_index: batch.baseCommandIndex,
    commands: batch.commands,
    boundaries: batch.boundaries,
    version_decisions: batch.versionDecisions,
    progress: batch.progress,
    observed_cursor: batch.observedCursor,
  } as unknown as JsonObject;
}

function compareUtf8(left: string, right: string): number {
  const leftBytes = new TextEncoder().encode(left);
  const rightBytes = new TextEncoder().encode(right);
  const length = Math.min(leftBytes.length, rightBytes.length);
  for (let index = 0; index < length; index += 1) {
    const difference = (leftBytes[index] ?? 0) - (rightBytes[index] ?? 0);
    if (difference !== 0) return difference;
  }
  return leftBytes.length - rightBytes.length;
}
