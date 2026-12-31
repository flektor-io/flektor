import {
  CodeContext,
  CodeVersionUnsupportedError,
  type CodeLogRecord,
} from '@flektor-io/code';
import {
  rustSchemaDiagnostics,
  type JsonObject,
  type JsonValue,
} from '@flektor-io/types';
import {
  codeInlineJson,
  createCodeCommandBatch,
  createCodeWorkerBoundaryAdapter,
  encodeCodeCommandBatch,
  validateCodeInvocationRequest,
  type CodeInvocationRequest,
  type CodeVersionDecision,
} from './code-worker.js';
import {
  ActivationCommandRecorder,
  PendingCodeCall,
} from './activation-command-recorder.js';

export type CodeWorkflowIdentity = {
  readonly id: string;
  readonly version: string;
};

export type CodeWorkflowCallback = (
  context: CodeContext,
  input: JsonValue,
) => JsonValue | Promise<JsonValue>;

export type CodeLogWriter = (
  record: CodeLogRecord,
  invocation: CodeInvocationRequest,
) => void | Promise<void>;

export class CodeActivationExecutor {
  constructor(private readonly writeLog?: CodeLogWriter) {}

  async execute(
    task: JsonObject,
    signal: AbortSignal,
    workflow: CodeWorkflowIdentity,
    registeredDigest: string | undefined,
    callback: CodeWorkflowCallback,
    inputSchema?: JsonObject,
  ): Promise<Uint8Array> {
    validateCodeInvocationRequest(task);
    const request = task as unknown as CodeInvocationRequest;
    if (request.entrypoint !== 'run' || request.language !== 'typescript')
      throw new TypeError('Unsupported Code workflow entrypoint or language');
    if (request.cancellationRequested || signal.aborted)
      throw new Error('Code invocation was cancelled');
    if (
      workflow.id !== request.workflowId ||
      workflow.version !== request.workflowVersion
    )
      throw new TypeError(
        'Code invocation does not match its registered workflow',
      );
    if (
      registeredDigest !== undefined &&
      registeredDigest !== request.manifestDigest
    )
      throw new TypeError('Workflow manifest digest does not match');

    const input = CodeActivationExecutor.decodeJson(request);
    if (inputSchema !== undefined) {
      const validation = rustSchemaDiagnostics(
        JSON.stringify(inputSchema),
        JSON.stringify(input),
        'input',
      );
      if (!validation.valid)
        throw new TypeError('Code workflow input does not match its schema');
    }
    const recorder = new ActivationCommandRecorder({
      replayCommands: request.replayCommands,
      invocationId: request.identity.invocationId,
      notifications: request.notifications,
    });
    const boundaries = createCodeWorkerBoundaryAdapter(
      request.identity,
      request.boundaryHistory,
      (name) => recorder.run(name),
    );
    const versionByChangeId = new Map(
      request.versionHistory.map((decision) => [decision.changeId, decision]),
    );
    const versionDecisions: CodeVersionDecision[] = [];
    const version = async (
      changeId: string,
      minSupported: number,
      maxSupported: number,
    ): Promise<number> => {
      let decision = versionByChangeId.get(changeId);
      if (decision === undefined) {
        const commandIndex = recorder.commandIndex();
        decision = {
          changeId,
          version:
            commandIndex < request.replayCommands.length
              ? minSupported
              : maxSupported,
          commandIndex,
        } satisfies CodeVersionDecision;
        versionByChangeId.set(changeId, decision);
        versionDecisions.push(decision);
      }
      if (decision.version < minSupported || decision.version > maxSupported)
        throw new CodeVersionUnsupportedError({
          changeId,
          journaled: decision.version,
          minSupported,
          maxSupported,
        });
      return decision.version;
    };
    const context = new CodeContext({
      adapter: {
        phase: () => (recorder.isReplaying() ? 'replaying' : 'executing'),
        log: (record) => this.writeLog?.(record, request),
        invocationId: () => request.identity.invocationId,
        now: () => request.now,
        version,
        run: (name) => recorder.run(name),
        boundary: (name, value, handler) =>
          boundaries.boundary(name, value, handler),
        sleep: (durationMs, name) => recorder.sleep(durationMs, name),
        stateSet: (key, value, contentType) =>
          recorder.record(key, value, contentType),
        stateClear: (key) => recorder.clear(key),
        send: (target, value, contentType, idempotencyKey) =>
          recorder.send(target, value, contentType, idempotencyKey),
        call: (target, value, contentType) =>
          recorder.call(target, value, contentType),
        promiseGet: (name) => recorder.promiseGet(name),
        promiseCreateAwakeable: (name, ttlMs) =>
          recorder.promiseCreateAwakeable(name, ttlMs),
        promiseComplete: (name, value) => recorder.promiseComplete(name, value),
      },
    });
    let output: JsonValue | undefined;
    let versionError: CodeVersionUnsupportedError | undefined;
    try {
      output = await callback(context, input);
    } catch (error) {
      if (error instanceof CodeVersionUnsupportedError) versionError = error;
      else if (!(error instanceof PendingCodeCall)) throw error;
    }
    const baseCommandIndex = request.replayCommands.length;
    recorder.validateReplayComplete();
    const progress =
      versionError !== undefined
        ? {
            state: 'completed' as const,
            nextCommandIndex:
              baseCommandIndex + recorder.recordedCommands().length,
            waitKey: null,
            output: null,
            error: {
              code: versionError.code,
              category: 'pausable' as const,
              message: versionError.message,
              retryable: false,
              terminal: true,
              details: versionError.details,
            },
          }
        : recorder.suspensionRequested()
          ? {
              state: 'suspended' as const,
              nextCommandIndex:
                baseCommandIndex + recorder.recordedCommands().length,
              waitKey: 'awaiting-completion',
              output: null,
              error: null,
            }
          : {
              state: 'completed' as const,
              nextCommandIndex:
                baseCommandIndex + recorder.recordedCommands().length,
              waitKey: null,
              output: codeInlineJson(
                CodeActivationExecutor.requireOutput(output),
              ),
              error: null,
            };
    return encodeCodeCommandBatch(
      createCodeCommandBatch(
        baseCommandIndex,
        [...recorder.recordedCommands()],
        [...boundaries.outcomes()],
        progress,
        request.observedCursor,
        versionDecisions,
      ),
    );
  }

  private static decodeJson(request: CodeInvocationRequest): JsonValue {
    if (request.input.kind !== 'inline')
      throw new TypeError(
        'Code worker does not support blob input without hydration',
      );
    const value: unknown = JSON.parse(
      new TextDecoder().decode(Uint8Array.from(request.input.bytes)),
    );
    if (!ActivationCommandRecorder.isJsonValue(value))
      throw new TypeError('Code input is not valid JSON');
    return value;
  }

  private static requireOutput(value: JsonValue | undefined): JsonValue {
    if (!ActivationCommandRecorder.isJsonValue(value))
      throw new TypeError('Code workflow returned a non-JSON value');
    return value;
  }
}
