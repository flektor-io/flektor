import type {
  DefinedHostOperator,
  HostOperatorContext,
  HostOperatorLogger,
  HostOperatorDescriptor,
} from '@flektor-io/core';
import {
  HostOperatorError,
  hostOperatorFailure,
  thrownHostOperatorFailure,
} from '@flektor-io/core';
import type { KernelWasmFunctionSet } from './bindings.js';
import { isJsonValue, isRecord, jsonByteLength, toIsoTime } from './codec.js';
import type {
  KernelCallResult,
  KernelFunctionSet,
  KernelJsonValue,
  KernelPendingCall,
  KernelRunOptions,
  StandaloneEnvironment,
} from './types.js';

const discard = async (): Promise<void> => {};
const discardingLogger: HostOperatorLogger = {
  debug: discard,
  info: discard,
  warn: discard,
  error: discard,
};

export function standaloneEnvironmentValue(
  environment: StandaloneEnvironment,
): object {
  return {
    event: environment.event ?? null,
    context: environment.context ?? null,
    variables: environment.variables ?? {},
    consts: environment.consts ?? {},
    now:
      environment.now instanceof Date
        ? toIsoTime(environment.now)
        : (environment.now ?? null),
  };
}

export function wasmFunctionSet(
  functions: KernelFunctionSet = {},
): KernelWasmFunctionSet {
  return Object.fromEntries(
    Object.entries(functions).map(([name, registration]) => [
      name,
      {
        version: registration.version,
        args: registration.args,
        fn: (...args: unknown[]) => {
          const result = registration.fn(...(args as KernelJsonValue[]));
          if (result instanceof Promise) return result;
          if (!isJsonValue(result)) {
            const error = new Error(
              'kernel expression functions must return a JSON value',
            ) as Error & { code: string };
            error.code = 'FLEKTOR.KERNEL.FUNCTION_RESULT_INVALID';
            throw error;
          }
          return result;
        },
      },
    ]),
  );
}

export async function invokeOperator(
  operator: DefinedHostOperator,
  call: KernelPendingCall,
  options: KernelRunOptions,
  signal: AbortSignal,
  currentTime: Date,
  activeOperations: Map<string, number>,
): Promise<KernelCallResult> {
  if (signal.aborted)
    return failure(
      'APP.HOST_OPERATOR.CANCELLED',
      `${operator.kind} was cancelled`,
    );
  const active = activeOperations.get(operator.kind) ?? 0;
  if (active >= operator.concurrency)
    return failure(
      'APP.HOST_OPERATOR.BUSY',
      `${operator.kind} is already running ${operator.concurrency} calls`,
      true,
    );
  if (jsonByteLength(call.input) > operator.maxInputBytes)
    return failure(
      'APP.HOST_OPERATOR.INPUT_TOO_LARGE',
      `${operator.kind} input exceeds ${operator.maxInputBytes} bytes`,
    );
  activeOperations.set(operator.kind, active + 1);
  const timeout = new AbortController();
  let timedOut = false;
  const timer = setTimeout(() => {
    timedOut = true;
    timeout.abort();
  }, operator.timeoutMs);
  const onAbort = (): void => timeout.abort();
  signal.addEventListener('abort', onAbort, { once: true });
  if (signal.aborted) timeout.abort();
  const operationSignal = timeout.signal;
  let abortListener: (() => void) | undefined;
  try {
    const invocationId = call.callId;
    const secretHandles = [...(options.secretHandles?.(call) ?? [])];
    const context: HostOperatorContext = {
      executionId: call.executionId,
      invocationId,
      nodeId: call.nodeId,
      attempt: call.attempt,
      effectKey: call.callId,
      deadlineAt: currentTime.getTime() + operator.timeoutMs,
      signal: operationSignal,
      secretHandles,
      logger: discardingLogger,
      async resolveSecret(handle) {
        if (!secretHandles.includes(handle))
          throw new HostOperatorError(
            'APP.HOST_OPERATOR.SECRET_UNAUTHORIZED',
            `the node does not declare the secret ${handle}`,
          );
        if (options.secretResolver === undefined)
          throw new HostOperatorError(
            'APP.HOST_OPERATOR.SECRET_UNAVAILABLE',
            'the run has no secret resolver',
          );
        return options.secretResolver(handle, {
          executionId: call.executionId,
          invocationId,
          signal: operationSignal,
        });
      },
    };
    const aborted = new Promise<never>((_resolve, reject) => {
      abortListener = () =>
        reject(
          new HostOperatorError(
            timedOut
              ? 'APP.HOST_OPERATOR.TIMEOUT'
              : 'APP.HOST_OPERATOR.CANCELLED',
            timedOut
              ? `${operator.kind} did not finish in ${operator.timeoutMs} ms`
              : `${operator.kind} was cancelled`,
            { retryable: timedOut },
          ),
        );
      if (operationSignal.aborted) abortListener();
      else
        operationSignal.addEventListener('abort', abortListener, {
          once: true,
        });
    });
    const output = await Promise.race([
      Promise.resolve().then(() => operator.run(call.input, context)),
      aborted,
    ]);
    if (!isJsonValue(output) || !isRecord(output))
      return failure(
        'APP.HOST_OPERATOR.OUTPUT_INVALID',
        `${operator.kind} must return a JSON object`,
      );
    if (jsonByteLength(output) > operator.maxOutputBytes)
      return failure(
        'APP.HOST_OPERATOR.OUTPUT_TOO_LARGE',
        `${operator.kind} output exceeds ${operator.maxOutputBytes} bytes`,
      );
    return { status: 'success', value: output };
  } catch (error) {
    return { status: 'failure', ...thrownHostOperatorFailure(error) };
  } finally {
    clearTimeout(timer);
    signal.removeEventListener('abort', onAbort);
    if (abortListener !== undefined)
      operationSignal.removeEventListener('abort', abortListener);
    activeOperations.set(
      operator.kind,
      Math.max(0, (activeOperations.get(operator.kind) ?? 1) - 1),
    );
  }
}

export function failure(
  code: string,
  message: string,
  retryable = false,
): KernelCallResult {
  return {
    status: 'failure',
    ...hostOperatorFailure(code, message, retryable),
  };
}

export function toKernelDescriptor(
  operator: HostOperatorDescriptor,
): Record<string, unknown> {
  const version = operator.version.split('.').map(Number);
  return {
    kind: operator.kind,
    schemaVersion:
      (version[0] ?? 0) * 1_000_000 +
      (version[1] ?? 0) * 1_000 +
      (version[2] ?? 0),
    label: operator.summary,
    description: operator.summary,
    category: 'application',
    icon: 'application',
    configSchema: operator.inputSchema,
    outputSchema: operator.outputSchema,
    graphRules: {
      role: 'task',
      inputs: { min: 1, max: 50 },
      outputs: { succeeded: { max: 50 }, failed: { max: 50 } },
      allowedSources: ['*'],
      allowedTargets: ['*'],
      allowedEdgeKinds: ['trigger'],
      canBeStart: false,
      canBeTerminal: false,
    },
    capabilities: [],
    requiredPorts: [],
    requiredAssets: [],
    effect: { class: operator.effect },
    effectVariants: {},
  };
}
