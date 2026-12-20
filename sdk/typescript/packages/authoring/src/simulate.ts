import { Handler, TestSession } from '@flektor-io/sdk/testing';
import {
  compileDefinition,
  runToCompletion,
  type KernelJsonValue,
  type KernelStep,
} from '@flektor-io/kernel';
import { validateWorkflowDocument } from './validate.js';
import type {
  AuthoringDocument,
  JsonValue,
  SafeDiagnostic,
  SimulationFixture,
  SimulationResult,
} from './types.js';

export async function simulateWorkflowDocument(
  document: AuthoringDocument,
  fixture: SimulationFixture,
  context: {
    readonly allowedOperations: ReadonlySet<string>;
    readonly maxDocumentBytes: number;
    readonly maxNodes: number;
  },
): Promise<SimulationResult> {
  const validation = await validateWorkflowDocument(document, 'V3', context);
  if (!validation.valid)
    return {
      valid: false,
      engine: 'none',
      diagnostics: validation.diagnostics,
    };

  const kernelResult = await trySimulateWithKernel(document, fixture);
  if (kernelResult !== undefined) return kernelResult;

  let session: TestSession | undefined;
  try {
    const handlers = Object.fromEntries(
      Object.entries(fixture.handlers ?? {}).map(([name, replies]) => [
        name,
        Handler.sequence(
          replies.map((reply) =>
            reply.kind === 'output'
              ? Handler.output(reply.value)
              : Handler.fail(safeFailureCode(reply.code)),
          ),
        ),
      ]),
    );
    session = await TestSession.start({
      handlers,
      signal: AbortSignal.timeout(10_000),
    });
    const registration = await session.register(document);
    const execution = await session.start(registration, fixture.input ?? {});
    await session.runUntilIdle();
    for (const event of (fixture.events ?? []).slice(0, 32))
      await session.publishEvent(
        execution,
        event.name,
        event.correlationId,
        event.payload,
      );
    if ((fixture.events?.length ?? 0) > 0) await session.runUntilIdle();
    let clockAdvances = 0;
    const maxClockAdvances = Math.min(
      Math.max(fixture.maxClockAdvances ?? 0, 0),
      32,
    );
    while (
      session.clock.pendingTimers > 0 &&
      clockAdvances < maxClockAdvances
    ) {
      await session.clock.advanceToNextTimer();
      await session.runUntilIdle();
      clockAdvances += 1;
    }
    const result = await execution.result();
    const hasExpectation =
      fixture.expectedOutput !== undefined ||
      fixture.expectedStatus !== undefined;
    const outputMatches =
      fixture.expectedOutput === undefined ||
      stableJson(result.output) === stableJson(fixture.expectedOutput);
    const statusMatches =
      fixture.expectedStatus === undefined ||
      safeStatus(result.status) === safeStatus(fixture.expectedStatus);
    const trace = summarizeTrace(result.trace);
    return {
      valid: true,
      engine: 'testSession',
      status: safeStatus(result.status),
      ...(result.output === undefined
        ? {}
        : {
            output: {
              type: valueType(result.output),
              bytes: byteLength(result.output),
            },
          }),
      trace,
      ...(!hasExpectation
        ? {}
        : { expectationPassed: outputMatches && statusMatches }),
      diagnostics: [],
    };
  } catch {
    const diagnostics: SafeDiagnostic[] = [
      {
        code: 'simulation_failed',
        path: '/',
        severity: 'error',
        docs: 'simulate',
      },
    ];
    return { valid: false, engine: 'testSession', diagnostics };
  } finally {
    await session?.close().catch(() => undefined);
  }
}

type KernelSimulationApi = {
  compileDefinition: typeof compileDefinition;
  runToCompletion: typeof runToCompletion;
};

/** Runs pure kernel-profile simulations; returns undefined when TestSession is required. */
export async function trySimulateWithKernel(
  document: AuthoringDocument,
  fixture: SimulationFixture,
  kernel: KernelSimulationApi = { compileDefinition, runToCompletion },
): Promise<SimulationResult | undefined> {
  let definition: Awaited<ReturnType<typeof compileDefinition>> | undefined;
  try {
    definition = await kernel.compileDefinition(document, { operators: [] });
    if (definition.requiredOperations.length > 0) return undefined;
    const result = await kernel.runToCompletion(
      definition,
      (fixture.input ?? {}) as KernelJsonValue,
      {
        executionId: 'authoring-simulation',
        now: new Date('2000-01-01T00:00:00.000Z'),
      },
    );
    return summarizeKernelResult(result, fixture);
  } catch (error) {
    if (isKernelProfileMiss(error) || isMissingGeneratedKernel(error))
      return undefined;
    return {
      valid: false,
      engine: 'kernel',
      diagnostics: [
        {
          code: 'simulation_failed',
          path: '/',
          severity: 'error',
          docs: 'simulate',
        },
      ],
    };
  } finally {
    definition?.dispose();
  }
}

function summarizeKernelResult(
  result: KernelStep,
  fixture: SimulationFixture,
): SimulationResult {
  const status = result.type === 'completed' ? result.status : result.type;
  const output = result.type === 'completed' ? result.output : undefined;
  const hasExpectation =
    fixture.expectedOutput !== undefined ||
    fixture.expectedStatus !== undefined;
  const outputMatches =
    fixture.expectedOutput === undefined ||
    stableJson(output) === stableJson(fixture.expectedOutput);
  const statusMatches =
    fixture.expectedStatus === undefined ||
    safeStatus(status) === safeStatus(fixture.expectedStatus);
  const safeOutput = output as JsonValue | undefined;
  return {
    valid: true,
    engine: 'kernel',
    status: safeStatus(status),
    ...(safeOutput === undefined
      ? {}
      : {
          output: {
            type: valueType(safeOutput),
            bytes: byteLength(safeOutput),
          },
        }),
    ...(!hasExpectation
      ? {}
      : { expectationPassed: outputMatches && statusMatches }),
    diagnostics: [],
  };
}

function isKernelProfileMiss(error: unknown): boolean {
  return (
    isRecord(error) &&
    typeof error.code === 'string' &&
    error.code === 'FLEKTOR.KERNEL.UNSUPPORTED_FEATURE'
  );
}

function isMissingGeneratedKernel(error: unknown): boolean {
  return (
    isRecord(error) &&
    typeof error.code === 'string' &&
    (error.code === 'ERR_MODULE_NOT_FOUND' || error.code === 'MODULE_NOT_FOUND')
  );
}

function summarizeTrace(trace: JsonValue): {
  eventCount: number;
  statuses: string[];
} {
  const events = Array.isArray(trace)
    ? trace
    : isRecord(trace) && Array.isArray(trace.events)
      ? trace.events
      : [];
  const statuses = new Set<string>();
  for (const event of events) {
    if (isRecord(event) && typeof event.status === 'string')
      statuses.add(safeStatus(event.status));
    else if (isRecord(event) && typeof event.kind === 'string')
      statuses.add(safeStatus(event.kind));
  }
  return {
    eventCount: Math.min(events.length, 10_000),
    statuses: [...statuses].sort().slice(0, 16),
  };
}

function stableJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(stableJson).join(',')}]`;
  if (isRecord(value))
    return `{${Object.keys(value)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${stableJson(value[key])}`)
      .join(',')}}`;
  return JSON.stringify(value);
}

function byteLength(value: JsonValue): number {
  return new TextEncoder().encode(JSON.stringify(value)).byteLength;
}

function valueType(value: JsonValue): string {
  if (value === null) return 'null';
  if (Array.isArray(value)) return 'array';
  return typeof value;
}

function safeStatus(value: string): string {
  const normalized = value.toUpperCase();
  return /^[A-Z][A-Z0-9_]{0,63}$/.test(normalized) ? normalized : 'UNKNOWN';
}

function safeFailureCode(value: string): string {
  return /^[A-Z][A-Z0-9_]{0,63}$/.test(value) ? value : 'MOCK_FAILURE';
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}
