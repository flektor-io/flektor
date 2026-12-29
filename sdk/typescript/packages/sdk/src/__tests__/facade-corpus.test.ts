import { expect, test } from 'bun:test';
import { FlektorError, WorkflowRef } from '@flektor-io/core';
import { defineCodeWorkflow } from '@flektor-io/code';
import { Buffer } from 'node:buffer';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { Workflow } from '../authoring.js';
import { normalizeExecutionStatus } from '../execution-status.generated.js';
import type { ScheduleSpec } from '../schedules.js';
import type { BatchAction, ScheduleTarget, Scope } from '@flektor-io/client';
import type {
  ExecutionHandle,
  ExecutionResult,
  FlektorConnection,
  StartExecutionRequest,
  Worker,
  WorkflowDefinition,
  WorkflowRegistration,
} from '../runtime-api.js';
import { Flektor } from '../session.js';
import { SessionRuntimeFactory } from '../runtime-api.js';

type FacadeCase = {
  readonly id: string;
  readonly operation: string;
  readonly input: Record<string, unknown>;
  readonly expectedCalls: Array<{
    method: string;
    request: Record<string, unknown>;
  }>;
  readonly injectedResponses: Array<{
    for: string;
    status?: number;
    response?: Record<string, unknown>;
    error?: Record<string, unknown>;
  }>;
  readonly expected: {
    projection?: Record<string, unknown>;
    error?: Record<string, unknown>;
  };
  readonly consumers: string[];
};

class FacadeCorpusWorker {
  readonly calls: Array<{ method: string; request: unknown }> = [];
  private readonly responses: FacadeCase['injectedResponses'];
  private scope: Scope = {
    organization: 'test-org',
    project: 'default',
    environment: 'default',
  };

  constructor(readonly testCase: FacadeCase) {
    this.responses = [...testCase.injectedResponses];
  }

  async open(): Promise<Flektor> {
    const original = SessionRuntimeFactory.connectRemote;
    SessionRuntimeFactory.connectRemote = async (
      _connection: FlektorConnection,
    ) => this.asWorker();
    try {
      return await Flektor.connect({
        scope: {
          organization: 'test-org',
          project: 'test-project',
          environment: 'test',
        },
        endpoint: 'http://facade-corpus.invalid',
      });
    } finally {
      SessionRuntimeFactory.connectRemote = original;
    }
  }

  async register(
    definition: WorkflowDefinition,
  ): Promise<WorkflowRegistration> {
    const isCode =
      typeof definition === 'object' &&
      definition !== null &&
      'manifest' in definition;
    const document =
      definition instanceof Workflow ? definition.toJSON() : definition;
    const workflow = (document as { workflow?: { id?: string } }).workflow;
    const workflowId = isCode
      ? (definition as { id: string }).id
      : (workflow?.id ?? (definition as { id?: string }).id ?? '');
    const workflowVersion = isCode
      ? (definition as { version: string }).version
      : '1.0.0';
    this.calls.push({
      method: isCode
        ? '/flektor.code.v1.CodeService/RegisterWorkflow'
        : '/flektor.control.v1.ControlService/RegisterGraphWorkflow',
      request: { workflowId, workflowVersion },
    });
    const response = this.response(this.calls.at(-1)?.method ?? '');
    return {
      workflowId: String(response.workflowId ?? workflowId),
      workflowVersion: String(response.workflowVersion ?? workflowVersion),
      reference: WorkflowRef.version(workflowId, workflowVersion),
      digest: String(response.digest ?? ''),
      status: String(response.status ?? 'registered'),
      duplicate: Boolean(response.duplicate),
      outcome: String(response.outcome ?? 'Created'),
    };
  }

  async start(request: StartExecutionRequest): Promise<ExecutionHandle> {
    const target = request.workflow as WorkflowRef | string;
    const reference =
      typeof target === 'string'
        ? { workflowId: target }
        : (target as unknown as {
            workflowId: string;
            version?: string;
            namespace?: string;
            environment?: string;
          });
    const executionId = request.executionId ?? '';
    const runId = request.runId ?? '';
    const protocolRequest = {
      workflowId: reference.workflowId,
      ...(reference.version === undefined
        ? {}
        : { workflowVersion: reference.version }),
      scope: request.scope,
      input: request.input,
      featureDecisionSnapshot: request.featureDecisionSnapshot,
      ...(request.requestId === undefined
        ? {}
        : { requestId: request.requestId }),
      ...(request.idempotencyKey === undefined
        ? {}
        : { idempotencyKey: request.idempotencyKey }),
      executionId,
      runId,
    };
    const method = '/flektor.control.v1.ControlService/StartExecution';
    this.calls.push({ method, request: protocolRequest });
    const response = this.response(method);
    const execution = response.execution as
      | { executionId?: unknown }
      | undefined;
    const resolvedExecutionId = String(execution?.executionId ?? '');
    if (!resolvedExecutionId)
      throw new FlektorError(
        'EXECUTION_ID_MISSING',
        'Engine response omitted execution id',
      );
    return {
      executionId: resolvedExecutionId,
      result: async () => this.executionResult(executionId, runId),
      close: async () => undefined,
    } as ExecutionHandle;
  }

  async controlReceipt(
    execution: { executionId: string; runId?: string },
    commandId: string,
    scope?: { organization: string; project: string; environment: string },
  ) {
    const method = '/flektor.control.v1.ControlService/GetControlReceipt';
    this.calls.push({ method, request: { scope, execution, commandId } });
    return this.response(method);
  }

  async info(scope: {
    organization: string;
    project: string;
    environment: string;
  }) {
    const method = '/flektor.control.v1.ControlService/GetInfo';
    this.calls.push({ method, request: { scope } });
    return this.response(method);
  }

  async planMigration(request: Parameters<Worker['planMigration']>[0]) {
    const method = '/flektor.control.v1.ControlService/PlanMigration';
    this.calls.push({
      method,
      request: {
        ...request,
        scope: request.scope ?? this.scope,
      },
    });
    return this.response(method) as ReturnType<
      Worker['planMigration']
    > extends Promise<infer T>
      ? T
      : never;
  }

  async applyMigration(request: Parameters<Worker['applyMigration']>[0]) {
    const method = '/flektor.control.v1.ControlService/ApplyMigration';
    this.calls.push({
      method,
      request: {
        ...request,
        scope: request.scope ?? this.scope,
      },
    });
    return this.response(method) as ReturnType<
      Worker['applyMigration']
    > extends Promise<infer T>
      ? T
      : never;
  }

  async getMigrationReceipt(
    request: Parameters<Worker['getMigrationReceipt']>[0],
  ) {
    const method = '/flektor.control.v1.ControlService/GetMigrationReceipt';
    this.calls.push({
      method,
      request: {
        ...request,
        scope: request.scope ?? this.scope,
      },
    });
    return this.response(method) as ReturnType<
      Worker['getMigrationReceipt']
    > extends Promise<infer T>
      ? T
      : never;
  }

  private batchOperationCall(
    methodName: string,
    request: unknown,
  ): Record<string, unknown> {
    const method = `/flektor.control.v1.ControlService/${methodName}`;
    const payload = request as Record<string, unknown>;
    this.calls.push({
      method,
      request: {
        ...payload,
        scope: payload.scope ?? this.scope,
      },
    });
    return this.response(method);
  }

  async signal(
    execution: Parameters<Worker['signal']>[0],
    name: string,
    payload: Parameters<Worker['signal']>[2],
    options: Parameters<Worker['signal']>[3],
  ) {
    const method = '/flektor.control.v1.ControlService/SendSignal';
    this.calls.push({
      method,
      request: {
        scope: this.scope,
        execution,
        idempotencyKey: options?.idempotencyKey,
        name,
        payload: Buffer.from(JSON.stringify(payload)).toString('base64'),
        contentType: 'application/json',
      },
    });
    const idempotencyKey = options?.idempotencyKey ?? '';
    const response = this.response(method);
    return {
      ...response,
      idempotencyKey,
      sequence: BigInt(String(response.sequence ?? 0)),
      revision: BigInt(String(response.revision ?? 0)),
    };
  }

  async query(
    execution: Parameters<Worker['query']>[0],
    name: string,
    payload: Parameters<Worker['query']>[2],
    _options: Parameters<Worker['query']>[3],
  ) {
    const method = '/flektor.control.v1.ControlService/QueryExecution';
    this.calls.push({
      method,
      request: {
        scope: this.scope,
        execution,
        operation: name,
        payload: Buffer.from(JSON.stringify(payload)).toString('base64'),
        contentType: 'application/json',
      },
    });
    const response = this.response(method);
    const encoded = response.payload;
    return {
      ...response,
      payload: JSON.parse(
        Buffer.from(String(encoded ?? ''), 'base64').toString('utf8'),
      ),
      observedRevision: BigInt(String(response.observedRevision ?? 0)),
      consistency:
        Number(response.consistency) === 1
          ? 'snapshot_committed'
          : 'unspecified',
    };
  }

  async update(
    execution: Parameters<Worker['update']>[0],
    name: string,
    payload: Parameters<Worker['update']>[2],
    options: Parameters<Worker['update']>[3],
  ) {
    const method = '/flektor.control.v1.ControlService/SubmitUpdate';
    this.calls.push({
      method,
      request: {
        scope: this.scope,
        execution,
        idempotencyKey: options?.idempotencyKey,
        operation: name,
        payload: Buffer.from(JSON.stringify(payload)).toString('base64'),
        contentType: 'application/json',
      },
    });
    const idempotencyKey = options?.idempotencyKey ?? '';
    const response = this.response(method);
    return {
      ...response,
      idempotencyKey,
      state: this.updateState(response.state),
      revision: BigInt(String(response.revision ?? 0)),
    };
  }

  async updateResult(
    execution: Parameters<Worker['updateResult']>[0],
    updateId: string,
    _options: Parameters<Worker['updateResult']>[2],
  ) {
    const method = '/flektor.control.v1.ControlService/GetUpdateResult';
    this.calls.push({
      method,
      request: { scope: this.scope, execution, updateId },
    });
    const response = this.response(method);
    const encoded = response.payload;
    return {
      ...response,
      state: this.updateState(response.state),
      ...(typeof encoded === 'string' && encoded.length > 0
        ? {
            output: JSON.parse(Buffer.from(encoded, 'base64').toString('utf8')),
          }
        : {}),
    };
  }

  async publishEvent(options: Record<string, unknown>) {
    const method = '/flektor.control.v1.ControlService/PublishEvent';
    this.calls.push({ method, request: options });
    return this.response(method);
  }

  async effectiveConfig(scope?: {
    organization: string;
    project: string;
    environment: string;
  }) {
    const method = '/flektor.control.v1.ControlService/GetEffectiveConfig';
    this.calls.push({
      method,
      request: { scope: scope ?? this.scope },
    });
    return this.response(method);
  }

  async hostStatus(scope?: {
    organization: string;
    project: string;
    environment: string;
  }) {
    const method = '/flektor.control.v1.ControlService/GetHostStatus';
    this.calls.push({
      method,
      request: { scope: scope ?? this.scope },
    });
    return this.response(method);
  }

  async startNodeTest(options: Record<string, unknown>) {
    const method = '/flektor.control.v1.ControlService/StartNodeTest';
    this.calls.push({ method, request: options });
    return this.response(method);
  }

  async exportReplay(
    execution: { executionId: string; runId?: string },
    scope?: { organization: string; project: string; environment: string },
  ) {
    const method = '/flektor.control.v1.ControlService/ExportReplay';
    this.calls.push({ method, request: { scope, execution } });
    return this.response(method);
  }

  async timeline(query: Record<string, unknown>) {
    const method = '/flektor.control.v1.ControlService/ListTimeline';
    this.calls.push({ method, request: query });
    return this.response(method);
  }

  async searchExecutions(
    query: NonNullable<Parameters<NonNullable<Worker['searchExecutions']>>[0]>,
  ): Promise<Awaited<ReturnType<NonNullable<Worker['searchExecutions']>>>> {
    const method = '/flektor.control.v1.ControlService/QueryExecutions';
    this.calls.push({
      method,
      request: {
        ...query,
        scope: query.scope ?? this.scope,
      },
    });
    return this.response(method) as unknown as Awaited<
      ReturnType<NonNullable<Worker['searchExecutions']>>
    >;
  }

  async countExecutions(
    query: NonNullable<Parameters<NonNullable<Worker['countExecutions']>>[0]>,
  ): Promise<Awaited<ReturnType<NonNullable<Worker['countExecutions']>>>> {
    const method = '/flektor.control.v1.ControlService/CountExecutions';
    this.calls.push({
      method,
      request: {
        ...query,
        scope: query.scope ?? this.scope,
      },
    });
    return this.response(method) as unknown as Awaited<
      ReturnType<NonNullable<Worker['countExecutions']>>
    >;
  }

  async negotiate(required: readonly string[] = []) {
    const method = '/flektor.engine.v1.EngineService/Negotiate';
    this.calls.push({ method, request: {} });
    const response = this.response(method);
    const capabilities = response.capabilities as string[] | undefined;
    const missing = required.some(
      (capability) => !capabilities?.includes(capability),
    );
    if (missing)
      throw new FlektorError(
        'CONTRACT_INCOMPATIBLE',
        'Required engine capability is unavailable',
      );
    return response;
  }

  async close(): Promise<void> {}

  private executionResult(executionId: string, runId: string): ExecutionResult {
    const method = '/flektor.control.v1.ControlService/TakeExecutionResult';
    this.calls.push({
      method,
      request: { execution: { executionId, runId }, scope: this.scope },
    });
    const response = this.response(method);
    const status = String(response.status ?? '').toLowerCase();
    if (status === 'succeeded' || status === 'completed') {
      const output = response.resultJson
        ? JSON.parse(
            Buffer.from(String(response.resultJson), 'base64').toString('utf8'),
          )
        : response.result;
      return {
        executionId,
        runId,
        workflowId: '',
        workflowVersion: '',
        status: normalizeExecutionStatus(status),
        requestId: '',
        idempotencyKey: '',
        output,
      };
    }
    const envelope = response.errorEnvelopeJson
      ? (JSON.parse(
          Buffer.from(String(response.errorEnvelopeJson), 'base64').toString(
            'utf8',
          ),
        ) as Record<string, unknown>)
      : {};
    return {
      executionId,
      runId,
      workflowId: '',
      workflowVersion: '',
      status: normalizeExecutionStatus(status),
      requestId: '',
      idempotencyKey: '',
      error: {
        code: String(envelope.code ?? ''),
        scope: String(envelope.scope ?? ''),
      } as NonNullable<ExecutionResult['error']>,
    };
  }

  private response(method: string): Record<string, unknown> {
    const index = this.responses.findIndex(
      (item) => item.for.replace(/^\//, '') === method.replace(/^\//, ''),
    );
    if (index < 0) return {};
    const injected = this.responses.splice(index, 1)[0];
    if (injected?.error) {
      throw FlektorError.fromEnvelope(injected.error, {
        ...(injected.status === undefined
          ? {}
          : { transportStatus: injected.status }),
      });
    }
    return injected?.response ?? {};
  }

  private schedule(
    method: string,
    request: Record<string, unknown>,
  ): Record<string, unknown> {
    const normalized: Record<string, unknown> = {
      scope: this.scope,
      ...request,
    };
    const spec = normalized.specJson;
    if (spec instanceof Uint8Array)
      normalized.specJson = Buffer.from(spec).toString('base64');
    const path = `/flektor.control.v1.ControlService/${method}`;
    this.calls.push({ method: path, request: normalized });
    return this.response(path);
  }

  private updateState(value: unknown): string {
    if (typeof value === 'number')
      return (
        ['unspecified', 'accepted', 'completed', 'failed', 'rejected'][value] ??
        'unspecified'
      );
    return String(value ?? '')
      .toLowerCase()
      .replace(/^update_state_/, '');
  }

  private asWorker(scope: Scope = this.scope): Worker {
    this.scope = scope;
    const worker = {
      withScope: (nextScope: Scope) => this.asWorker(nextScope),
      register: (definition: WorkflowDefinition) => this.register(definition),
      createSchedule: (request: Parameters<Worker['createSchedule']>[0]) =>
        Promise.resolve(
          this.schedule(
            'CreateSchedule',
            request as unknown as Record<string, unknown>,
          ),
        ) as ReturnType<Worker['createSchedule']>,
      getSchedule: (request: Parameters<Worker['getSchedule']>[0]) =>
        Promise.resolve(
          this.schedule(
            'GetSchedule',
            request as unknown as Record<string, unknown>,
          ),
        ) as ReturnType<Worker['getSchedule']>,
      listSchedules: (request: Parameters<Worker['listSchedules']>[0]) =>
        Promise.resolve(
          this.schedule(
            'ListSchedules',
            request as unknown as Record<string, unknown>,
          ),
        ) as ReturnType<Worker['listSchedules']>,
      updateSchedule: (request: Parameters<Worker['updateSchedule']>[0]) =>
        Promise.resolve(
          this.schedule(
            'UpdateSchedule',
            request as unknown as Record<string, unknown>,
          ),
        ) as ReturnType<Worker['updateSchedule']>,
      pauseSchedule: (request: Parameters<Worker['pauseSchedule']>[0]) =>
        Promise.resolve(
          this.schedule(
            'PauseSchedule',
            request as unknown as Record<string, unknown>,
          ),
        ) as ReturnType<Worker['pauseSchedule']>,
      resumeSchedule: (request: Parameters<Worker['resumeSchedule']>[0]) =>
        Promise.resolve(
          this.schedule(
            'ResumeSchedule',
            request as unknown as Record<string, unknown>,
          ),
        ) as ReturnType<Worker['resumeSchedule']>,
      deleteSchedule: (request: Parameters<Worker['deleteSchedule']>[0]) =>
        Promise.resolve(
          this.schedule(
            'DeleteSchedule',
            request as unknown as Record<string, unknown>,
          ),
        ) as ReturnType<Worker['deleteSchedule']>,
      triggerSchedule: (request: Parameters<Worker['triggerSchedule']>[0]) =>
        Promise.resolve(
          this.schedule(
            'TriggerSchedule',
            request as unknown as Record<string, unknown>,
          ),
        ) as ReturnType<Worker['triggerSchedule']>,
      backfillSchedule: (request: Parameters<Worker['backfillSchedule']>[0]) =>
        Promise.resolve(
          this.schedule(
            'BackfillSchedule',
            request as unknown as Record<string, unknown>,
          ),
        ) as ReturnType<Worker['backfillSchedule']>,
      start: (request: StartExecutionRequest) => this.start(request),
      controlReceipt: (
        execution: Parameters<Worker['controlReceipt']>[0],
        commandId: Parameters<Worker['controlReceipt']>[1],
        scope: Parameters<Worker['controlReceipt']>[2],
      ) => this.controlReceipt(execution, commandId, scope),
      info: (scope: Parameters<Worker['info']>[0]) =>
        this.info(scope ?? this.scope),
      planMigration: (request: Parameters<Worker['planMigration']>[0]) =>
        this.planMigration(request),
      applyMigration: (request: Parameters<Worker['applyMigration']>[0]) =>
        this.applyMigration(request),
      getMigrationReceipt: (
        request: Parameters<Worker['getMigrationReceipt']>[0],
      ) => this.getMigrationReceipt(request),
      previewBatch: (request: Parameters<Worker['previewBatch']>[0]) =>
        this.batchOperationCall('PreviewBatch', request),
      applyBatch: (request: Parameters<Worker['applyBatch']>[0]) =>
        this.batchOperationCall('ApplyBatch', request),
      getBatch: (request: Parameters<Worker['getBatch']>[0]) =>
        this.batchOperationCall('GetBatch', request),
      pauseBatch: (request: Parameters<Worker['pauseBatch']>[0]) =>
        this.batchOperationCall('PauseBatch', request),
      resumeBatch: (request: Parameters<Worker['resumeBatch']>[0]) =>
        this.batchOperationCall('ResumeBatch', request),
      cancelBatch: (request: Parameters<Worker['cancelBatch']>[0]) =>
        this.batchOperationCall('CancelBatch', request),
      signal: (
        execution: Parameters<Worker['signal']>[0],
        name: Parameters<Worker['signal']>[1],
        payload: Parameters<Worker['signal']>[2],
        options: Parameters<Worker['signal']>[3],
      ) => this.signal(execution, name, payload, options),
      query: (
        execution: Parameters<Worker['query']>[0],
        name: Parameters<Worker['query']>[1],
        payload: Parameters<Worker['query']>[2],
        options: Parameters<Worker['query']>[3],
      ) => this.query(execution, name, payload, options),
      update: (
        execution: Parameters<Worker['update']>[0],
        name: Parameters<Worker['update']>[1],
        payload: Parameters<Worker['update']>[2],
        options: Parameters<Worker['update']>[3],
      ) => this.update(execution, name, payload, options),
      updateResult: (
        execution: Parameters<Worker['updateResult']>[0],
        updateId: Parameters<Worker['updateResult']>[1],
        options: Parameters<Worker['updateResult']>[2],
      ) => this.updateResult(execution, updateId, options),
      publishEvent: (options: Parameters<Worker['publishEvent']>[0]) =>
        this.publishEvent(options as unknown as Record<string, unknown>),
      effectiveConfig: (scope: Parameters<Worker['effectiveConfig']>[0]) =>
        this.effectiveConfig(scope),
      hostStatus: (scope: Parameters<Worker['hostStatus']>[0]) =>
        this.hostStatus(scope),
      startNodeTest: (options: Parameters<Worker['startNodeTest']>[0]) =>
        this.startNodeTest(options as unknown as Record<string, unknown>),
      exportReplay: (
        execution: Parameters<Worker['exportReplay']>[0],
        scope: Parameters<Worker['exportReplay']>[1],
      ) => this.exportReplay(execution, scope),
      timeline: (query: Parameters<Worker['timeline']>[0]) =>
        this.timeline(query as unknown as Record<string, unknown>),
      searchExecutions: (query: Parameters<Worker['searchExecutions']>[0]) =>
        this.searchExecutions(query ?? {}),
      countExecutions: (query: Parameters<Worker['countExecutions']>[0]) =>
        this.countExecutions(query ?? {}),
      negotiate: (required: Parameters<Worker['negotiate']>[0]) =>
        this.negotiate(required),
      close: () => this.close(),
    };
    return worker as unknown as Worker;
  }
}

function projectMessageError(error: unknown): Record<string, unknown> {
  if (!(error instanceof FlektorError)) throw error;
  return {
    scope: error.scope,
    code: error.code,
    category: error.category,
    retryable: error.retryable,
  };
}

function matches(expected: unknown, actual: unknown): boolean {
  if (expected === null || typeof expected !== 'object')
    return expected === actual;
  if (Array.isArray(expected))
    return (
      Array.isArray(actual) &&
      expected.length === actual.length &&
      expected.every((value, index) => matches(value, actual[index]))
    );
  if (typeof actual !== 'object' || actual === null) return false;
  return Object.entries(expected).every(([key, value]) =>
    matches(value, (actual as Record<string, unknown>)[key]),
  );
}

function repositoryRoot(): string {
  let current = process.cwd();
  while (
    !existsSync(
      join(current, 'sdk/metadata/conformance/facade-conformance.json'),
    )
  ) {
    const parent = resolve(current, '..');
    if (parent === current)
      throw new Error('Could not locate the shared facade corpus');
    current = parent;
  }
  return current;
}

test('TypeScript session executes every shared facade case', async () => {
  // Arrange
  const root = repositoryRoot();
  const corpus = JSON.parse(
    readFileSync(
      join(root, 'sdk/metadata/conformance/facade-conformance.json'),
      'utf8',
    ),
  ) as { cases: FacadeCase[] };
  const cases = corpus.cases.filter((testCase) =>
    testCase.consumers.includes('typescript'),
  );
  const executed: string[] = [];
  const failures: string[] = [];

  // Act
  for (const testCase of cases) {
    const worker = new FacadeCorpusWorker(testCase);
    try {
      const session = await worker.open();
      let actual: Record<string, unknown>;
      const input = testCase.input;
      switch (testCase.operation) {
        case 'registerGraph': {
          const registered = await session.register(
            Workflow.fromJSON(input.workflow as never),
          );
          actual = {
            workflowId: registered.workflowId,
            workflowVersion: registered.workflowVersion,
          };
          break;
        }
        case 'registerCode': {
          const definition = defineCodeWorkflow({
            id: String(input.workflowId),
            version: String(input.workflowVersion),
            run: async (_context, value) => value,
          });
          const registered = await session.register(definition);
          actual = {
            workflowId: registered.workflowId,
            workflowVersion: registered.workflowVersion,
          };
          break;
        }
        case 'startScoped':
        case 'startWithFeatureDecisions': {
          const reference = input.workflowRef as
            | {
                namespace: string;
                environment: string;
                workflowId: string;
                version: string;
              }
            | undefined;
          const featureDecisionSnapshot = input.featureDecisionFixture
            ? JSON.parse(
                readFileSync(
                  join(root, String(input.featureDecisionFixture)),
                  'utf8',
                ),
              ).snapshot
            : undefined;
          const handle = await session.start(
            reference
              ? WorkflowRef.version(
                  reference.workflowId,
                  reference.version,
                  reference.namespace,
                  reference.environment,
                )
              : String(input.workflowId),
            (input.input ?? {}) as never,
            {
              ...(reference
                ? {
                    scope: {
                      organization: 'test-org',
                      project: reference.namespace,
                      environment: reference.environment,
                    },
                  }
                : {}),
              ...(featureDecisionSnapshot ? { featureDecisionSnapshot } : {}),
              executionId: String(input.executionId),
              runId: String(input.runId),
              requestId: String(input.requestId),
              idempotencyKey: String(input.idempotencyKey),
            },
          );
          actual = { executionId: handle.executionId };
          await handle.close();
          break;
        }
        case 'consumeResultSuccess':
        case 'consumeResultFailure': {
          const result = await session.run(
            String(input.workflowId),
            {},
            {
              executionId: String(input.executionId),
              runId: String(input.runId),
            },
          );
          actual = {
            status: result.status,
            ...(result.output === undefined ? {} : { output: result.output }),
            ...(result.error === undefined
              ? {}
              : {
                  error: { code: result.error.code, scope: result.error.scope },
                }),
          };
          break;
        }
        case 'controlWithReceipt': {
          const value = input.execution as {
            executionId: string;
            runId?: string;
          };
          const receipt = await session.executions.controlReceipt(
            value,
            String(input.commandId),
            input.scope as never,
          );
          actual = {
            commandId: receipt.commandId,
            status: receipt.status,
            appliedRevision: receipt.appliedRevision,
          };
          break;
        }
        case 'batch': {
          const batch = session.executions.batch;
          const selector = input.selector as {
            workflowId?: string;
            failedNode?: string;
          };
          const preview = await batch.preview({
            selector,
            action: input.action as BatchAction,
            pageSize: Number(input.previewPageSize),
            commandId: String(input.previewCommandId),
          });
          const applied = await batch.apply({
            previewId: String(input.previewId),
            previewDigest: String(input.previewDigest),
            commandId: String(input.applyCommandId),
          });
          const batchId = applied.batch.batchId;
          const paused = await batch.pause({
            batchId,
            commandId: String(input.pauseCommandId),
            expectedRevision: Number(input.pauseExpectedRevision),
          });
          const page = await batch.get({
            commandId: String(input.getCommandId),
            pageSize: Number(input.getPageSize),
            cursor: String(input.getCursor),
          });
          const resumed = await batch.resume({
            batchId,
            commandId: String(input.resumeCommandId),
            expectedRevision: Number(input.resumeExpectedRevision),
          });
          const cancelled = await batch.cancel({
            batchId,
            commandId: String(input.cancelCommandId),
            expectedRevision: Number(input.cancelExpectedRevision),
          });
          const commandProjection = (receipt: typeof applied) => ({
            commandId: receipt.commandId,
            duplicate: receipt.duplicate,
            batch: {
              batchId: receipt.batch.batchId,
              state: receipt.batch.state,
              revision: Number(receipt.batch.revision),
            },
          });
          actual = {
            preview: {
              previewId: preview.previewId,
              previewDigest: preview.previewDigest,
              total: Number(preview.total),
              eligible: Number(preview.eligible),
              ineligible: Number(preview.ineligible),
              items: preview.items.map((item) => ({
                execution: item.execution,
                observedRevision: Number(item.observedRevision),
                eligible: item.eligible,
                reason: item.reason,
                action: item.action,
              })),
            },
            applied: commandProjection(applied),
            get: {
              batch: {
                batchId: page.batch.batchId,
                state: page.batch.state,
                revision: Number(page.batch.revision),
              },
              items: page.items.map((item) => ({
                outcome: item.outcome,
                errorCode: item.errorCode ?? '',
              })),
              nextCursor: page.nextCursor,
              commandReceipt:
                page.commandReceipt && commandProjection(page.commandReceipt),
            },
            paused: commandProjection(paused),
            resumed: commandProjection(resumed),
            cancelled: commandProjection(cancelled),
          };
          break;
        }
        case 'batchExpiredPreview': {
          try {
            await session.executions.batch.apply({
              previewId: String(input.previewId),
              previewDigest: String(input.previewDigest),
              commandId: String(input.commandId),
            });
            throw new Error('expired batch preview unexpectedly applied');
          } catch (error) {
            actual = projectMessageError(error);
          }
          break;
        }
        case 'migrationPlanApplyReceipt': {
          const execution = input.execution as never;
          const commandId = String(input.commandId);
          const plan = await session.executions.migrations.plan(
            execution,
            String(input.targetVersion),
          );
          const applied = await session.executions.migrations.apply(
            execution,
            plan,
            { commandId },
          );
          const recovered = await session.executions.migrations.receipt(
            execution,
            commandId,
          );
          actual = {
            applied: {
              migrationId: applied.migrationId,
              commandId: applied.commandId,
              duplicate: applied.duplicate,
            },
            recovered: {
              migrationId: recovered.migrationId,
              commandId: recovered.commandId,
              duplicate: recovered.duplicate,
            },
          };
          break;
        }
        case 'migrationLostApplyResponseRecovery': {
          const execution = input.execution as never;
          const commandId = String(input.commandId);
          const migrations = session.executions.migrations;
          const plan = await migrations.plan(
            execution,
            String(input.targetVersion),
          );
          let applyError: unknown;
          try {
            await migrations.apply(execution, plan, { commandId });
          } catch (error) {
            applyError = error;
          }
          if (
            !(applyError instanceof FlektorError) ||
            applyError.deliveryState !== 'outcome_unknown' ||
            applyError.details?.commandId !== commandId
          ) {
            throw new Error(
              'Apply loss did not preserve its recovery state or command ID',
            );
          }
          const recovered = await migrations.receipt(execution, commandId);
          actual = {
            recovered: {
              migrationId: recovered.migrationId,
              commandId: recovered.commandId,
              duplicate: recovered.duplicate,
              appliedRevision: recovered.appliedRevision,
            },
          };
          break;
        }
        case 'migrationUnsupported': {
          try {
            await session.executions.migrations.plan(
              input.execution as never,
              String(input.targetVersion),
            );
            actual = {};
          } catch (error) {
            actual = projectMessageError(error);
          }
          break;
        }
        case 'signal': {
          try {
            const receipt = await session.executions.signal(
              input.execution as never,
              String(input.name),
              input.payload as never,
              { idempotencyKey: String(input.idempotencyKey) },
            );
            actual = {
              idempotencyKey: receipt.idempotencyKey,
              signalId: receipt.signalId,
              accepted: receipt.accepted,
              duplicate: receipt.duplicate,
              revision: Number(receipt.revision),
            };
          } catch (error) {
            actual = projectMessageError(error);
          }
          break;
        }
        case 'query': {
          try {
            const result = await session.executions.query(
              input.execution as never,
              String(input.name),
              input.payload as never,
            );
            actual = {
              payload: result.payload,
              observedRevision: Number(result.observedRevision),
              consistency: result.consistency,
            };
          } catch (error) {
            actual = projectMessageError(error);
          }
          break;
        }
        case 'executionVisibility': {
          const filter = { statuses: input.statuses as string[] };
          const page = await session.executions.search({
            filter,
            order: input.order as { key: 'updatedAt'; direction: 'descending' },
            pageSize: Number(input.pageSize),
            cursor: String(input.cursor),
          });
          const count = await session.executions.count({ filter });
          actual = {
            nextCursor: page.nextCursor,
            count: Number(count.count),
            atLeast: count.atLeast,
          };
          break;
        }
        case 'update': {
          try {
            const receipt = await session.executions.update(
              input.execution as never,
              String(input.name),
              input.payload as never,
              { idempotencyKey: String(input.idempotencyKey) },
            );
            actual = {
              idempotencyKey: receipt.idempotencyKey,
              updateId: receipt.updateId,
              state: receipt.state,
              duplicate: receipt.duplicate,
            };
          } catch (error) {
            actual = projectMessageError(error);
          }
          break;
        }
        case 'updateThenResult': {
          const receipt = await session.executions.update(
            input.execution as never,
            String(input.name),
            input.payload as never,
            { idempotencyKey: String(input.idempotencyKey) },
          );
          const result = await session.executions.updateResult(
            input.execution as never,
            String(input.updateId),
          );
          actual = {
            receipt: {
              idempotencyKey: receipt.idempotencyKey,
              updateId: receipt.updateId,
              state: receipt.state,
            },
            result: {
              updateId: result.updateId,
              state: result.state,
              output: result.output,
            },
          };
          break;
        }
        case 'updateLostResponseRecovery': {
          try {
            await session.executions.update(
              input.execution as never,
              String(input.name),
              input.payload as never,
              { idempotencyKey: String(input.idempotencyKey) },
            );
            throw new Error('first update unexpectedly succeeded');
          } catch (error) {
            if (
              !(error instanceof FlektorError) ||
              error.deliveryState !== 'outcome_unknown'
            )
              throw error;
          }
          const receipt = await session.executions.update(
            input.execution as never,
            String(input.name),
            input.payload as never,
            { idempotencyKey: String(input.idempotencyKey) },
          );
          actual = {
            idempotencyKey: receipt.idempotencyKey,
            updateId: receipt.updateId,
            state: receipt.state,
            duplicate: receipt.duplicate,
          };
          break;
        }
        case 'scheduleRecoveryAndBackfill': {
          const created = await session.workflows.schedules.create({
            scheduleId: String(input.scheduleId),
            workflow: {
              id: String(input.workflowId),
              ...(input.target as ScheduleTarget),
            },
            spec: input.spec as unknown as ScheduleSpec,
            commandId: String(input.createCommandId),
          });
          try {
            await session.workflows.schedules.trigger(
              String(input.scheduleId),
              {
                triggerId: String(input.triggerId),
                commandId: String(input.triggerCommandId),
                expectedRevision: Number(input.expectedRevision),
              },
            );
            throw new Error('first schedule trigger unexpectedly succeeded');
          } catch (error) {
            if (
              !(error instanceof FlektorError) ||
              error.deliveryState !== 'outcome_unknown'
            )
              throw error;
          }
          const trigger = await session.workflows.schedules.trigger(
            String(input.scheduleId),
            {
              triggerId: String(input.triggerId),
              commandId: String(input.triggerCommandId),
              expectedRevision: Number(input.expectedRevision),
            },
          );
          const backfill = await session.workflows.schedules.backfill(
            String(input.scheduleId),
            {
              from: String(input.from),
              to: String(input.to),
              maxOccurrences: Number(input.maxOccurrences),
              commandId: String(input.backfillCommandId),
              expectedRevision: Number(input.expectedRevision),
            },
          );
          actual = {
            created: {
              scheduleId: created.scheduleId,
              revision: created.revision,
              status: created.status,
              duplicate: created.duplicate,
            },
            trigger: {
              commandId: trigger.commandId,
              duplicate: trigger.duplicate,
              outcomes: trigger.occurrences.map((item) => item.outcome),
            },
            backfill: {
              commandId: backfill.commandId,
              duplicate: backfill.duplicate,
              occurrences: backfill.occurrences.map((item) => ({
                outcome: item.outcome,
                skipCode: item.skipReason?.code ?? null,
              })),
            },
          };
          break;
        }
        case 'scheduleUnavailable': {
          const scheduleId = String(input.scheduleId);
          const triggerCode = await (async () => {
            try {
              await session.workflows.schedules.trigger(scheduleId, {
                triggerId: String(input.triggerId),
                commandId: String(input.triggerCommandId),
                expectedRevision: Number(input.expectedRevision),
              });
              throw new Error(
                'manual trigger unexpectedly succeeded without durable storage',
              );
            } catch (error) {
              if (!(error instanceof FlektorError)) throw error;
              return error.code;
            }
          })();
          const backfillCode = await (async () => {
            try {
              await session.workflows.schedules.backfill(scheduleId, {
                from: String(input.from),
                to: String(input.to),
                maxOccurrences: Number(input.maxOccurrences),
                commandId: String(input.backfillCommandId),
                expectedRevision: Number(input.expectedRevision),
              });
              throw new Error(
                'backfill unexpectedly succeeded without durable storage',
              );
            } catch (error) {
              if (!(error instanceof FlektorError)) throw error;
              return error.code;
            }
          })();
          actual = { triggerCode, backfillCode };
          break;
        }
        case 'publishEventWithCursor': {
          actual = (await session.events.publish(
            input as never,
          )) as unknown as Record<string, unknown>;
          break;
        }
        case 'nodeTest':
          actual = (await session.diagnostics.startNodeTest(
            input as never,
          )) as unknown as Record<string, unknown>;
          break;
        case 'effectiveConfig':
          actual =
            (await session.diagnostics.effectiveConfig()) as unknown as Record<
              string,
              unknown
            >;
          break;
        case 'hostStatus':
          actual =
            (await session.diagnostics.hostStatus()) as unknown as Record<
              string,
              unknown
            >;
          break;
        case 'exportReplay': {
          actual = (await session.executions.exportReplay(
            input.execution as never,
            input.scope as never,
          )) as unknown as Record<string, unknown>;
          break;
        }
        case 'observeTimeline':
          actual = (await session.executions.timeline(
            input as never,
          )) as unknown as Record<string, unknown>;
          break;
        case 'invalidCapability':
          try {
            await session.diagnostics.negotiate([
              String(input.requiredCapability),
            ]);
            actual = {};
          } catch (error) {
            actual = { code: error instanceof FlektorError ? error.code : '' };
          }
          break;
        case 'malformedResponse':
          try {
            await session.start(String(input.workflowId), {}, {});
            actual = {};
          } catch (error) {
            actual = { code: error instanceof FlektorError ? error.code : '' };
          }
          break;
        case 'errorProjection':
          actual = FlektorError.fromEnvelope({
            ...input,
            contractVersion: '1.0.0',
          }).toJSON();
          break;
        default:
          throw new Error('Unsupported facade operation');
      }
      await session.close();
      const expected =
        testCase.expected.projection ?? testCase.expected.error ?? {};
      const callsMatch =
        testCase.expectedCalls.length === worker.calls.length &&
        testCase.expectedCalls.every(
          (call, index) =>
            call.method === worker.calls[index]?.method &&
            matches(call.request, worker.calls[index]?.request),
        ) &&
        worker.calls.every(
          (call) =>
            !call.method.endsWith('/QueryExecution') ||
            !Object.hasOwn(call.request as object, 'idempotencyKey'),
        );
      if (matches(expected, actual) && callsMatch) executed.push(testCase.id);
      else failures.push(`${testCase.id} (${testCase.operation})`);
    } catch {
      failures.push(`${testCase.id} (${testCase.operation})`);
    }
  }

  // Assert
  const artifact = join(
    root,
    'target/conformance/facade-typescript-cases.json',
  );
  mkdirSync(dirname(artifact), { recursive: true });
  writeFileSync(
    artifact,
    `${JSON.stringify(
      {
        language: 'typescript',
        status: failures.length === 0 ? 'passed' : 'failed',
        executedCaseIds: executed,
        failures,
      },
      null,
      2,
    )}\n`,
  );
  expect(failures).toEqual([]);
  expect(executed).toEqual(cases.map((testCase) => testCase.id));
});

test('mutating a facade projection makes the comparison fail', () => {
  // Arrange
  const expected = { executionId: 'execution-1' };
  const actual = { executionId: 'execution-1' };
  const mutated = { executionId: 'mutated-id' };

  // Act
  const originalMatches = matches(expected, actual);
  const mutatedMatches = matches(mutated, actual);

  // Assert
  expect(originalMatches).toBe(true);
  expect(mutatedMatches).toBe(false);
});

test('mutating an injected response fails the TypeScript runner', async () => {
  // Arrange
  const root = repositoryRoot();
  const corpus = JSON.parse(
    readFileSync(
      join(root, 'sdk/metadata/conformance/facade-conformance.json'),
      'utf8',
    ),
  ) as { cases: FacadeCase[] };
  const original = corpus.cases.find(
    (testCase) => testCase.id === 'start-scoped-workflow',
  );
  if (!original) throw new Error('start-scoped-workflow case is missing');
  const mutated = JSON.parse(JSON.stringify(original)) as FacadeCase;
  const response = mutated.injectedResponses.find((item) =>
    item.for.endsWith('/StartExecution'),
  )?.response;
  const execution = response?.execution as Record<string, unknown> | undefined;
  if (!execution) throw new Error('start-scoped-workflow response is missing');
  execution.executionId = 'mutated-response-id';
  const worker = new FacadeCorpusWorker(mutated);

  // Act
  const session = await worker.open();
  const reference = mutated.input.workflowRef as {
    namespace: string;
    environment: string;
    workflowId: string;
    version: string;
  };
  try {
    const handle = await session.start(
      WorkflowRef.version(
        reference.workflowId,
        reference.version,
        reference.namespace,
        reference.environment,
      ),
      mutated.input.input as never,
      {
        scope: {
          organization: 'test-org',
          project: reference.namespace,
          environment: reference.environment,
        },
        executionId: String(mutated.input.executionId),
        runId: String(mutated.input.runId),
        requestId: String(mutated.input.requestId),
        idempotencyKey: String(mutated.input.idempotencyKey),
      },
    );
    const actual = { executionId: handle.executionId };
    await handle.close();

    // Assert
    expect(matches(mutated.expected.projection, actual)).toBe(false);
  } finally {
    await session.close();
  }
});
