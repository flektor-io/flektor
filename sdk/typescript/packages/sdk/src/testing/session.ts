import { FlektorError } from '@flektor-io/core';
import type { AuthoringDocument } from '@flektor-io/core';
import type { CodeWorkflowDefinition } from '@flektor-io/code';
import type { JsonObject, JsonValue } from '@flektor-io/types';
import { CodeActivationExecutor } from '../../../client/src/code-activation-executor.js';
import { startNativeTestSession } from '../native-host.js';
import { Workflow } from '../authoring.js';
import type {
  TestExecutionRef,
  TestHandlerDelivery,
  TestSessionOptions,
  TestWorkflowRegistration,
} from './contracts.js';
import { TestClock, TestExecution } from './controls.js';
import {
  payload,
  type TestBridge,
  type TestCodeActivation,
  type TestCodeMessage,
  unwrap,
} from './bridge.js';

export class TestSession {
  readonly clock: TestClock;
  private closed = false;
  private readonly codeWorkflows = new Map<
    string,
    {
      readonly definition: CodeWorkflowDefinition<never, JsonValue>;
      readonly digest: string;
    }
  >();
  private readonly codeExecutor = new CodeActivationExecutor();
  private driveQueue: Promise<void> = Promise.resolve();

  private constructor(private readonly bridge: TestBridge) {
    this.clock = new TestClock(bridge, (request) => this.drive(request));
  }

  static async start(options: TestSessionOptions = {}): Promise<TestSession> {
    const handlers = Object.fromEntries(
      Object.entries(options.handlers ?? {}).map(([kind, handler]) => [
        kind,
        handler.toJSON(),
      ]),
    );
    const bridge = await startNativeTestSession(
      {
        handlers,
        secrets: options.secrets ?? {},
        seed: options.seed ?? 0,
      },
      options.bootstrap,
      options.signal,
    );
    return new TestSession(bridge);
  }

  async register<Input extends JsonValue, Output extends JsonValue>(
    workflow:
      | Workflow
      | AuthoringDocument
      | CodeWorkflowDefinition<Input, Output>,
  ): Promise<TestWorkflowRegistration> {
    if (isCodeWorkflowDefinition(workflow)) {
      const registration = payload<TestWorkflowRegistration>(
        this.requireOpen(),
        {
          method: 'registerCode',
          workflowId: workflow.id,
          workflowVersion: workflow.version,
          manifest: workflow.manifest as unknown as JsonValue,
        },
      );
      if (registration.digest === undefined)
        throw new FlektorError(
          'ENGINE_INVALID_RESPONSE',
          'native test session omitted the Code workflow digest',
        );
      this.codeWorkflows.set(registration.digest, {
        definition: workflow as unknown as CodeWorkflowDefinition<
          never,
          JsonValue
        >,
        digest: registration.digest,
      });
      return { ...registration, kind: 'code' };
    }
    const document =
      workflow instanceof Workflow ? workflow.toJSON() : workflow;
    return {
      ...payload<TestWorkflowRegistration>(this.requireOpen(), {
        method: 'register',
        workflow: document as unknown as JsonValue,
      }),
      kind: 'graph',
    };
  }

  async start(
    registration: TestWorkflowRegistration,
    input: JsonObject,
  ): Promise<TestExecution> {
    const response = payload<{ execution: TestExecutionRef }>(
      this.requireOpen(),
      {
        method: 'start',
        registrationId: registration.registrationId,
        input,
      },
    );
    return new TestExecution(this.bridge, response.execution);
  }

  async runUntilIdle(): Promise<void> {
    await this.drive({ method: 'runUntilIdle' });
  }

  async deliverTwice(
    execution: TestExecution,
    nodeId: string,
  ): Promise<readonly [TestHandlerDelivery, TestHandlerDelivery]> {
    return (await this.drive({
      method: 'deliverTwice',
      executionId: execution.execution.executionId,
      nodeId,
    })) as readonly [TestHandlerDelivery, TestHandlerDelivery];
  }

  async dropResultOnce(
    execution: TestExecution,
    nodeId: string,
  ): Promise<void> {
    await this.drive({
      method: 'dropResultOnce',
      executionId: execution.execution.executionId,
      nodeId,
    });
  }

  async publishEvent(
    execution: TestExecution,
    name: string,
    correlationId: string,
    payloadValue: JsonObject,
  ): Promise<void> {
    await this.drive({
      method: 'publishEvent',
      executionId: execution.execution.executionId,
      name,
      correlationId,
      payload: payloadValue,
    });
  }

  async signal(
    execution: TestExecution,
    name: string,
    correlationId: string,
    payloadValue: JsonObject,
  ): Promise<void> {
    await this.drive({
      method: 'signal',
      executionId: execution.execution.executionId,
      name,
      correlationId,
      payload: payloadValue,
    });
  }

  async completeHumanTask(
    execution: TestExecution,
    taskId: string,
    completion: JsonObject,
  ): Promise<void> {
    await this.drive({
      method: 'completeHumanTask',
      executionId: execution.execution.executionId,
      taskId,
      completion,
    });
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.bridge.close();
  }

  private requireOpen(): TestBridge {
    if (this.closed)
      throw new FlektorError('RUNTIME_CLOSED', 'test session is closed');
    return this.bridge;
  }

  private drive(request: JsonObject): Promise<unknown> {
    const operation = this.driveQueue.then(() => this.driveWithCode(request));
    this.driveQueue = operation.then(
      () => undefined,
      () => undefined,
    );
    return operation;
  }

  private async driveWithCode(request: JsonObject): Promise<unknown> {
    const bridge = this.requireOpen();
    let settled = false;
    let result: unknown;
    let failure: unknown;
    const drive = bridge.dispatchAsync(request).then(
      (value) => {
        result = value;
        settled = true;
      },
      (error: unknown) => {
        failure = error;
        settled = true;
      },
    );
    void drive;
    while (!settled) {
      const message = payload<TestCodeMessage>(bridge, {
        method: 'takeCodeActivation',
      });
      if (message.kind === 'activation') {
        await this.executeCodeActivation(message);
      } else if (message.kind === 'closed') {
        throw new FlektorError(
          'RUNTIME_CLOSED',
          'native Code activation bridge is closed',
        );
      } else {
        await new Promise<void>((resolve) => setImmediate(resolve));
      }
    }
    if (failure !== undefined) throw failure;
    return unwrap(result);
  }

  private async executeCodeActivation(
    activation: TestCodeActivation,
  ): Promise<void> {
    const workflow = this.codeWorkflows.get(activation.intent.manifestDigest);
    if (workflow === undefined) {
      payload(this.requireOpen(), {
        method: 'completeCodeActivation',
        activationId: activation.activationId,
        failed: true,
      });
      return;
    }
    try {
      const task = JSON.parse(
        new TextDecoder().decode(Uint8Array.from(activation.intent.task)),
      ) as JsonObject;
      const inputSchema = workflow.definition.manifest.handlers.find(
        (handler) => handler.name === 'run',
      )?.input.schema;
      const output = await this.codeExecutor.execute(
        task,
        new AbortController().signal,
        {
          id: workflow.definition.id,
          version: workflow.definition.version,
        },
        workflow.digest,
        (context, input) => workflow.definition.run(context, input as never),
        inputSchema,
      );
      payload(this.requireOpen(), {
        method: 'completeCodeActivation',
        activationId: activation.activationId,
        result: Array.from(output),
      });
    } catch {
      payload(this.requireOpen(), {
        method: 'completeCodeActivation',
        activationId: activation.activationId,
        failed: true,
      });
    }
  }
}

function isCodeWorkflowDefinition<
  Input extends JsonValue,
  Output extends JsonValue,
>(
  value: Workflow | AuthoringDocument | CodeWorkflowDefinition<Input, Output>,
): value is CodeWorkflowDefinition<Input, Output> {
  return (
    typeof value === 'object' &&
    value !== null &&
    'run' in value &&
    typeof value.run === 'function' &&
    'manifest' in value &&
    typeof value.manifest === 'object'
  );
}
