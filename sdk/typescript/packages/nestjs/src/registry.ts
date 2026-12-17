import type { FlektorControlClient, Scope } from '@flektor-io/client';
import {
  CodeActivationExecutor,
  type CodeWorkflowCallback,
} from '../../client/src/code-activation-executor.js';
import {
  normalizeOperatorManifest,
  operatorManifestDigest,
} from '@flektor-io/contracts';
import type { CodeContext, CodeWorkflowManifest } from '@flektor-io/code';
import { preflightDocument } from '@flektor-io/core';
import type { OperatorHandler } from '@flektor-io/plugins';
import type { JsonObject, JsonValue } from '@flektor-io/types';
import { Inject, Optional } from '@nestjs/common';
import type {
  ActivityDefinition,
  FlektorMetadata,
  HandlerDefinition,
  WorkflowDefinition,
  WorkflowRunContext,
} from './metadata.js';
import type { FlektorOperatorContextFactory } from './operator-context.js';
import { FLEKTOR_OPERATOR_CONTEXT_FACTORY } from './tokens.js';

export class FlektorRegistry {
  private readonly codeActivationExecutor = new CodeActivationExecutor();
  private readonly workflows = new Map<string, WorkflowDefinition>();
  private readonly activities = new Map<string, ActivityDefinition>();
  private readonly operators = new Map<string, OperatorHandler>();
  private readonly signals: HandlerDefinition[] = [];
  private readonly queries: HandlerDefinition[] = [];
  private readonly updates: HandlerDefinition[] = [];
  private readonly workflowDigests = new Map<string, string>();
  private readonly operatorContextFactory:
    | FlektorOperatorContextFactory
    | undefined;

  constructor(
    @Optional()
    @Inject(FLEKTOR_OPERATOR_CONTEXT_FACTORY)
    operatorContextFactory?: FlektorOperatorContextFactory,
  ) {
    this.operatorContextFactory = operatorContextFactory;
  }

  register(metadata: FlektorMetadata): this {
    for (const workflow of metadata.workflows)
      this.addUnique(
        this.workflows,
        `${workflow.id}:${workflow.version}`,
        workflow,
      );
    for (const activity of metadata.activities)
      this.addUnique(this.activities, activity.kind, activity);
    for (const operator of metadata.operators)
      this.addUnique(this.operators, operator.manifest.name, operator);
    for (const signal of metadata.signals)
      this.addHandler(this.signals, signal, 'signal');
    for (const query of metadata.queries)
      this.addHandler(this.queries, query, 'query');
    for (const update of metadata.updates)
      this.addHandler(this.updates, update, 'update');
    return this;
  }

  async sync(
    client: FlektorControlClient,
    options: { scope: Scope; workerId?: string },
  ): Promise<void> {
    const scope = options.scope;
    const workerId = options.workerId ?? 'nestjs';
    for (const workflow of this.workflows.values()) {
      if (workflow.type === 'graph' && workflow.definition) {
        const definition = workflow.definition();
        const report = preflightDocument(definition);
        if (!report.valid)
          throw new Error(
            report.diagnostics.map((item) => item.message).join('; '),
          );
        const response = await client.registerGraphWorkflow({
          scope,
          workflowId: workflow.id,
          version: workflow.version,
          document: definition,
          requestId: `sync:${workflow.id}:${workflow.version}`,
          idempotencyKey: `sync:${workflow.id}:${workflow.version}`,
        });
        this.workflowDigests.set(
          `${workflow.id}:${workflow.version}`,
          authoritativeDigest(response),
        );
      }
      if (workflow.type === 'code') {
        if (!workflow.run)
          throw new Error(
            `Code workflow requires a run handler: ${workflow.id}`,
          );
        const manifest = codeManifestWithVersionCommand(
          workflow.manifest ?? {
            protocol: { min: 1, max: 1 },
            sdk: { language: 'typescript', version: '1.0.0' },
            codeVersion: workflow.version,
            handlers: [
              {
                name: 'run',
                kind: 'workflow_main',
                input: { contentType: 'application/json' },
                output: { contentType: 'application/json' },
                concurrency: 'per_key',
              },
            ],
            capabilities: [],
          },
        );
        const response = await client.registerExtensionWorkflow({
          methodPath: '/flektor.code.v1.CodeService/RegisterWorkflow',
          request: {
            scope,
            workflow_id: workflow.id,
            workflow_version: workflow.version,
            manifest_json: new TextEncoder().encode(
              JSON.stringify(manifest),
            ) as unknown as JsonValue,
            worker_id: workerId,
            request_id: `sync:${workflow.id}:${workflow.version}`,
            idempotency_key: `sync:${workflow.id}:${workflow.version}`,
          } as JsonObject,
        });
        this.workflowDigests.set(
          `${workflow.id}:${workflow.version}`,
          authoritativeDigest(response),
        );
      }
    }
  }

  snapshot() {
    return {
      workflows: [...this.workflows.values()],
      activities: [...this.activities.values()],
      operators: [...this.operators.values()],
      signals: [...this.signals],
      queries: [...this.queries],
      updates: [...this.updates],
    };
  }

  async executeWorkerTask(
    task: JsonObject,
    signal: AbortSignal,
    durable?: CodeContext,
  ): Promise<JsonValue | Uint8Array> {
    if (task.activationId !== undefined && task.identity !== undefined)
      return this.executeCodeActivation(task, signal);
    if (task.workloadKind === 'operator' || task.operatorKind !== undefined)
      return this.executeOperatorTask(task, signal);
    const workflowId = stringField(task, 'workflowId', 'workflow_id');
    const workflowVersion = stringField(
      task,
      'workflowVersion',
      'workflow_version',
    );
    if (!workflowId || !workflowVersion)
      throw new Error('Worker task requires workflowId and workflowVersion');
    const workflow = this.workflows.get(`${workflowId}:${workflowVersion}`);
    if (!workflow?.run)
      throw new Error(
        `Code workflow is not registered: ${workflowId}:${workflowVersion}`,
      );
    const expectedDigest = stringField(
      task,
      'manifestDigest',
      'manifest_digest',
    );
    const registeredDigest = this.workflowDigests.get(
      `${workflow.id}:${workflow.version}`,
    );
    if (
      expectedDigest !== undefined &&
      registeredDigest !== undefined &&
      registeredDigest !== expectedDigest
    )
      throw new Error(`Workflow manifest digest does not match: ${workflowId}`);
    const context: WorkflowRunContext = {
      workflowId,
      workflowVersion,
      signal,
      ...(durable === undefined ? {} : { durable }),
    };
    const output = await workflow.run(context, task.input ?? null);
    if (!FlektorRegistry.isJsonValue(output))
      throw new Error('Code workflow returned a non-JSON value');
    return output;
  }

  workflowManifest(workflow: WorkflowDefinition): JsonObject {
    const wire = workflowManifestWire(workflow);
    const digest = this.workflowDigests.get(
      `${workflow.id}:${workflow.version}`,
    );
    return digest === undefined ? wire : { ...wire, digest };
  }

  private async executeCodeActivation(
    task: JsonObject,
    signal: AbortSignal,
  ): Promise<Uint8Array> {
    const workflowId = stringField(task, 'workflowId', 'workflow_id');
    const workflowVersion = stringField(
      task,
      'workflowVersion',
      'workflow_version',
    );
    const workflow =
      workflowId === undefined || workflowVersion === undefined
        ? undefined
        : this.workflows.get(`${workflowId}:${workflowVersion}`);
    if (
      workflow === undefined ||
      typeof workflow.run !== 'function' ||
      workflow.type !== 'code'
    )
      throw new Error(
        `Code workflow is not registered: ${workflowId}:${workflowVersion}`,
      );
    const run = workflow.run;
    const registeredDigest = this.workflowDigests.get(
      `${workflow.id}:${workflow.version}`,
    );
    const callback: CodeWorkflowCallback = (durable, input) =>
      run.call(
        workflow,
        {
          workflowId: workflow.id,
          workflowVersion: workflow.version,
          signal,
          durable,
        },
        input,
      );
    return this.codeActivationExecutor.execute(
      task,
      signal,
      { id: workflow.id, version: workflow.version },
      registeredDigest,
      callback,
    );
  }

  private async executeOperatorTask(
    task: JsonObject,
    signal: AbortSignal,
  ): Promise<JsonValue> {
    const kind = stringField(task, 'operatorKind', 'operator_kind', 'operator');
    const version = stringField(task, 'operatorVersion', 'operator_version');
    if (!kind) throw new Error('Operator task requires operatorKind');
    const operator = [...this.operators.values()].find(
      (candidate) =>
        (candidate.manifest.kind ?? candidate.manifest.name) === kind &&
        (version === undefined || candidate.manifest.version === version),
    );
    if (!operator) throw new Error(`Operator is not registered: ${kind}`);
    const expectedDigest = stringField(
      task,
      'manifestDigest',
      'manifest_digest',
    );
    if (
      expectedDigest !== undefined &&
      operatorManifestDigest(normalizeOperatorManifest(operator.manifest)) !==
        expectedDigest
    )
      throw new Error(`Operator manifest digest does not match: ${kind}`);
    const callId =
      stringField(task, 'callId', 'call_id') ?? crypto.randomUUID();
    const metadata = objectField(task, 'metadata');
    const deadline = numberField(task, 'deadlineAt', 'deadline_at');
    const result = await operator.execute({
      invocationId: callId,
      operator: operator.manifest.name,
      input: task.input ?? null,
      ...(metadata === undefined ? {} : { metadata }),
      ...(deadline === undefined ? {} : { deadline }),
      signal,
      ...(this.operatorContextFactory === undefined
        ? {}
        : { context: this.operatorContextFactory.create(task, signal) }),
    } as never);
    if (!FlektorRegistry.isJsonValue(result))
      throw new Error('Operator returned a non-JSON value');
    return result;
  }

  private addUnique<T>(map: Map<string, T>, key: string, value: T): void {
    if (map.has(key)) throw new Error(`Duplicate Flektor registration: ${key}`);
    map.set(key, value);
  }

  private static isJsonValue(value: unknown): value is JsonValue {
    if (value === null) return true;
    if (typeof value === 'string' || typeof value === 'boolean') return true;
    if (typeof value === 'number') return Number.isFinite(value);
    if (Array.isArray(value))
      return value.every((item) => FlektorRegistry.isJsonValue(item));
    if (typeof value === 'object' && value !== null)
      return Object.values(value).every((item) =>
        FlektorRegistry.isJsonValue(item),
      );
    return false;
  }

  private addHandler(
    list: HandlerDefinition[],
    value: HandlerDefinition,
    kind: string,
  ): void {
    const name = value.name ?? value.method;
    if (list.some((item) => (item.name ?? item.method) === name))
      throw new Error(`Duplicate Flektor ${kind} registration: ${name}`);
    list.push(value);
  }
}

export function workflowManifestWire(workflow: WorkflowDefinition): JsonObject {
  const manifest =
    workflow.type === 'code'
      ? codeManifestWithVersionCommand(
          workflow.manifest ?? {
            protocol: { min: 1, max: 1 },
            sdk: { language: 'typescript', version: '1.0.0' },
            codeVersion: workflow.version,
            handlers: [
              {
                name: 'run',
                kind: 'workflow_main',
                input: { contentType: 'application/json' },
                output: { contentType: 'application/json' },
                concurrency: 'per_key',
              },
            ],
            capabilities: [],
          },
        )
      : {};
  return {
    kind: workflow.type,
    id: workflow.id,
    version: workflow.version,
    ...manifest,
  } as JsonObject;
}

function codeManifestWithVersionCommand(
  manifest: CodeWorkflowManifest,
): CodeWorkflowManifest {
  return {
    ...manifest,
    commands: [...new Set([...(manifest.commands ?? []), 'version'])],
  };
}

function authoritativeDigest(response: { readonly digest?: string }): string {
  if (!response.digest)
    throw new Error('Engine did not return the authoritative workflow digest');
  return response.digest;
}

function objectField(value: JsonObject, key: string): JsonObject | undefined {
  const candidate = value[key];
  return candidate !== null &&
    typeof candidate === 'object' &&
    !Array.isArray(candidate)
    ? candidate
    : undefined;
}

function numberField(value: JsonObject, ...keys: string[]): number | undefined {
  for (const key of keys) {
    const candidate = value[key];
    if (typeof candidate === 'number' && Number.isFinite(candidate))
      return candidate;
  }
  return undefined;
}

function stringField(value: JsonObject, ...keys: string[]): string | undefined {
  for (const key of keys) {
    const candidate = value[key];
    if (typeof candidate === 'string' && candidate) return candidate;
  }
  return undefined;
}
