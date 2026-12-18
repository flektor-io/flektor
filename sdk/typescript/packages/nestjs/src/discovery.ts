import type { CodeWorkflowManifest } from '@flektor-io/code';
import type { OperatorHandler } from '@flektor-io/plugins';
import type { Type } from '@nestjs/common';
import { Inject, Injectable, Optional } from '@nestjs/common';
import { DiscoveryService, Reflector } from '@nestjs/core';
import {
  activityMetadata,
  type FlektorMetadata,
  type HandlerDefinition,
  operatorMetadata,
  queryMetadata,
  signalMetadata,
  updateMetadata,
  workflowMetadata,
  type WorkflowRunHandler,
} from './metadata.js';

function handlers(target: Type<unknown>, key: symbol): HandlerDefinition[] {
  const prototype = target.prototype as Record<string, unknown>;
  return Object.getOwnPropertyNames(prototype)
    .filter((method) => method !== 'constructor')
    .map((method) => ({
      method,
      value: Object.getOwnPropertyDescriptor(prototype, method)?.value,
    }))
    .filter(
      ({ value }) =>
        typeof value === 'function' &&
        Reflect.getMetadata(key, value) !== undefined,
    )
    .map(({ method, value }) => ({
      target,
      method,
      name: Reflect.getMetadata(key, value as object).name ?? method,
    }));
}

@Injectable()
export class FlektorDiscoveryService {
  private readonly reflector = new Reflector();
  private readonly discovery: DiscoveryService | undefined;

  constructor(
    @Optional()
    @Inject(DiscoveryService)
    discovery?: DiscoveryService,
  ) {
    this.discovery = discovery;
  }

  discover(): FlektorMetadata {
    const instances = new Map<Type<unknown>, unknown>();
    const targets = (this.discovery?.getProviders() ?? [])
      .map((wrapper) => {
        const target = wrapper.metatype;
        if (typeof target !== 'function' || target.prototype == null)
          return undefined;
        const typedTarget = target as Type<unknown>;
        instances.set(typedTarget, wrapper.instance);
        return typedTarget;
      })
      .filter((target): target is Type<unknown> => target !== undefined);
    return this.scan(targets, instances);
  }

  scan(
    targets: Type<unknown>[],
    instances: ReadonlyMap<Type<unknown>, unknown> = new Map(),
  ): FlektorMetadata {
    const metadata: FlektorMetadata = {
      workflows: [],
      activities: [],
      operators: [],
      signals: [],
      queries: [],
      updates: [],
    };
    for (const target of targets) {
      const workflow = this.reflector.get(workflowMetadata, target) as
        | { id: string; version?: string }
        | undefined;
      if (workflow) {
        const instance = instances.get(target) ?? target.prototype;
        const definition = Object.getOwnPropertyDescriptor(
          target.prototype,
          'definition',
        )?.value;
        const run = Object.getOwnPropertyDescriptor(
          target.prototype,
          'run',
        )?.value;
        const definitionValue =
          typeof definition === 'function'
            ? definition.bind(instance)
            : undefined;
        const runValue =
          typeof run === 'function'
            ? (run.bind(instance) as WorkflowRunHandler)
            : undefined;
        metadata.workflows.push({
          id: workflow.id,
          version: workflow.version ?? '1.0.0',
          type: typeof definition === 'function' ? 'graph' : 'code',
          ...(definitionValue === undefined
            ? {}
            : { definition: definitionValue }),
          ...(runValue === undefined ? {} : { run: runValue }),
          ...(target.prototype.manifest === undefined
            ? {}
            : { manifest: target.prototype.manifest as CodeWorkflowManifest }),
          target,
        });
      }
      for (const method of Object.getOwnPropertyNames(target.prototype)) {
        const value = Object.getOwnPropertyDescriptor(
          target.prototype,
          method,
        )?.value;
        if (typeof value !== 'function') continue;
        const activity = Reflect.getMetadata(activityMetadata, value) as
          | { kind: string }
          | undefined;
        if (activity) {
          const instance = instances.get(target) ?? target.prototype;
          metadata.activities.push({
            kind: activity.kind,
            target,
            method,
            execute: value.bind(instance),
          });
        }
      }
      const manifest = this.reflector.get(operatorMetadata, target) as
        | OperatorHandler['manifest']
        | undefined;
      if (manifest) {
        const instance = instances.get(target) ?? target.prototype;
        const method =
          Object.getOwnPropertyNames(target.prototype).find(
            (name) =>
              name !== 'constructor' &&
              typeof Object.getOwnPropertyDescriptor(target.prototype, name)
                ?.value === 'function',
          ) ?? 'execute';
        metadata.operators.push({
          manifest,
          target,
          execute: Object.getOwnPropertyDescriptor(
            target.prototype,
            method,
          )?.value.bind(instance),
        });
      }
      metadata.signals.push(...handlers(target, signalMetadata));
      metadata.queries.push(...handlers(target, queryMetadata));
      metadata.updates.push(...handlers(target, updateMetadata));
    }
    return metadata;
  }
}
