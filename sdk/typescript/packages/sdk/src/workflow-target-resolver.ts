import type { FeatureDecisionSnapshot, Scope } from '@flektor-io/client';
import { FlektorError, WorkflowRef } from '@flektor-io/core';
import type {
  RuntimeProfileSelector,
  StartExecutionRequest,
  WorkflowRegistration,
} from './runtime-api.js';

export type WorkflowTarget = WorkflowRegistration | WorkflowRef | string;

export type StartOptions = {
  readonly scope?: Scope;
  readonly profile?: RuntimeProfileSelector;
  readonly featureDecisionSnapshot?: FeatureDecisionSnapshot;
  readonly executionId?: string;
  readonly runId?: string;
  readonly requestId?: string;
  readonly idempotencyKey?: string;
  readonly includeNodeOutputs?: boolean;
  readonly timeoutMs?: number;
  readonly definitionLoadTimeoutMs?: number;
  readonly signal?: AbortSignal;
};

export class WorkflowTargetResolver {
  resolve(
    target: WorkflowTarget,
    options: StartOptions,
    defaultScope: Scope,
  ): Pick<StartExecutionRequest, 'workflow' | 'scope'> {
    if (
      options.definitionLoadTimeoutMs !== undefined &&
      (!Number.isInteger(options.definitionLoadTimeoutMs) ||
        options.definitionLoadTimeoutMs < 1 ||
        options.definitionLoadTimeoutMs > 30_000)
    )
      throw new FlektorError(
        'INVALID_INPUT',
        'definition load timeout must be an integer between 1 and 30000 milliseconds',
      );

    let reference: WorkflowRef | undefined;
    let workflow: StartExecutionRequest['workflow'];
    if (typeof target === 'string') {
      if (!target.trim() || target.trim() !== target)
        throw new FlektorError(
          'INVALID_WORKFLOW',
          'Workflow target must be a non-empty trimmed identifier',
        );
      workflow = target;
    } else {
      const source = target instanceof WorkflowRef ? target : target.reference;
      try {
        reference =
          source.version !== undefined
            ? WorkflowRef.version(
                source.workflowId,
                source.version,
                source.namespace,
                source.environment,
              )
            : source.versionTag !== undefined
              ? WorkflowRef.tag(
                  source.workflowId,
                  source.versionTag,
                  source.namespace,
                  source.environment,
                )
              : undefined;
      } catch (cause) {
        throw new FlektorError(
          'INVALID_WORKFLOW',
          'Workflow reference is invalid',
          undefined,
          { cause },
        );
      }
      if (reference === undefined)
        throw new FlektorError(
          'INVALID_WORKFLOW',
          'Workflow reference must select a version or version tag',
        );
      workflow = reference;
    }

    const referenceScope =
      reference === undefined
        ? undefined
        : {
            organization: defaultScope.organization,
            project: reference.namespace,
            environment: reference.environment,
          };
    if (
      referenceScope !== undefined &&
      options.scope !== undefined &&
      !WorkflowTargetResolver.sameScope(referenceScope, options.scope)
    )
      throw new FlektorError(
        'WORKFLOW_REFERENCE_CONFLICT',
        'Workflow reference scope conflicts with start options',
      );

    return {
      workflow,
      scope: referenceScope ?? options.scope ?? defaultScope,
    };
  }

  static sameScope(first: Scope, second: Scope): boolean {
    return (
      first.organization === second.organization &&
      first.project === second.project &&
      first.environment === second.environment
    );
  }
}
