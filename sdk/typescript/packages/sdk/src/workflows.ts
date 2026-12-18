import { FlektorError, type FlektorErrorCode } from '@flektor-io/core';
import { Schedules } from './schedules.js';
import type {
  ValidationReport,
  WorkflowDefinition,
  WorkflowRegistration,
  Worker,
} from './runtime-api.js';

const DEFAULT_REGISTRATION_CONCURRENCY = 4;
const MAX_REGISTRATION_CONCURRENCY = 64;

export type WorkflowRegistrationBatchOptions = {
  readonly concurrency?: number;
};

export type WorkflowRegistrationBatchItem =
  | {
      readonly index: number;
      readonly outcome: 'registered' | 'already_registered';
      readonly registration: WorkflowRegistration;
    }
  | {
      readonly index: number;
      readonly outcome: 'failed';
      readonly errorCode: FlektorErrorCode;
    };

export class Workflows {
  readonly schedules: Schedules;

  constructor(
    private readonly runtime: Worker,
    private readonly prepareDefinition: (
      definition: WorkflowDefinition,
    ) => WorkflowDefinition = (definition) => definition,
    private readonly validatePreparedDefinition?: (
      definition: WorkflowDefinition,
    ) => void,
  ) {
    this.schedules = new Schedules(runtime);
  }

  validate(definition: WorkflowDefinition): Promise<ValidationReport> {
    return this.runtime.validate(this.prepare(definition));
  }

  register(
    definition: WorkflowDefinition,
    expectedDigest?: string,
  ): Promise<WorkflowRegistration> {
    return this.runtime.register(this.prepare(definition), expectedDigest);
  }

  unregister(workflowId: string, version: string): Promise<boolean> {
    if (!this.runtime.unregisterWorkflow)
      throw new FlektorError(
        'EXECUTION_CONTROL_FAILED',
        'workflow unregister is unavailable on this runtime',
      );
    return this.runtime.unregisterWorkflow(workflowId, version);
  }

  private prepare(definition: WorkflowDefinition): WorkflowDefinition {
    const prepared = this.prepareDefinition(definition);
    this.validatePreparedDefinition?.(prepared);
    return prepared;
  }

  async registerMany(
    definitions: readonly WorkflowDefinition[],
    options: WorkflowRegistrationBatchOptions = {},
  ): Promise<readonly WorkflowRegistrationBatchItem[]> {
    const concurrency = options.concurrency ?? DEFAULT_REGISTRATION_CONCURRENCY;
    if (
      !Number.isSafeInteger(concurrency) ||
      concurrency < 1 ||
      concurrency > MAX_REGISTRATION_CONCURRENCY
    ) {
      throw new RangeError(
        `workflow registration concurrency must be an integer from 1 to ${MAX_REGISTRATION_CONCURRENCY}`,
      );
    }

    const results = new Array<WorkflowRegistrationBatchItem>(
      definitions.length,
    );
    let nextIndex = 0;
    const registerNext = async (): Promise<void> => {
      while (nextIndex < definitions.length) {
        const index = nextIndex;
        nextIndex += 1;
        const definition = definitions[index];
        if (definition === undefined) {
          results[index] = {
            index,
            outcome: 'failed',
            errorCode: 'INVALID_WORKFLOW',
          };
          continue;
        }

        try {
          const registration = await this.register(definition);
          results[index] = {
            index,
            outcome: registration.duplicate
              ? 'already_registered'
              : 'registered',
            registration,
          };
        } catch (error) {
          results[index] = {
            index,
            outcome: 'failed',
            errorCode:
              error instanceof FlektorError
                ? error.code
                : error instanceof TypeError
                  ? 'INVALID_WORKFLOW'
                  : 'WORKFLOW_REGISTRATION_FAILED',
          };
        }
      }
    };

    const workers = Math.min(concurrency, definitions.length);
    await Promise.all(Array.from({ length: workers }, () => registerNext()));
    return results;
  }
}
