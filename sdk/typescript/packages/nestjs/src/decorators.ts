import { FlektorControlClient } from '@flektor-io/client';
import type { OperatorManifest } from '@flektor-io/plugins';
import { Inject, SetMetadata, type Type } from '@nestjs/common';
import type { JsonValue } from '@flektor-io/types';
import {
  activityMetadata,
  operatorMetadata,
  queryMetadata,
  signalMetadata,
  updateMetadata,
  type WorkflowOptions,
  type WorkflowRunner,
  workflowMetadata,
} from './metadata.js';

export function Workflow(options: WorkflowOptions): ClassDecorator;
export function Workflow<Input extends JsonValue, Output extends JsonValue>(
  options: WorkflowOptions,
): <Target extends Type<WorkflowRunner<Input, Output>>>(target: Target) => void;
export function Workflow(options: WorkflowOptions): ClassDecorator {
  return SetMetadata(workflowMetadata, options);
}

export function Activity(kind: string): MethodDecorator {
  return SetMetadata(activityMetadata, { kind });
}

export function OperatorHandler(manifest: OperatorManifest): ClassDecorator {
  return SetMetadata(operatorMetadata, manifest);
}

export function Signal(name?: string): MethodDecorator {
  return SetMetadata(signalMetadata, { name });
}

export function Query(name?: string): MethodDecorator {
  return SetMetadata(queryMetadata, { name });
}

export function Update(name?: string): MethodDecorator {
  return SetMetadata(updateMetadata, { name });
}

export function InjectFlektorControlClient(): ParameterDecorator {
  return Inject(FlektorControlClient);
}
