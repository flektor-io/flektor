import './install-engine.js';

import type { OperatorDefinition } from './runtime-api.js';

export type {
  FlektorOperatorDefinition,
  OperatorDefinition,
} from './runtime-api.js';

export function operator(definition: OperatorDefinition): OperatorDefinition {
  if (!definition.id.trim())
    throw new TypeError('operator id must not be empty');
  return {
    ...definition,
    id: definition.id.trim(),
  };
}

export type {
  PluginHostHealth,
  PluginHostOptions,
} from '@flektor-io/plugin-host';
export {
  createPluginHost,
  createPluginHostServer,
  InMemoryArtifactStore,
  InMemorySecretProvider,
  PluginHost,
  PluginHostError,
  PluginHostServer,
} from '@flektor-io/plugin-host';

export type {
  ArtifactContext,
  ArtifactStore,
  BackendDescriptor,
  CapabilityError,
  CapabilityHandler,
  CapabilityInvocation,
  CapabilityOutput,
  CapabilityResult,
  Invocation,
  OperatorArtifact,
  OperatorDescriptor,
  OperatorError,
  OperatorContext,
  OperatorHandler,
  OperatorManifest,
  OperatorOutput,
  OperatorResult,
  PackageIdentity,
  PluginCapability,
  PluginExecutionMode,
  PluginTrust,
  ResourceLimits,
  RustBackendDescriptor,
  SecretProvider,
} from '@flektor-io/plugins';
export {
  defineOperator,
  isCapabilityError,
  isOperatorError,
  manifestDigest,
  validateManifest,
  validateOperatorDescriptor,
} from '@flektor-io/plugins';
