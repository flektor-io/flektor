import type { JsonObject, JsonValue } from '@flektor-io/types';

export type PluginTrust = 'trusted' | 'sandboxed' | 'untrusted';
export type PluginCapability =
  | 'network'
  | 'filesystem'
  | 'secrets'
  | 'state'
  | 'artifacts';

export type ResourceLimits = {
  inputBytes?: number;
  outputBytes?: number;
  memoryBytes?: number;
  executionMs?: number;
};

export type BackendDescriptor = {
  name: string;
  version: string;
  configuration?: JsonObject;
};

export type RustBackendDescriptor =
  | { readonly kind: 'in_process' }
  | { readonly kind: 'grpc'; readonly artifact: string }
  | { readonly kind: 'wasm'; readonly component: string }
  | { readonly kind: 'external'; readonly backendId: string };

export type OperatorDescriptor = {
  readonly kind: string;
  readonly schemaVersion: number;
  readonly label: string;
  readonly description: string;
  readonly category: string;
  readonly icon: string;
  readonly configSchema: JsonObject;
  readonly outputSchema: JsonObject;
  readonly graphRules: JsonObject;
  readonly capabilities?: readonly string[];
  readonly requiredPorts?: readonly string[];
  readonly requiredAssets?: readonly string[];
  readonly executionModes?: readonly PluginExecutionMode[];
  readonly backend?: RustBackendDescriptor;
};

export type PluginExecutionMode =
  | 'embedded'
  | 'in_process'
  | 'sidecar'
  | 'wasm'
  | 'grpc'
  | string;

export type OperatorArtifact = {
  format: string;
  digest: string;
};

export type PackageIdentity = {
  name: string;
  version: string;
  digest?: string;
};

export type OperatorContext = {
  invocation: {
    callId: string;
    attempt: number;
    idempotencyKey?: string;
  };
  workflow?: {
    id: string;
    version: string;
  };
  execution?: {
    executionId: string;
    runId?: string;
  };
  deadlineAt?: number;
  signal: AbortSignal;
  metadata: JsonObject;
  logger: {
    debug(message: string, fields?: JsonObject): void | Promise<void>;
    info(message: string, fields?: JsonObject): void | Promise<void>;
    warn(message: string, fields?: JsonObject): void | Promise<void>;
    error(message: string, fields?: JsonObject): void | Promise<void>;
  };
  secrets: {
    resolve(reference: string): Promise<string | undefined>;
  };
  state: {
    get<T extends JsonValue = JsonValue>(key: string): Promise<T | undefined>;
    set(key: string, value: JsonValue): Promise<void>;
    delete(key: string): Promise<void>;
  };
  capabilities: {
    has(capability: string): boolean;
    invoke(name: string, input: JsonValue): Promise<JsonValue>;
  };
};

export type OperatorManifest = {
  kind?: string;
  name: string;
  version: string;
  package: PackageIdentity;
  inputSchema: JsonObject;
  outputSchema: JsonObject;
  namespace?: string;
  executionModes?: PluginExecutionMode[];
  compatibleBackends?: string[];
  requiredPorts?: string[];
  requiredAssets?: string[];
  artifactDigest?: string;
  artifact?: OperatorArtifact;
  permissions?: string[];
  trust?: PluginTrust;
  capabilities?: PluginCapability[];
  backend?: BackendDescriptor;
  resourceLimits?: ResourceLimits;
  schemaVersion?: string;
  manifestDigest?: string;
};

export type Invocation = {
  invocationId: string;
  operator: string;
  input: JsonValue;
  metadata?: JsonObject;
  deadline?: number;
  signal?: AbortSignal;
  context?: OperatorContext;
};

export type SecretProvider = {
  resolve(
    handle: string,
    invocation?: Invocation,
  ): Uint8Array | Promise<Uint8Array>;
};

export type ArtifactContext = {
  invocationId?: string;
  pluginId?: string;
  namespace?: string;
  tenant?: string;
  deadline?: number;
};

export type ArtifactStore = {
  read(
    reference: JsonValue,
    context: ArtifactContext,
  ): AsyncIterable<Uint8Array> | Iterable<Uint8Array> | Promise<Uint8Array>;
  write(
    reference: JsonValue,
    chunks: AsyncIterable<Uint8Array>,
    context: ArtifactContext,
  ): JsonValue | Promise<JsonValue>;
};

export type CapabilityInvocation = {
  pluginId: string;
  invocationId: string;
  capability: string;
  operation: string;
  deadline?: number;
  idempotencyKey?: string;
  contentType: string;
  payload: Uint8Array;
  signal?: AbortSignal;
};

export type CapabilityOutput = {
  contentType: string;
  payload: Uint8Array;
};

export type CapabilityError = {
  code: string;
  message: string;
  retryable?: boolean;
  terminal?: boolean;
};

export type CapabilityResult = CapabilityOutput | { error: CapabilityError };

export type CapabilityHandler = (
  invocation: CapabilityInvocation,
) => CapabilityResult | Promise<CapabilityResult>;

export type OperatorOutput<Output extends JsonValue = JsonValue> = {
  output: Output;
  metadata?: JsonObject;
};

export type OperatorError = {
  code: string;
  message: string;
  retryable?: boolean;
  details?: JsonValue;
};

export type OperatorResult<Output extends JsonValue = JsonValue> =
  | OperatorOutput<Output>
  | OperatorError;

export type OperatorHandler<
  Input extends JsonValue = JsonValue,
  Output extends JsonValue = JsonValue,
> = {
  manifest: OperatorManifest;
  execute(
    invocation: Invocation & { input: Input },
  ): Promise<OperatorResult<Output>> | OperatorResult<Output>;
};

export function isOperatorError(value: OperatorResult): value is OperatorError {
  return 'code' in value && 'message' in value;
}

export function isCapabilityError(
  value: CapabilityResult,
): value is { error: CapabilityError } {
  return 'error' in value;
}

export function defineOperator<
  Input extends JsonValue,
  Output extends JsonValue,
>(
  manifest: OperatorManifest,
  execute: OperatorHandler<Input, Output>['execute'],
): OperatorHandler<Input, Output> {
  return { manifest, execute };
}
