import { O as OperatorDefinition, x as FlektorOperatorDefinition } from "./runtime-<chunk>.js";
import { C as RustBackendDescriptor, D as isOperatorError, E as isCapabilityError, S as ResourceLimits, T as defineOperator, _ as OperatorResult, a as CapabilityHandler, b as PluginExecutionMode, c as CapabilityResult, d as OperatorContext, f as OperatorDescriptor, g as OperatorOutput, h as OperatorManifest, i as CapabilityError, l as Invocation, m as OperatorHandler, n as ArtifactStore, o as CapabilityInvocation, p as OperatorError, r as BackendDescriptor, s as CapabilityOutput, t as ArtifactContext, u as OperatorArtifact, v as PackageIdentity, w as SecretProvider, x as PluginTrust, y as PluginCapability } from "./types-<chunk>.js";
import { bi as JsonValue } from "./index-<chunk>.js";
type DiagnosticSeverity = 'error' | 'warning' | 'info';
type Diagnostic = {
  code: string;
  message: string;
  path?: string;
  subject?: string;
  expected?: string;
  actual?: string;
  reference?: string;
  severity: DiagnosticSeverity;
};
type Report<T = unknown> = {
  value?: T;
  diagnostics: Diagnostic[];
  valid: boolean;
};
export declare function validateManifest(manifest: OperatorManifest): Report<OperatorManifest>;
export declare function manifestDigest(manifest: OperatorManifest): string;
export declare function validateOperatorDescriptor(descriptor: OperatorDescriptor): void;
type PluginHostOptions = {
  token?: string;
  secretProvider?: SecretProvider;
  artifactStore?: ArtifactStore;
  capabilityHandlers?: Record<string, CapabilityHandler>;
};
type PluginHostHealth = {
  status: 'SERVING' | 'NOT_SERVING';
  operators: number;
};
export declare class PluginHostError extends Error {
  readonly code: string;
  readonly retryable: boolean;
  constructor(code: string, message: string, retryable?: boolean);
}
export declare class PluginHost {
  private readonly handlers;
  private readonly outcomes;
  private running;
  private readonly token;
  private readonly secretProvider;
  private readonly artifactStore;
  private readonly capabilityHandlers;
  constructor(options?: PluginHostOptions);
  register(handler: OperatorHandler): this;
  authenticate(token?: string): boolean;
  describe(): ReturnType<PluginHost['manifests']>;
  manifests(): OperatorManifest[];
  execute(invocation: Invocation, token?: string): Promise<OperatorResult>;
  executeWire(request: Record<string, unknown>): Promise<OperatorResult>;
  resolveSecret(handle: string, invocation?: Invocation, token?: string): Promise<Uint8Array>;
  invokeCapability(invocation: CapabilityInvocation, token?: string): Promise<CapabilityResult>;
  readArtifact(reference: JsonValue, context: ArtifactContext, token?: string): AsyncIterable<Uint8Array>;
  writeArtifact(reference: JsonValue, chunks: AsyncIterable<Uint8Array>, context: ArtifactContext, token?: string): Promise<JsonValue>;
  health(): PluginHostHealth;
  start(): void;
  stop(): void;
}
export declare function createPluginHost(): PluginHost;
type PluginHostServerOptions = PluginHostOptions & {
  host?: string;
  port?: number;
};
export declare class PluginHostServer {
  private readonly host;
  private readonly options;
  private server;
  private readonly service;
  private readonly dataService;
  constructor(host: PluginHost, options?: PluginHostServerOptions);
  start(): Promise<void>;
  stop(): Promise<void>;
  address(): {
    host: string;
    port: number;
  } | undefined;
}
export declare function createPluginHostServer(options?: PluginHostServerOptions): PluginHostServer;
export declare class InMemorySecretProvider implements SecretProvider {
  private readonly values;
  constructor(entries?: Iterable<readonly [string, string | Uint8Array]>);
  set(handle: string, value: string | Uint8Array): this;
  resolve(handle: string): Uint8Array;
  delete(handle: string): boolean;
  has(handle: string): boolean;
}
export declare class InMemoryArtifactStore implements ArtifactStore {
  private readonly values;
  constructor(entries?: Iterable<readonly [JsonValue, Uint8Array]>);
  set(reference: JsonValue, value: Uint8Array): this;
  has(reference: JsonValue): boolean;
  delete(reference: JsonValue): boolean;
  read(reference: JsonValue, _context: ArtifactContext): AsyncIterable<Uint8Array>;
  write(reference: JsonValue, chunks: AsyncIterable<Uint8Array>, _context: ArtifactContext): Promise<JsonValue>;
}
export declare function operator(definition: OperatorDefinition): OperatorDefinition;
export { type ArtifactContext, type ArtifactStore, type BackendDescriptor, type CapabilityError, type CapabilityHandler, type CapabilityInvocation, type CapabilityOutput, type CapabilityResult, type FlektorOperatorDefinition, type Invocation, type OperatorArtifact, type OperatorContext, type OperatorDefinition, type OperatorDescriptor, type OperatorError, type OperatorHandler, type OperatorManifest, type OperatorOutput, type OperatorResult, type PackageIdentity, type PluginCapability, type PluginExecutionMode, type PluginHostHealth, type PluginHostOptions, type PluginTrust, type ResourceLimits, type RustBackendDescriptor, type SecretProvider, defineOperator, isCapabilityError, isOperatorError };