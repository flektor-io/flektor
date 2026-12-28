import {
  type ArtifactContext,
  type ArtifactStore,
  type CapabilityHandler,
  type CapabilityInvocation,
  type CapabilityResult,
  type Invocation,
  type OperatorHandler,
  type OperatorResult,
  type SecretProvider,
  validateManifest,
} from '@flektor-io/plugins';
import type { JsonObject, JsonValue } from '@flektor-io/types';

export type PluginHostOptions = {
  token?: string;
  secretProvider?: SecretProvider;
  artifactStore?: ArtifactStore;
  capabilityHandlers?: Record<string, CapabilityHandler>;
};

export type PluginHostHealth = {
  status: 'SERVING' | 'NOT_SERVING';
  operators: number;
};

export class PluginHostError extends Error {
  constructor(
    readonly code: string,
    message: string,
    readonly retryable = false,
  ) {
    super(message);
    this.name = 'PluginHostError';
  }
}

export class PluginHost {
  private readonly handlers = new Map<string, OperatorHandler>();
  private readonly outcomes = new Map<string, OperatorResult>();
  private running = false;
  private readonly token: string | undefined;
  private readonly secretProvider: SecretProvider | undefined;
  private readonly artifactStore: ArtifactStore | undefined;
  private readonly capabilityHandlers: Record<string, CapabilityHandler>;

  constructor(options: PluginHostOptions = {}) {
    this.token = options.token;
    this.secretProvider = options.secretProvider;
    this.artifactStore = options.artifactStore;
    this.capabilityHandlers = options.capabilityHandlers ?? {};
  }

  register(handler: OperatorHandler): this {
    const report = validateManifest(handler.manifest);
    if (!report.valid)
      throw new Error(
        report.diagnostics.map((item) => item.message).join('; '),
      );
    if (this.handlers.has(handler.manifest.name))
      throw new Error(`Duplicate plugin operator: ${handler.manifest.name}`);
    this.handlers.set(handler.manifest.name, handler);
    return this;
  }

  authenticate(token?: string): boolean {
    return this.token === undefined || token === this.token;
  }

  describe(): ReturnType<PluginHost['manifests']> {
    return this.manifests();
  }

  manifests() {
    return [...this.handlers.values()].map((handler) => handler.manifest);
  }

  async execute(
    invocation: Invocation,
    token?: string,
  ): Promise<OperatorResult> {
    if (!this.authenticate(token))
      return { code: 'UNAUTHENTICATED', message: 'Invalid plugin host token' };
    if (invocation.signal?.aborted)
      return { code: 'CANCELLED', message: 'Plugin invocation was cancelled' };
    const handler = this.handlers.get(invocation.operator);
    if (!handler)
      return {
        code: 'NOT_FOUND',
        message: `Unknown operator: ${invocation.operator}`,
      };
    const replayKey = invocation.invocationId;
    const replayed =
      replayKey === undefined ? undefined : this.outcomes.get(replayKey);
    if (replayed !== undefined) return replayed;
    if (
      invocation.deadline !== undefined &&
      invocation.deadline - Date.now() <= 0
    )
      return { code: 'DEADLINE_EXCEEDED', message: 'Plugin deadline exceeded' };
    const result = Promise.resolve()
      .then(() => handler.execute(invocation))
      .catch(
        (error): OperatorResult => ({
          code: 'OPERATOR_FAILED',
          message: error instanceof Error ? error.message : String(error),
        }),
      )
      .then((value) => {
        if (replayKey !== undefined) this.outcomes.set(replayKey, value);
        return value;
      });
    if (invocation.deadline === undefined) return result;
    const remaining = invocation.deadline - Date.now();
    if (remaining <= 0)
      return { code: 'DEADLINE_EXCEEDED', message: 'Plugin deadline exceeded' };
    return new Promise<OperatorResult>((resolve) => {
      const timer = setTimeout(
        () =>
          resolve({
            code: 'DEADLINE_EXCEEDED',
            message: 'Plugin deadline exceeded',
          }),
        remaining,
      );
      result.then((value) => {
        clearTimeout(timer);
        resolve(value);
      });
    });
  }

  async executeWire(request: Record<string, unknown>): Promise<OperatorResult> {
    const protocol = request.protocol;
    if (
      protocol !== undefined &&
      protocol !== 'flektor.operator.v1' &&
      protocol !== 'flektor.plugin.v1'
    )
      return {
        code: 'PROTOCOL_UNSUPPORTED',
        message: `Unsupported operator protocol: ${String(protocol)}`,
      };
    if (
      request.protocolVersion !== undefined &&
      Number(request.protocolVersion) !== 1
    )
      return {
        code: 'PROTOCOL_VERSION_UNSUPPORTED',
        message: `Unsupported operator protocol version: ${String(request.protocolVersion)}`,
      };
    const operator = String(
      request.operatorKind ?? request.operator ?? request.extensionId ?? '',
    );
    const registeredOperator = [...this.handlers.keys()].find(
      (name) => name.toUpperCase() === operator.toUpperCase(),
    );
    const handler =
      registeredOperator === undefined
        ? undefined
        : this.handlers.get(registeredOperator);
    if (!handler)
      return { code: 'NOT_FOUND', message: `Unknown operator: ${operator}` };
    const requestedVersion = request.operatorVersion;
    const manifestSchemaVersion = handler.manifest.schemaVersion;
    if (
      requestedVersion !== undefined &&
      manifestSchemaVersion !== undefined &&
      String(requestedVersion) !== String(manifestSchemaVersion)
    )
      return {
        code: 'OPERATOR_VERSION_UNSUPPORTED',
        message: `Operator ${operator} does not support version ${String(requestedVersion)}`,
      };
    const metadata = (request.context ?? request.metadata) as
      | JsonObject
      | undefined;
    const result = await this.execute(
      {
        invocationId: String(request.invocationId ?? ''),
        operator: registeredOperator ?? operator,
        input: (request.input ?? request.resolvedInput ?? null) as JsonValue,
        ...(typeof request.deadlineMs === 'number'
          ? { deadline: Date.now() + request.deadlineMs }
          : {}),
        ...(metadata === undefined ? {} : { metadata }),
      },
      typeof request.authToken === 'string' ? request.authToken : undefined,
    );
    return result;
  }

  async resolveSecret(
    handle: string,
    invocation?: Invocation,
    token?: string,
  ): Promise<Uint8Array> {
    if (!this.authenticate(token))
      throw new PluginHostError('UNAUTHENTICATED', 'Invalid plugin host token');
    if (!this.secretProvider)
      throw new PluginHostError(
        'SECRET_UNAVAILABLE',
        'Secret provider is not configured',
      );
    try {
      return await this.secretProvider.resolve(handle, invocation);
    } catch (error) {
      throw new PluginHostError(
        'SECRET_UNAVAILABLE',
        error instanceof Error ? error.message : String(error),
      );
    }
  }

  async invokeCapability(
    invocation: CapabilityInvocation,
    token?: string,
  ): Promise<CapabilityResult> {
    if (!this.authenticate(token))
      return {
        error: {
          code: 'UNAUTHENTICATED',
          message: 'Invalid plugin host token',
          terminal: true,
        },
      };
    if (invocation.signal?.aborted)
      return {
        error: {
          code: 'CANCELLED',
          message: 'Capability invocation was cancelled',
          retryable: true,
        },
      };
    const handler =
      this.capabilityHandlers[
        `${invocation.capability}.${invocation.operation}`
      ] ??
      this.capabilityHandlers[invocation.operation] ??
      this.capabilityHandlers[invocation.capability];
    if (!handler)
      return {
        error: {
          code: 'NOT_FOUND',
          message: `Unknown capability: ${invocation.capability}/${invocation.operation}`,
          terminal: true,
        },
      };
    const remaining =
      invocation.deadline === undefined
        ? undefined
        : invocation.deadline - Date.now();
    if (remaining !== undefined && remaining <= 0)
      return {
        error: {
          code: 'DEADLINE_EXCEEDED',
          message: 'Capability deadline exceeded',
          retryable: true,
        },
      };
    const result = Promise.resolve()
      .then(() => handler(invocation))
      .catch(
        (error): CapabilityResult => ({
          error: {
            code: 'CAPABILITY_FAILED',
            message: error instanceof Error ? error.message : String(error),
          },
        }),
      );
    if (remaining === undefined) return result;
    return new Promise<CapabilityResult>((resolve) => {
      const timer = setTimeout(
        () =>
          resolve({
            error: {
              code: 'DEADLINE_EXCEEDED',
              message: 'Capability deadline exceeded',
              retryable: true,
            },
          }),
        remaining,
      );
      result.then((value) => {
        clearTimeout(timer);
        resolve(value);
      });
    });
  }

  async *readArtifact(
    reference: JsonValue,
    context: ArtifactContext,
    token?: string,
  ): AsyncIterable<Uint8Array> {
    if (!this.authenticate(token))
      throw new PluginHostError('UNAUTHENTICATED', 'Invalid plugin host token');
    if (!this.artifactStore)
      throw new PluginHostError(
        'ARTIFACT_UNAVAILABLE',
        'Artifact store is not configured',
      );
    try {
      const value = await this.artifactStore.read(reference, context);
      if (value instanceof Uint8Array) {
        yield value;
        return;
      }
      if (Symbol.asyncIterator in Object(value)) {
        for await (const chunk of value as AsyncIterable<Uint8Array>)
          yield chunk;
        return;
      }
      for (const chunk of value as Iterable<Uint8Array>) yield chunk;
    } catch (error) {
      throw new PluginHostError(
        'ARTIFACT_UNAVAILABLE',
        error instanceof Error ? error.message : String(error),
      );
    }
  }

  async writeArtifact(
    reference: JsonValue,
    chunks: AsyncIterable<Uint8Array>,
    context: ArtifactContext,
    token?: string,
  ): Promise<JsonValue> {
    if (!this.authenticate(token))
      throw new PluginHostError('UNAUTHENTICATED', 'Invalid plugin host token');
    if (!this.artifactStore)
      throw new PluginHostError(
        'ARTIFACT_UNAVAILABLE',
        'Artifact store is not configured',
      );
    return this.artifactStore.write(reference, chunks, context);
  }

  health(): PluginHostHealth {
    return {
      status: this.running ? 'SERVING' : 'NOT_SERVING',
      operators: this.handlers.size,
    };
  }

  start(): void {
    this.running = true;
  }

  stop(): void {
    this.running = false;
  }
}
