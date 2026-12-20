import type {
  ArtifactContext,
  CapabilityInvocation,
  CapabilityResult,
  Invocation,
  OperatorResult,
} from '@flektor-io/plugins';
import type { JsonValue } from '@flektor-io/types';
import type { PluginHost, PluginHostHealth } from './host.js';

export type HandshakeRequest = {
  protocol: string;
  version: string;
  token?: string;
};

export type HandshakeResponse = {
  accepted: boolean;
  protocol: string;
  version: string;
};

export class PluginHostService {
  constructor(private readonly host: PluginHost) {}

  handshake(request: HandshakeRequest): HandshakeResponse {
    return {
      accepted:
        request.protocol === 'flektor.plugin.v1' &&
        this.host.authenticate(request.token),
      protocol: 'flektor.plugin.v1',
      version: '1.0.0',
    };
  }

  describe(token?: string): JsonValue {
    if (!this.host.authenticate(token))
      return { error: { code: 'UNAUTHENTICATED' } };
    return { manifests: this.host.manifests() as unknown as JsonValue };
  }

  execute(invocation: Invocation, token?: string): Promise<OperatorResult> {
    return this.host.execute(invocation, token);
  }

  resolveSecret(handle: string, invocation?: Invocation, token?: string) {
    return this.host.resolveSecret(handle, invocation, token);
  }

  invokeCapability(
    invocation: CapabilityInvocation,
    token?: string,
  ): Promise<CapabilityResult> {
    return this.host.invokeCapability(invocation, token);
  }

  health(token?: string): PluginHostHealth | { status: 'UNAUTHENTICATED' } {
    if (!this.host.authenticate(token)) return { status: 'UNAUTHENTICATED' };
    return this.host.health();
  }

  shutdown(token?: string): { accepted: boolean; status: string } {
    if (!this.host.authenticate(token))
      return { accepted: false, status: 'UNAUTHENTICATED' };
    this.host.stop();
    return { accepted: true, status: 'STOPPED' };
  }
}

export type ArtifactReadServiceRequest = {
  reference: JsonValue;
  context: ArtifactContext;
  token?: string;
};

export type ArtifactWriteServiceRequest = ArtifactReadServiceRequest & {
  chunks: AsyncIterable<Uint8Array>;
};

export class PluginDataService {
  constructor(private readonly host: PluginHost) {}

  openArtifactRead(request: ArtifactReadServiceRequest) {
    return this.host.readArtifact(
      request.reference,
      request.context,
      request.token,
    );
  }

  writeArtifact(request: ArtifactWriteServiceRequest) {
    return this.host.writeArtifact(
      request.reference,
      request.chunks,
      request.context,
      request.token,
    );
  }
}
