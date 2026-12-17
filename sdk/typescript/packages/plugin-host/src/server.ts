import { createServer, type Server } from 'node:http';
import type { ConnectRouter } from '@connectrpc/connect';
import { connectNodeAdapter } from '@connectrpc/connect-node';
import { DescriptorDigest } from '@flektor-io/plugins';
import type {
  ArtifactChunk,
  ArtifactReadRequest,
  DescribeRequest,
  ExecuteRequest,
  HandshakeRequest,
  HealthRequest,
  PluginHostResolveSecretRequest,
  ResolveSecretRequest,
  ShutdownRequest,
  CapabilityInvocation as WireCapabilityInvocation,
} from '../.generated/proto/plugins/host/proto/flektor_plugin_v1_pb.js';
import {
  PluginDataService,
  PluginHostService,
  PluginService,
} from '../.generated/proto/plugins/host/proto/flektor_plugin_v1_pb.js';
import { PluginHost, type PluginHostOptions } from './host.js';
import {
  artifactReference,
  capabilityInvocation,
  capabilityResult,
  connectError,
  contextOf,
  decode,
  encode,
  invocation,
  resultEvent,
} from './server-helpers.js';
import {
  PluginDataService as LocalDataService,
  PluginHostService as LocalHostService,
} from './service.js';

export type PluginHostServerOptions = PluginHostOptions & {
  host?: string;
  port?: number;
};

export class PluginHostServer {
  private server: Server | undefined;
  private readonly service: LocalHostService;
  private readonly dataService: LocalDataService;

  constructor(
    private readonly host: PluginHost,
    private readonly options: PluginHostServerOptions = {},
  ) {
    this.service = new LocalHostService(host);
    this.dataService = new LocalDataService(host);
  }

  async start(): Promise<void> {
    if (this.server) return;
    const handler = connectNodeAdapter({
      routes: (router: ConnectRouter) => {
        const service = this.service;
        const dataService = this.dataService;
        router.service(PluginService, {
          handshake: (request: HandshakeRequest) => {
            const response = this.service.handshake({
              protocol: request.protocol,
              version: request.hostVersion,
              token: request.authToken,
            });
            return {
              pluginId: this.host.manifests()[0]?.package.name ?? 'typescript',
              protocol: response.protocol,
              version: response.version,
              capabilities: [],
              nonce: request.nonce,
            };
          },
          describe: (request: DescribeRequest) => {
            const descriptors = this.host.manifests();
            return {
              packageId: request.packageId,
              packageVersion: request.packageVersion,
              operatorDescriptorsJson: new TextEncoder().encode(
                DescriptorDigest.canonicalJson(descriptors),
              ),
              descriptorsSha256: DescriptorDigest.calculate(descriptors),
            };
          },
          execute: async function* (request: ExecuteRequest) {
            const result = await service.execute(
              invocation(request),
              request.authToken,
            );
            yield resultEvent(result);
          },
          health: (request: HealthRequest) => {
            const health = this.service.health(request.authToken);
            return {
              ready: health.status === 'SERVING',
              message: JSON.stringify(health),
            };
          },
          resolveSecret: async (request: ResolveSecretRequest) => {
            try {
              return {
                value: await service.resolveSecret(
                  request.handle,
                  undefined,
                  request.authToken,
                ),
              };
            } catch (error) {
              throw connectError(error);
            }
          },
          shutdown: (request: ShutdownRequest) => {
            const response = this.service.shutdown(request.authToken);
            return {
              accepted: response.status !== 'UNAUTHENTICATED',
              message: JSON.stringify(response),
            };
          },
        });
        router.service(PluginHostService, {
          resolveSecret: async (request: PluginHostResolveSecretRequest) => {
            try {
              return {
                value: await service.resolveSecret(
                  request.handle,
                  {
                    invocationId: request.invocationId,
                    operator: '',
                    input: null,
                  },
                  request.authToken,
                ),
              };
            } catch (error) {
              throw connectError(error);
            }
          },
          invokeCapability: async (request: WireCapabilityInvocation) =>
            capabilityResult(
              await service.invokeCapability(
                capabilityInvocation(request),
                request.authToken,
              ),
            ),
        });
        router.service(PluginDataService, {
          openArtifactRead: async function* (request: ArtifactReadRequest) {
            try {
              const reference = decode(request.artifactRefJson);
              let sequence = 0;
              for await (const payload of dataService.openArtifactRead({
                reference,
                context: contextOf(request),
                token: request.authToken,
              }))
                yield {
                  payload,
                  sequence: BigInt(sequence++),
                  endOfStream: false,
                };
              yield { sequence: BigInt(sequence), endOfStream: true };
            } catch (error) {
              throw connectError(error);
            }
          },
          writeArtifact: async (request: AsyncIterable<ArtifactChunk>) => {
            try {
              const chunks: Uint8Array[] = [];
              let first: ArtifactChunk | undefined;
              for await (const chunk of request) {
                first ??= chunk;
                chunks.push(chunk.payload);
              }
              const reference = artifactReference(first);
              const writeRequest = {
                reference,
                context: contextOf(first ?? {}),
                ...(first?.authToken ? { token: first.authToken } : {}),
                chunks: (async function* () {
                  yield* chunks;
                })(),
              };
              const result = await dataService.writeArtifact(writeRequest);
              return { partJson: encode(result) };
            } catch (error) {
              throw connectError(error);
            }
          },
        });
      },
    });
    this.server = createServer(handler);
    await new Promise<void>((resolve, reject) => {
      this.server?.once('error', reject);
      this.server?.listen(
        this.options.port ?? 0,
        this.options.host ?? '127.0.0.1',
        resolve,
      );
    });
    this.host.start();
  }

  async stop(): Promise<void> {
    this.host.stop();
    const server = this.server;
    this.server = undefined;
    if (!server) return;
    await new Promise<void>((resolve, reject) =>
      server.close((error) => (error ? reject(error) : resolve())),
    );
  }

  address(): { host: string; port: number } | undefined {
    const address = this.server?.address();
    if (!address || typeof address === 'string') return undefined;
    return { host: address.address, port: address.port };
  }
}

export function createPluginHostServer(
  options: PluginHostServerOptions = {},
): PluginHostServer {
  return new PluginHostServer(new PluginHost(options), options);
}
