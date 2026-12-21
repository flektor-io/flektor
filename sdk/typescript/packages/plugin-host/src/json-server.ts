import {
  createServer,
  type IncomingMessage,
  type Server,
  type ServerResponse,
} from 'node:http';
import { PORT_BRIDGE_MAX_BODY_BYTES } from '@flektor-io/contracts';
import { PluginHost, type PluginHostOptions } from './host.js';

const MAX_BODY_BYTES = PORT_BRIDGE_MAX_BODY_BYTES;

export type PluginHostJsonServerOptions = PluginHostOptions & {
  host?: string;
  port?: number;
};

export class PluginHostJsonServer {
  private server: Server | undefined;

  constructor(
    private readonly host: PluginHost,
    private readonly options: PluginHostJsonServerOptions = {},
  ) {}

  async start(): Promise<void> {
    if (this.server) return;
    this.server = createServer((request, response) => {
      void this.handle(request, response);
    });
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

  private async handle(
    request: IncomingMessage,
    response: ServerResponse,
  ): Promise<void> {
    if (request.method !== 'POST') {
      response.writeHead(405).end();
      return;
    }
    try {
      const body = await readBody(request);
      const value = JSON.parse(body || '{}') as Record<string, unknown>;
      const method = request.url?.split('/').filter(Boolean).pop() ?? 'Execute';
      const result =
        method === 'Execute' || method === 'Invoke' || method === 'Operator'
          ? await this.host.executeWire(value)
          : method === 'Health'
            ? this.host.health()
            : method === 'Describe'
              ? this.host.describe()
              : {
                  code: 'NOT_FOUND',
                  message: `Unknown plugin method: ${method}`,
                };
      writeJson(
        response,
        result,
        'code' in result && 'message' in result ? 400 : 200,
      );
    } catch (error) {
      writeJson(
        response,
        {
          code: 'PLUGIN_HOST_REQUEST_FAILED',
          message: error instanceof Error ? error.message : String(error),
        },
        400,
      );
    }
  }
}

export function createPluginHostJsonServer(
  options: PluginHostJsonServerOptions = {},
): PluginHostJsonServer {
  return new PluginHostJsonServer(new PluginHost(options), options);
}

function readBody(request: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks: Buffer[] = [];
    request.on('data', (chunk: Buffer) => {
      size += chunk.byteLength;
      if (size > MAX_BODY_BYTES) {
        reject(new Error('plugin host request exceeds the 16 MiB limit'));
        request.destroy();
        return;
      }
      chunks.push(chunk);
    });
    request.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    request.on('error', reject);
  });
}

function writeJson(
  response: ServerResponse,
  value: unknown,
  status: number,
): void {
  const body = JSON.stringify(value);
  response.writeHead(status, {
    'content-type': 'application/json',
    'content-length': Buffer.byteLength(body),
  });
  response.end(body);
}
