import { createServer } from 'node:http';
import {
  createServer as createHttp2Server,
  type ServerHttp2Stream,
} from 'node:http2';
import { readFile } from 'node:fs/promises';
import { gzipSync } from 'node:zlib';
import { describe, expect, it } from 'bun:test';
import { ConnectRpcTransport, ResponseLimits } from '../connect.js';

const fixturePath = new URL(
  '../../../../../metadata/conformance/response-limit-conformance.json',
  import.meta.url,
);
const methodPath = '/flektor.control.v1.ControlService/GetInfo';
const streamMethodPath = '/flektor.control.v1.ControlService/WatchExecution';

namespace ConnectStreamFixture {
  export function responseFrame(cursor: number, size: number): Buffer {
    const prefix = Buffer.from(`{"cursor":"${cursor}","padding":"`);
    const suffix = Buffer.from('"}');
    const payload = Buffer.concat([
      prefix,
      Buffer.alloc(size - prefix.byteLength - suffix.byteLength, 120),
      suffix,
    ]);
    const header = Buffer.alloc(5);
    header.writeUInt32BE(payload.byteLength, 1);
    return Buffer.concat([header, payload]);
  }

  export function endFrame(): Buffer {
    const payload = Buffer.from('{}');
    const header = Buffer.alloc(5);
    header[0] = 2;
    header.writeUInt32BE(payload.byteLength, 1);
    return Buffer.concat([header, payload]);
  }
}

describe('response limits', () => {
  it('accepts the exact unary response boundary from the shared fixture', async () => {
    // Arrange
    const fixture = JSON.parse(await readFile(fixturePath, 'utf8')) as {
      cases: Array<{ name: string; bytes: number; expect: string }>;
    };
    const exact = fixture.cases.find((testCase) => testCase.name === 'exact');
    expect(exact).toBeDefined();
    const size = exact?.bytes ?? 0;
    const prefix = Buffer.from('{"version":"1","padding":"');
    const suffix = Buffer.from('"}');
    const body = Buffer.concat([
      prefix,
      Buffer.alloc(size - prefix.byteLength - suffix.byteLength, 120),
      suffix,
    ]);
    const server = createServer((_request, response) => {
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end(body);
    });
    await new Promise<void>((resolve) =>
      server.listen(0, '127.0.0.1', resolve),
    );
    const address = server.address();
    if (address === null || typeof address === 'string')
      throw new Error('HTTP server did not bind');
    const client = new ConnectRpcTransport({
      baseUrl: `http://127.0.0.1:${address.port}`,
    });

    // Act
    const result = await client.unary(methodPath, {
      scope: {},
    });

    // Assert
    expect(body.byteLength).toBe(size);
    expect((result as Record<string, unknown>).version).toBe('1');
    await new Promise<void>((resolve, reject) =>
      server.close((error) => (error ? reject(error) : resolve())),
    );
  });

  it('rejects one extra unary byte over HTTP/1.1 and HTTP/2', async () => {
    // Arrange
    const fixture = JSON.parse(await readFile(fixturePath, 'utf8')) as {
      cases: Array<{ name: string; bytes: number; expect: string }>;
    };
    const oversized = fixture.cases.find(
      (testCase) => testCase.name === 'overByOne',
    );
    expect(oversized).toBeDefined();
    const size = oversized?.bytes ?? 0;
    const versions = ['1.1', '2'] as const;

    // Act
    for (const httpVersion of versions) {
      if (httpVersion === '1.1') {
        const server = createServer((_request, response) => {
          response.writeHead(200, { 'content-type': 'application/json' });
          response.end(Buffer.alloc(size, 120));
        });
        await new Promise<void>((resolve) =>
          server.listen(0, '127.0.0.1', resolve),
        );
        const address = server.address();
        if (address === null || typeof address === 'string')
          throw new Error('HTTP server did not bind');
        const client = new ConnectRpcTransport({
          baseUrl: `http://127.0.0.1:${address.port}`,
          httpVersion,
        });
        await expect(
          client.unary(methodPath, { scope: {} }),
        ).rejects.toMatchObject({
          code: oversized?.expect,
          details: { limitBytes: 8 * 1024 * 1024 },
        });
        await new Promise<void>((resolve, reject) =>
          server.close((error) => (error ? reject(error) : resolve())),
        );
        continue;
      }
      const server = createHttp2Server();
      server.on('stream', (stream: ServerHttp2Stream) => {
        const header = Buffer.alloc(5);
        header.writeUInt32BE(size, 1);
        stream.respond({ ':status': 200, 'content-type': 'application/grpc' });
        stream.end(Buffer.concat([header, Buffer.alloc(size, 120)]));
      });
      await new Promise<void>((resolve) =>
        server.listen(0, '127.0.0.1', resolve),
      );
      const address = server.address();
      if (address === null || typeof address === 'string')
        throw new Error('HTTP/2 server did not bind');
      const client = new ConnectRpcTransport({
        baseUrl: `http://127.0.0.1:${address.port}`,
        httpVersion,
      });
      await expect(
        client.unary(methodPath, { scope: {} }),
      ).rejects.toMatchObject({
        code: oversized?.expect,
        details: { limitBytes: 8 * 1024 * 1024 },
      });
      await new Promise<void>((resolve, reject) =>
        server.close((error) => (error ? reject(error) : resolve())),
      );
    }

    // Assert
    expect(versions).toEqual(['1.1', '2']);
  });

  it('truncates oversized HTTP error diagnostics and retains the HTTP status', async () => {
    // Arrange
    const fixture = JSON.parse(await readFile(fixturePath, 'utf8')) as {
      error: { default: number };
      cases: Array<{
        name: string;
        bytes: number;
        status: number;
        expect: string;
      }>;
    };
    const errorCase = fixture.cases.find(
      (testCase) => testCase.name === 'errorOverflow',
    );
    expect(errorCase).toBeDefined();
    const body = Buffer.concat([
      Buffer.from(
        '{"scope":"sdk","code":"INTERNAL","message":"password=secret"}',
      ),
      Buffer.alloc(errorCase?.bytes ?? 0, 120),
    ]);
    const server = createServer((_request, response) => {
      response.writeHead(errorCase?.status ?? 500, {
        'content-type': 'application/json',
      });
      response.end(body);
    });
    await new Promise<void>((resolve) =>
      server.listen(0, '127.0.0.1', resolve),
    );
    const address = server.address();
    if (address === null || typeof address === 'string')
      throw new Error('HTTP server did not bind');
    const client = new ConnectRpcTransport({
      baseUrl: `http://127.0.0.1:${address.port}`,
    });

    // Act
    let caught: unknown;
    try {
      await client.unary(methodPath, { scope: {} });
    } catch (error) {
      caught = error;
    }

    // Assert
    expect(caught).toMatchObject({
      code: 'TRANSPORT_ERROR',
      transportStatus: errorCase?.status,
      details: { truncated: true },
    });
    expect((caught as Error).message).toContain('[truncated]');
    expect((caught as Error).message).not.toContain('secret');
    expect(body.byteLength).toBeGreaterThan(fixture.error.default);
    await new Promise<void>((resolve, reject) =>
      server.close((error) => (error ? reject(error) : resolve())),
    );
  });

  it('bounds decompressed error diagnostics', async () => {
    // Arrange
    const body = gzipSync(
      Buffer.from(
        `{"message":"password=secret","padding":"${'x'.repeat(128 * 1024)}"}`,
      ),
    );
    const server = createServer((_request, response) => {
      response.writeHead(503, {
        'content-type': 'application/json',
        'content-encoding': 'gzip',
      });
      response.end(body);
    });
    await new Promise<void>((resolve) =>
      server.listen(0, '127.0.0.1', resolve),
    );
    const address = server.address();
    if (address === null || typeof address === 'string')
      throw new Error('HTTP server did not bind');
    const client = new ConnectRpcTransport({
      baseUrl: `http://127.0.0.1:${address.port}`,
    });

    // Act
    let caught: unknown;
    try {
      await client.unary(methodPath, { scope: {} });
    } catch (error) {
      caught = error;
    }

    // Assert
    expect(caught).toMatchObject({
      code: 'TRANSPORT_ERROR',
      transportStatus: 503,
      details: { truncated: true },
    });
    expect((caught as Error).message).toContain('[truncated]');
    expect((caught as Error).message).not.toContain('secret');
    await new Promise<void>((resolve, reject) =>
      server.close((error) => (error ? reject(error) : resolve())),
    );
  });

  it('accepts exact stream frames while the cumulative stream exceeds the unary limit', async () => {
    // Arrange
    const fixture = JSON.parse(await readFile(fixturePath, 'utf8')) as {
      normal: { default: number };
      frame: { maximum: number };
    };
    const frames = Array.from({ length: 9 }, (_, index) =>
      ConnectStreamFixture.responseFrame(index + 1, fixture.frame.maximum),
    );
    const body = Buffer.concat([...frames, ConnectStreamFixture.endFrame()]);
    const server = createServer((_request, response) => {
      response.writeHead(200, { 'content-type': 'application/connect+json' });
      response.end(body);
    });
    await new Promise<void>((resolve) =>
      server.listen(0, '127.0.0.1', resolve),
    );
    const address = server.address();
    if (address === null || typeof address === 'string')
      throw new Error('HTTP server did not bind');
    const client = new ConnectRpcTransport({
      baseUrl: `http://127.0.0.1:${address.port}`,
    });

    // Act
    const messages = [];
    for await (const message of client.stream<{ cursor: string }>(
      streamMethodPath,
      {
        scope: {
          organization: 'test-org',
          project: 'default',
          environment: 'default',
        },
        executionId: 'execution-1',
        runId: 'run-1',
      },
    ))
      messages.push(message);

    // Assert
    expect(body.byteLength).toBeGreaterThan(fixture.normal.default);
    expect(messages).toHaveLength(9);
    expect(messages.at(-1)?.cursor).toBe('9');
    await new Promise<void>((resolve, reject) =>
      server.close((error) => (error ? reject(error) : resolve())),
    );
  });

  it('rejects a stream frame that exceeds the shared frame limit by one byte', async () => {
    // Arrange
    const fixture = JSON.parse(await readFile(fixturePath, 'utf8')) as {
      cases: Array<{ name: string; bytes: number }>;
    };
    const overByOne = fixture.cases.find(
      (testCase) => testCase.name === 'eventFrameOverByOne',
    );
    expect(overByOne).toBeDefined();
    const body = Buffer.concat([
      ConnectStreamFixture.responseFrame(1, overByOne?.bytes ?? 0),
      ConnectStreamFixture.endFrame(),
    ]);
    const server = createServer((_request, response) => {
      response.writeHead(200, { 'content-type': 'application/connect+json' });
      response.end(body);
    });
    await new Promise<void>((resolve) =>
      server.listen(0, '127.0.0.1', resolve),
    );
    const address = server.address();
    if (address === null || typeof address === 'string')
      throw new Error('HTTP server did not bind');
    const client = new ConnectRpcTransport({
      baseUrl: `http://127.0.0.1:${address.port}`,
    });

    // Act
    let caught: unknown;
    try {
      for await (const _message of client.stream(streamMethodPath, {
        scope: {
          organization: 'test-org',
          project: 'default',
          environment: 'default',
        },
        executionId: 'execution-1',
        runId: 'run-1',
      }))
        void _message;
    } catch (error) {
      caught = error;
    }

    // Assert
    expect(caught).toMatchObject({ code: 'ENGINE_INVALID_RESPONSE' });
    await new Promise<void>((resolve, reject) =>
      server.close((error) => (error ? reject(error) : resolve())),
    );
  });

  it('validates configurable response limits against the shared fixture', async () => {
    // Arrange
    const fixture = JSON.parse(await readFile(fixturePath, 'utf8')) as {
      normal: { minimum: number; maximum: number };
      error: { minimum: number; maximum: number };
    };

    // Act
    const limits = new ResponseLimits(
      fixture.normal.minimum,
      fixture.error.maximum,
    );
    let caught: unknown;
    try {
      new ResponseLimits(fixture.normal.minimum - 1, fixture.error.minimum);
    } catch (error) {
      caught = error;
    }

    // Assert
    expect(limits.responseMaxBytes).toBe(fixture.normal.minimum);
    expect(limits.errorResponseMaxBytes).toBe(fixture.error.maximum);
    expect(caught).toMatchObject({
      code: 'INVALID_INPUT',
      scope: 'engine',
      details: { field: 'responseMaxBytes' },
    });
  });
});
