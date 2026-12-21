import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { FlektorError } from '@flektor-io/core';
import { hostStartFailure } from './native-host-package.js';
import {
  LOOPBACK_DEFAULT_STARTUP_TIMEOUT_MS,
  LOOPBACK_DEFAULT_STOP_DEADLINE_MS,
} from '@flektor-io/contracts';
import type { LoopbackHost, LoopbackHostOptions } from './host.js';

const PROCESS_PROTOCOL = 'flektor.loopback-host.v1';
const PROCESS_VERSION = '1';
const MAX_PROCESS_FRAME_BYTES = 1024 * 1024;
type ProcessExit = {
  readonly code: number | null;
  readonly signal: NodeJS.Signals | null;
};

type Readiness = {
  readonly protocol: string;
  readonly version: string;
  readonly endpoint: string;
  readonly token: string;
  readonly adminEndpoint?: string | null;
  readonly adminToken?: string | null;
};

/** Starts the packaged native Loopback Host in a child process. */
export async function startProcessLoopbackHost(
  options: LoopbackHostOptions,
  signal?: AbortSignal,
  executable = locateProcessHost(),
): Promise<LoopbackHost> {
  if (signal?.aborted)
    throw signal.reason ?? new Error('managed Host startup was cancelled');
  const { bootstrap: configuration, ...processOptions } = options;
  const { profile: _profile, ...nativeBootstrap } = configuration ?? {};
  const bootstrap = Buffer.from(
    JSON.stringify({
      ...processOptions,
      nativeProfile: configuration?.profile ?? 'runtime',
      ...(configuration === undefined ? {} : { bootstrap: nativeBootstrap }),
    }),
    'utf8',
  );
  if (bootstrap.byteLength > MAX_PROCESS_FRAME_BYTES)
    throw hostStartFailure(
      'managed Host process bootstrap exceeds its size limit',
    );

  const child = spawn(executable, ['__managed-loopback-host'], {
    stdio: ['pipe', 'pipe', 'inherit'],
    windowsHide: true,
  });
  const exited = childExit(child);
  try {
    const readiness = await readReadiness(child, bootstrap, options, signal);
    return new ProcessLoopbackHost(
      child,
      exited,
      readiness,
      options.closeTimeoutMs,
    );
  } catch (cause) {
    child.stdin?.destroy();
    child.kill('SIGKILL');
    await exited;
    throw cause;
  }
}

class ProcessLoopbackHost implements LoopbackHost {
  readonly endpoint: string;
  readonly token: string;
  readonly adminEndpoint?: string;
  readonly adminToken?: string;
  readonly connection: Pick<LoopbackHost['connection'], 'endpoint' | 'token'>;
  private stopPromise: Promise<void> | undefined;

  constructor(
    private readonly child: ChildProcess,
    private readonly exited: Promise<ProcessExit>,
    readiness: Readiness,
    private readonly closeTimeoutMs: number | undefined,
  ) {
    this.endpoint = readiness.endpoint;
    this.token = readiness.token;
    if (readiness.adminEndpoint != null)
      this.adminEndpoint = readiness.adminEndpoint;
    if (readiness.adminToken != null) this.adminToken = readiness.adminToken;
    this.connection = { endpoint: this.endpoint, token: this.token };
    this.child.stdin?.on('error', () => {});
  }

  stop(): Promise<void> {
    this.stopPromise ??= this.stopChild();
    return this.stopPromise;
  }

  async workflowCircuitBreakerControl(_request: unknown): Promise<unknown> {
    throw new FlektorError(
      'APP.SDK.CIRCUIT_BREAKER_CONTROL_UNAVAILABLE',
      'workflow circuit-breaker control requires an in-process managed Host',
      undefined,
    );
  }

  private async stopChild(): Promise<void> {
    const childInput = this.child.stdin;
    if (childInput !== null && !childInput.destroyed) {
      childInput.end('{"command":"shutdown"}\n');
    }
    const timeoutMs = this.closeTimeoutMs ?? LOOPBACK_DEFAULT_STOP_DEADLINE_MS;
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const exit = await Promise.race([
        this.exited,
        new Promise<never>((_, reject) => {
          timer = setTimeout(
            () => reject(new Error('managed Host process shutdown timed out')),
            timeoutMs,
          );
        }),
      ]);
      if (exit.code !== 0)
        throw hostStartFailure(
          'managed Host process exited while shutting down',
        );
    } catch (cause) {
      this.child.kill('SIGKILL');
      await this.exited;
      throw hostStartFailure(
        'managed Host process did not stop before its deadline',
        cause,
      );
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }
}

function readReadiness(
  child: ChildProcess,
  bootstrap: Buffer,
  options: LoopbackHostOptions,
  signal?: AbortSignal,
): Promise<Readiness> {
  const childInput = child.stdin;
  const childOutput = child.stdout;
  if (childInput === null || childOutput === null)
    return Promise.reject(
      hostStartFailure('managed Host process pipes are unavailable'),
    );
  return new Promise<Readiness>((resolveReady, rejectReady) => {
    let settled = false;
    let frame = Buffer.alloc(0);
    let timer: ReturnType<typeof setTimeout> | undefined;
    const cleanup = (): void => {
      childOutput.off('data', onData);
      child.off('error', onError);
      child.off('exit', onExit);
      signal?.removeEventListener('abort', onAbort);
      if (timer !== undefined) clearTimeout(timer);
    };
    const settle = (action: () => void): void => {
      if (settled) return;
      settled = true;
      cleanup();
      action();
    };
    const fail = (cause: unknown): void => settle(() => rejectReady(cause));
    const onData = (chunk: Buffer | string): void => {
      const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      const newline = bytes.indexOf(0x0a);
      const first = newline < 0 ? bytes : bytes.subarray(0, newline);
      if (frame.byteLength + first.byteLength > MAX_PROCESS_FRAME_BYTES) {
        fail(
          hostStartFailure(
            'managed Host process readiness exceeds its size limit',
          ),
        );
        return;
      }
      frame = Buffer.concat([frame, first]);
      if (newline < 0) return;
      let value: unknown;
      try {
        value = JSON.parse(frame.toString('utf8')) as unknown;
      } catch (cause) {
        fail(
          hostStartFailure('managed Host process readiness is invalid', cause),
        );
        return;
      }
      if (!isReadiness(value)) {
        fail(hostStartFailure('managed Host process readiness is invalid'));
        return;
      }
      settle(() => resolveReady(value));
    };
    const onError = (cause: Error): void =>
      fail(
        hostStartFailure('managed Host process could not be started', cause),
      );
    const onExit = (): void =>
      fail(hostStartFailure('managed Host process exited before readiness'));
    const onAbort = (): void =>
      fail(signal?.reason ?? new Error('managed Host startup was cancelled'));

    childOutput.on('data', onData);
    child.once('error', onError);
    child.once('exit', onExit);
    signal?.addEventListener('abort', onAbort, { once: true });
    if (signal?.aborted) {
      onAbort();
      return;
    }
    const startupTimeoutMs =
      options.startupTimeoutMs ?? LOOPBACK_DEFAULT_STARTUP_TIMEOUT_MS;
    timer = setTimeout(
      () => fail(hostStartFailure('managed Host process startup timed out')),
      startupTimeoutMs,
    );
    childInput.write(Buffer.concat([bootstrap, Buffer.from('\n')]));
  });
}

function isReadiness(value: unknown): value is Readiness {
  if (typeof value !== 'object' || value === null) return false;
  const readiness = value as Partial<Readiness>;
  return (
    readiness.protocol === PROCESS_PROTOCOL &&
    readiness.version === PROCESS_VERSION &&
    typeof readiness.endpoint === 'string' &&
    readiness.endpoint.length > 0 &&
    typeof readiness.token === 'string' &&
    readiness.token.length > 0 &&
    (readiness.adminEndpoint === undefined ||
      readiness.adminEndpoint === null ||
      typeof readiness.adminEndpoint === 'string') &&
    (readiness.adminToken === undefined ||
      readiness.adminToken === null ||
      typeof readiness.adminToken === 'string')
  );
}

function childExit(child: ChildProcess): Promise<ProcessExit> {
  return new Promise<ProcessExit>((resolveExit) => {
    child.once('exit', (code, signal) => resolveExit({ code, signal }));
    child.once('error', () => resolveExit({ code: null, signal: null }));
  });
}

function locateProcessHost(): string {
  const override = process.env.FLEKTOR_ENGINE_HOST_BIN;
  if (override !== undefined) {
    const path = resolve(override);
    if (existsSync(path)) return path;
    throw hostStartFailure('FLEKTOR_ENGINE_HOST_BIN does not name a file');
  }
  const executableName =
    process.platform === 'win32'
      ? 'flektor-process-host.exe'
      : 'flektor-process-host';
  const candidates = [
    resolve(process.cwd(), 'target/debug', executableName),
    resolve(process.cwd(), 'target/release', executableName),
    resolve(import.meta.dirname, '../../../../../target/debug', executableName),
    resolve(
      import.meta.dirname,
      '../../../../../target/release',
      executableName,
    ),
  ];
  const executable = candidates.find((candidate) => existsSync(candidate));
  if (executable !== undefined) return executable;
  throw hostStartFailure(
    'managed process launcher is unavailable; set FLEKTOR_ENGINE_HOST_BIN or install the platform runtime asset',
  );
}
