import { type ChildProcess, spawn } from 'node:child_process';
import type { SidecarPackageManifest } from './connectors.js';

export type SidecarHealth = 'starting' | 'ready' | 'stopped' | 'failed';

export type SidecarOptions = {
  readonly manifest: SidecarPackageManifest;
  readonly command: string;
  readonly args?: readonly string[];
  readonly cwd?: string;
  readonly env?: Readonly<Record<string, string>>;
  readonly healthCheck?: () => boolean | Promise<boolean>;
  readonly shutdownTimeoutMs?: number;
};

export class SidecarHandle {
  readonly manifest: SidecarPackageManifest;
  private readonly options: SidecarOptions;
  private child: ChildProcess | undefined;
  private state: SidecarHealth = 'stopped';

  constructor(options: SidecarOptions) {
    this.options = options;
    this.manifest = options.manifest;
  }

  status(): SidecarHealth {
    return this.state;
  }

  async start(): Promise<void> {
    if (this.child && this.state !== 'stopped' && this.state !== 'failed')
      return;
    this.state = 'starting';
    const child = spawn(this.options.command, [...(this.options.args ?? [])], {
      cwd: this.options.cwd,
      env: { ...process.env, ...this.options.env },
      stdio: 'ignore',
    });
    this.child = child;
    child.once('error', () => {
      this.state = 'failed';
    });
    child.once('exit', () => {
      this.state = 'stopped';
      this.child = undefined;
    });
    await new Promise<void>((resolve, reject) => {
      child.once('spawn', resolve);
      child.once('error', reject);
    });
    if (this.child !== child || child.exitCode !== null) {
      this.state = 'failed';
      throw new Error(
        `Sidecar exited during startup: ${this.manifest.namespace}`,
      );
    }
    if (this.options.healthCheck && !(await this.options.healthCheck())) {
      await this.stop();
      this.state = 'failed';
      throw new Error(
        `Sidecar health check failed: ${this.manifest.namespace}`,
      );
    }
    this.state = 'ready';
  }

  async stop(): Promise<void> {
    const child = this.child;
    if (!child) {
      this.state = 'stopped';
      return;
    }
    child.kill('SIGTERM');
    const timeout = this.options.shutdownTimeoutMs ?? 5_000;
    await Promise.race([
      new Promise<void>((resolve) => child.once('exit', () => resolve())),
      new Promise<void>((resolve) =>
        setTimeout(() => {
          child.kill('SIGKILL');
          resolve();
        }, timeout),
      ),
    ]);
    this.state = 'stopped';
    this.child = undefined;
  }
}

export class SidecarSupervisor {
  private readonly sidecars = new Map<string, SidecarHandle>();

  register(options: SidecarOptions): SidecarHandle {
    const key = `${options.manifest.namespace}@${options.manifest.identity.packageVersion}`;
    if (this.sidecars.has(key))
      throw new Error(`Sidecar is already registered: ${key}`);
    const handle = new SidecarHandle(options);
    this.sidecars.set(key, handle);
    return handle;
  }

  get(namespace: string, version?: string): SidecarHandle | undefined {
    return [...this.sidecars.values()].find(
      (sidecar) =>
        sidecar.manifest.namespace === namespace &&
        (version === undefined ||
          sidecar.manifest.identity.packageVersion === version),
    );
  }

  async startAll(): Promise<void> {
    for (const sidecar of this.sidecars.values()) await sidecar.start();
  }

  async stopAll(): Promise<void> {
    await Promise.all(
      [...this.sidecars.values()].map((sidecar) => sidecar.stop()),
    );
  }

  health(): Readonly<Record<string, SidecarHealth>> {
    return Object.fromEntries(
      [...this.sidecars.entries()].map(([key, sidecar]) => [
        key,
        sidecar.status(),
      ]),
    );
  }
}
