import {
  cpSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join, relative, resolve } from 'node:path';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

type PackageManifest = Record<string, unknown>;
type ManifestSnapshot = Map<string, string>;

const dependencySections = [
  'dependencies',
  'devDependencies',
  'peerDependencies',
  'optionalDependencies',
] as const;
const exactVersionPattern =
  /^v?\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$/;
const versionTokenPattern =
  /(?:^|[\s,(])(?:(\^|~|>=|>|<=|<|=)\s*)?v?(\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?)/g;

export class SemanticVersion {
  private constructor(
    private readonly major: number,
    private readonly minor: number,
    private readonly patch: number,
    private readonly prerelease: string,
  ) {}

  static parse(value: string): SemanticVersion {
    const match = value.match(
      /^(?:v)?(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?(?:\+[0-9A-Za-z.-]+)?$/,
    );
    if (!match) {
      throw new Error(`Unsupported semantic version: ${value}`);
    }
    return new SemanticVersion(
      Number(match[1]),
      Number(match[2]),
      Number(match[3]),
      match[4] ?? '',
    );
  }

  compare(other: SemanticVersion): number {
    for (const [left, right] of [
      [this.major, other.major],
      [this.minor, other.minor],
      [this.patch, other.patch],
    ]) {
      if (left !== right) {
        return left < right ? -1 : 1;
      }
    }
    if (this.prerelease === other.prerelease) {
      return 0;
    }
    if (!this.prerelease) {
      return 1;
    }
    if (!other.prerelease) {
      return -1;
    }
    return this.prerelease.localeCompare(other.prerelease, undefined, {
      numeric: true,
    });
  }

  toString(): string {
    return `${this.major}.${this.minor}.${this.patch}${this.prerelease ? `-${this.prerelease}` : ''}`;
  }
}

export class DependencyRange {
  constructor(
    private readonly packageName: string,
    private readonly declaredRange: string,
  ) {}

  minimum(): string | undefined {
    const range = this.declaredRange.trim();
    if (this.isNonRegistryRange(range) || exactVersionPattern.test(range)) {
      return undefined;
    }
    const partial = range.match(
      /^v?(\d+)(?:\.(\d+|[xX*]))?(?:\.(\d+|[xX*]))?$/,
    );
    if (
      partial &&
      (partial[2] === undefined ||
        partial[3] === undefined ||
        /[xX*]/.test(partial[2]) ||
        /[xX*]/.test(partial[3]))
    ) {
      const minor =
        partial[2] !== undefined && /^\d+$/.test(partial[2]) ? partial[2] : '0';
      const patch =
        partial[3] !== undefined && /^\d+$/.test(partial[3]) ? partial[3] : '0';
      return `${partial[1]}.${minor}.${patch}`;
    }
    const candidates: SemanticVersion[] = [];
    for (const branch of range.split('||')) {
      const branchCandidates: SemanticVersion[] = [];
      for (const match of branch.matchAll(versionTokenPattern)) {
        const operator = match[1] ?? '';
        if (operator === '>' || operator === '<' || operator === '<=') {
          continue;
        }
        branchCandidates.push(SemanticVersion.parse(match[2]));
      }
      if (branchCandidates.length === 0) {
        throw new Error(
          `Cannot derive the declared range minimum for ${this.packageName}: ${range}`,
        );
      }
      candidates.push(
        branchCandidates.reduce((minimum, candidate) =>
          candidate.compare(minimum) < 0 ? candidate : minimum,
        ),
      );
    }
    return candidates
      .reduce((minimum, candidate) =>
        candidate.compare(minimum) < 0 ? candidate : minimum,
      )
      .toString();
  }

  private isNonRegistryRange(range: string): boolean {
    return [
      'workspace:',
      'file:',
      'link:',
      'catalog:',
      'git+',
      'http:',
      'https:',
      'npm:',
    ].some((prefix) => range.startsWith(prefix));
  }
}

export class RangeMatrix {
  constructor(
    private readonly sourceRoot = resolve(
      fileURLToPath(new URL('..', import.meta.url)),
    ),
  ) {}

  minimumManifest(): ManifestSnapshot {
    return this.transformManifests(true);
  }

  maximumManifest(): ManifestSnapshot {
    return this.transformManifests(false);
  }

  async run(): Promise<void> {
    const scenarios = [
      { name: 'minimum', manifests: this.minimumManifest() },
      { name: 'maximum', manifests: this.maximumManifest() },
    ];
    for (const scenario of scenarios) {
      await this.installAndTest(scenario.name, scenario.manifests);
    }
  }

  private transformManifests(useMinimums: boolean): ManifestSnapshot {
    const snapshot = new Map<string, string>();
    for (const manifestPath of this.manifestPaths()) {
      const manifest = JSON.parse(
        readFileSync(manifestPath, 'utf8'),
      ) as PackageManifest;
      if (useMinimums) {
        for (const section of dependencySections) {
          const dependencies = manifest[section];
          if (
            !dependencies ||
            typeof dependencies !== 'object' ||
            Array.isArray(dependencies)
          ) {
            continue;
          }
          for (const [name, range] of Object.entries(dependencies)) {
            if (typeof range !== 'string') {
              throw new Error(
                `Invalid dependency range for ${name} in ${manifestPath}`,
              );
            }
            const minimum = new DependencyRange(name, range).minimum();
            if (minimum) {
              (dependencies as Record<string, string>)[name] = minimum;
            }
          }
        }
      }
      snapshot.set(
        relative(this.sourceRoot, manifestPath),
        `${JSON.stringify(manifest, null, 2)}\n`,
      );
    }
    return snapshot;
  }

  private manifestPaths(): string[] {
    const packageRoot = join(this.sourceRoot, 'packages');
    const packages = readdirSync(packageRoot, { withFileTypes: true })
      .filter((entry) => entry.isDirectory())
      .map((entry) => join(packageRoot, entry.name, 'package.json'))
      .filter((path) => existsSync(path));
    return [join(this.sourceRoot, 'package.json'), ...packages];
  }

  private async installAndTest(
    name: string,
    manifests: ManifestSnapshot,
  ): Promise<void> {
    const temporaryRoot = mkdtempSync(join(tmpdir(), `flektor-range-${name}-`));
    const workspace = join(temporaryRoot, 'sdk', 'typescript');
    try {
      mkdirSync(join(temporaryRoot, 'sdk'), { recursive: true });
      mkdirSync(join(temporaryRoot, 'contracts'), { recursive: true });
      cpSync(this.sourceRoot, workspace, {
        recursive: true,
        filter: (source) => !this.isBuildDirectory(source),
      });
      cpSync(
        resolve(this.sourceRoot, '../metadata'),
        join(temporaryRoot, 'sdk', 'metadata'),
        { recursive: true },
      );
      cpSync(
        resolve(this.sourceRoot, '../../contracts/1.0.0'),
        join(temporaryRoot, 'contracts', '1.0.0'),
        {
          recursive: true,
        },
      );
      for (const [path, contents] of manifests) {
        writeFileSync(join(workspace, path), contents);
      }
      rmSync(join(workspace, 'bun.lock'), { force: true });
      rmSync(join(workspace, 'bun.lockb'), { force: true });
      // INVARIANT: The SDK resolves workspace packages from the root, as the committed lockfile installs them.
      this.runCommand(
        'bun',
        ['install', '--linker', 'hoisted'],
        workspace,
        name,
      );
      this.runCommand(
        'bunx',
        [
          '--no-install',
          'turbo',
          'run',
          'build',
          '--filter=@flektor-io/kernel',
          '--filter=@flektor-io/nestjs',
          '--filter=@flektor-io/plugin-host',
        ],
        workspace,
        name,
      );
      this.stageNativeManifest(workspace);
      this.runCommand(
        'bun',
        ['run', 'test'],
        join(workspace, 'packages/sdk'),
        name,
      );
    } finally {
      rmSync(temporaryRoot, { recursive: true, force: true });
    }
  }

  private stageNativeManifest(workspace: string): void {
    const assets =
      process.env.FLEKTOR_NATIVE_RUNTIME_ASSET_DIR ??
      resolve(this.sourceRoot, '../../target/sdk-host-assets');
    const manifest = join(assets, 'manifest.json');
    if (!existsSync(manifest)) {
      throw new Error(
        'Native SDK assets are missing; run python3 scripts/release/package_native_hosts.py first',
      );
    }
    cpSync(manifest, join(workspace, 'packages/sdk/dist/bin/manifest.json'));
  }

  private isBuildDirectory(source: string): boolean {
    const path = relative(this.sourceRoot, source);
    return path
      .split(/[\\/]/)
      .some((segment) =>
        [
          'node_modules',
          '.git',
          '.turbo',
          'target',
          'coverage',
          'dist',
        ].includes(segment),
      );
  }

  private runCommand(
    command: string,
    arguments_: string[],
    cwd: string,
    scenario: string,
  ): void {
    const result = spawnSync(command, arguments_, { cwd, stdio: 'inherit' });
    if (result.error) {
      throw new Error(
        `${scenario} range check could not start ${command}: ${result.error.message}`,
      );
    }
    if (result.status !== 0) {
      throw new Error(
        `${scenario} range check failed: ${command} ${arguments_.join(' ')}`,
      );
    }
  }
}

if (import.meta.main) {
  new RangeMatrix().run().catch((error: unknown) => {
    process.stderr.write(
      `${error instanceof Error ? error.message : String(error)}\n`,
    );
    process.exitCode = 1;
  });
}
