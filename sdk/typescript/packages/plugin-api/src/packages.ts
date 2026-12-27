import { sha256Hex } from '@flektor-io/types';
import { DescriptorDigest } from './descriptor-digest.js';
import type { OperatorManifest } from './types.js';
import { validateManifest } from './validation.js';

export type PluginArtifactLane = 'native' | 'wasm' | 'source';

export type PluginProvenance = {
  readonly sourceRevision: string;
  readonly repository: string;
  readonly builder: string;
};

export type PluginPackageManifest = {
  readonly schema: 'flektor.plugin-package/v1';
  readonly packageId: string;
  readonly version: string;
  readonly targetTriple: string;
  readonly lane: PluginArtifactLane;
  readonly executable: string;
  readonly engineCompatibility: string;
  readonly protocolCompatibility: string;
  readonly permissions: PluginPermissions | readonly string[];
  readonly operators: readonly OperatorManifest[];
  readonly files: Readonly<Record<string, string>>;
  readonly provenance: PluginProvenance;
};

export type PluginPermissions = {
  readonly network?: readonly string[];
  readonly filesystemRead?: readonly string[];
  readonly filesystemWrite?: readonly string[];
  readonly environment?: readonly string[];
  readonly subprocess?: boolean;
  readonly secrets?: readonly string[];
};

export type PluginArtifact = {
  readonly lane: Exclude<PluginArtifactLane, 'source'>;
  readonly targetTriple?: string;
  readonly assetName: string;
  readonly downloadUrl: string;
  readonly sha256: string;
  readonly compressedSize: number;
  readonly unpackedSize: number;
};

export type PluginIndexEntry = {
  readonly packageId: string;
  readonly version: string;
  readonly engineCompatibility: string;
  readonly protocolCompatibility: string;
  readonly artifacts: readonly PluginArtifact[];
  readonly permissionsHash: string;
  readonly operatorDescriptorsDigest: string;
};

export type PluginIndex = {
  readonly schema: 'flektor.plugin-index/v1';
  readonly sequence: number;
  readonly generatedAt: string;
  readonly expiresAt: string;
  readonly release: string;
  readonly sourceRevision: string;
  readonly packages: readonly PluginIndexEntry[];
};

export type PluginPackage = {
  readonly manifest: PluginPackageManifest;
  readonly files: Readonly<Record<string, Uint8Array>>;
};

export type PluginSelection = {
  readonly mode?: string;
  readonly backend?: string;
};

export type PluginPackageFetcher = (
  artifact: PluginArtifact,
  signal?: AbortSignal,
) => Promise<Uint8Array>;
export type PluginPackageDecoder = (
  bytes: Uint8Array,
  entry: PluginIndexEntry,
  artifact: PluginArtifact,
) => PluginPackage | Promise<PluginPackage>;

export type PluginInstallOptions = {
  readonly index: PluginIndex;
  readonly packageId: string;
  readonly version?: string;
  readonly lane?: PluginArtifact['lane'];
  readonly targetTriple?: string;
  readonly signal?: AbortSignal;
  readonly acceptedPermissionsHash?: string;
  readonly consent?: (entry: PluginIndexEntry) => boolean | Promise<boolean>;
};

export class PluginPackageManager {
  readonly registry: PluginPackageRegistry;
  private readonly fetcher: PluginPackageFetcher;
  private readonly decoder: PluginPackageDecoder;

  constructor(options: {
    readonly registry?: PluginPackageRegistry;
    readonly fetcher: PluginPackageFetcher;
    readonly decoder: PluginPackageDecoder;
  }) {
    this.registry = options.registry ?? new PluginPackageRegistry();
    this.fetcher = options.fetcher;
    this.decoder = options.decoder;
  }

  async install(options: PluginInstallOptions): Promise<PluginPackage> {
    validatePluginIndex(options.index);
    const entry = options.index.packages.find(
      (item) =>
        item.packageId === options.packageId &&
        (options.version === undefined || item.version === options.version),
    );
    if (!entry)
      throw new Error(
        `Plugin package is not present in index: ${options.packageId}`,
      );
    const permissionsRequireConsent =
      entry.permissionsHash !== pluginPermissionsDigest([]);
    if (
      permissionsRequireConsent &&
      options.acceptedPermissionsHash !== entry.permissionsHash &&
      (!options.consent || !(await options.consent(entry)))
    )
      throw new Error(
        `Plugin installation requires consent: ${entry.packageId}@${entry.version} (${entry.permissionsHash})`,
      );
    const artifact = selectArtifact(entry, options.lane, options.targetTriple);
    if (!artifact)
      throw new Error(
        `Plugin artifact is not available for ${entry.packageId}@${entry.version}`,
      );
    const bytes = await this.fetcher(artifact, options.signal);
    if (`sha256:${sha256Hex(bytes)}` !== artifact.sha256)
      throw new Error(`Plugin artifact digest mismatch: ${artifact.assetName}`);
    const plugin = await this.decoder(bytes, entry, artifact);
    validateIndexedPackage(plugin, entry, artifact);
    this.registry.install(plugin);
    return plugin;
  }
}

export function validatePluginIndex(index: PluginIndex): void {
  if (index.schema !== 'flektor.plugin-index/v1')
    throw new Error('Unsupported plugin index schema');
  if (
    !index.release ||
    !index.sourceRevision ||
    !Number.isSafeInteger(index.sequence) ||
    index.sequence < 1
  )
    throw new Error('Plugin index identity is invalid');
  const generatedAt = Date.parse(index.generatedAt);
  const expiresAt = Date.parse(index.expiresAt);
  if (
    !Number.isFinite(generatedAt) ||
    !Number.isFinite(expiresAt) ||
    generatedAt > expiresAt
  )
    throw new Error('Plugin index expiration is invalid');
  const identities = new Set<string>();
  for (const entry of index.packages) {
    if (
      !entry.packageId ||
      !entry.version ||
      !entry.engineCompatibility ||
      !entry.protocolCompatibility ||
      !isSemanticVersion(entry.version)
    )
      throw new Error('Plugin index package identity is incomplete');
    const identity = `${entry.packageId}@${entry.version}`;
    if (!identities.add(identity))
      throw new Error(`Plugin index contains a duplicate package: ${identity}`);
    if (
      !sha256Digest(entry.permissionsHash) ||
      !sha256Digest(entry.operatorDescriptorsDigest)
    )
      throw new Error('Plugin index digest is invalid');
    if (entry.artifacts.length === 0)
      throw new Error(`Plugin index package has no artifacts: ${identity}`);
    const targets = new Set<string>();
    for (const artifact of entry.artifacts) {
      if (
        !artifact.assetName ||
        !artifact.downloadUrl ||
        !sha256Digest(artifact.sha256) ||
        artifact.compressedSize <= 0 ||
        artifact.unpackedSize <= 0
      )
        throw new Error(`Plugin index artifact is invalid: ${identity}`);
      if (artifact.lane === 'native' && !artifact.targetTriple)
        throw new Error(
          `Native plugin artifact has no target triple: ${identity}`,
        );
      const target = `${artifact.lane}:${artifact.targetTriple ?? 'wasm'}`;
      if (!targets.add(target))
        throw new Error(
          `Plugin index contains a duplicate artifact: ${target}`,
        );
    }
  }
}

export class PluginPackageRegistry {
  private readonly packages = new Map<string, PluginPackage>();

  install(plugin: PluginPackage): this {
    validatePackage(plugin);
    const key = `${plugin.manifest.packageId}@${plugin.manifest.version}`;
    if (this.packages.has(key))
      throw new Error(`Plugin package is already installed: ${key}`);
    this.packages.set(key, plugin);
    return this;
  }

  remove(packageId: string, version: string): boolean {
    return this.packages.delete(`${packageId}@${version}`);
  }

  get(packageId: string, version: string): PluginPackage | undefined {
    return this.packages.get(`${packageId}@${version}`);
  }

  list(): readonly PluginPackageManifest[] {
    return [...this.packages.values()].map((plugin) => plugin.manifest);
  }

  select(
    operator: string,
    selection: PluginSelection = {},
  ): PluginPackage | undefined {
    return [...this.packages.values()].find(
      (plugin) =>
        plugin.manifest.operators.some((item) => item.name === operator) &&
        supports(plugin.manifest, selection),
    );
  }
}

export function validatePackage(plugin: PluginPackage): void {
  const manifest = plugin.manifest;
  if (manifest.schema !== 'flektor.plugin-package/v1')
    throw new Error('Unsupported plugin package schema');
  if (
    !manifest.packageId ||
    !manifest.version ||
    !manifest.targetTriple ||
    !manifest.executable
  )
    throw new Error('Plugin package identity and executable are required');
  if (
    !manifest.provenance?.sourceRevision ||
    !manifest.provenance.repository ||
    !manifest.provenance.builder
  )
    throw new Error('Plugin package provenance is required');
  for (const operator of manifest.operators) {
    const report = validateManifest(operator);
    if (!report.valid)
      throw new Error(
        report.diagnostics.map((item) => item.message).join('; '),
      );
  }
  for (const [path, expected] of Object.entries(manifest.files)) {
    const content = plugin.files[path];
    if (!content) throw new Error(`Plugin package file is missing: ${path}`);
    const actual = `sha256:${sha256Hex(content)}`;
    if (actual !== expected)
      throw new Error(`Plugin package digest mismatch: ${path}`);
  }
  if (!plugin.files[manifest.executable])
    throw new Error('Plugin executable is not included in files');
}

export function pluginPermissionsDigest(
  permissions: PluginPackageManifest['permissions'],
): string {
  const normalized = isPermissionList(permissions)
    ? {
        network: uniqueSorted(permissions),
        filesystemRead: [],
        filesystemWrite: [],
        environment: [],
        subprocess: false,
        secrets: [],
      }
    : {
        network: uniqueSorted(permissions.network ?? []),
        filesystemRead: uniqueSorted(permissions.filesystemRead ?? []),
        filesystemWrite: uniqueSorted(permissions.filesystemWrite ?? []),
        environment: uniqueSorted(permissions.environment ?? []),
        subprocess: permissions.subprocess ?? false,
        secrets: uniqueSorted(permissions.secrets ?? []),
      };
  if (normalized.environment.includes('*'))
    throw new Error('Environment permissions require an explicit allowlist');
  return `sha256:${sha256Hex(new TextEncoder().encode(JSON.stringify(normalized)))}`;
}

function supports(
  manifest: PluginPackageManifest,
  selection: PluginSelection,
): boolean {
  if (
    selection.mode !== undefined &&
    manifest.lane !== selection.mode &&
    !manifest.operators.some((operator) =>
      operator.executionModes?.includes(selection.mode ?? ''),
    )
  )
    return false;
  if (
    selection.backend !== undefined &&
    !manifest.operators.some((operator) =>
      operator.compatibleBackends?.includes(selection.backend ?? ''),
    )
  )
    return false;
  return true;
}

function selectArtifact(
  entry: PluginIndexEntry,
  lane?: PluginArtifact['lane'],
  targetTriple?: string,
): PluginArtifact | undefined {
  return entry.artifacts.find(
    (artifact) =>
      (lane === undefined || artifact.lane === lane) &&
      (targetTriple === undefined || artifact.targetTriple === targetTriple),
  );
}

function validateIndexedPackage(
  plugin: PluginPackage,
  entry: PluginIndexEntry,
  artifact: PluginArtifact,
): void {
  const manifest = plugin.manifest;
  if (
    manifest.packageId !== entry.packageId ||
    manifest.version !== entry.version ||
    manifest.engineCompatibility !== entry.engineCompatibility ||
    manifest.protocolCompatibility !== entry.protocolCompatibility
  )
    throw new Error(
      'Plugin package manifest does not match the selected index entry',
    );
  if (
    manifest.lane !== artifact.lane ||
    (artifact.targetTriple !== undefined &&
      manifest.targetTriple !== artifact.targetTriple)
  )
    throw new Error(
      'Plugin package artifact lane or target does not match its manifest',
    );
  if (pluginPermissionsDigest(manifest.permissions) !== entry.permissionsHash)
    throw new Error(
      'Plugin package permissions do not match the selected index entry',
    );
  const descriptorDigest = DescriptorDigest.calculate(manifest.operators);
  if (descriptorDigest !== entry.operatorDescriptorsDigest)
    throw new Error(
      'Plugin operator descriptors do not match the selected index entry',
    );
}

function uniqueSorted(values: readonly string[]): string[] {
  return [...new Set(values.map((value) => value.trim()))].sort();
}

function isPermissionList(
  value: PluginPackageManifest['permissions'],
): value is readonly string[] {
  return Array.isArray(value);
}

function isSemanticVersion(value: string): boolean {
  return /^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$/.test(value);
}

function sha256Digest(value: string): boolean {
  return /^sha256:[0-9a-f]{64}$/.test(value);
}
