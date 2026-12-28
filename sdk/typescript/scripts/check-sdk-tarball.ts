import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  renameSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { basename, dirname, resolve } from 'node:path';
import { brotliDecompressSync } from 'node:zlib';
import {
  processHostFileName,
  targetTripleForCurrentProcess,
} from '../packages/sdk/src/native-host-package.js';

type PayloadFile = {
  file: string;
  bytes: number;
  sha256: string;
  uncompressedBytes?: number;
  uncompressedSha256?: string;
};

type BridgePackageEntry = {
  target: string;
  profile: string;
  payload: Record<string, PayloadFile>;
  sourceRevision: string;
  runtimeVersion: string;
  artifactProfile: string;
  library: string;
  libraryBytes: number;
  librarySha256: string;
  artifactCapabilities: string[];
  artifactProcessHost: string;
  artifactProcessHostBytes: number;
  artifactProcessHostSha256: string;
  artifactProcessHostProtocol: string;
  artifactProcessHostVersion: string;
  processHost?: string;
  processHostBytes?: number;
  processHostSha256?: string;
  processHostProtocol?: string;
  processHostVersion?: string;
  capabilities: string[];
};

type BridgePackageManifest = {
  schemaVersion?: number;
  bridge?: string;
  sdkVersion?: string;
  compatibleSdkMajor?: number;
  contractVersion?: string;
  abiVersion?: number;
  abiMinor?: number;
  supportedTargets?: string[];
  profiles?: string[];
  entries?: BridgePackageEntry[];
};

type NativeRuntimePackage = {
  readonly packageName: string;
  readonly tarball: string;
};

const packageRoot = resolve(import.meta.dirname, '../packages/sdk');
const workspaceRoot = resolve(packageRoot, '../..');
const repositoryRoot = resolve(packageRoot, '../../../..');
const conformanceHostStartupTimeoutMs = 60_000;
const conformanceHostBinary = 'flektor-conformance-runtime-host';
async function checkTarball(): Promise<void> {
  const temporaryRoot = mkdtempSync(resolve(tmpdir(), 'flektor-sdk-pack-'));
  try {
    const output = JSON.parse(
      execFileSync(
        'npm',
        [
          'pack',
          '--ignore-scripts',
          '--json',
          '--pack-destination',
          temporaryRoot,
        ],
        {
          cwd: packageRoot,
          encoding: 'utf8',
          env: {
            ...process.env,
            npm_config_cache: resolve(temporaryRoot, 'npm-cache'),
          },
        },
      ),
    ) as Array<{ filename?: string }>;
    const filename = output[0]?.filename;
    if (!filename) throw new Error('npm pack did not produce a tarball');
    const tarball = resolve(temporaryRoot, filename);
    if (!existsSync(tarball) || statSync(tarball).size === 0)
      throw new Error('SDK tarball is missing or empty');
    execFileSync('tar', ['-xzf', tarball, '-C', temporaryRoot]);
    const extracted = resolve(temporaryRoot, 'package');
    const packageManifest = JSON.parse(
      readFileSync(resolve(extracted, 'package.json'), 'utf8'),
    ) as {
      license?: string;
      version?: string;
      bin?: string | Record<string, string>;
      exports?: Record<string, Record<string, unknown>>;
    };
    const binPaths =
      typeof packageManifest.bin === 'string'
        ? [packageManifest.bin]
        : Object.values(packageManifest.bin ?? {});
    for (const binPath of binPaths) {
      if (!existsSync(resolve(extracted, binPath)))
        throw new Error(`SDK tarball is missing bin entry ${binPath}`);
    }
    const packageLicense = resolve(extracted, 'LICENSE');
    const thirdPartyNotices = resolve(extracted, 'THIRD-PARTY-NOTICES.txt');
    if (
      packageManifest.license !== 'MIT' ||
      !existsSync(packageLicense) ||
      !existsSync(thirdPartyNotices) ||
      statSync(thirdPartyNotices).size === 0 ||
      !readFileSync(packageLicense).equals(
        readFileSync(resolve(repositoryRoot, 'LICENSE')),
      )
    )
      throw new Error('SDK tarball is missing its root-identical MIT license');
    for (const path of ['Cargo.toml', 'crates', 'contracts']) {
      if (existsSync(resolve(extracted, path)))
        throw new Error(`SDK tarball contains a core source path: ${path}`);
    }
    for (const file of [
      'dist/index.js',
      'dist/index.cjs',
      'dist/index.d.ts',
      'dist/kernel.js',
      'dist/kernel.cjs',
      'dist/kernel.d.ts',
      'dist/runtime.js',
      'dist/runtime.cjs',
      'dist/testing.js',
      'dist/testing.cjs',
    ]) {
      if (!existsSync(resolve(extracted, file)))
        throw new Error(`Tarball is missing ${file}`);
    }
    for (const [subpath, conditions] of Object.entries(
      packageManifest.exports ?? {},
    )) {
      for (const condition of ['types', 'import', 'require']) {
        const target = conditions[condition];
        if (
          typeof target !== 'string' ||
          !existsSync(resolve(extracted, target))
        )
          throw new Error(
            `Tarball export ${subpath} is missing its ${condition} target`,
          );
      }
    }
    const support = JSON.parse(
      readFileSync(
        resolve(
          repositoryRoot,
          'sdk/metadata/inventory/native-host-support.json',
        ),
        'utf8',
      ),
    ) as {
      contractVersion: string;
      schemaVersion: number;
      sdkPackageManifestSchemaVersion: number;
      bridge: string;
      abiVersion: number;
      abiMinor: number;
      repository: string;
      profiles: string[];
      profileCapabilities: Record<string, string[]>;
      artifact: {
        profile: string;
        capabilities: string[];
      };
      processHost: {
        profiles: string[];
        protocol: string;
        version: string;
      };
      targets: Array<{
        triple: string;
        release?: boolean;
        npmPackage?: string;
      }>;
    };
    const assetRoot = resolve(extracted, 'dist/bin');
    if (!existsSync(resolve(assetRoot, 'manifest.json')))
      throw new Error(
        'SDK tarball is missing dist/bin/manifest.json; build and stage the native Host package first',
      );
    const manifest = JSON.parse(
      readFileSync(resolve(assetRoot, 'manifest.json'), 'utf8'),
    ) as BridgePackageManifest;
    const targets = support.targets
      .filter(({ release }) => release !== false)
      .map(({ triple }) => triple)
      .sort();
    const profiles = [...support.profiles].sort();
    const packageVersion = packageManifest.version;
    const sdkMajor = Number(packageVersion?.split('.', 1)[0]);
    if (
      packageVersion === undefined ||
      manifest.sdkVersion !== packageVersion ||
      manifest.compatibleSdkMajor !== sdkMajor ||
      manifest.contractVersion !== support.contractVersion ||
      manifest.bridge !== support.bridge ||
      manifest.schemaVersion !== support.sdkPackageManifestSchemaVersion ||
      manifest.abiVersion !== support.abiVersion ||
      manifest.abiMinor !== support.abiMinor ||
      JSON.stringify([...(manifest.profiles ?? [])].sort()) !==
        JSON.stringify(profiles)
    )
      throw new Error(
        'SDK tarball has an incompatible or incomplete native bridge manifest',
      );
    const entries = manifest.entries ?? [];
    const manifestTargets = [
      ...new Set(entries.map(({ target }) => target)),
    ].sort();
    const declaredTargets = [...(manifest.supportedTargets ?? [])].sort();
    const requireAllNativeBridges =
      process.env.FLEKTOR_REQUIRE_ALL_NATIVE_BRIDGES === '1';
    if (
      JSON.stringify(declaredTargets) !== JSON.stringify(manifestTargets) ||
      (requireAllNativeBridges &&
        JSON.stringify(declaredTargets) !== JSON.stringify(targets))
    )
      throw new Error(
        requireAllNativeBridges
          ? 'SDK tarball does not declare every supported native bridge target'
          : 'SDK tarball native bridge targets do not match its manifest entries',
      );
    const entryIds = entries
      .map(({ target, profile }) => `${target}/${profile}`)
      .sort();
    const supportedEntryIds = declaredTargets
      .flatMap((target) => profiles.map((profile) => `${target}/${profile}`))
      .sort();
    if (
      entries.length === 0 ||
      new Set(entryIds).size !== entryIds.length ||
      entryIds.some((entryId) => !supportedEntryIds.includes(entryId)) ||
      (requireAllNativeBridges &&
        JSON.stringify(entryIds) !== JSON.stringify(supportedEntryIds))
    )
      throw new Error(
        requireAllNativeBridges
          ? 'SDK tarball does not include exactly one entry for every supported target/profile pair'
          : 'SDK tarball has no native bridge entries or contains duplicate/unsupported target/profile pairs',
      );
    for (const entry of entries) {
      const filename = entry.target.includes('windows')
        ? 'flektor_host_loopback.dll'
        : entry.target.includes('darwin')
          ? 'libflektor_host_loopback.dylib'
          : 'libflektor_host_loopback.so';
      const processHostName = processHostFileName(entry.target);
      const processHostValid = support.processHost.profiles.includes(
        entry.profile,
      )
        ? entry.processHost === processHostName &&
          Number.isSafeInteger(entry.processHostBytes) &&
          (entry.processHostBytes ?? 0) > 0 &&
          (entry.processHostBytes ?? 0) <= 2 * 1024 * 1024 &&
          /^[a-f0-9]{64}$/.test(entry.processHostSha256 ?? '') &&
          entry.processHostProtocol === support.processHost.protocol &&
          entry.processHostVersion === support.processHost.version &&
          entry.processHost === entry.artifactProcessHost &&
          entry.processHostBytes === entry.artifactProcessHostBytes &&
          entry.processHostSha256 === entry.artifactProcessHostSha256 &&
          entry.processHostProtocol === entry.artifactProcessHostProtocol &&
          entry.processHostVersion === entry.artifactProcessHostVersion
        : entry.processHost === undefined &&
          entry.processHostBytes === undefined &&
          entry.processHostSha256 === undefined &&
          entry.processHostProtocol === undefined &&
          entry.processHostVersion === undefined;
      if (
        entry.artifactProfile !== support.artifact.profile ||
        !/^[a-f0-9]{7,64}$/.test(entry.sourceRevision) ||
        entry.runtimeVersion !== packageVersion ||
        entry.library !== filename ||
        !Number.isSafeInteger(entry.libraryBytes) ||
        entry.libraryBytes <= 0 ||
        !/^[a-f0-9]{64}$/.test(entry.librarySha256) ||
        !Array.isArray(entry.artifactCapabilities) ||
        JSON.stringify(entry.artifactCapabilities) !==
          JSON.stringify(support.artifact.capabilities) ||
        entry.artifactProcessHost !== processHostName ||
        !Number.isSafeInteger(entry.artifactProcessHostBytes) ||
        entry.artifactProcessHostBytes <= 0 ||
        !/^[a-f0-9]{64}$/.test(entry.artifactProcessHostSha256) ||
        entry.artifactProcessHostProtocol !== support.processHost.protocol ||
        entry.artifactProcessHostVersion !== support.processHost.version ||
        !processHostValid ||
        !Array.isArray(entry.capabilities) ||
        JSON.stringify(entry.capabilities) !==
          JSON.stringify(support.profileCapabilities[entry.profile])
      )
        throw new Error(
          `SDK tarball bridge metadata is invalid for ${entry.target}/${entry.profile}`,
        );
      validateCompressedPayloadDescriptor(
        entry.target,
        entry.payload.library,
        `${filename}.br`,
        entry.libraryBytes,
        entry.librarySha256,
      );
      validateCompressedPayloadDescriptor(
        entry.target,
        entry.payload.processHost,
        `${processHostName}.br`,
        entry.artifactProcessHostBytes,
        entry.artifactProcessHostSha256,
      );
      validateMetadataPayloadDescriptor(
        entry.target,
        entry.payload.bridgeManifest,
        'bridge-manifest.json',
      );
      validateMetadataPayloadDescriptor(
        entry.target,
        entry.payload.provenance,
        'provenance.json',
      );
    }
    const packagedBinFiles = new Set(
      binPaths.flatMap((binPath) => {
        const resolvedBinPath = resolve(extracted, binPath);
        if (dirname(resolvedBinPath) !== assetRoot) return [];
        const binName = basename(resolvedBinPath);
        const binStem = binName.replace(/\.(?:cjs|js)$/, '');
        return [
          binName,
          `${binStem}.cjs`,
          `${binStem}.d.ts`,
          `${binStem}.d.cts`,
        ];
      }),
    );
    const packagedBridgeFiles = readdirSync(assetRoot).filter(
      (file) => file !== 'manifest.json' && !packagedBinFiles.has(file),
    );
    if (packagedBridgeFiles.length > 0)
      throw new Error(
        `SDK tarball contains unexpected files beside the native manifest: ${packagedBridgeFiles.join(', ')}`,
      );
    if (existsSync(resolve(extracted, 'dist/native-host')))
      throw new Error(
        'SDK tarball must not contain native runtime payload files',
      );
    for (const target of targets) {
      const targetEntries = entries.filter((entry) => entry.target === target);
      if (
        targetEntries.length > 0 &&
        (targetEntries.length !== profiles.length ||
          new Set(targetEntries.map(({ payload }) => JSON.stringify(payload)))
            .size !== 1 ||
          new Set(
            targetEntries.map((entry) =>
              JSON.stringify([
                entry.artifactProfile,
                entry.sourceRevision,
                entry.runtimeVersion,
                entry.library,
                entry.libraryBytes,
                entry.librarySha256,
                entry.artifactCapabilities,
                entry.artifactProcessHost,
                entry.artifactProcessHostBytes,
                entry.artifactProcessHostSha256,
                entry.artifactProcessHostProtocol,
                entry.artifactProcessHostVersion,
              ]),
            ),
          ).size !== 1)
      )
        throw new Error(
          `SDK tarball logical profiles do not share one universal target artifact for ${target}`,
        );
    }
    if (
      collectFiles(resolve(extracted, 'dist')).some((path) =>
        path.endsWith('.map'),
      )
    )
      throw new Error(
        'SDK tarball must not include source maps with embedded sources',
      );
    const contractDigest = (
      JSON.parse(
        readFileSync(
          resolve(
            repositoryRoot,
            'sdk/metadata/generated/generated-manifest.json',
          ),
          'utf8',
        ),
      ) as { contractDigest?: string }
    ).contractDigest;
    if (
      typeof contractDigest !== 'string' ||
      !collectFiles(resolve(extracted, 'dist')).some((path) =>
        readFileSync(path, 'utf8').includes(contractDigest),
      )
    )
      throw new Error(
        'SDK tarball does not carry the generated contract digest',
      );
    if (packageVersion === undefined)
      throw new Error('SDK package version is missing from its manifest');
    const runtimePackage = packageRuntimeTarballs(
      support.targets,
      manifest,
      packageVersion,
      temporaryRoot,
      requireAllNativeBridges,
    ).get(targetTripleForCurrentProcess());
    if (runtimePackage === undefined)
      throw new Error(
        `SDK tarball smoke is missing the installed runtime package for ${targetTripleForCurrentProcess()}`,
      );
    const scenarios = JSON.parse(
      readFileSync(
        resolve(
          repositoryRoot,
          'sdk/metadata/conformance/session-scenarios.json',
        ),
        'utf8',
      ),
    ) as { scenarios: Array<{ id: string }> };
    await new PeerlessConsumerSmoke(
      tarball,
      runtimePackage.tarball,
      runtimePackage.packageName,
      temporaryRoot,
      scenarios.scenarios.map(({ id }) => id),
    ).run();
    process.stdout.write('SDK tarball is valid\n');
  } finally {
    rmSync(temporaryRoot, { recursive: true, force: true });
  }
}

function collectFiles(directory: string): string[] {
  const files: string[] = [];
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    const path = resolve(directory, entry.name);
    if (entry.isDirectory()) files.push(...collectFiles(path));
    else files.push(path);
  }
  return files;
}

function validateCompressedPayloadDescriptor(
  target: string,
  descriptor: PayloadFile,
  filename: string,
  expectedBytes: number,
  expectedSha256: string,
): void {
  const expectedPath = `payload/${target}/${filename}`;
  if (
    descriptor.file !== expectedPath ||
    !Number.isSafeInteger(descriptor.bytes) ||
    descriptor.bytes <= 0 ||
    descriptor.bytes > 512 * 1024 * 1024 ||
    !/^[a-f0-9]{64}$/.test(descriptor.sha256) ||
    !Number.isSafeInteger(descriptor.uncompressedBytes) ||
    descriptor.uncompressedBytes !== expectedBytes ||
    descriptor.uncompressedBytes <= 0 ||
    descriptor.uncompressedBytes > 512 * 1024 * 1024 ||
    descriptor.uncompressedSha256 !== expectedSha256
  )
    throw new Error(
      `SDK tarball payload metadata is invalid for ${target}/${filename}`,
    );
}

function validateMetadataPayloadDescriptor(
  target: string,
  descriptor: PayloadFile,
  filename: string,
): void {
  const expectedPath = `payload/${target}/${filename}`;
  if (
    descriptor.file !== expectedPath ||
    !Number.isSafeInteger(descriptor.bytes) ||
    descriptor.bytes <= 0 ||
    descriptor.bytes > 64 * 1024 ||
    !/^[a-f0-9]{64}$/.test(descriptor.sha256) ||
    descriptor.uncompressedBytes !== undefined ||
    descriptor.uncompressedSha256 !== undefined
  )
    throw new Error(
      `SDK tarball metadata descriptor is invalid for ${target}/${filename}`,
    );
}

function packageRuntimeTarballs(
  targets: Array<{ triple: string; release?: boolean; npmPackage?: string }>,
  sdkManifest: BridgePackageManifest,
  sdkVersion: string,
  temporaryRoot: string,
  requireAll: boolean,
): Map<string, NativeRuntimePackage> {
  const result = new Map<string, NativeRuntimePackage>();
  const releasedTargets = targets.filter(({ release }) => release !== false);
  for (const target of releasedTargets) {
    const packageName = target.npmPackage;
    if (packageName === undefined)
      throw new Error(
        `Native runtime inventory is missing the package for ${target.triple}`,
      );
    const packageDirectory = resolve(
      workspaceRoot,
      'packages',
      packageName.slice(packageName.lastIndexOf('/') + 1),
    );
    const sourceRuntimeManifest = resolve(
      packageDirectory,
      'runtime/manifest.json',
    );
    if (!existsSync(sourceRuntimeManifest)) {
      if (requireAll)
        throw new Error(
          `Native runtime package is not staged for ${target.triple}`,
        );
      continue;
    }

    const sdkEntries = (sdkManifest.entries ?? []).filter(
      (entry) => entry.target === target.triple,
    );
    if (sdkEntries.length === 0)
      throw new Error(`SDK manifest is missing staged target ${target.triple}`);
    const packDirectory = resolve(
      temporaryRoot,
      'runtime-packages',
      target.triple,
    );
    mkdirSync(packDirectory, { recursive: true });
    const packed = JSON.parse(
      execFileSync(
        'npm',
        [
          'pack',
          '--ignore-scripts',
          '--json',
          '--pack-destination',
          packDirectory,
        ],
        {
          cwd: packageDirectory,
          encoding: 'utf8',
          env: {
            ...process.env,
            npm_config_cache: resolve(packDirectory, 'npm-cache'),
          },
        },
      ),
    ) as Array<{ filename?: string }>;
    const filename = packed[0]?.filename;
    if (filename === undefined)
      throw new Error(`npm pack did not produce ${packageName}`);
    const tarball = resolve(packDirectory, filename);
    const extractionRoot = resolve(packDirectory, 'extracted');
    mkdirSync(extractionRoot, { recursive: true });
    execFileSync('tar', ['-xzf', tarball, '-C', extractionRoot]);
    const extractedPackage = resolve(extractionRoot, 'package');
    const packageManifest = JSON.parse(
      readFileSync(resolve(extractedPackage, 'package.json'), 'utf8'),
    ) as { name?: string; version?: string; private?: boolean };
    if (
      packageManifest.name !== packageName ||
      packageManifest.version !== sdkVersion ||
      packageManifest.private !== false
    )
      throw new Error(
        `Runtime tarball has an invalid package identity: ${target.triple}`,
      );

    const runtimeManifest = JSON.parse(
      readFileSync(resolve(extractedPackage, 'runtime/manifest.json'), 'utf8'),
    ) as BridgePackageManifest;
    if (
      runtimeManifest.sdkVersion !== sdkVersion ||
      JSON.stringify(runtimeManifest.supportedTargets) !==
        JSON.stringify([target.triple]) ||
      JSON.stringify(runtimeManifest.profiles) !==
        JSON.stringify(sdkManifest.profiles)
    )
      throw new Error(
        `Runtime tarball manifest has an invalid target matrix: ${target.triple}`,
      );
    const runtimeEntries = runtimeManifest.entries ?? [];
    const profiles = sdkManifest.profiles ?? [];
    if (
      runtimeEntries.length !== profiles.length ||
      new Set(runtimeEntries.map(({ profile }) => profile)).size !==
        profiles.length
    )
      throw new Error(
        `Runtime tarball manifest is incomplete: ${target.triple}`,
      );

    const expectedFiles = new Set([
      'package.json',
      'LICENSE',
      'THIRD-PARTY-NOTICES.txt',
      'runtime/manifest.json',
    ]);
    for (const [index, runtimeEntry] of runtimeEntries.entries()) {
      const sdkEntry = sdkEntries.find(
        (entry) => entry.profile === runtimeEntry.profile,
      );
      if (
        sdkEntry === undefined ||
        entryIdentity(runtimeEntry) !== entryIdentity(sdkEntry)
      )
        throw new Error(
          `Runtime tarball artifact is not pinned by the SDK: ${target.triple}/${runtimeEntry.profile}`,
        );
      for (const [key, descriptor] of Object.entries(runtimeEntry.payload)) {
        const sdkDescriptor = sdkEntry.payload[key];
        if (sdkDescriptor === undefined) {
          throw new Error(
            `Runtime tarball has an undeclared payload file: ${target.triple}/${key}`,
          );
        }
        const filename = basename(sdkDescriptor.file);
        if (
          descriptor.file !== `payload/${filename}` ||
          payloadDescriptorIdentity(descriptor) !==
            payloadDescriptorIdentity(sdkDescriptor)
        )
          throw new Error(
            `Runtime tarball payload metadata differs from the SDK manifest: ${target.triple}/${key}`,
          );
        const relativePath = `runtime/${descriptor.file}`;
        expectedFiles.add(relativePath);
        if (index === 0)
          verifyRuntimePayloadFile(
            extractedPackage,
            target.triple,
            key,
            descriptor,
            sdkEntry,
          );
      }
    }
    const actualFiles = collectFiles(extractedPackage)
      .map((path) =>
        path
          .slice(extractedPackage.length + 1)
          .split('\\')
          .join('/'),
      )
      .sort();
    if (
      JSON.stringify(actualFiles) !== JSON.stringify([...expectedFiles].sort())
    )
      throw new Error(
        `Runtime tarball file list differs from its manifest: ${target.triple}`,
      );
    if (
      !readFileSync(resolve(extractedPackage, 'LICENSE')).equals(
        readFileSync(resolve(repositoryRoot, 'LICENSE')),
      ) ||
      statSync(resolve(extractedPackage, 'THIRD-PARTY-NOTICES.txt')).size === 0
    )
      throw new Error(
        `Runtime tarball is missing its license or third-party notices: ${target.triple}`,
      );
    result.set(target.triple, { packageName, tarball });
  }
  if (requireAll && result.size !== releasedTargets.length)
    throw new Error(
      'Runtime tarballs do not cover every released native target',
    );
  return result;
}

function entryIdentity(entry: BridgePackageEntry): string {
  const { payload, ...identity } = entry;
  return JSON.stringify([
    ...Object.keys(identity)
      .sort()
      .map((key) => [
        key,
        (identity as unknown as Record<string, unknown>)[key],
      ]),
    ...Object.keys(payload)
      .sort()
      .map((key) => [key, payloadDescriptorIdentity(payload[key])]),
  ]);
}

function payloadDescriptorIdentity(descriptor: PayloadFile): string {
  return JSON.stringify([
    descriptor.bytes,
    descriptor.sha256,
    descriptor.uncompressedBytes,
    descriptor.uncompressedSha256,
  ]);
}

function verifyRuntimePayloadFile(
  extractedPackage: string,
  target: string,
  key: string,
  descriptor: PayloadFile,
  entry: BridgePackageEntry,
): void {
  const path = resolve(extractedPackage, 'runtime', descriptor.file);
  const bytes = readFileSync(path);
  if (
    bytes.byteLength !== descriptor.bytes ||
    createHash('sha256').update(bytes).digest('hex') !== descriptor.sha256
  )
    throw new Error(
      `Runtime tarball payload digest differs for ${target}/${key}`,
    );
  if (key === 'library' || key === 'processHost') {
    const expectedBytes =
      key === 'library' ? entry.libraryBytes : entry.artifactProcessHostBytes;
    const expectedSha256 =
      key === 'library' ? entry.librarySha256 : entry.artifactProcessHostSha256;
    if (
      !Number.isSafeInteger(descriptor.uncompressedBytes) ||
      descriptor.uncompressedBytes !== expectedBytes ||
      descriptor.uncompressedSha256 !== expectedSha256
    )
      throw new Error(
        `Runtime tarball uncompressed metadata differs for ${target}/${key}`,
      );
    const uncompressed = brotliDecompressSync(bytes, {
      maxOutputLength: descriptor.uncompressedBytes,
    });
    if (
      uncompressed.byteLength !== descriptor.uncompressedBytes ||
      createHash('sha256').update(uncompressed).digest('hex') !==
        descriptor.uncompressedSha256
    )
      throw new Error(
        `Runtime tarball uncompressed digest differs for ${target}/${key}`,
      );
  } else if (
    descriptor.uncompressedBytes !== undefined ||
    descriptor.uncompressedSha256 !== undefined ||
    descriptor.bytes > 64 * 1024
  ) {
    throw new Error(
      `Runtime tarball metadata file is invalid for ${target}/${key}`,
    );
  }
}

class PeerlessConsumerSmoke {
  private readonly consumerRoot: string;
  private readonly modulesRoot: string;

  constructor(
    private readonly tarball: string,
    private readonly runtimeTarball: string,
    private readonly runtimePackageName: string,
    temporaryRoot: string,
    private readonly scenarioIds: readonly string[],
  ) {
    this.consumerRoot = resolve(temporaryRoot, 'consumer');
    this.modulesRoot = resolve(this.consumerRoot, 'node_modules');
  }

  async run(): Promise<void> {
    this.installPackedPackage();
    this.runWithoutRuntimePackage(() => this.runRootImport());
    await this.runKernelSubpath();
    this.prepareInstalledRuntime();
    const host = new CodeConformanceHost();
    try {
      await host.start();
      this.runConsumer(host);
    } finally {
      await host.close();
    }
  }

  private prepareInstalledRuntime(): void {
    const packageDirectory = resolve(this.modulesRoot, '@flektor-io/sdk');
    const manifest = JSON.parse(
      readFileSync(resolve(packageDirectory, 'package.json'), 'utf8'),
    ) as { bin?: string | Record<string, string> };
    const executable =
      typeof manifest.bin === 'string' ? manifest.bin : manifest.bin?.flektor;
    if (executable === undefined)
      throw new Error(
        'Installed SDK package does not declare the flektor executable',
      );
    const environment = { ...process.env };
    delete environment.FLEKTOR_NATIVE_RUNTIME_ASSET_DIR;
    environment.FLEKTOR_CACHE_DIR = resolve(this.consumerRoot, 'runtime-cache');
    execFileSync(
      process.execPath,
      [resolve(packageDirectory, executable), 'runtime', 'prepare'],
      {
        cwd: this.consumerRoot,
        stdio: 'inherit',
        env: environment,
      },
    );
  }

  private runRootImport(): void {
    const consumerPath = resolve(this.consumerRoot, 'root-import.mjs');
    const source = [
      "import * as sdk from '@flektor-io/sdk';",
      '// Arrange',
      "const requiredExports = ['Flektor', 'Workflow'];",
      '// Act',
      "const exportsReady = requiredExports.every((name) => typeof sdk[name] === 'function');",
      '// Assert',
      "if (!exportsReady) throw new Error('SDK root import failed');",
    ].join('\n');
    writeFileSync(consumerPath, source);
    execFileSync('node', ['--no-addons', consumerPath], {
      cwd: this.consumerRoot,
      stdio: 'inherit',
    });
    process.stdout.write(
      'Peerless ESM root import passed without native addons\n',
    );

    const commonJsPath = resolve(this.consumerRoot, 'root-import.cjs');
    writeFileSync(
      commonJsPath,
      [
        "const assert = require('node:assert/strict');",
        "const sdk = require('@flektor-io/sdk');",
        "assert.equal(typeof sdk.Flektor, 'function');",
        "assert.equal(typeof sdk.Workflow, 'function');",
      ].join('\n'),
    );
    execFileSync('node', ['--no-addons', commonJsPath], {
      cwd: this.consumerRoot,
      stdio: 'inherit',
    });
    process.stdout.write(
      'Peerless CommonJS root import passed without native addons\n',
    );
  }

  private async runKernelSubpath(): Promise<void> {
    const consumerPath = resolve(this.consumerRoot, 'kernel-smoke.mjs');
    writeFileSync(
      consumerPath,
      [
        "import assert from 'node:assert/strict';",
        "import { compileDefinition, runToCompletion } from '@flektor-io/sdk/kernel';",
        'const definition = await compileDefinition({',
        "  api_version: '1.0.0',",
        "  workflow: { id: 'sdk-kernel-smoke', entry: ['map'], response_node: 'map' },",
        "  nodes: [{ id: 'map', operation: 'mapping', input: { value: '@event.value', ordinal: 1 } }],",
        '});',
        'try {',
        '  const result = await runToCompletion(definition, { value: 42 }, {',
        "    executionId: 'sdk-kernel-smoke',",
        "    now: new Date('2026-12-05T00:00:00.000Z'),",
        '  });',
        "  assert.deepEqual(result, { type: 'completed', status: 'succeeded', output: { value: 42, ordinal: 1 } });",
        '} finally {',
        '  definition.dispose();',
        '}',
      ].join('\n'),
    );
    execFileSync('node', ['--no-addons', consumerPath], {
      cwd: this.consumerRoot,
      stdio: 'inherit',
    });

    const commonJsPath = resolve(this.consumerRoot, 'kernel-smoke.cjs');
    writeFileSync(
      commonJsPath,
      [
        "const assert = require('node:assert/strict');",
        "const kernel = require('@flektor-io/sdk/kernel');",
        "assert.equal(typeof kernel.compileDefinition, 'function');",
        "assert.equal(typeof kernel.runToCompletion, 'function');",
      ].join('\n'),
    );
    execFileSync('node', ['--no-addons', commonJsPath], {
      cwd: this.consumerRoot,
      stdio: 'inherit',
    });
    process.stdout.write('Packed ESM and CommonJS Kernel subpath passed\n');
  }

  private installPackedPackage(): void {
    mkdirSync(this.consumerRoot);
    writeFileSync(
      resolve(this.consumerRoot, 'package.json'),
      '{"private":true}',
    );
    if (process.env.FLEKTOR_SDK_TARBALL_OFFLINE === '1') {
      const packageDirectory = resolve(this.modulesRoot, '@flektor-io/sdk');
      mkdirSync(resolve(this.modulesRoot, '@flektor-io'), { recursive: true });
      this.unpackTarball(this.tarball, packageDirectory, '.sdk-unpack');
      this.linkWorkspaceDependencies(packageDirectory);
      this.unpackTarball(
        this.runtimeTarball,
        resolve(this.modulesRoot, ...this.runtimePackageName.split('/')),
        '.runtime-unpack',
      );
      process.stdout.write(
        'Installed SDK and explicit runtime tarballs in the offline consumer\n',
      );
      return;
    }
    execFileSync(
      'npm',
      [
        'install',
        '--ignore-scripts',
        '--no-audit',
        '--no-fund',
        '--no-package-lock',
        '--no-save',
        '--omit=peer',
        this.tarball,
        this.runtimeTarball,
      ],
      {
        cwd: this.consumerRoot,
        stdio: 'inherit',
        env: {
          ...process.env,
          npm_config_cache: resolve(this.consumerRoot, 'npm-cache'),
          npm_config_update_notifier: 'false',
        },
      },
    );
    if (!existsSync(resolve(this.modulesRoot, '@flektor-io/sdk')))
      throw new Error('npm did not install the packed Flektor SDK tarball');
    if (
      !existsSync(
        resolve(this.modulesRoot, ...this.runtimePackageName.split('/')),
      )
    )
      throw new Error(
        'npm did not install the explicit Flektor runtime tarball',
      );
    if (existsSync(resolve(this.modulesRoot, '@flektor-io/kernel')))
      throw new Error(
        'SDK consumer unexpectedly installed a separate Kernel package',
      );
    if (existsSync(resolve(this.modulesRoot, '@nestjs')))
      throw new Error(
        'Peerless consumer unexpectedly contains NestJS packages',
      );
  }

  private unpackTarball(
    tarball: string,
    packageDirectory: string,
    temporaryDirectory: string,
  ): void {
    const unpackRoot = resolve(this.consumerRoot, temporaryDirectory);
    mkdirSync(unpackRoot, { recursive: true });
    execFileSync('tar', ['-xzf', tarball, '-C', unpackRoot]);
    mkdirSync(resolve(packageDirectory, '..'), { recursive: true });
    renameSync(resolve(unpackRoot, 'package'), packageDirectory);
  }

  private runWithoutRuntimePackage(action: () => void): void {
    const packageDirectory = resolve(
      this.modulesRoot,
      ...this.runtimePackageName.split('/'),
    );
    const isolatedDirectory = resolve(
      this.consumerRoot,
      '.runtime-package-isolated',
    );
    renameSync(packageDirectory, isolatedDirectory);
    try {
      action();
    } finally {
      renameSync(isolatedDirectory, packageDirectory);
    }
  }

  private linkWorkspaceDependencies(packageDirectory: string): void {
    const manifest = JSON.parse(
      readFileSync(resolve(packageDirectory, 'package.json'), 'utf8'),
    ) as { dependencies?: Record<string, string> };
    for (const dependency of Object.keys(manifest.dependencies ?? {})) {
      const source = resolve(workspaceRoot, 'node_modules', dependency);
      if (!existsSync(source))
        throw new Error(
          `Offline consumer is missing the workspace dependency ${dependency}`,
        );
      const target = resolve(this.modulesRoot, dependency);
      mkdirSync(resolve(target, '..'), { recursive: true });
      symlinkSync(source, target, 'dir');
    }
  }

  private runConsumer(host: CodeConformanceHost): void {
    const consumerPath = resolve(this.consumerRoot, 'consumer.mjs');
    const body = [
      '// Arrange',
      `const expectedScenarioIds = ${JSON.stringify(this.scenarioIds)};`,
      `const document = Workflow.fromJSON(${JSON.stringify({
        apiVersion: '1.0.0',
        workflow: { id: 'tarball-session', entry: ['finish'] },
        nodes: [{ id: 'finish', operation: 'core.end', input: { answer: 42 } }],
      })});`,
      `const yamlDocument = Workflow.fromYAML(${JSON.stringify(`apiVersion: '1.0.0'\nworkflow:\n  id: tarball-session\n  entry: [finish]\nnodes:\n  - id: finish\n    operation: core.end\n    input:\n      answer: 42\n`)});`,
      `const delayDocument = Workflow.fromJSON(${JSON.stringify({
        apiVersion: '1.0.0',
        workflow: { id: 'tarball-cancel-wait', entry: ['wait'] },
        nodes: [
          {
            id: 'wait',
            operation: 'core.delay',
            input: { durationMs: 1000 },
          },
        ],
      })});`,
      `const app = await Flektor.create({ scope: { organization: 'test-org', project: 'test-project', environment: 'test' } });`,
      'let codeApp;',
      'try {',
      '  // Act',
      '  const registration = await app.workflows.register(document);',
      '  const result = await app.run(registration, {});',
      "  console.log('ESM Graph session scenarios registered and ran');",
      '  const connection = app.connection();',
      '  const remote = await Flektor.connect(connection);',
      '  const remoteRegistration = await remote.register(yamlDocument);',
      '  const remoteResult = await remote.run(remoteRegistration, {});',
      '  await remote.close();',
      '  const afterRemoteClose = await app.run(registration, {});',
      '  const delayRegistration = await app.register(delayDocument);',
      '  const cancellationIdentity = { executionId: "tarball-cancel-wait-execution", runId: "tarball-cancel-wait-run", requestId: "tarball-cancel-wait-request", idempotencyKey: "tarball-cancel-wait-key" };',
      '  const cancellationHandle = await app.start(delayRegistration, {}, cancellationIdentity);',
      '  const cancellation = new AbortController();',
      '  const cancelledWait = app.run(delayRegistration, {}, { ...cancellationIdentity, signal: cancellation.signal });',
      '  await new Promise((resolve) => setTimeout(resolve, 50));',
      '  cancellation.abort();',
      '  const cancellationError = await cancelledWait.then(() => undefined, (error) => error);',
      '  await cancellationHandle.close();',
      '  const stableOptions = { executionId: "tarball-stable-execution", runId: "tarball-stable-run", requestId: "tarball-stable-request", idempotencyKey: "tarball-stable-key" };',
      '  const stableFirst = await app.start(registration, {}, stableOptions);',
      '  const stableSecond = await app.start(registration, {}, stableOptions);',
      '  const conflictingReference = WorkflowRef.version("tarball-session", "1.0.0", "commerce", "staging");',
      '  const referenceConflict = await Promise.resolve().then(() => app.start(conflictingReference, {}, { scope: { organization: "test-org", project: "billing", environment: "staging" } })).then(() => undefined, (error) => error);',
      '  assert.ok(stableFirst.executionId.length > 0);',
      '  assert.equal(stableSecond.executionId, stableFirst.executionId);',
      '  await stableFirst.close();',
      '  await stableSecond.close();',
      '  await app.close();',
      '  codeApp = await Flektor.connect({ scope: { organization: "test-org", project: "test-project", environment: "test" }, endpoint: process.env.FLEKTOR_CODE_ENDPOINT, engineEndpoint: process.env.FLEKTOR_CODE_ENGINE_ENDPOINT, token: process.env.FLEKTOR_CODE_TOKEN });',
      "  const codeWorkflow = defineCodeWorkflow({ id: 'tarball-code-esm', run: async (context, input) => { await context.state.set('last-order', input); return { accepted: true, input }; } });",
      `  const rollbackWorkflow = { ...codeWorkflow, registrationRequest() { throw new Error('simulated Code registration failure'); } };`,
      "  const failedWorkflow = defineCodeWorkflow({ id: 'tarball-code-failure-esm', run: () => { throw new Error('expected workflow failure'); } });",
      '  const rollbackFailure = await codeApp.register(rollbackWorkflow).then(() => undefined, (error) => error);',
      "  console.log('ESM Code registration rollback observed');",
      '  const codeRegistration = await codeApp.register(codeWorkflow);',
      '  const codeResult = await codeApp.run(codeRegistration, { orderId: 17 });',
      "  console.log('ESM owned Code activation returned');",
      "  console.log('ESM registering failed Code workflow');",
      '  const failedRegistration = await codeApp.register(failedWorkflow);',
      "  console.log('ESM running failed Code workflow');",
      '  const failedResult = await codeApp.run(failedRegistration, {}, { signal: AbortSignal.timeout(30000) });',
      "  console.log('ESM failed Code outcome returned');",
      '  // Assert',
      `  assert.deepEqual(expectedScenarioIds, ${JSON.stringify([
        'session.local-register-run',
        'session.remote-register-run',
        'session.remote-close-keeps-host-running',
        'session.failed-workflow-is-outcome',
        'session.cancel-wait-keeps-workflow',
        'session.retry-preserves-identifiers',
        'session.reference-options-conflict',
        'session.close-is-idempotent',
        'session.code-registration-rolls-back',
      ])});`,
      "  assert.ok(connection, 'managed session must expose a connection');",
      "  assert.equal(result.status, 'succeeded');",
      '  assert.deepEqual(result.output, { answer: 42 });',
      "  assert.equal(remoteResult.status, 'succeeded');",
      "  assert.equal(afterRemoteClose.status, 'succeeded');",
      "  assert.equal(cancellationError.code, 'CANCELLED');",
      "  assert.equal(referenceConflict.code, 'WORKFLOW_REFERENCE_CONFLICT');",
      "  assert.equal(rollbackFailure.code, 'WORKFLOW_REGISTRATION_FAILED');",
      "  assert.equal(codeResult.status, 'succeeded');",
      '  assert.deepEqual(codeResult.output, { accepted: true, input: { orderId: 17 } });',
      "  assert.equal(failedResult.status, 'failed');",
      '} catch (error) {',
      "  console.error('Peerless SDK tarball consumer failed before cleanup:', error);",
      '  throw error;',
      '} finally {',
      '  await codeApp?.close();',
      '  await codeApp?.close();',
      '  await app.close();',
      '  await app.close();',
      '}',
    ];
    const source = [
      "import assert from 'node:assert/strict';",
      "import { Flektor, Workflow } from '@flektor-io/sdk';",
      "import { WorkflowRef } from '@flektor-io/sdk/runtime';",
      "import { defineCodeWorkflow } from '@flektor-io/sdk/code';",
      ...body,
    ].join('\n');
    writeFileSync(consumerPath, source);
    execFileSync('node', [consumerPath], {
      cwd: this.consumerRoot,
      stdio: 'inherit',
      env: {
        ...process.env,
        FLEKTOR_NATIVE_RUNTIME_ASSET_DIR:
          process.env.FLEKTOR_NATIVE_RUNTIME_ASSET_DIR ??
          resolve(repositoryRoot, 'target/sdk-host-assets'),
        FLEKTOR_CACHE_DIR:
          process.env.FLEKTOR_CACHE_DIR ??
          resolve(repositoryRoot, 'target/sdk-host-test-cache'),
        FLEKTOR_CODE_ENDPOINT: host.connectEndpoint,
        FLEKTOR_CODE_ENGINE_ENDPOINT: host.engineEndpoint,
        FLEKTOR_CODE_TOKEN: host.token,
      },
    });
    process.stdout.write('Peerless ESM consumer ran all session scenarios\n');
  }
}

class CodeConformanceHost {
  private readonly authToken =
    'flektor-sdk-tarball-code-token-000000000000000000000000000000000000';
  private child: ReturnType<typeof Bun.spawn> | undefined;
  private grpcUrl: string | undefined;
  private connectUrl: string | undefined;

  get token(): string {
    return this.authToken;
  }

  get connectEndpoint(): string {
    if (this.connectUrl === undefined)
      throw new Error('Code conformance Host has not started');
    return this.connectUrl;
  }

  get engineEndpoint(): string {
    if (this.grpcUrl === undefined)
      throw new Error('Code conformance Host has not started');
    return this.grpcUrl;
  }

  async start(): Promise<void> {
    const executable = await this.build();
    const grpcPort = await this.freePort();
    const httpPort = await this.freePort();
    this.child = Bun.spawn([executable], {
      cwd: repositoryRoot,
      env: {
        ...process.env,
        FLEKTOR_CONFORMANCE_GRPC_BIND: `127.0.0.1:${grpcPort}`,
        FLEKTOR_CONFORMANCE_HTTP_BIND: `127.0.0.1:${httpPort}`,
        FLEKTOR_CONFORMANCE_TOKEN: this.authToken,
      },
      stdout: 'inherit',
      stderr: 'pipe',
    });
    try {
      const endpoints = await this.withTimeout(
        this.waitForEndpoints(),
        conformanceHostStartupTimeoutMs,
      );
      this.grpcUrl = endpoints.grpc;
      this.connectUrl = endpoints.connect;
    } catch (error) {
      await this.close();
      throw error;
    }
  }

  private async build(): Promise<string> {
    const build = Bun.spawn(
      [
        'cargo',
        'build',
        '--locked',
        '--offline',
        '-p',
        'flektor-app-loopback',
        '--no-default-features',
        '--features',
        'conformance',
        '--bin',
        conformanceHostBinary,
        '--message-format=json-render-diagnostics',
      ],
      {
        cwd: repositoryRoot,
        env: {
          ...process.env,
          CARGO_PROFILE_DEV_DEBUG: '0',
          CARGO_PROFILE_DEV_OPT_LEVEL: '1',
        },
        stdout: 'pipe',
        stderr: 'inherit',
      },
    );
    const messages = await new Response(build.stdout).text();
    const status = await build.exited;
    if (status !== 0)
      throw new Error(`Code conformance Host build exited with ${status}`);
    for (const line of messages.split('\n')) {
      if (line.length === 0) continue;
      const message = JSON.parse(line) as {
        target?: { name?: string };
        executable?: string | null;
      };
      if (
        message.target?.name === conformanceHostBinary &&
        typeof message.executable === 'string'
      )
        return message.executable;
    }
    throw new Error('Code conformance Host executable was not built');
  }

  async close(): Promise<void> {
    const child = this.child;
    this.child = undefined;
    if (child !== undefined) {
      child.kill();
      await child.exited;
    }
  }

  private async freePort(): Promise<number> {
    const server = createServer();
    await new Promise<void>((resolveListen, reject) => {
      server.once('error', reject);
      server.listen(0, '127.0.0.1', resolveListen);
    });
    const address = server.address();
    if (address === null || typeof address === 'string') {
      server.close();
      throw new Error('could not reserve a loopback port');
    }
    const { port } = address;
    await new Promise<void>((resolveClose, reject) =>
      server.close((error) => (error ? reject(error) : resolveClose())),
    );
    return port;
  }

  private async waitForEndpoints(): Promise<{
    grpc: string;
    connect: string;
  }> {
    const child = this.child;
    if (child === undefined) throw new Error('Code conformance Host is absent');
    const stderr = child.stderr;
    if (stderr === undefined || typeof stderr === 'number')
      throw new Error('Code conformance Host stderr is not piped');
    const reader = stderr.getReader();
    const decoder = new TextDecoder();
    let output = '';
    while (true) {
      const { value, done } = await reader.read();
      if (done) {
        const status = await child.exited;
        throw new Error(
          `Code conformance Host exited with status ${status}: ${output.trim()}`,
        );
      }
      const chunk = decoder.decode(value, { stream: true });
      output += chunk;
      process.stderr.write(chunk);
      const match = output.match(
        /listening on (https?:\/\/[^\s]+) \(connect (https?:\/\/[^)\s]+)\)/,
      );
      if (match?.[1] && match[2]) {
        void this.drainStderr(reader, decoder);
        return { grpc: match[1], connect: match[2] };
      }
    }
  }

  private async drainStderr(
    reader: ReadableStreamDefaultReader<Uint8Array>,
    decoder: TextDecoder,
  ): Promise<void> {
    while (true) {
      const { value, done } = await reader.read();
      if (done) {
        const final = decoder.decode();
        if (final) process.stderr.write(final);
        return;
      }
      process.stderr.write(decoder.decode(value, { stream: true }));
    }
  }

  private async withTimeout<T>(
    value: Promise<T>,
    durationMs: number,
  ): Promise<T> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([
        value,
        new Promise<never>((_resolve, reject) => {
          timer = setTimeout(
            () =>
              reject(
                new Error(
                  `Code conformance Host startup exceeded ${durationMs}ms`,
                ),
              ),
            durationMs,
          );
        }),
      ]);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }
}

await checkTarball();
