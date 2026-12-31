import { existsSync, readFileSync } from 'node:fs';
import { release as systemRelease } from 'node:os';
import { isAbsolute, normalize, relative, resolve, sep } from 'node:path';
import { arch, platform } from 'node:process';
import { FlektorError } from '@flektor-io/core';
import { BRIDGE_ABI_MAJOR, BRIDGE_ABI_MINOR } from '@flektor-io/contracts';

export const NATIVE_BRIDGE_ID = 'flektor.core-bridge';
export const NATIVE_BRIDGE_ABI_VERSION = BRIDGE_ABI_MAJOR;
export const NATIVE_BRIDGE_ABI_MINOR = BRIDGE_ABI_MINOR;
export const NATIVE_BRIDGE_CONTRACT_VERSION = '1.0.0';
export const NATIVE_BRIDGE_MANIFEST_SCHEMA_VERSION = 7;
export const NATIVE_BRIDGE_ARCHIVE_MANIFEST_SCHEMA_VERSION = 6;
export const NATIVE_BRIDGE_ARTIFACT_PROFILE = 'universal' as const;
export const NATIVE_BRIDGE_SUPPORTED_TARGETS = [
  'aarch64-apple-darwin',
  'x86_64-unknown-linux-gnu',
  'aarch64-unknown-linux-gnu',
  'x86_64-unknown-linux-musl',
  'aarch64-unknown-linux-musl',
  'x86_64-pc-windows-msvc',
] as const;
const NATIVE_BRIDGE_PROFILE = 'runtime' as const;
const NATIVE_SERVICE_PROFILE = 'service' as const;
export type ManagedNativeProfile = 'runtime' | 'service';

export function isManagedNativeProfile(
  value: unknown,
): value is ManagedNativeProfile {
  return value === NATIVE_BRIDGE_PROFILE || value === NATIVE_SERVICE_PROFILE;
}

export const NATIVE_BRIDGE_TEST_PROFILE = 'testing' as const;
export const NATIVE_BRIDGE_PROFILES = [
  NATIVE_BRIDGE_PROFILE,
  NATIVE_BRIDGE_TEST_PROFILE,
  NATIVE_SERVICE_PROFILE,
] as const;
export type NativeBridgeProfile = (typeof NATIVE_BRIDGE_PROFILES)[number];

function isNativeBridgeProfile(value: unknown): value is NativeBridgeProfile {
  return isManagedNativeProfile(value) || value === NATIVE_BRIDGE_TEST_PROFILE;
}

const RUNTIME_CAPABILITIES = [
  'graph',
  'code',
  'component-manager',
  'postgres',
  'workflow-circuit-breaker-control',
] as const;
export const PROFILE_CAPABILITIES = {
  runtime: RUNTIME_CAPABILITIES,
  testing: [...RUNTIME_CAPABILITIES, 'testing-session'],
  service: [
    ...RUNTIME_CAPABILITIES,
    'http',
    'adapter-http-ingress',
    'cache-redis',
    'data-validation',
    'decision-table',
    'decimal',
    'telemetry-otlp',
    'adapter-audit',
    'adapter-vault',
    'adapter-oidc',
    'adapter-s3',
    'adapter-redis',
  ],
} as const;
export const NATIVE_BRIDGE_ARTIFACT_CAPABILITIES = [
  ...RUNTIME_CAPABILITIES,
  'http',
  'adapter-http-ingress',
  'cache-redis',
  'data-validation',
  'decision-table',
  'decimal',
  'telemetry-otlp',
  'adapter-audit',
  'adapter-vault',
  'adapter-oidc',
  'adapter-s3',
  'adapter-redis',
  'testing-session',
] as const;

export type NativeBridgeErrorCode =
  | 'NATIVE_BRIDGE_UNSUPPORTED_PLATFORM'
  | 'NATIVE_BRIDGE_TARGET_UNSUPPORTED'
  | 'NATIVE_BRIDGE_LIBRARY_MISSING'
  | 'NATIVE_BRIDGE_ABI_INCOMPATIBLE'
  | 'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE'
  | 'HOST_START_FAILED';

export type NativeRuntimeFailureReason =
  | 'payload_invalid'
  | 'identity_mismatch'
  | 'cache_unwritable'
  | 'asset_missing'
  | 'runtime_package_missing';

export type NativeBridgeManifest = {
  schemaVersion: number;
  bridge: string;
  sdkVersion: string;
  compatibleSdkMajor: number;
  contractVersion: string;
  abiVersion: number;
  abiMinor: number;
  supportedTargets: string[];
  profiles: string[];
  entries: NativeBridgeAsset[];
};

export type NativePayloadFile = {
  readonly file: string;
  readonly bytes: number;
  readonly sha256: string;
};

export type NativeCompressedPayloadFile = NativePayloadFile & {
  readonly uncompressedBytes: number;
  readonly uncompressedSha256: string;
};

export type NativeBridgePayload = {
  readonly library: NativeCompressedPayloadFile;
  readonly processHost: NativeCompressedPayloadFile;
  readonly bridgeManifest: NativePayloadFile;
  readonly provenance: NativePayloadFile;
};

export type NativeBridgeAsset = {
  target: string;
  profile: string;
  artifactProfile: string;
  payload: NativeBridgePayload;
  sourceRevision: string;
  runtimeVersion: string;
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

export type SelectedBridge = {
  readonly payloadRoot: string;
  readonly manifest: NativeBridgeManifest;
  readonly entry: NativeBridgeAsset;
};

export type PreparedBridge = SelectedBridge & {
  readonly library: string;
  readonly processHost?: string;
};

export type ProcessIdentity = {
  readonly platform: string;
  readonly arch: string;
  readonly libc?: 'glibc' | 'musl' | undefined;
  readonly glibcVersion?: string | undefined;
  readonly macosKernelVersion?: string | undefined;
};

export function libraryFileName(target: string): string {
  if (target.endsWith('apple-darwin')) return 'libflektor_host_loopback.dylib';
  if (
    target.endsWith('unknown-linux-gnu') ||
    target.endsWith('unknown-linux-musl')
  )
    return 'libflektor_host_loopback.so';
  if (target.endsWith('pc-windows-msvc')) return 'flektor_host_loopback.dll';
  throw bridgeFailure(
    'NATIVE_BRIDGE_TARGET_UNSUPPORTED',
    `Flektor local Host target ${target} is not supported`,
  );
}

export function processHostFileName(target: string): string {
  if (!isSupportedTarget(target))
    throw bridgeFailure(
      'NATIVE_BRIDGE_TARGET_UNSUPPORTED',
      `Flektor process Host target ${target} is not supported`,
    );
  return target.endsWith('pc-windows-msvc')
    ? 'flektor-process-host.exe'
    : 'flektor-process-host';
}

function runningOnGlibc(): boolean {
  const report = process.report?.getReport() as
    | { header?: { glibcVersionRuntime?: string } }
    | undefined;
  return typeof report?.header?.glibcVersionRuntime === 'string';
}

function runningLinuxLibc(runtimeArch: string): ProcessIdentity['libc'] {
  if (runningOnGlibc()) return 'glibc';
  const loaderArchitecture =
    runtimeArch === 'x64'
      ? 'x86_64'
      : runtimeArch === 'arm64'
        ? 'aarch64'
        : undefined;
  if (
    loaderArchitecture &&
    existsSync(`/lib/ld-musl-${loaderArchitecture}.so.1`)
  )
    return 'musl';
  return undefined;
}

export function targetTripleForCurrentProcess(
  identity: ProcessIdentity = currentProcessIdentity(),
): string {
  const architecture =
    identity.arch === 'x64'
      ? 'x86_64'
      : identity.arch === 'arm64'
        ? 'aarch64'
        : undefined;
  if (!architecture)
    throw bridgeFailure(
      'NATIVE_BRIDGE_TARGET_UNSUPPORTED',
      `Flektor local Host does not support process architecture ${identity.arch}`,
    );
  assertMinimumPlatform(identity);
  let target: string;
  if (identity.platform === 'darwin') target = `${architecture}-apple-darwin`;
  else if (identity.platform === 'win32')
    target = `${architecture}-pc-windows-msvc`;
  else if (identity.platform === 'linux') {
    if (identity.libc === 'musl') target = `${architecture}-unknown-linux-musl`;
    else if (identity.libc === 'glibc')
      target = `${architecture}-unknown-linux-gnu`;
    else
      throw bridgeFailure(
        'NATIVE_BRIDGE_TARGET_UNSUPPORTED',
        'Flektor local Host requires glibc or musl libc on Linux',
      );
  } else {
    throw bridgeFailure(
      'NATIVE_BRIDGE_TARGET_UNSUPPORTED',
      `Flektor local Host does not support process platform ${identity.platform}`,
    );
  }
  if (!isSupportedTarget(target))
    throw bridgeFailure(
      'NATIVE_BRIDGE_TARGET_UNSUPPORTED',
      `Flektor local Host target ${target} is not supported`,
    );
  return target;
}

function currentProcessIdentity(): ProcessIdentity {
  const report = process.report?.getReport() as
    | { header?: { glibcVersionRuntime?: string } }
    | undefined;
  const header = report?.header;
  return {
    platform,
    arch,
    libc: platform === 'linux' ? runningLinuxLibc(arch) : undefined,
    glibcVersion: header?.glibcVersionRuntime,
    macosKernelVersion: platform === 'darwin' ? systemRelease() : undefined,
  };
}

function assertMinimumPlatform(identity: ProcessIdentity): void {
  if (identity.platform === 'linux' && identity.libc === 'glibc') {
    const version = parseVersion(identity.glibcVersion);
    if (version === undefined || compareVersion(version, [2, 28]) < 0)
      throw unsupportedPlatform(
        'glibc_version',
        'Flektor native runtime requires glibc 2.28 or newer',
        identity.glibcVersion,
      );
  }
  if (identity.platform === 'darwin') {
    const kernel = parseVersion(identity.macosKernelVersion);
    if (kernel === undefined || (kernel[0] ?? 0) < 24)
      throw unsupportedPlatform(
        'macos_version',
        'Flektor native runtime requires macOS 15.0 or newer',
        identity.macosKernelVersion,
      );
  }
}

function parseVersion(value: string | undefined): number[] | undefined {
  if (value === undefined) return undefined;
  const match = /^(\d+)\.(\d+)(?:\.(\d+))?/.exec(value);
  if (match === null) return undefined;
  return [Number(match[1]), Number(match[2]), Number(match[3] ?? 0)];
}

function compareVersion(left: number[], right: number[]): number {
  for (let index = 0; index < Math.max(left.length, right.length); index += 1) {
    const a = left[index] ?? 0;
    const b = right[index] ?? 0;
    if (a !== b) return a < b ? -1 : 1;
  }
  return 0;
}

function unsupportedPlatform(
  reason: 'glibc_version' | 'macos_version',
  message: string,
  actual?: string,
): FlektorError {
  return new FlektorError('NATIVE_BRIDGE_UNSUPPORTED_PLATFORM', message, {
    reason,
    ...(actual === undefined ? {} : { actual }),
  });
}

const verifiedPackages = new Map<string, SelectedBridge>();

export function selectBridgeLibrary(
  assetRoot: string,
  target: string,
  sdkVersion: string,
  profile: NativeBridgeProfile = NATIVE_BRIDGE_PROFILE,
): SelectedBridge {
  const key = `${resolve(assetRoot)}|${target}|${profile}|${sdkVersion}`;
  const cached = verifiedPackages.get(key);
  if (cached !== undefined) return cached;
  const selected = verifyBridgePackage(assetRoot, target, sdkVersion, profile);
  verifiedPackages.set(key, selected);
  return selected;
}

const NATIVE_RUNTIME_PACKAGE_BY_TARGET: Readonly<Record<string, string>> = {
  'aarch64-apple-darwin': '@flektor-io/runtime-darwin-arm64',
  'x86_64-unknown-linux-gnu': '@flektor-io/runtime-linux-x64-gnu',
  'aarch64-unknown-linux-gnu': '@flektor-io/runtime-linux-arm64-gnu',
  'x86_64-unknown-linux-musl': '@flektor-io/runtime-linux-x64-musl',
  'aarch64-unknown-linux-musl': '@flektor-io/runtime-linux-arm64-musl',
  'x86_64-pc-windows-msvc': '@flektor-io/runtime-win32-x64-msvc',
};

export function nativeRuntimePackageName(target: string): string {
  const packageName = NATIVE_RUNTIME_PACKAGE_BY_TARGET[target];
  if (packageName === undefined)
    throw bridgeFailure(
      'NATIVE_BRIDGE_TARGET_UNSUPPORTED',
      `Flektor local Host target ${target} is not supported`,
    );
  return packageName;
}

export function selectInstalledRuntimePackage(
  sdkSelection: SelectedBridge,
  packageRoot: string,
): SelectedBridge {
  let manifest: NativeBridgeManifest;
  try {
    manifest = JSON.parse(
      readFileSync(resolve(packageRoot, 'runtime/manifest.json'), 'utf8'),
    ) as NativeBridgeManifest;
  } catch (cause) {
    throw bridgeFailure(
      'NATIVE_BRIDGE_LIBRARY_MISSING',
      'Flektor installed runtime package manifest is missing or invalid',
      cause,
      'payload_invalid',
    );
  }
  validateManifest(manifest, sdkSelection.manifest.sdkVersion);
  if (manifest.sdkVersion !== sdkSelection.manifest.sdkVersion)
    throw bridgeFailure(
      'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
      'Flektor SDK and installed runtime package versions are incompatible',
    );
  const entries = manifest.entries.filter(
    (entry) =>
      entry.target === sdkSelection.entry.target &&
      entry.profile === sdkSelection.entry.profile,
  );
  const entry = entries[0];
  if (entries.length !== 1 || entry === undefined)
    throw bridgeFailure(
      'NATIVE_BRIDGE_LIBRARY_MISSING',
      `Flektor runtime package has no unique asset for ${sdkSelection.entry.target}/${sdkSelection.entry.profile}`,
      undefined,
      'identity_mismatch',
    );
  if (entryIdentity(entry) !== entryIdentity(sdkSelection.entry))
    throw bridgeFailure(
      'NATIVE_BRIDGE_LIBRARY_MISSING',
      'Flektor installed runtime package differs from the SDK-pinned artifact',
      undefined,
      'identity_mismatch',
    );
  return {
    payloadRoot: resolve(packageRoot, 'runtime'),
    manifest,
    entry,
  };
}

function entryIdentity(entry: NativeBridgeAsset): string {
  const { payload, ...identity } = entry;
  const payloadIdentity = Object.keys(payload)
    .sort()
    .map((key) => {
      const descriptor = payload[key as keyof NativeBridgePayload];
      const { file: _file, ...metadata } = descriptor;
      return [key, metadata];
    });
  return JSON.stringify([
    ...Object.keys(identity)
      .sort()
      .map((key) => [
        key,
        (identity as unknown as Record<string, unknown>)[key],
      ]),
    ...payloadIdentity,
  ]);
}

function verifyBridgePackage(
  assetRoot: string,
  target: string,
  sdkVersion: string,
  profile: NativeBridgeProfile,
): SelectedBridge {
  if (!isSupportedTarget(target))
    throw bridgeFailure(
      'NATIVE_BRIDGE_TARGET_UNSUPPORTED',
      `Flektor local Host target ${target} is not supported`,
    );
  let manifest: NativeBridgeManifest;
  try {
    manifest = JSON.parse(
      readFileSync(resolve(assetRoot, 'manifest.json'), 'utf8'),
    ) as NativeBridgeManifest;
  } catch (cause) {
    throw bridgeFailure(
      'NATIVE_BRIDGE_LIBRARY_MISSING',
      'Flektor bridge package manifest is missing or invalid',
      cause,
      'payload_invalid',
    );
  }
  validateManifest(manifest, sdkVersion);
  const entries = manifest.entries.filter(
    (entry) => entry.target === target && entry.profile === profile,
  );
  const entry = entries[0];
  if (entries.length !== 1 || entry === undefined)
    throw bridgeFailure(
      'NATIVE_BRIDGE_LIBRARY_MISSING',
      `Flektor bridge package has no unique asset for ${target}/${profile}`,
      undefined,
      'asset_missing',
    );
  return {
    payloadRoot: resolve(assetRoot, '..', 'native-host'),
    manifest,
    entry,
  };
}

function isSupportedTarget(target: string): boolean {
  return (NATIVE_BRIDGE_SUPPORTED_TARGETS as readonly string[]).includes(
    target,
  );
}

export function resolveNativePayloadPath(
  payloadRoot: string,
  file: string,
): string {
  const normalized = normalize(file).split(sep).join('/');
  const payloadPath = resolve(payloadRoot, file);
  const relativePath = relative(payloadRoot, payloadPath);
  if (
    isAbsolute(file) ||
    file.includes('\\') ||
    normalized !== file ||
    relativePath === '' ||
    relativePath === '..' ||
    relativePath.startsWith(`..${sep}`) ||
    isAbsolute(relativePath)
  )
    throw bridgeFailure(
      'NATIVE_BRIDGE_LIBRARY_MISSING',
      'Flektor bridge manifest contains an unsafe native payload path',
      undefined,
      'identity_mismatch',
    );
  return payloadPath;
}

function validateManifest(
  manifest: NativeBridgeManifest,
  sdkVersion: string,
): void {
  if (
    manifest === null ||
    typeof manifest !== 'object' ||
    manifest.schemaVersion !== NATIVE_BRIDGE_MANIFEST_SCHEMA_VERSION
  )
    throw bridgeFailure(
      'NATIVE_BRIDGE_ABI_INCOMPATIBLE',
      `unsupported Flektor bridge manifest schema ${String(manifest?.schemaVersion)}`,
    );
  if (
    manifest.bridge !== NATIVE_BRIDGE_ID ||
    manifest.abiVersion !== NATIVE_BRIDGE_ABI_VERSION ||
    !Number.isInteger(manifest.abiMinor) ||
    manifest.abiMinor < BRIDGE_ABI_MINOR
  )
    throw bridgeFailure(
      'NATIVE_BRIDGE_ABI_INCOMPATIBLE',
      'Flektor SDK and packaged bridge ABI are incompatible',
    );
  if (
    manifest.compatibleSdkMajor !== parseSdkMajor(sdkVersion) ||
    manifest.contractVersion !== NATIVE_BRIDGE_CONTRACT_VERSION ||
    typeof manifest.sdkVersion !== 'string' ||
    parseSdkMajor(manifest.sdkVersion) !== parseSdkMajor(sdkVersion)
  )
    throw bridgeFailure(
      'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
      `Flektor SDK ${sdkVersion} and the packaged bridge versions or contract are incompatible`,
    );
  if (
    !Array.isArray(manifest.supportedTargets) ||
    manifest.supportedTargets.some((target) => !isSupportedTarget(target)) ||
    new Set(manifest.supportedTargets).size !==
      manifest.supportedTargets.length ||
    !Array.isArray(manifest.profiles) ||
    !manifest.profiles.includes(NATIVE_BRIDGE_PROFILE) ||
    !manifest.profiles.includes(NATIVE_SERVICE_PROFILE) ||
    !manifest.profiles.includes(NATIVE_BRIDGE_TEST_PROFILE) ||
    new Set(manifest.profiles).size !== manifest.profiles.length ||
    manifest.profiles.some((profile) => !isNativeBridgeProfile(profile)) ||
    !Array.isArray(manifest.entries)
  )
    throw bridgeFailure(
      'NATIVE_BRIDGE_LIBRARY_MISSING',
      'Flektor bridge manifest declares an invalid target matrix',
      undefined,
      'identity_mismatch',
    );
  for (const entry of manifest.entries) {
    if (
      entry === null ||
      typeof entry !== 'object' ||
      !manifest.supportedTargets.includes(entry.target) ||
      !isNativeBridgeProfile(entry.profile) ||
      !manifest.profiles.includes(entry.profile) ||
      entry.artifactProfile !== NATIVE_BRIDGE_ARTIFACT_PROFILE ||
      !validNativePayload(entry) ||
      typeof entry.sourceRevision !== 'string' ||
      !/^[a-f0-9]{7,64}$/.test(entry.sourceRevision) ||
      typeof entry.runtimeVersion !== 'string' ||
      parseSdkMajor(entry.runtimeVersion) !== parseSdkMajor(sdkVersion) ||
      entry.library !== libraryFileName(entry.target) ||
      !Number.isSafeInteger(entry.libraryBytes) ||
      entry.libraryBytes <= 0 ||
      !/^[a-f0-9]{64}$/.test(entry.librarySha256) ||
      !Array.isArray(entry.artifactCapabilities) ||
      entry.artifactCapabilities.length !==
        NATIVE_BRIDGE_ARTIFACT_CAPABILITIES.length ||
      NATIVE_BRIDGE_ARTIFACT_CAPABILITIES.some(
        (capability, index) => entry.artifactCapabilities[index] !== capability,
      ) ||
      entry.artifactProcessHost !== processHostFileName(entry.target) ||
      !Number.isSafeInteger(entry.artifactProcessHostBytes) ||
      entry.artifactProcessHostBytes <= 0 ||
      entry.artifactProcessHostBytes > 2 * 1024 * 1024 ||
      typeof entry.artifactProcessHostSha256 !== 'string' ||
      !/^[a-f0-9]{64}$/.test(entry.artifactProcessHostSha256) ||
      entry.artifactProcessHostProtocol !== 'flektor.loopback-host.v1' ||
      entry.artifactProcessHostVersion !== '1' ||
      !validProcessHostAsset(entry) ||
      !Array.isArray(entry.capabilities) ||
      entry.capabilities.some((capability) => typeof capability !== 'string')
    )
      throw bridgeFailure(
        'NATIVE_BRIDGE_LIBRARY_MISSING',
        'Flektor bridge manifest contains an invalid target asset',
        undefined,
        'identity_mismatch',
      );
    const expectedCapabilities = PROFILE_CAPABILITIES[entry.profile];
    if (
      entry.capabilities.length !== expectedCapabilities.length ||
      expectedCapabilities.some(
        (capability, index) => entry.capabilities[index] !== capability,
      )
    )
      throw bridgeFailure(
        'NATIVE_BRIDGE_LIBRARY_MISSING',
        'Flektor bridge manifest declares invalid profile capabilities',
        undefined,
        'identity_mismatch',
      );
  }
  if (
    new Set(manifest.entries.map((entry) => `${entry.target}/${entry.profile}`))
      .size !== manifest.entries.length
  )
    throw bridgeFailure(
      'NATIVE_BRIDGE_LIBRARY_MISSING',
      'Flektor bridge manifest contains duplicate target/profile assets',
      undefined,
      'identity_mismatch',
    );
  for (const target of manifest.supportedTargets) {
    const targetEntries = manifest.entries.filter(
      (entry) => entry.target === target,
    );
    if (
      targetEntries.length !== manifest.profiles.length ||
      new Set(targetEntries.map(artifactIdentityKey)).size !== 1
    )
      throw bridgeFailure(
        'NATIVE_BRIDGE_LIBRARY_MISSING',
        'Flektor universal payload entries do not share one target artifact',
        undefined,
        'identity_mismatch',
      );
  }
}

function artifactIdentityKey(entry: NativeBridgeAsset): string {
  return JSON.stringify([
    entry.payload,
    entry.sourceRevision,
    entry.runtimeVersion,
    entry.library,
    entry.libraryBytes,
    entry.librarySha256,
    entry.artifactProfile,
    entry.artifactCapabilities,
    entry.artifactProcessHost,
    entry.artifactProcessHostBytes,
    entry.artifactProcessHostSha256,
    entry.artifactProcessHostProtocol,
    entry.artifactProcessHostVersion,
  ]);
}

const MAX_NATIVE_PAYLOAD_BYTES = 512 * 1024 * 1024;
const MAX_NATIVE_METADATA_BYTES = 64 * 1024;

function validNativePayload(entry: NativeBridgeAsset): boolean {
  const payload = entry.payload;
  if (payload === null || typeof payload !== 'object') return false;
  return (
    validCompressedPayloadFile(
      payload.library,
      entry.target,
      `${entry.library}.br`,
      entry.libraryBytes,
      entry.librarySha256,
    ) &&
    validCompressedPayloadFile(
      payload.processHost,
      entry.target,
      `${entry.artifactProcessHost}.br`,
      entry.artifactProcessHostBytes,
      entry.artifactProcessHostSha256,
    ) &&
    validMetadataPayloadFile(
      payload.bridgeManifest,
      entry.target,
      'bridge-manifest.json',
    ) &&
    validMetadataPayloadFile(
      payload.provenance,
      entry.target,
      'provenance.json',
    )
  );
}

function validCompressedPayloadFile(
  file: NativeCompressedPayloadFile | undefined,
  target: string,
  filename: string,
  expectedBytes: number,
  expectedSha256: string,
): boolean {
  return (
    file !== undefined &&
    file !== null &&
    validPayloadPath(file, target, filename) &&
    Number.isSafeInteger(file.bytes) &&
    file.bytes > 0 &&
    file.bytes <= MAX_NATIVE_PAYLOAD_BYTES &&
    /^[a-f0-9]{64}$/.test(file.sha256) &&
    Number.isSafeInteger(file.uncompressedBytes) &&
    file.uncompressedBytes > 0 &&
    file.uncompressedBytes <= MAX_NATIVE_PAYLOAD_BYTES &&
    file.uncompressedBytes === expectedBytes &&
    /^[a-f0-9]{64}$/.test(file.uncompressedSha256) &&
    file.uncompressedSha256 === expectedSha256
  );
}

function validMetadataPayloadFile(
  file: NativePayloadFile | undefined,
  target: string,
  filename: string,
): boolean {
  return (
    file !== undefined &&
    file !== null &&
    validPayloadPath(file, target, filename) &&
    Number.isSafeInteger(file.bytes) &&
    file.bytes > 0 &&
    file.bytes <= MAX_NATIVE_METADATA_BYTES &&
    /^[a-f0-9]{64}$/.test(file.sha256)
  );
}

function validPayloadPath(
  file: NativePayloadFile | undefined,
  target: string,
  filename: string,
): boolean {
  return (
    file !== undefined &&
    file !== null &&
    typeof file === 'object' &&
    typeof file.file === 'string' &&
    (file.file === `payload/${target}/${filename}` ||
      file.file === `payload/${filename}`)
  );
}

function validProcessHostAsset(entry: NativeBridgeAsset): boolean {
  const hasProcessHost =
    entry.processHost !== undefined ||
    entry.processHostBytes !== undefined ||
    entry.processHostSha256 !== undefined ||
    entry.processHostProtocol !== undefined ||
    entry.processHostVersion !== undefined;
  if (isManagedNativeProfile(entry.profile)) {
    return (
      entry.processHost === processHostFileName(entry.target) &&
      Number.isSafeInteger(entry.processHostBytes) &&
      (entry.processHostBytes ?? 0) > 0 &&
      typeof entry.processHostSha256 === 'string' &&
      /^[a-f0-9]{64}$/.test(entry.processHostSha256) &&
      entry.processHostProtocol === 'flektor.loopback-host.v1' &&
      entry.processHostVersion === '1' &&
      entry.processHost === entry.artifactProcessHost &&
      entry.processHostBytes === entry.artifactProcessHostBytes &&
      entry.processHostSha256 === entry.artifactProcessHostSha256 &&
      entry.processHostProtocol === entry.artifactProcessHostProtocol &&
      entry.processHostVersion === entry.artifactProcessHostVersion
    );
  }
  return !hasProcessHost;
}

function parseSdkMajor(version: string): number {
  const match = /^(\d+)\.\d+\.\d+(?:[-+].*)?$/.exec(version);
  return match === null ? -1 : Number(match[1]);
}

export function bridgeFailure(
  code: NativeBridgeErrorCode,
  message: string,
  cause?: unknown,
  reason?: NativeRuntimeFailureReason,
): FlektorError {
  return new FlektorError(
    code,
    message,
    reason === undefined ? undefined : { reason },
    cause === undefined ? undefined : { cause },
  );
}

export function hostStartFailure(
  message: string,
  cause?: unknown,
): FlektorError {
  return bridgeFailure('HOST_START_FAILED', message, cause);
}
