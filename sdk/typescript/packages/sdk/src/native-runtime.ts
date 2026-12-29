import { createHash, randomUUID } from 'node:crypto';
import { existsSync, readFileSync, statSync } from 'node:fs';
import { createRequire } from 'node:module';
import {
  chmod,
  mkdir,
  readFile,
  rename,
  rm,
  stat,
  writeFile,
} from 'node:fs/promises';
import { homedir } from 'node:os';
import { dirname, resolve } from 'node:path';
import { FlektorError } from '@flektor-io/core';
import {
  bridgeFailure,
  isManagedNativeProfile,
  libraryFileName,
  nativeRuntimePackageName,
  selectInstalledRuntimePackage,
  type ManagedNativeProfile,
  resolveNativePayloadPath,
  selectBridgeLibrary,
  type NativeBridgeAsset,
  type NativeBridgeProfile,
  type PreparedBridge,
  type SelectedBridge,
} from './native-host-package.js';
import {
  extractRuntimePayload,
  type NativePayloadContents,
  type ExtractedRuntimePayload,
} from './native-runtime-payload.js';

export type ComponentBootstrap = {
  readonly project?: string;
  readonly componentCache?: string;
  readonly offline?: boolean;
  readonly profile?: ManagedNativeProfile;
};

export type RuntimeAssetDependencies = {
  readonly assetRoot: string;
  readonly target: string;
  readonly sdkVersion: string;
  readonly payloadSources?: readonly RuntimePayloadSource[];
  readonly runtimePackageResolver?: (packageName: string) => string | undefined;
};

type RuntimePayloadSource = (
  entry: NativeBridgeAsset,
  payloadFile: string,
) => Promise<Buffer | undefined>;

export async function prepareBridgeLibrary(
  dependencies: RuntimeAssetDependencies,
  bootstrap: ComponentBootstrap = {},
  signal?: AbortSignal,
  requestedProfile?: NativeBridgeProfile,
): Promise<PreparedBridge> {
  const profile = requestedProfile ?? runtimeProfile(bootstrap);
  const selected = selectBridgeLibrary(
    dependencies.assetRoot,
    dependencies.target,
    dependencies.sdkVersion,
    profile,
  );
  const cacheRoot = runtimeCacheRoot(bootstrap.componentCache);
  const library = resolve(
    cacheRoot,
    'native-runtimes',
    dependencies.sdkVersion,
    selected.entry.artifactProfile,
    selected.entry.target,
    selected.entry.librarySha256,
    libraryFileName(selected.entry.target),
  );
  const processHost = runtimeProcessHostPath(library, selected.entry);
  throwIfAborted(signal);
  if (existsSync(library)) {
    const cached = await matchesRuntime(library, processHost, selected.entry);
    throwIfAborted(signal);
    if (cached)
      return {
        ...selected,
        library,
        ...(processHost === undefined ? {} : { processHost }),
      };
  }
  return waitForSignal(
    resolveRuntime(selected, library, dependencies, signal),
    signal,
  );
}

async function resolveRuntime(
  selected: SelectedBridge,
  library: string,
  dependencies: RuntimeAssetDependencies,
  signal?: AbortSignal,
): Promise<PreparedBridge> {
  throwIfAborted(signal);
  if (existsSync(library)) {
    const processHost = runtimeProcessHostPath(library, selected.entry);
    const cached = await matchesRuntime(library, processHost, selected.entry);
    throwIfAborted(signal);
    if (cached)
      return {
        ...selected,
        library,
        ...(processHost === undefined ? {} : { processHost }),
      };
  }
  const resolvedPayload = await resolveRuntimePayload(
    selected,
    dependencies,
    signal,
  );
  throwIfAborted(signal);
  const runtimeSelection = resolvedPayload.selected;
  const extracted = resolvedPayload.payload;
  try {
    await writeCachedArtifact(library, extracted.library, signal);
    const processHost = runtimeProcessHostPath(library, selected.entry);
    if (processHost !== undefined) {
      if (extracted.processHost === undefined)
        throw new Error(
          'verified runtime payload has no process Host executable',
        );
      await writeCachedArtifact(
        processHost,
        extracted.processHost,
        signal,
        true,
      );
      return { ...runtimeSelection, library, processHost };
    }
  } catch (cause) {
    throwIfAborted(signal);
    const processHost = runtimeProcessHostPath(library, selected.entry);
    if (
      existsSync(library) &&
      (await matchesRuntime(library, processHost, selected.entry))
    )
      return {
        ...runtimeSelection,
        library,
        ...(processHost === undefined ? {} : { processHost }),
      };
    throw bridgeFailure(
      'NATIVE_BRIDGE_LIBRARY_MISSING',
      `Flektor runtime for ${selected.entry.target} could not be stored in the cache; check cache permissions or set FLEKTOR_CACHE_DIR to a writable location.`,
      cause,
      'cache_unwritable',
    );
  }
  return { ...runtimeSelection, library };
}

async function resolveRuntimePayload(
  selected: SelectedBridge,
  dependencies: RuntimeAssetDependencies,
  signal?: AbortSignal,
): Promise<{ selected: SelectedBridge; payload: ExtractedRuntimePayload }> {
  const stagedDirectory = process.env.FLEKTOR_NATIVE_RUNTIME_ASSET_DIR;
  let runtimeSelection = selected;
  let sourceDescription = 'configured local staging directory';
  let payloadRoot = stagedDirectory;
  if (payloadRoot === undefined) {
    const packageName = nativeRuntimePackageName(dependencies.target);
    const packageRoot =
      dependencies.runtimePackageResolver === undefined
        ? resolveInstalledRuntimePackage(packageName)
        : dependencies.runtimePackageResolver(packageName);
    if (packageRoot === undefined)
      throw bridgeFailure(
        'NATIVE_BRIDGE_LIBRARY_MISSING',
        `Flektor runtime package ${packageName} is not installed. Reinstall without --omit=optional, or set FLEKTOR_NATIVE_RUNTIME_ASSET_DIR to a directory containing staged runtime payloads.`,
        undefined,
        'runtime_package_missing',
      );
    runtimeSelection = selectInstalledRuntimePackage(selected, packageRoot);
    payloadRoot = runtimeSelection.payloadRoot;
    sourceDescription = `installed runtime package ${packageName}`;
  }
  const source =
    dependencies.payloadSources?.[0] ??
    (async (_entry: NativeBridgeAsset, payloadFile: string) =>
      payloadRoot === undefined
        ? undefined
        : readFileIfPresent(
            resolveNativePayloadPath(payloadRoot, payloadFile),
          ));
  const contents: Record<keyof NativePayloadContents, Buffer> = {} as Record<
    keyof NativePayloadContents,
    Buffer
  >;
  for (const key of [
    'library',
    'processHost',
    'bridgeManifest',
    'provenance',
  ] as const) {
    throwIfAborted(signal);
    const descriptor = runtimeSelection.entry.payload[key];
    let payload: Buffer | undefined;
    try {
      payload = await source(runtimeSelection.entry, descriptor.file);
    } catch (cause) {
      throwIfAborted(signal);
      if (cause instanceof FlektorError) throw cause;
      throw bridgeFailure(
        'NATIVE_BRIDGE_LIBRARY_MISSING',
        `Flektor runtime payload ${descriptor.file} could not be read from the ${sourceDescription}`,
        cause,
        'payload_invalid',
      );
    }
    if (payload === undefined)
      throw bridgeFailure(
        'NATIVE_BRIDGE_LIBRARY_MISSING',
        `Flektor runtime payload ${descriptor.file} is missing from the ${sourceDescription}`,
        undefined,
        'asset_missing',
      );
    contents[key] = payload;
  }
  return {
    selected: runtimeSelection,
    payload: extractRuntimePayload(contents, runtimeSelection.entry),
  };
}

function resolveInstalledRuntimePackage(
  packageName: string,
): string | undefined {
  try {
    const require = createRequire(import.meta.url);
    return dirname(require.resolve(`${packageName}/package.json`));
  } catch (cause) {
    if (
      cause !== null &&
      typeof cause === 'object' &&
      'code' in cause &&
      cause.code === 'MODULE_NOT_FOUND'
    )
      return undefined;
    throw cause;
  }
}

async function readFileIfPresent(path: string): Promise<Buffer | undefined> {
  try {
    return await readFile(path);
  } catch (cause) {
    if (isMissingFile(cause)) return undefined;
    throw cause;
  }
}

function isMissingFile(cause: unknown): boolean {
  return (
    cause !== null &&
    typeof cause === 'object' &&
    'code' in cause &&
    cause.code === 'ENOENT'
  );
}

function runtimeProcessHostPath(
  library: string,
  entry: NativeBridgeAsset,
): string | undefined {
  if (entry.processHost === undefined) return undefined;
  return resolve(dirname(library), entry.processHost);
}

async function writeCachedArtifact(
  destination: string,
  bytes: Buffer,
  signal?: AbortSignal,
  executable = false,
): Promise<void> {
  const temporary = `${destination}.${randomUUID()}.tmp`;
  try {
    await mkdir(dirname(destination), { recursive: true });
    await writeFile(temporary, bytes, { flag: 'wx' });
    throwIfAborted(signal);
    await rename(temporary, destination);
    if (executable && process.platform !== 'win32')
      await chmod(destination, 0o755);
  } catch (cause) {
    await rm(temporary, { force: true }).catch(() => undefined);
    throw cause;
  }
}

function throwIfAborted(signal?: AbortSignal): void {
  if (!signal?.aborted) return;
  const error =
    signal.reason instanceof Error
      ? signal.reason
      : new Error('Flektor runtime preparation was cancelled');
  error.name ||= 'AbortError';
  throw error;
}

function waitForSignal<T>(
  operation: Promise<T>,
  signal?: AbortSignal,
): Promise<T> {
  if (signal === undefined) return operation;
  if (signal.aborted)
    return Promise.reject(
      signal.reason ?? new Error('Flektor runtime preparation was cancelled'),
    );
  return new Promise<T>((resolve, reject) => {
    const cleanup = (): void => signal.removeEventListener('abort', onAbort);
    const onAbort = (): void => {
      cleanup();
      reject(
        signal.reason ?? new Error('Flektor runtime preparation was cancelled'),
      );
    };
    signal.addEventListener('abort', onAbort, { once: true });
    operation.then(
      (value) => {
        cleanup();
        resolve(value);
      },
      (error: unknown) => {
        cleanup();
        reject(error);
      },
    );
  });
}

/** The runtime profile that the component project or the application selects. */
export function runtimeProfile(
  bootstrap: ComponentBootstrap,
): ManagedNativeProfile {
  if (
    bootstrap.profile !== undefined &&
    !isManagedNativeProfile(bootstrap.profile)
  )
    throw bridgeFailure(
      'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
      'Flektor requested an unsupported runtime profile',
    );
  const projectProfile =
    bootstrap.project === undefined
      ? undefined
      : readProjectProfile(bootstrap.project);
  if (
    projectProfile !== undefined &&
    bootstrap.profile !== undefined &&
    projectProfile !== bootstrap.profile
  )
    throw bridgeFailure(
      'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
      'Flektor component project and requested runtime profiles differ',
    );
  return projectProfile ?? bootstrap.profile ?? 'runtime';
}

function readProjectProfile(project: string): ManagedNativeProfile {
  let value: unknown;
  try {
    const path = resolve(project);
    if (statSync(path).size > 1_048_576)
      throw new Error('component project exceeds its size limit');
    value = JSON.parse(readFileSync(path, 'utf8'));
  } catch (cause) {
    throw bridgeFailure(
      'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
      'Flektor component project cannot select a runtime profile',
      cause,
    );
  }
  if (value === null || typeof value !== 'object' || !('runtime' in value))
    throw bridgeFailure(
      'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
      'Flektor component project has no runtime profile',
    );
  const runtime = (value as { runtime?: unknown }).runtime;
  const profile =
    runtime !== null && typeof runtime === 'object' && 'profile' in runtime
      ? (runtime as { profile?: unknown }).profile
      : undefined;
  if (isManagedNativeProfile(profile)) return profile;
  throw bridgeFailure(
    'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
    'Flektor component project declares an unsupported runtime profile',
  );
}

function runtimeCacheRoot(componentCache?: string): string {
  if (componentCache !== undefined) return resolve(componentCache);
  const configured = process.env.FLEKTOR_CACHE_DIR;
  if (configured !== undefined && configured.trim() !== '')
    return resolve(configured);
  if (process.platform === 'win32')
    return resolve(process.env.LOCALAPPDATA ?? homedir(), 'Flektor', 'Cache');
  if (process.platform === 'darwin')
    return resolve(homedir(), 'Library', 'Caches', 'flektor');
  return resolve(
    process.env.XDG_CACHE_HOME ?? resolve(homedir(), '.cache'),
    'flektor',
  );
}

async function matchesLibrary(
  path: string,
  entry: NativeBridgeAsset,
): Promise<boolean> {
  try {
    const bytes = await readFile(path);
    return (
      bytes.byteLength === entry.libraryBytes &&
      createHash('sha256').update(bytes).digest('hex') === entry.librarySha256
    );
  } catch {
    return false;
  }
}

async function matchesRuntime(
  library: string,
  processHost: string | undefined,
  entry: NativeBridgeAsset,
): Promise<boolean> {
  if (!(await matchesLibrary(library, entry))) return false;
  if (entry.processHost === undefined) return true;
  if (processHost === undefined || !existsSync(processHost)) return false;
  try {
    if (
      process.platform !== 'win32' &&
      ((await stat(processHost)).mode & 0o111) === 0
    )
      return false;
    const bytes = await readFile(processHost);
    return (
      bytes.byteLength === entry.processHostBytes &&
      createHash('sha256').update(bytes).digest('hex') ===
        entry.processHostSha256
    );
  } catch {
    return false;
  }
}
