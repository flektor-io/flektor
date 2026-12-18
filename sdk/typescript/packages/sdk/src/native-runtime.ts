import { createHash, randomUUID } from 'node:crypto';
import { existsSync, readFileSync, statSync } from 'node:fs';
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
  type ManagedNativeProfile,
  selectBridgeLibrary,
  type NativeBridgeAsset,
  type NativeBridgeProfile,
  type PreparedBridge,
  type SelectedBridge,
} from './native-host-package.js';
import {
  extractRuntimeZip,
  verifyAssetPayload,
} from './native-runtime-archive.js';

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
  readonly archiveSources?: readonly RuntimeArchiveSource[];
};

type RuntimeArchiveSource = (
  entry: NativeBridgeAsset,
  embeddedArchivePath: string,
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
    resolveRuntime(
      selected,
      library,
      dependencies,
      signal,
    ),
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
  const asset = await resolveRuntimeArchive(selected, dependencies, signal);
  throwIfAborted(signal);
  const extracted = extractRuntimeZip(asset, selected.entry);
  try {
    await writeCachedArtifact(library, extracted.library, signal);
    const processHost = runtimeProcessHostPath(library, selected.entry);
    if (processHost !== undefined) {
      if (extracted.processHost === undefined)
        throw new Error('verified runtime archive has no process Host executable');
      await writeCachedArtifact(processHost, extracted.processHost, signal, true);
      return { ...selected, library, processHost };
    }
  } catch (cause) {
    throwIfAborted(signal);
    const processHost = runtimeProcessHostPath(library, selected.entry);
    if (existsSync(library) && (await matchesRuntime(library, processHost, selected.entry)))
      return {
        ...selected,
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
  return { ...selected, library };
}

async function resolveRuntimeArchive(
  selected: SelectedBridge,
  dependencies: RuntimeAssetDependencies,
  signal?: AbortSignal,
): Promise<Buffer> {
  const stagedDirectory = process.env.FLEKTOR_NATIVE_RUNTIME_ASSET_DIR;
  const sourceDescription =
    stagedDirectory === undefined
      ? 'installed SDK'
      : 'configured local staging directory';
  const sources =
    dependencies.archiveSources ??
    [async (entry: NativeBridgeAsset, embeddedPath: string) =>
      readFileIfPresent(
        stagedDirectory === undefined
          ? embeddedPath
          : resolve(stagedDirectory, entry.asset),
      )];
  for (const source of sources) {
    throwIfAborted(signal);
    let payload: Buffer | undefined;
    try {
      payload = await source(selected.entry, selected.archivePath);
    } catch (cause) {
      throwIfAborted(signal);
      if (isMissingFile(cause)) continue;
      if (cause instanceof FlektorError) throw cause;
      throw bridgeFailure(
        'NATIVE_BRIDGE_LIBRARY_MISSING',
        `Flektor runtime archive ${selected.entry.asset} could not be read from the ${sourceDescription}`,
        cause,
        'archive_invalid',
      );
    }
    if (payload === undefined) continue;
    return verifyAssetPayload(payload, selected.entry);
  }
  throw bridgeFailure(
    'NATIVE_BRIDGE_LIBRARY_MISSING',
    `Flektor runtime archive ${selected.entry.asset} is missing from the ${sourceDescription}`,
    undefined,
    'asset_missing',
  );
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
  return resolve(
    dirname(library),
    entry.processHostSha256!,
    entry.processHost,
  );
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

function runtimeProfile(bootstrap: ComponentBootstrap): ManagedNativeProfile {
  if (bootstrap.profile !== undefined && !isManagedNativeProfile(bootstrap.profile))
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
      createHash('sha256').update(bytes).digest('hex') === entry.processHostSha256
    );
  } catch {
    return false;
  }
}
