#!/usr/bin/env node

import { createHash, randomUUID } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { mkdir, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { resolve } from 'node:path';
import { FlektorError } from '@flektor-io/core';
import {
  bridgeFailure,
  isManagedNativeProfile,
  selectBridgeLibrary,
  targetTripleForCurrentProcess,
  type ManagedNativeProfile,
  type NativeBridgeAsset,
} from '../native-host-package.js';
import { extractRuntimeZip, verifyAssetPayload } from '../native-runtime-archive.js';
import {
  prepareBridgeLibrary,
  type RuntimeAssetDependencies,
} from '../native-runtime.js';

export type RuntimePrepareOptions = {
  readonly target?: string;
  readonly output?: string;
  readonly profile?: ManagedNativeProfile;
};

export type RuntimePrepareDependencies = {
  readonly assetRoot: string;
  readonly sdkVersion: string;
  readonly targetForCurrentProcess?: () => string;
  readonly environment?: Readonly<{
    FLEKTOR_NATIVE_RUNTIME_ASSET_DIR?: string;
  }>;
};

export type RuntimePrepareResult = {
  readonly target: string;
  readonly asset?: string;
  readonly library?: string;
};

export async function prepareRuntime(
  options: RuntimePrepareOptions,
  dependencies: RuntimePrepareDependencies = packageDependencies(),
): Promise<RuntimePrepareResult> {
  const target = options.target ?? (dependencies.targetForCurrentProcess ?? targetTripleForCurrentProcess)();
  const selected = selectBridgeLibrary(
    dependencies.assetRoot,
    target,
    dependencies.sdkVersion,
    options.profile,
  );

  if (options.output === undefined) {
    const runtimeDependencies: RuntimeAssetDependencies = {
      assetRoot: dependencies.assetRoot,
      target,
      sdkVersion: dependencies.sdkVersion,
      ...(dependencies.environment === undefined
        ? {}
        : {
            archiveSources: [async (entry: NativeBridgeAsset, embeddedPath: string) => {
              const stagedDirectory = dependencies.environment?.FLEKTOR_NATIVE_RUNTIME_ASSET_DIR;
              const archivePath = stagedDirectory === undefined
                ? embeddedPath
                : resolve(stagedDirectory, entry.asset);
              try {
                return await readFile(archivePath);
              } catch (cause) {
                if (
                  cause !== null &&
                  typeof cause === 'object' &&
                  'code' in cause &&
                  cause.code === 'ENOENT'
                )
                  return undefined;
                throw cause;
              }
            }],
          }),
    };
    const prepared = await prepareBridgeLibrary(
      runtimeDependencies,
      options.profile === undefined ? {} : { profile: options.profile },
    );
    return { target, library: prepared.library };
  }

  const stagedDirectory = (dependencies.environment ?? process.env)
    .FLEKTOR_NATIVE_RUNTIME_ASSET_DIR;
  const archivePath =
    stagedDirectory === undefined
      ? selected.archivePath
      : resolve(stagedDirectory, selected.entry.asset);
  let payload: Buffer;
  try {
    payload = await readFile(archivePath);
  } catch (cause) {
    throw bridgeFailure(
      'NATIVE_BRIDGE_LIBRARY_MISSING',
      `Flektor runtime archive ${selected.entry.asset} is unavailable from the ${stagedDirectory === undefined ? 'installed SDK' : 'configured local staging directory'}`,
      cause,
      cause !== null && typeof cause === 'object' && 'code' in cause && cause.code === 'ENOENT'
        ? 'asset_missing'
        : 'archive_invalid',
    );
  }
  const verified = verifyAssetPayload(payload, selected.entry);
  extractRuntimeZip(verified, selected.entry);
  const asset = await writeAsset(options.output, selected.entry, verified);
  return { target, asset };
}

export async function runCli(
  arguments_: readonly string[] = process.argv.slice(2),
  dependencies: RuntimePrepareDependencies = packageDependencies(),
  writeLine: (message: string) => void = (message) => console.log(message),
): Promise<number> {
  try {
    if (arguments_.length === 1 && (arguments_[0] === '--help' || arguments_[0] === '-h')) {
      writeLine('Usage: flektor runtime prepare [--target <triple>] [--profile <runtime|service>] [--output <directory>]');
      return 0;
    }
    if (arguments_[0] !== 'runtime' || arguments_[1] !== 'prepare')
      throw new Error('Expected `flektor runtime prepare`.');

    const options = parseOptions(arguments_.slice(2));
    const result = await prepareRuntime(options, dependencies);
    if (result.asset !== undefined)
      writeLine(`Prepared Flektor runtime asset for ${result.target}: ${result.asset}`);
    else
      writeLine(`Flektor runtime is ready for ${result.target}: ${result.library}`);
    return 0;
  } catch (error) {
    const message = error instanceof Error ? error.message : 'Flektor runtime preparation failed';
    const action = error instanceof FlektorError ? error.recommendedAction : undefined;
    writeLine(`Error: ${message}${action === undefined ? '' : `\nAction: ${action}`}`);
    return 1;
  }
}

function parseOptions(arguments_: readonly string[]): RuntimePrepareOptions {
  let target: string | undefined;
  let output: string | undefined;
  let profile: ManagedNativeProfile | undefined;
  for (let index = 0; index < arguments_.length; index += 1) {
    const argument = arguments_[index];
    if (argument === undefined) continue;
    const [flag, inlineValue] = argument.split('=', 2);
    const value = inlineValue ?? arguments_[index + 1];
    if (flag !== '--target' && flag !== '--output' && flag !== '--profile')
      throw new Error(`Unknown option ${argument}.`);
    if (value === undefined || value.trim() === '' || (inlineValue === undefined && value.startsWith('--')))
      throw new Error(`Option ${flag} requires a value.`);
    if (flag === '--target') {
      if (target !== undefined) throw new Error('Option --target may only be provided once.');
      target = value;
    } else if (flag === '--profile') {
      if (profile !== undefined) throw new Error('Option --profile may only be provided once.');
      if (!isManagedNativeProfile(value)) throw new Error('Option --profile must be runtime or service.');
      profile = value;
    } else {
      if (output !== undefined) throw new Error('Option --output may only be provided once.');
      output = value;
    }
    if (inlineValue === undefined) index += 1;
  }
  return {
    ...(target === undefined ? {} : { target }),
    ...(output === undefined ? {} : { output }),
    ...(profile === undefined ? {} : { profile }),
  };
}

async function writeAsset(
  outputDirectory: string,
  entry: NativeBridgeAsset,
  payload: Buffer,
): Promise<string> {
  const directory = resolve(outputDirectory);
  await mkdir(directory, { recursive: true });
  const destination = resolve(directory, entry.asset);
  if (existsSync(destination)) {
    const current = await readFile(destination);
    if (
      current.byteLength === payload.byteLength &&
      createHash('sha256').update(current).digest('hex') === entry.sha256
    )
      return destination;
    throw new Error(`Refusing to replace a different runtime asset at ${destination}.`);
  }
  const temporary = `${destination}.${randomUUID()}.tmp`;
  try {
    await writeFile(temporary, payload, { flag: 'wx' });
    await rename(temporary, destination);
  } catch (error) {
    await rm(temporary, { force: true }).catch(() => undefined);
    throw error;
  }
  return destination;
}

function packageDependencies(): RuntimePrepareDependencies {
  const assetRoot = [
    resolve(import.meta.dirname),
    resolve(import.meta.dirname, '../../dist/bin'),
  ].find((candidate) => existsSync(resolve(candidate, 'manifest.json')));
  const packageFile = resolve(import.meta.dirname, '../../package.json');
  let sdkVersion: string | undefined;
  try {
    const packageJson = JSON.parse(readFileSync(packageFile, 'utf8')) as {
      name?: string;
      version?: string;
    };
    if (packageJson.name === '@flektor-io/sdk') sdkVersion = packageJson.version;
  } catch {}
  if (assetRoot === undefined || sdkVersion === undefined)
    throw new Error('Could not find the packaged @flektor-io/sdk runtime manifest.');
  return { assetRoot, sdkVersion };
}

if (
  process.argv[1] !== undefined &&
  resolve(process.argv[1]) === fileURLToPath(import.meta.url)
) {
  void runCli().then((status) => {
    process.exitCode = status;
  });
}
