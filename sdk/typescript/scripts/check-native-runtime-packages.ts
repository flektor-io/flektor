import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';

type JsonRecord = Record<string, unknown>;
type NativeTarget = {
  triple: string;
  os: string;
  architecture: string;
  abi: string;
  release?: boolean;
  npmPackage?: string;
};

const workspace = resolve(import.meta.dirname, '..');
const root = resolve(workspace, '../..');
const support = JSON.parse(
  readFileSync(resolve(root, 'sdk/metadata/inventory/native-host-support.json'), 'utf8'),
) as {
  sdkVersion: string;
  runtimeFloors: { glibc: string; macOS: string };
  targets: NativeTarget[];
};
const sdk = readJson(resolve(workspace, 'packages/sdk/package.json'));
const nestjs = readJson(resolve(workspace, 'packages/nestjs/package.json'));
const optional =
  sdk.optionalDependencies === undefined
    ? {}
    : record(sdk.optionalDependencies, 'SDK optionalDependencies');
const dependencies = record(sdk.dependencies, 'SDK dependencies');
const packageNames = new Set<string>();

if (support.runtimeFloors.glibc !== '2.28' || support.runtimeFloors.macOS !== '15.0')
  throw new Error('Native runtime floors must match the pre-load checks: glibc 2.28 and macOS 15.0');

for (const target of support.targets.filter((item) => item.release !== false)) {
  if (target.npmPackage === undefined)
    throw new Error(`Missing native runtime npm package for ${target.triple}`);
  if (packageNames.has(target.npmPackage))
    throw new Error(`Duplicate native runtime npm package ${target.npmPackage}`);
  packageNames.add(target.npmPackage);
  const packageName = target.npmPackage.split('/').at(-1)!;
  const manifest = readJson(resolve(workspace, 'packages', packageName, 'package.json'));
  const os = target.os === 'macOS' ? 'darwin' : target.os === 'Windows' ? 'win32' : 'linux';
  const cpu = target.architecture === 'x86_64' ? 'x64' : 'arm64';
  const libc = target.abi === 'glibc' ? ['glibc'] : target.abi === 'musl' ? ['musl'] : undefined;
  if (
    manifest.name !== target.npmPackage ||
    manifest.version !== support.sdkVersion ||
    manifest.private !== true ||
    JSON.stringify(manifest.os) !== JSON.stringify([os]) ||
    JSON.stringify(manifest.cpu) !== JSON.stringify([cpu]) ||
    JSON.stringify(manifest.libc) !== JSON.stringify(libc) ||
    manifest.main !== 'runtime/manifest.json' ||
    !Array.isArray(manifest.files) ||
    !['runtime', 'LICENSE', 'THIRD-PARTY-NOTICES.txt'].every((file) => manifest.files.includes(file))
  )
    throw new Error(`Native npm package selectors or contents differ from inventory: ${target.triple}`);
}

if (Object.keys(optional).length !== 0)
  throw new Error('SDK must not have optional native runtime package dependencies');
if (dependencies['@flektor-io/kernel'] !== '^0.1.0')
  throw new Error('SDK must depend on the standalone @flektor-io/kernel package');

for (const dependency of ['@nestjs/common', '@nestjs/core']) {
  const sdkRange = record(sdk.peerDependencies, 'SDK peerDependencies')[dependency];
  const integrationRange = record(nestjs.peerDependencies, 'NestJS peerDependencies')[dependency];
  if (typeof sdkRange !== 'string' || sdkRange !== integrationRange)
    throw new Error(`SDK and NestJS package peer range differs for ${dependency}`);
}

process.stdout.write(
  `Validated ${packageNames.size} private native staging packages, embedded runtime configuration, and NestJS peer ranges\n`,
);

function readJson(path: string): JsonRecord {
  const value = JSON.parse(readFileSync(path, 'utf8')) as unknown;
  if (value === null || typeof value !== 'object' || Array.isArray(value))
    throw new Error(`Expected JSON object: ${path}`);
  return value as JsonRecord;
}

function record(value: unknown, name: string): Record<string, string> {
  if (value === null || typeof value !== 'object' || Array.isArray(value))
    throw new Error(`${name} must be an object`);
  return value as Record<string, string>;
}
