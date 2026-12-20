import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';

const workspace = resolve(import.meta.dirname, '..');
const root = resolve(workspace, 'packages');
const support = JSON.parse(
  readFileSync(
    resolve(workspace, '../metadata/inventory/native-host-support.json'),
    'utf8',
  ),
) as { targets: Array<{ npmPackage?: string }> };
const runtimePackages = support.targets
  .map(({ npmPackage }) => npmPackage?.split('/').at(-1))
  .filter((name): name is string => name !== undefined);
const expectedPublic = new Set(['sdk', ...runtimePackages]);
const packageNames = [
  'sdk',
  'authoring',
  'kernel',
  'plugin-api',
  'types',
  'contracts',
  'core',
  'code',
  'runtime',
  'wasm',
  'client',
  'plugin-host',
  'nestjs',
];
packageNames.push(...runtimePackages);

for (const name of packageNames) {
  const path = resolve(root, name, 'package.json');
  const packageJson = JSON.parse(readFileSync(path, 'utf8')) as {
    private?: boolean;
    publishConfig?: { access?: string };
    dependencies?: Record<string, string>;
    peerDependencies?: Record<string, string>;
    devDependencies?: Record<string, string>;
    scripts?: Record<string, string>;
  };
  const isPublic = expectedPublic.has(name);
  if (
    (isPublic && packageJson.private !== false) ||
    (!isPublic && packageJson.private !== true)
  )
    throw new Error(`Invalid npm visibility for ${name}`);
  if (!isPublic && packageJson.publishConfig !== undefined)
    throw new Error(`Private package has publish configuration: ${name}`);
  if (isPublic && packageJson.publishConfig?.access !== 'public')
    throw new Error(
      `Public package must declare public publish access: ${name}`,
    );
  if (
    isPublic &&
    Object.values({
      ...(packageJson.dependencies ?? {}),
      ...(packageJson.peerDependencies ?? {}),
    }).some((version) => version.startsWith('workspace:'))
  )
    throw new Error(`Public package contains a workspace dependency: ${name}`);
  if (
    Object.keys(packageJson.scripts ?? {}).some((script) =>
      script.includes('publish'),
    )
  )
    throw new Error(`Publish script is not allowed: ${name}`);
}

process.stdout.write(
  `Package visibility is valid for ${expectedPublic.size} public packages\n`,
);
