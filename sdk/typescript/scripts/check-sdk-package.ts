import { createRequire } from 'node:module';
import { readdirSync, readFileSync, statSync } from 'node:fs';
import { resolve } from 'node:path';

const packageRoot = resolve(import.meta.dirname, '../packages/sdk');
const distRoot = resolve(packageRoot, 'dist');
const packageJson = JSON.parse(
  readFileSync(resolve(packageRoot, 'package.json'), 'utf8'),
) as {
  name?: string;
  version?: string;
  private?: boolean;
  dependencies?: Record<string, string>;
  devDependencies?: Record<string, string>;
  exports?: Record<string, unknown>;
};

if (packageJson.name !== '@flektor-io/sdk')
  throw new Error('SDK package has an unexpected name');
if (
  typeof packageJson.version !== 'string' ||
  !/^\d+\.\d+\.\d+$/.test(packageJson.version)
)
  throw new Error('SDK package must have a stable semantic version');
if (packageJson.private !== false)
  throw new Error('SDK package must be public');

const packageText = JSON.stringify(packageJson);
if (packageText.includes('workspace:'))
  throw new Error('SDK package manifest contains a workspace dependency');

for (const dependencyName of Object.keys({
  ...(packageJson.dependencies ?? {}),
  ...(packageJson.devDependencies ?? {}),
})) {
  if (dependencyName.startsWith('@flektor-io/'))
    throw new Error(
      `SDK package leaks an internal dependency: ${dependencyName}`,
    );
}

const requiredFiles = [
  'index.js',
  'index.cjs',
  'index.d.ts',
  'kernel.js',
  'kernel.cjs',
  'kernel.d.ts',
  'runtime.js',
  'runtime.cjs',
  'runtime.d.ts',
  'connect.js',
  'connect.cjs',
  'connect.d.ts',
  'plugins.js',
  'plugins.cjs',
  'plugins.d.ts',
  'testing.js',
  'testing.cjs',
  'testing.d.ts',
  'nestjs.js',
  'nestjs.cjs',
  'nestjs.d.ts',
];
for (const file of requiredFiles) {
  if (!statExists(resolve(distRoot, file)))
    throw new Error(`SDK build is missing dist/${file}`);
}

for (const [subpath, conditions] of Object.entries(packageJson.exports ?? {})) {
  if (conditions === null || typeof conditions !== 'object')
    throw new Error(`SDK export ${subpath} has no conditional export map`);
  const entry = conditions as Record<string, unknown>;
  for (const condition of ['types', 'import', 'require']) {
    const path = entry[condition];
    if (typeof path !== 'string' || !statExists(resolve(packageRoot, path)))
      throw new Error(
        `SDK export ${subpath} is missing its ${condition} target`,
      );
  }
}

const require = createRequire(import.meta.url);
const commonJsSdk = require(resolve(distRoot, 'index.cjs')) as Record<
  string,
  unknown
>;
if (
  typeof commonJsSdk.Flektor !== 'function' ||
  typeof commonJsSdk.Workflow !== 'function'
)
  throw new Error('SDK CommonJS root entry is missing its supported exports');
const commonJsKernel = require(resolve(distRoot, 'kernel.cjs')) as Record<
  string,
  unknown
>;
for (const name of [
  'KernelDefinition',
  'KernelRun',
  'KernelError',
  'compileDefinition',
  'runToCompletion',
])
  if (!(name in commonJsKernel))
    throw new Error(`SDK CommonJS Kernel entry is missing ${name}`);

const distFiles = collectFiles(distRoot);
if (statExists(resolve(distRoot, 'native-host')))
  throw new Error('SDK dist must not embed native runtime package payloads');
for (const file of distFiles) {
  if (file.endsWith('.wasm')) continue;
  if (file.endsWith('.map'))
    throw new Error(
      'SDK dist must not include source maps with embedded sources',
    );
  if (!/\.(?:[cm]?js|d\.ts)$/u.test(file)) continue;
  const content = readFileSync(file, 'utf8');
  if (
    /@flektor-io\/(?:core|contracts|kernel|nestjs|runtime|client|plugins|plugin-host|wasm)(?=[/'"]|$)/.test(
      content,
    )
  )
    throw new Error(`SDK artifact contains a private package import: ${file}`);
}

const productionEntries = [
  'index',
  'kernel',
  'runtime',
  'connect',
  'plugins',
  'nestjs',
];
const forbiddenSurface =
  /(?:^|[^A-Za-z])(?:LocalFlektorRuntime|DirectExecutionBackend|RuntimeSession|EmbeddedProcess|validateDocument|digestAuthoringDocument|digestJson|canonicalize|canonicalBytes|explain|OperationCatalog|runGraph)(?:$|[^A-Za-z])|FLEKTOR_ALLOW_LOCAL_FALLBACK|RuntimeMode\.Embedded/;
for (const entry of productionEntries) {
  for (const suffix of ['.js', '.d.ts']) {
    const path = resolve(distRoot, `${entry}${suffix}`);
    const content = readFileSync(path, 'utf8');
    if (forbiddenSurface.test(content))
      throw new Error(
        `SDK public entry exposes forbidden translator surface: dist/${entry}${suffix}`,
      );
  }
}
if (
  !readFileSync(resolve(distRoot, 'testing.d.ts'), 'utf8').includes(
    'TestSession',
  )
)
  throw new Error('SDK testing entry must expose TestSession');
const testingEntry = readFileSync(resolve(distRoot, 'testing.d.ts'), 'utf8');
for (const name of ['Handler', 'TestClock', 'TestExecution'])
  if (!testingEntry.includes(name))
    throw new Error(`SDK testing entry must expose ${name}`);

const coreDistRoot = resolve(import.meta.dirname, '../packages/core/dist');
const coreIndexDts = readFileSync(resolve(coreDistRoot, 'index.d.ts'), 'utf8');
const coreForbidden =
  /(?:^|[^A-Za-z])(?:validateDocument|digestAuthoringDocument|OperationCatalog|canonicalize|canonicalBytes|explain|runGraph|FakeClock|LocalFlektorRuntime)(?:$|[^A-Za-z])/;
if (coreForbidden.test(coreIndexDts))
  throw new Error(
    'core production entry exports forbidden semantic or testing surface',
  );
if (
  !readFileSync(resolve(coreDistRoot, 'testing.d.ts'), 'utf8').includes(
    'validateDocument',
  )
)
  throw new Error('core testing entry must expose validateDocument');

const rootEntry = readFileSync(resolve(distRoot, 'index.js'), 'utf8');
if (rootEntry.includes('@nestjs/'))
  throw new Error('Core SDK entry loads NestJS: dist/index.js');

process.stdout.write('SDK package artifact is valid\n');

function statExists(path: string): boolean {
  try {
    statSync(path);
    return true;
  } catch {
    return false;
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
