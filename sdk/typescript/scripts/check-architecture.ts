import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { resolve, sep } from 'node:path';
import ts from 'typescript';
import {
  TypeScriptDependencyGuard,
  TypeScriptImportGraphGuard,
} from './architecture-guard.js';

const packagesRoot = resolve(import.meta.dirname, '../packages');
const packageNames = new Set([
  'types',
  'contracts',
  'core',
  'plugins',
  'plugin-host',
  'runtime',
  'client',
  'wasm',
  'nestjs',
  'sdk',
  'authoring',
]);
const allowed: Record<string, Set<string>> = {
  types: new Set(),
  contracts: new Set(['types']),
  core: new Set(['types', 'contracts']),
  plugins: new Set(['types']),
  'plugin-host': new Set(['types', 'plugins']),
  runtime: new Set(['types', 'contracts', 'core']),
  client: new Set(['types', 'contracts', 'core']),
  wasm: new Set(['types', 'core']),
  nestjs: new Set([
    'types',
    'core',
    'contracts',
    'plugins',
    'plugin-host',
    'runtime',
    'client',
  ]),
  sdk: new Set(
    [...packageNames].filter((name) => name !== 'sdk' && name !== 'authoring'),
  ),
  authoring: new Set(['sdk', 'types']),
};

const violations: string[] = [];
const dependencyGuard = new TypeScriptDependencyGuard(packageNames, allowed);
const sdkConfigPath = resolve(packagesRoot, 'sdk', 'tsconfig.json');
const sdkConfigFile = ts.readConfigFile(sdkConfigPath, ts.sys.readFile);
if (sdkConfigFile.error)
  throw new Error(
    ts.flattenDiagnosticMessageText(sdkConfigFile.error.messageText, '\n'),
  );
const sdkCompilerOptions = ts.parseJsonConfigFileContent(
  sdkConfigFile.config,
  ts.sys,
  resolve(packagesRoot, 'sdk'),
  undefined,
  sdkConfigPath,
).options;
const importGraphGuard = new TypeScriptImportGraphGuard(
  (moduleSpecifier, containingFile) => {
    const resolved = ts.resolveModuleName(
      moduleSpecifier,
      containingFile,
      sdkCompilerOptions,
      ts.sys,
    ).resolvedModule?.resolvedFileName;
    return resolved?.startsWith(`${packagesRoot}${sep}`) ? resolved : undefined;
  },
  (sourcePath) =>
    existsSync(sourcePath) ? readFileSync(sourcePath, 'utf8') : undefined,
  (sourcePath) =>
    [
      resolve(packagesRoot, 'runtime', 'src', 'local-runtime.ts'),
      resolve(packagesRoot, 'runtime', 'src', 'testing.ts'),
      resolve(packagesRoot, 'core', 'src', 'testing.ts'),
    ].includes(sourcePath),
);
violations.push(
  ...importGraphGuard.inspectEntrypoints(
    [
      'index.ts',
      'host.ts',
      'runtime-api.ts',
      'runtime.ts',
      'code.ts',
      'nestjs.ts',
      'connect.ts',
      'plugins.ts',
    ].map((entry) => resolve(packagesRoot, 'sdk', 'src', entry)),
  ),
);
const sdkReadmePath = resolve(packagesRoot, 'sdk', 'README.md');
const sdkReadme = readFileSync(sdkReadmePath, 'utf8');
const normalizedSdkReadme = sdkReadme.replace(/\s+/g, ' ');
if (
  !normalizedSdkReadme.includes('SDK tarball includes the profile manifest') ||
  !normalizedSdkReadme.includes(
    'one exact-version optional runtime package for each released target',
  ) ||
  !normalizedSdkReadme.includes(
    'Local Host startup needs no network after npm installation',
  ) ||
  !normalizedSdkReadme.includes(
    'loads the Rust Host library inside the consumer process',
  )
)
  violations.push(
    `sdk README missing the embedded native runtime and loading boundary (${sdkReadmePath})`,
  );
if (!normalizedSdkReadme.includes('single normative durable runtime'))
  violations.push(
    `sdk README missing normative runtime language (${sdkReadmePath})`,
  );

for (const packageName of packageNames) {
  const sourceRoot = resolve(packagesRoot, packageName, 'src');
  for (const path of files(sourceRoot)) {
    if (isTestPath(path)) continue;
    const content = readFileSync(path, 'utf8');
    violations.push(
      ...dependencyGuard.inspectSource(packageName, path, content),
    );
  }
}

const productionForbidden = [
  /@flektor-io\/runtime\/testing/,
  /@flektor-io\/core\/testing/,
  /@flektor-io\/core\/.*(?:testkit|validate|digest|canonical|explain)/,
  /from\s+['"](?:\.\/|\.\.\/)+(?:local-runtime|local|resume)(?:\.js)?['"]/,
  /from\s+['"](?:\.\/|\.\.\/)+(?:validate|digest|canonical|explain)(?:\.js)?['"]/,
  /(?:^|[^A-Za-z])(?:DirectExecutionBackend|RuntimeSession|EmbeddedProcess)(?:$|[^A-Za-z])|(?:^|[^A-Za-z])(?:validateDocument|digestAuthoringDocument|digestJson|canonicalize|canonicalBytes|explain|OperationCatalog|runGraph)(?:$|[^A-Za-z])/,
  /FLEKTOR_ALLOW_LOCAL_FALLBACK/,
  /RuntimeMode\.Embedded/,
];
const testingImportForbidden = [
  /@flektor-io\/runtime\/testing/,
  /@flektor-io\/core\/testing/,
];
for (const packageName of ['sdk', 'nestjs']) {
  const sourceRoot = resolve(packagesRoot, packageName, 'src');
  for (const path of files(sourceRoot)) {
    if (isTestPath(path) || portablePath(path).endsWith('/testing.ts'))
      continue;
    const content = readFileSync(path, 'utf8');
    for (const pattern of productionForbidden)
      if (pattern.test(content))
        violations.push(
          `${packageName}: forbidden production surface (${path})`,
        );
  }
}
for (const packageName of ['client', 'plugins', 'plugin-host']) {
  const sourceRoot = resolve(packagesRoot, packageName, 'src');
  for (const path of files(sourceRoot)) {
    if (isTestPath(path)) continue;
    const content = readFileSync(path, 'utf8');
    for (const pattern of testingImportForbidden)
      if (pattern.test(content))
        violations.push(`${packageName}: forbidden testing import (${path})`);
  }
}
const runtimeIndex = resolve(packagesRoot, 'runtime', 'src/index.ts');
const runtimeIndexContent = readFileSync(runtimeIndex, 'utf8');
for (const pattern of productionForbidden.filter(
  (pattern) => !pattern.source.includes('local-runtime'),
))
  if (pattern.test(runtimeIndexContent))
    violations.push(`runtime: forbidden public surface (${runtimeIndex})`);

const runtimeSourceRoot = resolve(packagesRoot, 'runtime', 'src');
for (const path of files(runtimeSourceRoot)) {
  if (isTestPath(path)) continue;
  const content = readFileSync(path, 'utf8');
  if (/@flektor-io\/core\/testing/.test(content))
    violations.push(
      `runtime: production module imports @flektor-io/core/testing (${path})`,
    );
}

const coreIndex = resolve(packagesRoot, 'core', 'src/index.ts');
const coreIndexContent = readFileSync(coreIndex, 'utf8');
for (const token of [
  'validateDocument',
  'digestAuthoringDocument',
  'OperationCatalog',
  'canonicalize',
  'canonicalBytes',
  'runGraph',
  'FakeClock',
  "from './validate.js'",
  "from './canonical.js'",
  "from './digest.js'",
  "from './explain.js'",
  "from './catalog.js'",
  "from './testkit.js'",
]) {
  if (coreIndexContent.includes(token))
    violations.push(
      `core: production index leaks semantic surface "${token}" (${coreIndex})`,
    );
}
if (
  /export\s*\{[^}]*\bWorkflow\b[^}]*\}\s*from\s*['"]\.\/(?:authoring|workflow)\.js['"]/.test(
    coreIndexContent,
  )
)
  violations.push(
    `core: production index exports rich Workflow (${coreIndex})`,
  );

if (violations.length)
  throw new Error(
    `Invalid TypeScript dependency direction:\n${violations.join('\n')}`,
  );
process.stdout.write('TypeScript dependency direction is valid\n');

function files(directory: string): string[] {
  if (!existsSync(directory)) return [];
  return readdirSync(directory, { withFileTypes: true }).flatMap((entry) => {
    const path = resolve(directory, entry.name);
    return entry.isDirectory()
      ? files(path)
      : path.endsWith('.ts') || path.endsWith('.tsx')
        ? [path]
        : [];
  });
}

function portablePath(path: string): string {
  return path.replaceAll('\\', '/');
}

function isTestPath(path: string): boolean {
  return portablePath(path).includes('/__tests__/');
}
