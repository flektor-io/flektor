import { existsSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { OptionDefaults } from 'typedoc';

const root = import.meta.dirname;
const sdk = resolve(root, 'packages/sdk');
const read = (path) => JSON.parse(readFileSync(resolve(root, path), 'utf8'));

const sources = Object.keys(read('packages/sdk/package.json').exports)
  .map((specifier) => ({
    specifier: `@flektor-io/sdk${specifier.slice(1)}`,
    source: resolve(
      sdk,
      `src/${specifier === '.' ? 'index' : specifier.slice(2)}.ts`,
    ),
  }))
  .filter(({ specifier }) => !specifier.endsWith('/package.json'));
for (const { source } of sources)
  if (!existsSync(source)) throw new Error(`Missing SDK entry point ${source}`);

const workspacePaths = Object.entries(
  read('tsconfig.base.json').compilerOptions.paths,
).map(([specifier, paths]) => [
  specifier,
  paths.map((path) => path.replace(/^\$\{configDir\}/, sdk)),
]);

export default {
  name: '@flektor-io/sdk',
  tsconfig: resolve(sdk, 'tsconfig.json'),
  entryPoints: [
    ...sources.map(({ source }) => source),
    // HostOptions refers to these types. They are documented, but only the runtime entry point exports a subset.
    resolve(sdk, 'src/host-options-types.generated.ts'),
  ],
  // Read the sources of private packages that import the SDK by name, not a previous build of it.
  compilerOptions: {
    paths: Object.fromEntries([
      ...workspacePaths,
      ...sources.map(({ specifier, source }) => [specifier, [source]]),
    ]),
  },
  blockTags: [...OptionDefaults.blockTags, '@generated'],
  excludeTags: ['@generated'],
  // The session creates the operation families. Applications never construct them with a worker.
  intentionallyNotExported: ['Worker'],
};
