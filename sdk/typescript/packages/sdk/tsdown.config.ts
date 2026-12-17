import { defineConfig } from 'tsdown';

export default defineConfig({
  entry: {
    index: 'src/index.ts',
    code: 'src/code.ts',
    nestjs: 'src/nestjs.ts',
    runtime: 'src/runtime.ts',
    connect: 'src/connect.ts',
    plugins: 'src/plugins.ts',
    testing: 'src/testing.ts',
    'unstable/authoring': 'src/unstable/authoring.ts',
    host: 'src/host.ts',
    'bin/flektor': 'src/bin/flektor.ts',
  },
  format: ['esm', 'cjs'],
  fixedExtension: false,
  dts: true,
  // INVARIANT: Published SDK artifacts omit sourcemaps to keep the first-party tarball small.
  sourcemap: false,
  checks: {
    // INVARIANT: CommonJS and ESM are both supported package entry points for Flektor 1.0.
    legacyCjs: false,
  },
  deps: {
    alwaysBundle: [/^@flektor-io\/(?!sdk(?:\/|$)|kernel(?:\/|$))/, /^ajv$/],
    neverBundle: [
      '@flektor-io/kernel',
      '@nestjs/common',
      '@nestjs/core',
      /^@flektor-io\/sdk(?:\/.*)?$/,
    ],
    // INVARIANT: Workspace packages prebundle deps, so tsdown sees an incomplete set per entry.
    onlyBundle: false,
  },
  clean: true,
  outDir: 'dist',
});
