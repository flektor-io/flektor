import { defineConfig } from 'tsdown';

export default defineConfig({
  entry: {
    index: 'src/index.ts',
  },
  format: ['esm', 'cjs'],
  fixedExtension: false,
  dts: true,
  sourcemap: false,
  checks: {
    // INVARIANT: The authoring compatibility package still publishes a CommonJS entry point.
    legacyCjs: false,
  },
  deps: {
    alwaysBundle: [/^@flektor-io\/types$/u],
    onlyBundle: false,
  },
  clean: true,
  outDir: 'dist',
});
