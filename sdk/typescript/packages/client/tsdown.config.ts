import { defineConfig } from 'tsdown';

export default defineConfig({
  entry: { index: 'src/index.ts', 'code': 'src/code.ts' },
  format: ['esm', 'cjs'],
  fixedExtension: false,
  dts: true,
  sourcemap: true,
  deps: { neverBundle: [/^@flektor-io\//] },
  clean: true,
  outDir: 'dist',
});
