import { defineConfig } from 'tsdown';

export default defineConfig({
  entry: 'src/index.ts',
  format: ['esm', 'cjs'],
  fixedExtension: false,
  dts: true,
  deps: {
    alwaysBundle: [/^@flektor-io\/(?:core|types)$/u],
    onlyBundle: false,
  },
  clean: true,
  outDir: 'dist',
});
