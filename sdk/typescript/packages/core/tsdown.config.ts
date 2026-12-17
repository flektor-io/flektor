import { defineConfig } from 'tsdown';

export default defineConfig({
  entry: {
    index: 'src/index.ts',
    testing: 'src/testing.ts',
  },
  format: ['esm', 'cjs'],
  fixedExtension: false,
  dts: true,
  clean: true,
  outDir: 'dist',
});
