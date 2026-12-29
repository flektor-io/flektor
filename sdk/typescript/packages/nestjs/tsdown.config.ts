import { defineConfig } from 'tsdown';

export default defineConfig({
  entry: 'src/index.ts',
  format: ['esm', 'cjs'],
  fixedExtension: false,
  dts: true,
  sourcemap: true,
  deps: {
    alwaysBundle: [/^@flektor-io\//],
    onlyBundle: false,
    neverBundle: ['@nestjs/common', '@nestjs/core'],
  },
  clean: true,
  outDir: 'dist',
});
