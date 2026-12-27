import { defineConfig } from 'tsdown';

export default defineConfig({
  entry: {
    index: 'src/index.ts',
    package: 'src/package.ts',
    'sidecar-entry': 'src/sidecar-entry.ts',
  },
  format: ['esm', 'cjs'],
  fixedExtension: false,
  dts: true,
  deps: { alwaysBundle: [/^@flektor-io\//] },
  clean: true,
  outDir: 'dist',
});
