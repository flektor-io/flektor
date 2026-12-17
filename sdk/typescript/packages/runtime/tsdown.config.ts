import { defineConfig } from 'tsdown';

export default defineConfig({
  entry: {
    index: 'src/index.ts',
    'adapter-composition': 'src/adapter-composition.ts',
    bridge: 'src/bridge.ts',
    dispatcher: 'src/dispatcher.ts',
    'execution-backend': 'src/execution-backend.ts',
    lifecycle: 'src/lifecycle.ts',
    'rust-port-adapters': 'src/rust-port-adapters.ts',
    'workflow-registry': 'src/workflow-registry.ts',
  },
  format: ['esm', 'cjs'],
  fixedExtension: false,
  dts: true,
  sourcemap: true,
  clean: true,
  outDir: 'dist',
});
