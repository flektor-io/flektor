import { defineConfig } from 'knip/config';

export default defineConfig({
  includeSubpathExports: true,
  ignoreIssues: {
    // These exported package paths are documented for downstream consumers outside this workspace.
    'packages/authoring/package.json': ['subpaths'],
    'packages/contracts/package.json': ['subpaths'],
    'packages/plugin-api/package.json': ['subpaths'],
    'packages/runtime/package.json': ['subpaths'],
    'packages/sdk/package.json': ['subpaths'],
    'packages/wasm/package.json': ['subpaths'],
    // Generated public types mirror canonical Rust/contract inputs and are reviewed by generation checks.
    'packages/core/src/expressions.generated*.ts': ['exports', 'types'],
    'packages/core/src/types/generated.ts': ['exports', 'types'],
    'packages/contracts/src/runtime-config-schema.generated.ts': [
      'exports',
      'types',
    ],
    'packages/client/src/admin-catalog.generated.ts': ['exports', 'types'],
    'packages/sdk/src/host-options-types.generated.ts': ['exports', 'types'],
    'packages/sdk/src/execution-status.generated.ts': ['exports', 'types'],
    // This module contributes the public `@flektor-io/sdk/code` facade consumed by downstream apps.
    'packages/code/src/code.ts': ['exports', 'types', 'duplicates'],
    // These exported SDK runtime types are referenced through the published runtime facade.
    'packages/sdk/src/runtime-api.ts': ['types'],
    // RFC CQ-4 WP4 keeps the optional file-backed store beside the in-memory adapter for shared behavior.
    'packages/runtime/src/state.ts': ['files'],
  },
  // generate-contracts.ts locates the protobuf generators by file path, and
  // scripts/internal/build_api_reference.py runs TypeDoc, so Knip cannot infer them.
  ignoreDependencies: [
    '@bufbuild/protoc-gen-es',
    '@connectrpc/protoc-gen-connect-es',
    'typedoc',
  ],
  // These packages contain native release payloads and manifests rather than TypeScript source.
  ignoreWorkspaces: ['packages/runtime-*'],
  workspaces: {
    '.': {
      entry: ['scripts/**/*.{js,mjs,ts,mts}', 'examples/**/*.{js,mjs,ts,mts}'],
      project: [
        'scripts/**/*.{js,mjs,ts,mts}',
        'examples/**/*.{js,mjs,ts,mts}',
      ],
      // These generators and diagnostics invoke tools installed by Rust or protobuf toolchains.
      ignoreBinaries: ['rustup', 'protoc', 'wasm-bindgen', 'wasm-opt', 'rustc'],
    },
    'packages/*': {
      entry: ['src/testing.ts', 'src/**/*.test.ts'],
      project: ['src/**/*.{js,mjs,ts,mts}'],
    },
    'packages/sdk': {
      // SDK bundles these source workspaces into its published outputs; they are not runtime package dependencies.
      ignoreDependencies: [
        '@flektor-io/client',
        '@flektor-io/code',
        '@flektor-io/contracts',
        '@flektor-io/core',
        '@flektor-io/nestjs',
        '@flektor-io/plugin-host',
        '@flektor-io/plugins',
        '@flektor-io/runtime',
        '@flektor-io/types',
        // These remain optional peers for the SDK's optional NestJS entry point.
        '@nestjs/common',
        '@nestjs/core',
      ],
    },
  },
});
