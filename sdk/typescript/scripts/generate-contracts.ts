import { spawnSync } from 'node:child_process';
import {
  copyFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, resolve } from 'node:path';

const workspace = resolve(import.meta.dirname, '..');
const root = resolve(workspace, '../..');
const pythonExecutable = process.platform === 'win32' ? 'python' : 'python3';
const bundle = spawnSync(
  pythonExecutable,
  [resolve(root, 'scripts/internal/generate_contract_bundle.py'), '--write'],
  { cwd: root, stdio: 'inherit' },
);
if (bundle.error) {
  console.error(`Could not run ${pythonExecutable}: ${bundle.error.message}`);
  process.exit(1);
}
if (bundle.status !== 0) process.exit(bundle.status ?? 1);
const outputs = [
  resolve(workspace, 'packages/client/.generated/proto'),
  resolve(workspace, 'packages/plugin-host/.generated/proto'),
];
const abiOutput = resolve(
  workspace,
  'packages/wasm/.generated/contracts/sdk-abi.json',
);
const errorOutput = resolve(
  workspace,
  'packages/core/.generated/contracts/errors.json',
);
const clientErrorOutput = resolve(
  workspace,
  'packages/client/.generated/contracts/errors.json',
);
const manifestOutput = resolve(
  workspace,
  'packages/client/.generated/contracts/manifest.json',
);
const retryCatalogSource = resolve(root, 'contracts/1.0.0/retry-catalog.json');
const retryCatalogOutput = resolve(
  workspace,
  'packages/client/.generated/contracts/retry-catalog.ts',
);
mkdirSync(resolve(workspace, 'packages/wasm/.generated/contracts'), {
  recursive: true,
});
mkdirSync(resolve(workspace, 'packages/core/.generated/contracts'), {
  recursive: true,
});
mkdirSync(resolve(workspace, 'packages/client/.generated/contracts'), {
  recursive: true,
});
copyFileSync(resolve(root, 'contracts/1.0.0/sdk-abi.json'), abiOutput);
copyFileSync(resolve(root, 'contracts/1.0.0/errors.json'), errorOutput);
copyFileSync(resolve(root, 'contracts/1.0.0/errors.json'), clientErrorOutput);
copyFileSync(
  resolve(root, 'sdk/metadata/generated/generated-manifest.json'),
  manifestOutput,
);
const retryCatalog = JSON.parse(readFileSync(retryCatalogSource, 'utf8')) as {
  version: string;
  methods: Record<string, unknown>;
};
writeFileSync(
  retryCatalogOutput,
  `export const RETRY_CATALOG_VERSION = ${JSON.stringify(retryCatalog.version)} as const;\nexport const RETRY_CATALOG = ${JSON.stringify(retryCatalog.methods, null, 2)} as const;\n`,
);

// Generated import names are the released logical proto paths; the sources now live under hosting/proto.
const protoSources: Record<string, string> = {
  'contracts/1.0.0/proto/flektor_engine_v1.proto':
    'contracts/1.0.0/proto/flektor_engine_v1.proto',
  'contracts/1.0.0/proto/flektor_admin_v1.proto':
    'contracts/1.0.0/proto/flektor_admin_v1.proto',
  'contracts/1.0.0/proto/flektor_execution_v1.proto':
    'contracts/1.0.0/proto/flektor_execution_v1.proto',
  'contracts/1.0.0/proto/flektor_workflow_api_v1.proto':
    'contracts/1.0.0/proto/flektor_workflow_api_v1.proto',
  'transport/proto/flektor_control_v1.proto':
    'hosting/proto/transport/proto/flektor_control_v1.proto',
  'extensions/code/contracts/proto/flektor_code_v1.proto':
    'hosting/proto/code/flektor_code_v1.proto',
  'transport/proto/flektor_runtime_control_v1.proto':
    'hosting/proto/transport/proto/flektor_runtime_control_v1.proto',
  'transport/proto/flektor_port_bridge_v1.proto':
    'hosting/proto/transport/proto/flektor_port_bridge_v1.proto',
  'transport/proto/flektor_capability_v1.proto':
    'hosting/proto/transport/proto/flektor_capability_v1.proto',
  'plugins/host/proto/flektor_plugin_v1.proto':
    'hosting/proto/plugin/flektor_plugin_v1.proto',
};
const protoRoot = mkdtempSync(resolve(tmpdir(), 'flektor-proto-'));
for (const [logical, source] of Object.entries(protoSources)) {
  const target = resolve(protoRoot, logical);
  mkdirSync(dirname(target), { recursive: true });
  copyFileSync(resolve(root, source), target);
}
const protoFiles = Object.keys(protoSources).map((logical) =>
  resolve(protoRoot, logical),
);
const executableSuffix = process.platform === 'win32' ? '.exe' : '';
const plugin = resolve(
  workspace,
  `node_modules/.bin/protoc-gen-es${executableSuffix}`,
);
const connectPlugin = resolve(
  workspace,
  `node_modules/.bin/protoc-gen-connect-es${executableSuffix}`,
);
const systemProtoPaths = [
  '/usr/include',
  '/opt/homebrew/include',
  '/usr/local/include',
]
  .filter((path) => existsSync(resolve(path, 'google/protobuf/empty.proto')))
  .map((path) => `--proto_path=${path}`);
for (const output of outputs) {
  rmSync(output, { recursive: true, force: true });
  mkdirSync(output, { recursive: true });
  const args = [
    `--proto_path=${protoRoot}`,
    ...systemProtoPaths,
    `--plugin=protoc-gen-es=${plugin}`,
    `--plugin=protoc-gen-connect-es=${connectPlugin}`,
    `--es_out=${output}`,
    '--es_opt=target=ts',
    `--connect-es_out=${output}`,
    '--connect-es_opt=target=ts',
    ...protoFiles,
  ];
  const result = spawnSync('protoc', args, {
    cwd: workspace,
    stdio: 'inherit',
  });
  if (result.status !== 0) {
    rmSync(protoRoot, { recursive: true, force: true });
    process.exit(result.status ?? 1);
  }
}
rmSync(protoRoot, { recursive: true, force: true });
