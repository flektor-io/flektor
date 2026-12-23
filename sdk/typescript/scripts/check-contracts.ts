import { spawnSync } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import Ajv2020 from 'ajv/dist/2020.js';

const root = resolve(import.meta.dirname, '../../..');
const pythonExecutable = process.platform === 'win32' ? 'python' : 'python3';
const bundleCheck = spawnSync(
  pythonExecutable,
  [resolve(root, 'scripts/internal/generate_contract_bundle.py'), '--validate'],
  { cwd: root, encoding: 'utf8', stdio: 'inherit' },
);
if (bundleCheck.status !== 0)
  throw new Error('Contract bundle validation failed');
const operationCatalogCheck = spawnSync(
  pythonExecutable,
  [resolve(root, 'scripts/internal/generate_operation_catalog.py'), '--check'],
  { cwd: root, encoding: 'utf8', stdio: 'inherit' },
);
if (operationCatalogCheck.status !== 0)
  throw new Error('Generated operation catalog validation failed');
const paths = [
  'contracts/1.0.0/schemas/authoring.schema.json',
  'contracts/1.0.0/schemas/sdk-abi.schema.json',
  'contracts/1.0.0/schemas/errors.schema.json',
  'contracts/1.0.0/schemas/operations.schema.json',
  'contracts/1.0.0/schemas/operation-catalog.schema.json',
  'contracts/1.0.0/schemas/retry-catalog.schema.json',
  'contracts/1.0.0/schemas/feature-decisions.schema.json',
  'contracts/1.0.0/schemas/connector-status.schema.json',
  'contracts/1.0.0/schemas/sdk-capability-matrix.schema.json',
  'contracts/1.0.0/schemas/limits.schema.json',
  'contracts/1.0.0/schemas/contract.schema.json',
  'contracts/1.0.0/schemas/native-bridge-abi.schema.json',
  'contracts/1.0.0/schemas/contract-bundle-fixture.schema.json',
  'hosting/code-contracts/schemas/code-worker.schema.json',
  'hosting/code-contracts/schemas/retry-catalog.schema.json',
  'hosting/code-contracts/extension-contract.schema.json',
  'hosting/code-contracts/extension-contract.json',
  'hosting/code-contracts/retry-catalog.json',
  'hosting/code-contracts/fixtures/code-worker.json',
  'contracts/1.0.0/schemas/capability-descriptors.schema.json',
  'contracts/1.0.0/sdk-abi.json',
  'contracts/1.0.0/operations.json',
  'contracts/1.0.0/operation-catalog.json',
  'contracts/1.0.0/capability-descriptors.json',
  'contracts/1.0.0/errors.json',
  'contracts/1.0.0/retry-catalog.json',
  'contracts/1.0.0/feature-decisions.json',
  'contracts/1.0.0/connector-status.json',
  'contracts/1.0.0/sdk-capability-matrix.json',
  'contracts/1.0.0/limits.json',
  'hosting/code-contracts/code-worker.json',
  'contracts/1.0.0/proto/flektor_engine_v1.proto',
  'contracts/1.0.0/proto/flektor_admin_v1.proto',
  'contracts/1.0.0/proto/flektor_execution_v1.proto',
  'contracts/1.0.0/proto/flektor_workflow_api_v1.proto',
  'hosting/proto/transport/proto/flektor_control_v1.proto',
  'hosting/proto/code/flektor_code_v1.proto',
  'hosting/proto/transport/proto/flektor_runtime_control_v1.proto',
  'hosting/proto/transport/proto/flektor_port_bridge_v1.proto',
  'hosting/proto/plugin/flektor_plugin_v1.proto',
  'sdk/rust/src/authoring_semantic.rs',
  'engine/core/src/kernel/wasm_binding.rs',
];

for (const path of paths) {
  if (!existsSync(resolve(root, path)))
    throw new Error(`Missing contract source: ${path}`);
}

const abi = JSON.parse(
  readFileSync(resolve(root, 'contracts/1.0.0/sdk-abi.json'), 'utf8'),
) as {
  version?: string;
  envelope?: {
    abiMajor?: number;
    abiMinor?: number;
    envelopeVersion?: number;
    maxFields?: number;
  };
  primitives?: Array<{ id?: number; name?: string; fields?: unknown[] }>;
};
if (
  abi.version !== '1.0.0' ||
  abi.envelope?.abiMajor !== 1 ||
  abi.envelope?.abiMinor !== 0 ||
  abi.envelope.envelopeVersion !== 1
)
  throw new Error('SDK ABI descriptor has an unsupported version');
const primitives = abi.primitives ?? [];
if (
  primitives.length === 0 ||
  new Set(primitives.map((primitive) => primitive.id)).size !==
    primitives.length ||
  new Set(primitives.map((primitive) => primitive.name)).size !==
    primitives.length
)
  throw new Error('SDK ABI descriptor must contain unique primitive ids');
if (
  primitives.some(
    (primitive) => !primitive.name || !Array.isArray(primitive.fields),
  )
)
  throw new Error('SDK ABI descriptor contains an incomplete primitive');
for (const primitive of primitives) {
  if (!Number.isInteger(primitive.id) || primitive.id <= 0)
    throw new Error(
      `SDK ABI primitive id is reserved or invalid: ${String(primitive.id)}`,
    );
  const fields = primitive.fields as Array<{ tag?: number }>;
  const tags = fields.map((field) => field.tag);
  if (
    fields.length > (abi.envelope?.maxFields ?? 0) ||
    tags.some((tag) => !Number.isInteger(tag) || (tag ?? 0) <= 0) ||
    new Set(tags).size !== tags.length
  )
    throw new Error(
      `SDK ABI fields are invalid for primitive ${primitive.name}`,
    );
}

const errors = JSON.parse(
  readFileSync(resolve(root, 'contracts/1.0.0/errors.json'), 'utf8'),
) as {
  version?: string;
  errors?: Array<{
    scope?: string;
    code?: string;
    category?: string;
    since?: { major?: number; minor?: number };
  }>;
};
if (
  errors.version !== '1.0.0' ||
  !errors.errors?.length ||
  errors.errors.some(
    (entry) =>
      !entry.scope ||
      !entry.code ||
      !entry.category ||
      entry.since?.major !== 1 ||
      entry.since?.minor === undefined,
  )
)
  throw new Error('External error registry is incomplete');
if (
  new Set(errors.errors?.map((entry) => `${entry.scope}\0${entry.code}`))
    .size !== errors.errors?.length
)
  throw new Error(
    'External error registry contains duplicate scoped identities',
  );

const validator = new Ajv2020({ allErrors: true });
for (const name of [
  'sdk-abi',
  'native-bridge-abi',
  'operations',
  'operation-catalog',
  'errors',
  'retry-catalog',
  'feature-decisions',
  'capability-descriptors',
  'connector-status',
  'sdk-capability-matrix',
  'limits',
]) {
  const schema = JSON.parse(
    readFileSync(
      resolve(root, `contracts/1.0.0/schemas/${name}.schema.json`),
      'utf8',
    ),
  );
  validator.addSchema(schema);
  const source = JSON.parse(
    readFileSync(resolve(root, `contracts/1.0.0/${name}.json`), 'utf8'),
  );
  const validate = validator.compile(schema);
  if (!validate(source))
    throw new Error(
      `${name}.json does not satisfy its neutral contract schema: ${validator.errorsText(validate.errors)}`,
    );
}
const codeSchema = JSON.parse(
  readFileSync(
    resolve(root, 'hosting/code-contracts/schemas/code-worker.schema.json'),
    'utf8',
  ),
);
const codeContract = JSON.parse(
  readFileSync(
    resolve(root, 'hosting/code-contracts/code-worker.json'),
    'utf8',
  ),
);
if (!validator.compile(codeSchema)(codeContract))
  throw new Error('Code contract does not satisfy its extension schema');
const codeRetrySchema = JSON.parse(
  readFileSync(
    resolve(root, 'hosting/code-contracts/schemas/retry-catalog.schema.json'),
    'utf8',
  ),
);
const codeRetryCatalog = JSON.parse(
  readFileSync(
    resolve(root, 'hosting/code-contracts/retry-catalog.json'),
    'utf8',
  ),
);
if (!validator.compile(codeRetrySchema)(codeRetryCatalog))
  throw new Error('Code retry catalog does not satisfy its extension schema');
const extensionManifestSchema = JSON.parse(
  readFileSync(
    resolve(root, 'hosting/code-contracts/extension-contract.schema.json'),
    'utf8',
  ),
);
const extensionManifest = JSON.parse(
  readFileSync(
    resolve(root, 'hosting/code-contracts/extension-contract.json'),
    'utf8',
  ),
);
if (!validator.compile(extensionManifestSchema)(extensionManifest))
  throw new Error('Code extension contract manifest is invalid');
const bundleSchema = JSON.parse(
  readFileSync(
    resolve(root, 'contracts/1.0.0/schemas/contract.schema.json'),
    'utf8',
  ),
);
const bundle = JSON.parse(
  readFileSync(resolve(root, 'contracts/1.0.0/contract.json'), 'utf8'),
);
const validateBundle = validator.compile(bundleSchema);
if (!validateBundle(bundle))
  throw new Error('contract.json does not satisfy its bundle schema');
const fixtureSchema = JSON.parse(
  readFileSync(
    resolve(
      root,
      'contracts/1.0.0/schemas/contract-bundle-fixture.schema.json',
    ),
    'utf8',
  ),
);
const fixture = JSON.parse(
  readFileSync(
    resolve(root, 'contracts/1.0.0/fixtures/contract-bundle-neutral.json'),
    'utf8',
  ),
);
const validateFixture = validator.compile(fixtureSchema);
if (!validateFixture(fixture))
  throw new Error(
    'contract-bundle-neutral.json does not satisfy its fixture schema',
  );

const retryCatalog = JSON.parse(
  readFileSync(resolve(root, 'contracts/1.0.0/retry-catalog.json'), 'utf8'),
) as {
  version?: string;
  methods?: Record<
    string,
    { idempotent?: boolean; receipt?: boolean; keyFields?: string[] }
  >;
};
const protoPaths = paths.filter((path) => path.endsWith('.proto'));
const descriptorMethods = new Map<string, boolean>();
for (const path of protoPaths) {
  const source = readFileSync(resolve(root, path), 'utf8');
  const packageName = source.match(/^package\s+([^;]+);/m)?.[1];
  if (!packageName) throw new Error(`Proto package is missing: ${path}`);
  for (const service of source.matchAll(
    /service\s+(\w+)\s*\{([\s\S]*?)\n\s*\}/g,
  )) {
    for (const method of service[2].matchAll(
      /rpc\s+(\w+)\s*\(([^)]*)\)\s*returns\s*\(([^)]*)\)/g,
    )) {
      descriptorMethods.set(
        `${packageName}.${service[1]}.${method[1]}`,
        /\bstream\b/.test(`${method[2]} ${method[3]}`),
      );
    }
  }
}
for (const [name, entry] of Object.entries(retryCatalog.methods ?? {})) {
  const streaming = descriptorMethods.get(name);
  if (streaming === undefined)
    throw new Error(`Retry catalog references unknown RPC: ${name}`);
  if (streaming)
    throw new Error(`Retry catalog cannot classify streaming RPC: ${name}`);
  if (entry.receipt && !entry.idempotent)
    throw new Error(`Receipt RPC must be idempotent: ${name}`);
  if (entry.receipt && (!entry.keyFields || entry.keyFields.length === 0))
    throw new Error(`Receipt RPC must declare key fields: ${name}`);
}

for (const command of ['cargo', 'rustup', 'protoc']) {
  const lookupCommand = process.platform === 'win32' ? 'where.exe' : 'which';
  const result = spawnSync(lookupCommand, [command], { encoding: 'utf8' });
  if (result.status !== 0)
    throw new Error(`Missing toolchain command: ${command}`);
}

const target = spawnSync('rustup', ['target', 'list', '--installed'], {
  encoding: 'utf8',
});
if (target.status !== 0 || !target.stdout.includes('wasm32-unknown-unknown'))
  throw new Error('Missing Rust target wasm32-unknown-unknown');

process.stdout.write('Contract sources and local toolchain are available\n');
