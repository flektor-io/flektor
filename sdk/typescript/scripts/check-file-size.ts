import { readdirSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';

const root = resolve(import.meta.dirname, '../packages');
const maximum = 300;
const ratchet: Record<
  string,
  { owner: string; reason: string; target: string }
> = {
  [resolve(root, 'client/src/clients.ts')]: {
    owner: 'sdk',
    reason: 'generated service facade',
    target: 'split by service',
  },
  [resolve(root, 'client/src/activation-command-recorder.ts')]: {
    owner: 'sdk',
    reason: 'durable code activation recording and replay validation',
    target: 'split command recording from replay validation',
  },
  [resolve(root, 'client/src/admin.ts')]: {
    owner: 'sdk',
    reason: 'Host administrative API contracts and request mapping',
    target: 'split by administrative service',
  },
  [resolve(root, 'client/src/contracts.ts')]: {
    owner: 'sdk',
    reason: 'wire mappers and DTOs',
    target: 'split by protocol',
  },
  [resolve(root, 'client/src/port-bridge.ts')]: {
    owner: 'sdk',
    reason: 'streaming bridge adapter',
    target: 'split unary and streaming handlers',
  },
  [resolve(root, 'client/src/port-bridge-server.ts')]: {
    owner: 'sdk',
    reason:
      'authenticated Connect PortBridge server and credit-controlled streams',
    target:
      'split transport registration, wire conversion, and stream handling',
  },
  [resolve(root, 'client/src/blob-transfer.ts')]: {
    owner: 'sdk',
    reason: 'bounded resumable blob transfer state and bidi protocol',
    target: 'split transfer state from streaming orchestration',
  },
  [resolve(root, 'client/src/negotiation.ts')]: {
    owner: 'sdk',
    reason: 'feature snapshot and capability negotiation state machine',
    target: 'split negotiation phases and transport mapping',
  },
  [resolve(root, 'client/src/code-worker.ts')]: {
    owner: 'sdk',
    reason: 'durable code worker protocol adapter',
    target: 'split identity, batch, and worker transport mapping',
  },
  [resolve(root, 'contracts/src/node.ts')]: {
    owner: 'sdk',
    reason: 'shared runtime contract types',
    target: 'split by responsibility',
  },
  [resolve(root, 'contracts/src/runtime-config.ts')]: {
    owner: 'sdk',
    reason: 'runtime configuration state machine',
    target: 'split provider and snapshot logic',
  },
  [resolve(root, 'nestjs/src/module.ts')]: {
    owner: 'sdk',
    reason: 'framework module composition',
    target: 'extract lifecycle providers',
  },
  [resolve(root, 'nestjs/src/registry.ts')]: {
    owner: 'sdk',
    reason: 'remote registration and worker manifest bridge',
    target: 'split registration and worker dispatch concerns',
  },
  [resolve(root, 'nestjs/src/ports.ts')]: {
    owner: 'sdk',
    reason: 'NestJS port option declarations',
    target: 'split option families',
  },
  [resolve(root, 'nestjs/src/worker.ts')]: {
    owner: 'sdk',
    reason: 'worker stream lifecycle',
    target: 'extract worker core',
  },
  [resolve(root, 'plugin-api/src/packages.ts')]: {
    owner: 'sdk',
    reason: 'plugin package validation',
    target: 'split manifest and artifact validation',
  },
  [resolve(root, 'plugin-host/src/host.ts')]: {
    owner: 'sdk',
    reason: 'plugin host execution and capability protocol',
    target: 'split registration, invocation, and capability handling',
  },
  [resolve(root, 'client/src/index.ts')]: {
    owner: 'sdk',
    reason: 'public client package export surface',
    target: 'split service, worker, and transport entrypoints',
  },
  [resolve(root, 'runtime/src/execution-backend.ts')]: {
    owner: 'sdk',
    reason: 'execution backend adapters',
    target: 'split transport and direct backends',
  },
  [resolve(root, 'runtime/src/local-runtime.ts')]: {
    owner: 'sdk',
    reason: 'simulation compatibility runtime',
    target: 'keep behind testing facade',
  },
  [resolve(root, 'runtime/src/rust-port-adapters.ts')]: {
    owner: 'sdk',
    reason: 'Rust wire adapters for execution and job ports',
    target: 'split adapters if additional port mappings are added',
  },
  [resolve(root, 'runtime/src/local.ts')]: {
    owner: 'sdk',
    reason: 'file persistence adapters',
    target: 'split stores',
  },
  [resolve(root, 'sdk/src/runtime-api.ts')]: {
    owner: 'sdk',
    reason: 'public runtime facade transition',
    target: 'keep remote facade focused on translation',
  },
  [resolve(root, 'sdk/src/native-bridge.ts')]: {
    owner: 'sdk',
    reason: 'native ABI binding and bridge call adapters',
    target: 'split library binding from bridge call adapters',
  },
  [resolve(root, 'sdk/src/native-host.ts')]: {
    owner: 'sdk',
    reason: 'native bridge and managed process host lifecycle',
    target: 'split process startup from host lifecycle',
  },
  [resolve(root, 'sdk/src/native-runtime.ts')]: {
    owner: 'sdk',
    reason: 'native runtime asset resolution and cache lifecycle',
    target: 'split asset resolution from cache management',
  },
  [resolve(root, 'sdk/src/native-host-package.ts')]: {
    owner: 'sdk',
    reason: 'native package identity, selection, and manifest validation',
    target: 'split platform selection from package verification',
  },
  [resolve(root, 'sdk/src/session.ts')]: {
    owner: 'sdk',
    reason: 'public Host session lifecycle and backend routing',
    target: 'extract session state and backend collaborators',
  },
  [resolve(root, 'sdk/src/host-options-types.generated.ts')]: {
    owner: 'sdk',
    reason: 'schema-generated HostOptions types shared by all SDKs',
    target:
      'split by HostOptions section if generated references remain manageable',
  },
  [resolve(root, 'contracts/src/runtime-config-schema.generated.ts')]: {
    owner: 'sdk',
    reason:
      'schema generated from the canonical Rust runtime configuration registry',
    target:
      'keep generator output canonical; split only through the owner generator',
  },
  [resolve(root, 'sdk/src/host.ts')]: {
    owner: 'sdk',
    reason: 'public Host lifecycle and transport facade',
    target: 'split lifecycle, transport, and execution projections',
  },
  [resolve(root, 'core/src/validate.ts')]: {
    owner: 'sdk',
    reason: 'normative and preflight validation transition',
    target: 'extract preflight adapter',
  },
  [resolve(root, 'authoring/src/validate.ts')]: {
    owner: 'sdk',
    reason: 'experimental V1–V4 authoring validation and profile checks',
    target: 'split validation levels and profile semantics into modules',
  },
  [resolve(root, 'authoring/src/session.ts')]: {
    owner: 'sdk',
    reason: 'experimental authoring session policy and tool dispatch',
    target: 'split session policy from bounded tool dispatch',
  },
  [resolve(root, 'authoring/src/harness.ts')]: {
    owner: 'sdk',
    reason: 'authoring harness validates cross-layer fixtures and scenarios',
    target: 'split fixture loading, execution setup, and scenario assertions',
  },
  [resolve(root, 'core/src/code-context.ts')]: {
    owner: 'sdk',
    reason: 'durable code execution context and future combinators',
    target: 'split operation adapters from future combinators',
  },
  [resolve(root, 'core/src/workflow.ts')]: {
    owner: 'sdk',
    reason: 'authoring facade now includes typed event declarations and waits',
    target: 'split event and graph builder concerns',
  },
  [resolve(root, 'core/src/public-workflow.ts')]: {
    owner: 'sdk',
    reason:
      'public authoring facade now includes document edges, weighted menus, and workflow-call bindings',
    target: 'keep in sync with Workflow builder splits',
  },
  [resolve(root, 'core/src/testkit/graph.ts')]: {
    owner: 'sdk',
    reason:
      'deterministic graph testkit now interprets compound and weighted document edges',
    target: 'split edge readiness and execution helpers',
  },
  [resolve(root, 'wasm/src/code-adapter.ts')]: {
    owner: 'sdk',
    reason: 'generated ABI adapter transition',
    target: 'split primitive adapters by capability',
  },
};

function files(directory: string): string[] {
  return readdirSync(directory, { withFileTypes: true }).flatMap((entry) => {
    const path = resolve(directory, entry.name);
    if (entry.isDirectory()) {
      if (
        entry.name === 'dist' ||
        entry.name === 'node_modules' ||
        entry.name === '.generated'
      )
        return [];
      return files(path);
    }
    return path.endsWith('.ts') || path.endsWith('.tsx') ? [path] : [];
  });
}

for (const path of files(root)) {
  if (
    path.includes('/__tests__/') ||
    /\.(?:test|spec)\.[cm]?[jt]sx?$/.test(path)
  )
    continue;
  const lines = readFileSync(path, 'utf8').split('\n').length;
  const exception = ratchet[path];
  if (lines > maximum && !exception)
    throw new Error(`Source file exceeds ${maximum} lines: ${path} (${lines})`);
  if (exception && (!exception.owner || !exception.reason || !exception.target))
    throw new Error(`Invalid file-size ratchet metadata: ${path}`);
}

process.stdout.write(
  `TypeScript source files are within ${maximum}-line limit or a documented ratchet\n`,
);
