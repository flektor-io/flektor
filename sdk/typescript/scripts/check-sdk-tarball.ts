import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { resolve } from 'node:path';

const packageRoot = resolve(import.meta.dirname, '../packages/sdk');
const kernelPackageRoot = resolve(packageRoot, '../kernel');
const repositoryRoot = resolve(packageRoot, '../../../..');
const conformanceHostStartupTimeoutMs = 300_000;
async function checkTarball(): Promise<void> {
  const temporaryRoot = mkdtempSync(resolve(tmpdir(), 'flektor-sdk-pack-'));
  try {
    const kernelTarball = packKernelTarball(temporaryRoot);
    const output = JSON.parse(
      execFileSync(
        'npm',
        [
          'pack',
          '--ignore-scripts',
          '--json',
          '--pack-destination',
          temporaryRoot,
        ],
        {
          cwd: packageRoot,
          encoding: 'utf8',
          env: {
            ...process.env,
            npm_config_cache: resolve(temporaryRoot, 'npm-cache'),
          },
        },
      ),
    ) as Array<{ filename?: string }>;
    const filename = output[0]?.filename;
    if (!filename) throw new Error('npm pack did not produce a tarball');
    const tarball = resolve(temporaryRoot, filename);
    if (!existsSync(tarball) || statSync(tarball).size === 0)
      throw new Error('SDK tarball is missing or empty');
    execFileSync('tar', ['-xzf', tarball, '-C', temporaryRoot]);
    const extracted = resolve(temporaryRoot, 'package');
    const packageManifest = JSON.parse(
      readFileSync(resolve(extracted, 'package.json'), 'utf8'),
    ) as {
      license?: string;
      version?: string;
      exports?: Record<string, Record<string, unknown>>;
    };
    const packageLicense = resolve(extracted, 'LICENSE');
    const thirdPartyNotices = resolve(extracted, 'THIRD-PARTY-NOTICES.txt');
    if (
      packageManifest.license !== 'MIT' ||
      !existsSync(packageLicense) ||
      !existsSync(thirdPartyNotices) ||
      statSync(thirdPartyNotices).size === 0 ||
      !readFileSync(packageLicense).equals(
        readFileSync(resolve(repositoryRoot, 'LICENSE')),
      )
    )
      throw new Error('SDK tarball is missing its root-identical MIT license');
    for (const path of ['Cargo.toml', 'crates', 'contracts']) {
      if (existsSync(resolve(extracted, path)))
        throw new Error(`SDK tarball contains a core source path: ${path}`);
    }
    for (const file of [
      'dist/index.js',
      'dist/index.cjs',
      'dist/index.d.ts',
      'dist/runtime.js',
      'dist/runtime.cjs',
      'dist/testing.js',
      'dist/testing.cjs',
    ]) {
      if (!existsSync(resolve(extracted, file)))
        throw new Error(`Tarball is missing ${file}`);
    }
    for (const [subpath, conditions] of Object.entries(
      packageManifest.exports ?? {},
    )) {
      for (const condition of ['types', 'import', 'require']) {
        const target = conditions[condition];
        if (
          typeof target !== 'string' ||
          !existsSync(resolve(extracted, target))
        )
          throw new Error(
            `Tarball export ${subpath} is missing its ${condition} target`,
          );
      }
    }
    const support = JSON.parse(
      readFileSync(
        resolve(
          repositoryRoot,
          'sdk/metadata/inventory/native-host-support.json',
        ),
        'utf8',
      ),
    ) as {
      contractVersion: string;
      schemaVersion: number;
      bridge: string;
      abiVersion: number;
      abiMinor: number;
      repository: string;
      profiles: string[];
      profileCapabilities: Record<string, string[]>;
      artifact: {
        profile: string;
        capabilities: string[];
      };
      processHost: {
        profiles: string[];
        protocol: string;
        version: string;
      };
      targets: Array<{ triple: string; release?: boolean }>;
    };
    const assetRoot = resolve(extracted, 'dist/bin');
    if (!existsSync(resolve(assetRoot, 'manifest.json')))
      throw new Error(
        'SDK tarball is missing dist/bin/manifest.json; build and stage the native Host package first',
      );
    const manifest = JSON.parse(
      readFileSync(resolve(assetRoot, 'manifest.json'), 'utf8'),
    ) as {
      schemaVersion?: number;
      bridge?: string;
      sdkVersion?: string;
      compatibleSdkMajor?: number;
      contractVersion?: string;
      abiVersion?: number;
      abiMinor?: number;
      supportedTargets?: string[];
      profiles?: string[];
      entries?: Array<{
        target: string;
        profile: string;
        asset: string;
        packagePath: string;
        bytes: number;
        sha256: string;
        sourceRevision: string;
        runtimeVersion: string;
        artifactProfile: string;
        library: string;
        libraryBytes: number;
        librarySha256: string;
        artifactCapabilities: string[];
        artifactProcessHost: string;
        artifactProcessHostBytes: number;
        artifactProcessHostSha256: string;
        artifactProcessHostProtocol: string;
        artifactProcessHostVersion: string;
        processHost?: string;
        processHostBytes?: number;
        processHostSha256?: string;
        processHostProtocol?: string;
        processHostVersion?: string;
        capabilities: string[];
      }>;
    };
    const targets = support.targets
      .filter(({ release }) => release !== false)
      .map(({ triple }) => triple)
      .sort();
    const profiles = [...support.profiles].sort();
    const packageVersion = packageManifest.version;
    const sdkMajor = Number(packageVersion?.split('.', 1)[0]);
    if (
      packageVersion === undefined ||
      manifest.sdkVersion !== packageVersion ||
      manifest.compatibleSdkMajor !== sdkMajor ||
      manifest.contractVersion !== support.contractVersion ||
      manifest.bridge !== support.bridge ||
      manifest.schemaVersion !== support.schemaVersion ||
      manifest.abiVersion !== support.abiVersion ||
      manifest.abiMinor !== support.abiMinor ||
      JSON.stringify([...(manifest.profiles ?? [])].sort()) !==
        JSON.stringify(profiles)
    )
      throw new Error(
        'SDK tarball has an incompatible or incomplete native bridge manifest',
      );
    const entries = manifest.entries ?? [];
    const manifestTargets = [...new Set(entries.map(({ target }) => target))].sort();
    const declaredTargets = [...(manifest.supportedTargets ?? [])].sort();
    const requireAllNativeBridges =
      process.env.FLEKTOR_REQUIRE_ALL_NATIVE_BRIDGES === '1';
    if (
      JSON.stringify(declaredTargets) !== JSON.stringify(manifestTargets) ||
      (requireAllNativeBridges && JSON.stringify(declaredTargets) !== JSON.stringify(targets))
    )
      throw new Error(
        requireAllNativeBridges
          ? 'SDK tarball does not declare every supported native bridge target'
          : 'SDK tarball native bridge targets do not match its manifest entries',
      );
    const entryIds = entries
      .map(({ target, profile }) => `${target}/${profile}`)
      .sort();
    const supportedEntryIds = declaredTargets
      .flatMap((target) => profiles.map((profile) => `${target}/${profile}`))
      .sort();
    if (
      entries.length === 0 ||
      new Set(entryIds).size !== entryIds.length ||
      entryIds.some((entryId) => !supportedEntryIds.includes(entryId)) ||
      (requireAllNativeBridges &&
        JSON.stringify(entryIds) !== JSON.stringify(supportedEntryIds))
    )
      throw new Error(
        requireAllNativeBridges
          ? 'SDK tarball does not include exactly one entry for every supported target/profile pair'
          : 'SDK tarball has no native bridge entries or contains duplicate/unsupported target/profile pairs',
      );
    for (const entry of entries) {
      const filename = entry.target.includes('windows')
        ? 'flektor_host_loopback.dll'
        : entry.target.includes('darwin')
          ? 'libflektor_host_loopback.dylib'
          : 'libflektor_host_loopback.so';
      const expectedAsset = `flektor-native-host-${entry.target}-${support.artifact.profile}.zip`;
      const processHostName = entry.target.includes('windows')
        ? 'flektor-engine-host.exe'
        : 'flektor-engine-host';
      const processHostValid =
        support.processHost.profiles.includes(entry.profile)
          ? entry.processHost === processHostName &&
            Number.isSafeInteger(entry.processHostBytes) &&
            (entry.processHostBytes ?? 0) > 0 &&
            /^[a-f0-9]{64}$/.test(entry.processHostSha256 ?? '') &&
            entry.processHostProtocol === support.processHost.protocol &&
            entry.processHostVersion === support.processHost.version &&
            entry.processHost === entry.artifactProcessHost &&
            entry.processHostBytes === entry.artifactProcessHostBytes &&
            entry.processHostSha256 === entry.artifactProcessHostSha256 &&
            entry.processHostProtocol === entry.artifactProcessHostProtocol &&
            entry.processHostVersion === entry.artifactProcessHostVersion
          : entry.processHost === undefined &&
            entry.processHostBytes === undefined &&
            entry.processHostSha256 === undefined &&
            entry.processHostProtocol === undefined &&
            entry.processHostVersion === undefined;
      if (
        entry.asset !== expectedAsset ||
        entry.artifactProfile !== support.artifact.profile ||
        entry.packagePath !== `native-host/${expectedAsset}` ||
        !Number.isSafeInteger(entry.bytes) ||
        entry.bytes <= 0 ||
        !/^[a-f0-9]{64}$/.test(entry.sha256) ||
        !/^[a-f0-9]{7,64}$/.test(entry.sourceRevision) ||
        entry.runtimeVersion !== packageVersion ||
        entry.library !== filename ||
        !Number.isSafeInteger(entry.libraryBytes) ||
        entry.libraryBytes <= 0 ||
        !/^[a-f0-9]{64}$/.test(entry.librarySha256) ||
        !Array.isArray(entry.artifactCapabilities) ||
        JSON.stringify(entry.artifactCapabilities) !==
          JSON.stringify(support.artifact.capabilities) ||
        entry.artifactProcessHost !== processHostName ||
        !Number.isSafeInteger(entry.artifactProcessHostBytes) ||
        entry.artifactProcessHostBytes <= 0 ||
        !/^[a-f0-9]{64}$/.test(entry.artifactProcessHostSha256) ||
        entry.artifactProcessHostProtocol !== support.processHost.protocol ||
        entry.artifactProcessHostVersion !== support.processHost.version ||
        !processHostValid ||
        !Array.isArray(entry.capabilities) ||
        JSON.stringify(entry.capabilities) !==
          JSON.stringify(support.profileCapabilities[entry.profile])
      )
        throw new Error(
          `SDK tarball bridge metadata is invalid for ${entry.target}/${entry.profile}`,
        );
      const archivePath = resolve(extracted, 'dist', entry.packagePath);
      if (!existsSync(archivePath))
        throw new Error(
          `SDK tarball is missing ${entry.packagePath}`,
        );
      const archive = readFileSync(archivePath);
      if (
        archive.byteLength !== entry.bytes ||
        createHash('sha256').update(archive).digest('hex') !== entry.sha256
      )
        throw new Error(
          `SDK tarball native archive does not match its manifest for ${entry.target}/${entry.profile}`,
        );
    }
    const packagedBridgeFiles = readdirSync(assetRoot).filter(
      (file) => file !== 'manifest.json',
    );
    if (packagedBridgeFiles.length > 0)
      throw new Error(
        `SDK tarball contains unexpected files beside the native manifest: ${packagedBridgeFiles.join(', ')}`,
      );
    const embeddedNames = readdirSync(resolve(extracted, 'dist/native-host')).sort();
    const declaredNames = [...new Set(entries.map(({ asset }) => asset))].sort();
    if (JSON.stringify(embeddedNames) !== JSON.stringify(declaredNames))
      throw new Error(
        'SDK tarball embedded native archive contents differ from its manifest',
      );
    for (const target of targets) {
      const targetEntries = entries.filter((entry) => entry.target === target);
      if (
        targetEntries.length > 0 &&
        (targetEntries.length !== profiles.length ||
          new Set(targetEntries.map(({ asset }) => asset)).size !== 1 ||
          new Set(targetEntries.map(({ bytes }) => bytes)).size !== 1 ||
          new Set(targetEntries.map(({ sha256 }) => sha256)).size !== 1 ||
          new Set(
            targetEntries.map((entry) =>
              JSON.stringify([
                entry.artifactProfile,
                entry.sourceRevision,
                entry.runtimeVersion,
                entry.library,
                entry.libraryBytes,
                entry.librarySha256,
                entry.artifactCapabilities,
                entry.artifactProcessHost,
                entry.artifactProcessHostBytes,
                entry.artifactProcessHostSha256,
                entry.artifactProcessHostProtocol,
                entry.artifactProcessHostVersion,
              ]),
            ),
          ).size !== 1)
      )
        throw new Error(
          `SDK tarball logical profiles do not share one universal target artifact for ${target}`,
        );
    }
    if (
      collectFiles(resolve(extracted, 'dist')).some((path) =>
        path.endsWith('.map'),
      )
    )
      throw new Error(
        'SDK tarball must not include source maps with embedded sources',
      );
    const contractDigest = (
      JSON.parse(
        readFileSync(
          resolve(
            repositoryRoot,
            'sdk/metadata/generated/generated-manifest.json',
          ),
          'utf8',
        ),
      ) as { contractDigest?: string }
    ).contractDigest;
    if (
      typeof contractDigest !== 'string' ||
      !collectFiles(resolve(extracted, 'dist')).some((path) =>
        readFileSync(path, 'utf8').includes(contractDigest),
      )
    )
      throw new Error(
        'SDK tarball does not carry the generated contract digest',
      );
    const scenarios = JSON.parse(
      readFileSync(
        resolve(
          repositoryRoot,
          'sdk/metadata/conformance/session-scenarios.json',
        ),
        'utf8',
      ),
    ) as { scenarios: Array<{ id: string }> };
    await new PeerlessConsumerSmoke(
      tarball,
      kernelTarball,
      temporaryRoot,
      scenarios.scenarios.map(({ id }) => id),
    ).run();
    process.stdout.write('SDK tarball is valid\n');
  } finally {
    rmSync(temporaryRoot, { recursive: true, force: true });
  }
}

function packKernelTarball(temporaryRoot: string): string {
  const output = JSON.parse(
    execFileSync(
      'npm',
      [
        'pack',
        '--ignore-scripts',
        '--json',
        '--pack-destination',
        temporaryRoot,
      ],
      {
        cwd: kernelPackageRoot,
        encoding: 'utf8',
        env: {
          ...process.env,
          npm_config_cache: resolve(temporaryRoot, 'npm-cache'),
        },
      },
    ),
  ) as Array<{ filename?: string }>;
  const filename = output[0]?.filename;
  if (!filename) throw new Error('npm pack did not produce the Kernel tarball');
  const tarball = resolve(temporaryRoot, filename);
  if (!existsSync(tarball) || statSync(tarball).size === 0)
    throw new Error('Kernel tarball is missing or empty');
  return tarball;
}

function collectFiles(directory: string): string[] {
  const files: string[] = [];
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    const path = resolve(directory, entry.name);
    if (entry.isDirectory()) files.push(...collectFiles(path));
    else files.push(path);
  }
  return files;
}

class PeerlessConsumerSmoke {
  private readonly consumerRoot: string;
  private readonly modulesRoot: string;

  constructor(
    private readonly tarball: string,
    private readonly kernelTarball: string,
    temporaryRoot: string,
    private readonly scenarioIds: readonly string[],
  ) {
    this.consumerRoot = resolve(temporaryRoot, 'consumer');
    this.modulesRoot = resolve(this.consumerRoot, 'node_modules');
  }

  async run(): Promise<void> {
    this.installPackedPackage();
    const host = new CodeConformanceHost();
    try {
      await host.start();
      this.runRootImport();
      this.runConsumer(host);
    } finally {
      await host.close();
    }
  }

  private runRootImport(): void {
    const consumerPath = resolve(this.consumerRoot, 'root-import.mjs');
    const source = [
      "import * as sdk from '@flektor-io/sdk';",
      '// Arrange',
      "const requiredExports = ['Flektor', 'Workflow'];",
      '// Act',
      "const exportsReady = requiredExports.every((name) => typeof sdk[name] === 'function');",
      '// Assert',
      "if (!exportsReady) throw new Error('SDK root import failed');",
    ].join('\n');
    writeFileSync(consumerPath, source);
    execFileSync('node', ['--no-addons', consumerPath], {
      cwd: this.consumerRoot,
      stdio: 'inherit',
    });
    process.stdout.write(
      'Peerless ESM root import passed without native addons\n',
    );

    const commonJsPath = resolve(this.consumerRoot, 'root-import.cjs');
    writeFileSync(
      commonJsPath,
      [
        "const assert = require('node:assert/strict');",
        "const sdk = require('@flektor-io/sdk');",
        "assert.equal(typeof sdk.Flektor, 'function');",
        "assert.equal(typeof sdk.Workflow, 'function');",
      ].join('\n'),
    );
    execFileSync('node', ['--no-addons', commonJsPath], {
      cwd: this.consumerRoot,
      stdio: 'inherit',
    });
    process.stdout.write(
      'Peerless CommonJS root import passed without native addons\n',
    );
  }

  private installPackedPackage(): void {
    mkdirSync(this.consumerRoot);
    writeFileSync(
      resolve(this.consumerRoot, 'package.json'),
      '{"private":true}',
    );
    execFileSync(
      'npm',
      [
        'install',
        '--ignore-scripts',
        '--no-audit',
        '--no-fund',
        '--no-package-lock',
        '--no-save',
        '--omit=peer',
        this.tarball,
        this.kernelTarball,
      ],
      {
        cwd: this.consumerRoot,
        stdio: 'inherit',
        env: {
          ...process.env,
          npm_config_cache: resolve(this.consumerRoot, 'npm-cache'),
          npm_config_update_notifier: 'false',
        },
      },
    );
    if (!existsSync(resolve(this.modulesRoot, '@flektor-io/sdk')))
      throw new Error('npm did not install the packed Flektor SDK tarball');
    if (!existsSync(resolve(this.modulesRoot, '@flektor-io/kernel')))
      throw new Error('npm did not install the packed Flektor Kernel tarball');
    if (existsSync(resolve(this.modulesRoot, '@nestjs')))
      throw new Error(
        'Peerless consumer unexpectedly contains NestJS packages',
      );
  }

  private runConsumer(host: CodeConformanceHost): void {
    const consumerPath = resolve(this.consumerRoot, 'consumer.mjs');
    const body = [
      '// Arrange',
      `const expectedScenarioIds = ${JSON.stringify(this.scenarioIds)};`,
      `const document = Workflow.fromJSON(${JSON.stringify({
        apiVersion: '1.0.0',
        workflow: { id: 'tarball-session', entry: ['finish'] },
        nodes: [{ id: 'finish', operation: 'core.end', input: { answer: 42 } }],
      })});`,
      `const yamlDocument = Workflow.fromYAML(${JSON.stringify(`apiVersion: '1.0.0'\nworkflow:\n  id: tarball-session\n  entry: [finish]\nnodes:\n  - id: finish\n    operation: core.end\n    input:\n      answer: 42\n`)});`,
      `const delayDocument = Workflow.fromJSON(${JSON.stringify({
        apiVersion: '1.0.0',
        workflow: { id: 'tarball-cancel-wait', entry: ['wait'] },
        nodes: [
          {
            id: 'wait',
            operation: 'core.delay',
            input: { durationMs: 1000 },
          },
        ],
      })});`,
      `const app = await Flektor.create({ scope: { organization: 'test-org', project: 'test-project', environment: 'test' } });`,
      'let codeApp;',
      'try {',
      '  // Act',
      '  const registration = await app.workflows.register(document);',
      '  const result = await app.run(registration, {});',
      "  console.log('ESM Graph session scenarios registered and ran');",
      '  const connection = app.connection();',
      '  const remote = await Flektor.connect(connection);',
      '  const remoteRegistration = await remote.register(yamlDocument);',
      '  const remoteResult = await remote.run(remoteRegistration, {});',
      '  await remote.close();',
      '  const afterRemoteClose = await app.run(registration, {});',
      '  const delayRegistration = await app.register(delayDocument);',
      '  const cancellationIdentity = { executionId: "tarball-cancel-wait-execution", runId: "tarball-cancel-wait-run", requestId: "tarball-cancel-wait-request", idempotencyKey: "tarball-cancel-wait-key" };',
      '  const cancellationHandle = await app.start(delayRegistration, {}, cancellationIdentity);',
      '  const cancellation = new AbortController();',
      '  const cancelledWait = app.run(delayRegistration, {}, { ...cancellationIdentity, signal: cancellation.signal });',
      '  await new Promise((resolve) => setTimeout(resolve, 50));',
      '  cancellation.abort();',
      '  const cancellationError = await cancelledWait.then(() => undefined, (error) => error);',
      '  await cancellationHandle.close();',
      '  const stableOptions = { executionId: "tarball-stable-execution", runId: "tarball-stable-run", requestId: "tarball-stable-request", idempotencyKey: "tarball-stable-key" };',
      '  const stableFirst = await app.start(registration, {}, stableOptions);',
      '  const stableSecond = await app.start(registration, {}, stableOptions);',
      '  const conflictingReference = WorkflowRef.version("tarball-session", "1.0.0", "commerce", "staging");',
      '  const referenceConflict = await Promise.resolve().then(() => app.start(conflictingReference, {}, { scope: { organization: "test-org", project: "billing", environment: "staging" } })).then(() => undefined, (error) => error);',
      '  assert.ok(stableFirst.executionId.length > 0);',
      '  assert.equal(stableSecond.executionId, stableFirst.executionId);',
      '  await stableFirst.close();',
      '  await stableSecond.close();',
      '  await app.close();',
      '  codeApp = await Flektor.connect({ scope: { organization: "test-org", project: "test-project", environment: "test" }, endpoint: process.env.FLEKTOR_CODE_ENDPOINT, engineEndpoint: process.env.FLEKTOR_CODE_ENGINE_ENDPOINT, token: process.env.FLEKTOR_CODE_TOKEN });',
      "  const codeWorkflow = defineCodeWorkflow({ id: 'tarball-code-esm', run: async (context, input) => { await context.state.set('last-order', input); return { accepted: true, input }; } });",
      `  const rollbackWorkflow = { ...codeWorkflow, registrationRequest() { throw new Error('simulated Code registration failure'); } };`,
      "  const failedWorkflow = defineCodeWorkflow({ id: 'tarball-code-failure-esm', run: () => { throw new Error('expected workflow failure'); } });",
      '  const rollbackFailure = await codeApp.register(rollbackWorkflow).then(() => undefined, (error) => error);',
      "  console.log('ESM Code registration rollback observed');",
      '  const codeRegistration = await codeApp.register(codeWorkflow);',
      '  const codeResult = await codeApp.run(codeRegistration, { orderId: 17 });',
      "  console.log('ESM owned Code activation returned');",
      "  console.log('ESM registering failed Code workflow');",
      '  const failedRegistration = await codeApp.register(failedWorkflow);',
      "  console.log('ESM running failed Code workflow');",
      '  const failedResult = await codeApp.run(failedRegistration, {}, { signal: AbortSignal.timeout(30000) });',
      "  console.log('ESM failed Code outcome returned');",
      '  // Assert',
      `  assert.deepEqual(expectedScenarioIds, ${JSON.stringify([
        'session.local-register-run',
        'session.remote-register-run',
        'session.remote-close-keeps-host-running',
        'session.failed-workflow-is-outcome',
        'session.cancel-wait-keeps-workflow',
        'session.retry-preserves-identifiers',
        'session.reference-options-conflict',
        'session.close-is-idempotent',
        'session.code-registration-rolls-back',
      ])});`,
      "  assert.ok(connection, 'managed session must expose a connection');",
      "  assert.equal(result.status, 'succeeded');",
      '  assert.deepEqual(result.output, { answer: 42 });',
      "  assert.equal(remoteResult.status, 'succeeded');",
      "  assert.equal(afterRemoteClose.status, 'succeeded');",
      "  assert.equal(cancellationError.code, 'CANCELLED');",
      "  assert.equal(referenceConflict.code, 'WORKFLOW_REFERENCE_CONFLICT');",
      "  assert.equal(rollbackFailure.code, 'WORKFLOW_REGISTRATION_FAILED');",
      "  assert.equal(codeResult.status, 'succeeded');",
      '  assert.deepEqual(codeResult.output, { accepted: true, input: { orderId: 17 } });',
      "  assert.equal(failedResult.status, 'failed');",
      '} catch (error) {',
      "  console.error('Peerless SDK tarball consumer failed before cleanup:', error);",
      '  throw error;',
      '} finally {',
      '  await codeApp?.close();',
      '  await codeApp?.close();',
      '  await app.close();',
      '  await app.close();',
      '}',
    ];
    const source = [
      "import assert from 'node:assert/strict';",
      "import { Flektor, Workflow } from '@flektor-io/sdk';",
      "import { WorkflowRef } from '@flektor-io/sdk/runtime';",
      "import { defineCodeWorkflow } from '@flektor-io/sdk/code';",
      ...body,
    ].join('\n');
    writeFileSync(consumerPath, source);
    execFileSync('node', [consumerPath], {
      cwd: this.consumerRoot,
      stdio: 'inherit',
      env: {
        ...process.env,
        FLEKTOR_NATIVE_RUNTIME_ASSET_DIR:
          process.env.FLEKTOR_NATIVE_RUNTIME_ASSET_DIR ??
          resolve(repositoryRoot, 'target/sdk-host-assets'),
        FLEKTOR_CACHE_DIR:
          process.env.FLEKTOR_CACHE_DIR ??
          resolve(repositoryRoot, 'target/sdk-host-test-cache'),
        FLEKTOR_CODE_ENDPOINT: host.connectEndpoint,
        FLEKTOR_CODE_ENGINE_ENDPOINT: host.engineEndpoint,
        FLEKTOR_CODE_TOKEN: host.token,
      },
    });
    process.stdout.write('Peerless ESM consumer ran all session scenarios\n');
  }
}

class CodeConformanceHost {
  private readonly authToken =
    'flektor-sdk-tarball-code-token-000000000000000000000000000000000000';
  private child: ReturnType<typeof Bun.spawn> | undefined;
  private grpcUrl: string | undefined;
  private connectUrl: string | undefined;

  get token(): string {
    return this.authToken;
  }

  get connectEndpoint(): string {
    if (this.connectUrl === undefined)
      throw new Error('Code conformance Host has not started');
    return this.connectUrl;
  }

  get engineEndpoint(): string {
    if (this.grpcUrl === undefined)
      throw new Error('Code conformance Host has not started');
    return this.grpcUrl;
  }

  async start(): Promise<void> {
    const grpcPort = await this.freePort();
    const httpPort = await this.freePort();
    this.child = Bun.spawn(
      [
        'cargo',
        'run',
        '--locked',
        '--offline',
        '-p',
        'flektor-app-loopback',
        '--no-default-features',
        '--features',
        'conformance',
        '--bin',
        'flektor-conformance-runtime-host',
      ],
      {
        cwd: repositoryRoot,
        env: {
          ...process.env,
          CARGO_PROFILE_DEV_DEBUG: '0',
          CARGO_PROFILE_DEV_OPT_LEVEL: '1',
          FLEKTOR_CONFORMANCE_GRPC_BIND: `127.0.0.1:${grpcPort}`,
          FLEKTOR_CONFORMANCE_HTTP_BIND: `127.0.0.1:${httpPort}`,
          FLEKTOR_CONFORMANCE_TOKEN: this.authToken,
        },
        stdout: 'inherit',
        stderr: 'pipe',
      },
    );
    try {
      const endpoints = await this.withTimeout(
        this.waitForEndpoints(),
        conformanceHostStartupTimeoutMs,
      );
      this.grpcUrl = endpoints.grpc;
      this.connectUrl = endpoints.connect;
    } catch (error) {
      await this.close();
      throw error;
    }
  }

  async close(): Promise<void> {
    const child = this.child;
    this.child = undefined;
    if (child !== undefined) {
      child.kill();
      await child.exited;
    }
  }

  private async freePort(): Promise<number> {
    const server = createServer();
    await new Promise<void>((resolveListen, reject) => {
      server.once('error', reject);
      server.listen(0, '127.0.0.1', resolveListen);
    });
    const address = server.address();
    if (address === null || typeof address === 'string') {
      server.close();
      throw new Error('could not reserve a loopback port');
    }
    const { port } = address;
    await new Promise<void>((resolveClose, reject) =>
      server.close((error) => (error ? reject(error) : resolveClose())),
    );
    return port;
  }

  private async waitForEndpoints(): Promise<{
    grpc: string;
    connect: string;
  }> {
    const child = this.child;
    if (child === undefined) throw new Error('Code conformance Host is absent');
    const stderr = child.stderr;
    if (stderr === undefined || typeof stderr === 'number')
      throw new Error('Code conformance Host stderr is not piped');
    const reader = stderr.getReader();
    const decoder = new TextDecoder();
    let output = '';
    while (true) {
      const { value, done } = await reader.read();
      if (done) {
        const status = await child.exited;
        throw new Error(
          `Code conformance Host exited with status ${status}: ${output.trim()}`,
        );
      }
      const chunk = decoder.decode(value, { stream: true });
      output += chunk;
      process.stderr.write(chunk);
      const match = output.match(
        /listening on (https?:\/\/[^\s]+) \(connect (https?:\/\/[^)\s]+)\)/,
      );
      if (match?.[1] && match[2]) {
        void this.drainStderr(reader, decoder);
        return { grpc: match[1], connect: match[2] };
      }
    }
  }

  private async drainStderr(
    reader: ReadableStreamDefaultReader<Uint8Array>,
    decoder: TextDecoder,
  ): Promise<void> {
    while (true) {
      const { value, done } = await reader.read();
      if (done) {
        const final = decoder.decode();
        if (final) process.stderr.write(final);
        return;
      }
      process.stderr.write(decoder.decode(value, { stream: true }));
    }
  }

  private async withTimeout<T>(
    value: Promise<T>,
    durationMs: number,
  ): Promise<T> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([
        value,
        new Promise<never>((_resolve, reject) => {
          timer = setTimeout(
            () =>
              reject(
                new Error(
                  `Code conformance Host startup exceeded ${durationMs}ms`,
                ),
              ),
            durationMs,
          );
        }),
      ]);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }
}

await checkTarball();
