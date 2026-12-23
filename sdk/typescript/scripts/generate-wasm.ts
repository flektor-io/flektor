import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  existsSync,
  mkdirSync,
  readFileSync,
  renameSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { resolve } from 'node:path';

const workspace = resolve(import.meta.dirname, '..');
const root = resolve(workspace, '../..');
const output = resolve(workspace, '.generated/wasm');
const moduleName = 'flektor_sdk_shared_core_wasm';
const environment = wasmBuildEnvironment();

const bindgenVersion = spawnSync('wasm-bindgen', ['--version'], {
  cwd: root,
  encoding: 'utf8',
});
if (bindgenVersion.status !== 0 || !bindgenVersion.stdout.includes('0.2.130'))
  throw new Error('Expected wasm-bindgen-cli 0.2.130');

const optimizerVersion = spawnSync('wasm-opt', ['--version'], {
  cwd: root,
  encoding: 'utf8',
});
if (
  optimizerVersion.status !== 0 ||
  !/\b133\b/u.test(`${optimizerVersion.stdout}\n${optimizerVersion.stderr}`)
)
  throw new Error('Expected wasm-opt from Binaryen 133');

rmSync(output, { recursive: true, force: true });
mkdirSync(output, { recursive: true });

const cargo = spawnSync(
  'cargo',
  [
    'build',
    '--manifest-path',
    resolve(root, 'Cargo.toml'),
    '--package',
    'flektor-sdk-wasm-authoring',
    '--lib',
    '--target',
    'wasm32-unknown-unknown',
    '--profile',
    'release-size',
    '--locked',
  ],
  { cwd: root, env: environment, stdio: 'inherit' },
);
if (cargo.status !== 0) process.exit(cargo.status ?? 1);

const sourceWasm = resolve(
  root,
  process.env.CARGO_TARGET_DIR ?? 'target',
  'wasm32-unknown-unknown/release-size/flektor_sdk_wasm_authoring.wasm',
);
const bindgen = spawnSync(
  'wasm-bindgen',
  [
    sourceWasm,
    '--target',
    'experimental-nodejs-module',
    '--out-name',
    moduleName,
    '--out-dir',
    output,
  ],
  { cwd: root, env: environment, stdio: 'inherit' },
);
if (bindgen.status !== 0) process.exit(bindgen.status ?? 1);

const wasmFile = `${moduleName}_bg.wasm`;
const generatedWasmFile = resolve(output, `${moduleName}_bg.wasm`);
const optimizedWasmFile = resolve(output, `${moduleName}_bg.optimized.wasm`);
const optimizer = spawnSync(
  'wasm-opt',
  [
    generatedWasmFile,
    '--enable-bulk-memory',
    '--enable-bulk-memory-opt',
    '--enable-nontrapping-float-to-int',
    '-Oz',
    '--strip-debug',
    '--strip-dwarf',
    '--strip-producers',
    '--strip-toolchain-annotations',
    '-o',
    optimizedWasmFile,
  ],
  { cwd: root, env: environment, stdio: 'inherit' },
);
if (optimizer.status !== 0) process.exit(optimizer.status ?? 1);
renameSync(optimizedWasmFile, generatedWasmFile);

const digest = createHash('sha256')
  .update(readFileSync(generatedWasmFile))
  .digest('hex');
writeFileSync(
  resolve(output, 'checksum.json'),
  `${JSON.stringify({ file: wasmFile, sha256: `sha256:${digest}` }, null, 2)}\n`,
);
process.stdout.write(
  `Generated ${moduleName} with checksum sha256:${digest}\n`,
);

function wasmBuildEnvironment(): NodeJS.ProcessEnv {
  const result: NodeJS.ProcessEnv = {
    ...process.env,
    CARGO_PROFILE_RELEASE_SIZE_STRIP: 'none',
    SOURCE_DATE_EPOCH: '0',
  };
  addWasmPathRemaps(result);
  if (process.platform !== 'darwin') return result;
  const sysroot = spawnSync('rustc', ['--print', 'sysroot'], {
    encoding: 'utf8',
  });
  const host = spawnSync('rustc', ['-vV'], { encoding: 'utf8' });
  if (sysroot.status !== 0 || host.status !== 0) return result;
  const hostTarget = host.stdout.match(/^host: (.+)$/m)?.[1];
  if (hostTarget === undefined) return result;
  const llvmAr = resolve(
    sysroot.stdout.trim(),
    'lib/rustlib',
    hostTarget,
    'bin/llvm-ar',
  );
  if (!existsSync(llvmAr)) return result;
  const ranlib = resolve(root, 'target/wasm-tools/authoring-llvm-ranlib');
  mkdirSync(resolve(ranlib, '..'), { recursive: true });
  rmSync(ranlib, { force: true });
  symlinkSync(llvmAr, ranlib);
  result.AR_wasm32_unknown_unknown = llvmAr;
  result.RANLIB_wasm32_unknown_unknown = ranlib;
  return result;
}

function addWasmPathRemaps(environment: NodeJS.ProcessEnv): void {
  const home = environment.HOME ?? root;
  const mappings = [
    [root, '/flektor'],
    [resolve(environment.CARGO_HOME ?? resolve(home, '.cargo')), '/cargo'],
    [resolve(environment.RUSTUP_HOME ?? resolve(home, '.rustup')), '/rustup'],
  ] as const;
  const pathMappings = mappings.flatMap(([source, destination]) => {
    const forwardSlash = source.replaceAll('\\', '/');
    const prefixes = new Set([
      source,
      forwardSlash,
      source.toLowerCase(),
      forwardSlash.toLowerCase(),
    ]);
    return [...prefixes].map((prefix) => [prefix, destination] as const);
  });
  const flags = pathMappings.flatMap(([source, destination]) => [
    '--remap-path-prefix',
    `${source}=${destination}`,
  ]);
  if (environment.CARGO_ENCODED_RUSTFLAGS !== undefined) {
    const existing = environment.CARGO_ENCODED_RUSTFLAGS.split('\u001f').filter(
      (flag) => flag.length > 0,
    );
    environment.CARGO_ENCODED_RUSTFLAGS = [...existing, ...flags].join(
      '\u001f',
    );
    return;
  }
  if (process.platform === 'win32') {
    const existing =
      environment.RUSTFLAGS?.split(/\s+/u).filter((flag) => flag.length > 0) ??
      [];
    environment.CARGO_ENCODED_RUSTFLAGS = [...existing, ...flags].join(
      '\u001f',
    );
    delete environment.RUSTFLAGS;
    return;
  }
  const additions = pathMappings.map(
    ([source, destination]) =>
      `--remap-path-prefix '${`${source}=${destination}`.replaceAll("'", "'\\''")}'`,
  );
  environment.RUSTFLAGS = [environment.RUSTFLAGS?.trim(), ...additions]
    .filter((value): value is string => value !== undefined && value.length > 0)
    .join(' ');
}
