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
import { pathToFileURL } from 'node:url';

const workspace = resolve(import.meta.dirname, '..');
const root = resolve(workspace, '../..');
const reproducibleEnvironment = wasmBuildEnvironment();
const output = resolve(workspace, '.generated/wasm-kernel');
const moduleName = 'flektor_kernel_wasm';
const tool = spawnSync('wasm-bindgen', ['--version'], {
  cwd: root,
  encoding: 'utf8',
});
if (tool.status !== 0 || !tool.stdout.includes('0.2.130'))
  throw new Error('Expected wasm-bindgen-cli 0.2.130');
const optimizer = spawnSync('wasm-opt', ['--version'], {
  cwd: root,
  encoding: 'utf8',
});
if (
  optimizer.status !== 0 ||
  !/\b133\b/u.test(`${optimizer.stdout}\n${optimizer.stderr}`)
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
    'flektor-core',
    '--lib',
    '--no-default-features',
    '--features',
    'decimal,kernel-bindings',
    '--target',
    'wasm32-unknown-unknown',
    '--profile',
    'release-size',
    '--locked',
  ],
  { cwd: root, env: reproducibleEnvironment, stdio: 'inherit' },
);
if (cargo.status !== 0) process.exit(cargo.status ?? 1);
const bindgen = spawnSync(
  'wasm-bindgen',
  [
    resolve(
      root,
      process.env.CARGO_TARGET_DIR ?? 'target',
      'wasm32-unknown-unknown/release-size/flektor_core.wasm',
    ),
    '--target',
    'web',
    '--out-name',
    'flektor_sdk',
    '--out-dir',
    output,
  ],
  { cwd: root, env: reproducibleEnvironment, stdio: 'inherit' },
);
if (bindgen.status !== 0) process.exit(bindgen.status ?? 1);

const wasmFile = `${moduleName}_bg.wasm`;
const moduleFile = `${moduleName}.js`;
const generatedWasmFile = resolve(output, 'flektor_sdk_bg.wasm');
const generatedModuleFile = resolve(output, 'flektor_sdk.js');
const optimized = resolve(output, 'flektor_sdk_bg.optimized.wasm');
const wasmOpt = spawnSync(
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
    optimized,
  ],
  {
    cwd: root,
    env: reproducibleEnvironment,
    stdio: 'inherit',
  },
);
if (wasmOpt.status !== 0) process.exit(wasmOpt.status ?? 1);

function wasmBuildEnvironment(): NodeJS.ProcessEnv {
  const environment: NodeJS.ProcessEnv = {
    ...process.env,
    CARGO_PROFILE_RELEASE_SIZE_STRIP: 'none',
    SOURCE_DATE_EPOCH: '0',
  };
  addWasmPathRemaps(environment);
  if (process.platform !== 'darwin') return environment;
  const sysroot = spawnSync('rustc', ['--print', 'sysroot'], {
    encoding: 'utf8',
  });
  const host = spawnSync('rustc', ['-vV'], { encoding: 'utf8' });
  if (sysroot.status !== 0 || host.status !== 0) return environment;
  const hostTarget = host.stdout.match(/^host: (.+)$/m)?.[1];
  if (hostTarget === undefined) return environment;
  const llvmAr = resolve(
    sysroot.stdout.trim(),
    'lib/rustlib',
    hostTarget,
    'bin/llvm-ar',
  );
  if (!existsSync(llvmAr)) return environment;
  const ranlib = resolve(root, 'target/wasm-tools/llvm-ranlib');
  mkdirSync(resolve(ranlib, '..'), { recursive: true });
  rmSync(ranlib, { force: true });
  symlinkSync(llvmAr, ranlib);
  environment.AR_wasm32_unknown_unknown = llvmAr;
  environment.RANLIB_wasm32_unknown_unknown = ranlib;
  return environment;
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
renameSync(optimized, generatedWasmFile);
renameSync(generatedWasmFile, resolve(output, wasmFile));
renameSync(generatedModuleFile, resolve(output, moduleFile));
renameSync(
  resolve(output, 'flektor_sdk.d.ts'),
  resolve(output, `${moduleName}.d.ts`),
);
renameSync(
  resolve(output, 'flektor_sdk_bg.wasm.d.ts'),
  resolve(output, `${moduleName}_bg.wasm.d.ts`),
);
const moduleSource = readFileSync(resolve(output, moduleFile), 'utf8');
writeFileSync(
  resolve(output, moduleFile),
  moduleSource.replaceAll('flektor_sdk_bg.wasm', wasmFile),
);

const digest = createHash('sha256')
  .update(readFileSync(resolve(output, wasmFile)))
  .digest('hex');
const exportsProcess = spawnSync(
  process.execPath,
  [
    '--input-type=module',
    '-e',
    `const module = await import(${JSON.stringify(pathToFileURL(resolve(output, moduleFile)).href)}); await module.default({ module_or_path: await import('node:fs/promises').then(fs => fs.readFile(${JSON.stringify(resolve(output, wasmFile))})) }); for (const name of ['WasmKernelDefinition', 'WasmKernelRun', 'WasmStandaloneExpression', 'resolve_template']) if (!(name in module)) throw new Error('Missing kernel Wasm export: ' + name);`,
  ],
  {
    encoding: 'utf8',
    env: reproducibleEnvironment,
    stdio: ['ignore', 'pipe', 'inherit'],
  },
);
if (exportsProcess.status !== 0)
  throw new Error('Unable to load the generated kernel Wasm exports');
writeFileSync(
  resolve(output, 'checksum.json'),
  `${JSON.stringify({ file: wasmFile, sha256: `sha256:${digest}` }, null, 2)}\n`,
);
