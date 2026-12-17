import { cpSync, existsSync, mkdirSync, rmSync } from 'node:fs';
import { resolve } from 'node:path';

const packageName = process.argv[2] ?? 'sdk';
if (packageName !== 'sdk' && packageName !== 'wasm' && packageName !== 'kernel')
  throw new Error(`Unknown WASM package target: ${packageName}`);
const packageRoot = resolve(import.meta.dirname, `../packages/${packageName}`);
const artifactDirectory = packageName === 'kernel' ? 'wasm-kernel' : 'wasm';
const source = resolve(packageRoot, `../../.generated/${artifactDirectory}`);
const destination = resolve(packageRoot, 'dist/wasm');
if (!existsSync(source))
  throw new Error(
    `Missing generated WASM artifact: ${source}. Run bun run ${packageName === 'kernel' ? 'generate:wasm-kernel' : 'generate:wasm'} first.`,
  );
rmSync(destination, { recursive: true, force: true });
mkdirSync(destination, { recursive: true });
cpSync(source, destination, { recursive: true });
if (packageName === 'sdk') {
  const decisionTableSource = resolve(
    packageRoot,
    '../../.generated/wasm-decision-table',
  );
  if (!existsSync(decisionTableSource))
    throw new Error(
      `Missing generated WASM artifact: ${decisionTableSource}. Run bun run generate:wasm:decision-table first.`,
    );
  cpSync(decisionTableSource, resolve(destination, 'decision-table'), {
    recursive: true,
  });
}
process.stdout.write(`Packaged WASM artifact in ${destination}\n`);
