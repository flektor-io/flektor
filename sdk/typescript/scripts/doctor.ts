import { spawnSync } from 'node:child_process';

if (Number(process.versions.node.split('.')[0]) < 22)
  throw new Error('Node.js 22 or newer is required');
const commands = ['cargo', 'rustup', 'protoc', 'wasm-bindgen'];
for (const command of commands) {
  const result = spawnSync(command, ['--version'], { encoding: 'utf8' });
  if (result.status !== 0)
    throw new Error(`Missing toolchain command: ${command}`);
}
const target = spawnSync('rustup', ['target', 'list', '--installed'], {
  encoding: 'utf8',
});
if (target.status !== 0 || !target.stdout.includes('wasm32-unknown-unknown'))
  throw new Error('Missing Rust target wasm32-unknown-unknown');
process.stdout.write('TypeScript SDK toolchain is ready\n');
