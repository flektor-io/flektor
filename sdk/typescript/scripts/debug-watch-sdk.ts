import { spawn } from 'node:child_process';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const scriptDirectory = path.dirname(fileURLToPath(import.meta.url));
const workspaceDirectory = path.resolve(scriptDirectory, '..');

const watcher = spawn(
  'bunx',
  [
    '--no-install',
    '--bun',
    'turbo',
    'watch',
    'build',
    '--filter=@flektor-io/sdk...',
  ],
  {
    cwd: workspaceDirectory,
    env: process.env,
    stdio: 'inherit',
  },
);

const stop = (signal: NodeJS.Signals): void => {
  watcher.kill(signal);
};

process.once('SIGINT', () => stop('SIGINT'));
process.once('SIGTERM', () => stop('SIGTERM'));

watcher.once('exit', (code, signal) => {
  if (signal) process.kill(process.pid, signal);
  process.exitCode = code ?? 1;
});
