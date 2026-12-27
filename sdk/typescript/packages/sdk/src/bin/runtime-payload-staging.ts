import { randomUUID } from 'node:crypto';
import { existsSync } from 'node:fs';
import { mkdir, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import {
  resolveNativePayloadPath,
  type NativeBridgeManifest,
  type NativeBridgePayload,
} from '../native-host-package.js';
import type { NativePayloadContents } from '../native-runtime-payload.js';

export async function writePayloadDirectory(
  outputDirectory: string,
  manifest: NativeBridgeManifest,
  target: string,
  payload: NativeBridgePayload,
  contents: NativePayloadContents,
): Promise<string> {
  const directory = resolve(outputDirectory);
  for (const key of [
    'library',
    'processHost',
    'bridgeManifest',
    'provenance',
  ] as const) {
    const descriptor = payload[key];
    const destination = resolveNativePayloadPath(directory, descriptor.file);
    await mkdir(dirname(destination), { recursive: true });
    if (existsSync(destination)) {
      const current = await readFile(destination);
      if (
        current.byteLength === contents[key].byteLength &&
        current.equals(contents[key])
      )
        continue;
      throw new Error(
        `Refusing to replace a different runtime payload at ${descriptor.file}.`,
      );
    }
    const temporary = `${destination}.${randomUUID()}.tmp`;
    try {
      await writeFile(temporary, contents[key], { flag: 'wx' });
      await rename(temporary, destination);
    } catch (error) {
      await rm(temporary, { force: true }).catch(() => undefined);
      throw error;
    }
  }
  const targetEntries = manifest.entries.filter(
    (entry) => entry.target === target,
  );
  const stagedManifest = {
    ...manifest,
    supportedTargets: [target],
    entries: targetEntries,
  };
  const manifestPath = resolve(directory, 'manifest.json');
  await mkdir(directory, { recursive: true });
  const manifestBytes = Buffer.from(
    `${JSON.stringify(stagedManifest, null, 2)}\n`,
  );
  if (existsSync(manifestPath)) {
    const current = await readFile(manifestPath);
    if (!current.equals(manifestBytes))
      throw new Error(
        'Refusing to replace a different native runtime manifest.',
      );
  } else {
    await writeFile(manifestPath, manifestBytes, { flag: 'wx' });
  }
  return directory;
}
