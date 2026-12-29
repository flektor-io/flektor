import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import {
  installRustEngineUtilities as installBuiltUtilities,
  type RustEngineUtilities,
} from '@flektor-io/types';
import { installRustEngineUtilities as installSourceUtilities } from '../packages/types/src/engine.js';

const authoring = resolve(
  import.meta.dirname,
  '../.generated/wasm/flektor_sdk_shared_core_wasm.js',
);

if (existsSync(authoring)) {
  const utilities = (await import(
    pathToFileURL(authoring).href
  )) as RustEngineUtilities;
  installSourceUtilities(utilities);
  installBuiltUtilities(utilities);
} else {
  await import('./test-engine-preload.js');
}
