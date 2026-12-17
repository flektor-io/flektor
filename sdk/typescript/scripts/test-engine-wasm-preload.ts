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
const decisionTable = resolve(
  import.meta.dirname,
  '../.generated/wasm-decision-table/flektor_decision_table_wasm.js',
);

if (existsSync(authoring) && existsSync(decisionTable)) {
  const utilities = {
    ...(await import(pathToFileURL(authoring).href)),
    ...(await import(pathToFileURL(decisionTable).href)),
  } as RustEngineUtilities;
  installSourceUtilities(utilities);
  installBuiltUtilities(utilities);
} else {
  await import('./test-engine-preload.js');
}
