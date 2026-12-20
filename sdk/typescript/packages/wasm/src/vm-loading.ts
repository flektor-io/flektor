import { errorFromUnknown } from './encoding.js';
import { WasmVmError } from './errors.js';
import type {
  AbiDescriptor,
  WasmBinding,
  WasmError,
  WasmModule,
} from './types.js';
import { WasmVmSession } from './vm-session.js';

function wrap(error: unknown): WasmVmError {
  if (error instanceof WasmVmError) return error;
  const cause = errorFromUnknown(error);
  try {
    const parsed = JSON.parse(cause.message) as WasmError;
    if (parsed.code && parsed.message) return new WasmVmError(parsed);
  } catch {}
  return new WasmVmError({ code: 'WASM_ERROR', message: cause.message });
}

export function abiDescriptor(binding: WasmBinding): AbiDescriptor {
  const descriptor = binding.abi_descriptor ?? binding.WasmVm.abi_descriptor;
  if (!descriptor)
    throw new WasmVmError({
      code: 'ABI_UNAVAILABLE',
      message: 'WASM ABI descriptor is unavailable',
    });
  return JSON.parse(descriptor()) as AbiDescriptor;
}

export function abiVersion(binding: WasmBinding): string {
  const version = binding.abi_version ?? binding.WasmVm.abi_version;
  if (!version)
    throw new WasmVmError({
      code: 'ABI_UNAVAILABLE',
      message: 'WASM ABI version is unavailable',
    });
  return version();
}

export async function loadWasm<T extends WasmModule>(module: T): Promise<T> {
  if (module.default) await module.default();
  if (!module.WasmVm)
    throw new WasmVmError({
      code: 'WASM_MODULE_INVALID',
      message: 'WASM module does not export WasmVm',
    });
  return module;
}

export async function loadGeneratedWasm(
  moduleUrl?: string,
): Promise<WasmBinding> {
  const dynamicImport = new Function(
    'specifier',
    'return import(specifier)',
  ) as (specifier: string) => Promise<unknown>;
  const candidates =
    moduleUrl === undefined
      ? [
          new URL('./wasm/flektor_sdk_shared_core_wasm.js', import.meta.url)
            .href,
          new URL(
            '../../../.generated/wasm/flektor_sdk_shared_core_wasm.js',
            import.meta.url,
          ).href,
        ]
      : [moduleUrl];
  let lastError: unknown;
  for (const candidate of candidates) {
    try {
      return loadWasm((await dynamicImport(candidate)) as WasmModule);
    } catch (error) {
      lastError = error;
    }
  }
  throw wrap(lastError ?? new Error('Generated WASM module is unavailable'));
}

export { WasmVmSession };
