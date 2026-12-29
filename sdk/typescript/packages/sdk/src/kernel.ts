import { setKernelWasmAssetsDirectory } from '../../kernel/src/bindings.js';

setKernelWasmAssetsDirectory(new URL('./wasm/kernel/', import.meta.url));

export * from '../../kernel/src/index.js';
