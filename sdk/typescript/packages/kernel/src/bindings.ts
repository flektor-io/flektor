export interface WasmKernelRunBinding {
  advance_time(now: string): string;
  cancel(): string;
  complete(callId: string, result: string, observedAt: string): string;
  dispose(): void;
  inspect(): string;
  next_step(): string;
}

export interface WasmKernelDefinitionBinding {
  dispose(): void;
  required_operations(): string;
  start(
    input: string,
    executionId: string,
    now: string,
    context: string,
    variables: string,
  ): WasmKernelRunBinding;
}

export interface WasmStandaloneExpressionBinding {
  dispose(): void;
  evaluate(environment: string, functions: KernelWasmFunctionSet): string;
}

export interface WasmKernelBindings {
  default(moduleOrPath?: unknown): Promise<unknown>;
  WasmKernelDefinition: new (
    document: string,
    operations: string,
    functions: KernelWasmFunctionSet,
  ) => WasmKernelDefinitionBinding;
  WasmStandaloneExpression: new (
    expression: string,
    maxDepth: number,
    maxOutputBytes: number,
  ) => WasmStandaloneExpressionBinding;
  resolve_template(
    template: string,
    environment: string,
    functions: KernelWasmFunctionSet,
  ): string;
}

export type KernelWasmFunctionSet = Readonly<
  Record<
    string,
    {
      readonly version: string;
      readonly args: number;
      readonly fn: (...args: unknown[]) => unknown;
    }
  >
>;

type KernelLoader = () => Promise<WasmKernelBindings>;

let cachedBindings: Promise<WasmKernelBindings> | undefined;
let testLoader: KernelLoader | undefined;
let wasmAssetsDirectory: URL | undefined;

export function loadKernelBindings(): Promise<WasmKernelBindings> {
  cachedBindings ??= (testLoader ?? loadGeneratedBindings)();
  return cachedBindings;
}

export function setKernelBindingsLoaderForTests(
  loader: KernelLoader | undefined,
): void {
  testLoader = loader;
  cachedBindings = undefined;
}

export function setKernelWasmAssetsDirectory(directory: URL): void {
  wasmAssetsDirectory = directory;
  cachedBindings = undefined;
}

async function loadGeneratedBindings(): Promise<WasmKernelBindings> {
  const assetsDirectory =
    wasmAssetsDirectory ?? new URL('./wasm/', import.meta.url);
  const moduleUrl = new URL('flektor_kernel_wasm.js', assetsDirectory);
  const wasmUrl = new URL('flektor_kernel_wasm_bg.wasm', assetsDirectory);
  const generated = (await import(moduleUrl.href)) as WasmKernelBindings;
  const process = (
    globalThis as typeof globalThis & {
      process?: { versions?: { node?: string } };
    }
  ).process;
  if (process?.versions?.node !== undefined && wasmUrl.protocol === 'file:') {
    const { readFile } = await import('node:fs/promises');
    await generated.default(await readFile(wasmUrl));
  } else {
    await generated.default(wasmUrl);
  }
  return generated;
}
